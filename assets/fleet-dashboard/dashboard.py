import hashlib
import hmac
import json
import math
import os
from pathlib import Path
import secrets
import sys
import threading
import time
from http.server import HTTPServer, BaseHTTPRequestHandler
from urllib.request import Request, urlopen

ROOT = Path(__file__).resolve().parent
REPORTS = {}
LOCK = threading.Lock()
CONFIG = {}
NODES = []
SUPPLY = 0

def snapshot():
    p = Path(CONFIG['status_file'])
    s = json.loads(p.read_text())
    s['age'] = max(0, time.time() - p.stat().st_mtime)
    # Read only a bounded log tail; never open the wallet or pending transaction journal.
    with Path(CONFIG['log_file']).open('rb') as f:
        f.seek(max(0, os.fstat(f.fileno()).st_size - 65536))
        lines = f.read().decode('utf8', errors='replace').splitlines()
    for line in reversed(lines):
        try:
            row = json.loads(line)
            if row.get('kind') == 'JOB':
                s['block'] = row.get('block', 0)
                break
        except (ValueError, TypeError):
            pass
    return {k: s.get(k) for k in ('time','age','minted','supply','price','ghs','difficulty','counts','block')}

def aggregate(reports, now):
    nodes = []
    for meta in NODES:
        item = reports.get(meta['id'])
        s = item['data'] if item else {}
        age = now - item['received'] + float(s.get('age',0)) if item else None
        online = age is not None and age <= CONFIG.get('stale_seconds', 12)
        rate = float(s.get('ghs') or 0) if online else 0
        nodes.append({**meta, **s, 'age':age,'online':online,'ghs':rate})
    active = [n for n in nodes if n['online'] and n.get('minted') is not None]
    latest = max(active, key=lambda n:(n['minted'],n.get('block') or 0), default={})
    lam = 0
    for n in nodes:
        n['syncing'] = n['online'] and n.get('minted') != latest.get('minted')
        d = float(n.get('difficulty') or 0)
        n['meanSeconds'] = d/(n['ghs']*1e9) if d>0 and n['ghs']>0 and not n['syncing'] else None
        if n['meanSeconds']: lam += 1/n['meanSeconds']
    return dict(nodes=nodes,ghs=sum(n['ghs'] for n in nodes),meanSeconds=1/lam if lam else None,
                minted=latest.get('minted'),supply=latest.get('supply',SUPPLY),price=latest.get('price'),
                project=CONFIG.get('project_name','PoW NFT'),coin=CONFIG.get('coin',''),priceLimit=CONFIG.get('price_limit_label',''),difficulty=latest.get('difficulty'),online=sum(n['online'] for n in nodes),time=time.time())

def validate(data):
    if not isinstance(data, dict): raise ValueError()
    for key in ('ghs','difficulty','age'):
        x=data.get(key)
        if not isinstance(x,(float,int)) or not math.isfinite(x) or x<0: raise ValueError()
    if data['ghs']>100000 or not isinstance(data.get('minted'),int) or not 0<=data['minted']<=SUPPLY: raise ValueError()
    return {k:data.get(k) for k in ('time','age','minted','supply','price','ghs','difficulty','counts','block')}

def run_server():
    secret=Path(CONFIG['key_file']).read_bytes().strip()
    page=(ROOT/'dashboard.html').read_bytes()
    class Handler(BaseHTTPRequestHandler):
        def setup(self):
            super().setup(); self.connection.settimeout(2)
        def log_message(self,*args): pass
        def reply(self,code,body=b'',ctype='application/json'):
            self.send_response(code);self.send_header('Content-Type',ctype);self.send_header('Content-Length',str(len(body)))
            self.send_header('Cache-Control','no-store');self.send_header('X-Content-Type-Options','nosniff');self.end_headers()
            self.wfile.write(body)
        def do_GET(self):
            if self.path in ('/','/index.html'): return self.reply(200,page,'text/html; charset=utf-8')
            if self.path!='/api/status': return self.reply(404)
            with LOCK: result=aggregate(dict(REPORTS),time.monotonic())
            return self.reply(200,json.dumps(result,ensure_ascii=False,allow_nan=False).encode())
        def do_POST(self):
            if self.path!='/api/report': return self.reply(404)
            try:
                size=int(self.headers.get('Content-Length','0'))
                if not 0<size<=4096: return self.reply(413)
                body=self.rfile.read(size)
                sig=hmac.new(secret,body,hashlib.sha256).hexdigest()
                if not hmac.compare_digest(sig,self.headers.get('X-Signature','')): return self.reply(403)
                report=json.loads(body); ident=report['id']; sent=float(report['sent'])
                # Hosts may have clock skew. Freshness uses server receive time plus
                # source-local file age; signed timestamps only bound replay age.
                if report.get('project') != CONFIG['project_id'] or ident not in {n['id'] for n in NODES} or not math.isfinite(sent) or abs(time.time()-sent)>300: return self.reply(403)
                data=validate(report['data'])
                with LOCK:
                    old=REPORTS.get(ident)
                    if old and sent<=old.get('sent',0): return self.reply(409)
                    REPORTS[ident]=dict(data=data,received=time.monotonic(),sent=sent)
                return self.reply(200,b'{}')
            except (ValueError,KeyError,TypeError): return self.reply(400)
    def local():
        while True:
            try:
                data = validate(snapshot())
                with LOCK: REPORTS[CONFIG['node_id']]=dict(data=data,received=time.monotonic())
            except (OSError,ValueError): pass
            time.sleep(CONFIG.get('report_seconds',2))
    if CONFIG.get('node_id'):
        threading.Thread(target=local,daemon=True).start()
    # A bounded number of threads prevents a public client from creating unlimited workers.
    from socketserver import ThreadingMixIn
    class Server(ThreadingMixIn,HTTPServer):
        daemon_threads=True
        slots=threading.BoundedSemaphore(8)
        def process_request(self,request,client_address):
            if not self.slots.acquire(False): request.close();return
            super().process_request(request,client_address)
        def process_request_thread(self,*args):
            try: super().process_request_thread(*args)
            finally: self.slots.release()
    Server((CONFIG.get('bind','127.0.0.1'),int(CONFIG['port'])),Handler).serve_forever()

def run_agent():
    secret=Path(CONFIG['key_file']).read_bytes().strip()
    while True:
        try:
            body=json.dumps(dict(id=CONFIG['node_id'],project=CONFIG['project_id'],sent=time.time(),data=validate(snapshot()))).encode()
            sig=hmac.new(secret,body,hashlib.sha256).hexdigest()
            req=Request(CONFIG['endpoint'].rstrip('/')+'/api/report',data=body,headers={'Content-Type':'application/json','X-Signature':sig})
            with urlopen(req,timeout=2) as res: res.read(100)
        except Exception: pass
        time.sleep(CONFIG.get('report_seconds',2))

if __name__=='__main__':
    os.umask(0o077)
    if len(sys.argv) != 3:
        raise SystemExit('Usage: dashboard.py init|server|agent CONFIG.json')
    CONFIG = json.loads(Path(sys.argv[2]).read_text(encoding='utf8'))
    NODES = CONFIG.get('nodes', [])
    SUPPLY = int(CONFIG['supply'])
    if SUPPLY <= 0 or len({n['id'] for n in NODES}) != len(NODES):
        raise SystemExit('Invalid supply or duplicate node IDs')
    if sys.argv[1] == 'server' and CONFIG.get('node_id') and CONFIG['node_id'] not in {n['id'] for n in NODES}:
        raise SystemExit('Local node must be registered')
    if sys.argv[1]=='init':
        path=ROOT/'.telemetry-key'
        if not path.exists(): path.write_text(secrets.token_hex(32))
        path.chmod(0o600)
    elif sys.argv[1]=='server': run_server()
    elif sys.argv[1]=='agent': run_agent()
