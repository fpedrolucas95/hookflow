"""Kill gateway while HTTP outcome is unknown; require stable delivery identity on recovery."""
import http.server, json, os, pathlib, socket, subprocess, tempfile, threading, time, urllib.request
ROOT=pathlib.Path(__file__).resolve().parents[1]
entered=threading.Event(); release=threading.Event(); received=[]
class Sink(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        self.rfile.read(int(self.headers['Content-Length']))
        received.append(self.headers['Idempotency-Key'])
        if len(received)==1:
            entered.set(); release.wait(30)
        self.send_response(200); self.end_headers()
    def log_message(self,*args): pass
sink=http.server.ThreadingHTTPServer(('127.0.0.1',0),Sink)
threading.Thread(target=sink.serve_forever,daemon=True).start()
with socket.socket() as s:
    s.bind(('127.0.0.1',0)); port=s.getsockname()[1]
base=f'http://127.0.0.1:{port}'; token='test-secret-at-least-16'
def req(path,body=None,headers=None):
    h={'Authorization':'Bearer '+token,**(headers or {})}
    with urllib.request.urlopen(urllib.request.Request(base+path,data=body,headers=h),timeout=3) as r:return r.status,json.load(r)
def wait(fn):
    for _ in range(200):
        try:
            if fn():return
        except OSError:pass
        time.sleep(.2)
    raise AssertionError('timeout')
with tempfile.TemporaryDirectory() as tmp:
    cfg=pathlib.Path(tmp)/'test.toml'; cfg.write_text(f'''listen="127.0.0.1:{port}"
database="{tmp}/test.db"
admin_token_env="HF_ADMIN"
max_payload_bytes=65536
max_pending=10
max_events=20
retention_days=7
allowed_private_targets={{"http://127.0.0.1:{sink.server_port}"=["127.0.0.1"]}}
[sources.test]
kind="generic"
secret_env="HF_SOURCE"
[destinations.sink]
url="http://127.0.0.1:{sink.server_port}/"
allow_http=true
max_attempts=3
[[routes]]
source="test"
event="*"
destinations=["sink"]
''')
    def start():return subprocess.Popen([os.environ.get('HOOKFLOW_BIN',str(ROOT/'target/release/hookflow')),str(cfg)],env=dict(os.environ,HF_ADMIN=token,HF_SOURCE='test-source-secret-123456'))
    p=start()
    try:
        wait(lambda:req('/health')[0]==200)
        assert req('/hooks/test',b'{"x":1}',{'Authorization':'Bearer test-source-secret-123456','X-Event-ID':'crash','X-Event-Type':'test'})[0]==202
        assert entered.wait(15), 'first delivery never reached sink'
        p.kill();p.wait(timeout=10); release.set()
        p=start();wait(lambda:req('/health')[0]==200)
        wait(lambda:any(d['state']=='delivered' for d in req('/admin/deliveries')[1]['deliveries']))
        assert len(received)==2 and received[0]==received[1],received
        print('Crash recovery passed')
    finally:
        release.set()
        if p.poll() is None:p.kill();p.wait(timeout=10)
        sink.shutdown()
