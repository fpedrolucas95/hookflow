"""RC5 API integration, no external network."""
import json, os, pathlib, sqlite3, subprocess, tempfile, threading, time, socket
import http.server, urllib.request, urllib.error
ROOT=pathlib.Path(__file__).resolve().parents[1]
TOKEN="rc5-admin-token-123456789"
received=[]
class Sink(http.server.BaseHTTPRequestHandler):
    def do_HEAD(self):
        self.send_response(405); self.end_headers()
    def do_POST(self):
        received.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
        self.send_response(200); self.end_headers()
    def log_message(self,*args): pass
sink=http.server.ThreadingHTTPServer(("127.0.0.1",0),Sink)
threading.Thread(target=sink.serve_forever,daemon=True).start()
with socket.socket() as sock:
    sock.bind(("127.0.0.1",0)); port=sock.getsockname()[1]
base=f"http://127.0.0.1:{port}"
origin=f"http://127.0.0.1:{sink.server_port}"
def request(path, body=None, method=None, token=TOKEN, headers=None):
    h=dict(headers or {})
    if token: h["Authorization"]="Bearer "+token
    if body is not None: h["Content-Type"]="application/json"
    req=urllib.request.Request(base+path,data=None if body is None else json.dumps(body).encode(),headers=h,method=method)
    try:
        with urllib.request.urlopen(req,timeout=5) as res: return res.status,json.load(res)
    except urllib.error.HTTPError as exc: return exc.code,json.load(exc)
def wait(fn,seconds=30):
    end=time.monotonic()+seconds
    while time.monotonic()<end:
        try:
            x=fn()
            if x:return x
        except OSError:pass
        time.sleep(.1)
    raise AssertionError("timed out")
with tempfile.TemporaryDirectory() as tmp:
    db=pathlib.Path(tmp)/"data.db"; cfg=pathlib.Path(tmp)/"config.toml"
    cfg.write_text(f'''listen="{ "127.0.0.1:"+str(port) }"
database="{db}"
admin_token_env="HF_ADMIN"
max_payload_bytes=65536
max_pending=100
max_events=100
retention_days=7
allowed_destination_origins=["{origin}"]
allowed_private_targets={{"{origin}"=["127.0.0.1"]}}
''')
    env=dict(os.environ,HF_ADMIN=TOKEN)
    binary=os.environ.get("HOOKFLOW_BIN",str(ROOT/"target/release/hookflow"))
    def start():
        p=subprocess.Popen([binary,str(cfg)],env=env)
        wait(lambda:request("/health")[0]==200)
        return p
    def stop(p):
        p.terminate();p.wait(timeout=15)
    p=start()
    try:
        assert request("/admin/managed",token=None)[0]==401
        assert request("/admin/managed",{"action":"allow","origin":"http://example.org"})[0]==422
        status,out=request("/admin/managed",{"action":"create","name":"test","origin":None,"value":None})
        assert status==200,(status,out)
        secret=out["generated_secret"]; assert len(secret)>=32
        assert secret not in json.dumps(request("/admin/managed")[1])
        config=request("/admin/config")[1]; rev=config["revision"]; integrations=config["integrations"]
        integrations["sources"]["test"]={"kind":"generic","secret_env":"HF_MANAGED_test"}
        integrations["destinations"]["sink"]={"url":origin+"/","allow_http":True,"max_attempts":3}
        integrations["routes"].append({"source":"test","event":"notification","destinations":["sink"],"mapping":{"message":{"kind":"template","segments":[{"kind":"text","value":"Hello "},{"kind":"pointer","path":"/name"}]}}})
        assert request("/admin/config",{"revision":rev,"integrations":integrations},"PUT")[0]==200
        assert request("/admin/managed",{"action":"delete","name":"HF_MANAGED_test"})[0]==409
        assert request("/admin/destination-diagnostic/sink",{},method="POST")[1]["http_status"]==405
        test={"revision":rev+1,"source":"test","event":"notification","payload":{"name":"Pedro"}}
        assert request("/admin/test-event",test,token=None)[0]==401
        assert request("/admin/test-event",{**test,"revision":rev})[0]==409
        assert request("/admin/test-event",test)[0]==202
        wait(lambda:received==[{"message":"Hello Pedro"}])
        stop(p);p=start()
        assert secret not in db.read_bytes().decode("latin1")
        with sqlite3.connect(db) as conn:
            assert conn.execute("SELECT body FROM managed_settings").fetchone()[0].startswith("v1:")
        assert request("/hooks/test",{"name":"real"},token=secret,headers={"X-Event-ID":"actual","X-Event-Type":"notification"})[0]==202
        wait(lambda:len(received)==2)
        status,rotated=request("/admin/managed",{"action":"rotate","name":"HF_MANAGED_test","value":None})
        assert status==200
        assert request("/hooks/test",{"name":"real"},token=secret,headers={"X-Event-ID":"rotated","X-Event-Type":"notification"})[0]==401
        assert request("/hooks/test",{"name":"real"},token=rotated["generated_secret"],headers={"X-Event-ID":"rotated","X-Event-Type":"notification"})[0]==202
        provision={"revision":rev+1,"name":"wizard","kind":"generic","url":"https://ntfy.sh/","event":"notification","secret":None,"mapping":{"message":{"kind":"pointer","path":"/missing"}},"payload":{}}
        assert request("/admin/provision",provision)[0]==422
        assert "wizard" not in request("/admin/config")[1]["integrations"]["sources"]
        assert "https://ntfy.sh" not in request("/admin/managed")[1]["origins"]
        provision["payload"]={"missing":"example"}
        assert request("/admin/provision",provision)[0]==200
        assert "wizard" in request("/admin/config")[1]["integrations"]["sources"]
        assert request("/admin/provision",provision)[0]==409
        print("RC5 integration passed")
    finally:
        if p.poll() is None:stop(p)
        sink.shutdown()
