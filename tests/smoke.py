"""End-to-end test; requires compiled HookFlow. No external network."""
import base64, hashlib, hmac, http.server, json, os, pathlib, socket, subprocess, tempfile, threading, time, urllib.request, urllib.error
ROOT=pathlib.Path(__file__).resolve().parents[1]
TOKEN='smoke-admin-token-123456'; SECRET='smoke-source-token-123456'
received=[]; failures=0
SIGN_KEY=bytes(range(32)); SIGN_SECRET="whsec_"+base64.b64encode(SIGN_KEY).decode()
class Sink(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        global failures
        body=self.rfile.read(int(self.headers['Content-Length']))
        wid=self.headers["webhook-id"]; ts=self.headers["webhook-timestamp"]
        expected="v1,"+base64.b64encode(hmac.new(SIGN_KEY,f"{wid}.{ts}.".encode()+body,hashlib.sha256).digest()).decode()
        if not hmac.compare_digest(expected,self.headers.get("webhook-signature","")) or wid!=self.headers["Idempotency-Key"]:
            self.send_response(400);self.end_headers();return
        received.append((self.headers['Idempotency-Key'],json.loads(body)))
        self.send_response(503 if failures==0 else 200); failures+=1; self.end_headers()
    def log_message(self,*args): pass
sink=http.server.ThreadingHTTPServer(('127.0.0.1',0),Sink)
threading.Thread(target=sink.serve_forever,daemon=True).start()
with socket.socket() as sock:
    sock.bind(('127.0.0.1',0)); port=sock.getsockname()[1]
base=f'http://127.0.0.1:{port}'
def request(path,token=None,body=None,headers=None,method=None):
    h=dict(headers or {})
    if token:h['Authorization']='Bearer '+token
    if body is not None:body=json.dumps(body).encode();h['Content-Type']='application/json'
    try:
        with urllib.request.urlopen(urllib.request.Request(base+path,data=body,headers=h,method=method),timeout=3) as r:return r.status,json.load(r)
    except urllib.error.HTTPError as e:return e.code,json.load(e)
def wait_for(fn,timeout=40):
    deadline=time.monotonic()+timeout
    while time.monotonic()<deadline:
        try:
            result=fn()
            if result:return result
        except (OSError,urllib.error.URLError):pass
        time.sleep(.2)
    raise AssertionError('timeout')
with tempfile.TemporaryDirectory() as tmp:
    cfg=pathlib.Path(tmp)/'test.toml'; cfg.write_text(f'''listen="127.0.0.1:{port}"
database="{tmp}/test.db"
admin_token_env="HF_ADMIN"
max_payload_bytes=65536
max_pending=10
max_destination_pending=1
max_events=20
retention_days=7
allowed_private_targets = {{ "http://127.0.0.1:{sink.server_port}" = ["127.0.0.1"] }}
[sources.test]
kind="generic"
secret_env="HF_SECRET"
[destinations.sink]
url="http://127.0.0.1:{sink.server_port}/"
allow_http=true
max_attempts=3
signing_env="HF_SIGN"
[[routes]]
source="test"
event="*"
destinations=["sink"]
''')
    binary=os.environ.get('HOOKFLOW_BIN',str(ROOT/'target/release/hookflow'))
    env=dict(os.environ,HF_ADMIN=TOKEN,HF_SECRET=SECRET,HF_SIGN=SIGN_SECRET)
    p=subprocess.Popen([binary,str(cfg)],env=env)
    try:
        wait_for(lambda:request('/health')[0]==200)
        h={'X-Event-ID':'event-1','X-Event-Type':'test.created'}
        assert request('/hooks/test','bad',{'x':1},h)[0]==401
        assert request('/admin/deliveries')[0]==401
        assert request('/hooks/test',SECRET,{'x':1},h)[0]==202
        assert request('/hooks/test',SECRET,{'x':1},h)[0]==200
        assert request('/hooks/test',SECRET,{'x':2},h)[0]==409
        def delivered():
            d=request('/admin/deliveries',TOKEN)[1]['deliveries']
            return d[0] if d and d[0]['state']=='delivered' else None
        d=wait_for(delivered); assert d['attempts']==2; assert received[0]==received[1]
        assert request('/admin/events/'+d['event_id'],TOKEN)[1]['payload']=={'x':1}
        assert request('/admin/metrics')[0]==401
        metrics=request('/admin/metrics',TOKEN)[1]
        sink_metrics=next(x for x in metrics['destinations'] if x['destination']=='sink')
        assert sink_metrics['attempts_24h']==2 and sink_metrics['successes_24h']==1
        assert sink_metrics['last_attempt']['http_status']==200 and sink_metrics['last_attempt']['success']
        assert request('/admin/dlq',TOKEN)[1]['items']==[]
        assert request('/admin/deliveries/'+d['id']+'/retry-now',TOKEN,method='POST')[0]==409
        status, new=request('/admin/deliveries/'+d['id']+'/redeliver',TOKEN,method='POST')
        assert status==202 and new["id"]!=d["id"] and new["parent_delivery_id"]==d["id"]
        wait_for(lambda:len(received)==3 and any(x["id"]==new["id"] and x["state"]=="delivered" for x in request("/admin/deliveries",TOKEN)[1]["deliveries"]))
        assert received[2][0]==new["id"] and received[2][1]==received[0][1]
        p.terminate();p.wait(timeout=10)
        p=subprocess.Popen([binary,str(cfg)],env=env)
        wait_for(lambda:request('/health')[0]==200)
        assert request('/hooks/test',SECRET,{'x':1},h)[0]==200
        # Administrative changes are authenticated, revisioned, live and persistent.
        assert request('/admin/config')[0]==401
        assert request('/admin/config',body={},method='PUT')[0]==401
        snapshot=request('/admin/config',TOKEN)[1]
        rev=snapshot['revision']; config=snapshot['integrations']
        import copy
        forbidden=copy.deepcopy(config); forbidden['destinations']['bad']={'url':'https://unapproved.invalid/','max_attempts':3}
        assert request('/admin/config',TOKEN,{'revision':rev,'integrations':forbidden},method='PUT')[0]==422
        changed=copy.deepcopy(config); changed['destinations']['sink']['url']+= 'different'
        assert request('/admin/config',TOKEN,{'revision':rev,'integrations':changed},method='PUT')[0]==200
        rev+=1
        assert request('/admin/config',TOKEN,{'revision':rev,'integrations':config},method='PUT')[0]==200
        rev+=1
        changed=copy.deepcopy(config); changed['sources']['second']={'kind':'generic','secret_env':'HF_SECRET'}
        changed['routes'].append({'source':'second','event':'*','destinations':['sink'],'filters':{}})
        assert request('/admin/config',TOKEN,{'revision':rev,'integrations':changed},method='PUT')[0]==200
        assert request('/admin/config',TOKEN,{'revision':rev,'integrations':config},method='PUT')[0]==409
        h2={'X-Event-ID':'event-2','X-Event-Type':'test.created'}
        assert request('/hooks/second',SECRET,{'x':2},h2)[0]==202
        wait_for(lambda:len(received)>=4)
        assert request('/admin/config/audit',TOKEN)[1]['entries'][0]['revision']==rev+1
        p.terminate();p.wait(timeout=10)
        p=subprocess.Popen([binary,str(cfg)],env=env)
        wait_for(lambda:request('/health')[0]==200)
        assert request('/admin/config',TOKEN)[1]['revision']==rev+1
        assert 'second' in request('/admin/config',TOKEN)[1]['integrations']['sources']
        assert request('/hooks/second',SECRET,{'x':2},h2)[0]==200
        snapshot=request('/admin/config',TOKEN)[1]
        config=snapshot['integrations']; config['routes'][1]['mapping']={'id':{'kind':'pointer','path':'/x'},'agent':{'kind':'literal','value':'reviewer'}}
        simulation={'source':'second','event':'test.created','payload':{'x':42},'draft':config}
        before=len(received)
        status, preview=request('/admin/simulate',TOKEN,simulation)
        assert status==200 and preview['sent']==False and preview['deliveries'][0]['payload']=={'id':42,'agent':'reviewer'}
        assert len(received)==before
        assert request('/admin/config',TOKEN,{'revision':snapshot['revision'],'integrations':config},method='PUT')[0]==200
        assert request('/hooks/second',SECRET,{'x':42},{'X-Event-ID':'mapped-1','X-Event-Type':'test.created'})[0]==202
        wait_for(lambda:len(received)>before)
        status, failed=request('/hooks/second',SECRET,{}, {'X-Event-ID':'missing-field','X-Event-Type':'test.created'})
        assert status==202
        def failed_inbox():
            return any(e['id']==failed['id'] and e['state']=='failed' for e in request('/admin/inbox',TOKEN)[1]['items'])
        wait_for(failed_inbox)
        assert request('/admin/events/'+failed['id'],TOKEN)[1]['payload']=={}
        snapshot=request('/admin/config',TOKEN)[1]
        config=snapshot['integrations'];config['routes'][1]['mapping']['id']['optional']=True
        assert request('/admin/config',TOKEN,{'revision':snapshot['revision'],'integrations':config},method='PUT')[0]==200
        assert request('/admin/inbox/'+failed['id']+'/reprocess',TOKEN,method='POST')[0]==202
        wait_for(lambda:any(e['id']==failed['id'] and e['state']=='processed' for e in request('/admin/inbox',TOKEN)[1]['items']))
        # Wait for previous work to finish before filling the destination quota.
        wait_for(lambda:all(d['state']=='delivered' for d in request('/admin/deliveries',TOKEN)[1]['deliveries']))
        assert request('/admin/destination-control/sink',TOKEN,{'paused':True})[0]==200
        def submit(ident):
            status, event=request('/hooks/test',SECRET,{'x':1},{'X-Event-ID':ident,'X-Event-Type':'test.created'})
            assert status==202
            return event['id']
        def find_event(ident):
            return next(e for e in request('/admin/inbox',TOKEN)[1]['items'] if e['id']==ident)
        first=submit('capacity-first')
        wait_for(lambda:find_event(first)['state']=='processed')
        second=submit('capacity-second')
        wait_for(lambda:find_event(second)['next_at']>0)
        assert find_event(second)['state']=='pending'
        assert request('/admin/destination-control/sink',TOKEN,{'paused':False})[0]==200
        wait_for(lambda:find_event(second)['state']=='processed',timeout=50)
        wait_for(lambda:any(d['event_id']==second and d['state']=='delivered' for d in request('/admin/deliveries',TOKEN)[1]['deliveries']))
        assert sum(d['event_id']==second for d in request('/admin/deliveries',TOKEN)[1]['deliveries'])==1
        print('Smoke test passed')
    finally:
        if p.poll() is None:p.terminate();p.wait(timeout=10)
        sink.shutdown()
