"""Run against a locally started HookFlow; uses only synthetic requests."""
import os, json, urllib.request, urllib.error, base64, sys, pathlib, socket, subprocess, tempfile, time
from contextlib import closing
base=os.environ.get('HOOKFLOW_URL','http://127.0.0.1:8080').rstrip('/')
token=os.environ.get('HOOKFLOW_ADMIN_TOKEN')
if '--isolated' in sys.argv:
    root=pathlib.Path(__file__).resolve().parents[1]
    with tempfile.TemporaryDirectory() as tmp:
        with closing(socket.socket()) as sock:
            sock.bind(('127.0.0.1',0)); port=sock.getsockname()[1]
        cfg=pathlib.Path(tmp)/'test.toml'
        cfg.write_text(f'''listen="127.0.0.1:{port}"
database="{tmp}/test.db"
admin_token_env="HOOKFLOW_ADMIN_TOKEN"
max_payload_bytes=65536
max_pending=10
max_events=20
retention_days=7
''')
        env=dict(os.environ,HOOKFLOW_URL=f'http://127.0.0.1:{port}',HOOKFLOW_ADMIN_TOKEN='isolated-playground-test-token')
        proc=subprocess.Popen([os.environ.get('HOOKFLOW_BIN',str(root/'target/release/hookflow')),str(cfg)],env=env)
        try:
            deadline=time.monotonic()+15
            while time.monotonic()<deadline:
                if proc.poll() is not None: raise RuntimeError(f'HookFlow exited: {proc.returncode}')
                try:
                    with urllib.request.urlopen(env['HOOKFLOW_URL']+'/health',timeout=1) as r:
                        if r.status==200: break
                except OSError: time.sleep(.1)
            else: raise RuntimeError('HookFlow readiness timeout')
            subprocess.run([sys.executable,__file__],env=env,check=True)
        finally:
            if proc.poll() is None:
                proc.terminate()
                try: proc.wait(timeout=5)
                except subprocess.TimeoutExpired: proc.kill(); proc.wait()
    sys.exit(0)
if not token:
    sys.exit('Set HOOKFLOW_ADMIN_TOKEN for a running local server, or use --isolated after cargo build --release.')
def req(path,method='GET',data=None,auth=True,headers=None):
    h={'Authorization':'Bearer '+token} if auth else {}
    if headers:h.update(headers)
    if isinstance(data,dict):data=json.dumps(data).encode();h['Content-Type']='application/json'
    r=urllib.request.Request(base+path,data=data,headers=h,method=method)
    try:
        with urllib.request.urlopen(r,timeout=5) as x:return x.status,x.read()
    except urllib.error.HTTPError as x:return x.code,x.read()
status,body=req('/admin/playground',auth=False)
assert status==401, f'Expected HTTP 401, got {status}: {body[:200]!r}'
status,body=req('/admin/playground','POST',{'status':503});assert status==200
sid=json.loads(body)['id'];route='/admin/playground/'+sid
try:
    before=json.loads(req('/admin/deliveries')[1])['events']
    assert req('/test/'+sid+'?sample=1','POST',b'\x00\xff',False,{'Authorization':'secret','Content-Type':'application/octet-stream'})[0]==503
    items=json.loads(req(route)[1])['items'];assert len(items)==1
    r=json.loads(req(route+'/'+items[0]['id'])[1]);assert base64.b64decode(r['body_base64'])==b'\x00\xff';assert r['query']=='sample=1';assert dict(r['headers'])['authorization']=='[redacted]'
    assert req(route,auth=False)[0]==401
    assert json.loads(req('/admin/deliveries')[1])['events']==before
    assert req('/test/'+sid,'POST',b'x'*65537,False)[0]==413
finally:
    assert req(route,'DELETE')[0]==200
assert req('/test/'+sid,'POST',b'x',False)[0]==404
print('Playground HTTP tests passed')
