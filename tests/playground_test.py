"""Run against a locally started HookFlow; uses only synthetic requests."""
import os, json, urllib.request, urllib.error, base64
base=os.environ.get('HOOKFLOW_URL','http://127.0.0.1:8080').rstrip('/')
token=os.environ['HOOKFLOW_ADMIN_TOKEN']
def req(path,method='GET',data=None,auth=True,headers=None):
    h={'Authorization':'Bearer '+token} if auth else {}
    if headers:h.update(headers)
    if isinstance(data,dict):data=json.dumps(data).encode();h['Content-Type']='application/json'
    r=urllib.request.Request(base+path,data=data,headers=h,method=method)
    try:
        with urllib.request.urlopen(r,timeout=5) as x:return x.status,x.read()
    except urllib.error.HTTPError as x:return x.code,x.read()
assert req('/admin/playground',auth=False)[0]==401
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
