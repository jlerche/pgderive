"""Organization API keys through the public Envoy listener and real Postgres."""
import json
import os
import subprocess
from control_plane_http import browser, request, register, eventually
from check_organizations import AUTH, auth_sql, verify

KEYS="/api/auth/api-key/"


def check_api_keys(owner, outsider, org, suffix):
    organization_id=org["id"]
    path=f"/api/v1/organizations/{organization_id}"
    create={"organizationId":organization_id,"configId":"default","name":"Read key"}
    request(browser(),KEYS+"create",status=401,body=create)
    request(outsider,KEYS+"create",status=403,body=create)
    request(owner,KEYS+"create",status=400,body={**create,"permissions":{"api":["write"]}})
    request(owner,KEYS+"create",status=400,body={**create,"rateLimitEnabled":False})
    request(owner,KEYS+"create",status=400,body={**create,"expiresIn":86400})
    request(owner,KEYS+"create",status=403,body=create,headers={"Origin":"https://example.com"})
    read=request(owner,KEYS+"create",body=create)
    write=request(owner,KEYS+"create",body={**create,"configId":"organization-write","name":"Write key"})
    assert read["key"].startswith("pgd_") and read["referenceId"]==organization_id
    assert read["permissions"]=={"api":["read"]} and write["permissions"]=={"api":["read","write"]}
    assert read["expiresAt"] and read["rateLimitMax"]==120 and read["rateLimitTimeWindow"]==60000
    listed=request(owner,KEYS+"list?organizationId="+organization_id)
    assert listed["total"]==2 and all("key" not in key for key in listed["apiKeys"])
    metadata_url=KEYS+"get?id="+read["id"]+"&configId=default"
    metadata=request(owner,metadata_url)
    with owner.open(f"http://localhost:{os.environ['PGDERIVE_HTTP_PORT']}"+metadata_url,timeout=10) as response:
        assert response.headers.get("Cache-Control")=="no-store"
    assert "key" not in metadata and read["key"] not in json.dumps(listed)+json.dumps(metadata)
    digest=auth_sql(f'''SELECT key FROM apikey WHERE id='{read["id"]}' ''')
    assert digest!=read["key"] and len(digest)==43
    request(outsider,KEYS+"list?organizationId="+organization_id,status=403)
    request(outsider,KEYS+"get?id="+read["id"]+"&configId=default",status=403)
    request(outsider,KEYS+"delete",status=403,body={"keyId":write["id"],"configId":"organization-write"})
    request(owner,KEYS+"update",status=400,body={"keyId":read["id"],"permissions":{"api":["read","write"]}})
    request(owner,KEYS+"update",status=400,body={"keyId":read["id"],"expiresIn":None})

    cli=browser()
    def keyed(endpoint, token=read["key"], **kwargs):
        return request(cli,endpoint,headers={"Authorization":"Bearer "+token},origin=False,**kwargs)
    identity=keyed(path)
    assert identity=={"organization_id":organization_id,"user_id":"api-key:"+read["id"]}
    assert keyed(path+"/connections")==[] and keyed(path+"/queries")==[]
    foreign=request(outsider,AUTH+"list")[0]["id"]
    keyed(f"/api/v1/organizations/{foreign}",status=403)
    keyed(path,token="pgd_"+"A"*64,status=401)
    request(cli,path,status=401,origin=False,headers={"Authorization":"Basic invalid"})
    request(cli,path,status=401,origin=False,headers={"x-api-key":read["key"]})
    request(cli,path,status=403,headers={"Authorization":"Bearer "+read["key"]})
    # Invalid explicit credentials cannot borrow an owner's browser session.
    request(owner,path,status=401,origin=False,headers={"Authorization":"Bearer pgd_"+"A"*64})
    request(owner,KEYS+"list?organizationId="+organization_id,status=401,headers={"Authorization":"Bearer "+read["key"]})
    keyed(KEYS+"list?organizationId="+organization_id,status=401)
    request(cli,KEYS+"list?organizationId="+organization_id,status=401,origin=False,headers={"x-api-key":read["key"]})
    keyed("/api/auth/organization/list",status=401)
    fixture="postgresql://pgderive_fixture:local_fixture@source-db:5432/pgderive_fixture"
    connection_body={"name":"API key fixture","dsn":fixture}
    keyed(path+"/connections",status=403,body=connection_body)
    request(owner,path+"/connections",status=403,body=connection_body,origin=False,headers={"Authorization":"Bearer "+read["key"]})
    request(owner,path+"/connections",status=403,body=connection_body,origin=False,headers={"x-pgderive-auth-method":"api-key"})
    connection=keyed(path+"/connections",token=write["key"],status=201,body=connection_body)
    connection_path=f"{path}/connections/{connection['id']}"
    assert keyed(connection_path)["id"]==connection["id"]
    assert keyed(connection_path+"/publications")==["pgderive_demo"]
    query=keyed(path+"/queries",token=write["key"],status=202,body={"name":"API totals","connection_id":connection["id"],"publication":"pgderive_demo","sql":"SELECT product_id,sum(amount) AS total FROM public.orders GROUP BY product_id"})
    assert query["created_by"]=="api-key:"+write["id"]
    query_path=f"{path}/queries/{query['id']}"
    def running():
        current=keyed(query_path)
        assert current["state"]!="failed",current
        return current["state"]=="running"
    eventually(running,"API-key query provisioning")
    assert keyed(query_path+"/results")["rows"]==[{"product_id":"1","total":"100"}]
    current=keyed(query_path)
    keyed(query_path+"/actions",status=403,body={"action":"delete","generation":current["generation"]})
    keyed(query_path+"/actions",token=write["key"],status=202,body={"action":"delete","generation":current["generation"]})
    eventually(lambda:not keyed(path+"/queries"),"API-key query deletion")
    keyed(connection_path+"/delete",token=write["key"],body={"revision":connection["revision"]})

    # A member cannot manage keys. Admin-created keys belong to the organization,
    # so removing their creator does not silently break automation.
    admin=browser()
    admin_id=register(admin,"key-admin-"+suffix)
    email="key-admin-"+suffix+"@example.com"
    invite=request(owner,AUTH+"invite-member",body={"organizationId":organization_id,"email":email,"role":"member"})
    verify(admin,email,f"http://localhost:{os.environ['PGDERIVE_HTTP_PORT']}/invitations/"+invite["id"])
    member=request(admin,AUTH+"accept-invitation",body={"invitationId":invite["id"]})["member"]
    request(admin,KEYS+"create",status=403,body=create)
    request(admin,KEYS+"list?organizationId="+organization_id,status=403)
    request(admin,KEYS+"delete",status=403,body={"keyId":read["id"]})
    request(owner,AUTH+"update-member-role",body={"organizationId":organization_id,"memberId":member["id"],"role":"admin"})
    delegated=request(admin,KEYS+"create",body={**create,"name":"Organization-owned automation"})
    request(owner,AUTH+"remove-member",body={"organizationId":organization_id,"memberIdOrEmail":member["id"]})
    request(admin,KEYS+"list?organizationId="+organization_id,status=403)
    assert keyed(path,token=delegated["key"])["organization_id"]==organization_id
    request(admin,path,status=403)
    assert member["userId"]==admin_id

    request(owner,KEYS+"update",body={"keyId":delegated["id"],"enabled":False})
    keyed(path,token=delegated["key"],status=401)
    request(owner,KEYS+"update",body={"keyId":delegated["id"],"enabled":True})
    keyed(path,token=delegated["key"])
    auth_sql(f'''UPDATE apikey SET "rateLimitMax"=1,"requestCount"=0,"lastRequest"=NULL WHERE id='{delegated["id"]}' ''')
    keyed(path,token=delegated["key"])
    keyed(path,token=delegated["key"],status=429)
    request(owner,KEYS+"delete",body={"keyId":delegated["id"]})
    keyed(path,token=delegated["key"],status=401)
    # Rotation: an independently created replacement keeps working after revoke.
    request(owner,KEYS+"delete",body={"keyId":read["id"]})
    keyed(path,status=401)
    assert keyed(path,token=write["key"])["organization_id"]==organization_id
    last_use=request(owner,KEYS+"get?id="+write["id"]+"&configId=organization-write")
    assert last_use["lastRequest"]
    auth_sql(f'''UPDATE apikey SET "expiresAt"=now()-interval '1 minute' WHERE id='{write["id"]}' ''')
    keyed(path,token=write["key"],status=401)
    assert request(owner,KEYS+"list?organizationId="+organization_id)["total"]==0
    logs=subprocess.check_output(["docker","logs",os.environ["PGDERIVE_TEST_AUTH_SERVICE_CONTAINER"]],stderr=subprocess.STDOUT).decode()
    assert all(secret not in logs for secret in [read["key"],write["key"],delegated["key"]]),"Raw API keys must not appear in auth logs"
    print("Verified hashed organization-owned API keys, one-time disclosure, cookie-only administration, scoped Bearer reads/writes and real query lifecycle, tenant isolation, anti-spoofing, revocation/rotation, expiry, disabled keys, creator removal and rate limits.")
