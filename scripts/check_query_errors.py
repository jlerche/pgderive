"""Error API contract through real engine validation; no diagnostic mocks."""
from control_plane_http import request


def check_query_errors(owner, org_path, connection_id):
    endpoint=org_path+"/queries"
    draft={"connection_id":connection_id,"name":"Rejected query fixture","publication":"pgderive_demo","sql":"SELECT missing_column FROM public.orders"}
    before=request(owner,endpoint)
    rejected=request(owner,endpoint,status=422,body=draft)
    error=rejected["diagnostic"]
    assert error["category"]=="query" and error["code"]=="query_rejected",rejected
    assert error["position"] is None, "Compiler rejections must not invent locations"
    assert error["guidance"] and error["documentation"]=="/support/sql"
    sql="/* 🐘 */ SELECT id FROM public.orders TABLESAMPLE SYSTEM (10)"
    located=request(owner,endpoint,status=422,body={**draft,"sql":sql})["diagnostic"]
    assert located["category"]=="query" and located["position"]==sql.index("SYSTEM")+1,located
    assert located["end_position"]==located["position"]+len("SYSTEM"),located
    assert [q["id"] for q in request(owner,endpoint)]==[q["id"] for q in before],"Rejected SQL must not persist a query"
    setup=request(owner,endpoint,status=422,body={**draft,"publication":"missing_publication","sql":"SELECT id FROM public.orders"})
    assert setup["diagnostic"]["category"]=="source_setup",setup
    check_runtime_query_errors(owner, org_path)
    print("Verified categorized preflight/setup errors, no fabricated compiler locations, support-contract links and no persisted rejected queries.")


def check_runtime_query_errors(owner, org_path):
    import uuid
    name="diagnostic_"+uuid.uuid4().hex[:12]
    diagnostic_source(f"CREATE ROLE {name} LOGIN REPLICATION PASSWORD '{name}'; CREATE SCHEMA {name}; CREATE TABLE {name}.rows(id bigint PRIMARY KEY); ALTER TABLE {name}.rows REPLICA IDENTITY FULL; INSERT INTO {name}.rows VALUES(1); GRANT USAGE ON SCHEMA {name} TO {name}; GRANT SELECT ON {name}.rows TO {name}; CREATE PUBLICATION {name} FOR TABLE {name}.rows")
    connections=org_path+"/connections"
    connection=request(owner,connections,status=201,body={"name":"Runtime diagnostic fixture","dsn":f"postgresql://{name}:{name}@source-db:5432/pgderive_fixture"})
    query=request(owner,org_path+"/queries",status=202,body={"name":"Runtime diagnostic fixture","connection_id":connection["id"],"publication":name,"sql":f"SELECT id FROM {name}.rows"})
    verify_runtime_query_errors(owner,org_path,{"name":name,"connection":connection,"query":query})


def verify_runtime_query_errors(owner, org_path, fixture):
    from control_plane_http import eventually
    name,connection,query=fixture["name"],fixture["connection"],fixture["query"]
    connections=org_path+"/connections"
    detail=org_path+"/queries/"+str(query["id"])
    eventually(lambda: request(owner,detail)["state"]=="failed","real source permission failure")
    failed=request(owner,detail)
    diagnostic=failed["error_diagnostic"]
    assert diagnostic["category"]=="permissions" and diagnostic["sqlstate"]=="42501",failed
    assert diagnostic["position"] is None and diagnostic["guidance"]
    assert name not in diagnostic["message"],"Runtime message must not echo source internals"
    diagnostic_source(f"GRANT CREATE ON DATABASE pgderive_fixture TO {name}")
    request(owner,detail+"/actions",status=202,body={"action":"retry","generation":failed["generation"]})
    assert request(owner,detail)["error_diagnostic"] is None
    eventually(lambda: request(owner,detail)["state"]=="running","diagnostic cleared after recovery")
    recovered=request(owner,detail)
    assert recovered["error"] is None and recovered["error_diagnostic"] is None
    request(owner,detail+"/actions",status=202,body={"action":"delete","generation":recovered["generation"]})
    eventually(lambda: all(q["id"]!=query["id"] for q in request(owner,org_path+"/queries")),"diagnostic fixture query cleanup")
    saved=request(owner,connections+"/"+str(connection["id"]))
    request(owner,connections+"/"+str(connection["id"])+"/delete",body={"revision":saved["revision"]})
    diagnostic_source(f"DROP PUBLICATION {name}; DROP SCHEMA {name} CASCADE; DROP OWNED BY {name}; DROP ROLE {name}")
    print("Verified persisted real worker permission diagnostic, sanitized SQLSTATE/guidance, clear-on-retry/recovery and isolated fixture cleanup.")


def diagnostic_source(sql):
    import os
    import subprocess
    subprocess.check_call(["docker","exec",os.environ["PGDERIVE_TEST_SOURCE_CONTAINER"],"psql","-U","postgres","-d","pgderive_fixture","-v","ON_ERROR_STOP=1","-c",sql],stdout=subprocess.DEVNULL)
