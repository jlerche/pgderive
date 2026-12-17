#!/usr/bin/env python3
"""Exercise the real Better Auth, Envoy and Axum stack over HTTP."""

import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
import uuid
from datetime import datetime
from control_plane_http import browser, request, register, eventually
from check_organizations import check_organizations
from check_api_keys import check_api_keys
from check_auth_recovery import check_auth_recovery
from check_query_errors import check_query_errors


def other_connections(outsider, suffix):
    organization = request(
        outsider, "/api/auth/organization/create",
        body={"name": "Other organization", "slug": f"other-{suffix}"},
    )
    return f"/api/v1/organizations/{organization['id']}/connections"


def check_connections(owner, outsider, path, other, owner_headers):
    own = path + "/connections"
    fixture = "postgresql://pgderive_fixture:local_fixture@control-db:5432/pgderive_fixture"
    item = {"name": "Local fixture", "dsn": fixture}
    request(owner, own, status=400, body={**item, "dsn": "file:///invalid"})
    request(owner, own, status=403, body=item, headers={"Origin": "https://example.com"})
    saved = request(owner, own, status=201, body=item)
    assert saved["name"] == item["name"] and saved["status"] == "ready", saved
    assert saved["endpoint"] == {"host":"control-db","port":5432,"database":"pgderive_fixture","user":"pgderive_fixture","transport":"unencrypted"}, saved
    assert saved["checked_at"] and saved["diagnostics_at"], saved
    assert saved["diagnostics"]["postgres_version"], saved
    assert "dsn" not in saved and "local_fixture" not in json.dumps(saved), saved
    assert [row["id"] for row in request(owner, own)] == [saved["id"]]
    assert request(owner, f"{own}/{saved['id']}")["endpoint"] == saved["endpoint"]
    request(outsider, f"{own}/{saved['id']}", status=403, headers=owner_headers)
    request(outsider, f"{other}/{saved['id']}", status=404)
    assert request(owner, f"{own}/{saved['id']}/slots") == {"available":True,"slots":[]}
    request(owner, own, status=422, body={**item, "dsn": fixture.replace("local_fixture", "wrong")})
    assert [row["id"] for row in request(owner, own)] == [saved["id"]], "Failed onboarding must not save a connection"

    check_connection_edits(owner, outsider, own, other, fixture, owner_headers)
    partial = check_partial_metadata(owner, own)
    check_sources(owner, outsider, path, other, owner_headers)
    eventually(lambda: request(owner, f"{own}/{partial['id']}")["diagnostics"], "metadata recovery")
    request(outsider, own, status=403, headers=owner_headers)
    assert all(row["id"] != saved["id"] for row in request(outsider, other))


def control_sql(sql):
    return subprocess.check_output(["docker","exec","-i",os.environ["PGDERIVE_TEST_CONTROL_CONTAINER"],"psql","-U","pgderive_control","-d","pgderive_control","-At","-v","ON_ERROR_STOP=1"],input=sql.encode()).decode().strip()


def check_credential_rotation(owner, outsider, path, other, owner_headers):
    suffix=uuid.uuid4().hex[:12]
    role="rotation_"+suffix
    old="old_"+suffix
    new="new_"+suffix+"@:/?#% secret"
    source_sql(f"CREATE ROLE {role} LOGIN REPLICATION PASSWORD '{old}'; GRANT pgderive_fixture TO {role}")
    dsn=f"postgresql://{role}:{old}@source-db:5432/pgderive_fixture"
    conn=request(owner,path+"/connections",status=201,body={"name":"Rotation fixture","dsn":dsn})
    endpoint=f"{path}/connections/{conn['id']}"
    rotate=endpoint+"/credentials"
    payload={"password":new,"revision":conn["revision"]}
    request(browser(),rotate,status=401,body=payload)
    request(outsider,rotate,status=403,body=payload,headers=owner_headers)
    request(outsider,f"{other}/{conn['id']}/credentials",status=404,body=payload)
    request(owner,rotate,status=403,body=payload,headers={"Origin":"https://example.com"})
    request(owner,rotate,status=400,body={**payload,"password":""})
    request(owner,rotate,status=400,body={**payload,"password":"x"*1025})
    request(owner,rotate,status=422,body={**payload,"dsn":dsn})
    request(owner,rotate,status=409,body={**payload,"revision":0})
    request(owner,rotate,status=422,body=payload)
    assert request(owner,endpoint)["revision"]==conn["revision"]
    query={"connection_id":conn["id"],"name":"Rotation totals","publication":"pgderive_demo","sql":"SELECT product_id,sum(amount) AS total FROM public.orders GROUP BY product_id"}
    active=request(owner,path+"/queries",status=202,body=query)
    paused=request(owner,path+"/queries",status=202,body={**query,"name":"Paused rotation totals"})
    active_path=f"{path}/queries/{active['id']}"
    paused_path=f"{path}/queries/{paused['id']}"
    def running(url):
        value=request(owner,url)
        assert value["state"]!="failed",value
        return value if value["state"]=="running" else None
    before=eventually(lambda:running(active_path),"rotation initial worker")
    settled=eventually(lambda:running(paused_path),"rotation second worker")
    # An active restart must drain before another generation can start.
    worker=os.environ["PGDERIVE_TEST_WORKER_CONTAINER"]
    subprocess.check_call(["docker","stop",worker],stdout=subprocess.DEVNULL)
    request(owner,active_path+"/actions",status=202,body={"action":"restart","generation":before["generation"]})
    request(owner,rotate,status=409,body=payload)
    subprocess.check_call(["docker","start",worker],stdout=subprocess.DEVNULL)
    before=eventually(lambda:running(active_path),"rotation after pending operation")
    request(owner,rotate,status=422,body={**payload,"password":"invalid-rotation-password"})
    assert request(owner,active_path)["generation"]==before["generation"]
    assert request(owner,active_path)["state"]=="running"
    assert request(owner,endpoint)["revision"]==conn["revision"]
    sample=request(owner,active_path+"/results")
    frozen=request(owner,paused_path+"/results")
    frozen_generation=request(owner,paused_path)["generation"]
    saved_cipher=control_sql(f"SELECT encode(credential,'hex') FROM connections WHERE id={conn['id']}")
    assert old.encode().hex() not in saved_cipher and len(saved_cipher)>58
    assert control_sql("SELECT count(*) FROM information_schema.columns WHERE table_name='connections' AND column_name='dsn'")=="0"
    source_sql(f"ALTER ROLE {role} PASSWORD '{new}'")
    request(owner,paused_path+"/actions",status=202,body={"action":"pause","generation":settled["generation"]})
    assert request(owner,paused_path)["state"]=="pausing"
    rotated=request(owner,rotate,body=payload)
    eventually(lambda:request(owner,paused_path)["state"]=="paused","rotation repairs pending pause")
    assert rotated["revision"]==conn["revision"]+1 and rotated["endpoint"]==conn["endpoint"]
    assert rotated["credentials_updated_at"]!=conn["credentials_updated_at"]
    assert new not in json.dumps(rotated) and "credential" not in rotated
    request(owner,rotate,status=409,body=payload)
    after=eventually(lambda:running(active_path),"password rotation resumes active query")
    assert after["generation"]==before["generation"]+1
    assert after["operational"]["slot_name"]==before["operational"]["slot_name"]
    assert request(owner,active_path+"/results")["end_lsn"]==sample["end_lsn"],"Rotation must resume, not bootstrap"
    assert request(owner,paused_path)["state"]=="paused" and request(owner,paused_path)["generation"]==frozen_generation
    assert request(owner,paused_path+"/results")["end_lsn"]==frozen["end_lsn"]
    product=int(uuid.uuid4().hex[:10],16)
    source_sql(f"INSERT INTO public.orders VALUES ({product},{product},315)")
    expected={"product_id":str(product),"total":"315"}
    eventually(lambda:expected in request(owner,active_path+"/results")["rows"],"CDC with rotated password")
    request(owner,paused_path+"/actions",status=202,body={"action":"resume","generation":frozen_generation})
    eventually(lambda:running(paused_path),"paused query resumes with new password")
    eventually(lambda:expected in request(owner,paused_path+"/results")["rows"],"paused rotation catch-up")
    subprocess.check_call(["docker","restart",worker],stdout=subprocess.DEVNULL)
    eventually(lambda:running(active_path),"rotated password survives worker restart")
    eventually(lambda:running(paused_path),"rotated paused password survives restart")
    for url in [active_path,paused_path]:
        current=request(owner,url)
        request(owner,url+"/actions",status=202,body={"action":"delete","generation":current["generation"]})
    eventually(lambda:all(q["id"] not in [active["id"],paused["id"]] for q in request(owner,path+"/queries")),"rotation fixture cleanup")
    # Altering authenticated ciphertext fails closed, without exposing plaintext.
    fresh_cipher=control_sql(f"SELECT encode(credential,'hex') FROM connections WHERE id={conn['id']}")
    assert fresh_cipher!=saved_cipher
    control_sql(f"UPDATE connections SET credential=set_byte(credential,15,get_byte(credential,15)#1) WHERE id={conn['id']}")
    request(owner,endpoint+"/sources",status=500)
    api=os.environ["PGDERIVE_TEST_API_CONTAINER"]
    rejected=subprocess.run(["docker","exec",api,"/usr/local/bin/pgderive-api"],capture_output=True,timeout=15)
    assert rejected.returncode!=0 and b"credential authentication failed" in rejected.stderr
    missing=subprocess.run(["docker","exec","-e","PGDERIVE_CREDENTIAL_KEY_FILE=/unavailable-key",api,"/usr/local/bin/pgderive-api"],capture_output=True,timeout=15)
    assert missing.returncode!=0 and b"cannot open credential key file" in missing.stderr
    control_sql(f"UPDATE connections SET credential=decode('{fresh_cipher}','hex') WHERE id={conn['id']}")
    assert request(owner,endpoint+"/sources")["tables"]
    request(owner,endpoint+"/delete",body={"revision":rotated["revision"]})
    source_sql(f"DELETE FROM public.orders WHERE id={product}; DROP OWNED BY {role}; DROP ROLE {role}")
    print("Verified encrypted storage, tamper rejection, scoped password rotation, generation fencing, durable slot/progress preservation, paused-query resume, CDC and worker restart with rotated credentials.")


def check_sources(owner, outsider, org_path, other, owner_headers):
    fixture="postgresql://pgderive_fixture:local_fixture@source-db:5432/pgderive_fixture"
    connection=request(owner,org_path+"/connections",status=201,body={"name":"Discovery fixture","dsn":fixture})
    endpoint=f"{org_path}/connections/{connection['id']}/sources"
    request(browser(),endpoint,status=401)
    request(outsider,endpoint,status=403,headers=owner_headers)
    request(outsider,f"{other}/{connection['id']}/sources",status=404)
    request(owner,endpoint+"?q="+"x"*257,status=400)
    catalog=request(owner,endpoint)
    assert catalog["database"] == "pgderive_fixture" and catalog["observed_at"]
    assert all(not t["schema"].startswith("pgderive_query_") for t in catalog["tables"]), "Engine-owned metadata must not be enumerated across tenants"
    assert "local_fixture" not in json.dumps(catalog) and "dsn" not in catalog,catalog
    orders=next(t for t in catalog["tables"] if t["schema"]=="public" and t["name"]=="orders")
    assert orders["replica_identity"] == "f" and orders["column_count"]==3,orders
    assert [c["name"] for c in orders["columns"]]==["id","product_id","amount"],orders
    assert "pgderive_demo" in [p["name"] for p in orders["publications"]]
    scope=request(owner,endpoint+"?publication=pgderive_demo")
    assert all(any(p["name"]=="pgderive_demo" for p in t["publications"]) for t in scope["tables"])
    schema="discovery_"+uuid.uuid4().hex[:12]
    # The semicolon and quote are part of a real table identifier, not SQL text.
    source_sql(f'CREATE SCHEMA {schema}; CREATE TABLE {schema}."odd""; DROP TABLE public.orders; --"(id bigint, amount numeric); CREATE TABLE {schema}.private_table(id bigint); CREATE UNLOGGED TABLE {schema}.scratch(id bigint); GRANT USAGE ON SCHEMA {schema} TO pgderive_fixture; GRANT SELECT ON {schema}."odd""; DROP TABLE public.orders; --",{schema}.scratch TO pgderive_fixture')
    discovered=request(owner,endpoint+"?q="+schema)
    assert {t["name"] for t in discovered["tables"]} == {'odd"; DROP TABLE public.orders; --',"scratch"},discovered
    selected=[t for t in discovered["tables"] if t["name"].startswith("odd")]
    assert selected[0]["replica_identity"] == "d",selected
    publication=schema+"_source"
    # Execute the exact production UI generator output through PostgreSQL.
    node="import {publicationSetup} from './apps/dashboard/src/publication-setup.js'; let input=''; for await(const chunk of process.stdin) input+=chunk; const p=JSON.parse(input); process.stdout.write(JSON.stringify(publicationSetup(p.name,p.tables,p.existing)));"
    plan=json.loads(subprocess.check_output(["node","--input-type=module","-e",node],input=json.dumps({"name":publication,"tables":selected,"existing":[p["name"] for p in discovered["publications"]]}),text=True))
    assert plan.get("sql"),plan
    source_sql(plan["sql"])
    refreshed=request(owner,endpoint+"?publication="+publication)
    assert len(refreshed["tables"])==1 and refreshed["tables"][0]["replica_identity"]=="f",refreshed
    settings=next(p for p in refreshed["publications"] if p["name"]==publication)
    assert all(settings[k] for k in ["insert","update","delete","truncate"]),settings
    assert not settings["all_tables"] and not settings["schema_scope"] and not settings["filtered_tables"],settings
    source_sql(f'CREATE PUBLICATION {schema}_filtered FOR TABLE {schema}."odd""; DROP TABLE public.orders; --" WHERE (id > 0)')
    filtered=request(owner,endpoint+"?publication="+schema+"_filtered")
    assert next(p for p in filtered["publications"] if p["name"]==schema+"_filtered")["filtered_tables"]
    assert any(p["row_filter"] for p in filtered["tables"][0]["publications"]),filtered
    # Generated DDL must never have interpreted the identifier as a DROP command.
    source_sql("DO $$ BEGIN IF (SELECT count(*) FROM public.orders)<>1 THEN RAISE EXCEPTION 'source fixture changed'; END IF; END $$")
    source_sql(f"DROP PUBLICATION {publication},{schema}_filtered; DROP SCHEMA {schema} CASCADE")
    assert request(owner,endpoint+"?q="+schema)["tables"]==[]
    request(owner,f"{org_path}/connections/{connection['id']}/delete",body={"revision":connection["revision"]})
    print("Verified scoped source discovery, source permissions, hidden engine schemas, publication filtering, and execution of production-generated quoted setup SQL.")


def check_tls(owner, connections, org_path):
    source="postgresql://pgderive_fixture:local_fixture@tls-source-db:5432/pgderive_fixture"
    for dsn in [source+"?sslmode=disable",source.replace("tls-source-db","tls-wrong-host")+"?sslmode=verify-full",source.replace("tls-source-db","tls-untrusted-db")+"?sslmode=verify-full",source.replace("tls-source-db","source-db")+"?sslmode=verify-full"]:
        request(owner,connections,status=422,body={"name":"TLS rejection fixture","dsn":dsn})
    request(owner,connections,status=400,body={"name":"Unverified mode","dsn":source+"?sslmode=require"})
    connection=request(owner,connections,status=201,body={"name":"Verified TLS source","dsn":source+"?sslmode=verify-full"})
    assert connection["endpoint"]["transport"] == "TLS (verified)",connection
    def tls_sql(sql, *, database="pgderive_fixture"):
        return subprocess.check_output(["docker","exec",os.environ["PGDERIVE_TEST_TLS_SOURCE_CONTAINER"],"psql","-U","postgres","-d",database,"-Atc",sql],text=True,timeout=10).strip()
    # Keep a catalog lock held after the HTTP timeout. An owned driver must
    # close its socket rather than leave the publication query waiting forever.
    command=["docker","exec","-i",os.environ["PGDERIVE_TEST_TLS_SOURCE_CONTAINER"],"psql","-U","postgres","-d","pgderive_fixture","-At","-v","ON_ERROR_STOP=1"]
    holder=subprocess.Popen(command,stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
    try:
        holder.stdin.write("BEGIN; LOCK TABLE pg_catalog.pg_publication IN ACCESS EXCLUSIVE MODE; SELECT 'tls-lock-ready';\n")
        holder.stdin.flush()
        while holder.stdout.readline().strip() != "tls-lock-ready":
            assert holder.poll() is None, "catalog lock fixture failed"
        request(owner,f"{connections}/{connection['id']}/publications",status=502)
        deadline=time.monotonic()+2
        # A new session in the fixture database can itself need the locked
        # catalog during startup. Observe that database from the maintenance DB.
        cutoff = tls_sql("SELECT clock_timestamp()", database="postgres")
        blocked = ("SELECT count(*) FROM pg_stat_activity WHERE datname='pgderive_fixture' "
                   "AND usename='pgderive_fixture' AND wait_event_type='Lock' "
                   f"AND coalesce(query_start,backend_start) <= '{cutoff}'::timestamptz")
        while tls_sql(blocked, database="postgres") != "0":
            assert time.monotonic()<deadline,"timed-out publication query retained its transport"
            time.sleep(.1)
    finally:
        holder.communicate("ROLLBACK;\n\\q\n",timeout=10)
    assert holder.returncode == 0, "catalog lock cleanup failed"
    publications=request(owner,f"{connections}/{connection['id']}/publications")
    assert "pgderive_demo" in publications,publications
    assert request(owner,f"{connections}/{connection['id']}/sources?publication=pgderive_demo")["tables"], "TLS source discovery"
    query=request(owner,org_path+"/queries",status=202,body={"name":"TLS totals","connection_id":connection["id"],"publication":"pgderive_demo","sql":"SELECT product_id, sum(amount) AS total FROM public.orders GROUP BY product_id"})
    detail=f"{org_path}/queries/{query['id']}"
    eventually(lambda: request(owner,detail)["state"] == "running", "TLS SQL/bootstrap/replication")
    assert request(owner,detail+"/results")["ready"]
    assert request(owner,f"{connections}/{connection['id']}/slots")["available"]
    encrypted=json.loads(tls_sql("SELECT json_agg(json_build_object('kind',a.backend_type,'ssl',s.ssl)) FROM pg_stat_activity a JOIN pg_stat_ssl s USING(pid) WHERE a.usename='pgderive_fixture'"))
    assert encrypted and all(c["ssl"] for c in encrypted) and any(c["kind"]=="walsender" for c in encrypted),encrypted
    product=int(uuid.uuid4().hex[:10],16)
    tls_sql(f"INSERT INTO public.orders VALUES ({product},{product},7)")
    eventually(lambda: {"product_id":str(product),"total":"7"} in request(owner,detail+"/results")["rows"], "CDC over verified TLS")
    current=request(owner,detail)
    slot=current["operational"]["slot_name"]
    request(owner,detail+"/actions",status=202,body={"action":"restart","generation":current["generation"]})
    eventually(lambda: request(owner,detail)["state"]=="running", "TLS restart")
    assert request(owner,detail)["operational"]["slot_name"]==slot
    current=request(owner,detail)
    request(owner,detail+"/rebuild",status=202,body={"name":"TLS rebuilt","sql":current["sql"],"generation":current["generation"]})
    eventually(lambda: request(owner,detail)["state"]=="running", "TLS rebuild")
    current=request(owner,detail)
    request(owner,detail+"/actions",status=202,body={"action":"delete","generation":current["generation"]})
    eventually(lambda: all(q["id"] != query["id"] for q in request(owner,org_path+"/queries")), "TLS removal")
    request(owner,f"{connections}/{connection['id']}/delete",body={"revision":connection["revision"]})
    tls_sql(f"DELETE FROM public.orders WHERE id={product}")
    print("Verified TLS onboarding, SQL validation, result reads, CDC, restart/rebuild/removal, and rejection of wrong CA, wrong hostname, plaintext and downgrade.")


def check_connection_edits(owner, outsider, own, other, fixture, owner_headers):
    connection = request(owner,own,status=201,body={"name":"Connection edit fixture","dsn":fixture})
    detail = f"{own}/{connection['id']}"
    edit = {"name":"Renamed fixture","revision":connection["revision"]}
    request(browser(),detail,status=401,body=edit)
    request(outsider,detail,status=403,body=edit,headers=owner_headers)
    request(outsider,f"{other}/{connection['id']}",status=404,body=edit)
    request(owner,detail,status=403,body=edit,headers={"Origin":"https://example.com"})
    request(owner,detail,status=400,body={**edit,"name":" "})
    request(owner,detail,status=400,body={**edit,"dsn":"invalid"})
    request(owner,detail,status=422,body={**edit,"dsn":fixture.replace("local_fixture","wrong")})
    assert request(owner,detail)["revision"] == connection["revision"]
    changed = request(owner,detail,body=edit)
    assert changed["name"] == edit["name"] and changed["revision"] == connection["revision"]+1,changed
    assert changed["endpoint"] == connection["endpoint"] and changed["query_count"] == 0
    request(owner,detail,status=409,body=edit)
    changed = request(owner,detail,body={"name":"New URL fixture","dsn":fixture+"?application_name=replaced","revision":changed["revision"]})
    assert changed["status"] == "ready" and "replaced" not in json.dumps(changed),changed
    remove = {"revision":changed["revision"]}
    request(browser(),detail+"/delete",status=401,body=remove)
    request(outsider,f"{other}/{connection['id']}/delete",status=404,body=remove)
    request(owner,detail+"/delete",status=403,body=remove,headers={"Origin":"https://example.com"})
    request(owner,detail+"/delete",status=409,body={"revision":connection["revision"]})
    assert request(owner,detail+"/delete",body=remove) == {"deleted":True}
    request(owner,detail,status=404)
    request(owner,detail,status=404,body={"name":"Gone","revision":changed["revision"]})
    assert all(c["id"] != connection["id"] for c in request(owner,own))
    print("Verified connection rename, automatic replacement checks, revisions, tenant isolation, and deletion.")


def source_sql(sql):
    return subprocess.check_output(
        ["psql", "-h", "127.0.0.1", "-p", os.environ["PGDERIVE_TEST_SOURCE_PORT"],
         "-U", "postgres", "-d", "pgderive_fixture", "-v", "ON_ERROR_STOP=1", "-Atc", sql],
        env={**os.environ, "PGPASSWORD": "local_source"}, text=True, timeout=15,
    )


def check_partial_metadata(owner, endpoint):
    container = os.environ["PGDERIVE_TEST_SOURCE_CONTAINER"]
    # This isolated source fixture has no query workers yet. Hold only the
    # publication catalog briefly; source/application rows are never changed.
    locker = subprocess.Popen(["docker", "exec", container, "psql", "-U", "postgres", "-d", "pgderive_fixture",
                               "-v", "ON_ERROR_STOP=1", "-Atc",
                               "BEGIN; LOCK TABLE pg_catalog.pg_publication IN ACCESS EXCLUSIVE MODE; SELECT pg_sleep(4); COMMIT"],
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        locked = False
        for _ in range(20):
            locked = source_sql("SELECT EXISTS(SELECT 1 FROM pg_locks WHERE relation='pg_catalog.pg_publication'::regclass AND mode='AccessExclusiveLock' AND granted)").strip() == "t"
            if locked:
                break
            time.sleep(0.05)
        assert locked, "Publication catalog lock did not become ready"
        saved = request(owner, endpoint, status=201, body={
            "name":"Partial metadata source", "dsn":"postgresql://pgderive_fixture:local_fixture@source-db:5432/pgderive_fixture",
        })
        assert saved["status"] == "ready" and saved["diagnostics"] is None, saved
        assert saved["checked_at"] and saved["diagnostics_at"] is None, saved
        return saved
    finally:
        output, error = locker.communicate(timeout=10)
        if locker.returncode:
            raise AssertionError(f"Metadata lock fixture failed: {output} {error}")


QUERY_SOURCE = "postgresql://pgderive_fixture:local_fixture@source-db:5432/pgderive_fixture"


def connect_query_source(owner, path):
    return request(owner, path + "/connections", status=201,
                   body={"name": "Maintained source", "dsn": QUERY_SOURCE})


def query_definition(connection):
    return {"connection_id": connection["id"], "name": "Product totals",
            "publication": "pgderive_demo",
            "sql": "SELECT product_id, sum(amount) AS total FROM public.orders GROUP BY product_id"}


def check_queries(owner, outsider, path, other, owner_headers):
    own = path + "/queries"
    foreign = other.removesuffix("/connections") + "/queries"
    connection = connect_query_source(owner, path)
    assert connection["diagnostics"]["wal_level"] == "logical", connection
    assert connection["diagnostics"]["direct_replication_role"], connection
    assert connection["diagnostics"]["can_create_schema"] and connection["diagnostics"]["can_inspect_identity"], connection
    assert connection["diagnostics"]["publications"] == ["pgderive_demo"], connection
    publications = f"{path}/connections/{connection['id']}/publications"
    assert request(owner, publications) == ["pgderive_demo"]
    request(outsider, publications, status=403, headers=owner_headers)
    other_publications = f"{other}/{connection['id']}/publications"
    request(outsider, other_publications, status=404)
    query = query_definition(connection)
    assert request(owner, own) == []
    request(owner, own, status=400, body={**query, "sql": " "})
    request(owner, own, status=400, body={**query, "publication": ""})
    request(owner, own, status=403, body=query, headers={"Origin": "https://example.com"})
    request(outsider, own, status=403, body=query, headers=owner_headers)
    request(outsider, foreign, status=404, body=query)
    for sql in ("SELECT missing FROM public.orders", "DELETE FROM public.orders",
                "SELECT id AS x, product_id AS x FROM public.orders",
                "SELECT * FROM public.orders FOR UPDATE"):
        request(owner, own, status=422, body={**query, "sql": sql})
    request(owner, own, status=422, body={**query, "publication": "missing_publication"})
    restricted = request(owner, path + "/connections", status=201, body={
        "name": "Restricted source", "dsn": QUERY_SOURCE.replace("pgderive_fixture:local_fixture@", "pgderive_restricted:local_restricted@"),
    })
    request(owner, own, status=422, body={**query, "connection_id": restricted["id"]})
    assert request(owner, own) == [], "Invalid requests must not create queries"
    saved = request(owner, own, status=202, body=query)
    assert all(saved[key] == value for key, value in query.items()), saved
    assert saved["connection_endpoint"] == connection["endpoint"], saved
    assert "dsn" not in saved and "local_fixture" not in json.dumps(saved), saved
    listed = request(owner,own)
    assert listed[0]["connection_endpoint"] == connection["endpoint"], listed
    assert "local_fixture" not in json.dumps(listed), listed
    assert saved["state"] == "provisioning" and saved["operational"] is None, saved
    assert saved["created_at"] and saved["created_by"] == owner_headers["x-pgderive-user-id"], saved
    assert saved["destination_table"] == f"pgderive_query_{saved['id']}.results", saved
    connection_detail = f"{path}/connections/{connection['id']}"
    assigned = request(owner,connection_detail)
    assert assigned["query_count"] == 1, assigned
    request(owner,connection_detail+"/delete",status=409,body={"revision":assigned["revision"]})
    request(owner,connection_detail,status=409,body={"name":"Cannot retarget","dsn":QUERY_SOURCE,"revision":assigned["revision"]})
    renamed = request(owner,connection_detail,body={"name":"Renamed maintained source","revision":assigned["revision"]})
    assert renamed["query_count"] == 1
    detail = f"{own}/{saved['id']}"
    assert request(owner,detail)["connection_name"] == renamed["name"]
    results = detail + "/results"
    assert request(owner, detail)["id"] == saved["id"]
    request(outsider, detail, status=403, headers=owner_headers)
    request(outsider, results, status=403, headers=owner_headers)
    request(outsider, f"{foreign}/{saved['id']}", status=404)
    request(outsider, f"{foreign}/{saved['id']}/results", status=404)
    assert request(outsider, foreign) == []

    def running():
        state = request(owner, detail)
        assert state["state"] != "failed", state
        return state["state"] == "running"
    eventually(running, "worker bootstrap")
    def observation():
        state = request(owner, detail)
        return state["operational"] if state["operational"] and state["operational"]["ready_at_observation"] else None
    observed = eventually(observation, "engine readiness observation")
    assert observed["heartbeat_recent"] and observed["owner_live"] and observed["fence_current"], observed
    assert observed["slot_active"] and observed["retained_wal_bytes"] is not None, observed
    assert observed["wal_distance_bytes"] is not None and observed["source_observed_at"], observed
    assert "registration" not in observed and "diagnostics" not in observed, observed
    check_slots(owner, outsider, path, other, connection, query, saved, observed, owner_headers)
    initial_lsn = observed["end_lsn"]
    assert observed["commit_lsn"] is None, "Bootstrap boundary must not be labeled a source commit"
    assert observed["source_commit_at"] is None, observed
    assert observed["publication_sample_at"] is None, observed
    assert observed["publication_history"] == [], observed
    sample = request(owner, results)
    assert sample["ready"] and not sample["has_more"], sample
    assert {"product_id": "1", "total": "100"} in sample["rows"], sample
    assert [c["name"] for c in sample["columns"]] == ["product_id", "total"]
    assert sample["proven_key"] == ["product_id"], sample
    # Mutate only newly allocated fixture rows, preserving any preview data.
    product = int(uuid.uuid4().hex[:10], 16)
    before_insert = datetime.fromisoformat(source_sql("SELECT clock_timestamp()").strip())
    source_sql(f"INSERT INTO public.orders VALUES ({product},{product},9007199254740993)")
    after_insert = datetime.fromisoformat(source_sql("SELECT clock_timestamp()").strip())
    def total(expected):
        return {"product_id": str(product), "total": str(expected)} in request(owner, results)["rows"]
    eventually(lambda: total(9007199254740993), "incremental insert and exact bigint display")
    eventually(lambda: (request(owner, detail)["operational"] or {}).get("end_lsn") != initial_lsn, "durable LSN advancement")
    published_at = eventually(
        lambda: (request(owner, detail)["operational"] or {}).get("source_commit_at"),
        "published source commit timestamp",
    )
    durable_commit = source_sql(
        f"SELECT source_commit_at,commit_lsn,publication_sample_at FROM pgderive_query_{saved['id']}.pgderive_progress"
    ).strip().split("|")
    assert before_insert <= datetime.fromisoformat(published_at) <= after_insert, published_at
    assert datetime.fromisoformat(published_at) == datetime.fromisoformat(durable_commit[0]), durable_commit
    published = request(owner, detail)["operational"]
    assert published["commit_lsn"] == durable_commit[1], durable_commit
    sample_time = datetime.fromisoformat(published["publication_sample_at"])
    assert sample_time >= datetime.fromisoformat(published_at), published
    assert sample_time == datetime.fromisoformat(durable_commit[2]), durable_commit
    history = published["publication_history"]
    assert len(history) == 1 and history[0]["transactions"] == "1" and history[0]["changes"] == "1", history
    listed = next(item for item in request(owner, own) if item["id"] == saved["id"])
    assert listed["operational"]["source_commit_at"] == published_at
    assert "publication_history" not in listed["operational"]
    assert request(owner, results)["measured_at"]
    source_sql(f"UPDATE public.orders SET amount=220 WHERE id={product}")
    eventually(lambda: total(220), "incremental update")
    source_sql(f"DELETE FROM public.orders WHERE id={product}")
    eventually(lambda: all(r["product_id"] != str(product) for r in request(owner, results)["rows"]), "incremental delete")
    print("Verified query provisioning, live results, source changes and organization isolation.")


def check_placement(owner, outsider, path, other, _headers):
    tenants = [(owner, path), (outsider, other.removesuffix("/connections"))]
    definitions = [query_definition(connect_query_source(client, base)) for client, base in tenants]

    def submit(index):
        client, base = tenants[index % 2]
        return request(client, base + "/queries", status=202,
                       body={**definitions[index % 2], "name": f"Placement {index}"})

    queries = [submit(i) for i in range(6)]
    def active():
        return int(control_sql("SELECT count(*) FROM maintained_queries WHERE state='running'"))
    eventually(lambda: active() == 6, "six concurrent queries")
    queries.append(submit(6))
    # Observe multiple reconciliations before adding a second worker.
    time.sleep(1)
    assert active() == 6
    assert control_sql(f"SELECT heartbeat IS NULL FROM maintained_queries WHERE id={queries[-1]['id']}") == "t"
    compose = ["docker","compose","-p",os.environ["PGDERIVE_TEST_PROJECT"],
               "-f","compose.yaml","-f",os.environ["PGDERIVE_TEST_OVERRIDE"]]
    subprocess.run(compose + ["up","-d","--no-build","--no-deps","--scale","worker=2","worker"],check=True)
    eventually(lambda: active() == 7, "peer takes queued query")
    # Each supervisor session holds one negative key per child. The positive
    # keys are the independent execution fences.
    def claims():
        return control_sql("""SELECT string_agg(n::text,',' ORDER BY n) FROM
            (SELECT pid,count(*) n FROM pg_locks WHERE locktype='advisory'
             AND classid=4294967295 AND objsubid=1 AND granted GROUP BY pid) s""")
    eventually(lambda: claims() == "1,6", "exclusive split ownership")
    source_sql("INSERT INTO public.orders VALUES (999,999,17)")
    for query in queries:
        table = query["destination_table"]
        eventually(lambda: source_sql(f"SELECT total FROM {table} WHERE product_id=999").strip()=="17",
                   f"CDC across supervisors for {table}")
    assert claims() == "1,6"
    print("Verified six-query admission, two tenants, seven active slots and independent supervisors.")


def kill_process(worker, command):
    # Match the exact child inside this fixture's PID namespace, never a host PID.
    command = f"/usr/local/bin/pgderive-api {command}"
    subprocess.run([
        "docker", "run", "--rm", "--network", "none", "--pid", f"container:{worker}",
        "--user", "10001:10001", "--entrypoint", "sh", "curlimages/curl:8.12.1",
        "-ec", r'''for process in /proc/[0-9]*; do
            if [ "$(tr '\000' ' ' < "$process/cmdline")" = "$1 " ]; then
                kill -KILL "${process##*/}"
                exit 0
            fi
        done
        exit 1''', "kill-query", command,
    ], check=True)


def check_query_restart(owner, outsider, path, other, owner_headers, *, lifecycle=False):
    own = path + "/queries"
    foreign = other.removesuffix("/connections") + "/queries"
    connection = connect_query_source(owner, path)
    query = query_definition(connection)
    saved = request(owner, own, status=202, body=query)
    detail = f"{own}/{saved['id']}"
    results = detail + "/results"

    def running():
        state = request(owner, detail)
        assert state["state"] != "failed", state
        return state["state"] == "running"

    eventually(running, "restart fixture starts")
    product = int(uuid.uuid4().hex[:10], 16)
    source_sql(f"INSERT INTO public.orders VALUES ({product},{product},220)")

    def total(expected):
        return {"product_id": str(product), "total": str(expected)} in request(owner, results)["rows"]

    eventually(lambda: total(220), "restart fixture CDC")
    if lifecycle:
        check_query_lifecycle(owner, outsider, detail, foreign, saved, owner_headers, product, results)
        source_sql(f"DELETE FROM public.orders WHERE id={product}")
        eventually(lambda: all(r["product_id"] != str(product) for r in request(owner, results)["rows"]), "incremental delete")
        print("Verified pause, resume and durable restart.")
        return
    worker = os.environ["PGDERIVE_TEST_WORKER_CONTAINER"]
    slot = request(owner, detail)["operational"]["slot_name"]
    kill_process(worker, f"query {saved['id']} {saved['generation']}")
    source_sql(f"UPDATE public.orders SET amount=235 WHERE id={product}")
    eventually(lambda: total(235), "CDC after query process loss")
    eventually(running, "replacement query is ready")
    assert request(owner, detail)["operational"]["slot_name"] == slot
    kill_process(worker, f"query {saved['id']} {saved['generation']}")
    eventually(lambda: request(owner, detail)["state"] == "failed", "bounded automatic restart")
    request(owner, detail+"/actions", status=202, body={"action":"retry","generation":saved["generation"]})
    eventually(running, "manual retry after repeated process loss")
    kill_process(worker, "worker")
    source_sql(f"UPDATE public.orders SET amount=240 WHERE id={product}")
    eventually(lambda: total(240), "automatic supervisor recovery")
    eventually(running, "supervisor restored query")
    assert request(owner, detail)["operational"]["slot_name"] == slot
    assert int(subprocess.check_output(["docker","inspect","-f","{{.RestartCount}}",worker])) == 1
    committed = request(owner, results)["end_lsn"]
    eventually(
        lambda: (request(owner, detail)["operational"] or {}).get("end_lsn") == committed,
        "worker restart fixture observes committed progress",
    )
    # Persisted desired state resumes through a real worker-container restart.
    subprocess.check_call(["docker", "stop", worker], stdout=subprocess.DEVNULL)

    def stale_observation():
        snapshot = request(owner, detail)
        age = snapshot["observation_age_seconds"]
        if snapshot["state"] == "recovering" and age is not None and age >= 10:
            return snapshot
        return None

    # A status request can persist an observation after the last worker heartbeat.
    stale = eventually(stale_observation, "lost worker heartbeat and stale observation")
    assert stale["operational"]["end_lsn"] == committed, stale
    early = request(owner,own,status=202,body={**query,"name":"Paused before bootstrap"})
    request(owner,f"{own}/{early['id']}/actions",status=202,body={"action":"pause","generation":early["generation"]})
    subprocess.check_call(["docker", "start", worker], stdout=subprocess.DEVNULL)
    eventually(running, "worker restart")
    source_sql(f"UPDATE public.orders SET amount=250 WHERE id={product}")
    eventually(lambda: total(250), "CDC after worker restart")
    source_sql(f"DELETE FROM public.orders WHERE id={product}")
    eventually(lambda: all(r["product_id"] != str(product) for r in request(owner, results)["rows"]), "incremental delete")
    eventually(lambda: request(owner,f"{own}/{early['id']}")["state"] == "paused", "pause during provisioning")
    request(owner,f"{own}/{early['id']}/actions",status=202,body={"action":"restart","generation":early["generation"]})
    eventually(lambda: request(owner,f"{own}/{early['id']}")["state"] == "running", "restart paused provisioning")
    print("Verified stale observations, CDC after worker restart and early pause.")


def check_query_operations(owner, outsider, path, other, owner_headers):
    connection = connect_query_source(owner, path)
    own = path + "/queries"
    foreign = other.removesuffix("/connections") + "/queries"
    query = query_definition(connection)
    check_query_rebuild_delete(owner, outsider, own, foreign, query, owner_headers)


def check_provisioning_recovery(owner, path):
    # Source access can pass compilation but lack destination-schema privileges.
    readonly = request(owner, path + "/connections", status=201, body={
        "name": "Read-only source", "dsn": QUERY_SOURCE.replace("pgderive_fixture:local_fixture@", "pgderive_readonly:local_readonly@"),
    })
    own = path + "/queries"
    failed = request(owner, own, status=202, body={**query_definition(readonly), "name": "Cannot provision"})
    eventually(lambda: request(owner, f"{own}/{failed['id']}")["state"] == "failed", "provisioning failure")
    unavailable = request(owner, f"{own}/{failed['id']}/results")
    assert not unavailable["ready"], unavailable
    source_sql("GRANT CREATE ON DATABASE pgderive_fixture TO pgderive_readonly")
    retry = request(owner, f"{own}/{failed['id']}/actions", status=202, body={"action":"retry","generation":failed["generation"]})
    assert retry["generation"] == failed["generation"] + 1, retry
    request(owner, f"{own}/{failed['id']}/actions", status=409, body={"action":"retry","generation":failed["generation"]})
    eventually(lambda: request(owner, f"{own}/{failed['id']}")["state"] == "running", "retry after correcting source permission")
    assert request(owner, f"{own}/{failed['id']}/results")["ready"]
    health = request(owner, path + "/connections", status=201, body={
        "name": "Health monitor", "dsn": QUERY_SOURCE.replace("pgderive_fixture:local_fixture@", "pgderive_health:local_health@"),
    })
    source_sql("ALTER ROLE pgderive_health NOLOGIN")
    eventually(lambda: request(owner, f"{path}/connections/{health['id']}")["status"] == "unreachable", "connection health failure")
    source_sql("ALTER ROLE pgderive_health LOGIN")
    eventually(lambda: request(owner, f"{path}/connections/{health['id']}")["status"] == "ready", "connection health recovery")
    print("Verified provisioning failure recovery and connection health.")


def check_query_rebuild_delete(owner, outsider, own, foreign, original, owner_headers):
    saved = request(owner, own, status=202, body={**original,"name":"Rebuild lifecycle fixture"})
    detail = f"{own}/{saved['id']}"
    eventually(lambda: request(owner,detail)["state"] == "running", "rebuild fixture starts")
    before = request(owner,detail)
    old_slot = before["operational"]["slot_name"]
    replacement = {"name":"Doubled totals", "sql":"SELECT product_id, sum(amount * 2) AS total FROM public.orders GROUP BY product_id", "generation":before["generation"]}
    endpoint = detail + "/rebuild"
    request(browser(),endpoint,status=401,body=replacement)
    request(outsider,endpoint,status=403,body=replacement,headers=owner_headers)
    request(outsider,f"{foreign}/{saved['id']}/rebuild",status=404,body=replacement)
    request(owner,endpoint,status=403,body=replacement,headers={"Origin":"https://example.com"})
    request(owner,endpoint,status=400,body={**replacement,"name":" "})
    request(owner,endpoint,status=400,body={**replacement,"sql":" "})
    request(owner,endpoint,status=422,body={**replacement,"sql":"SELECT unknown_column FROM public.orders"})
    assert request(owner,detail)["generation"] == before["generation"], "Invalid edits cannot stop the worker"
    request(owner,endpoint,status=409,body={**replacement,"generation":0})
    accepted = request(owner,endpoint,status=202,body=replacement)
    assert request(owner,detail)["error_diagnostic"] is None, "New operations clear prior diagnostics"
    request(owner,endpoint,status=409,body=replacement)
    request(owner,detail+"/actions",status=409,body={"action":"pause","generation":accepted["generation"]})
    eventually(lambda: request(owner,detail)["state"] == "running", "compatible rebuild resumes")
    rebuilt = request(owner,detail)
    assert rebuilt["name"] == replacement["name"] and rebuilt["sql"] == replacement["sql"], rebuilt
    assert rebuilt["pending_definition"] is None and rebuilt["operation"] == "run", rebuilt
    assert {"product_id":"1","total":"200"} in request(owner,detail+"/results")["rows"]
    assert rebuilt["operational"]["slot_name"] != old_slot
    # Replay an edit whose engine completion was lost before the control UPDATE.
    control_sql(f"""UPDATE maintained_queries SET pending_definition=jsonb_build_object(
        'name',name,'sql',sql_text,'request',{before['generation']}),operation='rebuild',
        state='rebuilding',generation=generation+1 WHERE id={saved['id']}""")
    eventually(lambda: request(owner,detail)["state"] == "running", "completed rebuild reconciled")
    replayed = request(owner,detail)
    assert replayed["operational"]["slot_name"] == rebuilt["operational"]["slot_name"]
    rebuilt = replayed
    # Output shape changes must publish a real typed replacement atomically.
    changed = {"name":"Order counts", "sql":"SELECT product_id, count(*) AS order_count FROM public.orders GROUP BY product_id", "generation":rebuilt["generation"]}
    source_sql(f"CREATE VIEW public.rebuild_dependency_{saved['id']} AS SELECT * FROM pgderive_query_{saved['id']}.results")
    request(owner,endpoint,status=202,body=changed)
    # Restart after recording the request: the durable intent must finish regardless
    # of whether the first process had reached bootstrap, cutover or retirement.
    subprocess.check_call(["docker","restart",os.environ["PGDERIVE_TEST_WORKER_CONTAINER"]],stdout=subprocess.DEVNULL)
    eventually(lambda: request(owner,detail)["state"] == "failed", "dependency blocks retirement after typed cutover")
    interrupted = request(owner,detail)
    assert interrupted["operation"] == "rebuild" and interrupted["pending_definition"]["sql"] == changed["sql"], interrupted
    assert interrupted["sql"] == replacement["sql"], "Last completed definition survives interrupted cleanup"
    # The replacement is already published, but the operation remains pending.
    assert "order_count" in request(owner,detail+"/results")["rows"][0]
    source_sql(f"DROP VIEW public.rebuild_dependency_{saved['id']}")
    request(owner,detail+"/actions",status=202,body={"action":"retry","generation":interrupted["generation"]})
    eventually(lambda: request(owner,detail)["state"] == "running", "shape-changing rebuild retry survives restart")
    ready = request(owner,detail)
    sample = request(owner,detail+"/results")
    assert [c["name"] for c in sample["columns"]] == ["product_id","order_count"], sample
    assert {"product_id":"1","order_count":"1"} in sample["rows"], sample
    slot = ready["operational"]["slot_name"]
    product = int(uuid.uuid4().hex[:10],16)
    source_sql(f"INSERT INTO public.orders VALUES ({product},{product},1),({product+1},{product},2)")
    eventually(lambda: {"product_id":str(product),"order_count":"2"} in request(owner,detail+"/results")["rows"], "CDC after typed rebuild")
    source_sql(f"DELETE FROM public.orders WHERE id IN ({product},{product+1})")
    eventually(lambda: all(r["product_id"] != str(product) for r in request(owner,detail+"/results")["rows"]), "retraction after typed rebuild")
    # An external dependency must stop cleanup, never be removed by CASCADE.
    source_sql(f"CREATE VIEW public.lifecycle_dependency_{saved['id']} AS SELECT * FROM pgderive_query_{saved['id']}.results")
    deletion = {"action":"delete","generation":ready["generation"]}
    request(outsider,f"{foreign}/{saved['id']}/actions",status=404,body=deletion)
    request(owner,detail+"/actions",status=202,body=deletion)
    request(owner,detail+"/actions",status=409,body=deletion)
    eventually(lambda: request(owner,detail)["state"] == "failed", "dependency blocks deletion")
    failed = request(owner,detail)
    assert failed["operation"] == "delete" and failed["error"], failed
    source_sql(f"DROP VIEW public.lifecycle_dependency_{saved['id']}")
    # A concurrent collector can block the sweep after logical removal commits.
    import psycopg
    schema = f"pgderive_query_{saved['id']}"
    with psycopg.connect(host="127.0.0.1", port=os.environ["PGDERIVE_TEST_SOURCE_PORT"],
                         dbname="pgderive_fixture", user="postgres", password="local_source") as lock:
        lock.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))",
                     ("pgderive-object-collection:" + schema,))
        request(owner,detail+"/actions",status=202,body={"action":"retry","generation":failed["generation"]})
        eventually(lambda: request(owner,detail)["state"] == "failed", "blocked sweep keeps retry record")
        failed = request(owner,detail)
        assert failed["operation"] == "delete"
        assert source_sql(f"SELECT to_regclass('{schema}.results') IS NULL").strip() == "t"
    request(owner,detail+"/actions",status=202,body={"action":"retry","generation":failed["generation"]})
    eventually(lambda: all(q["id"] != saved["id"] for q in request(owner,own)), "delete retry completes")
    request(owner,detail,status=404)
    request(owner,detail+"/results",status=404)
    # Assert real cleanup while preserving source data.
    source_sql(f"DO $$ BEGIN IF EXISTS(SELECT 1 FROM pg_replication_slots WHERE slot_name='{slot}') OR to_regclass('pgderive_query_{saved['id']}.results') IS NOT NULL OR (SELECT count(*) FROM public.orders)<>1 THEN RAISE EXCEPTION 'query cleanup/source preservation failed'; END IF; END $$")
    # A query cancelled before it ever creates a namespace is removable too.
    early = request(owner,own,status=202,body={**original,"name":"Delete before bootstrap"})
    request(owner,f"{own}/{early['id']}/actions",status=202,body={"action":"delete","generation":early["generation"]})
    eventually(lambda: all(q["id"] != early["id"] for q in request(owner,own)), "delete before bootstrap")
    worker = os.environ["PGDERIVE_TEST_WORKER_CONTAINER"]
    subprocess.check_call(["docker","stop",worker],stdout=subprocess.DEVNULL)
    fresh = request(owner,own,status=202,body={**original,"name":"Edit before initial bootstrap"})
    fresh_detail = f"{own}/{fresh['id']}"
    request(owner,fresh_detail+"/rebuild",status=202,body={**replacement,"generation":fresh["generation"]})
    subprocess.check_call(["docker","start",worker],stdout=subprocess.DEVNULL)
    eventually(lambda: request(owner,fresh_detail)["state"] == "running", "rebuild before any registration")
    assert {"product_id":"1","total":"200"} in request(owner,fresh_detail+"/results")["rows"]
    fresh = request(owner,fresh_detail)
    request(owner,fresh_detail+"/actions",status=202,body={"action":"delete","generation":fresh["generation"]})
    eventually(lambda: all(q["id"] != fresh["id"] for q in request(owner,own)), "fresh rebuild cleanup")
    print("Verified edit preflight, generation fencing, typed rebuilds, restart recovery, guarded deletion, cleanup retry, and source preservation.")


def check_query_lifecycle(owner, outsider, detail, foreign, saved, owner_headers, product, results):
    endpoint = detail + "/actions"
    pause = {"action":"pause", "generation":saved["generation"]}
    request(browser(), endpoint, status=401, body=pause)
    request(outsider, endpoint, status=403, body=pause, headers=owner_headers)
    request(outsider, f"{foreign}/{saved['id']}/actions", status=404, body=pause)
    request(owner, endpoint, status=403, body=pause, headers={"Origin":"https://example.com"})
    request(owner, endpoint, status=409, body={**pause,"generation":0})
    request(owner, endpoint, status=409, body={**pause,"action":"resume"})
    request(owner, endpoint, status=409, body={**pause,"action":"retry"})
    request(owner, endpoint, status=202, body=pause)
    request(owner, endpoint, status=409, body=pause)
    eventually(lambda: request(owner,detail)["state"] == "paused", "graceful pause")
    paused = request(owner,detail)
    assert paused["generation"] == saved["generation"], paused
    assert not paused["operational"]["owner_live"], paused
    assert not paused["operational"]["slot_active"], paused
    end = request(owner,results)["end_lsn"]
    assert request(owner,results)["ready"], "Paused results must remain readable"
    source_sql(f"UPDATE public.orders SET amount=230 WHERE id={product}")
    time.sleep(2)
    sample = request(owner,results)
    assert {"product_id":str(product),"total":"220"} in sample["rows"], sample
    assert sample["end_lsn"] == end, sample
    worker = os.environ["PGDERIVE_TEST_WORKER_CONTAINER"]
    subprocess.check_call(["docker","restart",worker],stdout=subprocess.DEVNULL)
    time.sleep(2)
    assert request(owner,detail)["state"] == "paused", "Restart must preserve pause intent"
    assert request(owner,results)["end_lsn"] == end
    resume = request(owner,endpoint,status=202,body={"action":"resume","generation":paused["generation"]})
    assert resume["generation"] == paused["generation"] + 1, resume
    request(owner,endpoint,status=409,body={"action":"resume","generation":paused["generation"]})
    eventually(lambda: request(owner,detail)["state"] == "running", "resume from durable progress")
    eventually(lambda: {"product_id":str(product),"total":"230"} in request(owner,results)["rows"], "catch up paused source update")
    sample = request(owner,results)

    def published_sample():
        current = request(owner, detail)
        progress = current["operational"] or {}
        if progress.get("end_lsn") == sample["end_lsn"] and progress.get("source_commit_at"):
            return current
        return None

    current = eventually(published_sample, "published commit observation for the caught-up sample")
    slot = current["operational"]["slot_name"]
    restart = {"action":"restart","generation":current["generation"]}
    request(outsider,f"{foreign}/{saved['id']}/actions",status=404,body=restart)
    started = request(owner,endpoint,status=202,body=restart)
    assert started["state"] == "restarting" and started["generation"] == current["generation"]+1, started
    request(owner,endpoint,status=409,body=restart)
    eventually(lambda: request(owner,detail)["state"] == "running", "explicit worker restart")
    restarted = request(owner,detail)
    assert restarted["operational"]["slot_name"] == slot, "Restart must preserve the physical slot"
    assert restarted["operational"]["source_commit_at"] == current["operational"]["source_commit_at"], restarted
    assert restarted["operational"]["publication_sample_at"] == current["operational"]["publication_sample_at"], restarted
    history = current["operational"]["publication_history"]
    assert history and restarted["operational"]["publication_history"] == history, restarted
    assert request(owner,results)["rows"] == sample["rows"], "Restart preserves committed output"
    assert request(owner,results)["end_lsn"] == sample["end_lsn"], "Idle restart must not bootstrap another snapshot"



def check_slots(owner, outsider, path, other, connection, query, saved, observed, owner_headers):
    endpoint = f"{path}/connections/{connection['id']}/slots"
    request(browser(), endpoint, status=401)
    request(outsider, endpoint, status=403, headers=owner_headers)
    request(outsider, f"{other}/{connection['id']}/slots", status=404)
    other_connection = request(outsider, other, status=201, body={
        "name":"Other tenant source", "dsn":"postgresql://pgderive_fixture:local_fixture@source-db:5432/pgderive_fixture",
    })
    other_queries = other.removesuffix("/connections") + "/queries"
    foreign = request(outsider, other_queries, status=202, body={**query,"connection_id":other_connection["id"],"name":"Other tenant totals"})
    eventually(lambda: request(outsider, f"{other_queries}/{foreign['id']}")["state"] == "running", "other tenant worker")
    own_slots = request(owner, endpoint)
    assert own_slots["available"] and len(own_slots["slots"]) == 1, own_slots
    slot = own_slots["slots"][0]
    assert slot["query_id"] == saved["id"] and slot["name"] == observed["slot_name"], own_slots
    assert "safe_wal_size" in slot and "max_slot_wal_keep_size" in connection["diagnostics"]
    assert slot["exists"] and slot["active"] and int(slot["retained_wal_bytes"]) >= 0, slot
    assert slot["observed_at"] and slot["query_name"] == query["name"], slot
    foreign_slots = request(outsider, f"{other}/{other_connection['id']}/slots")
    assert {row["query_id"] for row in foreign_slots["slots"]} == {foreign["id"]}, foreign_slots
    assert all(row["name"] != slot["name"] for row in foreign_slots["slots"]), foreign_slots


def check_routes(suffix):
    base = f"http://localhost:{os.environ.get('PGDERIVE_HTTP_PORT', '8080')}"
    with urllib.request.urlopen(base + "/nope") as response:
        assert response.status == 200 and b'<div id="root"' in response.read(), "Unknown UI routes must reach the SPA"
    request(browser(), "/api/unknown", status=404)
    request(browser(), "/assets/missing.js", status=404)
    check_auth_recovery(suffix)


def wait_for_api(owner, path):
    # Envoy discovers the API independently of the auth service.
    base = f"http://localhost:{os.environ.get('PGDERIVE_HTTP_PORT', '8080')}"
    deadline = time.monotonic() + 30
    while True:
        try:
            with owner.open(base + path, timeout=25) as response:
                assert response.status == 200, response.status
                return
        except urllib.error.HTTPError as error:
            with error:
                if error.code != 503 or error.read() != b"no healthy upstream" or time.monotonic() >= deadline:
                    raise
            time.sleep(0.25)


def check_workspace(lane, suffix):
    owner = browser()
    outsider = browser()
    owner_id = register(owner, f"owner-{suffix}")
    outsider_id = register(outsider, f"outsider-{suffix}")
    org = request(
        owner, "/api/auth/organization/create", body={"name": "Smoke test", "slug": suffix}
    )
    path = f"/api/v1/organizations/{org['id']}"
    owner_headers = {"x-pgderive-user-id": owner_id, "x-pgderive-organization-id": org["id"]}

    wait_for_api(owner, path)
    request(browser(), path, status=401, headers=owner_headers)
    request(outsider, path, status=403, headers=owner_headers)
    request(browser(), "/internal/check" + path, status=404)
    result = request(owner, path, headers={"x-pgderive-user-id": outsider_id})
    expected = {"organization_id": org["id"], "user_id": owner_id}
    if result != expected:
        raise RuntimeError(f"Envoy returned unexpected identity: {result!r}")

    if lane == "access":
        check_organizations(owner, outsider, org, suffix)
        check_api_keys(owner, outsider, org, suffix)
        connection = connect_query_source(owner, path)
        check_query_errors(owner, path, connection["id"])
        # A failed authorization check must not look like a membership denial.
        auth = os.environ["PGDERIVE_TEST_AUTH_SERVICE_CONTAINER"]
        subprocess.run(["docker", "pause", auth], check=True, stdout=subprocess.DEVNULL)
        try:
            request(owner, path, status=503)
        finally:
            subprocess.run(["docker", "unpause", auth], check=True, stdout=subprocess.DEVNULL)
        request(owner, path)
        request(outsider, path, status=403)
    elif lane == "tls":
        check_tls(owner, path + "/connections", path)
    elif lane == "benchmark":
        from compare_refresh import compare
        compare(owner, path, query_definition(connect_query_source(owner, path)))
    elif lane == "lifecycle":
        check_query_restart(owner, outsider, path, other_connections(outsider, suffix), owner_headers, lifecycle=True)
    elif lane == "connections":
        check_connections(owner, outsider, path, other_connections(outsider, suffix), owner_headers)
        check_provisioning_recovery(owner, path)
    else:
        other = other_connections(outsider, suffix)
        cases = {"placement": check_placement, "queries": check_queries, "worker-restart": check_query_restart,
                 "operations": check_query_operations, "rotation": check_credential_rotation}
        cases[lane](owner, outsider, path, other, owner_headers)
    request(owner, "/api/auth/sign-out", body={})
    request(owner, path, status=401)
    print(f"Verified authentication and organization isolation for {lane}.")


if __name__ == "__main__":
    lane, = sys.argv[1:]
    suffix = uuid.uuid4().hex
    if lane == "recovery":
        check_routes(suffix)
    else:
        check_workspace(lane, suffix)
