"""Exercise password recovery and verification with captured real SMTP mail."""
import concurrent.futures
import json
import os
import re
import subprocess
import urllib.error
import urllib.parse
import urllib.request
from control_plane_http import browser, request, register, eventually
from check_organizations import auth_sql, mail_for, mail_json


def reset_link(client, email, base):
    previous={item["ID"] for item in mail_json("messages")["messages"]}
    request(client,"/api/auth/request-password-reset",body={"email":email,"redirectTo":base+"/reset-password"})
    message=mail_for(email,"Reset your Pgderive password",excluding=previous)
    url=re.search(r"https?://\S+",message["Text"]).group(0)
    with client.open(url,timeout=10) as response:
        assert response.headers.get("Referrer-Policy")=="no-referrer"
        assert response.headers.get("Cache-Control")=="no-store"
        target=response.geturl()
    token=urllib.parse.parse_qs(urllib.parse.urlparse(target).query)["token"][0]
    assert target.startswith(base+"/reset-password?token=")
    return token, url


def login(email,password,client=None):
    client=client or browser()
    request(client,"/api/auth/sign-in/email",body={"email":email,"password":password})
    return client


def check_auth_recovery(suffix):
    base=f"http://localhost:{os.environ['PGDERIVE_HTTP_PORT']}"
    client=browser()
    name="recovery-"+suffix
    email=name+"@example.com"
    old="local-smoke-"+name
    user_id=register(client,name)
    assert not request(client,"/api/auth/get-session")["user"]["emailVerified"]
    signup_mail=mail_for(email,"Verify your Pgderive email")
    verification=re.search(r"https?://\S+",signup_mail["Text"]).group(0)
    with client.open(verification,timeout=10) as response:
        assert response.headers.get("Referrer-Policy")=="no-referrer"
    assert request(client,"/api/auth/get-session")["user"]["emailVerified"]
    unknown=browser()
    known=request(unknown,"/api/auth/request-password-reset",body={"email":email,"redirectTo":base+"/reset-password"})
    missing=request(unknown,"/api/auth/request-password-reset",body={"email":"missing-"+suffix+"@example.com","redirectTo":base+"/reset-password"})
    assert known==missing,"Reset responses must not reveal account existence"
    request(unknown,"/api/auth/request-password-reset",status=403,body={"email":email,"redirectTo":"https://example.com/reset-password"})
    request(unknown,"/api/auth/send-verification-email",status=403,body={"email":email,"callbackURL":"https://example.com/verify-email"})
    request(unknown,"/api/auth/sign-in/email",status=403,body={"email":email,"password":old},headers={"Origin":"http://127.0.0.1:8081"})
    second=login(email,old)
    token,url=reset_link(unknown,email,base)
    new="new-password-"+suffix
    request(unknown,"/api/auth/reset-password",status=400,body={"token":token,"newPassword":"short"})
    # Database failure must roll back token consumption, session revocation and
    # password replacement together. Trigger only this isolated fixture user.
    trigger="reset_failure_"+suffix
    auth_sql(f'''CREATE FUNCTION {trigger}() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN IF NEW."userId"='{user_id}' THEN RAISE EXCEPTION 'expected_reset_fixture_failure'; END IF; RETURN NEW; END$$; CREATE TRIGGER {trigger} BEFORE UPDATE OF password ON account FOR EACH ROW EXECUTE FUNCTION {trigger}();''')
    request(unknown,"/api/auth/reset-password",status=500,body={"token":token,"newPassword":new})
    assert request(client,"/api/auth/get-session")["user"]["id"]==user_id
    assert request(second,"/api/auth/get-session")["user"]["id"]==user_id
    login(email,old)
    auth_sql(f"DROP TRIGGER {trigger} ON account; DROP FUNCTION {trigger}()")
    request(unknown,"/api/auth/reset-password",body={"token":token,"newPassword":new})
    assert request(client,"/api/auth/get-session") is None
    assert request(second,"/api/auth/get-session") is None
    request(browser(),"/api/auth/sign-in/email",status=401,body={"email":email,"password":old})
    authenticated=login(email,new)
    request(unknown,"/api/auth/reset-password",status=400,body={"token":token,"newPassword":old})
    with unknown.open(url,timeout=10) as response:
        assert "error=INVALID_TOKEN" in response.geturl()
    expired,_=reset_link(unknown,email,base)
    auth_sql(f'''UPDATE verification SET "expiresAt"=now()-interval '1 minute' WHERE identifier='reset-password:{expired}' ''')
    request(unknown,"/api/auth/reset-password",status=400,body={"token":expired,"newPassword":old})
    racing,_=reset_link(unknown,email,base)
    passwords=["winner-a-"+suffix,"winner-b-"+suffix]
    def attempt(password):
        payload=json.dumps({"token":racing,"newPassword":password}).encode()
        operation=urllib.request.Request(base+"/api/auth/reset-password",data=payload,headers={"Content-Type":"application/json","Origin":base})
        try:
            response=browser().open(operation,timeout=15)
        except urllib.error.HTTPError as error:
            response=error
        with response:
            return response.status,password
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        outcomes=list(pool.map(attempt,passwords))
    assert sorted(status for status,_ in outcomes)==[200,400],[status for status,_ in outcomes]
    winner=next(password for status,password in outcomes if status==200)
    login(email,winner)
    assert request(authenticated,"/api/auth/get-session") is None
    # Verification does not create a session in an unrelated browser.
    unverified=browser()
    new_email="verification-"+suffix+"@example.com"
    verification_user=register(unverified,"verification-"+suffix)
    expired_script="""import { SignJWT } from 'jose';
const token=await new SignJWT({email:process.argv[1],userId:process.argv[2]}).setProtectedHeader({alg:'HS256'}).setIssuedAt(Math.floor(Date.now()/1000)-120).setExpirationTime(Math.floor(Date.now()/1000)-60).sign(new TextEncoder().encode(process.env.BETTER_AUTH_SECRET));
process.stdout.write(token);"""
    expired_verification=subprocess.check_output(["docker","exec",os.environ["PGDERIVE_TEST_AUTH_SERVICE_CONTAINER"],"node","--input-type=module","-e",expired_script,new_email,verification_user]).decode()
    expired_url=base+"/api/auth/verify-email?token="+urllib.parse.quote(expired_verification)+"&callbackURL="+urllib.parse.quote(base+"/verify-email")
    with browser().open(expired_url,timeout=10) as response:
        assert "error=TOKEN_EXPIRED" in response.geturl()
    assert not request(unverified,"/api/auth/get-session")["user"]["emailVerified"]
    verify_mail=mail_for(new_email,"Verify your Pgderive email")
    verify_url=re.search(r"https?://\S+",verify_mail["Text"]).group(0)
    anonymous=browser()
    with anonymous.open(verify_url,timeout=10) as response:
        assert response.status==200
    assert request(anonymous,"/api/auth/get-session") is None
    assert request(unverified,"/api/auth/get-session")["user"]["emailVerified"]
    with anonymous.open(base+"/api/auth/verify-email?token=invalid&callbackURL="+urllib.parse.quote(base+"/verify-email"),timeout=10) as response:
        assert "error=INVALID_TOKEN" in response.geturl()
    # SMTP outages must not make the public reset response distinguish accounts.
    mail_container=os.environ["PGDERIVE_TEST_MAIL_CONTAINER"]
    subprocess.check_call(["docker","stop",mail_container],stdout=subprocess.DEVNULL)
    known_offline=request(browser(),"/api/auth/request-password-reset",body={"email":email,"redirectTo":base+"/reset-password"})
    missing_offline=request(browser(),"/api/auth/request-password-reset",body={"email":"offline-missing-"+suffix+"@example.com","redirectTo":base+"/reset-password"})
    assert known_offline==missing_offline==known
    eventually(lambda:"Password-reset email delivery failed" in subprocess.check_output(["docker","logs",os.environ["PGDERIVE_TEST_AUTH_SERVICE_CONTAINER"]],stderr=subprocess.STDOUT).decode(),"generic SMTP outage diagnostic")
    subprocess.check_call(["docker","start",mail_container],stdout=subprocess.DEVNULL)
    os.environ["PGDERIVE_MAIL_PORT"]=subprocess.check_output(["docker","port",mail_container,"8025/tcp"]).decode().strip().rsplit(":",1)[1]
    def mail_ready():
        try:
            return mail_json("messages") is not None
        except OSError:
            return False
    eventually(mail_ready,"mail capture restart")
    # Envoy overwrites the only IP header trusted by auth. Header spoofing must
    # not create a new reset bucket or bypass its native database-backed quota.
    assert auth_sql('SELECT count(*) FROM "rateLimit" WHERE key LIKE \'%|/request-password-reset\'')=="1"
    auth_sql('UPDATE "rateLimit" SET count=10,"lastRequest"=floor(EXTRACT(epoch FROM clock_timestamp())*1000)::bigint WHERE key LIKE \'%|/request-password-reset\'')
    request(browser(),"/api/auth/request-password-reset",status=429,body={"email":email,"redirectTo":base+"/reset-password"},headers={"x-pgderive-client-ip":"198.51.100.23","x-forwarded-for":"198.51.100.24"})
    assert auth_sql('SELECT count(*) FROM "rateLimit" WHERE key LIKE \'%|/request-password-reset\'')=="1"
    auth_sql('DELETE FROM "rateLimit" WHERE key LIKE \'%|/request-password-reset\'')
    # try_files must keep the no-log reset location, not redirect to a logging
    # location while retaining the original token-bearing request URI.
    marker="reset-log-"+suffix
    with urllib.request.urlopen(base+"/reset-password?token="+marker,timeout=10) as response:
        assert response.status==200 and b'<div id="root"' in response.read()
        assert response.headers.get("Cache-Control")=="no-store"
    project=subprocess.check_output(["docker","inspect","--format",'{{index .Config.Labels "com.docker.compose.project"}}',os.environ["PGDERIVE_TEST_AUTH_SERVICE_CONTAINER"]]).decode().strip()
    dashboard=subprocess.check_output(["docker","ps","-q","--filter","label=com.docker.compose.project="+project,"--filter","label=com.docker.compose.service=dashboard"]).decode().strip()
    dashboard_logs=subprocess.check_output(["docker","logs",dashboard],stderr=subprocess.STDOUT).decode()
    assert all(secret not in dashboard_logs for secret in [marker,token,expired,racing]),"Reset token appeared in dashboard access logs"
    logs=subprocess.check_output(["docker","logs",os.environ["PGDERIVE_TEST_AUTH_SERVICE_CONTAINER"]],stderr=subprocess.STDOUT).decode()
    assert all(value not in logs for value in [token,expired,racing,old,new,winner,expired_verification]),"Recovery secrets must not be logged"
    print("Verified signup/anonymous email verification, neutral recovery responses, reset expiry/replay/concurrency, old-password rejection, session revocation and transactional rollback under injected password-write failure.")
