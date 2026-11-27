"""Organization management through real Better Auth, SMTP and Envoy."""
import json
import os
import re
import subprocess
import urllib.request
from control_plane_http import browser, request, register, eventually

AUTH = "/api/auth/organization/"


def mail_json(path):
    with urllib.request.urlopen(f"http://localhost:{os.environ['PGDERIVE_MAIL_PORT']}/api/v1/{path}",timeout=10) as response:
        return json.load(response)


def mail_for(email, subject, excluding=()):
    def find():
        messages=mail_json("messages")["messages"]
        return next((mail_json("message/"+item["ID"]) for item in messages if item["ID"] not in excluding and item["Subject"]==subject and any(recipient["Address"]==email for recipient in item["To"])),None)
    return eventually(find,"invitation/verification SMTP delivery")


def verify(client, email, callback):
    request(client,"/api/auth/send-verification-email",body={"email":email,"callbackURL":callback})
    message=mail_for(email,"Verify your Pgderive email")
    url=re.search(r"https?://\S+",message["Text"]).group(0)
    assert "/api/auth/verify-email?" in url
    with client.open(url,timeout=10) as response:
        assert response.status==200
    assert request(client,"/api/auth/get-session")["user"]["emailVerified"]


def auth_sql(sql):
    return subprocess.check_output(["docker","exec","-i",os.environ["PGDERIVE_TEST_AUTH_CONTAINER"],"psql","-U","pgderive_auth","-d","pgderive_auth","-At","-v","ON_ERROR_STOP=1"],input=sql.encode()).decode().strip()


def check_organizations(owner, outsider, org, suffix):
    org_id=org["id"]
    body={"organizationId":org_id}
    scoped=f"/api/v1/organizations/{org_id}"
    slug="team-"+suffix
    for invalid in ["Abc", "ab", "a--b", "-abc", "abc-", "a/b", "a"*64]:
        request(owner,AUTH+"create",status=400,body={"name":"Invalid slug","slug":invalid})
        request(owner,AUTH+"update",status=400,body={**body,"data":{"slug":invalid}})
    request(owner,AUTH+"update",status=400,body={**body,"data":{"name":" "}})
    request(owner,AUTH+"update",status=400,body={**body,"data":{"name":"x"*101}})
    request(outsider,AUTH+"update",status=400,body={**body,"data":{"name":"Forbidden"}})
    changed=request(owner,AUTH+"update",body={**body,"data":{"name":"  Readable workspace  ","slug":slug}})
    assert changed["id"]==org_id and changed["name"]=="Readable workspace" and changed["slug"]==slug
    assert request(owner,AUTH+"get-full-organization?organizationSlug="+slug)["id"]==org_id
    assert request(owner,scoped)["organization_id"]==org_id
    duplicate=request(outsider,AUTH+"create",body={"name":"Duplicate fixture","slug":"collision-"+suffix})
    request(owner,AUTH+"update",status=400,body={**body,"data":{"slug":duplicate["slug"]}})
    request(owner,AUTH+"create",status=400,body={"name":"Duplicate slug","slug":slug})
    request(outsider,AUTH+"list-members?organizationId="+org_id,status=403)
    request(outsider,AUTH+"list-invitations?organizationId="+org_id,status=403)
    request(outsider,AUTH+"get-full-organization?organizationSlug="+slug,status=403)
    request(owner,AUTH+"delete",status=404,body=body)
    members=request(owner,AUTH+"list-members?organizationId="+org_id)
    sole=members["members"][0]
    assert sole["role"]=="owner"
    request(owner,AUTH+"update-member-role",status=400,body={**body,"memberId":sole["id"],"role":"member"})
    request(owner,AUTH+"remove-member",status=400,body={**body,"memberIdOrEmail":sole["id"]})
    request(owner,AUTH+"leave",status=400,body=body)
    invitee=browser()
    invitee_id=register(invitee,"invitee-"+suffix)
    email="invitee-"+suffix+"@example.com"
    invite={**body,"email":email,"role":"member"}
    request(outsider,AUTH+"invite-member",status=400,body=invite)
    request(owner,AUTH+"invite-member",status=400,body={**invite,"role":"owner"})
    request(owner,AUTH+"invite-member",status=400,body={**invite,"role":"admin,member"})
    invitation=request(owner,AUTH+"invite-member",body=invite)
    invitation_id=invitation["id"]
    assert invitation["status"]=="pending"
    message=mail_for(email,"Join Readable workspace on Pgderive")
    assert "/invitations/"+invitation_id in message["Text"]
    request(invitee,AUTH+"accept-invitation",status=403,body={"invitationId":invitation_id})
    request(invitee,AUTH+"get-invitation?id="+invitation_id,status=403)
    request(outsider,AUTH+"accept-invitation",status=403,body={"invitationId":invitation_id})
    request(outsider,AUTH+"get-invitation?id="+invitation_id,status=403)
    request(outsider,AUTH+"cancel-invitation",status=400,body={"invitationId":invitation_id})
    assert request(owner,AUTH+"invite-member",body={**invite,"resend":True})["id"]==invitation_id
    base=f"http://localhost:{os.environ['PGDERIVE_HTTP_PORT']}"
    verify(invitee,email,base+"/invitations/"+invitation_id)
    assert request(invitee,AUTH+"get-invitation?id="+invitation_id)["organizationName"]=="Readable workspace"
    accepted=request(invitee,AUTH+"accept-invitation",body={"invitationId":invitation_id})
    assert accepted["member"]["userId"]==invitee_id
    assert request(invitee,scoped)["organization_id"]==org_id
    request(invitee,AUTH+"accept-invitation",status=400,body={"invitationId":invitation_id})
    request(invitee,AUTH+"update",status=403,body={**body,"data":{"name":"Forbidden"}})
    request(invitee,AUTH+"invite-member",status=403,body={**invite,"email":"another-"+suffix+"@example.com"})
    request(invitee,AUTH+"list-invitations?organizationId="+org_id,status=403)
    membership=request(owner,AUTH+"list-members?organizationId="+org_id)
    member=next(item for item in membership["members"] if item["userId"]==invitee_id)
    request(invitee,AUTH+"update-member-role",status=403,body={**body,"memberId":member["id"],"role":"admin"})
    request(owner,AUTH+"update-member-role",body={**body,"memberId":member["id"],"role":"admin"})
    assert request(invitee,AUTH+"get-active-member-role?organizationId="+org_id)["role"]=="admin"
    request(invitee,AUTH+"update",body={**body,"data":{"name":"Admin updated workspace"}})
    # Restore name so mail subjects stay deterministic for subsequent cases.
    request(owner,AUTH+"update",body={**body,"data":{"name":"Readable workspace"}})
    request(invitee,AUTH+"update-member-role",status=403,body={**body,"memberId":sole["id"],"role":"admin"})
    request(owner,AUTH+"update-member-role",body={**body,"memberId":member["id"],"role":"member"})
    request(invitee,AUTH+"update",status=403,body={**body,"data":{"name":"Forbidden again"}})
    request(owner,AUTH+"remove-member",body={**body,"memberIdOrEmail":member["id"]})
    request(invitee,scoped,status=403)
    request(invitee,AUTH+"list-members?organizationId="+org_id,status=403)
    # Canceled, expired and declined tokens never grant organization access.
    for outcome in ["cancel", "expire", "reject", "leave"]:
        invitation=request(owner,AUTH+"invite-member",body=invite)
        token=invitation["id"]
        if outcome=="cancel":
            request(owner,AUTH+"cancel-invitation",body={"invitationId":token})
        elif outcome=="expire":
            auth_sql(f'''UPDATE invitation SET "expiresAt"=now()-interval '1 minute' WHERE id='{token}' ''')
        elif outcome=="reject":
            request(invitee,AUTH+"reject-invitation",body={"invitationId":token})
        else:
            request(invitee,AUTH+"accept-invitation",body={"invitationId":token})
            request(invitee,AUTH+"leave",body=body)
        request(invitee,AUTH+"accept-invitation",status=400,body={"invitationId":token})
        request(invitee,scoped,status=403)
    assert request(owner,AUTH+"list-members?organizationId="+org_id)["total"]==1
    print("Verified readable organization slugs/settings, SMTP invitations, verified-email acceptance, expiry/cancel/decline, admin/member permissions, fixed ownership and immediate access revocation through Envoy.")
