# Pgderive

Pgderive incrementally maintains PostgreSQL query results from committed source changes.

- [`engine/`](engine/) contains the Rust engine, worker, PostgreSQL harnesses, and engine documentation. Run engine Cargo commands from this directory.
- [`web/`](web/) contains the Vite and React landing page for pgderive.com.

Run `./scripts/check.sh` from the repository root to check the engine and control plane. See the [engine README](engine/README.md) for local setup and the [web README](web/README.md) for development and deployment.

The planned SaaS control plane will serve the REST API and reconcile declarative query assignments. Workers will poll for their desired state and run the Rust engine. ECS Fargate and RDS for PostgreSQL are the current infrastructure candidates.

## Local control plane

Run `docker compose up --build -d` from the repository root. Envoy is
available at `http://localhost:8080`. Set `PGDERIVE_HTTP_PORT` to use another
port. Use the `localhost` hostname for Better Auth's configured origin.

- `services/auth` runs Better Auth and applies its schema during Compose startup.
  Better Auth exposes account and organization endpoints under `/api/auth/`.
- `services/api` runs Axum. `GET /api/v1/organizations/{id}` returns the
  authenticated user's organization context after Envoy verifies membership.
- `deploy/envoy` contains routing and the external authorization configuration.
- `engine` contains the `pgderive` library and CLI. The separate
  `engine/worker` package imports that library and builds `pgderive_worker`.
  Both use the engine workspace and its qualification harness. The root Cargo
  workspace builds the API.

Run `./scripts/check_control_plane.sh` to exercise authentication, tenant isolation,
query provisioning, live CDC results, and worker restart in an isolated Compose stack.
The Compose PostgreSQL data is in tmpfs. `docker compose down` removes the
local stack and its auth data. Restarting the database alone also discards its
data. Use `docker compose down` followed by `docker compose up --build -d`
to initialize a fresh database and rerun migrations. The credentials and listener are
for local use.

The dashboard at `http://localhost:8080/` supports creating an account,
signing in, and signing out. Local signup uses email and password with
verification disabled. A local SMTP inbox such as Mailpit becomes useful when
developing verification, password reset, or email invitations.

### Authentication roadmap

Email and password are the starting point while we build the dashboard.
Email verification, password recovery, and organization invitations are
implemented locally. OIDC SSO is planned out of the box at no extra charge.

After signing in, create or select an organization to register and test a
PostgreSQL connection. The local Compose fixture URL is
`postgresql://pgderive_fixture:local_fixture@control-db:5432/pgderive_fixture`.
Onboarding automatically opens the connection and runs `SELECT 1`. Success saves
it as Ready; invalid credentials or unreachable databases return a form error.
A background check refreshes saved connection status every 30 seconds plus the
duration of the complete probe pass. Status becomes stale if the last check is
older than 90 seconds. The connection detail page shows password-free endpoint
fields, PostgreSQL version, logical WAL configuration, directly declared role
privileges, identity-function and destination-schema permissions, and publications.
A missing direct REPLICATION flag does not reject provider-managed access.
Setup diagnostics are observations; query startup remains authoritative. If a
metadata read fails after SELECT 1 succeeds, SQL reachability remains Ready and
metadata is unavailable (or explicitly timestamped as a previous observation).

The Replication view lists only slot names already assigned by engine observations
to this organization and connection, including missing assigned slots. Source
slot activity, retained WAL, and invalidation state are read afresh every ten
seconds. Other organizations' slots on the same source are never enumerated. This connectivity check supports unencrypted PostgreSQL and verified TLS;
query creation checks the additional engine requirements. This local
prototype stores connection URLs in the control-plane tmpfs database and
returns only safe endpoint fields and observations to the dashboard, never stored credentials.

The New query form selects a connection and an existing source publication.
The PostgreSQL-aware CodeMirror editor provides syntax highlighting, line numbers,
bracket matching, undo, and keyword completion. Press Command+Enter or
Control+Enter to submit the form. The SQL limit is 64 KiB of UTF-8 text.
Creating a query automatically checks its SQL with the engine. Errors appear
in the form without creating a query. Successful requests persist desired state
and return HTTP 202. The worker container provisions the engine catalog, takes
the initial snapshot, and continuously consumes committed source transactions.

Query detail shows provisioning, running, recovery, or failure status and a
sample of up to 100 rows from the engine's committed PostgreSQL result table.
Overview reads a customer-safe projection of the engine's production status:
published and checkpoint LSNs, logical time, heartbeat/readiness, slot state,
physical WAL distance, and retained WAL. The worker copies observations into the
control database; age is measured there, and observations older than ten seconds
cannot establish health. Browser observations keep aging even when polling stops.
WAL distances include unrelated and engine writes and are not query time lag.
The query overview shows the time from the latest published source commit to
the progress write inside its publication transaction. The sample becomes
visible only after that transaction commits. It excludes subsequent sink writes and the final commit
round trip and does not measure unpublished work. A snapshot or older progress
record has no sample until the next source transaction is published.

The query overview and list warn when a running query’s slot retains at least 64 MiB
and the published position has stayed unchanged across worker observations for
at least 15 minutes. The control database stores the observation window even
while the dashboard is closed. A new slot or published position starts a new
window. Retained WAL can include unrelated writes and open transactions.

Exact row counts are collected in the API background and cached in the control
PostgreSQL database. Each bounded source read uses a three-second statement
limit (one-second lock limit, five-second overall budget), reading count and
source end LSN in one repeatable-read snapshot. The collector waits 30 seconds
after a sequential pass; large fleets can take longer. A transaction-scoped
advisory lock serializes collectors across API replicas. The query list, embedded
connection query list and output-count endpoint only read cached metadata; polling
or opening additional dashboards never triggers a source count.

Counts include measurement time and source position. They become stale after
90 seconds, including local aging if browser polling stops. Collection failure
preserves the prior value and snapshot metadata with an explicit Unavailable / last
known label; never-measured counts stay empty rather than appearing as zero.
Zero remains a valid measured count. Publication is fenced by query generation
and source-credential revision; lifecycle changes discard old-generation counts.
Paused and failed queries with published results can still be measured; pending
rebuild/deletion operations are not sampled. This is an observation of committed
results, not the current source cardinality or a source freshness guarantee.

Results and SQL have separate linkable views. Result samples include their
snapshot timestamp and source position.

It never reruns the customer's SELECT for previews. Results refresh automatically;
numeric values are transmitted as text to preserve PostgreSQL precision.
The local source fixture uses publication `pgderive_demo` and URL
`postgresql://pgderive_fixture:local_fixture@source-db:5432/pgderive_fixture`.
Try `SELECT product_id, sum(amount) AS total FROM public.orders GROUP BY product_id`.
The fixture role has replication, source SELECT, and database CREATE privileges
so the engine can provision an owned destination schema in that same database.

The `worker` Compose service uses the same Rust package in a separate process
mode. A supervisor reconciles persisted query records and runs each engine in
an isolated child process with exclusive control-plane and engine ownership.
Restarting the worker resumes existing queries from their durable registrations.
Shutdown closes the control pipe and drains engines through the library's
`run_many_until` entry point. Source catalog/progress/results, control metadata,
and SeaweedFS objects must all survive for recovery; the local stack deliberately
uses disposable tmpfs storage. The object service shares a network namespace
with the worker, preserving the engine's loopback-only HTTP fixture policy.
Only the local sample credentials are copied into a private tmpfs credential
file. Real deployments need HTTPS object storage, TLS database connections,
secret management, and persistent infrastructure. Query lifecycle controls use
the engine-owned restart, rebuild, and removal paths described below.

Dashboard navigation uses organization-specific URLs under `/org/{id}/`.
Connections and queries have separate list, creation, and query detail pages.
Sign-in, signup, and organization creation use their own routes.


### Query lifecycle

Query detail supports pause, resume, and retry through organization-scoped POST
`/api/v1/organizations/{org}/queries/{id}/actions`. Requests include an action and
the current generation; stale/invalid transitions return 409. Pause is asynchronous:
the supervisor closes the engine control pipe, drains committed publication, and
confirms no engine ownership lease or active assigned replication connection remains
before reporting Paused. If source state cannot be observed, it stays Pausing.
Resume and retry fence older attempts with a new generation and preserve SQL and
durable progress. Retry does not bypass incompatible semantic state or rebuild it.

Paused queries preserve committed results, the source slot and durable state.
Source changes are consumed after resume. PostgreSQL can continue retaining WAL
while paused; this does not solve WAL-retention policy. Source rows are never
reset by these controls. The [review checklist](docs/dashboard-review.md) records
completed, partial, remaining and deliberately omitted review requests.

Query edit/rebuild records a pending definition separately from the last completed
SQL and generation. Automatic validation runs before stopping maintenance. The
supervisor drains the previous worker, calls the engine's journaled rebuild, then
commits the new name/SQL and resumes. Connection and publication remain fixed.
Compatible output layouts retain the destination OID; changed layouts atomically
replace the typed table, requiring downstream consumers to rediscover/resnapshot.
A failed rebuild may have completed cutover while retirement remains pending;
retry retains exactly that pending definition. Delete also drains the worker and
uses engine removal for all generations, slots, results and memberships before
removing the control-plane record. Physical object reclamation respects engine
reader roots and GC rules. Cleanup failures retain a retryable query record;
source tables and other queries are never removed.

Connection edit/delete uses optimistic revisions and locks the connection row
against query creation. Renaming does not restart assigned queries. Replacing a
URL or deleting a connection requires no assigned queries, including paused,
failed, or cleanup-pending queries. Replacement URLs undergo the same automatic
checks as onboarding; stored URLs are never returned to the edit form. In-use
credential rotation is not implemented yet. Health probes are revision-fenced and
skip locked rows so old observations cannot overwrite replacement diagnostics.

Query `restart` advances the attempt generation, drains the previous worker, and
resumes the existing SQL and durable source progress. It preserves committed
results and the replication slot; `rebuild` remains the fresh-snapshot operation.

### PostgreSQL connection entry and TLS

Connection creation and unused-connection replacement offer individual host,
port, database, user, password and transport fields, plus a paste-URL mode.
New field entry defaults to `verify-full`: both the certificate chain and server
hostname must verify. `disable` is an explicit unencrypted option for local
fixtures. Pasted URLs without `sslmode` are unencrypted; `require`, `prefer` and
other modes are rejected rather than weakening verification or downgrading.
Source SQL, preflight, publication/slot observations, result reads, workers and
CDC use the same engine transport policy. API/worker metadata URLs follow it too.
The accepted URL options are `sslmode` and `application_name`; the engine owns
session settings and does not forward application-name hints.

Publicly trusted certificates use system trust. For a private CA, mount its PEM
certificate read-only at the same path in both API and worker containers and set
`PGDERIVE_PG_CA_FILE` to that path in both services. The worker passes this trusted
operator path to the engine and replication connector. Do not put filesystem
certificate paths in a customer URL. Deployment secret storage and in-use
credential rotation remain separate work.

### Source discovery and publication setup

Connection Sources inspects readable user tables, columns, replica identity and
publication membership through the selected connection's verified transport.
System and engine-owned schemas are excluded. Search results are bounded to 200
tables, with up to 64 displayed columns per table; truncation is explicit. The
selected publication's readable tables also appear in a collapsible section of
New query. Catalog observations are timestamped and refreshable; they do not
approve SQL or guarantee engine compatibility.

Select ordinary permanent non-inherited tables and choose an unused lowercase
publication name to copy a transaction containing any necessary REPLICA IDENTITY
FULL changes and CREATE PUBLICATION. Identifiers are always quoted. The app never
executes this DDL. Run it in the selected database as the table owner/admin after
reviewing locks and WAL implications for existing replication consumers. Existing
publications are never overwritten. Filtered, column-limited, schema-wide or
all-table publications are flagged; use a dedicated full-table publication.

### Connection credential storage and password rotation

Saved source URLs are encrypted with AES-256-GCM using `ring`. Each write gets a
fresh OS-random 96-bit nonce; the authenticated context binds the ciphertext to
its organization and connection ID. PostgreSQL holds only the encrypted envelope
and a separate safe endpoint summary. No stored URL or password is returned by
connection or query APIs, loaded into edit forms, or passed in process arguments.
API SQL access and worker engine configuration decrypt through the same vault.

`PGDERIVE_CREDENTIAL_KEY_FILE` is required for both API and worker processes. It
must point to a regular file containing exactly 32 random bytes, readable by the
service UID and inaccessible to group/other users (0400 or 0600). Missing, invalid
or incorrect keys fail closed; API startup authenticates all saved credentials.
The key is loaded once per process, and must be the same across API and workers.
There is no environment-variable key, compiled-in default or plaintext fallback.

Local Compose initializes a random key in the **non-database** `credential-keys`
volume, owned by UID 10001 and mounted read-only in API/workers. The root-only
initialization container never overwrites an existing key. Keep this volume when
restarting the local stack. PostgreSQL still uses disposable tmpfs storage.
For deployments, mount a separately managed secret file rather than using the
local initializer; provision it with your infrastructure secret manager. Back up
and restore that key separately from encrypted database backups. Losing it loses
access to saved credentials; replacing the file alone does not re-encrypt data.
KMS envelope wrapping and online encryption-key rotation are not implemented.
Terminate HTTPS before sending connection passwords outside localhost.

Edit a connection to rotate its **password for the same PostgreSQL role**. Change
that password in PostgreSQL first, then save it in Pgderive. Automatic SELECT 1
preflight must succeed before saving. Under one connection/query locking
transaction, Pgderive replaces the ciphertext, increments the connection revision
and requests new generations for active queries. Existing supervisor fencing
drains old workers and resumes their durable state with the new credentials.
This preserves results, physical slots and source progress rather than rebuilding.
Paused queries stay paused and read the new credentials when resumed; failed
queries remain failed and require Retry. Pending lifecycle/rebuild/delete
operations must finish first. Invalid passwords or stale revisions preserve both
saved credentials and desired query state. This endpoint never changes source
host, port, database, role or TLS policy, and never issues ALTER ROLE itself.

This is a hard schema cutover: runtime processes reject the old plaintext `dsn`
column. Existing development records must be sealed offline while API/workers
are stopped, preserving connection IDs and query state, then the plaintext column
must be removed before restarting. The preview stack was converted without
resetting its databases. For an operator performing that cutover, `credential`
is bytea `[0x01, nonce(12), AES-256-GCM ciphertext, tag(16)]`; AAD is the compact
UTF-8 JSON array `["pgderive/connection/v1", organization_id, connection_id]`.
Store `endpoint` as the engine's safe endpoint JSON and preserve all other record
fields. Verify decryption before committing the conversion. Old backups, WAL and
disk pages can still contain pre-cutover plaintext; retire those according to your
retention policy and rotate previously stored PostgreSQL passwords. No legacy
schema reader or automatic migration adapter is included in the application.

### Organizations, members and invitations

Dashboard workspaces use `/org/<slug>` URLs. Creation suggests a readable slug
from the organization name; users can edit it before creating the organization.
The server enforces unique 3–63 character lowercase slugs with single hyphens.
Settings can change the organization name and slug; renaming changes workspace
links but never the immutable organization ID used by APIs, connections, engine
state or workers. Old ID-based dashboard routes and old slugs are not aliases.

Settings has separate General, Members and Invitations views. Better Auth's
server-side organization authorization controls all operations: owners/admins
manage settings, admin/member roles, removals and invitations; members can read
the member list and continue to work with connections and queries. Non-owners
can leave. Removal/leave revokes subsequent Envoy-protected API access, including
for an already signed-in session. Organization membership is checked from the
auth database for each protected request. Ownership transfer and owner removal
are unavailable in this slice, and organization deletion is disabled so it
cannot orphan running queries or durable state.

Invitations are delivered through SMTP and expire after 48 hours. Admins can
resend or cancel; recipients can accept or decline from the email link or the
Your invitations page. Acceptance requires a signed-in account with a **verified,
matching email address**. Email verification is sent from that page and returns
the recipient to the invitation. Canceled, expired, declined or consumed
invitations cannot grant membership. Email/password remains the auth scope;
planned free OIDC SSO is unchanged.

Local Compose captures invitation and verification mail in Mailpit at
[localhost:8025](http://localhost:8025) (`PGDERIVE_MAIL_PORT` overrides the port).
SMTP is exposed only inside the Compose network; the inbox is bound to localhost
and uses disposable tmpfs storage. It never relays mail externally. For a deployed
auth service, supply `SMTP_HOST`, `SMTP_PORT` (587 by default), `SMTP_USER`,
`SMTP_PASSWORD` and `MAIL_FROM`. TLS certificate validation is enabled; port 465
uses implicit TLS, other ports require STARTTLS. `SMTP_ALLOW_INSECURE=true` is
accepted only when `BETTER_AUTH_URL` is localhost for the local mail capture.
Failed delivery returns an error rather than claiming an invitation was sent;
any already-created pending invitation can be resent. Invitation links and SMTP
credentials are not logged. Password reset and general email-verification UX
outside invitation onboarding remain separate follow-up work.

### Organization API keys

Owners/admins create and revoke keys in **Settings → API keys**. Keys belong to
one immutable organization ID and remain valid if the creating admin leaves.
They are automation identities, not personal sessions; explicitly revoke keys
when access should end. Read-only keys can inspect the organization's connection
metadata, sources, queries and published results. Read/write keys additionally
use the existing connection and query mutation endpoints, including lifecycle
and saved-password rotation. They cannot manage organization settings, members,
invitations or other API keys. Members cannot create/list/revoke keys.

The full secret is returned only at creation and shown in the transient save-key
panel. List/get responses contain only safe metadata and an identifying prefix;
Better Auth stores a SHA-256 digest, never the raw key. Key responses use
`Cache-Control: no-store`. No raw key is saved in dashboard storage, a URL or
logs. Keys expire after 90 days and permit 120 verification requests per minute;
clients cannot override permissions, expiration policy or rate limits. Create a
replacement, switch the caller, then revoke the previous key to rotate it.
Expired keys may be removed by Better Auth's cleanup; the list is not an audit log.

Send `Authorization: Bearer <key>` to `/api/v1/organizations/<id>/...` from a CLI
or server. Do not put keys in browser bundles. Envoy forwards the credential to
the self-hosted auth service, which validates its hash, enabled/expiry/rate state,
organization binding and read/write access before supplying a trusted API-key
principal. Identity/auth-method headers from clients are removed at the edge.
API-key requests reject an Origin header; cookie requests retain the existing
exact-origin checks. Explicit invalid Bearer credentials never fall back to a
cookie. Auth-management routes accept session cookies, not Bearer keys, and the
plugin's API-key-to-session feature is disabled. Verification reads PostgreSQL
on each request so subsequent requests after revocation fail immediately.

For example, set PGDERIVE_API_KEY in your shell/secret manager, then run:

```bash
curl -H "Authorization: Bearer $PGDERIVE_API_KEY" \
  'http://localhost:8081/api/v1/organizations/<organization-id>/queries'
```

The dashboard shows a ready-to-use URL with the current organization ID. API
writes use JSON POST bodies just like the existing REST endpoints. HTTPS is
required for deployed clients; localhost remains the local integration target.

### Account recovery and email verification

Sign-in has a Forgot password flow backed by Better Auth's existing reset API
and our self-hosted SMTP transport. Public reset acknowledgments are identical
for known and unknown email addresses, including when SMTP is unavailable.
Reset mail is scheduled asynchronously in the running auth service to keep SMTP
timing/failures out of that response. Delivery failures produce a generic
operator diagnostic without an email address or link; users can request another
link. This slice does not add a durable mail outbox.

Reset links expire after one hour. A token can successfully replace a password
only once, including under concurrent submissions. Passwords must contain 8–128
characters. The native PostgreSQL adapter transaction consumes the token,
revokes the account's existing sessions and replaces the password together;
password-write failure leaves the token, sessions and password unchanged.
Reset completion reloads the sign-in page so revoked session state is discarded;
it does not automatically authenticate the account or sign out a different
account whose cookie happens to be present.

New signups receive verification mail and land at verification guidance (or
return to the invitation they followed). Signed-in users can verify/resend from
the account area or organization onboarding. Verification links expire after an
hour and do not create anonymous sessions. Explicit resends await SMTP delivery
and report failures; signup delivery runs in the background so a mail outage does
not report a committed new account as failed. Ordinary email/password sign-in and
workspace use remain available before verification; invitation acceptance still
requires a verified matching email. Free OIDC SSO remains planned separately.

The reset page replaces the token-bearing landing URL on mount and retains the
token only in component memory. Reloading requires reopening the mail link or
requesting another. Auth responses and the reset page are not cacheable; the SPA
and auth routes set `Referrer-Policy: no-referrer`, and the reset landing route's
NGINX access log is disabled. Deployment proxies and external observability must
also avoid recording reset/verification URLs, request bodies and credentials.

Auth errors map framework codes to useful account messages; unexpected internal
errors are not echoed into auth forms. Generic HTTP 400/404 errors no longer
mention a PostgreSQL connection indiscriminately. HTTP development visits through
`127.0.0.1` or `[::1]` redirect to `localhost` with the same port/path before the
app makes authentication requests. The server's origin allowlist is unchanged;
production origins are never rewritten or broadened. Password reset and email
verification use the Mailpit inbox documented above on the local stack.

Auth rate limits are explicitly enabled with PostgreSQL-backed counters, including
in the container image without relying on NODE_ENV. Per client IP/minute: 30
sign-ins, 10 signups, 10 reset-link requests, 10 verification requests, and 20
password-reset submissions. Other auth paths default to 300/minute. Envoy
**overwrites** `x-pgderive-client-ip` from its downstream connection; auth trusts
only that internal header, not caller-provided forwarding headers. The auth port
must remain private to Envoy. When deploying behind another proxy, configure the
edge trust boundary deliberately; the current setup measures Envoy's direct
peer rather than accepting an arbitrary X-Forwarded-For address.

### Result sample tools

Results offers Copy JSON, Download JSON and Download CSV for the displayed
committed sample (at most 100 rows), including empty results with column headers.
These controls never execute the customer's SELECT or perform an unbounded
export. JSON includes typed columns, raw string values, NULLs, sample timestamp,
source LSN and the has_more flag. CSV uses raw values rather than display digit
grouping, blank cells for NULL and quoted empty strings; spreadsheet import may
conflate these. Formula-like cells (including headers) receive an apostrophe
prefix for spreadsheet safety. Use JSON for exact value preservation, including
large numbers and NULL/empty-string distinctions. Spreadsheet applications may
reinterpret numeric CSV cells when importing them.

New-in-sample highlighting compares complete tuples as multisets between
successful refreshes, including duplicate multiplicities, independent of row
order. It resets on a column-layout change or unavailable result. A row leaving
an unordered, bounded sample does not prove a source deletion; highlights do not
claim insert/update/delete events or a primary key. No key badges are inferred
from names. A failed refresh retains its last sample with an explicit error and
disables exports until refresh succeeds. Samples also age locally: exports disable
when the last successful request is at least ten seconds old, even if a pending
request has not failed yet. Download/copy actions capture one sample
response; they never mix rows from different refreshes.

### Query error diagnostics

Automatic creation/rebuild preflight returns a `diagnostic` alongside the human
message: category, stable code, guidance, optional PostgreSQL SQLSTATE/position,
and an in-app documentation URL. Categories distinguish query rejection, source
setup, connection, permissions and timeout problems. Rejection never persists a
new query or replaces a running definition. Worker failures persist matching
structured diagnostics; retries and new operations clear them. Generic worker
exit reports stay generic when there is no trustworthy underlying cause.

A SQL position is supplied only for PostgreSQL `Original` positions from preparing
the exact submitted SQL. Internal catalog/rewritten SQL positions and runtime
positions are not presented as user-query locations. The engine compiler currently
does not expose exact source spans, so its rejections have no underline. The
editor converts PostgreSQL's one-based Unicode character position to UTF-16
without splitting surrogate pairs, and clears diagnostics when SQL is edited.
No message-text parsing guesses an error category or SQL span. Source/internal
errors do not echo arbitrary engine context or PostgreSQL detail/hint/query fields.

`/support/sql` serves a selected set of canonical engine support contracts, built
from `engine/docs` by the dashboard prebuild step. Markdown renders as text (raw
HTML is disabled) and only included-document/fragment links are navigable. Error
links open a separate tab to preserve unsaved SQL. No private GitHub URL is used.
The generated bundle under `apps/dashboard/src/generated` is ignored by Git.
