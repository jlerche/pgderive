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

Run `python3 scripts/check_control_plane.py` with the stack running to create
two disposable users and an organization and verify the access boundary.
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
Planned account flows include email verification, password reset, and
organization invitations. OIDC SSO will be available out of the box at no
extra charge.

After signing in, create or select an organization to register and test a
PostgreSQL connection. The local Compose fixture URL is
`postgresql://pgderive_fixture:local_fixture@control-db:5432/pgderive_fixture`.
A test opens the connection and runs `SELECT 1`. The test supports PostgreSQL
connections without TLS and does not check CDC privileges. This local
prototype stores connection URLs in the control-plane tmpfs database and
returns only connection IDs and names to the dashboard.

The Queries form saves SQL drafts against a connection in the selected
organization. Drafts preserve the SQL text and are listed after reload.
They await engine validation and worker activation. Creating a draft checks
that the connection belongs to the same organization in the database insert.

Dashboard navigation uses organization-specific URLs under `/org/{id}/`.
Connections and queries each have a list and a dedicated creation page.
Saved query drafts have detail URLs that support browser reloads and links.
Sign-in, signup, and organization creation use their own routes.

Query detail pages can validate drafts using the engine's source inspection,
compiler, and result-description path. Supply an existing full-table publication.
Validation reports are for the inspected database snapshot and do not activate
the query. The local source fixture uses publication `pgderive_demo` and URL
`postgresql://pgderive_fixture:local_fixture@source-db:5432/pgderive_fixture`.
