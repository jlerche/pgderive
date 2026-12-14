# Pgderive

Pgderive incrementally maintains PostgreSQL query results from committed source changes.

- [`engine/`](engine/) contains the Rust engine, worker, PostgreSQL harnesses, and engine documentation. Run engine Cargo commands from this directory.
- [`web/`](web/) contains the Vite and React landing page for pgderive.com.

Run `./scripts/check.sh` from the repository root to check the engine and control plane. See the [engine README](engine/README.md) for local setup and the [web README](web/README.md) for development and deployment.

## Start here

Use the [local example](engine/examples/local/README.md) for an isolated
snapshot, update, restart and native comparison. Use Compose below to try
the dashboard and API. The service is in development.

- [SQL compatibility](engine/docs/postgres-capabilities.md) and [publication semantics](engine/docs/postgres-compatibility.md)
- [Worker health and WAL](engine/docs/worker-health.md), [storage](engine/docs/tenant-storage.md) and [failover](engine/docs/backup-failover.md)
- [Production qualification](engine/docs/production-qualification.md) and [benchmark methods](engine/docs/performance-benchmarks.md)

Each managed query uses a separate process, logical slot and decoding stream.
Reserve an extra slot per concurrent rebuild. Account for the connection load and WAL retained by the oldest slot. Publication
can combine consecutive complete commits. Results can lag and intermediate
states can be skipped. A stopped worker leaves the last committed table readable.
Monitor retained WAL externally even when the dashboard is closed or stale.
Set a source retention cap and plan for a rebuild on slot loss. Managed queries
warn at 64 MiB of retained WAL or backlog. Check the Replication tab for slot headroom, including paused queries. These warnings do not cap disk use.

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
signing in, and signing out. Local Compose routes verification, invitation and
password reset messages to [Mailpit](http://localhost:8025).

## Try a maintained query

Create an organization, then add the local source connection
`postgresql://pgderive_fixture:local_fixture@source-db:5432/pgderive_fixture`.
Choose publication `pgderive_demo` and submit this query.

```sql
SELECT product_id, sum(amount) AS total
FROM public.orders
GROUP BY product_id
```

Open Results to see the initial total of 100. Run this in the local fixture
to increase the total to 125.

```sh
docker compose exec source-db psql -U postgres -d pgderive_fixture \
  -c 'UPDATE public.orders SET amount = amount + 25 WHERE id = 1'
```

The overview names the destination table you can read with ordinary SQL.
See [operating the dashboard and API](docs/control-plane.md) for connection
setup, credentials, lifecycle operations and result samples.

## Compare with PostgreSQL refresh

After installing the [test dependencies](engine/README.md#quality-gate), run
`./scripts/check_control_plane.sh --compare-refresh` separately on an idle host.
The fixture compares one managed query against one blocking native refresh per
commit, then measures the cost of running 5, 10, 25 and 50 independent copies
on one publication. It uses disposable PostgreSQL 17 clusters with increased
connection and replication limits. Allow enough memory for 50 worker processes.

The fixture starts with 100,000 orders in 1,000 groups. Each of 30 updates
waits for all totals to become visible before submitting the next. The report
includes commit-return to observation times and source WAL generated during
each series. It checks every final result against a native SELECT including
duplicate multiplicity. Find JSON samples in
`artifacts/control-plane/run-*/benchmark/gate.log`.

This is a short test with a coverage build and 250 ms supervisor polling.
Bootstrap, long-term checkpoint costs and cloud charges are outside the
measurement. Use [growth qualification](engine/docs/production-qualification.md)
before sizing a deployment.
