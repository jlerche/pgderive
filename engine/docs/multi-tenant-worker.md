# Concurrent tenant queries

Run independently owned queries on one runtime:

```sh
pgderive_worker --resources process.example.toml tenant-a-query.toml tenant-b-query.toml
```

Every `[worker]` configuration requires `tenant_id`, a nonempty identifier of at
most 128 ASCII letters, digits, dots, underscores or hyphens. Queries keep private
source connections, decoded values, arrangements, results and replication slots.
Tenant IDs bind ownership and resource accounting; the trusted SaaS control plane
must authenticate tenants, authorize queries and select credentials. These guards
do not make arbitrary tenant-supplied configuration or SQL safe to execute.

A catalog schema has one immutable tenant owner and catalog UUID. Multiple queries
of that tenant can share its catalog and logical object root, with distinct query
IDs, result tables and slots. Catalog UUIDs isolate logical keys, so different
catalogs may reuse logical root names. Every worker requires an independent
`tenant_storage` authority; compatible queries share physical uploads across
catalogs and source databases. See [tenant storage](tenant-storage.md) for its
durability, reclamation, capacity and deployment requirements.
PostgreSQL ownership and conditional-create S3 markers reject foreign physical
storage authorities and ancestor/descendant physical-root collisions, including
separate processes. Markers live under `.pgderive-ownership/` at bucket root; credentials
need read and conditional-create access there in addition to the data prefix.
Claims and ancestor branch markers persist after query deletion. Reusing a claimed
physical root for another manifest/tenant is intentionally unsupported. Existing unbound catalogs
or nonempty unbound roots are rejected: provision fresh owned namespaces.

`--resources` reads strict process-level TOML. Defaults are 64 configured queries,
64 per tenant and separate pools of 128 MiB each for retained cache, memtables,
decoded cursor pins and encoded uploads.
Each tenant may borrow up to the whole pool by default. Set smaller tenant ceilings
for a shared SaaS process. Query cache and memtable settings remain additional
local ceilings. Unused shared capacity can be borrowed by another query or tenant.
No decoded cache entries or logical state are shared between tenants. Encoded
Foyer caches reserve their weighted memory tier plus 1.5 MiB per directory
until shutdown releases ownership. The default 2.5 MiB reservation and 128 MiB
disk tier apply once per tenant per worker process. The API currently starts a
separate process per query. Budget for each process separately.
Each default device opens eight 16 MiB partitions and one lock file. For
eight active tenants in one process, budget 1 GiB of local disk and 72 file
descriptors for the caches alone. Allow additional space for spills, and
remember that a tmpfs-backed cache consumes memory.

A 128 MiB
cache pool can cover at most 51 default tenant reservations, with very little
space left for other cache families at that count. Startup rejects reservations
above either ceiling. That allowance covers two 256 KiB disk
buffers, their input payloads, a 256 KiB submission threshold and one extra
entry. The threshold is a pressure check, so concurrent submissions can
overshoot. Reserve additional RSS headroom for transient copies, simultaneous
submissions, allocator overhead and Foyer’s disk index. Persisted
encoded-cache keys include the tenant ID and durable catalog UUID, so reassigning
a stopped worker's cache directory cannot produce cross-tenant or cross-catalog
hits. Worker reads never fall back to unscoped cache entries.

Charges follow retained allocation owners, including evicted rows pinned by readers,
old memtables, candidates and checkpoints. Retained cache families use the shared cache
pool. Pressure and sampled diagnostics retire expired allocation credits.
Diagnostic usage and high-water credits may conservatively include expired
weak-backed reservations awaiting a sweep. Cache pressure evicts disposable
entries. Memtable pressure requests checkpoints from the affected tenant or,
when the process pool is full, from peers. Flushing read caches would not free
memtable credit. A blocked complete epoch
is retried without consuming more source transactions. Recovery is serialized and
can checkpoint reconstructed published prefixes before continuing WAL replay.
An intrinsically oversized input fails with a capacity error.

Decoded cursor allocations require credit even with local retention disabled.
Cached pages keep their cache credit through the last reader, including after
eviction. Private scan windows, retained navigation nodes and prefetch guards
also use cache credits. The separate `pin_bytes` and `pin_bytes_per_tenant`
limits cover uncached full pages, verified raw pages with offsets and selected
rows. This ensures a prefetch guard cannot consume the workspace required to
decode its own window. Diagnostics expose the pool in `capacity.pins`.
Size it for simultaneously pinned pages across overlapping runs and the next
page while a cursor advances. A required pin above the tenant ceiling fails
permanently. Shared contention uses bounded worker retries. Decompression
and deserialization scratch space remain outside this accounting.

The process pool `upload_bytes` and its tenant ceiling
`upload_bytes_per_tenant` cover encoded data packs, packed index buffers and
compressed roots. The writer reserves the full Zstd output bound before
allocating each frame. Optional relocation reserves the block length before
copying resident bytes and releases it on a partial miss. Charges include
vector spare capacity and both allocations during buffer growth. Queued sibling payloads remain charged until consumed.
If the combined allocation cannot fit, siblings upload separately and optional
relocation leaves the original block in place. The last owner of the uploaded
bytes releases the reservation, including
when a PUT fails or a checkpoint is cancelled. Diagnostics report these
charges in `capacity.upload`. A single allocation exceeding its tenant limit
fails permanently. Contention uses the bounded worker retry policy. Size
the pool for simultaneous inputs and replacement buffers during coalescing.

Codec scratch buffers, uncompressed row encoding, object-store adapter copies
and transport buffers are outside this pool. Tenant storage batching has its
own [buffer limit](tenant-storage.md).

These are retained-allocation limits, not RSS or full heap limits. Runtime stacks,
connections, CDC buffers, bounded operator workspaces, metadata and allocator
fragmentation require additional memory. Query execution limits still bound their
own temporary work. A container memory limit needs headroom above these budgets.

SIGINT and SIGTERM request durable drain from every query. A terminal query failure
is attributed and leaves healthy peers running; the process reports degraded
status and exits unsuccessfully once its remaining queries stop. Shared accounting
invariant failures drain all peers. Failed final checkpoints cannot produce a
successful shutdown. JSON diagnostics include tenant/database/catalog/query
identity and process capacity totals with only the emitting tenant's usage.

## Worker placement goals

A worker should host queries across PostgreSQL connections and tenants.
The engine accepts a fixed set at startup. The [local supervisor](../../services/api/src/jobs.rs)
claims individual queries and starts one child per query. Supervisors can
share a control database. The [placement check](../../scripts/check_control_plane.py)
fills six positions across two tenants, adds a second supervisor and verifies
that a seventh query runs there while all seven process the same source commit.
This tests admission and ownership. Moving a running query remains future work.

Before pooled capacity, the [historical experiment](multi-query-memory.md)
measured mean RSS of 75.21 MiB for two queries on one tenant and 193.87 MiB
for six queries across three tenants.
The difference averaged 29.67 MiB per added query over 90 seconds. The
workload mix also changed. Use that figure for initial estimates only.
Measure worker overhead separately and leave room for concurrent checkpoints,
cold recovery and growth under the current shared pools.

When a query degrades its peers, the scheduler should be able to move just
that query. Verify that the old owner can no longer publish or acknowledge
WAL before the new owner resumes from durable progress on the same slot.
Exercise a crash during transfer and compare results with PostgreSQL.
Measure peer freshness and WAL backlog throughout the move.

## Capacity test

The manual capacity test measures reservation and diagnostic cost with
100,000 weak-backed cache entries.

```sh
cargo test --locked --lib pooled_ -- --ignored --nocapture
```

Under pressure, admitting a cache entry can trigger a registry sweep.
