# Object storage configuration

Workers also require a shared durable `tenant_storage` manifest endpoint. See
[tenant-wide storage](tenant-storage.md) and `worker.example.toml`. Worker object
keys are logical IDs; physical packs are owned and reclaimed by that authority.

For an HTTPS S3-compatible service, replace the entire example object-store
section, including its inline credentials:

```toml
[object_store]
endpoint = "https://objects.example.com:443"
bucket = "application-results"
region = "us-east-1"
credentials_file = "/run/credentials/pgderive/s3.json"
# ca_file = "/etc/pgderive/object-store-ca.pem"
```

The endpoint must be an origin: no userinfo, path, query or fragment. HTTPS
requires an explicit region. Normal system certificate trust and hostname
verification remain enabled; `ca_file` adds a PEM trust root. Loopback HTTP with
an explicit positive port is supported only for local fixtures using a bucket
whose name starts with `pgderive-`.

A credential document contains `access_key_id`, `secret_access_key` and an
optional `session_token`. File credentials require Unix, a regular file with no
group or other permissions (for example mode 0600), and at most 65536 bytes.
Unknown fields, missing/empty credentials and malformed JSON are rejected.
Errors do not include document contents. Nonblocking descriptor opening prevents
FIFO paths from hanging startup; the opened descriptor is checked before reading.
Protect parent directories and provision the file through your secret manager.
Credential files are read when constructing the client; rotation requires a
worker restart. Storage configuration requires `credentials_file`; inline
credential fields are rejected. For local fixtures, copy `s3.example.json` to a
private file with `install -m 600 s3.example.json s3.local.json`.

Before initial query registration, HTTPS startup performs a read-only HEAD probe
under the owned prefix. Missing probe objects are expected. The probe verifies
transport, certificate validation and readable-object access; it does not prove
PUT permission or durability. Objects still use conditional create-only PUTs.
Publication remains object PUT, then atomic PostgreSQL membership/result/progress
COMMIT, then slot acknowledgement. Client retries are disabled so worker recovery
continues to reconcile failures against authoritative PostgreSQL state.

The common gate runs the actual Rust S3 client against an owned non-loopback TLS
proxy to SeaweedFS. It checks rejection of a wrong CA and hostname before initial
registration, conditional signed PUTs with a session token, native PostgreSQL and
independent memory equality, simultaneous source changes and cold restart. This
qualifies this private-network fixture, not AWS or another cloud provider, remote
host failure durability, or production capacity. The proxy records header presence
and create conditions without recording credentials or signature values.

## Bounded garbage-collection deletes

Collection completes bounded root marking and managed-object enumeration before
issuing deletes under the lifecycle barrier. It submits at most 256 candidate
paths per adapter stream and finishes that stream before submitting another.
A request error or an object error inside HTTP 200 stops the sweep before
protection retirement or metadata COMMIT. Retry re-enumerates; deleting an
already missing object is idempotent. Quiescence, unknown-object retention and
late-PUT namespace protection keep their existing contracts.

The pinned S3 adapter implements even a singleton `delete()` as a bulk-delete
POST. An actual-adapter local HTTP fixture measures 513 singleton POSTs versus
three batches of 256, 256 and one path. Its partial-error retry deletes all keys,
including 255 keys already removed by the first attempt. This measures request
amplification, not cloud latency or capacity.

Immutable blocks store canonical full-tuple weighted rows, compressed independently
with Zstd level 6 per block. Each compact JSON row starts with an ASCII record
separator (0x1e). One line feed ends the block. The encoder escapes control
characters inside strings. Framing costs one byte per row plus one per block.
For equal-width rows in a block up to 16 KiB, the writer compares adjacent
rows. If more than half the bytes match at corresponding positions, it keeps
the first row intact and stores subsequent byte differences modulo 256.
It groups differences by row when the row width in bytes is less than the
row count, and by byte position otherwise. The difference between adjacent
record separators is zero.
A raw NUL cannot occur in JSON, so the first zero identifies the row width.
The reader checks that width against the row count and verifies the separator
differences as it reconstructs the rows. Both directions use at most 16 KiB
of temporary space for differences. Other blocks keep their JSON framing.
The reader checks record boundaries and the declared row count before
deserializing rows. Only a previously verified block can use direct point lookup. The writer targets 16 KiB decoded JSON per block and packs
compressed blocks into `pgderive/pack/<sha256>` objects, targeting 4 MiB per
pack. A root at `pgderive/batch/<sha256>` is a single Zstd frame containing
JSON. Its digest covers the stored frame. Reads and garbage collection verify the
digest before decoding. The required root field `schema` identifies the tuple schema.
Pack numbers exist only during writing. Each leaf records the resolved pack
location, so renumbering a writer’s packs cannot change the stored digest.
The root holds an inline leaf or points to a paged index
with block ranges, hashes and tuple fences. Empty batches have neither. Point
reads use resident or pinned bytes first. An unplanned key lookup fetches only
the missing part of the selected compressed block. The reader authenticates
the complete block before decoding. [Read-ahead](compressed-range-cache.md)
can cover neighboring blocks for sequential probes, batched prefetch and scans. Packs can contain
multiple blocks, and roots can reference multiple packs. PostgreSQL stores coarse root membership.

When preparing statistics probes, the reader combines missing index frames
from the same pack within a 256 KiB window. A GET may bridge contiguous uncached
siblings between requested frames if the parent identifies every skipped page.
Each GET must fetch fewer skipped bytes than requested bytes. Across all GETs,
a probe group can hold up to 32 skipped frames totaling at most 128 KiB
until the requested reads finish. The reader then caches verified siblings
using spare capacity. A damaged sibling is discarded. Each requested frame
must pass its own checksum and index validation. Cancelling the group
cancels its outstanding reads.

During compaction the writer estimates how much of each source pack the new
root references. At or below three-quarters coverage, it can move a complete cached block
directly into a pending upload if the block fits. It checks the full range
is resident before appending and verifies the copied bytes before recording
the new location. A mismatch invalidates the cached window and fails the
operation before upload. A cache miss leaves the original block reference intact.
Copies are limited to three times the new payload in the pending pack.
No additional data GET or PUT is scheduled for the copy. The new index records
the actual location, and collection still follows published root membership.

Pack descriptors contain the canonical path and
size. The final path component is the SHA-256 digest. A separate digest field
is rejected. Inline leaves fit within 16 KiB of decoded metadata and the
configured root limit. External leaves describe up to 64 blocks. A branch
can reference up to 64 children, so a default root with 4,096 blocks needs
only one level above its leaves. The reader verifies the full object size,
returned range and checksum on each bounded root GET.

Use fresh catalog and manifest schemas and a fresh top-level object prefix for development fixtures. Ownership checks include every ancestor of the configured prefix.

Decoded JSON is capped at 8 MiB per block or root,
stored packs at 8 MiB + 64 KiB, and Zstd frames/windows are checked before rows
are exposed. A single wide block may exceed either soft target within those hard
limits. Streaming block-byte budgets refer to uncompressed JSON. Each root's pack PUTs
complete before its root PUT. All root PUTs precede PostgreSQL publication.
Acknowledgement waits for checkpoint-covered durable progress.

Workers enable Foyer by default. Each tenant in a worker process gets a
1 MiB weighted memory tier and 128 MiB of disk for encoded immutable blocks
and index frames. Queries share the device and write queue within that tenant.
Keys include the durable catalog ID. Separate processes use separate devices.

By default the worker creates a private directory in `TMPDIR` or, when unset,
`/var/tmp`. Mount this location on local disk for a disk-backed tier. A tmpfs
mount uses RAM. Once the device opens, the worker unlinks temporary files.
The OS reclaims their space on exit, including SIGKILL. To reuse disk contents
across restarts, configure a dedicated path on the same worker host.

```toml
[encoded_cache]
directory = "/var/cache/pgderive/my-tenant"
memory_bytes = 1048576
disk_bytes = 134217728
```

Each field is optional. An override applies to the entire tenant in that worker
process. Multiple explicit configurations for one tenant must agree. Different
tenants need disjoint directories. Disk capacity must be a multiple of 16 MiB
and at least 64 MiB. The weighted memory tier must be at least 256 KiB.
Each device reserves `memory_bytes` plus 1.5 MiB for disk write staging from
the shared cache pool. The charge follows the directory lease through asynchronous
shutdown. A key and payload larger than 252 KiB combined bypass this tier.
Decoded blocks have a separate execution cache limit. A directory lease prevents
concurrent recovery/writes, including asynchronous cache shutdown.

After a successful data or index pack PUT or byte-for-byte collision check, each writer
seeds the cache with encoded blocks and index frames, including blocks at
nonzero offsets in shared uploads. Foyer submits entries to disk on insertion.
Writers sharing a cache count page-aligned submissions together. Before
exceeding one 256 KiB staging buffer, a writer waits for the flusher and
reclamation. Each seed attempt has a 10 ms deadline including lock wait.
After a timeout, subsequent uploads skip seeding until the outstanding
drain completes. Foreground fills do not wait for staging. Slow disks,
concurrent fills and cache pressure can still drop submissions.
Publication can still fail. Unreferenced entries expire by
normal cache eviction. The reader checks hits against the expected SHA-256
and fetches from object storage on corrupt or failed cache reads.

The full navigation budget holds decoded index nodes. The reader uses Foyer
for compressed frames. Private scans retain their own bounded windows.
Garbage collection can read Foyer frames without promoting disk hits. It charges
retained copies to the shared cache pool and verifies the full pack checksum.
If a frame is missing or the pool declines a copy, collection loads the
authoritative index from object storage.

Recovery always bypasses both cache tiers and verifies durable
objects before attaching shared caches. Cache contents are disposable and confer
no authority to publish or acknowledge WAL.

Compaction streams consolidated weighted rows in-process and advances the
physical membership generation independently of logical time. The worker holds
an upload reservation through the fenced PostgreSQL publication of the new
membership. Physical garbage collection runs separately.
