# Production qualification

**Pgderive has not qualified for production deployment.** Correctness gates
and bounded GC admission can pass without demonstrating sustainable service at a
specified state size and offered load. Do not infer weekly uninterrupted operation
from logical-time controller tests or scaled component replay.

The current capacity contract includes 4,096 live/protected roots, 262,144 marked
objects or sealed upload ledger entries, and 16 MiB of coarse GC metadata.
Collection consumes one global page of at most 1,000 objects per turn and bulk
DELETEs at most 256 paths per application batch. The default worker admits eight
workspace phases and sixteen object-store API operations. These bound specific
resources rather than whole-process retained bytes.

## Acceptance that must pass

- The common gate covers Rust/Python checks, sequential PostgreSQL
  transaction/CDC/publication/recovery/ACK tests, worker regressions, rebuilding,
  line coverage and dependencies. The full profile adds the complete supported
  query matrix and release fault/health checks.
- Fast paged-GC validation must cover more than one page, partial failure, cursor
  publication rollback after physical DELETE, fresh-process/cache continuation,
  active readers, unknown objects, late PUTs and mid-pass namespace closure.
- The existing optimized `maintenance-v1` workload and original cost/growth ceilings
  must pass without relaxing their thresholds. Complete natural large merges,
  final drain, cold reopen and the independent result oracle remain included.
- Whole-worker retained allocations and pinned cache/read/upload memory need a
  declared budget at the target query/state sizes. Concurrency limits alone do
  not qualify RSS.
- End-to-end CDC, sink publication and source acknowledgement must maintain bounded
  lag under the declared constant change rate through growing retained state,
  repeated largest-tier consolidation, GC passes and injected failures. Upstream
  WAL retention and object-store request allowance must stay within their limits.

The latter three items remain open where the recorded evidence is red or absent.
No deployment or production-ready claim is authorized by the first two alone.
The [steady-growth evidence](steady-growth.md) records exact runs and failures;
ignored benchmark directories retain binaries, source hashes and raw results.

## Release evidence (2026-12-14)

The full gate passed on the v5 engine with 968 worker results, six commit
faults, five witnessed process kills, restart and 424 native-oracle histories.
The offline-source test now checks that healthy writes leave less than half
of a shared pack live before releasing the physical collection lock. After the
full run, the assertion was tightened to require relocation from that same pack.

## Maintenance evidence (2026-12-14)

The unchanged [maintenance-v1 workload](performance-benchmarks.md) compares
`cc7d545` with [v5 compressed roots](storage-configuration.md). Counts include
bootstrap and final drain. These are component requests, not cloud invoices.

| Starting rows | Workload | Previous bytes | v5 bytes | Byte ceiling | PUTs in both | PUT ceiling |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 512 | Fixed | 2,182,674 | 1,472,677 | 2,114,565 | 992 | 1,028 |
| 8,192 | Fixed | 4,793,256 | 3,828,948 | 4,772,791 | 1,062 | 1,054 |
| 8,192 | Growing | 3,960,193 | 3,290,063 | 4,038,000 | 739 | 726 |

All three total PUT byte ceilings and cold-root locality passed. Both larger
cases exceeded their PUT count ceilings and the growth limits for index reads
and foreground GETs. The growing case also exceeded
maintenance time and transfer growth limits. All three v5 runs failed the
small fixed case's largest-tier CPU growth check.

Keep these thresholds fixed. Measure index frame misses and requests per
completed merge before changing the layout again. The component replay
excludes live PostgreSQL and network storage latency. Production still needs
a measured memory plateau and sustained end-to-end growth and recovery runs.
