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
v5 with the [v6 pack format](storage-configuration.md). Counts include
bootstrap and final drain. Reads count store calls including HEAD. These are
component requests, not cloud invoices.

| Starting rows | Workload | v5 reads | v6 reads | v5 PUTs | v6 PUTs / limit | v6 PUT bytes / limit |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 512 | Fixed | 1,779 | 1,265 | 992 | 992 / 1,028 | 1,469,673 / 2,114,565 |
| 8,192 | Fixed | 11,273 | 9,542 | 1,062 | 1,054 / 1,054 | 3,817,655 / 4,772,791 |
| 8,192 | Growing | 11,935 | 9,586 | 739 | 723 / 726 | 3,270,599 / 4,038,000 |

Three optimized v6 replays passed all absolute PUT ceilings, cold-root
locality and the small fixed case. Both larger cases still failed growth
checks. Fixed-state total and foreground requests per change and index bytes
grew too quickly. Growing-state read and write bytes, maintenance time,
index requests and bytes, and comparable-merge foreground requests remained
over budget. The two larger cases merged exactly the same 454,364 and
386,934 input rows as v5. The growing case's early window merged 24,564 rows
for 2,193 changes. Its late window merged 60,006 for 2,011 changes, including
two 19,006-row merges. Both windows count in full.

The separate storage-growth gate passed. For 256 single-row appends against
2,000 through 128,000 retained rows, all four sizes required 248 reads and
518 PUTs, peaked at 18 roots and passed the weighted-bag oracle after reopen.
The steady workload with mixed probes still failed. At 524,288 rows v6
needed 655 reads and 50,381,495 bytes versus v5's 650 reads and 48,837,144
bytes across two cycles. Of the second cycle's 40,088,865 foreground data
bytes, 34,651,962 were repeated range reads.

Evidence is in the ignored fast-validation directories `readiness-v5`,
`v6-maint`, `v6-maint-2`, `v6-maint-3`, `v6-growth` and `v6-steady`.
The v6 core gate passed 1,020 Rust tests, 191 live worker results plus rebuild
and 424 native-oracle histories with 96.85% engine line coverage. The first
gate caught an obsolete assertion that counted an extra HEAD. GC now has to
mark all three objects with exactly two requests. Full v6 release testing,
memory plateau and sustained end-to-end growth and recovery remain open.
