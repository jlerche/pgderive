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

## Release decision

**100% means all 11 gates below pass on the same release candidate.**
Any other outcome blocks release. Report each gate as **pass**, **fail** or
**unverified**. Do not convert partial results into a readiness percentage.
A measured violation is a failure. Missing, incomplete, skipped or different
candidate evidence is unverified. Preserve failures and link their resolution.
A passing rerun alone cannot dismiss a failure on the same candidate.

Record the source commit, binary digest, effective configuration and evidence
paths for each release attempt. Use the same code and deployment settings
throughout, allowing test instrumentation required by each gate. Never combine
passes across candidates. Keep historical evidence attached to its original
candidate. This supersedes weighted scoring, including the 95 points previously
reported for `7e5241e`.

The target is one PostgreSQL 17 aggregate query on Linux, glibc 2.43,
`MALLOC_ARENA_MAX=2`, `MALLOC_MMAP_THRESHOLD_=131072`, default worker
threads, default cache settings, proxy scale 1, 12,000 initial rows and
1,000 groups. Offer 1,000 changes/s with the varied transaction mix.
Use the [performance contract](performance-benchmarks.md#growing-state-and-recovery-qualification) and the
thresholds and workloads at `7ee7300` as the fixed baseline. A change to the
release criteria requires explicit agreement before use. Report new findings
separately, without retroactively rescoring earlier work.

| Gate | Required passing evidence |
| --- | --- |
| 1. Core | Repository `./scripts/check.sh` succeeds, including native-oracle histories, PostgreSQL, control plane, lint and at least 80% production line coverage. |
| 2. Full release | `./scripts/check.sh --full` succeeds, including fault, health and restart scenarios. |
| 3. Garbage collection | Live paged, cohort and collection scenarios pass, including partial DELETE retry and mark integrity. Evidence from the full gate counts. |
| 4. Component correctness | Optimized `correctness` and `storage-growth` both pass, including sparse decode, cold reopen and the independent weighted oracle. |
| 5. Maintenance | Three consecutive isolated optimized `maintenance` passes, including request cost, comparable merges and final drain. |
| 6. Fixed work | Optimized `steady` passes both controls and all limits for retained and reclaimed caches. For 8,192 changes, each of GETs, bytes fetched, decoded bytes and simulated I/O time at 524,288 rows must be at most 1.25 times its value at 262,144 rows. |
| 7. Live growth | Both 600 and 5,400 seconds of uninterrupted `growth` pass every absolute and relative check, including doubled source rows and large merges at two distinct checkpoints. |
| 8. Live churn | Both 600 and 5,400 seconds of uninterrupted `churn` pass every check with unchanged source cardinality. |
| 9. Live recovery | 600 seconds of `recovery` passes with both witnessed crashes, continued input, same-slot recovery and final drain. |
| 10. Memory | Across all live runs, each process and tenant stays within each 128 MiB budget for cache, memtables, read pins and uploads. Sampled RSS stays within 4 GiB. Growth and churn meet the late peak RSS limit of 1.10 times early peak plus 16 MiB. |
| 11. Extended operation | An uninterrupted 86,400-second `growth` run passes the same checks, with observed GC progress, native comparisons, safe acknowledgement and final drain. |

For gates 4–6 run `python3 scripts/fast_validation.py --release --mode MODE
--output DIR` from `engine`. Use a fresh evidence directory per run.
For gates 7–11 run `python3 scripts/performance/soak.py --qualification MODE
--duration SECONDS --binary PATH --output DIR` with the settings above.
Require every applicable harness assertion, including native equality, WAL,
storage cost, rate, backlog, latency and durability. Use logical time during
development. Reserve all paced runs and full release qualification for final
validation. A simulation cannot qualify a live gate.

## Qualification at `7e5241e` (2026-12-16)

**This historical evidence applies to the single-query workload on Linux with glibc 2.43.**
For all five live runs, launch with `MALLOC_ARENA_MAX=2` and
`MALLOC_MMAP_THRESHOLD_=131072`, default worker threads, 1,000 changes/s
and proxy scale 1. These allocator settings are external to the manifests
and do not change product defaults. Both allocation behavior and code changed
since the prior qualification, so the RSS improvement cannot be attributed
to code alone.

The full gate passed 1,044 active engine tests and 968 worker checks with
96.86% line coverage (`sparse-slot-full.log`, `worker/run-joBdYXNc`).
All seven optimized runs passed (`fast-validation/slots-final-*`).
Growing maintenance used 3,939 GETs and 30,133,137 bytes. Default growth,
churn and recovery each passed 600,127 changes. Growth witnessed two or more
qualifying large merges. Both recovery restarts caught up within 2.38 seconds
on the same slot. An earlier growth run at `0d784ce` sampled 1,001 pending
changes against a limit of 1,000 (`performance/credits-growth`). The candidate
passed the unchanged check, but recurrence remains possible.

### Memory evidence

Across `performance/slots-{growth,churn,recovery,sustained,churn90}`, all
225,369 capacity observations, including 111,464 publications, stayed within
the four 128 MiB limits per process and per tenant. Peak charges in bytes
were 134,111,475 for retained cache including prefetch, 2,155,910 for memtables
including pinned immutable data, 70,028,939 for decoded read pins and
6,307,954 for uploads. Cache headroom was under 104 KiB. Charges can outlive
allocations until a sweep. These limits cover accounted resources only.
The separate 4 GiB RSS check uses periodic samples and can miss brief spikes.

Each 90-minute run used one uninterrupted worker and passed nine native
comparisons. All five runs ended with safe acknowledgement, matching
publication and checkpoint times and empty journals. The following medians
use the final 30 pre-drain RSS samples in consecutive groups of ten at
30-second intervals.

| Workload | Changes | Final source rows | RSS medians in MiB, minutes 75–90 | Peak RSS in bytes |
| --- | ---: | ---: | --- | ---: |
| Growth | 5,384,800 | 1,806,933 | 69.953 / 69.791 / 69.846 | 74,514,432 |
| Churn | 5,399,711 | 12,001 | 38.898 / 38.951 / 39.004 | 40,898,560 |

Growth went from 1,512,972 to 1,802,869 rows during those samples. Both
runs passed their relative RSS limits. This plateau covers the measured interval only. Earlier growth showed a roughly 2 MiB step,
and longer runs could expose further increases.

### Deployment blockers

**Sustained churn passed. Sustained growth failed.** Sink visibility p95
rose from 30.09 to 169.50 ms against a 46.13 ms limit. Processing p95 rose
from 15 to 142 ms against 23.5 ms. Both medians, CPU, preparation, Class B
requests, attempts and response bytes per change also failed growth limits.
The last ten intervals including drain fetched 17.97 times the requested
foreground bytes. Resolve amplification and processing cost before the
24-hour qualification.

For fast iteration, the same 5,400,055 logical changes took 141 seconds
with input reuse (`fast-validation/virtual-sparse-slots`). Foreground GETs
fell from 49,067 to 48,154 and bytes from 15,323,422,707 to 15,148,933,665
versus `virtual-growth`. This replay earns no live credit.

## Qualification at `1b53e29` (2026-12-16)

The full gate passed 1,042 active engine tests and 968 worker checks with
96.86% line coverage (`indexed-final-full.log`, `worker/run-XVkpZTgZ`).
All seven optimized profiles passed (`fast-validation/indexed-final-*`).
Growing maintenance used 3,968 GETs and 29,986,912 bytes. Default growth,
churn and recovery each passed 600,127 changes with safe acknowledgement,
native equality and an empty journal. Both witnessed recoveries caught up
within 2.38 seconds. All 16,547 publication samples stayed inside the four
credit limits (`performance/indexed-{growth,churn,recovery}`).

**Sustained growth still failed.** Compact point pages reduced 90-minute
peak RSS from 156,688,384 to 114,806,784 bytes. The limit was 108,425,625.6.
All nine native checks passed. Sink p95 rose from 29.94 to 171.04 ms against
45.92 ms. The final ten sample intervals, including drain, fetched 17.29 times the requested foreground bytes.
Processing, CPU, preparation, Class B, attempts and response bytes exceeded
growth limits (`performance/indexed-sustained`).

Two Tokio workers still missed the RSS bound (`indexed-two-sustained`).
With the default thread count and `MALLOC_ARENA_MAX=2`, 90-minute churn
passed and growth met its RSS limit, but growth medians rose from 84.96 to
87.07 to 90.03 MiB in the final three windows. The longer diagnostic crossed
250 ms sink p95 and was interrupted after 122 minutes to switch to logical
replay. Partial evidence is preserved in `performance/indexed-arenas-growth180`.
Neither runtime setting was adopted. A growth plateau remains unverified.

For iteration use the [logical aggregate soak](performance-benchmarks.md#logical-time-aggregate-soak).
The 5,400-second replay in `fast-validation/virtual-growth` ran in 166 seconds including export on a warm
build and recorded 49,067 foreground GETs. It earns no live qualification credit.

## Qualification at `08b3682` (2026-12-15)

The full gate passed 1,040 active engine tests and 968 worker checks with
96.86% line coverage (`nullable-full.log` and `worker/run-uuc6UID7` under
`engine/artifacts/`). All seven optimized checks passed, including three
maintenance trials. Growing maintenance used 3,968 GETs and 29,986,912 bytes.
The cold screen now batches sparse reads without fetching gaps. Maximum
virtual I/O fell from 12.86 to 2.00 seconds at 2,097,152 rows and from 21.36
to 3.76 seconds at 4,194,304 rows (limit 4.096). Across all eight cycles
foreground reads fell by 167 and compaction reads increased by 53.
See `fast-validation/nullable-final-*`.

The default growth, churn and recovery runs each passed 600,127 changes
with native equality, safe acknowledgements and an empty journal. Both
witnessed crashes caught up within 3.20 seconds. All 16,551 publication
samples stayed inside the four credit limits. Median RSS rose from 49.28
to 58.53 MiB in growth and from 42.64 to 44.60 MiB in churn across successive
five-minute windows (`performance/nullable-{growth,churn,recovery}`).

**Sustained growth failed.** After 5,383,799 changes, all nine native checks
passed. Publication and checkpoint reached 44,650 with safe acknowledgement
and zero journal rows. All 44,649 publication samples stayed within the
credit limits. Peak RSS grew from 94,949,376 to 156,688,384 bytes against
a 121,221,529.6-byte limit. Median RSS reached 142.95, 143.20 and 144.41 MiB
over the final three five-minute windows. Sink p95 rose from 29.44 to 178.95 ms
(limit 45.16 ms). Foreground reads fetched 15.20 GB in 49,217 GETs for
2.78 GB of requested pages including cache hits. Processing, CPU, preparation,
Class B, attempts and response bytes exceeded their growth limits.
The failure archives remain under `performance/nullable-sustained`.

Earlier attempts remain available. At `013c658` the default growth run
observed 1,001 pending changes against 1,000 (`performance/exact-tight-growth`).
Removing retained native copies alone failed all three maintenance trials
on comparable read bytes (`fast-validation/canonical-maint*`). Encoding
nullable SQL key fields directly removes nested JSON and requires plan v9.
Older registrations require rebuilding. Remove `execution.native_cache_bytes`
from configurations that set it.

## Qualification at `73524fe` (2026-12-15)

The full gate passed 1,051 active engine tests and 968 worker checks at
96.86% line coverage (`compact-key-full.log` and `worker/run-daBs4VxN` under
`engine/artifacts/`). Optimized correctness, storage growth, steady and three
maintenance runs passed (`fast-validation/compact-key-*`). Growing maintenance
used 3,998 GETs and read 30,266,869 bytes.

Default growth, churn and recovery each passed with 600,127 changes, native
equality, safe acknowledgements and an empty journal. All 16,524 publication
observations stayed within the four credit limits. Recovery caught up in
1.99 and 3.49 seconds (`performance/compact-key-*`). Growth peak RSS fell
from 71,749,632 to 66,023,424 bytes compared with `7f2ea37`. Median RSS
in successive five-minute windows rose from 52.76 to 60.18 MiB in growth
and from 44.71 to 45.41 MiB in churn. A growth plateau remains unverified.

The additional cold capacity screen initially failed to dispatch because
the maintenance test name shadowed the cold statistics test. After separating
the names, all eight cycles ran. Maximum virtual foreground I/O took 12.86 s
at 2,097,152 rows and 21.36 s at 4,194,304 rows, both above the 4.096 s
limit. See `fast-validation/compact-key-cold-fixed/assessment.json`.
The independent maintenance rerun passed (`compact-key-root`).

## Qualification at `7f2ea37` (2026-12-15)

The full gate passed 1,050 active engine tests and 968 worker checks with
96.86% line coverage (`precharge-full.log` and `worker/run-nzGyY339` under
`engine/artifacts/`). Optimized correctness, storage growth, steady and all
three maintenance runs passed (`fast-validation/precharge-*`). Growing
maintenance still used 3,996 GETs and read 30,248,533 bytes.

Default growth, churn and recovery each passed with 600,127 changes, native
equality, safe acknowledgements and an empty final journal
(`performance/precharge-*`). Recovery caught up in 1.89 and 3.49 seconds
after the ingestion and checkpoint PUT crashes. All 16,538 publication
observations stayed within process and tenant limits across all four pools.

Growth preparation rose from 11.65 to 14.28 µs/change (limit 14.66).
Median RSS in successive five-minute windows rose from 54.88 to 64.10 MiB
for growth and from 44.82 to 47.12 MiB for churn. Reserving upload output
before allocation closes an accounting gap. The short runs do not prove
a memory plateau or resolve the sustained failure below.

## Sustained growth at `c7b27dc` (2026-12-15)

The 90-minute repeat failed (`performance/direct-sustained`). All nine native
checks passed. After 5,383,799 changes the journal drained and checkpoint and
publication reached 44,458 with safe acknowledgement. All 44,457 publications
stayed within the four process and tenant credit limits. RSS still rose from
105,164,800 to 165,363,712 bytes (limit 132,458,496). Median RSS over the
final three five-minute windows rose from 150.36 to 150.93 to 157.26 MiB.

Foreground GETs fell from 50,998 in `leaf-sustained` to 50,064, but the reader
still fetched 15.86 GB for 2.68 GB of requested compressed pages including
cache hits. Sink p95 rose from 30.12 to 210.37 ms (limit 46.18 ms). The
database and object-store failure archives remain with the run.

## Qualification at `fe5d6dd` (2026-12-15)

The full gate passed 1,048 active engine tests and 968 worker checks at
96.84% line coverage (`gap-full.log` and `worker/run-CEtrRYJy` under
`engine/artifacts/`). Optimized correctness, storage growth, steady and
three maintenance runs passed (`fast-validation/gap-*`). In growing
maintenance, trimming overlapping reads reduced response bytes from
30,271,558 to 30,248,533 while GETs increased from 3,995 to 3,996.

All three default live runs passed with 600,127 changes each, native equality,
safe acknowledgements and empty final journals (`performance/gap-*`).
Growth reached 2.20× source rows. Sink p95 went from 27.53 to 27.69 ms
and preparation from 11.68 to 14.24 µs/change (limit 14.70). Recovery
caught up within 1.89 seconds after the ingestion crash and 3.49 seconds
after the checkpoint PUT crash.

All 16,523 publications stayed within process and tenant limits for cache,
memtable, pins and uploads. Median RSS in successive five-minute windows
was 45.17 and 45.69 MiB for churn, but 55.36 and 64.19 MiB for growth.
A growth plateau remains unverified. The default growth run had no Class B
requests in either comparison window, so it cannot establish the effect of
the reader change after cache saturation.

## Qualification at `b79e62e` (2026-12-15)

The full gate passed 1,047 active engine tests and 968 worker checks at
96.84% line coverage. See `leaf-full.log` and `worker/run-2gG8cGD2` under
`engine/artifacts/`. Optimized correctness, storage growth and steady passed
with the same test binary as all three passing maintenance runs
(`fast-validation/lazy-leaf-{correctness,storage-growth,steady,maint,maint-2,maint-3}`).

Large fixed and growing workloads witnessed six and five comparable merges.
Across comparable growing merges, decoded rows per input row rose from
11.43 to 11.51 (limit 14.28). Overall this ratio fell from 13.31 to 11.31.
Compared with `marked-maint`, growing merge input fell from 193,467 to 147,684
rows and uploaded bytes from 1,102,075 to 907,600. GETs rose from 3,832
to 3,995 while read bytes fell from 32,052,831 to 30,271,558.

All three default live runs processed 600,127 changes with native equality,
safe acknowledgement and empty journals. See `performance/leaf-{growth,churn,recovery}`.

- Growth reached time 5,463 at 2.20× source growth. Preparation increased
  from 11.99 to 15.03 µs/change, close to the 15.09 limit. Three collection
  turns removed 235 objects with zero dependency GETs.
- Churn reached time 5,613 and peak RSS of 48,152,576 bytes. Recovery reached
  time 5,424. The source committed 1,001 and 1,000 changes during ingestion
  and checkpoint PUT outages. Catch-up took 1.89 and 2.69 seconds respectively.
- All 16,497 published observations stayed within process and tenant limits
  for cache, memtable, pins and uploads. Growth peaked at 28,970,432 bytes
  of cursor credits and 1,589,360 bytes of upload credits. Growth peak RSS
  increased from 56,672,256 to 69,685,248 bytes between comparison windows.
  The ten-minute test does not establish a plateau.

A 90-minute diagnostic at `9eae02f` using the same `b79e62e` binary failed
(`performance/leaf-sustained`).
After 5,384,800 changes the journal drained and acknowledgements were safe,
but processing p95 rose from 16 to 177 ms. Class B requests per change
increased from 0.0000207 to 0.024008 and response bytes per change from
2.86 to 7,824.86. Peak RSS rose from 97,116,160 to 166,023,168 bytes
(limit 123,604,992). The failure archives remain with the run.

The previous reader at `5e08d6d` failed three default growth runs on pending
changes or preparation (`performance/cohort-{growth,repeat1,repeat2}`). Its
40-minute diagnostic (`performance/cohort-long`) failed preparation, RSS,
Class B and response-byte trends. RSS reached 125,837,312 bytes. The capacity
and freshness results above apply only to the measured default workload.

## Qualification at `8bc41ce` (2026-12-15)

The full gate passed 1,046 active engine tests and 968 worker checks at
96.82% line coverage. See `frame-mark-verified-full.log` and
`worker/run-hM0kcZCU` under `engine/artifacts/`. Optimized correctness,
storage growth and fixed-work growth passed
(`fast-validation/marked-{correctness,storage-growth,steady}`).

All three live qualifications passed at 600,127 changes each, with safe
acknowledgement, native equality and empty journals. See
`performance/marked-{growth,churn,recovery}`.

- Growth reached time 5,466 at 2.20× source growth. Preparation rose from
  10.58 to 12.81 µs/change (limit 13.32). Processing p95 rose from 12 to
  14 ms. Across all three collection turns the worker deleted 242 objects
  with zero dependency GETs. The preceding point-probe trial
  (`performance/borrowed-growth`) used 10 dependency GETs for 84,115 bytes
  and failed Class B, response-byte and pending-change limits.
- Growth peak RSS rose from 60,719,104 to 71,356,416 bytes across windows.
  Peak cursor and upload credits were 31,099,801 and 1,589,355 bytes.
  Churn reached time 5,614 with peak RSS of 49,410,048 bytes. The growth
  measurements still do not demonstrate a sustained RSS plateau.
- Recovery reached time 5,450. The source committed 1,001 and 257 changes
  during ingestion and checkpoint PUT outages. Catch-up took 1.79 and
  2.19 seconds respectively with the same logical slot and sink identities.

All three natural maintenance runs failed (`fast-validation/marked-maint{,-2,-3}`).
Small fixed exceeded a CPU trend limit in each run. Large fixed exceeded
foreground request and decoded-row limits. Growing exceeded upload-byte,
maintenance-time and decoded-row limits, among others. Large fixed and
growing used 3,967 and 3,832 reads respectively.

## Qualification at `342ad74` (2026-12-15)

The full gate passed 1,045 active engine tests and 968 worker checks at
96.88% Rust line coverage. See `pins-split-full.log` and
`worker/run-qZMRW7Gb` under `engine/artifacts/`. The six-query fixture
recorded peak process charges of 809,913 bytes for cursor pins and 171,389
bytes for uploads. Optimized correctness, storage growth and fixed-work
growth passed (`fast-validation/pinned-{correctness,storage-growth,steady}`).

All three live runs processed 600,127 changes each. See
`performance/pinned-{growth,churn,recovery}`.

- **Growth failed** despite safe acknowledgement, an empty journal, matching
  checkpoint and publication time 5,440 and zero response bytes in both
  comparison windows. Source rows grew 2.20×. Preparation rose from 11.00 to
  15.29 µs/change (limit 13.85). CPU reached 48.85 µs/change (limit 46.57).
  Pending changes peaked at 1,001 in the late window (limit 1,000).
  The failed database and object store archives remain with the run.
- Growth peak RSS rose from 61,300,736 to 69,165,056 bytes across windows.
  Peak pin and upload charges reached 31,099,801 and 1,589,355 bytes.
  Weak credits can include dead allocations until swept. The measured
  process stayed below the live ceiling but did not demonstrate a plateau.
- Churn passed with peak RSS of 49,213,440 bytes and final time 5,607.
  Recovery passed at time 5,441 with catch-up in 1.79 and 2.19 seconds
  after ingestion and checkpoint PUT crashes. The source committed 1,001
  and 256 changes during the respective outages.

All three natural maintenance runs failed (`fast-validation/pinned-maint{,-2,-3}`).
Small fixed passed each time. Large fixed exceeded foreground request and
decoded-row growth limits. Growing exceeded upload-byte, decoded-row, CPU
and maintenance-time growth limits. Total reads held at 3,967 and 3,832
for large fixed and growing respectively.

## Qualification at `7c10bb5` (2026-12-15)

The full root gate passed 1,039 active engine tests and 968 worker checks
with 96.89% Rust line coverage. See `framed-full.log` for the preceding
candidate and `waves-full.log` and `worker/run-VlrYVLyZ` for this one under
`engine/artifacts/`. Optimized correctness, storage growth and fixed-work
growth all passed (`fast-validation/waves-{correctness,storage-growth,steady}`).

**All three 600-second live runs passed** at 600,127 changes each, with
native equality, safe acknowledgement and empty journals. See
`performance/waves-{growth,churn,recovery}`.

- Growth reached checkpoint and publication time 5,465 at 2.20× source
  growth. Preparation rose from 11.48 to 13.91 µs/change (limit 14.46).
  Processing p95 went from 12 to 15 ms. The comparison windows recorded
  zero response bytes. Collection outside them used 10 GETs for 84,083 bytes.
- Peak RSS rose from 62,599,168 to 70,619,136 bytes in growth. Churn reached
  time 5,609 with peak RSS of 48,795,648 bytes. Neither run establishes
  compliance with a whole-process or transient allocation budget.
- Recovery reached time 5,445. The source committed 1 and 256 changes during
  the ingestion and checkpoint PUT outages. Catch-up took 1.69 and 2.19
  seconds respectively. The same slot and sink identities survived.

**Natural maintenance still failed all three runs.** Replanning ordered keys
after releasing pins reduced total reads from 4,717 to 3,967 for large fixed
and from 5,062 to 3,832 for growing. Read bytes fell to 29,122,733 and
32,052,831 respectively. Upload counts and bytes were unchanged. All three
large fixed runs exceeded foreground request and decoded-row growth limits.
Growing exceeded upload-byte, maintenance-time and decoded-row growth limits,
among others. Small fixed failed CPU growth once. See
`fast-validation/waves-maint{,-2,-3}`. The earlier `waves-pilot-maint` run
used 4,347 growing reads. It immediately fetched the first key that did not
fit, and did not narrow straddling reservations.

## Qualification at `f830b13` (2026-12-15)

All evidence paths below are under `engine/artifacts/`. The full root gate
passed 1,037 active engine tests and 968 worker checks, with 96.89% Rust line
coverage (`framed-full.log`, `worker/run-LrfIejmy`). The new row format
requires a fresh build of previously registered views. See
[storage configuration](storage-configuration.md).

**All three default 600-second runs passed** at 600,127 source changes
each. Each matched native PostgreSQL, drained with an empty journal and
acknowledged safely. See `performance/framed-{growth,churn,recovery}/`.

- Growth covered 19 windows and 2.20× source growth. Published and checkpoint
  times reached 5,466. Outside the early and late comparison windows,
  collection used 10 GETs for 84,091 bytes.
- Churn reached 5,611 with peak RSS of 48,922,624 bytes.
- Recovery reached 5,447. During ingestion and checkpoint PUT outages, the
  source committed 1,001 and 12 more changes respectively. Catch-up took
  1.79 and 3.19 seconds with unchanged slot and sink identities.

| Growth metric | Early | Late | Limit |
| --- | ---: | ---: | ---: |
| Processing p95 (ms) | 12 | 15 | 19 |
| Sink visibility p95 (ms) | 27.62 | 26.90 | 42.44 |
| CPU (µs/change) | 38.42 | 43.21 | 48.13 |
| Preparation including object I/O (µs/change) | 11.57 | 13.92 | 14.56 |
| Peak RSS (decimal MB) | 60.33 | 68.03 | 83.14 |
| Request body bytes/change | 9.02 | 12.36 | 13.54 |
| Response bytes/change | 0 | 0 | 0.0000067 |

**Memory remains unqualified.** Sampled RSS continued to increase in the
last growth windows. The growth cache and memtable pools peaked at 26,977,117
and 1,307,123 charged bytes. Published events sampled zero active page pins.
These samples cannot bound peak transient reads, uploads or process RSS.

Optimized correctness, storage growth and steady passed under
`fast-validation/framed-*`. At 262,144 and 524,288 rows the foreground
required zero GETs, while forced maintenance still read 749,586 and
1,558,585 bytes. The initial row-format trial (`records-steady`) required
two GETs for 703 bytes after eviction of a short pack tail. Distributing
upload bytes evenly across windows preserved the configured cache limits.

**Natural maintenance failed in all three isolated runs.** Both large cases
failed each time. Median CPU ticks improved from 135 to 106 for large fixed
and from 126 to 105 for growing versus `f0f2c6f`. The growing case still
exceeded read, decoded-row, upload-byte and maintenance-time growth limits.
Small fixed failed a CPU growth check twice. The totals below include drain.
See `fast-validation/framed-maint{,-2,-3}`.

| Case | Reads | Read bytes | PUTs | Uploaded bytes |
| --- | ---: | ---: | ---: | ---: |
| Small fixed | 257 | 118,603 | 514 | 526,937 |
| Large fixed | 4,717 | 29,425,069 | 514 | 1,288,811 |
| Growing | 5,062 | 32,227,195 | 352 | 1,102,075 |

## Qualification at `f0f2c6f` (2026-12-15)

**70/100.** The full gate passed 1,033 active engine tests and 968 worker
results with 96.86% Rust line coverage (`demand2-full.log` and
`worker/run-QPu74rWH`). The independent review caught missing live-byte
accounting when a full decoded page could not obtain pool credit. Regression
tests now hold and release both foreground and staged reads under pressure.

Compressed upload warming and bounded relocation at `ca4170a` passed optimized
correctness, storage growth and fixed-work probes. Across both cycles at
524,288 rows, total GET and PUT bytes including forced maintenance fell from
17,999,253 to 10,599,514 versus `858cb72`. Compaction uploads rose from
6,006,869 to 8,817,892 bytes. The improvement in foreground traffic comes at
a write cost. All three `window-maint*` profiles failed. Live churn and recovery
passed. Growth failed preparation and peak RSS (153,751,552 bytes).

Removing the second decoded cache at `f0f2c6f` preserved all three passing
component profiles. The two largest fixed-work sizes both used zero foreground
GETs across two cycles each. Decoded bytes increased from 63,895,226 to
64,578,632 as rows doubled. At 32,000 rows, first-use decoding increased
from about 31 MB to 66 MB versus `ca4170a`. All three `demand-maint*` runs
still failed both large cases. Growing used 5,051 reads (32,181,717 bytes)
and 352 PUTs (1,100,157 bytes), up from 5,000 reads with the same PUT cost.
See `fast-validation/{window,demand}-*` under `engine/artifacts/`.

All three 600-second runs processed 600,127 changes and drained with safe
acknowledgement, native equality and empty journals. See
`performance/demand-{growth,churn,recovery}`.

- Growth failed on 1,001 pending changes against a 1,000 limit and preparation
  of 16.697 µs/change against 16.679. Early and late response bytes were
  both zero. Peak RSS rose from 60,813,312 to 69,787,648 bytes within the
  83,671,859-byte limit. This does not establish a process memory budget.
- Churn passed with peak RSS of 48,721,920 bytes.
- Recovery passed. Ingestion and checkpoint PUT crashes saw 1,001 and 256
  further source changes, respectively. Catch-up took 1.79 and 2.19 seconds
  with preserved sink identities and the same slot.

## Qualification at `858cb72` (2026-12-15)

**All three default 600-second live runs passed.** Each processed 600,127
changes, matched native PostgreSQL and drained with safe acknowledgement and
an empty journal. See `performance/owner-{growth,churn,recovery}/` under
`engine/artifacts/`. Binary and harness SHA-256 prefixes were `9a791c9b0995`
and `345a4b82822e`.

- Growth covered 19 windows, 2.20× source growth and four qualifying
  checkpoints. Publication and checkpoint reached 5,432.
- Churn reached 5,614 with peak RSS of 49,364,992 bytes.
- Recovery reached 5,407. The source committed 1,001 and 45 changes during
  the ingestion and checkpoint PUT outages respectively. Catch-up took
  1.79 and 3.39 seconds, with the same slot and preserved sink identities.

| Growth metric | Early | Late | Limit |
| --- | ---: | ---: | ---: |
| Processing p95 (ms) | 15 | 18 | 23.50 |
| Sink visibility p95 (ms) | 28.22 | 36.13 | 43.33 |
| CPU (µs/change) | 40.18 | 46.86 | 50.32 |
| Preparation including object I/O (µs/change) | 18.18 | 21.58 | 22.83 |
| Peak RSS (decimal MB) | 120.39 | 147.61 | 149.20 |
| Response bytes/change | 8.42 | 11.91 | 12.63 |

The 1.59 MB RSS margin is narrow. The preceding `verified-growth` run at
`75acea4` failed RSS and response traffic. That revision searches previously
verified pages by row offset and keeps the decompressed bytes with the probe
head. Revision `474167f` lets scans borrow blocks across adjacent resident
windows. A single live pass cannot establish a memory plateau or isolate
the effect of either change.

**Component limits still fail.** In `fast-validation/owner-steady`, doubling
state from 262,144 to 524,288 rows increased foreground reads from 7 to 35,
response bytes from 2,794,174 to 10,146,802 and virtual I/O from 100 to 320 ms.
Decoded bytes grew 1%. Both optimized correctness and storage growth passed.
All three `owner-maint*` runs failed the large fixed and growing cases.
In large growing, foreground row deserializations fell from 5,186,350
to 388,123 versus `flat-maint`, but total reads fell only from 5,187 to 5,091.
Uploaded bytes stayed at 1,100,157. The discarded `dir-maintenance` index
trial raised reads to 5,759.

The root full gate passed 1,038 active engine tests and 968 worker checks
with 96.85% line coverage (`owner-full.log`, `worker/run-ATzAm32e`).
The earlier rotation failure in repository artifact
`artifacts/control-plane/run-6Q3iLXJJ/rotation/compose.log` shows concurrent
creation of the same storage schema. Revision `858cb72` removed the API's
duplicate DDL. The manifest installer serializes creation under its existing
transaction lock. The two-query rotation scenario passed in the full gate.

## Live growth at `58d7a09` (2026-12-14)

The default 600-second run **failed** seven growth checks. Source cardinality
grew 2.20×. Four checkpoints each completed two merges of at least 65,536
input rows. The worker sustained 600,127 changes at 1,000.21/s, passed the
absolute freshness checks and matched native PostgreSQL at final verification.
Checkpoint and publication both drained to 5,222 with an empty journal and
safe acknowledgement. Peak retained WAL was 27,410,312 bytes and peak RSS was
285,097,984 bytes. This finite RSS check does not establish a process budget.

| Failed metric | Early | Late | Limit |
| --- | ---: | ---: | ---: |
| Processing p95 (ms) | 27 | 56 | 41.5 |
| Sink visibility p95 (ms) | 46.84 | 72.63 | 71.26 |
| CPU (µs/change) | 64.85 | 107.82 | 81.16 |
| Pending changes | 0 | 1,001 | 1,000 |
| Preparation including object I/O (µs/change) | 34.72 | 67.87 | 43.50 |
| Class B requests per million changes | 446.1 | 679.9 | 564.3 |
| Response bytes per change | 24.86 | 53.55 | 37.29 |

Foreground data fetches grew from 15.29 to 22.75 bytes/change and private
scans from 8.59 to 27.36. Publication stayed near 17.2 µs/change.
See `performance/growth-v6-a/{qualification,steady}.json` under the artifact
root. The failed database and object store snapshots are in `candidate/`.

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

The full v6 gate passed 1,021 Rust tests, 968 worker results, six COMMIT
faults, a producer burst, five witnessed process kills and restart. Engine
line coverage was 96.86%. See `engine/artifacts/readiness-full.log`.

The publication guard test now holds the fixture's lifecycle lock and witnesses
the worker waiting at publication before mutating the catalog. The original
race could stop the worker during its initial checkpoint check instead.
The test still requires the expected rejection and unchanged sink, progress
and acknowledgement.

## Maintenance before scan reuse (2026-12-14)

The unchanged [maintenance-v1 workload](performance-benchmarks.md) compares
v5 with the [v6 pack format](storage-configuration.md). Counts include
bootstrap and final drain. Reads count store calls including HEAD. These are
component requests, not cloud invoices.

| Starting rows | Workload | v5 reads | v6 reads | v5 PUTs | v6 PUTs / limit | v6 PUT bytes / limit |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 512 | Fixed | 1,779 | 1,265 | 992 | 992 / 1,028 | 1,469,673 / 2,114,565 |
| 8,192 | Fixed | 11,273 | 9,618 | 1,062 | 1,054 / 1,054 | 3,817,655 / 4,772,791 |
| 8,192 | Growing | 11,935 | 9,744 | 739 | 723 / 726 | 3,270,599 / 4,038,000 |

Three optimized v6 replays had identical I/O counts and passed the absolute
PUT ceilings, cold reopen and result checks. None passed overall.

- Small fixed missed a short-window CPU limit in each run, twice for comparable
  merges and once for largest-tier merges.
- Large fixed exceeded growth limits on total and foreground reads, cache
  misses, decoded rows and bytes, and index bytes. Maintenance time also
  failed in one run.
- Growing exceeded limits on read and write bytes, maintenance time, index
  requests and bytes, and foreground requests and index demand in both
  largest-tier and comparable merges.

The two larger cases merged exactly the same 454,364 and 386,934 input rows
as v5. The growing case's early window merged 24,564 rows for 2,193 changes.
Its late window merged 60,006 for 2,011 changes, including two 19,006-row
merges. That is 2.66 times as much merge work per change. Both windows
count in full.

The separate storage-growth gate passed. For 256 single-row appends against
2,000 through 128,000 retained rows, all four sizes required 248 reads and
518 PUTs, peaked at 18 roots and passed the weighted-bag oracle after reopen.
The steady workload with mixed probes still failed. At 524,288 rows,
a read-ahead guard could pin a prefetched range after cache eviction.
Reading that range tried to insert it again, displacing other useful data.
Serving the pin directly avoids this cycle. No cache budgets changed.

| Two probe cycles at 524,288 rows | Reads | Read bytes | Repeated foreground bytes in second cycle |
| --- | ---: | ---: | ---: |
| v5 | 650 | 48,837,144 | 30,511,314 |
| v6 before direct pin reads | 655 | 50,381,495 | 34,651,962 |
| v6 before scan reuse | 508 | 22,012,847 | 8,903,296 |

All four smaller sizes through 262,144 rows had unchanged request counts
and bytes versus the first v6 build. Doubling to 524,288
rows multiplied reads by 6.43, bytes by 7.31 and simulated I/O time by
6.30 for equal changes. Only decoded bytes (1.01 times) met the 1.25 limit.
At the larger size, 500 of 508 reads were foreground data requests. Index
reads were zero. The table excludes the separate forced compactions,
which still required 3,244 reads and 100,939,114 bytes at the largest size.
Within each cycle we counted bytes fetched more than once. Across the two
cycles those rereads cost 92,289,967 bytes. Data accounted for 75,436,516 of the repeated bytes.

Page filters now receive a second chance in admission order. Previously
content hashes could put a new entry directly in front of the eviction hand.
The queue's additional identity is charged to the same budget. At 128,000
and 262,144 rows, sparse reads decoded 35.00% and 30.79% of control bytes,
down from 74.35% and 84.59% for the frozen v5 binary. Both now meet the
unchanged 70% ceiling. This trades off against 75 and 158 extra reads in
the two larger maintenance cases compared with direct pin reads alone.
The separate S3-FIFO trial increased maintenance reads and was discarded.

Local evidence under `engine/artifacts/fast-validation` includes
`readiness-v5`, `v6-steady`, `v6-pins-maint`, `final-correctness`,
`final-storage-growth`, `final-steady` and `final-maint` with repeats
`final-maint-2` and `final-maint-3`. The frozen v5 probe logs are
`engine/artifacts/v5-reference-{steady,sparse}.log`. Memory plateau and
sustained end-to-end growth and recovery remain open.

## Compaction scan reuse (2026-12-14)

Scans now borrow a complete compressed block from a resident foreground
window without promoting it. They verify its checksum before decoding.
A failed check clears overlapping private and foreground copies so the
first retry can see repaired storage. On multi-window indexes, exact branch
reads preserve sequential read-ahead for leaves. Cache limits are unchanged.

The same two cycles per size ran against the previous v6 build and this
revision. These counts cover only the forced compactions.

| Starting rows | Previous reads | Current reads | Previous read bytes | Current read bytes |
| ---: | ---: | ---: | ---: | ---: |
| 32,000 | 3 | 3 | 108,195 | 108,195 |
| 64,000 | 131 | 7 | 6,913,899 | 293,812 |
| 128,000 | 376 | 13 | 32,960,527 | 1,813,203 |
| 262,144 | 1,250 | 39 | 66,601,188 | 1,418,112 |
| 524,288 | 3,244 | 261 | 100,939,114 | 4,593,314 |

At the largest size, repeated bytes within each cycle totaled 76,627
across the two cycles, all metadata. These savings depend on resident
data. They do not establish cold-start performance.

The separate probe phase still fails. From 262,144 to 524,288 rows,
reads rose from 76 to 503 (6.62 times), bytes from 2,983,404 to
21,965,790 (7.36 times), and simulated I/O time by a factor of 6.49.
The limit is 1.25. All 500 foreground data reads at the largest size
occurred during evaluation. Of these, 407 fetched less than 1 KiB each,
totaling just 190,717 bytes. The second cycle still fetched 8,903,296
repeated data bytes. Small requests dominate the count while larger
reads account for most of the bytes.

Three isolated maintenance replays gave identical I/O counts. Total reads
fell from 1,265 to 991 (small fixed), 9,618 to 9,590 (large fixed) and
9,744 to 9,718 (growing). PUT counts, uploaded bytes and merge input rows
were unchanged. Large fixed spent one more foreground read and decoded
2,267 additional rows. Growing spent seven fewer foreground reads.
Both large cases still failed the growth checks listed above, except
that large fixed passed the maintenance time check in all three runs.
Small fixed passed twice and failed comparable CPU per row once.

The optimized correctness and storage-growth profiles passed. Raw evidence
is in the ignored `engine/artifacts/fast-validation/scan-final-*` directories.
The earlier `scan-verified-maint` timing run overlapped compilation and was
rejected.
The current core gate passed 1,021 Rust tests, 424 native-oracle histories,
191 focused worker results plus rebuild and 96.86% engine line coverage.
See `engine/artifacts/scan-final-core.log`.

## Ordered reader qualification (2026-12-14)

Tuple validation, range cursors and merge boundaries now reuse selected
index leaves. The cold reader test checks one root-to-leaf descent through
multiple gaps and the payload read with index retention disabled. A delayed
one-permit store reproduced a deadlock in the draft concurrency change.
The final reader drains each batch before continuing navigation. The regression
passed after the fix. Both logs are under `engine/artifacts/ordered-deadlock-*`.

The optimized correctness and storage-growth profiles passed. The steady
control comparisons passed, but doubling state from 262,144 to 524,288 rows
still took reads from 76 to 503 and bytes from 2,983,404 to 21,965,790.
The first maintenance run passed small fixed and failed both large cases.
Cumulative requested index bytes fell by only 9,589 (large fixed) and 10,595
(growing) against `scan-final-maint`. Including final drain, GET totals
were unchanged at 991, 9,590 and 9,718. No storage savings are claimed.
See `engine/artifacts/fast-validation/ordered2-*` for individual checks.

The full gate passed 1,023 Rust tests with 96.86% line coverage and 968
worker results including COMMIT faults, process kills and restart. See
`engine/artifacts/ordered2-full.log` and `worker/run-GbO0i05A`. The earlier
live growth failure remains open.

## Live qualification at `8843021` (2026-12-14)

Each default 600-second profile ran separately on the same release binary.
See `engine/artifacts/performance/ordered-{recovery,churn,growth}/` for
manifests, samples and qualifications. All three use latency-injected local
object storage, PostgreSQL and one aggregate circuit.

**Recovery passed.** Source traffic continued across both witnessed deaths.
During ingestion the worker caught up in 4.22 seconds. During a held checkpoint
PUT it caught up in 6.73 seconds. Both kept the same slot and preserved the
unchanged sink rows. The run processed 600,127 changes, matched native results,
and drained checkpoint and publication to 5,147 with an empty journal and safe
acknowledgement. Peak retained WAL was 26,109,576 bytes.

**Churn passed.** Source cardinality held at 12,001 through 600,127 changes.
Early and late p95 sink visibility measured 15.51 and 15.29 ms. CPU cost was
22.10 and 22.41 µs/change. Neither interval issued Class B requests.
Peak RSS was 57,626,624 bytes. Final native equality passed and checkpoint and
publication drained to 5,613 with an empty journal and safe acknowledgement.

**Growth failed.** Cardinality grew 2.20× across the comparison windows.
Four checkpoints each completed two merges of at least 65,536 input rows.
The run processed 600,127 changes, matched PostgreSQL, and drained to 5,229
with an empty journal and safe acknowledgement. Absolute freshness passed,
but the same seven growth checks failed as on `58d7a09`. Peak RSS reached
309,301,248 bytes. Both failure snapshots are in `ordered-growth/candidate/`.

| Failed metric | Early | Late | Limit |
| --- | ---: | ---: | ---: |
| Processing p95 (ms) | 27 | 56 | 41.5 |
| Sink visibility p95 (ms) | 47.03 | 77.09 | 71.54 |
| CPU (µs/change) | 66.10 | 109.48 | 82.72 |
| Pending changes | 0 | 1,001 | 1,000 |
| Preparation including object I/O (µs/change) | 35.05 | 69.04 | 43.92 |
| Class B requests per million changes | 446.1 | 686.6 | 564.3 |
| Response bytes per change | 24.86 | 53.03 | 37.28 |

Two upload reuse experiments were discarded. Warming every fitting pack
increased reads at 524,288 rows from 503 to 644 and bytes from 21,965,790
to 44,327,730. Using only estimated spare capacity still took 517 reads
and 22,278,281 bytes. See `fast-validation/pack-warm*` and
`fast-validation/pack-spare*` under the artifact root.

## Sparse pack consolidation (2026-12-14)

The writer uses Zstd level 6. At root completion it checks the live bytes of
each referenced source pack. Where the new root would reference less than
half of the pack, it can copy verified resident compressed blocks into the
pending output. Missing blocks keep their original addresses. The writer
does not open another pack for these copies. The corruption regression
covers an unverified neighbor, invalidation, retry, no payload GET on a
resident copy and exact cold reopen.

Optimized correctness and storage growth passed. The unchanged steady
control comparisons passed. The table totals two coalesced probe cycles
per size and excludes the separate forced compaction.

| Rows | Previous reads | Reads | Previous bytes | Bytes |
| ---: | ---: | ---: | ---: | ---: |
| 32,000 | 4 | 4 | 478,044 | 450,281 |
| 64,000 | 15 | 13 | 947,099 | 1,036,401 |
| 128,000 | 18 | 17 | 1,697,056 | 1,974,622 |
| 262,144 | 76 | 14 | 2,983,404 | 2,841,347 |
| 524,288 | 503 | 42 | 21,965,790 | 10,187,476 |

At the largest size, data GETs below 1 KiB fell from 407 to one.
Forced compaction went from 261 reads and 4,593,314 bytes to 78 reads
and 2,645,154 bytes. Both versions issued 24 compaction PUTs. Upload
bytes fell from 6,642,673 to 6,006,142. The intermediate sizes show
a tradeoff. At 262,144 rows, compaction reads fell from 39 to 35 but
bytes rose from 1,418,112 to 2,847,933. **Steady still failed.** Doubling
state took 3.00× reads, 3.59× bytes, 1.75× simulated I/O time and 1.01×
decoded bytes for fixed work. Only decoding met the 1.25× limit.

All three isolated maintenance runs passed small fixed and failed both
large cases. Including final drain, GETs fell from 9,590 to 8,651 on
large fixed and 9,718 to 8,888 on growing. PUTs held at 1,054 and 723.
Total maintenance time increased from 856 to 957–964 ms on large fixed
and from 834 to 918–925 ms on growing, comparing the previous single run
with three new runs. The growing run still exceeded the read and write byte,
maintenance time and index limits. Largest-tier and comparable merges also
exceeded GET and requested index byte limits.

See `engine/artifacts/fast-validation/{ordered2,packed}-*`. Compression
alone (`dense-six`) left 299 reads at the largest size. Choosing fragments
using input density (`repack-six`) took 190 reads and 7,795,011 bytes.
Key-order rewriting (`repack-order`) needed a second pack buffer and
took 48 reads and 10,387,470 bytes. These alternatives were discarded.

The full gate passed 1,024 Rust tests, 968 worker results, six COMMIT faults,
five witnessed kills and restart with 96.86% line coverage. See
`engine/artifacts/packed-full.log` and `worker/run-ZDLORpO7`.

## Live qualification at `b56d36a` (2026-12-14)

The three default 600-second qualifications each processed 600,127 changes.
See `engine/artifacts/performance/packed-{growth,churn,recovery}`.
This revision earned 55/100. Growth and churn failures retain both the
database and object store snapshots in the respective candidate directories.

**Growth failed nine checks.** Source cardinality grew 2.20× across the
comparison windows, four checkpoints witnessed large merges, and the
native result and final drain passed. Checkpoint and publication reached
5,184 with an empty journal and safe acknowledgement. Absolute freshness
passed. Foreground and scan fetches rose from 13.59 and 9.37 bytes/change
to 20.53 and 23.75 respectively. Late download volume fell compared with
the previous revision, but relative RSS and upload byte growth now also
exceeded their limits.

| Failed metric | Early | Late | Limit |
| --- | ---: | ---: | ---: |
| Processing p95 (ms) | 28 | 55 | 43 |
| Sink visibility p95 (ms) | 47.19 | 72.96 | 71.78 |
| CPU (µs/change) | 67.26 | 110.30 | 84.18 |
| Pending changes | 0 | 1,001 | 1,000 |
| Preparation including object I/O (µs/change) | 35.87 | 69.59 | 44.94 |
| Peak RSS (bytes) | 242,405,376 | 291,074,048 | 283,423,130 |
| Class B requests per million changes | 459.4 | 646.6 | 580.9 |
| Request bytes per change | 24.84 | 37.59 | 37.25 |
| Response bytes per change | 23.91 | 47.57 | 35.87 |

**Churn failed** Class B request and response byte growth. The early window
had no GETs. In the last 70 ms of the late window, collection fetched two
adjacent ranges of the same object, totaling 1,027 bytes. The previous
revision's last collection finished 96 ms after the window. Timing alone
can move those reads across the boundary. Both checks remain unchanged.

**Recovery passed.** The worker caught up in 3.92 seconds after the ingestion
crash and 6.53 seconds after the held checkpoint PUT crash. Traffic continued
during both outages, and the slot and unchanged sink rows were preserved.
The final boundary was 5,135 with safe acknowledgement and zero journal rows.

## Resident dependencies during collection

The worker seeds its bounded dependency cache from authenticated inline
heads and complete resident index packs when a current query generation
is available. It checks every frame and hashes the pack in physical order.
An absent frame leaves the root for ordinary object-store authentication.
A checksum failure aborts collection. It does not hold
memtables while waiting for workspace admission. A partial extent supplies
the entire physical root's dependencies. The collector prunes entries against
the authoritative SQL snapshot and requires the same store and immutable
identity before reuse. Paged indexes still require complete authentication.

## Qualification at `d149baa` (2026-12-14)

The full gate passed 1,025 Rust tests and 968 worker results, including six
COMMIT faults, a producer burst, five witnessed process kills and restart.
Engine line coverage was 96.87%. See `engine/artifacts/seed-full.log` and
`worker/run-bT0QoLp5` under the same artifacts directory.

Optimized correctness and storage growth passed. The steady control passed,
but doubling from 262,144 to 524,288 rows still took 14 → 42 reads,
2,841,347 → 10,187,476 downloaded bytes and 240 → 420 ms of virtual I/O
for the same work. Decoded bytes grew 1.01×. See `fast-validation/seeded-*`.
The collector change leaves the component maintenance failures open.

Each live run used the same release binary (SHA-256 prefix `4ded5ace939f`)
and processed 600,127 source changes in 600 seconds. All matched native
PostgreSQL, drained the journal and acknowledged safely. Raw evidence is in
`engine/artifacts/performance/seeded-{churn,growth,recovery}/`.

**Churn passed.** Across three collections, metadata reads fell from eight
(4,865 bytes) at `b56d36a` to zero. The collector deleted 337 objects.
Peak RSS was 58,339,328 bytes. Publication and checkpoint reached 5,613.

**Recovery passed.** Catch-up took 4.02 seconds after the ingestion crash
and 6.03 seconds after the witnessed checkpoint PUT crash. Both preserved
the slot and unchanged sink rows while input continued. Publication and
checkpoint reached 5,178.

**Growth failed six checks.** Source cardinality grew 2.20× with four
checkpoints each completing at least two merges of 65,536 or more input rows
each. Collection metadata reads fell from 34 to 28. Sink visibility
p95 passed narrowly at 71.22 ms against 71.50 ms. Pending changes and
upload volume also passed. Peak retained WAL was 22,860,344 bytes.
Publication and checkpoint reached 5,211. The database and object-store
dumps remain under `seeded-growth/candidate/`.

| Failed metric | Early | Late | Limit |
| --- | ---: | ---: | ---: |
| Processing p95 (ms) | 28 | 54 | 43 |
| CPU (µs/change) | 66.51 | 108.89 | 83.24 |
| Preparation including object I/O (µs/change) | 35.02 | 68.39 | 43.87 |
| Peak RSS (bytes) | 269,025,280 | 317,009,920 | 312,705,024 |
| Class B requests per million changes | 459.4 | 693.2 | 580.9 |
| Response bytes per change | 23.91 | 46.13 | 35.87 |

## Read-ahead reservations at `a2981dd` (2026-12-14)

The full gate passed 1,028 Rust tests and 968 worker checks with 96.87%
engine line coverage. Evidence under `engine/artifacts/` includes
`plan-keys-full.log`, `worker/run-SAxqOA7y` and `fast-validation/reserved-*`.
Optimized correctness and storage growth passed. Fixed-work probes still
required 14 → 42 reads and 2,841,347 → 10,187,476 bytes as state doubled.
The coalescing control passed. The growth limits failed.

Keeping key filters after decoded output fills reduced total reads including
drain from 8,651 to 8,587 in large fixed maintenance and 8,888 to 8,835 in
large growing maintenance versus `packed-maint`. All three repeats agreed
on these counts. The fixed case now passed the miss and decoding checks,
but failed total reads, foreground reads and index bytes per row. Growing
still failed traffic and maintenance time limits. Small fixed failed CPU
once in three runs. A sorted 16-bit fingerprint trial increased both large
read counts and was removed.

All three default live profiles used binary SHA-256 prefix `041626bf48e4`.
Each processed 600,127 changes in 600 seconds and matched native PostgreSQL
with safe acknowledgement and an empty journal. See
`performance/reserved-{churn,growth,recovery}/`. The failed growth database
and object store are preserved under `reserved-growth/candidate/`.

- **Churn passed** with zero collection reads and peak RSS of 55,762,944
  bytes. Checkpoint and publication reached 5,612.
- **Recovery passed** with catch-up in 4.02 seconds after the ingestion
  crash and 5.93 seconds after the checkpoint PUT crash. Both preserved the
  slot and unchanged sink rows. The final boundary was 5,161.
- **Growth failed** eight checks across 19 steady windows with 2.20× source
  growth and four qualifying large checkpoints. Peak retained WAL was
  24,467,608 bytes. Checkpoint and publication reached 5,238.

| Failed growth metric | Early | Late | Limit |
| --- | ---: | ---: | ---: |
| Processing p95 (ms) | 28 | 56 | 43 |
| CPU (µs/change) | 67.10 | 109.89 | 83.97 |
| Pending changes | 0 | 1,001 | 1,000 |
| Preparation including object I/O (µs/change) | 35.56 | 66.42 | 44.56 |
| Peak RSS (bytes) | 282,849,280 | 335,060,992 | 327,911,424 |
| Class B requests per million changes | 452.7 | 639.9 | 572.6 |
| Request bytes per change | 24.89 | 37.65 | 37.33 |
| Response bytes per change | 23.85 | 47.70 | 35.78 |

The [read-ahead reservation](compressed-range-cache.md) covers planned
responses and pins. It leaves upload workspace and whole-process memory
open. A late sample in `reserved-growth-rss.log` recorded 315,244 KiB RSS
with 26,413,935 cache bytes and 1,053,424 memtable bytes charged. The
32 anonymous mappings aligned to 64 MiB accounted for 207,672 KiB RSS.
Mapping alignment alone cannot attribute those bytes to live allocations.

An exploratory rerun with `TOKIO_WORKER_THREADS=8` peaked at 309,710,848
RSS bytes. Six checks still failed, including sink visibility. This single
run earns no credit and runtime defaults remain unchanged. See
`experimental-slots-growth-diagnostic.log` and
`performance/experimental-slots-growth/`.

## Derived SQL output at `6832602` (2026-12-14)

The full gate passed 1,030 Rust tests and 968 worker checks with 96.87%
line coverage. See `projected-full2.log` and `worker/run-YKpQJDT0`.
The committed SQL planner drops a duplicate output arrangement only when
the output is provably unique and recoverable by projection from retained
state. Affected registrations must be rebuilt. Outputs with possible
multiplicity still retain full weighted validation.

Optimized correctness and storage growth passed. The fixed-work control
passed, but doubling state from 262,144 to 524,288 rows still took 14 → 42
reads, 2,841,347 → 10,187,476 response bytes and 240 → 420 ms of virtual
I/O. See `fast-validation/derived-*`.

All three small fixed maintenance runs passed. Both large cases failed
all three times. Relative to `reserved-maint`, dropping the second copy
halved merge input and reduced uploads. Reads include the final drain.

| Large case | PUTs | Uploaded bytes | Reads | Maintenance time (ms) |
| --- | ---: | ---: | ---: | ---: |
| Fixed | 1,054 → 533 | 3,465,161 → 2,030,003 | 8,587 → 8,050 | 968–978 → 600–602 |
| Growing | 723 → 366 | 2,968,639 → 1,754,743 | 8,835 → 8,454 | 918–926 → 565–574 |

Fixed-state misses and decoding improved more in the early window,
so their growth checks failed alongside reads and index traffic. Growing
state still exceeded traffic and maintenance time limits.

All default 600-second profiles used binary SHA-256 prefix `2eede2088d57`.
Each processed 600,127 changes, matched native PostgreSQL, acknowledged
safely and drained the journal. See `performance/derived-{growth,churn,recovery}/`.

- **Churn passed** at constant cardinality with zero collection reads,
  55,529,472 bytes peak RSS and a final checkpoint of 5,614.
- **Recovery passed** with catch-up in 3.22 seconds after the ingestion
  crash and 4.93 seconds after the checkpoint PUT crash. Both preserved
  the slot and unchanged sink rows. The final checkpoint was 5,238.
- **Growth failed** seven checks across 19 steady windows with 2.20× source
  growth. Four checkpoints each completed a merge of at least 65,536 rows.
  Checkpoint and publication reached 5,269. Peak retained WAL was 24,887,872
  bytes. The dumps remain under `derived-growth/candidate/`.

| Failed growth metric | Early | Late | Limit |
| --- | ---: | ---: | ---: |
| Processing p95 (ms) | 27 | 53 | 41.5 |
| CPU (µs/change) | 59.76 | 98.28 | 74.80 |
| Pending changes | 0 | 1,001 | 1,000 |
| Preparation including object I/O (µs/change) | 34.62 | 65.85 | 43.38 |
| Peak RSS (bytes) | 213,573,632 | 265,629,696 | 251,708,211 |
| Class B requests per million changes | 213.1 | 339.9 | 273.0 |
| Response bytes per change | 15.75 | 28.91 | 23.63 |

Relative to `reserved-growth`, late response volume fell 39% and collection
reads fell from 28 to 16. Preparation still took nearly as long per change.

## Compact SQL statistics and contiguous fields (2026-12-15)

Revision `e0385b7` stores one statistics vector per group or prefix and
recovers grouping columns from the key. **Rebuild existing SQL registrations
for v7.** Revision `6c78367` stores each row's fields in a sorted vector.
It preserves JSON object encoding, nullable values and full tuple ordering.
The full gate passed 1,035 Rust tests and 968 worker checks, including six
COMMIT faults and five witnessed kills. Line coverage was 96.87%. See
`engine/artifacts/flat-full.log` and `worker/run-FQWz8UQ1`.

Optimized correctness and storage growth passed. The steady control passed.
Fixed work still required 14 → 42 reads and 2,841,347 → 10,187,476 bytes
when state doubled from 262,144 to 524,288 rows. Reducing the block target
to 4 KiB increased large fixed maintenance reads to 27,492 and failed sparse
decoding. The initial cache split failed two handoff assertions. A revised
split reached 8,348,135 bytes of compressed cache charge in the steady probe
(`payload-split-steady`), above the 4 MiB limit configured in
`scripts/fast_longevity.py`. No longevity run was needed to reject that
budget. Both experiments were removed.

Across three optimized maintenance runs, small fixed passed once and missed
CPU growth limits twice. Large fixed failed total and foreground reads per
row. Large growing also failed uploaded bytes, maintenance time and comparable
merge traffic checks. Absolute totals include the final drain. See
`fast-validation/{derived,vector,flat}-maint*`.

| Revision and case | Reads | Response bytes | PUTs | Uploaded bytes | Maintenance (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Derived output, fixed | 8,050 | 50,330,726 | 533 | 2,030,003 | 600–602 |
| Contiguous fields, fixed | 4,885 | 30,099,027 | 514 | 1,285,839 | 269–271 |
| Derived output, growing | 8,454 | 52,192,536 | 366 | 1,754,743 | 565–574 |
| Contiguous fields, growing | 5,187 | 32,534,670 | 352 | 1,100,157 | 260–261 |

All three default live runs used binary SHA-256 prefix `620d7a04b294` and
harness prefix `345a4b82822e`. Each processed 600,127 changes in 600 seconds,
matched native PostgreSQL and drained the journal with safe acknowledgement.
See `performance/flat-{growth,churn,recovery}/`.

- **Churn passed** with zero collection reads, peak RSS of 47,661,056 bytes
  and a final checkpoint of 5,611.
- **Recovery passed** with 1,001 source changes witnessed during each outage.
  Replay recovered 29 and 54 epochs. All 66,724 and 133,694 respective sink
  rows retained their physical identities. Catch-up took 1.80 seconds after
  the ingestion crash and 2.69 seconds after the checkpoint PUT crash.
  Both used the same slot. The final checkpoint was 5,432.
- **Growth failed** five checks across 19 steady windows with 2.20× source
  growth and four qualifying large checkpoints. Peak retained WAL was
  25,843,024 bytes. Checkpoint and publication reached 5,439. The database
  and object store dumps remain under `flat-growth/candidate/`.

| Failed growth metric | Early | Late | Limit |
| --- | ---: | ---: | ---: |
| Processing p95 (ms) | 13 | 35 | 20.50 |
| Sink visibility p95 (ms) | 28.18 | 51.50 | 43.28 |
| CPU (µs/change) | 37.67 | 66.35 | 47.19 |
| Preparation including object I/O (µs/change) | 16.10 | 40.99 | 20.23 |
| Response bytes per change | 8.42 | 14.95 | 12.63 |

Class B requests rose from 193.1 to 226.6 per million changes, below the
248.0 limit. Peak RSS fell from 353,775,616 bytes in `vector-growth` to
159,195,136 in `flat-growth`, only 1.6% below the growth limit. This single
pass leaves the memory plateau and explicit transient budgets unproven.

In the first and last measured windows of `flat-growth/steady.json`, the
statistics operator took 11.58 → 35.69 µs per change. This accounted for
97% of the increase in preparation time. The cumulative decoded row counters
in the published events increased by 282,732 and 4,780,450 respectively
within those windows.

### Recovery audit correction at `2c4b593`

The original `vector-recovery` failed its seed-row comparison. Publication
1,821 followed readiness at 1,820 by 27 ms. It included producer updates to
books 427, 475, 115 and 907 inside the supposed stable set. The failed run
and dumps remain in `performance/vector-recovery/`. A table-lock trial
also blocked preparation of sink statements and was discarded.

The [recovery audit](performance-benchmarks.md) now locks existing result
rows during restart and checks the full published boundary and every row's
identity before allowing catch-up. Both audits count toward recovery time.
The source keeps committing. The same engine binary passed both default
crashes in `vector-recovery-audit` before the contiguous-field change.
