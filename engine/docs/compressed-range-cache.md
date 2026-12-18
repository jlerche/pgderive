# Bounded compressed range reuse

SF10 exposed 7,945 range GETs for 652 distinct ranges. The decoded working set
exceeded the 16 MiB decoded-cache budget, so statistics and full-tuple staging
validation repeatedly fetched small (~4 KB) compressed pages. The worst timed
epoch added 733 decoded misses and took 17.4 seconds, with only 8 ms in PostgreSQL
publication. Arithmetic remained incremental; physical access amplified requests.

An isolated point miss fetches just the selected compressed block, reusing
any resident or pinned bytes. A cursor moving to the next block in a dense
pack can read ahead. Batched prefetch and scans use aligned windows up to
256 KiB, clamped to the trusted pack size. Adjacent misses share one GET.
For an isolated prefetch window, if the unused prefix and suffix together
exceed 128 KiB, the reader fetches only the span from the first requested
byte through the last. When a requested span of at
most 128 KiB spans a group of exactly two adjacent misses, both wider than
128 KiB with the same retention policy, the reader fetches that span in one GET
and admits it like an isolated miss. Reservations still cover
the full planned windows.
Neighboring pages and subsequent validation reuse those bytes. A page larger than
the compressed budget uses its original exact range. A disabled cache retains
nothing and also uses exact range reads.

After a successful immutable data PUT or byte-for-byte collision check, the
leading writer admits compressed windows for the qualified pack. It balances
the bytes across the minimum number of windows at the configured width, so
the last window holds a similar share of the payload. Prefetch can reuse
windows held by another active reader after resident eviction. The new plan reserves its own credits and keeps
the selected bytes even if the other reader finishes before I/O begins.
The same byte, entry and shared pool limits apply as for foreground reads. Packs
whose windows cannot fit together skip admission. Window reuse never
publishes membership. An index or publication failure can leave disposable
windows for an unreferenced pack until eviction.

During compaction a writer can copy checksum-verified resident blocks into
the pending pack when at least a quarter of a source pack is unused by the
output root. A cold block retains its original address. Even a partial copy
can avoid future range reads, though it cannot retire the old pack while
references remain. Copies are limited to three times the new payload and
the remaining space in the normal pack size limit. This trades extra upload
bytes for fewer foreground GETs.

Foreground windows have a separate weighted limit of one quarter of the
decoded byte budget. A 16 MiB decoded cache allows 4 MiB of windows, including
identity and metadata charges. The entry cap is the larger of the decoded
entry cap and the number of 4 KiB cells in this allowance. Matching misses
share one of 256 striped locks. Waiters recheck the cache and can fetch again
if admission failed or the bytes were evicted. A coalesced request takes its stripes in
order and releases the cache state lock before I/O. A group of adjacent
prefetch misses fills free cache space first. Under pressure its guard
keeps the bytes available for consumption. Each contiguous group
counts as one miss regardless of its size. After as many consecutive group
misses as there are resident windows, grouped reads can replace stale
windows. A resident hit or LRU eviction restarts this count. A batch that
repeatedly hits one resident window can therefore keep fetching the missing
part of its range. Isolated misses, demand reads and uploads continue to
replace windows immediately.

In the worker, each read-ahead plan reserves shared process and tenant
cache credits before loading. Each distinct planned window costs its
estimated payload and map charge, plus a response of the same payload
length for a miss. A single pin map holds the plan through consumption.
Reservations survive resident eviction and become reclaimable on drop,
including cancellation. Independent resident admission can charge the same
payload again. If a reservation fails, ordered statistics consume the planned prefix
before retrying the remaining keys with fresh pins. Metadata for those keys
stays charged while the next plan fills freed slots. This lets one GET span
a metadata batch boundary. A key that cannot fit
by itself advances with demand reads for any uncovered rows. A block crossing
from a resident window into the next can reserve just the resident suffix.
Narrowed copies are made on admission so a waiting plan does not hold an
evicted full allocation for a partial charge.

Private scan windows and retained navigation nodes use shared cache credits.
Decoded pages outside cache retention, verified raw pages and selected rows
require separate [cursor credits](multi-tenant-worker.md). Ordinary demand
buffers and allocator overhead remain outside those budgets. Uploads have
their own pool. Scans can borrow resident windows without
promoting them. Writers reuse their row buffer after encoding each block.
Generated key filters share a private workspace across sibling uploads until
successful promotion and obey the existing entry and byte limits. Only a
foreground read can admit decoded rows. This avoids a second decoded cache
during maintenance at the cost of decoding generated pages on first use.

Window identity includes qualified pack path, content hash, trusted pack length
and byte range. Windows can contain not-yet-used bytes, so they are not a
semantic integrity boundary. Each selected page still passes its exact length,
SHA-256 and decompression checks. A point probe may search a page by row
offset when a retained filter binds the verified contents to the schema,
row type, fences, count and weight bound. The same search is safe for a
packed index generated entirely from canonical rows by the resident writer.
The writer checks order and weights and derives the fences and hashes.
Index pages authenticate those descriptors. Slices preserve this property.
It expires on reopen and never extends to a root with reused or relocated
blocks. Without either proof the reader validates the full page before
exposure. Skipping materialization also skips rebuilding an evicted filter,
so repeated absent probes may read more compressed data.

A failed page checksum invalidates overlapping windows so a
repair/retry can refetch. Failed or canceled GETs release their flight lock and do
not admit partial windows. Valid immutable cached bytes may survive a later
external storage corruption; cold recovery still authenticates storage anew.

No membership, publication, source progress, LSN or acknowledgement behavior
changes. Full-tuple staging validation is retained. The optimization reduces
remote reads, not the cost of repeated decoding or validation; those remain
possible follow-up bottlenecks.

Fast regression uses production Statistics plus staging coefficient validation on
100,000 wide states and 513 distributed changed groups, with an independent exact
delta oracle. It compares the same decoded cache with compressed retention
disabled/enabled and requires >10x fewer GETs (observed 1,026 versus 3). No real
network delay is needed. Boundary, eviction, scan policy, disabled/oversized
requests, concurrent loads, cancellation, corruption and repaired-storage retries
are covered separately. Existing full application replay, native PostgreSQL and
crash/publication checks remain required.

## Validation and SF10 result

The common gate passed: 476 unit tests (three ignored), 147 core live worker
results plus rebuild, 97.37% production line coverage, strict Clippy and dependency
checks. Independent implementation review approved the bounded cache, integrity,
scan isolation and failure behavior before SF10 began. The release request-count
regression took 0.50 seconds including fixture construction; its measured
statistics/validation work took 42 ms without windows and 41 ms with them on the
zero-delay store. This proves request reduction, not local CPU improvement.
Independent application replay passed all 18 exported cases. Fast growth replay
passed at 10k/100k groups, with median measured preparation 0.96/1.56 ms and 4/11
GETs over 32 updates, zero measured PUTs. It does not model dense SF10 epochs.

The real SF10 rerun used 59,986,052 rows, a 10,371,596,288-byte heap and
12,265,627,648 bytes including indexes. Same query, 100k groups, decoded cache,
source-key hot set, varied transaction sizes and injected-latency profile as the
prior run. Both offered 30,000 changes / 300 transactions over 30 seconds.

| Metric | Prior SF10 | Compressed windows |
| --- | ---: | ---: |
| Changes completed in timed interval | 687 | 29,479 |
| Transactions completed in interval | 10 | 298 |
| Completed epochs in interval | 6 | 127 |
| Processing p50 / p99 | 564.5 / 17,388 ms | 110 / 498 ms |
| Processing maximum | 17,388 ms | 504 ms |
| Observed-to-sink p50 / p99 | 841 / 22,938 ms | 162 / 610 ms |
| CDC plus drain GETs | 6,765 | 81 |
| CDC plus drain response bytes | 33,483,922 | 5,975,695 |
| CDC plus drain PUTs | 16 | 24 |
| Whole-run GET / PUT / HEAD | 7,949 / 20 / 40 | 1,404 / 28 / 70 |
| Sampled peak process RSS | 437,264,384 B | 334,925,824 B |
| Sampled bootstrap peak RSS | 265,203,712 B | 264,908,800 B |
| Bootstrap elapsed | 2,871.60 s | 2,913.42 s |
| Sampled peak temporary scratch | 91,985,484,928 B | 92,394,896,638 B |
| Initial physical objects / bytes | 4 / 2,987,239 | 4 / 2,987,239 |
| Post-CDC physical objects / bytes | 20 / 3,483,725 | 28 / 4,090,085 |

All results match native PostgreSQL after bootstrap, CDC and cold restart. No
worker retries. The final 521 changes published 0.133 seconds after the timed
interval ended; total drain plus native full-table comparison was 6.678 seconds.
Do not mistake that full comparison time for engine backlog. All changes were
ultimately applied. Restart ready took 1.571 seconds with added delay disabled.

Percentiles above are per published epoch. Prior SF10 had just six completed
epochs and much unfinished work, so its percentile sample is censored; this is
not an equal-load steady-state percentile comparison. Adaptive epochs and
checkpoint opportunities change when the engine stops stalling. Delay is enabled
only for the 30-second interval, then disabled for drain/restart, identically in
both fixtures. Requests are counted by completion phase, so some drain work
started under the prior latency setting. The new result completes 98.3% of offered
changes in-window, not a long-term throughput or freshness guarantee.

GETs fall 98.8% and transferred bytes about 82% across the complete CDC plus drain
workload. PUT count is higher because the faster engine completes six background
checkpoints rather than four; the reader change itself adds no PUT path. Both
still write four objects per such checkpoint. Final physical state includes
retained suffix generations awaiting compaction/GC, so the differing inventories
are not equivalent generation snapshots or a storage-format expansion.
Whole-run counts include bootstrap/recovery verification. They are proxy attempts,
not cloud invoices. Peak RSS combines the resource monitor, bootstrap/traffic samples and post-CDC sample.
Lower RSS is observed whole-process behavior, not a promise
that adding a compressed tier always lowers memory. SF10 bootstrap overlapped the
common gate in the new run; its elapsed time is not an isolated comparison. The
spill/merge bootstrap bottleneck is unchanged.

Remaining work is clear: the worst new epoch spent 179 ms in statistics and
228 ms in staging, versus 77 ms in publication. Compressed reuse avoids remote
GETs but still permits repeated decoding/full-tuple validation. A bounded reuse
or producer-proof design can address that separately while keeping generic
weighted operators checked. When the compressed working set exceeds its own
budget, windows may be fetched again; this is not a claim that all larger-state
access costs are solved.

Evidence: `artifacts/benchmarks/sf10-range-read/` retains source snapshot, binary
hash, raw event/proxy/resource traces and `comparison.json`; prior SF10 evidence
is `artifacts/benchmarks/checkpoint-handoff-sf10/`. The measured binary hash is
`b2d7bb785e41db03e84cd575be55eba04778f242404e6ba1321f314272ddcd15`.
Fast evidence is under `artifacts/fast-validation/sf10-read-correctness/` and
`sf10-read-growth/`; gate evidence is `sf10-read-gate/` in the same parent.
Both owned benchmark containers and the gate container were removed. No Docker
volumes were created; PostgreSQL/object storage used tmpfs. Scratch was removed.
Datasets and all results remain ignored and retained.
