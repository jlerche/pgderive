# Reusable execution and checkpoint optimizations

These mechanisms depend on immutable batches, codec identity and catalog
publication rules. They do not inspect SQL text, arrangement names, demo data or
a particular graph topology.

## Immutable batch sizing

A finalized `ZSet` shares its exact encoded byte count, largest record and entry
count with clones. Edge validation and memtable charging reuse that summary.
Serialization writes to a bounded counter instead of allocating a temporary byte
vector. Uncached validation stops on the first exceeded limit; failed or partial
summaries are never cached. Successful mutation replaces the summary, while a
failed mutation leaves both entries and summary intact.

## Canonical values

SQL keys use exact-sized slices of nullable field strings. Rows store sorted
nullable fields. Grouped and prefix statistics decode their scalar vectors
when needed. The same decoder runs after restart and on freshly written rows.

## Delta flushing

Ordinary checkpoints consolidate memory deltas and upload them without reading
or rewriting retained object runs. Signed weights and duplicate object
memberships retain their full-tuple additive meaning. If a memory-only sum cannot
fit the persisted coefficient type, full-trace compaction handles cancellation
against object state before narrowing.

Uploads use byte-aware blocks and bounded root metadata. Manifest version 2
records the consecutive object-root counts belonging to each logical upload run.
Multipack output stays one logical run after restart. Old manifests require a
rebuild; there is no compatibility fallback.

A nonzero memory delta allows one size tier containing at least eight logical
runs to be consolidated. Tiers use resident physical row counts, rounded down to
powers of two; unrelated larger runs retain their exact membership. Canceling
memory deltas disappear without reading retained objects. Selected-subset
coefficient overflow specifically requires complete-trace consolidation so that
cancellation with retained state happens before narrowing. I/O and integrity
errors propagate.

This removes the fixed eight-object full rewrite. Maintenance is amortized,
not strictly constant: tier promotions do more work, and the 128-physical-root
safety cap can still require full compaction. Consolidating memory requires
additional memory proportional to retained memory input, bounded by the worker
memtable setting. See [growth qualification](steady-growth.md).

Publication remains: protected immutable PUTs, PostgreSQL checkpoint transaction,
local installation, protection release, then acknowledgement of the durable
source position. Read caches and sizing summaries are disposable.

## Physical collection

A nonblocking schema-wide collector lock coalesces concurrent turns. A
read-only savepoint captures metadata under the lifecycle lock; rolling it back
releases that lock while keeping collector coordination until the current
bounded global listing page and its cursor metadata commit complete.
The collector captures all committed and protected roots and the set of sealed
upload namespaces under the catalog lifecycle barrier. Marking, listing and
object deletion run after releasing that barrier. Retirement reacquires it and
only retires the pass-start quiescent cohort after the entire paged pass
completes without any recorded surviving objects in those namespaces.

This relies on existing publication validation: a new membership can retain an
exact current root or introduce a root from an active owned upload reservation.
It cannot resurrect a sealed orphan. Roots may reuse immutable packs from other
namespaces only through current or protected provenance. Every turn marks fresh
authoritative roots and pins before deleting a page, and new uploads reserve
fresh namespaces. Failed marking prevents deletion; nonquiescent fenced
reservations remain in the ledger so delayed PUTs stay collectible. A late
writes-finished proof cannot join an older retirement cohort. See
[the incremental GC protocol](worker-health.md#incremental-physical-collection).

A worker owns at most one collection task and a dedicated SQL connection
configured at initialization. Waiting for the task is cancellation-safe, and an
attempt drains it before retry. Object-store GC work no longer holds the
publication barrier or runs inline with foreground checkpoint maintenance.
