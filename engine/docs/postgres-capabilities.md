# PostgreSQL semantic capability inventory

Scope: the SQL compiler and continuous worker. The machine-readable
[support matrix](postgres-support-matrix.json) lists every closed scalar signature,
accepted source OID, selected coercions, rejected examples and bounded feature
families with implementation and qualification references. A Rust drift test
requires its scalar signatures to match `src/compiler/capabilities.rs` exactly.

`scripts/postgres_support_harness.py` executes all listed scalar cases against a
native PostgreSQL materialized view and an independent Python oracle through
snapshot, CDC and restart. It compares duplicate-preserving bags, native send
representations and output names, types, modifiers and collations. Unsupported
examples must fail with the declared diagnostic before activation or slot creation.
Other feature references identify their qualification scope, not exhaustive proof
of every input or combination. Parser guards and the
[SQL subset](sql-compiler.md) define accepted contexts; a family name does not
enable every PostgreSQL overload. Read with the
[compatibility contract](postgres-compatibility.md).

## Scalar and transport capabilities

All execution is in-engine. There is no sink evaluator, mapped sink, connected
PostgreSQL computation fallback, or placement report.

| Family | Implemented path and limits |
| --- | --- |
| Native scalar source codecs | Boolean, integral, text/varchar, UUID, date, timestamps, full interval and bounded exact numeric; source modifiers and environment captured |
| Native float8 projection, comparison and ordered selection | Direct double precision output through snapshot, CDC, joins and cold restart. Round-trip text preserves finite values, signed zeros and infinities. Query-level ORDER BY, bounded selection and predicates between two float8 operands compare numerically and treat signed zeros as equal. Source NaN is rejected because text transport loses its binary payload. Float8 join keys, window ordering, aggregates and source primary keys remain outside this slice. |
| Native bytea projection and expressions | Direct column output with exact bytes, NULLs and duplicates through snapshot, CDC, retractions and restart. Snapshot and replication use canonical hex transport. Local encode/decode support constant hex format. Scalar comparison and concatenation operate on native bytea. Ordered selection uses unsigned lexicographic byte order. INNER JOIN on opposite-side bytea columns uses exact-key probes. See `scripts/bytea_projection_harness.py` and `scripts/bytea_ordering_harness.py`. |
| Native text[] projection | Canonical array text preserves rank, lower bounds, NULL elements and exact send bytes through retractions and restart. Cardinality and single-element subscripting are evaluated locally. See `scripts/text_array_projection_harness.py` and `scripts/text_array_operations_harness.py`. |
| Native JSONB projection | Direct opaque columns preserve canonical text and exact binary output through snapshot, CDC, retractions and restart. JSONB payloads also survive ordered cutoffs on supported non-JSONB keys. Field and element extraction with -> and ->> runs locally, including filters and groups on extracted text. See `scripts/jsonb_projection_harness.py` and `scripts/jsonb_extraction_harness.py`. |
| Integral casts and +, -, * | Checked native widths in Rust; unavailable casts reject |
| CASE/COALESCE and predicates | Local lazy branches and SQL NULL behavior in supported typed domains |
| Numeric arithmetic | Exact bounded coefficient/scale +, -, *, /, numeric AVG, rounding and checked numeric/integral/typmod casts; [contract](numeric-arithmetic.md) |
| Integer AVG | Local arbitrary-precision sum/count finalization with PostgreSQL scale selection and rounding; no SQL numeric_div call |
| Fixed timestamp bins/offsets and integral MOD | Local qualified bounded implementations |
| Literal UTC conversion | Literal UTC AT TIME ZONE converts between native timestamp and timestamptz in both directions. The live calendar reports check exact results through cold restart. |
| Nexmark q22 splitting | Direct literal subscript of two-argument string_to_array under explicit C collation. Missing fields yield SQL NULL and present empty fields yield empty strings. |
| Nexmark q21 capture | Local evaluation of the literal channel_id pattern, explicit C input and second capture. Arbitrary regex patterns remain deferred. |
| Literal timestamp formatting | to_char supports YYYY-MM-DD and HH24:MI on timestamp without time zone, including instants explicitly converted to UTC. Qualified by Nexmark q10 and q16. |
| Calendar arithmetic, EXTRACT and date_trunc | [Native date/interval values, exact numeric fields and UTC calendar operations](temporal-arithmetic.md); type/coercion and relational restrictions remain explicit |
| Pure integer/text functions | Checked integral ABS/to_hex; UTF8 length, trim, slice, replace, translate, reverse, split, repeat, lpad/rpad, code points and prefix checks; exact signatures in `src/compiler/capabilities.rs`; expansion budgets and right/MIN boundary in the roadmap |
| lower, upper, regexp, broader array expressions, other calendar formats and named zones | Not available in-engine; compile-time errors, no fallback |

The scalar architecture uses one bound IR in `src/compiler/typed.rs` for maps and
predicate operands. `src/compiler/value.rs` owns native decoding and literal
normalization. Function/operator dispatch resolves at binding time. Existing
computed key/window maps use the same IR; specialized temporal/MOD kernels retain
bounded parser/context guards. M4 adds computed grouped aggregate arguments and side-local inner-join
keys. M6 admits computed window inputs/keys and side-local integral outer/existence
ON expressions within its explicit domain. The current composition matrix extends
computed DISTINCT and grouping after restricted existence.

The float8 projection contract requires registered publications to keep NaN
out of float8 columns. Snapshot reads check projected values and registered
CDC checks all float8 values in published row images before committing a
source transaction. The native qualification query adapts the Reflex Engine
scoring input report by binding its report date and naming duplicate output
labels explicitly. See `queries/application/reflex-exposures.sql`.
The opportunity ranking report uses float8 as its leading cutoff key across
four joined sources. Its workload parameters are fixed, its output labels
are unique, and source IDs break otherwise ambiguous ties. The fixture uses
an explicit bytewise collation for the company-name sort.
See `queries/application/reflex-ranking.sql`.
The alert threshold audit applies Reflex's stored threshold policy to the
joined score and alert rows. The comparison uses native float8 columns from
both tables and rejects NULL operands in WHERE through ordinary SQL truth
semantics. See `queries/application/reflex-alert-threshold.sql`.
Under compatibility backlog D3, the ranked report can also compare a float8
column with an explicitly typed finite decimal string such as FLOAT8 '0.05'.
This supports the configured Reflex alert threshold without storing a
threshold row. Signed literals and decimal exponents are accepted within
range. Overflow, underflow to zero from a nonzero decimal, and nonfinite
literals are rejected. The cast also accepts NULL. Mixed-type comparisons
and row-dependent text-to-float casts remain outside this slice.

Compatibility backlog A6 and D3 extend the ranking report with a bounded
score projection using `GREATEST(FLOAT8 '0', LEAST(FLOAT8 '1', score))`.
The report keeps its raw score and ordering. For this SQL expression a NULL
score yields the upper bound under PostgreSQL's scalar extrema rules.

Compatibility backlog B15 and D3 qualify an alert audit with a default for
a missing threshold. `COALESCE(a.threshold, FLOAT8 '0.05')` can supply the
effective threshold in both the projection and comparison. Float8 COALESCE
accepts explicitly typed float8 operands and bare NULLs.

Compatibility backlog D3 admits strict `abs(float8)` for native floating-point
magnitude filters and projections. It preserves subnormal magnitudes and
infinity, maps negative zero to positive zero, and returns NULL for NULL.

Compatibility backlog D3 supports multiplication between two explicitly typed
float8 operands, including scale factors in score projections. NULL propagates.
Finite overflow, underflow to zero, and products that would generate NaN fail
evaluation. Signed zeros, nonzero subnormal products, and infinities survive
native output.

Compatibility backlog D3 also admits binary subtraction between two float8
operands. The alert audit can emit `opportunity_score - threshold` alongside
the saved values. Finite overflow and NaN-producing differences fail
evaluation. NULLs, signed zero, and subnormal differences are preserved.

Compatibility backlog D3 also supports division of two float8 operands.
The alert audit can emit `opportunity_score / NULLIF(threshold, FLOAT8 '0')`.
Unguarded division by either signed zero fails, as do finite overflow,
underflow to zero with a finite denominator, and NaN-producing quotients.
NULLs, signed zero and nonzero subnormal quotients are supported.

Compatibility backlog D3 also admits binary addition of two float8 values.
The ranking report can display the score plus a weighted evidence contribution
after the ranking cutoff. NULLs propagate. Finite overflow and NaN-producing
sums fail evaluation.

Compatibility backlog D3 admits explicit casts from smallint, integer and
bigint to float8. Bigint inputs beyond binary64 precision round to the nearest
representable value, with ties to even. Nexmark q1 qualifies a floating-point
currency conversion with a typed float8 rate and an integer price.
Binary `+`, `-`, `*`, and `/` promote a smallint, integer, or bigint
operand to float8 when the other operand is already float8. An explicit
cast and the equivalent implicit promotion share registration identity.
A scalar comparison also promotes an integral operand when the other
operand is float8. This includes typed or integral literal price thresholds
in the Nexmark q1 conversion. Other mixed-type float8 coercions remain
outside these slices.

## Relational capabilities

All maintenance and finalization below run locally.
Every operation preserves complete weighted identities; navigational keys do not
establish uniqueness. See linked SQL-subset sections for exact syntax restrictions.

| Family | Semantics and explicit boundaries | Implementation; qualification |
| --- | --- | --- |
| Source/filter/map/rebind/output | Complete source transactions; projection collisions consolidate; typed scalar consumers run before state | `src/compiler/relational.rs`, `src/worker/program.rs`; `scripts/relational_compiler_harness.py` |
| INNER/CROSS/self/multiway joins, tagged union | Full-tuple multiplicity; simultaneous-input cross term; matching typed equality keys | `src/compiler/bind/native_join.rs`; `scripts/query_native_join_harness.py`, `scripts/join_composition_harness.py` |
| Computed equality keys and ON predicates | [Native/computed numeric and text keys; residual predicates](join-predicates.md). Restricted EXISTS/NOT EXISTS retains equality correlation | `src/compiler/bind/native_join/keys.rs`; `scripts/computed_join_harness.py`, `scripts/join_predicate_harness.py`, `src/worker/tests/computed_join.rs` |
| LEFT/RIGHT/FULL joins and USING | [Outer bag semantics, merged and qualified names, common native types](outer-joins.md); post-join WHERE does not manufacture unmatched rows; retained affected-key recomputation | `src/compiler/left_join.rs`, `src/compiler/bind/native_join/using.rs`; `scripts/query_native_join_harness.py`, `scripts/outer_join_harness.py` |
| SELECT DISTINCT, EXISTS / NOT EXISTS | NULL grouping distinct from NULL join equality; right duplicates do not multiply existence output; restricted equality correlation | `src/compiler/bind/membership.rs`; `scripts/query_membership_harness.py` |
| Scalar subqueries and IN/NOT IN | [Aggregate and cardinality-checked scalars and three-valued membership](subqueries.md); empty/HAVING/suppression semantics, exact common comparison types, preserved outer multiplicity, explicit lazy/cardinality bounds | `src/compiler/parser/subquery.rs`, `src/worker/program/subquery.rs`; `scripts/subquery_harness.py`, `src/worker/tests/subqueries.rs` |
| GROUP BY and group-only membership | Retractions, NULL groups, complete identity retained; accepted key families depend on compiled query shape | `src/compiler/partition.rs`; `scripts/group_membership_harness.py`, `src/worker/tests/grouped_occurrence.rs` |
| HAVING and implicit global groups | TRUE-only post-aggregate filtering; hidden aggregates; COUNT zero and NULL measures on empty global input | [Composition contract](sql-composition.md); `src/compiler/bind/partition/having.rs`; `scripts/sql_composition_harness.py`, `scripts/set_operation_harness.py` |
| Nonrecursive CTEs | Lexical SELECT bindings, repeated references and column aliases; bounded expansion, unused-body validation, no recursion/DML | `src/compiler/parser/cte.rs`; `scripts/sql_composition_harness.py`, `scripts/set_operation_harness.py` |
| Set operations and constant SELECT | [UNION, INTERSECT, EXCEPT and ALL variants](set-operations.md); positional common types, left labels, NULL/set multiplicity, bounded numeric representation; one initial constant delta and synchronized branch updates | `src/compiler/bind/setop.rs`; `scripts/sql_composition_harness.py`, `scripts/set_operation_harness.py` |
| COUNT, SUM, AVG, MIN, MAX, FILTER and distinct aggregate membership | Empty/all-NULL semantics; integer exact statistics or retained affected partitions; result type bounds vary; numeric display scale retained | `src/compiler/partition.rs`, `src/compiler/bind/partition`; `scripts/numeric_compiler_harness.py`, `scripts/group_membership_harness.py`, `scripts/circuit_numeric_harness.py`, `scripts/aggregate_inputs_compiler_harness.py` |
| ROW_NUMBER, RANK, DENSE_RANK, top-k | Occurrences versus peers; NULL placement and direction; uniqueness proof where needed; specialized cutoff ≤1,024 | `src/compiler/topk.rs`; `scripts/ranking_compiler_harness.py`, `scripts/query_topk_harness.py` |
| ORDER BY, LIMIT and OFFSET | Qualified native sort keys or unordered logical-tuple selection; ALL/NULL count normalization; occurrence prefix ≤1,000,000; destination readers specify ORDER BY | [Contract and reference audit](ordering.md); `scripts/ordering_harness.py`, `scripts/ordering_domains_harness.py`, `scripts/unordered_harness.py`, `src/worker/tests/limit.rs` |
| ROWS/RANGE/GROUPS aggregate frames and LAG/LEAD | Bounded accepted frame/offset forms; peers distinct from occurrences; no generic SQL-window promise | `src/compiler/partition.rs`, `src/compiler/navigation.rs`; `scripts/peer_frames_compiler_harness.py`, `scripts/navigation_compiler_harness.py` |
| Left predecessor lookup | Explicit typed partition/order and supported offset/key forms; retractable retained inputs | `src/compiler/lookup.rs`; `scripts/lookup_compiler_harness.py`, `src/worker/tests/lookup_remainder.rs` |
| Bounded hopping expansion and revisable sessions | Explicit finite expansion; sessions revise historical boundaries; no watermark or wall-clock expiry | `src/compiler/expansion.rs`; `scripts/hopping_compiler_harness.py`, `scripts/session_compiler_harness.py` |
| Derived scopes and composed windows/groups/joins | Only bound combinations; unfinalized AVG encodings cannot become intermediate operands | `src/compiler/bind/derived.rs`, `src/compiler/bind/native_join.rs`; `scripts/composition_compiler_harness.py`, `scripts/native_cross_harness.py` |

## Existing binding checks and gaps

No general execution-placement proof, automatic dependency invalidation, arbitrary
function execution, named-zone runtime, floating-point aggregate fidelity, or
connected computation fallback is provided by this inventory.

## Initialization and steady-state check schedule

This list is a code-path inventory, not a completed audit of every lifecycle path.

## M0 binding-validation baseline and remaining work

The shared manifest in `src/semantics/catalog.sql` now binds the supported native
codec/catalog baseline, locally executed function families (including aggregate and
planner helpers), generated-SQL helpers and source collation/provider metadata.
Interval/float8 metadata covers implicit hopping operators/coercions without
expanding the accepted source type set.
Source inspection uses that baseline. The owned-database
`scripts/query_binding_harness.py` covers quiesced catalog drift, incompatible restart without progress changes,
restored replay and controlled connection settings. Protocol observation verifies
zero semantic inspections during publication, including cold resume.

The implementation is conservative rather than a minimal per-query dependency set.
M4 adds cooperative database-wide semantic maintenance in
`src/semantics/maintenance.rs`, qualified by `scripts/environment_harness.py`.
Session leases exclude maintenance while managed workers/validators are active.
Pending state blocks startup and a monotonic revision requires explicit rebuild.
Catalog scans remain initialization-only. Shared files require operator attestation
and barriers in every affected database. Direct privileged mutation and automatic
file attestation remain outside the deployment contract. Future capabilities must
add their own dependencies before admission.

The [SQL coverage inventory](sql-coverage-inventory.md) separates successful-result,
admission and failure gaps and describes the UTF8 padding qualification slice.
