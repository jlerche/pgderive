# PostgreSQL Nexmark portfolio contract

The named portfolio is q0–q22: 23 queries, following the
[upstream Nexmark portfolio](https://github.com/nexmark/nexmark).
Each declared PostgreSQL formulation now has compiled execution qualification
against an exact native materialized view and an independent memory oracle.
This establishes the named formulations and tested histories, not arbitrary SQL
or scale.
The local Feldera SQL templates are a comparison source; they omit q6 and q11
and contain syntax and temporal choices that need explicit PostgreSQL adaptations.
The compiler currently supports the narrower shapes in [sql-compiler.md](sql-compiler.md).

## Source and time contract

Use ordinary PostgreSQL person, auction and bid relations with stable source
primary keys and complete old/new tuple images. Preserve duplicate visible rows
as a weighted bag. A bid's source identity may break ranking ties, but must not
replace generic full-tuple identity or make projected output unique.

Event timestamps are explicit source data. Processing timestamps are separate
recorded source data, assigned once when an event is ingested; replay never calls
now() to regenerate them. Auction closure needs an explicit persisted clock
relation. Clock updates are ordinary source deltas, delivered with all other
changes from their complete committed transaction. Neither LSN nor logical tick
is a timestamp. PostgreSQL oracle sessions use a fixed UTC timezone and declared
collation. Timezone-dependent terminal functions require a separately bound
execution context before they can be supported.

Outputs remain revisable after late inserts, updates and deletes. There is no
watermark-based eviction or finalization policy in the current CDC contract.
Window membership is half-open [start,end). Session connectivity must state its
gap equality convention; the initial target joins consecutive events whose gap
is strictly less than ten seconds. A session starts at its first event and ends
ten seconds after its last event. NULL timestamps follow the SQL formulation: date_bin grouping retains a NULL
group unless WHERE excludes it. Expansion must likewise preserve the SQL rows,
including any NULL bucket values.

## PostgreSQL formulations for window targets

Every target must be expressible as PostgreSQL SQL before compiler support is
claimed. Flink-style TUMBLE/HOP/SESSION syntax is not part of the frontend.
PostgreSQL's OVER clause supports ranking and ordered window aggregates. Fixed
buckets use date_bin with an explicit origin; a ten-second hopping window advancing
every two seconds expands each non-NULL event over generate_series(0,4), with start
`date_bin('2 seconds', event_time, origin) - n * interval '2 seconds'`.

Sessions use lag(event_time) partitioned by bidder and ordered by event_time plus
stable source identity. A gap >= ten seconds starts a new session; a running SUM
of those boundaries with ROWS UNBOUNDED PRECEDING supplies the session group.
An outer grouping emits first event, last event + ten seconds, and count. This is
ordinary PostgreSQL relational SQL and remains revisable under source changes.
It does not imply native streaming finalization, watermarks or state expiry.

References: [PostgreSQL window functions](https://www.postgresql.org/docs/17/functions-window.html),
[date_bin](https://www.postgresql.org/docs/17/functions-datetime.html), and
[generate_series](https://www.postgresql.org/docs/17/functions-srf.html).
Executable shapes and named qualification are recorded in
[sql-compiler.md](sql-compiler.md). Unsupported relational compositions are still
rejected before registration; named portfolio qualification does not imply
arbitrary window compositions or SQL support.

## Query targets

| Query | PostgreSQL adaptation and required behavior |
| --- | --- |
| q0 | Project bid fields, preserving native timestamp values and multiplicity. |
| q1 | Exact numeric multiplication by decimal 0.908; no floating-point approximation. |
| q2 | Integral modulo selection; PostgreSQL signed remainder and NULL qualification. |
| q3 | Auction/person inner join, text state selection and category predicate. |
| q4 | Per-auction maximum eligible bid, followed by per-category exact average. |
| q5 | Expand each bid into five ten-second windows spaced two seconds apart; count by auction/window and retain all maximum ties. |
| q6 | Eligible winning price per closed auction; per seller average of exactly the latest ten closed auctions, ordered by expiry then stable auction identity. Explicit clock changes trigger closure. |
| q7 | All bids tied for maximum price in each ten-second event-time bucket. |
| q8 | Distinct person and seller ten-second memberships, joined on person/seller and bucket. |
| q9 | One eligible winning bid per auction, ordered by price descending, event time ascending, then stable bid identity. |
| q10 | Weighted bid output with UTC date/minute partition keys; filesystem delivery is outside this engine slice. |
| q11 | Bidder sessions from ordered event-time connectivity; insertion can merge sessions and deletion can split them. Emit count and explicit session boundaries. |
| q12 | Bidder counts in ten-second buckets of recorded processing time; retain its distinction from q11/event time. |
| q13 | Left temporal predecessor lookup by modulo auction key against side input, using recorded processing time; choose latest eligible time then stable side-input identity. Historical changes revise existing matches. |
| q14 | Exact numeric conversion, numeric range filter, UTC time-of-day CASE and Unicode character count via length/replace. |
| q15 | Daily filtered counts and distinct bidder/auction counts; COUNT DISTINCT ignores NULL. |
| q16 | q15 grouped also by channel, with minute formatting after the group's maximum timestamp. |
| q17 | Auction/day filtered counts, retractable min/max, exact average and sum. |
| q18 | Latest bid per bidder/auction, with stable bid identity breaking equal-time ties. |
| q19 | Top ten bids per auction, deterministic price/time/identity ordering; retain bag semantics under ranking. |
| q20 | Bid/auction inner join and broad column projection with category selection. |
| q21 | Explicit deterministic text collation/case behavior, CASE and PostgreSQL regular-expression capture for channel id. |
| q22 | URL directory extraction using PostgreSQL string splitting; absent components yield NULL to preserve the declared Nexmark extraction semantics. |

q13 predecessor eligibility is side-input time <= recorded bid processing time,
with time descending then stable side-input identity descending. Ranking selects
source events using their stable identity; afterward, visible full-tuple weights
sum selected events rather than deduplicating coincident projected tuples.

The q5 PostgreSQL formulation expands each non-NULL event time into five start
keys spaced two seconds apart, groups by auction/start, and retains all ties for
the maximum count at each start. The fixed ten-second width makes the end key
determined by the start. Window keys are omitted only from the final projection;
identical auction/count outputs from different windows retain their multiplicity.
For infinite timestamps PostgreSQL fixed offsets preserve infinity, so all five
expanded occurrences share one start and contribute five times to its count.

The q7 formulation deliberately uses the portfolio's highest-bid-in-each-bucket
behavior: `date_bin` defines ten-second buckets with an explicit UTC origin, and
every bid tied for its bucket's maximum non-NULL price is retained. The local
Feldera q7 template instead compares bid time with `BETWEEN start-10 seconds AND
start` after grouping maxima by that start; that backward, inclusive predicate
does not describe the same bucket membership. We do not claim literal equivalence
to that template. The native MV oracle executes our exact PostgreSQL formulation.
NULL event times are excluded in q5/q7. Finite bucket membership is half-open;
infinite times retain PostgreSQL's `date_bin` behavior. No watermark or expiry
removes old buckets or prevents late retractions.

The named q4/q9 formulations retain the templates' inclusive auction-start and
auction-expiry eligibility. This supersedes their earlier proposed half-open
adaptation; it does not change fixed/hopping window membership. The separate q6
closed-auction target uses [auction start,auction expiry), eligible non-NULL
winning prices, and an explicit persisted clock with closure at clock >= expiry.
Each boundary is part of the actual query SQL and durable identity. Averages use
exact PostgreSQL numeric division; q4 qualifies the existing exact sufficient
statistics and terminal numeric finalization, not arbitrary numeric SQL.

## Execution design

Lower parsed PostgreSQL AST into typed reusable relational nodes, not query-number
callbacks. Required nodes include scalar project/filter, join, grouped aggregates,
distinct, ordered partition selection, temporal expansion and session partitioning.
The existing relational executor supplies synchronized delta ticks; every new
stateful node needs explicit maintained state, checkpoint codecs and runtime lowering.

Use weighted indexes for distinct/min/max and count/sum sufficient statistics for
averages. Ranking, temporal predecessor selection and sessions may initially
recompute affected partitions from maintained ordered bags. Their cost depends on
the changed partitions, and must be measured with large and skewed partitions.
Whole-database snapshot recomputation is an independent oracle, not the production
incremental implementation. Incremental joins retain all three delta terms.

Terminal deterministic tuple-local expressions can execute in PostgreSQL inside
publication. Expressions influencing qualification, joins, groups or order need
Rust implementations at those operator boundaries. Pin built-in signatures,
function implementations, codecs and relevant environmental semantics in durable
identity. Volatility declarations alone do not establish replay safety for arbitrary
user-defined functions. Clock-dependent semantics need explicit inputs.

## Qualification and storage work

Each query needs compiled execution compared after each committed change with
PostgreSQL and an independent full-state memory oracle, including NULLs, duplicate
projections, ties, simultaneous source changes and cold restart. Temporal histories
also need out-of-order changes, explicit clock advances, exact boundary timestamps
and session merge/split. PostgreSQL-compatible SQL files alone do not establish
compiler or runtime support.

The named query harnesses create an owned native PostgreSQL materialized view
from the exact SQL passed to the compiler. They refresh it at every comparison
boundary and compare full output tuples with their multiplicities against the
Pgderive sink. No unique index removes duplicates. The original MV definition
remains fixed across equivalent SQL spelling changes and cold restart. Oracle
sessions pin UTC and ISO dates; the MV is outside the source publication. Each
fixture records its SQL, catalog definition, output types and exact weighted JSON
in `native-mv-oracle.jsonl`, alongside the independent memory oracle.

The common gate runs these owned fixture families sequentially:

| Queries | Harness in `scripts/` |
| --- | --- |
| q0, q2 | nexmark_projection_harness.py |
| q1 | nexmark_q1_harness.py |
| q3 | nexmark_q3_harness.py |
| q4, q9 | nexmark_auction_harness.py |
| q5, q7 | nexmark_hot_harness.py |
| q6 | nexmark_q6_harness.py |
| q8 | nexmark_q8_harness.py |
| q10, q16 | nexmark_calendar_harness.py |
| q11, q12, q17 | nexmark_temporal_harness.py |
| q13 | nexmark_q13_harness.py |
| q14 | nexmark_q14_harness.py |
| q15 | nexmark_q15_harness.py |
| q18, q19 | nexmark_ordered_harness.py |
| q20 | nexmark_q20_harness.py |
| q21 | nexmark_q21_harness.py |
| q22 | nexmark_q22_harness.py |

Measure cold and warm object GETs/bytes, repeated probes, cache residency, root/block
counts, compaction writes and skewed partition work against identical histories.
Choose storage changes from those measurements and prove invariant output deltas
across physical layouts, compaction and restart. Preserve object PUT followed by
atomic PG membership/result/progress COMMIT and then ACK. Historical time state
cannot be discarded while arbitrary source retractions remain permitted.


## Qualified session primitives

Explicit q11-style PostgreSQL sessions now execute through composed LAG, lazy
CASE, running SUM, temporal MIN/MAX and fixed-time boundary addition. Qualification
uses bidder-like integral keys and native timestamps, with gap >= ten seconds
starting a new session. Late bridge insertions merge components; deleting bridges
splits them. The source WHERE explicitly excludes NULL event times. Counts and
boundaries are revised after each complete committed source delta and restore
through the same durable publication protocol. Local/instant, NULL key, infinity,
exact gap, microsecond, update/delete and cold-restart cases compare with PostgreSQL
and an independent direct-connectivity oracle. This qualifies these primitives
and this explicit session formulation; other named queries have their separate
qualification below.

Integral grouped COUNT DISTINCT is also qualified, including FILTER and nested
aggregate/window consumption. Native/terminal expressions, scoped joins and
recorded auction closure are qualified by their named fixtures below. Broader
SQL shapes still reject; no unsupported query is accepted as an executable
placeholder.

## Executable q15 formulation

[queries/nexmark/q15.sql](../queries/nexmark/q15.sql) is the named PostgreSQL
formulation for all twelve daily bid/bidder/auction measures. Its native input is
`nexmark.bid(date_time timestamptz, price bigint, bidder bigint, auction integral)`
with a stable source primary key. Prices use the original boundaries 10000 and
1000000; NULL prices contribute to total counts but no price band. Distinct
bidder/auction counts ignore NULL and preserve value presence under retractions.

The explicit adaptation represents the day as UTC midnight `timestamptz`, using
`date_bin(INTERVAL '1 day', date_time, TIMESTAMPTZ '2000-01-01 00:00:00+00')`.
It does not use the writer's local calendar or claim a native SQL date output.
In UTC this fixed-day grouping aligns with UTC calendar dates, including dates
before the origin. NULL and infinite timestamps retain their PostgreSQL groups.
The maintained bag is compared with this exact PostgreSQL query, with the declared
output type; it is not presented as an unchanged upstream output ABI.

A sequential owned fixture runs the SQL artifact through snapshot, complete CDC
transactions and cold restart. An independent oracle groups raw source rows by
UTC calendar date and counts price bands and non-NULL value sets. It covers every
threshold, duplicate bidder/auction values, NULLs, BC and upper-range timestamps,
infinities, microseconds on either side of midnight, writer timezone changes,
updates moving days/price bands, last-value retractions, rollback, empty query ticks
and removal to empty. Changed thresholds or DISTINCT semantics cannot adopt
registered state; quoted alias spelling can resume the same compiled semantics.
This establishes q15's stated formulation; other queries have separate fixtures.

## Joined scope bridge

Two-native-table inner equijoin projections can feed grouped and ordered derived
stages. The qualified top-one fixture orders by price and both input primary keys,
then filters row_number <= 1; its winners revise after either input changes. Named q4/q9 eligibility and winner SQL are qualified below. Explicit
persisted-clock closure remains a separate query formulation. The scoped derived
equijoin bridge used by q8 is described below; broader join conditions and mixed
native/derived inputs remain unsupported.

## Executable q4 and q9 formulations

[queries/nexmark/q4.sql](../queries/nexmark/q4.sql) joins native auction and bid
inputs, checks recorded bid time against both inclusive auction boundaries,
computes per-auction MAX(price), then exact PostgreSQL numeric AVG by integral
category. NULL prices are ignored by MAX/AVG; a category containing only NULL
auction maxima remains present with NULL average. It preserves Feldera's q4
`BETWEEN` eligibility rather than changing the expiry endpoint to exclusive.

[queries/nexmark/q9.sql](../queries/nexmark/q9.sql) emits one eligible bid and the
complete auction/bid payload per auction, using PostgreSQL DESC NULLS FIRST price
ordering and ascending bid time. An additional stable bid primary key and auction
primary key explicitly settle otherwise equal ties. This makes the previously
underspecified winner deterministic; it does not invent a hidden ordering. The
named native columns use snake_case; bid has a stable `id` primary key in addition
to Nexmark fields. Category is integral, prices and monetary payloads are bigint,
and both input time columns use the same timestamp or timestamptz type.

Four owned sequential fixtures execute these actual SQL files with both timestamp
and timestamptz sources. PostgreSQL exact bags and independent nested-loop
eligibility/max/winner/exact Decimal average recomputation agree through complete
simultaneous inserts, updates and deletes, exact boundaries and adjacent
microseconds, equal-price/time ties, extreme integral prices, NULL keys/times/
prices/categories/payloads, infinite timestamps, rollback and cold same-slot
restart. Changed eligibility or NULL ordering rejects incompatible state. The
instant fixture includes differing UTC offsets across a DST transition; writer
DateStyle and TimeZone do not replace recorded native time semantics.

These are revisable relational MVs over recorded input. Neither SQL file contains
NOW(), a watermark, processing-time expiry or automatic auction closure; an
auction's winner changes when eligible source data changes. Any clock-gated
closed-auction formulation must add an explicit persisted clock relation and be
qualified as that different PostgreSQL query. These files do not establish all
q0–q22 portfolio support or a throughput claim.

## Executable q22 formulation

[queries/nexmark/q22.sql](../queries/nexmark/q22.sql) adapts zero-based Nexmark
SPLIT_INDEX ordinals 3,4,5 to PostgreSQL array ordinals 4,5,6 after
`string_to_array(url COLLATE pg_catalog."C", '/')`. Absent components are NULL;
empty directory components are preserved. Native bid input supplies auction,
bidder, bigint price, channel text and text/varchar URL plus a stable source PK.
The transform is final and tuple-local, so PostgreSQL executes it during durable
publication. Intermediate split results are still rejected.

The actual SQL file is exercised with owned text/varchar sources and independent
component recomputation through inserts, updates, deletes, NULL/empty URLs,
repeated/trailing separators, Unicode and quoted/backslash contents, output
collisions, a witnessed lost COMMIT response and cold restart. Additional fixtures verify parameterized non-ASCII
quote/backslash delimiters and extraction after a two-input join, including
simultaneous source changes. Function/collation metadata, ordinal, delimiter,
codecs and compiler revision bind durable identity. This qualifies q22's declared
extraction semantics; it does not establish arbitrary PostgreSQL text functions.


Named q3 local item suggestions now use native text/varchar equality under the
frozen deterministic source collation contract. The query preserves PostgreSQL
case, trailing-space and NULL behavior; its person/auction join retains complete
simultaneous-input deltas. Text collation ordering and nondeterministic equality
remain unsupported.


Named q10 and q16 compute date and minute labels with the local typed
formatter before publication. q16 retains the q15 `day_start` ABI, groups native channel strings
under deterministic equality, and formats its retractable MAX event timestamp.
The calendar harness compares native MVs and independent raw-source bags for
timestamp/local and timestamptz/UTC fixtures, with additional C varchar and
deterministic ICU text q16 groups. Format/context and text-group revisions bind
identity; changed formats and thresholds reject state reuse.

## Executable q5/q7 formulations

The actual [q5](../queries/nexmark/q5.sql) and
[q7](../queries/nexmark/q7.sql) files execute through composed scalar, grouped and
unordered whole-partition MAX stages. Final equality predicates preserve all
maximum ties. Four owned fixtures exercise timestamp/local and timestamptz/UTC
sources against exact native MVs and independent raw-source bucket/max bags.
Histories cover inserts, updates, deletes, duplicate visible winners, NULL keys,
NULL times/prices, all-NULL price partitions, extreme integral prices, exact
boundaries and adjacent microseconds, late changes, infinity, DST writer context,
complete simultaneous publication-source changes, empty input ticks, rollback and
cold same-slot restart. Changing q5 membership count or q7 stride rejects state
reuse; equivalent aliases preserve identity. No new operator declarations alone
supply execution: the existing scalar/partition/filter circuit bridge executes
these compositions with complete input ticks and durable publication.


## New users joining auctions (q8)

`queries/nexmark/q8.sql` groups person ID/name and auction seller into distinct
ten-second memberships, then joins person ID to seller and equal bucket starts.
The fixed width makes the end key determined by the start, so omitting it from
the equality preserves membership. Duplicate auctions do not multiply seller
membership; NULL join components do not match. NULL person names remain valid
payloads. Infinite times retain PostgreSQL date_bin behavior. There is no clock,
watermark, expiry or implicit finalization.

Four owned fixtures cover timestamp/timestamptz, default and deterministic ICU
text, C-collated varchar and integral key widths. They compare the exact native
materialized view and an independent raw-source membership/join oracle after
snapshot bootstrap, simultaneous inserts, partial/last duplicate deletions,
source/key/bucket moves, boundary and DST changes, rollback, empty input ticks,
quoted aliases and cold restart. Changed stride or join key rejects state reuse.


## Recorded processing-time side input (q13)

`queries/nexmark/q13.sql` is an ordinary PostgreSQL LEFT JOIN LATERAL with LIMIT 1.
A native modulo map computes auction % 10000 before lookup; eligible side input
has equal key and date_time <= recorded bid processing_time. The latest eligible
time wins, with stable side-input ID descending breaking ties. Event date_time
remains payload. This explicitly differs from the local Feldera template's use
of event date_time as p_time, following the portfolio's separate processing-time
contract. No replay clock, ingestion service or implicit state expiry is added.

Four owned timestamp/timestamptz fixtures qualify smallint-to-integer promotion,
integer and bigint keys, extreme signed values and C-collated varchar payloads.
Exact native MVs and independent signed-modulo/predecessor bags cover projected
duplicates, NULL keys/times/selected values, infinities, ties, late side changes,
simultaneous updates, key/PK/time moves, rollback and empty input ticks. An
event-time-only update leaves selected values unchanged. Changed divisor or bound
rejects durable reuse; aliases and MOD/% spelling permit cold same-slot restart.

## Tuple-local computation and filtering (q14)

`queries/nexmark/q14.sql` uses native PostgreSQL numeric multiplication and range
qualification, searched CASE on the timestamp's hour, and
length(extra)-length(replace(extra,'c','')) for Unicode character counting. The
instant variant explicitly converts to UTC before extracting the hour; the
owned timestamp-without-time-zone fixture uses its local calendar fields. NULL
hours and infinity fall through to otherTime, exactly as PostgreSQL specifies.
The camel-case bidTimeType output is quoted explicitly.

The local timestamp fixture compares its query with an original-SQL native
materialized view, send representations, output metadata and an independent
Decimal/Unicode/hour bag through updates, deletions, predicate crossings and cold
restart. The [calendar arithmetic](temporal-arithmetic.md) slice executes these
expressions in the engine. The original instant query runs locally with
literal UTC conversion. The live fixture qualifies both variants through
updates, retractions and cold restart, including signed input offsets on the
instant path.

## Explicit text context and hidden operands (q21)

`queries/nexmark/q21.sql` inlines the Feldera template's named-channel mapping and
uses PostgreSQL regexp_match's second capture for other channels. It deliberately
declares pg_catalog."C" for lower-case matching and regex input. This gives ASCII
case conversion with exact remaining bytes; it does not silently adopt the
source's default or ICU collation. Unicode captures remain PostgreSQL text.
The engine recognizes the exact capture expression and scans ampersand-delimited fields.
The closed regex is `(&|^)channel_id=([^&]*)`: the first matching component wins,
including an empty capture. NULL or no match is excluded unless a named brand
qualifies. URL is absent from the visible output.

Three owned source-collation fixtures compare the exact SQL with native
materialized views and an independent ASCII mapping/delimiter scanner. Distinct
hidden URLs collapse to the same visible tuple, retaining bag multiplicity;
partial deletions and URL changes retract the correct counts. The histories
cover NULLs, brand precedence, whitespace, prefixes, duplicate and empty
captures, Unicode, newlines, simultaneous changes and cold restart. The
compiler rejects other patterns, flags, capture indices and matching collations.

## Recorded closure and latest-ten selling prices (q6)

`queries/nexmark/q6.sql` uses `global_clock(id,recorded_time)` as ordinary source
data, selecting id=0. A bid qualifies inclusively between auction opening and
expiry; an auction qualifies when expiry <= recorded_time. Clock qualification
precedes GROUP BY auction identity, seller and expiry with MAX(price). Auctions
without eligible bids are absent; eligible all-NULL prices retain a NULL maximum.
ROW_NUMBER partitions by seller and orders by expiry DESC, auction identity DESC.
The first ten auctions, including NULL-priced auctions, supply AVG(final_price);
AVG ignores NULL prices and returns NULL when all selected prices are NULL.

This is the declared PostgreSQL adaptation in the target table above. The local
Feldera templates omit q6; closure uses no implicit processing clock or watermark.
Clock reversals, deletes and late source mutations revise the result. Source LSN,
logical time and recorded_time remain separate.

Two owned timestamp/timestamptz fixtures compare the exact native PostgreSQL MV
and independent source eligibility/max/latest-ten/exact-average oracle. Fourteen
same-seller auctions exercise the cutoff and expiry ties. NULLs, integer extrema,
late bids, simultaneous three-input changes, PK moves, clock reversals and
delete/reinsert, ignored clock identities, rollback, empty logical-input ticks
and cold restart are covered. Changed clock selection or ordering rejects reuse.
