# Pgderive Codebase Cruft Audit

Comprehensive read-only verification of all 80 candidate findings reported across the 7 parallel audit scopes (`COMP-`, `STOR-`, `EXEC-`, `WORK-`, `PLAT-`, `CTRL-`, `SCRP-`).

## Executive Summary

- **Total candidates audited:** 80
- **Confirmed / Refined findings:** 80 (67 `CONFIRMED`, 13 `REFINED`)
- **Rejected false positives:** 0

### Summary Counts

| Dimension | Breakdown |
| :--- | :--- |
| **Status** | `CONFIRMED`: 67 · `REFINED`: 13 · `FALSE POSITIVE`: 0 |
| **Confidence** | `High`: 74 · `Medium`: 6 |
| **Impact** | `High`: 5 · `Medium`: 16 · `Low`: 59 |
| **Category** | `Bloat & Cruft`: 48 · `Overly Defensive`: 18 · `Superseded Fallback`: 14 |
| **Risk** | `Safe to Delete`: 55 · `Needs Verification`: 23 · `Architectural`: 2 |

### Top Priority Cleanup Highlights

1. **Remove detached compaction (`EXEC-01`) and unretained `Partition` dual path (`EXEC-02`):** Deleting `engine/src/engine/dataflow/compaction.rs` (`CompactionJob` / `CompactionResult` + `compaction_tests.rs`) and pruning `Partition::new` / `supports_retained_output` / `evaluate_retained` / `retained = None` fallbacks eliminates hundreds of lines of unused execution surface while preserving production in-process compaction and zero-preserving retained evaluation.
2. **Tighten crate exports (`PLAT-03`):** `engine/src/lib.rs` exports `pub mod catalog` (zero external callers) and `pub mod source` (only `source::Identity` is used by `engine/src/bin/postgres_tls_control_probe.rs`), bypassing `#[deny(dead_code)]` across two major internal subsystems. Narrowing them to `pub(crate)` (plus `pub use source::Identity;`) lets the compiler expose dead internal items automatically.
3. **Eliminate hot-path redundant SHA-256, double lock/DB/S3 work (`STOR-02`, `STOR-03`, `STOR-04`, `STOR-09`, `PLAT-10`, `PLAT-11`, `COMP-01`):**
   - `ObjectBatch::encoded` (`STOR-02`) hashes every compressed block twice (up to 8 MiB per block).
   - `Writer::flush_block` (`STOR-04`) rescans every block already validated in `Writer::push`.
   - `ObjectBatch::node` (`STOR-03`) calls `authenticated.checked(...)` on the node it just constructed with `Authenticated::new`, and `open_with_cache` validates inline roots three times.
   - `Admission::retain` (`STOR-09`) acquires `Pool::stats()` (cloning all tenant IDs into a `BTreeMap`) just to read one tenant's byte count before locking `self.pool.state` a second time.
   - `install_chunks` (`PLAT-10`) runs `SELECT sealed ... FOR UPDATE` once per namespace and again per chunk, and `ownership::claim` (`PLAT-11`) reads the same marker up to three times.
   - `ordering::apply` (`COMP-01`) runs full `properties::occurrence(ir, contract)` a second time just to check `.maximum_rows() == Some(0)`.
4. **Propagate capacity/cache invariants in `trace::cache` (`STOR-11`):** `State::lookup`, `State::append`, and `Ticket::remember` swallow poisoned mutexes and `Points::get` / `Points::insert` errors (`capacity::Invariant`, type/key mismatches) as silent scope resets.
5. **Remove startup SQL DDL migration shims (`PLAT-01`, `CTRL-02`, `CTRL-03`):** Consolidate `ALTER TABLE` and constraint-swap shims directly into `CREATE TABLE IF NOT EXISTS` for `pgderive_progress`, `connections`, and `maintained_queries` per `AGENTS.md` hard-cutover rules.

---

## High Confidence

### High Impact

- **`EXEC-01`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/engine/dataflow/compaction.rs:1-176`, `engine/src/engine/dataflow/mod.rs:7`, `engine/src/engine/dataflow/compaction_tests.rs:1-173`
  - **Why unnecessary:** The detached-compaction API (`CompactionJob`, `CompactionResult`, `CompactionJob::input`, `CompactionJob::execute`, `Arrangement::compaction_job`, `Arrangement::make_job`, `Arrangement::adopt_compaction`, `Arrangement::validate_dependency_scope`, and `pub use compaction::{CompactionJob, CompactionResult}`) is completely unused outside `compaction_tests.rs`. Production compaction runs in-process via `Arrangement::compact` (`engine/src/engine/plan/relational/persistence.rs:168`).
  - **Verification evidence:** Searched `engine/` and `services/` for `CompactionJob`, `CompactionResult`, `compaction_job`, and `adopt_compaction`; only `compaction.rs`, `dataflow/mod.rs:7`, `compaction_tests.rs`, and `engine/docs/storage-configuration.md:107-110` reference them.
  - **Recommended cleanup:** Delete `compaction.rs`, `compaction_tests.rs`, and the `mod compaction;` / `pub use` items in `engine/src/engine/dataflow/mod.rs`.

- **`EXEC-02`** · **Status:** `CONFIRMED` · **Category:** `Superseded Fallback` · **Risk:** `Needs Verification`
  - **Location:** `engine/src/engine/dataflow/partition.rs:43-56,79-120,130-133,153-162,171-174`, `engine/src/engine/plan/relational/circuit.rs:86-95`, `engine/src/engine/plan/relational/streamed.rs:77-84`
  - **Why unnecessary:** All production `Partition` operators (`engine/src/worker/program/relational.rs:174`, `left_join.rs:47`, `membership.rs:16,37`, `ordered.rs`) use `Partition::new_zero_preserving`, and `relational.rs:377-380` always retains arrangements for every `Kind::Aggregate` node and its input. Thus `Partition::new` (`zero_preserving: false`), `supports_retained_output`, `evaluate`, `evaluate_retained`, `evaluate_with_output`, and the `retained = None` recomputation fallback in `Partition::accumulate`, `circuit.rs:86-95`, and `streamed.rs:78-82` are unused in production.
  - **Verification evidence:** Searched `engine/` for `Partition::new(`, `supports_retained_output`, and `evaluate_retained`; only `dataflow/tests/partition.rs`, `dataflow/tests/locality.rs`, and `plan/relational/tests/work_budget.rs:81` call the unretained constructors/evaluators.
  - **Recommended cleanup:** Require zero-preserving retained output across `Partition`, remove `Partition::new`, `evaluate*` test wrappers, and the `retained = None` fallback branches, and update the unit tests in `partition.rs`, `locality.rs`, and `work_budget.rs` to use `new_zero_preserving` / `accumulate`.

- **`PLAT-03`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Needs Verification`
  - **Location:** `engine/src/lib.rs:4,17`
  - **Why unnecessary:** `pub mod catalog;` and `pub mod source;` expose internal structs and helpers outside the `pgderive` crate, exempting all `pub` items inside those modules from Rust's `#[deny(dead_code)]` lint. Across external crates (`services/api/`, `engine/worker/`, `engine/src/bin/`), `pgderive::catalog` has zero callers and `pgderive::source` is imported solely for `pgderive::source::Identity` in `engine/src/bin/postgres_tls_control_probe.rs:3`.
  - **Verification evidence:** Checked `engine/src/lib.rs`, `services/api/src/`, `engine/worker/src/main.rs`, `engine/src/bin/replication_harness.rs`, `engine/src/bin/postgres_tls_control_probe.rs`, and searched `engine/tests/` (only `fixtures/` exists, no Rust integration tests).
  - **Recommended cleanup:** Change `pub mod catalog;` and `pub mod source;` to `pub(crate) mod`, re-export `pub use source::Identity;` for `postgres_tls_control_probe`, and remove any newly surfaced `dead_code` items.

- **`STOR-02`** · **Status:** `CONFIRMED` · **Category:** `Overly Defensive` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/engine/reader/object.rs:650-681`
  - **Why unnecessary:** `ObjectBatch::encoded` unconditionally runs `ensure!(hash_matches(&bytes, &block.hash), ...)` on line 679 even though both execution paths already verified `hash_matches`: `EncodedCache::get` (`engine/src/engine/reader/hybrid.rs:96`) on cache hit, and `object.rs:667` on store/range read. This computes a redundant second SHA-256 over up to 8 MiB per cold or Foyer block read.
  - **Verification evidence:** Inspected `object.rs:650-681` and `hybrid.rs:93-101`; every branch reaching line 679 already validated `hash_matches(&bytes, &block.hash)` on the exact `bytes` buffer.
  - **Recommended cleanup:** Remove the duplicate `hash_matches` check at `object.rs:679` while keeping the length check at line 678.

- **`STOR-11`** · **Status:** `CONFIRMED` · **Category:** `Overly Defensive` · **Risk:** `Architectural`
  - **Location:** `engine/src/engine/trace/cache.rs:47-57,69-72,113-121`
  - **Why unnecessary:** `State::lookup`, `State::append`, and `Ticket::remember` swallow lock poisoning (`let Ok(...) = self.head.lock() else { ... }`) and errors from `Points::get`, `Points::insert`, and `State::update` (`.unwrap_or_else(|_| ...)`, `.is_err()`, `let Ok(...) = ... else`). Because `Points::get`/`insert` (`engine/src/engine/reader/cache/points.rs:92-160`) return errors for `capacity::Invariant("capacity lock poisoned")`, type/key mismatches, and noncanonical batches, swallowing them turns accounting or cache corruption into silent scope resets.
  - **Verification evidence:** Read `trace/cache.rs:42-124` and `reader/cache/points.rs:92-160`; confirmed `Points::get` raises `point cache type mismatch` / `point cache key mismatch` and `Points::insert` raises `capacity::Invariant` via `pool.retain(...)` and `format::validate(&rows)`.
  - **Recommended cleanup:** Propagate `Result` from `trace::cache` lookup/append/remember paths so `capacity::Invariant` and corruption errors fail closed instead of resetting the scope.

### Medium Impact

- **`COMP-01`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/compiler/bind/ordering.rs:45,87-93`
  - **Why unnecessary:** Line 45 already computes `let facts = properties::occurrence(ir, contract)?;`. Between lines 45 and 93, `distinct_on` only appends `Rebind`/`PartitionBy`/`TopKInput`/`TopK`/`Rebind`/`Output` (none of which change `maximum_rows()` in `properties/unary.rs:62-69,94,98,219-241,317-331`) and line 90 truncates `ir.output.columns` (ignored by `occurrence`, which reads `Output`'s predecessor). Line 93 re-runs `properties::occurrence(ir, contract)?` solely to check `.maximum_rows() == Some(0)`.
  - **Verification evidence:** Inspected `ordering.rs:39-108`, `properties/mod.rs:166-181`, and `properties/unary.rs:60-99,219-241,317-331`.
  - **Recommended cleanup:** Replace line 93 with `let empty = facts.maximum_rows() == Some(0);`.

- **`CTRL-03`** · **Status:** `CONFIRMED` · **Category:** `Superseded Fallback` · **Risk:** `Safe to Delete`
  - **Location:** `services/api/src/queries.rs:19,24-34` and `services/api/src/jobs.rs:39-49`
  - **Why unnecessary:** `queries::SCHEMA` creates `maintained_queries` with the obsolete 3-state `CHECK` constraint on line 19, then runs eight `ALTER TABLE ... ADD COLUMN IF NOT EXISTS` statements and drops/recreates `maintained_queries_state_check` (lines 24-34). `jobs.rs:39-49` mirrors those 8 migrated column names via `SELECT count(*)=8 FROM information_schema.columns ...` to poll schema readiness. `compose.yaml` runs `control-db` on `tmpfs` and `AGENTS.md` forbids migration adapters.
  - **Verification evidence:** Read `queries.rs:11-35`, `jobs.rs:39-49`, `services/api/src/main.rs:113`, and `compose.yaml:71-85`.
  - **Recommended cleanup:** Inline all columns and the 8-state `CHECK` constraint directly into `CREATE TABLE IF NOT EXISTS maintained_queries`, delete lines 24-34, and simplify `jobs.rs:40-43` to `SELECT to_regclass('maintained_queries') IS NOT NULL`.

- **`EXEC-05`** · **Status:** `REFINED` · **Category:** `Bloat & Cruft` · **Risk:** `Needs Verification`
  - **Location:** `engine/src/engine/dataflow/expand.rs:36-38,45-56` and `engine/src/engine/execution/output.rs:130-171` (inside `finish_batch`/`collect` at `117-175`)
  - **Why unnecessary:** `Expand::evaluate_ordered` only runs when `Expand::evaluate` / `Project::evaluate_with_limits` is invoked on `Expand::filter` / `Project::filter` (`ordered: true`). Production only constructs `Project::filter` at `worker/program/relational.rs:210` and drives it exclusively via `evaluate_sealed` -> `seal_ordered` -> `Ordered::seal`, while `Ordered::seal` (`output.rs:177-178`) only calls `finish_batch` when `self.disk.is_none()`. Thus `Expand::evaluate_ordered` and the spilled-scratch readback/re-sizing branch (`output.rs:130-171`) only serve tests. *(Refined: `output.rs:117-129,172-175` are still live via `Ordered::seal` when `self.disk.is_none()`; only `output.rs:130-171` is test-only.)*
  - **Verification evidence:** Verified all callers of `Project::filter`, `Expand::evaluate`, `evaluate_with_limits`, and `Ordered::finish_batch` across `engine/src/`; only `dataflow/tests/filter.rs:50` and `execution/tests/output.rs:74,109,133` hit the spilled `finish_batch` path.
  - **Recommended cleanup:** Reject `self.ordered` in `Expand::evaluate` (or move/gate `evaluate_ordered` and `output.rs:130-171` if test coverage is retained separately, updating `filter.rs` / `output.rs` tests to test `seal` directly).

- **`EXEC-08`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Needs Verification`
  - **Location:** `engine/src/engine/plan/relational/mod.rs:208-211,283-374` and `engine/src/engine/plan/relational/persistence.rs:114-116`
  - **Why unnecessary:** `Relational::prepare` (`Staging::Objects(None)`) and `Relational::prepare_compaction` (`namespace: None`) upload unprotected objects without a `Protection` lease and have zero production callers (`worker/` uses `prepare_memtable_profiled` / `prepare_bootstrap` / `prepare_compaction_protected`; `harness/` uses `prepare_protected` / `prepare_compaction_protected`). Furthermore, `prepare`, `prepare_protected`, and `prepare_memtable_profiled` (`mod.rs:283-374`) repeat the same `TimedBatch` conversion, `check_inputs`, and `preserve_failed_input` boilerplate.
  - **Verification evidence:** Searched `engine/src/` for `.prepare(`, `prepare_protected(`, `prepare_compaction(`, and `prepare_compaction_protected(`; `prepare` and `prepare_compaction` appear only in tests (`plan/relational/tests.rs`, `flush_tests.rs`, `packing_tests.rs`, `circuit/bootstrap.rs`, `worker/tests.rs`, `worker/tests/numeric_arithmetic.rs`).
  - **Recommended cleanup:** Factor the shared `prepare_using` + `check_inputs` + `preserve_failed_input` helper in `mod.rs`, and remove or `#[cfg(test)]`-gate unprotected `prepare` / `prepare_compaction` once test callers migrate to protected or test-scoped wrappers.

- **`PLAT-01`** · **Status:** `CONFIRMED` · **Category:** `Superseded Fallback` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/catalog/mod.rs:89-118` and `engine/src/catalog/read.rs:56`
  - **Why unnecessary:** `Catalog::install` defines `source_commit_at`, `publication_sample_at`, and `output_key` in `CREATE TABLE IF NOT EXISTS {0}.pgderive_progress` (omitting `idle_end`), then executes a `DO $catalog$` block checking `pg_attribute` and running `ALTER TABLE ... ADD COLUMN` for all four columns—even though line 140 rejects incompatible prior schemas and `AGENTS.md` forbids migration adapters. `read.rs:56` likewise selects `to_jsonb(p)->>'idle_end'` instead of `idle_end::text` (already used by `catalog/validation.rs:84`).
  - **Verification evidence:** Read `catalog/mod.rs:70-142`, `catalog/read.rs:56`, `catalog/validation.rs:84`, and searched `engine/` for `CREATE TABLE.*pgderive_progress` and `idle_end`.
  - **Recommended cleanup:** Move `idle_end pg_lsn` into `CREATE TABLE IF NOT EXISTS {0}.pgderive_progress`, delete lines 97-118 (`DO $catalog$ ... END $catalog$;`), and select `idle_end::text` in `read.rs:56`.

- **`PLAT-10`** · **Status:** `CONFIRMED` · **Category:** `Overly Defensive` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/storage/tenant/upload.rs:138-176`
  - **Why unnecessary:** `install_chunks` calls `lock_namespaces` (`upload.rs:127`), which executes `SELECT sealed FROM {schema}.namespaces ... FOR UPDATE` for every distinct `(tenant, catalog, space)` (`upload.rs:157`) and discards the result, and then `install_chunk` runs the identical `SELECT sealed ... FOR UPDATE` query again for every chunk in the loop (`upload.rs:170`).
  - **Verification evidence:** Inspected `upload.rs:121-176`; `namespaces` rows remain locked `FOR UPDATE` for the duration of `tx`, and nothing else in `install_chunks` modifies `namespaces`.
  - **Recommended cleanup:** Return a `BTreeMap<(String, String, String), bool>` (or `BTreeSet` of sealed namespaces) from `lock_namespaces` and check it directly in `install_chunk`, removing the per-chunk `SELECT ... FOR UPDATE`.

- **`PLAT-11`** · **Status:** `CONFIRMED` · **Category:** `Overly Defensive` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/storage/tenant/ownership.rs:64-75,91-95`
  - **Why unnecessary:** In `ownership::claim`, when `expected` is `Owner::Catalog`, line 65 calls `read(base.as_ref(), &marker).await?`, discards the read `Option<Owner>`, and line 75 immediately calls `claim_marker(base.clone(), marker, expected).await?`, which unconditionally performs `read(store.as_ref(), &path).await?` again at line 92 (plus line 71 can issue an extra `read` if objects are present).
  - **Verification evidence:** Read `ownership.rs:50-110`; `claim_marker` already uses `PutMode::Create` with `AlreadyExists` / `Precondition` race handling (lines 96-107).
  - **Recommended cleanup:** Reuse the `Option<Owner>` result from line 65 (and avoid re-reading in line 71 and `claim_marker`) by validating an existing owner directly or proceeding straight to `PutMode::Create` when `None`.

- **`SCRP-14`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Architectural`
  - **Location:** `engine/scripts/query_rebuild_harness.py:20-45`, `engine/scripts/query_recovery_harness.py:75-93`, `engine/scripts/query_lifecycle_harness.py:82-95`, and compiler harnesses (e.g., `sql_compiler_harness.py:40-71`, `join_predicate_harness.py:151`, `subquery_harness.py:264`, `numeric_arithmetic_harness.py:85`, `outer_join_harness.py:281`, `set_operation_harness.py:141`, `temporal_arithmetic_harness.py:249`, `application_portfolio_harness.py:85`)
  - **Why unnecessary:** `query_rebuild_harness.py` and `query_recovery_harness.py` copy-paste the `pgderive_native_oracle` `EXCEPT ALL` query and raw `auction`/`bid` nested-loop Python oracle from `sql_compiler_harness.py:29-71`, while `query_lifecycle_harness.py:82-95` and 20+ compiler harnesses copy-paste the `pg_attribute` (`attname,atttypid,atttypmod,attcollation`) parity query instead of sharing helpers in `native_mv_oracle.py`.
  - **Verification evidence:** Read `query_rebuild_harness.py:20-45`, `query_recovery_harness.py:75-93`, `query_lifecycle_harness.py:82-95`, `sql_compiler_harness.py:29-71`, and `engine/scripts/test_semantics.py:34-36`. Note that `test_semantics.py` enforces SHA-256 hashes in `engine/tests/fixtures/semantics-manifest.json` (`source_sha256` pins compiler harnesses like `join_predicate_harness.py`, `subquery_harness.py`, `outer_join_harness.py`, `set_operation_harness.py`, `numeric_arithmetic_harness.py`, `temporal_arithmetic_harness.py`, `application_portfolio_harness.py`).
  - **Recommended cleanup:** Extract shared native-oracle / `pg_attribute` parity helpers in `native_mv_oracle.py` for non-pinned harnesses first, and regenerate `tests/fixtures/semantics-manifest.json` via `export_semantics.py` if refactoring manifest-pinned compiler harnesses.

- **`STOR-01`** · **Status:** `CONFIRMED` · **Category:** `Superseded Fallback` · **Risk:** `Needs Verification`
  - **Location:** `engine/src/engine/reader/object.rs:139-177`, `engine/src/engine/reader/streaming.rs:85-108`, `engine/src/engine/reader/upload.rs:8-33`
  - **Why unnecessary:** `ObjectBatch::write_namespaced`, `ObjectBatch::write`, `ObjectBatch::write_resident`, `ObjectBatch::write_stream_namespaced`, and `ObjectBatch::write_stream` are superseded upload wrappers with zero production callers (`Arrangement` uses `write_stream_resident` exclusively). `write_stream_namespaced` (`streaming.rs:91`) also redundantly validates `valid_namespace` before `Writer::new` (`streaming.rs:150`).
  - **Verification evidence:** Searched `engine/` and `services/` for all five method names; every caller is a unit test (`reader/tests/`, `trace/tests/`, `dataflow/tests/`, `compaction_tests.rs`, `catalog/storage/collect/cache/tests.rs`, `plan/relational/circuit/tests.rs`, `upload.rs` tests).
  - **Recommended cleanup:** Remove the five superseded entry points (or move/gate them behind `#[cfg(test)]` helpers if retaining existing unit tests without rewriting them onto `write_stream_resident`).

- **`STOR-03`** · **Status:** `CONFIRMED` · **Category:** `Overly Defensive` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/engine/reader/object.rs:262-296,404-405`
  - **Why unnecessary:** In `ObjectBatch::node` (`object.rs:404-405`), `Authenticated::new(node, address, pack.bytes)?` already validates `node.validate(address, pack.bytes)?` and copies `address` into `summary`; immediately calling `authenticated.checked(address, pack.bytes)?` re-validates `address` and compares all 9 fields of `address` against itself. In `open_with_cache` (`object.rs:262-296`), inline roots are validated three times (`index.validate()`, `Authenticated::new`, and `batch.node(address)`).
  - **Verification evidence:** Read `object.rs:255-301,370-408` and `engine/src/engine/reader/index/authenticated.rs:16-61`.
  - **Recommended cleanup:** Return a clone of the `Arc<Node<T>>` directly (e.g. `Arc::clone(&node)` or `authenticated.node_arc()`) in `ObjectBatch::node` instead of calling `authenticated.checked`, and avoid re-calling `batch.node(address)` on the inline root already constructed at lines 271-282.

- **`STOR-04`** · **Status:** `CONFIRMED` · **Category:** `Overly Defensive` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/engine/reader/streaming.rs:234`
  - **Why unnecessary:** `Writer::flush_block` calls `validate(&self.rows)?` (rescanning every row for nonzero weight and strict ascending order), even though `Writer` and `self.rows` are private to `streaming.rs` and `Writer::push` (`streaming.rs:194-224`) enforces `row.1 != 0 && self.previous().is_none_or(|previous| previous < &row.0)` on every inserted row while preserving `self.previous` across block flushes (`streaming.rs:307`).
  - **Verification evidence:** Read `streaming.rs:141-310`; no other code mutates `self.rows`.
  - **Recommended cleanup:** Remove `validate(&self.rows)?;` from `Writer::flush_block` (keeping `debug_assert!` if desired).

- **`STOR-09`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Needs Verification`
  - **Location:** `engine/src/engine/capacity.rs:61-72,124-137,241-244`
  - **Why unnecessary:** `Pool::stats` and `pub struct Stats` (deriving `Serialize` despite never being serialized) have zero non-test callers except `Admission::retain` (`capacity.rs:241`), which calls `self.pool.stats()?`—locking `self.pool.state`, sweeping, and allocating a `BTreeMap<String, usize>` cloning all tenant IDs—solely to check one tenant's byte count before locking `self.pool.state` a second time on line 246 (`diagnostics.rs:60` uses `Pool::observation`).
  - **Verification evidence:** Searched `engine/` for `Pool::stats` and `.stats(`; outside `Admission::retain`, only tests (`capacity/tests.rs` and `reader/cache/tests/pooling.rs`) call `pool.stats()`.
  - **Recommended cleanup:** Compute `tenant_pressure` directly inside the existing `self.pool.state.lock()` scope in `Admission::retain` (with `state.sweep()?`), and either remove or `#[cfg(test)]`-gate `Pool::stats` and `Stats` (removing unused `Serialize`).

- **`STOR-12`** · **Status:** `REFINED` · **Category:** `Bloat & Cruft` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/engine/trace/overlap.rs:43-75`, `engine/src/engine/trace/window.rs:23-39,98-115`, `engine/src/engine/trace/budget.rs:46-60,122-142`, `engine/src/engine/trace/tiers.rs:68-83`
  - **Why unnecessary:** All four files duplicate the exact cohort-offset validation/slicing loop (`tiers.rs:68-83`, `overlap.rs:67-75`, `window.rs:24-39`, `budget.rs:123-142`), and `overlap.rs:43-62`, `window.rs:98-115`, and `budget.rs:46-60` repeat the `> total / 2` dominance-exclusion loop. *(Refined: the cohort-slicing loops are structurally identical, whereas the three dominance-exclusion loops differ slightly—`overlap` checks `selected.len() >= 4` and removes the largest cohort, `window` skips `root.memory` and drops the largest object root, and `budget` checks `Cost { rows, bytes }` with `.find`—so consolidating the dominance loops requires a parameterized helper.)*
  - **Verification evidence:** Read all four cited regions in `overlap.rs`, `window.rs`, `budget.rs`, and `tiers.rs`.
  - **Recommended cleanup:** Extract a shared cohort-slicing helper in `trace` and parameterize a shared dominance-balancing helper over item cost/removability predicates.

- **`WORK-03`** · **Status:** `CONFIRMED` · **Category:** `Superseded Fallback` · **Risk:** `Needs Verification`
  - **Location:** `engine/src/worker/drive/startup.rs:18-28`, `engine/src/worker/drive.rs:626-656`, `engine/src/worker/replay.rs:113-117`
  - **Why unnecessary:** Both worker runtime entry points (`admin::start` at `admin.rs:16` and `multiple::run_many_until` at `multiple.rs:41`) unconditionally install `Resources` via `resources::install`, so `config.capacity` is always `Some` on `drive`/`replay` paths, and `drive/admission.rs:52` already requires it via `.context("pooled capacity missing")?`. The `None` branches in `startup::open`, `Pressure` / `pooled_pressure`, and `replay::prepare` preserve an unreachable unpooled execution path.
  - **Verification evidence:** Verified all callers of `drive::run_initial`, `drive::run_controlled`, `startup::open`, `Pressure`, and `replay::prepare`; neither test site using `capacity: None` (`worker/tests.rs:59`, `open.rs:293`) invokes `drive`, `startup::open`, or `replay`.
  - **Recommended cleanup:** Require `&Resources` (or `.context("pooled capacity missing")?`) in `startup::open`, `Pressure::new`, and `replay::prepare`, deleting `pooled_pressure`'s `std::future::pending()` branch and the `Option` fallback arms.

- **`WORK-04`** · **Status:** `REFINED` · **Category:** `Overly Defensive` · **Risk:** `Needs Verification`
  - **Location:** `engine/src/worker/admin.rs:28,35,41-61,70`, `engine/src/worker/health/attempts.rs:27`, `engine/src/worker/open.rs:46`
  - **Why unnecessary:** In `admin::start_owned`, lines 28, 35, and 41 run `session.own`, `lifecycle::recreate`, and `lifecycle::resolve` (which repeats `tenant::verify` and `require_public`), immediately `drop(resolved)` (line 61), and pass `Some(session)` to `drive::run_initial` (line 70). `Ticket::start` (`attempts.rs:27`) repeats `session.own` even when `initial` is `Some(session)`, and `Open::connect_with_session` (`open.rs:46-47`) runs `session.own` and `lifecycle::resolve` a third time on that same `Session`. *(Refined: `Ticket::start` still needs `session.own` when `initial` is `None`, i.e., `multiple::run_many_until` and retry attempts; only the `initial.is_some()` path in `Ticket::start` and `Open::connect_with_session` at `open.rs:46` are redundant on an already-owned `Session`.)*
  - **Verification evidence:** Read `admin.rs:23-71`, `attempts.rs:18-39`, `open.rs:41-58`, `lifecycle.rs:171-228`, and `worker/sql.rs:22-40`.
  - **Recommended cleanup:** Have `Ticket::start` call `session.own` only when opening a fresh `Session` (`initial.is_none()`), drop redundant `session.own` in `Open::connect_with_session`, and avoid repeating `tenant::verify` / `require_public` across `recreate` and `resolve` in `admin::start_owned`.

- **`WORK-09`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/worker/lifecycle.rs:107-112`, `engine/src/worker/admin.rs:42-56,197-201`, `engine/src/worker/lifecycle/rebuild.rs:152-165`, `engine/src/worker/retire.rs:48-53`, `engine/src/worker/tenant.rs:18-20`, `engine/src/worker/health.rs:216-220`, `engine/src/worker/health/attempts.rs:89-91`, `engine/src/worker/health/heartbeat.rs:142-144`
  - **Why unnecessary:** `lifecycle::exists` (`SELECT pg_catalog.to_regclass($1) IS NOT NULL`) is private to `lifecycle.rs` while seven other locations across `worker/` inline the identical query, and `admin.rs:42-56` duplicates `lifecycle::rebuild::registered` (`rebuild.rs:152-165`).
  - **Verification evidence:** Read `lifecycle.rs:107-112`, `rebuild.rs:152-165`, `admin.rs:42-56,197-201`, `retire.rs:48-53`, `tenant.rs:18-20`, `health.rs:216-220`, `attempts.rs:89-91`, and searched `to_regclass` across `engine/src/worker/`.
  - **Recommended cleanup:** Promote `lifecycle::exists` (or a shared `worker::sql::table_exists`) to `pub(in crate::worker)` and `registered` to `pub(super)`, replacing all inline copies.

### Low Impact

- **`COMP-02`** · **Status:** `CONFIRMED` · **Category:** `Overly Defensive` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/compiler/typed/types.rs:127-134`
  - **Why unnecessary:** In `cast`, line 109 already returns early when `input.oid == oid && unchanged_modifier(&input, typmod)`, line 112 already handles `oid == 25 && matches!(input.oid, 0 | 705)`, and line 124 already handles `matches!(oid, 16 | 2950) && matches!(input.oid, 0 | 705)`. Thus `0 | 705 | 25` in line 130 (`25 => ...`) and `16 | 2950 => input.oid == oid` on line 129 (`bool`/`uuid` have no typmod, so `bound_modifier()` is always `-1`) are unreachable.
  - **Verification evidence:** Read `typed/types.rs:73-140,177-206` and `typed/predicate.rs:97-134`.
  - **Recommended cleanup:** Remove `0 | 25 | 705` from the `25 =>` match arm and replace `16 | 2950 => input.oid == oid` with `16 | 2950 => false` (handled by `_ =>` or `ensure!`).

- **`COMP-03`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/compiler/bind/native_join/using.rs:190-210`
  - **Why unnecessary:** `using::common` reimplements the same numeric ladder (`[1700, 20, 23, 21]`), `(25 | 1043, 25 | 1043) => left`, and `(1114 | 1184, 1114 | 1184) => 1184` promotion table already implemented by `bind/setop.rs:61-73` (`common_type`, via `typed/control.rs:27-31`).
  - **Verification evidence:** Read `using.rs:190-210`, `setop.rs:61-73`, and `control.rs:26-32`.
  - **Recommended cleanup:** Keep the explicit `DATE`/timestamp `ensure!` and final allowed-OID `ensure!` in `using::common` while delegating promotion to `super::super::setop::common_type(left, right)`.

- **`COMP-04`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/compiler/bind/partition/having.rs:597-605` and `engine/src/compiler/bind/setop.rs:46-54`
  - **Why unnecessary:** `having::bare_unknown` and `setop::unknown_literal` are duplicate AST predicates that unwrap `CollateClause` wrappers and check `AConst` for `isnull || Val::Sval(_)`.
  - **Verification evidence:** Read `having.rs:597-605` and `setop.rs:46-54` (`Ast` in `setop.rs` is `pg_query::Node`).
  - **Recommended cleanup:** Consolidate into one `pub(in crate::compiler::bind)` helper in `bind`.

- **`COMP-05`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/compiler/properties/model.rs:87-89`
  - **Why unnecessary:** `Properties::proves_key(&self, names: &[String]) -> bool` is a one-line pass-through wrapper around `Properties::covers` (`model.rs:76-83`) with identical signature and semantics.
  - **Verification evidence:** Read `model.rs:76-89` and searched `engine/src/compiler/` for `proves_key` and `covers(`.
  - **Recommended cleanup:** Widen `covers` to `pub(in crate::compiler)` and update the 5 call sites in `compiler/` (plus `properties/tests.rs`) to call `covers` directly, or rename `covers` to `proves_key`.

- **`COMP-06`** · **Status:** `CONFIRMED` · **Category:** `Overly Defensive` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/compiler/parser/subquery.rs:365-368`, `engine/src/compiler/parser/subquery/nested_exists.rs:31,45`, `engine/src/compiler/parser/membership.rs:53-71`
  - **Why unnecessary:** `membership::existence_value(query)` clones `query` and runs `clear_exists_clauses(&mut shape)?` while discarding `(skip, keys)` (`let _ =`). `Rewrite::existence` (`subquery.rs:365-368`) calls `existence_value(query)?`, clones `query` again, and calls `clear_exists_clauses(&mut query)?` a second time; `nested_exists::flatten` (`nested_exists.rs:31,45`) runs `existence_value` + `clear_exists_clauses` before `self.existence(&flattened)` runs both again.
  - **Verification evidence:** Read `subquery.rs:274-390`, `membership.rs:34-71,99-143`, and `nested_exists.rs:23-55`.
  - **Recommended cleanup:** Have a single helper validate and clear `EXISTS` clauses on `&mut pg::SelectStmt`, returning `(Node, usize, Vec<Node>)` without redundant cloning/clearing.

- **`COMP-07`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/compiler/parser/partition.rs:354-359,471-476`
  - **Why unnecessary:** `aggregate_sort_expression` and `sort_expression` duplicate the identical 6-line `pg::SortByNulls::try_from(sort.sortby_nulls)` match block mapping `SortbyNullsDefault`/`First`/`Last`/`Undefined` to `bool`.
  - **Verification evidence:** Read `partition.rs:341-361,461-478`.
  - **Recommended cleanup:** Extract a shared `sort_nulls(sortby_nulls: i32, descending: bool) -> Result<bool>` helper in `partition.rs`.

- **`CTRL-01`** · **Status:** `CONFIRMED` · **Category:** `Overly Defensive` · **Risk:** `Safe to Delete`
  - **Location:** `services/api/src/jobs.rs:247-253`
  - **Why unnecessary:** `confirm_pause` sets `let snapshot = Some(crate::observations::summary(&status))` and returns `Ok(Some(snapshot))`. Inside `if let Ok(Ok(Some(snapshot))) = observed`, `$3` is always `Some(Value::Object(...))` and never SQL `NULL`, making the `Option<Value>` wrapper and `COALESCE($3,operational)` / `CASE WHEN $3::jsonb IS NULL THEN observed_at ELSE clock_timestamp() END` branches unreachable.
  - **Verification evidence:** Read `jobs.rs:231-255` and `observations.rs:29-58`.
  - **Recommended cleanup:** Return `Ok(Some(crate::observations::summary(&status)))` directly and simplify the SQL to `operational=$3,observed_at=clock_timestamp()`.

- **`CTRL-02`** · **Status:** `CONFIRMED` · **Category:** `Superseded Fallback` · **Risk:** `Safe to Delete`
  - **Location:** `services/api/src/connections.rs:23-28`
  - **Why unnecessary:** Six `ALTER TABLE connections ADD COLUMN IF NOT EXISTS` statements execute on every startup right after `CREATE TABLE IF NOT EXISTS connections` (lines 16-22), even though `control-db` in `compose.yaml` runs on ephemeral `tmpfs` and `AGENTS.md` forbids migration adapters during active development.
  - **Verification evidence:** Read `connections.rs:15-43` and `compose.yaml:71-85`.
  - **Recommended cleanup:** Move those six columns into `CREATE TABLE IF NOT EXISTS connections` and delete lines 23-28.

- **`CTRL-04`** · **Status:** `CONFIRMED` · **Category:** `Overly Defensive` · **Risk:** `Needs Verification`
  - **Location:** `services/api/src/connections.rs:83-85,122-124,137,172` and `services/api/src/connection_edit.rs:99,126`
  - **Why unnecessary:** `valid_dsn(dsn)` parses `dsn` via `execution::settings(dsn)` and discards the resulting `pgderive::Postgres`, then `connections::create` and `connection_edit::update` re-parse the same `dsn` via `connections::endpoint(dsn)`, which hides parse failures as `Value::Null` (even though `connections.endpoint` is `jsonb NOT NULL`).
  - **Verification evidence:** Searched `services/`, `apps/`, `scripts/` for `valid_dsn` and `endpoint(`; only `connections::create`, `connection_edit::update`, and unit test `connections.rs:236-247` (asserting `endpoint("invalid").is_null()`) call them.
  - **Recommended cleanup:** Replace `valid_dsn` + `endpoint` with `parse_dsn(dsn) -> Result<pgderive::Postgres, ...>`, call `.endpoint()` on the parsed struct, and update `connections.rs:236-247`.

- **`CTRL-05`** · **Status:** `REFINED` · **Category:** `Bloat & Cruft` · **Risk:** `Safe to Delete`
  - **Location:** `services/api/src/queries.rs:147-170`, `services/api/src/query_edit.rs:31-32`, `services/api/src/lifecycle.rs:39-40`, and `services/api/src/connections.rs:132-135`
  - **Why unnecessary:** `connection_edit.rs:28-39` already defines `authorize` and `database` helpers (used by `credential_rotation.rs:28,35`), while `queries::create`, `connections::create`, `query_edit::rebuild`, and `lifecycle::change` repeat the identical `organization_user` + `check_origin` + `execution::connect` error-mapping boilerplate. *(Refined: `queries::create` uses the `user` `&str` returned by `organization_user`, which `connection_edit::authorize` currently drops via `Result<(), ApiError>`; `connections.rs:132-135` also duplicates this auth boilerplate.)*
  - **Verification evidence:** Read `connection_edit.rs:28-39`, `queries.rs:147-170`, `query_edit.rs:31-32`, `lifecycle.rs:39-40`, `connections.rs:132-135`, and searched `services/api/src/` for `organization_user`, `check_origin`, and `"Could not open metadata connection."`.
  - **Recommended cleanup:** Change `connection_edit::authorize` to return `Result<&'a str, ApiError>` (or move `authorize`/`database` to `main.rs`/`execution.rs`) and reuse both helpers across `queries::create`, `connections::create`, `query_edit::rebuild`, and `lifecycle::change`.

- **`CTRL-06`** · **Status:** `CONFIRMED` · **Category:** `Superseded Fallback` · **Risk:** `Safe to Delete`
  - **Location:** `apps/dashboard/src/main.jsx:121` and `apps/dashboard/src/query-edit.jsx:10,19`
  - **Why unnecessary:** Query deletion is handled inside the modal `<dialog>` in `apps/dashboard/src/query-actions.jsx:48-51` (`<EditForm ... deleting .../>`). Nothing in `apps/dashboard/` or `scripts/` links or navigates to `queries/:queryId/delete`, leaving the route in `main.jsx:121` and the `deleting = false` prop on `QueryEdit` unused.
  - **Verification evidence:** Searched `apps/` and `scripts/` for `queries/.*/delete`, `/delete`, and `QueryEdit`; only `main.jsx:120-121` mounts `QueryEdit`.
  - **Recommended cleanup:** Remove the `queries/:queryId/delete` `<Route>` in `main.jsx:121` and the `deleting = false` prop on `QueryEdit` in `query-edit.jsx:10,19`.

- **`CTRL-07`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Safe to Delete`
  - **Location:** `apps/dashboard/src/request.js:3,11,15` and `apps/dashboard/src/auth-values.js:26-27`
  - **Why unnecessary:** `request(path, body, messages = {})` and `requestError(path, status, result, messages = {})` wire an optional per-status `messages` override map, yet zero production callers in `apps/dashboard/src/` pass a third argument to `request` or fourth argument to `requestError` (only `auth-values.test.js:16` tests it).
  - **Verification evidence:** Searched all `request(` and `requestError(` calls across `apps/`.
  - **Recommended cleanup:** Drop `messages = {}` from `request` and `requestError` (and remove `auth-values.test.js:16`).

- **`CTRL-08`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Safe to Delete`
  - **Location:** `apps/dashboard/src/style.css:133`
  - **Why unnecessary:** `.health-summary` is an unreferenced CSS rule with zero occurrences anywhere in `apps/dashboard/`.
  - **Verification evidence:** Searched `apps/` and the rest of the repo for `health-summary`.
  - **Recommended cleanup:** Delete line 133 in `apps/dashboard/src/style.css`.

- **`CTRL-09`** · **Status:** `CONFIRMED` · **Category:** `Superseded Fallback` · **Risk:** `Safe to Delete`
  - **Location:** `apps/dashboard/src/style.css:255-256`
  - **Why unnecessary:** `.theme-select` and `.theme-select select` are leftover rules from an earlier `<select>` theme picker; `ThemeSelect` (`apps/dashboard/src/theme.jsx:43-47`) now renders `<Disclosure className="appearance-picker"><ThemeOptions /></Disclosure>` using `.theme-options`.
  - **Verification evidence:** Read `theme.jsx:36-47` and searched `apps/` and repo for `theme-select`.
  - **Recommended cleanup:** Delete lines 255-256 in `apps/dashboard/src/style.css`.

- **`CTRL-10`** · **Status:** `REFINED` · **Category:** `Superseded Fallback` · **Risk:** `Safe to Delete`
  - **Location:** `apps/dashboard/src/style.css:126-127,226,294-295,308`
  - **Why unnecessary:** `.query-connection a { color: var(--muted-foreground); }` (line 127) is completely overridden by line 295 (`.query-connection a { color: var(--foreground); }`), line 126's `font-size: 12px` is overridden by line 294's `font-size: 13px`, and `.sample-tools` on line 226 reflects an older inline button row whose `margin: 1rem 0 .5rem` is overridden by line 308 (`.sample-tools { margin: 0 0 0 auto; }`) now that `SampleTools` (`query-results.jsx:42`) renders a `<Disclosure>`. *(Refined: `margin-top: .3rem` on line 126 is NOT repeated on line 294, so it must be moved into line 294 rather than deleted outright.)*
  - **Verification evidence:** Read `apps/dashboard/src/style.css:122-135,220-230,290-310`, `query-results.jsx:41-47`, `console-controls.jsx:36-50`, and `queries.jsx:127-129`.
  - **Recommended cleanup:** Move `margin-top: .3rem` from line 126 into line 294, delete lines 126-127, and consolidate `.sample-tools` onto `.sample-tools { margin: 0 0 0 auto; }`.

- **`CTRL-11`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Safe to Delete`
  - **Location:** `web/src/style.css:147`
  - **Why unnecessary:** `.feature .ico { color: var(--foreground); }` is dead CSS; `web/src/main.jsx:177` renders `<article className="feature"><Icon aria-hidden="true" />...</article>` without an `.ico` class.
  - **Verification evidence:** Read `web/src/main.jsx:175-180` and searched all files in `web/` for `ico`.
  - **Recommended cleanup:** Delete line 147 in `web/src/style.css`.

- **`EXEC-03`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/engine/dataflow/group.rs:117-127`
  - **Why unnecessary:** `Group::evaluate` has zero production callers (`plan/relational/streamed.rs:65` calls `Group::accumulate` exclusively); only tests invoke `Group::evaluate`.
  - **Verification evidence:** Searched `engine/src/` for `.evaluate(`; only `dataflow/tests/group.rs`, `dataflow/tests/run_locality.rs`, and `worker/program/group_cursor/tests.rs` call `Group::evaluate`.
  - **Recommended cleanup:** Remove or `#[cfg(test)]`-gate `Group::evaluate` (or migrate the 3 unit test files to `Group::accumulate`).

- **`EXEC-04`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/engine/dataflow/ordered_selection.rs:87-98`
  - **Why unnecessary:** `OrderedSelection::evaluate` has zero production callers (`plan/relational/streamed.rs:68` calls `OrderedSelection::accumulate` exclusively).
  - **Verification evidence:** Searched `engine/src/` for `OrderedSelection` and `.evaluate(`; only `dataflow/tests/topk.rs` and `dataflow/tests/ordered.rs` call `OrderedSelection::evaluate` (note `dataflow/tests/budgets.rs` does not use `OrderedSelection`).
  - **Recommended cleanup:** Remove or `#[cfg(test)]`-gate `OrderedSelection::evaluate` (or migrate `topk.rs` and `ordered.rs` tests to `OrderedSelection::accumulate`).

- **`EXEC-06`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/engine/plan/runtime.rs:13-19` and `engine/src/engine/dataflow/runtime.rs:45-47`
  - **Why unnecessary:** `Engine::registered` is a wrapper around `Self::restore(..., 0, ...)` called only in `plan/tests/contract.rs:192,263`, and `PreparedGraph::base_time` is called only in `dataflow/tests/operators.rs:51`.
  - **Verification evidence:** Searched `engine/` for `Engine::registered` and `base_time`; zero non-test callers exist.
  - **Recommended cleanup:** Update `contract.rs:192,263` to `Engine::restore(..., 0, ...)`, remove the `base_time()` check/method, and delete both functions.

- **`EXEC-07`** · **Status:** `REFINED` · **Category:** `Bloat & Cruft` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/engine/execution/input.rs:6,37`, `engine/src/engine/execution/mod.rs:11`, `engine/src/engine/execution/sealed.rs:68-70`
  - **Why unnecessary:** `SealedInput` is never referenced outside `execution/input.rs` and `execution/mod.rs`, and `Sealed::is_empty` is only called in `execution/tests/sealed.rs:25,115`. *(Refined: `OpenInput::seal` at `input.rs:37` uses `SealedInput<K, V>` as its return type alias, so replacing that signature with `TimedBatch<Vec<Sealed<K, V>>>` is required before deleting `SealedInput`.)*
  - **Verification evidence:** Searched `engine/` and `services/` for `SealedInput` and `is_empty(`.
  - **Recommended cleanup:** Inline `TimedBatch<Vec<Sealed<K, V>>>` at `input.rs:37`, delete `pub type SealedInput` and its re-export in `execution/mod.rs:11`, and replace `is_empty()` in `execution/tests/sealed.rs` with `len() == 0` (or `#[cfg(test)]`-gate `is_empty`).

- **`EXEC-09`** · **Status:** `CONFIRMED` · **Category:** `Overly Defensive` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/engine/plan/relational/circuit.rs:258-262,331-344`
  - **Why unnecessary:** `stage_all` filters `self.plan.definition().nodes` by `arrangements.iter().any(|a| a.node == node.id)` before calling private `self.stage(&node.id, ...)`, which re-searches `arrangements` and returns `Result<Option<Replacement<K, V>>>` with an unreachable `else { return Ok(None); }` branch.
  - **Verification evidence:** Read `circuit.rs:250-292,331-350`; `stage` has no other callers.
  - **Recommended cleanup:** Iterate `&self.plan.definition().arrangements` directly in `stage_all`, pass `&member` into `self.stage`, and return `Result<Replacement<K, V>>`.

- **`EXEC-10`** · **Status:** `CONFIRMED` · **Category:** `Overly Defensive` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/engine/dataflow/statistics/bootstrap.rs:136-142`
  - **Why unnecessary:** In `Grouped::finish`, the `!self.spilled` branch runs `self.partials.finish(|_, _| anyhow::bail!("unexpected unspilled statistics partial"))?`. `self.partials.add(...)` is only called inside `Grouped::spill`, which sets `self.spilled = true`, so `self.partials` is guaranteed empty whenever `!self.spilled`.
  - **Verification evidence:** Read `statistics/bootstrap.rs:16-145`; `Grouped` is private and `self.partials` is never touched outside `new`, `spill`, and `finish`.
  - **Recommended cleanup:** Delete lines 137-138 in `statistics/bootstrap.rs`.

- **`PLAT-02`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/catalog/storage/protections.rs:184-188`
  - **Why unnecessary:** `Protection::roots(&self) -> &[ObjectRef]` has zero callers anywhere in the repository; `pub mod catalog` in `engine/src/lib.rs:4` hides it from `dead_code`.
  - **Verification evidence:** Searched `engine/`, `services/`, and `scripts/` for `.roots(`.
  - **Recommended cleanup:** Delete `Protection::roots` at `protections.rs:184-188`.

- **`PLAT-04`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/catalog/sink/rows.rs:73-83`
  - **Why unnecessary:** `ResultColumn::type_spec` reimplements numeric `typmod` decoding and `(1..=1000)` / `(-1000..=1000)` bounds validation instead of calling `crate::numeric::Typmod::from_encoded(modifier)?` (`engine/src/numeric/rounding.rs:25-30`), whereas the `1186` branch directly above (`rows.rs:68-72`) already reuses `crate::temporal::Precision::from_interval_modifier`.
  - **Verification evidence:** Read `rows.rs:52-87` and `rounding.rs:17-34`; for `modifier >= 4`, `encoded >> 16` (`i32`) is non-negative and identical to `(encoded >> 16) & 65_535`.
  - **Recommended cleanup:** Replace lines 74-82 with `let typmod = crate::numeric::Typmod::from_encoded(modifier)?; format!("{},{}", typmod.precision, typmod.scale)`.

- **`PLAT-05`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/temporal/calendar.rs:15-26`
  - **Why unnecessary:** `calendar::parse` duplicates the leap-year and `month_length` match block instead of calling `month_days(year, *month)` defined in the same file (`calendar.rs:57-64`).
  - **Verification evidence:** Read `calendar.rs:4-29,57-64`.
  - **Recommended cleanup:** Replace lines 15-26 with `let month_length = month_days(year, *month);`.

- **`PLAT-06`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/temporal/fields/truncate.rs:20-27,75-82`
  - **Why unnecessary:** `truncate` and `interval` contain identical 8-line `match field` blocks mapping `"microseconds"`..`"hour"` to microsecond divisors.
  - **Verification evidence:** Read `truncate.rs:3-100`.
  - **Recommended cleanup:** Extract a `const fn subday_micros(field: &str) -> i64` helper in `truncate.rs`.

- **`PLAT-07`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/catalog/sink/rows.rs:22-24`, `engine/src/source/contract.rs:224-226`, `engine/src/worker/admin.rs:250-252`
  - **Why unnecessary:** Three files duplicate the identical SQL identifier quoting helper `format!("\"{}\"", name.replace('"', "\"\""))`.
  - **Verification evidence:** Read all three definitions in `rows.rs`, `contract.rs`, and `admin.rs`.
  - **Recommended cleanup:** Consolidate into one `pub(crate)` helper (e.g., in `configuration.rs` alongside `identifier`).

- **`PLAT-09`** · **Status:** `CONFIRMED` · **Category:** `Overly Defensive` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/source/contract.rs:122-144,211-222` and `engine/src/source/layout.rs:30-37`
  - **Why unnecessary:** `Contract::inspect` calls `inspect_layout`, which validates `identifier(slot)` even though `slot` is unused by `layout::inspect` and `contract.validate()` checks it at `contract.rs:71`. `layout::inspect` also runs `validate_columns(&item.layout.columns)?` per relation, and then `Contract::inspect` calls `contract.validate()?` (`contract.rs:142`) which runs `validate_columns` on every relation again (`lock_and_verify_layout` likewise calls `self.validate()?` before `inspect_layout`).
  - **Verification evidence:** Searched `engine/src/` for `layout::inspect`, `inspect_layout`, and `validate_columns`; `layout::inspect` is only called by `contract::inspect_layout`.
  - **Recommended cleanup:** Drop the redundant `slot` check in `inspect_layout` (or pass `contract.validate()` responsibility solely to `Contract::validate`), and remove the duplicate `validate_columns` call in `layout::inspect`.

- **`SCRP-01`** · **Status:** `CONFIRMED` · **Category:** `Superseded Fallback` · **Risk:** `Safe to Delete`
  - **Location:** `engine/examples/portfolio/history.py:103-104`
  - **Why unnecessary:** `elif name == 'totals': samples.append(record)` is a backwards-compatibility branch for legacy single-query `history.jsonl` lines without a `queries` dictionary. Current `collect.py:227-237` always writes `{'collected_at': ..., 'queries': {'totals': ..., 'top10': ...}}`, and `AGENTS.md` forbids backwards-compatibility paths.
  - **Verification evidence:** Read `history.py:85-116`, `collect.py:223-250`, and `test_portfolio_demo.py:1-97`.
  - **Recommended cleanup:** Remove lines 103-104 in `engine/examples/portfolio/history.py`.

- **`SCRP-02`** · **Status:** `CONFIRMED` · **Category:** `Superseded Fallback` · **Risk:** `Safe to Delete`
  - **Location:** `engine/examples/portfolio/archive/totals.html:1-37`
  - **Why unnecessary:** Archived single-query `Book totals` HTML page for the superseded `public.demo_positions` schema; `engine/examples/portfolio/README.md:54` notes it is not published against the current schema, and `engine/examples/portfolio/web/index.html` replaces it.
  - **Verification evidence:** Read `archive/totals.html:1-10`, `portfolio/README.md:53-55`, and searched the entire repository for `archive/totals`.
  - **Recommended cleanup:** Delete `engine/examples/portfolio/archive/totals.html` and the stale note in `portfolio/README.md:54`.

- **`SCRP-03`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Safe to Delete`
  - **Location:** `engine/examples/portfolio/backup.py:1-22`
  - **Why unnecessary:** `dump_sql` has zero callers anywhere in `engine/examples/portfolio/`, `engine/docs/`, or deployment scripts—only its unit test `engine/scripts/test_portfolio_demo.py:22-33` imports it.
  - **Verification evidence:** Read `backup.py:1-22`, `portfolio/README.md:1-89`, `test_portfolio_demo.py:21-34`, and searched the whole repository for `backup.py` and `dump_sql`.
  - **Recommended cleanup:** Delete `engine/examples/portfolio/backup.py` and `test_sql_backup_round_trip_and_failed_evidence` in `engine/scripts/test_portfolio_demo.py:22-33`.

- **`SCRP-05`** · **Status:** `REFINED` · **Category:** `Superseded Fallback` · **Risk:** `Safe to Delete`
  - **Location:** `engine/scripts/sink_publication_baseline.py:45-51`
  - **Why unnecessary:** `sink_publication_baseline.py` is an unscheduled one-off baseline script from M8 whose pre-monorepo fallback (`if subprocess.run(['git', 'cat-file', '-e', engine_tree]...): engine_tree = before`) only exists for its old `--before-ref` default `6d52093`. *(Refined: `allocation_profile.py:94-99` accepts arbitrary `--revision` targets that may legitimately inspect pre-monorepo commits, so only `sink_publication_baseline.py`—or its pre-monorepo shim—is dead.)*
  - **Verification evidence:** Read `sink_publication_baseline.py:20-68`, `allocation_profile.py:80-107,545-555`, and searched the repo for `sink_publication_baseline` (only referenced in `docs/m8-sink-deltas.md` and historical sample JSONs).
  - **Recommended cleanup:** Remove the unscheduled `sink_publication_baseline.py` (or drop its pre-monorepo `6d52093` fallback), leaving `allocation_profile.py`'s `--revision` snapshot support intact if historical profiling is kept.

- **`SCRP-06`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Needs Verification`
  - **Location:** `engine/scripts/application_failure_harness.py:1-55` and `engine/scripts/composition_matrix_failure_harness.py:1-46`
  - **Why unnecessary:** Both are unscheduled manual failure-injection scripts (not called by `live_gate.py`, `full_live_gate.py`, `check.sh`, or any unit test), and both duplicate the identical injected-oracle `DifferentialFailure` + `1-minimal` `minimized-replay.json` self-test structure.
  - **Verification evidence:** Read both files completely and searched `engine/scripts/`, `.github/`, and `engine/docs/` for references (only cited in docs and historical JSONs).
  - **Recommended cleanup:** Either delete both orphaned self-tests if covered by `test_worker_harness.py` / unit tests, or merge them into one parameterized failure-machinery helper.

- **`SCRP-07`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Safe to Delete`
  - **Location:** `engine/scripts/gc_fixture.py:44-45`
  - **Why unnecessary:** `empty_inventory(fixture, prefix)` immediately overwrites its `prefix` parameter with `prefix = physical_prefix(fixture)` on line 45. Both callers (`query_removal_harness.py:158` and `query_lifecycle_harness.py:215,284-285`) pass a dead argument (`query_lifecycle_harness.py:284` computes `prefix = fixture.name + ('_other' if index else '')` solely to pass it).
  - **Verification evidence:** Read `gc_fixture.py:44-62`, `query_lifecycle_harness.py:284-285`, and searched the repo for `empty_inventory`.
  - **Recommended cleanup:** Drop the `prefix` parameter from `empty_inventory(fixture)` and remove the dead argument (and line 284 in `query_lifecycle_harness.py`) at all call sites.

- **`SCRP-08`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Safe to Delete`
  - **Location:** `engine/scripts/query_rebuild_harness.py:16-17`
  - **Why unnecessary:** `def command(fixture, binary, action, config): return admin(fixture, binary, action, config)` is a 1:1 pass-through wrapper around `harness_control.admin`, imported solely as a convenience alias by 9 sibling harnesses.
  - **Verification evidence:** Read `query_rebuild_harness.py:12-17` and searched `engine/` for `from query_rebuild_harness import`.
  - **Recommended cleanup:** Update the 9 importing harnesses to import `admin` directly from `harness_control` and delete `command` from `query_rebuild_harness.py`.

- **`SCRP-09`** · **Status:** `REFINED` · **Category:** `Bloat & Cruft` · **Risk:** `Needs Verification`
  - **Location:** `engine/scripts/query_lifecycle_harness.py:69-80`
  - **Why unnecessary:** `configured(fixture)` (`return fixture.config()`) and `inspect(command, fixture, action, config)` (`return admin(fixture, command, action, config)`) are pure 1:1 pass-through wrappers, and `rejected` wraps `admin(..., success=False, timeout=40)`. *(Refined: `rejected` is a preset-default wrapper rather than a pure pass-through like `configured` and `inspect`.)*
  - **Verification evidence:** Read `query_lifecycle_harness.py:69-80` and searched `engine/` for `from query_lifecycle_harness import` (12 sibling scripts).
  - **Recommended cleanup:** Replace `configured(fixture)` and `inspect(...)` in sibling harnesses with direct `fixture.config()` and `harness_control.admin(...)` calls; optionally keep or inline `admin(..., success=False, timeout=40)` in `harness_control`.

- **`SCRP-10`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Safe to Delete`
  - **Location:** `engine/scripts/query_binding_harness.py:1-2`, `engine/scripts/query_capacity_harness.py:1-3`, `engine/scripts/sink_batch_harness.py:1-2`
  - **Why unnecessary:** All three scripts have `from ... import ...` lines before `#!/usr/bin/env python3`, rendering the shebang dead if ever executed directly (all three also lack `+x` permissions and run via `python3 scripts/...`).
  - **Verification evidence:** Read lines 1-15 of all three scripts and checked permissions via `ls -l`.
  - **Recommended cleanup:** Remove the misplaced shebang lines (or move `#!/usr/bin/env python3` to line 1 consistently across harnesses).

- **`SCRP-11`** · **Status:** `REFINED` · **Category:** `Bloat & Cruft` · **Risk:** `Needs Verification`
  - **Location:** `engine/scripts/query_health_harness.py:79-85` (and 16 sibling harnesses)
  - **Why unnecessary:** `query_health_harness.py` and 9 `sys.argv`-based sibling harnesses duplicate `worker_harness.harness_arguments()` (`--` stripping), while 6 `argparse`/custom-arg harnesses (`core_worker_harness.py`, `query_storage_soak_harness.py`, `multi_query_memory_harness.py`, `multi_tenant_memory_harness.py`, `tenant_storage_harness.py`, plus `worker_crash_harness.py` / `request_cadence_harness.py` / `memtable_harness.py`) repeat inline `if command[:1] == ['--']:` stripping. *(Refined: `core_worker_harness.py` takes `(name, directory, *command)` and the `argparse` harnesses accept flags before `command`, so they cannot call `harness_arguments()` directly and should instead call a shared `strip_separator(command)` helper; `query_health_harness.py` also performs `output.mkdir(parents=True, exist_ok=True)`.)*
  - **Verification evidence:** Inspected `worker_harness.py:24-27`, `query_health_harness.py:79-85`, `core_worker_harness.py:22-27`, `query_storage_soak_harness.py:88-94`, `multi_query_memory_harness.py:144-155`, `tenant_storage_harness.py:161-168`, and searched `--` stripping across `engine/scripts/`.
  - **Recommended cleanup:** Use `harness_arguments()` in the standard `(output, command)` scripts (keeping `mkdir` where required) and share a `strip_separator` helper for `argparse`/custom-CLI scripts.

- **`SCRP-12`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Needs Verification`
  - **Location:** `engine/scripts/query_postgres_tls_harness.py:16-30` and `engine/scripts/query_storage_tls_harness.py:15-31`
  - **Why unnecessary:** Both harnesses copy-paste the same `openssl req`/`x509` CA, wrong-CA, and SAN server certificate generation workflow (differing only in `DNS:` vs `IP:` SAN prefix and CN strings), while `scripts/check_control_plane.sh:54` imports `query_postgres_tls_harness.certificates`.
  - **Verification evidence:** Read `query_postgres_tls_harness.py:16-31`, `query_storage_tls_harness.py:15-32`, and `scripts/check_control_plane.sh:50-61`.
  - **Recommended cleanup:** Parameterize one shared `certificates(output, subject_alt_name, ...)` helper in `harness_control.py` (or `query_postgres_tls_harness.py`) and call it from both harnesses and `check_control_plane.sh`.

- **`SCRP-13`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Needs Verification`
  - **Location:** `engine/scripts/environment_harness.py:106-118`, `engine/scripts/query_binding_harness.py:182-201`, `engine/scripts/text_ordering_harness.py:102-122`
  - **Why unnecessary:** All three scripts copy-paste the isolated `CREATE DATABASE` -> `database.json` -> preserve-on-failure / `DROP DATABASE`-on-success lifecycle already factored as `@contextmanager def database` in `engine/scripts/multi_tenant_memory_harness.py:19-35`.
  - **Verification evidence:** Read `environment_harness.py:104-120`, `query_binding_harness.py:180-202`, `text_ordering_harness.py:99-123`, and `multi_tenant_memory_harness.py:19-35`.
  - **Recommended cleanup:** Move the `database` context manager into `worker_harness.py` / `harness_control.py` with optional template/locale SQL parameters and reuse it across all four scripts.

- **`SCRP-15`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Safe to Delete`
  - **Location:** `engine/scripts/application_baseline.py:50-53`, `engine/scripts/frame_work_baseline.py:17-20`, `engine/scripts/sink_publication_baseline.py:33-36`, `engine/scripts/allocation_profile.py:246-255`
  - **Why unnecessary:** Four benchmark/baseline scripts copy-paste the Cargo environment-scrubbing loop removing `RUSTFLAGS`, `CARGO_ENCODED_RUSTFLAGS`, `RUSTC_WRAPPER`, `RUSTC_WORKSPACE_WRAPPER`, `LLVM_PROFILE_FILE`, `CARGO_BUILD_RUSTFLAGS`, and `CARGO_PROFILE_RELEASE_*`.
  - **Verification evidence:** Read `application_baseline.py:50-54`, `frame_work_baseline.py:17-21`, `sink_publication_baseline.py:33-37`, and `allocation_profile.py:246-255`.
  - **Recommended cleanup:** Extract a shared environment-cleaning helper if keeping the baseline scripts (or remove alongside `SCRP-05` for `sink_publication_baseline.py`).

- **`STOR-05`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/engine/reader/cursor.rs:49-105,161-204`
  - **Why unnecessary:** (1) `Cursor::advance` (`188-203`) duplicates the `Source::Object` next-block loading and `self.end` check from `Cursor::advance_span` (`161-177`) instead of delegating to `self.advance_span().await` when `self.position + 1 >= self.rows.len()` (as `advance_rows` does at `150-154`); (2) `memory_key_reusing` (`54-59`) and `object_key_page` (`92-97`) duplicate the identical `start` reuse-offset calculation and `search::advance` call.
  - **Verification evidence:** Read `cursor.rs:49-204`; both `advance_span` and `advance` check the exact `self.end` bound condition when advancing across object blocks.
  - **Recommended cleanup:** Delegate `Cursor::advance`'s block transition to `self.advance_span().await`, and extract a shared `advance_reused_key` helper for `memory_key_reusing` and `object_key_page`.

- **`STOR-06`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Needs Verification`
  - **Location:** `engine/src/engine/reader/hybrid.rs:47-49,109-121`
  - **Why unnecessary:** `CacheConfig::open` (`47-49`) is a 3-line `pub` wrapper around `open_with_capacity(None, None)` used only by tests (`worker/open.rs:68` calls `open_with_capacity`), and `EncodedCache::close` (`109-121`) is a `pub` method with zero production callers anywhere in `engine/` or `services/`.
  - **Verification evidence:** Searched `engine/` and `services/` for `CacheConfig::open`, `.open(`, and `.close(`; only `reader/tests/hybrid.rs` calls them.
  - **Recommended cleanup:** Move or `#[cfg(test)]`-gate `CacheConfig::open` and `EncodedCache::close` (or call `open_with_capacity(None, None)` in `hybrid.rs` tests and evaluate whether worker shutdown should actually call `EncodedCache::close` instead of dropping).

- **`STOR-07`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Needs Verification`
  - **Location:** `engine/src/engine/reader/object.rs:346-363` and `engine/src/engine/reader/slices.rs:25-38`
  - **Why unnecessary:** `ObjectBatch::resident_index_bytes` (`object.rs:346-363`) has zero non-test callers, and `ObjectBatch::span_charge` (`slices.rs:25-38`) exists solely for it.
  - **Verification evidence:** Searched `engine/` for `resident_index_bytes` and `span_charge`; only `reader/tests/index_pages.rs:71` and `reader/cache/filter/tests/growth.rs:263` call `resident_index_bytes`.
  - **Recommended cleanup:** Gate `resident_index_bytes` and `span_charge` behind `#[cfg(test)]` or remove if redundant with `filter::tests` / `index_pages` size assertions.

- **`STOR-08`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Needs Verification`
  - **Location:** `engine/src/engine/trace/mod.rs:198-207`, `engine/src/engine/reader/object.rs:481-498`, `engine/src/engine/zset.rs:123-127`
  - **Why unnecessary:** `TraceSnapshot::tuple_weight` has zero production callers; production coefficient validation uses `ZSet::accumulate_weights`, `ObjectBatch::next_weight_page`, and `trace::coefficient::Pages`. `ObjectBatch::tuple_weight` and `ZSet::weight` are used only by `TraceSnapshot::tuple_weight` and unit tests.
  - **Verification evidence:** Searched `engine/src/` for `tuple_weight` and `.weight(`; all callers are unit tests (`trace/tests/`, `reader/tests/`, `slices.rs` tests, `cache/filter/tests.rs`).
  - **Recommended cleanup:** Gate `TraceSnapshot::tuple_weight`, `ObjectBatch::tuple_weight`, and `ZSet::weight` with `#[cfg(test)]` (or migrate tests to `next_weight_page` / `accumulate_weights`).

- **`STOR-10`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Needs Verification`
  - **Location:** `engine/src/engine/batch.rs:27-36` and `engine/src/engine/weights.rs:30-34`
  - **Why unnecessary:** `BatchBuilder::merge`, `Accumulator::merge`, and `BatchBuilder::extend` have zero non-test callers across the entire codebase; production only calls `BatchBuilder::push` and `BatchBuilder::finish`.
  - **Verification evidence:** Searched `engine/src/` for `BatchBuilder`, `Accumulator::merge`, `.merge(`, and `.extend(`; only `engine/src/engine/batch/tests.rs:55,64` calls `BatchBuilder::merge` and `BatchBuilder::extend`.
  - **Recommended cleanup:** Gate `BatchBuilder::merge`, `BatchBuilder::extend`, and `Accumulator::merge` behind `#[cfg(test)]` or remove alongside `batch/tests.rs` updates.

- **`STOR-13`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/engine/reader/cache/range.rs:524-547`
  - **Why unnecessary:** `State::get_or_cover` duplicates the exact 6-line exact-match-or-subslice byte extraction block across `self.pinned_window` (`525-530`) and `self.windows` (`538-545`).
  - **Verification evidence:** Read `range.rs:517-550`.
  - **Recommended cleanup:** Extract a small helper `extract_cover(key: &Identity, identity: &Identity, end: u64, bytes: &Arc<Vec<u8>>) -> Result<Arc<Vec<u8>>>`.

- **`WORK-01`** · **Status:** `CONFIRMED` · **Category:** `Superseded Fallback` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/worker/mod.rs:42-44`
  - **Why unnecessary:** `pub async fn run(config: Config)` is a single-query compatibility wrapper around `run_many(vec![config], ProcessLimits::default())` with zero callers anywhere in the repository (`engine/worker/src/main.rs:29` calls `run_many`, `services/api/src/jobs.rs:198` calls `run_many_until`, and `engine/src/main.rs:43` calls `start`).
  - **Verification evidence:** Searched `engine/`, `services/`, and `scripts/` for `worker::run(` and `pub async fn run(`.
  - **Recommended cleanup:** Delete `pub async fn run` at `engine/src/worker/mod.rs:34-44`.

- **`WORK-05`** · **Status:** `CONFIRMED` · **Category:** `Overly Defensive` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/worker/multiple.rs:37-46`
  - **Why unnecessary:** `run_many_until` calls `config.validate()?` on every `Config` (lines 37-39), runs `preflight::validate` and `resources::install` (which only populate `#[serde(skip)]` fields `storage_runtime` and `capacity`, neither of which `Config::validate` inspects), and immediately runs `config.validate()?` a second time on line 44.
  - **Verification evidence:** Read `multiple.rs:28-48`, `configuration.rs:95-124`, `preflight.rs:6-49`, and `resources.rs:92-141`.
  - **Recommended cleanup:** Remove the duplicate `config.validate()?;` at `multiple.rs:44`.

- **`WORK-07`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/worker/program/left_join.rs:20`, `engine/src/worker/program/group_cursor.rs:20-27`, `engine/src/worker/program/subquery.rs:17-25`, `engine/src/worker/program/membership_counts.rs:9`, `engine/src/worker/program/membership.rs:13`
  - **Why unnecessary:** `const SIDE: &str = "\0left_join_side";` is copy-pasted across all five files, and `group_cursor::is_left` (`group_cursor.rs:21-27`) and `subquery::left` (`subquery.rs:19-25`) duplicate the same side-decoding logic.
  - **Verification evidence:** Read all five files and searched `engine/` for `left_join_side`.
  - **Recommended cleanup:** Export `pub(super) const SIDE` and a shared `is_left` / `side` helper from `left_join.rs` and reuse them across the four sibling modules.

- **`WORK-10`** · **Status:** `CONFIRMED` · **Category:** `Overly Defensive` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/worker/program/relational.rs:134-167`
  - **Why unnecessary:** `bind_statistics` and `bind_ordered` return `Result<Option<Operator<Key, Row>>>` with unreachable `_ => return Ok(None)` catch-all arms because `bind` (`relational.rs:121-131`) only dispatches the exact matched `Node` variants to them.
  - **Verification evidence:** Read `relational.rs:110-167`; neither helper has any other callers.
  - **Recommended cleanup:** Return `Result<Operator<Key, Row>>` from both helpers, wrap in `Some(...)` inside `bind`, and remove `_ => return Ok(None)`.

- **`WORK-11`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/worker/program/ordered.rs:53-63`
  - **Why unnecessary:** When `argument.oid` is `1114 | 1184`, `measure` parses `Timestamp::parse(text, argument.oid)` twice (lines 55 and 60) for `sort_value()` and `text()`, and the `else` branch repeats `order::value` (`engine/src/worker/program/order.rs:3-8`).
  - **Verification evidence:** Read `ordered.rs:53-65` and `order.rs:1-12`.
  - **Recommended cleanup:** Parse `Timestamp` once when `matches!(argument.oid, 1114 | 1184)` and share integer/timestamp parsing via `order.rs` where applicable.

- **`WORK-12`** · **Status:** `CONFIRMED` · **Category:** `Overly Defensive` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/worker/program/left_join.rs:25-38`
  - **Why unnecessary:** `left_join::input` checks `components.iter().any(Option::is_none)` and then in the `else` branch re-collects via `components.into_iter().collect::<Option<Vec<_>>>().context("missing join key")?`—an unreachable error check after already proving no element is `None`.
  - **Verification evidence:** Read `left_join.rs:21-43`.
  - **Recommended cleanup:** Replace lines 30-38 with `if let Some(values) = components.into_iter().collect::<Option<Vec<_>>>() { ... } else { ... }`.

---

## Medium Confidence

### High Impact

None.

### Medium Impact

None.

### Low Impact

- **`PLAT-08`** · **Status:** `CONFIRMED` · **Category:** `Overly Defensive` · **Risk:** `Needs Verification`
  - **Location:** `engine/src/storage/budget.rs:78-80`
  - **Why unnecessary:** `Budget::stats` returns `Option<Stats>` via `self.observed.lock().ok().map(|stats| stats.clone())`, silently swallowing a poisoned mutex as `None` (causing `Scoped::service_stats` at `engine/src/storage/scoped.rs:91` to omit `operation_budget`), whereas `Budget::update` (`budget.rs:114,128`) propagates poisoning as an `Err`.
  - **Verification evidence:** Read `budget.rs:72-130`, `scoped.rs:88-93`, and searched callers of `service_stats`.
  - **Recommended cleanup:** Propagate `Result<Stats>` from `Budget::stats` (and `Result<Option<ServiceStats>>` from `PageStore::service_stats` if desired) so a poisoned mutex fails closed rather than silently dropping telemetry.

- **`PLAT-12`** · **Status:** `REFINED` · **Category:** `Superseded Fallback` · **Risk:** `Needs Verification`
  - **Location:** `engine/src/semantics/catalog.sql:93-94` and `engine/src/semantics/default_collation.sql:4`
  - **Why unnecessary:** `engine/src/semantics.rs:69` enforces PostgreSQL >= 17 (`>= 170_000`), where `pg_database.datlocale` exists directly and `daticulocale` was removed. `default_collation.sql:4` still uses `to_jsonb(d)->>'datlocale'`, and `catalog.sql:93` extracts `to_jsonb(d)->'daticulocale'` (always JSON `null` on PG 17+). *(Refined: `catalog.sql` runs at `semantics.rs:40` **before** `environment.validate()` at `semantics.rs:49`, so `to_jsonb(d)->'datlocale'` in `catalog.sql:94` prevents PG 15/16 from failing with `column d.datlocale does not exist` before `"PostgreSQL 17 or newer required"` can trigger; changing `catalog.sql` also changes the semantic catalog SHA-256 hash.)*
  - **Verification evidence:** Read `semantics.rs:28-77`, `catalog.sql:91-102`, `default_collation.sql:1-8`, and `worker/spec.rs:20-31`.
  - **Recommended cleanup:** Replace `to_jsonb(d)->>'datlocale'` with `d.datlocale` in `default_collation.sql:4` (which only runs post-validation), and either verify PG `server_version_num >= 170000` before `catalog.sql` or leave `catalog.sql:94` intact if preserving pre-17 version-error messages and current catalog hashes.

- **`SCRP-04`** · **Status:** `CONFIRMED` · **Category:** `Bloat & Cruft` · **Risk:** `Needs Verification`
  - **Location:** `engine/scripts/check_integration.sh:1-3`
  - **Why unnecessary:** 3-line pass-through wrapper (`exec "$(dirname "$0")/check_worker.sh" --replication-only "$@"`) unused by `scripts/check.sh`, `engine/scripts/check.sh`, `engine/scripts/check_coverage.sh`, or `.github/workflows/check.yml`. Only `engine/scripts/test_check_profiles.py:15` and comments/docs (`engine/README.md`, `engine/src/storage/tenant/tests.rs:139`) reference it.
  - **Verification evidence:** Read `check_integration.sh`, `test_check_profiles.py:14-21`, `scripts/check.sh`, `engine/scripts/check.sh`, `.github/workflows/check.yml`, and searched the repo for `check_integration`.
  - **Recommended cleanup:** Remove `check_integration.sh` if no manual workflow needs the alias, and update `test_check_profiles.py:15`, `engine/README.md`, and `tests.rs:139` to reference `check_worker.sh --replication-only`.

- **`WORK-02`** · **Status:** `REFINED` · **Category:** `Bloat & Cruft` · **Risk:** `Needs Verification`
  - **Location:** `engine/worker.example.toml:27-28` (and line `1`)
  - **Why unnecessary:** `[listener]` (`max_transactions = 0`, `max_transaction_changes = 100000`) equals `Listener::default()` (`configuration.rs:30,61-65`), is ignored by `pgderive_worker`, and already lives in `engine/config.example.toml:14-16`. *(Refined: line 1 `# Copy to worker.local.toml.` matches explicit CLI invocations documented in `engine/README.md:23,867` and `engine/docs/stdout-sink.md:33`, even though no-arg `pgderive_worker` defaults to `config.local.toml`; additionally, `worker.example.toml` is templated by `engine/scripts/performance/fixture.py:158` and SHA-256 pinned in `full_live_gate.py:252` and `performance/{run,soak}.py`.)*
  - **Verification evidence:** Read `worker.example.toml:1-30`, `config.example.toml:1-36`, `configuration.rs:29-65`, `engine/worker/src/main.rs:19-21`, `performance/fixture.py:158`, `full_live_gate.py:252`, and searched `engine/` for `worker.example.toml`.
  - **Recommended cleanup:** Drop `[listener]` from `worker.example.toml` only when coordinating updates with `full_live_gate.py` / `performance` baseline hashes, and optionally align `engine/worker/src/main.rs:20` or docs if a consistent default filename is wanted.

- **`WORK-06`** · **Status:** `REFINED` · **Category:** `Bloat & Cruft` · **Risk:** `Needs Verification`
  - **Location:** `engine/src/worker/tenant.rs:4-11`, `engine/src/worker/admin.rs:31`, `engine/src/worker/health/attempts.rs:28`, `engine/src/worker/lifecycle.rs:234`
  - **Why unnecessary:** `tenant::namespace` wraps `crate::storage::tenant::build` and discards the returned `Arc<dyn PageStore>`, causing `Ticket::start` (`attempts.rs:28`) to repeat `pgderive_tenant_owner` / `pg_control_system()` / `manifest.catalog` SQL roundtrips immediately after `admin::start_owned` (`admin.rs:31`) and immediately before `Open::raw` (`open.rs:59`) calls `storage::tenant::build` again. *(Refined: `Registry::store` at `storage/tenant/registry.rs:111` caches the `Group` uploader in `OnceCell`, so `Open::raw` does not re-initialize object storage or preflight, and `admin::start_owned` / `lifecycle::own` at `lifecycle.rs:234` intentionally validate/claim tenant storage before slot or lifecycle mutations.)*
  - **Verification evidence:** Read `worker/tenant.rs:4-11`, `storage/tenant.rs:42-51`, `storage/tenant/registry.rs:90-116`, `admin.rs:29-34`, `attempts.rs:25-38`, `lifecycle.rs:229-237`, and `open.rs:58-60`.
  - **Recommended cleanup:** Return and pass the `Arc<dyn PageStore>` handle through startup (or skip `tenant::namespace` in `Ticket::start` when `initial.is_some()`) to avoid repeated SQL roundtrips.

- **`WORK-08`** · **Status:** `REFINED` · **Category:** `Bloat & Cruft` · **Risk:** `Safe to Delete`
  - **Location:** `engine/src/worker/program/statistics.rs:60-85` and `engine/src/worker/program/prefix/codec.rs:11-27`
  - **Why unnecessary:** `statistics::measure_integers`, `statistics::decode_fields`, and `statistics::encode_fields` exist solely for `prefix/codec.rs`, while `prefix/codec.rs:19-27` (`validate`) mirrors integer invariant checking in `statistics/scalar.rs:123-140`. *(Refined: `scalar::decode_fields` also decodes `{...}` numeric JSON whereas `prefix` requires strict integer fields, so consolidation must preserve rejection of numeric JSON values in `prefix`.)*
  - **Verification evidence:** Read `statistics.rs:60-110`, `prefix/codec.rs:1-28`, `statistics/scalar.rs:91-140`, and searched `engine/` for `measure_integers`, `decode_fields`, and `encode_fields`.
  - **Recommended cleanup:** Move the integer-only `measure` / `encode` / `decode` helpers directly into `prefix/codec.rs` (sharing a small `validate_integer_pair` helper with `scalar.rs`) so `statistics.rs` carries no single-caller prefix helpers.

---

## Appendix: Filtered False Positives

All 80 candidate findings reported across the 7 audit scopes were verified against source files, repo-wide caller/config searches, and `engine/Cargo.toml` lint policies; **0 candidates** were rejected as false positives (67 `CONFIRMED`, 13 `REFINED`).

| Finding ID | Location | Original Claim | Reason Rejected |
| :--- | :--- | :--- | :--- |
| — | — | None | All 80 candidates held up under verification (13 refined for exact scope, nuance, or line ranges). |
