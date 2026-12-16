//! Durable acyclic source/project/join circuits with explicitly registered state.
mod circuit;
pub use circuit::bootstrap::Bootstrap;
mod flush;
mod persistence;
mod streamed;
use super::{Binding, Engine, Plan, Settings, State};
use crate::{
    catalog::Protection,
    engine::{
        Batch,
        dataflow::{
            Arrangement, Binary, Group, IndexedStatistics, OrderedSelection, Partition,
            PreparedGraph, PreparedMaintenance, Project, Statistics, TimedBatch,
        },
        execution::Sealed,
        reader::{BatchData, BlockCache, CacheStats, ObjectBatch},
        trace::TraceSnapshot,
    },
};
use anyhow::{Context, Result, ensure};
pub use flush::UploadedFlush;
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    sync::Arc,
};

type JoinProject<K, V> = Project<K, (V, V), K, V>;

/// One callback with an explicit executable operator family.
#[derive(Clone)]
pub enum Operator<K: BatchData, V: BatchData> {
    /// Positive constant bag, emitted once at logical time one.
    Constant(Batch<K, V>),
    /// Stateless unary projection, filter or expansion.
    Project(Project<K, V, K, V>),
    /// Projection of the complete joined pair.
    Join(JoinProject<K, V>),
    /// Affected-partition transformation.
    Partition(Partition<K, V>),
    /// Direct cursor-based affected-group differentiation.
    Group(Group<K, V>),
    /// Fused retained index summaries.
    IndexedStatistics(IndexedStatistics<K, V>),
    /// Direct indexed window differentiation.
    Window(Binary<K, V>),
    /// Exact retained linear statistics.
    Statistics(Statistics<K, V>),
    /// Retained ordered selection.
    Ordered(OrderedSelection<K, V>),
}
impl<K: BatchData, V: BatchData> Operator<K, V> {
    const fn kind(&self) -> super::Kind {
        match self {
            Self::Constant(_) | Self::Project(_) => super::Kind::Project,
            Self::Join(_) => super::Kind::Join,
            Self::Partition(_) | Self::Group(_) => super::Kind::Aggregate,
            Self::Statistics(_) | Self::IndexedStatistics(_) => super::Kind::Statistics,
            Self::Window(_) => super::Kind::Window,
            Self::Ordered(_) => super::Kind::Ordered,
        }
    }
}
/// Exact callback registry keyed by the declared node identity.
pub type Operators<K, V> = BTreeMap<String, Operator<K, V>>;
#[derive(Clone)]
struct Entry<K: BatchData, V: BatchData> {
    schema: String,
    trace: TraceSnapshot<K, V>,
}
/// All registered immutable arrangements at one synchronized logical boundary.
#[derive(Clone)]
pub struct RelationalState<K: BatchData, V: BatchData> {
    entries: BTreeMap<String, Entry<K, V>>,
}
impl<K: BatchData, V: BatchData> RelationalState<K, V> {
    pub(crate) fn objects(&self) -> impl Iterator<Item = &ObjectBatch<K, V>> {
        self.entries.values().flat_map(|entry| entry.trace.objects())
    }
    /// Pin a registered arrangement by its stable name.
    ///
    /// # Errors
    /// Rejects an unknown arrangement name.
    pub fn trace(&self, id: &str) -> Result<&TraceSnapshot<K, V>> {
        self.entries.get(id).map(|entry| &entry.trace).context("unknown arrangement")
    }
}
impl<K: BatchData, V: BatchData> State for RelationalState<K, V> {
    fn bindings(&self) -> Vec<Binding> {
        self.entries
            .iter()
            .map(|(id, entry)| Binding {
                id: id.clone(),
                schema: entry.schema.clone(),
                time: entry.trace.time(),
            })
            .collect()
    }
}
/// Unpublished complete logical candidate and visible weighted delta.
pub type Prepared<K, V> = PreparedGraph<RelationalState<K, V>, Batch<K, V>>;
/// Unpublished equivalent physical state at the same logical boundary.
pub type Compaction<K, V> = PreparedMaintenance<RelationalState<K, V>>;
type Runtime<K, V> = Engine<RelationalState<K, V>, Vec<Sealed<K, V>>, Batch<K, V>>;
type SealedTick<K, V> = TimedBatch<Vec<Sealed<K, V>>>;
type Evaluation<K, V> = Result<(RelationalState<K, V>, Batch<K, V>)>;
#[derive(Clone)]
struct Execution<K: BatchData, V: BatchData> {
    capacity: Option<crate::engine::capacity::Query>,
    plan: Plan,
    operators: Arc<Operators<K, V>>,
    writers: BTreeMap<String, Arrangement<K, V>>,
    limits: crate::engine::execution::Limits,
    cache: Arc<BlockCache>,
    workspaces: Arc<crate::engine::execution::Workspaces>,
    source_statistics: BTreeSet<String>,
}
#[derive(Debug)]
pub struct MemtableFull;
impl std::fmt::Display for MemtableFull {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("memtable byte limit exceeded; checkpoint required")
    }
}
impl std::error::Error for MemtableFull {}
pub use crate::engine::capacity::MemoryPressure as PooledMemtableFull;
/// Reusable durable circuit; source deltas follow declared source-node order.
/// Every source is supplied on every tick, including empty deltas.
pub struct Relational<K: BatchData, V: BatchData> {
    engine: Runtime<K, V>,
    incarnation: Arc<()>,
    execution: Arc<Execution<K, V>>,
}
impl<K: BatchData, V: BatchData> Relational<K, V> {
    /// Bind validated declarations to executable callbacks and immutable storage.
    ///
    /// # Errors
    /// Rejects unsupported shapes, missing callbacks/state, and invalid resources.
    pub fn new(plan: Plan, operators: Operators<K, V>, settings: &Settings) -> Result<Self> {
        // Arbitrary weighted callers have no proof of output uniqueness.
        ensure!(
            plan.definition().output_path().is_some_and(|(_, path)| path.is_empty()),
            "missing relational output state"
        );
        Self::from_source_keys(plan, operators, settings, BTreeSet::new())
    }
    /// Internal capability boundary: the worker compiler proves complete source
    /// PK preservation from an imported snapshot and committed ordered full CDC.
    /// Arbitrary weighted batches/callbacks must use the strict public constructor.
    pub(crate) fn from_source_keys(
        plan: Plan,
        operators: Operators<K, V>,
        settings: &Settings,
        source_statistics: BTreeSet<String>,
    ) -> Result<Self> {
        circuit::validate(&plan, &operators, &source_statistics)?;
        let limits = settings.limits.validate()?;
        let mut cache = BlockCache::with_encoded(
            limits.cache_bytes,
            limits.cache_entries,
            settings.encoded_cache.clone(),
        )
        .with_capacity(
            settings
                .capacity
                .as_ref()
                .map(|capacity| (capacity.cache.clone(), capacity.pins.clone())),
        )?;
        cache.upload = settings.capacity.as_ref().map(|capacity| capacity.upload.clone());
        let cache = Arc::new(cache);
        if let Some(capacity) = &settings.capacity {
            let owner: Arc<dyn crate::engine::capacity::Reclaim> = cache.clone();
            capacity.cache.register(&owner)?;
        }
        let writers = plan
            .definition()
            .arrangements
            .iter()
            .map(|member| {
                Ok((
                    member.id.clone(),
                    Arrangement::new(
                        settings.store.clone(),
                        member.schema.clone(),
                        settings.block_rows,
                    )?
                    .with_cache(cache.clone()),
                ))
            })
            .collect::<Result<BTreeMap<_, _>>>()?;
        let entries = plan
            .definition()
            .arrangements
            .iter()
            .map(|member| {
                let writer = writers.get(&member.id).context("missing relational writer")?;
                Ok((
                    member.id.clone(),
                    Entry { schema: member.schema.clone(), trace: writer.empty() },
                ))
            })
            .collect::<Result<BTreeMap<_, _>>>()?;
        let execution = Arc::new(Execution {
            capacity: settings.capacity.clone(),
            plan,
            operators: Arc::new(operators),
            writers,
            limits,
            cache,
            workspaces: Arc::new(crate::engine::execution::Workspaces::new(
                limits.workspace_slots,
            )?),
            source_statistics,
        });
        Self::bind(execution, RelationalState { entries }, 0)
    }
    fn bind(
        execution: Arc<Execution<K, V>>,
        state: RelationalState<K, V>,
        time: u64,
    ) -> Result<Self> {
        let evaluator = execution.clone();
        let engine = Engine::restore(execution.plan.clone(), state, time, move |state, input| {
            let evaluator = evaluator.clone();
            async move { evaluator.evaluate(state, input, circuit::Staging::Memory).await }
        })?;
        Ok(Self { engine, execution, incarnation: Arc::new(()) })
    }
    /// Exact declaration, native layout, callback and codec identity.
    #[must_use]
    pub const fn plan(&self) -> &Plan {
        self.engine.plan()
    }
    /// Last committed logical tick, separate from source LSNs.
    #[must_use]
    pub fn time(&self) -> u64 {
        self.engine.time()
    }
    /// Maximum live run count across all maintained arrangements.
    #[must_use]
    pub fn run_count(&self) -> usize {
        self.engine
            .snapshot()
            .entries
            .values()
            .map(|entry| entry.trace.run_count())
            .max()
            .unwrap_or(0)
    }
    pub(crate) fn memtable_bytes(&self) -> Result<usize> {
        self.snapshot().entries.values().try_fold(0_usize, |bytes, entry| {
            bytes.checked_add(entry.trace.memory_charge()).context("memtable charge overflow")
        })
    }
    pub(crate) fn unsealed_run_count(&self) -> usize {
        self.snapshot()
            .entries
            .values()
            .map(|entry| entry.trace.unsealed_run_count())
            .max()
            .unwrap_or(0)
    }
    pub(crate) fn workspaces(&self) -> Arc<crate::engine::execution::Workspaces> {
        self.execution.workspaces.clone()
    }
    /// Resident cache usage and physical read counters.
    ///
    /// # Errors
    /// Returns cache lock errors.
    pub fn cache_stats(&self) -> Result<CacheStats> {
        self.execution.cache.stats()
    }
    #[cfg(test)]
    pub(crate) fn test_cache(&self) -> &Arc<BlockCache> {
        &self.execution.cache
    }
    fn checked_input<I: Into<Sealed<K, V>>>(
        &self,
        input: TimedBatch<Vec<I>>,
    ) -> Result<SealedTick<K, V>> {
        ensure!(
            input.batch.len() == self.plan().definition().sources.len(),
            "incomplete relational source tick"
        );
        let batch = input.batch.into_iter().map(Into::into).collect::<Vec<_>>();
        for sealed in &batch {
            if let Some(batch) = sealed.resident() {
                self.execution.limits.check_batch(batch)?;
            }
        }
        Ok(TimedBatch { time: input.time, batch })
    }
    /// Pin all committed arrangements at one boundary.
    #[must_use]
    pub fn snapshot(&self) -> Arc<RelationalState<K, V>> {
        self.engine.snapshot()
    }
    #[cfg(test)]
    pub(crate) async fn materialize_output(&self) -> Result<Batch<K, V>> {
        use crate::engine::reader::BatchReader as _;
        let (member, path) =
            self.plan().definition().output_path().context("missing output state")?;
        let snapshot = self.snapshot();
        let trace = snapshot.trace(&member.id)?;
        if path.is_empty() {
            return trace.materialize().await;
        }
        // Each linear projection distributes over the history. Only the final
        // oracle bag spans ticks and can exceed a single tick's limits.
        let mut output = crate::engine::BatchBuilder::default();
        let mut cursor = trace.cursor().await?;
        while let Some((key, value, weight)) = cursor.current() {
            let row = Batch::from_canonical(vec![((key.clone(), value.clone()), weight)])?;
            let mut rows = Sealed::from(row);
            for node in path {
                rows = self.execution.unary_sealed(node, &snapshot, &rows, self.time()).await?;
            }
            output.extend(&rows.materialize(self.execution.limits).await?);
            cursor.advance().await?;
        }
        output.finish()
    }
    /// Stage one synchronized delta tick without changing visibility.
    ///
    /// # Errors
    /// Returns input, tick, resource, arithmetic, callback or object errors.
    #[cfg(test)]
    pub(crate) async fn prepare<I: Into<Sealed<K, V>>>(
        &self,
        input: TimedBatch<Vec<I>>,
    ) -> Result<Prepared<K, V>> {
        self.prepare_staged(self.checked_input(input)?, circuit::Staging::UnprotectedObjects).await
    }
    /// Stage immutable objects under a live managed upload protection.
    ///
    /// # Errors
    /// Returns reservation, input, tick, operator or storage errors.
    pub(crate) async fn prepare_protected<I: Into<Sealed<K, V>>>(
        &self,
        input: TimedBatch<Vec<I>>,
        protection: &Protection,
    ) -> Result<Prepared<K, V>> {
        let input = self.checked_input(input)?;
        self.prepare_staged(input, circuit::Staging::Objects(protection.namespace()?)).await
    }
    async fn prepare_staged(
        &self,
        input: SealedTick<K, V>,
        staging: circuit::Staging<'_>,
    ) -> Result<Prepared<K, V>> {
        self.prepare_with(input, |state, input| self.execution.evaluate(state, input, staging))
            .await
    }
    /// Prepare a transaction in memory; retained source WAL supplies crash replay.
    ///
    /// # Errors
    /// Returns input, operator or resource limit failures without changing visibility.
    pub(crate) async fn prepare_memtable<I: Into<Sealed<K, V>>>(
        &self,
        input: TimedBatch<Vec<I>>,
        byte_limit: usize,
    ) -> Result<Prepared<K, V>> {
        self.prepare_memtable_profiled(input, byte_limit, &mut crate::timing::Profile::new(false))
            .await
    }
    pub(crate) async fn prepare_memtable_profiled<I: Into<Sealed<K, V>>>(
        &self,
        input: TimedBatch<Vec<I>>,
        byte_limit: usize,
        profile: &mut crate::timing::Profile,
    ) -> Result<Prepared<K, V>> {
        let input = self.checked_input(input)?;
        let execution = &self.execution;
        profile.mark("input_validation");
        self.prepare_with(input, move |state, input| async move {
            let (candidate, output) = execution
                .evaluate_profiled(state, input, circuit::Staging::Memory, profile)
                .await?;
            let mut bytes = 0_usize;
            for entry in candidate.entries.values() {
                bytes = bytes
                    .checked_add(entry.trace.memory_charge())
                    .context("memtable charge overflow")?;
                ensure!(bytes <= byte_limit, MemtableFull);
            }
            profile.mark("memory_accounting");
            if let Some(capacity) = &execution.capacity {
                let mut allocations = Vec::new();
                for entry in candidate.entries.values() {
                    allocations.extend(entry.trace.memory_allocations()?);
                }
                capacity.memtable.admit_memory(allocations)?;
            }
            Ok((candidate, output))
        })
        .await
    }
    async fn prepare_with<F: Future<Output = Evaluation<K, V>>>(
        &self,
        input: SealedTick<K, V>,
        evaluate: impl FnOnce(Arc<RelationalState<K, V>>, SealedTick<K, V>) -> F,
    ) -> Result<Prepared<K, V>> {
        let retained = input.batch.clone();
        let result = self.engine.prepare_using(input, evaluate).await;
        if result.as_ref().is_err_and(|error| {
            !error.is::<MemtableFull>()
                && !error.is::<PooledMemtableFull>()
                && !error.is::<crate::engine::execution::EvaluationFailed>()
        }) {
            for batch in &retained {
                batch.retain_failure();
            }
        }
        result
    }
    /// Install a candidate after authoritative publication when used durably.
    ///
    /// # Errors
    /// Rejects foreign or stale candidates.
    pub fn commit(&mut self, work: Prepared<K, V>) -> Result<TimedBatch<Batch<K, V>>> {
        self.engine.commit(work)
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod partition_tests;
