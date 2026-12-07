use super::TimedBatch;
use anyhow::{Result, ensure};
use std::{future::Future, pin::Pin, sync::Arc};
mod sealed {
    pub trait Sealed {}
    impl Sealed for super::Unregistered {}
    impl Sealed for crate::engine::plan::Plan {}
}
/// Sealed state contract for local unregistered graphs and registered plans.
pub trait Policy<S>: sealed::Sealed + Send + Sync + 'static {
    /// Validate one complete state at its logical boundary.
    ///
    /// # Errors
    /// Rejects a mismatched registered state layout, schema or clock.
    fn validate(&self, state: &S, time: u64) -> Result<()>;
}
/// Unregistered local graphs leave state validation to their evaluator.
pub struct Unregistered;
impl<S> Policy<S> for Unregistered {
    fn validate(&self, _state: &S, _time: u64) -> Result<()> {
        Ok(())
    }
}
impl<S: crate::engine::plan::State> Policy<S> for crate::engine::plan::Plan {
    fn validate(&self, state: &S, time: u64) -> Result<()> {
        self.validate_state(state, time)
    }
}
type Evaluation<S, O> = Pin<Box<dyn Future<Output = Result<(S, O)>> + Send>>;
type Evaluator<S, I, O> = dyn Fn(Arc<S>, TimedBatch<I>) -> Evaluation<S, O> + Send + Sync;
struct Boundary<S> {
    state: Arc<S>,
    time: u64,
}

/// Unpublished complete graph state/output, tied to its exact prior boundary.
pub struct PreparedGraph<S, O> {
    base: Arc<Boundary<S>>,
    next: Arc<Boundary<S>>,
    output: TimedBatch<O>,
}
impl<S, O> PreparedGraph<S, O> {
    #[cfg(test)]
    /// Logical boundary from which this delta tick was evaluated.
    #[must_use]
    pub fn base_time(&self) -> u64 {
        self.base.time
    }
    /// Pin the complete unpublished candidate for durable membership encoding.
    #[must_use]
    pub fn candidate(&self) -> Arc<S> {
        self.next.state.clone()
    }
    /// Inspect staged result deltas without publishing local visibility.
    #[must_use]
    pub const fn output(&self) -> &TimedBatch<O> {
        &self.output
    }
}
/// Typed acyclic delta-tick runtime with lifetime-bound graph semantics.
///
/// State must consist of immutable snapshots/owned values, never shared mutable
/// state. Evaluation may upload immutable objects but must not publish external
/// effects. This runtime provides local visibility, not durable publication.
pub struct Graph<S, I, O, P = Unregistered> {
    root: Arc<Boundary<S>>,
    evaluate: Arc<Evaluator<S, I, O>>,
    pub(crate) policy: P,
}
impl<S: Send + Sync + 'static, I: 'static, O: 'static> Graph<S, I, O> {
    /// Bind an explicit typed operator graph and its immutable initial state.
    /// Every node must use the incoming tick and stage its state before returning.
    pub fn new<F: Future<Output = Result<(S, O)>> + Send + 'static>(
        initial: S,
        evaluate: impl Fn(Arc<S>, TimedBatch<I>) -> F + Send + Sync + 'static,
    ) -> Self {
        Self::at_boundary(initial, 0, evaluate)
    }
    pub(crate) fn at_boundary<F: Future<Output = Result<(S, O)>> + Send + 'static>(
        initial: S,
        time: u64,
        evaluate: impl Fn(Arc<S>, TimedBatch<I>) -> F + Send + Sync + 'static,
    ) -> Self {
        Self::with_policy(initial, time, Unregistered, evaluate)
    }
}
impl<S: Send + Sync + 'static, I: 'static, O: 'static, P: Policy<S>> Graph<S, I, O, P> {
    pub(crate) fn with_policy<F: Future<Output = Result<(S, O)>> + Send + 'static>(
        initial: S,
        time: u64,
        policy: P,
        evaluate: impl Fn(Arc<S>, TimedBatch<I>) -> F + Send + Sync + 'static,
    ) -> Self {
        Self {
            root: Arc::new(Boundary { state: Arc::new(initial), time }),
            evaluate: Arc::new(move |state, input| Box::pin(evaluate(state, input))),
            policy,
        }
    }
    /// Pin all graph state at one committed boundary.
    #[must_use]
    pub fn snapshot(&self) -> Arc<S> {
        self.root.state.clone()
    }
    /// Last committed logical delta tick.
    #[must_use]
    pub fn time(&self) -> u64 {
        self.root.time
    }
    /// Evaluate the fixed graph without changing its visibility boundary.
    ///
    /// # Errors
    /// Rejects wrong ticks and propagates every node's failure.
    pub async fn prepare(&self, input: TimedBatch<I>) -> Result<PreparedGraph<S, O>> {
        self.prepare_using(input, |state, input| (self.evaluate)(state, input)).await
    }
    pub(crate) async fn prepare_using<F: Future<Output = Result<(S, O)>>>(
        &self,
        input: TimedBatch<I>,
        evaluate: impl FnOnce(Arc<S>, TimedBatch<I>) -> F,
    ) -> Result<PreparedGraph<S, O>> {
        ensure!(self.root.time.checked_add(1) == Some(input.time), "out-of-order graph tick");
        let time = input.time;
        let (state, output) = evaluate(self.snapshot(), input).await?;
        self.policy.validate(&state, time)?;
        Ok(PreparedGraph {
            base: self.root.clone(),
            next: Arc::new(Boundary { state: Arc::new(state), time }),
            output: TimedBatch { time, batch: output },
        })
    }
    /// Publish every staged node through one root assignment.
    ///
    /// # Errors
    /// Rejects foreign/stale work without changing state or returning its output.
    pub fn commit(&mut self, prepared: PreparedGraph<S, O>) -> Result<TimedBatch<O>> {
        self.validate_prepared(&prepared)?;
        self.root = prepared.next;
        Ok(prepared.output)
    }
    /// Check ownership and freshness before starting external durable publication.
    /// Hold exclusive ownership of this runtime across publication and local commit.
    ///
    /// # Errors
    /// Rejects a preparation evaluated by another runtime or from an older root.
    pub fn validate_prepared(&self, prepared: &PreparedGraph<S, O>) -> Result<()> {
        ensure!(Arc::ptr_eq(&self.root, &prepared.base), "foreign or stale graph preparation");
        Ok(())
    }
}

/// Unpublished physical maintenance, with no logical output or time advance.
pub struct PreparedMaintenance<S> {
    base: Arc<Boundary<S>>,
    next: Arc<Boundary<S>>,
}
impl<S> PreparedMaintenance<S> {
    /// Pin equivalence-checked physical state before durable membership publication.
    #[must_use]
    pub fn candidate(&self) -> Arc<S> {
        self.next.state.clone()
    }
}
impl<S: Send + Sync + 'static, I: 'static, O: 'static, P: Policy<S>> Graph<S, I, O, P> {
    /// Check maintenance belongs to the current immutable boundary.
    ///
    /// # Errors
    /// Rejects foreign or stale physical candidates.
    pub fn validate_maintenance(&self, prepared: &PreparedMaintenance<S>) -> Result<()> {
        ensure!(Arc::ptr_eq(&self.root, &prepared.base), "foreign or stale graph maintenance");
        Ok(())
    }
    /// Stage physical maintenance over immutable state at the current boundary.
    /// The callback must use equivalence-checked arrangement compaction only.
    ///
    /// # Errors
    /// Returns maintenance errors without changing the root.
    pub async fn prepare_maintenance<F: Future<Output = Result<S>>>(
        &self,
        maintain: impl FnOnce(Arc<S>) -> F,
    ) -> Result<PreparedMaintenance<S>> {
        let state = maintain(self.snapshot()).await?;
        self.policy.validate(&state, self.time())?;
        Ok(PreparedMaintenance {
            base: self.root.clone(),
            next: Arc::new(Boundary { state: Arc::new(state), time: self.time() }),
        })
    }
    /// Publish equivalent physical state without emitting a logical edge.
    ///
    /// # Errors
    /// Rejects stale or foreign maintenance without changing visibility.
    pub fn commit_maintenance(&mut self, prepared: PreparedMaintenance<S>) -> Result<()> {
        self.validate_maintenance(&prepared)?;
        self.root = prepared.next;
        Ok(())
    }
}
