use super::Plan;
use crate::engine::trace::Manifest;
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

/// One named coarse arrangement membership at a complete query boundary.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Membership {
    /// Registered arrangement name.
    pub id: String,
    /// Exact key/value codec and ordering identity.
    pub schema: String,
    /// Coarse immutable run references, logical time and physical generation.
    pub trace: Manifest,
}
/// Metadata checkpoint; source progress and sink publication are separate work.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Checkpoint {
    /// Identity covering the full registered graph.
    pub plan_identity: String,
    /// Complete transaction-ordered query boundary.
    pub time: u64,
    /// Every registered arrangement, with no hidden or extra state.
    pub arrangements: Vec<Membership>,
}
/// Object membership exported by the durable executors.
pub trait DurableState: super::State {
    fn memberships(&self) -> Result<Vec<Membership>>;
}
impl Checkpoint {
    pub(crate) fn new(plan: &Plan, time: u64, arrangements: Vec<Membership>) -> Result<Self> {
        let checkpoint = Self { plan_identity: plan.identity().into(), time, arrangements };
        checkpoint.validate(plan)?;
        Ok(checkpoint)
    }

    /// Verify plan identity, exact memberships, schemas, clocks and run codecs.
    ///
    /// # Errors
    /// Rejects incompatible, duplicate, incomplete, or inconsistent checkpoints.
    pub fn validate(&self, plan: &Plan) -> Result<()> {
        ensure!(self.plan_identity == plan.identity(), "checkpoint plan mismatch");
        ensure!(
            self.arrangements.len() == plan.definition().arrangements.len(),
            "checkpoint membership count mismatch"
        );
        let mut seen = BTreeSet::new();
        for member in &self.arrangements {
            ensure!(
                plan.definition()
                    .arrangements
                    .iter()
                    .any(|expected| expected.id == member.id && expected.schema == member.schema)
                    && seen.insert(&member.id)
                    && member.trace.time == self.time,
                "checkpoint arrangement schema/clock/membership mismatch"
            );
            member.trace.validate(&member.schema)?;
        }
        Ok(())
    }
}
