//! Verified source registration and slot-consistent bootstrap primitives.
mod contract;
mod layout;
pub use crate::semantics::Environment;
mod copy;
pub use copy::SnapshotReader;
mod control;
pub use contract::{Column, Contract, Relation};
pub use control::{Export, Identity};

// The text protocol round-trips finite floats and infinities. It collapses
// distinct NaN bit patterns, which are observable through float8send.
pub(crate) fn validate_wire_value(oid: u32, value: Option<&str>) -> anyhow::Result<()> {
    anyhow::ensure!(
        oid != 701 || value != Some("NaN"),
        crate::engine::execution::PlanFault("float8 NaN requires binary source transport")
    );
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests;
