//! Periodic control-plane polling intervals.
use anyhow::{Context, Result, ensure};

pub fn milliseconds(name: &str, default: u32) -> Result<u32> {
    let interval = match std::env::var(name) {
        Ok(value) => value.parse().with_context(|| format!("Invalid {name}"))?,
        Err(std::env::VarError::NotPresent) => default,
        Err(error) => return Err(error).with_context(|| format!("Invalid {name}")),
    };
    ensure!(interval >= 250, "{name} must be at least 250 ms");
    Ok(interval)
}
