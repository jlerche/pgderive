//! `PostgreSQL` incremental view maintenance, built one verified slice at a time.

mod acknowledged;
pub(crate) mod catalog;
pub(crate) mod compiler;
pub use compiler::SourceSpan;
mod configuration;
mod connection;
mod diagnostics;
pub(crate) mod engine;
mod harness;
mod listener;
mod numeric;
mod outcome;
mod postgres;
mod replication;
mod semantics;
pub(crate) mod source;
mod storage;
mod temporal;
mod timing;
mod transaction;
mod weighted;
pub mod worker;

pub use configuration::{Config, Postgres};
pub use connection::SqlConnection;
pub use harness::{RecoveryReport, ReplicationScenario, run_harness, run_recovery};
pub use listener::listen;
pub use source::Identity;
