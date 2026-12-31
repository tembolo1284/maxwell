//! Maxwell market data server.
//!
//! This application serves as the composition root for the
//! Maxwell market data platform, integrating upstream ingestion,
//! sequencing, recovery, order book reconstruction, publication,
//! downstream distribution, and operational instrumentation.
//!
//! # Architecture
//!
//! The server follows a deterministic, single-owner processing
//! model. Mutable processing components are owned by the server
//! runtime rather than shared across independent worker threads.
//!
//! # Design principles
//!
//! - Deterministic event processing.
//! - Explicit component ownership.
//! - Bounded memory consumption.
//! - Explicit backpressure and error handling.
//! - Consistent snapshot and publication watermarks.
//! - Independent upstream and downstream sequence domains.
//! - Correctness before performance optimization.

#![forbid(unsafe_code)]

pub mod config;
pub mod downstream;
pub mod error;
mod floor;
pub mod metrics;
pub mod pipeline;
pub mod planck_recovery;
pub mod planck_snapshot;
pub mod recovery;
pub mod recovery_buffer;
pub mod recovery_worker;
pub mod replay_reconcile;
pub mod runtime;
pub mod server;
pub mod snapshot;
pub mod snapshot_install;
pub mod state;
pub mod tcp_recovery_config;
pub mod upstream;

pub mod recovery_coordinator;

pub mod tcp_recovery_runtime;

#[cfg(test)]
mod tcp_recovery_runtime_tests;

#[cfg(test)]
mod recovery_coordinator_tests;

#[cfg(test)]
mod snapshot_install_tests;
