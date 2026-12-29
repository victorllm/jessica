//! Neutral observability primitives for Jessica.
//!
//! This crate depends on no Jessica domain crates. Composition roots translate
//! configuration into settings and initialize process-wide output; libraries
//! only emit `tracing` events or use injected handles.
//!
//! The [`logging`] module is enabled by the `logging` feature so metric-only
//! consumers do not pull in the subscriber implementation.

#![deny(missing_docs)]

#[cfg(feature = "logging")]
pub mod logging;
pub mod metrics;
