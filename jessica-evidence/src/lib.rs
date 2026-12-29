//! Portable trace evidence verification, replay, digest, signing, bundles, and
//! trace lifecycle operations.
//!
//! The crate operates on already-resolved event-store paths and returns
//! structured reports and errors. CLI argument parsing, terminal rendering,
//! and process exit handling remain in the host binary.

#![deny(missing_docs)]

mod error;
mod paths;
mod time;

pub mod trace_audit;
pub mod trace_bundle;
pub mod trace_digest;
pub mod trace_lifecycle;
pub mod trace_manifest;
pub mod trace_replay;
pub mod trace_sign;
pub mod trace_verify;

pub use error::EvidenceError;
pub use paths::EvidencePaths;
