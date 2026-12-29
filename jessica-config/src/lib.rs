//! Configuration schema, parsing, validation, and hot reload for Jessica.
//!
//! This crate is intentionally independent of the engine, harness, providers,
//! tools, and runtime implementation crates. Hosts map [`HarnessConfig`] into
//! those runtime-specific types in their assembly layer.

#![deny(missing_docs)]

mod defaults;
mod error;
mod schema;
mod watch;

pub use error::ConfigError;
pub use schema::*;
pub use watch::{ConfigObserver, ConfigWatchEvent, ConfigWatcher};
