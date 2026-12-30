//! Application assembly for the governed Jessica runtime.
//!
//! This crate owns the host-side engine ports, tool catalog, memory/skill
//! assemblies, delegated child tool factory, and runtime manager used by
//! `jessica-cli` and `jessica-acp`. It does not parse command-line arguments or
//! render terminal/protocol output.

#![deny(missing_docs)]

pub mod acceptance_check;
pub mod approval;
pub mod config_map;
pub mod delegation;
pub mod engine_ports;
pub mod error;
pub mod governance;
pub mod ids;
pub mod manager;
pub mod memory;
pub mod provider;
pub mod runtime;
pub mod shutdown;
pub mod skills;
pub mod tools;

pub use error::{AppError, RuntimeUnavailable};
pub use jessica_engine::TurnOutcome;
pub use manager::{
    RuntimeManager, assemble_runtime, assemble_runtime_with_metrics, open_event_recorder,
};
pub use runtime::{
    AppCommandBackend, LoadedWasmTool, ResumeOutcome, RuntimeAssembly, TurnRequest, TurnScope,
    load_wasm_tools,
};
pub use shutdown::{ShutdownController, ShutdownSignal};
