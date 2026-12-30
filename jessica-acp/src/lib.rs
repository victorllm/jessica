//! ACP v1 protocol server, session state, durable index, event projection, and
//! client-terminal command backend.
//!
//! The crate consumes host-neutral [`AcpOptions`], a [`jessica_app::RuntimeManager`],
//! and a [`jessica_app::shutdown::ShutdownController`]. CLI argument parsing,
//! configuration loading, and process exit handling remain in the host binary.

#![deny(missing_docs)]

mod error;
mod events;
pub mod options;
mod server;
mod session;
pub mod store;
mod terminal;

pub use error::AcpError;
pub use options::AcpOptions;
pub use server::run;
