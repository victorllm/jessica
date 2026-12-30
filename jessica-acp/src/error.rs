//! Structured failures raised by the ACP server and session store.

use std::path::PathBuf;

use thiserror::Error;

use crate::store::AcpStoreError;

/// Errors produced while starting or serving the ACP transport.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum AcpError {
    /// The ACP transport or protocol layer failed.
    #[error("ACP transport failed: {0}")]
    Transport(#[from] agent_client_protocol::Error),
    /// The startup workspace root could not be canonicalized.
    #[error("failed to canonicalize the ACP workspace root `{path}`: {source}")]
    CanonicalizeRoot {
        /// Requested root path.
        path: String,
        /// Underlying filesystem error.
        #[source]
        source: std::io::Error,
    },
    /// The blocking canonicalization task failed.
    #[error("ACP workspace root canonicalization task failed: {0}")]
    CanonicalizeRootTask(#[source] tokio::task::JoinError),
    /// Session persistence was configured without an event store.
    #[error("ACP session recovery requires trace persistence (`profile.trace = \"strict\"`)")]
    PersistenceWithoutEvents,
    /// The event store could not be opened for persisted session recovery.
    #[error("event store failure: {0}")]
    Events(#[from] jessica_engine::RecorderError),
    /// The ACP session index could not be opened or updated.
    #[error("ACP session store failure: {0}")]
    Store(#[from] AcpStoreError),
    /// A path could not be represented in the expected form.
    #[error("invalid ACP path `{path}`")]
    InvalidPath {
        /// Offending path.
        path: PathBuf,
    },
}
