//! Host-resolved paths used by evidence operations.

use std::path::{Path, PathBuf};

use crate::error::EvidenceError;

/// Event-store path resolved by the host CLI from its configuration.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EvidencePaths {
    database: Option<PathBuf>,
}

impl EvidencePaths {
    /// Creates evidence paths from an optional resolved event-store database path.
    pub fn new(database: Option<PathBuf>) -> Self {
        Self { database }
    }

    /// Returns the configured event-store path when one exists.
    pub fn database(&self) -> Option<&Path> {
        self.database.as_deref()
    }

    /// Returns the event-store path or the stable `trace requires` error.
    pub fn require_database(&self) -> Result<PathBuf, EvidenceError> {
        self.database
            .clone()
            .ok_or(EvidenceError::TraceRequiresEventStore)
    }
}
