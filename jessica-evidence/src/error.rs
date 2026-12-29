//! Structured failures raised by evidence verification, replay, and export.

use std::path::PathBuf;

use thiserror::Error;

/// Errors produced while auditing, verifying, replaying, signing, or exporting
/// trace evidence.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum EvidenceError {
    /// The evidence operation requires an event store that was not configured.
    #[error("`trace` requires trace persistence (`profile.trace = \"strict\"`)")]
    TraceRequiresEventStore,
    /// A trace subcommand received conflicting or invalid options.
    #[error("invalid trace command: {message}")]
    InvalidTraceCommand {
        /// Human-readable validation failure.
        message: String,
    },
    /// The requested turn trace does not exist.
    #[error("turn `{turn_id}` was not found in the event store")]
    UnknownTurn {
        /// Turn id that could not be found.
        turn_id: String,
    },
    /// The read-only event store could not be opened or read.
    #[error("trace command could not access the event store: {0}")]
    TraceStore(#[from] jessica_memory::EventStoreError),
    /// The blocking trace task failed.
    #[error("trace task failed: {0}")]
    TraceTask(#[source] tokio::task::JoinError),
    /// The trace report could not be serialized.
    #[error("failed to serialize the trace report: {0}")]
    TraceReport(#[source] serde_json::Error),
    /// A turn's digest could not be computed from trustworthy evidence.
    #[error("cannot compute a trace digest for turn `{turn_id}`: {message}")]
    TraceDigestFailed {
        /// Turn whose chain could not be validated.
        turn_id: String,
        /// Description of the evidence failure.
        message: String,
    },
    /// One or more traces failed verification.
    #[error("trace verification failed: {summary}")]
    TraceVerificationFailed {
        /// One-line summary of the report.
        summary: String,
    },
    /// The trace is valid evidence but the replay engine cannot exercise it.
    #[error("turn `{turn_id}` cannot be replay-verified: {reason}")]
    TraceReplayUnsupported {
        /// Turn whose parity check could not run.
        turn_id: String,
        /// Why the trace is outside the replayable subset.
        reason: String,
    },
    /// Multiple valid traces cannot be exercised by the replay engine.
    #[error("{count} turn(s) cannot be replay-verified: {turns}")]
    TraceReplayUnsupportedBatch {
        /// Number of affected turns.
        count: usize,
        /// Comma-separated affected turn ids.
        turns: String,
    },
    /// The parent attempt replayed, but delegated child lanes are unsupported.
    #[error("turn `{turn_id}` replay is partial: {reason}")]
    TraceReplayPartial {
        /// Turn whose child evidence is outside the replayable subset.
        turn_id: String,
        /// How many child lanes could not be replayed.
        reason: String,
    },
    /// Multiple valid traces replayed only partially.
    #[error("{count} turn(s) have partial replay: {turns}")]
    TraceReplayPartialBatch {
        /// Number of affected turns.
        count: usize,
        /// Comma-separated affected turn ids.
        turns: String,
    },
    /// A trace could not be exported as portable evidence.
    #[error("trace export failed: {summary}")]
    TraceExportFailed {
        /// One-line reason for the refusal.
        summary: String,
    },
    /// A retention pass could not be planned or applied.
    #[error("trace prune failed: {summary}")]
    TracePruneFailed {
        /// One-line reason for the refusal.
        summary: String,
    },
    /// A privacy deletion could not be planned or applied.
    #[error("trace forget failed: {summary}")]
    TraceForgetFailed {
        /// One-line reason for the refusal.
        summary: String,
    },
    /// A trace audit found one or more consistency problems.
    #[error("trace audit found inconsistencies: {summary}")]
    TraceAuditFailed {
        /// Stable finding count/summary.
        summary: String,
    },
    /// A bundle file could not be inspected or read.
    #[error("failed to read trace bundle `{path}`: {source}")]
    TraceBundleRead {
        /// Bundle path that could not be read.
        path: PathBuf,
        /// Underlying filesystem error.
        #[source]
        source: std::io::Error,
    },
    /// A bundle exceeded the offline verifier's size limit.
    #[error("trace bundle `{path}` is {bytes} bytes, exceeding the {limit}-byte limit")]
    TraceBundleTooLarge {
        /// Bundle path that was rejected.
        path: PathBuf,
        /// Observed file size.
        bytes: u64,
        /// Maximum accepted size.
        limit: u64,
    },
    /// A bundle file was not valid JSON for the bundle schema.
    #[error("failed to decode trace bundle `{path}`: {source}")]
    TraceBundleDecode {
        /// Bundle path that could not be decoded.
        path: PathBuf,
        /// Underlying JSON error.
        #[source]
        source: serde_json::Error,
    },
    /// A bundle used an unsupported structure version.
    #[error("trace bundle version {found} is unsupported; this build supports version {supported}")]
    TraceBundleVersion {
        /// Version declared by the bundle.
        found: u32,
        /// Version supported by this build.
        supported: u32,
    },
    /// A bundle used an unrecognized format identifier.
    #[error("trace bundle format `{found}` is unsupported")]
    TraceBundleFormat {
        /// Format identifier declared by the bundle.
        found: String,
    },
    /// A bundle's version, format, and tombstone fields are inconsistent.
    #[error("trace bundle is invalid: {message}")]
    TraceBundleInvalid {
        /// Description of the inconsistency.
        message: String,
    },
    /// A bundle listed the same turn more than once.
    #[error("trace bundle contains turn `{turn_id}` more than once")]
    TraceBundleDuplicateTurn {
        /// Turn that was repeated.
        turn_id: String,
    },
    /// A bundle digest field was not canonical lowercase SHA-256 hex.
    #[error("trace bundle {field} is not 64 lowercase hexadecimal characters: `{value}`")]
    TraceBundleDigest {
        /// Field that failed validation.
        field: &'static str,
        /// Rejected value.
        value: String,
    },
    /// A bundle could not be written.
    #[error("failed to write trace bundle `{path}`: {source}")]
    TraceBundleWrite {
        /// Destination path.
        path: PathBuf,
        /// Underlying filesystem error.
        #[source]
        source: std::io::Error,
    },
    /// A signing, key, or trust-store operation failed.
    #[error("signature error: {0}")]
    Signature(#[from] crate::trace_sign::SignatureError),
}
