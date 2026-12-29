//! Portable trace evidence bundles and offline verification.
//!
//! `jessica trace export` writes the validated trace chains and the legacy rows
//! consumed by the mirror check into a self-contained JSON document.
//! `jessica trace verify-bundle` reconstructs each chain in a private in-memory
//! store, re-runs the same structural, semantic, and mirror checks, and verifies
//! the aggregate digest. It never opens, creates, or migrates the configured
//! event store, so a bundle can be audited on a machine that has no database.
//!
//! The aggregate digest is tamper-evident only relative to an externally kept
//! value. A writer able to rewrite the whole bundle can recompute every digest;
//! compare the aggregate with a value recorded elsewhere, for example through
//! `--expect`, to detect that case. The bundle is not a signature.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

use jessica_core::trace::TurnId;
use jessica_core::types::SessionId;
use jessica_memory::{
    EventStore, StoredTraceTurn, Timestamp, TombstoneKind, TraceEvidenceEntry, TraceTombstone,
    lifecycle_digest, trace_bundle_digest, verify_exported_trace,
};
use serde::{Deserialize, Serialize};

use crate::error::EvidenceError;
use crate::paths::EvidencePaths;
use crate::trace_manifest::{ManifestTombstone, ManifestTurn, TraceManifest};
use crate::trace_sign::{SignatureEnvelope, SignaturePayload, TrustStore};
use crate::trace_verify::{
    LegacyIndex, SignatureReport, TraceProblem, TraceSelection, TraceStatus, TraceSummary,
    TrustOptions, TurnVerification, all_verified, entries_for_trace, exported_legacy_rows,
    is_structural_trace_error, print_verification_text, pruned_verification, structural_failure,
    summarize, verify_entries, verify_stored_turn,
};

/// Version of the bundle document structure without tombstones.
const BUNDLE_VERSION: u32 = 1;

/// Version of the bundle document structure with tombstones.
const BUNDLE_VERSION_V2: u32 = 2;

/// Identifier of the bundle encoding without tombstones.
const BUNDLE_FORMAT: &str = "jessica.trace.bundle.v1";

/// Identifier of the bundle encoding with tombstones.
const BUNDLE_FORMAT_V2: &str = "jessica.trace.bundle.v2";

/// Version of the signed bundle document structure.
const BUNDLE_VERSION_V3: u32 = 3;

/// Identifier of the signed bundle encoding.
const BUNDLE_FORMAT_V3: &str = "jessica.trace.bundle.v3";

/// Version of the bundle verification report.
const REPORT_VERSION: u32 = 1;

/// Maximum bundle file size accepted by the offline verifier.
const MAX_BUNDLE_BYTES: u64 = 64 * 1024 * 1024;

/// A self-contained trace evidence bundle.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct TraceBundle {
    /// Bundle structure version.
    bundle_version: u32,
    /// Bundle encoding identifier.
    bundle_format: String,
    /// Lowercase hex aggregate digest over the sorted turn chains.
    aggregate_digest: String,
    /// Turns in ascending turn-id order.
    turns: Vec<BundleTurn>,
    /// Immutable tombstones exported with a v2/v3 bundle, sorted by turn id.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    tombstones: Vec<BundleTombstone>,
    /// Embedded bundle-level signatures, present only in a v3 bundle.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    signatures: Vec<SignatureEnvelope>,
}

/// One tombstone inside a v2 bundle.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct BundleTombstone {
    /// Turn whose evidence was removed.
    turn_id: String,
    /// `pruned` or `forgotten`.
    kind: String,
    /// Digest of the complete chain before deletion.
    original_digest: String,
    /// Number of trace entries before deletion.
    original_last_seq: u64,
    /// Original turn creation timestamp in milliseconds.
    original_created_at: i64,
    /// Removal timestamp in milliseconds.
    removed_at: i64,
    /// Removal reason.
    reason: String,
    /// Payload JSON bytes released.
    released_bytes: u64,
}

impl From<&TraceTombstone> for BundleTombstone {
    fn from(tombstone: &TraceTombstone) -> Self {
        Self {
            turn_id: tombstone.turn_id.to_string(),
            kind: tombstone.kind.as_str().to_owned(),
            original_digest: tombstone.original_digest.clone(),
            original_last_seq: tombstone.original_last_seq,
            original_created_at: tombstone.original_created_at.as_millis(),
            removed_at: tombstone.removed_at.as_millis(),
            reason: tombstone.reason.clone(),
            released_bytes: tombstone.released_bytes,
        }
    }
}

impl BundleTombstone {
    /// Reconstructs the memory tombstone used by the lifecycle digest.
    fn to_tombstone(&self) -> TraceTombstone {
        TraceTombstone {
            turn_id: TurnId::new(self.turn_id.clone()),
            kind: TombstoneKind::from_db_label(&self.kind).unwrap_or(TombstoneKind::Pruned),
            original_digest: self.original_digest.clone(),
            original_last_seq: self.original_last_seq,
            original_created_at: Timestamp::from_millis(self.original_created_at),
            removed_at: Timestamp::from_millis(self.removed_at),
            reason: self.reason.clone(),
            released_bytes: self.released_bytes,
        }
    }
}

/// One turn inside a bundle.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct BundleTurn {
    /// Turn identifier.
    turn_id: String,
    /// Whether the trace ends with `turn_ended`.
    closed: bool,
    /// Lowercase hex digest declared by the exporter.
    digest: String,
    /// Trace entries in sequence order.
    entries: Vec<BundleEntry>,
    /// Legacy rows consumed by the mirror check, in trace-entry order.
    legacy: Vec<BundleLegacyRow>,
}

/// One trace entry inside a bundle.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct BundleEntry {
    /// One-based sequence number.
    seq: u64,
    /// Milliseconds since the Unix epoch.
    timestamp: i64,
    /// Exact trace envelope JSON.
    payload_json: String,
}

/// One legacy mirror row inside a bundle.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct BundleLegacyRow {
    /// Legacy event session id.
    session_id: String,
    /// Legacy event timestamp in milliseconds since the Unix epoch.
    timestamp: i64,
    /// Exact legacy event JSON text.
    payload_json: String,
}

/// Stable JSON shape of one bundle verification run.
#[derive(Debug, Serialize)]
struct BundleVerifyReport {
    /// Report structure version.
    report_version: u32,
    /// Bundle encoding identifier.
    bundle_format: String,
    /// Aggregate-digest outcome.
    bundle: BundleSummary,
    /// Per-turn results.
    turns: Vec<TurnVerification>,
    /// Aggregate counts.
    summary: TraceSummary,
    /// Embedded and detached signature results.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    signatures: Vec<SignatureReport>,
    /// Detached turn-set manifest comparison, when requested.
    #[serde(skip_serializing_if = "Option::is_none")]
    manifest: Option<ManifestReport>,
}

/// Manifest comparison attached to a bundle verification report.
#[derive(Debug, Clone, Serialize)]
struct ManifestReport {
    /// Turn-set digest declared by the manifest.
    declared_turn_set_digest: String,
    /// Turn-set digest recomputed from the bundle.
    computed_turn_set_digest: String,
    /// Manifest problems.
    problems: Vec<TraceProblem>,
}

/// Aggregate-digest state for one bundle.
#[derive(Debug, Serialize)]
struct BundleSummary {
    /// Aggregate digest declared by the bundle.
    declared_digest: String,
    /// Aggregate recomputed from the verified turn chains, when available.
    computed_digest: Option<String>,
    /// Externally recorded aggregate required by `--expect`.
    expected_digest: Option<String>,
    /// Findings about the bundle as a whole.
    problems: Vec<TraceProblem>,
}

impl BundleVerifyReport {
    /// Returns whether the bundle and every selected trace are acceptable.
    fn all_verified(&self, allow_open: bool) -> bool {
        self.bundle.problems.is_empty()
            && all_verified(&self.turns, allow_open)
            && self
                .manifest
                .as_ref()
                .is_none_or(|manifest| manifest.problems.is_empty())
    }

    /// Renders the one-line summary used by text output and failures.
    fn failure_summary(&self) -> String {
        let mut summary = self.summary.line();
        if !self.bundle.problems.is_empty() {
            summary.push_str(&format!("; {} bundle problems", self.bundle.problems.len()));
        }
        if let Some(manifest) = &self.manifest
            && !manifest.problems.is_empty()
        {
            summary.push_str(&format!("; {} manifest problems", manifest.problems.len()));
        }
        summary
    }
}

/// Runs one `trace export` invocation.
pub(crate) async fn run_export(
    paths: &EvidencePaths,
    selection: TraceSelection,
    out: PathBuf,
    allow_open: bool,
    sign: Option<PathBuf>,
    manifest: Option<PathBuf>,
) -> Result<(), EvidenceError> {
    let database = paths.require_database()?;
    let display = out.display().to_string();
    let manifest_display = manifest.as_ref().map(|path| path.display().to_string());
    let sign_for_write = sign.clone();
    let manifest_for_write = manifest.clone();
    let (count, tombstones, aggregate) = tokio::task::spawn_blocking(move || {
        write_bundle(
            &database,
            &selection,
            &out,
            allow_open,
            sign_for_write.as_deref(),
            manifest_for_write.as_deref(),
        )
    })
    .await
    .map_err(EvidenceError::TraceTask)??;
    if tombstones == 0 {
        println!("exported {count} turn(s) to {display}");
    } else {
        println!("exported {count} turn(s) and {tombstones} tombstone(s) to {display}");
    }
    if let Some(key) = sign {
        println!("signed with {}", key.display());
    }
    if let Some(manifest) = manifest_display {
        println!("manifest {manifest}");
    }
    println!("aggregate {aggregate}");
    Ok(())
}

/// Opens the store read-only and writes one bundle.
fn write_bundle(
    database: &Path,
    selection: &TraceSelection,
    out: &Path,
    allow_open: bool,
    sign_key: Option<&Path>,
    manifest: Option<&Path>,
) -> Result<(usize, usize, String), EvidenceError> {
    let store = EventStore::open_audit(database)?;
    let traces = load_export_traces(&store, selection)?;

    let mut turns = Vec::with_capacity(traces.len());
    for trace in &traces {
        let (verification, _) = verify_stored_turn(&store, trace);
        if let Some(reason) = rejection_reason(&verification, allow_open) {
            return Err(EvidenceError::TraceExportFailed { summary: reason });
        }
        let legacy = exported_legacy_rows(&store, trace).map_err(|message| {
            EvidenceError::TraceExportFailed {
                summary: format!(
                    "turn `{}` cannot supply legacy mirror evidence: {message}",
                    trace.turn_id()
                ),
            }
        })?;
        turns.push(BundleTurn {
            turn_id: trace.turn_id().to_string(),
            closed: trace.closed(),
            digest: trace.digest().to_owned(),
            entries: trace
                .events()
                .iter()
                .map(|entry| BundleEntry {
                    seq: entry.seq(),
                    timestamp: entry.timestamp().as_millis(),
                    payload_json: entry.payload_json().to_owned(),
                })
                .collect(),
            legacy: legacy
                .into_iter()
                .map(|(session_id, timestamp, payload_json)| BundleLegacyRow {
                    session_id: session_id.to_string(),
                    timestamp: timestamp.as_millis(),
                    payload_json,
                })
                .collect(),
        });
    }

    let references: Vec<&StoredTraceTurn> = traces.iter().collect();
    let tombstones = store.trace_tombstones()?;
    let bundle_tombstones: Vec<BundleTombstone> =
        tombstones.iter().map(BundleTombstone::from).collect();
    let live: Vec<(TurnId, String)> = traces
        .iter()
        .map(|trace| (trace.turn_id().clone(), trace.digest().to_owned()))
        .collect();
    let (bundle_version, bundle_format, aggregate_digest, signatures) = if let Some(key_path) =
        sign_key
    {
        let aggregate = lifecycle_digest(&live, &tombstones)?;
        let key = crate::trace_sign::KeyPair::load(key_path)?;
        let payload = SignaturePayload::bundle(
            BUNDLE_FORMAT_V3,
            BUNDLE_VERSION_V3,
            aggregate.clone(),
            u64::try_from(turns.len()).unwrap_or(u64::MAX),
            u64::try_from(bundle_tombstones.len()).unwrap_or(u64::MAX),
        );
        let envelope = SignatureEnvelope::sign(payload, &key, crate::trace_sign::now_rfc3339())?;
        (
            BUNDLE_VERSION_V3,
            BUNDLE_FORMAT_V3,
            aggregate,
            vec![envelope],
        )
    } else if tombstones.is_empty() {
        (
            BUNDLE_VERSION,
            BUNDLE_FORMAT,
            trace_bundle_digest(&references)?,
            Vec::new(),
        )
    } else {
        (
            BUNDLE_VERSION_V2,
            BUNDLE_FORMAT_V2,
            lifecycle_digest(&live, &tombstones)?,
            Vec::new(),
        )
    };
    let bundle = TraceBundle {
        bundle_version,
        bundle_format: bundle_format.to_owned(),
        aggregate_digest: aggregate_digest.clone(),
        turns,
        tombstones: bundle_tombstones,
        signatures,
    };
    let mut encoded = serde_json::to_vec_pretty(&bundle).map_err(EvidenceError::TraceReport)?;
    encoded.push(b'\n');
    write_private_output(out, &encoded).map_err(|source| EvidenceError::TraceBundleWrite {
        path: out.to_path_buf(),
        source,
    })?;
    if let Some(path) = manifest {
        let manifest_turns = bundle
            .turns
            .iter()
            .map(|turn| ManifestTurn {
                turn_id: turn.turn_id.clone(),
                digest: turn.digest.clone(),
            })
            .collect();
        let manifest_tombstones = bundle
            .tombstones
            .iter()
            .map(|tombstone| ManifestTombstone {
                turn_id: tombstone.turn_id.clone(),
                kind: tombstone.kind.clone(),
                original_digest: tombstone.original_digest.clone(),
            })
            .collect();
        let manifest = TraceManifest::new(
            bundle.aggregate_digest.clone(),
            crate::trace_sign::now_rfc3339(),
            manifest_turns,
            manifest_tombstones,
        )
        .map_err(|message| EvidenceError::TraceBundleInvalid { message })?;
        let bytes = manifest
            .to_bytes()
            .map_err(|message| EvidenceError::TraceBundleInvalid { message })?;
        write_private_output(path, &bytes).map_err(|source| EvidenceError::TraceBundleWrite {
            path: path.to_path_buf(),
            source,
        })?;
    }
    Ok((
        bundle.turns.len(),
        bundle.tombstones.len(),
        aggregate_digest,
    ))
}

/// Writes an exported evidence file with owner-only permissions on Unix.
fn write_private_output(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;

    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let name = path.file_name().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "output path has no file name",
        )
    })?;
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|duration| duration.as_nanos())
        .unwrap_or(0);
    let temp = parent.join(format!(
        ".{}.tmp-{}-{nanos}",
        name.to_string_lossy(),
        std::process::id()
    ));

    let result = (|| {
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt as _;
            options.mode(0o600);
        }
        let mut file = options.open(&temp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(&temp, path)?;
        if let Ok(directory) = std::fs::File::open(parent) {
            let _ = directory.sync_all();
        }
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&temp);
    }
    result
}

/// Loads every selected trace, rejecting structural corruption.
fn load_export_traces(
    store: &EventStore,
    selection: &TraceSelection,
) -> Result<Vec<StoredTraceTurn>, EvidenceError> {
    match selection {
        TraceSelection::Turn(turn_id) => {
            let requested = TurnId::new(turn_id.clone());
            match store.trace_turn(&requested) {
                Ok(Some(trace)) => Ok(vec![trace]),
                Ok(None) => match store.trace_tombstone(&requested)? {
                    Some(_) => Err(EvidenceError::TraceExportFailed {
                        summary: format!(
                            "turn `{turn_id}` was pruned; export its tombstone with `trace export --all`"
                        ),
                    }),
                    None => Err(EvidenceError::UnknownTurn {
                        turn_id: turn_id.clone(),
                    }),
                },
                Err(error) if is_structural_trace_error(&error) => {
                    Err(EvidenceError::TraceExportFailed {
                        summary: format!("turn `{turn_id}` cannot be exported: {error}"),
                    })
                }
                Err(error) => Err(EvidenceError::TraceStore(error)),
            }
        }
        TraceSelection::All => {
            let mut summaries = store.trace_turns(usize::MAX)?;
            summaries.sort_by(|left, right| left.turn_id().as_str().cmp(right.turn_id().as_str()));
            let mut traces = Vec::with_capacity(summaries.len());
            for summary in summaries {
                let turn_id = summary.turn_id();
                match store.trace_turn(turn_id) {
                    Ok(Some(trace)) => traces.push(trace),
                    Ok(None) => {
                        return Err(EvidenceError::TraceExportFailed {
                            summary: format!(
                                "turn `{turn_id}` disappeared while the bundle was being built"
                            ),
                        });
                    }
                    Err(error) if is_structural_trace_error(&error) => {
                        return Err(EvidenceError::TraceExportFailed {
                            summary: format!("turn `{turn_id}` cannot be exported: {error}"),
                        });
                    }
                    Err(error) => return Err(EvidenceError::TraceStore(error)),
                }
            }
            Ok(traces)
        }
    }
}

/// Returns why a verified trace may not be exported, if it may not.
fn rejection_reason(verification: &TurnVerification, allow_open: bool) -> Option<String> {
    let first_problem = verification
        .problems
        .first()
        .map(|problem| format!("{}: {}", problem.kind, problem.message))
        .unwrap_or_else(|| "no problem details were recorded".to_owned());
    match verification.status {
        TraceStatus::Ok => None,
        TraceStatus::Open if allow_open => None,
        TraceStatus::Open => Some(format!(
            "turn `{}` is open; open traces can only be exported with `--all --allow-open`",
            verification.turn_id
        )),
        TraceStatus::Invalid => Some(format!(
            "turn `{}` is invalid ({first_problem})",
            verification.turn_id
        )),
        TraceStatus::Pruned => Some(format!(
            "turn `{}` was pruned; export its tombstone with `trace export --all`",
            verification.turn_id
        )),
    }
}

/// Runs one `trace verify-bundle` invocation without touching an event store.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_verify_bundle(
    bundle: PathBuf,
    json: bool,
    allow_open: bool,
    expect: Option<String>,
    signatures: Vec<PathBuf>,
    trust: TrustOptions,
    require_signature: bool,
    manifest: Option<PathBuf>,
) -> Result<(), EvidenceError> {
    let display = bundle.display().to_string();
    let report = tokio::task::spawn_blocking(move || {
        build_bundle_report(
            &bundle,
            expect.as_deref(),
            &signatures,
            &trust,
            require_signature,
            manifest.as_deref(),
        )
    })
    .await
    .map_err(EvidenceError::TraceTask)??;

    if json {
        let rendered = serde_json::to_string_pretty(&report).map_err(EvidenceError::TraceReport)?;
        println!("{rendered}");
    } else {
        print_bundle_text(&report, &display);
    }

    if !report.all_verified(allow_open) {
        return Err(EvidenceError::TraceVerificationFailed {
            summary: report.failure_summary(),
        });
    }
    Ok(())
}

/// Reads, validates, and verifies one bundle.
fn build_bundle_report(
    path: &Path,
    expect: Option<&str>,
    detached_signatures: &[PathBuf],
    trust: &TrustOptions,
    require_signature: bool,
    manifest: Option<&Path>,
) -> Result<BundleVerifyReport, EvidenceError> {
    let bytes = read_bundle(path)?;
    let mut bundle: TraceBundle =
        serde_json::from_slice(&bytes).map_err(|source| EvidenceError::TraceBundleDecode {
            path: path.to_path_buf(),
            source,
        })?;
    validate_bundle(&bundle)?;
    bundle
        .turns
        .sort_by(|left, right| left.turn_id.cmp(&right.turn_id));
    bundle
        .tombstones
        .sort_by(|left, right| left.turn_id.cmp(&right.turn_id));

    let mut turns = Vec::with_capacity(bundle.turns.len() + bundle.tombstones.len());
    let mut recomputed = Vec::with_capacity(bundle.turns.len());
    for turn in &bundle.turns {
        let entries: Vec<TraceEvidenceEntry> = turn
            .entries
            .iter()
            .map(|entry| {
                TraceEvidenceEntry::new(
                    entry.seq,
                    Timestamp::from_millis(entry.timestamp),
                    entry.payload_json.clone(),
                )
            })
            .collect();
        match verify_exported_trace(&TurnId::new(turn.turn_id.clone()), turn.closed, &entries) {
            Ok(trace) => {
                turns.push(verify_bundle_turn(turn, &trace));
                recomputed.push(trace);
            }
            Err(error) if is_structural_trace_error(&error) => {
                turns.push(structural_failure(turn.turn_id.clone(), error.to_string()));
            }
            Err(error) => return Err(EvidenceError::TraceStore(error)),
        }
    }

    let tombstone_values: Vec<TraceTombstone> = bundle
        .tombstones
        .iter()
        .map(BundleTombstone::to_tombstone)
        .collect();
    for tombstone in &tombstone_values {
        turns.push(pruned_verification(tombstone));
    }
    turns.sort_by(|left, right| left.turn_id.cmp(&right.turn_id));

    let computed_digest = if recomputed.len() == bundle.turns.len() {
        if matches!(bundle.bundle_version, BUNDLE_VERSION_V2 | BUNDLE_VERSION_V3) {
            let live: Vec<(TurnId, String)> = recomputed
                .iter()
                .map(|trace| (trace.turn_id().clone(), trace.digest().to_owned()))
                .collect();
            Some(lifecycle_digest(&live, &tombstone_values)?)
        } else {
            let references: Vec<&StoredTraceTurn> = recomputed.iter().collect();
            Some(trace_bundle_digest(&references)?)
        }
    } else {
        None
    };

    let mut problems = Vec::new();
    match &computed_digest {
        Some(computed) if computed == &bundle.aggregate_digest => {}
        Some(computed) => problems.push(TraceProblem::new(
            None,
            "digest_mismatch",
            format!(
                "bundle aggregate digest mismatch: declared {}, computed {computed}",
                bundle.aggregate_digest
            ),
        )),
        None => problems.push(TraceProblem::new(
            None,
            "digest_unavailable",
            "cannot compute the bundle aggregate because one or more turns are structurally invalid"
                .to_owned(),
        )),
    }
    if let Some(expected) = expect {
        match &computed_digest {
            Some(computed) if computed == expected => {}
            Some(computed) => problems.push(TraceProblem::new(
                None,
                "digest_mismatch",
                format!("bundle aggregate digest mismatch: expected {expected}, found {computed}"),
            )),
            None => problems.push(TraceProblem::new(
                None,
                "digest_unavailable",
                "cannot check --expect because the bundle aggregate is unavailable".to_owned(),
            )),
        }
    }

    let expected_signature = SignaturePayload::bundle(
        bundle.bundle_format.clone(),
        bundle.bundle_version,
        bundle.aggregate_digest.clone(),
        u64::try_from(bundle.turns.len()).unwrap_or(u64::MAX),
        u64::try_from(bundle.tombstones.len()).unwrap_or(u64::MAX),
    );
    let (signature_reports, signature_problems) = verify_bundle_signatures(
        &bundle,
        &expected_signature,
        detached_signatures,
        trust,
        require_signature,
    )?;
    problems.extend(signature_problems);

    let manifest_report = if let Some(path) = manifest {
        let loaded = TraceManifest::load(path)
            .map_err(|message| EvidenceError::TraceBundleInvalid { message })?;
        let turns = bundle
            .turns
            .iter()
            .map(|turn| ManifestTurn {
                turn_id: turn.turn_id.clone(),
                digest: turn.digest.clone(),
            })
            .collect::<Vec<_>>();
        let tombstones = bundle
            .tombstones
            .iter()
            .map(|tombstone| ManifestTombstone {
                turn_id: tombstone.turn_id.clone(),
                kind: tombstone.kind.clone(),
                original_digest: tombstone.original_digest.clone(),
            })
            .collect::<Vec<_>>();
        let verification = loaded.verify(&bundle.aggregate_digest, &turns, &tombstones);
        let mut manifest_problems = Vec::new();
        if !verification.aggregate_matches {
            manifest_problems.push(TraceProblem::new(
                None,
                "manifest_aggregate_mismatch",
                format!(
                    "manifest binds aggregate {} but the bundle declares {}",
                    loaded.bundle_aggregate_digest, bundle.aggregate_digest
                ),
            ));
        }
        for turn_id in &verification.missing_turns {
            manifest_problems.push(TraceProblem::new(
                None,
                "manifest_turn_missing",
                format!("manifest turn `{turn_id}` is missing from the bundle"),
            ));
        }
        for turn_id in &verification.extra_turns {
            manifest_problems.push(TraceProblem::new(
                None,
                "manifest_turn_extra",
                format!("bundle turn `{turn_id}` is not in the manifest"),
            ));
        }
        for turn_id in &verification.mismatched_turns {
            manifest_problems.push(TraceProblem::new(
                None,
                "manifest_turn_mismatch",
                format!("manifest and bundle digests differ for turn `{turn_id}`"),
            ));
        }
        for turn_id in &verification.missing_tombstones {
            manifest_problems.push(TraceProblem::new(
                None,
                "manifest_tombstone_missing",
                format!("manifest tombstone `{turn_id}` is missing from the bundle"),
            ));
        }
        for turn_id in &verification.extra_tombstones {
            manifest_problems.push(TraceProblem::new(
                None,
                "manifest_tombstone_extra",
                format!("bundle tombstone `{turn_id}` is not in the manifest"),
            ));
        }
        for turn_id in &verification.mismatched_tombstones {
            manifest_problems.push(TraceProblem::new(
                None,
                "manifest_tombstone_mismatch",
                format!("manifest and bundle tombstone metadata differ for `{turn_id}`"),
            ));
        }
        if !verification.turn_set_matches {
            manifest_problems.push(TraceProblem::new(
                None,
                "manifest_turn_set_mismatch",
                format!(
                    "manifest turn-set digest {} does not match the bundle {}",
                    verification.declared_turn_set_digest, verification.computed_turn_set_digest
                ),
            ));
        }
        Some(ManifestReport {
            declared_turn_set_digest: verification.declared_turn_set_digest,
            computed_turn_set_digest: verification.computed_turn_set_digest,
            problems: manifest_problems,
        })
    } else {
        None
    };

    let summary = summarize(&turns);
    Ok(BundleVerifyReport {
        report_version: match bundle.bundle_version {
            BUNDLE_VERSION_V3 => 3,
            BUNDLE_VERSION_V2 => 2,
            _ => REPORT_VERSION,
        },
        bundle_format: bundle.bundle_format.clone(),
        bundle: BundleSummary {
            declared_digest: bundle.aggregate_digest,
            computed_digest,
            expected_digest: expect.map(str::to_owned),
            problems,
        },
        turns,
        summary,
        signatures: signature_reports,
        manifest: manifest_report,
    })
}

/// Verifies embedded and detached bundle signatures.
fn verify_bundle_signatures(
    bundle: &TraceBundle,
    expected: &SignaturePayload,
    detached: &[PathBuf],
    trust: &TrustOptions,
    require_signature: bool,
) -> Result<(Vec<SignatureReport>, Vec<TraceProblem>), EvidenceError> {
    let trust_store = match trust {
        TrustOptions::None => None,
        TrustOptions::PublicKey(path) => Some(TrustStore::from_public_key(path)?),
        TrustOptions::Directory(path) => Some(TrustStore::from_dir(path)?),
    };
    let mut envelopes = bundle.signatures.clone();
    for path in detached {
        envelopes.push(SignatureEnvelope::load(path)?);
    }
    if envelopes.is_empty() {
        let mut reports = Vec::new();
        if require_signature {
            reports.push(SignatureReport {
                status: "missing".to_owned(),
                key_id: "none".to_owned(),
                signed_at: "none".to_owned(),
                message: Some(
                    "the bundle is unsigned and --require-signature was given".to_owned(),
                ),
            });
            return Ok((
                reports,
                vec![TraceProblem::new(
                    None,
                    "signature_required",
                    "the bundle has no embedded or detached signature".to_owned(),
                )],
            ));
        }
        reports.push(SignatureReport {
            status: "unsigned".to_owned(),
            key_id: "none".to_owned(),
            signed_at: "none".to_owned(),
            message: Some("the bundle carries no signature".to_owned()),
        });
        return Ok((reports, Vec::new()));
    }

    let mut reports = Vec::with_capacity(envelopes.len());
    let mut any_valid = false;
    for envelope in &envelopes {
        let mut result = SignatureReport {
            status: "invalid".to_owned(),
            key_id: envelope.key_id().to_owned(),
            signed_at: envelope.signed_at().to_owned(),
            message: None,
        };
        if envelope.payload() != expected {
            result.message = Some(
                "the signature subject does not match this bundle's aggregate digest and counts"
                    .to_owned(),
            );
        } else if let Some(store) = &trust_store {
            match envelope.verify(store) {
                Ok(()) => {
                    result.status = "valid".to_owned();
                    any_valid = true;
                }
                Err(crate::trace_sign::SignatureError::Untrusted(key)) => {
                    result.status = "untrusted".to_owned();
                    result.message = Some(format!("key `{key}` is not in the trust source"));
                }
                Err(error) => {
                    result.status = "invalid".to_owned();
                    result.message = Some(error.to_string());
                }
            }
        } else {
            result.status = "untrusted".to_owned();
            result.message = Some(
                "no --public-key or --trust-dir was supplied; the signature was not trusted"
                    .to_owned(),
            );
        }
        reports.push(result);
    }

    let mut problems = Vec::new();
    if !any_valid {
        problems.push(TraceProblem::new(
            None,
            "signature_invalid",
            "no supplied bundle signature verified against the aggregate digest".to_owned(),
        ));
    }
    Ok((reports, problems))
}

/// Verifies one reconstructed trace against the bundle's semantic evidence.
fn verify_bundle_turn(turn: &BundleTurn, trace: &StoredTraceTurn) -> TurnVerification {
    let entries = entries_for_trace(trace);
    let mut legacy = LegacyIndex::new();
    for row in &turn.legacy {
        let key = (
            SessionId::new(row.session_id.clone()),
            Timestamp::from_millis(row.timestamp),
            row.payload_json.clone(),
        );
        *legacy.entry(key).or_insert(0) += 1;
    }

    let mut verification = verify_entries(
        &turn.turn_id,
        trace.closed(),
        &entries,
        Some(legacy),
        Vec::new(),
    );
    verification.digest = Some(trace.digest().to_owned());
    if turn.digest != trace.digest() {
        verification.problems.push(TraceProblem::new(
            None,
            "digest_mismatch",
            format!(
                "bundle turn digest mismatch: declared {}, recomputed {}",
                turn.digest,
                trace.digest()
            ),
        ));
        verification.status = TraceStatus::Invalid;
    }
    verification
}

/// Reads a bundle after enforcing the size limit.
fn read_bundle(path: &Path) -> Result<Vec<u8>, EvidenceError> {
    let metadata = std::fs::metadata(path).map_err(|source| EvidenceError::TraceBundleRead {
        path: path.to_path_buf(),
        source,
    })?;
    if metadata.len() > MAX_BUNDLE_BYTES {
        return Err(bundle_too_large(path, metadata.len()));
    }
    let bytes = std::fs::read(path).map_err(|source| EvidenceError::TraceBundleRead {
        path: path.to_path_buf(),
        source,
    })?;
    let length = u64::try_from(bytes.len()).unwrap_or(u64::MAX);
    if length > MAX_BUNDLE_BYTES {
        return Err(bundle_too_large(path, length));
    }
    Ok(bytes)
}

/// Builds the structured size-limit error.
fn bundle_too_large(path: &Path, bytes: u64) -> EvidenceError {
    EvidenceError::TraceBundleTooLarge {
        path: path.to_path_buf(),
        bytes,
        limit: MAX_BUNDLE_BYTES,
    }
}

/// Validates the bundle header, digests, tombstones, and uniqueness.
fn validate_bundle(bundle: &TraceBundle) -> Result<(), EvidenceError> {
    match bundle.bundle_version {
        BUNDLE_VERSION => {
            if bundle.bundle_format != BUNDLE_FORMAT {
                return Err(EvidenceError::TraceBundleFormat {
                    found: bundle.bundle_format.clone(),
                });
            }
            if !bundle.tombstones.is_empty() {
                return Err(EvidenceError::TraceBundleInvalid {
                    message: "a v1 bundle must not contain tombstones".to_owned(),
                });
            }
            if !bundle.signatures.is_empty() {
                return Err(EvidenceError::TraceBundleInvalid {
                    message: "a v1 bundle must not contain signatures".to_owned(),
                });
            }
        }
        BUNDLE_VERSION_V2 => {
            if bundle.bundle_format != BUNDLE_FORMAT_V2 {
                return Err(EvidenceError::TraceBundleFormat {
                    found: bundle.bundle_format.clone(),
                });
            }
            if !bundle.signatures.is_empty() {
                return Err(EvidenceError::TraceBundleInvalid {
                    message: "a v2 bundle must not contain signatures".to_owned(),
                });
            }
        }
        BUNDLE_VERSION_V3 => {
            if bundle.bundle_format != BUNDLE_FORMAT_V3 {
                return Err(EvidenceError::TraceBundleFormat {
                    found: bundle.bundle_format.clone(),
                });
            }
        }
        found => {
            return Err(EvidenceError::TraceBundleVersion {
                found,
                supported: BUNDLE_VERSION_V3,
            });
        }
    }
    if !is_canonical_sha256(&bundle.aggregate_digest) {
        return Err(EvidenceError::TraceBundleDigest {
            field: "aggregate_digest",
            value: bundle.aggregate_digest.clone(),
        });
    }
    let mut seen = BTreeSet::new();
    for turn in &bundle.turns {
        if !is_canonical_sha256(&turn.digest) {
            return Err(EvidenceError::TraceBundleDigest {
                field: "turn digest",
                value: turn.digest.clone(),
            });
        }
        if !seen.insert(turn.turn_id.as_str()) {
            return Err(EvidenceError::TraceBundleDuplicateTurn {
                turn_id: turn.turn_id.clone(),
            });
        }
    }
    for tombstone in &bundle.tombstones {
        if tombstone.turn_id.is_empty() {
            return Err(EvidenceError::TraceBundleInvalid {
                message: "a tombstone has an empty turn id".to_owned(),
            });
        }
        if !seen.insert(tombstone.turn_id.as_str()) {
            return Err(EvidenceError::TraceBundleDuplicateTurn {
                turn_id: tombstone.turn_id.clone(),
            });
        }
        if !is_canonical_sha256(&tombstone.original_digest) {
            return Err(EvidenceError::TraceBundleDigest {
                field: "tombstone original_digest",
                value: tombstone.original_digest.clone(),
            });
        }
        if TombstoneKind::from_db_label(&tombstone.kind).is_none() {
            return Err(EvidenceError::TraceBundleInvalid {
                message: format!(
                    "tombstone `{}` has an invalid kind `{}`",
                    tombstone.turn_id, tombstone.kind
                ),
            });
        }
        if tombstone.original_last_seq == 0 {
            return Err(EvidenceError::TraceBundleInvalid {
                message: format!(
                    "tombstone `{}` has a zero original_last_seq",
                    tombstone.turn_id
                ),
            });
        }
    }
    Ok(())
}

/// Returns whether `value` is 64 lowercase hexadecimal characters.
fn is_canonical_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

/// Renders a bundle report for humans.
fn print_bundle_text(report: &BundleVerifyReport, path: &str) {
    println!("bundle {path} turns={}", report.turns.len());
    match &report.bundle.computed_digest {
        Some(computed) => println!("  aggregate {computed}"),
        None => println!("  aggregate unavailable"),
    }
    println!("  declared {}", report.bundle.declared_digest);
    if let Some(expected) = &report.bundle.expected_digest {
        println!("  expected {expected}");
    }
    for problem in &report.bundle.problems {
        println!("  [{}] {}", problem.kind, problem.message);
    }
    for signature in &report.signatures {
        println!("  signature {} {}", signature.status, signature.key_id);
        if let Some(message) = &signature.message {
            println!("    {message}");
        }
    }
    if let Some(manifest) = &report.manifest {
        println!(
            "  manifest turn_set {} computed {}",
            manifest.declared_turn_set_digest, manifest.computed_turn_set_digest
        );
        for problem in &manifest.problems {
            println!("  [{}] {}", problem.kind, problem.message);
        }
    }
    print_verification_text(&report.turns, report.summary);
}
