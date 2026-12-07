//! Read-only digest reporting for recorded turn traces.
//!
//! `jessica trace digest` opens the configured event store through the same
//! audit path as `trace verify`, validates each selected turn's hash chain, and
//! prints the resulting digest. It never creates, migrates, or modifies the
//! database and never calls a model or a tool.
//!
//! The default `--all` report covers live turns only, preserving the
//! `jessica.trace.digest.v1` contract. `--all --include-pruned` adds a
//! `jessica.trace.lifecycle.v1` full-state digest over live turn digests and
//! tombstones, so retention does not silently disappear from the audit view.
//! A single pruned turn is reported as a tombstone and requires
//! `--allow-pruned` to exit successfully.
//!
//! The digest proves that the stored trace bytes have not changed since the
//! digest was recorded. It is not a signature: a writer able to rewrite the
//! whole database can recompute the chain. Comparing the output with an
//! externally kept value, or passing it to `trace verify --expect`, anchors it.

use std::path::{Path, PathBuf};

use jessica_core::trace::TurnId;
use jessica_memory::{EventStore, StoredTraceTurn, TraceTombstone};
use serde::Serialize;

use crate::app::CliError;
use crate::config::HarnessConfig;
use crate::trace_verify::{TraceSelection, event_store_path, is_structural_trace_error};

/// Version of the default live-only digest report.
const REPORT_VERSION: u32 = 1;

/// Version of the digest report when tombstones are included or reported.
const LIFECYCLE_REPORT_VERSION: u32 = 2;

/// Identifier of the per-turn digest encoding.
pub(crate) const DIGEST_FORMAT: &str = "jessica.trace.digest.v1";

/// Identifier of the full-state lifecycle digest encoding.
pub(crate) const LIFECYCLE_DIGEST_FORMAT: &str = "jessica.trace.lifecycle.v1";

/// Stable JSON shape of one digest run.
#[derive(Debug, Serialize)]
struct DigestReport {
    /// Report structure version.
    report_version: u32,
    /// Per-turn digest encoding identifier.
    digest_format: &'static str,
    /// Per-turn results, sorted by turn id.
    turns: Vec<TurnDigest>,
    /// Tombstoned turns, present only with `--include-pruned` or a pruned turn.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pruned: Vec<PrunedDigest>,
    /// Full-state digest, present only with `--all --include-pruned`.
    #[serde(skip_serializing_if = "Option::is_none")]
    lifecycle_digest: Option<String>,
    /// Full-state digest encoding identifier.
    #[serde(skip_serializing_if = "Option::is_none")]
    lifecycle_digest_format: Option<&'static str>,
}

/// One live turn's verified digest.
#[derive(Debug, Serialize)]
struct TurnDigest {
    /// Turn whose chain was digested.
    turn_id: String,
    /// Lowercase hex SHA-256 digest.
    digest: String,
    /// Whether the trace ends with `turn_ended`.
    closed: bool,
    /// Number of entries covered by the digest.
    entries: u64,
}

/// One tombstoned turn's original digest and metadata.
#[derive(Debug, Serialize)]
struct PrunedDigest {
    /// Turn whose evidence was removed.
    turn_id: String,
    /// `pruned` or `forgotten`.
    kind: String,
    /// Digest of the complete chain before deletion.
    original_digest: String,
    /// Number of trace entries before deletion.
    original_last_seq: u64,
    /// Original turn creation timestamp.
    original_created_at: i64,
    /// Removal timestamp.
    removed_at: i64,
    /// Removal reason.
    reason: String,
    /// Payload JSON bytes released.
    released_bytes: u64,
}

/// Options for signing a digest while reporting it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DigestSignOptions {
    /// Private key file.
    pub(crate) key: PathBuf,
    /// Detached signature output path.
    pub(crate) out: PathBuf,
    /// Whether an existing signature file may be overwritten.
    pub(crate) force: bool,
}

struct BuiltDigest {
    report: DigestReport,
    pruned_total: usize,
}

/// Runs one `trace digest` invocation.
pub(crate) async fn run_command(
    config: &HarnessConfig,
    root: &Path,
    selection: TraceSelection,
    json: bool,
    include_pruned: bool,
    allow_pruned: bool,
    sign: Option<DigestSignOptions>,
) -> Result<(), CliError> {
    let database = event_store_path(config, root)?;
    let render_selection = selection.clone();
    let build_selection = selection.clone();
    let built = tokio::task::spawn_blocking(move || {
        build_report(&database, &build_selection, include_pruned)
    })
    .await
    .map_err(CliError::TraceTask)??;

    if let Some(sign) = &sign {
        let verification =
            crate::trace_verify::verify_selection_report(config, root, &selection).await?;
        if !verification.is_signable(&selection) {
            return Err(CliError::TraceVerificationFailed {
                summary: "only fully verified traces can be signed".to_owned(),
            });
        }
        let payload = payload_for_signing(&built.report, &selection, include_pruned)?;
        crate::trace_sign::sign_payload_to_file(&payload, &sign.key, &sign.out, sign.force)?;
        eprintln!("signature: {}", sign.out.display());
    }

    if json {
        let rendered =
            serde_json::to_string_pretty(&built.report).map_err(CliError::TraceReport)?;
        println!("{rendered}");
    } else {
        print_text(&built.report, &render_selection);
    }

    if matches!(render_selection, TraceSelection::Turn(_))
        && !allow_pruned
        && let Some(pruned) = built.report.pruned.first()
    {
        return Err(CliError::TraceDigestFailed {
            turn_id: pruned.turn_id.clone(),
            message: "the turn's evidence was pruned; rerun with --allow-pruned to accept it"
                .to_owned(),
        });
    }
    if matches!(render_selection, TraceSelection::All) && !include_pruned && built.pruned_total > 0
    {
        eprintln!(
            "jessica: {} pruned turn(s) are excluded from the live digest; use `--all --include-pruned` for the full-state digest",
            built.pruned_total
        );
    }
    Ok(())
}

/// Builds the verified payload that `trace sign` should sign.
///
/// `--all` always signs the full-state lifecycle digest, so `--include-pruned`
/// is not required for signing; the full state is the safer subject.
pub(crate) async fn build_signable(
    config: &HarnessConfig,
    root: &Path,
    selection: &TraceSelection,
    _include_pruned: bool,
) -> Result<crate::trace_sign::SignaturePayload, CliError> {
    let verification =
        crate::trace_verify::verify_selection_report(config, root, selection).await?;
    if !verification.is_signable(selection) {
        return Err(CliError::TraceVerificationFailed {
            summary: "only fully verified traces can be signed".to_owned(),
        });
    }
    let database = event_store_path(config, root)?;
    let selection = selection.clone();
    tokio::task::spawn_blocking(move || {
        let built = build_report(&database, &selection, true)?;
        payload_for_signing(&built.report, &selection, true)
    })
    .await
    .map_err(CliError::TraceTask)?
}

/// Converts a verified digest report into its signature payload.
fn payload_for_signing(
    report: &DigestReport,
    selection: &TraceSelection,
    include_pruned: bool,
) -> Result<crate::trace_sign::SignaturePayload, CliError> {
    match selection {
        TraceSelection::Turn(turn_id) => {
            let turn = report
                .turns
                .first()
                .ok_or_else(|| CliError::TraceDigestFailed {
                    turn_id: turn_id.clone(),
                    message: "pruned evidence cannot be signed".to_owned(),
                })?;
            Ok(crate::trace_sign::SignaturePayload::turn(
                turn.turn_id.clone(),
                DIGEST_FORMAT,
                turn.digest.clone(),
                turn.entries,
            ))
        }
        TraceSelection::All => {
            if !include_pruned {
                return Err(CliError::InvalidTraceCommand {
                    message: "`trace digest --sign --all` requires --include-pruned".to_owned(),
                });
            }
            let digest =
                report
                    .lifecycle_digest
                    .clone()
                    .ok_or_else(|| CliError::InvalidTraceCommand {
                        message: "the lifecycle digest is unavailable".to_owned(),
                    })?;
            Ok(crate::trace_sign::SignaturePayload::lifecycle(
                LIFECYCLE_DIGEST_FORMAT,
                digest,
                u64::try_from(report.turns.len()).unwrap_or(u64::MAX),
                u64::try_from(report.pruned.len()).unwrap_or(u64::MAX),
            ))
        }
    }
}

/// Opens the store read-only and validates every selected chain.
fn build_report(
    database: &Path,
    selection: &TraceSelection,
    include_pruned: bool,
) -> Result<BuiltDigest, CliError> {
    let store = EventStore::open_audit(database)?;
    match selection {
        TraceSelection::Turn(turn_id) => {
            let requested = TurnId::new(turn_id.clone());
            match load_trace(&store, &requested)? {
                Some(trace) => Ok(BuiltDigest {
                    report: DigestReport {
                        report_version: REPORT_VERSION,
                        digest_format: DIGEST_FORMAT,
                        turns: vec![turn_digest(&trace)],
                        pruned: Vec::new(),
                        lifecycle_digest: None,
                        lifecycle_digest_format: None,
                    },
                    pruned_total: 0,
                }),
                None => match store.trace_tombstone(&requested)? {
                    Some(tombstone) => Ok(BuiltDigest {
                        report: DigestReport {
                            report_version: LIFECYCLE_REPORT_VERSION,
                            digest_format: DIGEST_FORMAT,
                            turns: Vec::new(),
                            pruned: vec![pruned_digest(&tombstone)],
                            lifecycle_digest: None,
                            lifecycle_digest_format: None,
                        },
                        pruned_total: 1,
                    }),
                    None => Err(CliError::UnknownTurn {
                        turn_id: turn_id.clone(),
                    }),
                },
            }
        }
        TraceSelection::All => {
            let mut summaries = store.trace_turns(usize::MAX)?;
            summaries.sort_by(|left, right| left.turn_id().as_str().cmp(right.turn_id().as_str()));
            let mut traces = Vec::with_capacity(summaries.len());
            for summary in summaries {
                let trace = load_trace(&store, summary.turn_id())?.ok_or_else(|| {
                    CliError::TraceDigestFailed {
                        turn_id: summary.turn_id().to_string(),
                        message: "the turn head disappeared during digesting".to_owned(),
                    }
                })?;
                traces.push(trace);
            }
            let tombstones = store.trace_tombstones()?;
            let mut report = DigestReport {
                report_version: REPORT_VERSION,
                digest_format: DIGEST_FORMAT,
                turns: traces.iter().map(turn_digest).collect(),
                pruned: Vec::new(),
                lifecycle_digest: None,
                lifecycle_digest_format: None,
            };
            if include_pruned {
                report.report_version = LIFECYCLE_REPORT_VERSION;
                report.pruned = tombstones.iter().map(pruned_digest).collect();
                report.lifecycle_digest = Some(store.trace_lifecycle_digest()?);
                report.lifecycle_digest_format = Some(LIFECYCLE_DIGEST_FORMAT);
            }
            Ok(BuiltDigest {
                report,
                pruned_total: tombstones.len(),
            })
        }
    }
}

/// Loads one turn, converting evidence corruption into a digest failure.
fn load_trace(store: &EventStore, turn_id: &TurnId) -> Result<Option<StoredTraceTurn>, CliError> {
    match store.trace_turn(turn_id) {
        Ok(trace) => Ok(trace),
        Err(error) if is_structural_trace_error(&error) => Err(CliError::TraceDigestFailed {
            turn_id: turn_id.to_string(),
            message: error.to_string(),
        }),
        Err(error) => Err(CliError::TraceStore(error)),
    }
}

/// Projects one validated live trace into its report row.
fn turn_digest(trace: &StoredTraceTurn) -> TurnDigest {
    TurnDigest {
        turn_id: trace.turn_id().to_string(),
        digest: trace.digest().to_owned(),
        closed: trace.closed(),
        entries: u64::try_from(trace.events().len()).unwrap_or(u64::MAX),
    }
}

/// Projects one tombstone into its report row.
fn pruned_digest(tombstone: &TraceTombstone) -> PrunedDigest {
    PrunedDigest {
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

/// Renders the report for humans.
///
/// A single live turn prints only the digest so it can be captured directly.
/// An all-turns run prints one `turn_id<TAB>digest` line per live turn in
/// ascending turn-id order. `--include-pruned` adds `turn_id<TAB>pruned<TAB>digest`
/// rows and a final `lifecycle<TAB>digest` line.
fn print_text(report: &DigestReport, selection: &TraceSelection) {
    match selection {
        TraceSelection::Turn(_) => {
            if let Some(turn) = report.turns.first() {
                println!("{}", turn.digest);
            } else if let Some(pruned) = report.pruned.first() {
                println!(
                    "pruned\t{}\t{}\tkind={}\treason={}",
                    pruned.turn_id, pruned.original_digest, pruned.kind, pruned.reason
                );
            }
        }
        TraceSelection::All => {
            for turn in &report.turns {
                println!("{}\t{}", turn.turn_id, turn.digest);
            }
            for pruned in &report.pruned {
                println!("{}\tpruned\t{}", pruned.turn_id, pruned.original_digest);
            }
            if let Some(digest) = &report.lifecycle_digest {
                println!("lifecycle\t{digest}");
            }
        }
    }
}
