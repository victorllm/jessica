//! Retention pruning and privacy deletion for recorded traces.
//!
//! Both commands first plan against an audit snapshot: they enumerate live
//! turn heads, select candidates deterministically, and run the same
//! structural, semantic, and legacy-mirror verification used by
//! `trace verify`. A non-dry-run then opens the store read-write and performs
//! the deletion in one transaction. The storage layer revalidates the closed
//! state, digest, and shared-session conflicts before it writes a tombstone.
//!
//! `trace prune` never deletes an open or invalid turn and skips turns whose
//! sessions are still referenced by a surviving turn. `trace forget` refuses
//! the whole request on any conflict instead of partially deleting. Neither
//! command touches memory, skills, artifacts, or ACP indexes.

use std::collections::BTreeSet;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use jessica_core::trace::TurnId;
use jessica_core::types::SessionId;
use jessica_memory::{
    EventStore, ForgetRequest, LifecycleTurnRequest, PruneRequest, Timestamp, TraceTurnMetrics,
};
use serde::Serialize;

use crate::error::EvidenceError;
use crate::paths::EvidencePaths;
use crate::trace_verify::{TraceStatus, is_structural_trace_error, verify_stored_turn};

/// Version of the JSON lifecycle report.
const REPORT_VERSION: u32 = 1;

/// Retention selection for `trace prune`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PruneSelection {
    /// Delete closed turns whose end time is at or before `now - duration_ms`.
    OlderThan(u64),
    /// Keep the newest N closed turns.
    Keep(usize),
    /// Delete the oldest closed turns until trace payload bytes fit the budget.
    MaxBytes(u64),
}

/// Deletion unit for `trace forget`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ForgetSelection {
    /// Forget one turn.
    Turn(String),
    /// Forget every turn that references one session.
    Session(String),
}

/// One eligible turn in a dry-run plan.
#[derive(Debug, Clone)]
struct PlannedTurn {
    turn_id: String,
    digest: String,
    bytes: u64,
    sessions: Vec<String>,
}

/// One turn rejected during planning.
#[derive(Debug, Clone)]
struct PlannedSkip {
    turn_id: String,
    reason: String,
}

/// Planning result for prune.
#[derive(Debug, Clone, Default)]
struct PrunePlan {
    selected: Vec<PlannedTurn>,
    skipped: Vec<PlannedSkip>,
}

/// Planning result for forget.
#[derive(Debug, Clone, Default)]
struct ForgetPlan {
    selected: Vec<PlannedTurn>,
    already_turns: Vec<String>,
    already_sessions: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
struct TurnJson {
    turn_id: String,
    digest: String,
    bytes: u64,
    sessions: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
struct DeletedTurnJson {
    turn_id: String,
    digest: String,
    released_bytes: u64,
    sessions: Vec<String>,
}

#[derive(Debug, Clone, Serialize)]
struct SkippedJson {
    turn_id: String,
    reason: String,
}

#[derive(Debug, Serialize)]
struct PruneJson {
    report_version: u32,
    command: &'static str,
    dry_run: bool,
    selected: Vec<TurnJson>,
    pruned: Vec<DeletedTurnJson>,
    skipped: Vec<SkippedJson>,
    already: Vec<String>,
}

#[derive(Debug, Serialize)]
struct ForgetJson {
    report_version: u32,
    command: &'static str,
    dry_run: bool,
    selected: Vec<TurnJson>,
    forgotten: Vec<DeletedTurnJson>,
    skipped: Vec<SkippedJson>,
    already_turns: Vec<String>,
    already_sessions: Vec<String>,
}

/// Runs one `trace prune` invocation.
pub async fn run_prune(
    paths: &EvidencePaths,
    selection: PruneSelection,
    dry_run: bool,
    json: bool,
    yes: bool,
    reason: String,
) -> Result<(), EvidenceError> {
    if !dry_run && !yes {
        return Err(EvidenceError::TracePruneFailed {
            summary: "refusing to delete without `--yes`; use `--dry-run` to inspect the plan"
                .to_owned(),
        });
    }
    let database = paths.require_database()?;
    let now = now_millis();
    let plan_database = database.clone();
    let plan_selection = selection.clone();
    let plan =
        tokio::task::spawn_blocking(move || plan_prune(&plan_database, &plan_selection, now))
            .await
            .map_err(EvidenceError::TraceTask)??;

    if dry_run {
        render_prune(&plan, &[], &[], &[], true, json);
        return Ok(());
    }
    if plan.selected.is_empty() {
        render_prune(&plan, &[], &[], &[], false, json);
        return Ok(());
    }

    let turns = plan
        .selected
        .iter()
        .map(|turn| LifecycleTurnRequest {
            turn_id: TurnId::new(turn.turn_id.clone()),
            expected_digest: turn.digest.clone(),
        })
        .collect();
    let request = PruneRequest {
        turns,
        removed_at: Timestamp::from_millis(now),
        reason,
    };
    let report = tokio::task::spawn_blocking(move || {
        let mut store =
            EventStore::open(&database).map_err(|error| EvidenceError::TracePruneFailed {
                summary: error.to_string(),
            })?;
        store
            .prune_turns(&request)
            .map_err(|error| EvidenceError::TracePruneFailed {
                summary: error.to_string(),
            })
    })
    .await
    .map_err(EvidenceError::TraceTask)??;

    let mut skipped: Vec<SkippedJson> = plan
        .skipped
        .iter()
        .map(|skip| SkippedJson {
            turn_id: skip.turn_id.clone(),
            reason: skip.reason.clone(),
        })
        .collect();
    skipped.extend(report.skipped.into_iter().map(|skip| SkippedJson {
        turn_id: skip.turn_id.to_string(),
        reason: skip.reason,
    }));
    let pruned = report
        .pruned
        .into_iter()
        .map(|turn| DeletedTurnJson {
            turn_id: turn.turn_id.to_string(),
            digest: turn.digest,
            released_bytes: turn.released_bytes,
            sessions: turn
                .sessions
                .into_iter()
                .map(|session| session.to_string())
                .collect(),
        })
        .collect::<Vec<_>>();
    let already = report
        .already
        .into_iter()
        .map(|turn| turn.to_string())
        .collect::<Vec<_>>();
    render_prune(&plan, &pruned, &skipped, &already, false, json);
    Ok(())
}

/// Runs one `trace forget` invocation.
pub async fn run_forget(
    paths: &EvidencePaths,
    selection: ForgetSelection,
    dry_run: bool,
    json: bool,
    yes: bool,
    reason: String,
) -> Result<(), EvidenceError> {
    if !dry_run && !yes {
        return Err(EvidenceError::TraceForgetFailed {
            summary: "refusing to delete without `--yes`; use `--dry-run` to inspect the plan"
                .to_owned(),
        });
    }
    let database = paths.require_database()?;
    let now = now_millis();
    let plan_database = database.clone();
    let plan_selection = selection.clone();
    let plan = tokio::task::spawn_blocking(move || plan_forget(&plan_database, &plan_selection))
        .await
        .map_err(EvidenceError::TraceTask)??;

    if dry_run {
        render_forget(
            &plan,
            &[],
            &[],
            &plan.already_turns,
            &plan.already_sessions,
            true,
            json,
        );
        return Ok(());
    }
    if plan.selected.is_empty() {
        render_forget(
            &plan,
            &[],
            &[],
            &plan.already_turns,
            &plan.already_sessions,
            false,
            json,
        );
        return Ok(());
    }

    let turns = plan
        .selected
        .iter()
        .map(|turn| LifecycleTurnRequest {
            turn_id: TurnId::new(turn.turn_id.clone()),
            expected_digest: turn.digest.clone(),
        })
        .collect();
    let request = ForgetRequest {
        turns,
        removed_at: Timestamp::from_millis(now),
        reason,
    };
    let report = tokio::task::spawn_blocking(move || {
        let mut store =
            EventStore::open(&database).map_err(|error| EvidenceError::TraceForgetFailed {
                summary: error.to_string(),
            })?;
        store
            .forget_turns(&request)
            .map_err(|error| EvidenceError::TraceForgetFailed {
                summary: error.to_string(),
            })
    })
    .await
    .map_err(EvidenceError::TraceTask)??;

    let forgotten = report
        .forgotten
        .into_iter()
        .map(|turn| DeletedTurnJson {
            turn_id: turn.turn_id.to_string(),
            digest: turn.digest,
            released_bytes: turn.released_bytes,
            sessions: turn
                .sessions
                .into_iter()
                .map(|session| session.to_string())
                .collect(),
        })
        .collect::<Vec<_>>();
    let mut already_turns = plan.already_turns.clone();
    already_turns.extend(report.already.into_iter().map(|turn| turn.to_string()));
    render_forget(
        &plan,
        &forgotten,
        &[],
        &already_turns,
        &plan.already_sessions,
        false,
        json,
    );
    Ok(())
}

/// Parses a retention duration such as `30d`, `24h`, `15m`, or `10s`.
pub fn parse_duration_ms(value: &str) -> Result<u64, EvidenceError> {
    let (number, multiplier) = if let Some(number) = value.strip_suffix('s') {
        (number, 1_000_u64)
    } else if let Some(number) = value.strip_suffix('m') {
        (number, 60_000)
    } else if let Some(number) = value.strip_suffix('h') {
        (number, 3_600_000)
    } else if let Some(number) = value.strip_suffix('d') {
        (number, 86_400_000)
    } else {
        return Err(EvidenceError::InvalidTraceCommand {
            message: "`--older-than` requires a duration such as `30d`, `24h`, `15m`, or `10s`"
                .to_owned(),
        });
    };
    let number: u64 = number
        .parse()
        .map_err(|_| EvidenceError::InvalidTraceCommand {
            message: format!("invalid `--older-than` duration `{value}`"),
        })?;
    number
        .checked_mul(multiplier)
        .ok_or_else(|| EvidenceError::InvalidTraceCommand {
            message: format!("`--older-than` duration `{value}` is too large"),
        })
}

fn plan_prune(
    database: &Path,
    selection: &PruneSelection,
    now_ms: i64,
) -> Result<PrunePlan, EvidenceError> {
    let store = EventStore::open_audit(database)?;
    let metrics = store
        .trace_turn_metrics()
        .map_err(EvidenceError::TraceStore)?;
    let candidates = select_prune_candidates(&metrics, selection, now_ms);
    let mut plan = PrunePlan::default();
    for metric in candidates {
        match verify_candidate(&store, &metric.turn_id)? {
            Candidate::Eligible {
                digest,
                bytes,
                sessions,
            } => plan.selected.push(PlannedTurn {
                turn_id: metric.turn_id.to_string(),
                digest,
                bytes,
                sessions,
            }),
            Candidate::Skipped { reason } => plan.skipped.push(PlannedSkip {
                turn_id: metric.turn_id.to_string(),
                reason,
            }),
        }
    }
    Ok(plan)
}

fn plan_forget(database: &Path, selection: &ForgetSelection) -> Result<ForgetPlan, EvidenceError> {
    plan_forget_with(database, selection, false)
}

/// Plans a `trace forget`, optionally treating a missing session as absent.
fn plan_forget_with(
    database: &Path,
    selection: &ForgetSelection,
    allow_missing_session: bool,
) -> Result<ForgetPlan, EvidenceError> {
    let store = EventStore::open_audit(database)?;
    let turn_ids = match selection {
        ForgetSelection::Turn(turn_id) => vec![TurnId::new(turn_id.clone())],
        ForgetSelection::Session(session_id) => {
            let session = SessionId::new(session_id.clone());
            let turns = store
                .turns_for_session(&session)
                .map_err(EvidenceError::TraceStore)?;
            if turns.is_empty() {
                if store
                    .forgotten_session(&session)
                    .map_err(EvidenceError::TraceStore)?
                    .is_some()
                {
                    return Ok(ForgetPlan {
                        already_sessions: vec![session_id.clone()],
                        ..ForgetPlan::default()
                    });
                }
                if allow_missing_session {
                    return Ok(ForgetPlan::default());
                }
                return Err(EvidenceError::TraceForgetFailed {
                    summary: format!("no traced turn references session `{session_id}`"),
                });
            }
            turns
        }
    };

    let selected_set: BTreeSet<String> = turn_ids
        .iter()
        .map(|turn| turn.as_str().to_owned())
        .collect();
    let mut plan = ForgetPlan::default();
    for turn_id in &turn_ids {
        match store.trace_turn(turn_id) {
            Ok(Some(trace)) => {
                let (verification, _) = verify_stored_turn(&store, &trace);
                match verification.status {
                    TraceStatus::Ok => {}
                    TraceStatus::Open => {
                        return Err(EvidenceError::TraceForgetFailed {
                            summary: format!("turn `{turn_id}` is not closed"),
                        });
                    }
                    TraceStatus::Invalid => {
                        return Err(EvidenceError::TraceForgetFailed {
                            summary: format!("turn `{turn_id}` failed trace verification"),
                        });
                    }
                    TraceStatus::Pruned => {
                        return Err(EvidenceError::TraceForgetFailed {
                            summary: format!("turn `{turn_id}` is already pruned"),
                        });
                    }
                }
                plan.selected.push(PlannedTurn {
                    turn_id: turn_id.to_string(),
                    digest: trace.digest().to_owned(),
                    bytes: trace
                        .events()
                        .iter()
                        .map(|entry| entry.payload_json().len() as u64)
                        .sum(),
                    sessions: turn_sessions(&trace),
                });
            }
            Ok(None) => {
                if store
                    .trace_tombstone(turn_id)
                    .map_err(EvidenceError::TraceStore)?
                    .is_some()
                {
                    plan.already_turns.push(turn_id.to_string());
                } else {
                    return Err(EvidenceError::TraceForgetFailed {
                        summary: format!("turn `{turn_id}` is not present in the trace heads"),
                    });
                }
            }
            Err(error) if is_structural_trace_error(&error) => {
                return Err(EvidenceError::TraceForgetFailed {
                    summary: error.to_string(),
                });
            }
            Err(error) => return Err(EvidenceError::TraceStore(error)),
        }
    }

    let mut sessions = BTreeSet::new();
    for turn in &plan.selected {
        sessions.extend(turn.sessions.iter().cloned());
    }
    for session in &sessions {
        let requested = SessionId::new(session.clone());
        for other in store
            .turns_for_session(&requested)
            .map_err(EvidenceError::TraceStore)?
        {
            if !selected_set.contains(other.as_str()) {
                return Err(EvidenceError::TraceForgetFailed {
                    summary: format!(
                        "session `{session}` is still referenced by live turn `{other}`"
                    ),
                });
            }
        }
    }
    Ok(plan)
}

enum Candidate {
    Eligible {
        digest: String,
        bytes: u64,
        sessions: Vec<String>,
    },
    Skipped {
        reason: String,
    },
}

fn verify_candidate(store: &EventStore, turn_id: &TurnId) -> Result<Candidate, EvidenceError> {
    match store.trace_turn(turn_id) {
        Ok(Some(trace)) => {
            let (verification, _) = verify_stored_turn(store, &trace);
            match verification.status {
                TraceStatus::Ok => Ok(Candidate::Eligible {
                    digest: trace.digest().to_owned(),
                    bytes: trace
                        .events()
                        .iter()
                        .map(|entry| entry.payload_json().len() as u64)
                        .sum(),
                    sessions: turn_sessions(&trace),
                }),
                TraceStatus::Open => Ok(Candidate::Skipped {
                    reason: "the trace is not closed".to_owned(),
                }),
                TraceStatus::Invalid => Ok(Candidate::Skipped {
                    reason: "the trace failed verification".to_owned(),
                }),
                TraceStatus::Pruned => Ok(Candidate::Skipped {
                    reason: "the trace was pruned".to_owned(),
                }),
            }
        }
        Ok(None) => Ok(Candidate::Skipped {
            reason: "the turn disappeared from the trace heads".to_owned(),
        }),
        Err(error) if is_structural_trace_error(&error) => Ok(Candidate::Skipped {
            reason: error.to_string(),
        }),
        Err(error) => Err(EvidenceError::TraceStore(error)),
    }
}

fn turn_sessions(trace: &jessica_memory::StoredTraceTurn) -> Vec<String> {
    let mut sessions = BTreeSet::new();
    for entry in trace.events() {
        if let Some(session) = &entry.event().session_id {
            sessions.insert(session.to_string());
        }
    }
    sessions.into_iter().collect()
}

fn select_prune_candidates(
    metrics: &[TraceTurnMetrics],
    selection: &PruneSelection,
    now_ms: i64,
) -> Vec<TraceTurnMetrics> {
    let closed = metrics
        .iter()
        .filter(|metric| metric.closed)
        .cloned()
        .collect::<Vec<_>>();
    match selection {
        PruneSelection::OlderThan(duration_ms) => {
            let duration = i64::try_from(*duration_ms).unwrap_or(i64::MAX);
            let cutoff = now_ms.saturating_sub(duration);
            closed
                .into_iter()
                .filter(|metric| metric.ended_at.as_millis() <= cutoff)
                .collect()
        }
        PruneSelection::Keep(keep) => {
            let candidates = closed.len().saturating_sub(*keep);
            closed.into_iter().take(candidates).collect()
        }
        PruneSelection::MaxBytes(max_bytes) => {
            let mut total = metrics
                .iter()
                .map(|metric| metric.payload_bytes)
                .sum::<u64>();
            let mut selected = Vec::new();
            for metric in closed {
                if total <= *max_bytes {
                    break;
                }
                total = total.saturating_sub(metric.payload_bytes);
                selected.push(metric);
            }
            selected
        }
    }
}

fn render_prune(
    plan: &PrunePlan,
    pruned: &[DeletedTurnJson],
    skipped: &[SkippedJson],
    already: &[String],
    dry_run: bool,
    json: bool,
) {
    let selected: Vec<TurnJson> = plan
        .selected
        .iter()
        .map(|turn| TurnJson {
            turn_id: turn.turn_id.clone(),
            digest: turn.digest.clone(),
            bytes: turn.bytes,
            sessions: turn.sessions.clone(),
        })
        .collect();
    let mut all_skipped: Vec<SkippedJson> = plan
        .skipped
        .iter()
        .map(|skip| SkippedJson {
            turn_id: skip.turn_id.clone(),
            reason: skip.reason.clone(),
        })
        .collect();
    all_skipped.extend_from_slice(skipped);
    if json {
        let report = PruneJson {
            report_version: REPORT_VERSION,
            command: "prune",
            dry_run,
            selected,
            pruned: pruned.to_vec(),
            skipped: all_skipped,
            already: already.to_vec(),
        };
        match serde_json::to_string_pretty(&report) {
            Ok(rendered) => println!("{rendered}"),
            Err(error) => eprintln!("jessica: failed to render prune report: {error}"),
        }
        return;
    }
    println!("trace prune{}", if dry_run { " (dry-run)" } else { "" });
    println!(
        "selected {} turn(s), {} trace payload bytes",
        plan.selected.len(),
        plan.selected.iter().map(|turn| turn.bytes).sum::<u64>()
    );
    for turn in &plan.selected {
        println!(
            "  {}  {}  sessions={}",
            turn.turn_id,
            turn.digest,
            turn.sessions.len()
        );
    }
    if !all_skipped.is_empty() {
        println!("skipped {} turn(s)", all_skipped.len());
        for skip in &all_skipped {
            println!("  {}: {}", skip.turn_id, skip.reason);
        }
    }
    if !dry_run {
        println!(
            "pruned {} turn(s), released {} bytes",
            pruned.len(),
            pruned.iter().map(|turn| turn.released_bytes).sum::<u64>()
        );
        for turn in pruned {
            println!(
                "  {}  released={}  sessions={}",
                turn.turn_id,
                turn.released_bytes,
                turn.sessions.len()
            );
        }
        if !already.is_empty() {
            println!("already deleted turn(s): {}", already.join(", "));
        }
    }
}

fn render_forget(
    plan: &ForgetPlan,
    forgotten: &[DeletedTurnJson],
    skipped: &[SkippedJson],
    already_turns: &[String],
    already_sessions: &[String],
    dry_run: bool,
    json: bool,
) {
    let selected: Vec<TurnJson> = plan
        .selected
        .iter()
        .map(|turn| TurnJson {
            turn_id: turn.turn_id.clone(),
            digest: turn.digest.clone(),
            bytes: turn.bytes,
            sessions: turn.sessions.clone(),
        })
        .collect();
    if json {
        let report = ForgetJson {
            report_version: REPORT_VERSION,
            command: "forget",
            dry_run,
            selected,
            forgotten: forgotten.to_vec(),
            skipped: skipped.to_vec(),
            already_turns: already_turns.to_vec(),
            already_sessions: already_sessions.to_vec(),
        };
        match serde_json::to_string_pretty(&report) {
            Ok(rendered) => println!("{rendered}"),
            Err(error) => eprintln!("jessica: failed to render forget report: {error}"),
        }
        return;
    }
    println!("trace forget{}", if dry_run { " (dry-run)" } else { "" });
    println!(
        "selected {} turn(s), {} trace payload bytes",
        plan.selected.len(),
        plan.selected.iter().map(|turn| turn.bytes).sum::<u64>()
    );
    for turn in &plan.selected {
        println!(
            "  {}  {}  sessions={}",
            turn.turn_id,
            turn.digest,
            turn.sessions.len()
        );
    }
    if !already_sessions.is_empty() {
        println!(
            "already forgotten session(s): {}",
            already_sessions.join(", ")
        );
    }
    if !already_turns.is_empty() {
        println!("already forgotten turn(s): {}", already_turns.join(", "));
    }
    if !dry_run {
        println!(
            "forgotten {} turn(s), released {} bytes",
            forgotten.len(),
            forgotten
                .iter()
                .map(|turn| turn.released_bytes)
                .sum::<u64>()
        );
        for turn in forgotten {
            println!(
                "  {}  released={}  sessions={}",
                turn.turn_id,
                turn.released_bytes,
                turn.sessions.len()
            );
        }
    }
}

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

/// Summary of the trace slice of a `data forget` operation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DataTracePlan {
    /// Closed turns that would be deleted.
    pub turns: u64,
    /// Payload bytes that would be released.
    pub bytes: u64,
    /// Whether the session's trace evidence is already absent.
    pub already_absent: bool,
}

/// Plans the trace slice of `data forget --session` without writing.
pub fn plan_forget_data(database: &Path, session_id: &str) -> Result<DataTracePlan, EvidenceError> {
    let plan = plan_forget_with(
        database,
        &ForgetSelection::Session(session_id.to_owned()),
        true,
    )?;
    if !plan.already_sessions.is_empty() || plan.selected.is_empty() {
        return Ok(DataTracePlan {
            already_absent: true,
            ..DataTracePlan::default()
        });
    }
    Ok(DataTracePlan {
        turns: u64::try_from(plan.selected.len()).unwrap_or(u64::MAX),
        bytes: plan.selected.iter().map(|turn| turn.bytes).sum(),
        already_absent: false,
    })
}

/// Deletes the trace slice of `data forget --session` and returns its summary.
pub fn forget_data(
    database: &Path,
    session_id: &str,
    reason: &str,
    removed_at: Timestamp,
) -> Result<DataTracePlan, EvidenceError> {
    let plan = plan_forget_with(
        database,
        &ForgetSelection::Session(session_id.to_owned()),
        true,
    )?;
    if !plan.already_sessions.is_empty() || plan.selected.is_empty() {
        return Ok(DataTracePlan {
            already_absent: true,
            ..DataTracePlan::default()
        });
    }
    let turns = plan
        .selected
        .iter()
        .map(|turn| LifecycleTurnRequest {
            turn_id: TurnId::new(turn.turn_id.clone()),
            expected_digest: turn.digest.clone(),
        })
        .collect();
    let request = ForgetRequest {
        turns,
        removed_at,
        reason: reason.to_owned(),
    };
    let mut store =
        EventStore::open(database).map_err(|error| EvidenceError::TraceForgetFailed {
            summary: error.to_string(),
        })?;
    let report =
        store
            .forget_turns(&request)
            .map_err(|error| EvidenceError::TraceForgetFailed {
                summary: error.to_string(),
            })?;
    if report.forgotten.is_empty() {
        return Ok(DataTracePlan {
            already_absent: true,
            ..DataTracePlan::default()
        });
    }
    Ok(DataTracePlan {
        turns: u64::try_from(report.forgotten.len()).unwrap_or(u64::MAX),
        bytes: report
            .forgotten
            .iter()
            .map(|turn| turn.released_bytes)
            .sum(),
        already_absent: false,
    })
}
