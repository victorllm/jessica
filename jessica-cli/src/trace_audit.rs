//! Read-only cross-table consistency audit for recorded traces.

use std::path::Path;

use jessica_memory::{EventStore, TraceAuditReport};
use serde::Serialize;

use crate::app::CliError;
use crate::config::HarnessConfig;
use crate::trace_verify::event_store_path;

/// Version of the JSON audit report.
const REPORT_VERSION: u32 = 1;

/// One consistency finding.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct Finding {
    /// Stable finding kind.
    kind: &'static str,
    /// Turn containing the finding.
    turn_id: String,
    /// Optional event sequence.
    #[serde(skip_serializing_if = "Option::is_none")]
    seq: Option<u64>,
    /// Stable human-readable detail.
    detail: String,
}

/// Summary counts in the audit report.
#[derive(Debug, Clone, Serialize)]
struct AuditSummary {
    heads: u64,
    event_turns: u64,
    chain_turns: u64,
    findings: usize,
    truncated: bool,
}

/// JSON shape of one audit run.
#[derive(Debug, Clone, Serialize)]
struct AuditReport {
    report_version: u32,
    scope: Scope,
    summary: AuditSummary,
    findings: Vec<Finding>,
    tombstoned_turns: Vec<String>,
}

/// Audit scope.
#[derive(Debug, Clone, Serialize)]
struct Scope {
    #[serde(skip_serializing_if = "Option::is_none")]
    turn: Option<String>,
}

/// Runs `trace audit`.
pub(crate) async fn run(
    config: &HarnessConfig,
    root: &Path,
    turn: Option<String>,
    json: bool,
) -> Result<(), CliError> {
    let database = event_store_path(config, root)?;
    let turn_for_audit = turn.clone();
    let (report, known) = tokio::task::spawn_blocking(move || {
        let store = EventStore::open_audit(&database)?;
        let report = store.audit_trace_integrity()?;
        let known = match turn_for_audit.as_deref() {
            Some(turn) => store.trace_turn_known(turn)?,
            None => true,
        };
        Ok::<_, jessica_memory::EventStoreError>((report, known))
    })
    .await
    .map_err(CliError::TraceTask)?
    .map_err(CliError::TraceStore)?;

    let mut findings = flatten(&report);
    if let Some(turn) = &turn {
        findings.retain(|finding| finding.turn_id == *turn);
        if !known {
            findings.push(Finding {
                kind: "turn_not_found",
                turn_id: turn.clone(),
                seq: None,
                detail: "turn does not appear in trace heads, events, chain, or tombstones"
                    .to_owned(),
            });
        }
    }
    findings.sort_by(|left, right| {
        left.turn_id
            .cmp(&right.turn_id)
            .then(left.seq.cmp(&right.seq))
            .then(left.kind.cmp(right.kind))
    });

    let rendered = AuditReport {
        report_version: REPORT_VERSION,
        scope: Scope { turn },
        summary: AuditSummary {
            heads: report.heads,
            event_turns: report.event_turns,
            chain_turns: report.chain_turns,
            findings: findings.len(),
            truncated: report.truncated,
        },
        findings,
        tombstoned_turns: report.tombstoned_turns,
    };
    if json {
        let text = serde_json::to_string_pretty(&rendered).map_err(CliError::TraceReport)?;
        println!("{text}");
    } else {
        print_text(&rendered);
    }
    if rendered.summary.findings > 0 {
        return Err(CliError::TraceAuditFailed {
            summary: format!("{} trace audit finding(s)", rendered.summary.findings),
        });
    }
    Ok(())
}

fn flatten(report: &TraceAuditReport) -> Vec<Finding> {
    let mut findings = Vec::new();
    for turn in &report.orphan_event_turns {
        findings.push(Finding {
            kind: "orphan_event_turn",
            turn_id: turn.clone(),
            seq: None,
            detail: "trace events exist without a trace head".to_owned(),
        });
    }
    for turn in &report.head_without_events {
        findings.push(Finding {
            kind: "head_without_events",
            turn_id: turn.clone(),
            seq: None,
            detail: "trace head exists without any trace event".to_owned(),
        });
    }
    for issue in &report.event_without_chain {
        findings.push(Finding {
            kind: "event_without_chain",
            turn_id: issue.turn_id.clone(),
            seq: Some(issue.seq),
            detail: "trace event has no matching chain row".to_owned(),
        });
    }
    for issue in &report.chain_without_event {
        findings.push(Finding {
            kind: "chain_without_event",
            turn_id: issue.turn_id.clone(),
            seq: Some(issue.seq),
            detail: "trace chain row has no matching event".to_owned(),
        });
    }
    for mismatch in &report.head_sequence_mismatches {
        findings.push(Finding {
            kind: "head_sequence_mismatch",
            turn_id: mismatch.turn_id.clone(),
            seq: Some(mismatch.event_last_seq),
            detail: format!(
                "head last_seq {} but highest event seq {}",
                mismatch.head_last_seq, mismatch.event_last_seq
            ),
        });
    }
    for mismatch in &report.closed_mismatches {
        findings.push(Finding {
            kind: "closed_mismatch",
            turn_id: mismatch.turn_id.clone(),
            seq: None,
            detail: format!(
                "head closed={} but last payload is `{}`",
                mismatch.head_closed, mismatch.last_payload_kind
            ),
        });
    }
    for conflict in &report.tombstone_conflicts {
        findings.push(Finding {
            kind: "tombstone_conflict",
            turn_id: conflict.turn_id.clone(),
            seq: None,
            detail: format!(
                "tombstone `{}` still has head={} events={} chain={}",
                conflict.kind, conflict.has_head, conflict.has_events, conflict.has_chain
            ),
        });
    }
    findings
}

fn print_text(report: &AuditReport) {
    if report.findings.is_empty() {
        println!(
            "audit clean: heads={} event_turns={} chain_turns={}",
            report.summary.heads, report.summary.event_turns, report.summary.chain_turns
        );
    } else {
        for finding in &report.findings {
            let seq = finding
                .seq
                .map_or_else(|| "-".to_owned(), |seq| seq.to_string());
            println!(
                "{}\t{}\t{}\t{}",
                finding.kind, finding.turn_id, seq, finding.detail
            );
        }
        println!(
            "audit: {} finding(s), heads={} event_turns={} chain_turns={}",
            report.summary.findings,
            report.summary.heads,
            report.summary.event_turns,
            report.summary.chain_turns
        );
    }
    if report.summary.truncated {
        println!("audit: findings truncated at the configured per-category limit");
    }
}
