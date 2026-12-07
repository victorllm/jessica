//! Cross-store `data forget` / `data prune` orchestration.
//!
//! The trace store owns the receipt tables; memory, skills, skill jobs, and ACP
//! indexes are deleted through their own store APIs. A failure before the trace
//! step leaves trace evidence intact and records a partial operation that can be
//! retried. Artifacts are only deletable by explicit digest because their
//! sidecars do not carry session ownership.

use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use jessica_core::types::SessionId;
use jessica_engine::ArtifactStore;
use jessica_memory::{
    DataOperationKind, DataOperationStatus, DataReceiptStatus, DataStore, EventStore, MemoryLog,
    NewDataOperation, NewDataReceipt, SkillLog, Timestamp,
};
use serde::Serialize;
use sha2::{Digest, Sha256};

use crate::app::CliError;
use crate::config::HarnessConfig;
use crate::trace_lifecycle::{DataTracePlan, forget_data, plan_forget_data};

/// Version of the JSON data-lifecycle report.
const REPORT_VERSION: u32 = 1;

/// Commands accepted by `jessica data`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DataCommand {
    /// Deletes one session or one artifact with receipts.
    Forget(ForgetOptions),
    /// Applies retention to one or more stores.
    Prune(PruneOptions),
}

/// Options shared by `data forget`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ForgetOptions {
    /// Session or artifact selector.
    pub(crate) selection: DataForgetSelection,
    /// Required deletion reason.
    pub(crate) reason: String,
    /// Whether to plan only.
    pub(crate) dry_run: bool,
    /// Whether the caller confirmed deletion.
    pub(crate) yes: bool,
    /// Whether to render JSON.
    pub(crate) json: bool,
    /// Optional caller-supplied operation id.
    pub(crate) operation: Option<String>,
}

/// Options shared by `data prune`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PruneOptions {
    /// Prune layered memory.
    pub(crate) memory: bool,
    /// Prune skills.
    pub(crate) skills: bool,
    /// Prune ACP indexes.
    pub(crate) acp: bool,
    /// Prune artifacts with the configured retention.
    pub(crate) artifacts: bool,
    /// Age cutoff in milliseconds for memory/skills/ACP.
    pub(crate) older_than_ms: Option<u64>,
    /// Whether to plan only.
    pub(crate) dry_run: bool,
    /// Whether the caller confirmed deletion.
    pub(crate) yes: bool,
    /// Whether to render JSON.
    pub(crate) json: bool,
}

/// One deletion selector.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DataForgetSelection {
    /// Delete all stores owned by one session.
    Session(String),
    /// Delete one content-addressed artifact by digest.
    Artifact(String),
}

impl DataForgetSelection {
    /// Returns the stable report selector.
    fn label(&self) -> String {
        match self {
            Self::Session(session) => format!("session:{session}"),
            Self::Artifact(digest) => format!("artifact:{digest}"),
        }
    }
}

/// One store line in the report.
#[derive(Debug, Clone, Serialize)]
struct StoreReport {
    /// Stable store name.
    store: &'static str,
    /// Store-specific target.
    target: String,
    /// `planned`, `deleted`, `already_absent`, `skipped`, or `failed`.
    status: &'static str,
    /// Rows removed or planned.
    deleted_rows: u64,
    /// Bytes released or planned.
    released_bytes: u64,
    /// Optional stable detail.
    #[serde(skip_serializing_if = "Option::is_none")]
    detail: Option<String>,
}

/// JSON shape of one data-lifecycle run.
#[derive(Debug, Clone, Serialize)]
struct DataReport {
    /// Report structure version.
    report_version: u32,
    /// Operation id.
    operation_id: String,
    /// Operation kind.
    kind: &'static str,
    /// Stable selector.
    selector: String,
    /// `planned`, `complete`, or `partial`.
    status: &'static str,
    /// Whether this was a dry run.
    dry_run: bool,
    /// Per-store results.
    stores: Vec<StoreReport>,
}

/// Runs one `jessica data` command.
pub(crate) async fn run_command(
    config: &HarnessConfig,
    root: &Path,
    command: DataCommand,
) -> Result<(), CliError> {
    match command {
        DataCommand::Forget(options) => run_forget(config, root, options).await,
        DataCommand::Prune(options) => run_prune(config, root, options).await,
    }
}

async fn run_forget(
    config: &HarnessConfig,
    root: &Path,
    options: ForgetOptions,
) -> Result<(), CliError> {
    if !options.dry_run && !options.yes {
        return Err(CliError::DataLifecycleFailed {
            summary: "refusing to delete without `--yes`; use `--dry-run` to inspect the plan"
                .to_owned(),
        });
    }
    if options.reason.trim().is_empty() {
        return Err(CliError::InvalidDataCommand {
            message: "`data forget` requires a non-empty --reason".to_owned(),
        });
    }
    let operation_id = match options.operation.clone() {
        Some(id) => validate_operation_id(&id)?,
        None => generate_operation_id()?,
    };
    match options.selection.clone() {
        DataForgetSelection::Session(session) => {
            forget_session(config, root, &session, &operation_id, &options).await
        }
        DataForgetSelection::Artifact(digest) => {
            forget_artifact(config, root, &digest, &operation_id, &options).await
        }
    }
}

async fn begin_operation(events_path: &Path, operation: NewDataOperation) -> Result<(), CliError> {
    let path = events_path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let mut store = EventStore::open(&path).map_err(CliError::TraceStore)?;
        store
            .begin_data_operation(operation)
            .map_err(|error| CliError::DataLifecycleFailed {
                summary: error.to_string(),
            })
    })
    .await
    .map_err(CliError::TraceTask)?
}

async fn append_receipt(events_path: &Path, receipt: NewDataReceipt) -> Result<(), CliError> {
    let path = events_path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let mut store = EventStore::open(&path).map_err(CliError::TraceStore)?;
        store
            .append_data_receipt(receipt)
            .map(|_| ())
            .map_err(|error| CliError::DataLifecycleFailed {
                summary: error.to_string(),
            })
    })
    .await
    .map_err(CliError::TraceTask)?
}

#[allow(clippy::too_many_arguments)]
async fn record_store(
    events_path: &Path,
    operation_id: &str,
    store: DataStore,
    target: &str,
    status: DataReceiptStatus,
    deleted_rows: u64,
    released_bytes: u64,
    detail: Option<String>,
    recorded_at: i64,
    reports: &mut Vec<StoreReport>,
) -> Result<(), CliError> {
    let receipt = NewDataReceipt::new(
        operation_id,
        store,
        target,
        status,
        deleted_rows,
        released_bytes,
        detail.clone(),
        Timestamp::from_millis(recorded_at),
    )
    .map_err(|error| CliError::DataLifecycleFailed {
        summary: error.to_string(),
    })?;
    append_receipt(events_path, receipt).await?;
    reports.push(StoreReport {
        store: store.as_str(),
        target: target.to_owned(),
        status: status.as_str(),
        deleted_rows,
        released_bytes,
        detail,
    });
    Ok(())
}

async fn finish_operation(
    events_path: &Path,
    operation_id: &str,
    failed: bool,
) -> Result<(), CliError> {
    let path = events_path.to_path_buf();
    let operation_id = operation_id.to_owned();
    tokio::task::spawn_blocking(move || {
        let mut store = EventStore::open(&path).map_err(CliError::TraceStore)?;
        store
            .finish_data_operation(
                &operation_id,
                if failed {
                    DataOperationStatus::Partial
                } else {
                    DataOperationStatus::Complete
                },
            )
            .map_err(|error| CliError::DataLifecycleFailed {
                summary: error.to_string(),
            })
    })
    .await
    .map_err(CliError::TraceTask)?
}

#[derive(Debug, Clone, Default)]
struct SessionPlan {
    memory: u64,
    skills: u64,
    jobs_active: u64,
    jobs_terminal: u64,
    acp: bool,
    trace: DataTracePlan,
}

async fn forget_session(
    config: &HarnessConfig,
    root: &Path,
    session: &str,
    operation_id: &str,
    options: &ForgetOptions,
) -> Result<(), CliError> {
    if session.trim().is_empty() {
        return Err(CliError::InvalidDataCommand {
            message: "`--session` requires a non-empty id".to_owned(),
        });
    }
    let events_path = events_path(config, root)?;
    let plan = plan_session(config, root, session, &events_path).await?;

    if options.dry_run {
        let stores = planned_session_stores(session, &plan);
        render_report(
            &DataReport {
                report_version: REPORT_VERSION,
                operation_id: operation_id.to_owned(),
                kind: "forget",
                selector: DataForgetSelection::Session(session.to_owned()).label(),
                status: "planned",
                dry_run: true,
                stores,
            },
            options.json,
        )?;
        if plan.jobs_active > 0 {
            return Err(CliError::DataLifecycleFailed {
                summary: format!(
                    "session `{session}` still has {} active skill job(s); finish or cancel them first",
                    plan.jobs_active
                ),
            });
        }
        return Ok(());
    }

    if plan.jobs_active > 0 {
        return Err(CliError::DataLifecycleFailed {
            summary: format!(
                "session `{session}` still has {} active skill job(s); finish or cancel them first",
                plan.jobs_active
            ),
        });
    }

    let now = now_millis();
    begin_operation(
        &events_path,
        NewDataOperation::new(
            operation_id,
            DataOperationKind::Forget,
            DataForgetSelection::Session(session.to_owned()).label(),
            options.reason.clone(),
            Timestamp::from_millis(now),
        )
        .map_err(|error| CliError::DataLifecycleFailed {
            summary: error.to_string(),
        })?,
    )
    .await?;

    let mut stores = Vec::new();
    let mut failed = false;

    // Memory
    let memory_path = resolve(root, &config.memory.path);
    let (memory_status, memory_rows, memory_detail) = if memory_path.exists() {
        let path = memory_path.clone();
        let session_id = SessionId::new(session.to_owned());
        let result = tokio::task::spawn_blocking(move || -> Result<usize, String> {
            let mut log = MemoryLog::open(&path).map_err(|error| error.to_string())?;
            log.soft_delete_session(&session_id, Timestamp::from_millis(now))
                .map_err(|error| error.to_string())
        })
        .await
        .map_err(CliError::TraceTask)?;
        match result {
            Ok(0) => (DataReceiptStatus::AlreadyAbsent, 0, None),
            Ok(count) => (
                DataReceiptStatus::Deleted,
                u64::try_from(count).unwrap_or(u64::MAX),
                None,
            ),
            Err(error) => {
                failed = true;
                (DataReceiptStatus::Failed, 0, Some(error))
            }
        }
    } else {
        (
            DataReceiptStatus::AlreadyAbsent,
            0,
            Some("memory database does not exist".to_owned()),
        )
    };
    record_store(
        &events_path,
        operation_id,
        DataStore::Memory,
        session,
        memory_status,
        memory_rows,
        0,
        memory_detail,
        now,
        &mut stores,
    )
    .await?;

    // Skills and skill jobs share one database.
    let skills_path = resolve(root, &config.skills.path);
    let (skills_status, skills_rows, skills_detail) = if skills_path.exists() {
        let path = skills_path.clone();
        let session_id = SessionId::new(session.to_owned());
        let result = tokio::task::spawn_blocking(move || -> Result<usize, String> {
            let mut log = SkillLog::open(&path).map_err(|error| error.to_string())?;
            log.soft_delete_session(&session_id, Timestamp::from_millis(now))
                .map_err(|error| error.to_string())
        })
        .await
        .map_err(CliError::TraceTask)?;
        match result {
            Ok(0) => (DataReceiptStatus::AlreadyAbsent, 0, None),
            Ok(count) => (
                DataReceiptStatus::Deleted,
                u64::try_from(count).unwrap_or(u64::MAX),
                None,
            ),
            Err(error) => {
                failed = true;
                (DataReceiptStatus::Failed, 0, Some(error))
            }
        }
    } else {
        (
            DataReceiptStatus::AlreadyAbsent,
            0,
            Some("skill database does not exist".to_owned()),
        )
    };
    record_store(
        &events_path,
        operation_id,
        DataStore::Skills,
        session,
        skills_status,
        skills_rows,
        0,
        skills_detail,
        now,
        &mut stores,
    )
    .await?;

    let (jobs_status, jobs_rows, jobs_detail) = if skills_path.exists() {
        let path = skills_path.clone();
        let session_id = SessionId::new(session.to_owned());
        let result = tokio::task::spawn_blocking(move || -> Result<usize, String> {
            let log = SkillLog::open(&path).map_err(|error| error.to_string())?;
            log.delete_terminal_jobs_for_session(&session_id)
                .map_err(|error| error.to_string())
        })
        .await
        .map_err(CliError::TraceTask)?;
        match result {
            Ok(0) => (DataReceiptStatus::AlreadyAbsent, 0, None),
            Ok(count) => (
                DataReceiptStatus::Deleted,
                u64::try_from(count).unwrap_or(u64::MAX),
                None,
            ),
            Err(error) => {
                failed = true;
                (DataReceiptStatus::Failed, 0, Some(error))
            }
        }
    } else {
        (
            DataReceiptStatus::AlreadyAbsent,
            0,
            Some("skill database does not exist".to_owned()),
        )
    };
    record_store(
        &events_path,
        operation_id,
        DataStore::SkillJobs,
        session,
        jobs_status,
        jobs_rows,
        0,
        jobs_detail,
        now,
        &mut stores,
    )
    .await?;

    // ACP index
    let (acp_status, acp_rows, acp_detail) = if let Some(state_dir) = config.acp.state_dir.as_ref()
    {
        let state_dir = resolve(root, state_dir);
        match crate::acp_store::delete_index_if_present(
            &state_dir,
            session,
            config.acp.max_history_messages,
        )
        .await
        {
            Ok(true) => (DataReceiptStatus::Deleted, 1, None),
            Ok(false) => (DataReceiptStatus::AlreadyAbsent, 0, None),
            Err(error) => {
                failed = true;
                (DataReceiptStatus::Failed, 0, Some(error.to_string()))
            }
        }
    } else {
        (
            DataReceiptStatus::AlreadyAbsent,
            0,
            Some("ACP persistence is not configured".to_owned()),
        )
    };
    record_store(
        &events_path,
        operation_id,
        DataStore::Acp,
        session,
        acp_status,
        acp_rows,
        0,
        acp_detail,
        now,
        &mut stores,
    )
    .await?;

    // Artifacts have no session ownership.
    record_store(
        &events_path,
        operation_id,
        DataStore::Artifacts,
        session,
        DataReceiptStatus::Skipped,
        0,
        0,
        Some("artifacts are not session-scoped; use --artifact <digest> or retention".to_owned()),
        now,
        &mut stores,
    )
    .await?;

    // Trace last: keep the evidence until every other store has settled.
    let (trace_status, trace_rows, trace_bytes, trace_detail) = if failed {
        (
            DataReceiptStatus::Skipped,
            0,
            0,
            Some("an earlier store failed".to_owned()),
        )
    } else {
        let path = events_path.clone();
        let session_id = session.to_owned();
        let reason = options.reason.clone();
        let result = tokio::task::spawn_blocking(move || {
            forget_data(&path, &session_id, &reason, Timestamp::from_millis(now))
        })
        .await
        .map_err(CliError::TraceTask)?;
        match result {
            Ok(plan) if plan.already_absent => (DataReceiptStatus::AlreadyAbsent, 0, 0, None),
            Ok(plan) => (DataReceiptStatus::Deleted, plan.turns, plan.bytes, None),
            Err(error) => {
                failed = true;
                (DataReceiptStatus::Failed, 0, 0, Some(error.to_string()))
            }
        }
    };
    record_store(
        &events_path,
        operation_id,
        DataStore::Trace,
        session,
        trace_status,
        trace_rows,
        trace_bytes,
        trace_detail,
        now,
        &mut stores,
    )
    .await?;

    finish_operation(&events_path, operation_id, failed).await?;
    let status = if failed { "partial" } else { "complete" };
    render_report(
        &DataReport {
            report_version: REPORT_VERSION,
            operation_id: operation_id.to_owned(),
            kind: "forget",
            selector: DataForgetSelection::Session(session.to_owned()).label(),
            status,
            dry_run: false,
            stores,
        },
        options.json,
    )?;
    if failed {
        return Err(CliError::DataLifecycleFailed {
            summary: format!(
                "data forget for session `{session}` ended partial; trace evidence was kept; rerun after fixing the failed store"
            ),
        });
    }
    Ok(())
}

async fn run_prune(
    config: &HarnessConfig,
    root: &Path,
    options: PruneOptions,
) -> Result<(), CliError> {
    let selected = [
        options.memory,
        options.skills,
        options.acp,
        options.artifacts,
    ];
    if !selected.iter().any(|value| *value) {
        return Err(CliError::InvalidDataCommand {
            message:
                "`data prune` requires at least one of --memory, --skills, --acp, or --artifacts"
                    .to_owned(),
        });
    }
    if (options.memory || options.skills || options.acp) && options.older_than_ms.is_none() {
        return Err(CliError::InvalidDataCommand {
            message: "`data prune --memory/--skills/--acp` requires --older-than".to_owned(),
        });
    }
    if !options.dry_run && !options.yes {
        return Err(CliError::DataLifecycleFailed {
            summary: "refusing to prune without `--yes`; use `--dry-run` to inspect the plan"
                .to_owned(),
        });
    }
    let events_path = events_path(config, root)?;
    let now = now_millis();
    let cutoff = options
        .older_than_ms
        .map(|duration| now.saturating_sub(i64::try_from(duration).unwrap_or(i64::MAX)));
    let operation_id = generate_operation_id()?;
    let selector = prune_selector(&options);

    if options.dry_run {
        let mut stores = Vec::new();
        if options.memory {
            let path = resolve(root, &config.memory.path);
            let older = cutoff.unwrap_or(now);
            let count = if path.exists() {
                tokio::task::spawn_blocking(move || {
                    MemoryLog::open(&path)
                        .and_then(|log| log.count_live_before(Timestamp::from_millis(older)))
                        .map_err(|error| error.to_string())
                })
                .await
                .map_err(CliError::TraceTask)?
                .map_err(|error| CliError::DataLifecycleFailed { summary: error })?
            } else {
                0
            };
            stores.push(StoreReport {
                store: DataStore::Memory.as_str(),
                target: "retention".to_owned(),
                status: "planned",
                deleted_rows: count,
                released_bytes: 0,
                detail: None,
            });
        }
        if options.skills {
            let path = resolve(root, &config.skills.path);
            let older = cutoff.unwrap_or(now);
            let count = if path.exists() {
                tokio::task::spawn_blocking(move || {
                    SkillLog::open(&path)
                        .and_then(|log| log.count_live_before(Timestamp::from_millis(older)))
                        .map_err(|error| error.to_string())
                })
                .await
                .map_err(CliError::TraceTask)?
                .map_err(|error| CliError::DataLifecycleFailed { summary: error })?
            } else {
                0
            };
            stores.push(StoreReport {
                store: DataStore::Skills.as_str(),
                target: "retention".to_owned(),
                status: "planned",
                deleted_rows: count,
                released_bytes: 0,
                detail: None,
            });
        }
        if options.acp {
            let count = if let Some(state_dir) = config.acp.state_dir.as_ref() {
                let state_dir = resolve(root, state_dir);
                crate::acp_store::count_indexes_before(
                    &state_dir,
                    u64::try_from(cutoff.unwrap_or(now)).unwrap_or(u64::MAX),
                    config.acp.max_history_messages,
                )
                .await
                .map_err(CliError::from)?
            } else {
                0
            };
            stores.push(StoreReport {
                store: DataStore::Acp.as_str(),
                target: "acp-indexes".to_owned(),
                status: "planned",
                deleted_rows: u64::try_from(count).unwrap_or(u64::MAX),
                released_bytes: 0,
                detail: None,
            });
        }
        if options.artifacts {
            stores.push(StoreReport {
                store: DataStore::Artifacts.as_str(),
                target: "retention".to_owned(),
                status: "planned",
                deleted_rows: 0,
                released_bytes: 0,
                detail: Some(
                    "artifact cleanup uses configured retention and byte budget; run without --dry-run to apply"
                        .to_owned(),
                ),
            });
        }
        render_report(
            &DataReport {
                report_version: REPORT_VERSION,
                operation_id,
                kind: "prune",
                selector,
                status: "planned",
                dry_run: true,
                stores,
            },
            options.json,
        )?;
        return Ok(());
    }

    begin_operation(
        &events_path,
        NewDataOperation::new(
            &operation_id,
            DataOperationKind::Prune,
            selector.clone(),
            "retention policy".to_owned(),
            Timestamp::from_millis(now),
        )
        .map_err(|error| CliError::DataLifecycleFailed {
            summary: error.to_string(),
        })?,
    )
    .await?;

    let mut stores = Vec::new();
    let mut failed = false;
    if options.memory {
        let path = resolve(root, &config.memory.path);
        let older = Timestamp::from_millis(cutoff.unwrap_or(now));
        let (status, rows, detail) = if path.exists() {
            let result = tokio::task::spawn_blocking(move || -> Result<usize, String> {
                let mut log = MemoryLog::open(&path).map_err(|error| error.to_string())?;
                log.soft_delete_before(older)
                    .map_err(|error| error.to_string())
            })
            .await
            .map_err(CliError::TraceTask)?;
            match result {
                Ok(0) => (DataReceiptStatus::AlreadyAbsent, 0, None),
                Ok(count) => (
                    DataReceiptStatus::Deleted,
                    u64::try_from(count).unwrap_or(u64::MAX),
                    None,
                ),
                Err(error) => {
                    failed = true;
                    (DataReceiptStatus::Failed, 0, Some(error))
                }
            }
        } else {
            (
                DataReceiptStatus::AlreadyAbsent,
                0,
                Some("memory database does not exist".to_owned()),
            )
        };
        record_store(
            &events_path,
            &operation_id,
            DataStore::Memory,
            "retention",
            status,
            rows,
            0,
            detail,
            now,
            &mut stores,
        )
        .await?;
    }
    if options.skills {
        let path = resolve(root, &config.skills.path);
        let older = Timestamp::from_millis(cutoff.unwrap_or(now));
        let (status, rows, detail) = if path.exists() {
            let result = tokio::task::spawn_blocking(move || -> Result<usize, String> {
                let mut log = SkillLog::open(&path).map_err(|error| error.to_string())?;
                log.soft_delete_before(older)
                    .map_err(|error| error.to_string())
            })
            .await
            .map_err(CliError::TraceTask)?;
            match result {
                Ok(0) => (DataReceiptStatus::AlreadyAbsent, 0, None),
                Ok(count) => (
                    DataReceiptStatus::Deleted,
                    u64::try_from(count).unwrap_or(u64::MAX),
                    None,
                ),
                Err(error) => {
                    failed = true;
                    (DataReceiptStatus::Failed, 0, Some(error))
                }
            }
        } else {
            (
                DataReceiptStatus::AlreadyAbsent,
                0,
                Some("skill database does not exist".to_owned()),
            )
        };
        record_store(
            &events_path,
            &operation_id,
            DataStore::Skills,
            "retention",
            status,
            rows,
            0,
            detail,
            now,
            &mut stores,
        )
        .await?;
    }
    if options.acp {
        let (status, rows, detail) = if let Some(state_dir) = config.acp.state_dir.as_ref() {
            let state_dir = resolve(root, state_dir);
            match crate::acp_store::delete_indexes_before(
                &state_dir,
                u64::try_from(cutoff.unwrap_or(now)).unwrap_or(u64::MAX),
                config.acp.max_history_messages,
            )
            .await
            {
                Ok(0) => (DataReceiptStatus::AlreadyAbsent, 0, None),
                Ok(count) => (
                    DataReceiptStatus::Deleted,
                    u64::try_from(count).unwrap_or(u64::MAX),
                    None,
                ),
                Err(error) => {
                    failed = true;
                    (DataReceiptStatus::Failed, 0, Some(error.to_string()))
                }
            }
        } else {
            (
                DataReceiptStatus::AlreadyAbsent,
                0,
                Some("ACP persistence is not configured".to_owned()),
            )
        };
        record_store(
            &events_path,
            &operation_id,
            DataStore::Acp,
            "acp-indexes",
            status,
            rows,
            0,
            detail,
            now,
            &mut stores,
        )
        .await?;
    }
    if options.artifacts {
        let store = ArtifactStore::new(
            root.to_path_buf(),
            config.tools.artifact_dir.clone(),
            config.tools.max_artifact_bytes,
        )
        .with_retention(
            config.tools.artifact_retention_days,
            config.tools.artifact_max_bytes,
        );
        match store.cleanup().await {
            Ok(report) => {
                let status = if report.failed > 0 {
                    failed = true;
                    DataReceiptStatus::Failed
                } else if report.deleted == 0 {
                    DataReceiptStatus::AlreadyAbsent
                } else {
                    DataReceiptStatus::Deleted
                };
                record_store(
                    &events_path,
                    &operation_id,
                    DataStore::Artifacts,
                    "retention",
                    status,
                    u64::try_from(report.deleted).unwrap_or(u64::MAX),
                    report.freed_bytes,
                    Some(format!(
                        "scanned={} failed={} retained_bytes={}",
                        report.scanned, report.failed, report.retained_bytes
                    )),
                    now,
                    &mut stores,
                )
                .await?;
            }
            Err(error) => {
                failed = true;
                record_store(
                    &events_path,
                    &operation_id,
                    DataStore::Artifacts,
                    "retention",
                    DataReceiptStatus::Failed,
                    0,
                    0,
                    Some(error.to_string()),
                    now,
                    &mut stores,
                )
                .await?;
            }
        }
    }

    finish_operation(&events_path, &operation_id, failed).await?;
    render_report(
        &DataReport {
            report_version: REPORT_VERSION,
            operation_id,
            kind: "prune",
            selector,
            status: if failed { "partial" } else { "complete" },
            dry_run: false,
            stores,
        },
        options.json,
    )?;
    if failed {
        return Err(CliError::DataLifecycleFailed {
            summary: "data prune ended partial; rerun after fixing the failed store".to_owned(),
        });
    }
    Ok(())
}

fn prune_selector(options: &PruneOptions) -> String {
    let mut stores = Vec::new();
    if options.memory {
        stores.push(DataStore::Memory.as_str());
    }
    if options.skills {
        stores.push(DataStore::Skills.as_str());
    }
    if options.acp {
        stores.push(DataStore::Acp.as_str());
    }
    if options.artifacts {
        stores.push(DataStore::Artifacts.as_str());
    }
    format!("stores:{}", stores.join(","))
}

async fn plan_session(
    config: &HarnessConfig,
    root: &Path,
    session: &str,
    events_path: &Path,
) -> Result<SessionPlan, CliError> {
    let database = events_path.to_path_buf();
    let session_owned = session.to_owned();
    let trace = tokio::task::spawn_blocking(move || plan_forget_data(&database, &session_owned))
        .await
        .map_err(CliError::TraceTask)??;

    let memory_path = resolve(root, &config.memory.path);
    let memory = if memory_path.exists() {
        let session_id = SessionId::new(session.to_owned());
        tokio::task::spawn_blocking(move || {
            MemoryLog::open(&memory_path)
                .and_then(|log| log.count_live_for_session(&session_id))
                .map_err(|error| error.to_string())
        })
        .await
        .map_err(CliError::TraceTask)?
        .map_err(|error| CliError::DataLifecycleFailed { summary: error })?
    } else {
        0
    };

    let skills_path = resolve(root, &config.skills.path);
    let (skills, jobs_active, jobs_terminal) = if skills_path.exists() {
        let path = skills_path.clone();
        let session_id = SessionId::new(session.to_owned());
        let skills = tokio::task::spawn_blocking(move || {
            SkillLog::open(&path)
                .and_then(|log| log.count_live_for_session(&session_id))
                .map_err(|error| error.to_string())
        })
        .await
        .map_err(CliError::TraceTask)?
        .map_err(|error| CliError::DataLifecycleFailed { summary: error })?;
        let path = skills_path.clone();
        let session_id = SessionId::new(session.to_owned());
        let active = tokio::task::spawn_blocking(move || {
            SkillLog::open(&path)
                .map_err(|error| error.to_string())
                .and_then(|log| {
                    log.count_active_jobs_for_session(&session_id)
                        .map_err(|error| error.to_string())
                })
        })
        .await
        .map_err(CliError::TraceTask)?
        .map_err(|error| CliError::DataLifecycleFailed { summary: error })?;
        let path = skills_path;
        let session_id = SessionId::new(session.to_owned());
        let terminal = tokio::task::spawn_blocking(move || {
            SkillLog::open(&path)
                .map_err(|error| error.to_string())
                .and_then(|log| {
                    log.count_terminal_jobs_for_session(&session_id)
                        .map_err(|error| error.to_string())
                })
        })
        .await
        .map_err(CliError::TraceTask)?
        .map_err(|error| CliError::DataLifecycleFailed { summary: error })?;
        (skills, active, terminal)
    } else {
        (0, 0, 0)
    };

    let acp = if let Some(state_dir) = config.acp.state_dir.as_ref() {
        let state_dir = resolve(root, state_dir);
        crate::acp_store::index_exists_if_present(
            &state_dir,
            session,
            config.acp.max_history_messages,
        )
        .await
        .map_err(CliError::from)?
    } else {
        false
    };

    Ok(SessionPlan {
        memory,
        skills,
        jobs_active,
        jobs_terminal,
        acp,
        trace,
    })
}

#[derive(Debug, Clone)]
struct ArtifactPlan {
    data: PathBuf,
    sidecar: PathBuf,
    bytes: u64,
    present: bool,
}

async fn forget_artifact(
    config: &HarnessConfig,
    root: &Path,
    digest: &str,
    operation_id: &str,
    options: &ForgetOptions,
) -> Result<(), CliError> {
    let artifact_dir = config.tools.artifact_dir.clone();
    let root_path = root.to_path_buf();
    let digest_owned = digest.to_owned();
    let plan = tokio::task::spawn_blocking(move || {
        plan_artifact(&artifact_dir, &root_path, &digest_owned)
    })
    .await
    .map_err(CliError::TraceTask)??;
    if options.dry_run {
        let status = if plan.present {
            "planned"
        } else {
            "already_absent"
        };
        render_report(
            &DataReport {
                report_version: REPORT_VERSION,
                operation_id: operation_id.to_owned(),
                kind: "forget",
                selector: DataForgetSelection::Artifact(digest.to_owned()).label(),
                status: "planned",
                dry_run: true,
                stores: vec![StoreReport {
                    store: DataStore::Artifacts.as_str(),
                    target: digest.to_owned(),
                    status,
                    deleted_rows: u64::from(plan.present),
                    released_bytes: plan.bytes,
                    detail: None,
                }],
            },
            options.json,
        )?;
        return Ok(());
    }

    let events_path = events_path(config, root)?;
    let now = now_millis();
    begin_operation(
        &events_path,
        NewDataOperation::new(
            operation_id,
            DataOperationKind::Forget,
            DataForgetSelection::Artifact(digest.to_owned()).label(),
            options.reason.clone(),
            Timestamp::from_millis(now),
        )
        .map_err(|error| CliError::DataLifecycleFailed {
            summary: error.to_string(),
        })?,
    )
    .await?;

    let plan_for_delete = plan.clone();
    let (status, released, detail) =
        tokio::task::spawn_blocking(move || delete_artifact_plan(plan_for_delete))
            .await
            .map_err(CliError::TraceTask)?;
    let mut row = Vec::new();
    record_store(
        &events_path,
        operation_id,
        DataStore::Artifacts,
        digest,
        status,
        0,
        released,
        detail,
        now,
        &mut row,
    )
    .await?;
    let failed = status == DataReceiptStatus::Failed;
    finish_operation(&events_path, operation_id, failed).await?;
    render_report(
        &DataReport {
            report_version: REPORT_VERSION,
            operation_id: operation_id.to_owned(),
            kind: "forget",
            selector: DataForgetSelection::Artifact(digest.to_owned()).label(),
            status: if failed { "partial" } else { "complete" },
            dry_run: false,
            stores: row,
        },
        options.json,
    )?;
    if failed {
        return Err(CliError::DataLifecycleFailed {
            summary: format!("artifact `{digest}` could not be fully deleted"),
        });
    }
    Ok(())
}

fn delete_artifact_plan(plan: ArtifactPlan) -> (DataReceiptStatus, u64, Option<String>) {
    let mut status = DataReceiptStatus::AlreadyAbsent;
    let mut released = 0_u64;
    let detail = None;
    if plan.present {
        let data_size = std::fs::metadata(&plan.data)
            .map(|metadata| metadata.len())
            .unwrap_or(0);
        match std::fs::remove_file(&plan.data) {
            Ok(()) => {
                status = DataReceiptStatus::Deleted;
                released = released.saturating_add(data_size);
            }
            Err(error) => {
                return (DataReceiptStatus::Failed, 0, Some(error.to_string()));
            }
        }
    }
    if plan.sidecar.exists() {
        let size = std::fs::metadata(&plan.sidecar)
            .map(|metadata| metadata.len())
            .unwrap_or(0);
        match std::fs::remove_file(&plan.sidecar) {
            Ok(()) => {
                if status == DataReceiptStatus::AlreadyAbsent {
                    status = DataReceiptStatus::Deleted;
                }
                released = released.saturating_add(size);
            }
            Err(error) => {
                return (DataReceiptStatus::Failed, released, Some(error.to_string()));
            }
        }
    }
    (status, released, detail)
}

fn plan_artifact(artifact_dir: &Path, root: &Path, digest: &str) -> Result<ArtifactPlan, CliError> {
    let hex = normalize_digest(digest)?;
    let directory = resolve(root, artifact_dir);
    if !directory.exists() {
        return Ok(ArtifactPlan {
            data: PathBuf::new(),
            sidecar: PathBuf::new(),
            bytes: 0,
            present: false,
        });
    }
    let root_canonical =
        std::fs::canonicalize(root).map_err(|error| CliError::DataLifecycleFailed {
            summary: format!("workspace root cannot be canonicalized: {error}"),
        })?;
    let directory =
        std::fs::canonicalize(&directory).map_err(|error| CliError::DataLifecycleFailed {
            summary: format!("artifact directory cannot be canonicalized: {error}"),
        })?;
    if !directory.starts_with(&root_canonical) {
        return Err(CliError::DataLifecycleFailed {
            summary: "artifact directory resolves outside the workspace".to_owned(),
        });
    }
    let shard = directory.join(&hex[..2]);
    let data = shard.join(&hex);
    let sidecar = shard.join(format!("{hex}.json"));
    let mut bytes = 0_u64;
    let present = match std::fs::symlink_metadata(&data) {
        Ok(metadata) if metadata.file_type().is_symlink() => {
            return Err(CliError::DataLifecycleFailed {
                summary: format!("artifact `{}` is a symbolic link", data.display()),
            });
        }
        Ok(metadata) if metadata.is_file() => {
            let content = std::fs::read(&data).map_err(|error| CliError::DataLifecycleFailed {
                summary: format!("artifact `{}` cannot be read: {error}", data.display()),
            })?;
            let actual = format!("sha256:{}", hex_encode(&Sha256::digest(&content)));
            if actual != format!("sha256:{hex}") {
                return Err(CliError::DataLifecycleFailed {
                    summary: format!(
                        "artifact `{digest}` content digest does not match the selector"
                    ),
                });
            }
            bytes = bytes.saturating_add(metadata.len());
            true
        }
        Ok(_) => {
            return Err(CliError::DataLifecycleFailed {
                summary: format!("artifact `{}` is not a regular file", data.display()),
            });
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
        Err(error) => {
            return Err(CliError::DataLifecycleFailed {
                summary: format!("artifact `{}` cannot be inspected: {error}", data.display()),
            });
        }
    };
    match std::fs::symlink_metadata(&sidecar) {
        Ok(metadata) if metadata.file_type().is_symlink() => {
            return Err(CliError::DataLifecycleFailed {
                summary: format!(
                    "artifact sidecar `{}` is a symbolic link",
                    sidecar.display()
                ),
            });
        }
        Ok(metadata) if metadata.is_file() => {
            bytes = bytes.saturating_add(metadata.len());
        }
        Ok(_) => {
            return Err(CliError::DataLifecycleFailed {
                summary: format!(
                    "artifact sidecar `{}` is not a regular file",
                    sidecar.display()
                ),
            });
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            return Err(CliError::DataLifecycleFailed {
                summary: format!(
                    "artifact sidecar `{}` cannot be inspected: {error}",
                    sidecar.display()
                ),
            });
        }
    }
    Ok(ArtifactPlan {
        data,
        sidecar,
        bytes,
        present,
    })
}

fn planned_session_stores(session: &str, plan: &SessionPlan) -> Vec<StoreReport> {
    vec![
        StoreReport {
            store: DataStore::Memory.as_str(),
            target: session.to_owned(),
            status: "planned",
            deleted_rows: plan.memory,
            released_bytes: 0,
            detail: None,
        },
        StoreReport {
            store: DataStore::Skills.as_str(),
            target: session.to_owned(),
            status: "planned",
            deleted_rows: plan.skills,
            released_bytes: 0,
            detail: None,
        },
        StoreReport {
            store: DataStore::SkillJobs.as_str(),
            target: session.to_owned(),
            status: "planned",
            deleted_rows: plan.jobs_terminal,
            released_bytes: 0,
            detail: Some(format!(
                "{} active job(s) would refuse the deletion",
                plan.jobs_active
            )),
        },
        StoreReport {
            store: DataStore::Acp.as_str(),
            target: session.to_owned(),
            status: "planned",
            deleted_rows: u64::from(plan.acp),
            released_bytes: 0,
            detail: None,
        },
        StoreReport {
            store: DataStore::Artifacts.as_str(),
            target: session.to_owned(),
            status: "skipped",
            deleted_rows: 0,
            released_bytes: 0,
            detail: Some("artifacts are not session-scoped".to_owned()),
        },
        StoreReport {
            store: DataStore::Trace.as_str(),
            target: session.to_owned(),
            status: "planned",
            deleted_rows: plan.trace.turns,
            released_bytes: plan.trace.bytes,
            detail: None,
        },
    ]
}

fn render_report(report: &DataReport, json: bool) -> Result<(), CliError> {
    if json {
        let rendered = serde_json::to_string_pretty(report).map_err(CliError::DataReport)?;
        println!("{rendered}");
    } else {
        println!(
            "operation {} {} {} status={}",
            report.operation_id, report.kind, report.selector, report.status
        );
        for store in &report.stores {
            print!(
                "{}\t{}\trows={}\tbytes={}",
                store.store, store.status, store.deleted_rows, store.released_bytes
            );
            if let Some(detail) = &store.detail {
                print!("\t{detail}");
            }
            println!();
        }
    }
    Ok(())
}

fn events_path(config: &HarnessConfig, root: &Path) -> Result<PathBuf, CliError> {
    let Some(path) = config.events.path.as_ref() else {
        return Err(CliError::DataRequiresEventStore);
    };
    let path = resolve(root, path);
    if !path.exists() {
        return Err(CliError::DataEventStoreMissing { path });
    }
    Ok(path)
}

fn resolve(root: &Path, configured: &Path) -> PathBuf {
    if configured.is_absolute() {
        configured.to_path_buf()
    } else {
        root.join(configured)
    }
}

fn now_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| i64::try_from(duration.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

fn generate_operation_id() -> Result<String, CliError> {
    let mut bytes = [0_u8; 16];
    getrandom::fill(&mut bytes).map_err(|error| CliError::DataLifecycleFailed {
        summary: format!("system randomness is unavailable: {error}"),
    })?;
    Ok(hex_encode(&bytes))
}

fn validate_operation_id(value: &str) -> Result<String, CliError> {
    if value.len() == 32
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        Ok(value.to_owned())
    } else {
        Err(CliError::InvalidDataCommand {
            message: "`--operation` must be 32 lowercase hex characters".to_owned(),
        })
    }
}

fn normalize_digest(value: &str) -> Result<String, CliError> {
    let hex = value.strip_prefix("sha256:").unwrap_or(value);
    if hex.len() != 64
        || !hex
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(CliError::InvalidDataCommand {
            message:
                "artifact digest must be 64 lowercase hex characters, optionally prefixed `sha256:`"
                    .to_owned(),
        });
    }
    Ok(hex.to_owned())
}

fn hex_encode(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}
