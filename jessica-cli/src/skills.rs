//! Manual skill-review CLI commands.

use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use jessica_app::skills::open_skill_store;
use jessica_config::SkillsConfig;
use jessica_memory::{Skill, SkillId, SkillLogError, SkillStatus, Timestamp};
use thiserror::Error;

/// Default number of rows shown by `jessica skills list`.
const DEFAULT_LIST_LIMIT: usize = 50;

/// Returns the current wall-clock time in Unix milliseconds.
fn now() -> Timestamp {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0);
    Timestamp::from_millis(millis)
}

/// A manual skill-review command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SkillCommand {
    /// Lists live skills, optionally filtered by status.
    List {
        /// Status filter; `None` lists every live skill.
        status: Option<SkillStatus>,
        /// Maximum rows to print.
        limit: usize,
    },
    /// Prints one skill, including soft-deleted rows.
    Show {
        /// Skill identifier.
        id: SkillId,
    },
    /// Activates one draft skill.
    Activate {
        /// Skill identifier.
        id: SkillId,
    },
    /// Soft-deletes one skill.
    Delete {
        /// Skill identifier.
        id: SkillId,
    },
}

/// Runs one manual skill-review command without a provider or wasm tools.
pub async fn run_skill_command(
    config: &SkillsConfig,
    root: &Path,
    command: SkillCommand,
) -> Result<(), SkillCommandError> {
    if !config.enabled {
        return Err(SkillCommandError::Disabled);
    }
    let store = open_skill_store(config, root)
        .await
        .map_err(|error| SkillCommandError::Open {
            message: error.to_string(),
        })?;

    match command {
        SkillCommand::List { status, limit } => {
            let skills = match status {
                Some(status) => store.list_by_status(status, limit).await?,
                None => store.list_recent(limit).await?,
            };
            if skills.is_empty() {
                println!("no skills");
                return Ok(());
            }
            for skill in skills {
                println!(
                    "{}\t{}\t{}\t{}",
                    skill.id().get(),
                    skill.status(),
                    skill.created_at().as_millis(),
                    skill.name()
                );
            }
        }
        SkillCommand::Show { id } => {
            let skill = store
                .get(id)
                .await?
                .ok_or(SkillCommandError::NotFound { id: id.get() })?;
            print_skill(&skill);
        }
        SkillCommand::Activate { id } => {
            store.activate(id, now()).await?;
            let skill = store
                .get(id)
                .await?
                .ok_or(SkillCommandError::NotFound { id: id.get() })?;
            println!("skill {}: {}", skill.id().get(), skill.status());
        }
        SkillCommand::Delete { id } => {
            store.soft_delete(id, now()).await?;
            println!("skill {}: deleted", id.get());
        }
    }
    Ok(())
}

/// Prints one skill without provenance JSON or raw tool outputs.
fn print_skill(skill: &Skill) {
    println!("id: {}", skill.id().get());
    println!("status: {}", skill.status());
    println!("created_at_ms: {}", skill.created_at().as_millis());
    println!(
        "activated_at_ms: {}",
        skill
            .activated_at()
            .map_or_else(|| "-".to_owned(), |at| at.as_millis().to_string())
    );
    println!(
        "deleted_at_ms: {}",
        skill
            .deleted_at()
            .map_or_else(|| "-".to_owned(), |at| at.as_millis().to_string())
    );
    println!("source_session: {}", skill.source().session_id);
    println!("source_turn_index: {}", skill.source().turn_index);
    println!("name: {}", skill.name());
    println!("description: {}", skill.description());
    println!("instructions: {}", skill.instructions());
    println!("tags: {}", skill.tags().join(", "));
}

/// Default row limit for `jessica skills list`.
pub const fn default_list_limit() -> usize {
    DEFAULT_LIST_LIMIT
}

/// Errors raised while opening or executing a skill-review command.
#[derive(Debug, Error)]
pub enum SkillCommandError {
    /// The `[skills]` section is disabled.
    #[error("skills are disabled; set `[skills] enabled = true` to review them")]
    Disabled,
    /// The skill store could not be opened.
    #[error("failed to open the skill store: {message}")]
    Open {
        /// Underlying open failure.
        message: String,
    },
    /// The requested skill does not exist.
    #[error("skill {id} does not exist")]
    NotFound {
        /// Requested identifier.
        id: i64,
    },
    /// A storage operation failed.
    #[error(transparent)]
    Store(#[from] SkillLogError),
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    use jessica_core::types::SessionId;
    use jessica_memory::{
        NewSkill, SkillLog, SkillSource as StoredSkillSource, SqliteSkillStore, WorkspaceScope,
    };

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(label: &str) -> Self {
            static COUNTER: AtomicU64 = AtomicU64::new(0);
            let unique = COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "jessica-cli-skills-{label}-{}-{unique}",
                std::process::id()
            ));
            std::fs::create_dir_all(&path).expect("temporary directory should be created");
            Self { path }
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.path);
        }
    }

    fn enabled_config() -> SkillsConfig {
        SkillsConfig {
            enabled: true,
            ..SkillsConfig::default()
        }
    }

    fn scope(database: &Path, workspace: &Path) -> WorkspaceScope {
        let canonical = std::fs::canonicalize(workspace).expect("workspace must canonicalize");
        SqliteSkillStore::open(database, canonical)
            .expect("skill store should open")
            .workspace_scope()
            .clone()
    }

    #[tokio::test]
    async fn skills_list_show_activate_and_delete_are_non_destructive() {
        let temp = TempDir::new("commands");
        let config = SkillsConfig {
            path: PathBuf::from("skills.db"),
            ..enabled_config()
        };
        let database = temp.path.join("skills.db");
        let workspace = scope(&database, &temp.path);
        let log = SkillLog::open(&database).expect("skill log should open");
        let id = log
            .append(
                NewSkill::new(
                    workspace,
                    StoredSkillSource::new(SessionId::new("command-session"), 0, 1, 1, 0),
                    "command skill",
                    "description",
                    "instructions",
                    vec!["tag".to_owned()],
                    Timestamp::from_millis(1),
                )
                .expect("skill should construct"),
            )
            .expect("skill should append");
        drop(log);

        run_skill_command(
            &config,
            &temp.path,
            SkillCommand::List {
                status: Some(SkillStatus::Draft),
                limit: default_list_limit(),
            },
        )
        .await
        .expect("list should succeed");
        run_skill_command(&config, &temp.path, SkillCommand::Show { id })
            .await
            .expect("show should succeed");
        run_skill_command(&config, &temp.path, SkillCommand::Activate { id })
            .await
            .expect("activate should succeed");
        run_skill_command(&config, &temp.path, SkillCommand::Delete { id })
            .await
            .expect("delete should succeed");

        let store = open_skill_store(&config, &temp.path)
            .await
            .expect("store should reopen");
        let skill = store
            .get(id)
            .await
            .expect("lookup should succeed")
            .expect("soft-deleted skill should still exist");
        assert!(skill.deleted_at().is_some());
        assert_eq!(skill.status(), SkillStatus::Active);
        assert!(
            store
                .list_recent(10)
                .await
                .expect("list should succeed")
                .is_empty(),
            "soft-deleted skills must not be listed"
        );
    }

    #[tokio::test]
    async fn disabled_skills_reject_manual_commands_without_creating_a_database() {
        let temp = TempDir::new("commands-disabled");
        let config = SkillsConfig {
            enabled: false,
            path: PathBuf::from(".jessica/skills.db"),
            ..SkillsConfig::default()
        };

        let error = run_skill_command(
            &config,
            &temp.path,
            SkillCommand::List {
                status: None,
                limit: 10,
            },
        )
        .await
        .expect_err("disabled skills must reject review commands");
        assert!(matches!(error, SkillCommandError::Disabled));
        assert!(!temp.path.join(".jessica").exists());
    }

    #[tokio::test]
    async fn missing_skills_report_a_structured_not_found_error() {
        let temp = TempDir::new("missing");
        let config = SkillsConfig {
            path: PathBuf::from("skills.db"),
            ..enabled_config()
        };
        let error = run_skill_command(
            &config,
            &temp.path,
            SkillCommand::Show {
                id: SkillId::from_raw(999),
            },
        )
        .await
        .expect_err("missing skills must fail");
        assert!(matches!(error, SkillCommandError::NotFound { id: 999 }));
    }
}
