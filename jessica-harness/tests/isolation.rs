//! Linux integration tests for ADR-0005 Slice 4 command isolation.

#![cfg(target_os = "linux")]

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use jessica_harness::{
    CommandSpec, IsolationPolicy, SupervisorError, run_supervised, run_supervised_with_policy,
};

/// Temporary directory removed when the test ends.
struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "jessica-isolation-{label}-{}-{id}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).expect("temporary directory must be creatable");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn shell(command: impl Into<String>) -> CommandSpec {
    CommandSpec::new("sh")
        .with_args(["-c".to_owned(), command.into()])
        .with_output_limit(16 * 1024)
}

async fn wait_for_process_exit(pid: u32, timeout: Duration) -> bool {
    let proc_path = PathBuf::from(format!("/proc/{pid}"));
    let deadline = Instant::now() + timeout;
    while proc_path.exists() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    !proc_path.exists()
}

#[tokio::test]
async fn isolated_mode_applies_no_new_privs_and_rlimits() {
    let policy = IsolationPolicy::isolated()
        .with_max_cpu_seconds(3)
        .with_max_open_files(48)
        .with_max_processes(2048);
    let spec = shell(
        "grep '^NoNewPrivs:' /proc/self/status; \
         grep -E '^(Max cpu time|Max open files|Max processes)' /proc/self/limits",
    );

    let output = run_supervised_with_policy(&spec, Duration::from_secs(5), &policy)
        .await
        .expect("isolated command must run");

    assert!(
        output.status.success(),
        "command failed: {:?}; stderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr.bytes)
    );
    let stdout = String::from_utf8_lossy(&output.stdout.bytes);
    let lines: Vec<&str> = stdout.lines().map(str::trim).collect();
    assert!(
        lines
            .iter()
            .any(|line| line.split_whitespace().eq(["NoNewPrivs:", "1"])),
        "no_new_privs must be enabled: {stdout:?}"
    );
    let limit_value = |prefix: &str| {
        lines
            .iter()
            .find(|line| line.starts_with(prefix))
            .and_then(|line| line.split_whitespace().nth(3))
    };
    assert_eq!(limit_value("Max cpu time"), Some("3"), "{stdout:?}");
    assert_eq!(limit_value("Max open files"), Some("48"), "{stdout:?}");
    assert_eq!(limit_value("Max processes"), Some("2048"), "{stdout:?}");
}

#[tokio::test]
async fn isolated_mode_creates_an_independent_session_and_process_group() {
    let spec = shell(r#"set -- $(cat /proc/$$/stat); printf '%s %s %s\n' "$1" "$5" "$6""#);

    let output =
        run_supervised_with_policy(&spec, Duration::from_secs(5), &IsolationPolicy::isolated())
            .await
            .expect("isolated command must run");

    assert!(
        output.status.success(),
        "command failed: {:?}",
        output.status
    );
    let stdout = String::from_utf8_lossy(&output.stdout.bytes);
    let fields: Vec<&str> = stdout.split_whitespace().collect();
    assert_eq!(fields.len(), 3, "unexpected stat output: {stdout:?}");
    assert_eq!(
        fields[0], fields[1],
        "child pid must lead its own process group: {stdout:?}"
    );
    assert_eq!(
        fields[0], fields[2],
        "child pid must lead its own session: {stdout:?}"
    );
}

#[tokio::test]
async fn isolated_timeout_terminates_background_process_tree() {
    let temp = TempDir::new("tree");
    let pidfile = temp.path().join("child.pid");
    let spec = shell(format!(
        "sleep 30 & echo $! > '{}'; wait",
        pidfile.display()
    ));
    let started = Instant::now();

    let error = run_supervised_with_policy(
        &spec,
        Duration::from_millis(500),
        &IsolationPolicy::isolated(),
    )
    .await
    .expect_err("the background command must time out");

    assert!(
        matches!(error, SupervisorError::Timeout { .. }),
        "unexpected error: {error}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(4),
        "timeout cleanup must be bounded"
    );
    let pid: u32 = std::fs::read_to_string(&pidfile)
        .expect("the child pid file must be written")
        .trim()
        .parse()
        .expect("the child pid must be numeric");
    assert!(
        wait_for_process_exit(pid, Duration::from_secs(2)).await,
        "background child {pid} survived the isolated timeout"
    );
}

#[tokio::test]
async fn isolated_timeout_kills_descendants_that_ignore_sigterm() {
    let temp = TempDir::new("sigkill");
    let pidfile = temp.path().join("shell.pid");
    let spec = shell(format!(
        "trap '' TERM; echo $$ > '{}'; while :; do sleep 1; done",
        pidfile.display()
    ));
    let started = Instant::now();

    let error = run_supervised_with_policy(
        &spec,
        Duration::from_millis(300),
        &IsolationPolicy::isolated(),
    )
    .await
    .expect_err("the TERM-ignoring command must time out");

    assert!(
        matches!(error, SupervisorError::Timeout { .. }),
        "unexpected error: {error}"
    );
    assert!(
        started.elapsed() < Duration::from_secs(4),
        "SIGKILL grace cleanup must be bounded"
    );
    let pid: u32 = std::fs::read_to_string(&pidfile)
        .expect("the shell pid file must be written")
        .trim()
        .parse()
        .expect("the shell pid must be numeric");
    assert!(
        wait_for_process_exit(pid, Duration::from_secs(2)).await,
        "TERM-ignoring child {pid} survived the SIGKILL escalation"
    );
}

#[tokio::test]
async fn dropping_an_isolated_future_cleans_up_the_process_group() {
    let temp = TempDir::new("cancel");
    let pidfile = temp.path().join("child.pid");
    let spec = shell(format!(
        "sleep 30 & echo $! > '{}'; wait",
        pidfile.display()
    ));
    let policy = IsolationPolicy::isolated();
    let mut future = Box::pin(run_supervised_with_policy(
        &spec,
        Duration::from_secs(30),
        &policy,
    ));

    tokio::select! {
        result = &mut future => panic!("the command must be cancelled before completion: {result:?}"),
        _ = async {
            while !pidfile.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        } => {}
    }
    let pid: u32 = std::fs::read_to_string(&pidfile)
        .expect("the child pid file must be written")
        .trim()
        .parse()
        .expect("the child pid must be numeric");

    drop(future);

    assert!(
        wait_for_process_exit(pid, Duration::from_secs(2)).await,
        "background child {pid} survived future cancellation"
    );
}

#[tokio::test]
async fn isolated_cpu_limit_terminates_a_runaway_process() {
    let policy = IsolationPolicy::isolated().with_max_cpu_seconds(1);
    let started = Instant::now();

    let output = run_supervised_with_policy(
        &shell("while :; do :; done"),
        Duration::from_secs(5),
        &policy,
    )
    .await
    .expect("RLIMIT_CPU must terminate the command before the wall deadline");

    assert!(
        !output.status.success(),
        "a CPU-bound process must not exit successfully under RLIMIT_CPU"
    );
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "the CPU limit must trigger before the outer deadline"
    );
}

#[tokio::test]
async fn isolated_file_size_limit_bounds_written_files() {
    let temp = TempDir::new("fsize");
    let output_file = temp.path().join("bounded.bin");
    let spec = shell(format!(
        "dd if=/dev/zero of='{}' bs=8192 count=1 2>/dev/null; true",
        output_file.display()
    ));
    let policy = IsolationPolicy::isolated().with_max_file_size_bytes(4096);

    let output = run_supervised_with_policy(&spec, Duration::from_secs(5), &policy)
        .await
        .expect("the file-size-limited command must run");

    assert!(output.status.success());
    let size = std::fs::metadata(&output_file)
        .expect("the output file must exist")
        .len();
    assert!(
        size <= 4096,
        "RLIMIT_FSIZE must bound the created file, got {size} bytes"
    );
}

#[tokio::test]
async fn process_mode_keeps_the_existing_behavior() {
    let output = run_supervised(&shell("printf compatible"), Duration::from_secs(5))
        .await
        .expect("process mode must continue to execute commands");
    assert!(output.status.success());
    assert_eq!(output.stdout.bytes, b"compatible");
}
