//! Linux integration tests for ADR-0005 command isolation.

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

fn shell_in(directory: &Path, command: impl Into<String>) -> CommandSpec {
    shell(command).with_current_dir(directory)
}

fn bash_in(directory: &Path, command: impl Into<String>) -> CommandSpec {
    CommandSpec::new("bash")
        .with_args(["-c".to_owned(), command.into()])
        .with_current_dir(directory)
        .with_output_limit(16 * 1024)
}

fn shell_quote_path(path: &Path) -> String {
    format!("'{}'", path.display().to_string().replace('\'', "'\\''"))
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
        "grep '^NoNewPrivs:' /proc/$$/status; \
         grep -E '^(Max cpu time|Max open files|Max processes)' /proc/$$/limits",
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
    let spec = shell_in(temp.path(), "sleep 30 & echo $! > child.pid; wait");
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
    let pid: u32 = std::fs::read_to_string(temp.path().join("child.pid"))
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
    let spec = shell_in(
        temp.path(),
        "trap '' TERM; echo $$ > shell.pid; while :; do sleep 1; done",
    );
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
    let pid: u32 = std::fs::read_to_string(temp.path().join("shell.pid"))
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
    let spec = shell_in(temp.path(), "sleep 30 & echo $! > child.pid; wait");
    let policy = IsolationPolicy::isolated();
    let mut future = Box::pin(run_supervised_with_policy(
        &spec,
        Duration::from_secs(30),
        &policy,
    ));

    tokio::select! {
        result = &mut future => panic!("the command must be cancelled before completion: {result:?}"),
        result = tokio::time::timeout(Duration::from_secs(5), async {
            while !pidfile.exists() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }) => result.expect("the child pid file must appear while the command runs"),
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
    let spec = shell_in(
        temp.path(),
        "dd if=/dev/zero of=bounded.bin bs=8192 count=1 2>/dev/null; true",
    );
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
async fn isolated_mode_enforces_filesystem_boundaries() {
    let workspace = TempDir::new("fs-workspace");
    let outside = TempDir::new("fs-outside");
    let secret = outside.path().join("secret.txt");
    let escape = outside.path().join("escape.txt");
    std::fs::write(&secret, "outside secret").expect("outside file must be writable");
    let command = format!(
        "printf inside > inside.txt; \
         cat {} >/dev/null 2>&1 && echo outside-readable || echo outside-denied; \
         if printf x > {} 2>/dev/null; then echo escape-allowed; else echo escape-denied; fi; \
         cat /etc/passwd >/dev/null 2>&1 && echo system-readable || echo system-denied",
        shell_quote_path(&secret),
        shell_quote_path(&escape)
    );

    let output = run_supervised_with_policy(
        &shell_in(workspace.path(), command),
        Duration::from_secs(5),
        &IsolationPolicy::isolated(),
    )
    .await
    .expect("isolated command must run");

    assert!(
        output.status.success(),
        "command failed: {:?}; stderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr.bytes)
    );
    let stdout = String::from_utf8_lossy(&output.stdout.bytes);
    assert!(stdout.contains("outside-denied"), "{stdout:?}");
    assert!(stdout.contains("escape-denied"), "{stdout:?}");
    assert!(stdout.contains("system-readable"), "{stdout:?}");
    assert_eq!(
        std::fs::read_to_string(workspace.path().join("inside.txt"))
            .expect("workspace write must succeed"),
        "inside"
    );
    assert!(
        !escape.exists(),
        "a write outside the workspace must not create a file"
    );
}

#[tokio::test]
async fn isolated_mode_denies_home_and_credential_directories() {
    let Some(home) = std::env::var_os("HOME").filter(|value| !value.is_empty()) else {
        return;
    };
    let home = PathBuf::from(home);
    let workspace = TempDir::new("home-denied");
    let command = format!(
        "ls {} >/dev/null 2>&1 && echo home-readable || echo home-denied; \
         cat {}/.ssh/id_rsa >/dev/null 2>&1 && echo ssh-readable || echo ssh-denied",
        shell_quote_path(&home),
        shell_quote_path(&home)
    );

    let output = run_supervised_with_policy(
        &shell_in(workspace.path(), command),
        Duration::from_secs(5),
        &IsolationPolicy::isolated(),
    )
    .await
    .expect("isolated command must run");

    assert!(
        output.status.success(),
        "command failed: {:?}; stderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr.bytes)
    );
    let stdout = String::from_utf8_lossy(&output.stdout.bytes);
    assert!(
        stdout.contains("home-denied"),
        "$HOME must not be readable: {stdout:?}"
    );
    assert!(
        stdout.contains("ssh-denied"),
        "credential paths must not be readable: {stdout:?}"
    );

    for root in [home.clone(), home.join(".ssh")] {
        let policy = IsolationPolicy::isolated().with_writable_roots([root]);
        let error = run_supervised_with_policy(
            &shell_in(workspace.path(), "true"),
            Duration::from_secs(5),
            &policy,
        )
        .await
        .expect_err("protected paths must not be made writable");
        assert!(
            matches!(error, SupervisorError::IsolationUnavailable(_)),
            "expected fail-closed isolation error, got {error}"
        );
    }
}

#[tokio::test]
async fn isolated_mode_denies_network_by_default() {
    let workspace = TempDir::new("network-denied");
    let command = "(printf x > /dev/tcp/127.0.0.1/1) >/dev/null 2>&1 && echo tcp-open || echo tcp-denied; \
                   (printf x > /dev/udp/127.0.0.1/53) >/dev/null 2>&1 && echo udp-open || echo udp-denied";

    let output = run_supervised_with_policy(
        &bash_in(workspace.path(), command),
        Duration::from_secs(5),
        &IsolationPolicy::isolated(),
    )
    .await
    .expect("isolated command must run");

    assert!(
        output.status.success(),
        "command failed: {:?}; stderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr.bytes)
    );
    let stdout = String::from_utf8_lossy(&output.stdout.bytes);
    assert!(
        stdout.contains("tcp-denied"),
        "TCP must be denied: {stdout:?}"
    );
    assert!(
        stdout.contains("udp-denied"),
        "UDP must be denied: {stdout:?}"
    );
}

#[tokio::test]
async fn isolated_mode_allows_network_only_when_explicitly_enabled() {
    let workspace = TempDir::new("network-allowed");
    let outside = TempDir::new("network-allowed-outside");
    let outside_file = outside.path().join("escape.txt");
    let listener =
        std::net::TcpListener::bind(("127.0.0.1", 0)).expect("loopback listener must bind");
    listener
        .set_nonblocking(true)
        .expect("listener must become nonblocking");
    let port = listener
        .local_addr()
        .expect("listener address must be available")
        .port();
    let accept = tokio::task::spawn_blocking(move || -> Result<[u8; 4], String> {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    use std::io::Read;
                    let mut buffer = [0_u8; 4];
                    stream
                        .read_exact(&mut buffer)
                        .map_err(|error| error.to_string())?;
                    return Ok(buffer);
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    if Instant::now() >= deadline {
                        return Err("loopback accept timed out".to_owned());
                    }
                    std::thread::sleep(Duration::from_millis(10));
                }
                Err(error) => return Err(error.to_string()),
            }
        }
    });

    let output = run_supervised_with_policy(
        &bash_in(
            workspace.path(),
            format!(
                "printf ping > /dev/tcp/127.0.0.1/{port} && ! (printf x > {} 2>/dev/null)",
                shell_quote_path(&outside_file)
            ),
        ),
        Duration::from_secs(5),
        &IsolationPolicy::isolated().with_network(true),
    )
    .await
    .expect("network-enabled isolated command must run");

    assert!(
        output.status.success(),
        "command failed: {:?}; stderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr.bytes)
    );
    let received = accept
        .await
        .expect("accept task must not panic")
        .expect("loopback connection must be accepted");
    assert_eq!(&received, b"ping");
    assert!(
        !outside_file.exists(),
        "network=true must not disable filesystem isolation"
    );
}

#[tokio::test]
async fn isolated_mode_allows_configured_roots_and_cleans_dedicated_tmpdir() {
    let workspace = TempDir::new("writable-workspace");
    let extra = TempDir::new("writable-extra");
    let blocked = TempDir::new("writable-blocked");
    let extra_file = extra.path().join("extra.txt");
    let blocked_file = blocked.path().join("blocked.txt");
    let command = format!(
        "printf extra > {}; \
         printf tmp > \"$TMPDIR/owned\"; \
         test -f \"$TMPDIR/owned\" && echo tmp-ok || echo tmp-failed; \
         if printf blocked > {} 2>/dev/null; then echo blocked-open; else echo blocked-denied; fi; \
         printf 'TMPDIR=%s\\n' \"$TMPDIR\"",
        shell_quote_path(&extra_file),
        shell_quote_path(&blocked_file)
    );
    let policy = IsolationPolicy::isolated().with_writable_roots([extra.path().to_path_buf()]);

    let output = run_supervised_with_policy(
        &shell_in(workspace.path(), command),
        Duration::from_secs(5),
        &policy,
    )
    .await
    .expect("isolated command must run");

    assert!(
        output.status.success(),
        "command failed: {:?}; stderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr.bytes)
    );
    let stdout = String::from_utf8_lossy(&output.stdout.bytes);
    assert!(
        stdout.contains("tmp-ok"),
        "dedicated TMPDIR must be writable: {stdout:?}"
    );
    assert!(
        stdout.contains("blocked-denied"),
        "other roots must stay denied: {stdout:?}"
    );
    assert_eq!(
        std::fs::read_to_string(&extra_file).expect("configured writable root must be writable"),
        "extra"
    );
    assert!(!blocked_file.exists());
    let temp_dir = stdout
        .lines()
        .find_map(|line| line.strip_prefix("TMPDIR="))
        .expect("the command must report its dedicated TMPDIR");
    assert!(
        temp_dir.contains("jessica-isolated-"),
        "TMPDIR must be a dedicated directory: {temp_dir}"
    );
    assert!(
        !Path::new(temp_dir).exists(),
        "the dedicated TMPDIR must be removed after the command"
    );
}

#[tokio::test]
async fn isolated_mode_limits_proc_to_the_supervised_process() {
    let workspace = TempDir::new("proc-scope");
    let command = "grep '^NoNewPrivs:' /proc/$$/status >/dev/null 2>&1 && echo self-ok || echo self-denied; \
                   cat /proc/1/status >/dev/null 2>&1 && echo other-readable || echo other-denied";

    let output = run_supervised_with_policy(
        &shell_in(workspace.path(), command),
        Duration::from_secs(5),
        &IsolationPolicy::isolated(),
    )
    .await
    .expect("isolated command must run");

    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout.bytes);
    assert!(
        stdout.contains("self-ok"),
        "own /proc entry must remain readable: {stdout:?}"
    );
    assert!(
        stdout.contains("other-denied"),
        "other PID /proc entries must be denied: {stdout:?}"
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
