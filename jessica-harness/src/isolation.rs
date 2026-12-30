//! OS-level command isolation policy and Linux enforcement primitives.
//!
//! The compatibility [`IsolationMode::Process`] mode preserves the original
//! supervisor behavior and is not a security boundary. [`IsolationMode::Isolated`]
//! is explicit opt-in and fail-closed: unsupported platforms or missing kernel
//! capabilities return [`IsolationUnavailable`] instead of running the command
//! without isolation.
//!
//! On Linux, isolation consists of a new session/process group, `RLIMIT_*`
//! limits, `PR_SET_NO_NEW_PRIVS`, and a parent-death signal. File-system and
//! network boundaries are layered on top by ADR-0005 Slice 5.

use std::io;
use std::time::Duration;

use thiserror::Error;

/// Default CPU-time limit for isolated commands, in seconds.
pub const DEFAULT_ISOLATION_MAX_CPU_SECONDS: u64 = 10;
/// Default address-space limit for isolated commands, in bytes.
pub const DEFAULT_ISOLATION_MAX_MEMORY_BYTES: u64 = 512 * 1024 * 1024;
/// Default maximum created-file size for isolated commands, in bytes.
pub const DEFAULT_ISOLATION_MAX_FILE_SIZE_BYTES: u64 = 64 * 1024 * 1024;
/// Default maximum process count for isolated commands.
///
/// Linux `RLIMIT_NPROC` is enforced per real UID across all processes and
/// threads of that user. The default stays well above a typical desktop
/// session; cgroup-based per-tree accounting is deferred.
pub const DEFAULT_ISOLATION_MAX_PROCESSES: u64 = 1024;
/// Default maximum open-file count for isolated commands.
pub const DEFAULT_ISOLATION_MAX_OPEN_FILES: u64 = 256;

/// Grace period between SIGTERM and SIGKILL when cleaning up a process group.
pub(crate) const TERMINATION_GRACE: Duration = Duration::from_millis(500);

/// Whether commands use the compatibility supervisor or OS isolation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum IsolationMode {
    /// Compatibility mode with no process-group cleanup, rlimits, or
    /// `no_new_privs`. This mode is not a security sandbox.
    #[default]
    Process,
    /// OS-enforced isolation; unsupported platforms fail closed.
    Isolated,
}

impl IsolationMode {
    /// Returns the stable lowercase name used in logs and structured errors.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Process => "process",
            Self::Isolated => "isolated",
        }
    }

    /// Returns whether OS isolation was requested.
    pub const fn is_isolated(self) -> bool {
        matches!(self, Self::Isolated)
    }
}

impl std::fmt::Display for IsolationMode {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Policy applied to every supervised command execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IsolationPolicy {
    /// Requested isolation mode.
    pub mode: IsolationMode,
    /// CPU-time limit in seconds for `isolated` commands.
    pub max_cpu_seconds: u64,
    /// Address-space limit in bytes for `isolated` commands.
    pub max_memory_bytes: u64,
    /// Maximum created-file size in bytes for `isolated` commands.
    pub max_file_size_bytes: u64,
    /// Maximum process count for `isolated` commands.
    ///
    /// Linux maps this to `RLIMIT_NPROC`, enforced per real UID across the
    /// user's processes and threads rather than per command tree.
    pub max_processes: u64,
    /// Maximum open-file count for `isolated` commands.
    pub max_open_files: u64,
}

impl Default for IsolationPolicy {
    fn default() -> Self {
        Self::process()
    }
}

impl IsolationPolicy {
    /// Returns the backward-compatible `process` policy.
    pub const fn process() -> Self {
        Self {
            mode: IsolationMode::Process,
            max_cpu_seconds: DEFAULT_ISOLATION_MAX_CPU_SECONDS,
            max_memory_bytes: DEFAULT_ISOLATION_MAX_MEMORY_BYTES,
            max_file_size_bytes: DEFAULT_ISOLATION_MAX_FILE_SIZE_BYTES,
            max_processes: DEFAULT_ISOLATION_MAX_PROCESSES,
            max_open_files: DEFAULT_ISOLATION_MAX_OPEN_FILES,
        }
    }

    /// Returns an `isolated` policy with conservative defaults.
    pub fn isolated() -> Self {
        Self {
            mode: IsolationMode::Isolated,
            ..Self::process()
        }
    }

    /// Sets the isolation mode.
    pub const fn with_mode(mut self, mode: IsolationMode) -> Self {
        self.mode = mode;
        self
    }

    /// Sets the CPU-time limit in seconds.
    pub const fn with_max_cpu_seconds(mut self, seconds: u64) -> Self {
        self.max_cpu_seconds = seconds;
        self
    }

    /// Sets the address-space limit in bytes.
    pub const fn with_max_memory_bytes(mut self, bytes: u64) -> Self {
        self.max_memory_bytes = bytes;
        self
    }

    /// Sets the maximum created-file size in bytes.
    pub const fn with_max_file_size_bytes(mut self, bytes: u64) -> Self {
        self.max_file_size_bytes = bytes;
        self
    }

    /// Sets the maximum process count.
    pub const fn with_max_processes(mut self, processes: u64) -> Self {
        self.max_processes = processes;
        self
    }

    /// Sets the maximum open-file count.
    pub const fn with_max_open_files(mut self, files: u64) -> Self {
        self.max_open_files = files;
        self
    }

    /// Returns whether OS isolation is requested.
    pub const fn is_isolated(&self) -> bool {
        self.mode.is_isolated()
    }

    /// Checks that the current host can enforce this policy before a command
    /// starts.
    ///
    /// `process` always succeeds. `isolated` verifies Linux process-group,
    /// rlimit, and `no_new_privs` prerequisites and otherwise returns a
    /// structured [`IsolationUnavailable`] error. No command is started when
    /// this check fails.
    pub fn preflight(&self) -> Result<(), IsolationUnavailable> {
        preflight_for(self, IsolationBackend::current())
    }
}

/// Failure indicating that requested OS isolation cannot be enforced.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("command isolation `{mode}` is unavailable: {reason}")]
pub struct IsolationUnavailable {
    /// Mode that could not be enforced.
    pub mode: IsolationMode,
    /// Content-free explanation suitable for logs and user-facing errors.
    pub reason: String,
}

/// Platform backend selected at compile time for isolation preflight.
#[allow(dead_code)] // `Unsupported` is constructed on non-Linux and in tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IsolationBackend {
    /// Linux process groups, rlimits, and `no_new_privs`.
    Linux,
    /// Not implemented on this platform; `isolated` must fail closed.
    Unsupported,
}

impl IsolationBackend {
    /// Returns the backend available to this build.
    pub(crate) const fn current() -> Self {
        #[cfg(target_os = "linux")]
        {
            Self::Linux
        }
        #[cfg(not(target_os = "linux"))]
        {
            Self::Unsupported
        }
    }
}

/// Checks one policy against an explicit backend.
///
/// Exposed within the crate so unit tests can verify that an unsupported
/// backend fails closed without starting a process.
pub(crate) fn preflight_for(
    policy: &IsolationPolicy,
    backend: IsolationBackend,
) -> Result<(), IsolationUnavailable> {
    if !policy.is_isolated() {
        return Ok(());
    }
    if policy.max_cpu_seconds == 0
        || policy.max_memory_bytes == 0
        || policy.max_file_size_bytes == 0
        || policy.max_processes == 0
        || policy.max_open_files == 0
    {
        return Err(unavailable(
            policy.mode,
            "isolated limits must all be positive",
        ));
    }
    match backend {
        IsolationBackend::Linux => linux::preflight(policy),
        IsolationBackend::Unsupported => Err(unavailable(
            policy.mode,
            "isolated command execution is only supported on Linux",
        )),
    }
}

fn unavailable(mode: IsolationMode, reason: impl Into<String>) -> IsolationUnavailable {
    IsolationUnavailable {
        mode,
        reason: reason.into(),
    }
}

/// Installs isolation setup on `command` before it is spawned.
///
/// In `process` mode this is a no-op. In `isolated` mode it registers an
/// async-signal-safe `pre_exec` hook that creates a fresh session/process
/// group, applies rlimits, and enables `no_new_privs`.
pub(crate) fn configure_command(
    command: &mut tokio::process::Command,
    policy: &IsolationPolicy,
) -> io::Result<()> {
    if !policy.is_isolated() {
        return Ok(());
    }
    linux::configure_command(command, policy)
}

/// Returns whether a spawn error is likely an isolation-setup failure rather
/// than a normal program-not-found or permission error.
pub(crate) fn is_isolation_setup_error(error: &io::Error) -> bool {
    #[cfg(target_os = "linux")]
    {
        matches!(
            error.raw_os_error(),
            Some(libc::EPERM | libc::EINVAL | libc::ENOSYS | libc::EOPNOTSUPP | libc::ESRCH)
        )
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = error;
        false
    }
}

/// Sends SIGTERM to the process group led by `pid`.
pub(crate) fn terminate_process_group(pid: u32) -> bool {
    signal_process_group(pid, GroupSignal::Terminate)
}

/// Sends SIGKILL to the process group led by `pid`.
pub(crate) fn kill_process_group(pid: u32) -> bool {
    signal_process_group(pid, GroupSignal::Kill)
}

/// Returns whether any live member remains in the process group led by `pid`.
pub(crate) fn process_group_exists(pid: u32) -> bool {
    #[cfg(target_os = "linux")]
    {
        let Ok(pgid) = libc::pid_t::try_from(pid) else {
            return false;
        };
        if pgid <= 0 {
            return false;
        }
        // SAFETY: signal 0 performs existence/permission checking without
        // delivering a signal. Negative pid targets the process group.
        let result = unsafe { libc::kill(-pgid, 0) };
        if result == 0 {
            return true;
        }
        io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = pid;
        false
    }
}

/// Best-effort cleanup used when a supervised future is dropped or cancelled.
///
/// The drop path sends SIGTERM synchronously and schedules SIGKILL after the
/// standard grace period. If no Tokio runtime is available, SIGKILL is sent
/// immediately so descendants are not left behind.
pub(crate) fn terminate_group_on_drop(pid: u32, grace: Duration) {
    if !process_group_exists(pid) {
        return;
    }
    terminate_process_group(pid);
    match tokio::runtime::Handle::try_current() {
        Ok(handle) => {
            handle.spawn(async move {
                tokio::time::sleep(grace).await;
                kill_process_group(pid);
            });
        }
        Err(_) => {
            kill_process_group(pid);
        }
    }
}

enum GroupSignal {
    Terminate,
    Kill,
}

fn signal_process_group(pid: u32, signal: GroupSignal) -> bool {
    #[cfg(target_os = "linux")]
    {
        let Ok(pgid) = libc::pid_t::try_from(pid) else {
            return false;
        };
        if pgid <= 0 {
            return false;
        }
        let signal = match signal {
            GroupSignal::Terminate => libc::SIGTERM,
            GroupSignal::Kill => libc::SIGKILL,
        };
        // SAFETY: the child creates its own session with setsid, so its pid is
        // the process-group id. Negative pid targets exactly that group.
        let result = unsafe { libc::kill(-pgid, signal) };
        if result == 0 {
            return true;
        }
        io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (pid, signal);
        false
    }
}

#[cfg(target_os = "linux")]
mod linux {
    use super::{IsolationPolicy, IsolationUnavailable, unavailable};
    use std::io;

    /// Verifies the kernel operations required by Slice 4 in the parent process.
    pub(super) fn preflight(policy: &IsolationPolicy) -> Result<(), IsolationUnavailable> {
        // SAFETY: PR_GET_NO_NEW_PRIVS reads a process property and does not
        // allocate or mutate process state.
        let no_new_privs = unsafe { libc::prctl(libc::PR_GET_NO_NEW_PRIVS, 0, 0, 0, 0) };
        if no_new_privs < 0 {
            return Err(unavailable(
                policy.mode,
                format!(
                    "kernel does not support PR_GET_NO_NEW_PRIVS: {}",
                    io::Error::last_os_error()
                ),
            ));
        }

        macro_rules! check_limit {
            ($resource:expr, $name:expr, $requested:expr) => {{
                let mut limit = libc::rlimit {
                    rlim_cur: 0,
                    rlim_max: 0,
                };
                // SAFETY: `limit` is valid writable stack memory and the
                // resource constant is a valid Linux RLIMIT_* value.
                let result = unsafe { libc::getrlimit($resource, &mut limit) };
                if result != 0 {
                    return Err(unavailable(
                        policy.mode,
                        format!(
                            "could not read {} limit: {}",
                            $name,
                            io::Error::last_os_error()
                        ),
                    ));
                }
                let requested = libc::rlim_t::try_from($requested).map_err(|_| {
                    unavailable(
                        policy.mode,
                        format!("{} limit does not fit the host rlim_t type", $name),
                    )
                })?;
                if limit.rlim_max != libc::RLIM_INFINITY && requested > limit.rlim_max {
                    return Err(unavailable(
                        policy.mode,
                        format!(
                            "{} limit {requested} exceeds the host hard limit {}",
                            $name, limit.rlim_max
                        ),
                    ));
                }
            }};
        }

        check_limit!(libc::RLIMIT_CPU, "RLIMIT_CPU", policy.max_cpu_seconds);
        check_limit!(libc::RLIMIT_AS, "RLIMIT_AS", policy.max_memory_bytes);
        check_limit!(
            libc::RLIMIT_FSIZE,
            "RLIMIT_FSIZE",
            policy.max_file_size_bytes
        );
        check_limit!(libc::RLIMIT_NOFILE, "RLIMIT_NOFILE", policy.max_open_files);
        check_limit!(libc::RLIMIT_NPROC, "RLIMIT_NPROC", policy.max_processes);
        check_limit!(libc::RLIMIT_CORE, "RLIMIT_CORE", 0_u64);
        Ok(())
    }

    /// Registers the async-signal-safe child setup hook.
    pub(super) fn configure_command(
        command: &mut tokio::process::Command,
        policy: &IsolationPolicy,
    ) -> io::Result<()> {
        let limits = ChildLimits::new(policy)?;
        // SAFETY: getpid is async-signal-safe and does not require a runtime.
        let parent_pid = unsafe { libc::getpid() };
        // SAFETY: the closure runs after fork and before exec. It captures only
        // Copy integers and calls async-signal-safe libc primitives; it never
        // allocates, locks, or observes Rust state.
        unsafe {
            command.pre_exec(move || apply_child_isolation(limits, parent_pid));
        }
        Ok(())
    }

    #[derive(Clone, Copy)]
    struct ChildLimits {
        cpu: libc::rlim_t,
        memory: libc::rlim_t,
        file_size: libc::rlim_t,
        open_files: libc::rlim_t,
        processes: libc::rlim_t,
    }

    impl ChildLimits {
        fn new(policy: &IsolationPolicy) -> io::Result<Self> {
            let convert = |value: u64| {
                libc::rlim_t::try_from(value).map_err(|_| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "isolation limit does not fit host rlim_t",
                    )
                })
            };
            Ok(Self {
                cpu: convert(policy.max_cpu_seconds)?,
                memory: convert(policy.max_memory_bytes)?,
                file_size: convert(policy.max_file_size_bytes)?,
                open_files: convert(policy.max_open_files)?,
                processes: convert(policy.max_processes)?,
            })
        }
    }

    /// Runs in the forked child immediately before `exec`.
    fn apply_child_isolation(limits: ChildLimits, parent_pid: libc::pid_t) -> io::Result<()> {
        // SAFETY: all calls below are async-signal-safe in a freshly forked
        // child before exec. `setsid` creates a new session and process group
        // whose id equals the child pid. `prctl` sets no_new_privs and a
        // parent-death signal. `setrlimit` only lowers the child's own limits.
        unsafe {
            if libc::setsid() < 0 {
                return Err(io::Error::last_os_error());
            }
            if libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) < 0 {
                return Err(io::Error::last_os_error());
            }
            if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL, 0, 0, 0) < 0 {
                return Err(io::Error::last_os_error());
            }
            if libc::getppid() != parent_pid {
                return Err(io::Error::from_raw_os_error(libc::ESRCH));
            }
        }

        macro_rules! set_limit {
            ($resource:expr, $value:expr) => {{
                let limit = libc::rlimit {
                    rlim_cur: $value,
                    rlim_max: $value,
                };
                // SAFETY: `limit` is valid stack memory and the resource
                // constant is a valid Linux RLIMIT_* value.
                if unsafe { libc::setrlimit($resource, &limit) } != 0 {
                    return Err(io::Error::last_os_error());
                }
            }};
        }

        set_limit!(libc::RLIMIT_CPU, limits.cpu);
        set_limit!(libc::RLIMIT_AS, limits.memory);
        set_limit!(libc::RLIMIT_FSIZE, limits.file_size);
        set_limit!(libc::RLIMIT_NOFILE, limits.open_files);
        set_limit!(libc::RLIMIT_NPROC, limits.processes);
        set_limit!(libc::RLIMIT_CORE, 0);
        Ok(())
    }
}

#[cfg(not(target_os = "linux"))]
mod linux {
    use super::{IsolationPolicy, IsolationUnavailable, unavailable};
    use std::io;

    pub(super) fn preflight(policy: &IsolationPolicy) -> Result<(), IsolationUnavailable> {
        Err(unavailable(
            policy.mode,
            "isolated command execution is only supported on Linux",
        ))
    }

    pub(super) fn configure_command(
        _command: &mut tokio::process::Command,
        _policy: &IsolationPolicy,
    ) -> io::Result<()> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "isolated command execution is only supported on Linux",
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unsupported_backend_fails_closed_without_degrading() {
        let policy = IsolationPolicy::isolated();
        let error = preflight_for(&policy, IsolationBackend::Unsupported)
            .expect_err("isolated mode must fail on an unsupported backend");
        assert_eq!(error.mode, IsolationMode::Isolated);
        assert!(error.reason.contains("only supported on Linux"), "{error}");
        assert!(preflight_for(&IsolationPolicy::process(), IsolationBackend::Unsupported).is_ok());
    }

    #[test]
    fn invalid_isolated_limits_fail_preflight() {
        let policy = IsolationPolicy::isolated().with_max_open_files(0);
        let error = preflight_for(&policy, IsolationBackend::Linux)
            .expect_err("zero isolation limits must fail closed");
        assert!(error.reason.contains("positive"), "{error}");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn linux_preflight_accepts_the_default_policy() {
        IsolationPolicy::isolated()
            .preflight()
            .expect("the current Linux host must satisfy Slice 4 preflight");
    }

    #[cfg(not(target_os = "linux"))]
    #[test]
    fn non_linux_preflight_rejects_isolated_mode() {
        let error = IsolationPolicy::isolated()
            .preflight()
            .expect_err("isolated mode must not be advertised on non-Linux hosts");
        assert!(error.reason.contains("only supported on Linux"), "{error}");
    }
}
