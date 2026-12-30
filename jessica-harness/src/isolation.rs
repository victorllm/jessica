//! OS-level command isolation policy and Linux enforcement primitives.
//!
//! The compatibility [`IsolationMode::Process`] mode preserves the original
//! supervisor behavior and is not a security boundary. [`IsolationMode::Isolated`]
//! is explicit opt-in and fail-closed: unsupported platforms or missing kernel
//! capabilities return [`IsolationUnavailable`] instead of running the command
//! without isolation.
//!
//! On Linux, isolation consists of a new session/process group, `RLIMIT_*`
//! limits, `PR_SET_NO_NEW_PRIVS`, a parent-death signal, a Landlock filesystem
//! boundary, and default network denial. The compatibility filesystem grants
//! system directories read-only, the working directory plus configured roots
//! and a dedicated per-command temporary directory writable, and excludes
//! `$HOME` and credential directories. Unsupported kernel capabilities fail
//! closed.

use std::io;
use std::path::{Path, PathBuf};
#[cfg(target_os = "linux")]
use std::sync::atomic::AtomicU64;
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

/// Read-only system directories exposed to isolated commands.
const SYSTEM_READ_ONLY_ROOTS: &[&str] = &[
    "/usr", "/bin", "/sbin", "/lib", "/lib64", "/lib32", "/etc", "/opt", "/dev", "/sys",
];

/// Top-level roots that must never be configured as writable roots.
const DENIED_WRITABLE_ROOTS: &[&str] = &["/home", "/root", "/run", "/var", "/boot"];

/// Credential-bearing paths under `$HOME` that must never be exposed to a
/// writable root.
const PROTECTED_HOME_SUBPATHS: &[&str] = &[
    ".ssh",
    ".aws",
    ".config",
    ".gnupg",
    ".kube",
    ".docker",
    ".azure",
    ".netrc",
    ".git-credentials",
    ".npmrc",
    ".pypirc",
    ".password-store",
    ".cargo/credentials",
    ".cargo/credentials.toml",
    ".local/share/keyrings",
];

/// Counter used to create unique per-command temporary directories.
#[cfg(target_os = "linux")]
static NEXT_TEMP_DIRECTORY: AtomicU64 = AtomicU64::new(0);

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
    /// Whether `isolated` commands may use IP networking. Defaults to false.
    pub network: bool,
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
    /// Additional writable roots for `isolated` commands.
    ///
    /// Relative paths are resolved against the command working directory by
    /// the supervisor. The host application normally resolves them against the
    /// workspace root before constructing the policy.
    pub writable_roots: Vec<PathBuf>,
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
            network: false,
            max_cpu_seconds: DEFAULT_ISOLATION_MAX_CPU_SECONDS,
            max_memory_bytes: DEFAULT_ISOLATION_MAX_MEMORY_BYTES,
            max_file_size_bytes: DEFAULT_ISOLATION_MAX_FILE_SIZE_BYTES,
            max_processes: DEFAULT_ISOLATION_MAX_PROCESSES,
            max_open_files: DEFAULT_ISOLATION_MAX_OPEN_FILES,
            writable_roots: Vec::new(),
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

    /// Sets whether isolated commands may use IP networking.
    pub const fn with_network(mut self, network: bool) -> Self {
        self.network = network;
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

    /// Adds directories that isolated commands may write to.
    pub fn with_writable_roots<I, P>(mut self, roots: I) -> Self
    where
        I: IntoIterator<Item = P>,
        P: Into<PathBuf>,
    {
        self.writable_roots
            .extend(roots.into_iter().map(Into::into));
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
    /// rlimit, `no_new_privs`, Landlock ABI, and network-filter prerequisites
    /// and otherwise returns a structured [`IsolationUnavailable`] error. No
    /// command is started when this check fails.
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
    /// Linux process groups, rlimits, `no_new_privs`, Landlock, and network
    /// sealing.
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
    preflight_writable_roots(policy)?;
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

/// Returns the host home directory when it is set and non-empty.
fn home_directory() -> Option<PathBuf> {
    std::env::var_os("HOME")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

/// Returns credential-bearing paths derived from `$HOME` and XDG variables.
fn protected_paths(home: Option<&Path>) -> Vec<PathBuf> {
    let mut paths = Vec::new();
    if let Some(home) = home {
        for relative in PROTECTED_HOME_SUBPATHS {
            paths.push(home.join(relative));
        }
    }
    for key in ["XDG_CONFIG_HOME", "XDG_RUNTIME_DIR", "XDG_DATA_HOME"] {
        if let Some(value) = std::env::var_os(key).filter(|value| !value.is_empty()) {
            let mut path = PathBuf::from(value);
            if key == "XDG_DATA_HOME" {
                path.push("keyrings");
            }
            paths.push(path);
        }
    }
    paths
}

/// Rejects writable roots that would expose `$HOME`, credentials, or a system
/// directory.
fn ensure_writable_root_is_safe(
    root: &Path,
    home: Option<&Path>,
    protected: &[PathBuf],
) -> Result<(), String> {
    if root == Path::new("/") {
        return Err("writable root must not be filesystem root `/`".to_owned());
    }
    if DENIED_WRITABLE_ROOTS
        .iter()
        .any(|denied| root == Path::new(denied))
    {
        return Err("writable root must not be a system or shared top-level directory".to_owned());
    }
    if let Some(home) = home
        && (root == home || home.starts_with(root))
    {
        return Err("writable root would grant access to $HOME".to_owned());
    }
    for path in protected {
        if path.starts_with(root) || root.starts_with(path) {
            return Err("writable root overlaps a protected credential path".to_owned());
        }
    }
    for system in SYSTEM_READ_ONLY_ROOTS {
        let system = Path::new(system);
        if system.starts_with(root) {
            return Err("writable root would make a system directory writable".to_owned());
        }
    }
    Ok(())
}

/// Validates configured writable roots that are already absolute. Relative
/// roots are resolved and checked again when a command is prepared.
fn preflight_writable_roots(policy: &IsolationPolicy) -> Result<(), IsolationUnavailable> {
    let home = home_directory();
    let protected = protected_paths(home.as_deref());
    for root in &policy.writable_roots {
        if root.is_absolute() {
            ensure_writable_root_is_safe(root, home.as_deref(), &protected)
                .map_err(|reason| unavailable(policy.mode, reason))?;
        }
    }
    Ok(())
}

/// Prepared per-command isolation resources.
///
/// The parent opens path descriptors and builds a Landlock ruleset before the
/// fork. The child only performs async-signal-safe syscalls before `exec`. The
/// dedicated temporary directory is removed when this value is dropped or
/// explicitly cleaned up.
pub(crate) struct PreparedIsolation {
    #[cfg(target_os = "linux")]
    inner: linux::PreparedIsolation,
    #[cfg(not(target_os = "linux"))]
    _private: (),
}

impl PreparedIsolation {
    /// Returns the dedicated temporary directory for this command.
    pub(crate) fn temp_dir(&self) -> Option<&Path> {
        #[cfg(target_os = "linux")]
        {
            self.inner.temp_dir()
        }
        #[cfg(not(target_os = "linux"))]
        {
            None
        }
    }

    /// Closes the parent's ruleset descriptor after the child has been forked.
    pub(crate) fn close_ruleset(&mut self) {
        #[cfg(target_os = "linux")]
        {
            self.inner.close_ruleset();
        }
    }

    /// Removes the dedicated temporary directory asynchronously.
    pub(crate) async fn cleanup(&mut self) {
        #[cfg(target_os = "linux")]
        {
            self.inner.cleanup().await;
        }
    }
}

/// Prepares filesystem, network, and resource isolation before spawning.
///
/// This performs blocking filesystem work and must be called from a blocking
/// task when invoked from an async context.
pub(crate) fn prepare_command(
    policy: &IsolationPolicy,
    working_dir: Option<&Path>,
) -> io::Result<PreparedIsolation> {
    #[cfg(target_os = "linux")]
    {
        Ok(PreparedIsolation {
            inner: linux::prepare_command(policy, working_dir)?,
        })
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (policy, working_dir);
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "isolated command execution is only supported on Linux",
        ))
    }
}

/// Installs isolation setup on `command` before it is spawned.
///
/// In `process` mode this is a no-op. In `isolated` mode it registers an
/// async-signal-safe `pre_exec` hook that creates a fresh session/process
/// group, applies rlimits, restricts filesystem and network access, and enables
/// `no_new_privs`.
pub(crate) fn configure_command(
    command: &mut tokio::process::Command,
    policy: &IsolationPolicy,
    prepared: Option<&PreparedIsolation>,
) -> io::Result<()> {
    if !policy.is_isolated() {
        return Ok(());
    }
    let prepared =
        prepared.ok_or_else(|| io::Error::other("isolation ruleset was not prepared"))?;
    #[cfg(target_os = "linux")]
    {
        linux::configure_command(command, &prepared.inner)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (command, prepared);
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "isolated command execution is only supported on Linux",
        ))
    }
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
    use super::{
        IsolationPolicy, IsolationUnavailable, NEXT_TEMP_DIRECTORY, SYSTEM_READ_ONLY_ROOTS,
        ensure_writable_root_is_safe, home_directory, protected_paths, unavailable,
    };
    use std::ffi::CString;
    use std::io;
    use std::mem::size_of;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::PermissionsExt;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::Ordering;
    use tokio::process::Command;

    const LANDLOCK_CREATE_RULESET_VERSION: u32 = 1;
    const LANDLOCK_RULE_PATH_BENEATH: u32 = 1;
    const LANDLOCK_ACCESS_FS_EXECUTE: u64 = 1 << 0;
    const LANDLOCK_ACCESS_FS_WRITE_FILE: u64 = 1 << 1;
    const LANDLOCK_ACCESS_FS_READ_FILE: u64 = 1 << 2;
    const LANDLOCK_ACCESS_FS_READ_DIR: u64 = 1 << 3;
    const LANDLOCK_ACCESS_FS_REMOVE_DIR: u64 = 1 << 4;
    const LANDLOCK_ACCESS_FS_REMOVE_FILE: u64 = 1 << 5;
    const LANDLOCK_ACCESS_FS_MAKE_CHAR: u64 = 1 << 6;
    const LANDLOCK_ACCESS_FS_MAKE_DIR: u64 = 1 << 7;
    const LANDLOCK_ACCESS_FS_MAKE_REG: u64 = 1 << 8;
    const LANDLOCK_ACCESS_FS_MAKE_SOCK: u64 = 1 << 9;
    const LANDLOCK_ACCESS_FS_MAKE_FIFO: u64 = 1 << 10;
    const LANDLOCK_ACCESS_FS_MAKE_BLOCK: u64 = 1 << 11;
    const LANDLOCK_ACCESS_FS_MAKE_SYM: u64 = 1 << 12;
    const LANDLOCK_ACCESS_FS_REFER: u64 = 1 << 13;
    const LANDLOCK_ACCESS_FS_TRUNCATE: u64 = 1 << 14;
    const LANDLOCK_ACCESS_NET_BIND_TCP: u64 = 1 << 0;
    const LANDLOCK_ACCESS_NET_CONNECT_TCP: u64 = 1 << 1;
    const FS_ACCESS_ALL: u64 = LANDLOCK_ACCESS_FS_EXECUTE
        | LANDLOCK_ACCESS_FS_WRITE_FILE
        | LANDLOCK_ACCESS_FS_READ_FILE
        | LANDLOCK_ACCESS_FS_READ_DIR
        | LANDLOCK_ACCESS_FS_REMOVE_DIR
        | LANDLOCK_ACCESS_FS_REMOVE_FILE
        | LANDLOCK_ACCESS_FS_MAKE_CHAR
        | LANDLOCK_ACCESS_FS_MAKE_DIR
        | LANDLOCK_ACCESS_FS_MAKE_REG
        | LANDLOCK_ACCESS_FS_MAKE_SOCK
        | LANDLOCK_ACCESS_FS_MAKE_FIFO
        | LANDLOCK_ACCESS_FS_MAKE_BLOCK
        | LANDLOCK_ACCESS_FS_MAKE_SYM
        | LANDLOCK_ACCESS_FS_REFER
        | LANDLOCK_ACCESS_FS_TRUNCATE;
    const NET_ACCESS_ALL: u64 = LANDLOCK_ACCESS_NET_BIND_TCP | LANDLOCK_ACCESS_NET_CONNECT_TCP;
    const READ_ONLY_DIR_ACCESS: u64 =
        LANDLOCK_ACCESS_FS_EXECUTE | LANDLOCK_ACCESS_FS_READ_FILE | LANDLOCK_ACCESS_FS_READ_DIR;
    const WRITABLE_DIR_ACCESS: u64 =
        FS_ACCESS_ALL & !(LANDLOCK_ACCESS_FS_MAKE_CHAR | LANDLOCK_ACCESS_FS_MAKE_BLOCK);
    const DEVICE_FILE_ACCESS: u64 =
        LANDLOCK_ACCESS_FS_READ_FILE | LANDLOCK_ACCESS_FS_WRITE_FILE | LANDLOCK_ACCESS_FS_TRUNCATE;
    const PROC_SELF_ACCESS: u64 = LANDLOCK_ACCESS_FS_READ_FILE | LANDLOCK_ACCESS_FS_READ_DIR;
    const DEVICE_WRITABLE_FILES: &[&str] = &[
        "/dev/null",
        "/dev/zero",
        "/dev/urandom",
        "/dev/random",
        "/dev/tty",
        "/dev/full",
    ];
    const PROC_SELF_PATH: &[u8] = b"/proc/self\0";
    const MIN_FS_ABI: u32 = 3;
    const MIN_NETWORK_ABI: u32 = 4;
    const PR_GET_SECCOMP: libc::c_int = 21;
    const PR_SET_SECCOMP: libc::c_int = 22;
    const BPF_LD_W_ABS: u16 = 0x20;
    const BPF_JMP_JEQ_K: u16 = 0x15;
    const BPF_JMP_JGE_K: u16 = 0x35;
    const BPF_RET_K: u16 = 0x06;
    const X32_SYSCALL_BIT: u32 = 0x4000_0000;

    #[cfg(target_arch = "x86_64")]
    const AUDIT_ARCH: Option<u32> = Some(0xc000_003e);
    #[cfg(target_arch = "aarch64")]
    const AUDIT_ARCH: Option<u32> = Some(0xc000_00b7);
    #[cfg(target_arch = "x86")]
    const AUDIT_ARCH: Option<u32> = Some(0x4000_0003);
    #[cfg(target_arch = "arm")]
    const AUDIT_ARCH: Option<u32> = Some(0x4000_0028);
    #[cfg(target_arch = "riscv64")]
    const AUDIT_ARCH: Option<u32> = Some(0xc000_00f3);
    #[cfg(target_arch = "powerpc64")]
    const AUDIT_ARCH: Option<u32> = Some(0xc000_0015);
    #[cfg(target_arch = "s390x")]
    const AUDIT_ARCH: Option<u32> = Some(0x8000_0016);
    #[cfg(not(any(
        target_arch = "x86_64",
        target_arch = "aarch64",
        target_arch = "x86",
        target_arch = "arm",
        target_arch = "riscv64",
        target_arch = "powerpc64",
        target_arch = "s390x"
    )))]
    const AUDIT_ARCH: Option<u32> = None;

    #[cfg(target_endian = "little")]
    const DOMAIN_WORD_OFFSET: u32 = 16;
    #[cfg(target_endian = "big")]
    const DOMAIN_WORD_OFFSET: u32 = 20;

    #[repr(C)]
    struct LandlockRulesetAttr {
        handled_access_fs: u64,
        handled_access_net: u64,
    }

    #[repr(C, packed)]
    struct LandlockPathBeneathAttr {
        allowed_access: u64,
        parent_fd: libc::c_int,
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

    pub(super) struct PreparedIsolation {
        ruleset: Option<OwnedFd>,
        temp_dir: Option<PathBuf>,
        limits: ChildLimits,
        block_network: bool,
    }

    impl PreparedIsolation {
        pub(super) fn temp_dir(&self) -> Option<&Path> {
            self.temp_dir.as_deref()
        }

        pub(super) fn close_ruleset(&mut self) {
            self.ruleset = None;
        }

        pub(super) async fn cleanup(&mut self) {
            self.ruleset = None;
            if let Some(path) = self.temp_dir.take() {
                let _ = tokio::fs::remove_dir_all(path).await;
            }
        }
    }

    impl Drop for PreparedIsolation {
        fn drop(&mut self) {
            self.ruleset = None;
            if let Some(path) = self.temp_dir.take() {
                match tokio::runtime::Handle::try_current() {
                    Ok(handle) => {
                        handle.spawn(async move {
                            let _ = tokio::fs::remove_dir_all(path).await;
                        });
                    }
                    Err(_) => {
                        let _ = std::fs::remove_dir_all(path);
                    }
                }
            }
        }
    }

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

        let abi = landlock_abi().map_err(|error| {
            unavailable(policy.mode, format!("Landlock is unavailable: {error}"))
        })?;
        if abi < MIN_FS_ABI {
            return Err(unavailable(
                policy.mode,
                format!(
                    "Landlock ABI {MIN_FS_ABI} or newer is required for filesystem isolation; host reports ABI {abi}"
                ),
            ));
        }
        if !policy.network {
            if abi < MIN_NETWORK_ABI {
                return Err(unavailable(
                    policy.mode,
                    format!(
                        "Landlock ABI {MIN_NETWORK_ABI} or newer is required for default network denial; host reports ABI {abi}"
                    ),
                ));
            }
            if AUDIT_ARCH.is_none() {
                return Err(unavailable(
                    policy.mode,
                    "the narrow network seccomp filter is not implemented for this architecture",
                ));
            }
            // SAFETY: PR_GET_SECCOMP reports whether seccomp is available and
            // does not mutate process state.
            let seccomp = unsafe { libc::prctl(PR_GET_SECCOMP, 0, 0, 0, 0) };
            if seccomp < 0 {
                return Err(unavailable(
                    policy.mode,
                    format!("seccomp is unavailable: {}", io::Error::last_os_error()),
                ));
            }
        }
        Ok(())
    }

    pub(super) fn prepare_command(
        policy: &IsolationPolicy,
        working_dir: Option<&Path>,
    ) -> io::Result<PreparedIsolation> {
        let abi = landlock_abi()?;
        if abi < MIN_FS_ABI {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                format!("Landlock ABI {MIN_FS_ABI} or newer is required"),
            ));
        }
        if !policy.network && abi < MIN_NETWORK_ABI {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                format!(
                    "Landlock ABI {MIN_NETWORK_ABI} or newer is required for default network denial"
                ),
            ));
        }
        let limits = ChildLimits::new(policy)?;

        let working_dir = match working_dir {
            Some(path) => std::fs::canonicalize(path)?,
            None => std::env::current_dir()?,
        };
        if !working_dir.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "working directory is not a directory",
            ));
        }
        let home = home_directory().map(|path| std::fs::canonicalize(&path).unwrap_or(path));
        let protected = protected_paths(home.as_deref());
        ensure_writable_root_is_safe(&working_dir, home.as_deref(), &protected)
            .map_err(|reason| io::Error::new(io::ErrorKind::PermissionDenied, reason))?;

        let mut extra_roots = Vec::new();
        for root in &policy.writable_roots {
            let candidate = if root.is_absolute() {
                root.clone()
            } else {
                working_dir.join(root)
            };
            let canonical = std::fs::canonicalize(&candidate).map_err(|error| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!(
                        "configured writable root `{}` is unavailable: {error}",
                        candidate.display()
                    ),
                )
            })?;
            if !canonical.is_dir() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "configured writable root is not a directory",
                ));
            }
            ensure_writable_root_is_safe(&canonical, home.as_deref(), &protected)
                .map_err(|reason| io::Error::new(io::ErrorKind::PermissionDenied, reason))?;
            extra_roots.push(canonical);
        }

        let handled_net = if !policy.network && abi >= MIN_NETWORK_ABI {
            NET_ACCESS_ALL
        } else {
            0
        };
        let attr = LandlockRulesetAttr {
            handled_access_fs: FS_ACCESS_ALL,
            handled_access_net: handled_net,
        };
        let attr_size = if abi >= MIN_NETWORK_ABI {
            size_of::<LandlockRulesetAttr>()
        } else {
            size_of::<u64>()
        };
        // SAFETY: `attr` is valid for `attr_size` bytes and the syscall only
        // reads it to create a new ruleset descriptor.
        let raw_fd = unsafe {
            libc::syscall(
                libc::SYS_landlock_create_ruleset,
                &attr as *const LandlockRulesetAttr as *const libc::c_void,
                attr_size,
                0_u32,
            )
        };
        if raw_fd < 0 {
            return Err(io::Error::last_os_error());
        }
        let fd = match i32::try_from(raw_fd) {
            Ok(fd) => fd,
            Err(_) => {
                // SAFETY: raw_fd is an open descriptor returned above.
                let _ = unsafe { libc::close(raw_fd as libc::c_int) };
                return Err(io::Error::other("Landlock ruleset fd does not fit c_int"));
            }
        };
        // SAFETY: `fd` is a fresh descriptor returned by the kernel.
        let ruleset = unsafe { OwnedFd::from_raw_fd(fd) };
        ensure_cloexec(&ruleset)?;
        let ruleset_fd = ruleset.as_raw_fd();

        for path in SYSTEM_READ_ONLY_ROOTS {
            add_optional_path_rule(ruleset_fd, Path::new(path), READ_ONLY_DIR_ACCESS)?;
        }
        for path in DEVICE_WRITABLE_FILES {
            add_optional_path_rule(ruleset_fd, Path::new(path), DEVICE_FILE_ACCESS)?;
        }
        add_path_rule(ruleset_fd, &working_dir, WRITABLE_DIR_ACCESS)?;
        for root in &extra_roots {
            add_path_rule(ruleset_fd, root, WRITABLE_DIR_ACCESS)?;
        }

        let temp_dir = create_dedicated_temp_dir()?;
        let temp_dir = std::fs::canonicalize(&temp_dir).unwrap_or(temp_dir);
        let prepared = PreparedIsolation {
            ruleset: Some(ruleset),
            temp_dir: Some(temp_dir),
            limits,
            block_network: !policy.network,
        };
        let temp_path = prepared
            .temp_dir()
            .ok_or_else(|| io::Error::other("dedicated temporary directory was not retained"))?
            .to_path_buf();
        ensure_writable_root_is_safe(&temp_path, home.as_deref(), &protected)
            .map_err(|reason| io::Error::new(io::ErrorKind::PermissionDenied, reason))?;
        add_path_rule(ruleset_fd, &temp_path, WRITABLE_DIR_ACCESS)?;
        Ok(prepared)
    }

    pub(super) fn configure_command(
        command: &mut Command,
        prepared: &PreparedIsolation,
    ) -> io::Result<()> {
        let ruleset_fd = prepared
            .ruleset
            .as_ref()
            .map(AsRawFd::as_raw_fd)
            .ok_or_else(|| io::Error::other("Landlock ruleset is not open"))?;
        let limits = prepared.limits;
        let block_network = prepared.block_network;
        // SAFETY: getpid is async-signal-safe and does not require a runtime.
        let parent_pid = unsafe { libc::getpid() };
        // SAFETY: the closure runs after fork and before exec. It captures only
        // Copy values and calls async-signal-safe libc/syscall primitives; it
        // never allocates, locks, or observes Rust state.
        unsafe {
            command.pre_exec(move || {
                apply_child_isolation(limits, ruleset_fd, block_network, parent_pid)
            });
        }
        Ok(())
    }

    fn landlock_abi() -> io::Result<u32> {
        // SAFETY: null/0 with LANDLOCK_CREATE_RULESET_VERSION queries the ABI
        // without creating a ruleset or accessing user memory.
        let result = unsafe {
            libc::syscall(
                libc::SYS_landlock_create_ruleset,
                std::ptr::null::<libc::c_void>(),
                0_usize,
                LANDLOCK_CREATE_RULESET_VERSION,
            )
        };
        if result < 0 {
            return Err(io::Error::last_os_error());
        }
        u32::try_from(result).map_err(|_| io::Error::other("Landlock ABI does not fit u32"))
    }

    fn ensure_cloexec(fd: &OwnedFd) -> io::Result<()> {
        // SAFETY: fcntl operates on the valid descriptor owned by `fd`.
        let flags = unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_GETFD) };
        if flags < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: F_SETFD updates flags on the same valid descriptor.
        let result =
            unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFD, flags | libc::FD_CLOEXEC) };
        if result < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }

    fn add_path_rule(ruleset_fd: RawFd, path: &Path, access: u64) -> io::Result<()> {
        let c_path = CString::new(path.as_os_str().as_bytes()).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "isolation path contains a NUL byte",
            )
        })?;
        // SAFETY: c_path is NUL-terminated and O_PATH opens the object without
        // requiring read access to its contents.
        let parent = unsafe { libc::open(c_path.as_ptr(), libc::O_PATH | libc::O_CLOEXEC) };
        if parent < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `parent` is a fresh descriptor returned by open.
        let parent = unsafe { OwnedFd::from_raw_fd(parent) };
        let attr = LandlockPathBeneathAttr {
            allowed_access: access,
            parent_fd: parent.as_raw_fd(),
        };
        // SAFETY: `attr` is a valid packed UAPI structure and `ruleset_fd` is an
        // open Landlock ruleset descriptor.
        let result = unsafe {
            libc::syscall(
                libc::SYS_landlock_add_rule,
                ruleset_fd,
                LANDLOCK_RULE_PATH_BENEATH as libc::c_int,
                &attr as *const LandlockPathBeneathAttr as *const libc::c_void,
                0_u32,
            )
        };
        if result == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }

    fn add_optional_path_rule(ruleset_fd: RawFd, path: &Path, access: u64) -> io::Result<()> {
        match add_path_rule(ruleset_fd, path, access) {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error),
        }
    }

    fn create_dedicated_temp_dir() -> io::Result<PathBuf> {
        let base = std::env::temp_dir();
        for _ in 0..128 {
            let counter = NEXT_TEMP_DIRECTORY.fetch_add(1, Ordering::Relaxed);
            let candidate = base.join(format!("jessica-isolated-{}-{counter}", std::process::id()));
            match std::fs::create_dir(&candidate) {
                Ok(()) => {
                    if let Err(error) =
                        std::fs::set_permissions(&candidate, std::fs::Permissions::from_mode(0o700))
                    {
                        let _ = std::fs::remove_dir(&candidate);
                        return Err(error);
                    }
                    return Ok(candidate);
                }
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error),
            }
        }
        Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "could not allocate a unique dedicated temporary directory",
        ))
    }

    fn apply_child_isolation(
        limits: ChildLimits,
        ruleset_fd: RawFd,
        block_network: bool,
        parent_pid: libc::pid_t,
    ) -> io::Result<()> {
        // SAFETY: all calls below are async-signal-safe in a freshly forked
        // child before exec. `setsid` creates a new session/process group,
        // `prctl` sets no_new_privs and a parent-death signal, and `setrlimit`
        // only lowers the child's own limits.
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

        // Add the /proc/self rule before lowering RLIMIT_NOFILE: the child
        // still inherits the parent's close-on-exec descriptors until exec, so
        // opening /proc/self after a small NOFILE limit can fail with EMFILE.
        add_proc_self_rule(ruleset_fd)?;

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

        restrict_self(ruleset_fd)?;
        if block_network {
            install_network_filter()?;
        }
        Ok(())
    }

    fn add_proc_self_rule(ruleset_fd: RawFd) -> io::Result<()> {
        // SAFETY: PROC_SELF_PATH is NUL-terminated; O_PATH opens /proc/self
        // without reading it.
        let proc_fd = unsafe {
            libc::open(
                PROC_SELF_PATH.as_ptr().cast::<libc::c_char>(),
                libc::O_PATH | libc::O_CLOEXEC,
            )
        };
        if proc_fd < 0 {
            let error = io::Error::last_os_error();
            if error.raw_os_error() == Some(libc::ENOENT) {
                return Ok(());
            }
            return Err(error);
        }
        let attr = LandlockPathBeneathAttr {
            allowed_access: PROC_SELF_ACCESS,
            parent_fd: proc_fd,
        };
        // SAFETY: `attr` is a valid packed UAPI structure and `ruleset_fd` is
        // the inherited ruleset descriptor.
        let result = unsafe {
            libc::syscall(
                libc::SYS_landlock_add_rule,
                ruleset_fd,
                LANDLOCK_RULE_PATH_BENEATH as libc::c_int,
                &attr as *const LandlockPathBeneathAttr as *const libc::c_void,
                0_u32,
            )
        };
        let error = if result == 0 {
            None
        } else {
            Some(io::Error::last_os_error())
        };
        // SAFETY: proc_fd was opened above and is no longer needed.
        unsafe { libc::close(proc_fd) };
        match error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    fn restrict_self(ruleset_fd: RawFd) -> io::Result<()> {
        // SAFETY: ruleset_fd is an open Landlock ruleset and no_new_privs is
        // already set in this child process.
        let result = unsafe { libc::syscall(libc::SYS_landlock_restrict_self, ruleset_fd, 0_u32) };
        if result == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }

    fn build_network_filter(audit_arch: u32) -> [libc::sock_filter; 12] {
        let deny = libc::SECCOMP_RET_ERRNO | libc::EACCES as u32;
        let allow = libc::SECCOMP_RET_ALLOW;
        let kill = libc::SECCOMP_RET_KILL_PROCESS;
        [
            statement(BPF_LD_W_ABS, 4),
            jump(BPF_JMP_JEQ_K, audit_arch, 1, 0),
            statement(BPF_RET_K, kill),
            statement(BPF_LD_W_ABS, 0),
            jump(BPF_JMP_JGE_K, X32_SYSCALL_BIT, 5, 0),
            jump(BPF_JMP_JEQ_K, libc::SYS_socket as u32, 0, 5),
            statement(BPF_LD_W_ABS, DOMAIN_WORD_OFFSET),
            jump(BPF_JMP_JEQ_K, libc::AF_INET as u32, 2, 0),
            jump(BPF_JMP_JEQ_K, libc::AF_INET6 as u32, 1, 0),
            statement(BPF_RET_K, allow),
            statement(BPF_RET_K, deny),
            statement(BPF_RET_K, allow),
        ]
    }

    fn statement(code: u16, k: u32) -> libc::sock_filter {
        libc::sock_filter {
            code,
            jt: 0,
            jf: 0,
            k,
        }
    }

    fn jump(code: u16, k: u32, jt: u8, jf: u8) -> libc::sock_filter {
        libc::sock_filter { code, jt, jf, k }
    }

    fn install_network_filter() -> io::Result<()> {
        let Some(audit_arch) = AUDIT_ARCH else {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "network seccomp filter is not supported on this architecture",
            ));
        };
        let filter = build_network_filter(audit_arch);
        let len = u16::try_from(filter.len()).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "seccomp filter is too long")
        })?;
        let mut program = libc::sock_fprog {
            len,
            filter: filter.as_ptr().cast_mut(),
        };
        // SAFETY: `program` points to a stack filter valid for the duration of
        // the prctl call, no_new_privs is set, and PR_SET_SECCOMP copies the
        // filter into the kernel.
        let result = unsafe {
            libc::prctl(
                PR_SET_SECCOMP,
                libc::SECCOMP_MODE_FILTER as libc::c_ulong,
                (&mut program as *mut libc::sock_fprog).cast::<libc::c_void>(),
                0_usize,
                0_usize,
            )
        };
        if result == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }
}

#[cfg(not(target_os = "linux"))]
mod linux {
    use super::{IsolationPolicy, IsolationUnavailable, unavailable};

    pub(super) fn preflight(policy: &IsolationPolicy) -> Result<(), IsolationUnavailable> {
        Err(unavailable(
            policy.mode,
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
            .expect("the current Linux host must satisfy isolation preflight");
        IsolationPolicy::isolated()
            .with_network(true)
            .preflight()
            .expect("explicit network access must keep filesystem preflight valid");
    }

    #[test]
    fn writable_root_validation_rejects_home_credentials_and_system_roots() {
        let home = Path::new("/home/alice");
        let protected = [home.join(".ssh"), home.join(".aws"), home.join(".config")];

        assert!(
            ensure_writable_root_is_safe(Path::new("/home/alice/project"), Some(home), &protected)
                .is_ok(),
            "a project under $HOME must remain usable"
        );
        assert!(
            ensure_writable_root_is_safe(Path::new("/var/tmp/jessica"), Some(home), &protected)
                .is_ok()
        );

        for denied in [
            "/",
            "/home",
            "/home/alice",
            "/home/alice/.ssh",
            "/home/alice/.ssh/subdir",
            "/home/alice/.aws",
            "/home/alice/.config",
            "/usr",
            "/etc",
        ] {
            assert!(
                ensure_writable_root_is_safe(Path::new(denied), Some(home), &protected).is_err(),
                "`{denied}` must not be accepted as a writable root"
            );
        }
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
