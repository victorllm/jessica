//! End-to-end tests for the offline evidence-signature CLI surface.

use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_ID: AtomicU64 = AtomicU64::new(0);

struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new(label: &str) -> Self {
        let id = NEXT_ID.fetch_add(1, Ordering::SeqCst);
        let path = std::env::temp_dir().join(format!(
            "jessica-signature-cli-{label}-{}-{id}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create temp dir");
        Self { path }
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn jessica() -> Command {
    Command::new(env!("CARGO_BIN_EXE_jessica"))
}

fn run(command: &mut Command, context: &str) -> Output {
    let output = command.output().expect(context);
    assert!(
        output.status.success(),
        "{context} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

fn mode(path: &Path) -> u32 {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        fs::metadata(path).expect("metadata").permissions().mode() & 0o777
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        0
    }
}

#[test]
fn keygen_and_public_export_are_owner_only_and_never_print_private_material() {
    let dir = TempDir::new("keygen");
    let private = dir.path.join("agent.key");
    let output = run(
        jessica().args(["trace", "keygen", "--out"]).arg(&private),
        "trace keygen",
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("key id:") && stdout.contains("sha256:"),
        "{stdout}"
    );
    assert!(private.exists());
    assert!(dir.path.join("agent.key.pub").exists());
    #[cfg(unix)]
    {
        assert_eq!(mode(&private), 0o600);
        assert_eq!(mode(&dir.path.join("agent.key.pub")), 0o644);
    }

    let private_json: serde_json::Value =
        serde_json::from_slice(&fs::read(&private).expect("read private")).expect("private json");
    let private_hex = private_json["private_key"]
        .as_str()
        .expect("private key field");
    assert!(!stdout.contains(private_hex));
    assert!(!String::from_utf8_lossy(&output.stderr).contains(private_hex));

    let output = run(
        jessica()
            .args(["trace", "key", "export-public", "--key"])
            .arg(&private),
        "trace key export-public",
    );
    let public_stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        public_stdout.contains("\"format\": \"jessica.trace.public_key.v1\""),
        "{public_stdout}"
    );
    assert!(!public_stdout.contains(private_hex));

    let exported = dir.path.join("exported.pub");
    run(
        jessica()
            .args(["trace", "key", "export-public", "--key"])
            .arg(&private)
            .arg("--out")
            .arg(&exported),
        "trace key export-public --out",
    );
    assert_eq!(mode(&exported), 0o644);
    let exported_json: serde_json::Value =
        serde_json::from_slice(&fs::read(&exported).expect("read public")).expect("public json");
    assert_eq!(
        exported_json["public_key"], private_json["public_key"],
        "the exported public key must match the private key file"
    );
    assert!(
        !String::from_utf8_lossy(&fs::read(&exported).expect("read public")).contains(private_hex)
    );
}

#[test]
fn keygen_refuses_overwrite_without_force() {
    let dir = TempDir::new("keygen-force");
    let private = dir.path.join("agent.key");
    run(
        jessica().args(["trace", "keygen", "--out"]).arg(&private),
        "first keygen",
    );
    let output = jessica()
        .args(["trace", "keygen", "--out"])
        .arg(&private)
        .output()
        .expect("second keygen");
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("already exists"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    run(
        jessica()
            .args(["trace", "keygen", "--out"])
            .arg(&private)
            .arg("--force"),
        "forced keygen",
    );
}
