//! Contract tests for the library-ized CLI dependency boundaries.

use std::path::PathBuf;

fn manifest(crate_name: &str) -> String {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("jessica-cli lives inside the workspace")
        .to_path_buf();
    std::fs::read_to_string(root.join(crate_name).join("Cargo.toml"))
        .unwrap_or_else(|error| panic!("failed to read {crate_name}/Cargo.toml: {error}"))
}

#[test]
fn extracted_domain_crates_do_not_depend_back_on_the_cli() {
    for crate_name in [
        "jessica-config",
        "jessica-mcp",
        "jessica-evidence",
        "jessica-app",
        "jessica-acp",
    ] {
        let manifest = manifest(crate_name);
        assert!(
            !manifest.contains("jessica-cli"),
            "{crate_name} must not depend on jessica-cli"
        );
    }
}

#[test]
fn config_mcp_and_evidence_keep_their_intended_layering() {
    let config = manifest("jessica-config");
    for forbidden in [
        "jessica-engine",
        "jessica-harness",
        "jessica-providers",
        "jessica-tools",
    ] {
        assert!(
            !config.contains(forbidden),
            "jessica-config must stay independent of {forbidden}"
        );
    }

    let mcp = manifest("jessica-mcp");
    for forbidden in ["jessica-app", "jessica-tools", "jessica-cli"] {
        assert!(
            !mcp.contains(forbidden),
            "jessica-mcp must not depend on {forbidden}"
        );
    }

    let evidence = manifest("jessica-evidence");
    for forbidden in [
        "jessica-config",
        "jessica-app",
        "jessica-acp",
        "jessica-cli",
    ] {
        assert!(
            !evidence.contains(forbidden),
            "jessica-evidence must not depend on {forbidden}"
        );
    }

    let acp = manifest("jessica-acp");
    let dependencies = acp
        .split("[dev-dependencies]")
        .next()
        .expect("manifest has dependencies");
    for forbidden in ["jessica-config", "jessica-cli"] {
        assert!(
            !dependencies.contains(forbidden),
            "jessica-acp must not depend on {forbidden}"
        );
    }
}

#[test]
fn cli_has_no_direct_cli_framework_or_implementation_only_dependencies() {
    let cli = manifest("jessica-cli");
    for forbidden in [
        "agent-client-protocol",
        "toml =",
        "ed25519-dalek",
        "getrandom",
        "jessica-providers",
        "jessica-tools",
        "jessica-sandbox",
    ] {
        assert!(
            !cli.contains(forbidden),
            "jessica-cli should obtain {forbidden} through a domain crate"
        );
    }
}
