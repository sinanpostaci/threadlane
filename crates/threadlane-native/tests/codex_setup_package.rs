#![cfg(unix)]

use std::fs;
use std::os::unix::fs::{symlink, PermissionsExt};
use std::path::Path;
use std::process::Command;

use tempfile::TempDir;
use threadlane_native::codex_setup::{CodexSetupReport, CodexSetupState};
use toml_edit::DocumentMut;

fn write_executable(path: &Path) {
    fs::write(path, b"#!/bin/sh\nexit 1\n").unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
}

#[test]
fn packaged_setup_upgrades_to_its_own_mcp_with_a_stale_path() {
    let temp = TempDir::new().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let package_bin = root.join("package-bin");
    let path_bin = root.join("older-path-bin");
    let project = root.join("project");
    for directory in [&package_bin, &path_bin, &project] {
        fs::create_dir(directory).unwrap();
    }
    let sibling_mcp = package_bin.join("threadlane-native-mcp");
    let older_mcp = path_bin.join("threadlane-native-mcp");
    write_executable(&sibling_mcp);
    write_executable(&older_mcp);

    let packaged_setup = package_bin.join("threadlane-codex-setup");
    fs::copy(
        env!("CARGO_BIN_EXE_threadlane-codex-setup"),
        &packaged_setup,
    )
    .unwrap();
    let profile_setup = root.join("setup-link");
    symlink(&packaged_setup, &profile_setup).unwrap();

    let run_setup = |extra_args: &[&str]| -> CodexSetupReport {
        let mut command = Command::new(&profile_setup);
        command
            .env_clear()
            .env("PATH", &path_bin)
            .arg("--project-dir")
            .arg(&project);
        for store in [
            "state",
            "pairing",
            "registry",
            "plans",
            "authority",
            "sessions",
            "management",
        ] {
            command.arg(format!("--{store}-dir")).arg(root.join(store));
        }
        let output = command.args(extra_args).output().unwrap();
        assert!(output.status.success(), "{:?}", output.status);
        serde_json::from_slice(&output.stdout).unwrap()
    };

    let config = project.join(".codex/config.toml");
    let read_registration = || -> (String, Vec<String>) {
        let document = fs::read_to_string(&config)
            .unwrap()
            .parse::<DocumentMut>()
            .unwrap();
        let table = &document["mcp_servers"]["threadlane"];
        let executable = table["command"].as_str().unwrap().to_owned();
        let args = table["args"]
            .as_array()
            .unwrap()
            .iter()
            .map(|arg| arg.as_str().unwrap().to_owned())
            .collect();
        (executable, args)
    };

    // Explicit selection remains authoritative, including over the valid bundled server.
    let original = run_setup(&["--mcp-executable", older_mcp.to_str().unwrap()]);
    assert_eq!(original.state, CodexSetupState::Registered);
    let (old_command, original_args) = read_registration();
    assert_eq!(old_command, older_mcp.to_str().unwrap());

    let check = run_setup(&["--check"]);
    assert_eq!(check.state, CodexSetupState::NotRegistered);
    assert!(!check.config_modified);
    assert_eq!(read_registration(), (old_command, original_args.clone()));

    let upgraded = run_setup(&[]);
    assert_eq!(upgraded.state, CodexSetupState::Registered);
    assert!(upgraded.config_modified && upgraded.restart_required && upgraded.pairing_required);
    assert_eq!(
        read_registration(),
        (sibling_mcp.to_str().unwrap().to_owned(), original_args)
    );

    let repeat = run_setup(&[]);
    assert_eq!(repeat.state, CodexSetupState::Unchanged);
    assert!(!repeat.config_modified);
}
