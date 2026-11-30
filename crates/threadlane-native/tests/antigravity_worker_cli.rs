#![cfg(target_os = "linux")]

use std::process::{Command, Stdio};

#[test]
fn unverified_antigravity_stdio_launch_is_refused_before_opening_workflow_stores() {
    let workspace = tempfile::tempdir().unwrap();
    let project = workspace.path();
    let state = project.join("state");
    let registry = project.join("registry");
    let plans = project.join("plans");
    let authority = project.join("authority");
    let sessions = project.join("sessions");
    let executable = std::env::current_exe().unwrap();
    let result = Command::new(env!("CARGO_BIN_EXE_threadlane-antigravity-worker"))
        .arg("--state-dir")
        .arg(&state)
        .arg("--project")
        .arg(project)
        .arg("--app-executable")
        .arg(&executable)
        .arg("--registry-dir")
        .arg(&registry)
        .arg("--plans-dir")
        .arg(&plans)
        .arg("--authority-dir")
        .arg(&authority)
        .arg("--sessions-dir")
        .arg(&sessions)
        .arg("mcp")
        .arg("--host-executable")
        .arg(executable)
        .stdin(Stdio::null())
        .output()
        .unwrap();

    assert_eq!(result.status.code(), Some(1));
    assert!(result.stdout.is_empty());
    assert!(!result.stderr.is_empty());
    for path in [state, registry, plans, authority, sessions] {
        assert!(!path.exists(), "unverified app created {}", path.display());
    }
}
