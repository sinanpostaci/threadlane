use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::Deserialize;
use sha2::{Digest, Sha256};
use threadlane_core::client_conversations::{AntigravityHookEvent, AntigravityObservation};

use super::linux::Process;
use super::{
    canonical_absolute, canonical_project, linux, AntigravityEvent, AntigravityObservationRequest,
};
use crate::client::SupervisorClient;
use crate::error::Error;
const ANTIGRAVITY_INPUT_LIMIT: usize = 256 * 1024;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct HookInput {
    conversation_id: String,
    workspace_paths: Vec<PathBuf>,
    fully_idle: Option<bool>,
}

pub(super) async fn record_hook(
    state_dir: &Path,
    executable: &Path,
    project: &Path,
    event: AntigravityEvent,
) -> Result<(), Error> {
    let process = linux::process(std::process::id())?;
    let instance = antigravity_instance(process, &canonical_absolute(executable)?)?;
    let observed_at_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|duration| u64::try_from(duration.as_millis()).ok())
        .ok_or_else(linux::unverified)?;
    // Tokio's stdin reader can keep its runtime alive after a read is cancelled.
    // A detached bounded reader permits a passive hook to return when stdin stalls.
    let (send, receive) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        let mut body = Vec::new();
        let result = std::io::stdin()
            .take(ANTIGRAVITY_INPUT_LIMIT as u64 + 1)
            .read_to_end(&mut body)
            .map(|_| body);
        let _ = send.send(result);
    });
    let body = tokio::time::timeout(Duration::from_secs(1), receive)
        .await
        .map_err(|_| linux::unverified())?
        .map_err(|_| linux::unverified())?
        .map_err(|_| linux::unverified())?;
    let observation = hook_observation(
        &body,
        project,
        event,
        instance,
        process.start_ticks,
        observed_at_ms,
    )?;
    let client = SupervisorClient::from_state_dir(state_dir)?;
    let record = AntigravityObservationRequest::Record { observation };
    tokio::time::timeout(
        Duration::from_secs(1),
        client.antigravity_observation(&record),
    )
    .await
    .map_err(|_| linux::unverified())??;
    Ok(())
}

fn hook_observation(
    body: &[u8],
    project: &Path,
    event: AntigravityEvent,
    instance: String,
    process_ticks: u64,
    observed_at_ms: u64,
) -> Result<AntigravityObservation, Error> {
    if body.len() > ANTIGRAVITY_INPUT_LIMIT {
        return Err(linux::unverified());
    }
    let HookInput {
        conversation_id,
        workspace_paths,
        fully_idle,
    } = serde_json::from_slice(body).map_err(|_| linux::unverified())?;
    let [reported_project] = workspace_paths.as_slice() else {
        return Err(Error::Transport(
            "Antigravity hook workspace selection was ambiguous".into(),
        ));
    };
    let project = canonical_project(project)?;
    if canonical_project(reported_project)? != project {
        return Err(Error::Transport(
            "Antigravity hook project did not match".into(),
        ));
    }
    let event = match event {
        AntigravityEvent::SessionStart => AntigravityHookEvent::SessionStart,
        AntigravityEvent::PreInvocation => AntigravityHookEvent::PreInvocation,
        AntigravityEvent::Stop => match fully_idle {
            Some(true) => AntigravityHookEvent::StopIdle,
            Some(false) => AntigravityHookEvent::StopBackground,
            None => return Err(linux::unverified()),
        },
    };
    Ok(AntigravityObservation {
        instance,
        conversation_id,
        project,
        process_ticks,
        observed_at_ms,
        event,
    })
}

fn antigravity_instance(hook: Process, app_executable: &Path) -> Result<String, Error> {
    let mut parent = hook.parent;
    let mut app = None;
    for _ in 0..12 {
        if parent <= 1 {
            break;
        }
        let process = linux::process(parent)?;
        if linux::executable(parent)? == app_executable {
            app = Some(process);
        }
        parent = process.parent;
    }
    let app = app.ok_or_else(linux::unverified)?;
    if linux::process(app.pid)? != app || linux::executable(app.pid)? != app_executable {
        return Err(linux::unverified());
    }
    let mut hash = Sha256::new();
    hash.update(b"threadlane:antigravity-app:v1\0");
    hash.update(linux::boot_id()?);
    hash.update(app.pid.to_be_bytes());
    hash.update(app.start_ticks.to_be_bytes());
    hash.update(app_executable.as_os_str().as_encoded_bytes());
    Ok(format!("{:x}", hash.finalize()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::fs;

    #[test]
    fn hook_process_cannot_attest_its_own_executable_as_app_ancestry() {
        let process = linux::process(std::process::id()).unwrap();
        let current_executable = linux::executable(process.pid).unwrap();
        assert!(antigravity_instance(process, &current_executable).is_err());
    }

    #[test]
    fn app_hook_reports_stop_background_and_refuses_unproven_stop() {
        let dir = tempfile::tempdir().unwrap();
        let project = fs::canonicalize(dir.path()).unwrap();
        let capture = |event, idle: Option<bool>| {
            let mut payload = json!({
                "conversationId": "272dcfaa-f187-45b2-96b3-acde79efc9a3",
                "workspacePaths": [&project],
            });
            if let Some(idle) = idle {
                payload["fullyIdle"] = idle.into();
            }
            hook_observation(
                &serde_json::to_vec(&payload).unwrap(),
                &project,
                event,
                "a".repeat(64),
                100,
                500,
            )
        };
        assert_eq!(
            capture(AntigravityEvent::SessionStart, None).unwrap().event,
            AntigravityHookEvent::SessionStart
        );
        assert_eq!(
            capture(AntigravityEvent::PreInvocation, None)
                .unwrap()
                .event,
            AntigravityHookEvent::PreInvocation
        );
        assert_eq!(
            capture(AntigravityEvent::Stop, Some(false)).unwrap().event,
            AntigravityHookEvent::StopBackground
        );
        assert!(capture(AntigravityEvent::Stop, None).is_err());
        assert!(<AntigravityEvent as clap::ValueEnum>::from_str("closed", false).is_err());
    }

    #[test]
    fn app_hook_discards_prose_and_fails_closed_on_an_ambiguous_project() {
        let dir = tempfile::tempdir().unwrap();
        let canonical = fs::canonicalize(dir.path()).unwrap();
        let other = dir.path().join("other");
        fs::create_dir(&other).unwrap();
        let body = |workspaces, idle| {
            serde_json::to_vec(&json!({
                "conversationId": "272dcfaa-f187-45b2-96b3-acde79efc9a3",
                "workspacePaths": workspaces,
                "fullyIdle": idle,
                "lastUserInput": "Private text",
                "transcriptPath": "/private/chat.jsonl"
            }))
            .unwrap()
        };
        let capture = |payload: &[u8]| {
            hook_observation(
                payload,
                &canonical,
                AntigravityEvent::Stop,
                "a".repeat(64),
                100,
                500,
            )
        };
        let record = capture(&body(vec![&canonical], true)).unwrap();
        assert_eq!(record.event, AntigravityHookEvent::StopIdle);
        let encoded = serde_json::to_string(&record).unwrap();
        assert!(!encoded.contains("Private text") && !encoded.contains("/private/chat.jsonl"));
        assert!(capture(&body(vec![&canonical, &other], false)).is_err());
        assert!(capture(&body(vec![&other], false)).is_err());
        assert!(capture(&body(Vec::<&PathBuf>::new(), false)).is_err());
    }
}
