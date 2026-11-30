use std::future::{poll_fn, Future};
use std::task::Poll;

use threadlane_core::client_conversations::{
    antigravity_execution_owner, AntigravityHookEvent, AntigravityObservation,
};

use super::*;
use crate::external_clients::{AntigravityHostEffectScope, AntigravityObservationRequest};
use crate::protocol::AntigravityHostCommand;
use crate::SupervisorClient;

#[tokio::test]
async fn delayed_approved_host_refuses_queued_effect_after_caller_drops_and_scope_is_revoked() {
    let temp = tempfile::tempdir().unwrap();
    let control_dir = temp.path().join("control");
    let host_dir = temp.path().join("host");
    let control = Supervisor::start(SupervisorConfig::new(&control_dir))
        .await
        .unwrap();
    let mut backend = std::process::Command::new("sleep")
        .arg("30")
        .spawn()
        .unwrap();
    let key = AntigravityHostEffectScope::fixture_key(
        temp.path(),
        backend.id(),
        "272dcfaa-f187-45b2-96b3-acde79efc9a3",
    );
    let binding = {
        let mut access = control.shared.acquire_for_request().await.unwrap();
        let core = access.core_mut();
        core.record_verified_antigravity_observation(
            &AntigravityObservation {
                instance: key.instance.clone(),
                conversation_id: key.conversation_id.clone(),
                project: key.project.clone(),
                observed_at_ms: 100,
                process_ticks: 1,
                event: AntigravityHookEvent::SessionStart,
            },
            &key.project_fingerprint,
        )
        .unwrap();
        core.enroll_antigravity_conversation(&key).unwrap()
    };
    let thread_uuid = antigravity_execution_owner(&binding).unwrap();
    let bootstrap = Supervisor::start(SupervisorConfig::new(&host_dir))
        .await
        .unwrap();
    let session = {
        let mut access = bootstrap.shared.acquire_for_request().await.unwrap();
        access
            .core_mut()
            .create_binding(&thread_uuid, "fixture host")
            .unwrap()
    };
    bootstrap.shutdown().await;
    let owner = AntigravityHostEffectScope::fixture(&control_dir, backend.id(), &key, &binding);
    let host = Supervisor::start_with_antigravity_host_control(
        SupervisorConfig::new(&host_dir),
        HostControlConfig {
            approval_id: format!("apr_{}", "1".repeat(32)),
            subject_digest: "2".repeat(64),
            control_binding_id: binding.clone(),
            thread_uuid,
            session_binding_id: session.binding_id.clone(),
            instance_id: format!("hst_{}", "3".repeat(32)),
        },
        owner.clone(),
    )
    .await
    .unwrap();
    let client = SupervisorClient::from_state_dir(&host_dir)
        .unwrap()
        .scoped(&session.binding_id)
        .unwrap();
    assert!(client
        .pull_events_bounded(None, Some(1), 8192)
        .await
        .is_err());
    client
        .clone()
        .with_antigravity_scope(owner.clone())
        .pull_events_bounded(None, Some(1), 8192)
        .await
        .expect("valid exact origin can reach the approved host mutation turn");

    let mut different_store = serde_json::to_value(&owner).unwrap();
    different_store["generation"]["directory"] = serde_json::json!(host_dir);
    let wrong_claim = serde_json::from_value(different_store).unwrap();
    assert!(client
        .clone()
        .with_antigravity_scope(wrong_claim)
        .pull_events_bounded(None, Some(1), 8192)
        .await
        .is_err());

    let mut host_turn = host.shared.acquire_for_request().await.unwrap();
    host_turn
        .core_mut()
        .execute(
            &session.binding_id,
            Command::StartDemo {
                command_key: "queued-event".to_owned(),
                instruction: "event available before delayed pull".to_owned(),
                step_delay_ms: Some(60_000),
                now_ms: current_time_ms(),
            },
        )
        .unwrap();
    let before = host_turn
        .core_mut()
        .get_binding(&session.binding_id)
        .unwrap();
    let body = serde_json::to_vec(&AntigravityHostCommand {
        scope: owner,
        request: ScopedRequest::PullEventsBounded {
            after_seq: None,
            limit: Some(1),
            max_batch_bytes: 8192,
        },
    })
    .unwrap();
    let headers = HeaderMap::from_iter([(
        axum::http::header::AUTHORIZATION,
        format!("Bearer {}", host.descriptor().token.as_str())
            .parse()
            .unwrap(),
    )]);
    let mut queued_host = Box::pin(handle_antigravity_host_command(
        State(host.shared.clone()),
        headers,
        AxumPath(session.binding_id.clone()),
        Ok(Bytes::from(body)),
    ));
    // Drive the authenticated handler to the occupied host Core. The request
    // remains owned by the host even after its response recipient disconnects.
    assert!(poll_fn(|cx| Poll::Ready(queued_host.as_mut().poll(cx).is_pending())).await);
    let (reply, caller) = tokio::sync::oneshot::channel();
    drop(caller);
    SupervisorClient::from_state_dir(&control_dir)
        .unwrap()
        .antigravity_observation(&AntigravityObservationRequest::InvalidateVerified { key })
        .await
        .unwrap();
    drop(host_turn);

    let late = queued_host
        .await
        .expect_err("late host command must refuse");
    assert_eq!(late.0, StatusCode::FORBIDDEN);
    assert_eq!(late.1 .0.details.unwrap()["field"], "external_identity");
    assert!(reply.send(late.0).is_err());
    assert_eq!(
        host.shared
            .acquire_for_request()
            .await
            .unwrap()
            .core_mut()
            .get_binding(&session.binding_id)
            .unwrap(),
        before
    );
    host.shutdown().await;
    control.shutdown().await;
    backend.kill().unwrap();
    backend.wait().unwrap();
}
