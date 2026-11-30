use threadlane_core::client_conversations::{
    antigravity_execution_owner, external_execution_owner, is_external_execution_owner,
    AntigravityConversationKey, AntigravityHookEvent, AntigravityObservation,
    OpenCodeConversationKey,
};
use threadlane_core::{
    BacklogItemKind, BacklogStatus, Command, Core, NewBacklogItem, WakeupStatus,
    WorkerBacklogAuthority, WorkerBacklogCompletion, WorkerBacklogDispatchReceipt,
    WorkerBacklogOutcome, WorkerBacklogOutcomeReport,
};

const CODEX: &str = "11111111-2222-4333-8444-555555555555";
const AGY: &str = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee";

fn key(instance: char, session_id: &str) -> OpenCodeConversationKey {
    OpenCodeConversationKey {
        instance: instance.to_string().repeat(64),
        session_id: session_id.into(),
        project: "/project".into(),
    }
}

fn put_item(core: &mut Core, binding: &str, title: &str) -> String {
    core.create_backlog_item(
        binding,
        "shared-command-key",
        NewBacklogItem {
            title: title.into(),
            acceptance_condition: "Visible only in this chat".into(),
            delivery_description: "Result for this chat".into(),
            kind: BacklogItemKind::Coworker,
        },
        1000,
    )
    .unwrap()
    .item_id
}

#[test]
fn external_bindings_are_durable_and_dont_change_codex_history() {
    let temp = tempfile::tempdir().unwrap();
    let database = temp.path().join("control.sqlite");
    let mut core = Core::open(&database).unwrap();
    let codex = core.create_binding(CODEX, "Same title").unwrap();
    let codex_item = put_item(&mut core, &codex.binding_id, "Codex backlog");
    let doing = core
        .start_backlog_item(&codex.binding_id, "start", &codex_item, 1, 2000)
        .unwrap();
    let done = core
        .complete_backlog_item(
            &codex.binding_id,
            "complete",
            &codex_item,
            doing.revision,
            "Completed",
            "Evidence",
            3000,
        )
        .unwrap();
    let history = core
        .list_backlog_history(&codex.binding_id, &codex_item, None, 10)
        .unwrap();

    let a = key('a', "ses_same");
    let b = key('a', "ses_sibling");
    let other_server = key('b', "ses_same");
    let a_binding = core.enroll_opencode_conversation(&a).unwrap();
    let b_binding = core.enroll_opencode_conversation(&b).unwrap();
    let other_server_binding = core.enroll_opencode_conversation(&other_server).unwrap();
    assert_ne!(a_binding, b_binding);
    assert_ne!(a_binding, other_server_binding);
    assert_eq!(core.enroll_opencode_conversation(&a).unwrap(), a_binding);
    let a_item = put_item(&mut core, &a_binding, "OpenCode A");
    let b_item = put_item(&mut core, &b_binding, "OpenCode B");
    assert!(core.get_backlog_item(&a_binding, &b_item).is_err());
    assert!(core
        .get_backlog_item(&other_server_binding, &a_item)
        .is_err());

    let moved = OpenCodeConversationKey {
        project: "/other".into(),
        ..a.clone()
    };
    assert!(core.resolve_opencode_conversation(&moved).is_err());
    assert!(core.enroll_opencode_conversation(&moved).is_err());
    assert_eq!(core.list_bindings().unwrap(), vec![codex.clone()]);
    assert_eq!(
        core.get_or_create_binding(CODEX, "Changed label")
            .unwrap()
            .binding,
        codex
    );
    drop(core);

    let core = Core::open(&database).unwrap();
    assert_eq!(
        core.resolve_opencode_conversation(&a).unwrap(),
        Some(a_binding.clone())
    );
    assert_eq!(
        core.get_backlog_item(&a_binding, &a_item).unwrap().title,
        "OpenCode A"
    );
    assert_eq!(
        core.resolve_opencode_conversation(&key('a', "ses_fork"))
            .unwrap(),
        None
    );
    assert_eq!(
        core.get_backlog_item(&codex.binding_id, &codex_item)
            .unwrap(),
        done
    );
    assert_eq!(
        core.list_backlog_history(&codex.binding_id, &codex_item, None, 10)
            .unwrap(),
        history
    );
}

#[test]
fn app_observations_ignore_late_and_duplicate_events_and_cannot_create_bindings() {
    let mut core = Core::open(":memory:").unwrap();
    let mut observation = AntigravityObservation {
        instance: "a".repeat(64),
        conversation_id: AGY.into(),
        project: "/project".into(),
        process_ticks: 14,
        observed_at_ms: 100,
        event: AntigravityHookEvent::StopIdle,
    };
    assert!(core.record_antigravity_observation(&observation).unwrap());
    assert!(!core.record_antigravity_observation(&observation).unwrap());
    let saved = observation.clone();
    observation.event = AntigravityHookEvent::SessionStart;
    observation.observed_at_ms = 200;
    observation.process_ticks -= 1;
    assert!(!core.record_antigravity_observation(&observation).unwrap());
    observation.project = "/moved".into();
    observation.process_ticks += 2;
    assert!(!core.record_antigravity_observation(&observation).unwrap());
    assert!(core.antigravity_observations("/moved").unwrap().is_empty());
    assert_eq!(
        core.antigravity_observations("/project").unwrap(),
        vec![saved]
    );

    observation.project = "/project".into();
    assert!(core.record_antigravity_observation(&observation).unwrap());
    observation.instance = "b".repeat(64);
    assert!(core.record_antigravity_observation(&observation).unwrap());
    assert_eq!(core.antigravity_observations("/project").unwrap().len(), 2);
    assert!(core.list_bindings().unwrap().is_empty());
}

#[test]
fn app_enrollment_requires_verified_exact_observation_and_hides_external_owner() {
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("control.sqlite");
    let mut core = Core::open(&database).unwrap();
    let key = AntigravityConversationKey {
        instance: "a".repeat(64),
        conversation_id: AGY.into(),
        project: "/project".into(),
        project_fingerprint: "0".repeat(64),
    };
    let observation = AntigravityObservation {
        instance: key.instance.clone(),
        conversation_id: key.conversation_id.clone(),
        project: key.project.clone(),
        process_ticks: 7,
        observed_at_ms: 100,
        event: AntigravityHookEvent::SessionStart,
    };
    assert!(core.record_antigravity_observation(&observation).unwrap());
    assert!(core.enroll_antigravity_conversation(&key).is_err());
    assert!(core.resolve_antigravity_conversation(&key).is_err());
    core.record_verified_antigravity_observation(&observation, &key.project_fingerprint)
        .unwrap();
    assert_eq!(core.resolve_antigravity_conversation(&key).unwrap(), None);
    let binding = core.enroll_antigravity_conversation(&key).unwrap();
    assert_eq!(core.enroll_antigravity_conversation(&key).unwrap(), binding);
    let owner = core.worker_receipt_owner(&binding).unwrap();
    assert_eq!(owner, antigravity_execution_owner(&binding).unwrap());
    assert!(is_external_execution_owner(&owner));
    assert!(core.list_bindings().unwrap().is_empty());

    let sibling = AntigravityConversationKey {
        conversation_id: CODEX.into(),
        ..key.clone()
    };
    core.record_verified_antigravity_observation(
        &AntigravityObservation {
            conversation_id: sibling.conversation_id.clone(),
            ..observation.clone()
        },
        &sibling.project_fingerprint,
    )
    .unwrap();
    let sibling_binding = core.enroll_antigravity_conversation(&sibling).unwrap();
    assert_ne!(binding, sibling_binding);
    let item = put_item(&mut core, &binding, "App original");
    assert!(core.get_backlog_item(&sibling_binding, &item).is_err());

    for foreign in [
        AntigravityConversationKey {
            project: "/other".into(),
            ..key.clone()
        },
        AntigravityConversationKey {
            project_fingerprint: "1".repeat(64),
            ..key.clone()
        },
        AntigravityConversationKey {
            instance: "b".repeat(64),
            ..key.clone()
        },
        AntigravityConversationKey {
            conversation_id: AGY.to_uppercase(),
            ..key.clone()
        },
    ] {
        assert!(core.resolve_antigravity_conversation(&foreign).is_err());
        assert!(core.enroll_antigravity_conversation(&foreign).is_err());
    }
    drop(core);

    let mut core = Core::open(&database).unwrap();
    assert_eq!(
        core.resolve_antigravity_conversation(&key).unwrap(),
        Some(binding.clone())
    );
    core.invalidate_antigravity_conversation(&key).unwrap();
    core.record_verified_antigravity_observation(&observation, &key.project_fingerprint)
        .unwrap();
    assert!(core.resolve_antigravity_conversation(&key).is_err());
    assert!(core.enroll_antigravity_conversation(&key).is_err());
    assert!(core.worker_receipt_owner(&binding).is_err());
    assert_eq!(
        core.get_backlog_item(&binding, &item).unwrap().title,
        "App original"
    );
}

fn app_hook(
    key: &AntigravityConversationKey,
    event: AntigravityHookEvent,
) -> AntigravityObservation {
    AntigravityObservation {
        instance: key.instance.clone(),
        conversation_id: key.conversation_id.clone(),
        project: key.project.clone(),
        process_ticks: 7,
        observed_at_ms: 100,
        event,
    }
}

#[test]
fn resumed_app_can_read_exact_original_worker_without_inheriting_enrollment() {
    use AntigravityHookEvent::{PreInvocation, SessionStart, StopIdle};
    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("control.sqlite");
    let mut core = Core::open(&database).unwrap();
    let original = AntigravityConversationKey {
        instance: "a".repeat(64),
        conversation_id: AGY.into(),
        project: "/project".into(),
        project_fingerprint: "0".repeat(64),
    };
    core.record_verified_antigravity_observation(
        &app_hook(&original, SessionStart),
        &original.project_fingerprint,
    )
    .unwrap();
    let binding = core.enroll_antigravity_conversation(&original).unwrap();
    let approval_id = "apr_original";
    let item = core
        .create_backlog_item(
            &binding,
            "new-item",
            NewBacklogItem {
                title: "Worker receipt fixture".into(),
                acceptance_condition: "Fixture delivery verified".into(),
                delivery_description: "One fixture artifact".into(),
                kind: BacklogItemKind::Worker,
            },
            1000,
        )
        .unwrap();
    let execution = core
        .reserve_worker_backlog_execution_operator_attested(
            &binding,
            "reserve",
            &item.item_id,
            item.revision,
            WorkerBacklogAuthority {
                approval_id: approval_id.into(),
                subject_digest: "1".repeat(64),
                task_id: "root".into(),
                task_digest: "2".repeat(64),
            },
            2000,
        )
        .unwrap();
    core.attach_worker_backlog_dispatch_receipt_operator_attested(
        &binding,
        "attach",
        &item.item_id,
        &execution.execution_ref,
        execution.reservation_revision,
        WorkerBacklogDispatchReceipt {
            session_binding_id: "bnd_session".into(),
            run_id: "r_original".into(),
            worker_id: "w_original".into(),
            profile_id: "fixture".into(),
            execution_binding_digest: Some("3".repeat(64)),
        },
        3000,
    )
    .unwrap();

    let resumed = AntigravityConversationKey {
        instance: "b".repeat(64),
        ..original.clone()
    };
    let resume_hook = app_hook(&resumed, PreInvocation);
    core.record_antigravity_observation(&resume_hook).unwrap();
    core.record_verified_antigravity_observation(
        &app_hook(&resumed, StopIdle),
        &resumed.project_fingerprint,
    )
    .unwrap();
    assert!(core
        .read_antigravity_worker_history(&resumed, &original, approval_id)
        .is_err());
    core.record_verified_antigravity_observation(&resume_hook, &resumed.project_fingerprint)
        .unwrap();
    let pending = core
        .read_antigravity_worker_history(&resumed, &original, approval_id)
        .unwrap()
        .unwrap();
    assert_eq!(pending.item.status, BacklogStatus::Doing);
    assert_eq!(pending.execution.execution_ref, execution.execution_ref);
    assert!(pending.execution.outcome.is_none());
    assert!(pending.execution.completion.is_none());

    let result_digest = "4".repeat(64);
    core.record_worker_backlog_outcome_operator_attested(
        &binding,
        "result",
        &item.item_id,
        &execution.execution_ref,
        pending.item.revision,
        WorkerBacklogOutcomeReport {
            outcome: WorkerBacklogOutcome::Success,
            note: "Fixture success".into(),
            result_digest: Some(result_digest.clone()),
        },
        4000,
    )
    .unwrap();
    let done = core
        .complete_worker_backlog_item_operator_attested(
            &binding,
            "complete",
            &item.item_id,
            core.get_backlog_item(&binding, &item.item_id)
                .unwrap()
                .revision,
            WorkerBacklogCompletion {
                execution_ref: execution.execution_ref.clone(),
                result_digest,
                acceptance_note: "Checked fixture".into(),
                acceptance_evidence: "Exact fixture evidence".into(),
                delivery_digest: "5".repeat(64),
            },
            5000,
        )
        .unwrap();
    let history = core
        .list_backlog_history(&binding, &item.item_id, None, 10)
        .unwrap();
    drop(core);
    let mut core = Core::open(&database).unwrap();

    for _ in 0..2 {
        let receipt = core
            .read_antigravity_worker_history(&resumed, &original, approval_id)
            .unwrap()
            .unwrap();
        assert_eq!(receipt.item, done.item);
        assert_eq!(receipt.execution, done.execution);
    }
    assert_eq!(
        core.list_backlog_history(&binding, &item.item_id, None, 10)
            .unwrap(),
        history
    );
    assert!(core.enroll_antigravity_conversation(&resumed).is_err());
    assert!(core.resolve_antigravity_conversation(&resumed).is_err());
    assert!(core
        .read_antigravity_worker_history(&original, &original, approval_id)
        .is_err());
    let unobserved_original = AntigravityConversationKey {
        instance: "c".repeat(64),
        ..original.clone()
    };
    assert!(core
        .read_antigravity_worker_history(&resumed, &unobserved_original, approval_id)
        .is_err());
    assert!(core
        .read_antigravity_worker_history(&resumed, &original, "apr_unknown")
        .unwrap()
        .is_none());

    for sibling in [
        AntigravityConversationKey {
            conversation_id: CODEX.into(),
            ..resumed.clone()
        },
        AntigravityConversationKey {
            instance: "c".repeat(64),
            project: "/other-project".into(),
            ..resumed.clone()
        },
        AntigravityConversationKey {
            instance: "d".repeat(64),
            project_fingerprint: "1".repeat(64),
            ..resumed.clone()
        },
    ] {
        core.record_verified_antigravity_observation(
            &app_hook(&sibling, PreInvocation),
            &sibling.project_fingerprint,
        )
        .unwrap();
        assert!(core
            .read_antigravity_worker_history(&sibling, &original, approval_id)
            .is_err());
    }
    core.invalidate_antigravity_conversation(&resumed).unwrap();
    core.record_verified_antigravity_observation(&resume_hook, &resumed.project_fingerprint)
        .unwrap();
    assert!(core
        .read_antigravity_worker_history(&resumed, &original, approval_id)
        .is_err());
    core.invalidate_antigravity_conversation(&original).unwrap();
    let later = AntigravityConversationKey {
        instance: "e".repeat(64),
        ..resumed
    };
    core.record_verified_antigravity_observation(
        &app_hook(&later, PreInvocation),
        &later.project_fingerprint,
    )
    .unwrap();
    assert!(core
        .read_antigravity_worker_history(&later, &original, approval_id)
        .is_err());
}

#[test]
fn only_session_start_establishes_app_provenance_even_for_legacy_rows_and_restarted_backends() {
    use AntigravityHookEvent::{PreInvocation, SessionStart, StopIdle};

    let directory = tempfile::tempdir().unwrap();
    let database = directory.path().join("control.sqlite");
    let original = AntigravityConversationKey {
        instance: "a".repeat(64),
        conversation_id: AGY.into(),
        project: "/project".into(),
        project_fingerprint: "0".repeat(64),
    };
    let restarted = AntigravityConversationKey {
        instance: "b".repeat(64),
        ..original.clone()
    };
    let observe = |core: &mut Core, key: &AntigravityConversationKey, event, process_ticks| {
        core.record_verified_antigravity_observation(
            &AntigravityObservation {
                instance: key.instance.clone(),
                conversation_id: key.conversation_id.clone(),
                project: key.project.clone(),
                process_ticks,
                observed_at_ms: process_ticks * 100,
                event,
            },
            &key.project_fingerprint,
        )
        .unwrap();
    };

    let mut core = Core::open(&database).unwrap();
    observe(&mut core, &original, SessionStart, 10);
    let legacy_binding = core.enroll_antigravity_conversation(&original).unwrap();
    observe(&mut core, &original, StopIdle, 20);
    drop(core);
    // An earlier candidate retained the binding and latest lifecycle snapshot, but
    // its schema had no durable original-chat provenance.
    let conn = rusqlite::Connection::open(&database).unwrap();
    conn.execute_batch(
        "ALTER TABLE antigravity_app_conversation_v1 DROP COLUMN session_started;
         ALTER TABLE antigravity_app_conversation_v1 DROP COLUMN resume_observed;",
    )
    .unwrap();
    drop(conn);

    let mut core = Core::open(&database).unwrap();
    assert_eq!(
        core.get_binding(&legacy_binding).unwrap().label,
        "Antigravity Desktop"
    );
    for key in [&original, &restarted] {
        observe(&mut core, key, PreInvocation, 30);
        observe(&mut core, key, StopIdle, 40);
        assert!(core.resolve_antigravity_conversation(key).is_err());
        assert!(core.enroll_antigravity_conversation(key).is_err());
    }
    assert_eq!(core.antigravity_observations("/project").unwrap().len(), 2);

    // A genuine start can arrive after the later snapshot. It establishes identity
    // without overwriting the most recent lifecycle event.
    observe(&mut core, &restarted, SessionStart, 25);
    assert_eq!(
        core.resolve_antigravity_conversation(&restarted).unwrap(),
        None
    );
    let current_binding = core.enroll_antigravity_conversation(&restarted).unwrap();
    assert_ne!(current_binding, legacy_binding);
    observe(&mut core, &restarted, PreInvocation, 50);
    assert_eq!(
        core.resolve_antigravity_conversation(&restarted).unwrap(),
        Some(current_binding)
    );
    let moved = AntigravityConversationKey {
        project: "/moved".into(),
        project_fingerprint: "1".repeat(64),
        ..restarted.clone()
    };
    observe(&mut core, &moved, StopIdle, 60);
    observe(&mut core, &restarted, SessionStart, 70);
    assert!(core.resolve_antigravity_conversation(&restarted).is_err());
    assert!(core.enroll_antigravity_conversation(&moved).is_err());
}

#[test]
fn distinct_same_tick_app_hooks_remain_ambiguous_in_either_arrival_order() {
    use AntigravityHookEvent::{AmbiguousSameTick, PreInvocation, SessionStart, StopBackground};

    let mut core = Core::open(":memory:").unwrap();
    let observation = |instance: char, event, observed_at_ms| AntigravityObservation {
        instance: instance.to_string().repeat(64),
        conversation_id: AGY.into(),
        project: "/project".into(),
        process_ticks: 14,
        observed_at_ms,
        event,
    };

    for (instance, events) in [
        ('a', [(SessionStart, 100), (StopBackground, 105)]),
        ('b', [(StopBackground, 105), (SessionStart, 100)]),
    ] {
        assert!(core
            .record_antigravity_observation(&observation(instance, events[0].0, events[0].1))
            .unwrap());
        assert!(!core
            .record_antigravity_observation(&observation(instance, events[0].0, 110))
            .unwrap());
        assert!(core
            .record_antigravity_observation(&observation(instance, events[1].0, events[1].1))
            .unwrap());
        assert!(!core
            .record_antigravity_observation(&observation(instance, events[1].0, 110))
            .unwrap());
        assert!(!core
            .record_antigravity_observation(&observation(instance, PreInvocation, 110))
            .unwrap());
    }
    let first = observation('a', AmbiguousSameTick, 100);
    let second = observation('b', AmbiguousSameTick, 100);
    assert_eq!(
        core.antigravity_observations("/project").unwrap(),
        vec![second, first]
    );
    assert!(core
        .record_antigravity_observation(&observation('c', AmbiguousSameTick, 101))
        .is_err());

    let next_tick = AntigravityObservation {
        process_ticks: 15,
        ..observation('a', PreInvocation, 99)
    };
    assert!(core.record_antigravity_observation(&next_tick).unwrap());
    assert!(core
        .antigravity_observations("/project")
        .unwrap()
        .contains(&next_tick));
    assert!(core.list_bindings().unwrap().is_empty());
}

#[test]
fn important_external_activity_cannot_queue_a_codex_wakeup() {
    let mut core = Core::open(":memory:").unwrap();
    let binding = core
        .enroll_opencode_conversation(&key('a', "ses_A"))
        .unwrap();
    core.execute(
        &binding,
        Command::StartDemo {
            command_key: "demo".into(),
            instruction: "Fixture for important event".into(),
            step_delay_ms: Some(500),
            now_ms: 1000,
        },
    )
    .unwrap();
    assert_eq!(core.tick(1500).unwrap().emitted_events, 2);
    assert_eq!(
        core.get_wakeup(&binding).unwrap().status,
        WakeupStatus::Idle
    );
    assert_eq!(core.claim_wakeup_for_binding(&binding, 1600).unwrap(), None);
}

#[test]
fn external_receipt_owner_is_redacted_from_native_observer_bindings_and_wakeups() {
    let builder = &mut tempfile::Builder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(std::fs::Permissions::from_mode(0o700));
    }
    let temp = builder.tempdir().unwrap();
    let database = temp.path().join("state.db");
    let mut core = Core::open(&database).unwrap();
    let external = core
        .enroll_opencode_conversation(&key('a', "ses_A"))
        .unwrap();
    let owner = core.worker_receipt_owner(&external).unwrap();
    assert_eq!(owner, external_execution_owner(&external).unwrap());
    assert!(is_external_execution_owner(&owner));
    assert!(!is_external_execution_owner(CODEX));
    let native = core.create_binding(CODEX, "Codex").unwrap();
    assert_eq!(
        core.worker_receipt_owner(&native.binding_id).unwrap(),
        CODEX
    );
    // The approved host SQLite binding uses the private owner in the historical UUID column.
    core.create_binding(&owner, "External Worker host").unwrap();
    drop(core);

    let observation = threadlane_core::observation::read_core_state_readonly(&database).unwrap();
    assert_eq!(observation.bindings.len(), 1);
    assert_eq!(observation.bindings[0].thread_uuid, CODEX);
    assert_eq!(observation.wakeups.len(), 1);
    assert_eq!(observation.wakeups[0].thread_uuid, CODEX);
}

#[test]
fn an_external_binding_reserves_one_original_worker_across_replays() {
    let mut core = Core::open(":memory:").unwrap();
    let a = core
        .enroll_opencode_conversation(&key('a', "ses_A"))
        .unwrap();
    let b = core
        .enroll_opencode_conversation(&key('a', "ses_B"))
        .unwrap();
    let item = core
        .create_backlog_item(
            &a,
            "create",
            NewBacklogItem {
                title: "Exact external task".into(),
                acceptance_condition: "STATUS.txt contains the expected bytes".into(),
                delivery_description: "One changed file".into(),
                kind: BacklogItemKind::Worker,
            },
            100,
        )
        .unwrap();
    let authority = WorkerBacklogAuthority {
        approval_id: format!("apr_{}", "a".repeat(32)),
        subject_digest: "b".repeat(64),
        task_id: "task-one".into(),
        task_digest: "c".repeat(64),
    };
    assert!(core
        .reserve_worker_backlog_execution_operator_attested(
            &b,
            "guarded-start",
            &item.item_id,
            item.revision,
            authority.clone(),
            101,
        )
        .is_err());
    let original = core
        .reserve_worker_backlog_execution_operator_attested(
            &a,
            "guarded-start",
            &item.item_id,
            item.revision,
            authority.clone(),
            102,
        )
        .unwrap();
    let replay = core
        .reserve_worker_backlog_execution_operator_attested(
            &a,
            "guarded-start",
            &item.item_id,
            item.revision,
            authority,
            103,
        )
        .unwrap();
    assert_eq!(replay, original);
    assert_eq!(
        core.get_backlog_item(&a, &item.item_id)
            .unwrap()
            .current_execution_ref,
        Some(original.execution_ref)
    );
}
