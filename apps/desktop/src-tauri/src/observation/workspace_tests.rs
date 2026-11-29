#[cfg(unix)]
mod unix_workspace_tests {
    use std::collections::{BTreeMap, BTreeSet};
    use std::env;
    use std::fs;
    use std::io::{Read, Write};
    use std::os::unix::fs::{symlink, MetadataExt, OpenOptionsExt, PermissionsExt};
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::{SystemTime, UNIX_EPOCH};

    use threadlane_authority::{
        compute_authority_core_digest, compute_record_subject_digest,
        compute_recorded_history_worker_profile_digest, derive_approval_id, derive_command_key,
        derive_profile_id, verify_approval_record_integrity, ApprovalRecord, ApprovedTaskRecord,
        APPROVALS_FILE_NAME, AUTHORITY_POLICY_VERSION, AUTHORITY_SCHEMA_VERSION,
    };
    use threadlane_core::observation::{
        current_observation_time_ms, serialize_workspace_native_sample_sidecar,
        validate_existing_private_dir_readonly, validate_existing_private_file_readonly,
        ObservationJob, ObservationJobState, ObservationSnapshotRequest,
        ObservationSourceAvailability, ObservationTask, WorkspaceAcceptanceStatus,
        WorkspaceActivityState, WorkspaceAttentionKind, WorkspaceAvailabilityState,
        WorkspaceBacklogEvent, WorkspaceBacklogPresenceAvailability,
        WorkspaceBacklogPresenceFreshness, WorkspaceBacklogWorkerPresence,
        WorkspaceCapabilityState, WorkspaceChatIdentity, WorkspaceChatWork,
        WorkspaceChatWorkAvailability, WorkspaceChatWorkBounds, WorkspaceConfiguredSelection,
        WorkspaceConnectionState, WorkspaceDecisionAdviceSource, WorkspaceDecisionAdvisorProvider,
        WorkspaceDecisionBadgeStatus, WorkspaceDecisionDifficulty,
        WorkspaceExternalResolutionApplicability, WorkspaceExternalResolutionScope,
        WorkspaceFreshnessState, WorkspaceMessageSourceKind, WorkspaceNativeCapabilities,
        WorkspaceNativeSample, WorkspaceSampleConnection, WorkspaceSelectionEvidence,
        WorkspaceSnapshot, WorkspaceWorkerExecutionAcceptance, WorkspaceWorkerExecutionStatus,
        WORKSPACE_SNAPSHOT_SCHEMA_VERSION,
    };
    use threadlane_core::{
        Command, CommandOutput, Core, WorkerAcceptanceState, WorkerCompletionRecord,
        WorkerOutcomeSummary, WorkerStatus, WorkerWorktreeUpdate,
    };
    use threadlane_host::{
        write_host_manifest, ApprovedHostClient, HostError, HostPhase, HostSessionManifest,
        TaskDispatchIntent, TaskRunReceipt, HOST_LOCK_FILENAME, RUNTIME_STATE_SUBDIR,
        TASK_RECEIPTS_FILENAME, TASK_RECEIPTS_SCHEMA_VERSION, WORK_AREA_SUBDIR,
    };
    use threadlane_native::coworker_observation::{
        read_scoped_workspace_job_histories, WorkspaceHistoryDiagnosticKind, WorkspaceHistoryStores,
    };
    use threadlane_native::coworker_workflow::{
        sha256_hex, AcceptedPredecessorReceiptRef, CandidateCheckEvidence, CanonicalProjectBaseRef,
        CombinedCandidateIdentity, CombinedCandidateStatus, CoworkerBindingLedger,
        CoworkerJobPhase, CoworkerJobRecord, CoworkerTaskRecord, CoworkerTaskStage,
        CoworkerWorkflowStore, FrozenApprovalLinkage, PlanningAdviceGrant, PlanningCallBudget,
        PlanningCallReservation, PlanningGrantStatus, PlanningGrantUsage,
        PlanningReadOnlyCapabilities, PlanningReservationStatus, PlanningResultRef,
        ReviewVerdictOutcome, StructuredReviewVerdict, TaskCandidateRef, WorkBrief, WorkBriefKind,
        WorkflowHoldReason, WorkflowHoldRecord, COWORKER_WORKFLOW_SCHEMA_VERSION,
    };
    use threadlane_native::decision_badge::{
        compute_shadow_advice_cache_key, compute_shadow_advice_prompt_digest, ADVICE_CACHE_SUBDIR,
        FORECAST_ADVICE_FILENAME, FORECAST_RECORD_FILENAME, FORECAST_SUBDIR,
    };
    use threadlane_native::external_resolution::{
        ExternalResolutionConfirmation, ExternalResolutionEvidenceRef, ExternalResolutionScope,
        ExternalResolutionService, ExternalResolutionTarget, RecordExternalResolutionRequest,
    };
    use threadlane_native::native_chat_observation::{
        compute_observation_source_id, read_workspace_native_samples_readonly,
        write_workspace_native_sample_sidecar, NATIVE_CHAT_SAMPLES_DIR_NAME,
    };
    use threadlane_native::profile_flow::{
        ExecutionPolicy, PolicyAllowRule, RoleExecutionRoute, SelectedRoleChoice,
        EXECUTION_POLICY_SCHEMA_VERSION,
    };
    use threadlane_plans::{
        compile_plan_revision, Difficulty, ModelChoice, ModelDefinition, PlanChange, PlanRevision,
        PlanStore, PlanTask, RegistrySnapshot, RoleAssignment, ToolAdapter, ToolDefinition,
        WorkflowProfile, WorkflowRole,
    };
    use threadlane_workers::{resolve_model_target, WorkerFilePermissions, WorkerProvider};

    use tokio::time::{Duration, Instant};

    use super::super::{
        chat_summary_updated_at_ms, collect_bounded_workspace_presence,
        prepare_workspace_presence_queries, refresh_workspace_backlog_presence,
        WorkspacePresenceQuery, WorkspacePresenceResult,
    };
    use crate::observation::workspace::apply_workspace_presence_results;
    use crate::observation::{ObservationService, ObservationSourceConfig};

    static WORKSPACE_TEST_SEQ: AtomicU64 = AtomicU64::new(1);

    struct TestTree {
        root: PathBuf,
    }

    impl TestTree {
        fn new(label: &str) -> Self {
            let base = fs::canonicalize(env::temp_dir()).unwrap_or_else(|_| env::temp_dir());
            loop {
                let seq = WORKSPACE_TEST_SEQ.fetch_add(1, Ordering::Relaxed);
                let nanos = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map(|d| d.as_nanos())
                    .unwrap_or(0);
                let root = base.join(format!(
                    "threadlane-workspace-obs-{label}-{}-{seq}-{nanos}",
                    std::process::id()
                ));
                match fs::create_dir(&root) {
                    Ok(()) => {
                        set_mode(&root, 0o700);
                        return Self { root };
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => continue,
                    Err(err) => panic!("create test root {}: {err}", root.display()),
                }
            }
        }

        fn path(&self) -> &Path {
            &self.root
        }

        fn join(&self, relative: &str) -> PathBuf {
            self.root.join(relative)
        }

        fn dir(&self, relative: &str) -> PathBuf {
            let mut cur = self.root.clone();
            for part in relative.split('/') {
                cur.push(part);
                match fs::create_dir(&cur) {
                    Ok(()) => set_mode(&cur, 0o700),
                    Err(err) if err.kind() == std::io::ErrorKind::AlreadyExists => {
                        set_mode(&cur, 0o700)
                    }
                    Err(err) => panic!("create dir {}: {err}", cur.display()),
                }
            }
            cur
        }

        fn write_file(&self, relative: &str, bytes: &[u8], mode: u32) -> PathBuf {
            let path = self.join(relative);
            let mut file = fs::OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .mode(mode)
                .open(&path)
                .unwrap_or_else(|err| panic!("open {}: {err}", path.display()));
            file.write_all(bytes)
                .unwrap_or_else(|err| panic!("write {}: {err}", path.display()));
            file.sync_all()
                .unwrap_or_else(|err| panic!("sync {}: {err}", path.display()));
            drop(file);
            set_mode(&path, mode);
            path
        }

        fn write_json(&self, relative: &str, value: &serde_json::Value) -> PathBuf {
            let bytes = serde_json::to_vec_pretty(value).expect("serialize JSON");
            self.write_file(relative, &bytes, 0o600)
        }
    }

    impl Drop for TestTree {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.root);
        }
    }

    fn set_mode(path: &Path, mode: u32) {
        fs::set_permissions(path, fs::Permissions::from_mode(mode))
            .unwrap_or_else(|err| panic!("chmod {mode:04o} {}: {err}", path.display()));
    }

    fn path_text(path: &Path) -> String {
        path.to_string_lossy().into_owned()
    }

    struct TestStores {
        state: PathBuf,
        registry: PathBuf,
        plans: PathBuf,
        authority: PathBuf,
        sessions: PathBuf,
    }

    impl TestStores {
        fn new(tree: &TestTree, prefix: &str) -> Self {
            Self {
                state: tree.dir(&format!("{prefix}/state")),
                registry: tree.dir(&format!("{prefix}/registry")),
                plans: tree.dir(&format!("{prefix}/plans")),
                authority: tree.dir(&format!("{prefix}/authority")),
                sessions: tree.dir(&format!("{prefix}/sessions")),
            }
        }

        fn canonical_source_id(&self) -> String {
            compute_observation_source_id(&self.plans, &self.authority, &self.sessions)
                .expect("compute canonical source_id")
        }

        fn config(&self, app_data_dir: &Path) -> ObservationSourceConfig {
            ObservationSourceConfig {
                runtime_state_dir: Some(self.state.clone()),
                registry_dir: self.registry.clone(),
                plans_dir: self.plans.clone(),
                authority_dir: self.authority.clone(),
                sessions_dir: self.sessions.clone(),
                app_data_dir: app_data_dir.to_path_buf(),
            }
        }

        fn context_json(
            &self,
            project_root: &Path,
            binding_id: &str,
            thread_uuid: &str,
        ) -> serde_json::Value {
            serde_json::json!({
                "schema_version": 1,
                "project_root": path_text(project_root),
                "binding_id": binding_id,
                "thread_uuid": thread_uuid,
                "route": "trusted_local_operator",
                "native_per_call_identity_verified": false,
                "stores": {
                    "state_dir": path_text(&self.state),
                    "registry_dir": path_text(&self.registry),
                    "plans_dir": path_text(&self.plans),
                    "authority_dir": path_text(&self.authority),
                    "sessions_dir": path_text(&self.sessions),
                }
            })
        }
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct EntryFingerprint {
        is_dir: bool,
        mode: u32,
        ino: u64,
        len: u64,
        mtime_sec: i64,
        mtime_nsec: i64,
        bytes: Vec<u8>,
    }

    fn snapshot_tree_fingerprints(root: &Path) -> BTreeMap<PathBuf, EntryFingerprint> {
        fn walk(dir: &Path, out: &mut BTreeMap<PathBuf, EntryFingerprint>) {
            for entry in fs::read_dir(dir).expect("read_dir") {
                let entry = entry.expect("dir entry");
                let path = entry.path();
                let meta = fs::symlink_metadata(&path).expect("symlink_metadata");
                let is_dir = meta.is_dir() && !meta.file_type().is_symlink();
                let bytes = if meta.is_file() && !meta.file_type().is_symlink() {
                    fs::read(&path).expect("read file bytes")
                } else {
                    Vec::new()
                };
                out.insert(
                    path.clone(),
                    EntryFingerprint {
                        is_dir,
                        mode: meta.permissions().mode() & 0o777,
                        ino: meta.ino(),
                        len: meta.len(),
                        mtime_sec: meta.mtime(),
                        mtime_nsec: meta.mtime_nsec(),
                        bytes,
                    },
                );
                if is_dir {
                    walk(&path, out);
                }
            }
        }

        let mut out = BTreeMap::new();
        walk(root, &mut out);
        out
    }

    /// Collector-local fingerprint for a live runtime root.
    ///
    /// A genuine MCP sampler continuously rewrites `<runtime_state_dir>/native-chat-samples/`
    /// (atomic sidecar replacement plus bounded retention pruning), so that externally produced
    /// subtree is excluded at the walk step. Stable runtime entries still participate in the
    /// before/after comparison, while runtime sidecar read purity remains covered by the isolated
    /// read-only regressions. Entries that vanish between enumeration and inspection are skipped
    /// because an atomic producer rename can legitimately invalidate a directory entry mid-walk.
    fn snapshot_live_runtime_fingerprints(root: &Path) -> BTreeMap<PathBuf, EntryFingerprint> {
        fn walk(root: &Path, dir: &Path, out: &mut BTreeMap<PathBuf, EntryFingerprint>) {
            for entry in fs::read_dir(dir).expect("read live runtime dir") {
                let entry = match entry {
                    Ok(entry) => entry,
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(err) => panic!("read live runtime entry: {err}"),
                };
                let path = entry.path();
                if path == root.join(NATIVE_CHAT_SAMPLES_DIR_NAME) {
                    continue;
                }
                let meta = match fs::symlink_metadata(&path) {
                    Ok(meta) => meta,
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(err) => panic!("symlink_metadata {}: {err}", path.display()),
                };
                let is_dir = meta.is_dir() && !meta.file_type().is_symlink();
                let bytes = if meta.is_file() && !meta.file_type().is_symlink() {
                    match fs::read(&path) {
                        Ok(bytes) => bytes,
                        Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
                        Err(err) => panic!("read {}: {err}", path.display()),
                    }
                } else {
                    Vec::new()
                };
                out.insert(
                    path.clone(),
                    EntryFingerprint {
                        is_dir,
                        mode: meta.permissions().mode() & 0o777,
                        ino: meta.ino(),
                        len: meta.len(),
                        mtime_sec: meta.mtime(),
                        mtime_nsec: meta.mtime_nsec(),
                        bytes,
                    },
                );
                if is_dir {
                    walk(root, &path, out);
                }
            }
        }

        let mut out = BTreeMap::new();
        walk(root, root, &mut out);
        out
    }

    #[derive(Clone, Copy)]
    struct SampleTiming {
        sequence: u64,
        observed_at_ms: i64,
        last_success_at_ms: i64,
    }

    fn make_native_sample(
        identity: WorkspaceChatIdentity,
        producer_epoch: &str,
        timing: SampleTiming,
        availability: WorkspaceAvailabilityState,
        activity: WorkspaceActivityState,
        selection: WorkspaceConfiguredSelection,
        diagnostic: Option<&str>,
    ) -> WorkspaceNativeSample {
        WorkspaceNativeSample {
            chat_identity: identity,
            producer_epoch: producer_epoch.to_string(),
            backend_process_instance: None,
            sequence: timing.sequence,
            observed_at_ms: Some(timing.observed_at_ms),
            last_success_at_ms: Some(timing.last_success_at_ms),
            thread_title: None,
            availability,
            activity,
            connection: WorkspaceSampleConnection {
                state: WorkspaceConnectionState::Connected,
                freshness: WorkspaceFreshnessState::Fresh,
                route: Some("paired_mcp".to_string()),
                diagnostic: diagnostic.map(str::to_string),
            },
            capabilities: WorkspaceNativeCapabilities {
                exact_thread_read: WorkspaceCapabilityState::Supported,
                activity_detail: WorkspaceCapabilityState::Supported,
                configured_selection: WorkspaceCapabilityState::Supported,
                wakeup_delivery: WorkspaceCapabilityState::Supported,
                per_call_identity: WorkspaceCapabilityState::Supported,
            },
            configured_selection: selection,
        }
    }

    fn write_verified_chat_sample(
        stores: &TestStores,
        source_id: &str,
        binding_id: &str,
        thread_uuid: &str,
        project: &Path,
        producer_epoch: &str,
    ) -> WorkspaceChatIdentity {
        let identity =
            WorkspaceChatIdentity::new(source_id, binding_id, thread_uuid, &path_text(project))
                .expect("valid chat identity");
        let now_ms = current_observation_time_ms();
        write_workspace_native_sample_sidecar(
            &stores.state,
            &make_native_sample(
                identity.clone(),
                producer_epoch,
                SampleTiming {
                    sequence: 1,
                    observed_at_ms: now_ms - 250,
                    last_success_at_ms: now_ms - 250,
                },
                WorkspaceAvailabilityState::Available,
                WorkspaceActivityState::Idle,
                WorkspaceConfiguredSelection::verified(Some("gpt-6-astra"), Some("high")),
                None,
            ),
        )
        .expect("write verified chat sample");
        identity
    }

    fn sample_choice() -> SelectedRoleChoice {
        SelectedRoleChoice {
            matched_difficulty: Some(Difficulty::Medium),
            tool_id: "tool-opencode".to_string(),
            adapter: ToolAdapter::OpencodeV2,
            route: RoleExecutionRoute::HeadlessWorker,
            model_id: "model-flash".to_string(),
            model_arg: "opencode-go/deepseek-v4.1-flash".to_string(),
            effort: Some("max".to_string()),
        }
    }

    fn sample_registry_snapshot(revision: u64) -> RegistrySnapshot {
        RegistrySnapshot {
            schema_version: 1,
            revision,
            tools: vec![ToolDefinition {
                id: "tool-opencode".to_string(),
                label: "OpenCode v2".to_string(),
                adapter: ToolAdapter::OpencodeV2,
                executable_path: Some(PathBuf::from("/usr/bin/opencode")),
                enabled: true,
            }],
            models: vec![ModelDefinition {
                id: "model-flash".to_string(),
                tool_id: "tool-opencode".to_string(),
                label: "DeepSeek v4.1 Flash".to_string(),
                model_arg: "opencode-go/deepseek-v4.1-flash".to_string(),
                efforts: vec!["max".to_string()],
                allow_no_effort: false,
            }],
            profiles: vec![WorkflowProfile {
                decision_advisor: None,
                id: "profile-main".to_string(),
                name: "Main Workspace Profile".to_string(),
                assignments: vec![
                    RoleAssignment {
                        role: WorkflowRole::Orchestrator,
                        difficulty: Some(Difficulty::Medium),
                        choice: ModelChoice {
                            model_id: "model-flash".to_string(),
                            effort: Some("max".to_string()),
                        },
                    },
                    RoleAssignment {
                        role: WorkflowRole::Coder,
                        difficulty: Some(Difficulty::Medium),
                        choice: ModelChoice {
                            model_id: "model-flash".to_string(),
                            effort: Some("max".to_string()),
                        },
                    },
                ],
            }],
            default_profile_id: Some("profile-main".to_string()),
        }
    }

    fn sample_project_base(project_dir: &Path) -> CanonicalProjectBaseRef {
        CanonicalProjectBaseRef {
            repository_path: path_text(project_dir),
            base_commit: "1111111111111111111111111111111111111111".to_string(),
            base_tree_sha: "2222222222222222222222222222222222222222".to_string(),
        }
    }

    fn make_coworker_job(
        job_id: &str,
        request_key: &str,
        binding_id: &str,
        thread_uuid: &str,
        project_dir: &Path,
        brief_summary: &str,
        phase: CoworkerJobPhase,
    ) -> CoworkerJobRecord {
        let work_brief = WorkBrief {
            brief_id: format!("brf_{job_id}"),
            binding_id: binding_id.to_string(),
            thread_uuid: thread_uuid.to_string(),
            project_base: sample_project_base(project_dir),
            kind: WorkBriefKind::NewJob,
            summary: brief_summary.to_string(),
            confirmed_requirements: vec!["Preserve read-only workspace boundaries.".to_string()],
            proposed_additions: Vec::new(),
            assumptions: Vec::new(),
            open_questions: Vec::new(),
            accepted_architect_decisions: Vec::new(),
        };
        let work_brief_digest = work_brief.digest().expect("work_brief digest");
        CoworkerJobRecord {
            job_id: job_id.to_string(),
            job_revision: 1,
            create_request_key: request_key.to_string(),
            binding_id: binding_id.to_string(),
            thread_uuid: thread_uuid.to_string(),
            phase,
            work_brief,
            work_brief_digest,
            supersedes_job_id: None,
            planning_result: None,
            approval_linkage: None,
            tasks: Vec::new(),
            holds: Vec::new(),
            outbox: Vec::new(),
            combined_candidates: Vec::new(),
        }
    }

    fn write_coworker_ledger(plans_dir: &Path, ledger: &CoworkerBindingLedger) -> PathBuf {
        let store = CoworkerWorkflowStore::new(plans_dir).expect("open CoworkerWorkflowStore");
        let path = store
            .ledger_path_for_binding(&ledger.binding_id)
            .expect("ledger path");
        let bytes = serde_json::to_vec_pretty(ledger).expect("serialize ledger");
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&path)
            .expect("open ledger file");
        file.write_all(&bytes).expect("write ledger");
        file.sync_all().expect("sync ledger");
        drop(file);
        set_mode(&path, 0o600);
        path
    }

    fn write_legacy_approvals_ledger(stores: &TestStores, approvals: &[ApprovalRecord]) {
        let approvals_path = stores.authority.join(APPROVALS_FILE_NAME);
        for approval in approvals {
            verify_approval_record_integrity(approval, &approvals_path)
                .expect("legacy approval integrity");
        }
        let ledger = serde_json::json!({
            "schema_version": AUTHORITY_SCHEMA_VERSION,
            "approvals": approvals,
        });
        let bytes = serde_json::to_vec_pretty(&ledger).expect("serialize legacy approvals");
        fs::write(&approvals_path, bytes).expect("write legacy approvals");
        set_mode(&approvals_path, 0o600);
    }

    fn make_legacy_approval(
        published: &PlanRevision,
        binding_id: &str,
        thread_uuid: &str,
        project: &Path,
        approved_task_ids: &[String],
        created_at_ms: i64,
    ) -> ApprovalRecord {
        let approved_set: BTreeSet<&str> = approved_task_ids.iter().map(String::as_str).collect();
        let approved_tasks: Vec<ApprovedTaskRecord> = published
            .tasks
            .iter()
            .filter(|task| approved_set.contains(task.id.as_str()))
            .map(|task| ApprovedTaskRecord {
                task_id: task.id.clone(),
                title: task.title.clone(),
                instruction: task.instruction.clone(),
                instruction_digest: sha256_hex(task.instruction.as_bytes()),
                role: task.role,
                difficulty: task.difficulty,
                tool_id: "tool-opencode".to_string(),
                adapter: ToolAdapter::CodexCli,
                provider: None,
                canonical_executable: None,
                model_id: "model-flash".to_string(),
                model_arg: "opencode-go/deepseek-v4.1-flash".to_string(),
                base_model: "deepseek-v4.1-flash".to_string(),
                effort: Some("max".to_string()),
                cli_model_arg: None,
                standalone: None,
                file_permissions: None,
                depends_on: task.depends_on.clone(),
                allowed_write_paths: task.allowed_write_paths.clone(),
                required_changed_paths: None,
                task_digest: sha256_hex(task.id.as_bytes()),
                profile_id: None,
                command_key: None,
            })
            .collect();
        assert_eq!(
            approved_tasks.len(),
            approved_task_ids.len(),
            "legacy fixture approval must reference only tasks in the published revision"
        );
        let mut approval = ApprovalRecord {
            approval_id: String::new(),
            subject_digest: String::new(),
            policy_version: AUTHORITY_POLICY_VERSION,
            binding_id: binding_id.to_string(),
            thread_uuid: thread_uuid.to_string(),
            plan_id: published.plan_id.clone(),
            plan_revision: published.revision,
            profile_id: published.profile_id.clone(),
            registry_revision: published.profile_revision,
            plan_digest: sha256_hex(b"legacy workspace plan digest"),
            repository_path: project.to_path_buf(),
            base_commit: "1111111111111111111111111111111111111111".to_string(),
            approved_task_ids: approved_tasks
                .iter()
                .map(|task| task.task_id.clone())
                .collect(),
            approved_write_paths: vec!["src/lib.rs".to_string()],
            max_parallel: 1,
            budgets: Default::default(),
            tasks: approved_tasks,
            created_at_ms,
        };
        approval.subject_digest =
            compute_record_subject_digest(&approval).expect("legacy approval subject digest");
        approval.approval_id = derive_approval_id(&approval.subject_digest);
        approval
    }

    fn write_legacy_plan_and_approval_with_tasks(
        stores: &TestStores,
        (binding_id, thread_uuid): (&str, &str),
        project: &Path,
        plan_id: &str,
        plan_tasks: Vec<PlanTask>,
        approved_task_ids: &[String],
        approval_created_at_ms: i64,
    ) -> (PlanRevision, ApprovalRecord) {
        let plan_store = PlanStore::open(&stores.plans).expect("open legacy PlanStore");
        let draft = plan_store
            .change_at(
                0,
                PlanChange::SaveDraft {
                    plan_id: plan_id.to_string(),
                    binding_id: binding_id.to_string(),
                    profile_id: "profile-main".to_string(),
                    profile_revision: 1,
                    summary: "Legacy plan-only workspace summary".to_string(),
                    tasks: plan_tasks,
                },
                1_700_000_300_000,
            )
            .expect("save legacy plan draft");
        let published = plan_store
            .change_at(
                draft.revision,
                PlanChange::Publish {
                    plan_id: draft.plan_id.clone(),
                    revision: draft.revision,
                },
                1_700_000_300_500,
            )
            .expect("publish legacy plan");
        drop(plan_store);

        let approval = make_legacy_approval(
            &published,
            binding_id,
            thread_uuid,
            project,
            approved_task_ids,
            approval_created_at_ms,
        );
        write_legacy_approvals_ledger(stores, std::slice::from_ref(&approval));
        (published, approval)
    }

    fn write_legacy_plan_and_approval(
        stores: &TestStores,
        binding_id: &str,
        thread_uuid: &str,
        project: &Path,
    ) -> (PlanRevision, ApprovalRecord) {
        write_legacy_plan_and_approval_with_tasks(
            stores,
            (binding_id, thread_uuid),
            project,
            "plan_ws_legacy_01",
            vec![PlanTask {
                id: "task-legacy".to_string(),
                title: "Legacy task".to_string(),
                instruction: "Do not leak this legacy instruction".to_string(),
                role: WorkflowRole::Coder,
                difficulty: Difficulty::Medium,
                depends_on: Vec::new(),
                allowed_write_paths: vec!["src/lib.rs".to_string()],
            }],
            &["task-legacy".to_string()],
            1_700_000_301_000,
        )
    }

    fn publish_legacy_plan_revision(
        stores: &TestStores,
        binding_id: &str,
        plan_id: &str,
        expected_revision: u64,
        summary: &str,
        plan_tasks: Vec<PlanTask>,
    ) -> PlanRevision {
        let plan_store = PlanStore::open(&stores.plans).expect("open legacy PlanStore");
        let draft = plan_store
            .change_at(
                expected_revision,
                PlanChange::SaveDraft {
                    plan_id: plan_id.to_string(),
                    binding_id: binding_id.to_string(),
                    profile_id: "profile-main".to_string(),
                    profile_revision: 1,
                    summary: summary.to_string(),
                    tasks: plan_tasks,
                },
                1_700_000_302_000,
            )
            .expect("save newer legacy plan draft");
        let published = plan_store
            .change_at(
                draft.revision,
                PlanChange::Publish {
                    plan_id: draft.plan_id.clone(),
                    revision: draft.revision,
                },
                1_700_000_302_500,
            )
            .expect("publish newer legacy plan");
        drop(plan_store);
        published
    }

    fn legacy_plan_task(id: &str, title: &str) -> PlanTask {
        PlanTask {
            id: id.to_string(),
            title: title.to_string(),
            instruction: "Do not leak this legacy instruction".to_string(),
            role: WorkflowRole::Coder,
            difficulty: Difficulty::Medium,
            depends_on: Vec::new(),
            allowed_write_paths: vec!["src/lib.rs".to_string()],
        }
    }

    fn legacy_observation_job(
        job_id: &str,
        state: ObservationJobState,
        approval_status: &str,
        execution_status: &str,
        tasks: Vec<ObservationTask>,
    ) -> ObservationJob {
        ObservationJob {
            source_id: "default".to_string(),
            id: job_id.to_string(),
            project_label: "Legacy fallback project".to_string(),
            project_path: None,
            title: "Legacy fallback job".to_string(),
            thread_uuid: None,
            thread_label: None,
            binding_id: Some("bnd_ws_legacy_fallback_01".to_string()),
            plan_id: Some(job_id.to_string()),
            plan_revision: Some(1),
            state,
            approval_status: approval_status.to_string(),
            execution_status: execution_status.to_string(),
            review_state: None,
            updated_at_ms: Some(1_700_000_300_000),
            active_call_count: 0,
            tasks,
            summary: None,
        }
    }

    fn legacy_observation_task(id: &str, title: &str, status: &str) -> ObservationTask {
        ObservationTask {
            id: id.to_string(),
            title: title.to_string(),
            status: status.to_string(),
            depends_on: Vec::new(),
        }
    }

    #[derive(Clone, Copy)]
    enum LegacyWorkerOutcome {
        ReadyForReview,
        Failed,
        Cancelled,
        Unknown,
    }

    fn make_private_dir(path: &Path) {
        fs::create_dir_all(path)
            .unwrap_or_else(|err| panic!("create private dir {}: {err}", path.display()));
        set_mode(path, 0o700);
    }

    fn write_private_json(path: &Path, value: &serde_json::Value) {
        let bytes = serde_json::to_vec_pretty(value).expect("serialize private JSON");
        fs::write(path, bytes)
            .unwrap_or_else(|err| panic!("write private JSON {}: {err}", path.display()));
        set_mode(path, 0o600);
    }

    fn make_legacy_worker_approval(
        published: &PlanRevision,
        binding_id: &str,
        thread_uuid: &str,
        project: &Path,
        approved_task_ids: &[String],
        created_at_ms: i64,
    ) -> ApprovalRecord {
        let fixture_model = "fake-legacy-model";
        let fixture_target =
            resolve_model_target(WorkerProvider::Antigravity, fixture_model, Some("high"))
                .expect("resolve fake legacy Antigravity model target");
        let approved_set: BTreeSet<&str> = approved_task_ids.iter().map(String::as_str).collect();
        let approved_tasks: Vec<ApprovedTaskRecord> = published
            .tasks
            .iter()
            .filter(|task| approved_set.contains(task.id.as_str()))
            .map(|task| ApprovedTaskRecord {
                task_id: task.id.clone(),
                title: task.title.clone(),
                instruction: task.instruction.clone(),
                instruction_digest: sha256_hex(task.instruction.as_bytes()),
                role: task.role,
                difficulty: task.difficulty,
                tool_id: "antigravity_cli".to_string(),
                adapter: ToolAdapter::Antigravity,
                provider: Some(WorkerProvider::Antigravity),
                canonical_executable: Some(PathBuf::from("/opt/threadlane-test/fake-antigravity")),
                model_id: "model-flash".to_string(),
                model_arg: fixture_model.to_string(),
                base_model: fixture_target.base_model.clone(),
                effort: fixture_target.effort.clone(),
                cli_model_arg: Some(fixture_target.cli_model_arg.clone()),
                standalone: Some(false),
                file_permissions: Some(WorkerFilePermissions::TaskFiles),
                depends_on: task.depends_on.clone(),
                allowed_write_paths: task.allowed_write_paths.clone(),
                required_changed_paths: None,
                task_digest: sha256_hex(task.id.as_bytes()),
                profile_id: None,
                command_key: None,
            })
            .collect();
        assert_eq!(
            approved_tasks.len(),
            approved_task_ids.len(),
            "legacy worker fixture approval must reference only tasks in the published revision"
        );
        let mut approval = ApprovalRecord {
            approval_id: String::new(),
            subject_digest: String::new(),
            policy_version: AUTHORITY_POLICY_VERSION,
            binding_id: binding_id.to_string(),
            thread_uuid: thread_uuid.to_string(),
            plan_id: published.plan_id.clone(),
            plan_revision: published.revision,
            profile_id: published.profile_id.clone(),
            registry_revision: published.profile_revision,
            plan_digest: sha256_hex(b"legacy worker workspace plan digest"),
            repository_path: project.to_path_buf(),
            base_commit: "1111111111111111111111111111111111111111".to_string(),
            approved_task_ids: approved_tasks
                .iter()
                .map(|task| task.task_id.clone())
                .collect(),
            approved_write_paths: vec!["src/lib.rs".to_string()],
            max_parallel: 1,
            budgets: Default::default(),
            tasks: approved_tasks,
            created_at_ms,
        };
        let core_digest =
            compute_authority_core_digest(&approval).expect("legacy worker authority core digest");
        for task in &mut approval.tasks {
            task.profile_id = Some(derive_profile_id(
                &core_digest,
                &task.task_id,
                &task.task_digest,
            ));
            task.command_key = Some(derive_command_key(
                &core_digest,
                &task.task_id,
                &task.task_digest,
            ));
        }
        approval.subject_digest =
            compute_record_subject_digest(&approval).expect("legacy worker subject digest");
        approval.approval_id = derive_approval_id(&approval.subject_digest);
        approval
    }

    fn write_legacy_worker_plan_and_approval_with_tasks(
        stores: &TestStores,
        (binding_id, thread_uuid): (&str, &str),
        project: &Path,
        plan_id: &str,
        plan_tasks: Vec<PlanTask>,
        approved_task_ids: &[String],
        approval_created_at_ms: i64,
    ) -> (PlanRevision, ApprovalRecord) {
        let plan_store = PlanStore::open(&stores.plans).expect("open legacy worker PlanStore");
        let draft = plan_store
            .change_at(
                0,
                PlanChange::SaveDraft {
                    plan_id: plan_id.to_string(),
                    binding_id: binding_id.to_string(),
                    profile_id: "profile-main".to_string(),
                    profile_revision: 1,
                    summary: "Legacy worker plan-only workspace summary".to_string(),
                    tasks: plan_tasks,
                },
                1_700_000_300_000,
            )
            .expect("save legacy worker plan draft");
        let published = plan_store
            .change_at(
                draft.revision,
                PlanChange::Publish {
                    plan_id: draft.plan_id.clone(),
                    revision: draft.revision,
                },
                1_700_000_300_500,
            )
            .expect("publish legacy worker plan");
        drop(plan_store);

        let approval = make_legacy_worker_approval(
            &published,
            binding_id,
            thread_uuid,
            project,
            approved_task_ids,
            approval_created_at_ms,
        );
        for task in &approval.tasks {
            assert!(
                task.is_frozen_headless_worker(),
                "legacy worker fixture task `{}` must carry complete frozen headless pins before persistence",
                task.task_id
            );
        }
        write_legacy_approvals_ledger(stores, std::slice::from_ref(&approval));
        (published, approval)
    }

    #[allow(clippy::too_many_arguments)]
    fn compact_worktree_tag_for_test(id: &str, prefix: &str) -> String {
        let digest = sha256_hex(id.as_bytes());
        format!("{prefix}_{}", &digest[..12])
    }

    struct LegacyWorkerRunFixture<'a> {
        task: &'a ApprovedTaskRecord,
        session_dir: &'a Path,
        sequence: usize,
        outcome: LegacyWorkerOutcome,
        started_at_ms: i64,
        observed_telemetry: bool,
        profile_digest: &'a str,
    }

    fn record_legacy_worker(
        core: &mut Core,
        session_binding_id: &str,
        fixture: LegacyWorkerRunFixture<'_>,
    ) -> (TaskDispatchIntent, TaskRunReceipt) {
        let LegacyWorkerRunFixture {
            task,
            session_dir,
            sequence,
            outcome,
            started_at_ms,
            observed_telemetry,
            profile_digest,
        } = fixture;
        let command_key = task.command_key.clone().expect("worker command key");
        let profile_id = task.profile_id.clone().expect("worker profile id");
        let started = match core
            .execute(
                session_binding_id,
                Command::StartWorker {
                    command_key: command_key.clone(),
                    profile_id: profile_id.clone(),
                    profile_digest: profile_digest.to_string(),
                    provider: "antigravity".to_string(),
                    requested_model: task.base_model.clone(),
                    requested_effort: task.effort.clone().unwrap_or_default(),
                    base_commit: "1111111111111111111111111111111111111111".to_string(),
                    execution_binding: None,
                    instruction: task.instruction.clone(),
                    now_ms: started_at_ms,
                },
            )
            .expect("start legacy worker")
        {
            CommandOutput::Worker(worker) => worker,
            other => panic!("unexpected legacy worker output: {other:?}"),
        };
        let claim = core
            .claim_worker(
                session_binding_id,
                &started.run_id,
                started.revision,
                profile_digest,
                started_at_ms + 10,
            )
            .expect("claim legacy worker");
        let run_tag = compact_worktree_tag_for_test(&started.run_id, "r");
        let worker_tag = compact_worktree_tag_for_test(&started.worker_id, "w");
        core.record_worker_running(
            &claim,
            WorkerWorktreeUpdate {
                run_worktree_id: format!("wt-run-{run_tag}-{sequence}"),
                run_worktree_path: session_dir
                    .join(format!("work-area/runs/wt-run-{run_tag}-{sequence}"))
                    .to_string_lossy()
                    .into_owned(),
                run_branch_name: format!("tl/run/{run_tag}-{sequence}"),
                task_worktree_id: format!("wt-task-{run_tag}-{worker_tag}-{sequence}"),
                task_worktree_path: session_dir
                    .join(format!(
                        "work-area/tasks/wt-task-{run_tag}-{worker_tag}-{sequence}"
                    ))
                    .to_string_lossy()
                    .into_owned(),
                task_branch_name: format!("tl/task/{worker_tag}-{sequence}"),
                base_commit: "1111111111111111111111111111111111111111".to_string(),
            },
            started_at_ms + 20,
        )
        .expect("record legacy worker running");
        let (status, acceptance_state, head_commit, exit_code, final_summary, failure_reason) =
            match outcome {
                LegacyWorkerOutcome::ReadyForReview => (
                    WorkerStatus::Completed,
                    WorkerAcceptanceState::ReadyForReview,
                    Some("d".repeat(40)),
                    Some(0),
                    Some("Legacy worker completed implementation.".to_string()),
                    None,
                ),
                LegacyWorkerOutcome::Failed => (
                    WorkerStatus::Failed,
                    WorkerAcceptanceState::ExecutionFailed,
                    None,
                    Some(1),
                    None,
                    Some("Legacy worker fixture failure.".to_string()),
                ),
                LegacyWorkerOutcome::Cancelled => (
                    WorkerStatus::Cancelled,
                    WorkerAcceptanceState::ExecutionFailed,
                    None,
                    None,
                    None,
                    Some("Legacy worker fixture cancellation.".to_string()),
                ),
                LegacyWorkerOutcome::Unknown => (
                    WorkerStatus::Unknown,
                    WorkerAcceptanceState::Unknown,
                    None,
                    None,
                    None,
                    Some("Legacy worker fixture unknown outcome.".to_string()),
                ),
            };
        core.record_worker_outcome(
            &claim,
            WorkerCompletionRecord {
                status,
                observed_model: observed_telemetry.then(|| task.base_model.clone()),
                observed_effort: observed_telemetry.then(|| task.effort.clone()).flatten(),
                head_commit,
                dropped_live_events: 0,
                outcome: WorkerOutcomeSummary {
                    evidence_failure: None,
                    provider_retry_high_water: None,
                    provider_health: None,
                    exit_code,
                    signal: None,
                    duration_ms: Some(100),
                    timed_out: false,
                    cancelled: false,
                    cancel_requested_before_completion: false,
                    missing_model_evidence: false,
                    missing_effort_evidence: false,
                    provider_error: matches!(outcome, LegacyWorkerOutcome::Failed),
                    incomplete_cleanup: false,
                    rejected_by_diff_gate: false,
                    stdout_truncated: false,
                    stderr_truncated: false,
                    acceptance_state,
                    changed_paths_count: 1,
                    changed_paths_preview: vec!["src/lib.rs".to_string()],
                    violation_count: 0,
                    violation_summaries: Vec::new(),
                    final_summary,
                    failure_reason,
                    report_artifact_id: None,
                },
            },
            started_at_ms + 100,
        )
        .expect("record legacy worker outcome");

        (
            TaskDispatchIntent {
                task_id: task.task_id.clone(),
                task_digest: task.task_digest.clone(),
                profile_id,
                command_key: command_key.clone(),
                execution_binding: None,
                recorded_at_ms: started_at_ms,
            },
            TaskRunReceipt {
                task_id: task.task_id.clone(),
                task_digest: task.task_digest.clone(),
                profile_id: task.profile_id.clone().expect("worker profile id"),
                command_key,
                run_id: started.run_id,
                worker_id: started.worker_id,
                execution_binding: None,
                recorded_at_ms: started_at_ms + 90,
            },
        )
    }

    fn acknowledge_legacy_worker_events(core: &mut Core, session_binding_id: &str) {
        let mut acked_seq = 0u64;
        loop {
            let now_ms = 1_700_000_650_000 + acked_seq as i64;
            let batch = match core
                .execute(
                    session_binding_id,
                    Command::PullEvents {
                        after_seq: Some(acked_seq),
                        limit: 64,
                        now_ms,
                    },
                )
                .expect("pull legacy worker events")
            {
                CommandOutput::EventBatch(batch) => batch,
                other => panic!("unexpected legacy worker event batch output: {other:?}"),
            };
            if batch.events.is_empty() {
                break;
            }
            let batch_id = batch.batch_id.clone();
            let to_seq = batch.to_seq;
            let has_more = batch.has_more;
            let ack = match core
                .execute(
                    session_binding_id,
                    Command::AcknowledgeEvents {
                        command_key: format!("ack_legacy_worker_events_{acked_seq}"),
                        batch_id,
                        now_ms: now_ms + 1,
                    },
                )
                .expect("acknowledge legacy worker events")
            {
                CommandOutput::AckResult(ack) => ack,
                other => panic!("unexpected legacy worker event ack output: {other:?}"),
            };
            assert_eq!(ack.acked_seq, to_seq);
            acked_seq = ack.acked_seq;
            if !has_more {
                break;
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn write_legacy_worker_host_fixture(
        stores: &TestStores,
        binding_id: &str,
        thread_uuid: &str,
        project: &Path,
        plan_id: &str,
        plan_tasks: Vec<PlanTask>,
        outcomes: Vec<LegacyWorkerOutcome>,
        manifest_phase: HostPhase,
    ) -> (PlanRevision, ApprovalRecord) {
        assert_eq!(
            plan_tasks.len(),
            outcomes.len(),
            "legacy worker fixture needs one outcome per plan task"
        );
        let approved_task_ids: Vec<String> =
            plan_tasks.iter().map(|task| task.id.clone()).collect();
        let (plan, approval) = write_legacy_worker_plan_and_approval_with_tasks(
            stores,
            (binding_id, thread_uuid),
            project,
            plan_id,
            plan_tasks,
            &approved_task_ids,
            1_700_000_321_000,
        );

        let session_dir = stores.sessions.join(&approval.approval_id);
        make_private_dir(&session_dir);
        let runtime_dir = session_dir.join(RUNTIME_STATE_SUBDIR);
        make_private_dir(&runtime_dir);
        let mut core =
            Core::open(runtime_dir.join("state.db")).expect("open legacy worker runtime DB");
        let binding = core
            .create_binding(thread_uuid, "Legacy worker host fixture")
            .expect("create legacy worker runtime binding");
        let session_binding_id = binding.binding_id.clone();

        let mut intents = Vec::with_capacity(approval.tasks.len());
        let mut receipts = Vec::with_capacity(approval.tasks.len());
        for (sequence, (task, outcome)) in approval.tasks.iter().zip(outcomes.iter()).enumerate() {
            let (intent, receipt) = record_legacy_worker(
                &mut core,
                &session_binding_id,
                LegacyWorkerRunFixture {
                    task,
                    session_dir: &session_dir,
                    sequence,
                    outcome: *outcome,
                    started_at_ms: 1_700_000_500_000 + (sequence as i64) * 1_000,
                    observed_telemetry: true,
                    profile_digest: &"c".repeat(64),
                },
            );
            intents.push(intent);
            receipts.push(receipt);
        }
        acknowledge_legacy_worker_events(&mut core, &session_binding_id);
        drop(core);

        let payload = serde_json::json!({
            "schema_version": TASK_RECEIPTS_SCHEMA_VERSION,
            "approval_id": approval.approval_id,
            "subject_digest": approval.subject_digest,
            "session_binding_id": session_binding_id,
            "pending_intents": intents,
            "receipts": receipts,
        });
        write_private_json(&session_dir.join(TASK_RECEIPTS_FILENAME), &payload);

        let manifest = HostSessionManifest::from_approval_record(
            &approval,
            Some(session_binding_id),
            manifest_phase,
            None,
            None,
            1_700_000_330_000,
            1_700_000_600_000,
        );
        write_host_manifest(&session_dir, &manifest).expect("write legacy worker host manifest");
        (plan, approval)
    }

    struct BacklogTerminalHostFixture {
        approval: ApprovalRecord,
        task: ApprovedTaskRecord,
        session_binding_id: String,
        run_id: String,
        worker_id: String,
    }

    struct TerminalHostFixtureRequest<'a> {
        stores: &'a TestStores,
        binding_id: &'a str,
        thread_uuid: &'a str,
        project: &'a Path,
        plan_id: &'a str,
        task_id: &'a str,
        outcome: LegacyWorkerOutcome,
        observed_telemetry: bool,
    }

    fn write_backlog_terminal_host_fixture(
        request: TerminalHostFixtureRequest<'_>,
    ) -> BacklogTerminalHostFixture {
        let TerminalHostFixtureRequest {
            stores,
            binding_id,
            thread_uuid,
            project,
            plan_id,
            task_id,
            outcome,
            observed_telemetry,
        } = request;
        let plan_tasks = vec![legacy_plan_task(task_id, "Terminal history task")];
        let approved_task_ids = vec![task_id.to_string()];
        let (_, approval) = write_legacy_worker_plan_and_approval_with_tasks(
            stores,
            (binding_id, thread_uuid),
            project,
            plan_id,
            plan_tasks,
            &approved_task_ids,
            1_700_000_321_500,
        );
        let git_marker = project.join(".git");
        if !git_marker.exists() {
            fs::write(&git_marker, b"gitdir: disposable fixture\n")
                .expect("write terminal repository marker");
            set_mode(&git_marker, 0o600);
        }
        let fake_executable = stores
            .sessions
            .parent()
            .expect("terminal stores root")
            .join("fake-antigravity");
        fs::write(&fake_executable, b"#!/bin/sh\nexit 0\n")
            .expect("write terminal host fake executable");
        set_mode(&fake_executable, 0o700);
        let mut approval = approval;
        for task in &mut approval.tasks {
            task.canonical_executable = Some(fake_executable.clone());
        }
        let core_digest =
            compute_authority_core_digest(&approval).expect("terminal approval core digest");
        for task in &mut approval.tasks {
            task.profile_id = Some(derive_profile_id(
                &core_digest,
                &task.task_id,
                &task.task_digest,
            ));
            task.command_key = Some(derive_command_key(
                &core_digest,
                &task.task_id,
                &task.task_digest,
            ));
        }
        approval.subject_digest =
            compute_record_subject_digest(&approval).expect("terminal approval subject digest");
        approval.approval_id = derive_approval_id(&approval.subject_digest);
        write_legacy_approvals_ledger(stores, std::slice::from_ref(&approval));
        let task = approval
            .tasks
            .iter()
            .find(|task| task.task_id == task_id)
            .expect("terminal host task")
            .clone();

        let session_dir = stores.sessions.join(&approval.approval_id);
        make_private_dir(&session_dir);
        let runtime_dir = session_dir.join(RUNTIME_STATE_SUBDIR);
        make_private_dir(&runtime_dir);
        let work_area_dir = session_dir.join(WORK_AREA_SUBDIR);
        make_private_dir(&work_area_dir);
        let mut core =
            Core::open(runtime_dir.join("state.db")).expect("open terminal worker runtime DB");
        let binding = core
            .create_binding(thread_uuid, "Backlog terminal host fixture")
            .expect("create terminal runtime binding");
        let session_binding_id = binding.binding_id.clone();
        let profile_digest = compute_recorded_history_worker_profile_digest(
            &approval,
            &task,
            &session_binding_id,
            &work_area_dir,
            &work_area_dir,
        )
        .expect("terminal worker profile digest");
        let (intent, receipt) = record_legacy_worker(
            &mut core,
            &session_binding_id,
            LegacyWorkerRunFixture {
                task: &task,
                session_dir: &session_dir,
                sequence: 0,
                outcome,
                started_at_ms: 1_700_000_500_000,
                observed_telemetry,
                profile_digest: &profile_digest,
            },
        );
        drop(core);

        let payload = serde_json::json!({
            "schema_version": TASK_RECEIPTS_SCHEMA_VERSION,
            "approval_id": approval.approval_id,
            "subject_digest": approval.subject_digest,
            "session_binding_id": session_binding_id,
            "pending_intents": [intent],
            "receipts": [receipt],
        });
        write_private_json(&session_dir.join(TASK_RECEIPTS_FILENAME), &payload);
        let manifest = HostSessionManifest::from_approval_record(
            &approval,
            Some(session_binding_id.clone()),
            HostPhase::Stopped,
            None,
            None,
            1_700_000_330_500,
            1_700_000_600_500,
        );
        write_host_manifest(&session_dir, &manifest).expect("write terminal host manifest");
        let host_lock = session_dir.join(HOST_LOCK_FILENAME);
        fs::write(&host_lock, b"").expect("write empty host.lock");
        set_mode(&host_lock, 0o600);

        BacklogTerminalHostFixture {
            approval,
            task,
            session_binding_id,
            run_id: receipt.run_id,
            worker_id: receipt.worker_id,
        }
    }

    struct BacklogWorkerExecutionSeed<'a> {
        binding_id: &'a str,
        item_id: &'a str,
        fixture: &'a BacklogTerminalHostFixture,
        command_prefix: &'a str,
        outcome: threadlane_core::WorkerBacklogOutcome,
        result_digest: Option<String>,
        now_ms: i64,
    }

    fn seed_backlog_worker_execution(
        core: &mut Core,
        seed: BacklogWorkerExecutionSeed<'_>,
    ) -> threadlane_core::WorkerBacklogExecution {
        let BacklogWorkerExecutionSeed {
            binding_id,
            item_id,
            fixture,
            command_prefix,
            outcome,
            result_digest,
            now_ms,
        } = seed;
        let current = core
            .get_backlog_item(binding_id, item_id)
            .expect("current backlog item before reservation");
        let reserved = core
            .reserve_worker_backlog_execution_operator_attested(
                binding_id,
                &format!("{command_prefix}-reserve"),
                item_id,
                current.revision,
                threadlane_core::WorkerBacklogAuthority {
                    approval_id: fixture.approval.approval_id.clone(),
                    subject_digest: fixture.approval.subject_digest.clone(),
                    task_id: fixture.task.task_id.clone(),
                    task_digest: fixture.task.task_digest.clone(),
                },
                now_ms,
            )
            .expect("reserve seeded backlog execution");
        let current = core
            .get_backlog_item(binding_id, item_id)
            .expect("current backlog item before receipt attachment");
        core.attach_worker_backlog_dispatch_receipt_operator_attested(
            binding_id,
            &format!("{command_prefix}-attach"),
            item_id,
            &reserved.execution_ref,
            current.revision,
            threadlane_core::WorkerBacklogDispatchReceipt {
                session_binding_id: fixture.session_binding_id.clone(),
                run_id: fixture.run_id.clone(),
                worker_id: fixture.worker_id.clone(),
                profile_id: fixture
                    .task
                    .profile_id
                    .clone()
                    .expect("seeded worker profile id"),
                execution_binding_digest: None,
            },
            now_ms + 10,
        )
        .expect("attach seeded dispatch receipt");
        let current = core
            .get_backlog_item(binding_id, item_id)
            .expect("current backlog item before outcome");
        core.record_worker_backlog_outcome_operator_attested(
            binding_id,
            &format!("{command_prefix}-outcome"),
            item_id,
            &reserved.execution_ref,
            current.revision,
            threadlane_core::WorkerBacklogOutcomeReport {
                outcome,
                note: "Seeded terminal evidence".to_string(),
                result_digest,
            },
            now_ms + 20,
        )
        .expect("record seeded outcome");
        reserved
    }

    #[allow(clippy::too_many_arguments)]
    fn record_legacy_plan_resolution(
        stores: &TestStores,
        binding_id: &str,
        thread_uuid: &str,
        project: &Path,
        plan_id: &str,
        plan_revision: u64,
        request_key: &str,
        created_at_ms: u64,
        scope: ExternalResolutionScope,
    ) -> threadlane_native::external_resolution::ExternalResolutionReceipt {
        let external_service = ExternalResolutionService::new(
            &stores.plans,
            &stores.authority,
            &stores.registry,
            Some(&stores.sessions),
        )
        .expect("open legacy worker external resolution service");
        let request = RecordExternalResolutionRequest {
            binding_id: binding_id.to_string(),
            thread_uuid: thread_uuid.to_string(),
            canonical_repo_root: project.to_path_buf(),
            target: ExternalResolutionTarget::LegacyPlan {
                plan_id: plan_id.to_string(),
                plan_revision,
            },
            scope,
            expected_ledger_revision: None,
            expected_job_revision: None,
            expected_runtime_revision: None,
            request_key: request_key.to_string(),
            created_at_ms,
            explanation: "The failed legacy job was resolved outside Threadlane.".to_string(),
            evidence_refs: vec![ExternalResolutionEvidenceRef::ArtifactRef {
                reference: format!("issue-{request_key}"),
            }],
        };
        let preview = external_service
            .preview(&request)
            .expect("preview legacy worker external resolution");
        external_service
            .record(
                &request,
                &ExternalResolutionConfirmation {
                    trusted_local_attested: true,
                    thread_uuid: preview.thread_uuid.clone(),
                    preview_digest: preview.preview_digest.clone(),
                },
            )
            .expect("record legacy worker external resolution")
    }

    fn test_presence_query(
        chat_key: &str,
        execution_ref: &str,
        task_id: &str,
        item_id: &str,
    ) -> WorkspacePresenceQuery {
        test_presence_query_with_dirs(
            chat_key,
            execution_ref,
            task_id,
            item_id,
            Path::new("/nonexistent-threadlane-authority"),
            Path::new("/nonexistent-threadlane-sessions"),
        )
    }

    fn test_presence_query_with_dirs(
        chat_key: &str,
        execution_ref: &str,
        task_id: &str,
        item_id: &str,
        authority_dir: &Path,
        sessions_dir: &Path,
    ) -> WorkspacePresenceQuery {
        WorkspacePresenceQuery {
            chat_key: chat_key.to_string(),
            item_id: item_id.to_string(),
            execution_ref: execution_ref.to_string(),
            approval_id: "apr_00000000000000000000000000000001".to_string(),
            task_id: task_id.to_string(),
            expected_session_binding_id: "bnd_presence_session".to_string(),
            expected_run_id: "run_presence_test".to_string(),
            expected_worker_id: "wrk_presence_test".to_string(),
            expected_subject_digest: None,
            expected_task_digest: None,
            authority_dir: authority_dir.to_path_buf(),
            sessions_dir: sessions_dir.to_path_buf(),
            binding_id: "bnd_presence_control".to_string(),
            thread_uuid: "0196ed00-0000-7000-8000-000000000901".to_string(),
            lookup_presence: true,
            lookup_terminal_history: false,
        }
    }

    fn test_presence_result(query: &WorkspacePresenceQuery) -> WorkspacePresenceResult {
        WorkspacePresenceResult {
            chat_key: query.chat_key.clone(),
            presence: Some(WorkspaceBacklogWorkerPresence {
                item_id: query.item_id.clone(),
                execution_ref: query.execution_ref.clone(),
                approval_id: query.approval_id.clone(),
                task_id: query.task_id.clone(),
                run_id: query.expected_run_id.clone(),
                worker_id: query.expected_worker_id.clone(),
                claim_id: Some("clm_presence_test".to_string()),
                host_instance_id: Some("hst_presence_test".to_string()),
                invocation_id: Some("inv_presence_test".to_string()),
                sequence: Some(7),
                availability: WorkspaceBacklogPresenceAvailability::Live,
                freshness: WorkspaceBacklogPresenceFreshness::Fresh,
                live: true,
                sampled_at_ms: Some(1_700_000_000_000),
                sample_age_ms: Some(42),
                max_sample_age_ms: 5_000,
                expires_at_ms: Some(1_700_000_005_000),
            }),
            execution: None,
        }
    }

    async fn refreshed_workspace_snapshot(service: &ObservationService) -> WorkspaceSnapshot {
        let mut bundle = service
            .workspace_snapshot_bundle(None)
            .expect("workspace snapshot bundle");
        let results = refresh_workspace_backlog_presence(bundle.presence_queries).await;
        apply_workspace_presence_results(&mut bundle.snapshot, results)
    }

    #[test]
    fn workspace_snapshot_is_readonly_preserves_sample_timestamps_and_projects_deterministic_safe_messages(
    ) {
        let tree = TestTree::new("readonly-invariants");
        let stores = TestStores::new(&tree, "stores");
        let app_data = tree.dir("app-data");
        let project = tree.dir("workspace-repo");
        // Store-backed external resolution proves the repository path from the frozen project
        // base; it never invokes Git. A non-symlink marker is enough for path validation.
        fs::write(project.join(".git"), b"gitdir: disposable fixture\n")
            .expect("write disposable .git marker");
        set_mode(&project.join(".git"), 0o600);
        let source_id = stores.canonical_source_id();
        let binding_id = "bnd_ws_readonly_01";
        let thread_uuid = "0196ed00-0000-7000-8000-000000000101";

        let plan_store = PlanStore::open(&stores.plans).expect("open PlanStore for fixture setup");
        let draft = plan_store
            .change_at(
                0,
                PlanChange::SaveDraft {
                    plan_id: "plan_ws_01".to_string(),
                    binding_id: binding_id.to_string(),
                    profile_id: "profile-main".to_string(),
                    profile_revision: 1,
                    summary: "Plan özeti: salt okunur çalışma alanı denetimi".to_string(),
                    tasks: vec![PlanTask {
                        id: "task-1".to_string(),
                        title: "Verify snapshot".to_string(),
                        instruction: "DO_NOT_LEAK_PROVIDER_INSTRUCTION_SENTINEL".to_string(),
                        role: WorkflowRole::Coder,
                        difficulty: Difficulty::Medium,
                        depends_on: Vec::new(),
                        allowed_write_paths: vec!["src/lib.rs".to_string()],
                    }],
                },
                1_700_000_100_000,
            )
            .expect("save draft");
        let published = plan_store
            .change_at(
                1,
                PlanChange::Publish {
                    plan_id: "plan_ws_01".to_string(),
                    revision: draft.revision,
                },
                1_700_000_100_500,
            )
            .expect("publish plan");
        drop(plan_store);
        // Remove `plans.lock` left by fixture setup so we prove the reader NEVER recreates it.
        let plans_lock = stores.plans.join("plans.lock");
        if plans_lock.exists() {
            fs::remove_file(&plans_lock).expect("remove fixture plans.lock");
        }

        let compiled_plan = compile_plan_revision(
            &published,
            &sample_registry_snapshot(published.profile_revision),
        )
        .expect("compile published plan revision");

        let turkish_brief = "Türkçe özet: güvenli çalışma alanı görünümü doğrulanmalı";
        let mut job = make_coworker_job(
            "job_ws_01",
            "req_ws_01",
            binding_id,
            thread_uuid,
            &project,
            turkish_brief,
            CoworkerJobPhase::AwaitingApproval,
        );

        let orchestrator_choice = sample_choice();
        let planning_policy = ExecutionPolicy {
            schema_version: EXECUTION_POLICY_SCHEMA_VERSION,
            policy_id: "pol_plan_ws_01".to_string(),
            allow_rules: vec![PolicyAllowRule {
                tool_id: orchestrator_choice.tool_id.clone(),
                model_id: orchestrator_choice.model_id.clone(),
                efforts: vec!["max".to_string()],
                allow_no_effort: false,
                roles: vec![WorkflowRole::Architect, WorkflowRole::Orchestrator],
            }],
        };
        let policy_digest = planning_policy.digest().expect("planning policy digest");
        let output_digest = sha256_hex(b"ws-readonly-orchestrator-output-v1");
        let reservation = PlanningCallReservation {
            reservation_id: "prs_ws_01".to_string(),
            request_key: "req_plan_ws_01".to_string(),
            role: WorkflowRole::Orchestrator,
            difficulty: Some(Difficulty::Medium),
            selected_choice: orchestrator_choice.clone(),
            context_digest: sha256_hex(b"ws-readonly-orchestrator-context-v1"),
            call_project_base: Some(job.work_brief.project_base.clone()),
            status: PlanningReservationStatus::Completed,
            reserved_at_ms: 1_700_000_100_100,
            updated_at_ms: 1_700_000_101_000,
            run_id: Some("run_plan_ws_01".to_string()),
            report_artifact_id: Some("art_plan_ws_01".to_string()),
            output_digest: Some(output_digest.clone()),
            diagnostic: None,
        };
        let mut grant = PlanningAdviceGrant {
            grant_id: String::new(),
            create_request_key: "req_grant_ws_01".to_string(),
            binding_id: binding_id.to_string(),
            thread_uuid: thread_uuid.to_string(),
            project_base: job.work_brief.project_base.clone(),
            profile_id: published.profile_id.clone(),
            registry_revision: published.profile_revision,
            policy: planning_policy,
            policy_digest: policy_digest.clone(),
            capabilities: PlanningReadOnlyCapabilities::strict_read_only(),
            budget: PlanningCallBudget {
                max_total_calls: 4,
                max_orchestrator_calls: 2,
                max_architect_calls: 2,
                max_timeout_ms_per_call: 30_000,
                max_output_bytes_per_call: 65_536,
            },
            usage: PlanningGrantUsage {
                reserved_total_calls: 1,
                completed_calls: 1,
                failed_calls: 0,
                unknown_effect_calls: 0,
                refused_before_effect_calls: 0,
                reserved_orchestrator_calls: 1,
                reserved_architect_calls: 0,
            },
            status: PlanningGrantStatus::Active,
            created_at_ms: 1_700_000_099_000,
            expires_at_ms: 1_800_000_000_000,
            revoked_at_ms: None,
            revoked_reason: None,
            operator_attested: true,
            native_per_call_identity_verified: false,
            scoped_profile_dependency_proof: None,
            reservations: vec![reservation.clone()],
        };
        grant.grant_id = grant.compute_expected_grant_id();
        grant.validate().expect("valid planning grant");

        job.planning_result = Some(PlanningResultRef {
            grant_id: grant.grant_id.clone(),
            reservation_id: reservation.reservation_id.clone(),
            request_key: reservation.request_key.clone(),
            run_id: "run_plan_ws_01".to_string(),
            report_artifact_id: "art_plan_ws_01".to_string(),
            output_digest,
            work_brief_digest: job.work_brief_digest.clone(),
            project_base: job.work_brief.project_base.clone(),
            profile_id: published.profile_id.clone(),
            registry_revision: published.profile_revision,
            policy_digest,
            selected_choice: orchestrator_choice,
            plan_id: published.plan_id.clone(),
            plan_revision: published.revision,
            plan_digest: compiled_plan.plan_digest,
            plan_status: published.status,
            task_interfaces: BTreeMap::new(),
            architect_advice_ids: Vec::new(),
            resolved_open_questions: Vec::new(),
            deferred_proposals: Vec::new(),
            recorded_at_ms: 1_700_000_101_000,
        });
        job.holds.push(WorkflowHoldRecord {
            hold_id: "hld_ws_01".to_string(),
            request_key: "req_hold_ws_01".to_string(),
            reason: WorkflowHoldReason::ConversationClarificationPending,
            detail: "Kullanıcı onayı bekleniyor.".to_string(),
            directly_affected_task_ids: Vec::new(),
            affected_write_paths: Vec::new(),
            affected_interfaces: Vec::new(),
            holds_entire_job: true,
            active: true,
            created_at_job_revision: 1,
            resolved_at_job_revision: None,
            resolution_note: None,
        });
        let ledger = CoworkerBindingLedger {
            schema_version: COWORKER_WORKFLOW_SCHEMA_VERSION,
            binding_id: binding_id.to_string(),
            thread_uuid: Some(thread_uuid.to_string()),
            ledger_revision: 1,
            planning_grants: vec![grant],
            architect_advice: Vec::new(),
            jobs: vec![job],
            admission_markers: BTreeMap::new(),
            external_resolutions: Vec::new(),
        };
        ledger.validate(binding_id).expect("valid ledger");
        write_coworker_ledger(&stores.plans, &ledger);

        let now_ms = current_observation_time_ms();
        let sample_obs_ms = now_ms - 1_500;
        let sample_succ_ms = now_ms - 1_600;
        let chat_identity =
            WorkspaceChatIdentity::new(&source_id, binding_id, thread_uuid, &path_text(&project))
                .expect("valid chat identity");
        let sample = make_native_sample(
            chat_identity.clone(),
            "epoch_ws_01",
            SampleTiming {
                sequence: 7,
                observed_at_ms: sample_obs_ms,
                last_success_at_ms: sample_succ_ms,
            },
            WorkspaceAvailabilityState::Available,
            WorkspaceActivityState::Idle,
            WorkspaceConfiguredSelection::verified(Some("gpt-6-astra"), Some("high")),
            Some("diagnostic_never_used_as_title"),
        );
        write_workspace_native_sample_sidecar(&stores.state, &sample)
            .expect("write native sample sidecar");
        // Remove writer lockfile from fixture setup to prove reader never creates lockfiles.
        let sample_lock = stores
            .state
            .join("native-chat-samples")
            .join("native-chat-samples.lock");
        if sample_lock.exists() {
            fs::remove_file(&sample_lock).expect("remove fixture sample lock");
        }

        let before = snapshot_tree_fingerprints(tree.path());

        let service = ObservationService::new(stores.config(&app_data));
        let snap1 = service
            .workspace_snapshot(None)
            .expect("workspace_snapshot 1");
        let snap2 = service
            .workspace_snapshot(None)
            .expect("workspace_snapshot 2");

        let after = snapshot_tree_fingerprints(tree.path());
        assert_eq!(
            before, after,
            "workspace_snapshot must never create directories/locks/WAL or mutate file timestamps"
        );
        assert!(!stores.plans.join("plans.lock").exists());
        assert!(!stores.authority.join("authority.lock").exists());
        assert!(!sample_lock.exists());

        assert_eq!(snap1.native_samples.len(), 1);
        assert_eq!(snap1.native_samples[0].observed_at_ms, Some(sample_obs_ms));
        assert_eq!(
            snap1.native_samples[0].last_success_at_ms,
            Some(sample_succ_ms)
        );
        assert_eq!(snap2.native_samples[0].observed_at_ms, Some(sample_obs_ms));
        assert_eq!(
            snap2.native_samples[0].last_success_at_ms,
            Some(sample_succ_ms)
        );
        assert!(snap2.generated_at_ms >= snap1.generated_at_ms);

        // Native live chat state (`Idle`) remains independent from job attention (`NeedsUser`).
        assert_eq!(snap1.chats.len(), 1);
        assert_eq!(snap1.chats[0].identity, chat_identity);
        assert_eq!(
            snap1.chats[0].availability,
            WorkspaceAvailabilityState::Available
        );
        assert_eq!(snap1.chats[0].activity, WorkspaceActivityState::Idle);
        assert_eq!(snap1.chats[0].active_job_count, 1);
        assert_eq!(snap1.chats[0].attention_count, 1);
        assert!(
            !snap1.chats[0]
                .configured_selection
                .counts_as_runtime_telemetry
        );
        assert_eq!(snap1.chats[0].thread_label, "Codex chat");

        // Safe Messages: deterministic item_ids across refreshes, preserves Turkish text, never leaks instructions.
        assert!(!snap1.messages.requires_transcript);
        assert!(!snap1.messages.allows_synthetic_user_messages);
        assert_eq!(snap1.messages, snap2.messages);
        assert!(snap1.messages.items.iter().any(|m| m.source_kind
            == WorkspaceMessageSourceKind::WorkBriefSummary
            && m.summary == turkish_brief
            && m.scope.chat_identity.as_ref() == Some(&chat_identity)));
        assert!(snap1
            .messages
            .items
            .iter()
            .any(|m| m.source_kind == WorkspaceMessageSourceKind::PlanSummary
                && m.summary == "Plan özeti: salt okunur çalışma alanı denetimi"));
        assert!(
            snap1.messages.items.iter().all(|m| !m
                .summary
                .contains("DO_NOT_LEAK_PROVIDER_INSTRUCTION_SENTINEL")),
            "task instruction prompts must never enter Messages"
        );

        // Record a real external resolution receipt through the store-backed service, then verify
        // workspace, ObservationJob, ChatJobStats, and Messages all consume the same result.
        let external_service = ExternalResolutionService::new(
            &stores.plans,
            &stores.authority,
            &stores.registry,
            Some(&stores.sessions),
        )
        .expect("open external resolution service");
        let request = RecordExternalResolutionRequest {
            binding_id: binding_id.to_string(),
            thread_uuid: thread_uuid.to_string(),
            canonical_repo_root: project.clone(),
            target: ExternalResolutionTarget::Job {
                job_id: "job_ws_01".to_string(),
            },
            scope: ExternalResolutionScope::FullJob,
            expected_ledger_revision: Some(1),
            expected_job_revision: Some(1),
            expected_runtime_revision: None,
            request_key: "req_ws_external_01".to_string(),
            created_at_ms: 1_700_000_200_000,
            explanation: "Resolved externally by the workspace fixture operator.".to_string(),
            evidence_refs: vec![ExternalResolutionEvidenceRef::ArtifactRef {
                reference: "issue-ws-42".to_string(),
            }],
        };
        let preview = external_service
            .preview(&request)
            .expect("preview external resolution");
        let receipt = external_service
            .record(
                &request,
                &ExternalResolutionConfirmation {
                    trusted_local_attested: true,
                    thread_uuid: preview.thread_uuid.clone(),
                    preview_digest: preview.preview_digest.clone(),
                },
            )
            .expect("record external resolution");
        let after_record = snapshot_tree_fingerprints(tree.path());
        let snap_ext = service
            .workspace_snapshot(None)
            .expect("workspace_snapshot after external resolution");
        let after_read = snapshot_tree_fingerprints(tree.path());
        assert_eq!(
            after_record, after_read,
            "store-backed workspace reads must not write after a real receipt record"
        );

        let resolved_history = snap_ext
            .job_histories
            .iter()
            .find(|history| history.job.job_id == "job_ws_01")
            .expect("resolved job history");
        assert_eq!(resolved_history.external_resolutions.len(), 1);
        let resolution = &resolved_history.external_resolutions[0];
        assert_eq!(resolution.receipt_id, receipt.receipt_id);
        assert_eq!(
            resolution.applicability,
            threadlane_core::observation::WorkspaceExternalResolutionApplicability::Applicable
        );
        assert_eq!(
            resolution.scope,
            threadlane_core::observation::WorkspaceExternalResolutionScope::Job
        );
        assert_eq!(
            resolution.outcome,
            threadlane_core::observation::WorkspaceExternalResolutionOutcome::ResolvedExternally
        );
        assert!(!resolution.covered_attention.is_empty());
        assert!(resolved_history.current_attention.is_none());
        assert_eq!(
            resolved_history.job.phase.as_deref(),
            Some("awaiting_approval"),
            "stored phase remains unchanged"
        );
        assert_eq!(
            resolved_history.job.state,
            ObservationJobState::Unknown,
            "external resolution is a logical outcome, not Completed"
        );
        assert_eq!(resolved_history.job.execution_status, "resolved_externally");
        assert_eq!(
            resolved_history.acceptance_proof.status,
            WorkspaceAcceptanceStatus::Unknown
        );
        assert_eq!(snap_ext.chats[0].attention_count, 0);
        assert!(snap_ext.observation.jobs.iter().any(|job| {
            job.id == "job_ws_01"
                && job.state == ObservationJobState::Unknown
                && job.execution_status == "resolved_externally"
        }));
        assert!(snap_ext.messages.items.iter().any(|message| {
            message.source_record_id == receipt.receipt_id
                && message.scope.job_id.as_deref() == Some("job_ws_01")
                && message.summary == resolution.summary
        }));
        assert!(
            snap_ext
                .messages
                .items
                .iter()
                .any(|message| message.summary == turkish_brief),
            "unrelated safe Messages rows stay visible after external resolution"
        );
    }

    #[test]
    fn workspace_snapshot_includes_verified_jobless_native_chat_and_preserves_stored_label() {
        let tree = TestTree::new("jobless-chat");
        let stores = TestStores::new(&tree, "stores");
        let app_data = tree.dir("app-data");
        let project_labeled = tree.dir("repo-alpha");
        let project_fallback = tree.dir("repo-beta");
        let source_id = stores.canonical_source_id();

        let binding_labeled = "bnd_jobless_labeled";
        let thread_labeled = "0196ed00-0000-7000-8000-000000000201";
        let mut core = Core::open(stores.state.join("state.db")).expect("open Core");
        let created = core
            .create_binding(thread_labeled, "Stored Native Thread Title")
            .expect("create binding");
        drop(core);

        let now_ms = current_observation_time_ms();
        let id_labeled = WorkspaceChatIdentity::new(
            &source_id,
            &created.binding_id,
            thread_labeled,
            &path_text(&project_labeled),
        )
        .expect("chat identity 1");
        let id_fallback = WorkspaceChatIdentity::new(
            &source_id,
            binding_labeled,
            "0196ed00-0000-7000-8000-000000000202",
            &path_text(&project_fallback),
        )
        .expect("chat identity 2");

        write_workspace_native_sample_sidecar(
            &stores.state,
            &make_native_sample(
                id_labeled.clone(),
                "epoch_jl_1",
                SampleTiming {
                    sequence: 1,
                    observed_at_ms: now_ms - 500,
                    last_success_at_ms: now_ms - 500,
                },
                WorkspaceAvailabilityState::Available,
                WorkspaceActivityState::Working,
                WorkspaceConfiguredSelection::verified(Some("gpt-6-astra"), Some("high")),
                Some("Diagnostic text must not become title"),
            ),
        )
        .expect("write sample 1");

        write_workspace_native_sample_sidecar(
            &stores.state,
            &make_native_sample(
                id_fallback.clone(),
                "epoch_jl_2",
                SampleTiming {
                    sequence: 1,
                    observed_at_ms: now_ms - 400,
                    last_success_at_ms: now_ms - 400,
                },
                WorkspaceAvailabilityState::Disconnected,
                WorkspaceActivityState::Working,
                WorkspaceConfiguredSelection::verified(Some("gpt-6-astra"), Some("high")),
                Some("Disconnected socket diagnostic"),
            ),
        )
        .expect("write sample 2");

        let service = ObservationService::new(stores.config(&app_data));
        let snap = service
            .workspace_snapshot(None)
            .expect("workspace_snapshot");

        assert!(snap.job_histories.is_empty());
        assert_eq!(snap.chats.len(), 2);

        let chat_labeled = snap
            .chats
            .iter()
            .find(|c| c.identity == id_labeled)
            .expect("labeled jobless chat");
        assert_eq!(chat_labeled.thread_label, "Stored Native Thread Title");
        assert_eq!(chat_labeled.project_label, "repo-alpha");
        assert_eq!(
            chat_labeled.availability,
            WorkspaceAvailabilityState::Available
        );
        assert_eq!(chat_labeled.activity, WorkspaceActivityState::Working);
        assert_eq!(chat_labeled.active_job_count, 0);
        assert_eq!(chat_labeled.attention_count, 0);
        assert_eq!(
            chat_labeled.configured_selection.evidence,
            WorkspaceSelectionEvidence::VerifiedConfiguration
        );
        assert!(
            !chat_labeled
                .configured_selection
                .counts_as_runtime_telemetry
        );

        let chat_fallback = snap
            .chats
            .iter()
            .find(|c| c.identity == id_fallback)
            .expect("fallback jobless chat");
        assert_eq!(chat_fallback.thread_label, "Codex chat");
        assert_eq!(
            chat_fallback.availability,
            WorkspaceAvailabilityState::Disconnected
        );
        assert_eq!(chat_fallback.activity, WorkspaceActivityState::Unknown);
        assert_eq!(
            chat_fallback.configured_selection.evidence,
            WorkspaceSelectionEvidence::Unavailable
        );
    }

    #[test]
    fn workspace_snapshot_prefers_verified_native_title_and_keeps_repeated_renames_isolated() {
        let tree = TestTree::new("native-title-cache");
        let stores = TestStores::new(&tree, "stores");
        let app_data = tree.dir("app-data");
        let project = tree.dir("repo-title-cache");
        let foreign_project = tree.dir("repo-title-foreign");
        let source_id = stores.canonical_source_id();
        let thread_uuid = "0196ed00-0000-7000-8000-0000000002a1";
        let foreign_thread_uuid = "0196ed00-0000-7000-8000-0000000002a2";

        let mut core = Core::open(stores.state.join("state.db")).expect("open Core");
        let binding = core
            .create_binding(thread_uuid, "Threadlane development")
            .expect("create stale-alias binding");
        let foreign_binding = core
            .create_binding(foreign_thread_uuid, "Foreign Chat Alias")
            .expect("create foreign binding");
        let item = core
            .create_backlog_item(
                &binding.binding_id,
                "create-title-item",
                threadlane_core::NewBacklogItem {
                    title: "Stable backlog item".to_string(),
                    acceptance_condition: "Title renames leave this item Done".to_string(),
                    delivery_description: "Keep the durable backlog item stable".to_string(),
                    kind: threadlane_core::BacklogItemKind::Coworker,
                },
                1_000,
            )
            .expect("create stable backlog item");
        let started = core
            .start_backlog_item(
                &binding.binding_id,
                "start-title-item",
                &item.item_id,
                item.revision,
                1_010,
            )
            .expect("start stable backlog item");
        let done = core
            .complete_backlog_item(
                &binding.binding_id,
                "complete-title-item",
                &item.item_id,
                started.revision,
                "Checked the stable item",
                "Verified it remains Done",
                1_020,
            )
            .expect("complete stable backlog item");
        assert_eq!(done.status, threadlane_core::BacklogStatus::Done);
        drop(core);

        let identity = WorkspaceChatIdentity::new(
            &source_id,
            &binding.binding_id,
            thread_uuid,
            &path_text(&project),
        )
        .expect("chat identity");
        let foreign_identity = WorkspaceChatIdentity::new(
            &source_id,
            &foreign_binding.binding_id,
            foreign_thread_uuid,
            &path_text(&foreign_project),
        )
        .expect("foreign chat identity");

        let now_ms = current_observation_time_ms();
        let mut initial = make_native_sample(
            identity.clone(),
            "epoch_title_1",
            SampleTiming {
                sequence: 1,
                observed_at_ms: now_ms - 600,
                last_success_at_ms: now_ms - 600,
            },
            WorkspaceAvailabilityState::Available,
            WorkspaceActivityState::Working,
            WorkspaceConfiguredSelection::verified(Some("gpt-6-astra"), Some("high")),
            Some("Diagnostic text must not become a title"),
        );
        initial.thread_title = Some("Mainlane".to_string());
        let initial_write =
            write_workspace_native_sample_sidecar(&stores.state, &initial).expect("write initial");

        let mut foreign = make_native_sample(
            foreign_identity.clone(),
            "epoch_foreign_1",
            SampleTiming {
                sequence: 1,
                observed_at_ms: now_ms - 550,
                last_success_at_ms: now_ms - 550,
            },
            WorkspaceAvailabilityState::Available,
            WorkspaceActivityState::Idle,
            WorkspaceConfiguredSelection::verified(Some("gpt-6-astra"), Some("high")),
            None,
        );
        foreign.thread_title = Some("Foreign Chat Title".to_string());
        write_workspace_native_sample_sidecar(&stores.state, &foreign)
            .expect("write foreign-title sample");

        // A sample under a different observation source must never contribute a title to this
        // source's exact chat, even if binding/thread/project happen to match.
        let foreign_source_identity = WorkspaceChatIdentity::new(
            "src_9999999999999999999999999999999999999999999999999999999999999999",
            &binding.binding_id,
            thread_uuid,
            &path_text(&project),
        )
        .expect("foreign-source chat identity");
        let mut foreign_source = make_native_sample(
            foreign_source_identity,
            "epoch_foreign_source_1",
            SampleTiming {
                sequence: 1,
                observed_at_ms: now_ms - 525,
                last_success_at_ms: now_ms - 525,
            },
            WorkspaceAvailabilityState::Available,
            WorkspaceActivityState::Working,
            WorkspaceConfiguredSelection::unavailable(),
            None,
        );
        foreign_source.thread_title = Some("Foreign Source Title".to_string());
        write_workspace_native_sample_sidecar(&stores.state, &foreign_source)
            .expect("write foreign-source-title sample");

        let service = ObservationService::new(stores.config(&app_data));
        let snap_initial = service.workspace_snapshot(None).expect("initial snapshot");
        let chat_initial = snap_initial
            .chats
            .iter()
            .find(|chat| chat.identity == identity)
            .expect("initial chat");
        assert_eq!(
            chat_initial.thread_label, "Mainlane",
            "a verified native title must win over the stale Core binding alias"
        );
        let sample_initial = snap_initial
            .native_samples
            .iter()
            .find(|sample| sample.chat_identity == identity)
            .expect("initial native sample");
        assert_eq!(sample_initial.thread_title.as_deref(), Some("Mainlane"));
        let foreign_chat = snap_initial
            .chats
            .iter()
            .find(|chat| chat.identity == foreign_identity)
            .expect("foreign chat");
        assert_eq!(foreign_chat.thread_label, "Foreign Chat Title");
        assert_ne!(chat_initial.thread_label, foreign_chat.thread_label);
        assert_eq!(snap_initial.chats.len(), 2);
        assert!(snap_initial
            .chats
            .iter()
            .all(|chat| chat.thread_label != "Foreign Source Title"));
        let canonical_key = identity.canonical_key();
        assert!(canonical_key.is_some());
        let chat_work = snap_initial
            .chat_work
            .iter()
            .find(|work| work.identity == identity)
            .expect("chat work");
        assert_eq!(chat_work.items.len(), 1);
        assert_eq!(chat_work.items[0].item_id, item.item_id);
        assert_eq!(
            chat_work.items[0].status,
            threadlane_core::BacklogStatus::Done
        );

        // A second verified rename on the same chat identity updates the label without changing
        // identity, backlog item IDs, or the durable Done status.
        let mut renamed = make_native_sample(
            identity.clone(),
            "epoch_title_1",
            SampleTiming {
                sequence: 2,
                observed_at_ms: now_ms - 400,
                last_success_at_ms: now_ms - 400,
            },
            WorkspaceAvailabilityState::Available,
            WorkspaceActivityState::Idle,
            WorkspaceConfiguredSelection::verified(Some("gpt-6-astra"), Some("high")),
            None,
        );
        renamed.thread_title = Some("Mainlane Renamed".to_string());
        write_workspace_native_sample_sidecar(&stores.state, &renamed).expect("write rename");
        let snap_renamed = service.workspace_snapshot(None).expect("renamed snapshot");
        let chat_renamed = snap_renamed
            .chats
            .iter()
            .find(|chat| chat.identity == identity)
            .expect("renamed chat");
        assert_eq!(chat_renamed.thread_label, "Mainlane Renamed");
        assert_eq!(chat_renamed.identity.canonical_key(), canonical_key);
        let work_renamed = snap_renamed
            .chat_work
            .iter()
            .find(|work| work.identity == identity)
            .expect("renamed chat work");
        assert_eq!(work_renamed.items.len(), 1);
        assert_eq!(work_renamed.items[0].item_id, item.item_id);
        assert_eq!(
            work_renamed.items[0].status,
            threadlane_core::BacklogStatus::Done
        );

        // A transient disconnected observation keeps the last verified display title while
        // live availability and activity degrade exactly as before.
        let disconnected = make_native_sample(
            identity.clone(),
            "epoch_title_1",
            SampleTiming {
                sequence: 3,
                observed_at_ms: now_ms - 200,
                last_success_at_ms: now_ms - 200,
            },
            WorkspaceAvailabilityState::Disconnected,
            WorkspaceActivityState::Working,
            WorkspaceConfiguredSelection::verified(Some("gpt-6-astra"), Some("high")),
            Some("Disconnected transport"),
        );
        assert_eq!(disconnected.thread_title, None);
        write_workspace_native_sample_sidecar(&stores.state, &disconnected)
            .expect("write disconnected sample");
        let snap_disconnected = service
            .workspace_snapshot(None)
            .expect("disconnected snapshot");
        let chat_disconnected = snap_disconnected
            .chats
            .iter()
            .find(|chat| chat.identity == identity)
            .expect("disconnected chat");
        assert_eq!(chat_disconnected.thread_label, "Mainlane Renamed");
        assert_eq!(
            chat_disconnected.availability,
            WorkspaceAvailabilityState::Disconnected
        );
        assert_eq!(chat_disconnected.activity, WorkspaceActivityState::Unknown);
        let work_disconnected = snap_disconnected
            .chat_work
            .iter()
            .find(|work| work.identity == identity)
            .expect("disconnected chat work");
        assert_eq!(work_disconnected.items[0].item_id, item.item_id);
        assert_eq!(
            work_disconnected.items[0].status,
            threadlane_core::BacklogStatus::Done
        );

        // Out-of-order same-epoch and older-epoch samples must never resurrect the old alias.
        let mut regressed = make_native_sample(
            identity.clone(),
            "epoch_title_1",
            SampleTiming {
                sequence: 1,
                observed_at_ms: now_ms - 100,
                last_success_at_ms: now_ms - 100,
            },
            WorkspaceAvailabilityState::Available,
            WorkspaceActivityState::Working,
            WorkspaceConfiguredSelection::unavailable(),
            None,
        );
        regressed.thread_title = Some("Threadlane development".to_string());
        let regressed_bytes =
            serialize_workspace_native_sample_sidecar(&regressed).expect("serialize regressed");
        fs::write(&initial_write.path, &regressed_bytes).expect("overwrite with regressed sample");
        set_mode(&initial_write.path, 0o600);

        let snap_regressed = service
            .workspace_snapshot(None)
            .expect("regressed snapshot");
        let chat_regressed = snap_regressed
            .chats
            .iter()
            .find(|chat| chat.identity == identity)
            .expect("regressed chat");
        assert_eq!(chat_regressed.thread_label, "Mainlane Renamed");
        let retained_regressed = snap_regressed
            .native_samples
            .iter()
            .find(|sample| sample.chat_identity == identity)
            .expect("retained sample");
        assert_eq!(retained_regressed.sequence, 3);
        assert!(snap_regressed
            .observation
            .warnings
            .iter()
            .any(|warning| warning.contains("regressed native chat sample")));

        let mut stale_epoch = make_native_sample(
            identity.clone(),
            "epoch_title_0",
            SampleTiming {
                sequence: 9,
                observed_at_ms: now_ms - 2_000,
                last_success_at_ms: now_ms - 2_000,
            },
            WorkspaceAvailabilityState::Available,
            WorkspaceActivityState::Working,
            WorkspaceConfiguredSelection::unavailable(),
            None,
        );
        stale_epoch.thread_title = Some("Original Local".to_string());
        let stale_epoch_bytes =
            serialize_workspace_native_sample_sidecar(&stale_epoch).expect("serialize old epoch");
        fs::write(&initial_write.path, &stale_epoch_bytes).expect("overwrite with old epoch");
        set_mode(&initial_write.path, 0o600);

        let snap_old_epoch = service
            .workspace_snapshot(None)
            .expect("old epoch snapshot");
        let chat_old_epoch = snap_old_epoch
            .chats
            .iter()
            .find(|chat| chat.identity == identity)
            .expect("old-epoch chat");
        assert_eq!(chat_old_epoch.thread_label, "Mainlane Renamed");
        assert_eq!(
            snap_old_epoch
                .native_samples
                .iter()
                .find(|sample| sample.chat_identity == identity)
                .expect("retained old-epoch sample")
                .producer_epoch,
            "epoch_title_1"
        );
    }

    #[test]
    fn workspace_snapshot_orders_verified_titles_by_accepted_fresh_samples() {
        let tree = TestTree::new("native-title-ordering");
        let stores = TestStores::new(&tree, "stores");
        let app_data = tree.dir("app-data");
        let project = tree.dir("repo-title-ordering");
        let aged_project = tree.dir("repo-title-aged");
        let source_id = stores.canonical_source_id();
        let thread_uuid = "0196ed00-0000-7000-8000-0000000002b1";

        let mut core = Core::open(stores.state.join("state.db")).expect("open Core");
        let binding = core
            .create_binding(thread_uuid, "Stored Alias")
            .expect("create binding");
        drop(core);

        let identity = WorkspaceChatIdentity::new(
            &source_id,
            &binding.binding_id,
            thread_uuid,
            &path_text(&project),
        )
        .expect("ordered chat identity");
        let aged_identity = WorkspaceChatIdentity::new(
            &source_id,
            "bnd_title_aged",
            "0196ed00-0000-7000-8000-0000000002b2",
            &path_text(&aged_project),
        )
        .expect("aged chat identity");

        let now_ms = current_observation_time_ms();
        let initial_observed_at_ms = now_ms - 900;
        let mut initial = make_native_sample(
            identity.clone(),
            "epoch_title_b",
            SampleTiming {
                sequence: 1,
                observed_at_ms: initial_observed_at_ms,
                last_success_at_ms: initial_observed_at_ms,
            },
            WorkspaceAvailabilityState::Available,
            WorkspaceActivityState::Working,
            WorkspaceConfiguredSelection::verified(Some("gpt-6-astra"), Some("high")),
            None,
        );
        initial.thread_title = Some("Title B".to_string());
        let sample_path = write_workspace_native_sample_sidecar(&stores.state, &initial)
            .expect("write initial title");

        let aged_observed_at_ms = now_ms - 25_000;
        let mut aged = make_native_sample(
            aged_identity.clone(),
            "epoch_title_aged",
            SampleTiming {
                sequence: 1,
                observed_at_ms: aged_observed_at_ms,
                last_success_at_ms: aged_observed_at_ms,
            },
            WorkspaceAvailabilityState::Available,
            WorkspaceActivityState::Working,
            WorkspaceConfiguredSelection::verified(Some("gpt-6-astra"), Some("high")),
            None,
        );
        aged.thread_title = Some("Aged Title".to_string());
        write_workspace_native_sample_sidecar(&stores.state, &aged).expect("write aged title");

        let service = ObservationService::new(stores.config(&app_data));

        let snap_initial = service.workspace_snapshot(None).expect("initial snapshot");
        let chat_initial = snap_initial
            .chats
            .iter()
            .find(|chat| chat.identity == identity)
            .expect("initial ordered chat");
        assert_eq!(chat_initial.thread_label, "Title B");
        assert_eq!(
            chat_initial.availability,
            WorkspaceAvailabilityState::Available
        );
        assert_eq!(chat_initial.activity, WorkspaceActivityState::Working);
        let aged_chat = snap_initial
            .chats
            .iter()
            .find(|chat| chat.identity == aged_identity)
            .expect("aged chat");
        assert_eq!(
            aged_chat.thread_label, "Codex chat",
            "a raw `available` sample older than the staleness threshold must not become a title"
        );
        assert_eq!(aged_chat.availability, WorkspaceAvailabilityState::Stale);
        assert_eq!(aged_chat.activity, WorkspaceActivityState::Unknown);

        let overwrite = |sample: &WorkspaceNativeSample| {
            let bytes =
                serialize_workspace_native_sample_sidecar(sample).expect("serialize title sample");
            fs::write(&sample_path.path, &bytes).expect("overwrite title sidecar");
            set_mode(&sample_path.path, 0o600);
        };

        // Core accepts an equal-time new producer epoch, but the title-order guard requires a
        // strictly newer observation time across epochs and must keep the accepted title.
        let mut equal_time_new_epoch = make_native_sample(
            identity.clone(),
            "epoch_title_a",
            SampleTiming {
                sequence: 1,
                observed_at_ms: initial_observed_at_ms,
                last_success_at_ms: initial_observed_at_ms,
            },
            WorkspaceAvailabilityState::Available,
            WorkspaceActivityState::Idle,
            WorkspaceConfiguredSelection::unavailable(),
            None,
        );
        equal_time_new_epoch.thread_title = Some("Title A".to_string());
        overwrite(&equal_time_new_epoch);
        let snap_equal_time_a = service
            .workspace_snapshot(None)
            .expect("equal-time new-epoch snapshot");
        let equal_time_sample = snap_equal_time_a
            .native_samples
            .iter()
            .find(|sample| sample.chat_identity == identity)
            .expect("accepted equal-time sample");
        assert_eq!(
            equal_time_sample.producer_epoch, "epoch_title_a",
            "the sample cache must accept the equal-time new epoch before the title guard rejects it"
        );
        assert_eq!(equal_time_sample.thread_title.as_deref(), Some("Title A"));
        let chat_equal_time_a = snap_equal_time_a
            .chats
            .iter()
            .find(|chat| chat.identity == identity)
            .expect("equal-time title chat");
        assert_eq!(chat_equal_time_a.thread_label, "Title B");
        assert_ne!(chat_equal_time_a.thread_label, "Title A");

        // An equal-time new-epoch blank title must not erase the ordered accepted title.
        let equal_time_blank = make_native_sample(
            identity.clone(),
            "epoch_title_blank_equal",
            SampleTiming {
                sequence: 1,
                observed_at_ms: initial_observed_at_ms,
                last_success_at_ms: initial_observed_at_ms,
            },
            WorkspaceAvailabilityState::Available,
            WorkspaceActivityState::Idle,
            WorkspaceConfiguredSelection::unavailable(),
            None,
        );
        overwrite(&equal_time_blank);
        let snap_equal_time_blank = service
            .workspace_snapshot(None)
            .expect("equal-time blank snapshot");
        assert_eq!(
            snap_equal_time_blank
                .native_samples
                .iter()
                .find(|sample| sample.chat_identity == identity)
                .expect("accepted equal-time blank sample")
                .producer_epoch,
            "epoch_title_blank_equal"
        );
        let chat_equal_time_blank = snap_equal_time_blank
            .chats
            .iter()
            .find(|chat| chat.identity == identity)
            .expect("equal-time blank chat");
        assert_eq!(chat_equal_time_blank.thread_label, "Title B");

        // A previously accepted title survives a stale observation while activity degrades and
        // the stale sample's own raw title is never displayed.
        let stale_observed_at_ms = initial_observed_at_ms + 100;
        let mut stale = make_native_sample(
            identity.clone(),
            "epoch_title_stale",
            SampleTiming {
                sequence: 1,
                observed_at_ms: stale_observed_at_ms,
                last_success_at_ms: now_ms - 25_000,
            },
            WorkspaceAvailabilityState::Available,
            WorkspaceActivityState::Working,
            WorkspaceConfiguredSelection::verified(Some("gpt-6-astra"), Some("high")),
            None,
        );
        stale.thread_title = Some("Stale Rename".to_string());
        overwrite(&stale);
        let snap_stale = service.workspace_snapshot(None).expect("stale snapshot");
        let stale_chat = snap_stale
            .chats
            .iter()
            .find(|chat| chat.identity == identity)
            .expect("stale ordered chat");
        assert_eq!(stale_chat.thread_label, "Title B");
        assert_eq!(stale_chat.availability, WorkspaceAvailabilityState::Stale);
        assert_eq!(stale_chat.activity, WorkspaceActivityState::Unknown);
        assert_eq!(
            snap_stale
                .native_samples
                .iter()
                .find(|sample| sample.chat_identity == identity)
                .expect("stale raw sample")
                .thread_title
                .as_deref(),
            Some("Stale Rename"),
            "the raw stale title is present but must not be the display authority"
        );

        // A genuinely newer fresh observation is admitted and renames the chat.
        let rename_observed_at_ms = initial_observed_at_ms + 200;
        let mut renamed = make_native_sample(
            identity.clone(),
            "epoch_title_rename",
            SampleTiming {
                sequence: 1,
                observed_at_ms: rename_observed_at_ms,
                last_success_at_ms: rename_observed_at_ms,
            },
            WorkspaceAvailabilityState::Available,
            WorkspaceActivityState::Idle,
            WorkspaceConfiguredSelection::verified(Some("gpt-6-astra"), Some("high")),
            None,
        );
        renamed.thread_title = Some("Fresh Rename".to_string());
        overwrite(&renamed);
        let snap_renamed = service.workspace_snapshot(None).expect("rename snapshot");
        let chat_renamed = snap_renamed
            .chats
            .iter()
            .find(|chat| chat.identity == identity)
            .expect("renamed ordered chat");
        assert_eq!(chat_renamed.thread_label, "Fresh Rename");
        assert_eq!(
            chat_renamed.availability,
            WorkspaceAvailabilityState::Available
        );
        assert_eq!(chat_renamed.activity, WorkspaceActivityState::Idle);

        // A newer fresh blank title supersedes the rename and clears display to the stable legacy
        // fallback, leaving an ordered tombstone for older producers.
        let blank_observed_at_ms = initial_observed_at_ms + 300;
        let blank = make_native_sample(
            identity.clone(),
            "epoch_title_blank_newer",
            SampleTiming {
                sequence: 1,
                observed_at_ms: blank_observed_at_ms,
                last_success_at_ms: blank_observed_at_ms,
            },
            WorkspaceAvailabilityState::Available,
            WorkspaceActivityState::Working,
            WorkspaceConfiguredSelection::unavailable(),
            None,
        );
        overwrite(&blank);
        let snap_blank = service.workspace_snapshot(None).expect("blank snapshot");
        let chat_blank = snap_blank
            .chats
            .iter()
            .find(|chat| chat.identity == identity)
            .expect("blank ordered chat");
        assert_eq!(chat_blank.thread_label, "Stored Alias");
        assert_ne!(chat_blank.thread_label, "Fresh Rename");

        // An equal-time old producer reintroducing the previous title must not resurrect it.
        let mut resurrect = make_native_sample(
            identity.clone(),
            "epoch_title_resurrect",
            SampleTiming {
                sequence: 1,
                observed_at_ms: blank_observed_at_ms,
                last_success_at_ms: blank_observed_at_ms,
            },
            WorkspaceAvailabilityState::Available,
            WorkspaceActivityState::Idle,
            WorkspaceConfiguredSelection::unavailable(),
            None,
        );
        resurrect.thread_title = Some("Title B".to_string());
        overwrite(&resurrect);
        let snap_resurrect = service
            .workspace_snapshot(None)
            .expect("resurrection snapshot");
        assert_eq!(
            snap_resurrect
                .native_samples
                .iter()
                .find(|sample| sample.chat_identity == identity)
                .expect("accepted equal-time resurrection sample")
                .producer_epoch,
            "epoch_title_resurrect"
        );
        let chat_resurrect = snap_resurrect
            .chats
            .iter()
            .find(|chat| chat.identity == identity)
            .expect("resurrection chat");
        assert_eq!(chat_resurrect.thread_label, "Stored Alias");
        assert_ne!(chat_resurrect.thread_label, "Title B");
    }

    #[test]
    fn workspace_snapshot_projects_durable_chat_backlog_and_keeps_failure_out_of_attention() {
        let tree = TestTree::new("chat-work-backlog");
        let stores = TestStores::new(&tree, "stores");
        let app_data = tree.dir("app-data");
        let project = tree.dir("repo-chat-work");
        let thread_uuid = "0196ed00-0000-7000-8000-0000000005a1";
        let done_result_digest = "1".repeat(64);
        let done_delivery_digest = "2".repeat(64);

        let mut core = Core::open(stores.state.join("state.db")).expect("open Core");
        let binding = core
            .create_binding(thread_uuid, "Backlog Chat")
            .expect("create binding");
        let done_item = core
            .create_backlog_item(
                &binding.binding_id,
                "create-done-item",
                threadlane_core::NewBacklogItem {
                    title: "Ship the conversation stream".to_string(),
                    acceptance_condition: "The stream is checked".to_string(),
                    delivery_description: "Deliver the stream".to_string(),
                    kind: threadlane_core::BacklogItemKind::Worker,
                },
                1_000,
            )
            .expect("create done item");
        let done_execution = core
            .reserve_worker_backlog_execution_operator_attested(
                &binding.binding_id,
                "reserve-done-item",
                &done_item.item_id,
                1,
                threadlane_core::WorkerBacklogAuthority {
                    approval_id: "apr_done_chat_work".to_string(),
                    subject_digest: "a".repeat(64),
                    task_id: "tsk_done_chat_work".to_string(),
                    task_digest: "b".repeat(64),
                },
                1_010,
            )
            .expect("reserve done item");
        core.attach_worker_backlog_dispatch_receipt_operator_attested(
            &binding.binding_id,
            "attach-done-item",
            &done_item.item_id,
            &done_execution.execution_ref,
            2,
            threadlane_core::WorkerBacklogDispatchReceipt {
                session_binding_id: "sbx_done_chat_work".to_string(),
                run_id: "run_done_chat_work".to_string(),
                worker_id: "wrk_done_chat_work".to_string(),
                profile_id: "profile_done_chat_work".to_string(),
                execution_binding_digest: Some("c".repeat(64)),
            },
            1_020,
        )
        .expect("attach done receipt");
        core.record_worker_backlog_outcome_operator_attested(
            &binding.binding_id,
            "outcome-done-item",
            &done_item.item_id,
            &done_execution.execution_ref,
            3,
            threadlane_core::WorkerBacklogOutcomeReport {
                outcome: threadlane_core::WorkerBacklogOutcome::Success,
                note: "Verified success".to_string(),
                result_digest: Some(done_result_digest.clone()),
            },
            1_030,
        )
        .expect("record done success");
        core.complete_worker_backlog_item_operator_attested(
            &binding.binding_id,
            "complete-done-item",
            &done_item.item_id,
            4,
            threadlane_core::WorkerBacklogCompletion {
                execution_ref: done_execution.execution_ref.clone(),
                result_digest: done_result_digest,
                acceptance_note: "Checked and accepted".to_string(),
                acceptance_evidence: "Inspected the actual delivery".to_string(),
                delivery_digest: done_delivery_digest,
            },
            1_040,
        )
        .expect("complete done item");

        let failed_item = core
            .create_backlog_item(
                &binding.binding_id,
                "create-failed-item",
                threadlane_core::NewBacklogItem {
                    title: "Run a bounded attempt".to_string(),
                    acceptance_condition: "The attempt is reconciled".to_string(),
                    delivery_description: "Deliver a bounded attempt".to_string(),
                    kind: threadlane_core::BacklogItemKind::Worker,
                },
                1_100,
            )
            .expect("create failed item");
        let failed_execution = core
            .reserve_worker_backlog_execution_operator_attested(
                &binding.binding_id,
                "reserve-failed-item",
                &failed_item.item_id,
                1,
                threadlane_core::WorkerBacklogAuthority {
                    approval_id: "apr_failed_chat_work".to_string(),
                    subject_digest: "d".repeat(64),
                    task_id: "tsk_failed_chat_work".to_string(),
                    task_digest: "e".repeat(64),
                },
                1_110,
            )
            .expect("reserve failed item");
        core.attach_worker_backlog_dispatch_receipt_operator_attested(
            &binding.binding_id,
            "attach-failed-item",
            &failed_item.item_id,
            &failed_execution.execution_ref,
            2,
            threadlane_core::WorkerBacklogDispatchReceipt {
                session_binding_id: "sbx_failed_chat_work".to_string(),
                run_id: "run_failed_chat_work".to_string(),
                worker_id: "wrk_failed_chat_work".to_string(),
                profile_id: "profile_failed_chat_work".to_string(),
                execution_binding_digest: Some("f".repeat(64)),
            },
            1_120,
        )
        .expect("attach failed receipt");
        core.record_worker_backlog_outcome_operator_attested(
            &binding.binding_id,
            "outcome-failed-item",
            &failed_item.item_id,
            &failed_execution.execution_ref,
            3,
            threadlane_core::WorkerBacklogOutcomeReport {
                outcome: threadlane_core::WorkerBacklogOutcome::Failure,
                note: "The attempt failed".to_string(),
                result_digest: Some("9".repeat(64)),
            },
            1_130,
        )
        .expect("record failed outcome");
        drop(core);

        let source_id = stores.canonical_source_id();
        let identity = write_verified_chat_sample(
            &stores,
            &source_id,
            &binding.binding_id,
            thread_uuid,
            &project,
            "epoch_chat_work",
        );
        let service = ObservationService::new(stores.config(&app_data));
        let snap = service
            .workspace_snapshot(None)
            .expect("workspace snapshot");
        let work = snap
            .chat_work
            .iter()
            .find(|work| work.identity == identity)
            .expect("chat work projection");

        assert_eq!(work.availability, WorkspaceChatWorkAvailability::Available);
        assert_eq!(work.items.len(), 2);
        let done = work
            .items
            .iter()
            .find(|item| item.item_id == done_item.item_id)
            .expect("done item");
        assert_eq!(done.status, threadlane_core::BacklogStatus::Done);
        assert!(
            done.completion_note.is_some() && done.completion_evidence.is_some(),
            "Done is a committed completion, not a successful Worker outcome"
        );
        let failed = work
            .items
            .iter()
            .find(|item| item.item_id == failed_item.item_id)
            .expect("failed item");
        assert_eq!(failed.status, threadlane_core::BacklogStatus::Blocked);
        assert!(
            failed.current_execution_ref.is_some(),
            "failure evidence remains correlated to the actual attempt"
        );

        let sequences: Vec<u64> = work.events.iter().map(|event| event.sequence).collect();
        let mut sorted = sequences.clone();
        sorted.sort_unstable();
        assert_eq!(sequences, sorted);
        let done_outcome = work
            .events
            .iter()
            .find(|event| {
                event.item_id == done_item.item_id && event.action == "worker_outcome_recorded"
            })
            .expect("done outcome event");
        assert_eq!(
            done_outcome.outcome,
            Some(threadlane_core::WorkerBacklogOutcome::Success)
        );
        assert_eq!(done_outcome.status, threadlane_core::BacklogStatus::Doing);
        let failed_outcome = work
            .events
            .iter()
            .find(|event| {
                event.item_id == failed_item.item_id && event.action == "worker_outcome_recorded"
            })
            .expect("failed outcome event");
        assert_eq!(
            failed_outcome.outcome,
            Some(threadlane_core::WorkerBacklogOutcome::Failure)
        );
        assert!(
            work.worker_presence.is_empty(),
            "the synchronous snapshot never invents presence"
        );
        assert_eq!(work.worker_executions.len(), 2);
        assert!(
            work.worker_executions.iter().all(|execution| {
                execution.provider.is_none()
                    && execution.worker_status.is_none()
                    && execution.duration_ms.is_none()
            }),
            "the synchronous snapshot projects durable execution identity without host telemetry"
        );

        let chat = snap
            .chats
            .iter()
            .find(|chat| chat.identity == identity)
            .expect("verified chat summary");
        assert_eq!(chat.activity, WorkspaceActivityState::Idle);
        assert_eq!(
            chat.attention_count, 0,
            "a failed backlog item is not an attention request"
        );
        assert_eq!(
            chat.updated_at_ms,
            Some(1_130),
            "durable backlog activity, not the later native observation, must drive chat recency"
        );

        let regenerated = snap.regenerate_at(snap.generated_at_ms + 60_000);
        assert_eq!(
            regenerated.native_samples[0].observed_at_ms, snap.native_samples[0].observed_at_ms,
            "projection must not renew native sample timestamps"
        );
        let regenerated_work = regenerated
            .chat_work
            .iter()
            .find(|work| work.identity == identity)
            .expect("regenerated chat work");
        assert_eq!(
            regenerated_work
                .events
                .first()
                .map(|event| event.recorded_at_ms),
            work.events.first().map(|event| event.recorded_at_ms),
            "projection must not rewrite durable history timestamps"
        );
    }

    #[test]
    fn chat_summary_recency_ignores_durable_chat_work_from_another_identity() {
        let identity = WorkspaceChatIdentity::new(
            "src_recency_scope",
            "bnd_recency_scope",
            "0196ed00-0000-7000-8000-0000000007c1",
            "/tmp/threadlane-recency-scope",
        )
        .expect("scope identity");

        let item = |binding_id: &str, updated_at_ms: i64| threadlane_core::BacklogItem {
            item_id: "blg_recency_scope".to_string(),
            binding_id: binding_id.to_string(),
            revision: 1,
            title: "Durable recency scope item".to_string(),
            acceptance_condition: "The chat scope matches exactly".to_string(),
            delivery_description: "Prove durable recency scope isolation".to_string(),
            kind: threadlane_core::BacklogItemKind::Coworker,
            status: threadlane_core::BacklogStatus::Todo,
            blocked_reason: None,
            current_execution_ref: None,
            completion_note: None,
            completion_evidence: None,
            completed_at_ms: None,
            created_at_ms: updated_at_ms.saturating_sub(1),
            updated_at_ms,
        };
        let event = |recorded_at_ms: i64| WorkspaceBacklogEvent {
            event_id: "blg_recency_scope:1".to_string(),
            sequence: 1,
            item_id: "blg_recency_scope".to_string(),
            revision: 1,
            action: "created".to_string(),
            recorded_at_ms,
            title: "Durable recency scope item".to_string(),
            status: threadlane_core::BacklogStatus::Todo,
            execution_ref: None,
            outcome: None,
            note: None,
        };
        let work = |identity: WorkspaceChatIdentity, item_binding: &str| WorkspaceChatWork {
            identity,
            availability: WorkspaceChatWorkAvailability::Available,
            items: vec![item(item_binding, 9_000)],
            events: vec![event(10_000)],
            ..WorkspaceChatWork::default()
        };

        assert_eq!(
            chat_summary_updated_at_ms(
                Some(5_000),
                &identity,
                &work(identity.clone(), &identity.binding_id)
            ),
            Some(10_000),
            "the exact identity folds durable items and history events"
        );

        let item_newer = WorkspaceChatWork {
            identity: identity.clone(),
            availability: WorkspaceChatWorkAvailability::Available,
            items: vec![item(&identity.binding_id, 12_000)],
            events: vec![event(10_000)],
            ..WorkspaceChatWork::default()
        };
        assert_eq!(
            chat_summary_updated_at_ms(Some(5_000), &identity, &item_newer),
            Some(12_000),
            "a matching durable item advances recency independently of event order"
        );
        assert_eq!(
            chat_summary_updated_at_ms(
                Some(20_000),
                &identity,
                &work(identity.clone(), &identity.binding_id)
            ),
            Some(20_000),
            "older durable rows must not rewind a newer summary"
        );

        // An upstream projector retains history events whose items fall outside the currently
        // loaded item page, so a matching identity with empty items and truthful omissions must
        // still fold valid event recency.
        let history_only_out_of_window = WorkspaceChatWork {
            identity: identity.clone(),
            availability: WorkspaceChatWorkAvailability::Available,
            items: Vec::new(),
            events: vec![event(10_000)],
            bounds: WorkspaceChatWorkBounds {
                items_omitted: 1,
                ..WorkspaceChatWorkBounds::default()
            },
            ..WorkspaceChatWork::default()
        };
        assert_eq!(
            chat_summary_updated_at_ms(Some(5_000), &identity, &history_only_out_of_window),
            Some(10_000),
            "history-only work keeps event recency when its item is outside the loaded page"
        );

        let mixed_items = WorkspaceChatWork {
            identity: identity.clone(),
            availability: WorkspaceChatWorkAvailability::Available,
            items: vec![
                item(&identity.binding_id, 6_000),
                item("bnd_recency_scope_other", 9_000),
            ],
            events: Vec::new(),
            ..WorkspaceChatWork::default()
        };
        assert_eq!(
            chat_summary_updated_at_ms(Some(5_000), &identity, &mixed_items),
            Some(6_000),
            "each durable item row is filtered by binding instead of invalidating the page"
        );

        let empty = WorkspaceChatWork {
            identity: identity.clone(),
            availability: WorkspaceChatWorkAvailability::Available,
            ..WorkspaceChatWork::default()
        };
        assert_eq!(
            chat_summary_updated_at_ms(None, &identity, &empty),
            None,
            "readable durable work without activity retains an honest None"
        );
        assert_eq!(
            chat_summary_updated_at_ms(Some(15_000), &identity, &empty),
            Some(15_000),
            "an existing meaningful job-history timestamp must be preserved"
        );

        let mut other_source = identity.clone();
        other_source.source_id = "src_recency_scope_other".to_string();
        assert_eq!(
            chat_summary_updated_at_ms(
                Some(5_000),
                &identity,
                &work(other_source, &identity.binding_id)
            ),
            Some(5_000),
            "durable work from another source must not contaminate this chat"
        );

        let mut other_binding = identity.clone();
        other_binding.binding_id = "bnd_recency_scope_other".to_string();
        assert_eq!(
            chat_summary_updated_at_ms(
                Some(5_000),
                &identity,
                &work(other_binding.clone(), &other_binding.binding_id)
            ),
            Some(5_000),
            "durable work from another binding must not contaminate this chat"
        );

        let mut other_thread = identity.clone();
        other_thread.thread_uuid = "0196ed00-0000-7000-8000-0000000007c2".to_string();
        assert_eq!(
            chat_summary_updated_at_ms(
                Some(5_000),
                &identity,
                &work(other_thread, &identity.binding_id)
            ),
            Some(5_000),
            "durable work from another native thread must not contaminate this chat"
        );

        // The foreign-item case carries no events so the assertion isolates item binding filtering
        // rather than mixing in a valid event owned by the matching chat identity.
        let foreign_item_only = WorkspaceChatWork {
            identity: identity.clone(),
            availability: WorkspaceChatWorkAvailability::Available,
            items: vec![item("bnd_recency_scope_other", 9_000)],
            events: Vec::new(),
            ..WorkspaceChatWork::default()
        };
        assert_eq!(
            chat_summary_updated_at_ms(Some(5_000), &identity, &foreign_item_only),
            Some(5_000),
            "an item bound to another chat must not contribute recency"
        );

        let mut unavailable = work(identity.clone(), &identity.binding_id);
        unavailable.availability = WorkspaceChatWorkAvailability::Unavailable;
        assert_eq!(
            chat_summary_updated_at_ms(Some(5_000), &identity, &unavailable),
            Some(5_000),
            "unreadable durable work must not invent recency"
        );
    }

    #[test]
    fn workspace_chat_recency_tracks_matching_durable_activity_not_observation_freshness() {
        let tree = TestTree::new("chat-recency");
        let stores = TestStores::new(&tree, "stores");
        let app_data = tree.dir("app-data");
        let project = tree.dir("repo-chat-recency");
        let idle_project = tree.dir("repo-chat-recency-idle");
        let thread_uuid = "0196ed00-0000-7000-8000-0000000007a1";
        let idle_thread_uuid = "0196ed00-0000-7000-8000-0000000007a2";
        let durable_ms = 1_700_000_400_000;
        let newer_durable_ms = durable_ms + 10_000;
        let old_durable_ms = durable_ms - 10_000;

        let mut core = Core::open(stores.state.join("state.db")).expect("open chat recency Core");
        let binding = core
            .create_binding(thread_uuid, "Durable recency chat")
            .expect("create durable recency binding");
        let idle_binding = core
            .create_binding(idle_thread_uuid, "Observation-only recency chat")
            .expect("create observation-only recency binding");
        let item = core
            .create_backlog_item(
                &binding.binding_id,
                "create-recency-item",
                threadlane_core::NewBacklogItem {
                    title: "Durable recency item".to_string(),
                    acceptance_condition: "Durable mutations define recency".to_string(),
                    delivery_description: "Exercise chat summary recency".to_string(),
                    kind: threadlane_core::BacklogItemKind::Coworker,
                },
                durable_ms,
            )
            .expect("create recency item");
        drop(core);

        let source_id = stores.canonical_source_id();
        let identity = WorkspaceChatIdentity::new(
            &source_id,
            &binding.binding_id,
            thread_uuid,
            &path_text(&project),
        )
        .expect("durable chat identity");
        let idle_identity = WorkspaceChatIdentity::new(
            &source_id,
            &idle_binding.binding_id,
            idle_thread_uuid,
            &path_text(&idle_project),
        )
        .expect("observation-only chat identity");

        let now_ms = current_observation_time_ms();
        write_workspace_native_sample_sidecar(
            &stores.state,
            &make_native_sample(
                identity.clone(),
                "epoch_recency",
                SampleTiming {
                    sequence: 1,
                    observed_at_ms: now_ms - 500,
                    last_success_at_ms: now_ms - 500,
                },
                WorkspaceAvailabilityState::Available,
                WorkspaceActivityState::Idle,
                WorkspaceConfiguredSelection::verified(Some("gpt-6-astra"), Some("high")),
                None,
            ),
        )
        .expect("write durable chat sample");
        write_workspace_native_sample_sidecar(
            &stores.state,
            &make_native_sample(
                idle_identity.clone(),
                "epoch_recency_idle",
                SampleTiming {
                    sequence: 1,
                    observed_at_ms: now_ms - 100,
                    last_success_at_ms: now_ms - 100,
                },
                WorkspaceAvailabilityState::Available,
                WorkspaceActivityState::Idle,
                WorkspaceConfiguredSelection::verified(Some("gpt-6-astra"), Some("high")),
                None,
            ),
        )
        .expect("write observation-only chat sample");

        let service = ObservationService::new(stores.config(&app_data));
        let initial = service
            .workspace_snapshot(None)
            .expect("initial recency snapshot");
        let initial_sample_ms = initial
            .native_samples
            .iter()
            .find(|sample| sample.chat_identity == identity)
            .and_then(|sample| sample.observed_at_ms)
            .expect("initial sample observation time");
        let durable_chat = initial
            .chats
            .iter()
            .find(|chat| chat.identity == identity)
            .expect("durable chat summary");
        assert_eq!(
            durable_chat.updated_at_ms,
            Some(durable_ms),
            "the summary must preserve the matching durable item timestamp"
        );
        assert!(
            durable_chat
                .updated_at_ms
                .is_some_and(|updated| updated < initial_sample_ms),
            "a later observation timestamp must not become conversation recency"
        );
        assert_eq!(
            durable_chat.availability,
            WorkspaceAvailabilityState::Available
        );
        assert_eq!(durable_chat.activity, WorkspaceActivityState::Idle);
        assert_eq!(
            durable_chat.configured_selection.evidence,
            WorkspaceSelectionEvidence::VerifiedConfiguration
        );
        let idle_chat = initial
            .chats
            .iter()
            .find(|chat| chat.identity == idle_identity)
            .expect("observation-only chat summary");
        assert_eq!(
            idle_chat.updated_at_ms, None,
            "an observation-only chat without durable activity must retain an honest None"
        );
        assert_eq!(
            idle_chat.availability,
            WorkspaceAvailabilityState::Available,
            "recency must not perturb availability"
        );

        let mut presence_applied = initial.clone();
        let presence_applied = apply_workspace_presence_results(&mut presence_applied, Vec::new());
        assert_eq!(
            presence_applied
                .chats
                .iter()
                .find(|chat| chat.identity == identity)
                .expect("presence-applied durable chat summary")
                .updated_at_ms,
            Some(durable_ms),
            "presence enrichment must not reintroduce observation freshness as recency"
        );
        assert_eq!(
            presence_applied
                .chats
                .iter()
                .find(|chat| chat.identity == idle_identity)
                .expect("presence-applied observation-only chat summary")
                .updated_at_ms,
            None
        );

        write_workspace_native_sample_sidecar(
            &stores.state,
            &make_native_sample(
                identity.clone(),
                "epoch_recency",
                SampleTiming {
                    sequence: 2,
                    observed_at_ms: now_ms - 250,
                    last_success_at_ms: now_ms - 250,
                },
                WorkspaceAvailabilityState::Available,
                WorkspaceActivityState::Idle,
                WorkspaceConfiguredSelection::verified(Some("gpt-6-astra"), Some("high")),
                None,
            ),
        )
        .expect("refresh durable chat sample");
        write_workspace_native_sample_sidecar(
            &stores.state,
            &make_native_sample(
                idle_identity.clone(),
                "epoch_recency_idle",
                SampleTiming {
                    sequence: 2,
                    observed_at_ms: now_ms - 50,
                    last_success_at_ms: now_ms - 50,
                },
                WorkspaceAvailabilityState::Available,
                WorkspaceActivityState::Idle,
                WorkspaceConfiguredSelection::verified(Some("gpt-6-astra"), Some("high")),
                None,
            ),
        )
        .expect("refresh observation-only chat sample");

        let refreshed = service
            .workspace_snapshot(None)
            .expect("refreshed recency snapshot");
        let refreshed_sample_ms = refreshed
            .native_samples
            .iter()
            .find(|sample| sample.chat_identity == identity)
            .and_then(|sample| sample.observed_at_ms)
            .expect("refreshed sample observation time");
        assert!(
            refreshed_sample_ms > initial_sample_ms,
            "the refreshed fixture must carry a genuinely later observation time"
        );
        assert_eq!(
            refreshed
                .chats
                .iter()
                .find(|chat| chat.identity == identity)
                .expect("refreshed durable chat summary")
                .updated_at_ms,
            Some(durable_ms),
            "an idle observation refresh with unchanged content must not advance recency"
        );
        assert_eq!(
            refreshed
                .chats
                .iter()
                .find(|chat| chat.identity == idle_identity)
                .expect("refreshed observation-only chat summary")
                .updated_at_ms,
            None
        );

        let mut core = Core::open(stores.state.join("state.db")).expect("reopen chat recency Core");
        let current = core
            .get_backlog_item(&binding.binding_id, &item.item_id)
            .expect("current recency item");
        let edited = core
            .edit_backlog_item(
                &binding.binding_id,
                "edit-recency-item",
                &item.item_id,
                current.revision,
                threadlane_core::BacklogItemEdit {
                    title: Some("Durable recency item edited".to_string()),
                    acceptance_condition: None,
                    delivery_description: None,
                },
                newer_durable_ms,
            )
            .expect("edit recency item");
        assert_eq!(edited.updated_at_ms, newer_durable_ms);
        let old_item = core
            .create_backlog_item(
                &binding.binding_id,
                "create-old-recency-item",
                threadlane_core::NewBacklogItem {
                    title: "Older durable recency item".to_string(),
                    acceptance_condition: "Older rows never rewind recency".to_string(),
                    delivery_description: "Exercise old durable timestamps".to_string(),
                    kind: threadlane_core::BacklogItemKind::Coworker,
                },
                old_durable_ms,
            )
            .expect("create older recency item");
        assert_eq!(old_item.updated_at_ms, old_durable_ms);
        drop(core);

        let advanced = service
            .workspace_snapshot(None)
            .expect("advanced recency snapshot");
        let advanced_work = advanced
            .chat_work
            .iter()
            .find(|work| work.identity == identity)
            .expect("advanced durable chat work");
        let newest_event_ms = advanced_work
            .events
            .iter()
            .map(|event| event.recorded_at_ms)
            .max();
        assert_eq!(newest_event_ms, Some(newer_durable_ms));
        let advanced_chat = advanced
            .chats
            .iter()
            .find(|chat| chat.identity == identity)
            .expect("advanced durable chat summary");
        assert_eq!(
            advanced_chat.updated_at_ms,
            Some(newer_durable_ms),
            "matching durable item and history activity must advance recency despite a newer observation"
        );
        assert_eq!(
            advanced_chat.updated_at_ms, newest_event_ms,
            "the summary must fold the durable history event timestamp"
        );
        assert!(
            advanced_chat
                .updated_at_ms
                .is_some_and(|updated| updated > old_item.updated_at_ms),
            "older item and event times must not rewind the newer summary"
        );
        assert_eq!(
            advanced
                .chats
                .iter()
                .find(|chat| chat.identity == idle_identity)
                .expect("advanced observation-only chat summary")
                .updated_at_ms,
            None,
            "another chat must not inherit this chat's durable activity"
        );
    }

    #[tokio::test]
    async fn workspace_snapshot_enriches_terminal_worker_history_and_reopen_preserves_original_metadata(
    ) {
        let tree = TestTree::new("terminal-history-success");
        let stores = TestStores::new(&tree, "stores");
        let app_data = tree.dir("app-data");
        let project = tree.dir("repo-terminal-success");
        let thread_uuid = "0196ed00-0000-7000-8000-0000000006a1";
        let source_id = stores.canonical_source_id();

        let mut core = Core::open(stores.state.join("state.db")).expect("open main state");
        let binding = core
            .create_binding(thread_uuid, "Terminal success chat")
            .expect("terminal success binding");
        let item = core
            .create_backlog_item(
                &binding.binding_id,
                "create-terminal-success-item",
                threadlane_core::NewBacklogItem {
                    title: "Ship verified terminal history".to_string(),
                    acceptance_condition: "The verified metadata is visible".to_string(),
                    delivery_description: "Deliver the verified metadata".to_string(),
                    kind: threadlane_core::BacklogItemKind::Worker,
                },
                2_000,
            )
            .expect("create terminal success item");
        let fixture = write_backlog_terminal_host_fixture(TerminalHostFixtureRequest {
            stores: &stores,
            binding_id: &binding.binding_id,
            thread_uuid,
            project: &project,
            plan_id: "plan_terminal_success",
            task_id: "task-terminal-success",
            outcome: LegacyWorkerOutcome::ReadyForReview,
            observed_telemetry: true,
        });
        let seeded = seed_backlog_worker_execution(
            &mut core,
            BacklogWorkerExecutionSeed {
                binding_id: &binding.binding_id,
                item_id: &item.item_id,
                fixture: &fixture,
                command_prefix: "terminal-success",
                outcome: threadlane_core::WorkerBacklogOutcome::Success,
                result_digest: Some("a".repeat(64)),
                now_ms: 2_010,
            },
        );
        assert_eq!(
            core.get_backlog_item(&binding.binding_id, &item.item_id)
                .expect("success item")
                .status,
            threadlane_core::BacklogStatus::Doing,
            "technical success remains Doing until Coworker acceptance"
        );
        drop(core);

        let identity = write_verified_chat_sample(
            &stores,
            &source_id,
            &binding.binding_id,
            thread_uuid,
            &project,
            "epoch_terminal_success",
        );
        let before = snapshot_tree_fingerprints(tree.path());
        let service = ObservationService::new(stores.config(&app_data));
        let snapshot = refreshed_workspace_snapshot(&service).await;
        assert_eq!(
            snapshot_tree_fingerprints(tree.path()),
            before,
            "terminal-history reads must not create, migrate, ACK, or rewrite durable state"
        );

        let work = snapshot
            .chat_work
            .iter()
            .find(|work| work.identity == identity)
            .expect("terminal success chat work");
        assert_eq!(work.worker_executions.len(), 1);
        let execution = work.worker_executions[0].clone();
        assert_eq!(execution.item_id, item.item_id);
        assert_eq!(execution.execution_ref, seeded.execution_ref);
        assert_eq!(execution.approval_id, fixture.approval.approval_id);
        assert_eq!(execution.task_id, fixture.task.task_id);
        assert_eq!(execution.session_binding_id, fixture.session_binding_id);
        assert_eq!(execution.run_id, fixture.run_id);
        assert_eq!(execution.worker_id, fixture.worker_id);
        assert_eq!(execution.provider.as_deref(), Some("antigravity"));
        assert_eq!(
            execution.requested_model.as_deref(),
            Some(fixture.task.base_model.as_str())
        );
        assert_eq!(
            execution.observed_model.as_deref(),
            Some(fixture.task.base_model.as_str())
        );
        assert_eq!(
            execution.requested_effort.as_deref(),
            fixture.task.effort.as_deref()
        );
        assert_eq!(
            execution.observed_effort.as_deref(),
            fixture.task.effort.as_deref()
        );
        assert_eq!(
            execution.worker_status,
            Some(WorkspaceWorkerExecutionStatus::Completed)
        );
        assert_eq!(execution.started_at_ms, Some(1_700_000_500_020));
        assert_eq!(execution.finished_at_ms, Some(1_700_000_500_100));
        assert_eq!(
            execution.duration_ms,
            Some(100),
            "the measured runtime terminal duration is preferred"
        );
        assert_eq!(
            execution.outcome,
            Some(threadlane_core::WorkerBacklogOutcome::Success)
        );
        assert_eq!(
            execution.acceptance,
            Some(WorkspaceWorkerExecutionAcceptance::Pending)
        );
        assert!(
            work.worker_presence.is_empty(),
            "terminal history is never converted into live presence"
        );
        let chat = snapshot
            .chats
            .iter()
            .find(|chat| chat.identity == identity)
            .expect("terminal success chat summary");
        assert_eq!(chat.activity, WorkspaceActivityState::Idle);

        let mut reopened = snapshot.clone();
        let second_results = {
            let bundle = service
                .workspace_snapshot_bundle(None)
                .expect("second terminal history bundle");
            refresh_workspace_backlog_presence(bundle.presence_queries).await
        };
        let reopened = apply_workspace_presence_results(&mut reopened, second_results);
        let reopened_work = reopened
            .chat_work
            .iter()
            .find(|work| work.identity == identity)
            .expect("reopened terminal chat work");
        assert_eq!(
            reopened_work.worker_executions,
            work.worker_executions,
            "reopening the read-only observation preserves the original terminal identity and metadata"
        );

        let mut core = Core::open(stores.state.join("state.db")).expect("reopen main state");
        let current = core
            .get_backlog_item(&binding.binding_id, &item.item_id)
            .expect("current success item");
        core.complete_worker_backlog_item_operator_attested(
            &binding.binding_id,
            "complete-terminal-success-item",
            &item.item_id,
            current.revision,
            threadlane_core::WorkerBacklogCompletion {
                execution_ref: execution.execution_ref.clone(),
                result_digest: "a".repeat(64),
                acceptance_note: "Checked the terminal delivery".to_string(),
                acceptance_evidence: "Inspected the actual artifact".to_string(),
                delivery_digest: "b".repeat(64),
            },
            2_050,
        )
        .expect("complete terminal success item");
        drop(core);

        let accepted = refreshed_workspace_snapshot(&service).await;
        let accepted_work = accepted
            .chat_work
            .iter()
            .find(|work| work.identity == identity)
            .expect("accepted terminal chat work");
        assert_eq!(
            accepted_work.items[0].status,
            threadlane_core::BacklogStatus::Done
        );
        assert_eq!(
            accepted_work.worker_executions.len(),
            1,
            "guarded Done is terminal and never creates another execution"
        );
        let accepted_execution = &accepted_work.worker_executions[0];
        assert_eq!(
            accepted_execution.execution_ref, execution.execution_ref,
            "accepted Done keeps the original terminal execution identity"
        );
        assert_eq!(
            accepted_execution.acceptance,
            Some(WorkspaceWorkerExecutionAcceptance::Accepted)
        );
        assert_eq!(
            accepted_execution.worker_status,
            Some(WorkspaceWorkerExecutionStatus::Completed)
        );
        assert_eq!(
            accepted_execution.requested_model,
            execution.requested_model
        );
        assert_eq!(accepted_execution.duration_ms, execution.duration_ms);
    }

    #[tokio::test]
    async fn workspace_snapshot_keeps_failed_cancelled_unknown_and_rejected_executions_distinct() {
        let tree = TestTree::new("terminal-history-outcomes");
        let stores = TestStores::new(&tree, "stores");
        let app_data = tree.dir("app-data");
        let project = tree.dir("repo-terminal-outcomes");
        let thread_uuid = "0196ed00-0000-7000-8000-0000000006b1";
        let source_id = stores.canonical_source_id();

        let mut core = Core::open(stores.state.join("state.db")).expect("open main state");
        let binding = core
            .create_binding(thread_uuid, "Terminal outcomes chat")
            .expect("terminal outcomes binding");

        let create_worker_item = |core: &mut Core, key: &str, title: &str| {
            core.create_backlog_item(
                &binding.binding_id,
                key,
                threadlane_core::NewBacklogItem {
                    title: title.to_string(),
                    acceptance_condition: "The outcome is verified".to_string(),
                    delivery_description: "Deliver the outcome evidence".to_string(),
                    kind: threadlane_core::BacklogItemKind::Worker,
                },
                3_000,
            )
            .expect("create outcome item")
        };
        let failed_item = create_worker_item(&mut core, "create-outcome-failed", "Failed attempt");
        let cancelled_item =
            create_worker_item(&mut core, "create-outcome-cancelled", "Cancelled attempt");
        let unknown_item =
            create_worker_item(&mut core, "create-outcome-unknown", "Unknown attempt");
        let rejected_item =
            create_worker_item(&mut core, "create-outcome-rejected", "Rejected attempt");
        let tampered_item =
            create_worker_item(&mut core, "create-outcome-tampered", "Tampered attempt");

        let failed_fixture = write_backlog_terminal_host_fixture(TerminalHostFixtureRequest {
            stores: &stores,
            binding_id: &binding.binding_id,
            thread_uuid,
            project: &project,
            plan_id: "plan_terminal_failed",
            task_id: "task-terminal-failed",
            outcome: LegacyWorkerOutcome::Failed,
            observed_telemetry: true,
        });
        let cancelled_fixture = write_backlog_terminal_host_fixture(TerminalHostFixtureRequest {
            stores: &stores,
            binding_id: &binding.binding_id,
            thread_uuid,
            project: &project,
            plan_id: "plan_terminal_cancelled",
            task_id: "task-terminal-cancelled",
            outcome: LegacyWorkerOutcome::Cancelled,
            observed_telemetry: true,
        });
        let unknown_fixture = write_backlog_terminal_host_fixture(TerminalHostFixtureRequest {
            stores: &stores,
            binding_id: &binding.binding_id,
            thread_uuid,
            project: &project,
            plan_id: "plan_terminal_unknown",
            task_id: "task-terminal-unknown",
            outcome: LegacyWorkerOutcome::Unknown,
            observed_telemetry: true,
        });
        let rejected_fixture = write_backlog_terminal_host_fixture(TerminalHostFixtureRequest {
            stores: &stores,
            binding_id: &binding.binding_id,
            thread_uuid,
            project: &project,
            plan_id: "plan_terminal_rejected",
            task_id: "task-terminal-rejected",
            outcome: LegacyWorkerOutcome::ReadyForReview,
            observed_telemetry: true,
        });
        let retry_fixture = write_backlog_terminal_host_fixture(TerminalHostFixtureRequest {
            stores: &stores,
            binding_id: &binding.binding_id,
            thread_uuid,
            project: &project,
            plan_id: "plan_terminal_retry",
            task_id: "task-terminal-retry",
            outcome: LegacyWorkerOutcome::ReadyForReview,
            observed_telemetry: false,
        });
        let tampered_fixture = write_backlog_terminal_host_fixture(TerminalHostFixtureRequest {
            stores: &stores,
            binding_id: &binding.binding_id,
            thread_uuid,
            project: &project,
            plan_id: "plan_terminal_tampered",
            task_id: "task-terminal-tampered",
            outcome: LegacyWorkerOutcome::ReadyForReview,
            observed_telemetry: true,
        });
        write_legacy_approvals_ledger(
            &stores,
            &[
                failed_fixture.approval.clone(),
                cancelled_fixture.approval.clone(),
                unknown_fixture.approval.clone(),
                rejected_fixture.approval.clone(),
                retry_fixture.approval.clone(),
                tampered_fixture.approval.clone(),
            ],
        );

        let failed_execution = seed_backlog_worker_execution(
            &mut core,
            BacklogWorkerExecutionSeed {
                binding_id: &binding.binding_id,
                item_id: &failed_item.item_id,
                fixture: &failed_fixture,
                command_prefix: "outcome-failed",
                outcome: threadlane_core::WorkerBacklogOutcome::Failure,
                result_digest: Some("1".repeat(64)),
                now_ms: 3_010,
            },
        );
        let cancelled_execution = seed_backlog_worker_execution(
            &mut core,
            BacklogWorkerExecutionSeed {
                binding_id: &binding.binding_id,
                item_id: &cancelled_item.item_id,
                fixture: &cancelled_fixture,
                command_prefix: "outcome-cancelled",
                outcome: threadlane_core::WorkerBacklogOutcome::Failure,
                result_digest: Some("2".repeat(64)),
                now_ms: 3_020,
            },
        );
        let unknown_execution = seed_backlog_worker_execution(
            &mut core,
            BacklogWorkerExecutionSeed {
                binding_id: &binding.binding_id,
                item_id: &unknown_item.item_id,
                fixture: &unknown_fixture,
                command_prefix: "outcome-unknown",
                outcome: threadlane_core::WorkerBacklogOutcome::Unknown,
                result_digest: None,
                now_ms: 3_030,
            },
        );
        let rejected_execution = seed_backlog_worker_execution(
            &mut core,
            BacklogWorkerExecutionSeed {
                binding_id: &binding.binding_id,
                item_id: &rejected_item.item_id,
                fixture: &rejected_fixture,
                command_prefix: "outcome-rejected",
                outcome: threadlane_core::WorkerBacklogOutcome::Success,
                result_digest: Some("3".repeat(64)),
                now_ms: 3_040,
            },
        );
        let rejected_current = core
            .get_backlog_item(&binding.binding_id, &rejected_item.item_id)
            .expect("rejected item before rejection");
        core.reject_worker_backlog_acceptance_operator_attested(
            &binding.binding_id,
            "reject-outcome-item",
            &rejected_item.item_id,
            rejected_current.revision,
            threadlane_core::WorkerBacklogAcceptanceRejection {
                execution_ref: rejected_execution.execution_ref.clone(),
                result_digest: "3".repeat(64),
                delivery_digest: "4".repeat(64),
                reason: "The delivery failed acceptance".to_string(),
                evidence: "Checked the complete artifact".to_string(),
            },
            3_050,
        )
        .expect("reject technically successful delivery");
        let retry_execution = seed_backlog_worker_execution(
            &mut core,
            BacklogWorkerExecutionSeed {
                binding_id: &binding.binding_id,
                item_id: &rejected_item.item_id,
                fixture: &retry_fixture,
                command_prefix: "outcome-retry",
                outcome: threadlane_core::WorkerBacklogOutcome::Success,
                result_digest: Some("5".repeat(64)),
                now_ms: 3_060,
            },
        );
        let tampered_execution = seed_backlog_worker_execution(
            &mut core,
            BacklogWorkerExecutionSeed {
                binding_id: &binding.binding_id,
                item_id: &tampered_item.item_id,
                fixture: &tampered_fixture,
                command_prefix: "outcome-tampered",
                outcome: threadlane_core::WorkerBacklogOutcome::Success,
                result_digest: Some("6".repeat(64)),
                now_ms: 3_070,
            },
        );
        drop(core);

        let tampered_session_dir = stores.sessions.join(&tampered_fixture.approval.approval_id);
        let receipts_path = tampered_session_dir.join(TASK_RECEIPTS_FILENAME);
        let mut receipts: serde_json::Value = serde_json::from_slice(
            &fs::read(&receipts_path).expect("read tampered fixture receipts"),
        )
        .expect("parse tampered fixture receipts");
        receipts["receipts"][0]["run_id"] =
            serde_json::Value::String("run_ffffffffffffffffffffffffffffffff".to_string());
        write_private_json(&receipts_path, &receipts);

        let identity = write_verified_chat_sample(
            &stores,
            &source_id,
            &binding.binding_id,
            thread_uuid,
            &project,
            "epoch_terminal_outcomes",
        );
        let service = ObservationService::new(stores.config(&app_data));
        let snapshot = refreshed_workspace_snapshot(&service).await;
        let work = snapshot
            .chat_work
            .iter()
            .find(|work| work.identity == identity)
            .expect("terminal outcomes chat work");
        assert_eq!(work.worker_executions.len(), 6);
        assert!(work.worker_presence.is_empty());

        let find_execution = |execution_ref: &str| {
            work.worker_executions
                .iter()
                .find(|execution| execution.execution_ref == execution_ref)
                .expect("projected execution")
        };
        let failed = find_execution(&failed_execution.execution_ref);
        assert_eq!(
            failed.worker_status,
            Some(WorkspaceWorkerExecutionStatus::Failed)
        );
        assert_eq!(
            failed.outcome,
            Some(threadlane_core::WorkerBacklogOutcome::Failure)
        );
        assert_eq!(failed.acceptance, None);

        let cancelled = find_execution(&cancelled_execution.execution_ref);
        assert_eq!(
            cancelled.worker_status,
            Some(WorkspaceWorkerExecutionStatus::Cancelled)
        );
        assert_eq!(
            cancelled.outcome,
            Some(threadlane_core::WorkerBacklogOutcome::Failure)
        );
        assert_eq!(cancelled.acceptance, None);

        let unknown = find_execution(&unknown_execution.execution_ref);
        assert_eq!(
            unknown.worker_status,
            Some(WorkspaceWorkerExecutionStatus::Unknown)
        );
        assert_eq!(
            unknown.outcome,
            Some(threadlane_core::WorkerBacklogOutcome::Unknown)
        );
        assert_eq!(unknown.acceptance, None);

        let rejected = find_execution(&rejected_execution.execution_ref);
        assert_eq!(
            rejected.worker_status,
            Some(WorkspaceWorkerExecutionStatus::Completed)
        );
        assert_eq!(
            rejected.outcome,
            Some(threadlane_core::WorkerBacklogOutcome::Success)
        );
        assert_eq!(
            rejected.acceptance,
            Some(WorkspaceWorkerExecutionAcceptance::Rejected)
        );

        let retry = find_execution(&retry_execution.execution_ref);
        assert_ne!(retry.execution_ref, rejected.execution_ref);
        assert_eq!(
            retry.worker_status,
            Some(WorkspaceWorkerExecutionStatus::Completed)
        );
        assert_eq!(
            retry.outcome,
            Some(threadlane_core::WorkerBacklogOutcome::Success)
        );
        assert_eq!(
            retry.acceptance,
            Some(WorkspaceWorkerExecutionAcceptance::Pending)
        );
        assert_eq!(
            retry.observed_model, None,
            "missing observed telemetry stays absent instead of using a profile assignment"
        );
        assert!(retry.requested_model.is_some());

        let tampered = find_execution(&tampered_execution.execution_ref);
        assert_eq!(tampered.provider, None);
        assert_eq!(tampered.requested_model, None);
        assert_eq!(tampered.worker_status, None);
        assert_eq!(tampered.duration_ms, None);
        assert_eq!(
            tampered.outcome,
            Some(threadlane_core::WorkerBacklogOutcome::Success),
            "an unavailable host read never erases the durable technical outcome"
        );
        assert_eq!(
            tampered.acceptance,
            Some(WorkspaceWorkerExecutionAcceptance::Pending)
        );

        let item_status = |item_id: &str| {
            work.items
                .iter()
                .find(|item| item.item_id == item_id)
                .expect("projected outcome item")
                .status
        };
        assert_eq!(
            item_status(&failed_item.item_id),
            threadlane_core::BacklogStatus::Blocked
        );
        assert_eq!(
            item_status(&cancelled_item.item_id),
            threadlane_core::BacklogStatus::Blocked
        );
        assert_eq!(
            item_status(&unknown_item.item_id),
            threadlane_core::BacklogStatus::Blocked
        );
        assert_eq!(
            item_status(&rejected_item.item_id),
            threadlane_core::BacklogStatus::Doing,
            "a fresh authorized attempt after rejection is a separate execution"
        );
        assert_eq!(
            item_status(&tampered_item.item_id),
            threadlane_core::BacklogStatus::Doing
        );

        let wrong_scope = ApprovedHostClient::get_task_terminal_summary_readonly_at(
            &stores.authority,
            &stores.sessions,
            "bnd_wrong_terminal_chat",
            thread_uuid,
            &failed_fixture.approval.approval_id,
            &failed_fixture.task.task_id,
        )
        .await;
        assert!(
            matches!(wrong_scope, Err(HostError::ScopeMismatch { .. })),
            "a wrong chat must not read another chat's terminal history"
        );
    }

    #[test]
    fn workspace_snapshot_distinguishes_empty_runtime_from_incomplete_chat_inventory() {
        let tree = TestTree::new("incomplete-chat-inventory");
        let stores = TestStores::new(&tree, "stores");
        let app_data = tree.dir("app-data");
        let service = ObservationService::new(stores.config(&app_data));
        let read = || {
            service
                .workspace_snapshot(None)
                .expect("workspace snapshot")
        };

        let empty = read();
        assert!(empty.chats.is_empty());
        assert!(!empty.bounds.chat_inventory_incomplete);
        assert!(serde_json::to_value(empty).unwrap()["bounds"]
            .get("chat_inventory_incomplete")
            .is_none());
        service.mark_runtime_path_unresolved();
        assert!(read().bounds.chat_inventory_incomplete);
        service.set_runtime_state_dir(Some(stores.state.clone()));
        assert!(!read().bounds.chat_inventory_incomplete);

        set_mode(&stores.state, 0o755);
        let ignored_runtime = read();
        assert!(ignored_runtime.chats.is_empty());
        assert_eq!(
            ignored_runtime.observation.sources[0].availability,
            ObservationSourceAvailability::Available
        );
        assert!(ignored_runtime.bounds.chat_inventory_incomplete);
        assert!(!ignored_runtime.observation.warnings.is_empty());
        set_mode(&stores.state, 0o700);

        let db_path = tree.write_file("stores/state/state.db", b"Invalid SQLite fixture", 0o600);
        let invalid_db = read();
        assert!(invalid_db.chats.is_empty());
        assert!(invalid_db.bounds.chat_inventory_incomplete);
        assert_eq!(
            serde_json::to_value(invalid_db).unwrap()["bounds"]["chat_inventory_incomplete"],
            true
        );
        assert_eq!(fs::read(&db_path).unwrap(), b"Invalid SQLite fixture");
        fs::remove_file(&db_path).unwrap();

        let thread = "0196ed00-0000-7000-8000-000000000402";
        let mut core = Core::open(&db_path).expect("open private Core");
        let binding = core.create_binding(thread, "Unscoped binding").unwrap();
        let unscoped_binding = read();
        assert!(unscoped_binding.chats.is_empty());
        assert!(unscoped_binding.bounds.chat_inventory_incomplete);

        let project = tree.dir("repo");
        let identity = WorkspaceChatIdentity::new(
            &stores.canonical_source_id(),
            &binding.binding_id,
            thread,
            &path_text(&project),
        )
        .unwrap();
        let now_ms = current_observation_time_ms();
        write_workspace_native_sample_sidecar(
            &stores.state,
            &make_native_sample(
                identity.clone(),
                "epoch_inventory",
                SampleTiming {
                    sequence: 1,
                    observed_at_ms: now_ms,
                    last_success_at_ms: now_ms,
                },
                WorkspaceAvailabilityState::Available,
                WorkspaceActivityState::Idle,
                WorkspaceConfiguredSelection::unavailable(),
                None,
            ),
        )
        .expect("write resolved chat sample");
        let resolved_binding = read();
        assert_eq!(resolved_binding.chats[0].identity, identity);
        assert!(!resolved_binding.bounds.chat_inventory_incomplete);

        let samples_dir = stores.state.join("native-chat-samples");
        for index in 0..1_025 {
            fs::File::create(samples_dir.join(format!(".unrelated-{index}"))).unwrap();
        }
        assert!(read().bounds.chat_inventory_incomplete);
    }

    #[test]
    fn workspace_snapshot_reads_verified_fresh_chat_from_resolved_default_runtime_without_plans_or_approvals(
    ) {
        let tree = TestTree::new("fresh-chat-default-runtime");
        let mut stores = TestStores::new(&tree, "stores");
        stores.state = tree.dir("home/.local/state/threadlane/runtime");
        let app_data = tree.dir("app-data");
        let project = tree.dir("repo-fresh");

        let home = tree.join("home");
        let resolved_runtime =
            crate::codex_setup::resolve_desktop_runtime_state_dir_with(None, None, |key| {
                (key == "HOME").then(|| std::ffi::OsString::from(home.as_os_str()))
            })
            .expect("resolve default runtime")
            .expect("default runtime present");
        assert_eq!(
            resolved_runtime, stores.state,
            "normal startup must observe the same resolved default runtime"
        );

        let chat_identity = WorkspaceChatIdentity::new(
            &stores.canonical_source_id(),
            "bnd_fresh_chat",
            "0196ed00-0000-7000-8000-000000000401",
            &path_text(&project),
        )
        .expect("valid fresh chat identity");
        let now_ms = current_observation_time_ms();
        write_workspace_native_sample_sidecar(
            &resolved_runtime,
            &make_native_sample(
                chat_identity.clone(),
                "epoch_fresh_chat",
                SampleTiming {
                    sequence: 1,
                    observed_at_ms: now_ms - 250,
                    last_success_at_ms: now_ms - 250,
                },
                WorkspaceAvailabilityState::Available,
                WorkspaceActivityState::Idle,
                WorkspaceConfiguredSelection::verified(Some("gpt-6-astra"), Some("high")),
                None,
            ),
        )
        .expect("write fresh chat sample");

        let service = ObservationService::new(ObservationSourceConfig {
            runtime_state_dir: Some(resolved_runtime.clone()),
            registry_dir: stores.registry.clone(),
            plans_dir: stores.plans.clone(),
            authority_dir: stores.authority.clone(),
            sessions_dir: stores.sessions.clone(),
            app_data_dir: app_data,
        });
        let snap = service
            .workspace_snapshot(None)
            .expect("workspace_snapshot");

        assert!(snap.observation.jobs.is_empty());
        assert!(snap.observation.requests.is_empty());
        assert!(snap.job_histories.is_empty());
        assert_eq!(snap.chats.len(), 1);
        let chat = &snap.chats[0];
        assert_eq!(chat.identity, chat_identity);
        assert_eq!(chat.availability, WorkspaceAvailabilityState::Available);
        assert_eq!(chat.activity, WorkspaceActivityState::Idle);
        assert_eq!(chat.active_job_count, 0);
        assert_eq!(chat.attention_count, 0);
        assert_eq!(
            chat.configured_selection.evidence,
            WorkspaceSelectionEvidence::VerifiedConfiguration
        );
        assert!(!resolved_runtime.join("supervisor.json").exists());
        assert!(!resolved_runtime.join("state.db").exists());
        assert!(!stores.plans.join("plans.lock").exists());
        assert!(!stores.authority.join("authority.lock").exists());
    }

    #[test]
    fn workspace_snapshot_isolates_healthy_source_from_missing_or_degraded_sources() {
        let tree = TestTree::new("multi-source-isolation");
        let app_data = tree.dir("app-data");
        let missing_default = tree.join("missing-default");

        let stores_healthy = TestStores::new(&tree, "healthy");
        let stores_degraded = TestStores::new(&tree, "degraded");
        let stores_missing = TestStores::new(&tree, "missing-ctx");

        let repo_healthy = tree.dir("repo-healthy");
        let repo_degraded = tree.dir("repo-degraded");
        let repo_missing = tree.dir("repo-missing");
        tree.dir("contexts");

        let ctx_healthy = tree.write_json(
            "contexts/healthy.json",
            &stores_healthy.context_json(
                &repo_healthy,
                "bnd_healthy",
                "0196ed00-0000-7000-8000-000000000301",
            ),
        );
        let ctx_degraded = tree.write_json(
            "contexts/degraded.json",
            &stores_degraded.context_json(
                &repo_degraded,
                "bnd_degraded",
                "0196ed00-0000-7000-8000-000000000302",
            ),
        );
        let ctx_missing = tree.write_json(
            "contexts/missing.json",
            &stores_missing.context_json(
                &repo_missing,
                "bnd_missing",
                "0196ed00-0000-7000-8000-000000000303",
            ),
        );

        let service = ObservationService::new(ObservationSourceConfig {
            runtime_state_dir: None,
            registry_dir: missing_default.join("registry"),
            plans_dir: missing_default.join("plans"),
            authority_dir: missing_default.join("authority"),
            sessions_dir: missing_default.join("sessions"),
            app_data_dir: app_data,
        });

        let src_healthy = service.link_context(&ctx_healthy).expect("link healthy");
        let src_degraded = service.link_context(&ctx_degraded).expect("link degraded");
        let src_missing = service.link_context(&ctx_missing).expect("link missing");
        assert_eq!(src_healthy.id, stores_healthy.canonical_source_id());
        assert_eq!(src_degraded.id, stores_degraded.canonical_source_id());
        assert_eq!(src_missing.id, stores_missing.canonical_source_id());

        // Populate healthy source with a valid job and fresh native sample.
        let healthy_job = make_coworker_job(
            "job_healthy_01",
            "req_healthy_01",
            "bnd_healthy",
            "0196ed00-0000-7000-8000-000000000301",
            &repo_healthy,
            "Healthy source work brief",
            CoworkerJobPhase::Planning,
        );
        let healthy_ledger = CoworkerBindingLedger {
            schema_version: COWORKER_WORKFLOW_SCHEMA_VERSION,
            binding_id: "bnd_healthy".to_string(),
            thread_uuid: Some("0196ed00-0000-7000-8000-000000000301".to_string()),
            ledger_revision: 1,
            planning_grants: Vec::new(),
            architect_advice: Vec::new(),
            jobs: vec![healthy_job],
            admission_markers: BTreeMap::new(),
            external_resolutions: Vec::new(),
        };
        write_coworker_ledger(&stores_healthy.plans, &healthy_ledger);

        let now_ms = current_observation_time_ms();
        let healthy_chat = WorkspaceChatIdentity::new(
            &src_healthy.id,
            "bnd_healthy",
            "0196ed00-0000-7000-8000-000000000301",
            &path_text(&repo_healthy),
        )
        .expect("healthy chat id");
        write_workspace_native_sample_sidecar(
            &stores_healthy.state,
            &make_native_sample(
                healthy_chat.clone(),
                "epoch_h_1",
                SampleTiming {
                    sequence: 2,
                    observed_at_ms: now_ms - 300,
                    last_success_at_ms: now_ms - 300,
                },
                WorkspaceAvailabilityState::Available,
                WorkspaceActivityState::Idle,
                WorkspaceConfiguredSelection::unavailable(),
                None,
            ),
        )
        .expect("write healthy sample");

        // Corrupt `stores_degraded` ledger and sample sidecar, and delete `ctx_missing`.
        tree.write_file(
            "degraded/plans/coworker-workflow-00000000000000000000000000000000.json",
            b"{corrupt_json",
            0o600,
        );
        tree.dir("degraded/state/native-chat-samples");
        tree.write_file(
            "degraded/state/native-chat-samples/sample-0000000000000000000000000000000000000000000000000000000000000000.json",
            b"{bad_sample",
            0o600,
        );
        fs::remove_file(&ctx_missing).expect("remove missing context");

        let snap = service
            .workspace_snapshot(None)
            .expect("workspace_snapshot");

        let missing_src = snap
            .observation
            .sources
            .iter()
            .find(|s| s.id == src_missing.id)
            .expect("missing source listed");
        assert_eq!(
            missing_src.availability,
            ObservationSourceAvailability::Unavailable
        );
        assert!(!snap.observation.warnings.is_empty());

        // Healthy source surfaces remain completely intact.
        assert!(snap.chats.iter().any(|c| c.identity == healthy_chat));
        assert!(snap
            .native_samples
            .iter()
            .any(|s| s.chat_identity == healthy_chat));
        assert!(snap
            .job_histories
            .iter()
            .any(|h| h.job.source_id == src_healthy.id && h.job.job_id == "job_healthy_01"));
        assert!(snap.messages.items.iter().any(
            |m| m.scope.source_id == src_healthy.id && m.summary == "Healthy source work brief"
        ));
    }

    #[test]
    fn workspace_snapshot_rejects_foreign_scope_and_never_synthesizes_identity_from_partial_hints()
    {
        let tree = TestTree::new("wrong-scope");
        let stores = TestStores::new(&tree, "stores");
        let app_data = tree.dir("app-data");
        let real_repo = tree.dir("real-repo");
        let symlink_repo = tree.join("symlink-repo");
        symlink(&real_repo, &symlink_repo).expect("create symlink repo");
        let source_id = stores.canonical_source_id();

        // 1. Write a native sample belonging to a FOREIGN `source_id` into `stores.state`.
        let foreign_chat = WorkspaceChatIdentity::new(
            "src_ffffffffffffffffffffffffffffffff",
            "bnd_foreign",
            "0196ed00-0000-7000-8000-000000000401",
            &path_text(&real_repo),
        )
        .expect("foreign chat id");
        let now_ms = current_observation_time_ms();
        write_workspace_native_sample_sidecar(
            &stores.state,
            &make_native_sample(
                foreign_chat,
                "epoch_for_1",
                SampleTiming {
                    sequence: 1,
                    observed_at_ms: now_ms - 200,
                    last_success_at_ms: now_ms - 200,
                },
                WorkspaceAvailabilityState::Available,
                WorkspaceActivityState::Idle,
                WorkspaceConfiguredSelection::unavailable(),
                None,
            ),
        )
        .expect("write foreign sample");

        // 2. Write a coworker ledger where a job has a mismatched foreign `thread_uuid` and a
        //    second job is built canonically with `real_repo` then tampered ONLY at the raw
        //    stored-ledger JSON boundary to carry a symlink `repository_path`.
        let job_wrong_thread = make_coworker_job(
            "job_wrong_thread",
            "req_wrong_thread",
            "bnd_scope_test",
            "0196ed00-0000-7000-8000-000000000499",
            &real_repo,
            "Mismatched thread job",
            CoworkerJobPhase::Planning,
        );
        let job_symlink_repo = make_coworker_job(
            "job_symlink_repo",
            "req_symlink_repo",
            "bnd_scope_test",
            "0196ed00-0000-7000-8000-000000000402",
            &real_repo,
            "Symlink repo job",
            CoworkerJobPhase::Planning,
        );
        job_symlink_repo.validate().expect("valid canonical job");
        let base_ledger = CoworkerBindingLedger {
            schema_version: COWORKER_WORKFLOW_SCHEMA_VERSION,
            binding_id: "bnd_scope_test".to_string(),
            thread_uuid: Some("0196ed00-0000-7000-8000-000000000402".to_string()),
            ledger_revision: 1,
            planning_grants: Vec::new(),
            architect_advice: Vec::new(),
            jobs: vec![job_wrong_thread, job_symlink_repo],
            admission_markers: BTreeMap::new(),
            external_resolutions: Vec::new(),
        };
        let ledger_path = write_coworker_ledger(&stores.plans, &base_ledger);
        let mut raw_ledger = serde_json::to_value(&base_ledger).expect("ledger json");
        let real_repo_text = path_text(&real_repo);
        assert_eq!(
            raw_ledger["jobs"][1]["work_brief"]["project_base"]["repository_path"].as_str(),
            Some(real_repo_text.as_str())
        );
        raw_ledger["jobs"][1]["work_brief"]["project_base"]["repository_path"] =
            serde_json::Value::String(path_text(&symlink_repo));
        let tampered_bytes = serde_json::to_vec_pretty(&raw_ledger).expect("json bytes");
        fs::write(&ledger_path, &tampered_bytes).expect("write tampered ledger");
        set_mode(&ledger_path, 0o600);

        // 3. Create an unbound legacy draft plan (has `binding_id` and title, but NO `thread_uuid` or `project_path`).
        let plan_store = PlanStore::open(&stores.plans).expect("open PlanStore");
        plan_store
            .change_at(
                0,
                PlanChange::SaveDraft {
                    plan_id: "plan_unbound_draft".to_string(),
                    binding_id: "bnd_unbound_only".to_string(),
                    profile_id: "profile-main".to_string(),
                    profile_revision: 1,
                    summary: "Unbound draft summary".to_string(),
                    tasks: vec![PlanTask {
                        id: "t1".to_string(),
                        title: "Draft task".to_string(),
                        instruction: "Hidden instruction".to_string(),
                        role: WorkflowRole::Coder,
                        difficulty: Difficulty::Easy,
                        depends_on: Vec::new(),
                        allowed_write_paths: vec!["src/lib.rs".to_string()],
                    }],
                },
                1_700_000_200_000,
            )
            .expect("save unbound draft");
        drop(plan_store);

        let service = ObservationService::new(stores.config(&app_data));
        let snap = service
            .workspace_snapshot(None)
            .expect("workspace_snapshot");

        // Foreign sample, wrong-thread job,symlink-repo job, and unbound draft must produce ZERO chats.
        assert!(
            snap.chats.is_empty(),
            "expected no verified chats, got {:?}",
            snap.chats
        );
        assert!(snap.native_samples.is_empty());
        assert!(
            snap.job_histories
                .iter()
                .all(|h| h.job.job_id != "job_wrong_thread" && h.job.job_id != "job_symlink_repo"),
            "tampered coworker jobs must not enter workspace job_histories"
        );

        let draft_hist = snap
            .job_histories
            .iter()
            .find(|h| h.job.source_id == source_id && h.job.job_id == "plan_unbound_draft")
            .expect("legacy unbound draft history");
        assert!(
            draft_hist.job.chat_identity.is_none(),
            "must never synthesize chat_identity from source_id, binding_id alone, title, or job_id"
        );

        let draft_msg = snap
            .messages
            .items
            .iter()
            .find(|m| m.source_record_id == "plan_unbound_draft_r1")
            .expect("draft plan summary message");
        assert!(draft_msg.scope.chat_identity.is_none());
        assert!(draft_msg
            .completeness
            .missing_fields
            .contains(&"thread_uuid".to_string()));
        assert!(draft_msg
            .completeness
            .missing_fields
            .contains(&"canonical_project_scope".to_string()));
    }

    #[test]
    fn workspace_snapshot_reconciles_epoch_and_sequence_and_evaluates_staleness() {
        let tree = TestTree::new("epoch-and-staleness");
        let stores = TestStores::new(&tree, "stores");
        let app_data = tree.dir("app-data");
        let repo_live = tree.dir("repo-live");
        let repo_stale = tree.dir("repo-stale");
        let source_id = stores.canonical_source_id();

        let now_ms = current_observation_time_ms();
        let live_chat = WorkspaceChatIdentity::new(
            &source_id,
            "bnd_seq_live",
            "0196ed00-0000-7000-8000-000000000501",
            &path_text(&repo_live),
        )
        .expect("live chat");
        let stale_chat = WorkspaceChatIdentity::new(
            &source_id,
            "bnd_seq_stale",
            "0196ed00-0000-7000-8000-000000000502",
            &path_text(&repo_stale),
        )
        .expect("stale chat");

        let write_out = write_workspace_native_sample_sidecar(
            &stores.state,
            &make_native_sample(
                live_chat.clone(),
                "epoch_01",
                SampleTiming {
                    sequence: 5,
                    observed_at_ms: now_ms - 500,
                    last_success_at_ms: now_ms - 500,
                },
                WorkspaceAvailabilityState::Available,
                WorkspaceActivityState::Working,
                WorkspaceConfiguredSelection::verified(Some("gpt-6-astra"), Some("high")),
                None,
            ),
        )
        .expect("write initial sample");

        let stale_ts = now_ms - 25_000;
        write_workspace_native_sample_sidecar(
            &stores.state,
            &make_native_sample(
                stale_chat.clone(),
                "epoch_stale_01",
                SampleTiming {
                    sequence: 2,
                    observed_at_ms: stale_ts,
                    last_success_at_ms: stale_ts,
                },
                WorkspaceAvailabilityState::Available,
                WorkspaceActivityState::Working,
                WorkspaceConfiguredSelection::verified(Some("gpt-6-astra"), Some("high")),
                None,
            ),
        )
        .expect("write stale sample");

        let service = ObservationService::new(stores.config(&app_data));
        let snap1 = service.workspace_snapshot(None).expect("snap1");

        let stale_summary = snap1
            .chats
            .iter()
            .find(|c| c.identity == stale_chat)
            .expect("stale chat summary");
        assert_eq!(
            stale_summary.availability,
            WorkspaceAvailabilityState::Stale
        );
        assert_eq!(stale_summary.activity, WorkspaceActivityState::Unknown);
        assert_eq!(
            stale_summary.configured_selection.evidence,
            WorkspaceSelectionEvidence::Unavailable
        );
        let stale_raw = snap1
            .native_samples
            .iter()
            .find(|s| s.chat_identity == stale_chat)
            .expect("stale raw sample");
        assert_eq!(stale_raw.observed_at_ms, Some(stale_ts));
        assert_eq!(stale_raw.last_success_at_ms, Some(stale_ts));

        // Overwrite the sidecar directly on disk with a regressed sequence (`seq = 3 < 5`) in `epoch_01`.
        let regressed = make_native_sample(
            live_chat.clone(),
            "epoch_01",
            SampleTiming {
                sequence: 3,
                observed_at_ms: now_ms - 400,
                last_success_at_ms: now_ms - 400,
            },
            WorkspaceAvailabilityState::Available,
            WorkspaceActivityState::Idle,
            WorkspaceConfiguredSelection::unavailable(),
            None,
        );
        let regressed_bytes =
            serialize_workspace_native_sample_sidecar(&regressed).expect("serialize regressed");
        fs::write(&write_out.path, &regressed_bytes).expect("overwrite sidecar with stale seq");
        set_mode(&write_out.path, 0o600);

        let snap2 = service.workspace_snapshot(None).expect("snap2");
        let retained_live = snap2
            .native_samples
            .iter()
            .find(|s| s.chat_identity == live_chat)
            .expect("retained sample");
        assert_eq!(
            retained_live.sequence, 5,
            "regressed sequence within same producer_epoch must be rejected"
        );
        let live_summary_2 = snap2
            .chats
            .iter()
            .find(|c| c.identity == live_chat)
            .expect("live summary 2");
        assert_eq!(live_summary_2.activity, WorkspaceActivityState::Working);
        assert!(snap2
            .observation
            .warnings
            .iter()
            .any(|w| w.contains("regressed native chat sample")));

        // Rotate `producer_epoch` to `epoch_02` with sequence reset to `1` and non-older `observed_at_ms`.
        let new_epoch_sample = make_native_sample(
            live_chat.clone(),
            "epoch_02",
            SampleTiming {
                sequence: 1,
                observed_at_ms: now_ms - 100,
                last_success_at_ms: now_ms - 100,
            },
            WorkspaceAvailabilityState::Available,
            WorkspaceActivityState::WaitingForInput,
            WorkspaceConfiguredSelection::verified(Some("gpt-6-astra"), Some("high")),
            None,
        );
        write_workspace_native_sample_sidecar(&stores.state, &new_epoch_sample)
            .expect("write rotated epoch sample");

        let snap3 = service.workspace_snapshot(None).expect("snap3");
        let rotated_live = snap3
            .native_samples
            .iter()
            .find(|s| s.chat_identity == live_chat)
            .expect("rotated sample");
        assert_eq!(rotated_live.producer_epoch, "epoch_02");
        assert_eq!(rotated_live.sequence, 1);
        let live_summary_3 = snap3
            .chats
            .iter()
            .find(|c| c.identity == live_chat)
            .expect("live summary 3");
        assert_eq!(
            live_summary_3.activity,
            WorkspaceActivityState::WaitingForInput
        );
    }

    #[test]
    fn workspace_snapshot_never_fabricates_acceptance_from_unproved_receipt_ids_and_supports_job_filter(
    ) {
        let tree = TestTree::new("non-fabricated-acceptance");
        let stores = TestStores::new(&tree, "stores");
        let app_data = tree.dir("app-data");
        let repo = tree.dir("repo-closure");
        let source_id = stores.canonical_source_id();
        let binding_id = "bnd_unproved_closure";
        let thread_uuid = "0196ed00-0000-7000-8000-000000000601";

        let mut job_unproved = make_coworker_job(
            "job_unproved_01",
            "req_unproved_01",
            binding_id,
            thread_uuid,
            &repo,
            "Claims completion without receipt stores",
            CoworkerJobPhase::Completed,
        );
        job_unproved.approval_linkage = Some(FrozenApprovalLinkage {
            approval_id: "apr_unproved_01".to_string(),
            approval_subject_digest:
                "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff".to_string(),
            plan_id: "plan_unproved_01".to_string(),
            plan_revision: 1,
            plan_digest: "9999999999999999999999999999999999999999999999999999999999999999"
                .to_string(),
            project_base: sample_project_base(&repo),
            profile_id: "prof-test".to_string(),
            registry_revision: 1,
            policy_id: "pol-test".to_string(),
            policy_digest: "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
                .to_string(),
            approved_task_ids: vec!["task-1".to_string()],
            approved_write_paths: vec!["src/lib.rs".to_string()],
            controller_envelope: None,
        });
        job_unproved.tasks = vec![CoworkerTaskRecord {
            task_id: "task-1".to_string(),
            task_digest: "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
                .to_string(),
            role: WorkflowRole::Coder,
            difficulty: Difficulty::Medium,
            selected_choice: sample_choice(),
            depends_on: Vec::new(),
            write_paths: vec!["src/lib.rs".to_string()],
            owned_interfaces: Vec::new(),
            consumed_interfaces: Vec::new(),
            stage: CoworkerTaskStage::Integrated,
            stage_before_hold: None,
            current_attempt_no: 1,
            active_candidate_id: Some("cnd_task-1".to_string()),
            accepted_candidate_id: Some("cnd_task-1".to_string()),
            dependency_input_commit: None,
            dependency_input_tree_sha: None,
            accepted_predecessor_receipts: Vec::new(),
            attempts: Vec::new(),
            candidates: vec![TaskCandidateRef {
                candidate_id: "cnd_task-1".to_string(),
                task_id: "task-1".to_string(),
                attempt_no: 1,
                base_commit: "1111111111111111111111111111111111111111".to_string(),
                head_commit: "3333333333333333333333333333333333333333".to_string(),
                tree_sha: "4444444444444444444444444444444444444444".to_string(),
                diff_digest: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                    .to_string(),
                write_paths: vec!["src/lib.rs".to_string()],
                check_evidence_digests: vec![
                    "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".to_string(),
                ],
                review_subject_digest: Some(
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc".to_string(),
                ),
                review_verdict: Some(StructuredReviewVerdict {
                    verdict_id: "vrd_task-1".to_string(),
                    task_id: "task-1".to_string(),
                    attempt_no: 1,
                    candidate_id: "cnd_task-1".to_string(),
                    base_commit: "1111111111111111111111111111111111111111".to_string(),
                    task_head_commit: "3333333333333333333333333333333333333333".to_string(),
                    task_tree_sha: "4444444444444444444444444444444444444444".to_string(),
                    diff_digest: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                        .to_string(),
                    review_subject_digest:
                        "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
                            .to_string(),
                    policy_digest:
                        "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
                            .to_string(),
                    outcome: ReviewVerdictOutcome::Accept,
                    findings: Vec::new(),
                    required_in_scope_fixes: Vec::new(),
                    conflicting_paths_or_interfaces: Vec::new(),
                    prose_summary: Some("Looks good in prose only.".to_string()),
                    prose_may_advance_acceptance: false,
                }),
                review_receipt_id: Some("rev_plausible_fake_01".to_string()),
                integration_receipt_id: Some("int_plausible_fake_01".to_string()),
            }],
            active_hold_ids: Vec::new(),
            unresolved_outbox_id: None,
        }];

        let mut combined = CombinedCandidateIdentity {
            combined_candidate_id: "cmb_unproved_01".to_string(),
            request_key: "req_cmb_unproved_01".to_string(),
            job_id: "job_unproved_01".to_string(),
            job_revision: 1,
            project_base: sample_project_base(&repo),
            final_commit_sha: Some("5555555555555555555555555555555555555555".to_string()),
            final_tree_sha: "6666666666666666666666666666666666666666".to_string(),
            plan_id: "plan_unproved_01".to_string(),
            plan_revision: 1,
            plan_digest: "9999999999999999999999999999999999999999999999999999999999999999"
                .to_string(),
            approval_id: "apr_unproved_01".to_string(),
            approval_subject_digest:
                "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff".to_string(),
            scope_policy_revision: 1,
            policy_id: "pol-test".to_string(),
            policy_digest: "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
                .to_string(),
            accepted_predecessor_receipts: vec![AcceptedPredecessorReceiptRef {
                task_id: "task-1".to_string(),
                candidate_id: "cnd_task-1".to_string(),
                head_commit: "3333333333333333333333333333333333333333".to_string(),
                tree_sha: "4444444444444444444444444444444444444444".to_string(),
                review_subject_digest:
                    "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc".to_string(),
                review_receipt_id: "rev_plausible_fake_01".to_string(),
                integration_receipt_id: "int_plausible_fake_01".to_string(),
            }],
            check_evidence: vec![CandidateCheckEvidence {
                check_id: "cargo_test".to_string(),
                command_summary: "cargo test".to_string(),
                passed: true,
                exit_code: 0,
                evidence_digest: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
                    .to_string(),
            }],
            candidate_digest: String::new(),
            closure_reservation_id: Some("cls_plausible_fake_01".to_string()),
            status: CombinedCandidateStatus::ClosureAccepted,
        };
        combined.candidate_digest = combined.compute_candidate_digest().expect("cmb digest");
        job_unproved.combined_candidates.push(combined);

        let job_planning = make_coworker_job(
            "job_sibling_planning",
            "req_sibling_planning",
            binding_id,
            thread_uuid,
            &repo,
            "Sibling planning brief",
            CoworkerJobPhase::Planning,
        );

        let ledger = CoworkerBindingLedger {
            schema_version: COWORKER_WORKFLOW_SCHEMA_VERSION,
            binding_id: binding_id.to_string(),
            thread_uuid: Some(thread_uuid.to_string()),
            ledger_revision: 1,
            planning_grants: Vec::new(),
            architect_advice: Vec::new(),
            jobs: vec![job_unproved, job_planning],
            admission_markers: BTreeMap::new(),
            external_resolutions: Vec::new(),
        };
        ledger.validate(binding_id).expect("valid ledger");
        write_coworker_ledger(&stores.plans, &ledger);

        // Prove the fixture authority directory starts empty, then remove it so the initial
        // observation scenario exercises an actually absent authority store rather than an
        // existing empty store disproving `apr_unproved_01`.
        assert!(
            fs::read_dir(&stores.authority)
                .expect("read fixture authority dir")
                .next()
                .is_none(),
            "fixture authority dir must start empty before removal"
        );
        fs::remove_dir(&stores.authority).expect("remove empty fixture authority dir");
        assert!(!stores.authority.exists());

        let chat_identity =
            WorkspaceChatIdentity::new(&source_id, binding_id, thread_uuid, &path_text(&repo))
                .expect("valid chat identity");
        let history_stores = WorkspaceHistoryStores::new(&stores.plans)
            .with_authority_dir(&stores.authority)
            .with_sessions_dir(&stores.sessions);

        let missing_res = read_scoped_workspace_job_histories(&chat_identity, &history_stores);
        let missing_auth_read = missing_res.expect("scoped read with absent authority");
        assert!(!stores.authority.exists());
        assert!(missing_auth_read.degraded);
        assert_eq!(missing_auth_read.rejected_scope_count, 0);
        assert!(missing_auth_read
            .diagnostics
            .iter()
            .any(|d| d.kind == WorkspaceHistoryDiagnosticKind::MissingStore
                && d.message.contains("authority store directory is missing")));
        assert!(missing_auth_read.diagnostics.iter().any(|d| d.kind
            == WorkspaceHistoryDiagnosticKind::AcceptanceVerificationFailed
            && d.job_id.as_deref() == Some("job_unproved_01")));

        let unproved_hist = missing_auth_read
            .jobs
            .iter()
            .find(|h| h.job.job_id == "job_unproved_01")
            .expect("unproved job history");
        assert_eq!(
            unproved_hist.acceptance_proof.status,
            WorkspaceAcceptanceStatus::Unknown,
            "plausible receipt IDs without backing closure/receipt stores must never verify as accepted"
        );
        assert_ne!(unproved_hist.job.state, ObservationJobState::Completed);
        assert_eq!(
            unproved_hist.tasks[0].acceptance_proof.status,
            WorkspaceAcceptanceStatus::Unknown
        );

        let service = ObservationService::new(stores.config(&app_data));
        let snap_absent_auth = service
            .workspace_snapshot(None)
            .expect("workspace_snapshot with absent authority");
        assert!(!stores.authority.exists());
        let absent_src = snap_absent_auth
            .observation
            .sources
            .iter()
            .find(|s| s.id == source_id)
            .expect("default source listed when authority store is absent");
        assert_eq!(
            absent_src.availability,
            ObservationSourceAvailability::Unavailable
        );
        assert!(!snap_absent_auth.observation.warnings.is_empty());
        assert!(
            snap_absent_auth
                .messages
                .items
                .iter()
                .all(|m| m.source_kind != WorkspaceMessageSourceKind::ClosureSummary),
            "unverified closure must never emit ClosureSummary"
        );

        // Recreate a valid empty 0700 authority directory and read again: now the present
        // store disproves the nonexistent `apr_unproved_01`, omitting `job_unproved_01`.
        let recreated_authority = tree.dir("stores/authority");
        assert_eq!(recreated_authority, stores.authority);
        assert!(fs::read_dir(&stores.authority)
            .expect("read recreated authority dir")
            .next()
            .is_none());

        let empty_res = read_scoped_workspace_job_histories(&chat_identity, &history_stores);
        let empty_auth_read = empty_res.expect("scoped read with empty authority");
        assert_eq!(empty_auth_read.rejected_scope_count, 1);
        assert!(
            empty_auth_read
                .jobs
                .iter()
                .all(|h| h.job.job_id != "job_unproved_01"),
            "job with nonexistent approval must be omitted when authority store is empty"
        );
        assert!(empty_auth_read.diagnostics.iter().any(|d| d.kind
            == WorkspaceHistoryDiagnosticKind::ApprovalVerificationFailed
            && d.job_id.as_deref() == Some("job_unproved_01")));

        let snap = service
            .workspace_snapshot(None)
            .expect("workspace_snapshot");
        assert!(
            snap.job_histories
                .iter()
                .all(|h| h.job.job_id != "job_unproved_01"),
            "workspace_snapshot must omit job with nonexistent approval in empty authority store"
        );
        assert!(snap
            .job_histories
            .iter()
            .any(|h| h.job.job_id == "job_sibling_planning"));
        assert!(snap
            .observation
            .warnings
            .iter()
            .any(|w| w.contains("job_unproved_01") && w.contains("approval_id was not found")));
        assert!(
            snap.messages
                .items
                .iter()
                .all(|m| m.source_kind != WorkspaceMessageSourceKind::ClosureSummary),
            "unverified closure must never emit ClosureSummary"
        );

        // Filtered request scopes `job_histories` and `messages` to the requested job.
        let filtered = service
            .workspace_snapshot(Some(ObservationSnapshotRequest {
                source_id: Some(source_id),
                job_id: Some("job_sibling_planning".to_string()),
                cursor: None,
                limit: Some(25),
            }))
            .expect("filtered workspace_snapshot");
        assert_eq!(filtered.job_histories.len(), 1);
        assert_eq!(filtered.job_histories[0].job.job_id, "job_sibling_planning");
        assert!(filtered
            .messages
            .items
            .iter()
            .all(|m| m.scope.job_id.as_deref() == Some("job_sibling_planning")));

        // `job_id` without `source_id` is rejected identically to legacy `snapshot`.
        let invalid_err = service
            .workspace_snapshot(Some(ObservationSnapshotRequest {
                source_id: None,
                job_id: Some("job_sibling_planning".to_string()),
                cursor: None,
                limit: None,
            }))
            .expect_err("job_id without source_id must fail");
        assert_eq!(invalid_err.code, "invalid_input");
    }

    #[test]
    fn workspace_snapshot_legacy_draft_and_unapproved_plans_stay_informational_planning() {
        let tree = TestTree::new("legacy-informational-planning");
        let stores = TestStores::new(&tree, "stores");
        let app_data = tree.dir("app-data");
        let binding_id = "bnd_ws_legacy_info_01";

        let plan_store = PlanStore::open(&stores.plans).expect("open legacy informational plans");
        plan_store
            .change_at(
                0,
                PlanChange::SaveDraft {
                    plan_id: "plan_ws_legacy_info_draft".to_string(),
                    binding_id: binding_id.to_string(),
                    profile_id: "profile-main".to_string(),
                    profile_revision: 1,
                    summary: "Legacy informational draft summary".to_string(),
                    tasks: vec![legacy_plan_task("task-legacy-draft", "Legacy draft task")],
                },
                1_700_000_320_000,
            )
            .expect("save informational legacy draft");
        let unapproved = plan_store
            .change_at(
                0,
                PlanChange::SaveDraft {
                    plan_id: "plan_ws_legacy_info_unapproved".to_string(),
                    binding_id: binding_id.to_string(),
                    profile_id: "profile-main".to_string(),
                    profile_revision: 1,
                    summary: "Legacy informational unapproved summary".to_string(),
                    tasks: vec![legacy_plan_task(
                        "task-legacy-unapproved",
                        "Legacy unapproved task",
                    )],
                },
                1_700_000_321_000,
            )
            .expect("save informational legacy unapproved plan");
        plan_store
            .change_at(
                unapproved.revision,
                PlanChange::Publish {
                    plan_id: unapproved.plan_id.clone(),
                    revision: unapproved.revision,
                },
                1_700_000_321_500,
            )
            .expect("publish informational legacy unapproved plan");
        drop(plan_store);

        let before_read = snapshot_tree_fingerprints(tree.path());
        let service = ObservationService::new(stores.config(&app_data));
        let snap = service
            .workspace_snapshot(None)
            .expect("workspace_snapshot with informational legacy plans");
        let after_read = snapshot_tree_fingerprints(tree.path());
        assert_eq!(
            before_read, after_read,
            "informational legacy fallback reads must not write files"
        );

        for (job_id, expected_approval, task_id) in [
            ("plan_ws_legacy_info_draft", "draft", "task-legacy-draft"),
            (
                "plan_ws_legacy_info_unapproved",
                "unapproved",
                "task-legacy-unapproved",
            ),
        ] {
            let history = snap
                .job_histories
                .iter()
                .find(|history| history.job.job_id == job_id)
                .unwrap_or_else(|| panic!("missing informational legacy history {job_id}"));
            assert_eq!(history.job.state, ObservationJobState::Planning);
            assert_eq!(history.job.approval_status, expected_approval);
            assert_eq!(history.job.execution_status, "not_started");
            assert!(
                history.external_resolutions.is_empty(),
                "the informational fixture has no external resolution receipt"
            );
            assert!(
                history.current_attention.is_none(),
                "unapproved/not_started job {job_id} must not invent current attention"
            );
            assert_eq!(history.tasks.len(), 1);
            let task = &history.tasks[0];
            assert_eq!(task.task_id, task_id);
            assert_eq!(task.status, "not_approved");
            assert!(
                task.current_attention.is_none(),
                "unapproved task {task_id} must remain informational"
            );
            assert_eq!(
                task.acceptance_proof.status,
                WorkspaceAcceptanceStatus::Unknown,
                "informational planning must not claim acceptance"
            );
        }
        assert!(
            snap.chats.is_empty(),
            "unapproved plan-only fixtures have no verified chat identity"
        );
    }

    #[test]
    fn workspace_legacy_fallback_keeps_unknown_observation_informational() {
        let job = legacy_observation_job(
            "job_legacy_unknown_information",
            ObservationJobState::Unknown,
            "unknown",
            "unknown",
            vec![
                legacy_observation_task("task-legacy-unknown", "Legacy unknown task", "unknown"),
                legacy_observation_task(
                    "task-legacy-not-approved",
                    "Legacy not approved task",
                    "not_approved",
                ),
                legacy_observation_task(
                    "task-legacy-not-started",
                    "Legacy not started task",
                    "not_started",
                ),
            ],
        );

        let history = super::super::build_legacy_fallback_job_history(&job, None, None);
        assert_eq!(history.job.state, ObservationJobState::Unknown);
        assert_eq!(history.job.approval_status, "unknown");
        assert_eq!(history.job.execution_status, "unknown");
        assert!(history.job.chat_identity.is_none());
        assert!(
            history.current_attention.is_none(),
            "generic unknown job state must stay informational"
        );
        assert!(history.external_resolutions.is_empty());

        let unknown_task = &history.tasks[0];
        assert_eq!(unknown_task.task_id, "task-legacy-unknown");
        assert_eq!(unknown_task.status, "unknown");
        assert!(
            unknown_task.current_attention.is_none(),
            "unclassified unknown task evidence must not invent a human request"
        );
        assert_eq!(
            unknown_task.acceptance_proof.status,
            WorkspaceAcceptanceStatus::Unknown
        );

        let not_approved_task = &history.tasks[1];
        assert_eq!(not_approved_task.task_id, "task-legacy-not-approved");
        assert_eq!(not_approved_task.status, "not_approved");
        assert!(not_approved_task.current_attention.is_none());
        assert_eq!(
            not_approved_task.acceptance_proof.status,
            WorkspaceAcceptanceStatus::Unknown
        );

        let not_started_task = &history.tasks[2];
        assert_eq!(not_started_task.task_id, "task-legacy-not-started");
        assert_eq!(not_started_task.status, "not_started");
        assert!(not_started_task.current_attention.is_none());
        assert_eq!(
            not_started_task.acceptance_proof.status,
            WorkspaceAcceptanceStatus::Unknown
        );
    }

    #[test]
    fn workspace_legacy_fallback_preserves_actionable_evidence_without_id_prose() {
        let opaque_ids = [
            "task-legacy-failed-opaque",
            "task-legacy-timeout-opaque",
            "task-legacy-review-opaque",
            "task-legacy-native-opaque",
            "task-legacy-not-approved-opaque",
            "task-legacy-unknown-opaque",
        ];
        let job = legacy_observation_job(
            "job_legacy_actionable_information",
            ObservationJobState::NeedsUser,
            "approved",
            "unknown",
            vec![
                legacy_observation_task(opaque_ids[0], "Legacy failed task", "failed"),
                legacy_observation_task(opaque_ids[1], "Legacy timed out task", "timed_out"),
                legacy_observation_task(opaque_ids[2], "Legacy review task", "ready_for_review"),
                legacy_observation_task(
                    opaque_ids[3],
                    "Legacy native task",
                    "native_route_required",
                ),
                legacy_observation_task(opaque_ids[4], "Legacy not approved task", "not_approved"),
                legacy_observation_task(opaque_ids[5], "Legacy unknown task", "unknown"),
            ],
        );

        let history = super::super::build_legacy_fallback_job_history(&job, None, None);
        let first_task_attention = history.tasks[0]
            .current_attention
            .as_ref()
            .expect("the first failed legacy task must carry concrete attention");
        assert_eq!(
            first_task_attention.kind,
            WorkspaceAttentionKind::BlockedFailure
        );
        assert_eq!(
            first_task_attention.reason,
            "A task is recorded as failed or timed out in the legacy observation."
        );
        let aggregate_attention = history.current_attention.as_ref().expect(
            "a NeedsUser fallback without receipts must retain the first residual task attention",
        );
        assert_eq!(
            aggregate_attention, first_task_attention,
            "the job aggregate must copy the exact existing first task attention"
        );
        assert_eq!(
            aggregate_attention.updated_at_ms,
            Some(1_700_000_300_000),
            "the aggregate must retain the fixture's existing transition timestamp"
        );
        assert_eq!(aggregate_attention.next_step, None);
        assert!(
            aggregate_attention.blocking_hold_ids.is_empty(),
            "the aggregate must not invent blocking holds"
        );
        assert!(
            aggregate_attention.blocking_outbox_ids.is_empty(),
            "the aggregate must not invent unresolved outbox ids"
        );
        assert_eq!(
            aggregate_attention.question_id, None,
            "the aggregate must not invent a question id"
        );
        for (task_id, expected_status, expected_kind) in [
            (
                opaque_ids[0],
                "failed",
                WorkspaceAttentionKind::BlockedFailure,
            ),
            (
                opaque_ids[1],
                "timed_out",
                WorkspaceAttentionKind::BlockedFailure,
            ),
            (
                opaque_ids[2],
                "ready_for_review",
                WorkspaceAttentionKind::ReviewRequired,
            ),
            (
                opaque_ids[3],
                "native_route_required",
                WorkspaceAttentionKind::NeedsUserInput,
            ),
        ] {
            let task = history
                .tasks
                .iter()
                .find(|task| task.task_id == task_id)
                .unwrap_or_else(|| panic!("missing actionable legacy task {task_id}"));
            assert_eq!(task.status, expected_status);
            let attention = task
                .current_attention
                .as_ref()
                .unwrap_or_else(|| panic!("missing actionable attention for {task_id}"));
            assert_eq!(attention.kind, expected_kind);
            assert!(
                !attention.reason.contains(task_id),
                "ordinary reason prose must not repeat opaque task id {task_id}"
            );
            for opaque_id in opaque_ids {
                assert!(
                    !attention.reason.contains(opaque_id),
                    "ordinary reason prose must not repeat any opaque task id"
                );
            }
        }
        for task_id in [opaque_ids[4], opaque_ids[5]] {
            let task = history
                .tasks
                .iter()
                .find(|task| task.task_id == task_id)
                .unwrap_or_else(|| panic!("missing informational legacy task {task_id}"));
            assert!(
                task.current_attention.is_none(),
                "informational task {task_id} must not invent attention"
            );
            assert_eq!(
                task.acceptance_proof.status,
                WorkspaceAcceptanceStatus::Unknown
            );
        }

        let needs_user_job = legacy_observation_job(
            "job_legacy_needs_user_fallback",
            ObservationJobState::NeedsUser,
            "approved",
            "not_started",
            vec![legacy_observation_task(
                "task-legacy-informational-fallback",
                "Legacy informational task",
                "not_approved",
            )],
        );
        let needs_user_history =
            super::super::build_legacy_fallback_job_history(&needs_user_job, None, None);
        let needs_user_attention = needs_user_history
            .current_attention
            .as_ref()
            .expect("explicit NeedsUser job state must keep its actionable fallback");
        assert!(!needs_user_attention
            .reason
            .contains("job_legacy_needs_user_fallback"));
        assert!(!needs_user_attention
            .reason
            .contains("task-legacy-informational-fallback"));
        assert!(
            needs_user_history
                .tasks
                .iter()
                .all(|task| task.current_attention.is_none()),
            "the NeedsUser fallback must not fabricate task-level attention"
        );

        let failed_job = legacy_observation_job(
            "job_legacy_failed_fallback",
            ObservationJobState::Failed,
            "approved",
            "failed",
            vec![legacy_observation_task(
                "task-legacy-informational-failed-job",
                "Legacy informational task",
                "not_approved",
            )],
        );
        let failed_history =
            super::super::build_legacy_fallback_job_history(&failed_job, None, None);
        assert_eq!(
            failed_history
                .current_attention
                .as_ref()
                .map(|attention| attention.kind),
            Some(WorkspaceAttentionKind::BlockedFailure)
        );
    }

    #[test]
    fn workspace_snapshot_projects_real_legacy_plan_external_resolution_without_coworker_job() {
        let tree = TestTree::new("legacy-external-resolution");
        let stores = TestStores::new(&tree, "stores");
        let app_data = tree.dir("app-data");
        let project = tree.dir("legacy-project");
        fs::write(project.join(".git"), b"gitdir: disposable fixture\n")
            .expect("write disposable legacy .git marker");
        set_mode(&project.join(".git"), 0o600);
        let binding_id = "bnd_ws_legacy_external_01";
        let thread_uuid = "0196ed00-0000-7000-8000-000000000701";
        let (plan, _approval) =
            write_legacy_plan_and_approval(&stores, binding_id, thread_uuid, &project);

        let external_service = ExternalResolutionService::new(
            &stores.plans,
            &stores.authority,
            &stores.registry,
            Some(&stores.sessions),
        )
        .expect("open legacy external resolution service");
        let request = RecordExternalResolutionRequest {
            binding_id: binding_id.to_string(),
            thread_uuid: thread_uuid.to_string(),
            canonical_repo_root: project.clone(),
            target: ExternalResolutionTarget::LegacyPlan {
                plan_id: plan.plan_id.clone(),
                plan_revision: plan.revision,
            },
            scope: ExternalResolutionScope::FullJob,
            expected_ledger_revision: None,
            expected_job_revision: None,
            expected_runtime_revision: None,
            request_key: "req_ws_legacy_external_01".to_string(),
            created_at_ms: 1_700_000_400_000,
            explanation: "Legacy plan was resolved outside Threadlane.".to_string(),
            evidence_refs: vec![ExternalResolutionEvidenceRef::ArtifactRef {
                reference: "issue-legacy-ws-7".to_string(),
            }],
        };
        let preview = external_service
            .preview(&request)
            .expect("preview legacy external resolution");
        let receipt = external_service
            .record(
                &request,
                &ExternalResolutionConfirmation {
                    trusted_local_attested: true,
                    thread_uuid: preview.thread_uuid.clone(),
                    preview_digest: preview.preview_digest.clone(),
                },
            )
            .expect("record legacy external resolution");
        let before_read = snapshot_tree_fingerprints(tree.path());

        let service = ObservationService::new(stores.config(&app_data));
        let snap = service
            .workspace_snapshot(None)
            .expect("workspace_snapshot with legacy external resolution");
        let after_read = snapshot_tree_fingerprints(tree.path());
        assert_eq!(
            before_read, after_read,
            "legacy fallback history reads must not create locks, caches, or other files"
        );

        let history = snap
            .job_histories
            .iter()
            .find(|history| history.job.job_id == plan.plan_id)
            .expect("legacy fallback job history");
        assert_eq!(history.job.source_id, stores.canonical_source_id());
        assert_eq!(
            history.links.source_plan_id.as_deref(),
            Some(plan.plan_id.as_str())
        );
        assert_eq!(history.links.source_plan_revision, Some(plan.revision));
        assert_eq!(
            history
                .job
                .chat_identity
                .as_ref()
                .map(|id| id.binding_id.as_str()),
            Some(binding_id)
        );
        assert_eq!(history.external_resolutions.len(), 1);
        let resolution = &history.external_resolutions[0];
        assert_eq!(resolution.receipt_id, receipt.receipt_id);
        assert_eq!(
            resolution.applicability,
            WorkspaceExternalResolutionApplicability::Applicable
        );
        assert_eq!(resolution.scope, WorkspaceExternalResolutionScope::Job);
        assert!(history.current_attention.is_none());
        assert_eq!(history.job.state, ObservationJobState::Unknown);
        assert_eq!(history.job.execution_status, "resolved_externally");
        assert_eq!(
            history.acceptance_proof.status,
            WorkspaceAcceptanceStatus::Unknown
        );
        assert_eq!(
            history.tasks[0].status, "native_route_required",
            "legacy fallback must preserve the original task outcome"
        );

        assert!(snap.observation.jobs.iter().any(|job| {
            job.id == plan.plan_id
                && job.state == ObservationJobState::Unknown
                && job.execution_status == "resolved_externally"
        }));
        assert!(snap.messages.items.iter().any(|message| {
            message.source_record_id == receipt.receipt_id
                && message.scope.job_id.as_deref() == Some(plan.plan_id.as_str())
                && message.summary == resolution.summary
        }));
        assert!(snap.messages.items.iter().any(|message| {
            message.source_kind == WorkspaceMessageSourceKind::PlanSummary
                && message.summary == "Legacy plan-only workspace summary"
        }));
    }

    #[test]
    fn workspace_snapshot_legacy_subset_full_receipt_preserves_unapproved_displayed_work() {
        let tree = TestTree::new("legacy-subset-resolution");
        let stores = TestStores::new(&tree, "stores");
        let app_data = tree.dir("app-data");
        let project = tree.dir("legacy-subset-project");
        fs::write(project.join(".git"), b"gitdir: disposable fixture\n")
            .expect("write disposable legacy .git marker");
        set_mode(&project.join(".git"), 0o600);
        let binding_id = "bnd_ws_legacy_subset_01";
        let thread_uuid = "0196ed00-0000-7000-8000-000000000711";
        let alpha = "task-legacy-alpha";
        let beta = "task-legacy-beta";
        let (plan, _approval) = write_legacy_plan_and_approval_with_tasks(
            &stores,
            (binding_id, thread_uuid),
            &project,
            "plan_ws_legacy_subset_01",
            vec![
                legacy_plan_task(alpha, "Legacy alpha task"),
                legacy_plan_task(beta, "Legacy beta task"),
            ],
            &[alpha.to_string()],
            1_700_000_311_000,
        );

        let external_service = ExternalResolutionService::new(
            &stores.plans,
            &stores.authority,
            &stores.registry,
            Some(&stores.sessions),
        )
        .expect("open legacy subset external resolution service");
        let request = RecordExternalResolutionRequest {
            binding_id: binding_id.to_string(),
            thread_uuid: thread_uuid.to_string(),
            canonical_repo_root: project.clone(),
            target: ExternalResolutionTarget::LegacyPlan {
                plan_id: plan.plan_id.clone(),
                plan_revision: plan.revision,
            },
            scope: ExternalResolutionScope::FullJob,
            expected_ledger_revision: None,
            expected_job_revision: None,
            expected_runtime_revision: None,
            request_key: "req_ws_legacy_subset_01".to_string(),
            created_at_ms: 1_700_000_411_000,
            explanation: "The approved subset was resolved outside Threadlane.".to_string(),
            evidence_refs: vec![ExternalResolutionEvidenceRef::ArtifactRef {
                reference: "issue-legacy-ws-subset".to_string(),
            }],
        };
        let preview = external_service
            .preview(&request)
            .expect("preview legacy subset external resolution");
        let receipt = external_service
            .record(
                &request,
                &ExternalResolutionConfirmation {
                    trusted_local_attested: true,
                    thread_uuid: preview.thread_uuid.clone(),
                    preview_digest: preview.preview_digest.clone(),
                },
            )
            .expect("record legacy subset external resolution");
        let before_read = snapshot_tree_fingerprints(tree.path());

        let service = ObservationService::new(stores.config(&app_data));
        let snap = service
            .workspace_snapshot(None)
            .expect("workspace_snapshot with legacy subset external resolution");
        let after_read = snapshot_tree_fingerprints(tree.path());
        assert_eq!(
            before_read, after_read,
            "subset legacy fallback reads must not create locks, caches, or other files"
        );

        let history = snap
            .job_histories
            .iter()
            .find(|history| history.job.job_id == plan.plan_id)
            .expect("legacy subset fallback job history");
        assert_eq!(history.external_resolutions.len(), 1);
        let resolution = &history.external_resolutions[0];
        assert_eq!(resolution.receipt_id, receipt.receipt_id);
        assert_eq!(
            resolution.applicability,
            WorkspaceExternalResolutionApplicability::Applicable
        );
        assert_eq!(
            resolution.scope,
            WorkspaceExternalResolutionScope::Tasks,
            "a full receipt over a subset approval must project task-scoped workspace coverage"
        );
        assert_eq!(resolution.task_ids, vec![alpha.to_string()]);
        assert_eq!(resolution.covered_attention.len(), 1);
        assert_eq!(
            resolution.covered_attention[0].task_id.as_deref(),
            Some(alpha)
        );
        assert_eq!(
            resolution.covered_attention[0].attention.kind,
            WorkspaceAttentionKind::NeedsUserInput
        );
        assert!(
            !resolution.covered_attention[0]
                .attention
                .reason
                .contains(alpha),
            "covered attention prose must not repeat the typed task id"
        );

        let alpha_task = history
            .tasks
            .iter()
            .find(|task| task.task_id == alpha)
            .expect("legacy subset alpha task");
        let beta_task = history
            .tasks
            .iter()
            .find(|task| task.task_id == beta)
            .expect("legacy subset beta task");
        assert_eq!(alpha_task.status, "native_route_required");
        assert!(alpha_task.current_attention.is_none());
        assert_eq!(beta_task.status, "not_approved");
        assert!(
            beta_task.current_attention.is_none(),
            "the unapproved displayed task must remain informational and uncovered"
        );
        assert_eq!(
            beta_task.acceptance_proof.status,
            WorkspaceAcceptanceStatus::Unknown,
            "unapproved displayed work must not claim acceptance or resolution"
        );
        assert!(
            resolution
                .covered_attention
                .iter()
                .all(|covered| covered.task_id.as_deref() != Some(beta)),
            "the subset receipt must not overclaim the remaining unapproved task"
        );
        assert_eq!(history.job.state, ObservationJobState::NeedsUser);
        assert_ne!(history.job.execution_status, "resolved_externally");
        assert_eq!(
            history.acceptance_proof.status,
            WorkspaceAcceptanceStatus::Unknown
        );
        assert_eq!(
            snap.chats
                .iter()
                .find(|chat| chat.identity.binding_id == binding_id)
                .map(|chat| (chat.active_job_count, chat.attention_count)),
            Some((1, 1)),
            "the remaining displayed work must keep the job active with attention"
        );
        assert!(snap.observation.jobs.iter().any(|job| {
            job.id == plan.plan_id
                && job.state == ObservationJobState::NeedsUser
                && job.execution_status != "resolved_externally"
        }));
        assert!(snap.messages.items.iter().any(|message| {
            message.source_record_id == receipt.receipt_id
                && message.scope.job_id.as_deref() == Some(plan.plan_id.as_str())
        }));
    }

    #[test]
    fn workspace_snapshot_legacy_exact_full_receipt_covers_details_and_retires_attention() {
        let tree = TestTree::new("legacy-exact-full-resolution");
        let stores = TestStores::new(&tree, "stores");
        let app_data = tree.dir("app-data");
        let project = tree.dir("legacy-full-project");
        fs::write(project.join(".git"), b"gitdir: disposable fixture\n")
            .expect("write disposable legacy .git marker");
        set_mode(&project.join(".git"), 0o600);
        let binding_id = "bnd_ws_legacy_full_01";
        let thread_uuid = "0196ed00-0000-7000-8000-000000000712";
        let alpha = "task-legacy-alpha";
        let beta = "task-legacy-beta";
        let approved = vec![alpha.to_string(), beta.to_string()];
        let (plan, _approval) = write_legacy_plan_and_approval_with_tasks(
            &stores,
            (binding_id, thread_uuid),
            &project,
            "plan_ws_legacy_full_01",
            vec![
                legacy_plan_task(alpha, "Legacy alpha task"),
                legacy_plan_task(beta, "Legacy beta task"),
            ],
            &approved,
            1_700_000_312_000,
        );

        let external_service = ExternalResolutionService::new(
            &stores.plans,
            &stores.authority,
            &stores.registry,
            Some(&stores.sessions),
        )
        .expect("open legacy full external resolution service");
        let request = RecordExternalResolutionRequest {
            binding_id: binding_id.to_string(),
            thread_uuid: thread_uuid.to_string(),
            canonical_repo_root: project.clone(),
            target: ExternalResolutionTarget::LegacyPlan {
                plan_id: plan.plan_id.clone(),
                plan_revision: plan.revision,
            },
            scope: ExternalResolutionScope::FullJob,
            expected_ledger_revision: None,
            expected_job_revision: None,
            expected_runtime_revision: None,
            request_key: "req_ws_legacy_full_01".to_string(),
            created_at_ms: 1_700_000_412_000,
            explanation: "The complete displayed legacy plan was resolved outside Threadlane."
                .to_string(),
            evidence_refs: vec![ExternalResolutionEvidenceRef::ArtifactRef {
                reference: "issue-legacy-ws-full".to_string(),
            }],
        };
        let preview = external_service
            .preview(&request)
            .expect("preview legacy full external resolution");
        let receipt = external_service
            .record(
                &request,
                &ExternalResolutionConfirmation {
                    trusted_local_attested: true,
                    thread_uuid: preview.thread_uuid.clone(),
                    preview_digest: preview.preview_digest.clone(),
                },
            )
            .expect("record legacy full external resolution");
        let before_read = snapshot_tree_fingerprints(tree.path());

        let service = ObservationService::new(stores.config(&app_data));
        let snap = service
            .workspace_snapshot(None)
            .expect("workspace_snapshot with legacy full external resolution");
        let after_read = snapshot_tree_fingerprints(tree.path());
        assert_eq!(
            before_read, after_read,
            "exact full legacy fallback reads must not create locks, caches, or other files"
        );

        let history = snap
            .job_histories
            .iter()
            .find(|history| history.job.job_id == plan.plan_id)
            .expect("legacy full fallback job history");
        let resolution = &history.external_resolutions[0];
        assert_eq!(resolution.receipt_id, receipt.receipt_id);
        assert_eq!(
            resolution.applicability,
            WorkspaceExternalResolutionApplicability::Applicable
        );
        assert_eq!(resolution.scope, WorkspaceExternalResolutionScope::Job);
        assert_eq!(resolution.task_ids, approved);
        let covered_task_ids: BTreeSet<&str> = resolution
            .covered_attention
            .iter()
            .filter_map(|covered| covered.task_id.as_deref())
            .collect();
        assert_eq!(
            covered_task_ids,
            BTreeSet::from([alpha, beta]),
            "both prior task attention details must be preserved under the receipt"
        );
        assert!(resolution
            .covered_attention
            .iter()
            .all(|covered| { covered.attention.kind == WorkspaceAttentionKind::NeedsUserInput }));
        assert!(history.current_attention.is_none());
        assert!(history
            .tasks
            .iter()
            .all(|task| task.current_attention.is_none()));
        assert_eq!(history.job.state, ObservationJobState::Unknown);
        assert_eq!(history.job.execution_status, "resolved_externally");
        assert_eq!(
            history.acceptance_proof.status,
            WorkspaceAcceptanceStatus::Unknown
        );
        assert!(history
            .tasks
            .iter()
            .all(|task| task.status == "native_route_required"));
        assert_eq!(
            snap.chats
                .iter()
                .find(|chat| chat.identity.binding_id == binding_id)
                .map(|chat| (chat.active_job_count, chat.attention_count)),
            Some((0, 0))
        );
        assert!(snap.observation.jobs.iter().any(|job| {
            job.id == plan.plan_id
                && job.state == ObservationJobState::Unknown
                && job.execution_status == "resolved_externally"
        }));
        assert!(snap.messages.items.iter().any(|message| {
            message.source_record_id == receipt.receipt_id
                && message.scope.job_id.as_deref() == Some(plan.plan_id.as_str())
        }));
    }

    #[test]
    fn workspace_snapshot_legacy_partial_multi_receipts_keep_residual_job_attention() {
        let tree = TestTree::new("legacy-partial-multi-resolution");
        let stores = TestStores::new(&tree, "stores");
        let app_data = tree.dir("app-data");
        let project = tree.dir("legacy-partial-project");
        fs::write(project.join(".git"), b"gitdir: disposable fixture\n")
            .expect("write disposable legacy .git marker");
        set_mode(&project.join(".git"), 0o600);
        let binding_id = "bnd_ws_legacy_partial_01";
        let thread_uuid = "0196ed00-0000-7000-8000-000000000713";
        let alpha = "task-legacy-alpha";
        let beta = "task-legacy-beta";
        let approved = vec![alpha.to_string(), beta.to_string()];
        let (plan, _approval) = write_legacy_plan_and_approval_with_tasks(
            &stores,
            (binding_id, thread_uuid),
            &project,
            "plan_ws_legacy_partial_01",
            vec![
                legacy_plan_task(alpha, "Legacy alpha task"),
                legacy_plan_task(beta, "Legacy beta task"),
            ],
            &approved,
            1_700_000_313_000,
        );

        let external_service = ExternalResolutionService::new(
            &stores.plans,
            &stores.authority,
            &stores.registry,
            Some(&stores.sessions),
        )
        .expect("open legacy partial external resolution service");
        let record_task = |request_key: &str, task_id: &str, created_at_ms: u64| {
            let request = RecordExternalResolutionRequest {
                binding_id: binding_id.to_string(),
                thread_uuid: thread_uuid.to_string(),
                canonical_repo_root: project.clone(),
                target: ExternalResolutionTarget::LegacyPlan {
                    plan_id: plan.plan_id.clone(),
                    plan_revision: plan.revision,
                },
                scope: ExternalResolutionScope::Tasks {
                    task_ids: vec![task_id.to_string()],
                },
                expected_ledger_revision: None,
                expected_job_revision: None,
                expected_runtime_revision: None,
                request_key: request_key.to_string(),
                created_at_ms,
                explanation: "An approved legacy task was resolved outside Threadlane.".to_string(),
                evidence_refs: vec![ExternalResolutionEvidenceRef::ArtifactRef {
                    reference: format!("issue-legacy-ws-{task_id}"),
                }],
            };
            let preview = external_service
                .preview(&request)
                .expect("preview partial legacy external resolution");
            external_service
                .record(
                    &request,
                    &ExternalResolutionConfirmation {
                        trusted_local_attested: true,
                        thread_uuid: preview.thread_uuid.clone(),
                        preview_digest: preview.preview_digest.clone(),
                    },
                )
                .expect("record partial legacy external resolution")
        };
        let alpha_receipt = record_task("req_ws_legacy_partial_alpha", alpha, 1_700_000_413_000);
        let beta_receipt = record_task("req_ws_legacy_partial_beta", beta, 1_700_000_414_000);
        let before_read = snapshot_tree_fingerprints(tree.path());

        let service = ObservationService::new(stores.config(&app_data));
        let snap = service
            .workspace_snapshot(None)
            .expect("workspace_snapshot with partial legacy external resolutions");
        let after_read = snapshot_tree_fingerprints(tree.path());
        assert_eq!(
            before_read, after_read,
            "partial multi-receipt legacy reads must not create locks, caches, or other files"
        );

        let history = snap
            .job_histories
            .iter()
            .find(|history| history.job.job_id == plan.plan_id)
            .expect("legacy partial fallback job history");
        assert_eq!(history.external_resolutions.len(), 2);
        assert!(history.external_resolutions.iter().all(|resolution| {
            resolution.applicability == WorkspaceExternalResolutionApplicability::Applicable
                && resolution.scope == WorkspaceExternalResolutionScope::Tasks
        }));
        assert_eq!(
            history
                .external_resolutions
                .iter()
                .map(|resolution| resolution.receipt_id.as_str())
                .collect::<BTreeSet<_>>(),
            BTreeSet::from([
                alpha_receipt.receipt_id.as_str(),
                beta_receipt.receipt_id.as_str()
            ])
        );
        for resolution in &history.external_resolutions {
            assert_eq!(resolution.covered_attention.len(), 1);
            assert!(resolution.covered_attention.iter().all(|covered| {
                covered.task_id.as_deref() == resolution.task_ids.first().map(String::as_str)
                    && covered.attention.kind == WorkspaceAttentionKind::NeedsUserInput
            }));
        }
        assert!(history
            .tasks
            .iter()
            .all(|task| task.current_attention.is_none()));
        assert_eq!(
            history
                .current_attention
                .as_ref()
                .map(|attention| attention.kind),
            Some(WorkspaceAttentionKind::Unknown),
            "unproven full displayed coverage must retain conservative residual job attention"
        );
        assert_eq!(history.job.state, ObservationJobState::NeedsUser);
        assert_ne!(history.job.execution_status, "resolved_externally");
        assert_eq!(
            snap.chats
                .iter()
                .find(|chat| chat.identity.binding_id == binding_id)
                .map(|chat| (chat.active_job_count, chat.attention_count)),
            Some((1, 1))
        );
        assert!(snap.observation.jobs.iter().any(|job| {
            job.id == plan.plan_id
                && job.state == ObservationJobState::NeedsUser
                && job.execution_status != "resolved_externally"
        }));
    }

    #[test]
    fn workspace_snapshot_legacy_old_revision_receipt_stays_stale_after_newer_published_revision() {
        let tree = TestTree::new("legacy-stale-revision-resolution");
        let stores = TestStores::new(&tree, "stores");
        let app_data = tree.dir("app-data");
        let project = tree.dir("legacy-stale-project");
        fs::write(project.join(".git"), b"gitdir: disposable fixture\n")
            .expect("write disposable legacy .git marker");
        set_mode(&project.join(".git"), 0o600);
        let binding_id = "bnd_ws_legacy_stale_01";
        let thread_uuid = "0196ed00-0000-7000-8000-000000000714";
        let alpha = "task-legacy-alpha";
        let beta = "task-legacy-beta";
        let gamma = "task-legacy-gamma";
        let (old_plan, old_approval) = write_legacy_plan_and_approval_with_tasks(
            &stores,
            (binding_id, thread_uuid),
            &project,
            "plan_ws_legacy_stale_01",
            vec![
                legacy_plan_task(alpha, "Legacy alpha task"),
                legacy_plan_task(beta, "Legacy beta task"),
            ],
            &[alpha.to_string(), beta.to_string()],
            1_700_000_314_000,
        );

        let external_service = ExternalResolutionService::new(
            &stores.plans,
            &stores.authority,
            &stores.registry,
            Some(&stores.sessions),
        )
        .expect("open legacy stale external resolution service");
        let request = RecordExternalResolutionRequest {
            binding_id: binding_id.to_string(),
            thread_uuid: thread_uuid.to_string(),
            canonical_repo_root: project.clone(),
            target: ExternalResolutionTarget::LegacyPlan {
                plan_id: old_plan.plan_id.clone(),
                plan_revision: old_plan.revision,
            },
            scope: ExternalResolutionScope::FullJob,
            expected_ledger_revision: None,
            expected_job_revision: None,
            expected_runtime_revision: None,
            request_key: "req_ws_legacy_stale_01".to_string(),
            created_at_ms: 1_700_000_415_000,
            explanation: "The original legacy revision was resolved outside Threadlane."
                .to_string(),
            evidence_refs: vec![ExternalResolutionEvidenceRef::ArtifactRef {
                reference: "issue-legacy-ws-stale".to_string(),
            }],
        };
        let preview = external_service
            .preview(&request)
            .expect("preview legacy stale external resolution");
        let receipt = external_service
            .record(
                &request,
                &ExternalResolutionConfirmation {
                    trusted_local_attested: true,
                    thread_uuid: preview.thread_uuid.clone(),
                    preview_digest: preview.preview_digest.clone(),
                },
            )
            .expect("record legacy stale external resolution");

        let newer = publish_legacy_plan_revision(
            &stores,
            binding_id,
            &old_plan.plan_id,
            old_plan.revision,
            "Legacy plan-only workspace summary revision two",
            vec![
                legacy_plan_task(alpha, "Legacy alpha task"),
                legacy_plan_task(gamma, "Legacy gamma task"),
            ],
        );
        let newer_approval = make_legacy_approval(
            &newer,
            binding_id,
            thread_uuid,
            &project,
            &[alpha.to_string(), gamma.to_string()],
            1_700_000_316_000,
        );
        write_legacy_approvals_ledger(&stores, &[old_approval, newer_approval]);
        let before_read = snapshot_tree_fingerprints(tree.path());

        let service = ObservationService::new(stores.config(&app_data));
        let snap = service
            .workspace_snapshot(None)
            .expect("workspace_snapshot with stale legacy external resolution");
        let after_read = snapshot_tree_fingerprints(tree.path());
        assert_eq!(
            before_read, after_read,
            "stale legacy history reads must not create locks, caches, or other files"
        );

        let history = snap
            .job_histories
            .iter()
            .find(|history| history.job.job_id == old_plan.plan_id)
            .expect("legacy stale fallback job history");
        assert_eq!(history.links.source_plan_revision, Some(newer.revision));
        assert_eq!(history.external_resolutions.len(), 1);
        let resolution = &history.external_resolutions[0];
        assert_eq!(resolution.receipt_id, receipt.receipt_id);
        assert_eq!(
            resolution.applicability,
            WorkspaceExternalResolutionApplicability::Stale
        );
        assert_eq!(resolution.scope, WorkspaceExternalResolutionScope::Job);
        assert_eq!(
            resolution.task_ids,
            vec![alpha.to_string(), beta.to_string()],
            "the immutable original receipt task IDs must remain untouched"
        );
        assert!(
            resolution.covered_attention.is_empty(),
            "a stale historical receipt must not cover the newer displayed revision"
        );
        let displayed_task_ids: BTreeSet<&str> = history
            .tasks
            .iter()
            .map(|task| task.task_id.as_str())
            .collect();
        assert_eq!(displayed_task_ids, BTreeSet::from([alpha, gamma]));
        assert!(history
            .tasks
            .iter()
            .all(|task| task.status == "native_route_required"));
        assert_eq!(
            history
                .current_attention
                .as_ref()
                .map(|attention| attention.kind),
            Some(WorkspaceAttentionKind::NeedsUserInput)
        );
        assert_eq!(history.job.state, ObservationJobState::NeedsUser);
        assert_ne!(history.job.execution_status, "resolved_externally");
        assert_eq!(
            snap.chats
                .iter()
                .find(|chat| chat.identity.binding_id == binding_id)
                .map(|chat| (chat.active_job_count, chat.attention_count)),
            Some((1, 1)),
            "the newer displayed revision keeps its active job and current attention"
        );
        assert!(snap.observation.jobs.iter().any(|job| {
            job.id == old_plan.plan_id
                && job.state == ObservationJobState::NeedsUser
                && job.execution_status != "resolved_externally"
        }));
        assert!(snap.messages.items.iter().any(|message| {
            message.source_record_id == receipt.receipt_id
                && message.scope.job_id.as_deref() == Some(old_plan.plan_id.as_str())
        }));
    }

    #[test]
    fn workspace_snapshot_legacy_failed_host_manifest_preserves_job_failure_with_ready_review_task()
    {
        let tree = TestTree::new("legacy-failed-host-manifest");
        let stores = TestStores::new(&tree, "stores");
        let app_data = tree.dir("app-data");
        let project = tree.dir("legacy-failed-host-project");
        fs::write(project.join(".git"), b"gitdir: disposable fixture\n")
            .expect("write disposable legacy failed-host .git marker");
        set_mode(&project.join(".git"), 0o600);
        let binding_id = "bnd_ws_legacy_failed_host_01";
        let thread_uuid = "0196ed00-0000-7000-8000-000000000801";
        let task_id = "task-legacy-failed-host-review";
        let (plan, _approval) = write_legacy_worker_host_fixture(
            &stores,
            binding_id,
            thread_uuid,
            &project,
            "plan_ws_legacy_failed_host_01",
            vec![legacy_plan_task(task_id, "Legacy failed-host review task")],
            vec![LegacyWorkerOutcome::ReadyForReview],
            HostPhase::Failed,
        );
        let before_read = snapshot_tree_fingerprints(tree.path());

        let service = ObservationService::new(stores.config(&app_data));
        let snap = service
            .workspace_snapshot(None)
            .expect("workspace_snapshot with failed legacy host manifest");
        let after_read = snapshot_tree_fingerprints(tree.path());
        assert_eq!(
            before_read, after_read,
            "failed-host legacy fallback reads must not create locks, caches, or other files"
        );

        let history = snap
            .job_histories
            .iter()
            .find(|history| history.job.job_id == plan.plan_id)
            .expect("legacy failed-host fallback job history");
        assert_eq!(history.job.source_id, stores.canonical_source_id());
        assert!(history.external_resolutions.is_empty());
        assert_eq!(history.job.state, ObservationJobState::Failed);
        assert_eq!(history.job.execution_status, "failed");
        // The real review lifecycle remains invalidated without an accepted
        // review; this is independent of the worker's ready_for_review status.
        assert_eq!(history.job.review_state.as_deref(), Some("invalidated"));
        let job_attention = history
            .current_attention
            .as_ref()
            .expect("independent failed job attention must remain current");
        assert_eq!(job_attention.kind, WorkspaceAttentionKind::BlockedFailure);
        assert!(
            job_attention.reason.contains("failed job"),
            "the current attention must retain the job-level failure witness, not a promoted task row"
        );
        assert!(!job_attention.reason.contains(plan.plan_id.as_str()));
        assert!(!job_attention.reason.contains(task_id));
        let task = history
            .tasks
            .iter()
            .find(|task| task.task_id == task_id)
            .expect("legacy failed-host review task");
        assert_eq!(task.status, "ready_for_review");
        let task_attention = task
            .current_attention
            .as_ref()
            .expect("ready-for-review task attention must remain on the task row");
        assert_eq!(task_attention.kind, WorkspaceAttentionKind::ReviewRequired);
        assert!(!task_attention.reason.contains(task_id));
        assert_eq!(
            task.acceptance_proof.status,
            WorkspaceAcceptanceStatus::Unknown
        );

        assert!(snap.observation.jobs.iter().any(|job| {
            job.id == plan.plan_id
                && job.state == ObservationJobState::Failed
                && job.execution_status == "failed"
                && job
                    .tasks
                    .iter()
                    .any(|task| task.id == task_id && task.status == "ready_for_review")
        }));
        assert_eq!(
            snap.chats
                .iter()
                .find(|chat| chat.identity.binding_id == binding_id)
                .map(|chat| (chat.active_job_count, chat.attention_count)),
            Some((0, 1)),
            "the failed job and its review task must produce one chat attention row"
        );
        assert_eq!(
            snap.messages
                .items
                .iter()
                .filter(|message| {
                    message.source_kind == WorkspaceMessageSourceKind::QuestionPrompt
                        && message.scope.job_id.as_deref() == Some(plan.plan_id.as_str())
                })
                .count(),
            0,
            "job-level failure fallback must not manufacture a duplicate human question"
        );
    }

    #[test]
    fn workspace_snapshot_legacy_failed_job_full_receipt_covers_job_and_task_attention() {
        let tree = TestTree::new("legacy-failed-job-full-resolution");
        let stores = TestStores::new(&tree, "stores");
        let app_data = tree.dir("app-data");
        let project = tree.dir("legacy-failed-job-full-project");
        fs::write(project.join(".git"), b"gitdir: disposable fixture\n")
            .expect("write disposable legacy failed-job full .git marker");
        set_mode(&project.join(".git"), 0o600);
        let binding_id = "bnd_ws_legacy_failed_full_01";
        let thread_uuid = "0196ed00-0000-7000-8000-000000000802";
        let failed_task_id = "task-legacy-job-failed";
        let review_task_id = "task-legacy-job-review";
        let (plan, _approval) = write_legacy_worker_host_fixture(
            &stores,
            binding_id,
            thread_uuid,
            &project,
            "plan_ws_legacy_failed_full_01",
            vec![
                legacy_plan_task(failed_task_id, "Legacy failed job task"),
                legacy_plan_task(review_task_id, "Legacy ready review task"),
            ],
            vec![
                LegacyWorkerOutcome::Failed,
                LegacyWorkerOutcome::ReadyForReview,
            ],
            // Keep the real record API on a quiescent Stopped host so host proof stays strict.
            // The independent Failed job evidence comes from the terminal failed worker task;
            // the Failed-manifest-only observation shape is covered by the no-receipt test.
            HostPhase::Stopped,
        );
        let receipt = record_legacy_plan_resolution(
            &stores,
            binding_id,
            thread_uuid,
            &project,
            &plan.plan_id,
            plan.revision,
            "req_ws_legacy_failed_full_01",
            1_700_000_701_000,
            ExternalResolutionScope::FullJob,
        );
        let before_read = snapshot_tree_fingerprints(tree.path());

        let service = ObservationService::new(stores.config(&app_data));
        let snap = service
            .workspace_snapshot(None)
            .expect("workspace_snapshot with failed legacy job full resolution");
        let after_read = snapshot_tree_fingerprints(tree.path());
        assert_eq!(
            before_read, after_read,
            "full failed-job legacy fallback reads must not create locks, caches, or other files"
        );

        let history = snap
            .job_histories
            .iter()
            .find(|history| history.job.job_id == plan.plan_id)
            .expect("legacy failed-job full fallback history");
        assert_eq!(history.external_resolutions.len(), 1);
        let resolution = &history.external_resolutions[0];
        assert_eq!(resolution.receipt_id, receipt.receipt_id);
        assert_eq!(
            resolution.applicability,
            WorkspaceExternalResolutionApplicability::Applicable
        );
        assert_eq!(resolution.scope, WorkspaceExternalResolutionScope::Job);
        assert_eq!(
            resolution
                .task_ids
                .iter()
                .map(String::as_str)
                .collect::<BTreeSet<_>>(),
            BTreeSet::from([failed_task_id, review_task_id])
        );
        assert_eq!(
            resolution.covered_attention.len(),
            3,
            "the closed job failure and both task attention details must be retained"
        );
        let covered_job = resolution
            .covered_attention
            .iter()
            .find(|covered| covered.task_id.is_none())
            .expect("covered job-level failure attention");
        assert_eq!(
            covered_job.attention.kind,
            WorkspaceAttentionKind::BlockedFailure
        );
        assert!(
            covered_job.attention.reason.contains("failed job"),
            "the covered job entry must preserve the job-level failure witness"
        );
        let covered_tasks: BTreeMap<&str, WorkspaceAttentionKind> = resolution
            .covered_attention
            .iter()
            .filter_map(|covered| Some((covered.task_id.as_deref()?, covered.attention.kind)))
            .collect();
        assert_eq!(
            covered_tasks,
            BTreeMap::from([
                (failed_task_id, WorkspaceAttentionKind::BlockedFailure),
                (review_task_id, WorkspaceAttentionKind::ReviewRequired),
            ])
        );
        assert!(history.current_attention.is_none());
        assert!(history
            .tasks
            .iter()
            .all(|task| task.current_attention.is_none()));
        assert_eq!(history.job.state, ObservationJobState::Unknown);
        assert_eq!(history.job.execution_status, "resolved_externally");
        assert_eq!(
            history.acceptance_proof.status,
            WorkspaceAcceptanceStatus::Unknown
        );
        assert_eq!(
            history
                .tasks
                .iter()
                .map(|task| (task.task_id.as_str(), task.status.as_str()))
                .collect::<BTreeMap<_, _>>(),
            BTreeMap::from([
                (failed_task_id, "failed"),
                (review_task_id, "ready_for_review"),
            ])
        );

        assert!(snap.observation.jobs.iter().any(|job| {
            job.id == plan.plan_id
                && job.state == ObservationJobState::Unknown
                && job.execution_status == "resolved_externally"
                && job
                    .tasks
                    .iter()
                    .any(|task| task.id == review_task_id && task.status == "ready_for_review")
        }));
        assert_eq!(
            snap.chats
                .iter()
                .find(|chat| chat.identity.binding_id == binding_id)
                .map(|chat| (chat.active_job_count, chat.attention_count)),
            Some((0, 0))
        );
        assert!(snap.messages.items.iter().any(|message| {
            message.source_record_id == receipt.receipt_id
                && message.scope.job_id.as_deref() == Some(plan.plan_id.as_str())
        }));
        assert_eq!(
            snap.messages
                .items
                .iter()
                .filter(|message| {
                    message.source_kind == WorkspaceMessageSourceKind::QuestionPrompt
                        && message.scope.job_id.as_deref() == Some(plan.plan_id.as_str())
                })
                .count(),
            0,
            "covered job and task attention must not create duplicate human questions"
        );
    }

    #[test]
    fn workspace_snapshot_legacy_failed_job_partial_receipt_keeps_job_failure_current() {
        let tree = TestTree::new("legacy-failed-job-partial-resolution");
        let stores = TestStores::new(&tree, "stores");
        let app_data = tree.dir("app-data");
        let project = tree.dir("legacy-failed-job-partial-project");
        fs::write(project.join(".git"), b"gitdir: disposable fixture\n")
            .expect("write disposable legacy failed-job partial .git marker");
        set_mode(&project.join(".git"), 0o600);
        let binding_id = "bnd_ws_legacy_failed_partial_01";
        let thread_uuid = "0196ed00-0000-7000-8000-000000000803";
        let failed_task_id = "task-legacy-job-failed";
        let review_task_id = "task-legacy-job-review";
        let (plan, _approval) = write_legacy_worker_host_fixture(
            &stores,
            binding_id,
            thread_uuid,
            &project,
            "plan_ws_legacy_failed_partial_01",
            vec![
                legacy_plan_task(failed_task_id, "Legacy failed job task"),
                legacy_plan_task(review_task_id, "Legacy ready review task"),
            ],
            vec![
                LegacyWorkerOutcome::Failed,
                LegacyWorkerOutcome::ReadyForReview,
            ],
            HostPhase::Stopped,
        );
        let receipt = record_legacy_plan_resolution(
            &stores,
            binding_id,
            thread_uuid,
            &project,
            &plan.plan_id,
            plan.revision,
            "req_ws_legacy_failed_partial_01",
            1_700_000_702_000,
            ExternalResolutionScope::Tasks {
                task_ids: vec![review_task_id.to_string()],
            },
        );
        let before_read = snapshot_tree_fingerprints(tree.path());

        let service = ObservationService::new(stores.config(&app_data));
        let snap = service
            .workspace_snapshot(None)
            .expect("workspace_snapshot with failed legacy job partial resolution");
        let after_read = snapshot_tree_fingerprints(tree.path());
        assert_eq!(
            before_read, after_read,
            "partial failed-job legacy fallback reads must not create locks, caches, or other files"
        );

        let history = snap
            .job_histories
            .iter()
            .find(|history| history.job.job_id == plan.plan_id)
            .expect("legacy failed-job partial fallback history");
        assert_eq!(history.external_resolutions.len(), 1);
        let resolution = &history.external_resolutions[0];
        assert_eq!(resolution.receipt_id, receipt.receipt_id);
        assert_eq!(
            resolution.applicability,
            WorkspaceExternalResolutionApplicability::Applicable
        );
        assert_eq!(resolution.scope, WorkspaceExternalResolutionScope::Tasks);
        assert_eq!(resolution.task_ids, vec![review_task_id.to_string()]);
        assert_eq!(resolution.covered_attention.len(), 1);
        assert_eq!(
            resolution.covered_attention[0].task_id.as_deref(),
            Some(review_task_id)
        );
        assert_eq!(
            resolution.covered_attention[0].attention.kind,
            WorkspaceAttentionKind::ReviewRequired
        );
        let job_attention = history
            .current_attention
            .as_ref()
            .expect("partial task coverage must not erase the job failure");
        assert_eq!(job_attention.kind, WorkspaceAttentionKind::BlockedFailure);
        assert!(
            job_attention.reason.contains("failed job"),
            "partial task coverage must retain the job-level failure witness"
        );
        assert!(!job_attention.reason.contains(plan.plan_id.as_str()));
        let failed_task = history
            .tasks
            .iter()
            .find(|task| task.task_id == failed_task_id)
            .expect("legacy failed job task");
        assert_eq!(failed_task.status, "failed");
        assert_eq!(
            failed_task
                .current_attention
                .as_ref()
                .map(|attention| attention.kind),
            Some(WorkspaceAttentionKind::BlockedFailure)
        );
        let review_task = history
            .tasks
            .iter()
            .find(|task| task.task_id == review_task_id)
            .expect("legacy review task");
        assert_eq!(review_task.status, "ready_for_review");
        assert!(review_task.current_attention.is_none());
        assert_eq!(history.job.state, ObservationJobState::Failed);
        assert_eq!(history.job.execution_status, "failed");
        assert_ne!(history.job.execution_status, "resolved_externally");
        assert_eq!(
            history.acceptance_proof.status,
            WorkspaceAcceptanceStatus::Unknown
        );

        assert!(snap.observation.jobs.iter().any(|job| {
            job.id == plan.plan_id
                && job.state == ObservationJobState::Failed
                && job.execution_status != "resolved_externally"
        }));
        assert_eq!(
            snap.chats
                .iter()
                .find(|chat| chat.identity.binding_id == binding_id)
                .map(|chat| (chat.active_job_count, chat.attention_count)),
            Some((0, 1)),
            "the residual job failure must keep exactly one chat attention row"
        );
        assert!(snap.messages.items.iter().any(|message| {
            message.source_record_id == receipt.receipt_id
                && message.scope.job_id.as_deref() == Some(plan.plan_id.as_str())
        }));
        assert_eq!(
            snap.messages
                .items
                .iter()
                .filter(|message| {
                    message.source_kind == WorkspaceMessageSourceKind::QuestionPrompt
                        && message.scope.job_id.as_deref() == Some(plan.plan_id.as_str())
                })
                .count(),
            0,
            "partial task coverage must not create a duplicate human question"
        );
    }

    #[test]
    fn workspace_snapshot_verified_chat_attaches_published_unapproved_plan_as_needs_approval() {
        let tree = TestTree::new("pending-approval-plan");
        let stores = TestStores::new(&tree, "stores");
        let app_data = tree.dir("app-data");
        let project = tree.dir("repo-pending-approval");
        let source_id = stores.canonical_source_id();
        let binding_id = "bnd_ws_pending_approval_01";
        let thread_uuid = "0196ed00-0000-7000-8000-000000000901";
        let plan = publish_legacy_plan_revision(
            &stores,
            binding_id,
            "plan_ws_pending_approval_01",
            0,
            "Published legacy plan awaiting approval",
            vec![legacy_plan_task(
                "task-pending-approval",
                "Pending approval task",
            )],
        );
        let chat_identity = write_verified_chat_sample(
            &stores,
            &source_id,
            binding_id,
            thread_uuid,
            &project,
            "epoch_pending_approval",
        );
        assert!(
            !stores.authority.join(APPROVALS_FILE_NAME).exists(),
            "the pending fixture must not carry execution authority"
        );

        let before_read = snapshot_tree_fingerprints(tree.path());
        let service = ObservationService::new(stores.config(&app_data));
        let snap = service
            .workspace_snapshot(None)
            .expect("workspace_snapshot with pending legacy approval");
        let after_read = snapshot_tree_fingerprints(tree.path());
        assert_eq!(
            before_read, after_read,
            "pending-approval projection must remain strictly read-only"
        );

        assert_eq!(snap.chats.len(), 1);
        let chat = &snap.chats[0];
        assert_eq!(chat.identity, chat_identity);
        assert_eq!(chat.active_job_count, 1);
        assert_eq!(chat.attention_count, 1);

        let history = snap
            .job_histories
            .iter()
            .find(|history| history.job.job_id == plan.plan_id)
            .expect("published unapproved legacy plan history");
        assert_eq!(history.job.chat_identity.as_ref(), Some(&chat_identity));
        assert_eq!(history.job.binding_id.as_deref(), Some(binding_id));
        assert_eq!(history.job.state, ObservationJobState::Planning);
        assert_eq!(history.job.approval_status, "unapproved");
        assert_eq!(history.job.execution_status, "not_started");
        assert_eq!(
            history.acceptance_proof.status,
            WorkspaceAcceptanceStatus::Unknown
        );
        assert!(history.acceptance_proof.accepted_candidate_id.is_none());
        assert!(history.acceptance_proof.combined_candidate_id.is_none());
        assert!(history.acceptance_proof.closure_verdict_id.is_none());

        let attention = history
            .current_attention
            .as_ref()
            .expect("verified pending approval must be visible");
        assert_eq!(attention.kind, WorkspaceAttentionKind::NeedsApproval);
        assert_eq!(
            attention.reason,
            "The latest recorded published plan referenced by this job has no approval linked to the job."
        );
        assert_eq!(
            attention.next_step.as_deref(),
            Some(
                "Inspect the current plan and approval evidence before deciding whether approval or a revised plan is needed."
            )
        );
        assert!(attention.blocking_hold_ids.is_empty());
        assert!(attention.blocking_outbox_ids.is_empty());
        assert_eq!(attention.question_id, None);

        assert_eq!(history.tasks.len(), 1);
        let task = &history.tasks[0];
        assert_eq!(task.task_id, "task-pending-approval");
        assert_eq!(task.status, "not_approved");
        assert!(
            task.current_attention.is_none(),
            "one pending approval must remain a job-level row, not a task alert"
        );
        assert_eq!(
            task.acceptance_proof.status,
            WorkspaceAcceptanceStatus::Unknown
        );

        let raw_job = snap
            .observation
            .jobs
            .iter()
            .find(|job| job.id == plan.plan_id)
            .expect("raw published unapproved legacy job");
        assert_eq!(raw_job.state, ObservationJobState::Planning);
        assert_eq!(raw_job.approval_status, "unapproved");
        assert_eq!(raw_job.execution_status, "not_started");
        assert_eq!(raw_job.active_call_count, 0);
        assert_eq!(raw_job.binding_id.as_deref(), Some(binding_id));
        assert!(
            raw_job.thread_uuid.is_none() && raw_job.project_path.is_none(),
            "the fixture must exercise the legacy binding-only plan projection"
        );

        let plan_message = snap
            .messages
            .items
            .iter()
            .find(|message| {
                message.source_kind == WorkspaceMessageSourceKind::PlanSummary
                    && message.scope.job_id.as_deref() == Some(plan.plan_id.as_str())
            })
            .expect("safe plan summary message");
        assert_eq!(
            plan_message.summary,
            "Published legacy plan awaiting approval"
        );
        assert_eq!(
            plan_message.scope.chat_identity.as_ref(),
            Some(&chat_identity)
        );
        assert_eq!(plan_message.scope.binding_id.as_deref(), Some(binding_id));
        assert_eq!(plan_message.scope.thread_uuid.as_deref(), Some(thread_uuid));
        assert_eq!(
            plan_message.scope.canonical_project_scope.as_deref(),
            Some(chat_identity.canonical_project_scope.as_str())
        );

        let attention_messages: Vec<_> = snap
            .messages
            .items
            .iter()
            .filter(|message| {
                message.source_kind == WorkspaceMessageSourceKind::AttentionSummary
                    && message.scope.job_id.as_deref() == Some(plan.plan_id.as_str())
            })
            .collect();
        assert_eq!(
            attention_messages.len(),
            1,
            "one pending approval must produce exactly one scoped attention summary"
        );
        let approval_message = attention_messages[0];
        assert_eq!(
            approval_message.source_record_id,
            format!("attn_{}", plan.plan_id)
        );
        assert_eq!(approval_message.summary, attention.reason);
        assert_eq!(
            approval_message.scope.chat_identity.as_ref(),
            Some(&chat_identity)
        );
        assert_eq!(
            approval_message.scope.binding_id.as_deref(),
            Some(binding_id)
        );
        assert_eq!(
            approval_message.scope.thread_uuid.as_deref(),
            Some(thread_uuid)
        );
        assert_eq!(
            approval_message.scope.canonical_project_scope.as_deref(),
            Some(chat_identity.canonical_project_scope.as_str())
        );
        assert!(
            snap.messages.items.iter().all(|message| !message
                .summary
                .contains("Do not leak this legacy instruction")),
            "task instructions must never enter safe Messages"
        );
    }

    #[test]
    fn workspace_snapshot_verified_chat_keeps_unapproved_draft_nonactionable() {
        let tree = TestTree::new("pending-approval-draft");
        let stores = TestStores::new(&tree, "stores");
        let app_data = tree.dir("app-data");
        let project = tree.dir("repo-pending-draft");
        let source_id = stores.canonical_source_id();
        let binding_id = "bnd_ws_pending_draft_01";
        let thread_uuid = "0196ed00-0000-7000-8000-000000000902";
        let plan_id = "plan_ws_pending_draft_01";

        let plan_store = PlanStore::open(&stores.plans).expect("open pending draft PlanStore");
        plan_store
            .change_at(
                0,
                PlanChange::SaveDraft {
                    plan_id: plan_id.to_string(),
                    binding_id: binding_id.to_string(),
                    profile_id: "profile-main".to_string(),
                    profile_revision: 1,
                    summary: "Draft legacy plan stays informational".to_string(),
                    tasks: vec![legacy_plan_task("task-pending-draft", "Pending draft task")],
                },
                1_700_000_902_000,
            )
            .expect("save pending legacy draft");
        drop(plan_store);

        let chat_identity = write_verified_chat_sample(
            &stores,
            &source_id,
            binding_id,
            thread_uuid,
            &project,
            "epoch_pending_draft",
        );
        let service = ObservationService::new(stores.config(&app_data));
        let snap = service
            .workspace_snapshot(None)
            .expect("workspace_snapshot with pending legacy draft");

        assert_eq!(snap.chats.len(), 1);
        let chat = &snap.chats[0];
        assert_eq!(chat.identity, chat_identity);
        assert_eq!(chat.active_job_count, 0);
        assert_eq!(chat.attention_count, 0);

        let history = snap
            .job_histories
            .iter()
            .find(|history| history.job.job_id == plan_id)
            .expect("legacy draft history");
        assert_eq!(history.job.state, ObservationJobState::Planning);
        assert_eq!(history.job.approval_status, "draft");
        assert_eq!(history.job.execution_status, "not_started");
        assert!(
            history.job.chat_identity.is_none(),
            "a draft must not gain the published-plan chat fallback"
        );
        assert!(
            history.current_attention.is_none(),
            "a draft must not fabricate a live pending-approval state"
        );
        assert_eq!(history.tasks.len(), 1);
        assert_eq!(history.tasks[0].status, "not_approved");
        assert!(history.tasks[0].current_attention.is_none());
        assert_eq!(
            history.acceptance_proof.status,
            WorkspaceAcceptanceStatus::Unknown
        );

        let plan_message = snap
            .messages
            .items
            .iter()
            .find(|message| {
                message.source_kind == WorkspaceMessageSourceKind::PlanSummary
                    && message.scope.job_id.as_deref() == Some(plan_id)
            })
            .expect("draft plan summary message");
        assert!(plan_message.scope.chat_identity.is_none());
        assert!(
            snap.messages.items.iter().all(|message| {
                message.source_kind != WorkspaceMessageSourceKind::AttentionSummary
                    || message.scope.job_id.as_deref() != Some(plan_id)
            }),
            "drafts must not emit pending-approval attention messages"
        );
    }

    #[test]
    fn workspace_snapshot_ambiguous_or_wrong_binding_published_plans_stay_nonactionable() {
        let tree = TestTree::new("pending-approval-ambiguity");
        let stores = TestStores::new(&tree, "stores");
        let app_data = tree.dir("app-data");
        let source_id = stores.canonical_source_id();
        let project_a = tree.dir("repo-ambiguous-alpha");
        let project_b = tree.dir("repo-ambiguous-beta");
        let project_other = tree.dir("repo-wrong-binding");
        let ambiguous_binding = "bnd_ws_ambiguous_01";
        let wrong_plan_binding = "bnd_ws_wrong_plan_01";
        let ambiguous_plan = publish_legacy_plan_revision(
            &stores,
            ambiguous_binding,
            "plan_ws_ambiguous_01",
            0,
            "Ambiguous published plan",
            vec![legacy_plan_task(
                "task-ambiguous-plan",
                "Ambiguous pending task",
            )],
        );
        let wrong_binding_plan = publish_legacy_plan_revision(
            &stores,
            wrong_plan_binding,
            "plan_ws_wrong_binding_01",
            0,
            "Wrong binding published plan",
            vec![legacy_plan_task(
                "task-wrong-binding-plan",
                "Wrong binding pending task",
            )],
        );

        let ambiguous_chat_a = write_verified_chat_sample(
            &stores,
            &source_id,
            ambiguous_binding,
            "0196ed00-0000-7000-8000-000000000903",
            &project_a,
            "epoch_ambiguous_alpha",
        );
        let ambiguous_chat_b = write_verified_chat_sample(
            &stores,
            &source_id,
            ambiguous_binding,
            "0196ed00-0000-7000-8000-000000000904",
            &project_b,
            "epoch_ambiguous_beta",
        );
        let other_binding_chat = write_verified_chat_sample(
            &stores,
            &source_id,
            "bnd_ws_other_01",
            "0196ed00-0000-7000-8000-000000000905",
            &project_other,
            "epoch_other_binding",
        );
        write_verified_chat_sample(
            &stores,
            "src_ffffffffffffffffffffffffffffffff",
            wrong_plan_binding,
            "0196ed00-0000-7000-8000-000000000906",
            &project_other,
            "epoch_foreign_source",
        );

        let service = ObservationService::new(stores.config(&app_data));
        let snap = service
            .workspace_snapshot(None)
            .expect("workspace_snapshot with ambiguous and wrong-scope plans");

        assert_eq!(snap.chats.len(), 3);
        for identity in [ambiguous_chat_a, ambiguous_chat_b, other_binding_chat] {
            let chat = snap
                .chats
                .iter()
                .find(|chat| chat.identity == identity)
                .expect("verified non-actionable chat");
            assert_eq!(chat.active_job_count, 0);
            assert_eq!(chat.attention_count, 0);
        }

        for plan in [&ambiguous_plan, &wrong_binding_plan] {
            let history = snap
                .job_histories
                .iter()
                .find(|history| history.job.job_id == plan.plan_id)
                .expect("unjoined published plan history");
            assert_eq!(history.job.state, ObservationJobState::Planning);
            assert_eq!(history.job.approval_status, "unapproved");
            assert_eq!(history.job.execution_status, "not_started");
            assert!(
                history.job.chat_identity.is_none(),
                "ambiguous or wrong-scope candidates must never be joined"
            );
            assert!(
                history.current_attention.is_none(),
                "unverified identity scope must not fabricate pending approval"
            );
            assert!(history
                .tasks
                .iter()
                .all(|task| task.status == "not_approved" && task.current_attention.is_none()));
            assert_eq!(
                history.acceptance_proof.status,
                WorkspaceAcceptanceStatus::Unknown
            );

            let plan_message = snap
                .messages
                .items
                .iter()
                .find(|message| {
                    message.source_kind == WorkspaceMessageSourceKind::PlanSummary
                        && message.scope.job_id.as_deref() == Some(plan.plan_id.as_str())
                })
                .expect("unjoined plan summary message");
            assert!(plan_message.scope.chat_identity.is_none());
            assert!(
                snap.messages.items.iter().all(|message| {
                    message.source_kind != WorkspaceMessageSourceKind::AttentionSummary
                        || message.scope.job_id.as_deref() != Some(plan.plan_id.as_str())
                }),
                "unverified or ambiguous scope must not emit pending-approval attention"
            );
        }

        assert!(snap
            .native_samples
            .iter()
            .all(|sample| sample.chat_identity.source_id == source_id));
        assert!(snap.messages.items.iter().all(|message| {
            message.summary
                != "The latest recorded published plan referenced by this job has no approval linked to the job."
        }));
    }

    #[test]
    fn workspace_snapshot_matching_approval_removes_pending_approval_attention() {
        let tree = TestTree::new("pending-approval-cleared");
        let stores = TestStores::new(&tree, "stores");
        let app_data = tree.dir("app-data");
        let project = tree.dir("repo-pending-cleared");
        let source_id = stores.canonical_source_id();
        let binding_id = "bnd_ws_pending_cleared_01";
        let thread_uuid = "0196ed00-0000-7000-8000-000000000907";
        let task_id = "task-pending-cleared";
        let plan = publish_legacy_plan_revision(
            &stores,
            binding_id,
            "plan_ws_pending_cleared_01",
            0,
            "Published legacy plan before approval",
            vec![legacy_plan_task(task_id, "Pending cleared task")],
        );
        let chat_identity = write_verified_chat_sample(
            &stores,
            &source_id,
            binding_id,
            thread_uuid,
            &project,
            "epoch_pending_cleared",
        );
        let service = ObservationService::new(stores.config(&app_data));

        let before = service
            .workspace_snapshot(None)
            .expect("workspace_snapshot before matching approval");
        let before_history = before
            .job_histories
            .iter()
            .find(|history| history.job.job_id == plan.plan_id)
            .expect("pending approval history before approval");
        assert_eq!(
            before_history
                .current_attention
                .as_ref()
                .map(|attention| attention.kind),
            Some(WorkspaceAttentionKind::NeedsApproval)
        );
        assert!(before.messages.items.iter().any(|message| {
            message.source_kind == WorkspaceMessageSourceKind::AttentionSummary
                && message.scope.job_id.as_deref() == Some(plan.plan_id.as_str())
                && message.summary
                    == "The latest recorded published plan referenced by this job has no approval linked to the job."
        }));

        let approval = make_legacy_worker_approval(
            &plan,
            binding_id,
            thread_uuid,
            &project,
            &[task_id.to_string()],
            1_700_000_907_000,
        );
        write_legacy_approvals_ledger(&stores, std::slice::from_ref(&approval));

        let after = service
            .workspace_snapshot(None)
            .expect("workspace_snapshot after matching approval");
        let after_history = after
            .job_histories
            .iter()
            .find(|history| history.job.job_id == plan.plan_id)
            .expect("approved legacy plan history");
        assert_eq!(after_history.job.approval_status, "approved");
        assert_eq!(
            after_history.job.chat_identity.as_ref(),
            Some(&chat_identity)
        );
        assert_eq!(after_history.job.execution_status, "not_started");
        assert_ne!(after_history.job.state, ObservationJobState::Completed);
        assert!(
            after_history.current_attention.is_none(),
            "persisted approval evidence must retire the pending-approval attention"
        );
        assert!(after_history
            .tasks
            .iter()
            .all(|task| task.current_attention.is_none()));
        assert_eq!(
            after_history.acceptance_proof.status,
            WorkspaceAcceptanceStatus::Unknown,
            "approval alone must never claim Worker completion acceptance"
        );
        assert!(after_history
            .acceptance_proof
            .accepted_candidate_id
            .is_none());
        assert!(after_history
            .acceptance_proof
            .combined_candidate_id
            .is_none());
        assert!(after_history.acceptance_proof.closure_verdict_id.is_none());

        assert_eq!(after.chats.len(), 1);
        assert_eq!(after.chats[0].identity, chat_identity);
        assert_eq!(after.chats[0].active_job_count, 1);
        assert_eq!(after.chats[0].attention_count, 0);
        assert!(after.messages.items.iter().all(|message| {
            !(message.source_kind == WorkspaceMessageSourceKind::AttentionSummary
                && message.scope.job_id.as_deref() == Some(plan.plan_id.as_str())
                && message.summary
                    == "The latest recorded published plan referenced by this job has no approval linked to the job.")
        }));
        assert!(after
            .messages
            .items
            .iter()
            .all(|message| message.source_record_id != format!("attn_{}", plan.plan_id)));
        let plan_message = after
            .messages
            .items
            .iter()
            .find(|message| {
                message.source_kind == WorkspaceMessageSourceKind::PlanSummary
                    && message.scope.job_id.as_deref() == Some(plan.plan_id.as_str())
            })
            .expect("approved plan summary message");
        assert_eq!(
            plan_message.scope.chat_identity.as_ref(),
            Some(&chat_identity)
        );
        assert!(
            after.messages.items.iter().all(|message| !message
                .summary
                .contains("Do not leak this legacy instruction")),
            "approval must not introduce raw task instructions"
        );
    }

    #[tokio::test]
    async fn workspace_presence_preparation_caps_acquisition_at_64_with_truthful_chat_omissions() {
        let mut queries = Vec::new();
        for index in 0..40 {
            queries.push(test_presence_query(
                "chat-a",
                &format!("exec-a-{index:02}"),
                &format!("task-a-{index:02}"),
                &format!("item-a-{index:02}"),
            ));
        }
        for index in 0..40 {
            queries.push(test_presence_query(
                "chat-b",
                &format!("exec-b-{index:02}"),
                &format!("task-b-{index:02}"),
                &format!("item-b-{index:02}"),
            ));
        }
        queries.push(test_presence_query(
            "chat-a",
            "exec-a-00",
            "task-a-00",
            "item-a-duplicate",
        ));

        let prepared = prepare_workspace_presence_queries(queries);
        assert_eq!(prepared.retained.len(), 64);
        assert_eq!(
            prepared
                .retained
                .iter()
                .map(|query| (
                    query.chat_key.clone(),
                    query.execution_ref.clone(),
                    query.task_id.clone()
                ))
                .collect::<BTreeSet<_>>()
                .len(),
            64,
            "retained rows must remain unique by chat, execution, and task"
        );
        assert_eq!(
            prepared.omitted_by_chat.values().copied().sum::<usize>(),
            16
        );
        assert_eq!(prepared.omitted_by_chat.get("chat-b").copied(), Some(16));
        assert!(
            !prepared.omitted_by_chat.contains_key("chat-a"),
            "the deterministic global bound must not claim omissions for retained chats"
        );
        assert!(prepared.retained.iter().any(|query| {
            query.chat_key == "chat-a"
                && query.execution_ref == "exec-a-00"
                && query.task_id == "task-a-00"
                && query.item_id == "item-a-00"
        }));

        let task_split = prepare_workspace_presence_queries(vec![
            test_presence_query("chat-task-split", "exec-shared", "task-one", "item-one"),
            test_presence_query("chat-task-split", "exec-shared", "task-two", "item-two"),
        ]);
        assert_eq!(
            task_split.retained.len(),
            2,
            "the same execution under different tasks must not be deduplicated"
        );
        assert!(task_split.omitted_by_chat.is_empty());

        let attempted = Arc::new(AtomicUsize::new(0));
        let acquire = {
            let attempted = Arc::clone(&attempted);
            move |query: WorkspacePresenceQuery| {
                let attempted = Arc::clone(&attempted);
                async move {
                    attempted.fetch_add(1, Ordering::SeqCst);
                    Some(test_presence_result(&query))
                }
            }
        };
        let results = collect_bounded_workspace_presence(
            prepared.retained,
            Instant::now() + Duration::from_secs(2),
            Duration::from_millis(750),
            8,
            acquire,
        )
        .await;
        assert_eq!(results.len(), 64);
        assert_eq!(
            attempted.load(Ordering::SeqCst),
            64,
            "candidates dropped by the global bound must never reach host acquisition"
        );
    }

    #[tokio::test]
    async fn workspace_presence_refresh_preserves_completed_results_and_cancels_pending_at_deadline(
    ) {
        struct DropProbe(Arc<AtomicUsize>);
        impl Drop for DropProbe {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }

        let queries = vec![
            test_presence_query("chat-fast", "exec-fast-1", "task-fast-1", "item-fast-1"),
            test_presence_query("chat-fast", "exec-fast-2", "task-fast-2", "item-fast-2"),
            test_presence_query("chat-slow", "exec-slow-1", "task-slow-1", "item-slow-1"),
            test_presence_query("chat-slow", "exec-slow-2", "task-slow-2", "item-slow-2"),
        ];
        let dropped = Arc::new(AtomicUsize::new(0));
        let acquire = {
            let dropped = Arc::clone(&dropped);
            move |query: WorkspacePresenceQuery| {
                let dropped = Arc::clone(&dropped);
                async move {
                    if query.execution_ref.starts_with("exec-fast-") {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        Some(test_presence_result(&query))
                    } else {
                        let _probe = DropProbe(dropped);
                        tokio::time::sleep(Duration::from_secs(60)).await;
                        Some(test_presence_result(&query))
                    }
                }
            }
        };
        let started = Instant::now();
        let results = collect_bounded_workspace_presence(
            queries,
            started + Duration::from_millis(200),
            Duration::from_millis(750),
            8,
            acquire,
        )
        .await;
        let elapsed = started.elapsed();
        assert_eq!(results.len(), 2);
        assert!(results.iter().all(|result| result
            .presence
            .as_ref()
            .is_some_and(|presence| presence.execution_ref.starts_with("exec-fast-"))));
        assert!(elapsed >= Duration::from_millis(150));
        assert!(elapsed < Duration::from_secs(2));
        assert_eq!(
            dropped.load(Ordering::SeqCst),
            2,
            "pending acquisition futures must be dropped before refresh returns"
        );
    }

    #[tokio::test]
    async fn workspace_presence_refresh_keeps_completed_presence_when_metadata_is_slow() {
        let mut merged =
            test_presence_query("chat-mixed", "exec-mixed", "task-mixed", "item-mixed");
        merged.lookup_terminal_history = true;

        let acquire = |query: WorkspacePresenceQuery| async move {
            if query.lookup_presence {
                tokio::time::sleep(Duration::from_millis(10)).await;
            } else {
                tokio::time::sleep(Duration::from_secs(60)).await;
            }
            Some(test_presence_result(&query))
        };
        let started = Instant::now();
        let results = collect_bounded_workspace_presence(
            vec![merged],
            started + Duration::from_millis(200),
            Duration::from_millis(750),
            8,
            acquire,
        )
        .await;
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "the single shared deadline must still bound the split acquisitions"
        );
        assert_eq!(
            results.len(),
            1,
            "a completed presence sample must not be discarded with the slow metadata part"
        );
        let presence = results[0]
            .presence
            .as_ref()
            .expect("completed presence sample retained");
        assert_eq!(presence.sampled_at_ms, Some(1_700_000_000_000));
        assert_eq!(presence.sample_age_ms, Some(42));
        assert_eq!(presence.expires_at_ms, Some(1_700_000_005_000));
        assert!(
            results[0].execution.is_none(),
            "the timed-out metadata part must not invent an execution"
        );
    }

    #[tokio::test]
    async fn workspace_presence_refresh_starts_later_live_presence_before_prior_slow_metadata() {
        // 32 earlier metadata-only jobs would consume all eight slots in a single FIFO. The later
        // live presence lookup must still start and complete under the unchanged per-call, total,
        // and concurrency budgets.
        let mut queries: Vec<WorkspacePresenceQuery> = (0..32)
            .map(|index| {
                let mut query = test_presence_query(
                    "chat-metadata",
                    &format!("exec-metadata-{index:02}"),
                    &format!("task-metadata-{index:02}"),
                    &format!("item-metadata-{index:02}"),
                );
                query.lookup_presence = false;
                query.lookup_terminal_history = true;
                query
            })
            .collect();
        queries.push(test_presence_query(
            "chat-later-live",
            "exec-later-live",
            "task-later-live",
            "item-later-live",
        ));

        let presence_started = Arc::new(AtomicUsize::new(0));
        let metadata_started = Arc::new(AtomicUsize::new(0));
        let acquire = {
            let presence_started = Arc::clone(&presence_started);
            let metadata_started = Arc::clone(&metadata_started);
            move |query: WorkspacePresenceQuery| {
                let presence_started = Arc::clone(&presence_started);
                let metadata_started = Arc::clone(&metadata_started);
                async move {
                    if query.lookup_presence {
                        presence_started.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    } else {
                        metadata_started.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_secs(60)).await;
                    }
                    Some(test_presence_result(&query))
                }
            }
        };
        let started = Instant::now();
        let results = collect_bounded_workspace_presence(
            queries,
            started + Duration::from_millis(250),
            Duration::from_millis(750),
            8,
            acquire,
        )
        .await;
        assert_eq!(
            presence_started.load(Ordering::SeqCst),
            1,
            "the later live presence lookup must start before the shared deadline"
        );
        assert!(
            metadata_started.load(Ordering::SeqCst) >= 8,
            "metadata enrichment must still run in the remaining slots"
        );
        assert_eq!(
            results.len(),
            1,
            "only the completed fast presence sample is retained at the deadline"
        );
        assert_eq!(
            results[0]
                .presence
                .as_ref()
                .map(|presence| presence.execution_ref.as_str()),
            Some("exec-later-live")
        );
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    #[tokio::test]
    async fn workspace_presence_refresh_never_exceeds_eight_active_acquisitions() {
        let queries: Vec<WorkspacePresenceQuery> = (0..24)
            .map(|index| {
                test_presence_query(
                    "chat-concurrency",
                    &format!("exec-{index:02}"),
                    &format!("task-{index:02}"),
                    &format!("item-{index:02}"),
                )
            })
            .collect();
        let active = Arc::new(AtomicUsize::new(0));
        let max_active = Arc::new(AtomicUsize::new(0));
        let acquire = {
            let active = Arc::clone(&active);
            let max_active = Arc::clone(&max_active);
            move |query: WorkspacePresenceQuery| {
                let active = Arc::clone(&active);
                let max_active = Arc::clone(&max_active);
                async move {
                    let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                    max_active.fetch_max(now, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    active.fetch_sub(1, Ordering::SeqCst);
                    Some(test_presence_result(&query))
                }
            }
        };
        let results = collect_bounded_workspace_presence(
            queries,
            Instant::now() + Duration::from_secs(5),
            Duration::from_millis(750),
            8,
            acquire,
        )
        .await;
        assert_eq!(results.len(), 24);
        assert_eq!(
            max_active.load(Ordering::SeqCst),
            8,
            "presence acquisitions must stay within the eight-call concurrency bound"
        );
    }

    #[tokio::test]
    async fn workspace_presence_refresh_missing_stores_creates_nothing_and_preserves_permissions() {
        let tree = TestTree::new("presence-missing-stores");
        let existing = tree.dir("existing-store");
        set_mode(&existing, 0o700);
        let existing_file = tree.write_file("existing-store/marker.json", b"{}", 0o600);
        let authority = tree.join("missing-authority");
        let sessions = tree.join("missing-sessions");
        let before = snapshot_tree_fingerprints(tree.path());
        assert!(!authority.exists());
        assert!(!sessions.exists());

        let results = refresh_workspace_backlog_presence(vec![test_presence_query_with_dirs(
            "chat-missing",
            "exec-missing",
            "task-missing",
            "item-missing",
            &authority,
            &sessions,
        )])
        .await;

        assert!(results.is_empty());
        assert_eq!(snapshot_tree_fingerprints(tree.path()), before);
        assert!(!authority.exists());
        assert!(!sessions.exists());
        assert_eq!(
            fs::metadata(&existing_file)
                .expect("existing marker metadata")
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
        assert_eq!(
            fs::metadata(tree.path())
                .expect("test root metadata")
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
    }

    const MAX_NATIVE_CAPTURE_REQUEST_BYTES: u64 = 64 * 1024;

    #[derive(Debug, serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct NativeCaptureRequest {
        runtime_state_dir: PathBuf,
        registry_dir: PathBuf,
        plans_dir: PathBuf,
        authority_dir: PathBuf,
        sessions_dir: PathBuf,
        observation_registry_dir: PathBuf,
        project_root: PathBuf,
        binding_id: String,
        thread_uuid: String,
        output_path: PathBuf,
    }

    fn require_existing_canonical_private_dir(path: &Path, label: &str) -> PathBuf {
        assert!(path.is_absolute(), "{label} must be an absolute path");
        let canonical = fs::canonicalize(path)
            .unwrap_or_else(|err| panic!("{label} must be an existing canonical directory: {err}"));
        assert_eq!(
            canonical, path,
            "{label} must be an absolute canonical path without symlink or traversal components"
        );
        validate_existing_private_dir_readonly(path).unwrap_or_else(|err| {
            panic!("{label} must be an existing owner-private 0700 directory: {err}")
        });
        path.to_path_buf()
    }

    fn require_existing_canonical_project_root(path: &Path) -> PathBuf {
        assert!(path.is_absolute(), "project_root must be an absolute path");
        let meta = fs::symlink_metadata(path)
            .unwrap_or_else(|err| panic!("project_root must exist: {err}"));
        assert!(
            !meta.file_type().is_symlink() && meta.file_type().is_dir(),
            "project_root must be a non-symlink directory"
        );
        let canonical = fs::canonicalize(path)
            .unwrap_or_else(|err| panic!("project_root must be canonicalizable: {err}"));
        assert_eq!(
            canonical, path,
            "project_root must be an absolute canonical path without symlink or traversal components"
        );
        path.to_path_buf()
    }

    fn require_capture_output_path(path: &Path) -> PathBuf {
        assert!(path.is_absolute(), "output_path must be an absolute path");
        let file_name = path
            .file_name()
            .unwrap_or_else(|| panic!("output_path must name a file"));
        assert!(!file_name.is_empty(), "output_path must name a file");
        let parent = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| panic!("output_path must have an absolute parent directory"));
        require_existing_canonical_private_dir(parent, "output_path parent");
        assert_eq!(
            path,
            parent.join(file_name),
            "output_path must be an absolute canonical file path without traversal components"
        );
        match fs::symlink_metadata(path) {
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Ok(_) => panic!("output_path must not already exist; refusing to overwrite"),
            Err(err) => panic!("output_path must be safely inspectable before create: {err}"),
        }
        path.to_path_buf()
    }

    fn load_native_capture_request() -> (PathBuf, NativeCaptureRequest) {
        let raw_path = env::var("THREADLANE_NATIVE_CAPTURE_REQUEST").unwrap_or_else(|_| {
            panic!(
                "THREADLANE_NATIVE_CAPTURE_REQUEST must point to a private request JSON file; a missing environment variable is a hard failure"
            )
        });
        assert!(
            !raw_path.trim().is_empty(),
            "THREADLANE_NATIVE_CAPTURE_REQUEST must be a non-empty path"
        );
        let request_path = PathBuf::from(raw_path);
        assert!(
            request_path.is_absolute(),
            "THREADLANE_NATIVE_CAPTURE_REQUEST must be an absolute path"
        );
        let canonical = fs::canonicalize(&request_path).unwrap_or_else(|err| {
            panic!("THREADLANE_NATIVE_CAPTURE_REQUEST must reference an existing file: {err}")
        });
        assert_eq!(
            canonical, request_path,
            "THREADLANE_NATIVE_CAPTURE_REQUEST must be an absolute canonical path without symlink or traversal components"
        );
        let parent = request_path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| panic!("request file path must have an absolute parent directory"));
        require_existing_canonical_private_dir(parent, "request file parent");
        let expected_meta =
            validate_existing_private_file_readonly(&request_path, MAX_NATIVE_CAPTURE_REQUEST_BYTES)
                .unwrap_or_else(|err| {
                    panic!(
                        "request file must be an existing owner-private 0600 file within a private 0700 directory: {err}"
                    )
                });
        let mut file = fs::File::open(&request_path)
            .unwrap_or_else(|err| panic!("request file must open read-only: {err}"));
        let opened_meta = file
            .metadata()
            .unwrap_or_else(|err| panic!("request file metadata must be readable: {err}"));
        assert_eq!(
            (opened_meta.dev(), opened_meta.ino()),
            (expected_meta.dev(), expected_meta.ino()),
            "request file identity changed while opening"
        );
        let mut bytes = Vec::new();
        std::io::Read::by_ref(&mut file)
            .take(MAX_NATIVE_CAPTURE_REQUEST_BYTES + 1)
            .read_to_end(&mut bytes)
            .unwrap_or_else(|err| panic!("request file must read as private JSON: {err}"));
        assert!(
            bytes.len() as u64 <= MAX_NATIVE_CAPTURE_REQUEST_BYTES,
            "request file exceeds the maximum private request size"
        );
        let request: NativeCaptureRequest = serde_json::from_slice(&bytes).unwrap_or_else(|err| {
            panic!("request file must match the exact capture schema with no unknown fields: {err}")
        });
        (request_path, request)
    }

    /// Explicit opt-in acceptance collector for a fresh native chat before work begins.
    ///
    /// This test intentionally never fabricates a passing result. A missing environment variable,
    /// malformed/unknown request field, non-private path, or absent real native sample is a hard
    /// failure. It reads the supplied real stores read-only, runs only the production observation
    /// chain, and writes exactly one new private JSON output file.
    ///
    /// The live runtime fingerprint intentionally excludes the externally produced
    /// `native-chat-samples/` subtree because a genuine sampler rewrites it concurrently. The
    /// isolated read-only regressions continue to prove runtime sidecar read purity.
    #[tokio::test]
    #[ignore = "requires explicit isolated real native acceptance context"]
    async fn capture_real_native_workspace_before_work() {
        let (_request_file, request) = load_native_capture_request();

        let runtime_state_dir =
            require_existing_canonical_private_dir(&request.runtime_state_dir, "runtime_state_dir");
        let registry_dir =
            require_existing_canonical_private_dir(&request.registry_dir, "registry_dir");
        let plans_dir = require_existing_canonical_private_dir(&request.plans_dir, "plans_dir");
        let authority_dir =
            require_existing_canonical_private_dir(&request.authority_dir, "authority_dir");
        let sessions_dir =
            require_existing_canonical_private_dir(&request.sessions_dir, "sessions_dir");
        let observation_registry_dir = require_existing_canonical_private_dir(
            &request.observation_registry_dir,
            "observation_registry_dir",
        );
        let project_root = require_existing_canonical_project_root(&request.project_root);
        let output_path = require_capture_output_path(&request.output_path);

        assert!(
            fs::read_dir(&observation_registry_dir)
                .expect("observation_registry_dir must be readable")
                .next()
                .is_none(),
            "observation_registry_dir must be an empty parent-created 0700 directory; this collector never initializes linked contexts"
        );

        let expected_source_id =
            compute_observation_source_id(&plans_dir, &authority_dir, &sessions_dir).expect(
                "compute the actual observation source id for the supplied real store triad",
            );
        let expected_identity = WorkspaceChatIdentity::new(
            &expected_source_id,
            &request.binding_id,
            &request.thread_uuid,
            &path_text(&project_root),
        )
        .expect(
            "request binding_id, thread_uuid, and project_root must form a valid canonical chat identity",
        );
        assert_eq!(
            expected_identity.binding_id, request.binding_id,
            "binding_id must already be in its exact canonical form"
        );
        assert_eq!(
            expected_identity.thread_uuid, request.thread_uuid,
            "thread_uuid must already be a canonical non-nil lowercase UUID"
        );

        let stores_before = [
            (
                "runtime_state_dir",
                snapshot_live_runtime_fingerprints(&runtime_state_dir),
            ),
            ("registry_dir", snapshot_tree_fingerprints(&registry_dir)),
            ("plans_dir", snapshot_tree_fingerprints(&plans_dir)),
            ("authority_dir", snapshot_tree_fingerprints(&authority_dir)),
            ("sessions_dir", snapshot_tree_fingerprints(&sessions_dir)),
            (
                "observation_registry_dir",
                snapshot_tree_fingerprints(&observation_registry_dir),
            ),
        ];

        let service = ObservationService::new(ObservationSourceConfig {
            runtime_state_dir: Some(runtime_state_dir.clone()),
            registry_dir: registry_dir.clone(),
            plans_dir: plans_dir.clone(),
            authority_dir: authority_dir.clone(),
            sessions_dir: sessions_dir.clone(),
            app_data_dir: observation_registry_dir.clone(),
        });

        let before_ms = current_observation_time_ms();
        let mut bundle = service
            .workspace_snapshot_bundle(Some(ObservationSnapshotRequest {
                source_id: Some(expected_source_id.clone()),
                ..Default::default()
            }))
            .expect(
                "production workspace_snapshot_bundle must succeed for the isolated real acceptance context",
            );
        let after_ms = current_observation_time_ms();

        assert!(
            bundle.presence_queries.is_empty(),
            "a fresh before-work chat must have no Worker presence queries"
        );
        let presence_query_count = bundle.presence_queries.len();
        let presence = refresh_workspace_backlog_presence(bundle.presence_queries).await;
        let presence_result_count = presence.len();
        assert_eq!(
            presence_result_count, 0,
            "a fresh before-work chat must produce no host presence results"
        );
        let snapshot = apply_workspace_presence_results(&mut bundle.snapshot, presence);

        let stores_after = [
            (
                "runtime_state_dir",
                snapshot_live_runtime_fingerprints(&runtime_state_dir),
            ),
            ("registry_dir", snapshot_tree_fingerprints(&registry_dir)),
            ("plans_dir", snapshot_tree_fingerprints(&plans_dir)),
            ("authority_dir", snapshot_tree_fingerprints(&authority_dir)),
            ("sessions_dir", snapshot_tree_fingerprints(&sessions_dir)),
            (
                "observation_registry_dir",
                snapshot_tree_fingerprints(&observation_registry_dir),
            ),
        ];
        for ((label, before), (after_label, after)) in stores_before.into_iter().zip(stores_after) {
            assert_eq!(label, after_label);
            assert!(
                before == after,
                "{label} changed during the production observation chain; only the explicit private output file may be written"
            );
        }

        assert_eq!(
            snapshot.schema_version, WORKSPACE_SNAPSHOT_SCHEMA_VERSION,
            "collector must capture the current production workspace schema"
        );
        assert!(
            snapshot.generated_at_ms >= before_ms && snapshot.generated_at_ms <= after_ms,
            "workspace snapshot must be generated from the real current time"
        );
        assert_eq!(
            snapshot.observation.sources.len(),
            1,
            "the isolated acceptance context must expose exactly one observation source"
        );
        assert_eq!(
            snapshot.observation.sources[0].id, expected_source_id,
            "observation source id must match the actual supplied store triad"
        );
        assert_eq!(
            snapshot.observation.sources[0].availability,
            ObservationSourceAvailability::Available,
            "the supplied real observation source must be available"
        );

        assert_eq!(
            snapshot.chats.len(),
            1,
            "the isolated acceptance context must expose exactly one verified chat"
        );
        let chat = &snapshot.chats[0];
        assert_eq!(
            chat.identity, expected_identity,
            "chat scope must match the exact actual source, binding, thread, and canonical project"
        );
        assert_eq!(chat.identity.source_id, expected_source_id);
        assert_eq!(chat.identity.binding_id, request.binding_id);
        assert_eq!(chat.identity.thread_uuid, request.thread_uuid);
        assert_eq!(
            chat.identity.canonical_project_scope,
            path_text(&project_root)
        );
        assert_eq!(
            chat.availability,
            WorkspaceAvailabilityState::Available,
            "the actual native sample must be fresh at capture time"
        );
        assert_eq!(chat.active_job_count, 0);
        assert_eq!(chat.attention_count, 0);

        assert_eq!(
            snapshot.native_samples.len(),
            1,
            "the isolated before-work chat must have exactly one actual native sample"
        );
        let sample = &snapshot.native_samples[0];
        assert_eq!(
            sample.chat_identity, expected_identity,
            "native sample scope must match the exact actual chat identity"
        );
        sample
            .validate()
            .expect("the actual native sample must satisfy the production contract");
        let observed_at_ms = sample
            .observed_at_ms
            .expect("the actual native sample must carry observed_at_ms");
        let last_success_at_ms = sample
            .last_success_at_ms
            .expect("the actual native sample must carry last_success_at_ms");
        assert!(
            observed_at_ms > 0 && last_success_at_ms > 0,
            "actual native sample timestamps must be positive"
        );
        assert!(
            observed_at_ms <= snapshot.generated_at_ms,
            "native sample observed_at_ms must not be advanced past the real capture time"
        );
        assert!(
            last_success_at_ms <= observed_at_ms,
            "native sample last_success_at_ms must not exceed observed_at_ms"
        );
        let stale_threshold_ms = snapshot.sampling_policy.stale_threshold_ms as i64;
        assert!(
            snapshot.generated_at_ms - observed_at_ms <= stale_threshold_ms,
            "native sample must be fresh from its original observed_at_ms"
        );
        assert!(
            snapshot.generated_at_ms - last_success_at_ms <= stale_threshold_ms,
            "native sample must be fresh from its original last_success_at_ms"
        );
        let evaluated = sample.evaluate_at(
            snapshot.generated_at_ms,
            snapshot.sampling_policy.stale_threshold_ms,
        );
        assert_eq!(
            evaluated.effective_availability,
            WorkspaceAvailabilityState::Available,
            "the actual native sample must evaluate as available at capture time"
        );

        // A genuine live MCP sampler may persist a newer sequence while the collector runs.
        // Re-read at the actual current clock, never at the frozen snapshot clock, and accept only
        // the same four-part chat scope / producer epoch / backend process identity. The captured
        // snapshot sample is never regenerated, advanced, or written back to its sidecar.
        let reread_at_ms = current_observation_time_ms();
        assert!(
            snapshot.generated_at_ms <= reread_at_ms,
            "the live reread clock must not precede the real snapshot capture time"
        );
        assert!(
            observed_at_ms <= reread_at_ms && last_success_at_ms <= reread_at_ms,
            "the captured sample timestamps must remain at or before the actual current clock"
        );
        let raw_report = read_workspace_native_samples_readonly(
            &runtime_state_dir,
            Some(&expected_source_id),
            reread_at_ms,
        )
        .expect("read the actual native sample sidecars read-only");
        let raw_entry = raw_report
            .entries
            .iter()
            .find(|entry| entry.sample.chat_identity == expected_identity)
            .expect("the matching actual native sample sidecar must exist");
        let raw_sample = &raw_entry.sample;
        assert_eq!(
            raw_sample.chat_identity, sample.chat_identity,
            "the live sidecar must retain the exact four-part chat scope"
        );
        assert_eq!(
            raw_sample.producer_epoch, sample.producer_epoch,
            "the live sidecar must retain the captured producer epoch"
        );
        assert_eq!(
            raw_sample.backend_process_instance, sample.backend_process_instance,
            "the live sidecar must retain the captured backend process identity"
        );
        assert!(
            raw_sample.sequence >= sample.sequence,
            "the live sidecar sequence must not regress below the captured sequence"
        );
        if raw_sample.sequence == sample.sequence {
            assert_eq!(
                raw_sample.observed_at_ms, sample.observed_at_ms,
                "an unchanged live sequence must preserve the exact captured observed_at_ms bytes"
            );
            assert_eq!(
                raw_sample.last_success_at_ms, sample.last_success_at_ms,
                "an unchanged live sequence must preserve the exact captured last_success_at_ms bytes"
            );
        } else {
            let raw_observed_at_ms = raw_sample
                .observed_at_ms
                .expect("a newer live sidecar must carry observed_at_ms");
            let raw_last_success_at_ms = raw_sample
                .last_success_at_ms
                .expect("a newer live sidecar must carry last_success_at_ms");
            assert!(
                raw_observed_at_ms >= observed_at_ms,
                "a newer live sequence must carry a monotonic original observed_at_ms"
            );
            assert!(
                raw_last_success_at_ms >= last_success_at_ms,
                "a newer live sequence must carry a monotonic original last_success_at_ms"
            );
        }

        assert!(
            snapshot.observation.jobs.is_empty(),
            "a fresh before-work chat must have no observation jobs"
        );
        assert!(
            snapshot.job_histories.is_empty(),
            "a fresh before-work chat must have no job history"
        );
        assert_eq!(
            snapshot.chat_work.len(),
            1,
            "the isolated before-work chat must expose exactly one bounded chat work entry"
        );
        let work = &snapshot.chat_work[0];
        assert_eq!(
            work.identity, expected_identity,
            "chat work scope must match the exact actual chat identity"
        );
        assert!(
            work.items.is_empty(),
            "a fresh before-work chat must have no backlog items"
        );
        assert!(
            work.events.is_empty(),
            "a fresh before-work chat must have no backlog events"
        );
        assert!(
            work.worker_presence.is_empty(),
            "a fresh before-work chat must have no worker presence rows"
        );
        assert_eq!(work.bounds.items_omitted, 0);
        assert_eq!(work.bounds.events_omitted, 0);
        assert_eq!(work.bounds.presence_omitted, 0);

        let projected_snapshot_json = serde_json::to_vec_pretty(&snapshot)
            .expect("serialize the actual projected workspace snapshot");
        assert!(
            !projected_snapshot_json.is_empty(),
            "serialized workspace snapshot must not be empty"
        );

        let mut output_options = fs::OpenOptions::new();
        output_options.write(true).create_new(true).mode(0o600);
        let mut output_file = output_options.open(&output_path).unwrap_or_else(|err| {
            panic!("output_path must be creatable exactly once with create-new semantics: {err}")
        });
        output_file
            .write_all(&projected_snapshot_json)
            .unwrap_or_else(|err| panic!("output file must accept the serialized snapshot: {err}"));
        output_file
            .sync_all()
            .unwrap_or_else(|err| panic!("output file must sync before success: {err}"));
        drop(output_file);
        set_mode(&output_path, 0o600);
        let output_meta = validate_existing_private_file_readonly(
            &output_path,
            projected_snapshot_json.len() as u64,
        )
        .expect("the explicit output file must remain owner-private 0600");
        assert_eq!(
            output_meta.len(),
            projected_snapshot_json.len() as u64,
            "the explicit output file must contain the complete serialized snapshot"
        );

        let backlog_items = snapshot
            .chat_work
            .iter()
            .map(|entry| entry.items.len())
            .sum::<usize>();
        let backlog_events = snapshot
            .chat_work
            .iter()
            .map(|entry| entry.events.len())
            .sum::<usize>();
        let worker_presence = snapshot
            .chat_work
            .iter()
            .map(|entry| entry.worker_presence.len())
            .sum::<usize>();
        let summary = format!(
            "threadlane native workspace capture: status=captured schema_version={} sources={} chats={} native_samples={} job_histories={} observation_jobs={} chat_work={} backlog_items={} backlog_events={} worker_presence={} presence_queries={} presence_results={} messages={} output_bytes={}",
            snapshot.schema_version,
            snapshot.observation.sources.len(),
            snapshot.chats.len(),
            snapshot.native_samples.len(),
            snapshot.job_histories.len(),
            snapshot.observation.jobs.len(),
            snapshot.chat_work.len(),
            backlog_items,
            backlog_events,
            worker_presence,
            presence_query_count,
            presence_result_count,
            snapshot.messages.items.len(),
            projected_snapshot_json.len(),
        );
        assert!(
            summary.len() <= 512,
            "collector summary must remain bounded and contain only counts/status"
        );
        println!("{summary}");
    }

    #[allow(clippy::too_many_arguments)]
    fn write_forecast_record_fixture(
        plans_dir: &Path,
        approval: &ApprovalRecord,
        status: &str,
        reason: &str,
        triggered: bool,
        advisor: Option<(&str, &str, &str, &str)>,
        request_summary_sha: Option<&str>,
    ) -> PathBuf {
        let forecasts_root = plans_dir.join(FORECAST_SUBDIR);
        if !forecasts_root.exists() {
            make_private_dir(&forecasts_root);
        }
        let subject_dir = forecasts_root.join(&approval.subject_digest);
        if !subject_dir.exists() {
            make_private_dir(&subject_dir);
        }
        let task = &approval.tasks[0];
        let mut obj = serde_json::json!({
            "schema_version": 1,
            "advisory_only": true,
            "mode": "shadow",
            "binding_id": approval.binding_id,
            "thread_uuid": approval.thread_uuid,
            "plan_id": approval.plan_id,
            "plan_revision": approval.plan_revision,
            "task_id": task.task_id,
            "profile_id": approval.profile_id,
            "profile_revision": approval.registry_revision,
            "base_commit": approval.base_commit,
            "subject_digest": approval.subject_digest,
            "baseline_difficulty": task.difficulty,
            "complexity": {
                "component_count": if triggered { 3 } else { 1 },
                "coupled": triggered,
                "uncertain": false
            },
            "summary_sha256": "1".repeat(64),
            "triggered": triggered,
            "status": status,
            "reason": reason,
            "recorded_at_ms": 1_700_000_321_500u64
        });
        if let Some((adapter, tool_id, model_id, model_arg)) = advisor {
            obj["advisor"] = serde_json::json!({
                "tool_id": tool_id,
                "model_id": model_id,
                "model_arg": model_arg,
                "adapter": adapter
            });
        }
        if status == "launched" {
            obj["request_summary_sha256"] = serde_json::json!(request_summary_sha.unwrap_or(""));
            obj["request_file"] = serde_json::json!("request.json");
            obj["advice_file"] = serde_json::json!("advice.json");
            obj["pid_hint"] = serde_json::json!(4242u32);
        }
        let record_path = subject_dir.join(FORECAST_RECORD_FILENAME);
        write_private_json(&record_path, &obj);
        subject_dir
    }

    #[allow(clippy::too_many_arguments)]
    fn write_advice_json_fixture(
        subject_dir: &Path,
        approval: &ApprovalRecord,
        provider: &str,
        tool_id: &str,
        model_id: &str,
        requested_model: &str,
        echoed_model: &str,
        request_summary_sha: &str,
        source: &str,
        cache_age_ms: Option<u64>,
        difficulty: Option<&str>,
        reason_code: &str,
    ) {
        let task = &approval.tasks[0];
        let is_provider = source == "provider";
        let obj = serde_json::json!({
            "untrusted_data": true,
            "advisory_only": true,
            "mode": "shadow",
            "source": source,
            "context_id": approval.thread_uuid,
            "task_id": task.task_id,
            "task_revision": approval.plan_revision,
            "registry_revision": approval.registry_revision,
            "profile_id": approval.profile_id,
            "tool_id": tool_id,
            "model_id": model_id,
            "requested_model": requested_model,
            "summary_sha256": request_summary_sha,
            "cache_key": "2".repeat(64),
            "advice": {
                "provider": provider,
                "model": echoed_model,
                "difficulty": difficulty,
                "confidence": difficulty.map(|_| 0.9),
                "needs_review": difficulty.is_none(),
                "reason_code": reason_code,
                "input_tokens": 120,
                "output_tokens": 12
            },
            "baseline_difficulty": null,
            "agrees_with_baseline": null,
            "provider_call_performed": is_provider,
            "cache_age_ms": cache_age_ms,
            "elapsed_ms": if is_provider { 350 } else { 4 }
        });
        write_private_json(&subject_dir.join(FORECAST_ADVICE_FILENAME), &obj);
    }

    #[test]
    fn workspace_snapshot_projects_scoped_jev_and_openai_decision_badges_transitions_and_stays_readonly(
    ) {
        let tree = TestTree::new("decision-badges-e2e");
        let stores = TestStores::new(&tree, "stores");
        let app_data = tree.dir("app-data");
        let project = tree.dir("repo-decision-badges");
        let thread_uuid = "0196ed00-0000-7000-8000-000000000d01";
        let source_id = stores.canonical_source_id();

        let mut core = Core::open(stores.state.join("state.db")).expect("open state db");
        let binding = core
            .create_binding(thread_uuid, "Decision Badge Chat")
            .expect("create binding");

        let make_worker_item = |core: &mut Core, key: &str, title: &str, ts: i64| {
            core.create_backlog_item(
                &binding.binding_id,
                key,
                threadlane_core::NewBacklogItem {
                    title: title.to_string(),
                    acceptance_condition: "Verified badge scope".to_string(),
                    delivery_description: "Deliver decision badge projection".to_string(),
                    kind: threadlane_core::BacklogItemKind::Worker,
                },
                ts,
            )
            .expect("create worker item")
        };

        let item_jev = make_worker_item(&mut core, "cmd-jev", "Refactor auth guard", 1_000);
        let item_openai = make_worker_item(&mut core, "cmd-openai", "Refactor auth guard", 1_100);
        let item_refused = make_worker_item(&mut core, "cmd-refused", "Audit schema split", 1_200);
        let item_timeout = make_worker_item(&mut core, "cmd-timeout", "Audit cache key", 1_300);
        let item_skipped = make_worker_item(&mut core, "cmd-skipped", "Rename helper", 1_400);
        let item_missing = make_worker_item(&mut core, "cmd-missing", "Missing forecast", 1_500);
        let item_unavail = make_worker_item(&mut core, "cmd-unavail", "Disabled advisor", 1_600);
        let item_reserved =
            make_worker_item(&mut core, "cmd-reserved", "Reserved before dispatch", 1_700);

        let build_fixture = |plan_id: &str, task_id: &str| {
            write_backlog_terminal_host_fixture(TerminalHostFixtureRequest {
                stores: &stores,
                binding_id: &binding.binding_id,
                thread_uuid,
                project: &project,
                plan_id,
                task_id,
                outcome: LegacyWorkerOutcome::ReadyForReview,
                observed_telemetry: true,
            })
        };
        let fx_jev = build_fixture("plan_badge_jev", "task-badge-jev");
        let fx_openai = build_fixture("plan_badge_openai", "task-badge-openai");
        let fx_refused = build_fixture("plan_badge_refused", "task-badge-refused");
        let fx_timeout = build_fixture("plan_badge_timeout", "task-badge-timeout");
        let fx_skipped = build_fixture("plan_badge_skipped", "task-badge-skipped");
        let fx_missing = build_fixture("plan_badge_missing", "task-badge-missing");
        let fx_unavail = build_fixture("plan_badge_unavail", "task-badge-unavail");
        let fx_reserved = build_fixture("plan_badge_reserved", "task-badge-reserved");
        write_legacy_approvals_ledger(
            &stores,
            &[
                fx_jev.approval.clone(),
                fx_openai.approval.clone(),
                fx_refused.approval.clone(),
                fx_timeout.approval.clone(),
                fx_skipped.approval.clone(),
                fx_missing.approval.clone(),
                fx_unavail.approval.clone(),
                fx_reserved.approval.clone(),
            ],
        );

        let seed_exec = |core: &mut Core,
                         item_id: &str,
                         fx: &BacklogTerminalHostFixture,
                         prefix: &str,
                         ts: i64| {
            seed_backlog_worker_execution(
                core,
                BacklogWorkerExecutionSeed {
                    binding_id: &binding.binding_id,
                    item_id,
                    fixture: fx,
                    command_prefix: prefix,
                    outcome: threadlane_core::WorkerBacklogOutcome::Success,
                    result_digest: Some("a".repeat(64)),
                    now_ms: ts,
                },
            )
        };
        let exec_jev = seed_exec(&mut core, &item_jev.item_id, &fx_jev, "exec-jev", 2_000);
        let exec_openai = seed_exec(
            &mut core,
            &item_openai.item_id,
            &fx_openai,
            "exec-openai",
            2_100,
        );
        let exec_refused = seed_exec(
            &mut core,
            &item_refused.item_id,
            &fx_refused,
            "exec-refused",
            2_200,
        );
        let exec_timeout = seed_exec(
            &mut core,
            &item_timeout.item_id,
            &fx_timeout,
            "exec-timeout",
            2_300,
        );
        let _exec_skipped = seed_exec(
            &mut core,
            &item_skipped.item_id,
            &fx_skipped,
            "exec-skipped",
            2_400,
        );
        let _exec_missing = seed_exec(
            &mut core,
            &item_missing.item_id,
            &fx_missing,
            "exec-missing",
            2_500,
        );
        let _exec_unavail = seed_exec(
            &mut core,
            &item_unavail.item_id,
            &fx_unavail,
            "exec-unavail",
            2_600,
        );

        // Reserve-only item (no dispatch receipt yet) should still display confirmed launched badge.
        let exec_reserved = core
            .reserve_worker_backlog_execution_operator_attested(
                &binding.binding_id,
                "exec-reserved-only",
                &item_reserved.item_id,
                item_reserved.revision,
                threadlane_core::WorkerBacklogAuthority {
                    approval_id: fx_reserved.approval.approval_id.clone(),
                    subject_digest: fx_reserved.approval.subject_digest.clone(),
                    task_id: fx_reserved.task.task_id.clone(),
                    task_digest: fx_reserved.task.task_digest.clone(),
                },
                2_700,
            )
            .expect("reserve un-dispatched item");
        drop(core);

        let req_sha_jev = "4".repeat(64);
        let req_sha_openai = "5".repeat(64);
        let req_sha_refused = "6".repeat(64);
        let req_sha_timeout = "7".repeat(64);
        let req_sha_reserved = "8".repeat(64);

        let dir_jev = write_forecast_record_fixture(
            &stores.plans,
            &fx_jev.approval,
            "launched",
            "shadow_classify_launched",
            true,
            Some(("jev_api", "tool-jev", "model-jev", "jev-2.5")),
            Some(&req_sha_jev),
        );
        fs::write(dir_jev.join(FORECAST_ADVICE_FILENAME), b"").expect("empty jev advice");
        set_mode(&dir_jev.join(FORECAST_ADVICE_FILENAME), 0o600);

        let dir_openai = write_forecast_record_fixture(
            &stores.plans,
            &fx_openai.approval,
            "launched",
            "shadow_classify_launched",
            true,
            Some((
                "openai_decisions_api",
                "tool-openai",
                "model-openai",
                "gpt-6-luna",
            )),
            Some(&req_sha_openai),
        );
        fs::write(dir_openai.join(FORECAST_ADVICE_FILENAME), b"").expect("empty openai advice");
        set_mode(&dir_openai.join(FORECAST_ADVICE_FILENAME), 0o600);

        let dir_refused = write_forecast_record_fixture(
            &stores.plans,
            &fx_refused.approval,
            "launched",
            "shadow_classify_launched",
            true,
            Some((
                "openai_decisions_api",
                "tool-openai",
                "model-openai",
                "gpt-6-luna",
            )),
            Some(&req_sha_refused),
        );
        write_advice_json_fixture(
            &dir_refused,
            &fx_refused.approval,
            "openai",
            "tool-openai",
            "model-openai",
            "gpt-6-luna",
            "gpt-6-luna",
            &req_sha_refused,
            "provider",
            None,
            None,
            "refusal",
        );

        let dir_timeout = write_forecast_record_fixture(
            &stores.plans,
            &fx_timeout.approval,
            "launched",
            "shadow_classify_launched",
            true,
            Some(("jev_api", "tool-jev", "model-jev", "jev-2.5")),
            Some(&req_sha_timeout),
        );
        fs::write(dir_timeout.join(FORECAST_ADVICE_FILENAME), b"").expect("empty timeout advice");
        set_mode(&dir_timeout.join(FORECAST_ADVICE_FILENAME), 0o600);
        let cache_dir = stores.plans.join(ADVICE_CACHE_SUBDIR);
        make_private_dir(&cache_dir);
        let project_str = path_text(&project);
        let timeout_prompt_digest =
            compute_shadow_advice_prompt_digest(WorkspaceDecisionAdvisorProvider::Jev);
        let timeout_cache_key = compute_shadow_advice_cache_key(
            &project_str,
            thread_uuid,
            &fx_timeout.task.task_id,
            fx_timeout.approval.plan_revision,
            &req_sha_timeout,
            fx_timeout.approval.registry_revision,
            WorkspaceDecisionAdvisorProvider::Jev,
            "tool-jev",
            "model-jev",
            "jev-2.5",
            Some(fx_timeout.approval.profile_id.as_str()),
        );
        write_private_json(
            &cache_dir.join(format!("{timeout_cache_key}.json")),
            &serde_json::json!({
                "schema_version": 1,
                "prompt_digest": timeout_prompt_digest,
                "cache_key": timeout_cache_key,
                "project_root_sha256": sha256_hex(project_str.as_bytes()),
                "context_id": thread_uuid,
                "task_id": fx_timeout.task.task_id,
                "task_revision": fx_timeout.approval.plan_revision,
                "summary_sha256": req_sha_timeout,
                "registry_revision": fx_timeout.approval.registry_revision,
                "profile_id": fx_timeout.approval.profile_id,
                "tool_id": "tool-jev",
                "model_id": "model-jev",
                "requested_model": "jev-2.5",
                "state": {
                    "status": "uncertain",
                    "attempt_id": "att-1-1-1",
                    "failed_at_ms": 1_700_000_321_900u64,
                    "error_code": "timeout"
                }
            }),
        );

        let _dir_skipped = write_forecast_record_fixture(
            &stores.plans,
            &fx_skipped.approval,
            "skipped",
            "simple_task",
            false,
            None,
            None,
        );
        let _dir_unavail = write_forecast_record_fixture(
            &stores.plans,
            &fx_unavail.approval,
            "unavailable",
            "advisor_not_configured",
            true,
            None,
            None,
        );
        let dir_reserved = write_forecast_record_fixture(
            &stores.plans,
            &fx_reserved.approval,
            "launched",
            "shadow_classify_launched",
            true,
            Some(("jev_api", "tool-jev", "model-jev", "jev-2.5")),
            Some(&req_sha_reserved),
        );
        fs::write(dir_reserved.join(FORECAST_ADVICE_FILENAME), b"").expect("empty reserved advice");
        set_mode(&dir_reserved.join(FORECAST_ADVICE_FILENAME), 0o600);

        let identity = write_verified_chat_sample(
            &stores,
            &source_id,
            &binding.binding_id,
            thread_uuid,
            &project,
            "epoch_decision_badges",
        );

        // Phase 1: Jev + OpenAI both Pending (plus refused, cache-timeout failed, reserved pending; skipped/missing/unavailable absent).
        let before_read = snapshot_tree_fingerprints(tree.path());
        let service = ObservationService::new(stores.config(&app_data));
        let snap1 = service.workspace_snapshot(None).expect("snap1");
        let snap1_repeat = service.workspace_snapshot(None).expect("snap1 repeat");
        assert_eq!(
            snapshot_tree_fingerprints(tree.path()),
            before_read,
            "decision badge reads must stay strictly read-only"
        );

        let work1 = snap1
            .chat_work
            .iter()
            .find(|work| work.identity == identity)
            .expect("chat work 1");
        let work1_repeat = snap1_repeat
            .chat_work
            .iter()
            .find(|work| work.identity == identity)
            .expect("chat work 1 repeat");
        assert_eq!(
            work1.decision_badges, work1_repeat.decision_badges,
            "repeated refresh must not duplicate or drift badges"
        );
        assert_eq!(work1.decision_badges.len(), 5);

        fn badge_for<'a>(
            work: &'a WorkspaceChatWork,
            item_id: &str,
        ) -> Option<&'a threadlane_core::observation::WorkspaceDecisionBadge> {
            work.decision_badges
                .iter()
                .find(|badge| badge.item_id == item_id)
        }
        let b_jev = badge_for(work1, &item_jev.item_id).expect("jev pending badge");
        assert_eq!(b_jev.execution_ref, exec_jev.execution_ref);
        assert_eq!(b_jev.provider, WorkspaceDecisionAdvisorProvider::Jev);
        assert_eq!(b_jev.status, WorkspaceDecisionBadgeStatus::Pending);
        assert_eq!(
            b_jev.coworker_difficulty,
            Some(WorkspaceDecisionDifficulty::Medium)
        );

        let b_openai = badge_for(work1, &item_openai.item_id).expect("openai pending badge");
        assert_eq!(b_openai.execution_ref, exec_openai.execution_ref);
        assert_eq!(b_openai.provider, WorkspaceDecisionAdvisorProvider::Openai);
        assert_eq!(b_openai.status, WorkspaceDecisionBadgeStatus::Pending);

        let b_refused = badge_for(work1, &item_refused.item_id).expect("refused badge");
        assert_eq!(b_refused.execution_ref, exec_refused.execution_ref);
        assert_eq!(b_refused.status, WorkspaceDecisionBadgeStatus::Failed);
        assert_eq!(
            b_refused.advice_source,
            Some(WorkspaceDecisionAdviceSource::Fresh)
        );
        assert_eq!(b_refused.failure_reason_code.as_deref(), Some("refusal"));

        let b_timeout = badge_for(work1, &item_timeout.item_id).expect("timeout failed badge");
        assert_eq!(b_timeout.execution_ref, exec_timeout.execution_ref);
        assert_eq!(b_timeout.status, WorkspaceDecisionBadgeStatus::Failed);
        assert_eq!(b_timeout.advice_source, None);
        assert_eq!(b_timeout.failure_reason_code.as_deref(), Some("timeout"));

        let b_reserved = badge_for(work1, &item_reserved.item_id).expect("reserved pending badge");
        assert_eq!(b_reserved.execution_ref, exec_reserved.execution_ref);
        assert_eq!(b_reserved.status, WorkspaceDecisionBadgeStatus::Pending);

        assert!(badge_for(work1, &item_skipped.item_id).is_none());
        assert!(badge_for(work1, &item_missing.item_id).is_none());
        assert!(badge_for(work1, &item_unavail.item_id).is_none());

        // Phase 2: Jev resolves to Fresh Hard while OpenAI with identical title stays Pending.
        write_advice_json_fixture(
            &dir_jev,
            &fx_jev.approval,
            "jev",
            "tool-jev",
            "model-jev",
            "jev-2.5",
            "jev-2.5-pro",
            &req_sha_jev,
            "provider",
            None,
            Some("hard"),
            "classified",
        );
        let snap2 = service.workspace_snapshot(None).expect("snap2");
        let work2 = snap2
            .chat_work
            .iter()
            .find(|work| work.identity == identity)
            .expect("chat work 2");
        let b_jev2 = badge_for(work2, &item_jev.item_id).expect("jev result badge");
        assert_eq!(b_jev2.status, WorkspaceDecisionBadgeStatus::Result);
        assert_eq!(
            b_jev2.recommended_difficulty,
            Some(WorkspaceDecisionDifficulty::Hard)
        );
        assert_eq!(
            b_jev2.advice_source,
            Some(WorkspaceDecisionAdviceSource::Fresh)
        );
        assert_eq!(b_jev2.agrees_with_coworker, Some(false));
        let b_openai2 = badge_for(work2, &item_openai.item_id).expect("openai still pending");
        assert_eq!(b_openai2.status, WorkspaceDecisionBadgeStatus::Pending);

        // Phase 3: OpenAI resolves to Cached Easy.
        write_advice_json_fixture(
            &dir_openai,
            &fx_openai.approval,
            "openai",
            "tool-openai",
            "model-openai",
            "gpt-6-luna",
            "gpt-6-luna-2026-08-01",
            &req_sha_openai,
            "cache",
            Some(15_000),
            Some("easy"),
            "classified",
        );
        let snap3 = service.workspace_snapshot(None).expect("snap3");
        let work3 = snap3
            .chat_work
            .iter()
            .find(|work| work.identity == identity)
            .expect("chat work 3");
        let b_openai3 = badge_for(work3, &item_openai.item_id).expect("openai cached result");
        assert_eq!(b_openai3.status, WorkspaceDecisionBadgeStatus::Result);
        assert_eq!(
            b_openai3.recommended_difficulty,
            Some(WorkspaceDecisionDifficulty::Easy)
        );
        assert_eq!(
            b_openai3.advice_source,
            Some(WorkspaceDecisionAdviceSource::Cached)
        );
        assert_eq!(b_openai3.cache_age_ms, Some(15_000));

        // Compact safe payload: never leaks raw task instructions or filesystem paths.
        let serialized = serde_json::to_string(&work3.decision_badges).expect("serialize badges");
        assert!(!serialized.contains(&project_str));
        assert!(!serialized.contains("Do not leak"));
    }

    #[test]
    fn workspace_snapshot_decision_badges_reject_stale_superseded_and_cross_scope_artifacts() {
        let tree = TestTree::new("decision-badges-isolation");
        let stores = TestStores::new(&tree, "stores");
        let app_data = tree.dir("app-data");
        let project_a = tree.dir("repo-iso-a");
        let project_b = tree.dir("repo-iso-b");
        let thread_a = "0196ed00-0000-7000-8000-000000000d11";
        let thread_b = "0196ed00-0000-7000-8000-000000000d12";
        let source_id = stores.canonical_source_id();

        let mut core = Core::open(stores.state.join("state.db")).expect("open state db");
        let binding_a = core
            .create_binding(thread_a, "Chat A")
            .expect("create binding A");
        let binding_b = core
            .create_binding(thread_b, "Chat B")
            .expect("create binding B");

        let superseded_item = core
            .create_backlog_item(
                &binding_a.binding_id,
                "cmd-superseded",
                threadlane_core::NewBacklogItem {
                    title: "Superseded execution item".to_string(),
                    acceptance_condition: "Current execution only".to_string(),
                    delivery_description: "Never leak prior execution badge".to_string(),
                    kind: threadlane_core::BacklogItemKind::Worker,
                },
                1_000,
            )
            .expect("create superseded item");
        let cross_item = core
            .create_backlog_item(
                &binding_b.binding_id,
                "cmd-cross-chat",
                threadlane_core::NewBacklogItem {
                    title: "Superseded execution item".to_string(),
                    acceptance_condition: "Isolated chat scope".to_string(),
                    delivery_description: "Never leak cross-chat badge".to_string(),
                    kind: threadlane_core::BacklogItemKind::Worker,
                },
                1_100,
            )
            .expect("create cross-chat item");

        let fx_old = write_backlog_terminal_host_fixture(TerminalHostFixtureRequest {
            stores: &stores,
            binding_id: &binding_a.binding_id,
            thread_uuid: thread_a,
            project: &project_a,
            plan_id: "plan_old_exec",
            task_id: "task-old-exec",
            outcome: LegacyWorkerOutcome::Failed,
            observed_telemetry: true,
        });
        let fx_new = write_backlog_terminal_host_fixture(TerminalHostFixtureRequest {
            stores: &stores,
            binding_id: &binding_a.binding_id,
            thread_uuid: thread_a,
            project: &project_a,
            plan_id: "plan_new_exec",
            task_id: "task-new-exec",
            outcome: LegacyWorkerOutcome::ReadyForReview,
            observed_telemetry: true,
        });
        let fx_cross = write_backlog_terminal_host_fixture(TerminalHostFixtureRequest {
            stores: &stores,
            binding_id: &binding_b.binding_id,
            thread_uuid: thread_b,
            project: &project_b,
            plan_id: "plan_cross_chat",
            task_id: "task-cross-chat",
            outcome: LegacyWorkerOutcome::ReadyForReview,
            observed_telemetry: true,
        });
        write_legacy_approvals_ledger(
            &stores,
            &[
                fx_old.approval.clone(),
                fx_new.approval.clone(),
                fx_cross.approval.clone(),
            ],
        );

        // Attempt 1 failed (had launched Jev result), Attempt 2 is current and skipped.
        let _old_exec = seed_backlog_worker_execution(
            &mut core,
            BacklogWorkerExecutionSeed {
                binding_id: &binding_a.binding_id,
                item_id: &superseded_item.item_id,
                fixture: &fx_old,
                command_prefix: "old-exec",
                outcome: threadlane_core::WorkerBacklogOutcome::Failure,
                result_digest: Some("1".repeat(64)),
                now_ms: 2_000,
            },
        );
        let _new_exec = seed_backlog_worker_execution(
            &mut core,
            BacklogWorkerExecutionSeed {
                binding_id: &binding_a.binding_id,
                item_id: &superseded_item.item_id,
                fixture: &fx_new,
                command_prefix: "new-exec",
                outcome: threadlane_core::WorkerBacklogOutcome::Success,
                result_digest: Some("2".repeat(64)),
                now_ms: 2_100,
            },
        );
        let _cross_exec = seed_backlog_worker_execution(
            &mut core,
            BacklogWorkerExecutionSeed {
                binding_id: &binding_b.binding_id,
                item_id: &cross_item.item_id,
                fixture: &fx_cross,
                command_prefix: "cross-exec",
                outcome: threadlane_core::WorkerBacklogOutcome::Success,
                result_digest: Some("3".repeat(64)),
                now_ms: 2_200,
            },
        );
        drop(core);

        let req_sha = "9".repeat(64);
        let dir_old = write_forecast_record_fixture(
            &stores.plans,
            &fx_old.approval,
            "launched",
            "shadow_classify_launched",
            true,
            Some(("jev_api", "tool-jev", "model-jev", "jev-2.5")),
            Some(&req_sha),
        );
        write_advice_json_fixture(
            &dir_old,
            &fx_old.approval,
            "jev",
            "tool-jev",
            "model-jev",
            "jev-2.5",
            "jev-2.5",
            &req_sha,
            "provider",
            None,
            Some("hard"),
            "classified",
        );
        let _dir_new = write_forecast_record_fixture(
            &stores.plans,
            &fx_new.approval,
            "skipped",
            "simple_task",
            false,
            None,
            None,
        );
        // Tamper cross-chat forecast with world-readable mode -> must fail closed.
        let dir_cross = write_forecast_record_fixture(
            &stores.plans,
            &fx_cross.approval,
            "launched",
            "shadow_classify_launched",
            true,
            Some((
                "openai_decisions_api",
                "tool-openai",
                "model-openai",
                "gpt-6-luna",
            )),
            Some(&req_sha),
        );
        set_mode(&dir_cross.join(FORECAST_RECORD_FILENAME), 0o644);

        let id_a = write_verified_chat_sample(
            &stores,
            &source_id,
            &binding_a.binding_id,
            thread_a,
            &project_a,
            "epoch_iso_a",
        );
        let id_b = write_verified_chat_sample(
            &stores,
            &source_id,
            &binding_b.binding_id,
            thread_b,
            &project_b,
            "epoch_iso_b",
        );

        let service = ObservationService::new(stores.config(&app_data));
        let snap = service.workspace_snapshot(None).expect("isolation snap");
        let work_a = snap
            .chat_work
            .iter()
            .find(|work| work.identity == id_a)
            .expect("work A");
        let work_b = snap
            .chat_work
            .iter()
            .find(|work| work.identity == id_b)
            .expect("work B");
        assert!(
            work_a.decision_badges.is_empty(),
            "superseded attempt 1 forecast must not leak onto skipped attempt 2"
        );
        assert!(
            work_b.decision_badges.is_empty(),
            "world-readable forecast artifact must fail closed with no badge"
        );
    }
}
