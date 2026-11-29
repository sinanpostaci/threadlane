#![forbid(unsafe_code)]
#![deny(missing_docs)]

//! `threadlane-workflow`: synchronous, binding-scoped workflow profile catalog and versioned
//! plan service for Threadlane Milestone 4.
//!
//! ## Core Invariants
//!
//! - **Trusted binding scope**: [`ScopedWorkflow::new`] binds a shared global [`RegistryStore`],
//!   a [`PlanStore`], and a single validated `binding_id`. Callers never supply filesystem paths
//!   or binding identifiers in requests.
//! - **Cross-binding isolation**: `list_plans` and `get_plan` only expose plans owned by the
//!   configured `binding_id`. Any attempt to read, create, update, or publish a plan owned by
//!   another binding (or an unknown plan with `expected_revision > 0`) fails with the identical
//!   static [`WorkflowError::plan_not_found`] (`not_found`), never leaking other bindings' IDs
//!   or revision counters.
//! - **Public view redaction**: [`CatalogPage`], [`PlanSummaryPage`], [`PlanPage`], [`PlanSummary`],
//!   and [`PublishedPlanView`] serialize in `snake_case` and never expose CLI `executable_path`
//!   values or credentials.
//! - **Read-only advisor metadata**: [`CatalogProfile::decision_advisor`] exposes only the
//!   configured advisor mode, model/tool identifiers and labels, model argument, and adapter.
//!   Catalog reads never probe credentials or provider status, never change assignment counts or
//!   [`CatalogProfile::available`], and never grant execution authority or dispatch advice work.
//! - **Validated compilation & explicit publish boundary**: `save_draft` validates task DAGs,
//!   write scopes, and role/difficulty resolution against the pinned `profile_revision` via
//!   [`preview_draft_compilation`] before mutating [`PlanStore`]. `publish` transitions a draft
//!   exclusively via [`PlanChange::Publish`] after verifying both frozen registry compilation and
//!   the 256 KiB MCP wire budget. Neither `list_plans`, `get_plan`, nor `publish` ever advances
//!   delivery receipts to `received`/`applied` or spawns workers/models.
//! - **Exact 256 KiB MCP envelope budget**: Every public response is verified against
//!   [`ThreadlaneMcpServer::build_structured_tool_result`] (`<= 256 KiB`). `get_plan` paginates
//!   full, untruncated [`PlanTask`] instructions across pages and fails with `response_too_large`
//!   if a single item exceeds the 256 KiB envelope.

mod cursor;
/// Redacted workflow error codes and static user-safe error types.
pub mod error;
mod journal;
/// Synchronous binding-scoped workflow catalog and plan service (`ScopedWorkflow`).
pub mod service;
/// Public `snake_case` DTOs for catalog pages, plan summaries, task pages, draft requests, and published routes.
pub mod types;

pub use error::WorkflowError;
pub use service::{
    deterministic_plan_id, ensure_mcp_response_budget, measure_mcp_response_bytes, ScopedWorkflow,
};
#[doc(hidden)]
pub use threadlane_plans::store::{ObservedPlanRevision, PlanObservation};
pub use threadlane_plans::{
    compile_plan_revision, preview_draft_compilation, CompiledPlan, DeliveryReceipt, PlanChange,
    PlanError, PlanRevision, PlanStatus, PlanStore, PlanTask,
};
pub use threadlane_registry::{resolve_choice, validate_registry_identifier};
pub use threadlane_registry::{
    DecisionAdvisor, DecisionAdvisorMode, Difficulty, ModelChoice, ModelDefinition, RegistryChange,
    RegistryError, RegistrySnapshot, RegistryStore, RoleAssignment, ScopedModelDependency,
    ScopedProfileDependencySpec, ScopedToolDependency, ToolAdapter, ToolDefinition,
    WorkflowProfile, WorkflowRole,
};
pub use types::{
    CatalogAssignment, CatalogDecisionAdvisor, CatalogPage, CatalogProfile, CatalogRoleAssignment,
    PlanHeader, PlanPage, PlanSummary, PlanSummaryPage, PublicTaskRoute, PublishedPlanView,
    SavePlanDraft, ScopedProfileDependencyProof, TaskExecutionRoute, TaskRoute,
    DEFAULT_CATALOG_LIMIT, DEFAULT_PLAN_LIST_LIMIT, DEFAULT_PLAN_TASK_LIMIT, MAX_CATALOG_LIMIT,
    MAX_CURSOR_LEN, MAX_MCP_RESPONSE_BYTES, MAX_PLAN_LIST_LIMIT, MAX_PLAN_TASK_LIMIT,
    SCOPED_PROFILE_DEPENDENCY_PROOF_SCHEMA_VERSION,
};

#[cfg(test)]
mod tests {
    use std::fs;
    use std::path::PathBuf;
    use std::sync::{Arc, Barrier};
    use std::thread;

    use tempfile::TempDir;
    use threadlane::ThreadlaneMcpServer;

    use crate::journal::{
        compute_payload_digest, compute_tasks_digest, read_journal_locked, with_journal_lock,
        write_journal_locked, CommandJournalEntry, CommandJournalState, PersistedCommandJournal,
        MAX_COMMAND_JOURNAL_ENTRIES,
    };

    use super::*;

    fn sample_tool(id: &str, adapter: ToolAdapter, enabled: bool) -> ToolDefinition {
        ToolDefinition {
            id: id.to_string(),
            label: format!("Tool {id}"),
            adapter,
            executable_path: if adapter.is_cli_adapter() {
                Some(PathBuf::from(format!("/opt/secret-cli-paths/{id}-bin")))
            } else {
                None
            },
            enabled,
        }
    }

    fn sample_model(
        id: &str,
        tool_id: &str,
        model_arg: &str,
        efforts: &[&str],
        allow_no_effort: bool,
    ) -> ModelDefinition {
        ModelDefinition {
            id: id.to_string(),
            tool_id: tool_id.to_string(),
            label: format!("Model {id}"),
            model_arg: model_arg.to_string(),
            efforts: efforts.iter().map(|s| (*s).to_string()).collect(),
            allow_no_effort,
        }
    }

    fn seed_decision_advisor_tools_and_models(
        registry: &RegistryStore,
        mut current_rev: u64,
    ) -> u64 {
        for tool in [
            sample_tool("jev", ToolAdapter::JevApi, true),
            sample_tool("openai-decisions", ToolAdapter::OpenaiDecisionsApi, true),
        ] {
            current_rev = registry
                .apply(current_rev, RegistryChange::UpsertTool { tool })
                .expect("upsert decision advisor tool")
                .revision;
        }

        registry
            .apply(
                current_rev,
                RegistryChange::UpsertModels {
                    models: vec![
                        sample_model("jev-advisor", "jev", "jev-latest", &[], true),
                        sample_model(
                            "openai-advisor",
                            "openai-decisions",
                            "openai-decisions-v1",
                            &[],
                            true,
                        ),
                    ],
                },
            )
            .expect("upsert decision advisor models")
            .revision
    }

    fn advisor_profile(
        base: &WorkflowProfile,
        id: &str,
        name: &str,
        model_id: &str,
    ) -> WorkflowProfile {
        WorkflowProfile {
            id: id.to_string(),
            name: name.to_string(),
            assignments: base.assignments.clone(),
            decision_advisor: Some(DecisionAdvisor {
                model_id: model_id.to_string(),
                mode: DecisionAdvisorMode::Shadow,
            }),
        }
    }

    fn sample_task(
        id: &str,
        role: WorkflowRole,
        difficulty: Difficulty,
        depends_on: &[&str],
        write_paths: &[&str],
        instruction: &str,
    ) -> PlanTask {
        PlanTask {
            id: id.to_string(),
            title: format!("Title for {id}"),
            instruction: instruction.to_string(),
            role,
            difficulty,
            depends_on: depends_on.iter().map(|s| (*s).to_string()).collect(),
            allowed_write_paths: write_paths.iter().map(|s| (*s).to_string()).collect(),
        }
    }

    fn setup_stores() -> (TempDir, Arc<RegistryStore>, Arc<PlanStore>, u64) {
        let tmp = TempDir::new().expect("tempdir");
        let reg_dir = tmp.path().join("global-registry");
        let plans_dir = tmp.path().join("plans-store");

        let registry = Arc::new(RegistryStore::open(&reg_dir).expect("open registry"));
        let plans = Arc::new(PlanStore::open(&plans_dir).expect("open plans"));

        let s1 = registry
            .apply(
                0,
                RegistryChange::UpsertTool {
                    tool: sample_tool("agy", ToolAdapter::Antigravity, true),
                },
            )
            .expect("upsert agy");
        let s2 = registry
            .apply(
                s1.revision,
                RegistryChange::UpsertTool {
                    tool: sample_tool("opencode", ToolAdapter::OpencodeV2, true),
                },
            )
            .expect("upsert opencode");
        let s3 = registry
            .apply(
                s2.revision,
                RegistryChange::UpsertTool {
                    tool: sample_tool("codex", ToolAdapter::CodexCli, true),
                },
            )
            .expect("upsert codex");
        let s4 = registry
            .apply(
                s3.revision,
                RegistryChange::UpsertTool {
                    tool: sample_tool("git", ToolAdapter::Git, true),
                },
            )
            .expect("upsert git");
        let s5 = registry
            .apply(
                s4.revision,
                RegistryChange::UpsertModels {
                    models: vec![
                        sample_model(
                            "argon-high",
                            "agy",
                            "gemini-4-argon-high",
                            &["medium", "high"],
                            false,
                        ),
                        sample_model(
                            "deepseek-flash",
                            "opencode",
                            "opencode-go/deepseek-v4.1-flash",
                            &["max"],
                            false,
                        ),
                        sample_model("luna-max", "codex", "gpt-6-luna", &["high", "max"], false),
                        sample_model("git-helper", "git", "git-cli", &[], true),
                    ],
                },
            )
            .expect("upsert models");

        let profile = WorkflowProfile {
            id: "default-profile".to_string(),
            name: "Default Workflow Profile".to_string(),
            assignments: vec![
                RoleAssignment {
                    role: WorkflowRole::Follower,
                    difficulty: None,
                    choice: ModelChoice {
                        model_id: "luna-max".to_string(),
                        effort: Some("max".to_string()),
                    },
                },
                RoleAssignment {
                    role: WorkflowRole::Coder,
                    difficulty: Some(Difficulty::Easy),
                    choice: ModelChoice {
                        model_id: "deepseek-flash".to_string(),
                        effort: Some("max".to_string()),
                    },
                },
                RoleAssignment {
                    role: WorkflowRole::Coder,
                    difficulty: Some(Difficulty::Hard),
                    choice: ModelChoice {
                        model_id: "argon-high".to_string(),
                        effort: Some("high".to_string()),
                    },
                },
                RoleAssignment {
                    role: WorkflowRole::Reviewer,
                    difficulty: None,
                    choice: ModelChoice {
                        model_id: "argon-high".to_string(),
                        effort: Some("high".to_string()),
                    },
                },
                RoleAssignment {
                    role: WorkflowRole::Closure,
                    difficulty: Some(Difficulty::Extreme),
                    choice: ModelChoice {
                        model_id: "git-helper".to_string(),
                        effort: None,
                    },
                },
            ],
            decision_advisor: None,
        };

        let s6 = registry
            .apply(s5.revision, RegistryChange::UpsertProfile { profile })
            .expect("upsert profile");
        let s7 = registry
            .apply(
                s6.revision,
                RegistryChange::SetDefaultProfile {
                    profile_id: Some("default-profile".to_string()),
                },
            )
            .expect("set default profile");

        (tmp, registry, plans, s7.revision)
    }

    #[test]
    fn catalog_pagination_disabled_tools_and_no_executable_or_secret_exposure() {
        let (_tmp, registry, plans, rev) = setup_stores();
        let wf = ScopedWorkflow::new(
            Arc::clone(&registry),
            Arc::clone(&plans),
            "binding-1".into(),
        )
        .expect("create workflow");

        // Add 22 additional profiles (total 23) to verify default 20 and max 20 pagination.
        let mut current_rev = rev;
        for idx in 1..=22 {
            let p = WorkflowProfile {
                id: format!("extra-profile-{idx:02}"),
                name: format!("Extra Profile {idx}"),
                assignments: vec![RoleAssignment {
                    role: WorkflowRole::Coder,
                    difficulty: Some(Difficulty::Hard),
                    choice: ModelChoice {
                        model_id: "argon-high".to_string(),
                        effort: Some("high".to_string()),
                    },
                }],
                decision_advisor: None,
            };
            current_rev = registry
                .apply(current_rev, RegistryChange::UpsertProfile { profile: p })
                .expect("upsert extra profile")
                .revision;
        }

        // Limit > 20 and limit == 0 must be rejected.
        assert_eq!(
            wf.catalog(None, Some(0)).expect_err("limit 0").code(),
            "invalid_input"
        );
        assert_eq!(
            wf.catalog(None, Some(21)).expect_err("limit 21").code(),
            "invalid_input"
        );

        // Default limit is 20.
        let page1 = wf.catalog(None, None).expect("catalog page 1");
        assert_eq!(page1.registry_revision, current_rev);
        assert_eq!(page1.default_profile_id.as_deref(), Some("default-profile"));
        assert_eq!(page1.profiles.len(), 20);
        assert!(page1.has_more);
        assert!(page1.next_cursor.is_some());
        assert!(page1.profiles[0].is_default);
        assert_eq!(page1.profiles[0].profile_revision, current_rev);

        let page2 = wf
            .catalog(page1.next_cursor.clone(), None)
            .expect("catalog page 2");
        assert_eq!(page2.profiles.len(), 3);
        assert!(!page2.has_more);
        assert!(page2.next_cursor.is_none());

        // Verify no CLI executable paths or secret tokens appear in serialized catalog output.
        let envelope =
            ThreadlaneMcpServer::build_structured_tool_result("binding-1", "catalog", &page1);
        let serialized = serde_json::to_string(&envelope).expect("serialize catalog envelope");
        assert!(serialized.len() <= MAX_MCP_RESPONSE_BYTES);
        assert!(!serialized.contains("/opt/secret-cli-paths"));
        assert!(!serialized.contains("executable_path"));

        // Disable `opencode` tool and verify `deepseek-flash` assignment is clearly marked
        // unavailable without substituting `argon-high` or another tool.
        let disabled_snap = registry
            .apply(
                current_rev,
                RegistryChange::UpsertTool {
                    tool: sample_tool("opencode", ToolAdapter::OpencodeV2, false),
                },
            )
            .expect("disable opencode");

        // Old cursor from `current_rev` must now be rejected as stale!
        let stale_cursor_err = wf
            .catalog(page1.next_cursor, None)
            .expect_err("cursor after registry mutation must fail");
        assert_eq!(stale_cursor_err.code(), "stale_revision");

        let refreshed = wf.catalog(None, Some(5)).expect("refreshed catalog");
        assert_eq!(refreshed.registry_revision, disabled_snap.revision);
        let def_prof = &refreshed.profiles[0];
        assert_eq!(def_prof.profile_id, "default-profile");
        assert!(!def_prof.available);

        let easy_coder = def_prof
            .assignments
            .iter()
            .find(|a| a.role == WorkflowRole::Coder && a.difficulty == Some(Difficulty::Easy))
            .expect("easy coder assignment present");
        assert_eq!(easy_coder.model_id, "deepseek-flash");
        assert_eq!(easy_coder.model_arg, "opencode-go/deepseek-v4.1-flash");
        assert_eq!(easy_coder.tool_id, "opencode");
        assert!(!easy_coder.tool_enabled);
        assert!(!easy_coder.available);
    }

    #[test]
    fn catalog_decision_advisor_is_exact_read_only_metadata_and_legacy_wire_safe() {
        let (_tmp, registry, plans, rev) = setup_stores();
        let rev = seed_decision_advisor_tools_and_models(&registry, rev);

        let base_profile = registry
            .snapshot()
            .expect("registry snapshot")
            .profiles
            .into_iter()
            .find(|profile| profile.id == "default-profile")
            .expect("default profile");
        assert!(base_profile.decision_advisor.is_none());

        let jev_profile = advisor_profile(
            &base_profile,
            "advisor-jev",
            "Jev Advisor Profile",
            "jev-advisor",
        );
        let openai_profile = advisor_profile(
            &base_profile,
            "advisor-openai",
            "OpenAI Advisor Profile",
            "openai-advisor",
        );

        let rev = registry
            .apply(
                rev,
                RegistryChange::UpsertProfile {
                    profile: jev_profile,
                },
            )
            .expect("upsert Jev advisor profile")
            .revision;
        let rev = registry
            .apply(
                rev,
                RegistryChange::UpsertProfile {
                    profile: openai_profile,
                },
            )
            .expect("upsert OpenAI advisor profile")
            .revision;

        let wf = ScopedWorkflow::new(
            Arc::clone(&registry),
            Arc::clone(&plans),
            "binding-1".into(),
        )
        .expect("create workflow");

        let page = wf
            .catalog(None, None)
            .expect("catalog with decision advisors");
        assert_eq!(page.registry_revision, rev);
        assert_eq!(page.profiles.len(), 3);
        assert!(!page.has_more);
        assert!(page.next_cursor.is_none());
        assert_eq!(page.profiles[0].profile_id, "default-profile");

        let legacy_profile = &page.profiles[0];
        assert!(legacy_profile.decision_advisor.is_none());
        let legacy_value = serde_json::to_value(legacy_profile).expect("serialize legacy profile");
        assert!(
            legacy_value.get("decision_advisor").is_none(),
            "legacy absent advisor must stay omitted from the wire"
        );
        let decoded_legacy: CatalogProfile =
            serde_json::from_value(legacy_value).expect("decode legacy profile");
        assert_eq!(&decoded_legacy, legacy_profile);

        let jev_catalog = page
            .profiles
            .iter()
            .find(|profile| profile.profile_id == "advisor-jev")
            .expect("Jev advisor profile");
        let jev_advisor = jev_catalog
            .decision_advisor
            .as_ref()
            .expect("Jev advisor metadata");
        assert_eq!(jev_advisor.mode, DecisionAdvisorMode::Shadow);
        assert_eq!(jev_advisor.model_id, "jev-advisor");
        assert_eq!(jev_advisor.model_label, "Model jev-advisor");
        assert_eq!(jev_advisor.model_arg, "jev-latest");
        assert_eq!(jev_advisor.tool_id, "jev");
        assert_eq!(jev_advisor.tool_label, "Tool jev");
        assert_eq!(jev_advisor.adapter, ToolAdapter::JevApi);

        let openai_catalog = page
            .profiles
            .iter()
            .find(|profile| profile.profile_id == "advisor-openai")
            .expect("OpenAI advisor profile");
        let openai_advisor = openai_catalog
            .decision_advisor
            .as_ref()
            .expect("OpenAI advisor metadata");
        assert_eq!(openai_advisor.mode, DecisionAdvisorMode::Shadow);
        assert_eq!(openai_advisor.model_id, "openai-advisor");
        assert_eq!(openai_advisor.model_label, "Model openai-advisor");
        assert_eq!(openai_advisor.model_arg, "openai-decisions-v1");
        assert_eq!(openai_advisor.tool_id, "openai-decisions");
        assert_eq!(openai_advisor.tool_label, "Tool openai-decisions");
        assert_eq!(openai_advisor.adapter, ToolAdapter::OpenaiDecisionsApi);

        for advised_profile in [jev_catalog, openai_catalog] {
            assert_eq!(advised_profile.assignments, legacy_profile.assignments);
            assert_eq!(
                advised_profile.assignments.len(),
                legacy_profile.assignments.len()
            );
            assert!(
                !advised_profile
                    .assignments
                    .iter()
                    .any(|assignment| assignment.model_id.ends_with("-advisor")),
                "the advisor must not become a seventh role assignment"
            );
            assert_eq!(advised_profile.available, legacy_profile.available);
        }

        let advisor_value = serde_json::to_value(jev_advisor).expect("serialize advisor");
        let advisor_object = advisor_value.as_object().expect("advisor object");
        let expected_keys = [
            "mode",
            "model_id",
            "model_label",
            "model_arg",
            "tool_id",
            "tool_label",
            "adapter",
        ];
        assert_eq!(advisor_object.len(), expected_keys.len());
        for key in expected_keys {
            assert!(
                advisor_object.contains_key(key),
                "advisor metadata must include {key}"
            );
        }
        for absent_key in [
            "effort",
            "executable_path",
            "route",
            "available",
            "status",
            "credential",
            "secret",
        ] {
            assert!(
                !advisor_object.contains_key(absent_key),
                "advisor metadata must not include {absent_key}"
            );
        }

        let envelope =
            ThreadlaneMcpServer::build_structured_tool_result("binding-1", "catalog", &page);
        let serialized = serde_json::to_vec(&envelope).expect("serialize catalog envelope");
        assert!(serialized.len() <= MAX_MCP_RESPONSE_BYTES);
        let serialized_text = String::from_utf8(serialized).expect("catalog envelope UTF-8");
        assert!(!serialized_text.contains("/opt/secret-cli-paths"));
        assert!(!serialized_text.contains("executable_path"));
        assert!(!serialized_text.contains("\"secret\""));
        assert!(!serialized_text.contains("\"credential\""));
    }

    #[test]
    fn catalog_decision_advisor_preserves_pagination_cas_and_wire_budget() {
        let (_tmp, registry, plans, rev) = setup_stores();
        let mut rev = seed_decision_advisor_tools_and_models(&registry, rev);

        let base_profile = registry
            .snapshot()
            .expect("registry snapshot")
            .profiles
            .into_iter()
            .find(|profile| profile.id == "default-profile")
            .expect("default profile");

        for (id, name, model_id) in [
            ("advisor-jev-01", "Jev Advisor 01", "jev-advisor"),
            ("advisor-openai-02", "OpenAI Advisor 02", "openai-advisor"),
        ] {
            let profile = advisor_profile(&base_profile, id, name, model_id);
            rev = registry
                .apply(rev, RegistryChange::UpsertProfile { profile })
                .expect("upsert advisor profile")
                .revision;
        }

        let wf = ScopedWorkflow::new(
            Arc::clone(&registry),
            Arc::clone(&plans),
            "binding-1".into(),
        )
        .expect("create workflow");

        let page1 = wf
            .catalog(None, Some(1))
            .expect("catalog page 1 with limit 1");
        assert_eq!(page1.registry_revision, rev);
        assert_eq!(page1.profiles.len(), 1);
        assert!(page1.has_more);
        assert!(page1.next_cursor.is_some());
        assert!(page1.profiles[0].decision_advisor.is_none());
        assert!(
            measure_mcp_response_bytes("binding-1", "catalog", &page1)
                .expect("measure page 1 envelope")
                <= MAX_MCP_RESPONSE_BYTES
        );

        let mut cursor = page1.next_cursor.clone();
        let mut visited = vec![page1.profiles[0].profile_id.clone()];
        loop {
            let page = wf
                .catalog(cursor.clone(), Some(1))
                .expect("catalog page within budget");
            assert!(
                measure_mcp_response_bytes("binding-1", "catalog", &page)
                    .expect("measure catalog envelope")
                    <= MAX_MCP_RESPONSE_BYTES
            );
            visited.extend(
                page.profiles
                    .iter()
                    .map(|profile| profile.profile_id.clone()),
            );
            match page.next_cursor {
                Some(next) => cursor = Some(next),
                None => {
                    assert!(!page.has_more);
                    break;
                }
            }
        }
        assert_eq!(
            visited,
            vec![
                "default-profile".to_string(),
                "advisor-jev-01".to_string(),
                "advisor-openai-02".to_string(),
            ]
        );

        let stale_cursor = cursor.expect("cursor for the last served page");
        let updated = registry
            .apply(
                rev,
                RegistryChange::UpsertProfile {
                    profile: advisor_profile(
                        &base_profile,
                        "advisor-jev-01",
                        "Jev Advisor 01 Updated",
                        "openai-advisor",
                    ),
                },
            )
            .expect("update advisor configuration");
        assert_eq!(updated.revision, rev + 1);

        let stale_err = wf
            .catalog(Some(stale_cursor), Some(1))
            .expect_err("cursor from a previous registry revision must be stale");
        assert_eq!(stale_err.code(), "stale_revision");

        let refreshed = wf.catalog(None, None).expect("refreshed catalog");
        assert_eq!(refreshed.registry_revision, updated.revision);
        let refreshed_jev = refreshed
            .profiles
            .iter()
            .find(|profile| profile.profile_id == "advisor-jev-01")
            .expect("refreshed Jev advisor profile");
        assert_eq!(
            refreshed_jev
                .decision_advisor
                .as_ref()
                .expect("refreshed advisor metadata")
                .model_id,
            "openai-advisor"
        );
    }

    #[test]
    fn two_bindings_collision_isolation_and_identical_not_found() {
        let (_tmp, registry, plans, reg_rev) = setup_stores();
        let wf_a = ScopedWorkflow::new(
            Arc::clone(&registry),
            Arc::clone(&plans),
            "binding-alpha".into(),
        )
        .expect("wf_a");
        let wf_b = ScopedWorkflow::new(
            Arc::clone(&registry),
            Arc::clone(&plans),
            "binding-beta".into(),
        )
        .expect("wf_b");

        let task = sample_task(
            "t1",
            WorkflowRole::Coder,
            Difficulty::Hard,
            &[],
            &["crates/threadlane-workflow/src/lib.rs"],
            "Implement isolated workflow logic",
        );

        // Invalid binding_id in constructor must be rejected.
        for bad_binding in ["", " bad ", "../traversal", "-leading-dash"] {
            let bad_err = ScopedWorkflow::new(
                Arc::clone(&registry),
                Arc::clone(&plans),
                bad_binding.to_string(),
            )
            .expect_err("invalid binding_id must fail");
            assert_eq!(bad_err.code(), "invalid_input");
        }

        // 1. Both bindings pass `plan_id: None` with the exact same `command_key`.
        // Deterministic IDs must not collide across bindings.
        let sum_a = wf_a
            .save_draft(SavePlanDraft {
                command_key: "same-key".to_string(),
                plan_id: None,
                expected_revision: 0,
                profile_id: "default-profile".to_string(),
                profile_revision: reg_rev,
                summary: "Alpha plan".to_string(),
                tasks: vec![task.clone()],
            })
            .expect("wf_a save_draft");
        let sum_b = wf_b
            .save_draft(SavePlanDraft {
                command_key: "same-key".to_string(),
                plan_id: None,
                expected_revision: 0,
                profile_id: "default-profile".to_string(),
                profile_revision: reg_rev,
                summary: "Beta plan".to_string(),
                tasks: vec![task.clone()],
            })
            .expect("wf_b save_draft");
        assert_ne!(sum_a.plan_id, sum_b.plan_id);
        assert_eq!(sum_a.binding_id, "binding-alpha");
        assert_eq!(sum_b.binding_id, "binding-beta");

        // 2. Explicit `plan_id` created by `binding-alpha`.
        let explicit_a = wf_a
            .save_draft(SavePlanDraft {
                command_key: "create-shared-id".to_string(),
                plan_id: Some("plan-owned-by-alpha".to_string()),
                expected_revision: 0,
                profile_id: "default-profile".to_string(),
                profile_revision: reg_rev,
                summary: "Alpha owned plan".to_string(),
                tasks: vec![task.clone()],
            })
            .expect("wf_a create explicit plan");
        assert_eq!(explicit_a.revision, 1);

        // Baseline `not_found` error when `binding-beta` accesses a completely nonexistent plan.
        let missing_get_err = wf_b
            .get_plan("plan-does-not-exist", None, None, None)
            .expect_err("missing get_plan");
        assert_eq!(missing_get_err.code(), "not_found");

        let missing_save_nonzero_err = wf_b
            .save_draft(SavePlanDraft {
                command_key: "probe-missing".to_string(),
                plan_id: Some("plan-does-not-exist".to_string()),
                expected_revision: 1,
                profile_id: "default-profile".to_string(),
                profile_revision: reg_rev,
                summary: "Probe".to_string(),
                tasks: vec![task.clone()],
            })
            .expect_err("missing save_draft with expected_revision 1");
        assert_eq!(missing_save_nonzero_err, missing_get_err);

        // 3. `binding-beta` attempts `get_plan`, `save_draft` (expected 0 and expected 1), and `publish`
        // on `plan-owned-by-alpha`. All must return the exact same `missing_get_err` (`not_found`)
        // without leaking `"binding-alpha"` or revision counters.
        let cross_get_latest = wf_b
            .get_plan("plan-owned-by-alpha", None, None, None)
            .expect_err("cross-binding get_plan latest");
        let cross_get_rev1 = wf_b
            .get_plan("plan-owned-by-alpha", Some(1), None, None)
            .expect_err("cross-binding get_plan rev 1");
        let cross_save_rev0 = wf_b
            .save_draft(SavePlanDraft {
                command_key: "collide-0".to_string(),
                plan_id: Some("plan-owned-by-alpha".to_string()),
                expected_revision: 0,
                profile_id: "default-profile".to_string(),
                profile_revision: reg_rev,
                summary: "Attempt hijack at rev 0".to_string(),
                tasks: vec![task.clone()],
            })
            .expect_err("cross-binding save_draft expected 0");
        let cross_save_rev1 = wf_b
            .save_draft(SavePlanDraft {
                command_key: "collide-1".to_string(),
                plan_id: Some("plan-owned-by-alpha".to_string()),
                expected_revision: 1,
                profile_id: "default-profile".to_string(),
                profile_revision: reg_rev,
                summary: "Attempt hijack at rev 1".to_string(),
                tasks: vec![task],
            })
            .expect_err("cross-binding save_draft expected 1");
        let cross_publish = wf_b
            .publish("plan-owned-by-alpha", 1)
            .expect_err("cross-binding publish");

        for err in [
            &cross_get_latest,
            &cross_get_rev1,
            &cross_save_rev0,
            &cross_save_rev1,
            &cross_publish,
        ] {
            assert_eq!(*err, missing_get_err);
            assert_eq!(err.code(), "not_found");
            assert!(!err.to_string().contains("binding-alpha"));
            assert!(!err.to_string().contains("plan-owned-by-alpha"));
        }

        // 4. `list_plans` on each binding only lists that binding's own plans.
        let list_a = wf_a.list_plans(None, None).expect("list_a");
        assert_eq!(list_a.plans.len(), 2);
        assert!(list_a.plans.iter().all(|p| p.binding_id == "binding-alpha"));

        let list_b = wf_b.list_plans(None, None).expect("list_b");
        assert_eq!(list_b.plans.len(), 1);
        assert_eq!(list_b.plans[0].plan_id, sum_b.plan_id);
        assert_eq!(list_b.plans[0].binding_id, "binding-beta");
    }

    #[test]
    fn stale_cas_idempotent_retry_and_reopen_persistence() {
        let (tmp, registry, plans, reg_rev) = setup_stores();
        let reg_dir = registry.config_dir().to_path_buf();
        let plans_dir = plans.dir().to_path_buf();

        let wf = ScopedWorkflow::new(
            Arc::clone(&registry),
            Arc::clone(&plans),
            "binding-1".into(),
        )
        .expect("wf");

        let t1 = sample_task(
            "t1",
            WorkflowRole::Coder,
            Difficulty::Easy,
            &[],
            &["crates/threadlane-workflow/src/service.rs"],
            "Initial easy coding slice",
        );

        let draft_req = SavePlanDraft {
            command_key: "cmd-draft-v1".to_string(),
            plan_id: None,
            expected_revision: 0,
            profile_id: "default-profile".to_string(),
            profile_revision: reg_rev,
            summary: "Draft v1 summary".to_string(),
            tasks: vec![t1.clone()],
        };

        let created = wf.save_draft(draft_req.clone()).expect("create draft v1");
        assert_eq!(created.revision, 1);
        assert_eq!(created.status, PlanStatus::Draft);
        assert!(created.plan_digest.is_some());

        // Exact retry with `expected_revision: 0` returns existing rev 1 without creating rev 2.
        let retry_same_expected = wf
            .save_draft(draft_req.clone())
            .expect("idempotent retry expected 0");
        assert_eq!(retry_same_expected, created);
        assert_eq!(
            plans.plan_revisions(&created.plan_id).expect("revs").len(),
            1
        );

        // Retry with `expected_revision: 1` (the created revision) and exact same payload also returns rev 1.
        let mut retry_new_rev_req = draft_req.clone();
        retry_new_rev_req.expected_revision = 1;
        let retry_new_expected = wf
            .save_draft(retry_new_rev_req)
            .expect("idempotent retry expected 1");
        assert_eq!(retry_new_expected, created);
        assert_eq!(
            plans.plan_revisions(&created.plan_id).expect("revs").len(),
            1
        );

        // Reusing the same `command_key` with a different summary must fail with `idempotency_conflict`.
        let mut conflicting_key_req = draft_req.clone();
        conflicting_key_req.summary = "Mutated summary with same command_key".to_string();
        let conflict_err = wf
            .save_draft(conflicting_key_req)
            .expect_err("same command_key with different payload must fail");
        assert_eq!(conflict_err.code(), "idempotency_conflict");

        // Using a different `command_key` at stale `expected_revision: 0` on the same plan_id fails with `stale_revision`.
        let stale_err = wf
            .save_draft(SavePlanDraft {
                command_key: "cmd-different-key".to_string(),
                plan_id: Some(created.plan_id.clone()),
                expected_revision: 0,
                profile_id: "default-profile".to_string(),
                profile_revision: reg_rev,
                summary: "Different summary at stale rev 0".to_string(),
                tasks: vec![t1.clone()],
            })
            .expect_err("stale CAS expected 0");
        assert_eq!(stale_err.code(), "stale_revision");

        // Reopen stores and workflow from disk; verify idempotent retry still works without creating rev 2.
        drop(wf);
        drop(plans);
        drop(registry);

        let reopened_reg = Arc::new(RegistryStore::open(&reg_dir).expect("reopen reg"));
        let reopened_plans = Arc::new(PlanStore::open(&plans_dir).expect("reopen plans"));
        let reopened_wf = ScopedWorkflow::new(
            Arc::clone(&reopened_reg),
            Arc::clone(&reopened_plans),
            "binding-1".into(),
        )
        .expect("reopened wf");

        let retry_after_reopen = reopened_wf
            .save_draft(draft_req.clone())
            .expect("idempotent retry after reopen");
        assert_eq!(retry_after_reopen, created);
        assert_eq!(
            reopened_plans
                .plan_revisions(&created.plan_id)
                .expect("revs")
                .len(),
            1
        );

        // Reusing the deterministic `command_key` with `plan_id: None` and a different payload after reopen
        // must also fail with `idempotency_conflict`.
        let mut post_reopen_conflict = draft_req;
        post_reopen_conflict.summary = "Different summary after reopen".to_string();
        let post_reopen_err = reopened_wf
            .save_draft(post_reopen_conflict)
            .expect_err("conflict after reopen");
        assert_eq!(post_reopen_err.code(), "idempotency_conflict");

        drop(tmp);
    }

    #[test]
    fn reopen_changed_payload_target_revision_reuse_and_intervening_edit_retry() {
        let (_tmp, registry, plans, reg_rev) = setup_stores();
        let reg_dir = registry.config_dir().to_path_buf();
        let plans_dir = plans.dir().to_path_buf();

        let t1 = sample_task(
            "t1",
            WorkflowRole::Coder,
            Difficulty::Easy,
            &[],
            &["crates/threadlane-workflow/src/service.rs"],
            "Original v1 instruction",
        );
        let t2 = sample_task(
            "t1",
            WorkflowRole::Coder,
            Difficulty::Hard,
            &[],
            &["crates/threadlane-workflow/src/service.rs"],
            "Modified task instruction",
        );

        let initial_req = SavePlanDraft {
            command_key: "cmd-durable-v1".to_string(),
            plan_id: Some("plan-durable".to_string()),
            expected_revision: 0,
            profile_id: "default-profile".to_string(),
            profile_revision: reg_rev,
            summary: "Original v1 summary".to_string(),
            tasks: vec![t1.clone()],
        };

        let wf1 = ScopedWorkflow::new(
            Arc::clone(&registry),
            Arc::clone(&plans),
            "binding-1".into(),
        )
        .expect("wf1");
        let rev1_summary = wf1.save_draft(initial_req.clone()).expect("save v1");
        assert_eq!(rev1_summary.revision, 1);
        assert_eq!(rev1_summary.summary, "Original v1 summary");
        drop(wf1);

        // Reopen a brand-new `ScopedWorkflow` instance (simulating per-call native MCP instantiation).
        // Reusing `cmd-durable-v1` with `expected_revision = 1` (the current revision!) and a CHANGED
        // summary, changed tasks, changed profile, or changed target `plan_id` MUST fail with
        // `idempotency_conflict` rather than being accepted as revision 2!
        let wf2 = ScopedWorkflow::new(
            Arc::clone(&registry),
            Arc::clone(&plans),
            "binding-1".into(),
        )
        .expect("wf2");

        let changed_summary_at_current_rev = SavePlanDraft {
            expected_revision: 1,
            summary: "Sneaky v2 summary reusing cmd-durable-v1".to_string(),
            ..initial_req.clone()
        };
        assert_eq!(
            wf2.save_draft(changed_summary_at_current_rev)
                .expect_err("changed summary at current expected_revision must conflict")
                .code(),
            "idempotency_conflict"
        );

        let changed_tasks_at_current_rev = SavePlanDraft {
            expected_revision: 1,
            tasks: vec![t2.clone()],
            ..initial_req.clone()
        };
        assert_eq!(
            wf2.save_draft(changed_tasks_at_current_rev)
                .expect_err("changed tasks at current expected_revision must conflict")
                .code(),
            "idempotency_conflict"
        );

        let changed_profile_rev_at_current_rev = SavePlanDraft {
            expected_revision: 1,
            profile_revision: reg_rev + 1,
            ..initial_req.clone()
        };
        assert_eq!(
            wf2.save_draft(changed_profile_rev_at_current_rev)
                .expect_err("changed profile_revision at current expected_revision must conflict")
                .code(),
            "idempotency_conflict"
        );

        let changed_target_plan = SavePlanDraft {
            plan_id: Some("plan-other-target".to_string()),
            expected_revision: 0,
            ..initial_req.clone()
        };
        assert_eq!(
            wf2.save_draft(changed_target_plan)
                .expect_err("changed target plan_id with same command_key must conflict")
                .code(),
            "idempotency_conflict"
        );

        // Verify `PlanStore` still only has revision 1.
        assert_eq!(
            plans
                .plan_revisions("plan-durable")
                .expect("revisions")
                .len(),
            1
        );

        // Now save a legitimate intervening revision 2 using a new command key `cmd-durable-v2`.
        let rev2_summary = wf2
            .save_draft(SavePlanDraft {
                command_key: "cmd-durable-v2".to_string(),
                plan_id: Some("plan-durable".to_string()),
                expected_revision: 1,
                profile_id: "default-profile".to_string(),
                profile_revision: reg_rev,
                summary: "Intervening v2 summary".to_string(),
                tasks: vec![t2],
            })
            .expect("save legitimate v2");
        assert_eq!(rev2_summary.revision, 2);
        assert_eq!(rev2_summary.summary, "Intervening v2 summary");
        drop(wf2);

        // Reopen stores and create `wf3` from disk after intervening revision 2.
        let reopened_reg = Arc::new(RegistryStore::open(&reg_dir).expect("reopen reg"));
        let reopened_plans = Arc::new(PlanStore::open(&plans_dir).expect("reopen plans"));
        let wf3 = ScopedWorkflow::new(
            Arc::clone(&reopened_reg),
            Arc::clone(&reopened_plans),
            "binding-1".into(),
        )
        .expect("wf3");

        // Reusing `cmd-durable-v1` at `expected_revision = 2` (even with `cmd-durable-v1`'s original payload
        // or with a changed payload) after intervening revision 2 MUST fail with `idempotency_conflict`.
        let reuse_at_rev2 = SavePlanDraft {
            expected_revision: 2,
            ..initial_req.clone()
        };
        assert_eq!(
            wf3.save_draft(reuse_at_rev2)
                .expect_err("reusing cmd-durable-v1 at expected_revision 2 must conflict")
                .code(),
            "idempotency_conflict"
        );

        let changed_after_intervening = SavePlanDraft {
            expected_revision: 0,
            summary: "Changed summary after intervening v2".to_string(),
            ..initial_req.clone()
        };
        assert_eq!(
            wf3.save_draft(changed_after_intervening)
                .expect_err("changed payload reuse after intervening v2 must conflict")
                .code(),
            "idempotency_conflict"
        );

        // Exact retry of `cmd-durable-v1` (with `expected_revision = 0` or `expected_revision = 1`)
        // across reopen after intervening revision 2 MUST return the ORIGINAL saved revision 1
        // `PlanSummary` (`revision == 1`, `summary == "Original v1 summary"`), NOT revision 2,
        // and must NOT create revision 3!
        let exact_retry_exp0 = wf3
            .save_draft(initial_req.clone())
            .expect("exact retry of cmd-durable-v1 (expected 0) after intervening v2");
        assert_eq!(exact_retry_exp0, rev1_summary);
        assert_eq!(exact_retry_exp0.revision, 1);
        assert_eq!(exact_retry_exp0.summary, "Original v1 summary");

        let exact_retry_exp1 = wf3
            .save_draft(SavePlanDraft {
                expected_revision: 1,
                ..initial_req
            })
            .expect("exact retry of cmd-durable-v1 (expected 1) after intervening v2");
        assert_eq!(exact_retry_exp1, rev1_summary);

        assert_eq!(
            reopened_plans
                .plan_revisions("plan-durable")
                .expect("revisions")
                .len(),
            2
        );
    }

    #[test]
    fn independent_instances_concurrent_duplicate_and_conflict() {
        let (_tmp, registry, plans, reg_rev) = setup_stores();

        let task = sample_task(
            "t1",
            WorkflowRole::Coder,
            Difficulty::Easy,
            &[],
            &["crates/threadlane-workflow/src/lib.rs"],
            "Concurrent task instruction",
        );

        // 1. Two independent `ScopedWorkflow` instances concurrently submit the exact same `SavePlanDraft`.
        let wf_same_1 = ScopedWorkflow::new(
            Arc::clone(&registry),
            Arc::clone(&plans),
            "binding-1".into(),
        )
        .expect("wf_same_1");
        let wf_same_2 = ScopedWorkflow::new(
            Arc::clone(&registry),
            Arc::clone(&plans),
            "binding-1".into(),
        )
        .expect("wf_same_2");

        let same_req = SavePlanDraft {
            command_key: "cmd-concurrent-same".to_string(),
            plan_id: None,
            expected_revision: 0,
            profile_id: "default-profile".to_string(),
            profile_revision: reg_rev,
            summary: "Identical concurrent draft".to_string(),
            tasks: vec![task.clone()],
        };

        let barrier_same = Arc::new(Barrier::new(2));
        let b1 = Arc::clone(&barrier_same);
        let req1 = same_req.clone();
        let h1 = thread::spawn(move || {
            b1.wait();
            wf_same_1.save_draft(req1)
        });

        let b2 = Arc::clone(&barrier_same);
        let req2 = same_req;
        let h2 = thread::spawn(move || {
            b2.wait();
            wf_same_2.save_draft(req2)
        });

        let res1 = h1.join().expect("join h1").expect("h1 save_draft");
        let res2 = h2.join().expect("join h2").expect("h2 save_draft");
        assert_eq!(res1, res2);
        assert_eq!(res1.revision, 1);
        assert_eq!(
            plans
                .plan_revisions(&res1.plan_id)
                .expect("revisions")
                .len(),
            1
        );

        // 2. Two independent `ScopedWorkflow` instances concurrently submit the same `command_key`
        // with different payloads at `expected_revision = 1`. Exactly one must succeed (creating rev 2)
        // and the other must fail with `idempotency_conflict`.
        let wf_diff_1 = ScopedWorkflow::new(
            Arc::clone(&registry),
            Arc::clone(&plans),
            "binding-1".into(),
        )
        .expect("wf_diff_1");
        let wf_diff_2 = ScopedWorkflow::new(
            Arc::clone(&registry),
            Arc::clone(&plans),
            "binding-1".into(),
        )
        .expect("wf_diff_2");

        let diff_req_a = SavePlanDraft {
            command_key: "cmd-concurrent-conflict".to_string(),
            plan_id: Some(res1.plan_id.clone()),
            expected_revision: 1,
            profile_id: "default-profile".to_string(),
            profile_revision: reg_rev,
            summary: "Concurrent candidate A".to_string(),
            tasks: vec![task.clone()],
        };
        let diff_req_b = SavePlanDraft {
            summary: "Concurrent candidate B".to_string(),
            ..diff_req_a.clone()
        };

        let barrier_diff = Arc::new(Barrier::new(2));
        let bd1 = Arc::clone(&barrier_diff);
        let hd1 = thread::spawn(move || {
            bd1.wait();
            wf_diff_1.save_draft(diff_req_a)
        });
        let bd2 = Arc::clone(&barrier_diff);
        let hd2 = thread::spawn(move || {
            bd2.wait();
            wf_diff_2.save_draft(diff_req_b)
        });

        let out1 = hd1.join().expect("join hd1");
        let out2 = hd2.join().expect("join hd2");

        match (out1, out2) {
            (Ok(ok_sum), Err(err)) | (Err(err), Ok(ok_sum)) => {
                assert_eq!(ok_sum.revision, 2);
                assert_eq!(err.code(), "idempotency_conflict");
            }
            other => panic!("expected one Ok and one idempotency_conflict Err, got: {other:?}"),
        }

        assert_eq!(
            plans
                .plan_revisions(&res1.plan_id)
                .expect("revisions")
                .len(),
            2
        );
    }

    #[test]
    fn crash_pending_journal_recovery_and_competing_revision_protection() {
        let (_tmp, registry, plans, reg_rev) = setup_stores();
        let wf = ScopedWorkflow::new(
            Arc::clone(&registry),
            Arc::clone(&plans),
            "binding-1".into(),
        )
        .expect("wf");

        let task_a = sample_task(
            "t1",
            WorkflowRole::Coder,
            Difficulty::Easy,
            &[],
            &["crates/threadlane-workflow/src/service.rs"],
            "Task A instruction",
        );
        let task_b = sample_task(
            "t1",
            WorkflowRole::Coder,
            Difficulty::Hard,
            &[],
            &["crates/threadlane-workflow/src/service.rs"],
            "Competing Task B instruction",
        );

        // --- Case 1: Crash AFTER persisting `Pending` intent, BEFORE `PlanStore::change` wrote rev 1 ---
        let plan_before = "plan-crash-before-store";
        let summary_before = "Pending before PlanStore mutation";
        let tasks_before = vec![task_a.clone()];
        let tasks_digest_before = compute_tasks_digest(&tasks_before).expect("tasks digest");
        let payload_digest_before = compute_payload_digest(
            plan_before,
            "default-profile",
            reg_rev,
            summary_before,
            &tasks_before,
        )
        .expect("payload digest");

        let mut journal = PersistedCommandJournal::new("binding-1");
        journal.entries.push(CommandJournalEntry {
            command_key: "cmd-crash-before".to_string(),
            explicit_plan_id: Some(plan_before.to_string()),
            resolved_plan_id: plan_before.to_string(),
            expected_revision: 0,
            target_revision: 1,
            profile_id: "default-profile".to_string(),
            profile_revision: reg_rev,
            summary: summary_before.to_string(),
            tasks_digest: tasks_digest_before,
            payload_digest: payload_digest_before,
            plan_digest: None,
            scoped_profile_dependency_proof: None,
            state: CommandJournalState::Pending,
        });
        with_journal_lock(
            plans.dir(),
            &plans.dir().join("test-seed.lock"),
            |clean_dir| write_journal_locked(clean_dir, wf.command_journal_path(), &journal),
        )
        .expect("seed pending journal");
        drop(wf);

        // Reopen workflow and verify changed payload reuse against `Pending` entry conflicts.
        let wf_reopened = ScopedWorkflow::new(
            Arc::clone(&registry),
            Arc::clone(&plans),
            "binding-1".into(),
        )
        .expect("wf_reopened");
        assert_eq!(
            wf_reopened
                .save_draft(SavePlanDraft {
                    command_key: "cmd-crash-before".to_string(),
                    plan_id: Some(plan_before.to_string()),
                    expected_revision: 0,
                    profile_id: "default-profile".to_string(),
                    profile_revision: reg_rev,
                    summary: "Mutated summary".to_string(),
                    tasks: tasks_before.clone(),
                })
                .expect_err("changed payload on Pending entry must conflict")
                .code(),
            "idempotency_conflict"
        );
        assert!(plans.plan_revisions(plan_before).expect("revs").is_empty());

        // Exact retry of `cmd-crash-before` completes the mutation in `PlanStore` and marks `Completed`.
        let recovered_before = wf_reopened
            .save_draft(SavePlanDraft {
                command_key: "cmd-crash-before".to_string(),
                plan_id: Some(plan_before.to_string()),
                expected_revision: 0,
                profile_id: "default-profile".to_string(),
                profile_revision: reg_rev,
                summary: summary_before.to_string(),
                tasks: tasks_before.clone(),
            })
            .expect("recover pending command before store");
        assert_eq!(recovered_before.revision, 1);
        assert_eq!(plans.plan_revisions(plan_before).expect("revs").len(), 1);

        // --- Case 2: Crash AFTER `PlanStore::change` wrote rev 1, BEFORE journal updated to `Completed` ---
        let plan_after = "plan-crash-after-store";
        let summary_after = "Pending after PlanStore mutation";
        plans
            .change(
                0,
                PlanChange::SaveDraft {
                    plan_id: plan_after.to_string(),
                    binding_id: "binding-1".to_string(),
                    profile_id: "default-profile".to_string(),
                    profile_revision: reg_rev,
                    summary: summary_after.to_string(),
                    tasks: tasks_before.clone(),
                },
            )
            .expect("seed PlanStore rev 1");

        let mut journal_after =
            read_journal_locked(wf_reopened.command_journal_path(), "binding-1")
                .expect("read journal");
        journal_after.entries.push(CommandJournalEntry {
            command_key: "cmd-crash-after".to_string(),
            explicit_plan_id: Some(plan_after.to_string()),
            resolved_plan_id: plan_after.to_string(),
            expected_revision: 0,
            target_revision: 1,
            profile_id: "default-profile".to_string(),
            profile_revision: reg_rev,
            summary: summary_after.to_string(),
            tasks_digest: compute_tasks_digest(&tasks_before).expect("tasks digest"),
            payload_digest: compute_payload_digest(
                plan_after,
                "default-profile",
                reg_rev,
                summary_after,
                &tasks_before,
            )
            .expect("payload digest"),
            plan_digest: None,
            scoped_profile_dependency_proof: None,
            state: CommandJournalState::Pending,
        });
        with_journal_lock(
            plans.dir(),
            &plans.dir().join("test-seed.lock"),
            |clean_dir| {
                write_journal_locked(
                    clean_dir,
                    wf_reopened.command_journal_path(),
                    &journal_after,
                )
            },
        )
        .expect("write pending-after journal");

        let wf_reopened_2 = ScopedWorkflow::new(
            Arc::clone(&registry),
            Arc::clone(&plans),
            "binding-1".into(),
        )
        .expect("wf_reopened_2");
        let reconciled_after = wf_reopened_2
            .save_draft(SavePlanDraft {
                command_key: "cmd-crash-after".to_string(),
                plan_id: Some(plan_after.to_string()),
                expected_revision: 0,
                profile_id: "default-profile".to_string(),
                profile_revision: reg_rev,
                summary: summary_after.to_string(),
                tasks: tasks_before.clone(),
            })
            .expect("reconcile pending command after store");
        assert_eq!(reconciled_after.revision, 1);
        assert_eq!(reconciled_after.summary, summary_after);
        assert_eq!(plans.plan_revisions(plan_after).expect("revs").len(), 1);

        // --- Case 3: Crash after `Pending` persisted, and a competing revision won at `target_revision` ---
        let plan_competing = "plan-crash-competing";
        let loser_summary = "Loser pending summary";
        let winner_summary = "Winner competing summary";

        // Winner saves rev 1 in `PlanStore`.
        wf_reopened_2
            .save_draft(SavePlanDraft {
                command_key: "cmd-competing-winner".to_string(),
                plan_id: Some(plan_competing.to_string()),
                expected_revision: 0,
                profile_id: "default-profile".to_string(),
                profile_revision: reg_rev,
                summary: winner_summary.to_string(),
                tasks: vec![task_b],
            })
            .expect("winner saves rev 1");

        // Seed a `Pending` entry for `cmd-competing-loser` that also targeted rev 1 on `plan-crash-competing`.
        let mut journal_comp =
            read_journal_locked(wf_reopened_2.command_journal_path(), "binding-1")
                .expect("read journal");
        journal_comp.entries.push(CommandJournalEntry {
            command_key: "cmd-competing-loser".to_string(),
            explicit_plan_id: Some(plan_competing.to_string()),
            resolved_plan_id: plan_competing.to_string(),
            expected_revision: 0,
            target_revision: 1,
            profile_id: "default-profile".to_string(),
            profile_revision: reg_rev,
            summary: loser_summary.to_string(),
            tasks_digest: compute_tasks_digest(&tasks_before).expect("tasks digest"),
            payload_digest: compute_payload_digest(
                plan_competing,
                "default-profile",
                reg_rev,
                loser_summary,
                &tasks_before,
            )
            .expect("payload digest"),
            plan_digest: None,
            scoped_profile_dependency_proof: None,
            state: CommandJournalState::Pending,
        });
        with_journal_lock(
            plans.dir(),
            &plans.dir().join("test-seed.lock"),
            |clean_dir| {
                write_journal_locked(
                    clean_dir,
                    wf_reopened_2.command_journal_path(),
                    &journal_comp,
                )
            },
        )
        .expect("write competing pending journal");

        let wf_reopened_3 = ScopedWorkflow::new(
            Arc::clone(&registry),
            Arc::clone(&plans),
            "binding-1".into(),
        )
        .expect("wf_reopened_3");

        // Retrying `cmd-competing-loser` must NOT overwrite rev 1 or fabricate success; it fails with `stale_revision`.
        let loser_err = wf_reopened_3
            .save_draft(SavePlanDraft {
                command_key: "cmd-competing-loser".to_string(),
                plan_id: Some(plan_competing.to_string()),
                expected_revision: 0,
                profile_id: "default-profile".to_string(),
                profile_revision: reg_rev,
                summary: loser_summary.to_string(),
                tasks: tasks_before.clone(),
            })
            .expect_err("loser pending retry must fail against competing revision");
        assert_eq!(loser_err.code(), "stale_revision");

        // Verify winner's rev 1 in `PlanStore` was NOT overwritten and no rev 2 was created.
        let comp_revs = plans.plan_revisions(plan_competing).expect("comp_revs");
        assert_eq!(comp_revs.len(), 1);
        assert_eq!(comp_revs[0].summary, winner_summary);

        // And `cmd-competing-loser` remains reserved in the journal, so reusing it with a changed payload
        // or at `expected_revision = 1` with a new summary fails with `idempotency_conflict`.
        let reuse_loser_err = wf_reopened_3
            .save_draft(SavePlanDraft {
                command_key: "cmd-competing-loser".to_string(),
                plan_id: Some(plan_competing.to_string()),
                expected_revision: 1,
                profile_id: "default-profile".to_string(),
                profile_revision: reg_rev,
                summary: "Reuse failed loser key for rev 2".to_string(),
                tasks: tasks_before,
            })
            .expect_err("reusing reserved failed key with changed payload must conflict");
        assert_eq!(reuse_loser_err.code(), "idempotency_conflict");
    }

    #[test]
    fn dag_write_scope_and_registry_version_validated_before_mutation() {
        let (_tmp, registry, plans, reg_rev) = setup_stores();
        let wf = ScopedWorkflow::new(
            Arc::clone(&registry),
            Arc::clone(&plans),
            "binding-1".into(),
        )
        .expect("wf");

        // 1. Duplicate task IDs.
        let dup_err = wf
            .save_draft(SavePlanDraft {
                command_key: "k-dup".to_string(),
                plan_id: None,
                expected_revision: 0,
                profile_id: "default-profile".to_string(),
                profile_revision: reg_rev,
                summary: "Dup tasks".to_string(),
                tasks: vec![
                    sample_task(
                        "dup",
                        WorkflowRole::Coder,
                        Difficulty::Easy,
                        &[],
                        &["src/a.rs"],
                        "A",
                    ),
                    sample_task(
                        "dup",
                        WorkflowRole::Coder,
                        Difficulty::Hard,
                        &[],
                        &["src/b.rs"],
                        "B",
                    ),
                ],
            })
            .expect_err("duplicate task id");
        assert_eq!(dup_err.code(), "duplicate_task_id");

        // 2. Dependency cycle.
        let cycle_err = wf
            .save_draft(SavePlanDraft {
                command_key: "k-cycle".to_string(),
                plan_id: None,
                expected_revision: 0,
                profile_id: "default-profile".to_string(),
                profile_revision: reg_rev,
                summary: "Cycle tasks".to_string(),
                tasks: vec![
                    sample_task(
                        "a",
                        WorkflowRole::Coder,
                        Difficulty::Easy,
                        &["b"],
                        &["src/a.rs"],
                        "A",
                    ),
                    sample_task(
                        "b",
                        WorkflowRole::Coder,
                        Difficulty::Hard,
                        &["a"],
                        &["src/b.rs"],
                        "B",
                    ),
                ],
            })
            .expect_err("cycle");
        assert_eq!(cycle_err.code(), "dependency_cycle");

        // 3. Protected write scope (`AGENTS.md`).
        let scope_err = wf
            .save_draft(SavePlanDraft {
                command_key: "k-scope".to_string(),
                plan_id: None,
                expected_revision: 0,
                profile_id: "default-profile".to_string(),
                profile_revision: reg_rev,
                summary: "Bad write scope".to_string(),
                tasks: vec![sample_task(
                    "t1",
                    WorkflowRole::Coder,
                    Difficulty::Easy,
                    &[],
                    &["AGENTS.md"],
                    "Do not touch AGENTS.md",
                )],
            })
            .expect_err("protected write path");
        assert_eq!(scope_err.code(), "invalid_write_scope");

        // 4. Stale / mismatched `profile_revision`.
        let rev_mismatch_err = wf
            .save_draft(SavePlanDraft {
                command_key: "k-rev".to_string(),
                plan_id: None,
                expected_revision: 0,
                profile_id: "default-profile".to_string(),
                profile_revision: reg_rev + 99,
                summary: "Wrong registry revision".to_string(),
                tasks: vec![sample_task(
                    "t1",
                    WorkflowRole::Coder,
                    Difficulty::Easy,
                    &[],
                    &["src/lib.rs"],
                    "Valid task",
                )],
            })
            .expect_err("profile_revision mismatch");
        assert_eq!(rev_mismatch_err.code(), "profile_revision_mismatch");
        assert!(rev_mismatch_err.is_stale());

        // 5. Unassigned role (`Architect` is not assigned in `default-profile`).
        let unassigned_err = wf
            .save_draft(SavePlanDraft {
                command_key: "k-unassigned".to_string(),
                plan_id: None,
                expected_revision: 0,
                profile_id: "default-profile".to_string(),
                profile_revision: reg_rev,
                summary: "Unassigned architect".to_string(),
                tasks: vec![sample_task(
                    "t1",
                    WorkflowRole::Architect,
                    Difficulty::Hard,
                    &[],
                    &["src/lib.rs"],
                    "Design architecture",
                )],
            })
            .expect_err("unassigned role");
        assert_eq!(unassigned_err.code(), "registry_resolution_failed");

        // PlanStore must still be completely empty after all rejected `save_draft` calls.
        assert!(plans.snapshot().expect("snapshot").is_empty());

        // 6. Save a valid draft at `reg_rev`, then advance the registry and verify `publish` rejects
        // the now-stale `profile_revision` without mutating the draft to `Published`.
        let valid_draft = wf
            .save_draft(SavePlanDraft {
                command_key: "k-valid".to_string(),
                plan_id: Some("plan-reg-pin".to_string()),
                expected_revision: 0,
                profile_id: "default-profile".to_string(),
                profile_revision: reg_rev,
                summary: "Pinned to reg_rev".to_string(),
                tasks: vec![sample_task(
                    "t1",
                    WorkflowRole::Coder,
                    Difficulty::Hard,
                    &[],
                    &["src/lib.rs"],
                    "Hard coding task",
                )],
            })
            .expect("save valid draft");
        assert!(valid_draft.plan_digest.is_some());

        // Advance registry by clearing default profile.
        registry
            .apply(
                reg_rev,
                RegistryChange::SetDefaultProfile { profile_id: None },
            )
            .expect("advance registry");

        let pub_err = wf
            .publish("plan-reg-pin", 1)
            .expect_err("publish with stale registry revision must fail");
        assert_eq!(pub_err.code(), "profile_revision_mismatch");
        assert_eq!(
            plans
                .latest_revision("plan-reg-pin")
                .expect("latest")
                .expect("exists")
                .status,
            PlanStatus::Draft
        );

        // `get_plan` and `list_plans` still succeed when registry advances, reporting `plan_digest: None`.
        let page = wf
            .get_plan("plan-reg-pin", None, None, None)
            .expect("get_plan after registry advance");
        assert_eq!(page.header.status, PlanStatus::Draft);
        assert_eq!(page.header.plan_digest, None);
    }

    #[test]
    fn publish_routes_receipts_no_auto_ack_or_approval_and_old_published_new_draft_coexist() {
        let (_tmp, registry, plans, reg_rev) = setup_stores();
        let wf = ScopedWorkflow::new(
            Arc::clone(&registry),
            Arc::clone(&plans),
            "binding-1".into(),
        )
        .expect("wf");

        let tasks_v1 = vec![
            sample_task(
                "task-follower",
                WorkflowRole::Follower,
                Difficulty::Medium,
                &[],
                &["docs/notes.md"],
                "Coordinate with user in native chat",
            ),
            sample_task(
                "task-easy",
                WorkflowRole::Coder,
                Difficulty::Easy,
                &["task-follower"],
                &["crates/threadlane-workflow/src/types.rs"],
                "Implement DTOs",
            ),
            sample_task(
                "task-hard",
                WorkflowRole::Coder,
                Difficulty::Hard,
                &["task-easy"],
                &["crates/threadlane-workflow/src/service.rs"],
                "Implement service",
            ),
            sample_task(
                "task-aux",
                WorkflowRole::Closure,
                Difficulty::Extreme,
                &["task-hard"],
                &["crates/threadlane-workflow/src/lib.rs"],
                "Aux git task",
            ),
        ];

        let draft_v1 = wf
            .save_draft(SavePlanDraft {
                command_key: "cmd-v1".to_string(),
                plan_id: Some("plan-lifecycle".to_string()),
                expected_revision: 0,
                profile_id: "default-profile".to_string(),
                profile_revision: reg_rev,
                summary: "Version 1 summary".to_string(),
                tasks: tasks_v1.clone(),
            })
            .expect("save v1");
        assert_eq!(draft_v1.status, PlanStatus::Draft);

        let published_v1 = wf.publish("plan-lifecycle", 1).expect("publish v1");
        assert_eq!(published_v1.header.status, PlanStatus::Published);
        assert_eq!(published_v1.header.plan_digest, draft_v1.plan_digest);
        assert_eq!(
            published_v1.receipt,
            DeliveryReceipt {
                plan_id: "plan-lifecycle".to_string(),
                revision: 1,
                state: PlanStatus::Published,
            }
        );
        assert_eq!(published_v1.tasks.len(), 4);
        assert_eq!(
            published_v1.tasks[0].route,
            TaskExecutionRoute::NativeFollower
        );
        assert_eq!(published_v1.tasks[0].adapter, ToolAdapter::CodexCli);
        assert_eq!(
            published_v1.tasks[1].route,
            TaskExecutionRoute::HeadlessWorker
        );
        assert_eq!(published_v1.tasks[1].adapter, ToolAdapter::OpencodeV2);
        assert_eq!(
            published_v1.tasks[2].route,
            TaskExecutionRoute::HeadlessWorker
        );
        assert_eq!(published_v1.tasks[2].adapter, ToolAdapter::Antigravity);
        assert_eq!(published_v1.tasks[3].route, TaskExecutionRoute::Unsupported);
        assert_eq!(published_v1.tasks[3].adapter, ToolAdapter::Git);

        // Verify no CLI executable paths or raw task instructions leak in PublishedPlanView JSON.
        let pub_json = serde_json::to_string(&published_v1).expect("serialize published view");
        assert!(!pub_json.contains("/opt/secret-cli-paths"));
        assert!(!pub_json.contains("executable_path"));
        assert!(!pub_json.contains("Coordinate with user in native chat"));

        // `list_plans` and `get_plan` must NOT auto-acknowledge or advance `Published` to `Received`/`Applied`.
        let _ = wf.list_plans(None, None).expect("list_plans");
        let _ = wf
            .get_plan("plan-lifecycle", Some(1), None, None)
            .expect("get_plan");
        assert_eq!(
            plans
                .delivery_receipt("plan-lifecycle", 1)
                .expect("receipt")
                .expect("exists")
                .state,
            PlanStatus::Published
        );

        // Repeated exact publish on Published returns identical view.
        let repeat_pub = wf.publish("plan-lifecycle", 1).expect("repeat publish");
        assert_eq!(repeat_pub, published_v1);

        // Simulate runtime advancing receipt to `Received` and then `Applied`; repeated `publish(1)`
        // must return the current truthful state and never regress back to `Published`.
        plans
            .change(
                1,
                PlanChange::Receive {
                    plan_id: "plan-lifecycle".to_string(),
                    revision: 1,
                },
            )
            .expect("runtime receive");
        let view_when_received = wf
            .publish("plan-lifecycle", 1)
            .expect("publish when received");
        assert_eq!(view_when_received.header.status, PlanStatus::Received);
        assert_eq!(view_when_received.receipt.state, PlanStatus::Received);

        plans
            .change(
                1,
                PlanChange::Apply {
                    plan_id: "plan-lifecycle".to_string(),
                    revision: 1,
                },
            )
            .expect("runtime apply");
        let view_when_applied = wf
            .publish("plan-lifecycle", 1)
            .expect("publish when applied");
        assert_eq!(view_when_applied.header.status, PlanStatus::Applied);
        assert_eq!(view_when_applied.receipt.state, PlanStatus::Applied);

        // Save a new Draft v2 (`expected_revision: 1`). Old published/applied v1 and new Draft v2 must coexist!
        let tasks_v2 = vec![sample_task(
            "task-hard",
            WorkflowRole::Reviewer,
            Difficulty::Hard,
            &[],
            &["crates/threadlane-workflow/src/lib.rs"],
            "Updated review instruction for v2",
        )];
        let draft_v2 = wf
            .save_draft(SavePlanDraft {
                command_key: "cmd-v2".to_string(),
                plan_id: Some("plan-lifecycle".to_string()),
                expected_revision: 1,
                profile_id: "default-profile".to_string(),
                profile_revision: reg_rev,
                summary: "Version 2 draft summary".to_string(),
                tasks: tasks_v2.clone(),
            })
            .expect("save draft v2");
        assert_eq!(draft_v2.revision, 2);
        assert_eq!(draft_v2.status, PlanStatus::Draft);

        // Revision 1 is still `Applied` with its original 4 tasks, while revision 2 is `Draft` with 1 task.
        let rev1_page = wf
            .get_plan("plan-lifecycle", Some(1), None, None)
            .expect("get rev 1 while v2 is draft");
        assert_eq!(rev1_page.header.revision, 1);
        assert_eq!(rev1_page.header.status, PlanStatus::Applied);
        assert_eq!(rev1_page.header.task_count, 4);
        assert_eq!(rev1_page.tasks, tasks_v1);

        let rev2_page = wf
            .get_plan("plan-lifecycle", None, None, None)
            .expect("get latest (rev 2)");
        assert_eq!(rev2_page.header.revision, 2);
        assert_eq!(rev2_page.header.status, PlanStatus::Draft);
        assert_eq!(rev2_page.header.task_count, 1);
        assert_eq!(rev2_page.tasks, tasks_v2);

        // Publishing revision 1 when revision 2 is current must fail with `stale_revision`.
        let stale_pub_err = wf
            .publish("plan-lifecycle", 1)
            .expect_err("publish old rev 1 when rev 2 exists");
        assert_eq!(stale_pub_err.code(), "stale_revision");

        // Publishing revision 2 transitions revision 2 to `Published` and marks revision 1 `Superseded`.
        let pub_v2 = wf.publish("plan-lifecycle", 2).expect("publish rev 2");
        assert_eq!(pub_v2.header.revision, 2);
        assert_eq!(pub_v2.header.status, PlanStatus::Published);
        assert_eq!(pub_v2.receipt.state, PlanStatus::Published);

        let rev1_after_v2_pub = wf
            .get_plan("plan-lifecycle", Some(1), None, None)
            .expect("get superseded rev 1");
        assert_eq!(rev1_after_v2_pub.header.status, PlanStatus::Superseded);
        assert_eq!(
            rev1_after_v2_pub.header.plan_digest,
            published_v1.header.plan_digest
        );
        assert_eq!(rev1_after_v2_pub.tasks, tasks_v1);

        let superseded_pub_err = wf
            .publish("plan-lifecycle", 1)
            .expect_err("publish superseded rev 1");
        assert_eq!(superseded_pub_err.code(), "stale_revision");
    }

    #[test]
    fn opaque_cursors_validate_binding_filter_resource_and_staleness() {
        let (_tmp, registry, plans, reg_rev) = setup_stores();
        let wf_a = ScopedWorkflow::new(
            Arc::clone(&registry),
            Arc::clone(&plans),
            "binding-a".into(),
        )
        .expect("wf_a");
        let wf_b = ScopedWorkflow::new(
            Arc::clone(&registry),
            Arc::clone(&plans),
            "binding-b".into(),
        )
        .expect("wf_b");

        let tasks = vec![
            sample_task(
                "t1",
                WorkflowRole::Coder,
                Difficulty::Easy,
                &[],
                &["src/a.rs"],
                "Task 1",
            ),
            sample_task(
                "t2",
                WorkflowRole::Coder,
                Difficulty::Hard,
                &["t1"],
                &["src/b.rs"],
                "Task 2",
            ),
            sample_task(
                "t3",
                WorkflowRole::Reviewer,
                Difficulty::Hard,
                &["t2"],
                &["src/c.rs"],
                "Task 3",
            ),
        ];

        for idx in 1..=3 {
            wf_a.save_draft(SavePlanDraft {
                command_key: format!("cmd-a-{idx}"),
                plan_id: Some(format!("plan-a-{idx}")),
                expected_revision: 0,
                profile_id: "default-profile".to_string(),
                profile_revision: reg_rev,
                summary: format!("Plan A {idx}"),
                tasks: tasks.clone(),
            })
            .expect("save plan a");
        }

        let list_page1 = wf_a
            .list_plans(None, Some(2))
            .expect("list_plans page 1 (limit 2)");
        assert_eq!(list_page1.plans.len(), 2);
        let list_cursor = list_page1.next_cursor.clone().expect("list next_cursor");

        let task_page1 = wf_a
            .get_plan("plan-a-1", Some(1), None, Some(1))
            .expect("get_plan page 1 (limit 1)");
        assert_eq!(task_page1.tasks.len(), 1);
        let task_cursor = task_page1
            .next_task_cursor
            .clone()
            .expect("task next_cursor");

        // 1. Malformed and overlong cursors are rejected with `invalid_cursor`.
        for bad_cursor in [
            String::new(),
            "   ".to_string(),
            "not-a-valid-cursor".to_string(),
            "a".repeat(MAX_CURSOR_LEN + 1),
        ] {
            assert_eq!(
                wf_a.list_plans(Some(bad_cursor.clone()), None)
                    .unwrap_err()
                    .code(),
                "invalid_cursor"
            );
            assert_eq!(
                wf_a.get_plan("plan-a-1", Some(1), Some(bad_cursor), None)
                    .unwrap_err()
                    .code(),
                "invalid_cursor"
            );
        }

        // 2. Cross-resource cursor misuse is rejected with `invalid_cursor`.
        assert_eq!(
            wf_a.catalog(Some(list_cursor.clone()), None)
                .unwrap_err()
                .code(),
            "invalid_cursor"
        );
        assert_eq!(
            wf_a.get_plan("plan-a-1", Some(1), Some(list_cursor.clone()), None)
                .unwrap_err()
                .code(),
            "invalid_cursor"
        );
        assert_eq!(
            wf_a.list_plans(Some(task_cursor.clone()), None)
                .unwrap_err()
                .code(),
            "invalid_cursor"
        );

        // 3. Cross-binding cursor misuse is rejected (`invalid_cursor`).
        assert_eq!(
            wf_b.list_plans(Some(list_cursor.clone()), None)
                .unwrap_err()
                .code(),
            "invalid_cursor"
        );
        assert_eq!(
            wf_b.catalog(Some(list_cursor.clone()), None)
                .unwrap_err()
                .code(),
            "invalid_cursor"
        );

        // 4. Wrong filter on `get_plan` (different `plan_id` or different `revision` filter) is rejected.
        assert_eq!(
            wf_a.get_plan("plan-a-2", Some(1), Some(task_cursor.clone()), Some(1))
                .unwrap_err()
                .code(),
            "invalid_cursor"
        );
        assert_eq!(
            wf_a.get_plan("plan-a-1", None, Some(task_cursor.clone()), Some(1))
                .unwrap_err()
                .code(),
            "invalid_cursor"
        );

        // 5. Creating a plan in `binding-b` does NOT invalidate `binding-a`'s `list_plans` cursor.
        wf_b.save_draft(SavePlanDraft {
            command_key: "cmd-b-1".to_string(),
            plan_id: Some("plan-b-1".to_string()),
            expected_revision: 0,
            profile_id: "default-profile".to_string(),
            profile_revision: reg_rev,
            summary: "Plan B 1".to_string(),
            tasks: tasks.clone(),
        })
        .expect("save plan b");

        let list_page2 = wf_a
            .list_plans(Some(list_cursor.clone()), Some(2))
            .expect("list_plans page 2 unaffected by binding-b");
        assert_eq!(list_page2.plans.len(), 1);
        assert_eq!(list_page2.plans[0].plan_id, "plan-a-3");

        // 6. Publishing `plan-a-1` changes its status in `binding-a`, which invalidates both
        // `list_cursor` and `task_cursor` as `stale_revision`.
        wf_a.publish("plan-a-1", 1).expect("publish plan-a-1");

        assert_eq!(
            wf_a.list_plans(Some(list_cursor), Some(2))
                .unwrap_err()
                .code(),
            "stale_revision"
        );
        assert_eq!(
            wf_a.get_plan("plan-a-1", Some(1), Some(task_cursor), Some(1))
                .unwrap_err()
                .code(),
            "stale_revision"
        );
    }

    #[test]
    fn mcp_wire_budget_256kib_full_text_pagination_and_oversized_rejection() {
        let (_tmp, registry, plans, reg_rev) = setup_stores();
        let wf = ScopedWorkflow::new(
            Arc::clone(&registry),
            Arc::clone(&plans),
            "binding-1".into(),
        )
        .expect("wf");

        // 1. Create a plan with 5 tasks, each carrying a 45 KiB full instruction (~225 KiB raw,
        // which is ~450 KiB in the double-encoded `CallToolResult` envelope).
        // `get_plan` with default limit 10 must automatically paginate without truncating any instruction,
        // keeping every page `<= 256 KiB`.
        let large_tasks: Vec<PlanTask> = (1..=5)
            .map(|idx| PlanTask {
                id: format!("big-task-{idx}"),
                title: format!("Title for big-task-{idx}"),
                instruction: format!("Task-{idx}-header:{}", "x".repeat(45_000)),
                role: WorkflowRole::Coder,
                difficulty: Difficulty::Hard,
                depends_on: if idx == 1 {
                    Vec::new()
                } else {
                    vec![format!("big-task-{}", idx - 1)]
                },
                allowed_write_paths: vec![format!("crates/threadlane-workflow/src/part_{idx}.rs")],
            })
            .collect();

        wf.save_draft(SavePlanDraft {
            command_key: "cmd-big-plan".to_string(),
            plan_id: Some("plan-big-paged".to_string()),
            expected_revision: 0,
            profile_id: "default-profile".to_string(),
            profile_revision: reg_rev,
            summary: "Plan with multi-page 45 KiB tasks".to_string(),
            tasks: large_tasks.clone(),
        })
        .expect("save big plan");

        let mut collected_tasks = Vec::new();
        let mut cursor = None;
        let mut page_count = 0usize;

        loop {
            let page = wf
                .get_plan("plan-big-paged", None, cursor.clone(), Some(10))
                .expect("get_plan page within 256 KiB budget");
            page_count += 1;

            let envelope =
                ThreadlaneMcpServer::build_structured_tool_result("binding-1", "get_plan", &page);
            let encoded = serde_json::to_vec(&envelope).expect("serialize MCP envelope");
            assert!(
                encoded.len() <= MAX_MCP_RESPONSE_BYTES,
                "page {page_count} MCP envelope ({} bytes) exceeded {MAX_MCP_RESPONSE_BYTES}",
                encoded.len()
            );

            collected_tasks.extend(page.tasks);
            if let Some(next) = page.next_task_cursor {
                assert!(page.has_more);
                cursor = Some(next);
            } else {
                assert!(!page.has_more);
                break;
            }
        }

        assert!(
            page_count >= 2,
            "5 x 45 KiB tasks must span multiple MCP-bounded pages"
        );
        assert_eq!(collected_tasks, large_tasks);

        // 2. A single task whose 64 KiB instruction contains 50,000 quote characters (`"`) expands past
        // 256 KiB in the double-encoded `CallToolResult` envelope and must fail `get_plan` with `response_too_large`.
        let quote_heavy_instruction = "\"".repeat(50_000);
        wf.save_draft(SavePlanDraft {
            command_key: "cmd-oversized-single-task".to_string(),
            plan_id: Some("plan-oversized-item".to_string()),
            expected_revision: 0,
            profile_id: "default-profile".to_string(),
            profile_revision: reg_rev,
            summary: "Single item envelope > 256 KiB".to_string(),
            tasks: vec![sample_task(
                "huge-item",
                WorkflowRole::Coder,
                Difficulty::Easy,
                &[],
                &["src/lib.rs"],
                &quote_heavy_instruction,
            )],
        })
        .expect("save_draft succeeds because summary omits instructions");

        let too_large_get = wf
            .get_plan("plan-oversized-item", None, None, Some(1))
            .expect_err("single item exceeding 256 KiB MCP envelope must fail");
        assert_eq!(too_large_get.code(), "response_too_large");

        // 3. A draft whose `PublishedPlanView` routes exceed the 256 KiB MCP envelope must fail `publish`
        // with `response_too_large` BEFORE mutating `PlanStore` (plan remains `Draft`).
        let many_route_tasks: Vec<PlanTask> = (1..=60)
            .map(|idx| {
                let paths: Vec<String> = (1..=8)
                    .map(|p_idx| {
                        format!(
                            "crates/threadlane-workflow/src/deep_module_{idx:02}/sub_{p_idx:02}/{}",
                            "segment_".repeat(45)
                        )
                    })
                    .collect();
                PlanTask {
                    id: format!("route-task-{idx:02}"),
                    title: format!("Route Task {idx}"),
                    instruction: "Short instruction".to_string(),
                    role: WorkflowRole::Coder,
                    difficulty: Difficulty::Hard,
                    depends_on: Vec::new(),
                    allowed_write_paths: paths,
                }
            })
            .collect();

        wf.save_draft(SavePlanDraft {
            command_key: "cmd-oversized-routes".to_string(),
            plan_id: Some("plan-oversized-publish".to_string()),
            expected_revision: 0,
            profile_id: "default-profile".to_string(),
            profile_revision: reg_rev,
            summary: "Plan with oversized route view".to_string(),
            tasks: many_route_tasks,
        })
        .expect("save draft with large route paths");

        let pub_too_large = wf
            .publish("plan-oversized-publish", 1)
            .expect_err("publish exceeding 256 KiB MCP envelope must fail before mutation");
        assert_eq!(pub_too_large.code(), "response_too_large");

        // Verify `plan-oversized-publish` was NOT mutated to `Published` in `PlanStore`.
        let unmutated = plans
            .latest_revision("plan-oversized-publish")
            .expect("latest")
            .expect("exists");
        assert_eq!(unmutated.status, PlanStatus::Draft);
    }

    #[test]
    fn corrupt_stores_and_command_journal_bounds_are_rejected_and_preserved_untouched() {
        let (_tmp, registry, plans, reg_rev) = setup_stores();
        let wf = ScopedWorkflow::new(
            Arc::clone(&registry),
            Arc::clone(&plans),
            "binding-1".into(),
        )
        .expect("wf");

        let sample = sample_task(
            "t1",
            WorkflowRole::Coder,
            Difficulty::Easy,
            &[],
            &["src/lib.rs"],
            "Sample task",
        );

        // 1. Populate the command journal to `MAX_COMMAND_JOURNAL_ENTRIES` and verify the `(MAX + 1)`th
        // new `command_key` is rejected with `invalid_input` without mutating `PlanStore`.
        let mut full_journal = PersistedCommandJournal::new("binding-1");
        let td = compute_tasks_digest(std::slice::from_ref(&sample)).expect("td");
        for idx in 0..MAX_COMMAND_JOURNAL_ENTRIES {
            let plan_id = format!("plan-cap-{idx}");
            let pd = compute_payload_digest(
                &plan_id,
                "default-profile",
                reg_rev,
                "Cap summary",
                std::slice::from_ref(&sample),
            )
            .expect("pd");
            full_journal.entries.push(CommandJournalEntry {
                command_key: format!("cmd-cap-{idx}"),
                explicit_plan_id: Some(plan_id.clone()),
                resolved_plan_id: plan_id,
                expected_revision: 0,
                target_revision: 1,
                profile_id: "default-profile".to_string(),
                profile_revision: reg_rev,
                summary: "Cap summary".to_string(),
                tasks_digest: td.clone(),
                payload_digest: pd,
                plan_digest: None,
                scoped_profile_dependency_proof: None,
                state: CommandJournalState::Failed,
            });
        }
        with_journal_lock(
            plans.dir(),
            &plans.dir().join("test-cap.lock"),
            |clean_dir| write_journal_locked(clean_dir, wf.command_journal_path(), &full_journal),
        )
        .expect("write full journal");

        let cap_err = wf
            .save_draft(SavePlanDraft {
                command_key: "cmd-over-capacity".to_string(),
                plan_id: Some("plan-over-capacity".to_string()),
                expected_revision: 0,
                profile_id: "default-profile".to_string(),
                profile_revision: reg_rev,
                summary: "Over capacity".to_string(),
                tasks: vec![sample.clone()],
            })
            .expect_err("exceeding MAX_COMMAND_JOURNAL_ENTRIES must fail");
        assert_eq!(cap_err.code(), "invalid_input");
        assert!(plans.snapshot().expect("snapshot").is_empty());

        // 2. Corrupt the per-binding command journal file and verify `save_draft` fails closed with
        // `corrupt_store` while preserving the corrupt journal bytes untouched.
        let corrupt_journal_bytes = b"{\"schema_version\":1,\"binding_id\":\"binding-1\",corrupt!";
        let journal_file = wf.command_journal_path().to_path_buf();
        fs::write(&journal_file, corrupt_journal_bytes).expect("write corrupt command journal");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&journal_file, fs::Permissions::from_mode(0o600))
                .expect("chmod 0600 journal");
        }

        let wf_reopened = ScopedWorkflow::new(
            Arc::clone(&registry),
            Arc::clone(&plans),
            "binding-1".into(),
        )
        .expect("wf_reopened");
        let journal_err = wf_reopened
            .save_draft(SavePlanDraft {
                command_key: "cmd-on-corrupt-journal".to_string(),
                plan_id: None,
                expected_revision: 0,
                profile_id: "default-profile".to_string(),
                profile_revision: reg_rev,
                summary: "Should fail on corrupt journal".to_string(),
                tasks: vec![sample],
            })
            .expect_err("corrupt command journal must fail closed");
        assert_eq!(journal_err.code(), "corrupt_store");
        assert_eq!(
            fs::read(&journal_file).expect("read corrupt command journal"),
            corrupt_journal_bytes
        );
        assert!(plans.snapshot().expect("snapshot").is_empty());

        // 3. Corrupt `plans.json` and `registry.json` and verify both are preserved untouched.
        let corrupt_plans_bytes = b"{\"schema_version\":1,\"revisions\":[corrupt!";
        let plans_file = plans.dir().join("plans.json");
        fs::write(&plans_file, corrupt_plans_bytes).expect("write corrupt plans.json");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&plans_file, fs::Permissions::from_mode(0o600))
                .expect("chmod 0600 plans.json");
        }

        let err = wf
            .list_plans(None, None)
            .expect_err("corrupt plans.json must fail");
        assert_eq!(err.code(), "corrupt_store");
        assert_eq!(
            fs::read(&plans_file).expect("read corrupt plans.json"),
            corrupt_plans_bytes
        );

        let corrupt_reg_bytes = b"{\"schema_version\":1,corrupt!";
        fs::write(registry.registry_path(), corrupt_reg_bytes)
            .expect("write corrupt registry.json");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(registry.registry_path(), fs::Permissions::from_mode(0o600))
                .expect("chmod 0600 registry.json");
        }

        let reg_err = wf
            .catalog(None, None)
            .expect_err("corrupt registry.json must fail");
        assert_eq!(reg_err.code(), "corrupt_store");
        assert_eq!(
            fs::read(registry.registry_path()).expect("read corrupt registry.json"),
            corrupt_reg_bytes
        );
    }

    #[test]
    fn catalog_omits_legacy_follower_from_active_execution_assignments_and_availability_while_preserving_historical_profile_and_corruption_checks(
    ) {
        let (_tmp, registry, plans, rev) = setup_stores();
        let wf = ScopedWorkflow::new(
            Arc::clone(&registry),
            Arc::clone(&plans),
            "binding-1".into(),
        )
        .expect("create workflow");

        // Disable the legacy `codex` tool (`ToolAdapter::CodexCli`) used by the historical `Follower` slot,
        // and configure a profile with all five active execution roles on enabled supported worker tools
        // plus a legacy `Follower` assignment on the disabled `codex` tool.
        let s1 = registry
            .apply(
                rev,
                RegistryChange::UpsertTool {
                    tool: sample_tool("codex", ToolAdapter::CodexCli, false),
                },
            )
            .expect("disable codex tool");

        let five_role_with_disabled_legacy_follower = WorkflowProfile {
            id: "active-five-role".to_string(),
            name: "Active Five-Role Profile With Historical Follower".to_string(),
            assignments: vec![
                RoleAssignment {
                    role: WorkflowRole::Follower,
                    difficulty: None,
                    choice: ModelChoice {
                        model_id: "luna-max".to_string(),
                        effort: Some("max".to_string()),
                    },
                },
                RoleAssignment {
                    role: WorkflowRole::Orchestrator,
                    difficulty: None,
                    choice: ModelChoice {
                        model_id: "argon-high".to_string(),
                        effort: Some("high".to_string()),
                    },
                },
                RoleAssignment {
                    role: WorkflowRole::Architect,
                    difficulty: None,
                    choice: ModelChoice {
                        model_id: "argon-high".to_string(),
                        effort: Some("high".to_string()),
                    },
                },
                RoleAssignment {
                    role: WorkflowRole::Coder,
                    difficulty: None,
                    choice: ModelChoice {
                        model_id: "deepseek-flash".to_string(),
                        effort: Some("max".to_string()),
                    },
                },
                RoleAssignment {
                    role: WorkflowRole::Reviewer,
                    difficulty: None,
                    choice: ModelChoice {
                        model_id: "argon-high".to_string(),
                        effort: Some("high".to_string()),
                    },
                },
                RoleAssignment {
                    role: WorkflowRole::Closure,
                    difficulty: None,
                    choice: ModelChoice {
                        model_id: "deepseek-flash".to_string(),
                        effort: Some("max".to_string()),
                    },
                },
            ],
            decision_advisor: None,
        };

        let s2 = registry
            .apply(
                s1.revision,
                RegistryChange::UpsertProfile {
                    profile: five_role_with_disabled_legacy_follower,
                },
            )
            .expect("upsert five-role profile with legacy follower");

        let page = wf.catalog(None, None).expect("catalog page");
        assert_eq!(page.registry_revision, s2.revision);
        let cat_prof = page
            .profiles
            .iter()
            .find(|p| p.profile_id == "active-five-role")
            .expect("active-five-role in catalog");

        // Disabled legacy `Follower` must NOT make the active five-role catalog profile unavailable,
        // and `Follower` must be omitted from the exposed catalog assignments.
        assert!(
            cat_prof.available,
            "disabled legacy Follower must not make active five-role catalog profile unavailable"
        );
        assert_eq!(cat_prof.assignments.len(), 5);
        assert!(
            !cat_prof
                .assignments
                .iter()
                .any(|a| a.role == WorkflowRole::Follower),
            "catalog must omit legacy Follower from exposed assignments"
        );
        let exposed_roles: Vec<WorkflowRole> =
            cat_prof.assignments.iter().map(|a| a.role).collect();
        assert_eq!(exposed_roles, WorkflowRole::EXECUTION_ROLES.to_vec());

        // Stored historical profile in the registry snapshot must still decode with all 6 assignments intact.
        let persisted_snapshot = registry.snapshot().expect("snapshot from disk");
        let stored_prof = persisted_snapshot
            .profiles
            .iter()
            .find(|p| p.id == "active-five-role")
            .expect("stored active-five-role profile");
        assert_eq!(stored_prof.assignments.len(), 6);
        assert_eq!(stored_prof.assignments[0].role, WorkflowRole::Follower);
        assert_eq!(stored_prof.execution_assignments().count(), 5);

        // Corruption validation must still check stored legacy Follower model/tool references.
        let raw_reg = fs::read_to_string(registry.registry_path()).expect("read registry.json");
        let corrupt_follower_reg = raw_reg.replacen(
            "\"model_id\": \"luna-max\"",
            "\"model_id\": \"missing-legacy-follower-model\"",
            1,
        );
        assert_ne!(raw_reg, corrupt_follower_reg);
        fs::write(registry.registry_path(), &corrupt_follower_reg)
            .expect("write registry.json with corrupt legacy follower model_id");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(registry.registry_path(), fs::Permissions::from_mode(0o600))
                .expect("chmod 0600 registry.json");
        }

        let corrupt_err = wf
            .catalog(None, None)
            .expect_err("corrupt legacy follower reference must still fail closed");
        assert_eq!(corrupt_err.code(), "corrupt_store");
    }

    #[test]
    fn published_plan_read_and_list_after_registry_advance_retains_original_digest_and_tasks_across_reopen(
    ) {
        let (_tmp, registry, plans, reg_rev) = setup_stores();
        let reg_dir = registry.config_dir().to_path_buf();
        let plans_dir = plans.dir().to_path_buf();

        let wf = ScopedWorkflow::new(
            Arc::clone(&registry),
            Arc::clone(&plans),
            "binding-1".into(),
        )
        .expect("create workflow");

        let tasks_v1 = vec![
            sample_task(
                "task-easy",
                WorkflowRole::Coder,
                Difficulty::Easy,
                &[],
                &["crates/threadlane-workflow/src/journal.rs"],
                "Implement journal provenance helper",
            ),
            sample_task(
                "task-hard",
                WorkflowRole::Coder,
                Difficulty::Hard,
                &["task-easy"],
                &["crates/threadlane-workflow/src/service.rs"],
                "Wire historical summary digest fallback",
            ),
            sample_task(
                "task-review",
                WorkflowRole::Reviewer,
                Difficulty::Hard,
                &["task-hard"],
                &["crates/threadlane-workflow/src/lib.rs"],
                "Review historical plan digest tests",
            ),
        ];

        // 1. Save and publish `plan-hist-v1` at `reg_rev`.
        let draft_v1 = wf
            .save_draft(SavePlanDraft {
                command_key: "cmd-hist-v1".to_string(),
                plan_id: Some("plan-hist-v1".to_string()),
                expected_revision: 0,
                profile_id: "default-profile".to_string(),
                profile_revision: reg_rev,
                summary: "Historical published plan v1".to_string(),
                tasks: tasks_v1.clone(),
            })
            .expect("save draft v1");
        let original_digest = draft_v1
            .plan_digest
            .clone()
            .expect("draft v1 compiled plan_digest");

        let published_v1 = wf.publish("plan-hist-v1", 1).expect("publish v1");
        assert_eq!(published_v1.header.status, PlanStatus::Published);
        assert_eq!(
            published_v1.header.plan_digest.as_deref(),
            Some(original_digest.as_str())
        );

        // 2. Save and publish `plan-hist-applied` at `reg_rev`, then advance its receipt to `Applied`.
        let applied_tasks = vec![sample_task(
            "task-1",
            WorkflowRole::Coder,
            Difficulty::Easy,
            &[],
            &["src/applied.rs"],
            "Applied task instruction",
        )];
        let draft_applied = wf
            .save_draft(SavePlanDraft {
                command_key: "cmd-hist-applied".to_string(),
                plan_id: Some("plan-hist-applied".to_string()),
                expected_revision: 0,
                profile_id: "default-profile".to_string(),
                profile_revision: reg_rev,
                summary: "Historical applied plan".to_string(),
                tasks: applied_tasks.clone(),
            })
            .expect("save draft applied");
        let applied_digest = draft_applied
            .plan_digest
            .clone()
            .expect("draft applied digest");
        wf.publish("plan-hist-applied", 1).expect("publish applied");
        plans
            .change(
                1,
                PlanChange::Receive {
                    plan_id: "plan-hist-applied".to_string(),
                    revision: 1,
                },
            )
            .expect("receive plan-hist-applied");
        plans
            .change(
                1,
                PlanChange::Apply {
                    plan_id: "plan-hist-applied".to_string(),
                    revision: 1,
                },
            )
            .expect("apply plan-hist-applied");

        // 3. Save an unpublished `Draft` plan at `reg_rev`.
        wf.save_draft(SavePlanDraft {
            command_key: "cmd-hist-draft".to_string(),
            plan_id: Some("plan-hist-draft".to_string()),
            expected_revision: 0,
            profile_id: "default-profile".to_string(),
            profile_revision: reg_rev,
            summary: "Unpublished draft at old registry revision".to_string(),
            tasks: applied_tasks.clone(),
        })
        .expect("save unpublished draft");

        // 4. Advance the global registry across multiple revisions, changing role assignments on
        // `default-profile` (`Coder` Easy changed from `deepseek-flash` to `argon-high`) and
        // subsequently disabling `opencode`.
        let reassigned_profile = WorkflowProfile {
            id: "default-profile".to_string(),
            name: "Default Workflow Profile Reassigned".to_string(),
            assignments: vec![
                RoleAssignment {
                    role: WorkflowRole::Coder,
                    difficulty: Some(Difficulty::Easy),
                    choice: ModelChoice {
                        model_id: "argon-high".to_string(),
                        effort: Some("medium".to_string()),
                    },
                },
                RoleAssignment {
                    role: WorkflowRole::Coder,
                    difficulty: Some(Difficulty::Hard),
                    choice: ModelChoice {
                        model_id: "argon-high".to_string(),
                        effort: Some("high".to_string()),
                    },
                },
                RoleAssignment {
                    role: WorkflowRole::Reviewer,
                    difficulty: None,
                    choice: ModelChoice {
                        model_id: "argon-high".to_string(),
                        effort: Some("high".to_string()),
                    },
                },
            ],
            decision_advisor: None,
        };
        let s_reassigned = registry
            .apply(
                reg_rev,
                RegistryChange::UpsertProfile {
                    profile: reassigned_profile,
                },
            )
            .expect("reassign default-profile");

        // Verify that compiling the same tasks against the reassigned profile at `s_reassigned.revision`
        // would produce a DIFFERENT `plan_digest` than `original_digest`.
        let synthetic_reassigned_rev = PlanRevision {
            plan_id: "plan-hist-v1".to_string(),
            binding_id: "binding-1".to_string(),
            revision: 1,
            profile_id: "default-profile".to_string(),
            profile_revision: s_reassigned.revision,
            summary: "Historical published plan v1".to_string(),
            tasks: tasks_v1.clone(),
            status: PlanStatus::Published,
            created_at_ms: published_v1.header.created_at_ms,
        };
        let reassigned_compiled =
            compile_plan_revision(&synthetic_reassigned_rev, &s_reassigned).expect("compile new");
        assert_ne!(
            reassigned_compiled.plan_digest, original_digest,
            "changed role choices must produce a distinct compiled digest and never be substituted for historical v1"
        );

        let s_disabled = registry
            .apply(
                s_reassigned.revision,
                RegistryChange::UpsertTool {
                    tool: sample_tool("opencode", ToolAdapter::OpencodeV2, false),
                },
            )
            .expect("disable opencode tool");
        assert!(s_disabled.revision > reg_rev);

        // 5. Verify `get_plan` and `list_plans` preserve the exact original compiled `plan_digest`
        // and tasks for `Published` and `Applied` plans, while reporting `None` for the stale `Draft`.
        for rev_arg in [Some(1), None] {
            let page = wf
                .get_plan("plan-hist-v1", rev_arg, None, None)
                .expect("get_plan historical published v1");
            assert_eq!(page.header.plan_id, "plan-hist-v1");
            assert_eq!(page.header.revision, 1);
            assert_eq!(page.header.profile_id, "default-profile");
            assert_eq!(page.header.profile_revision, reg_rev);
            assert_eq!(page.header.status, PlanStatus::Published);
            assert_eq!(
                page.header.plan_digest.as_deref(),
                Some(original_digest.as_str())
            );
            assert_eq!(page.tasks, tasks_v1);
        }

        let applied_page = wf
            .get_plan("plan-hist-applied", Some(1), None, None)
            .expect("get_plan historical applied");
        assert_eq!(applied_page.header.status, PlanStatus::Applied);
        assert_eq!(
            applied_page.header.plan_digest.as_deref(),
            Some(applied_digest.as_str())
        );
        assert_eq!(applied_page.tasks, applied_tasks);

        let draft_page = wf
            .get_plan("plan-hist-draft", None, None, None)
            .expect("get_plan stale draft");
        assert_eq!(draft_page.header.status, PlanStatus::Draft);
        assert_eq!(draft_page.header.plan_digest, None);

        let listed = wf.list_plans(None, None).expect("list_plans");
        assert_eq!(listed.plans.len(), 3);
        let listed_v1 = listed
            .plans
            .iter()
            .find(|p| p.plan_id == "plan-hist-v1")
            .expect("plan-hist-v1 in list_plans");
        assert_eq!(
            listed_v1.plan_digest.as_deref(),
            Some(original_digest.as_str())
        );
        let listed_applied = listed
            .plans
            .iter()
            .find(|p| p.plan_id == "plan-hist-applied")
            .expect("plan-hist-applied in list_plans");
        assert_eq!(
            listed_applied.plan_digest.as_deref(),
            Some(applied_digest.as_str())
        );
        let listed_draft = listed
            .plans
            .iter()
            .find(|p| p.plan_id == "plan-hist-draft")
            .expect("plan-hist-draft in list_plans");
        assert_eq!(listed_draft.plan_digest, None);

        // 6. Reopen stores and `ScopedWorkflow` from disk; verify historical digests and tasks survive reopen.
        drop(wf);
        drop(plans);
        drop(registry);

        let reopened_reg = Arc::new(RegistryStore::open(&reg_dir).expect("reopen reg"));
        let reopened_plans = Arc::new(PlanStore::open(&plans_dir).expect("reopen plans"));
        let reopened_wf = ScopedWorkflow::new(
            Arc::clone(&reopened_reg),
            Arc::clone(&reopened_plans),
            "binding-1".into(),
        )
        .expect("reopen wf");

        let reopened_page = reopened_wf
            .get_plan("plan-hist-v1", Some(1), None, None)
            .expect("get_plan after reopen");
        assert_eq!(
            reopened_page.header.plan_digest.as_deref(),
            Some(original_digest.as_str())
        );
        assert_eq!(reopened_page.tasks, tasks_v1);

        let reopened_list = reopened_wf
            .list_plans(None, None)
            .expect("list_plans after reopen");
        let reopened_listed_v1 = reopened_list
            .plans
            .iter()
            .find(|p| p.plan_id == "plan-hist-v1")
            .expect("plan-hist-v1 after reopen");
        assert_eq!(
            reopened_listed_v1.plan_digest.as_deref(),
            Some(original_digest.as_str())
        );

        // 7. Verify stale `publish` and `save_draft` registry-drift gates remain strictly enforced.
        let stale_draft_pub = reopened_wf
            .publish("plan-hist-draft", 1)
            .expect_err("publishing stale draft must fail");
        assert_eq!(stale_draft_pub.code(), "profile_revision_mismatch");

        let stale_pub_repeat = reopened_wf
            .publish("plan-hist-v1", 1)
            .expect_err("publish call on historical published plan after registry drift must fail");
        assert_eq!(stale_pub_repeat.code(), "profile_revision_mismatch");

        let stale_save_err = reopened_wf
            .save_draft(SavePlanDraft {
                command_key: "cmd-stale-save".to_string(),
                plan_id: Some("plan-hist-v1".to_string()),
                expected_revision: 1,
                profile_id: "default-profile".to_string(),
                profile_revision: reg_rev,
                summary: "Attempt new draft with stale profile_revision".to_string(),
                tasks: tasks_v1.clone(),
            })
            .expect_err("saving new draft with stale profile_revision must fail");
        assert_eq!(stale_save_err.code(), "profile_revision_mismatch");

        // 8. Save and publish v2 at current registry revision, then advance registry again:
        // superseded v1 retains its verified frozen digest while published v2 retains its v2 digest.
        let draft_v2 = reopened_wf
            .save_draft(SavePlanDraft {
                command_key: "cmd-hist-v2".to_string(),
                plan_id: Some("plan-hist-v1".to_string()),
                expected_revision: 1,
                profile_id: "default-profile".to_string(),
                profile_revision: s_disabled.revision,
                summary: "Historical published plan v2".to_string(),
                tasks: tasks_v1.clone(),
            })
            .expect("save draft v2 at current registry revision");
        let v2_digest = draft_v2.plan_digest.clone().expect("v2 digest");
        reopened_wf
            .publish("plan-hist-v1", 2)
            .expect("publish v2 at current registry revision");

        reopened_reg
            .apply(
                s_disabled.revision,
                RegistryChange::SetDefaultProfile { profile_id: None },
            )
            .expect("advance registry after v2 publish");

        let superseded_v1 = reopened_wf
            .get_plan("plan-hist-v1", Some(1), None, None)
            .expect("get superseded v1");
        assert_eq!(superseded_v1.header.status, PlanStatus::Superseded);
        assert_eq!(
            superseded_v1.header.plan_digest.as_deref(),
            Some(original_digest.as_str())
        );
        assert!(reopened_wf.publish("plan-hist-v1", 1).is_err());

        let historical_v2 = reopened_wf
            .get_plan("plan-hist-v1", Some(2), None, None)
            .expect("get historical published v2");
        assert_eq!(historical_v2.header.status, PlanStatus::Published);
        assert_eq!(
            historical_v2.header.plan_digest.as_deref(),
            Some(v2_digest.as_str())
        );
    }

    #[test]
    fn historical_plan_read_rejects_untrusted_journals_and_creates_no_locks_or_mutations() {
        let (_tmp, registry, plans, reg_rev) = setup_stores();
        let wf = ScopedWorkflow::new(
            Arc::clone(&registry),
            Arc::clone(&plans),
            "binding-1".into(),
        )
        .expect("wf");
        let wf_other = ScopedWorkflow::new(
            Arc::clone(&registry),
            Arc::clone(&plans),
            "binding-2".into(),
        )
        .expect("wf_other");

        let tasks = vec![sample_task(
            "t1",
            WorkflowRole::Coder,
            Difficulty::Hard,
            &[],
            &["crates/threadlane-workflow/src/service.rs"],
            "Original task instruction for provenance verification",
        )];

        let draft = wf
            .save_draft(SavePlanDraft {
                command_key: "cmd-prov-v1".to_string(),
                plan_id: Some("plan-prov".to_string()),
                expected_revision: 0,
                profile_id: "default-profile".to_string(),
                profile_revision: reg_rev,
                summary: "Provenance plan summary".to_string(),
                tasks: tasks.clone(),
            })
            .expect("save_draft");
        let original_digest = draft.plan_digest.expect("original plan_digest");
        wf.publish("plan-prov", 1).expect("publish");

        // Also save a draft in `binding-2` with the exact same `plan_id`, `summary`, and `tasks`
        // (using a separate PlanStore or after testing cross-binding journal file replacement).
        wf_other
            .save_draft(SavePlanDraft {
                command_key: "cmd-prov-other".to_string(),
                plan_id: Some("plan-prov-other".to_string()),
                expected_revision: 0,
                profile_id: "default-profile".to_string(),
                profile_revision: reg_rev,
                summary: "Provenance plan summary".to_string(),
                tasks: tasks.clone(),
            })
            .expect("wf_other save_draft");

        // Advance registry so `plan-prov` requires historical journal provenance.
        registry
            .apply(
                reg_rev,
                RegistryChange::SetDefaultProfile { profile_id: None },
            )
            .expect("advance registry");

        let journal_path = wf.command_journal_path().to_path_buf();
        let valid_journal_bytes = fs::read(&journal_path).expect("read valid journal bytes");
        let valid_journal: PersistedCommandJournal =
            serde_json::from_slice(&valid_journal_bytes).expect("parse valid journal");
        let original_plans_bytes =
            fs::read(plans.dir().join("plans.json")).expect("read plans.json");
        let original_registry_bytes =
            fs::read(registry.registry_path()).expect("read registry.json");

        // Remove command journal `.lock` files so we can verify read-only calls never recreate them.
        for entry in fs::read_dir(plans.dir()).expect("read plans_dir") {
            let path = entry.expect("dir entry").path();
            if path
                .file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.starts_with("workflow-commands-") && n.ends_with(".lock"))
            {
                fs::remove_file(&path).expect("remove journal lock file");
            }
        }

        let snapshot_dir_names = |dir: &std::path::Path| -> std::collections::BTreeSet<String> {
            fs::read_dir(dir)
                .expect("read_dir")
                .map(|e| {
                    e.expect("entry")
                        .file_name()
                        .into_string()
                        .expect("utf8 filename")
                })
                .collect()
        };
        let plans_dir_before = snapshot_dir_names(plans.dir());
        let reg_dir_before = snapshot_dir_names(registry.config_dir());
        assert!(!plans_dir_before
            .iter()
            .any(|n| n.starts_with("workflow-commands-") && n.ends_with(".lock")));

        // 1. Read-only `get_plan` and `list_plans` return `Some(original_digest)` without creating
        // lock files, artifacts, or mutating any store file.
        let page_ok = wf
            .get_plan("plan-prov", Some(1), None, None)
            .expect("get_plan ok");
        assert_eq!(
            page_ok.header.plan_digest.as_deref(),
            Some(original_digest.as_str())
        );
        let list_ok = wf.list_plans(None, None).expect("list_plans ok");
        assert_eq!(
            list_ok.plans[0].plan_digest.as_deref(),
            Some(original_digest.as_str())
        );
        assert_eq!(snapshot_dir_names(plans.dir()), plans_dir_before);
        assert_eq!(snapshot_dir_names(registry.config_dir()), reg_dir_before);
        assert_eq!(
            fs::read(&journal_path).expect("journal unchanged"),
            valid_journal_bytes
        );
        assert_eq!(
            fs::read(plans.dir().join("plans.json")).expect("plans.json unchanged"),
            original_plans_bytes
        );
        assert_eq!(
            fs::read(registry.registry_path()).expect("registry.json unchanged"),
            original_registry_bytes
        );

        let write_private_journal = |bytes: &[u8]| {
            fs::write(&journal_path, bytes).expect("write journal");
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(&journal_path, fs::Permissions::from_mode(0o600))
                    .expect("chmod 0600 journal");
            }
        };
        let assert_digest_not_trusted = |label: &str| {
            let page = wf
                .get_plan("plan-prov", Some(1), None, None)
                .unwrap_or_else(|e| panic!("get_plan failed for {label}: {e}"));
            assert_eq!(
                page.header.plan_digest, None,
                "get_plan must not trust journal for case: {label}"
            );
            let list = wf
                .list_plans(None, None)
                .unwrap_or_else(|e| panic!("list_plans failed for {label}: {e}"));
            assert_eq!(
                list.plans[0].plan_digest, None,
                "list_plans must not trust journal for case: {label}"
            );
        };

        // 2. Missing journal file is not trusted and reading creates no journal or lock files.
        fs::remove_file(&journal_path).expect("remove journal file");
        assert_digest_not_trusted("missing journal file");
        assert!(!journal_path.exists());
        assert!(!snapshot_dir_names(plans.dir())
            .iter()
            .any(|n| n.starts_with("workflow-commands-") && n.ends_with(".lock")));

        // 3. `Pending` and `Failed` journal entries are not trusted.
        let mut pending_journal = valid_journal.clone();
        pending_journal.entries[0].state = CommandJournalState::Pending;
        write_private_journal(
            &serde_json::to_vec_pretty(&pending_journal).expect("serialize pending"),
        );
        assert_digest_not_trusted("Pending journal entry");

        let mut failed_journal = valid_journal.clone();
        failed_journal.entries[0].state = CommandJournalState::Failed;
        write_private_journal(
            &serde_json::to_vec_pretty(&failed_journal).expect("serialize failed"),
        );
        assert_digest_not_trusted("Failed journal entry");

        // 4. Tampered `tasks_digest`, `payload_digest`, `summary`, `profile_id`, `profile_revision`,
        // or inconsistent `plan_digest` in journal are not trusted.
        let mut bad_tasks_digest = valid_journal.clone();
        bad_tasks_digest.entries[0].tasks_digest = "0".repeat(64);
        write_private_journal(
            &serde_json::to_vec_pretty(&bad_tasks_digest).expect("serialize bad tasks_digest"),
        );
        assert_digest_not_trusted("tampered tasks_digest");

        let mut bad_payload_digest = valid_journal.clone();
        bad_payload_digest.entries[0].payload_digest = "f".repeat(64);
        write_private_journal(
            &serde_json::to_vec_pretty(&bad_payload_digest).expect("serialize bad payload_digest"),
        );
        assert_digest_not_trusted("tampered payload_digest");

        let mut bad_summary = valid_journal.clone();
        bad_summary.entries[0].summary = "Tampered summary".to_string();
        write_private_journal(
            &serde_json::to_vec_pretty(&bad_summary).expect("serialize bad summary"),
        );
        assert_digest_not_trusted("tampered summary");

        let mut bad_profile = valid_journal.clone();
        bad_profile.entries[0].profile_id = "other-profile".to_string();
        write_private_journal(
            &serde_json::to_vec_pretty(&bad_profile).expect("serialize bad profile_id"),
        );
        assert_digest_not_trusted("tampered profile_id");

        let mut bad_profile_rev = valid_journal.clone();
        bad_profile_rev.entries[0].profile_revision = reg_rev + 1;
        write_private_journal(
            &serde_json::to_vec_pretty(&bad_profile_rev).expect("serialize bad profile_revision"),
        );
        assert_digest_not_trusted("tampered profile_revision");

        let mut mismatched_plan_digest = valid_journal.clone();
        mismatched_plan_digest.entries[0].plan_digest = Some("a".repeat(64));
        write_private_journal(
            &serde_json::to_vec_pretty(&mismatched_plan_digest)
                .expect("serialize mismatched plan_digest"),
        );
        assert_digest_not_trusted("inconsistent entry.plan_digest vs Completed.plan_digest");

        let mut missing_entry_digest = valid_journal.clone();
        missing_entry_digest.entries[0].plan_digest = None;
        write_private_journal(
            &serde_json::to_vec_pretty(&missing_entry_digest)
                .expect("serialize missing entry.plan_digest"),
        );
        assert_digest_not_trusted("missing entry.plan_digest");

        // 5. Ambiguous duplicate `Completed` entries or a contradictory `Pending` entry for the same
        // `(plan_id, revision)` are not trusted.
        let mut ambiguous_completed = valid_journal.clone();
        let mut second_completed = valid_journal.entries[0].clone();
        second_completed.command_key = "cmd-prov-v1-dup".to_string();
        ambiguous_completed.entries.push(second_completed);
        write_private_journal(
            &serde_json::to_vec_pretty(&ambiguous_completed)
                .expect("serialize ambiguous completed"),
        );
        assert_digest_not_trusted("ambiguous duplicate Completed entries");

        let mut conflicting_pending = valid_journal.clone();
        let mut extra_pending = valid_journal.entries[0].clone();
        extra_pending.command_key = "cmd-prov-v1-pending".to_string();
        extra_pending.state = CommandJournalState::Pending;
        conflicting_pending.entries.push(extra_pending);
        write_private_journal(
            &serde_json::to_vec_pretty(&conflicting_pending)
                .expect("serialize conflicting pending"),
        );
        assert_digest_not_trusted("contradictory Pending entry alongside Completed");

        // 6. Cross-binding journal is not trusted.
        let mut cross_binding_journal = valid_journal.clone();
        cross_binding_journal.binding_id = "binding-2".to_string();
        write_private_journal(
            &serde_json::to_vec_pretty(&cross_binding_journal).expect("serialize cross-binding"),
        );
        assert_digest_not_trusted("cross-binding journal");

        // 7. Wrong-revision and wrong-plan journal entries are not trusted.
        let mut wrong_rev_journal = valid_journal.clone();
        wrong_rev_journal.entries[0].expected_revision = 1;
        wrong_rev_journal.entries[0].target_revision = 2;
        if let CommandJournalState::Completed {
            ref mut created_revision,
            ..
        } = wrong_rev_journal.entries[0].state
        {
            *created_revision = 2;
        }
        write_private_journal(
            &serde_json::to_vec_pretty(&wrong_rev_journal).expect("serialize wrong revision"),
        );
        assert_digest_not_trusted("wrong-revision journal entry");

        let mut wrong_plan_journal = valid_journal.clone();
        wrong_plan_journal.entries[0].explicit_plan_id = Some("other-plan".to_string());
        wrong_plan_journal.entries[0].resolved_plan_id = "other-plan".to_string();
        write_private_journal(
            &serde_json::to_vec_pretty(&wrong_plan_journal).expect("serialize wrong plan"),
        );
        assert_digest_not_trusted("wrong-plan journal entry");

        // 8. Tampering with the persisted task in `plans.json` while keeping the original valid journal
        // must fail the recomputed task/payload digest check.
        write_private_journal(&valid_journal_bytes);
        let raw_plans = String::from_utf8(original_plans_bytes.clone()).expect("utf8 plans.json");
        let tampered_plans = raw_plans.replacen(
            "Original task instruction for provenance verification",
            "Tampered task instruction in PlanStore after publish",
            1,
        );
        assert_ne!(raw_plans, tampered_plans);
        let plans_file = plans.dir().join("plans.json");
        fs::write(&plans_file, tampered_plans.as_bytes()).expect("write tampered plans.json");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&plans_file, fs::Permissions::from_mode(0o600))
                .expect("chmod 0600 plans.json");
        }
        assert_digest_not_trusted("tampered task instruction in persisted PlanRevision");

        // Restore original `plans.json` and verify the valid journal receipt is trusted again.
        fs::write(&plans_file, &original_plans_bytes).expect("restore plans.json");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&plans_file, fs::Permissions::from_mode(0o600))
                .expect("chmod 0600 plans.json");
        }
        let restored_page = wf
            .get_plan("plan-prov", Some(1), None, None)
            .expect("get_plan after restore");
        assert_eq!(
            restored_page.header.plan_digest.as_deref(),
            Some(original_digest.as_str())
        );
    }

    #[test]
    fn scoped_profile_dependency_proof_isolates_draft_save_publish_and_retrieval_from_unrelated_registry_edits_while_rejecting_selected_drift(
    ) {
        let (_tmp, registry, plans, base_rev) = setup_stores();
        let seeded_alt = registry
            .apply(
                base_rev,
                RegistryChange::UpsertProfile {
                    profile: WorkflowProfile {
                        id: "alt-profile".to_string(),
                        name: "Alternate Unrelated Profile".to_string(),
                        assignments: vec![RoleAssignment {
                            role: WorkflowRole::Coder,
                            difficulty: None,
                            choice: ModelChoice {
                                model_id: "deepseek-flash".to_string(),
                                effort: Some("max".to_string()),
                            },
                        }],
                        decision_advisor: None,
                    },
                },
            )
            .expect("seed unrelated alt-profile");
        let reg_rev = seeded_alt.revision;
        let wf = ScopedWorkflow::new(
            Arc::clone(&registry),
            Arc::clone(&plans),
            "binding-1".into(),
        )
        .expect("create workflow");

        let snapshot_v0 = registry.snapshot().expect("snapshot v0");
        assert_eq!(snapshot_v0.revision, reg_rev);
        let proof = ScopedProfileDependencyProof::from_snapshot(&snapshot_v0, "default-profile")
            .expect("create scoped dependency proof");
        proof.validate().expect("proof validates");

        // 1. Delete an unrelated profile (`alt-profile`) and upsert another unrelated profile (`unused-profile`),
        // advancing global registry revision twice before saving or publishing the draft.
        let s1 = registry
            .apply(
                reg_rev,
                RegistryChange::DeleteProfile {
                    profile_id: "alt-profile".to_string(),
                },
            )
            .expect("delete unrelated alt-profile");
        let s2 = registry
            .apply(
                s1.revision,
                RegistryChange::UpsertProfile {
                    profile: WorkflowProfile {
                        id: "unused-profile".to_string(),
                        name: "Unused Profile".to_string(),
                        assignments: vec![RoleAssignment {
                            role: WorkflowRole::Coder,
                            difficulty: None,
                            choice: ModelChoice {
                                model_id: "deepseek-flash".to_string(),
                                effort: Some("max".to_string()),
                            },
                        }],
                        decision_advisor: None,
                    },
                },
            )
            .expect("upsert unrelated unused-profile");
        assert_eq!(s2.revision, reg_rev + 2);

        let tasks = vec![sample_task(
            "t1",
            WorkflowRole::Coder,
            Difficulty::Hard,
            &[],
            &["crates/threadlane-workflow/src/service.rs"],
            "Implement scoped profile dependency proof verification",
        )];

        // Without a scoped proof, saving against `reg_rev` fails with `profile_revision_mismatch`.
        let legacy_err = wf
            .save_draft(SavePlanDraft {
                command_key: "cmd-legacy-no-proof".to_string(),
                plan_id: Some("plan-legacy-no-proof".to_string()),
                expected_revision: 0,
                profile_id: "default-profile".to_string(),
                profile_revision: reg_rev,
                summary: "Legacy draft without proof".to_string(),
                tasks: tasks.clone(),
            })
            .expect_err("legacy save_draft without proof must reject global revision drift");
        assert_eq!(legacy_err.code(), "profile_revision_mismatch");

        // Tampered proof is rejected before mutating PlanStore.
        let mut tampered_proof = proof.clone();
        tampered_proof.dependency_digest = "0".repeat(64);
        let tampered_err = wf
            .save_draft_with_scoped_proof(
                SavePlanDraft {
                    command_key: "cmd-tampered-proof".to_string(),
                    plan_id: Some("plan-tampered-proof".to_string()),
                    expected_revision: 0,
                    profile_id: "default-profile".to_string(),
                    profile_revision: reg_rev,
                    summary: "Tampered proof draft".to_string(),
                    tasks: tasks.clone(),
                },
                Some(tampered_proof),
            )
            .expect_err("tampered proof must be rejected");
        assert_eq!(tampered_err.code(), "invalid_input");

        // With a valid scoped proof, saving against original provenance `reg_rev` succeeds despite
        // unrelated profile deletions/upserts, and preserves `profile_revision == reg_rev`.
        let draft = wf
            .save_draft_with_scoped_proof(
                SavePlanDraft {
                    command_key: "cmd-scoped-v1".to_string(),
                    plan_id: Some("plan-scoped-v1".to_string()),
                    expected_revision: 0,
                    profile_id: "default-profile".to_string(),
                    profile_revision: reg_rev,
                    summary: "Scoped proof draft summary".to_string(),
                    tasks: tasks.clone(),
                },
                Some(proof.clone()),
            )
            .expect("save_draft_with_scoped_proof succeeds after unrelated profile changes");
        assert_eq!(draft.profile_revision, reg_rev);
        let expected_digest = draft.plan_digest.clone().expect("compiled plan_digest");

        // Delete `unused-profile` between draft save and publish; `get_plan`, `list_plans`, and `publish`
        // all succeed and preserve `profile_revision == reg_rev` and `expected_digest`.
        let s3 = registry
            .apply(
                s2.revision,
                RegistryChange::DeleteProfile {
                    profile_id: "unused-profile".to_string(),
                },
            )
            .expect("delete unused-profile before publish");
        assert_eq!(s3.revision, reg_rev + 3);

        let draft_page = wf
            .get_plan("plan-scoped-v1", Some(1), None, None)
            .expect("get_plan on scoped draft");
        assert_eq!(
            draft_page.header.plan_digest.as_deref(),
            Some(expected_digest.as_str())
        );

        let published = wf
            .publish("plan-scoped-v1", 1)
            .expect("publish succeeds with verified scoped proof after unrelated registry changes");
        assert_eq!(published.header.status, PlanStatus::Published);
        assert_eq!(published.header.profile_revision, reg_rev);
        assert_eq!(
            published.header.plan_digest.as_deref(),
            Some(expected_digest.as_str())
        );

        let pub_page = wf
            .get_plan("plan-scoped-v1", Some(1), None, None)
            .expect("get_plan on published scoped plan");
        assert_eq!(
            pub_page.header.plan_digest.as_deref(),
            Some(expected_digest.as_str())
        );
        let readonly_summary = ScopedWorkflow::read_plan_summary_readonly_at(
            registry.config_dir(),
            plans.dir(),
            "binding-1",
            "plan-scoped-v1",
            1,
        )
        .expect("read_plan_summary_readonly_at on published scoped plan");
        assert_eq!(
            readonly_summary.plan_digest.as_deref(),
            Some(expected_digest.as_str())
        );

        // 2. Save a second draft (`plan-scoped-drift`) with `proof`, then mutate a selected tool dependency
        // (`agy` enabled -> false) before publishing: `publish` must reject with `stale_revision`
        // and leave the draft unpublished.
        wf.save_draft_with_scoped_proof(
            SavePlanDraft {
                command_key: "cmd-scoped-drift".to_string(),
                plan_id: Some("plan-scoped-drift".to_string()),
                expected_revision: 0,
                profile_id: "default-profile".to_string(),
                profile_revision: reg_rev,
                summary: "Draft before selected tool change".to_string(),
                tasks,
            },
            Some(proof),
        )
        .expect("save second scoped draft");

        registry
            .apply(
                s3.revision,
                RegistryChange::UpsertTool {
                    tool: sample_tool("agy", ToolAdapter::Antigravity, false),
                },
            )
            .expect("disable selected agy tool");

        let drift_pub_err = wf
            .publish("plan-scoped-drift", 1)
            .expect_err("publish must fail when selected profile tool dependency changed");
        assert_eq!(drift_pub_err.code(), "stale_revision");
        assert_eq!(
            plans
                .latest_revision("plan-scoped-drift")
                .expect("latest")
                .expect("exists")
                .status,
            PlanStatus::Draft
        );
    }
}
