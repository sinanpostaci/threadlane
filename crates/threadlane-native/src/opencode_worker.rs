//! Explicit OpenCode worker pilot, using the existing authority and guarded Worker service.

use std::error::Error;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use clap::{Args, Parser, Subcommand};
use rmcp::handler::server::{router::tool::ToolRouter, wrapper::Parameters};
use rmcp::model::{CallToolResult, ErrorData, ServerCapabilities, ServerConfig};
use rmcp::service::{RequestContext, RoleServer};
use rmcp::{tool, tool_handler, tool_router, ServerHandler, ServiceExt};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use threadlane::external_clients::{OpenCodeAdapter, OpenCodeScope, VerifiedOpenCodeScope};
use threadlane_authority::{
    ApprovalRecord, AuthorityStore, OperatorApprovalIntentV2, OperatorApprovalPreview,
};
use threadlane_host::{ApprovedHostClient, TaskStateSnapshot};

use crate::approved_mcp::{
    open_host_stores_with_known_dirs, ApprovedAckEventsParams, ApprovedPullEventsParams,
    CancelApprovedTaskParams,
};
use crate::backlog_worker::{
    WorkerBacklogCompleteParams, WorkerBacklogError, WorkerBacklogRejectParams,
    WorkerBacklogResultParams, WorkerBacklogService, WorkerBacklogStartParams,
};
use crate::dispatch_guard::{
    with_guarded_external_dispatch_until, ExternalDispatchAdmission, GuardedDispatchError,
};
use crate::fs_safety::{read_private_file_bounded, write_private_file_atomic};
use crate::host_launcher::{
    ApprovedHostLauncher, ApprovedHostLauncherPolicy, ManagedHostNoticeRequest,
};
use crate::open_workflow_stores;

const INPUT_LIMIT: usize = 1024 * 1024;

#[derive(Debug, Args)]
struct Stores {
    #[arg(long)]
    registry_dir: PathBuf,
    #[arg(long)]
    plans_dir: PathBuf,
    #[arg(long)]
    authority_dir: PathBuf,
    #[arg(long)]
    sessions_dir: PathBuf,
}

#[derive(Debug, Args)]
struct LocalSession {
    #[arg(long)]
    server_pid: u32,
    #[arg(long)]
    session: String,
}

/// Command line for the explicit native OpenCode Worker prototype.
#[derive(Debug, Parser)]
#[command(version, about = "Opt-in OpenCode Worker pilot")]
pub struct OpenCodeWorkerCli {
    #[command(flatten)]
    scope: OpenCodeScope,
    #[command(flatten)]
    stores: Stores,
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Verify the exact enrolled scope for the local operator.
    Owner {
        #[command(flatten)]
        target: LocalSession,
    },
    /// Preview one published task for human approval and write a private receipt.
    Prepare {
        #[command(flatten)]
        target: LocalSession,
        #[arg(long)]
        intent: PathBuf,
        #[arg(long)]
        preview_dir: PathBuf,
    },
    /// Record the unchanged private preview after exact external-session approval.
    Record {
        #[command(flatten)]
        target: LocalSession,
        #[arg(long)]
        preview: PathBuf,
        #[arg(long)]
        confirm_subject: String,
        #[arg(long)]
        operator_approved: bool,
    },
    /// Start a separate stdio MCP server for explicitly approved Worker operations.
    Mcp {
        #[arg(long)]
        host_executable: PathBuf,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PreviewFile {
    scope: serde_json::Value,
    preview: OperatorApprovalPreview,
}

/// Runs the explicit prototype CLI. Only its operator-only Record command can write approval.
pub async fn run(cli: OpenCodeWorkerCli) -> Result<(), Box<dyn Error>> {
    let state_dir = cli.scope.state_dir().to_owned();
    if let Command::Owner { target } = cli.command {
        let adapter = OpenCodeAdapter::from_local_operator(cli.scope, target.server_pid)?;
        let scope = adapter.resolve_enrolled_session(&target.session).await?;
        println!("{}", serde_json::to_string(&scope)?);
        return Ok(());
    }
    let workflow =
        open_workflow_stores(Some(&cli.stores.registry_dir), Some(&cli.stores.plans_dir))?
            .ok_or("missing workflow stores")?;
    let (authority, sessions) = open_host_stores_with_known_dirs(
        Some(&cli.stores.authority_dir),
        Some(&cli.stores.sessions_dir),
        Some(&workflow),
        &[("state_dir", &state_dir)],
    )?
    .ok_or("missing authority or host sessions")?;

    match cli.command {
        Command::Owner { .. } => unreachable!(),
        Command::Prepare {
            target,
            intent,
            preview_dir,
        } => {
            let adapter = OpenCodeAdapter::from_local_operator(cli.scope, target.server_pid)?;
            let scope = adapter.resolve_enrolled_session(&target.session).await?;
            let intent: OperatorApprovalIntentV2 =
                read_record(&intent, "OpenCode approval intent")?;
            verify_owner(
                &scope,
                &intent.intent.binding_id,
                &intent.intent.thread_uuid,
                &intent.intent.repository_path,
                intent.intent.approved_task_ids.len(),
                intent.intent.max_parallel,
            )?;
            let preview = authority.prepare_for_operator_v2(intent)?;
            verify_root_worker(&preview)?;
            let current = adapter.resolve_enrolled_session(&target.session).await?;
            if current != scope {
                return Err("OpenCode session identity changed before preview".into());
            }
            let file = PreviewFile {
                scope: serde_json::to_value(&scope)?,
                preview,
            };
            let path = write_private_file_atomic(
                &preview_dir,
                "opencode-preview.json",
                &serde_json::to_vec(&file)?,
                "OpenCode preview",
            )?;
            println!(
                "{}",
                json!({"preview_path": path, "subject_digest": file.preview.subject_digest})
            );
        }
        Command::Record {
            target,
            preview,
            confirm_subject,
            operator_approved,
        } => {
            if !operator_approved {
                return Err(
                    "--operator-approved requires explicit approval of this exact preview".into(),
                );
            }
            let file: PreviewFile = read_record(&preview, "OpenCode approval preview")?;
            if file.preview.subject_digest != confirm_subject {
                return Err("confirmed subject does not match the preview".into());
            }
            let adapter = OpenCodeAdapter::from_local_operator(cli.scope, target.server_pid)?;
            let scope = adapter.resolve_enrolled_session(&target.session).await?;
            if file.scope != serde_json::to_value(&scope)? {
                return Err("approval preview belongs to another OpenCode scope".into());
            }
            let request = file.preview.to_request_v2()?;
            verify_owner(
                &scope,
                &request.request.binding_id,
                &request.request.thread_uuid,
                &request.request.repository_path,
                request.request.approved_task_ids.len(),
                request.request.max_parallel,
            )?;
            let checked = authority.preview_for_operator_v2(request.clone())?;
            verify_root_worker(&checked)?;
            if checked != file.preview
                || adapter.resolve_enrolled_session(&target.session).await? != scope
            {
                return Err("OpenCode scope or authority preview changed before recording".into());
            }
            let recorded = authority.approve_confirmed_v2(request, &confirm_subject)?;
            println!("{}", serde_json::to_string(&recorded)?);
        }
        Command::Mcp { host_executable } => {
            let adapter = OpenCodeAdapter::from_mcp_parent(cli.scope)?;
            let launcher = Arc::new(ApprovedHostLauncher::for_external_client(
                ApprovedHostLauncherPolicy::new(host_executable)?,
            ));
            let service = WorkerBacklogService::new(
                &state_dir,
                authority.clone(),
                sessions.clone(),
                Some(launcher.clone()),
            )
            .map_err(|error| std::io::Error::other(error.message()))?;
            let server = WorkerMcp {
                adapter,
                service,
                authority,
                sessions,
                launcher,
                tools: WorkerMcp::tool_router(),
            };
            server
                .serve(rmcp::transport::stdio())
                .await?
                .waiting()
                .await?;
        }
    }
    Ok(())
}

fn read_record<T: serde::de::DeserializeOwned>(
    path: &Path,
    label: &str,
) -> Result<T, Box<dyn Error>> {
    let bytes = read_private_file_bounded(path, INPUT_LIMIT, label)?
        .ok_or("private input file is missing")?;
    Ok(serde_json::from_slice(&bytes)?)
}

fn verify_owner(
    scope: &VerifiedOpenCodeScope,
    binding: &str,
    owner: &str,
    repository: &Path,
    tasks: usize,
    parallel: usize,
) -> Result<(), &'static str> {
    if binding != scope.binding_id()
        || owner != scope.authority_owner()
        || repository != Path::new(&scope.key().project)
        || tasks != 1
        || parallel != 1
    {
        return Err("approval must match the verified OpenCode scope, with one approved task and one Worker");
    }
    Ok(())
}

fn verify_root_worker(preview: &OperatorApprovalPreview) -> Result<(), &'static str> {
    if matches!(preview.tasks.as_slice(), [task] if task.is_frozen_headless_worker() && task.depends_on.is_empty())
    {
        Ok(())
    } else {
        Err("the OpenCode pilot requires one root headless Worker task")
    }
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct DeliveryParams {
    approval_id: String,
    task_id: String,
}

struct WorkerMcp {
    adapter: OpenCodeAdapter,
    service: WorkerBacklogService,
    authority: Arc<AuthorityStore>,
    sessions: PathBuf,
    launcher: Arc<ApprovedHostLauncher>,
    tools: ToolRouter<Self>,
}

impl WorkerMcp {
    async fn scope(
        &self,
        context: &RequestContext<RoleServer>,
    ) -> Result<VerifiedOpenCodeScope, ErrorData> {
        self.adapter.resolve_mcp_call(&context.meta).await
    }

    fn authority(
        &self,
        scope: &VerifiedOpenCodeScope,
        approval_id: &str,
    ) -> Result<ApprovalRecord, ErrorData> {
        let record = self.authority.get_for_operator(approval_id).map_err(|_| {
            ErrorData::invalid_params("approved record unavailable for this scope", None)
        })?;
        verify_owner(
            scope,
            &record.binding_id,
            &record.thread_uuid,
            &record.repository_path,
            record.approved_task_ids.len(),
            record.max_parallel,
        )
        .map_err(|err| ErrorData::invalid_params(err, None))?;
        Ok(record)
    }

    fn host(
        &self,
        scope: &VerifiedOpenCodeScope,
        approval_id: &str,
    ) -> Result<ApprovedHostClient, ErrorData> {
        self.authority(scope, approval_id)?;
        ApprovedHostClient::new(
            self.authority.clone(),
            &self.sessions,
            scope.binding_id(),
            scope.authority_owner(),
        )
        .map_err(|_| ErrorData::internal_error("approved host client unavailable", None))
    }

    fn recheck(&self) -> impl Fn() -> Result<(), WorkerBacklogError> + Send + Sync + 'static {
        let adapter = self.adapter.clone();
        move || {
            adapter.recheck_local_process().map_err(|_| {
                WorkerBacklogError::new(
                    "external_identity_unavailable",
                    "OpenCode's selected local server identity changed",
                )
            })
        }
    }
}

#[tool_router]
impl WorkerMcp {
    #[tool(
        description = "Start one exact, already-approved Worker item in the verified OpenCode chat."
    )]
    async fn backlog_worker_start(
        &self,
        Parameters(params): Parameters<WorkerBacklogStartParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let scope = self.scope(&context).await?;
        let record = self.authority(&scope, &params.approval_id)?;
        let admission = ExternalDispatchAdmission::from_opencode(
            self.authority.plans().dir(),
            &scope,
            &record.approval_id,
            &params.task_id,
        );
        let deadline = Some(Instant::now() + self.launcher.policy().startup_timeout());
        let recheck = self.recheck();
        let outcome =
            with_guarded_external_dispatch_until(&self.authority, &admission, deadline, || async {
                self.service
                    .start(
                        scope.binding_id(),
                        scope.authority_owner(),
                        params,
                        deadline,
                        ManagedHostNoticeRequest::NotRequested,
                        move || {
                            recheck().map_err(|error| {
                                CallToolResult::structured_error(json!({
                                    "error": {"code": error.code(), "message": error.message()}
                                }))
                            })
                        },
                        |()| Ok(()),
                        self.recheck(),
                        Some(&admission),
                    )
                    .await
                    .map_err(|error| {
                        GuardedDispatchError::pre_effect(error.code(), error.message())
                    })
            })
            .await
            .map_err(|err| match err {
                GuardedDispatchError::PreEffect { code, message } => {
                    ErrorData::internal_error(message, Some(json!({"code": code})))
                }
                GuardedDispatchError::Host(err) => host_error(err),
            })?;
        output(&scope, outcome)
    }

    #[tool(
        description = "Reconcile only the original Worker execution in the verified OpenCode chat."
    )]
    async fn backlog_worker_result(
        &self,
        Parameters(params): Parameters<WorkerBacklogResultParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let scope = self.scope(&context).await?;
        let outcome = self
            .service
            .result(
                scope.binding_id(),
                scope.authority_owner(),
                params,
                self.recheck(),
            )
            .await
            .map_err(worker_error)?;
        output(&scope, outcome)
    }

    #[tool(
        description = "Read this exact approved task's current status, revision and physical checkout location.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn approved_task(
        &self,
        Parameters(params): Parameters<DeliveryParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let scope = self.scope(&context).await?;
        let host = self.host(&scope, &params.approval_id)?;
        let task = host
            .get_task_live_or_stopped(&params.approval_id, &params.task_id)
            .await
            .map_err(host_error)?;
        task_output(&scope, task)
    }

    #[tool(
        description = "Inspect physical delivery for an exact approval and task in the verified OpenCode chat.",
        annotations(
            read_only_hint = true,
            destructive_hint = false,
            idempotent_hint = true,
            open_world_hint = false
        )
    )]
    async fn approved_delivery(
        &self,
        Parameters(params): Parameters<DeliveryParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let scope = self.scope(&context).await?;
        let host = self.host(&scope, &params.approval_id)?;
        let delivery = host
            .inspect_task_delivery(&params.approval_id, &params.task_id)
            .await
            .map_err(host_error)?;
        output(&scope, delivery)
    }

    #[tool(
        description = "After independent semantic acceptance, record Done for the exact successful execution and delivery digests."
    )]
    async fn backlog_worker_complete(
        &self,
        Parameters(params): Parameters<WorkerBacklogCompleteParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let scope = self.scope(&context).await?;
        let outcome = self
            .service
            .complete(
                scope.binding_id(),
                scope.authority_owner(),
                params,
                self.recheck(),
            )
            .await
            .map_err(worker_error)?;
        output(&scope, outcome)
    }

    #[tool(
        description = "Record rejection of the exact independently inspected Worker result without starting another attempt."
    )]
    async fn backlog_worker_reject(
        &self,
        Parameters(params): Parameters<WorkerBacklogRejectParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let scope = self.scope(&context).await?;
        let outcome = self
            .service
            .reject(
                scope.binding_id(),
                scope.authority_owner(),
                params,
                self.recheck(),
            )
            .await
            .map_err(worker_error)?;
        output(&scope, outcome)
    }

    #[tool(
        description = "Pull a bounded batch for this chat's exact approved host. Read the original result if no notice was delivered."
    )]
    async fn approved_pull_events(
        &self,
        Parameters(params): Parameters<ApprovedPullEventsParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let scope = self.scope(&context).await?;
        let host = self.host(&scope, &params.approval_id)?;
        let batch = host
            .pull_events(&params.approval_id, params.after_seq, params.limit)
            .await
            .map_err(host_error)?;
        output(&scope, batch)
    }

    #[tool(
        description = "Acknowledge only an exact batch returned for this chat and approval. ACK grants no acceptance."
    )]
    async fn approved_ack_events(
        &self,
        Parameters(params): Parameters<ApprovedAckEventsParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let scope = self.scope(&context).await?;
        let host = self.host(&scope, &params.approval_id)?;
        let ack = host
            .ack_events(&params.approval_id, params.batch_id)
            .await
            .map_err(host_error)?;
        output(&scope, ack)
    }

    #[tool(
        description = "Cancel the exact running Worker at its current task revision in the verified OpenCode chat."
    )]
    async fn approved_cancel_task(
        &self,
        Parameters(params): Parameters<CancelApprovedTaskParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let scope = self.scope(&context).await?;
        let host = self.host(&scope, &params.approval_id)?;
        let outcome = host
            .cancel_task(
                &params.approval_id,
                &params.task_id,
                params.expected_revision,
                params.reason,
            )
            .await
            .map_err(host_error)?;
        task_output(&scope, outcome)
    }
}

#[tool_handler(router = self.tools)]
impl ServerHandler for WorkerMcp {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_instructions("OpenCode Worker pilot. Use only an exact human-confirmed approval and item. Start once. Pull and acknowledge returned events explicitly. Check the original result and physical and semantic delivery independently before Done. This surface does not wake or focus an OpenCode conversation.")
    }
}

fn task_output(
    scope: &VerifiedOpenCodeScope,
    snapshot: TaskStateSnapshot,
) -> Result<CallToolResult, ErrorData> {
    output(
        scope,
        json!({
            "approval_id": snapshot.approval_id,
            "task_id": snapshot.task_id,
            "status": snapshot.status,
            "run_id": snapshot.run_id,
            "worker_id": snapshot.worker_id,
            "worker": snapshot.worker,
        }),
    )
}

fn output<T: Serialize>(
    scope: &VerifiedOpenCodeScope,
    value: T,
) -> Result<CallToolResult, ErrorData> {
    let mut value = serde_json::to_value(value)
        .map_err(|_| ErrorData::internal_error("could not encode result", None))?;
    if let Some(object) = value.as_object_mut() {
        object.remove("thread_uuid");
        if let Some(delivery) = object.get_mut("delivery").and_then(Value::as_object_mut) {
            delivery.remove("thread_uuid");
        }
    }
    Ok(CallToolResult::structured(json!({
        "scope": scope.key(), "binding_id": scope.binding_id(), "untrusted_data": true, "data": value
    })))
}

fn worker_error(error: WorkerBacklogError) -> ErrorData {
    ErrorData::internal_error(error.message(), Some(json!({"code": error.code()})))
}

fn host_error(error: threadlane_host::HostError) -> ErrorData {
    let (code, message) = crate::approved_mcp::map_host_error_to_mcp(&error);
    ErrorData::internal_error(message, Some(json!({"code": code})))
}
