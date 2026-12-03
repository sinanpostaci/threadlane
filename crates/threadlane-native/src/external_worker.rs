//! Guarded Worker operations for explicitly selected, independently verified external clients.

use std::error::Error;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use clap::{Args, Subcommand};
use rmcp::handler::server::{router::tool::ToolRouter, wrapper::Parameters};
use rmcp::model::{CallToolResult, ErrorData, ServerCapabilities, ServerConfig};
use rmcp::service::{RequestContext, RoleServer};
use rmcp::{tool, tool_handler, tool_router, ServerHandler, ServiceExt};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use threadlane::external_clients::{
    AntigravityAdapter, AntigravityScope, OpenCodeAdapter, OpenCodeScope, VerifiedAntigravityScope,
    VerifiedOpenCodeScope,
};
use threadlane::mcp::NATIVE_CHAT_PROJECT_POLICY;
use threadlane_authority::{
    ApprovalRecord, AuthorityStore, OperatorApprovalIntentV2, OperatorApprovalPreview,
};
use threadlane_host::{
    ApprovedHostClient, ApprovedHostEffectFence, ApprovedHostEffectGuard, HostError,
    TaskStateSnapshot,
};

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
const OPENCODE_WORKER_INSTRUCTIONS: &str =
    "OpenCode Worker pilot. Use only an exact human-confirmed approval and item. Start once. Pull and acknowledge returned events explicitly. Check the original result and physical and semantic delivery independently before Done. This surface does not wake or focus an OpenCode conversation.";
const ANTIGRAVITY_WORKER_INSTRUCTIONS: &str =
    "Antigravity Desktop Worker pilot. Use only an exact human-confirmed approval and item in the verified conversation. Start once. Pull and acknowledge returned events explicitly. Check the original result and physical and semantic delivery independently before Done. There is no automatic wake-up or focus.";
const COMPLETION_REPORTING: &str = concat!(
    "When the original validated receipt confirms durable Done, give a short assistant message in this same chat in the user's language. ",
    "State Done, give the original backlog item and revision, and summarize only delivery facts in that receipt. ",
    "If a reply is lost, reconcile the original receipt in the verified chat. ",
    "If completion cannot be verified, say so. Keep raw receipts, private paths and logs out of the message. ",
    "Never repeat dispatch, event acknowledgement or completion just to display a message."
);

fn worker_mcp_server_config(client_instructions: &str) -> ServerConfig {
    ServerConfig::new(ServerCapabilities::builder().enable_tools().build()).with_instructions(
        format!("{client_instructions}\n\n{COMPLETION_REPORTING}\n\n{NATIVE_CHAT_PROJECT_POLICY}"),
    )
}

#[derive(Debug, Args)]
pub(crate) struct WorkerStores {
    #[arg(long)]
    registry_dir: PathBuf,
    #[arg(long)]
    plans_dir: PathBuf,
    #[arg(long)]
    authority_dir: PathBuf,
    #[arg(long)]
    sessions_dir: PathBuf,
}

impl WorkerStores {
    pub(crate) fn host_store_paths(&self) -> (&Path, &Path) {
        (&self.authority_dir, &self.sessions_dir)
    }

    fn open(&self, state_dir: &Path) -> Result<(Arc<AuthorityStore>, PathBuf), Box<dyn Error>> {
        let workflow = open_workflow_stores(Some(&self.registry_dir), Some(&self.plans_dir))?
            .ok_or("missing workflow stores")?;
        open_host_stores_with_known_dirs(
            Some(&self.authority_dir),
            Some(&self.sessions_dir),
            Some(&workflow),
            &[("state_dir", state_dir)],
        )?
        .ok_or_else(|| "missing authority or host sessions".into())
    }
}

#[derive(Debug, Subcommand)]
pub(crate) enum WorkerCommand<T: Args> {
    /// Verify the exact enrolled scope for the local operator.
    Owner {
        #[command(flatten)]
        target: T,
    },
    /// Preview one published task for human approval and write a private receipt.
    Prepare {
        #[command(flatten)]
        target: T,
        #[arg(long)]
        intent: PathBuf,
        #[arg(long)]
        preview_dir: PathBuf,
    },
    /// Record the unchanged private preview after exact external-session approval.
    Record {
        #[command(flatten)]
        target: T,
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

pub(crate) enum ClientConfig {
    OpenCode(OpenCodeScope),
    Antigravity(AntigravityScope),
}

impl ClientConfig {
    fn state_dir(&self) -> &Path {
        match self {
            Self::OpenCode(scope) => scope.state_dir(),
            Self::Antigravity(scope) => scope.state_dir(),
        }
    }

    fn local_operator(self, pid: u32) -> Result<ClientAdapter, threadlane::Error> {
        match self {
            Self::OpenCode(scope) => {
                OpenCodeAdapter::from_local_operator(scope, pid).map(ClientAdapter::OpenCode)
            }
            Self::Antigravity(scope) => {
                AntigravityAdapter::from_local_operator(scope, pid).map(ClientAdapter::Antigravity)
            }
        }
    }

    fn mcp_parent(self) -> Result<ClientAdapter, threadlane::Error> {
        match self {
            Self::OpenCode(scope) => {
                OpenCodeAdapter::from_mcp_parent(scope).map(ClientAdapter::OpenCode)
            }
            Self::Antigravity(scope) => {
                AntigravityAdapter::from_mcp_parent(scope).map(ClientAdapter::Antigravity)
            }
        }
    }
}

#[derive(Clone)]
enum ClientAdapter {
    OpenCode(OpenCodeAdapter),
    Antigravity(AntigravityAdapter),
}

// Operator owner/preview output preserves the client's existing scope shape.
#[derive(Clone, Serialize)]
#[serde(untagged)]
enum VerifiedScope {
    OpenCode(VerifiedOpenCodeScope),
    Antigravity(VerifiedAntigravityScope),
}

impl VerifiedScope {
    fn same_enrollment(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::OpenCode(scope), Self::OpenCode(current)) => scope == current,
            (Self::Antigravity(scope), Self::Antigravity(current)) => {
                scope.key() == current.key()
                    && scope.binding_id() == current.binding_id()
                    && scope.authority_owner() == current.authority_owner()
            }
            _ => false,
        }
    }

    fn binding_id(&self) -> &str {
        match self {
            Self::OpenCode(scope) => scope.binding_id(),
            Self::Antigravity(scope) => scope.binding_id(),
        }
    }

    fn authority_owner(&self) -> &str {
        match self {
            Self::OpenCode(scope) => scope.authority_owner(),
            Self::Antigravity(scope) => scope.authority_owner(),
        }
    }

    fn key(&self) -> Value {
        match self {
            Self::OpenCode(scope) => json!(scope.key()),
            Self::Antigravity(scope) => json!(scope.key()),
        }
    }

    fn project(&self) -> &Path {
        Path::new(match self {
            Self::OpenCode(scope) => &scope.key().project,
            Self::Antigravity(scope) => &scope.key().project,
        })
    }

    fn preview_name(&self) -> &'static str {
        match self {
            Self::OpenCode(_) => "opencode-preview.json",
            Self::Antigravity(_) => "antigravity-preview.json",
        }
    }
}

impl ClientAdapter {
    async fn resolved_session(&self, session: &str) -> Result<VerifiedScope, threadlane::Error> {
        match self {
            Self::OpenCode(adapter) => adapter
                .resolve_enrolled_session(session)
                .await
                .map(VerifiedScope::OpenCode),
            Self::Antigravity(adapter) => adapter
                .resolve_enrolled_session(session)
                .await
                .map(VerifiedScope::Antigravity),
        }
    }

    async fn resolved_call(
        &self,
        context: &RequestContext<RoleServer>,
    ) -> Result<VerifiedScope, ErrorData> {
        match self {
            Self::OpenCode(adapter) => adapter
                .resolve_mcp_call(&context.meta)
                .await
                .map(VerifiedScope::OpenCode),
            Self::Antigravity(adapter) => adapter
                .resolve_mcp_call(&context.meta)
                .await
                .map(VerifiedScope::Antigravity),
        }
    }

    fn recheck(&self, scope: &VerifiedScope) -> Result<(), WorkerBacklogError> {
        let verified = match (self, scope) {
            (Self::OpenCode(adapter), VerifiedScope::OpenCode(_)) => {
                adapter.recheck_local_process().is_ok()
            }
            (Self::Antigravity(adapter), VerifiedScope::Antigravity(scope)) => {
                adapter.recheck_scope(scope).is_ok()
            }
            _ => false,
        };
        if verified {
            Ok(())
        } else {
            Err(WorkerBacklogError::new(
                "external_identity_unavailable",
                "The verified external conversation identity changed",
            ))
        }
    }

    fn effect_fence(
        &self,
        scope: &VerifiedScope,
    ) -> Result<Option<ApprovedHostEffectFence>, HostError> {
        match (self, scope) {
            (Self::OpenCode(_), VerifiedScope::OpenCode(_)) => Ok(None),
            (Self::Antigravity(adapter), VerifiedScope::Antigravity(scope)) => {
                let adapter = adapter.clone();
                let scope = scope.clone();
                let host_scope = scope.host_effect_scope();
                Ok(Some(
                    ApprovedHostEffectFence::new(move || {
                        adapter
                            .lock_scope(&scope)
                            .map_err(|_| antigravity_scope_error())
                    })
                    .with_antigravity_scope(host_scope),
                ))
            }
            _ => Err(antigravity_scope_error()),
        }
    }

    fn dispatch_admission(
        &self,
        scope: &VerifiedScope,
        plans_dir: &Path,
        approval_id: &str,
        task_id: &str,
    ) -> Result<ExternalDispatchAdmission, ErrorData> {
        match scope {
            VerifiedScope::OpenCode(scope) => Ok(ExternalDispatchAdmission::from_opencode(
                plans_dir,
                scope,
                approval_id,
                task_id,
            )),
            VerifiedScope::Antigravity(verified) => {
                Ok(ExternalDispatchAdmission::from_antigravity(
                    plans_dir,
                    verified,
                    approval_id,
                    task_id,
                    self.effect_fence(scope)
                        .map_err(host_error)?
                        .ok_or_else(|| host_error(antigravity_scope_error()))?,
                ))
            }
        }
    }

    fn hold_effect_fence(
        &self,
        scope: &VerifiedScope,
    ) -> Result<Option<ApprovedHostEffectGuard>, HostError> {
        self.effect_fence(scope)?
            .as_ref()
            .map(ApprovedHostEffectFence::acquire)
            .transpose()
    }

    fn instructions(&self) -> &'static str {
        match self {
            Self::OpenCode(_) => OPENCODE_WORKER_INSTRUCTIONS,
            Self::Antigravity(_) => ANTIGRAVITY_WORKER_INSTRUCTIONS,
        }
    }
}

pub(crate) async fn run<T: Args>(
    config: ClientConfig,
    stores: WorkerStores,
    command: WorkerCommand<T>,
    operator_target: impl FnOnce(T) -> (u32, String),
) -> Result<(), Box<dyn Error>> {
    let state_dir = config.state_dir().to_owned();
    match command {
        WorkerCommand::Owner { target } => {
            let (pid, session) = operator_target(target);
            let adapter = config.local_operator(pid)?;
            let scope = adapter.resolved_session(&session).await?;
            let result = serde_json::to_string(&scope)?;
            let _effect = adapter.hold_effect_fence(&scope)?;
            println!("{result}");
        }
        WorkerCommand::Prepare {
            target,
            intent,
            preview_dir,
        } => {
            let (pid, session) = operator_target(target);
            let adapter = config.local_operator(pid)?;
            let scope = adapter.resolved_session(&session).await?;
            let intent: OperatorApprovalIntentV2 =
                read_record(&intent, "external client approval intent")?;
            verify_owner(
                &scope,
                &intent.intent.binding_id,
                &intent.intent.thread_uuid,
                &intent.intent.repository_path,
                intent.intent.approved_task_ids.len(),
                intent.intent.max_parallel,
            )?;
            let (authority, _) = stores.open(&state_dir)?;
            let preview = authority.prepare_for_operator_v2(intent)?;
            verify_root_worker(&preview)?;
            let current = adapter.resolved_session(&session).await?;
            if !scope.same_enrollment(&current) {
                return Err("External conversation identity changed before preview".into());
            }
            let file = PreviewFile {
                scope: serde_json::to_value(&scope)?,
                preview,
            };
            let _effect = adapter.hold_effect_fence(&scope)?;
            let path = write_private_file_atomic(
                &preview_dir,
                scope.preview_name(),
                &serde_json::to_vec(&file)?,
                "external client approval preview",
            )?;
            println!(
                "{}",
                json!({"preview_path": path, "subject_digest": file.preview.subject_digest})
            );
        }
        WorkerCommand::Record {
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
            let file: PreviewFile = read_record(&preview, "external client approval preview")?;
            if file.preview.subject_digest != confirm_subject {
                return Err("confirmed subject does not match the preview".into());
            }
            let (pid, session) = operator_target(target);
            let adapter = config.local_operator(pid)?;
            let scope = adapter.resolved_session(&session).await?;
            if file.scope != serde_json::to_value(&scope)? {
                return Err("approval preview belongs to another external client scope".into());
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
            let (authority, _) = stores.open(&state_dir)?;
            let checked = authority.preview_for_operator_v2(request.clone())?;
            verify_root_worker(&checked)?;
            if checked != file.preview
                || !scope.same_enrollment(&adapter.resolved_session(&session).await?)
            {
                return Err("External scope or authority preview changed before recording".into());
            }
            adapter.recheck(&scope).map_err(|err| err.message())?;
            let _effect = adapter.hold_effect_fence(&scope)?;
            let recorded = authority.approve_confirmed_v2(request, &confirm_subject)?;
            println!("{}", serde_json::to_string(&recorded)?);
        }
        WorkerCommand::Mcp { host_executable } => {
            let adapter = config.mcp_parent()?;
            let (authority, sessions) = stores.open(&state_dir)?;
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
    scope: &VerifiedScope,
    binding: &str,
    owner: &str,
    repository: &Path,
    tasks: usize,
    parallel: usize,
) -> Result<(), &'static str> {
    if binding != scope.binding_id()
        || owner != scope.authority_owner()
        || repository != scope.project()
        || tasks != 1
        || parallel != 1
    {
        return Err("approval must match the verified external scope, with one approved task and one Worker");
    }
    Ok(())
}

fn verify_root_worker(preview: &OperatorApprovalPreview) -> Result<(), &'static str> {
    if matches!(preview.tasks.as_slice(), [task] if task.is_frozen_headless_worker() && task.depends_on.is_empty())
    {
        Ok(())
    } else {
        Err("the external client pilot requires one root headless Worker task")
    }
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct DeliveryParams {
    approval_id: String,
    task_id: String,
}

struct WorkerMcp {
    adapter: ClientAdapter,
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
    ) -> Result<VerifiedScope, ErrorData> {
        self.adapter.resolved_call(context).await
    }

    fn authority(
        &self,
        scope: &VerifiedScope,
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
        scope: &VerifiedScope,
        approval_id: &str,
    ) -> Result<ApprovedHostClient, ErrorData> {
        self.authority(scope, approval_id)?;
        let client = ApprovedHostClient::new(
            self.authority.clone(),
            &self.sessions,
            scope.binding_id(),
            scope.authority_owner(),
        )
        .map_err(|_| ErrorData::internal_error("approved host client unavailable", None))?;
        Ok(
            match self.adapter.effect_fence(scope).map_err(host_error)? {
                Some(fence) => client.with_effect_fence(fence),
                None => client,
            },
        )
    }

    fn recheck(
        &self,
        scope: &VerifiedScope,
    ) -> impl Fn() -> Result<(), WorkerBacklogError> + Send + Sync + 'static {
        let adapter = self.adapter.clone();
        let scope = scope.clone();
        move || adapter.recheck(&scope)
    }

    fn task_output(
        &self,
        scope: &VerifiedScope,
        snapshot: TaskStateSnapshot,
        follows_effect: bool,
    ) -> Result<CallToolResult, ErrorData> {
        self.output(
            scope,
            json!({
                "approval_id": snapshot.approval_id,
                "task_id": snapshot.task_id,
                "status": snapshot.status,
                "run_id": snapshot.run_id,
                "worker_id": snapshot.worker_id,
                "worker": snapshot.worker,
            }),
            follows_effect,
        )
    }

    fn output<T: Serialize>(
        &self,
        scope: &VerifiedScope,
        value: T,
        follows_effect: bool,
    ) -> Result<CallToolResult, ErrorData> {
        let result = output(scope, value)?;
        // Serialize before the final authorization cut so a superseded call releases no data.
        let _effect = self.adapter.hold_effect_fence(scope).map_err(|error| {
            if follows_effect {
                ErrorData::internal_error(
                    "The submitted operation may have taken effect. Reconcile the original receipt through a verified scope before taking another action.",
                    Some(json!({"code": "external_effect_outcome_unknown"})),
                )
            } else {
                host_error(error)
            }
        })?;
        Ok(result)
    }
}

#[tool_router]
impl WorkerMcp {
    #[tool(description = "Start one exact, already-approved Worker item in the verified chat.")]
    async fn backlog_worker_start(
        &self,
        Parameters(params): Parameters<WorkerBacklogStartParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, ErrorData> {
        let scope = self.scope(&context).await?;
        let record = self.authority(&scope, &params.approval_id)?;
        let admission = self.adapter.dispatch_admission(
            &scope,
            self.authority.plans().dir(),
            &record.approval_id,
            &params.task_id,
        )?;
        let deadline = Some(Instant::now() + self.launcher.policy().startup_timeout());
        let recheck = self.recheck(&scope);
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
                        self.recheck(&scope),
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
        self.output(&scope, outcome, true)
    }

    #[tool(description = "Reconcile only the original Worker execution in the verified chat.")]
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
                self.recheck(&scope),
            )
            .await
            .map_err(worker_error)?;
        self.output(&scope, outcome, true)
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
        self.task_output(&scope, task, false)
    }

    #[tool(
        description = "Inspect physical delivery for an exact approval and task in the verified chat.",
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
        self.output(&scope, delivery, false)
    }

    #[tool(
        description = "After independent semantic acceptance, record Done for the exact successful execution and delivery digests. Use the original validated receipt to confirm Done in a short assistant message in this same chat. If completion cannot be verified, say so. Do not repeat completion just to display a message."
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
                self.recheck(&scope),
            )
            .await
            .map_err(worker_error)?;
        self.output(&scope, outcome, true)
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
                self.recheck(&scope),
            )
            .await
            .map_err(worker_error)?;
        self.output(&scope, outcome, true)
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
        self.output(&scope, batch, true)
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
        self.output(&scope, ack, true)
    }

    #[tool(
        description = "Cancel the exact running Worker at its current task revision in the verified chat."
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
        self.task_output(&scope, outcome, true)
    }
}

#[tool_handler(router = self.tools)]
impl ServerHandler for WorkerMcp {
    fn get_info(&self) -> ServerConfig {
        worker_mcp_server_config(self.adapter.instructions())
    }
}

fn output<T: Serialize>(scope: &VerifiedScope, value: T) -> Result<CallToolResult, ErrorData> {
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

fn antigravity_scope_error() -> HostError {
    HostError::Validation {
        field: "external_identity".to_owned(),
        reason: "The verified Antigravity conversation is no longer available for this effect"
            .to_owned(),
    }
}

fn host_error(error: threadlane_host::HostError) -> ErrorData {
    let (code, message) = crate::approved_mcp::map_host_error_to_mcp(&error);
    ErrorData::internal_error(message, Some(json!({"code": code})))
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;
    use rmcp::model::{ListToolsResult, PaginatedRequestParams};
    use std::time::Duration;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    // Use the Worker server's discovery metadata without opening external client stores.
    struct WorkerDiscoveryFixture(&'static str);

    impl ServerHandler for WorkerDiscoveryFixture {
        fn get_info(&self) -> ServerConfig {
            worker_mcp_server_config(self.0)
        }

        async fn list_tools(
            &self,
            _: Option<PaginatedRequestParams>,
            _: RequestContext<RoleServer>,
        ) -> Result<ListToolsResult, ErrorData> {
            Ok(ListToolsResult::with_all_items(
                WorkerMcp::tool_router().list_all(),
            ))
        }
    }

    #[test]
    fn external_worker_cli_contracts_use_separate_operator_selectors() {
        for (cli, pid_arg) in [
            (
                crate::antigravity_worker::AntigravityWorkerCli::command(),
                "app_pid",
            ),
            (
                crate::opencode_worker::OpenCodeWorkerCli::command(),
                "server_pid",
            ),
        ] {
            cli.clone().debug_assert();
            for subcommand in ["owner", "prepare", "record"] {
                let command = cli.find_subcommand(subcommand).unwrap();
                assert!(command.get_arguments().any(|arg| arg.get_id() == pid_arg));
                assert!(command.get_arguments().any(|arg| arg.get_id() == "session"));
            }
            assert_eq!(
                cli.find_subcommand("mcp")
                    .unwrap()
                    .get_arguments()
                    .map(|arg| arg.get_id().as_str())
                    .collect::<Vec<_>>(),
                ["host_executable"]
            );
        }
    }

    #[test]
    fn external_worker_mcp_exposes_only_scoped_worker_capabilities() {
        let mut names: Vec<_> = WorkerMcp::tool_router()
            .list_all()
            .into_iter()
            .map(|tool| tool.name)
            .collect();
        names.sort();
        assert_eq!(
            names,
            [
                "approved_ack_events",
                "approved_cancel_task",
                "approved_delivery",
                "approved_pull_events",
                "approved_task",
                "backlog_worker_complete",
                "backlog_worker_reject",
                "backlog_worker_result",
                "backlog_worker_start",
            ]
        );
    }

    #[tokio::test]
    async fn external_worker_handshakes_and_tool_discovery_guide_verified_completion() {
        for (client, client_instructions) in [
            ("OpenCode Worker pilot", OPENCODE_WORKER_INSTRUCTIONS),
            (
                "Antigravity Desktop Worker pilot",
                ANTIGRAVITY_WORKER_INSTRUCTIONS,
            ),
        ] {
            let (server, mut stream) = tokio::io::duplex(64 * 1024);
            let serving = tokio::spawn(async move {
                WorkerDiscoveryFixture(client_instructions)
                    .serve(tokio::io::split(server))
                    .await
                    .unwrap()
                    .waiting()
                    .await
                    .unwrap();
            });
            stream
                .write_all(
                    concat!(
                        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"fixture","version":"1"}}}"#,
                        "\n",
                        r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
                        "\n",
                        r#"{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}"#,
                        "\n",
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            let mut replies = BufReader::new(stream).lines();
            let [initialized, discovery]: [Value; 2] =
                tokio::time::timeout(Duration::from_secs(3), async {
                    let initialized = replies.next_line().await.unwrap().unwrap();
                    let discovery = replies.next_line().await.unwrap().unwrap();
                    [
                        serde_json::from_str(&initialized).unwrap(),
                        serde_json::from_str(&discovery).unwrap(),
                    ]
                })
                .await
                .unwrap();
            assert_eq!(initialized["id"], 1);
            let instructions = initialized["result"]["instructions"].as_str().unwrap();
            assert!(instructions.starts_with(client));
            assert!(instructions.ends_with(NATIVE_CHAT_PROJECT_POLICY));
            for required in [
                "original validated receipt confirms durable Done",
                "short assistant message in this same chat in the user's language",
                "original backlog item and revision",
                "summarize only delivery facts in that receipt",
                "If a reply is lost, reconcile the original receipt in the verified chat",
                "If completion cannot be verified, say so",
                "Keep raw receipts, private paths and logs out of the message",
                "Never repeat dispatch, event acknowledgement or completion just to display a message",
            ] {
                assert!(instructions.contains(required), "{client}: {required}");
            }
            assert_eq!(discovery["id"], 2);
            let complete = discovery["result"]["tools"]
                .as_array()
                .unwrap()
                .iter()
                .find(|tool| tool["name"] == "backlog_worker_complete")
                .unwrap();
            assert_completion_tool(complete, client);
            drop(replies);
            tokio::time::timeout(Duration::from_secs(3), serving)
                .await
                .unwrap()
                .unwrap();
        }
    }

    fn assert_completion_tool(tool: &Value, client: &str) {
        let description = tool["description"].as_str().unwrap();
        for required in [
            "After independent semantic acceptance",
            "original validated receipt to confirm Done",
            "short assistant message in this same chat",
            "If completion cannot be verified, say so",
            "Do not repeat completion just to display a message",
        ] {
            assert!(description.contains(required), "{client}: {required}");
        }
        let schema = &tool["inputSchema"];
        assert_eq!(schema["additionalProperties"], false);
        let fields = schema["properties"].as_object().unwrap();
        let required = schema["required"].as_array().unwrap();
        let expected = [
            "acceptance_evidence",
            "acceptance_note",
            "command_key",
            "execution_ref",
            "expected_delivery_digest",
            "expected_result_digest",
            "expected_revision",
            "item_id",
        ];
        assert_eq!(fields.len(), expected.len());
        assert_eq!(required.len(), expected.len());
        for field in expected {
            assert!(fields.contains_key(field), "{client}: {field}");
            assert!(
                required.iter().any(|value| value == field),
                "{client}: {field}"
            );
        }
    }
}
