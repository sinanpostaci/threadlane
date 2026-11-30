use std::fmt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use reqwest::Method;
use serde::de::DeserializeOwned;
use serde::Serialize;
use threadlane_core::{
    AckResult, ActivityPage, BacklogHistoryPage, BacklogItem, BacklogItemKind, BacklogItemPage,
    Binding, CoreError, EventBatch, EventKind, QuestionHistoryPage, RevisionHistoryPage, Run,
    RunListPage, WakeupNotice, WorkerSnapshot, MAX_ID_LEN,
};

use crate::descriptor::{read_and_validate_descriptor, validate_lazy_state_dir, RuntimeDescriptor};
use crate::error::{ApiError, Error, ErrorCode};
use crate::operator_backlog::{
    OperatorWorkerBacklogRequest, OperatorWorkerBacklogResponse, OPERATOR_WORKER_BACKLOG_PATH,
};
use crate::protocol::{
    BindingListResponse, ControlRuntimeInfoResponse, ControlRuntimeRetireRequest,
    ControlRuntimeRetireResponse, CreateBindingRequest, GetOrCreateBindingRequest,
    GetOrCreateBindingResponse, HostControlInfoRequest, HostControlStatusResponse,
    RearmHostWakeupRequest, RearmHostWakeupResponse, RetryWakeupRequest, ScopedRequest,
    ScopedResponse, StatusResponse, StopIdleHostRequest, WorkerPresenceSnapshot,
    CONTROL_RUNTIME_INFO_PATH, CONTROL_RUNTIME_RETIRE_PATH,
};

/// Maximum response body size accepted by [`SupervisorClient`] (2 MiB).
pub const MAX_CLIENT_RESPONSE_BYTES: usize = 2 * 1024 * 1024;

/// Default HTTP request timeout for local supervisor IPC.
pub const DEFAULT_CLIENT_TIMEOUT: Duration = Duration::from_secs(10);

/// Default TCP connect timeout for local supervisor IPC.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(3);

#[derive(Clone)]
enum DescriptorSource {
    StateDir(PathBuf),
    Fixed(RuntimeDescriptor),
}

/// Authenticated local HTTP client for communicating with the [`crate::Supervisor`].
///
/// Bypasses environment HTTP proxies, disables redirects, enforces timeouts and response
/// body limits, and validates descriptor security invariants before transmitting the bearer token.
#[derive(Clone)]
pub struct SupervisorClient {
    source: DescriptorSource,
    http: reqwest::Client,
}

impl fmt::Debug for SupervisorClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.source {
            DescriptorSource::StateDir(dir) => f
                .debug_struct("SupervisorClient")
                .field("state_dir", dir)
                .finish(),
            DescriptorSource::Fixed(desc) => f
                .debug_struct("SupervisorClient")
                .field("descriptor", desc)
                .finish(),
        }
    }
}

impl SupervisorClient {
    /// Creates a client backed by `<state_dir>/supervisor.json`.
    ///
    /// Validates `state_dir` and `supervisor.json` immediately and re-validates on each
    /// request so supervisor restarts are handled transparently.
    pub fn from_state_dir(state_dir: impl AsRef<Path>) -> Result<Self, Error> {
        let dir = state_dir.as_ref().to_path_buf();
        let _ = read_and_validate_descriptor(&dir)?;
        let http = build_http_client()?;
        Ok(Self {
            source: DescriptorSource::StateDir(dir),
            http,
        })
    }

    /// Creates a lazy client backed by `<state_dir>/supervisor.json` for the stdio MCP server.
    ///
    /// Validates static path safety and existing ancestor components immediately without
    /// requiring `state_dir` or `supervisor.json` to exist at startup. Every subsequent request
    /// resolves and fully validates `state_dir` and `supervisor.json` before transmitting the
    /// bearer token.
    pub fn from_state_dir_lazy(state_dir: impl AsRef<Path>) -> Result<Self, Error> {
        let dir = state_dir.as_ref().to_path_buf();
        let _ = validate_lazy_state_dir(&dir)?;
        let http = build_http_client()?;
        Ok(Self {
            source: DescriptorSource::StateDir(dir),
            http,
        })
    }

    /// Creates a client from an explicitly supplied [`RuntimeDescriptor`] after validating it.
    pub fn from_descriptor(descriptor: RuntimeDescriptor) -> Result<Self, Error> {
        descriptor.validate()?;
        let http = build_http_client()?;
        Ok(Self {
            source: DescriptorSource::Fixed(descriptor),
            http,
        })
    }

    /// Creates a [`ScopedClient`] restricted to a single `binding_id`.
    pub fn scoped(self, binding_id: impl Into<String>) -> Result<ScopedClient, Error> {
        let binding_id = validate_client_binding_id(&binding_id.into())?;
        Ok(ScopedClient {
            client: self,
            binding_id,
            #[cfg(target_os = "linux")]
            antigravity_scope: None,
        })
    }

    /// Returns the configured `state_dir` path when backed by a state directory.
    pub fn state_dir(&self) -> Option<&Path> {
        match &self.source {
            DescriptorSource::StateDir(dir) => Some(dir.as_path()),
            DescriptorSource::Fixed(_) => None,
        }
    }

    /// Creates a new trusted binding (CLI only).
    pub async fn create_binding(&self, thread_uuid: &str, label: &str) -> Result<Binding, Error> {
        let req = CreateBindingRequest {
            thread_uuid: thread_uuid.to_string(),
            label: label.to_string(),
        };
        self.send_json(Method::POST, "/v1/bindings", Some(&req))
            .await
    }

    /// Idempotently fetches an existing single trusted binding or creates a new one for a
    /// validated canonical native Codex `thread_uuid` and human-readable `label` (trusted local
    /// operator only; never exposed on [`ScopedClient`] or MCP).
    pub async fn get_or_create_binding(
        &self,
        thread_uuid: &str,
        label: &str,
    ) -> Result<GetOrCreateBindingResponse, Error> {
        let req = GetOrCreateBindingRequest {
            thread_uuid: thread_uuid.to_string(),
            label: label.to_string(),
        };
        self.send_json(Method::POST, "/v1/bindings/get-or-create", Some(&req))
            .await
    }

    #[cfg(target_os = "linux")]
    pub(crate) async fn opencode_conversation(
        &self,
        request: &crate::external_clients::OpenCodeBindingRequest,
    ) -> Result<crate::external_clients::OpenCodeBindingResponse, Error> {
        self.send_json(
            Method::POST,
            crate::external_clients::OPENCODE_BINDING_PATH,
            Some(request),
        )
        .await
    }

    #[cfg(target_os = "linux")]
    pub(crate) async fn antigravity_conversation(
        &self,
        request: &crate::external_clients::AntigravityBindingRequest,
    ) -> Result<crate::external_clients::AntigravityBindingResponse, Error> {
        self.send_json(
            Method::POST,
            crate::external_clients::ANTIGRAVITY_BINDING_PATH,
            Some(request),
        )
        .await
    }

    #[cfg(target_os = "linux")]
    pub(crate) async fn antigravity_worker_history(
        &self,
        request: &crate::external_clients::AntigravityWorkerHistoryRequest,
    ) -> Result<crate::external_clients::AntigravityWorkerHistoryResponse, Error> {
        self.send_json(
            Method::POST,
            crate::external_clients::ANTIGRAVITY_HISTORY_PATH,
            Some(request),
        )
        .await
    }

    #[cfg(target_os = "linux")]
    pub(crate) async fn antigravity_observation(
        &self,
        request: &crate::external_clients::AntigravityObservationRequest,
    ) -> Result<crate::external_clients::AntigravityObservationResponse, Error> {
        self.send_json(
            Method::POST,
            crate::external_clients::ANTIGRAVITY_OBSERVATION_PATH,
            Some(request),
        )
        .await
    }

    /// Executes one trusted-local operator Worker backlog storage/control operation.
    ///
    /// Uses the same private loopback descriptor/token trust as
    /// [`SupervisorClient::get_or_create_binding`]. Only the trusted native facade should
    /// resolve real approval, result, and delivery evidence before calling this method.
    /// This endpoint is not exposed on [`ScopedClient`], MCP, or CLI tool routes; it does
    /// not start a host, dispatch a provider, tick the core, or notify wake-ups.
    pub async fn worker_backlog_operator_attested(
        &self,
        request: &OperatorWorkerBacklogRequest,
    ) -> Result<OperatorWorkerBacklogResponse, Error> {
        self.send_json(Method::POST, OPERATOR_WORKER_BACKLOG_PATH, Some(request))
            .await
    }

    /// Alias for [`SupervisorClient::get_or_create_binding`].
    pub async fn ensure_binding(
        &self,
        thread_uuid: &str,
        label: &str,
    ) -> Result<GetOrCreateBindingResponse, Error> {
        self.get_or_create_binding(thread_uuid, label).await
    }

    /// Lists all configured bindings (CLI only).
    pub async fn list_bindings(&self) -> Result<Vec<Binding>, Error> {
        let resp: BindingListResponse = self
            .send_json::<(), _>(Method::GET, "/v1/bindings", None)
            .await?;
        Ok(resp.bindings)
    }

    /// Fetches metadata for a single `binding_id`.
    pub async fn get_binding(&self, binding_id: &str) -> Result<Binding, Error> {
        let clean_id = validate_client_binding_id(binding_id)?;
        let path = format!("/v1/bindings/{clean_id}");
        self.send_json::<(), _>(Method::GET, &path, None).await
    }

    /// Executes a [`ScopedRequest`] against `binding_id`.
    pub async fn execute_scoped(
        &self,
        binding_id: &str,
        request: &ScopedRequest,
    ) -> Result<ScopedResponse, Error> {
        let clean_id = validate_client_binding_id(binding_id)?;
        let path = format!("/v1/bindings/{clean_id}/command");
        self.send_json(Method::POST, &path, Some(request)).await
    }

    /// Fetches the compact [`StatusResponse`] for `binding_id`.
    pub async fn status(&self, binding_id: &str) -> Result<StatusResponse, Error> {
        let resp = self
            .execute_scoped(binding_id, &ScopedRequest::Status)
            .await?;
        resp.into_status()
            .ok_or_else(|| Error::Transport("unexpected response kind for status".to_string()))
    }

    /// Manually re-arms a `Failed` (or `Unknown` when `allow_unknown` is `true`) wake-up claim
    /// matching `expected_claim_id` on `binding_id` (trusted CLI only).
    pub async fn retry_wakeup(
        &self,
        binding_id: &str,
        expected_claim_id: &str,
        allow_unknown: bool,
    ) -> Result<WakeupNotice, Error> {
        let clean_id = validate_client_binding_id(binding_id)?;
        let req = RetryWakeupRequest {
            expected_claim_id: expected_claim_id.to_string(),
            allow_unknown,
        };
        let path = format!("/v1/bindings/{clean_id}/retry-wakeup");
        self.send_json(Method::POST, &path, Some(&req)).await
    }

    /// Queries owner-scoped host control status and idle counters from a host-control-enabled supervisor.
    pub async fn host_control_info(
        &self,
        request: &HostControlInfoRequest,
    ) -> Result<HostControlStatusResponse, Error> {
        self.send_json(Method::POST, "/v1/host-control/info", Some(request))
            .await
    }

    /// Requests an atomic owner-scoped idle stop on a host-control-enabled supervisor.
    pub async fn stop_idle_host(
        &self,
        request: &StopIdleHostRequest,
    ) -> Result<HostControlStatusResponse, Error> {
        self.send_json(Method::POST, "/v1/host-control/stop", Some(request))
            .await
    }

    /// Atomically verifies owner scope + `expected_instance_id` and re-arms a `Failed` wake-up
    /// claim matching `expected_claim_id` on the session binding (`allow_unknown = false`).
    pub async fn rearm_host_wakeup(
        &self,
        request: &RearmHostWakeupRequest,
    ) -> Result<RearmHostWakeupResponse, Error> {
        self.send_json(Method::POST, "/v1/host-control/rearm-wakeup", Some(request))
            .await
    }

    /// Fetches bounded authenticated identity, role, lifecycle state, and operation capabilities
    /// from a live control-plane supervisor.
    ///
    /// A legacy supervisor without this endpoint returns a structured `invalid_request`
    /// `endpoint not found` error; callers must treat that as an unsupported legacy runtime rather
    /// than proof of scoped-operation compatibility.
    pub async fn control_runtime_info(&self) -> Result<ControlRuntimeInfoResponse, Error> {
        self.send_json::<(), _>(Method::GET, CONTROL_RUNTIME_INFO_PATH, None)
            .await
    }

    /// Requests atomic idle retirement of the exact live baseline control runtime identified by
    /// `expected_protocol_version`, `expected_instance_id`, and `expected_pid`.
    ///
    /// The supervisor re-verifies the exact instance under the same Core mutex and busy latch used
    /// by approved host idle-stop. This method never sends a signal and never starts a replacement.
    pub async fn retire_idle_control_runtime(
        &self,
        request: &ControlRuntimeRetireRequest,
    ) -> Result<ControlRuntimeRetireResponse, Error> {
        self.send_json(Method::POST, CONTROL_RUNTIME_RETIRE_PATH, Some(request))
            .await
    }

    fn resolve_descriptor(&self) -> Result<RuntimeDescriptor, Error> {
        match &self.source {
            DescriptorSource::StateDir(dir) => read_and_validate_descriptor(dir),
            DescriptorSource::Fixed(desc) => {
                desc.validate()?;
                Ok(desc.clone())
            }
        }
    }

    async fn send_json<Req, Resp>(
        &self,
        method: Method,
        path: &str,
        body: Option<&Req>,
    ) -> Result<Resp, Error>
    where
        Req: Serialize + ?Sized,
        Resp: DeserializeOwned,
    {
        let descriptor = self.resolve_descriptor()?;
        let base_url = descriptor.base_url()?;
        let url = format!("{base_url}{path}");

        let mut req_builder = self.http.request(method, &url).header(
            reqwest::header::AUTHORIZATION,
            format!("Bearer {}", descriptor.token.as_str()),
        );

        if let Some(payload) = body {
            req_builder = req_builder.json(payload);
        }

        let mut response = req_builder
            .send()
            .await
            .map_err(|err| Error::Transport(sanitize_reqwest_error(&err)))?;

        if let Some(content_len) = response.content_length() {
            if content_len > MAX_CLIENT_RESPONSE_BYTES as u64 {
                return Err(Error::Transport(format!(
                    "response content-length {content_len} exceeds limit of {MAX_CLIENT_RESPONSE_BYTES} bytes"
                )));
            }
        }

        let status = response.status();
        let initial_cap = response
            .content_length()
            .and_then(|len| usize::try_from(len).ok())
            .unwrap_or(1024)
            .min(64 * 1024);
        let mut bytes = Vec::with_capacity(initial_cap);
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|err| Error::Transport(sanitize_reqwest_error(&err)))?
        {
            if bytes.len().saturating_add(chunk.len()) > MAX_CLIENT_RESPONSE_BYTES {
                return Err(Error::Transport(format!(
                    "response body size exceeds limit of {MAX_CLIENT_RESPONSE_BYTES} bytes"
                )));
            }
            bytes.extend_from_slice(&chunk);
        }

        if !status.is_success() {
            if let Ok(api_err) = serde_json::from_slice::<ApiError>(&bytes) {
                return Err(Error::Remote(api_err));
            }
            if status == reqwest::StatusCode::NOT_FOUND {
                return Err(Error::Remote(ApiError::new(
                    ErrorCode::InvalidRequest,
                    "endpoint not found",
                )));
            }
            return Err(Error::Transport(format!(
                "supervisor returned HTTP {}",
                status.as_u16()
            )));
        }

        serde_json::from_slice::<Resp>(&bytes).map_err(Error::Json)
    }
}

/// Client restricted to a single pre-configured `binding_id` (used by the MCP server).
///
/// Does not expose `create_binding`, `list_bindings`, or cross-binding operations.
#[derive(Debug, Clone)]
pub struct ScopedClient {
    client: SupervisorClient,
    binding_id: String,
    #[cfg(target_os = "linux")]
    antigravity_scope: Option<crate::external_clients::AntigravityHostEffectScope>,
}

impl ScopedClient {
    /// Connects a [`ScopedClient`] for `binding_id` using `<state_dir>/supervisor.json`.
    pub fn from_state_dir(
        state_dir: impl AsRef<Path>,
        binding_id: impl Into<String>,
    ) -> Result<Self, Error> {
        let client = SupervisorClient::from_state_dir(state_dir)?;
        client.scoped(binding_id)
    }

    /// Creates a [`ScopedClient`] for `binding_id` with lazy `<state_dir>/supervisor.json`
    /// resolution for the stdio MCP server.
    ///
    /// Validates `binding_id` format and static `state_dir` path safety immediately without
    /// requiring the supervisor to be running during MCP discovery (`initialize` / `tools/list`).
    pub fn from_state_dir_lazy(
        state_dir: impl AsRef<Path>,
        binding_id: impl Into<String>,
    ) -> Result<Self, Error> {
        let client = SupervisorClient::from_state_dir_lazy(state_dir)?;
        client.scoped(binding_id)
    }

    /// Returns the fixed `binding_id` for this scoped client.
    pub fn binding_id(&self) -> &str {
        &self.binding_id
    }

    /// Returns the configured `state_dir` path when backed by a state directory.
    pub fn state_dir(&self) -> Option<&Path> {
        self.client.state_dir()
    }

    /// Carries the verified Antigravity origin to the approved host's mutation turn.
    #[cfg(target_os = "linux")]
    pub fn with_antigravity_scope(
        mut self,
        scope: crate::external_clients::AntigravityHostEffectScope,
    ) -> Self {
        self.antigravity_scope = Some(scope);
        self
    }

    /// Executes a [`ScopedRequest`] on the fixed binding.
    pub async fn execute(&self, request: &ScopedRequest) -> Result<ScopedResponse, Error> {
        #[cfg(target_os = "linux")]
        if let Some(scope) = &self.antigravity_scope {
            if request.is_mutating() {
                let command = crate::protocol::AntigravityHostCommand {
                    scope: scope.clone(),
                    request: request.clone(),
                };
                let path = format!("/v1/bindings/{}/antigravity-command", self.binding_id);
                return self
                    .client
                    .send_json(Method::POST, &path, Some(&command))
                    .await;
            }
        }
        self.client.execute_scoped(&self.binding_id, request).await
    }

    /// Fetches compact status for the fixed binding.
    pub async fn status(&self) -> Result<StatusResponse, Error> {
        self.client.status(&self.binding_id).await
    }

    /// Fetches a constant-size current snapshot for `run_id` within the fixed binding.
    pub async fn get_run(&self, run_id: String) -> Result<Run, Error> {
        let resp = self.execute(&ScopedRequest::GetRun { run_id }).await?;
        resp.into_run()
            .ok_or_else(|| Error::Transport("unexpected response kind for get_run".to_string()))
    }

    /// Fetches a bounded keyset-paginated page of runs within the fixed binding.
    pub async fn list_runs(
        &self,
        cursor: Option<String>,
        limit: Option<usize>,
    ) -> Result<RunListPage, Error> {
        let resp = self
            .execute(&ScopedRequest::ListRuns { cursor, limit })
            .await?;
        resp.into_run_list()
            .ok_or_else(|| Error::Transport("unexpected response kind for list_runs".to_string()))
    }

    /// Fetches a bounded keyset-paginated page of revision history for `run_id` within the fixed binding.
    pub async fn list_run_revisions(
        &self,
        run_id: String,
        cursor: Option<String>,
        limit: Option<usize>,
    ) -> Result<RevisionHistoryPage, Error> {
        let resp = self
            .execute(&ScopedRequest::ListRunRevisions {
                run_id,
                cursor,
                limit,
            })
            .await?;
        resp.into_revision_history().ok_or_else(|| {
            Error::Transport("unexpected response kind for list_run_revisions".to_string())
        })
    }

    /// Fetches a bounded keyset-paginated page of question history for `run_id` within the fixed binding.
    pub async fn list_run_questions(
        &self,
        run_id: String,
        cursor: Option<String>,
        limit: Option<usize>,
    ) -> Result<QuestionHistoryPage, Error> {
        let resp = self
            .execute(&ScopedRequest::ListRunQuestions {
                run_id,
                cursor,
                limit,
            })
            .await?;
        resp.into_question_history().ok_or_else(|| {
            Error::Transport("unexpected response kind for list_run_questions".to_string())
        })
    }

    /// Fetches a bounded read-only keyset-paginated [`ActivityPage`] of durable events within the fixed binding.
    ///
    /// Never modifies `delivered_seq`, `acked_seq`, `event_batches`, or `wakeups`.
    pub async fn list_activity(
        &self,
        after_seq: Option<u64>,
        cursor: Option<String>,
        limit: Option<usize>,
        run_id: Option<String>,
        kind: Option<EventKind>,
    ) -> Result<ActivityPage, Error> {
        let resp = self
            .execute(&ScopedRequest::ListActivity {
                after_seq,
                cursor,
                limit,
                run_id,
                kind,
            })
            .await?;
        resp.into_activity().ok_or_else(|| {
            Error::Transport("unexpected response kind for list_activity".to_string())
        })
    }

    /// Creates an ordinary backlog item within the fixed binding without starting execution.
    pub async fn create_backlog_item(
        &self,
        command_key: String,
        title: String,
        acceptance_condition: String,
        delivery_description: String,
        kind: BacklogItemKind,
    ) -> Result<BacklogItem, Error> {
        let resp = self
            .execute(&ScopedRequest::BacklogCreate {
                command_key,
                title,
                acceptance_condition,
                delivery_description,
                kind,
            })
            .await?;
        resp.into_backlog_item().ok_or_else(|| {
            Error::Transport("unexpected response kind for create_backlog_item".to_string())
        })
    }

    /// Fetches one ordinary backlog item within the fixed binding.
    pub async fn get_backlog_item(&self, item_id: String) -> Result<BacklogItem, Error> {
        let resp = self.execute(&ScopedRequest::BacklogGet { item_id }).await?;
        resp.into_backlog_item().ok_or_else(|| {
            Error::Transport("unexpected response kind for get_backlog_item".to_string())
        })
    }

    /// Lists a bounded keyset-paginated page of ordinary backlog items within the fixed binding.
    pub async fn list_backlog_items(
        &self,
        cursor: Option<String>,
        limit: Option<usize>,
    ) -> Result<BacklogItemPage, Error> {
        let resp = self
            .execute(&ScopedRequest::BacklogList { cursor, limit })
            .await?;
        resp.into_backlog_item_page().ok_or_else(|| {
            Error::Transport("unexpected response kind for list_backlog_items".to_string())
        })
    }

    /// Applies a revision-checked edit to an ordinary backlog item within the fixed binding.
    pub async fn edit_backlog_item(
        &self,
        command_key: String,
        item_id: String,
        expected_revision: u64,
        title: Option<String>,
        acceptance_condition: Option<String>,
        delivery_description: Option<String>,
    ) -> Result<BacklogItem, Error> {
        let resp = self
            .execute(&ScopedRequest::BacklogEdit {
                command_key,
                item_id,
                expected_revision,
                title,
                acceptance_condition,
                delivery_description,
            })
            .await?;
        resp.into_backlog_item().ok_or_else(|| {
            Error::Transport("unexpected response kind for edit_backlog_item".to_string())
        })
    }

    /// Blocks an ordinary backlog item at `expected_revision` within the fixed binding.
    pub async fn block_backlog_item(
        &self,
        command_key: String,
        item_id: String,
        expected_revision: u64,
        reason: String,
    ) -> Result<BacklogItem, Error> {
        let resp = self
            .execute(&ScopedRequest::BacklogBlock {
                command_key,
                item_id,
                expected_revision,
                reason,
            })
            .await?;
        resp.into_backlog_item().ok_or_else(|| {
            Error::Transport("unexpected response kind for block_backlog_item".to_string())
        })
    }

    /// Attests Coworker start of a Coworker backlog item within the fixed binding.
    pub async fn start_backlog_item(
        &self,
        command_key: String,
        item_id: String,
        expected_revision: u64,
    ) -> Result<BacklogItem, Error> {
        let resp = self
            .execute(&ScopedRequest::BacklogStart {
                command_key,
                item_id,
                expected_revision,
            })
            .await?;
        resp.into_backlog_item().ok_or_else(|| {
            Error::Transport("unexpected response kind for start_backlog_item".to_string())
        })
    }

    /// Attests Coworker completion of a Coworker backlog item within the fixed binding.
    pub async fn complete_backlog_item(
        &self,
        command_key: String,
        item_id: String,
        expected_revision: u64,
        note: String,
        evidence: String,
    ) -> Result<BacklogItem, Error> {
        let resp = self
            .execute(&ScopedRequest::BacklogComplete {
                command_key,
                item_id,
                expected_revision,
                note,
                evidence,
            })
            .await?;
        resp.into_backlog_item().ok_or_else(|| {
            Error::Transport("unexpected response kind for complete_backlog_item".to_string())
        })
    }

    /// Lists a bounded keyset-paginated history page for an ordinary backlog item within the fixed binding.
    pub async fn list_backlog_history(
        &self,
        item_id: String,
        cursor: Option<String>,
        limit: Option<usize>,
    ) -> Result<BacklogHistoryPage, Error> {
        let resp = self
            .execute(&ScopedRequest::BacklogHistory {
                item_id,
                cursor,
                limit,
            })
            .await?;
        resp.into_backlog_history().ok_or_else(|| {
            Error::Transport("unexpected response kind for list_backlog_history".to_string())
        })
    }

    /// Starts a deterministic demo run within the fixed binding.
    pub async fn start_demo(
        &self,
        command_key: String,
        instruction: String,
        step_delay_ms: Option<i64>,
    ) -> Result<Run, Error> {
        let resp = self
            .execute(&ScopedRequest::StartDemo {
                command_key,
                instruction,
                step_delay_ms,
            })
            .await?;
        resp.into_run()
            .ok_or_else(|| Error::Transport("unexpected response kind for start_demo".to_string()))
    }

    /// Pulls a bounded event batch within the fixed binding.
    pub async fn pull_events(
        &self,
        after_seq: Option<u64>,
        limit: Option<usize>,
    ) -> Result<EventBatch, Error> {
        let resp = self
            .execute(&ScopedRequest::PullEvents { after_seq, limit })
            .await?;
        resp.into_event_batch()
            .ok_or_else(|| Error::Transport("unexpected response kind for pull_events".to_string()))
    }

    /// Pulls an ordered event batch within the fixed binding bounded by both event count and `max_batch_bytes`.
    pub async fn pull_events_bounded(
        &self,
        after_seq: Option<u64>,
        limit: Option<usize>,
        max_batch_bytes: usize,
    ) -> Result<EventBatch, Error> {
        let resp = self
            .execute(&ScopedRequest::PullEventsBounded {
                after_seq,
                limit,
                max_batch_bytes,
            })
            .await?;
        resp.into_event_batch().ok_or_else(|| {
            Error::Transport("unexpected response kind for pull_events_bounded".to_string())
        })
    }

    /// Acknowledges a delivered event batch within the fixed binding.
    pub async fn ack_events(
        &self,
        command_key: String,
        batch_id: String,
    ) -> Result<AckResult, Error> {
        let resp = self
            .execute(&ScopedRequest::AckEvents {
                command_key,
                batch_id,
            })
            .await?;
        resp.into_ack_result()
            .ok_or_else(|| Error::Transport("unexpected response kind for ack_events".to_string()))
    }

    /// Answers an active question on `run_id` at `expected_revision` within the fixed binding.
    pub async fn answer(
        &self,
        command_key: String,
        run_id: String,
        question_id: String,
        expected_revision: u64,
        answer: String,
    ) -> Result<Run, Error> {
        let resp = self
            .execute(&ScopedRequest::Answer {
                command_key,
                run_id,
                question_id,
                expected_revision,
                answer,
            })
            .await?;
        resp.into_run()
            .ok_or_else(|| Error::Transport("unexpected response kind for answer".to_string()))
    }

    /// Steers `run_id` at `expected_revision` to a new instruction within the fixed binding.
    pub async fn steer(
        &self,
        command_key: String,
        run_id: String,
        expected_revision: u64,
        instruction: String,
    ) -> Result<Run, Error> {
        let resp = self
            .execute(&ScopedRequest::Steer {
                command_key,
                run_id,
                expected_revision,
                instruction,
            })
            .await?;
        resp.into_run()
            .ok_or_else(|| Error::Transport("unexpected response kind for steer".to_string()))
    }

    /// Cancels `run_id` within the fixed binding.
    pub async fn cancel(
        &self,
        command_key: String,
        run_id: String,
        reason: Option<String>,
    ) -> Result<Run, Error> {
        let resp = self
            .execute(&ScopedRequest::Cancel {
                command_key,
                run_id,
                reason,
            })
            .await?;
        resp.into_run()
            .ok_or_else(|| Error::Transport("unexpected response kind for cancel".to_string()))
    }

    /// Starts a worker run for a startup-configured `profile_id` within the fixed binding.
    pub async fn start_worker(
        &self,
        command_key: String,
        profile_id: String,
        instruction: String,
    ) -> Result<WorkerSnapshot, Error> {
        let resp = self
            .execute(&ScopedRequest::StartWorker {
                command_key,
                profile_id,
                instruction,
            })
            .await?;
        resp.into_worker().ok_or_else(|| {
            Error::Transport("unexpected response kind for start_worker".to_string())
        })
    }

    /// Fetches a compact durable [`WorkerSnapshot`] for `run_id` (or `worker_id`) within the fixed binding.
    pub async fn get_worker(&self, run_id: String) -> Result<WorkerSnapshot, Error> {
        let resp = self.execute(&ScopedRequest::GetWorker { run_id }).await?;
        resp.into_worker()
            .ok_or_else(|| Error::Transport("unexpected response kind for get_worker".to_string()))
    }

    /// Fetches an ephemeral claim-scoped [`WorkerPresenceSnapshot`] for `run_id` within the fixed binding.
    ///
    /// This read performs no core tick, scheduling, wake-up, provider launch, or durable write.
    pub async fn get_worker_presence(
        &self,
        run_id: String,
    ) -> Result<WorkerPresenceSnapshot, Error> {
        let resp = self
            .execute(&ScopedRequest::GetWorkerPresence { run_id })
            .await?;
        resp.into_worker_presence().ok_or_else(|| {
            Error::Transport("unexpected response kind for get_worker_presence".to_string())
        })
    }

    /// Requests revision-checked cancellation of a worker run within the fixed binding.
    pub async fn cancel_worker(
        &self,
        command_key: String,
        run_id: String,
        expected_revision: u64,
        reason: Option<String>,
    ) -> Result<WorkerSnapshot, Error> {
        let resp = self
            .execute(&ScopedRequest::CancelWorker {
                command_key,
                run_id,
                expected_revision,
                reason,
            })
            .await?;
        resp.into_worker().ok_or_else(|| {
            Error::Transport("unexpected response kind for cancel_worker".to_string())
        })
    }
}

fn build_http_client() -> Result<reqwest::Client, Error> {
    reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(DEFAULT_CLIENT_TIMEOUT)
        .connect_timeout(DEFAULT_CONNECT_TIMEOUT)
        .build()
        .map_err(|err| Error::Transport(sanitize_reqwest_error(&err)))
}

fn validate_client_binding_id(raw: &str) -> Result<String, Error> {
    if raw.is_empty()
        || raw.len() > MAX_ID_LEN
        || raw.trim() != raw
        || raw
            .chars()
            .any(|c| c.is_control() || matches!(c, '/' | '\\' | '?' | '#' | '%'))
    {
        return Err(Error::Core(CoreError::Validation {
            field: "binding_id",
            reason: "binding_id is empty, exceeds maximum length, or contains invalid characters"
                .to_string(),
        }));
    }
    Ok(raw.to_string())
}

fn sanitize_reqwest_error(err: &reqwest::Error) -> String {
    if err.is_timeout() {
        "local supervisor request timed out".to_string()
    } else if err.is_connect() {
        "failed to connect to local supervisor on 127.0.0.1".to_string()
    } else if err.is_redirect() {
        "rejected unexpected HTTP redirect from local supervisor".to_string()
    } else {
        "local supervisor HTTP transport error".to_string()
    }
}
