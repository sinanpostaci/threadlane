pub use crate::presence::{
    WorkerPresenceAvailability, WorkerPresenceFreshness, WorkerPresenceSnapshot,
    WorkerPresenceUnavailableReason, WORKER_PRESENCE_MAX_SAMPLE_AGE_MS,
    WORKER_PRESENCE_SCHEMA_VERSION,
};
use serde::{Deserialize, Serialize};
use threadlane_core::{
    AckResult, BacklogHistoryPage, BacklogItem, BacklogItemKind, BacklogItemPage, Binding, Command,
    CommandOutput, EventBatch, QuestionHistoryPage, RevisionHistoryPage, Run, RunListPage,
    WakeupNotice, DEFAULT_EVENT_BATCH_SIZE, DEFAULT_PAGE_LIMIT,
};
pub use threadlane_core::{
    ActivityPage, EnsureBindingOutcome, Event, EventKind, EventPayload, GetOrCreateBindingOutcome,
    IdempotentBindingOutcome, RunSummary, WorkerAcceptanceState, WorkerClaim,
    WorkerCompletionRecord, WorkerExecutionBinding, WorkerOutcomeSummary,
    WorkerProgressAttentionReason, WorkerProgressSummary, WorkerProgressUpdate,
    WorkerProgressWatchdogSnapshot, WorkerProgressWatchdogStatus, WorkerSnapshot, WorkerStatus,
    WorkerWorktreeSummary, WorkerWorktreeUpdate, MAX_STATUS_RECENT_RUNS,
    MAX_SUMMARY_TEXT_PREVIEW_CHARS, WORKER_EXECUTION_BINDING_SCHEMA_VERSION,
};

/// Trusted CLI request to bind a validated native Codex thread UUID and display label.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CreateBindingRequest {
    /// Canonical hyphenated non-nil Codex thread UUID.
    pub thread_uuid: String,
    /// Human-readable display label.
    pub label: String,
}

/// Trusted local operator request to idempotently fetch or create a binding for a validated
/// canonical native Codex thread UUID and display label.
///
/// Explicitly excluded from [`ScopedRequest`] and MCP tools.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GetOrCreateBindingRequest {
    /// Canonical lowercase hyphenated non-nil Codex thread UUID.
    pub thread_uuid: String,
    /// Human-readable display label (validated on every call, including when an existing match is returned).
    pub label: String,
}

/// Structured response returned by the trusted `POST /v1/bindings/get-or-create` endpoint.
pub type GetOrCreateBindingResponse = GetOrCreateBindingOutcome;

/// Type alias for [`GetOrCreateBindingRequest`].
pub type EnsureBindingRequest = GetOrCreateBindingRequest;

/// Type alias for [`GetOrCreateBindingResponse`].
pub type EnsureBindingResponse = GetOrCreateBindingResponse;

/// Response listing all configured bindings (trusted CLI only).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BindingListResponse {
    /// Configured bindings in creation order.
    pub bindings: Vec<Binding>,
}

/// Trusted CLI request to manually re-arm a `Failed` (or explicitly `Unknown`) wake-up claim.
///
/// Explicitly excluded from [`ScopedRequest`] and MCP tools.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetryWakeupRequest {
    /// Expected claim identifier (`wcl_<uuid>`) currently recorded on the binding's wake-up notice.
    pub expected_claim_id: String,
    /// Explicitly allow retrying a wake-up claim in `WakeupStatus::Unknown` (may cause duplicate wake-up delivery).
    #[serde(default)]
    pub allow_unknown: bool,
}

/// Compact binding-scoped status snapshot returned by `status`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatusResponse {
    /// Explicit marker indicating that text fields in status/summaries are untrusted data.
    pub untrusted_data: bool,
    /// Bound chat metadata and durable event cursors.
    pub binding: Binding,
    /// Current wake-up notice state for this binding.
    pub wakeup: WakeupNotice,
    /// Total number of runs recorded for this binding.
    pub total_runs: usize,
    /// Number of non-terminal runs (`running`, `waiting_input`, `completing`).
    pub active_runs: usize,
    /// Compact summaries of the most recent runs (up to [`MAX_STATUS_RECENT_RUNS`], newest first).
    pub recent_runs: Vec<RunSummary>,
}

impl StatusResponse {
    /// Constructs a compact [`StatusResponse`] from binding metadata, wake-up state, and SQL summary counts.
    pub fn from_summary_counts(
        binding: Binding,
        wakeup: WakeupNotice,
        total_runs: usize,
        active_runs: usize,
        recent_runs: Vec<RunSummary>,
    ) -> Self {
        Self {
            untrusted_data: true,
            binding,
            wakeup,
            total_runs,
            active_runs,
            recent_runs,
        }
    }
}

#[cfg(target_os = "linux")]
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AntigravityHostCommand {
    pub(crate) scope: crate::external_clients::AntigravityHostEffectScope,
    pub(crate) request: ScopedRequest,
}

/// Binding-scoped operation request accepted by the supervisor for CLI `call` and MCP tools.
///
/// Does not accept `binding_id`, `thread_uuid`, or `now_ms` in the payload: the target binding
/// is fixed by the endpoint/scope and the supervisor injects current wall-clock `now_ms`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum ScopedRequest {
    /// Return a compact status snapshot for the binding.
    Status,
    /// Fetch a constant-size current run snapshot (including `active_question` when waiting for input) for `run_id`.
    GetRun {
        /// Target run identifier.
        run_id: String,
    },
    /// List a bounded page of runs belonging to the binding in creation order.
    ListRuns {
        /// Optional opaque keyset cursor returned by a previous `ListRuns` page.
        #[serde(default)]
        cursor: Option<String>,
        /// Optional page size limit (`1..=MAX_PAGE_LIMIT`, defaults to `DEFAULT_PAGE_LIMIT`).
        #[serde(default)]
        limit: Option<usize>,
    },
    /// List a bounded page of revision history records for `run_id`.
    ListRunRevisions {
        /// Target run identifier.
        run_id: String,
        /// Optional opaque keyset cursor returned by a previous `ListRunRevisions` page.
        #[serde(default)]
        cursor: Option<String>,
        /// Optional page size limit (`1..=MAX_PAGE_LIMIT`, defaults to `DEFAULT_PAGE_LIMIT`).
        #[serde(default)]
        limit: Option<usize>,
    },
    /// List a bounded page of question history records for `run_id`.
    ListRunQuestions {
        /// Target run identifier.
        run_id: String,
        /// Optional opaque keyset cursor returned by a previous `ListRunQuestions` page.
        #[serde(default)]
        cursor: Option<String>,
        /// Optional page size limit (`1..=MAX_PAGE_LIMIT`, defaults to `DEFAULT_PAGE_LIMIT`).
        #[serde(default)]
        limit: Option<usize>,
    },
    /// List a bounded read-only page of durable activity events for the binding without mutating delivery or acknowledgement cursors.
    ListActivity {
        /// Optional sequence position (`seq`) to start after on the first page (defaults to `0`; mutually exclusive with `cursor`).
        #[serde(default)]
        after_seq: Option<u64>,
        /// Optional opaque keyset cursor returned by a previous `ListActivity` page (mutually exclusive with `after_seq`).
        #[serde(default)]
        cursor: Option<String>,
        /// Optional page size limit (`1..=MAX_PAGE_LIMIT`, defaults to `DEFAULT_PAGE_LIMIT`).
        #[serde(default)]
        limit: Option<usize>,
        /// Optional run identifier filter (`run_<uuid>`).
        #[serde(default)]
        run_id: Option<String>,
        /// Optional event kind filter.
        #[serde(default)]
        kind: Option<EventKind>,
    },
    /// Create an ordinary per-chat backlog item without starting execution.
    BacklogCreate {
        /// Caller-supplied idempotency key scoped to the binding.
        command_key: String,
        /// Short backlog item title.
        title: String,
        /// Acceptance condition for the item.
        acceptance_condition: String,
        /// Intended delivery description for the item.
        delivery_description: String,
        /// Backlog item classification.
        kind: BacklogItemKind,
    },
    /// Fetch one ordinary backlog item within the binding.
    BacklogGet {
        /// Software-generated backlog item identifier.
        item_id: String,
    },
    /// List a bounded page of ordinary backlog items within the binding.
    BacklogList {
        /// Optional opaque keyset cursor returned by a previous `BacklogList` page.
        #[serde(default)]
        cursor: Option<String>,
        /// Optional page size limit (`1..=MAX_PAGE_LIMIT`, defaults to `DEFAULT_PAGE_LIMIT`).
        #[serde(default)]
        limit: Option<usize>,
    },
    /// Apply a revision-checked edit to an ordinary backlog item.
    BacklogEdit {
        /// Caller-supplied idempotency key scoped to the binding.
        command_key: String,
        /// Target backlog item identifier.
        item_id: String,
        /// Expected current revision of the backlog item.
        expected_revision: u64,
        /// Optional replacement title.
        #[serde(default)]
        title: Option<String>,
        /// Optional replacement acceptance condition.
        #[serde(default)]
        acceptance_condition: Option<String>,
        /// Optional replacement delivery description.
        #[serde(default)]
        delivery_description: Option<String>,
    },
    /// Block an ordinary backlog item at `expected_revision`.
    BacklogBlock {
        /// Caller-supplied idempotency key scoped to the binding.
        command_key: String,
        /// Target backlog item identifier.
        item_id: String,
        /// Expected current revision of the backlog item.
        expected_revision: u64,
        /// Why the item is blocked.
        reason: String,
    },
    /// Attest Coworker start of a Coworker backlog item at `expected_revision`.
    ///
    /// Worker items are rejected; this is not execution admission or approval authority.
    BacklogStart {
        /// Caller-supplied idempotency key scoped to the binding.
        command_key: String,
        /// Target backlog item identifier.
        item_id: String,
        /// Expected current revision of the backlog item.
        expected_revision: u64,
    },
    /// Attest Coworker completion of a Coworker backlog item with note and evidence.
    ///
    /// Worker items are rejected; this is not execution completion or acceptance authority.
    BacklogComplete {
        /// Caller-supplied idempotency key scoped to the binding.
        command_key: String,
        /// Target backlog item identifier.
        item_id: String,
        /// Expected current revision of the backlog item.
        expected_revision: u64,
        /// Coworker completion note.
        note: String,
        /// Coworker completion evidence reference or summary.
        evidence: String,
    },
    /// List a bounded page of ordinary backlog item history within the binding.
    BacklogHistory {
        /// Target backlog item identifier.
        item_id: String,
        /// Optional opaque keyset cursor returned by a previous `BacklogHistory` page.
        #[serde(default)]
        cursor: Option<String>,
        /// Optional page size limit (`1..=MAX_PAGE_LIMIT`, defaults to `DEFAULT_PAGE_LIMIT`).
        #[serde(default)]
        limit: Option<usize>,
    },
    /// Start a deterministic demo run (`Start -> Running`).
    StartDemo {
        /// Caller-supplied idempotency key scoped to the binding.
        command_key: String,
        /// Initial task instruction.
        instruction: String,
        /// Optional step delay in milliseconds.
        #[serde(default)]
        step_delay_ms: Option<i64>,
    },
    /// Pull a bounded batch of ordered durable events for the binding.
    PullEvents {
        /// Optional sequence cursor to read after (defaults to `acked_seq`).
        #[serde(default)]
        after_seq: Option<u64>,
        /// Optional batch size limit (`1..=MAX_EVENT_BATCH_SIZE`, defaults to `DEFAULT_EVENT_BATCH_SIZE`).
        #[serde(default)]
        limit: Option<usize>,
    },
    /// Pull an ordered batch of durable events for the binding bounded by both event count and serialized JSON byte budget.
    PullEventsBounded {
        /// Optional sequence cursor to read after (defaults to `acked_seq`).
        #[serde(default)]
        after_seq: Option<u64>,
        /// Optional batch size limit (`1..=MAX_EVENT_BATCH_SIZE`, defaults to `DEFAULT_EVENT_BATCH_SIZE`).
        #[serde(default)]
        limit: Option<usize>,
        /// Maximum serialized JSON byte size for the returned [`EventBatch`] (`MIN_EVENT_BATCH_BYTES..=MAX_EVENT_BATCH_BYTES`).
        max_batch_bytes: usize,
    },
    /// Acknowledge processing of a previously delivered event batch.
    #[serde(alias = "acknowledge_events")]
    AckEvents {
        /// Caller-supplied idempotency key scoped to the binding.
        command_key: String,
        /// Opaque software-generated `batch_id` returned by `PullEvents`.
        batch_id: String,
    },
    /// Provide an answer to the active question on a run at `expected_revision`.
    Answer {
        /// Caller-supplied idempotency key scoped to the binding.
        command_key: String,
        /// Target run identifier.
        run_id: String,
        /// Target question identifier.
        question_id: String,
        /// Expected current 1-based revision of the run.
        expected_revision: u64,
        /// Answer text.
        answer: String,
    },
    /// Steer a non-terminal run at `expected_revision` to a new instruction and revision.
    Steer {
        /// Caller-supplied idempotency key scoped to the binding.
        command_key: String,
        /// Target run identifier.
        run_id: String,
        /// Expected current 1-based revision of the run.
        expected_revision: u64,
        /// Updated task instruction for `expected_revision + 1`.
        instruction: String,
    },
    /// Terminally cancel a non-terminal run.
    Cancel {
        /// Caller-supplied idempotency key scoped to the binding.
        command_key: String,
        /// Target run identifier.
        run_id: String,
        /// Optional cancellation reason.
        #[serde(default)]
        reason: Option<String>,
    },
    /// Admit and queue a new worker run using a startup-configured profile (`-> Queued`).
    StartWorker {
        /// Caller-supplied idempotency key scoped to the binding.
        command_key: String,
        /// Startup-configured worker profile identifier.
        profile_id: String,
        /// Bounded task instruction for the worker.
        instruction: String,
    },
    /// Fetch a compact durable [`WorkerSnapshot`] for `run_id` (or `worker_id`) within the binding.
    GetWorker {
        /// Target worker run identifier (`run_<uuid>`) or worker identifier (`wrk_<uuid>`).
        #[serde(alias = "worker_id")]
        run_id: String,
    },
    /// Fetch an ephemeral, claim-scoped process presence snapshot for `run_id` within the binding.
    GetWorkerPresence {
        /// Target worker run identifier (`run_<uuid>`) or worker identifier (`wrk_<uuid>`).
        #[serde(alias = "worker_id")]
        run_id: String,
    },
    /// Request revision-checked cancellation of a worker run within the binding.
    CancelWorker {
        /// Caller-supplied idempotency key scoped to the binding.
        command_key: String,
        /// Target worker run identifier (`run_<uuid>`) or worker identifier (`wrk_<uuid>`).
        #[serde(alias = "worker_id")]
        run_id: String,
        /// Expected current 1-based revision of the worker run.
        expected_revision: u64,
        /// Optional cancellation reason.
        #[serde(default)]
        reason: Option<String>,
    },
}

impl ScopedRequest {
    /// Converts this [`ScopedRequest`] into a [`threadlane_core::Command`] using supervisor-injected `now_ms`.
    ///
    /// Returns `None` for [`ScopedRequest::Status`], [`ScopedRequest::StartWorker`], and all
    /// ordinary backlog operations, which require supervisor-level handling rather than a
    /// [`threadlane_core::Command`] variant.
    pub fn into_core_command(self, now_ms: i64) -> Option<Command> {
        match self {
            Self::Status
            | Self::StartWorker { .. }
            | Self::GetWorkerPresence { .. }
            | Self::BacklogCreate { .. }
            | Self::BacklogGet { .. }
            | Self::BacklogList { .. }
            | Self::BacklogEdit { .. }
            | Self::BacklogBlock { .. }
            | Self::BacklogStart { .. }
            | Self::BacklogComplete { .. }
            | Self::BacklogHistory { .. } => None,
            Self::GetRun { run_id } => Some(Command::GetRun { run_id }),
            Self::ListRuns { cursor, limit } => Some(Command::ListRuns {
                cursor,
                limit: limit.unwrap_or(DEFAULT_PAGE_LIMIT),
            }),
            Self::ListRunRevisions {
                run_id,
                cursor,
                limit,
            } => Some(Command::ListRunRevisions {
                run_id,
                cursor,
                limit: limit.unwrap_or(DEFAULT_PAGE_LIMIT),
            }),
            Self::ListRunQuestions {
                run_id,
                cursor,
                limit,
            } => Some(Command::ListRunQuestions {
                run_id,
                cursor,
                limit: limit.unwrap_or(DEFAULT_PAGE_LIMIT),
            }),
            Self::ListActivity {
                after_seq,
                cursor,
                limit,
                run_id,
                kind,
            } => Some(Command::ListActivity {
                after_seq,
                cursor,
                limit: limit.unwrap_or(DEFAULT_PAGE_LIMIT),
                run_id,
                kind,
            }),
            Self::StartDemo {
                command_key,
                instruction,
                step_delay_ms,
            } => Some(Command::StartDemo {
                command_key,
                instruction,
                step_delay_ms,
                now_ms,
            }),
            Self::PullEvents { after_seq, limit } => Some(Command::PullEvents {
                after_seq,
                limit: limit.unwrap_or(DEFAULT_EVENT_BATCH_SIZE),
                now_ms,
            }),
            Self::PullEventsBounded {
                after_seq,
                limit,
                max_batch_bytes,
            } => Some(Command::PullEventsBounded {
                after_seq,
                limit: limit.unwrap_or(DEFAULT_EVENT_BATCH_SIZE),
                max_batch_bytes,
                now_ms,
            }),
            Self::AckEvents {
                command_key,
                batch_id,
            } => Some(Command::AcknowledgeEvents {
                command_key,
                batch_id,
                now_ms,
            }),
            Self::Answer {
                command_key,
                run_id,
                question_id,
                expected_revision,
                answer,
            } => Some(Command::Answer {
                command_key,
                run_id,
                question_id,
                expected_revision,
                answer,
                now_ms,
            }),
            Self::Steer {
                command_key,
                run_id,
                expected_revision,
                instruction,
            } => Some(Command::Steer {
                command_key,
                run_id,
                expected_revision,
                instruction,
                now_ms,
            }),
            Self::Cancel {
                command_key,
                run_id,
                reason,
            } => Some(Command::Cancel {
                command_key,
                run_id,
                reason,
                now_ms,
            }),
            Self::GetWorker { run_id } => Some(Command::GetWorker { run_id }),
            Self::CancelWorker {
                command_key,
                run_id,
                expected_revision,
                reason,
            } => Some(Command::CancelWorker {
                command_key,
                run_id,
                expected_revision,
                reason,
                now_ms,
            }),
        }
    }

    /// Returns `true` if executing this request can create or release wake-up or worker dispatch work.
    pub fn may_affect_scheduling(&self) -> bool {
        matches!(
            self,
            Self::StartDemo { .. }
                | Self::AckEvents { .. }
                | Self::Answer { .. }
                | Self::Steer { .. }
                | Self::Cancel { .. }
                | Self::StartWorker { .. }
                | Self::CancelWorker { .. }
        )
    }

    /// Returns `true` for ordinary backlog requests, which never advance demo ticks or schedule
    /// workers, runs, events, wake-ups, or approvals.
    pub const fn is_backlog(&self) -> bool {
        matches!(
            self,
            Self::BacklogCreate { .. }
                | Self::BacklogGet { .. }
                | Self::BacklogList { .. }
                | Self::BacklogEdit { .. }
                | Self::BacklogBlock { .. }
                | Self::BacklogStart { .. }
                | Self::BacklogComplete { .. }
                | Self::BacklogHistory { .. }
        )
    }

    /// Returns `true` if executing this request mutates persistent binding, run, worker, cursor,
    /// or backlog state.
    pub const fn is_mutating(&self) -> bool {
        matches!(
            self,
            Self::StartDemo { .. }
                | Self::PullEvents { .. }
                | Self::PullEventsBounded { .. }
                | Self::AckEvents { .. }
                | Self::Answer { .. }
                | Self::Steer { .. }
                | Self::Cancel { .. }
                | Self::StartWorker { .. }
                | Self::CancelWorker { .. }
                | Self::BacklogCreate { .. }
                | Self::BacklogEdit { .. }
                | Self::BacklogBlock { .. }
                | Self::BacklogStart { .. }
                | Self::BacklogComplete { .. }
        )
    }
}

/// Frozen owner-scoped configuration installed on a final `ApprovedHost` runtime supervisor.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostControlConfig {
    /// Approved session authority identifier (`apr_<32hex>`).
    pub approval_id: String,
    /// Immutable SHA-256 hex digest of the approved subject.
    pub subject_digest: String,
    /// Originating control binding identifier (`bnd_<uuid>`).
    pub control_binding_id: String,
    /// Originating native Codex thread UUID.
    pub thread_uuid: String,
    /// Dedicated approved host session binding identifier (`bnd_<uuid>`).
    pub session_binding_id: String,
    /// Public per-start host instance identifier (`hst_<32hex>`).
    pub instance_id: String,
}

/// Owner-scoped verification and compare-and-swap request payload for host control endpoints.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostControlOwnerScope {
    /// Approved session authority identifier (`apr_<32hex>`).
    pub approval_id: String,
    /// Immutable SHA-256 hex digest of the approved subject.
    pub subject_digest: String,
    /// Originating control binding identifier (`bnd_<uuid>`).
    pub control_binding_id: String,
    /// Originating native Codex thread UUID.
    pub thread_uuid: String,
    /// Dedicated approved host session binding identifier (`bnd_<uuid>`).
    pub session_binding_id: String,
    /// Expected live host instance identifier (`hst_<32hex>`).
    pub expected_instance_id: String,
}

/// Request payload for `POST /v1/host-control/info`.
pub type HostControlInfoRequest = HostControlOwnerScope;

/// Request payload for `POST /v1/host-control/stop`.
pub type StopIdleHostRequest = HostControlOwnerScope;

/// Authenticated owner-scoped request for `POST /v1/host-control/rearm-wakeup`.
///
/// Atomically verifies the frozen [`HostControlOwnerScope`] (including `expected_instance_id`)
/// and re-arms a `WakeupStatus::Failed` claim matching `expected_claim_id` on `session_binding_id`
/// (`allow_unknown` is unconditionally `false`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RearmHostWakeupRequest {
    /// Frozen owner scope and expected live host instance identifier.
    pub scope: HostControlOwnerScope,
    /// Expected claim identifier (`wcl_<uuid>`) currently recorded on the session binding's `Failed` wake-up notice.
    pub expected_claim_id: String,
}

/// Authenticated response returned by `POST /v1/host-control/rearm-wakeup`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RearmHostWakeupResponse {
    /// Verified live host instance identifier (`hst_<32hex>`).
    pub instance_id: String,
    /// Current session binding metadata and durable event cursors.
    pub binding: Binding,
    /// Updated wake-up notice (`WakeupStatus::Pending` with `claim_id: None`) committed by the core transaction.
    pub wakeup: WakeupNotice,
}

/// Runtime host control lifecycle state reported by a host-control-enabled supervisor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HostControlRuntimeState {
    /// Supervisor is ready and accepting requests.
    Ready,
    /// Supervisor has latched an idle-stop request and is draining.
    Stopping,
}

/// Aggregate busy counts across all bindings and live worker tasks on the supervisor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostControlBusyCounts {
    /// Count of non-terminal runs across all bindings.
    pub non_terminal_runs: usize,
    /// Count of non-terminal workers across all bindings.
    pub non_terminal_workers: usize,
    /// Count of live spawned worker tasks tracked by the supervisor.
    pub live_worker_tasks: usize,
    /// Count of wake-up notices currently in `WakeupStatus::InFlight`.
    pub in_flight_wakeups: usize,
    /// Count of wake-up notices in `WakeupStatus::Pending` when the Codex wake-up sender is enabled (`0` when disabled).
    pub pending_enabled_wakeups: usize,
}

impl HostControlBusyCounts {
    /// Returns `true` if all five busy counters are zero.
    pub const fn is_idle(&self) -> bool {
        self.non_terminal_runs == 0
            && self.non_terminal_workers == 0
            && self.live_worker_tasks == 0
            && self.in_flight_wakeups == 0
            && self.pending_enabled_wakeups == 0
    }
}

/// Authenticated status and idle-stop response returned by `/v1/host-control/info` and `/v1/host-control/stop`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HostControlStatusResponse {
    /// Approved session authority identifier (`apr_<32hex>`).
    pub approval_id: String,
    /// Immutable SHA-256 hex digest of the approved subject.
    pub subject_digest: String,
    /// Originating control binding identifier (`bnd_<uuid>`).
    pub control_binding_id: String,
    /// Originating native Codex thread UUID.
    pub thread_uuid: String,
    /// Dedicated approved host session binding identifier (`bnd_<uuid>`).
    pub session_binding_id: String,
    /// Live host instance identifier (`hst_<32hex>`).
    pub instance_id: String,
    /// Current runtime host control state (`Ready` or `Stopping`).
    pub state: HostControlRuntimeState,
    /// Whether all busy counters in `busy` are zero.
    pub idle: bool,
    /// Detailed breakdown of runtime busy counters.
    pub busy: HostControlBusyCounts,
}

/// Current authenticated baseline control-runtime capability protocol version.
///
/// This is the authoritative compatibility contract for control-runtime discovery, readiness,
/// and safe idle retirement. It is deliberately independent of the reported package version:
/// package version changes alone must not trigger a restart.
pub const CONTROL_RUNTIME_PROTOCOL_VERSION: u32 = 1;

/// Oldest control-runtime protocol that may be asked to idle-retire through this API.
///
/// Runtimes advertising an older protocol do not share the atomic retire request shape and
/// must never be retired by a newer caller through an emulated check-then-kill sequence.
pub const CONTROL_RUNTIME_IDLE_RETIRE_MIN_PROTOCOL_VERSION: u32 = 1;

/// Exact lowercase hexadecimal length of a live control-runtime instance identifier.
pub const CONTROL_RUNTIME_INSTANCE_ID_HEX_LEN: usize = 32;

/// Maximum accepted byte length for the informational package version string.
pub const MAX_CONTROL_RUNTIME_PACKAGE_VERSION_BYTES: usize = 64;

/// Authenticated endpoint path returning bounded control-runtime identity, role, and capabilities.
pub const CONTROL_RUNTIME_INFO_PATH: &str = "/v1/control-runtime/info";

/// Authenticated endpoint path requesting atomic idle retirement of a baseline control runtime.
pub const CONTROL_RUNTIME_RETIRE_PATH: &str = "/v1/control-runtime/retire";

/// Exact API error message returned after a supervisor has retired its Core and is shutting down.
pub const SUPERVISOR_RETIRING_MESSAGE: &str =
    "supervisor is shutting down and no longer accepting requests";

/// Role of a live control-plane supervisor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ControlRuntimeRole {
    /// Dedicated baseline control-plane supervisor for ordinary scoped chats.
    Baseline,
    /// Approved per-session host supervisor carrying frozen host-control authority.
    ApprovedHost,
    /// Unrecognized future role. Callers must not reuse or retire it through the baseline API.
    #[serde(other)]
    Unknown,
}

/// Lifecycle state of a live control-plane supervisor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ControlRuntimeRuntimeState {
    /// Supervisor is ready and accepting requests.
    Ready,
    /// Supervisor has latched a stop or idle-retire request and is draining.
    Retiring,
    /// Unrecognized future state. Callers must not mutate or retire this runtime automatically.
    #[serde(other)]
    Unknown,
}

/// Bounded operation capabilities advertised by a live control-plane supervisor.
///
/// Individual capability flags default to `false` when an older peer omits them, so a newer
/// caller can safely request an idle upgrade instead of failing to parse the advertisement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlRuntimeCapabilities {
    /// Authenticated binding listing is available.
    #[serde(default)]
    pub bindings: bool,
    /// Binding-scoped backlog reads and mutations are available.
    #[serde(default)]
    pub scoped_backlog: bool,
    /// Bounded event pull and ACK are available.
    #[serde(default)]
    pub event_pull_ack: bool,
    /// Trusted-local guarded Worker backlog reservation and reconciliation are available.
    #[serde(default)]
    pub guarded_worker_backlog: bool,
    /// Trusted-local Worker notice context lookup by approval is available.
    #[serde(default)]
    pub worker_notice_context: bool,
    /// Atomic authenticated idle retirement is available for this exact runtime role.
    #[serde(default)]
    pub idle_retire: bool,
    /// Approved per-session host-control endpoints are installed on this runtime.
    #[serde(default)]
    pub approved_host_control: bool,
}

/// Authenticated bounded identity, role, and capability advertisement for a live supervisor.
///
/// Unknown fields are ignored so an older caller can parse the protocol version first and
/// reject a newer runtime without accidentally treating it as compatible.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlRuntimeInfoResponse {
    /// Control-runtime capability protocol version implemented by the sender.
    pub protocol_version: u32,
    /// Informational package version reported by the sender (never a compatibility gate alone).
    pub package_version: String,
    /// Live runtime role (`baseline` or `approved_host`).
    pub role: ControlRuntimeRole,
    /// Live runtime lifecycle state (`ready` or `retiring`).
    pub state: ControlRuntimeRuntimeState,
    /// Per-process random public instance identifier (32 lowercase hex characters, not a secret).
    pub instance_id: String,
    /// OS process identifier of the live supervisor.
    pub pid: u32,
    /// Whether the Codex wake-up notification bridge is configured on this runtime.
    pub notifications_configured: bool,
    /// Whether worker profiles and dispatch are configured on this runtime.
    pub workers_configured: bool,
    /// Bounded operation capabilities implemented by the sender.
    pub capabilities: ControlRuntimeCapabilities,
}

impl ControlRuntimeInfoResponse {
    /// Validates bounded identity and informational strings without trusting the sender.
    ///
    /// Returns a static reason string on failure; the response must never cause unbounded
    /// allocation, control-character injection, or secret material to enter diagnostics.
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.instance_id.len() != CONTROL_RUNTIME_INSTANCE_ID_HEX_LEN
            || !self
                .instance_id
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        {
            return Err("control runtime instance_id must be 32 lowercase hex characters");
        }
        if self.package_version.is_empty()
            || self.package_version.len() > MAX_CONTROL_RUNTIME_PACKAGE_VERSION_BYTES
            || !self
                .package_version
                .chars()
                .all(|ch| ch.is_ascii_graphic() || ch == ' ')
        {
            return Err("control runtime package_version must be bounded printable ASCII");
        }
        if self.pid == 0 {
            return Err("control runtime pid must be non-zero");
        }
        Ok(())
    }
}

/// Runtime-wide bounded busy counters consulted before an atomic baseline idle retirement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControlRuntimeBusyCounts {
    /// Count of non-terminal runs across all bindings.
    pub non_terminal_runs: usize,
    /// Count of non-terminal workers across all bindings.
    pub non_terminal_workers: usize,
    /// Count of live spawned worker tasks tracked by the supervisor.
    pub live_worker_tasks: usize,
    /// Count of wake-up notices across all bindings currently in `WakeupStatus::InFlight`.
    pub in_flight_wakeups: usize,
    /// Count of wake-up notices across all bindings currently in `WakeupStatus::Pending`.
    pub pending_wakeups: usize,
}

impl ControlRuntimeBusyCounts {
    /// Returns `true` when every bounded activity counter is zero.
    pub const fn is_idle(&self) -> bool {
        self.non_terminal_runs == 0
            && self.non_terminal_workers == 0
            && self.live_worker_tasks == 0
            && self.in_flight_wakeups == 0
            && self.pending_wakeups == 0
    }
}

/// Authenticated request for atomic idle retirement of an exact live baseline control runtime.
///
/// The expected instance, protocol, and PID prevent a stale caller from retiring a replacement
/// runtime that reused the same state directory or loopback port.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControlRuntimeRetireRequest {
    /// Exact control-runtime protocol version observed from `ControlRuntimeInfoResponse`.
    pub expected_protocol_version: u32,
    /// Exact per-process public instance identifier observed from `ControlRuntimeInfoResponse`.
    pub expected_instance_id: String,
    /// Exact OS process identifier observed from `ControlRuntimeInfoResponse`.
    pub expected_pid: u32,
}

/// Retirement state reported by [`ControlRuntimeRetireResponse`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ControlRuntimeRetireState {
    /// The supervisor latched the retirement request and is draining.
    Retiring,
    /// Unrecognized future state. Callers must treat the retirement outcome as uncertain.
    #[serde(other)]
    Unknown,
}

/// Authenticated response returned by atomic baseline idle retirement.
///
/// Unknown fields are ignored for forward compatibility; the exact protocol and instance
/// fields are still verified against the request that produced this response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ControlRuntimeRetireResponse {
    /// Control-runtime protocol version of the supervisor that accepted the request.
    pub protocol_version: u32,
    /// Per-process public instance identifier of the supervisor that accepted the request.
    pub instance_id: String,
    /// Retirement lifecycle state.
    pub state: ControlRuntimeRetireState,
}

impl ControlRuntimeRetireResponse {
    /// Validates bounded identity fields in a retire response.
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.instance_id.len() != CONTROL_RUNTIME_INSTANCE_ID_HEX_LEN
            || !self
                .instance_id
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        {
            return Err("control runtime retire instance_id must be 32 lowercase hex characters");
        }
        Ok(())
    }
}

trait IntoWorkerSnapshot {
    fn into_worker_snapshot(self) -> WorkerSnapshot;
}

impl IntoWorkerSnapshot for WorkerSnapshot {
    fn into_worker_snapshot(self) -> WorkerSnapshot {
        self
    }
}

impl IntoWorkerSnapshot for Box<WorkerSnapshot> {
    fn into_worker_snapshot(self) -> WorkerSnapshot {
        *self
    }
}

/// Serializable response returned by the supervisor for a [`ScopedRequest`].
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "data", rename_all = "snake_case")]
pub enum ScopedResponse {
    /// Compact binding status (`Status`).
    Status(StatusResponse),
    /// Constant-size current run snapshot (`GetRun`, `StartDemo`, `Answer`, `Steer`, `Cancel`).
    Run(Run),
    /// Compact durable worker snapshot (`StartWorker`, `GetWorker`, `CancelWorker`).
    Worker(WorkerSnapshot),
    /// Ephemeral claim-scoped process presence snapshot (`GetWorkerPresence`).
    WorkerPresence(WorkerPresenceSnapshot),
    /// Bounded keyset-paginated run list page (`ListRuns`).
    RunList(RunListPage),
    /// Bounded keyset-paginated run revision history page (`ListRunRevisions`).
    RevisionHistory(RevisionHistoryPage),
    /// Bounded keyset-paginated run question history page (`ListRunQuestions`).
    QuestionHistory(QuestionHistoryPage),
    /// Bounded keyset-paginated read-only activity event page (`ListActivity`).
    #[serde(alias = "activity_page", alias = "activity_history")]
    Activity(ActivityPage),
    /// One ordinary backlog item snapshot (backlog create/get/edit/block/start/complete).
    BacklogItem(BacklogItem),
    /// Bounded keyset-paginated ordinary backlog item page (`BacklogList`).
    BacklogItemPage(BacklogItemPage),
    /// Bounded keyset-paginated ordinary backlog item history page (`BacklogHistory`).
    BacklogHistory(BacklogHistoryPage),
    /// Ordered event delivery batch (`PullEvents`).
    EventBatch(EventBatch),
    /// Event batch acknowledgement result (`AckEvents`).
    AckResult(AckResult),
}

impl From<CommandOutput> for ScopedResponse {
    fn from(output: CommandOutput) -> Self {
        match output {
            CommandOutput::Run(run) => Self::Run(*run),
            CommandOutput::Worker(worker) => Self::Worker(worker.into_worker_snapshot()),
            CommandOutput::RunList(page) => Self::RunList(page),
            CommandOutput::RevisionHistory(page) => Self::RevisionHistory(page),
            CommandOutput::QuestionHistory(page) => Self::QuestionHistory(page),
            CommandOutput::Activity(page) => Self::Activity(page),
            CommandOutput::EventBatch(batch) => Self::EventBatch(batch),
            CommandOutput::AckResult(ack) => Self::AckResult(ack),
        }
    }
}

impl ScopedResponse {
    /// Extracts the inner [`StatusResponse`] if this is `ScopedResponse::Status`.
    pub fn into_status(self) -> Option<StatusResponse> {
        match self {
            Self::Status(status) => Some(status),
            _ => None,
        }
    }

    /// Extracts the inner [`Run`] if this is `ScopedResponse::Run`.
    pub fn into_run(self) -> Option<Run> {
        match self {
            Self::Run(run) => Some(run),
            _ => None,
        }
    }

    /// Extracts the inner [`WorkerSnapshot`] if this is `ScopedResponse::Worker`.
    pub fn into_worker(self) -> Option<WorkerSnapshot> {
        match self {
            Self::Worker(worker) => Some(worker),
            _ => None,
        }
    }

    /// Extracts the inner [`WorkerPresenceSnapshot`] if this is `ScopedResponse::WorkerPresence`.
    pub fn into_worker_presence(self) -> Option<WorkerPresenceSnapshot> {
        match self {
            Self::WorkerPresence(presence) => Some(presence),
            _ => None,
        }
    }

    /// Extracts the inner [`RunListPage`] if this is `ScopedResponse::RunList`.
    pub fn into_run_list(self) -> Option<RunListPage> {
        match self {
            Self::RunList(page) => Some(page),
            _ => None,
        }
    }

    /// Extracts the inner [`RevisionHistoryPage`] if this is `ScopedResponse::RevisionHistory`.
    pub fn into_revision_history(self) -> Option<RevisionHistoryPage> {
        match self {
            Self::RevisionHistory(page) => Some(page),
            _ => None,
        }
    }

    /// Extracts the inner [`QuestionHistoryPage`] if this is `ScopedResponse::QuestionHistory`.
    pub fn into_question_history(self) -> Option<QuestionHistoryPage> {
        match self {
            Self::QuestionHistory(page) => Some(page),
            _ => None,
        }
    }

    /// Extracts the inner [`ActivityPage`] if this is `ScopedResponse::Activity`.
    pub fn into_activity(self) -> Option<ActivityPage> {
        match self {
            Self::Activity(page) => Some(page),
            _ => None,
        }
    }

    /// Extracts the inner [`ActivityPage`] if this is `ScopedResponse::Activity`.
    pub fn into_activity_page(self) -> Option<ActivityPage> {
        self.into_activity()
    }

    /// Extracts the inner [`BacklogItem`] if this is `ScopedResponse::BacklogItem`.
    pub fn into_backlog_item(self) -> Option<BacklogItem> {
        match self {
            Self::BacklogItem(item) => Some(item),
            _ => None,
        }
    }

    /// Extracts the inner [`BacklogItemPage`] if this is `ScopedResponse::BacklogItemPage`.
    pub fn into_backlog_item_page(self) -> Option<BacklogItemPage> {
        match self {
            Self::BacklogItemPage(page) => Some(page),
            _ => None,
        }
    }

    /// Extracts the inner [`BacklogHistoryPage`] if this is `ScopedResponse::BacklogHistory`.
    pub fn into_backlog_history(self) -> Option<BacklogHistoryPage> {
        match self {
            Self::BacklogHistory(page) => Some(page),
            _ => None,
        }
    }

    /// Extracts the inner [`EventBatch`] if this is `ScopedResponse::EventBatch`.
    pub fn into_event_batch(self) -> Option<EventBatch> {
        match self {
            Self::EventBatch(batch) => Some(batch),
            _ => None,
        }
    }

    /// Extracts the inner [`AckResult`] if this is `ScopedResponse::AckResult`.
    pub fn into_ack_result(self) -> Option<AckResult> {
        match self {
            Self::AckResult(ack) => Some(ack),
            _ => None,
        }
    }
}
