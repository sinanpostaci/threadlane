use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use fs2::FileExt;
use rusqlite::OptionalExtension;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

/// Schema version for [`ObservationSnapshot`] payloads.
pub const OBSERVATION_SCHEMA_VERSION: u32 = 1;

/// File name for the append-only per-store observation journal.
pub const OBSERVATION_JOURNAL_FILE_NAME: &str = "observation-journal.jsonl";

/// Maximum byte size (`16 MiB`) permitted when reading an observation journal file.
pub const MAX_OBSERVATION_JOURNAL_BYTES: u64 = 16 * 1024 * 1024;

/// Maximum byte length (`8 KiB`) of a single serialized journal record line.
pub const MAX_OBSERVATION_RECORD_LINE_BYTES: usize = 8 * 1024;

/// Maximum length in characters of a sanitized summary or message field.
pub const MAX_OBSERVATION_SUMMARY_CHARS: usize = 240;

/// Optional environment variable used only for parent-child observation request correlation.
///
/// This variable is untrusted observational metadata and grants no execution, scope, or binding
/// authority.
pub const ENV_OBSERVATION_PARENT_REQUEST_ID: &str = "THREADLANE_OBSERVATION_PARENT_REQUEST_ID";

/// Optional environment variable used only for observational plan correlation.
///
/// This variable is untrusted observational metadata and grants no execution, scope, or binding
/// authority.
pub const ENV_OBSERVATION_PLAN_ID: &str = "THREADLANE_OBSERVATION_PLAN_ID";

/// Availability state of an [`ObservationSource`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObservationSourceAvailability {
    /// The observation source is readable and passed validation.
    Available,
    /// The observation source is missing, unreadable, or failed validation.
    Unavailable,
}

impl ObservationSourceAvailability {
    /// Returns the canonical `snake_case` wire representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Available => "available",
            Self::Unavailable => "unavailable",
        }
    }
}

/// Configured or linked store source surfaced in the observation feed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservationSource {
    /// Stable source identifier (`default` or `ctx_<hash>`).
    pub id: String,
    /// Human-readable label for the source or project.
    pub label: String,
    /// Canonical project path when known.
    pub project_path: Option<String>,
    /// Current read availability of the source.
    pub availability: ObservationSourceAvailability,
    /// Diagnostic or status message when unavailable or degraded.
    pub message: Option<String>,
}

/// Evidence classification for an [`ObservationActor`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObservationActorEvidence {
    /// Actor identity is not proven by trusted correlation, binding, or handoff receipts.
    Unknown,
    /// Actor attributes reflect explicit configuration or a declared conversation role on a
    /// verified connection, not observed model execution.
    Configured,
    /// Actor attributes were directly observed from a verified runtime or handoff receipt.
    Observed,
    /// Request arrived over the trusted local operator boundary or enrolled operator session.
    Operator,
}

impl ObservationActorEvidence {
    /// Returns the canonical `snake_case` wire representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Unknown => "unknown",
            Self::Configured => "configured",
            Self::Observed => "observed",
            Self::Operator => "operator",
        }
    }
}

/// Requester / actor metadata attached to an [`ObservationRequest`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservationActor {
    /// Human-readable actor label when verified or configured; `None` when unknown.
    pub label: Option<String>,
    /// Workflow or declared conversation role when proven by a role-flow handoff, receipt, or
    /// verified connection context (for example `"coworker"`).
    pub role: Option<String>,
    /// Boundary or transport source (for example `trusted_local_operator` or `paired_mcp`).
    pub source: Option<String>,
    /// Actor model only when proven by runtime receipt; never inferred from profile defaults or thread configuration.
    pub model: Option<String>,
    /// Actor reasoning effort only when proven by runtime receipt; never inferred from profile defaults or thread configuration.
    pub effort: Option<String>,
    /// Configured / selected conversational model from verified exact-thread native metadata; never treated as runtime execution telemetry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selected_model: Option<String>,
    /// Configured / selected conversational reasoning effort from verified exact-thread native metadata; never treated as runtime execution telemetry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selected_effort: Option<String>,
    /// Provenance level of the actor metadata.
    pub evidence: ObservationActorEvidence,
}

/// Sanitizes an optional configured model or effort token from verified native metadata,
/// stripping control characters, rejecting secret-like markers, and bounding length to
/// [`crate::MAX_LABEL_LEN`] bytes.
pub fn sanitize_observation_selection_token(raw: Option<&str>) -> Option<String> {
    let raw = raw?;
    let mut out = String::new();
    for ch in raw.chars() {
        if !ch.is_control() && out.len() + ch.len_utf8() <= crate::MAX_LABEL_LEN {
            out.push(ch);
        }
    }
    let trimmed = out.trim();
    if trimmed.is_empty() || contains_sensitive_marker(&trimmed.to_ascii_lowercase()) {
        None
    } else {
        Some(trimmed.to_string())
    }
}

impl ObservationActor {
    /// Returns an actor record with `unknown` evidence and all optional fields `None`.
    pub const fn unknown(source: Option<String>) -> Self {
        Self {
            label: None,
            role: None,
            source,
            model: None,
            effort: None,
            selected_model: None,
            selected_effort: None,
            evidence: ObservationActorEvidence::Unknown,
        }
    }

    /// Returns a verified paired-MCP caller actor record with display label `"Codex · <thread_label>"`,
    /// declared conversation role `"coworker"`, source `"paired_mcp"`, `Configured` evidence, and
    /// `None` for `model` and `effort` (which are never inferred from profile defaults or thread configuration).
    pub fn paired_coworker(thread_label: &str) -> Self {
        let sanitized = sanitize_observation_label(thread_label, "Codex chat");
        Self {
            label: Some(format!("Codex · {sanitized}")),
            role: Some("coworker".to_string()),
            source: Some("paired_mcp".to_string()),
            model: None,
            effort: None,
            selected_model: None,
            selected_effort: None,
            evidence: ObservationActorEvidence::Configured,
        }
    }

    /// Returns a verified paired-MCP caller actor record carrying sanitized configured thread
    /// selection metadata while keeping runtime-observed `model` and `effort` `None`.
    pub fn paired_coworker_with_selection(
        thread_label: &str,
        selected_model: Option<&str>,
        selected_effort: Option<&str>,
    ) -> Self {
        Self::paired_coworker(thread_label).with_selected_model(selected_model, selected_effort)
    }

    /// Attaches or replaces sanitized configured `selected_model` and `selected_effort` metadata
    /// while leaving runtime-observed `model` and `effort` untouched.
    pub fn with_selected_model(
        mut self,
        selected_model: Option<&str>,
        selected_effort: Option<&str>,
    ) -> Self {
        self.selected_model = sanitize_observation_selection_token(selected_model);
        self.selected_effort = sanitize_observation_selection_token(selected_effort);
        self
    }

    /// Compatibility alias for [`Self::paired_coworker`].
    pub fn paired_follower(thread_label: &str) -> Self {
        Self::paired_coworker(thread_label)
    }
}

/// Tool, provider, role, and separated requested vs. observed model/effort metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservationExecutor {
    /// Tool identifier or adapter name.
    pub tool: Option<String>,
    /// Provider identifier.
    pub provider: Option<String>,
    /// Assigned workflow role when applicable.
    pub role: Option<String>,
    /// Model requested by policy, profile, or approved plan.
    pub requested_model: Option<String>,
    /// Model actually reported by the runtime or provider receipt.
    pub observed_model: Option<String>,
    /// Reasoning effort requested by policy, profile, or approved plan.
    pub requested_effort: Option<String>,
    /// Reasoning effort actually reported by the runtime or provider receipt.
    pub observed_effort: Option<String>,
}

impl ObservationExecutor {
    /// Returns the local MCP handler executor record (`tool: "threadlane_mcp"`, `provider: "local"`,
    /// and `None` for role, requested/observed model, and requested/observed effort).
    ///
    /// Describes only the local Threadlane MCP handler itself, never its caller or worker children.
    pub fn local_mcp() -> Self {
        Self {
            tool: Some("threadlane_mcp".to_string()),
            provider: Some("local".to_string()),
            role: None,
            requested_model: None,
            observed_model: None,
            requested_effort: None,
            observed_effort: None,
        }
    }
}

/// Sanitizes a short display label (such as a chat title or project name), stripping control
/// characters and bounding length to [`crate::MAX_LABEL_LEN`] bytes.
pub fn sanitize_observation_label(raw: &str, fallback: &str) -> String {
    let mut out = String::new();
    for ch in raw.chars() {
        if !ch.is_control() && out.len() + ch.len_utf8() <= crate::MAX_LABEL_LEN {
            out.push(ch);
        }
    }
    let trimmed = out.trim();
    if trimmed.is_empty() {
        fallback.to_string()
    } else {
        trimmed.to_string()
    }
}

/// Display-only observation enrichment context cached after independent native identity
/// verification and pairing enrollment.
///
/// Carries no execution, approval, or binding authority and is never persisted into approval files.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerifiedMcpObservationContext {
    /// Exact enrolled software `binding_id` that owns this context.
    pub binding_id: String,
    /// Exact verified native `thread_uuid` that owns this context.
    pub thread_uuid: String,
    /// Sanitized human-readable chat title from verified native thread metadata.
    pub thread_label: String,
    /// Sanitized human-readable project label derived from verified canonical `cwd` / project identity.
    pub project_label: String,
    /// Canonical project directory path from verified `MatchedThreadCandidate`.
    pub project_path: Option<String>,
    /// Verified caller actor record (`Codex · <thread_label>`, role `coworker`, source `paired_mcp`, evidence `Configured`).
    pub actor: ObservationActor,
}

impl VerifiedMcpObservationContext {
    /// Constructs a display-only observation context from verified binding/thread scope,
    /// native thread title, and canonical project directory / project identifier.
    pub fn new(
        binding_id: impl Into<String>,
        thread_uuid: impl Into<String>,
        thread_title: &str,
        canonical_cwd: &Path,
        project_id: Option<&str>,
    ) -> Self {
        let thread_label = sanitize_observation_label(thread_title, "Codex chat");
        let cwd_name = canonical_cwd
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("");
        let raw_project_label = if !cwd_name.trim().is_empty() {
            cwd_name
        } else {
            project_id.unwrap_or("Project")
        };
        let project_label = sanitize_observation_label(raw_project_label, "Project");
        let project_path = canonical_cwd
            .to_str()
            .filter(|s| !s.is_empty() && !s.chars().any(char::is_control))
            .map(str::to_string);
        let actor = ObservationActor::paired_coworker(&thread_label);
        Self {
            binding_id: binding_id.into(),
            thread_uuid: thread_uuid.into(),
            thread_label,
            project_label,
            project_path,
            actor,
        }
    }

    /// Returns `Some(self)` only when both `binding_id` and `thread_uuid` match the active call's
    /// verified scope.
    pub fn matching_scope(&self, binding_id: &str, thread_uuid: &str) -> Option<&Self> {
        if self.binding_id == binding_id && self.thread_uuid == thread_uuid {
            Some(self)
        } else {
            None
        }
    }

    /// Attaches or replaces sanitized configured `selected_model` and `selected_effort` metadata
    /// from verified exact-thread native metadata while keeping runtime-observed `model` and
    /// `effort` `None`.
    pub fn with_selected_model(
        mut self,
        selected_model: Option<&str>,
        selected_effort: Option<&str>,
    ) -> Self {
        self.actor = self
            .actor
            .with_selected_model(selected_model, selected_effort);
        self
    }

    /// Clears configured `selected_model` and `selected_effort` when a live metadata refresh is
    /// unavailable or fails validation so stale selections are never carried forward as current.
    pub fn clear_selected_model(&mut self) {
        self.actor.selected_model = None;
        self.actor.selected_effort = None;
    }

    /// Updates the sanitized thread title and configured `selected_model` / `selected_effort`
    /// from a verified exact-thread native metadata read.
    pub fn refresh_thread_metadata(
        &mut self,
        thread_title: Option<&str>,
        selected_model: Option<&str>,
        selected_effort: Option<&str>,
    ) {
        if let Some(title) = thread_title {
            let sanitized = sanitize_observation_label(title, "Codex chat");
            self.thread_label = sanitized.clone();
            self.actor.label = Some(format!("Codex · {sanitized}"));
        }
        self.actor.selected_model = sanitize_observation_selection_token(selected_model);
        self.actor.selected_effort = sanitize_observation_selection_token(selected_effort);
    }
}

/// Per-call token usage and provenance metadata.
///
/// Values are populated only when actually reported by the provider or cache metadata; never
/// inferred or summed across parent and child calls.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservationUsage {
    /// Reported input tokens, or `None` when unknown.
    pub input_tokens: Option<u64>,
    /// Reported output tokens, or `None` when unknown.
    pub output_tokens: Option<u64>,
    /// Reported cache-read tokens, or `None` when unknown.
    pub cache_read_tokens: Option<u64>,
    /// Reported total tokens, or `None` when unknown.
    pub total_tokens: Option<u64>,
    /// Provenance description (for example `cache_hit`, `network_response`, or `unreported`).
    pub provenance: String,
}

/// Delivery lifecycle stage for an [`ObservationDelivery`] record.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObservationDeliveryStage {
    /// A worker or operation produced a durable result ready for delivery.
    ResultReady,
    /// A wake-up notice was submitted to the native notification channel.
    NotificationSubmitted,
    /// An event batch was pulled/delivered over a scoped binding.
    BatchDelivered,
    /// An event batch was durably acknowledged up to a covered sequence number.
    BatchAcknowledged,
    /// A synchronous CLI, MCP, or Jev API response was returned to the caller.
    ResponseReturned,
    /// Delivery state is uncertain after process loss or in-flight interruption.
    Unknown,
    /// Delivery or notification submission failed.
    Failed,
}

impl ObservationDeliveryStage {
    /// Returns the canonical `snake_case` wire representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ResultReady => "result_ready",
            Self::NotificationSubmitted => "notification_submitted",
            Self::BatchDelivered => "batch_delivered",
            Self::BatchAcknowledged => "batch_acknowledged",
            Self::ResponseReturned => "response_returned",
            Self::Unknown => "unknown",
            Self::Failed => "failed",
        }
    }
}

/// Separate delivery/return lifecycle event attached to an [`ObservationRequest`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservationDelivery {
    /// Delivery stage.
    pub stage: ObservationDeliveryStage,
    /// Timestamp in milliseconds since the Unix epoch when known.
    pub at_ms: Option<i64>,
    /// Sanitized human-readable summary of the delivery event.
    pub summary: String,
    /// Recipient identifier (such as `binding_id`), never claiming an unverified human/chat reader.
    pub recipient: Option<String>,
}

/// Execution state for an [`ObservationCall`] or [`ObservationRequest`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObservationCallState {
    /// Queued and awaiting execution.
    Queued,
    /// Currently executing with a live process or active claim.
    Running,
    /// Waiting for user input or approval.
    WaitingForUser,
    /// Execution finished with a zero exit code or completed receipt (not equivalent to review acceptance).
    Completed,
    /// Output is ready for review and awaiting a valid current-candidate review receipt.
    ReadyForReview,
    /// Execution or validation failed.
    Failed,
    /// Execution was explicitly cancelled.
    Cancelled,
    /// Execution outcome is unknown (e.g., process loss without a completion receipt).
    Unknown,
}

impl ObservationCallState {
    /// Returns the canonical `snake_case` wire representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::WaitingForUser => "waiting_for_user",
            Self::Completed => "completed",
            Self::ReadyForReview => "ready_for_review",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::Unknown => "unknown",
        }
    }

    /// Returns `true` if the state represents an active (non-terminal) call.
    pub const fn is_active(self) -> bool {
        matches!(self, Self::Queued | Self::Running | Self::WaitingForUser)
    }
}

/// Child tool, role, or worker call under an [`ObservationRequest`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservationCall {
    /// Stable call identifier within the source.
    pub id: String,
    /// Human-readable call title.
    pub title: String,
    /// Current state of the child call.
    pub state: ObservationCallState,
    /// Executor metadata when applicable.
    pub executor: Option<ObservationExecutor>,
    /// Measured start timestamp in milliseconds since the Unix epoch.
    pub started_at_ms: Option<i64>,
    /// Measured finish timestamp in milliseconds since the Unix epoch.
    pub finished_at_ms: Option<i64>,
    /// Measured duration in milliseconds (`finished_at_ms - started_at_ms` when both are known).
    pub duration_ms: Option<i64>,
    /// Reported per-call token usage, or `None` when unknown.
    pub usage: Option<ObservationUsage>,
    /// Sanitized call summary.
    pub summary: Option<String>,
}

/// Durable parent request entry in the observation feed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservationRequest {
    /// Source identifier scoping `id` and `job_id`.
    pub source_id: String,
    /// Request identifier within `source_id`.
    pub id: String,
    /// Associated job identifier within `source_id` when correlated; `None` when unlinked.
    pub job_id: Option<String>,
    /// Optional parent request identifier when correlated.
    pub parent_request_id: Option<String>,
    /// Human-readable request title.
    pub title: String,
    /// Canonical safe operation label.
    pub operation: String,
    /// Project label for display.
    pub project_label: String,
    /// Validated canonical project path for this request when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_path: Option<String>,
    /// Scoped software `binding_id` when bound.
    pub binding_id: Option<String>,
    /// Validated `thread_uuid` when bound.
    pub thread_uuid: Option<String>,
    /// Human-readable thread/binding label when known.
    pub thread_label: Option<String>,
    /// Current state of the request.
    pub state: ObservationCallState,
    /// Measured start timestamp in milliseconds since the Unix epoch.
    pub started_at_ms: Option<i64>,
    /// Measured finish timestamp in milliseconds since the Unix epoch.
    pub finished_at_ms: Option<i64>,
    /// Latest update timestamp in milliseconds since the Unix epoch.
    pub updated_at_ms: i64,
    /// Measured duration in milliseconds when both start and finish timestamps are known.
    pub duration_ms: Option<i64>,
    /// Requester / actor metadata and provenance.
    pub actor: ObservationActor,
    /// Executor metadata when applicable.
    pub executor: Option<ObservationExecutor>,
    /// Direct request token usage (never summing child usage twice).
    pub usage: Option<ObservationUsage>,
    /// Ordered delivery stages recorded for this request.
    pub delivery: Vec<ObservationDelivery>,
    /// Causal child calls (tools, role steps, worker runs).
    pub children: Vec<ObservationCall>,
    /// Total count of causal child calls.
    pub children_count: usize,
    /// Sanitized request summary.
    pub summary: Option<String>,
}

/// Task summary within an [`ObservationJob`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservationTask {
    /// Task identifier within the plan/job.
    pub id: String,
    /// Human-readable task title.
    pub title: String,
    /// Truthful task status (`pending`, `running`, `ready_for_review`, `completed`, `accepted`, `failed`, `unknown`, etc.).
    pub status: String,
    /// Task IDs that this task depends on.
    pub depends_on: Vec<String>,
}

/// High-level lifecycle state of an [`ObservationJob`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObservationJobState {
    /// Plan is being drafted or proposed.
    Planning,
    /// Plan is approved and ready for execution.
    Ready,
    /// One or more tasks or role steps are actively running.
    Running,
    /// Work is awaiting review or in an active review cycle.
    Reviewing,
    /// Job is blocked on user approval, decision, or question response.
    NeedsUser,
    /// Job has completed with verified acceptance/review evidence where applicable.
    Completed,
    /// Job execution or review failed or was rejected.
    Failed,
    /// Job state is uncertain (for example after host/worker loss).
    Unknown,
}

impl ObservationJobState {
    /// Returns the canonical `snake_case` wire representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Planning => "planning",
            Self::Ready => "ready",
            Self::Running => "running",
            Self::Reviewing => "reviewing",
            Self::NeedsUser => "needs_user",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Unknown => "unknown",
        }
    }
}

/// Durable job projection scoped by `(source_id, id)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservationJob {
    /// Source identifier scoping `id`.
    pub source_id: String,
    /// Job identifier within `source_id` (typically the durable `plan_id`).
    pub id: String,
    /// Human-readable project label.
    pub project_label: String,
    /// Canonical project path when known.
    pub project_path: Option<String>,
    /// Human-readable job/plan title.
    pub title: String,
    /// Bound `thread_uuid` when known.
    pub thread_uuid: Option<String>,
    /// Bound human-readable thread label when known.
    pub thread_label: Option<String>,
    /// Scoped `binding_id` when known.
    pub binding_id: Option<String>,
    /// Durable `plan_id` when backed by a plan.
    pub plan_id: Option<String>,
    /// Latest or active plan revision number when backed by a plan.
    pub plan_revision: Option<u64>,
    /// High-level job state.
    pub state: ObservationJobState,
    /// Truthful approval status (`draft`, `pending_approval`, `approved`, `superseded`, `revoked`, `expired`, `rejected`, `unapproved`).
    pub approval_status: String,
    /// Truthful execution status (`not_started`, `running`, `ready_for_review`, `completed`, `accepted`, `failed`, `stopped`, `unknown`).
    pub execution_status: String,
    /// Truthful review state (`pending_review`, `review_passed`, `changes_requested`, `unresolved`, `invalidated`, `unknown`, or `None`).
    pub review_state: Option<String>,
    /// Latest update timestamp in milliseconds since the Unix epoch.
    pub updated_at_ms: Option<i64>,
    /// Count of currently active calls for this job.
    pub active_call_count: usize,
    /// Tasks belonging to this job.
    pub tasks: Vec<ObservationTask>,
    /// Sanitized job summary.
    pub summary: Option<String>,
}

/// Structured provenance context for a single read-only observation warning.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservationWarningContext {
    /// Sanitized warning message matching an entry in [`ObservationSnapshot::warnings`].
    pub warning: String,
    /// Validated registry observation source identifier (`src_...`) when the warning originated from a specific source, or `None` for global/registry/snapshot warnings.
    pub source_id: Option<String>,
    /// Subsystem origin token (`registry`, `jobs`, `journal`, `requests`, or `snapshot`).
    pub origin: String,
}

/// Read-only point-in-time observation snapshot returned to the desktop UI.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservationSnapshot {
    /// Wire schema version (`1`).
    pub schema_version: u32,
    /// Snapshot generation timestamp in milliseconds since the Unix epoch.
    pub generated_at_ms: i64,
    /// Configured and linked observation sources.
    pub sources: Vec<ObservationSource>,
    /// Projected jobs across available sources (filtered by `source_id` / `job_id` when requested).
    pub jobs: Vec<ObservationJob>,
    /// Paginated requests across available sources (filtered by `source_id` / `job_id` when requested).
    pub requests: Vec<ObservationRequest>,
    /// Opaque pagination cursor for the next page of requests, or `None` when at the end.
    pub next_cursor: Option<String>,
    /// Whether additional request pages exist beyond `requests`.
    pub has_more: bool,
    /// Whether additional jobs exist beyond the bounded `jobs` cap.
    pub jobs_has_more: bool,
    /// Per-source or journal warnings encountered during read-only projection.
    pub warnings: Vec<String>,
    /// Optional structured provenance contexts for entries in [`Self::warnings`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warning_contexts: Vec<ObservationWarningContext>,
}

/// Optional filter and pagination arguments for `ipcObservationSnapshot`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservationSnapshotRequest {
    /// Optional source filter (`source_id`).
    #[serde(default)]
    pub source_id: Option<String>,
    /// Optional job filter (`job_id`).
    #[serde(default)]
    pub job_id: Option<String>,
    /// Optional pagination cursor from a previous [`ObservationSnapshot::next_cursor`].
    #[serde(default)]
    pub cursor: Option<String>,
    /// Optional maximum number of requests to return in this page.
    #[serde(default)]
    pub limit: Option<usize>,
}

/// Lifecycle phase of an append-only [`ObservationJournalRecord`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObservationRecordPhase {
    /// Recorded immediately at request/call entry or spawn before execution completes.
    Entry,
    /// Recorded on intermediate progress, child call updates, or delivery events.
    Progress,
    /// Recorded when the request/call finishes (completed, failed, cancelled, or unknown).
    Finish,
}

/// OS process instance identity proof combining PID, kernel boot ID, and process start ticks.
///
/// Used to verify that an in-flight journal record still belongs to the exact same running OS
/// process rather than a reused PID.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservationProcessInstance {
    /// Operating system process identifier (`PID`).
    pub pid: u32,
    /// Kernel boot identifier from `/proc/sys/kernel/random/boot_id`.
    pub boot_id: String,
    /// Process start time in clock ticks since boot (field 22 of `/proc/<pid>/stat`).
    pub start_ticks: u64,
}

/// Append-only journal record persisted in `observation-journal.jsonl`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObservationJournalRecord {
    /// Unique record identifier (`obsrec_<uuid>`).
    pub record_id: String,
    /// Stable parent or standalone request identifier (`obsreq_<uuid>`).
    pub request_id: String,
    /// Optional parent request identifier when this request was spawned inside another request.
    ///
    /// Untrusted correlation hint only; never proves execution, actor, binding, thread, or job authority.
    #[serde(default)]
    pub parent_request_id: Option<String>,
    /// Optional child call identifier (`obsc_<uuid>`) when this record updates a child [`ObservationCall`].
    #[serde(default)]
    pub call_id: Option<String>,
    /// Entry, progress, or finish phase.
    pub phase: ObservationRecordPhase,
    /// Timestamp in milliseconds since the Unix epoch.
    pub at_ms: i64,
    /// OS process ID that wrote the record (diagnostic only; never sufficient alone to claim `Running`).
    #[serde(default)]
    pub pid: Option<u32>,
    /// Optional OS process-instance proof (`pid`, `boot_id`, and `start_ticks`) used to detect PID reuse and process loss.
    #[serde(default)]
    pub process_instance: Option<ObservationProcessInstance>,
    /// Optional project label known at the boundary.
    #[serde(default)]
    pub project_label: Option<String>,
    /// Optional canonical project path known at the boundary.
    #[serde(default)]
    pub project_path: Option<String>,
    /// Optional scoped `binding_id`.
    #[serde(default)]
    pub binding_id: Option<String>,
    /// Optional validated `thread_uuid`.
    #[serde(default)]
    pub thread_uuid: Option<String>,
    /// Optional human-readable thread label.
    #[serde(default)]
    pub thread_label: Option<String>,
    /// Optional correlated `job_id`.
    #[serde(default)]
    pub job_id: Option<String>,
    /// Optional correlated `plan_id`.
    ///
    /// Untrusted correlation hint unless verified against a real plan/binding/receipt.
    #[serde(default)]
    pub plan_id: Option<String>,
    /// Optional correlated `task_id`.
    #[serde(default)]
    pub task_id: Option<String>,
    /// Optional correlated `approval_id`.
    #[serde(default)]
    pub approval_id: Option<String>,
    /// Canonical safe operation name (e.g. `context.workflow.propose`).
    pub operation: String,
    /// Safe human-readable title.
    pub title: String,
    /// Observed state at this phase.
    pub state: ObservationCallState,
    /// Optional actor metadata.
    #[serde(default)]
    pub actor: Option<ObservationActor>,
    /// Optional executor metadata.
    #[serde(default)]
    pub executor: Option<ObservationExecutor>,
    /// Optional actual token usage metadata.
    #[serde(default)]
    pub usage: Option<ObservationUsage>,
    /// Delivery stages recorded at this phase.
    #[serde(default)]
    pub delivery: Vec<ObservationDelivery>,
    /// Sanitized summary (never raw prompts, secrets, or conversation bodies).
    #[serde(default)]
    pub summary: Option<String>,
}

impl ObservationJournalRecord {
    /// Returns `true` only when this record carries a valid [`ObservationProcessInstance`] proof
    /// that matches any recorded `pid` and is currently alive on this host.
    ///
    /// A bare `pid` without `process_instance` proof never returns `true`.
    pub fn has_live_process_instance(&self) -> bool {
        let Some(instance) = &self.process_instance else {
            return false;
        };
        if let Some(pid) = self.pid {
            if pid != instance.pid {
                return false;
            }
        }
        is_process_instance_alive(instance)
    }

    /// Resolves the truthful state for an in-flight (non-finish) journal record.
    ///
    /// If the record state is active (`Queued`, `Running`, or `WaitingForUser`) and the record
    /// phase is not `Finish`, the state remains active only when backed by either a live
    /// [`ObservationProcessInstance`] proof or an independent active worker DB receipt.
    /// Otherwise, it degrades to [`ObservationCallState::Unknown`].
    pub fn resolve_in_flight_state(&self, has_active_worker_receipt: bool) -> ObservationCallState {
        if self.phase != ObservationRecordPhase::Finish && self.state.is_active() {
            // A long-lived MCP server can outlive a cancelled request future.
            let one_shot_process_is_live =
                !self.operation.starts_with("mcp.") && self.has_live_process_instance();
            if one_shot_process_is_live || has_active_worker_receipt {
                self.state
            } else {
                ObservationCallState::Unknown
            }
        } else {
            self.state
        }
    }
}

/// Errors produced when reading or appending to the observation journal.
#[derive(Debug, Error)]
pub enum ObservationJournalError {
    /// Target directory or journal file failed private non-symlink validation.
    #[error("observation journal path failed security validation: {0}")]
    SecurityViolation(String),
    /// Journal file exceeds the bounded read limit.
    #[error("observation journal exceeds maximum size limit")]
    JournalTooLarge,
    /// Serialized journal line exceeds the bounded line limit.
    #[error("observation journal record exceeds maximum line size")]
    RecordTooLarge,
    /// Underlying filesystem I/O error.
    #[error("observation journal I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// JSON serialization error.
    #[error("observation journal serialization error: {0}")]
    Json(#[from] serde_json::Error),
}

/// Generates a fresh prefixed observation identifier (`<prefix>_<uuid>`).
pub fn generate_observation_id(prefix: &str) -> String {
    format!("{prefix}_{}", Uuid::new_v4().simple())
}

/// Returns the current system clock timestamp in milliseconds since the Unix epoch.
pub fn current_observation_time_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

fn contains_sk_prefix_marker(lower: &str) -> bool {
    let bytes = lower.as_bytes();
    bytes.windows(3).enumerate().any(|(idx, window)| {
        window == b"sk-" && (idx == 0 || !bytes[idx - 1].is_ascii_alphanumeric())
    })
}

fn contains_sensitive_marker(lower: &str) -> bool {
    contains_sk_prefix_marker(lower)
        || lower.contains("bearer")
        || lower.contains("api_key")
        || lower.contains("apikey")
        || lower.contains("authorization")
        || lower.contains("secret")
        || lower.contains("password")
        || lower.contains("token")
        || lower.contains("prompt")
        || lower.contains("instruction")
}

/// Validates an optional correlation identifier (`plan_id`, `parent_request_id`, `job_id`, etc.).
///
/// Permits only bounded ASCII identifiers (`1..=128` chars in `[A-Za-z0-9_.:-]`) that do not
/// contain sensitive or secret-like markers. Returns `None` if the input is empty or invalid.
pub fn validate_correlation_id(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 128 {
        return None;
    }
    if !trimmed
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b':'))
    {
        return None;
    }
    if contains_sensitive_marker(&trimmed.to_ascii_lowercase()) {
        return None;
    }
    Some(trimmed.to_string())
}

#[cfg(test)]
mod correlation_marker_regression_tests {
    use super::{contains_sensitive_marker, sanitize_observation_summary, validate_correlation_id};

    #[test]
    fn preserves_ordinary_task_correlation_ids_while_rejecting_sensitive_markers() {
        for valid in [
            "task-obs-main",
            "task-root-a",
            "task-0123456789abcdef0123456789abcdef",
            "plan_01:step.2",
        ] {
            assert_eq!(
                validate_correlation_id(valid),
                Some(valid.to_string()),
                "expected valid correlation id to be preserved: {valid}"
            );
        }

        for sk_secret in [
            "sk-1234567890abcdef",
            "SK-UPPER-123456",
            "prefix:sk-123456",
            "task-sk-123456",
            "scope_sk-123456",
            "nested.sk-123456",
        ] {
            assert_eq!(
                validate_correlation_id(sk_secret),
                None,
                "expected sk- token-boundary marker to be rejected: {sk_secret}"
            );
        }

        assert!(contains_sensitive_marker("sk-live-key"));
        assert!(contains_sensitive_marker("prefix:sk-live-key"));
        assert!(contains_sensitive_marker("task-sk-live-key"));
        assert!(contains_sensitive_marker("env_sk-live-key"));
        assert!(!contains_sensitive_marker("task-obs-main"));
        assert!(!contains_sensitive_marker("task-root-a"));
        assert_eq!(
            sanitize_observation_summary("task=task-obs-main duration_ms=7"),
            "task=task-obs-main duration_ms=7"
        );
        assert_eq!(
            sanitize_observation_summary("value=sk-1234567890abcdef duration_ms=7"),
            "[redacted sensitive metadata]"
        );

        for other_sensitive in [
            "bearer-xyz",
            "my_api_key_1",
            "apikey:123",
            "authorization-1",
            "task-secret-1",
            "password-1",
            "task-token-1",
            "prompt-1",
            "instruction-1",
        ] {
            assert_eq!(
                validate_correlation_id(other_sensitive),
                None,
                "expected sensitive marker to be rejected: {other_sensitive}"
            );
        }

        let max_len_id = "a".repeat(128);
        let over_len_id = "a".repeat(129);
        assert_eq!(validate_correlation_id(&max_len_id), Some(max_len_id));
        assert_eq!(validate_correlation_id(&over_len_id), None);
        assert_eq!(validate_correlation_id(""), None);
        assert_eq!(validate_correlation_id("   "), None);
        assert_eq!(validate_correlation_id("task/obs"), None);
        assert_eq!(validate_correlation_id("task obs"), None);
    }
}

/// Reads optional untrusted parent-request correlation from the process environment.
pub fn read_env_parent_request_id() -> Option<String> {
    std::env::var(ENV_OBSERVATION_PARENT_REQUEST_ID)
        .ok()
        .and_then(|v| validate_correlation_id(&v))
}

/// Reads optional untrusted plan correlation from the process environment.
pub fn read_env_plan_id() -> Option<String> {
    std::env::var(ENV_OBSERVATION_PLAN_ID)
        .ok()
        .and_then(|v| validate_correlation_id(&v))
}

/// Sanitizes a short metadata summary, stripping control characters, newlines, and secret-like
/// patterns and truncating to [`MAX_OBSERVATION_SUMMARY_CHARS`].
pub fn sanitize_observation_summary(raw: &str) -> String {
    let collapsed: String = raw
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");

    let lower = collapsed.to_ascii_lowercase();
    if contains_sk_prefix_marker(&lower)
        || lower.contains("bearer ")
        || lower.contains("api_key")
        || lower.contains("apikey")
        || lower.contains("authorization:")
        || lower.contains("secret")
        || lower.contains("password")
    {
        return "[redacted sensitive metadata]".to_string();
    }

    if collapsed.chars().count() <= MAX_OBSERVATION_SUMMARY_CHARS {
        collapsed
    } else {
        let mut truncated: String = collapsed
            .chars()
            .take(MAX_OBSERVATION_SUMMARY_CHARS)
            .collect();
        truncated.push_str("...");
        truncated
    }
}

/// Extracted safe metadata from a CLI invocation argv slice.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SafeArgvMetadata {
    /// Canonical operation name (e.g. `context.workflow.propose`).
    pub operation: String,
    /// Human-readable title for the operation.
    pub title: String,
    /// Optional validated `plan_id` extracted from `--plan-id` or environment correlation.
    pub plan_id: Option<String>,
    /// Optional validated `approval_id` extracted from `--approval-id`.
    pub approval_id: Option<String>,
    /// Optional validated `task_id` extracted from `--task-id`.
    pub task_id: Option<String>,
    /// Optional validated `binding_id` extracted from `--binding-id`.
    pub binding_id: Option<String>,
    /// Optional validated `parent_request_id` extracted from `--parent-request-id` or environment.
    pub parent_request_id: Option<String>,
    /// Optional workflow role extracted from `--role`.
    pub role: Option<String>,
    /// Optional difficulty extracted from `--difficulty`.
    pub difficulty: Option<String>,
    /// Safe summary describing only the operation and safe flags (never prompts or free-text values).
    pub safe_summary: String,
}

fn is_safe_cli_subcommand(s: &str) -> bool {
    matches!(
        s,
        "ack"
            | "activity"
            | "admit"
            | "advance"
            | "approve"
            | "cancel"
            | "catalog"
            | "change-preview"
            | "change-record"
            | "change-resolve"
            | "changes"
            | "check"
            | "claim"
            | "classify"
            | "complete"
            | "create"
            | "dispatch"
            | "doctor"
            | "fail"
            | "get"
            | "get-plan"
            | "guide"
            | "handoff"
            | "heartbeat"
            | "help"
            | "inspect"
            | "integrate"
            | "invoke"
            | "list"
            | "list-changes"
            | "list-plans"
            | "models"
            | "notification-status"
            | "poll"
            | "preflight"
            | "preview"
            | "preview-change"
            | "progress"
            | "propose"
            | "publish"
            | "pull"
            | "rearm-notification"
            | "reconcile"
            | "record"
            | "record-change"
            | "reject"
            | "replan"
            | "reserve-closure"
            | "resolve-change"
            | "review"
            | "revise"
            | "run"
            | "save-draft"
            | "session"
            | "start"
            | "status"
            | "stop"
            | "submit"
            | "task"
            | "verify"
            | "version"
    )
}

/// Extracts only safe operation labels and structural ID flags from an operator CLI `argv` slice.
///
/// Explicitly ignores and never logs `--request` / `--request-file` paths or contents, `--summary`,
/// `--reason`, `--instruction`, `--prompt`, `--answer`, secrets, unknown flags/values, or free-text
/// positional arguments.
pub fn sanitize_cli_argv_metadata(
    boundary_prefix: &str,
    subcommand_group: &str,
    forwarded_args: &[String],
) -> SafeArgvMetadata {
    let matched_subcommand = forwarded_args.first().and_then(|s| {
        let clean = s.trim();
        if is_safe_cli_subcommand(clean) {
            Some(clean.to_string())
        } else {
            None
        }
    });
    let mut idx = if matched_subcommand.is_some() { 1 } else { 0 };
    let subcommand = matched_subcommand.unwrap_or_else(|| "invoke".to_string());

    let operation = if boundary_prefix.is_empty() {
        format!("{subcommand_group}.{subcommand}")
    } else {
        format!("{boundary_prefix}.{subcommand_group}.{subcommand}")
    };

    let title = format!(
        "{} {}",
        subcommand_group.replace('_', " "),
        subcommand.replace('-', " ")
    );

    let mut plan_id = read_env_plan_id();
    let mut approval_id = None;
    let mut task_id = None;
    let mut binding_id = None;
    let mut parent_request_id = read_env_parent_request_id();
    let mut role = None;
    let mut difficulty = None;
    let mut safe_flags = Vec::new();

    while idx < forwarded_args.len() {
        let token = forwarded_args[idx].trim();
        let (flag, inline_val) = match token.split_once('=') {
            Some((f, v)) if f.starts_with("--") => (f, Some(v)),
            _ => (token, None),
        };
        let step = if inline_val.is_some() { 1 } else { 2 };
        let next_val = || -> Option<&str> {
            match inline_val {
                Some(v) => Some(v),
                None => forwarded_args.get(idx + 1).map(String::as_str),
            }
        };

        match flag {
            "--plan-id" => {
                if let Some(val) = next_val().and_then(validate_correlation_id) {
                    safe_flags.push(format!("plan_id={val}"));
                    plan_id = Some(val);
                }
                idx += step;
            }
            "--approval-id" => {
                if let Some(val) = next_val().and_then(validate_correlation_id) {
                    safe_flags.push(format!("approval_id={val}"));
                    approval_id = Some(val);
                }
                idx += step;
            }
            "--task-id" => {
                if let Some(val) = next_val().and_then(validate_correlation_id) {
                    safe_flags.push(format!("task_id={val}"));
                    task_id = Some(val);
                }
                idx += step;
            }
            "--binding-id" | "--binding" => {
                if let Some(val) = next_val().and_then(validate_correlation_id) {
                    safe_flags.push(format!("binding_id={val}"));
                    binding_id = Some(val);
                }
                idx += step;
            }
            "--parent-request-id" => {
                if let Some(val) = next_val().and_then(validate_correlation_id) {
                    parent_request_id = Some(val);
                }
                idx += step;
            }
            "--cycle-id" | "--handoff-id" | "--batch-id" | "--worktree-id" => {
                if let Some(val) = next_val().and_then(validate_correlation_id) {
                    let key = flag.trim_start_matches("--").replace('-', "_");
                    safe_flags.push(format!("{key}={val}"));
                }
                idx += step;
            }
            "--role" => {
                if let Some(val) = next_val().and_then(validate_correlation_id) {
                    safe_flags.push(format!("role={val}"));
                    role = Some(val);
                }
                idx += step;
            }
            "--difficulty" => {
                if let Some(val) = next_val().and_then(validate_correlation_id) {
                    safe_flags.push(format!("difficulty={val}"));
                    difficulty = Some(val);
                }
                idx += step;
            }
            "--outcome" | "--verdict" | "--kind" => {
                if let Some(val) = next_val().and_then(validate_correlation_id) {
                    let key = flag.trim_start_matches("--").replace('-', "_");
                    safe_flags.push(format!("{key}={val}"));
                }
                idx += step;
            }
            "--expected-revision"
            | "--revision"
            | "--after-seq"
            | "--up-to-seq"
            | "--limit"
            | "--max-batch-bytes" => {
                if let Some(val) = next_val() {
                    let clean_val = val.trim();
                    if !clean_val.is_empty()
                        && clean_val.len() <= 20
                        && clean_val.bytes().all(|b| b.is_ascii_digit())
                    {
                        let key = flag.trim_start_matches("--").replace('-', "_");
                        safe_flags.push(format!("{key}={clean_val}"));
                    }
                }
                idx += step;
            }
            "--request-file" | "--request" => {
                safe_flags.push("request_file=[redacted_path]".to_string());
                idx += step;
            }
            "--summary" | "--reason" | "--instruction" | "--prompt" | "--answer" | "--context"
            | "--policy" | "--task-summary" => {
                // Never log free-text user/worker prose or file paths from argv.
                idx += step;
            }
            _ if flag.starts_with("--")
                && inline_val.is_none()
                && forwarded_args
                    .get(idx + 1)
                    .is_some_and(|next| !next.trim().starts_with('-')) =>
            {
                // Skip an unknown flag's possible value rather than logging it.
                idx += 2;
            }
            _ => {
                idx += 1;
            }
        }
    }

    let safe_summary = if safe_flags.is_empty() {
        format!("Operation {operation}")
    } else {
        format!("Operation {operation} ({})", safe_flags.join(", "))
    };

    SafeArgvMetadata {
        operation,
        title,
        plan_id,
        approval_id,
        task_id,
        binding_id,
        parent_request_id,
        role,
        difficulty,
        safe_summary,
    }
}

fn read_linux_process_instance(pid: u32) -> Option<ObservationProcessInstance> {
    if pid == 0 {
        return None;
    }
    let proc_root = Path::new("/proc");
    if !proc_root.is_dir() {
        return None;
    }
    let boot_id = fs::read_to_string(proc_root.join("sys/kernel/random/boot_id"))
        .ok()
        .map(|s| s.trim().to_string())?;
    if boot_id.is_empty() || boot_id.len() > 128 || !boot_id.bytes().all(|b| b.is_ascii_graphic()) {
        return None;
    }

    let stat = fs::read_to_string(proc_root.join(pid.to_string()).join("stat")).ok()?;
    let rparen = stat.rfind(')')?;
    let after = stat.get(rparen + 1..)?.trim_start();
    let mut fields = after.split_whitespace();
    let state = fields.next()?;
    if state.starts_with('Z') || state.starts_with('X') || state.starts_with('x') {
        return None;
    }
    // Field 3 is `state` (consumed above). Field 22 is `starttime`, 18 fields after `state`.
    let start_ticks = fields.nth(18)?.parse::<u64>().ok()?;

    Some(ObservationProcessInstance {
        pid,
        boot_id,
        start_ticks,
    })
}

/// Captures the current OS process instance proof (`pid`, kernel `boot_id`, and Linux start ticks)
/// when available on the host platform.
pub fn current_process_instance() -> Option<ObservationProcessInstance> {
    read_linux_process_instance(std::process::id())
}

/// Verifies whether `expected` matches the currently running OS process instance on this host.
///
/// Returns `true` only when `/proc/<pid>` is alive (not zombie/dead) and both the kernel
/// `boot_id` and process `start_ticks` match `expected`.
pub fn is_process_instance_alive(expected: &ObservationProcessInstance) -> bool {
    if expected.pid == 0 || expected.boot_id.trim().is_empty() {
        return false;
    }
    match read_linux_process_instance(expected.pid) {
        Some(actual) => actual == *expected,
        None => false,
    }
}

/// Diagnostic helper checking whether a local OS process ID exists in `/proc/<pid>` and is not a
/// zombie.
///
/// Because OS PIDs can be reused, callers must never use `is_local_process_alive` alone to claim a
/// call or job is `Running`; use [`is_process_instance_alive`] instead.
pub fn is_local_process_alive(pid: u32) -> bool {
    if pid == 0 {
        return false;
    }
    let proc_root = Path::new("/proc");
    if !proc_root.is_dir() {
        return false;
    }
    let proc_pid = proc_root.join(pid.to_string());
    if !proc_pid.exists() {
        return false;
    }
    if let Ok(stat) = fs::read_to_string(proc_pid.join("stat")) {
        if let Some(rparen) = stat.rfind(')') {
            let after = stat[rparen + 1..].trim_start();
            if after.starts_with('Z') || after.starts_with('X') || after.starts_with('x') {
                return false;
            }
        }
    }
    true
}

fn validate_private_dir_metadata(dir: &Path) -> Result<fs::Metadata, ObservationJournalError> {
    if !dir.is_absolute() {
        return Err(ObservationJournalError::SecurityViolation(
            "directory path must be absolute".to_string(),
        ));
    }
    let mut current = std::path::PathBuf::new();
    for component in dir.components() {
        use std::path::Component;
        match component {
            Component::RootDir => current.push("/"),
            Component::Normal(part) => {
                current.push(part);
                let meta = fs::symlink_metadata(&current)?;
                if meta.file_type().is_symlink() {
                    return Err(ObservationJournalError::SecurityViolation(
                        "directory path must not contain symlinks".to_string(),
                    ));
                }
                if !meta.file_type().is_dir() {
                    return Err(ObservationJournalError::SecurityViolation(
                        "path component is not a directory".to_string(),
                    ));
                }
            }
            _ => {
                return Err(ObservationJournalError::SecurityViolation(
                    "directory path must not contain relative or traversal components".to_string(),
                ));
            }
        }
    }

    let meta = fs::symlink_metadata(dir)?;
    verify_private_dir_metadata(&meta)?;

    Ok(meta)
}

fn verify_private_dir_metadata(meta: &fs::Metadata) -> Result<(), ObservationJournalError> {
    if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
        return Err(ObservationJournalError::SecurityViolation(
            "directory path must reference a non-symlink directory".to_string(),
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let mode = meta.permissions().mode() & 0o777;
        if mode != 0o700 {
            return Err(ObservationJournalError::SecurityViolation(format!(
                "directory must have 0700 permissions, found {mode:04o}"
            )));
        }
        if let Ok(self_meta) = fs::metadata("/proc/self") {
            if meta.uid() != self_meta.uid() {
                return Err(ObservationJournalError::SecurityViolation(
                    "directory owner does not match current process owner".to_string(),
                ));
            }
        }
    }
    Ok(())
}

#[cfg(unix)]
fn open_verified_private_dir(
    dir: &Path,
    expected_meta: &fs::Metadata,
) -> Result<File, ObservationJournalError> {
    use std::os::unix::fs::OpenOptionsExt;

    let mut options = OpenOptions::new();
    options.read(true).custom_flags(libc_o_nofollow());
    let dir_file = options
        .open(dir)
        .map_err(|err| map_open_error(err, "observation journal directory"))?;
    let post_meta = dir_file.metadata()?;
    verify_private_dir_metadata(&post_meta)?;
    verify_same_file_identity(expected_meta, &post_meta, "observation journal directory")?;
    Ok(dir_file)
}

fn revalidate_private_dir_identity(
    dir: &Path,
    expected_dir_meta: &fs::Metadata,
    dir_file: Option<&File>,
) -> Result<(), ObservationJournalError> {
    let current_dir_meta = validate_private_dir_metadata(dir)?;
    verify_same_file_identity(
        expected_dir_meta,
        &current_dir_meta,
        "observation journal directory",
    )?;
    if let Some(dir_file) = dir_file {
        let handle_meta = dir_file.metadata()?;
        verify_private_dir_metadata(&handle_meta)?;
        verify_same_file_identity(
            expected_dir_meta,
            &handle_meta,
            "observation journal directory",
        )?;
    }
    Ok(())
}

fn verify_private_file_metadata(
    meta: &fs::Metadata,
    parent_meta: &fs::Metadata,
    label: &str,
) -> Result<(), ObservationJournalError> {
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return Err(ObservationJournalError::SecurityViolation(format!(
            "{label} must be a non-symlink regular file"
        )));
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let mode = meta.permissions().mode() & 0o777;
        if mode != 0o600 {
            return Err(ObservationJournalError::SecurityViolation(format!(
                "{label} must have 0600 permissions, found {mode:04o}"
            )));
        }
        if meta.uid() != parent_meta.uid() {
            return Err(ObservationJournalError::SecurityViolation(format!(
                "{label} owner does not match private parent directory owner"
            )));
        }
        if let Ok(self_meta) = fs::metadata("/proc/self") {
            if meta.uid() != self_meta.uid() {
                return Err(ObservationJournalError::SecurityViolation(format!(
                    "{label} owner does not match current process owner"
                )));
            }
        }
    }

    Ok(())
}

fn verify_same_file_identity(
    pre_meta: &fs::Metadata,
    post_meta: &fs::Metadata,
    label: &str,
) -> Result<(), ObservationJournalError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if pre_meta.dev() != post_meta.dev() || pre_meta.ino() != post_meta.ino() {
            return Err(ObservationJournalError::SecurityViolation(format!(
                "{label} dev/inode changed during open"
            )));
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (pre_meta, post_meta, label);
    }
    Ok(())
}

fn map_open_error(err: std::io::Error, label: &str) -> ObservationJournalError {
    #[cfg(unix)]
    {
        if err.raw_os_error() == Some(libc_eloop()) {
            return ObservationJournalError::SecurityViolation(format!(
                "{label} must not be a symlink"
            ));
        }
    }
    ObservationJournalError::Io(err)
}

fn open_verified_private_file_readonly(
    file_path: &Path,
    label: &str,
) -> Result<(File, fs::Metadata), ObservationJournalError> {
    let parent = file_path.parent().ok_or_else(|| {
        ObservationJournalError::SecurityViolation("file path has no parent directory".to_string())
    })?;
    let parent_meta = validate_private_dir_metadata(parent)?;
    let pre_meta = fs::symlink_metadata(file_path)?;
    verify_private_file_metadata(&pre_meta, &parent_meta, label)?;

    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc_o_nofollow());
    }

    let file = options
        .open(file_path)
        .map_err(|err| map_open_error(err, label))?;
    let post_meta = file.metadata()?;
    verify_private_file_metadata(&post_meta, &parent_meta, label)?;
    verify_same_file_identity(&pre_meta, &post_meta, label)?;

    Ok((file, post_meta))
}

/// Validates that `dir` is an existing, non-symlink private (`0700` on Unix) directory without
/// creating or modifying it.
pub fn validate_existing_private_dir_readonly(dir: &Path) -> Result<(), ObservationJournalError> {
    validate_private_dir_metadata(dir).map(|_| ())
}

/// Validates that `file_path` is an existing, non-symlink regular file with `0600` permissions on
/// Unix, matching private owner, and size at most `max_bytes`.
pub fn validate_existing_private_file_readonly(
    file_path: &Path,
    max_bytes: u64,
) -> Result<fs::Metadata, ObservationJournalError> {
    let (_file, post_meta) = open_verified_private_file_readonly(file_path, "file")?;
    if post_meta.len() > max_bytes {
        return Err(ObservationJournalError::JournalTooLarge);
    }
    Ok(post_meta)
}

const MAX_ACTIVE_JOURNAL_APPEND_LOCKS: usize = 1024;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum JournalIdentityKey {
    #[cfg(unix)]
    UnixDir(u64, u64),
    #[cfg(not(unix))]
    CanonicalDir(PathBuf),
}

fn derive_journal_identity_key(
    dir: &Path,
    dir_meta: &fs::Metadata,
) -> Result<JournalIdentityKey, ObservationJournalError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let _ = dir;
        Ok(JournalIdentityKey::UnixDir(dir_meta.dev(), dir_meta.ino()))
    }
    #[cfg(not(unix))]
    {
        let _ = dir_meta;
        let canonical = fs::canonicalize(dir)?;
        verify_private_dir_metadata(&fs::symlink_metadata(&canonical)?)?;
        Ok(JournalIdentityKey::CanonicalDir(canonical))
    }
}

type JournalLockMap = std::collections::BTreeMap<JournalIdentityKey, std::sync::Weak<Mutex<()>>>;

struct JournalAppendLockRegistry {
    entries: Mutex<JournalLockMap>,
    max_active: usize,
}

impl JournalAppendLockRegistry {
    const fn new(max_active: usize) -> Self {
        Self {
            entries: Mutex::new(std::collections::BTreeMap::new()),
            max_active,
        }
    }

    fn lock_entries(&self) -> std::sync::MutexGuard<'_, JournalLockMap> {
        match self.entries.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    fn lookup_or_insert(
        &self,
        key: &JournalIdentityKey,
    ) -> Result<std::sync::Arc<Mutex<()>>, ObservationJournalError> {
        let mut entries = self.lock_entries();

        if let Some(existing) = entries.get(key).and_then(std::sync::Weak::upgrade) {
            return Ok(existing);
        }

        entries.retain(|_, weak| weak.strong_count() > 0);

        if entries.len() >= self.max_active {
            return Err(ObservationJournalError::Io(std::io::Error::new(
                std::io::ErrorKind::WouldBlock,
                format!(
                    "active observation journal append lock registry capacity ({}) exceeded",
                    self.max_active
                ),
            )));
        }

        let lock = std::sync::Arc::new(Mutex::new(()));
        entries.insert(key.clone(), std::sync::Arc::downgrade(&lock));
        Ok(lock)
    }

    fn prune_if_dead(&self, key: &JournalIdentityKey) {
        let mut entries = self.lock_entries();
        if let Some(weak) = entries.get(key) {
            if weak.strong_count() == 0 {
                entries.remove(key);
            }
        }
    }

    #[cfg(test)]
    fn contains_key(&self, key: &JournalIdentityKey) -> bool {
        self.lock_entries().contains_key(key)
    }

    #[cfg(test)]
    fn tracked_entry_count(&self) -> usize {
        self.lock_entries().len()
    }
}

struct JournalRegistryCleanupGuard<'a> {
    registry: &'a JournalAppendLockRegistry,
    key: JournalIdentityKey,
}

impl Drop for JournalRegistryCleanupGuard<'_> {
    fn drop(&mut self) {
        self.registry.prune_if_dead(&self.key);
    }
}

static JOURNAL_APPEND_LOCKS: JournalAppendLockRegistry =
    JournalAppendLockRegistry::new(MAX_ACTIVE_JOURNAL_APPEND_LOCKS);

#[cfg(test)]
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct TestJournalLockingStageKey {
    dir: PathBuf,
    record_id: String,
}

#[cfg(test)]
type TestJournalLockingStageHookMap =
    std::collections::BTreeMap<TestJournalLockingStageKey, std::sync::mpsc::Sender<()>>;

#[cfg(test)]
static TEST_JOURNAL_LOCKING_STAGE_HOOKS: Mutex<TestJournalLockingStageHookMap> =
    Mutex::new(std::collections::BTreeMap::new());

#[cfg(test)]
fn notify_test_journal_locking_stage(dir: &Path, record_id: &str) {
    let mut hooks = match TEST_JOURNAL_LOCKING_STAGE_HOOKS.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    };
    if hooks.is_empty() {
        return;
    }
    let key = TestJournalLockingStageKey {
        dir: dir.to_path_buf(),
        record_id: record_id.to_string(),
    };
    if let Some(tx) = hooks.remove(&key) {
        let _ = tx.send(());
    }
}

/// Appends a single JSONL [`ObservationJournalRecord`] to `<dir>/observation-journal.jsonl`.
///
/// Requires `dir` to be an existing `0700` non-symlink directory. On Unix, opens a verified
/// parent-directory handle with `O_NOFOLLOW`, keeps it alive across the append, and revalidates
/// the directory path and handle identity (`dev+ino`, owner, and `0700` mode) before writing and
/// before completion so directory substitution is rejected. In-process append serialization is
/// scoped per verified journal directory identity (`dev+ino` on Unix; canonical directory path on
/// non-Unix) via a short-held, bounded weak registry so lock contention or `fsync` latency on one
/// journal never blocks appends to unrelated private journals, failing closed if active registry
/// capacity is exceeded rather than falling back to process-global serialization. Serializes the
/// complete JSONL line first, opens or creates the journal file with `0600` permissions and
/// `O_APPEND | O_NOFOLLOW`, verifies `fstat` regular file / owner / `0600` mode / matching
/// `dev+ino`, acquires an exclusive cross-process lock, repairs any missing trailing newline from
/// an interrupted prior write, writes the complete record line, flushes, syncs file data
/// (`sync_data`), and on Unix syncs parent directory metadata (`sync_all`, even when the journal
/// preexisted) before releasing the lock and returning `Ok(())`. Non-Unix targets preserve
/// file-data sync without directory-handle sync. These OS sync primitives provide software-level
/// crash/power-loss durability guarantees where honored by the underlying kernel and storage stack
/// (not verified by hardware power-cut testing or macOS/Windows platform acceptance).
pub fn append_journal_record(
    dir: &Path,
    record: &ObservationJournalRecord,
) -> Result<(), ObservationJournalError> {
    append_journal_record_with_locks(dir, record, &JOURNAL_APPEND_LOCKS)
}

fn append_journal_record_with_locks(
    dir: &Path,
    record: &ObservationJournalRecord,
    locks: &JournalAppendLockRegistry,
) -> Result<(), ObservationJournalError> {
    let dir_meta = validate_private_dir_metadata(dir)?;
    #[cfg(unix)]
    let dir_file = Some(open_verified_private_dir(dir, &dir_meta)?);
    #[cfg(not(unix))]
    let dir_file: Option<File> = None;
    let journal_key = derive_journal_identity_key(dir, &dir_meta)?;

    let mut line = serde_json::to_vec(record)?;
    line.push(b'\n');
    if line.len() > MAX_OBSERVATION_RECORD_LINE_BYTES {
        return Err(ObservationJournalError::RecordTooLarge);
    }

    // Reverse declaration drop order releases `file` and `_in_process_guard`, drops the strong
    // `Arc` in `journal_mutex`, prunes any dead weak entry via `_registry_cleanup`, and closes
    // `dir_file` last so `(dev, ino)` remains pinned in the kernel while `journal_mutex` is live.
    let _registry_cleanup = JournalRegistryCleanupGuard {
        registry: locks,
        key: journal_key,
    };
    let journal_mutex = locks.lookup_or_insert(&_registry_cleanup.key)?;
    let _in_process_guard = journal_mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());

    revalidate_private_dir_identity(dir, &dir_meta, dir_file.as_ref())?;

    let journal_path = dir.join(OBSERVATION_JOURNAL_FILE_NAME);
    let pre_meta = match fs::symlink_metadata(&journal_path) {
        Ok(meta) => {
            verify_private_file_metadata(&meta, &dir_meta, "observation journal")?;
            Some(meta)
        }
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => None,
        Err(err) => return Err(ObservationJournalError::Io(err)),
    };

    let mut options = OpenOptions::new();
    options.read(true).create(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600).custom_flags(libc_o_nofollow());
    }

    let mut file = options
        .open(&journal_path)
        .map_err(|err| map_open_error(err, "observation journal"))?;

    let post_meta = file.metadata()?;
    verify_private_file_metadata(&post_meta, &dir_meta, "observation journal")?;
    if let Some(pre) = &pre_meta {
        verify_same_file_identity(pre, &post_meta, "observation journal")?;
    }

    #[cfg(test)]
    notify_test_journal_locking_stage(dir, &record.record_id);

    file.lock_exclusive()?;

    revalidate_private_dir_identity(dir, &dir_meta, dir_file.as_ref())?;
    let locked_meta = file.metadata()?;
    verify_private_file_metadata(&locked_meta, &dir_meta, "observation journal")?;
    verify_same_file_identity(&post_meta, &locked_meta, "observation journal")?;
    let path_meta = fs::symlink_metadata(&journal_path)?;
    verify_private_file_metadata(&path_meta, &dir_meta, "observation journal")?;
    verify_same_file_identity(&post_meta, &path_meta, "observation journal")?;

    if locked_meta.len() > 0 {
        file.seek(SeekFrom::End(-1))?;
        let mut last_byte = [0u8; 1];
        file.read_exact(&mut last_byte)?;
        if last_byte[0] != b'\n' {
            let mut repaired = Vec::with_capacity(line.len() + 1);
            repaired.push(b'\n');
            repaired.extend_from_slice(&line);
            line = repaired;
        }
    }

    file.write_all(&line)?;
    file.flush()?;
    file.sync_data()?;

    revalidate_private_dir_identity(dir, &dir_meta, dir_file.as_ref())?;
    let committed_path_meta = fs::symlink_metadata(&journal_path)?;
    verify_private_file_metadata(&committed_path_meta, &dir_meta, "observation journal")?;
    verify_same_file_identity(&post_meta, &committed_path_meta, "observation journal")?;
    if let Some(dir_file) = &dir_file {
        dir_file.sync_all()?;
    }

    let _ = file.unlock();
    Ok(())
}

#[cfg(unix)]
const fn libc_o_nofollow() -> i32 {
    #[cfg(target_os = "linux")]
    {
        0o400000
    }
    #[cfg(target_os = "macos")]
    {
        0x0100
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        0
    }
}

#[cfg(unix)]
const fn libc_eloop() -> i32 {
    #[cfg(target_os = "linux")]
    {
        40
    }
    #[cfg(target_os = "macos")]
    {
        62
    }
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    {
        40
    }
}

/// Reads valid [`ObservationJournalRecord`] entries from `<dir>/observation-journal.jsonl`
/// in strictly read-only mode.
///
/// Never creates directories or files, never acquires write locks, and tolerates a truncated or
/// malformed line by recording a warning while preserving all valid records. When the journal file
/// exceeds [`MAX_OBSERVATION_JOURNAL_BYTES`], reads the newest complete records from the trailing
/// [`MAX_OBSERVATION_JOURNAL_BYTES`] window and emits an explicit partial-history warning.
pub fn read_journal_records_readonly(
    dir: &Path,
) -> Result<(Vec<ObservationJournalRecord>, Vec<String>), ObservationJournalError> {
    validate_private_dir_metadata(dir)?;

    let journal_path = dir.join(OBSERVATION_JOURNAL_FILE_NAME);
    match fs::symlink_metadata(&journal_path) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok((Vec::new(), Vec::new()));
        }
        Err(err) => return Err(ObservationJournalError::Io(err)),
        Ok(_) => {}
    }

    let (mut file, post_meta) =
        open_verified_private_file_readonly(&journal_path, "observation journal")?;

    let file_len = post_meta.len();
    let mut records = Vec::new();
    let mut warnings = Vec::new();

    let discard_partial_leading_line = if file_len > MAX_OBSERVATION_JOURNAL_BYTES {
        let start_offset = file_len - MAX_OBSERVATION_JOURNAL_BYTES;
        warnings.push(format!(
            "Observation journal size ({file_len} bytes) exceeds maximum read window ({MAX_OBSERVATION_JOURNAL_BYTES} bytes); earlier history was omitted and only the newest complete records from the trailing {MAX_OBSERVATION_JOURNAL_BYTES} bytes are shown"
        ));
        file.seek(SeekFrom::Start(start_offset - 1))?;
        let mut prev_byte = [0u8; 1];
        file.read_exact(&mut prev_byte)?;
        prev_byte[0] != b'\n'
    } else {
        false
    };

    let bounded = file.take(MAX_OBSERVATION_JOURNAL_BYTES);
    let mut reader = BufReader::new(bounded);

    if discard_partial_leading_line {
        let mut discarded = Vec::new();
        let _ = reader.read_until(b'\n', &mut discarded)?;
    }

    let mut line_buf = Vec::new();
    let mut line_idx = 0usize;
    loop {
        line_buf.clear();
        let bytes_read = reader.read_until(b'\n', &mut line_buf)?;
        if bytes_read == 0 {
            break;
        }
        line_idx += 1;
        let Ok(line_str) = std::str::from_utf8(&line_buf) else {
            warnings.push(format!(
                "Skipped malformed or interrupted observation journal line {line_idx}"
            ));
            continue;
        };
        let trimmed = line_str.trim();
        if trimmed.is_empty() {
            continue;
        }
        if trimmed.len() > MAX_OBSERVATION_RECORD_LINE_BYTES {
            warnings.push(format!(
                "Skipped oversized observation journal line {line_idx}"
            ));
            continue;
        }
        match serde_json::from_str::<ObservationJournalRecord>(trimmed) {
            Ok(record) => records.push(record),
            Err(_) => {
                warnings.push(format!(
                    "Skipped malformed or interrupted observation journal line {line_idx}"
                ));
            }
        }
    }

    Ok((records, warnings))
}

/// Structural binding record read from `state.db` in read-only mode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadonlyBindingRecord {
    /// Scoped software `binding_id`.
    pub binding_id: String,
    /// Validated `thread_uuid`.
    pub thread_uuid: String,
    /// Human-readable binding label.
    pub label: String,
    /// Highest event sequence delivered in a batch.
    pub delivered_seq: u64,
    /// Highest event sequence durably acknowledged.
    pub acked_seq: u64,
}

/// Structural run record read from `state.db` in read-only mode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadonlyRunRecord {
    /// Run identifier (`run_<uuid>`).
    pub run_id: String,
    /// Owning `binding_id`.
    pub binding_id: String,
    /// Current revision number.
    pub revision: u64,
    /// Run status string (`running`, `waiting_input`, `completing`, `completed`, `failed`, `cancelled`, `unknown`).
    pub status: String,
    /// Active question ID when waiting for user input.
    pub active_question_id: Option<String>,
    /// Start timestamp in milliseconds.
    pub started_at_ms: i64,
    /// Latest update timestamp in milliseconds.
    pub updated_at_ms: i64,
    /// Completion timestamp in milliseconds.
    pub completed_at_ms: Option<i64>,
    /// Cancellation timestamp in milliseconds.
    pub cancelled_at_ms: Option<i64>,
}

/// Structural worker record read from `state.db` in read-only mode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadonlyWorkerRecord {
    /// Worker identifier (`wrk_<uuid>`).
    pub worker_id: String,
    /// Associated `run_id`.
    pub run_id: String,
    /// Owning `binding_id`.
    pub binding_id: String,
    /// Worker revision number.
    pub revision: u64,
    /// Worker status string (`queued`, `claimed`, `running`, `cancel_requested`, `completed`, `failed`, `cancelled`, `unknown`).
    pub status: String,
    /// Worker profile identifier.
    pub profile_id: String,
    profile_digest: String,
    /// Provider name (`codex`, `opencode`, `antigravity`, etc.).
    pub provider: String,
    /// Requested model identifier.
    pub requested_model: String,
    /// Requested reasoning effort.
    pub requested_effort: String,
    /// Observed model reported by the worker runtime, if any.
    pub observed_model: Option<String>,
    /// Observed reasoning effort reported by the worker runtime, if any.
    pub observed_effort: Option<String>,
    instruction: String,
    claim_id: Option<String>,
    /// Dispatch attempt count.
    pub attempt_count: u32,
    /// Raw JSON for `WorkerExecutionBinding` if bound to an approved plan task.
    pub execution_binding_json: Option<String>,
    worktree_json: String,
    progress_json: String,
    /// Raw JSON for `WorkerOutcome` if finished.
    pub outcome_json: Option<String>,
    /// Creation timestamp in milliseconds.
    pub created_at_ms: i64,
    /// Latest update timestamp in milliseconds.
    pub updated_at_ms: i64,
    /// Execution start timestamp in milliseconds.
    pub started_at_ms: Option<i64>,
    /// Execution completion timestamp in milliseconds.
    pub completed_at_ms: Option<i64>,
    cancel_requested_at_ms: Option<i64>,
    cancel_reason: Option<String>,
}

impl ReadonlyWorkerRecord {
    /// Converts this read-only worker record into a [`crate::WorkerSnapshot`] for read-only
    /// task lifecycle and review verification.
    pub fn to_worker_snapshot(&self) -> Option<crate::WorkerSnapshot> {
        let status = crate::WorkerStatus::from_str(&self.status)?;
        let execution_binding = match &self.execution_binding_json {
            Some(json) => Some(serde_json::from_str(json).ok()?),
            None => None,
        };
        let worktree = serde_json::from_str(&self.worktree_json).ok()?;
        let progress = serde_json::from_str(&self.progress_json).ok()?;
        let outcome = match &self.outcome_json {
            Some(json) => Some(serde_json::from_str(json).ok()?),
            None => None,
        };
        Some(crate::WorkerSnapshot {
            untrusted_data: true,
            worker_id: self.worker_id.clone(),
            run_id: self.run_id.clone(),
            binding_id: self.binding_id.clone(),
            revision: self.revision,
            status,
            profile_id: self.profile_id.clone(),
            profile_digest: self.profile_digest.clone(),
            provider: self.provider.clone(),
            requested_model: self.requested_model.clone(),
            requested_effort: self.requested_effort.clone(),
            observed_model: self.observed_model.clone(),
            observed_effort: self.observed_effort.clone(),
            instruction: self.instruction.clone(),
            claim_id: self.claim_id.clone(),
            attempt_count: self.attempt_count,
            execution_binding,
            worktree,
            progress,
            outcome,
            created_at_ms: self.created_at_ms,
            updated_at_ms: self.updated_at_ms,
            started_at_ms: self.started_at_ms,
            completed_at_ms: self.completed_at_ms,
            cancel_requested_at_ms: self.cancel_requested_at_ms,
            cancel_reason: self.cancel_reason.clone(),
        })
    }
}

/// Structural event record read from `state.db` in read-only mode (without untrusted prose payload).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadonlyEventRecord {
    /// Event identifier (`evt_<uuid>`).
    pub event_id: String,
    /// Owning `binding_id`.
    pub binding_id: String,
    /// Monotonic per-binding sequence number.
    pub seq: u64,
    /// Associated `run_id`.
    pub run_id: String,
    /// Run revision number.
    pub revision: u64,
    /// Canonical `snake_case` event kind.
    pub kind: String,
    /// Whether the event triggers wake-up coalescing.
    pub important: bool,
    /// Event creation timestamp in milliseconds.
    pub created_at_ms: i64,
}

/// Structural event batch record read from `state.db` in read-only mode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadonlyEventBatchRecord {
    /// Batch identifier (`bat_<uuid>`).
    pub batch_id: String,
    /// Owning `binding_id`.
    pub binding_id: String,
    /// Inclusive starting sequence number.
    pub from_seq: u64,
    /// Inclusive ending sequence number.
    pub to_seq: u64,
    /// Count of events in the batch.
    pub event_count: usize,
    /// Batch creation/delivery timestamp in milliseconds.
    pub created_at_ms: i64,
    /// Batch acknowledgement timestamp in milliseconds, if acknowledged.
    pub acked_at_ms: Option<i64>,
}

/// Structural wake-up notice record read from `state.db` in read-only mode.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadonlyWakeupRecord {
    /// Owning `binding_id`.
    pub binding_id: String,
    /// Bound `thread_uuid`.
    pub thread_uuid: String,
    /// Wake-up status (`idle`, `pending`, `in_flight`, `succeeded`, `satisfied_by_ack`, `failed`, `unknown`).
    pub status: String,
    /// Active or most recent claim ID.
    pub claim_id: Option<String>,
    /// Earliest unacknowledged important sequence number.
    pub pending_since_seq: Option<u64>,
    /// Latest important sequence number.
    pub latest_important_seq: u64,
    /// Highest sequence covered by the notice/claim.
    pub covered_up_to_seq: u64,
    /// Claim timestamp in milliseconds.
    pub claimed_at_ms: Option<i64>,
    /// Resolution timestamp in milliseconds.
    pub resolved_at_ms: Option<i64>,
}

/// One immutable backlog history row read read-only from `state.db`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadonlyBacklogHistoryRecord {
    /// Owning binding/chat identifier.
    pub binding_id: String,
    /// Actual durable item identifier.
    pub item_id: String,
    /// Resulting item revision recorded by this history row.
    pub revision: u64,
    /// Actual durable history action token (`created`, `worker_outcome_recorded`, ...).
    pub action: String,
    /// Full item snapshot committed with this history row.
    pub item: crate::backlog::BacklogItem,
    /// Timestamp (ms) when the history row was committed.
    pub recorded_at_ms: i64,
    /// Actual SQLite history rowid used as the stable within-chat sequence.
    pub sequence: u64,
}

/// Bounded per-binding backlog row totals used for truthful omission accounting.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReadonlyBacklogBindingCounts {
    /// Owning binding/chat identifier.
    pub binding_id: String,
    /// Total durable backlog items for the binding before the read-only bound.
    pub item_count: usize,
    /// Durable totals by status for the same binding and read transaction.
    pub status_counts: Option<WorkspaceBacklogStatusCounts>,
    /// Total durable history rows for the binding before the read-only bound.
    pub history_count: usize,
    /// Total current nonterminal Worker execution references before the read-only bound.
    pub current_worker_execution_count: usize,
    /// Total durable Worker executions with an attached dispatch receipt for the binding.
    pub worker_execution_count: usize,
}

const OPEN_BACKLOG_STATUSES: [crate::backlog::BacklogStatus; 3] = [
    crate::backlog::BacklogStatus::Doing,
    crate::backlog::BacklogStatus::Blocked,
    crate::backlog::BacklogStatus::Todo,
];

/// Durable backlog item totals before any observation window limits.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceBacklogStatusCounts {
    /// Total Todo items.
    pub todo: usize,
    /// Total Doing items.
    pub doing: usize,
    /// Total Blocked items.
    pub blocked: usize,
    /// Total Done items.
    pub done: usize,
}

impl WorkspaceBacklogStatusCounts {
    fn get(self, status: crate::backlog::BacklogStatus) -> usize {
        match status {
            crate::backlog::BacklogStatus::Todo => self.todo,
            crate::backlog::BacklogStatus::Doing => self.doing,
            crate::backlog::BacklogStatus::Blocked => self.blocked,
            crate::backlog::BacklogStatus::Done => self.done,
        }
    }

    fn sum(self) -> Option<usize> {
        self.todo
            .checked_add(self.doing)?
            .checked_add(self.blocked)?
            .checked_add(self.done)
    }

    fn covers(self, items: &[crate::backlog::BacklogItem]) -> bool {
        let mut remaining = self;
        for item in items {
            let count = remaining.count_mut(item.status);
            let Some(next) = count.checked_sub(1) else {
                return false;
            };
            *count = next;
        }
        true
    }

    fn count_mut(&mut self, status: crate::backlog::BacklogStatus) -> &mut usize {
        match status {
            crate::backlog::BacklogStatus::Todo => &mut self.todo,
            crate::backlog::BacklogStatus::Doing => &mut self.doing,
            crate::backlog::BacklogStatus::Blocked => &mut self.blocked,
            crate::backlog::BacklogStatus::Done => &mut self.done,
        }
    }
}

fn backlog_item_window(
    counts: WorkspaceBacklogStatusCounts,
    limit: usize,
) -> impl Iterator<Item = (crate::backlog::BacklogStatus, usize)> {
    let mut remaining = limit;
    // Reserve one recent row per nonempty open status when the window has space.
    let mut reserved = OPEN_BACKLOG_STATUSES
        .iter()
        .filter(|status| counts.get(**status) > 0)
        .count()
        .min(limit);
    OPEN_BACKLOG_STATUSES
        .into_iter()
        .chain([crate::backlog::BacklogStatus::Done])
        .filter_map(move |status| {
            let count = counts.get(status);
            if count == 0 || remaining == 0 {
                return None;
            }
            reserved = reserved.saturating_sub(1);
            let take = count.min(remaining - reserved);
            remaining -= take;
            Some((status, take))
        })
}

fn sort_backlog_items(items: &mut [crate::backlog::BacklogItem]) {
    items.sort_by(|left, right| {
        left.created_at_ms
            .cmp(&right.created_at_ms)
            .then_with(|| left.item_id.cmp(&right.item_id))
    });
}

fn retain_latest_backlog_items(items: &mut Vec<crate::backlog::BacklogItem>, limit: usize) {
    let mut counts = WorkspaceBacklogStatusCounts::default();
    for item in &*items {
        *counts.count_mut(item.status) += 1;
    }
    let mut remaining = WorkspaceBacklogStatusCounts::default();
    for (status, take) in backlog_item_window(counts, limit) {
        *remaining.count_mut(status) = take;
    }
    items.reverse();
    items.retain(|item| {
        let count = remaining.count_mut(item.status);
        let Some(next) = count.checked_sub(1) else {
            return false;
        };
        *count = next;
        true
    });
    items.reverse();
}

/// Complete read-only structural snapshot of `state.db`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReadonlyCoreStateSnapshot {
    /// Configured bindings.
    pub bindings: Vec<ReadonlyBindingRecord>,
    /// Runs across bindings.
    pub runs: Vec<ReadonlyRunRecord>,
    /// Workers across bindings.
    pub workers: Vec<ReadonlyWorkerRecord>,
    /// Structural events across bindings.
    pub events: Vec<ReadonlyEventRecord>,
    /// Delivered event batches across bindings.
    pub event_batches: Vec<ReadonlyEventBatchRecord>,
    /// Wake-up state per binding.
    pub wakeups: Vec<ReadonlyWakeupRecord>,
    /// Whether all additive backlog tables were present for this read.
    ///
    /// A legacy database without the additive backlog tables stays safely empty and reports
    /// `false`; it never infers backlog work from runs, workers, events, or jobs.
    pub backlog_available: bool,
    /// Bounded backlog item snapshots across bindings.
    pub backlog_items: Vec<crate::backlog::BacklogItem>,
    /// Bounded durable backlog history rows across bindings.
    pub backlog_history: Vec<ReadonlyBacklogHistoryRecord>,
    /// Bounded Worker execution rows for the retained current and historical item references.
    pub backlog_worker_executions: Vec<crate::backlog_worker::WorkerBacklogExecution>,
    /// Per-binding backlog totals used for omission accounting.
    pub backlog_binding_counts: Vec<ReadonlyBacklogBindingCounts>,
}

fn validate_readonly_sqlite_file(
    file_path: &Path,
    parent_meta: &fs::Metadata,
    max_bytes: u64,
    label: &str,
) -> Result<fs::Metadata, ObservationJournalError> {
    let pre_meta = fs::symlink_metadata(file_path)?;
    verify_readonly_sqlite_file_metadata(&pre_meta, parent_meta, label)?;

    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc_o_nofollow());
    }

    let file = options
        .open(file_path)
        .map_err(|err| map_open_error(err, label))?;
    let post_meta = file.metadata()?;
    verify_readonly_sqlite_file_metadata(&post_meta, parent_meta, label)?;
    verify_same_file_identity(&pre_meta, &post_meta, label)?;
    if post_meta.len() > max_bytes {
        return Err(ObservationJournalError::JournalTooLarge);
    }
    Ok(post_meta)
}

fn verify_readonly_sqlite_file_metadata(
    meta: &fs::Metadata,
    parent_meta: &fs::Metadata,
    label: &str,
) -> Result<(), ObservationJournalError> {
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return Err(ObservationJournalError::SecurityViolation(format!(
            "{label} must be a non-symlink regular file"
        )));
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let mode = meta.permissions().mode() & 0o777;
        if (mode & 0o133) != 0 {
            return Err(ObservationJournalError::SecurityViolation(format!(
                "{label} must not be group/world-writable or executable, found {mode:04o}"
            )));
        }
        if meta.uid() != parent_meta.uid() {
            return Err(ObservationJournalError::SecurityViolation(format!(
                "{label} owner does not match private parent directory owner"
            )));
        }
        if let Ok(self_meta) = fs::metadata("/proc/self") {
            if meta.uid() != self_meta.uid() {
                return Err(ObservationJournalError::SecurityViolation(format!(
                    "{label} owner does not match current process owner"
                )));
            }
        }
    }

    Ok(())
}

fn sqlite_readonly_error(context: &str, err: rusqlite::Error) -> ObservationJournalError {
    ObservationJournalError::Io(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        format!("sqlite read-only {context}: {err}"),
    ))
}

fn convert_u64_column(
    table: &str,
    column: &str,
    value: i64,
) -> Result<u64, ObservationJournalError> {
    u64::try_from(value).map_err(|_| {
        ObservationJournalError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("sqlite read-only invalid integer in {table}.{column}: {value}"),
        ))
    })
}

fn convert_u32_column(
    table: &str,
    column: &str,
    value: i64,
) -> Result<u32, ObservationJournalError> {
    u32::try_from(value).map_err(|_| {
        ObservationJournalError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("sqlite read-only invalid integer in {table}.{column}: {value}"),
        ))
    })
}

fn convert_usize_column(
    table: &str,
    column: &str,
    value: i64,
) -> Result<usize, ObservationJournalError> {
    usize::try_from(value).map_err(|_| {
        ObservationJournalError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("sqlite read-only invalid integer in {table}.{column}: {value}"),
        ))
    })
}

fn sqlite_sidecar_path(database_path: &Path, suffix: &str) -> PathBuf {
    let mut sidecar_os = database_path.as_os_str().to_os_string();
    sidecar_os.push(suffix);
    PathBuf::from(sidecar_os)
}

fn inspect_readonly_sqlite_sidecar(
    sidecar_path: &Path,
    parent_meta: &fs::Metadata,
    max_bytes: u64,
    label: &str,
) -> Result<Option<fs::Metadata>, ObservationJournalError> {
    match fs::symlink_metadata(sidecar_path) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(ObservationJournalError::Io(err)),
        Ok(_) => {
            let meta = validate_readonly_sqlite_file(sidecar_path, parent_meta, max_bytes, label)?;
            Ok(Some(meta))
        }
    }
}

fn verify_sqlite_sidecar_absent(
    sidecar_path: &Path,
    label: &str,
) -> Result<(), ObservationJournalError> {
    match fs::symlink_metadata(sidecar_path) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(ObservationJournalError::Io(err)),
        Ok(_) => Err(ObservationJournalError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("sqlite read-only detected concurrent creation of {label}"),
        ))),
    }
}

fn verify_unchanged_file_metadata(
    pre_meta: &fs::Metadata,
    post_meta: &fs::Metadata,
    label: &str,
) -> Result<(), ObservationJournalError> {
    verify_same_file_identity(pre_meta, post_meta, label)?;
    if pre_meta.len() != post_meta.len() {
        return Err(ObservationJournalError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("sqlite read-only detected concurrent size change of {label}"),
        )));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let pre_mode = pre_meta.permissions().mode() & 0o777;
        let post_mode = post_meta.permissions().mode() & 0o777;
        if pre_mode != post_mode
            || pre_meta.uid() != post_meta.uid()
            || pre_meta.gid() != post_meta.gid()
            || pre_meta.mtime() != post_meta.mtime()
            || pre_meta.mtime_nsec() != post_meta.mtime_nsec()
            || pre_meta.ctime() != post_meta.ctime()
            || pre_meta.ctime_nsec() != post_meta.ctime_nsec()
        {
            return Err(ObservationJournalError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("sqlite read-only detected concurrent modification of {label}"),
            )));
        }
    }
    #[cfg(not(unix))]
    {
        if pre_meta.modified().ok() != post_meta.modified().ok() {
            return Err(ObservationJournalError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("sqlite read-only detected concurrent modification of {label}"),
            )));
        }
    }
    Ok(())
}

fn verify_unchanged_shm_metadata(
    pre_meta: &fs::Metadata,
    post_meta: &fs::Metadata,
    label: &str,
) -> Result<(), ObservationJournalError> {
    verify_same_file_identity(pre_meta, post_meta, label)?;
    if pre_meta.len() != post_meta.len() {
        return Err(ObservationJournalError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("sqlite read-only detected concurrent size change of {label}"),
        )));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let pre_mode = pre_meta.permissions().mode() & 0o777;
        let post_mode = post_meta.permissions().mode() & 0o777;
        if pre_mode != post_mode
            || pre_meta.uid() != post_meta.uid()
            || pre_meta.gid() != post_meta.gid()
        {
            return Err(ObservationJournalError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("sqlite read-only detected concurrent metadata change of {label}"),
            )));
        }
    }
    Ok(())
}

fn verify_unchanged_dir_metadata(
    pre_meta: &fs::Metadata,
    post_meta: &fs::Metadata,
    label: &str,
) -> Result<(), ObservationJournalError> {
    verify_same_file_identity(pre_meta, post_meta, label)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let pre_mode = pre_meta.permissions().mode() & 0o777;
        let post_mode = post_meta.permissions().mode() & 0o777;
        if pre_mode != post_mode
            || pre_meta.uid() != post_meta.uid()
            || pre_meta.gid() != post_meta.gid()
            || pre_meta.mtime() != post_meta.mtime()
            || pre_meta.mtime_nsec() != post_meta.mtime_nsec()
            || pre_meta.ctime() != post_meta.ctime()
            || pre_meta.ctime_nsec() != post_meta.ctime_nsec()
        {
            return Err(ObservationJournalError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("sqlite read-only detected concurrent directory change in {label}"),
            )));
        }
    }
    #[cfg(not(unix))]
    {
        if pre_meta.modified().ok() != post_meta.modified().ok() {
            return Err(ObservationJournalError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("sqlite read-only detected concurrent directory change in {label}"),
            )));
        }
    }
    Ok(())
}

fn build_sqlite_readonly_immutable_uri(
    database_path: &Path,
) -> Result<String, ObservationJournalError> {
    if !database_path.is_absolute() {
        return Err(ObservationJournalError::SecurityViolation(
            "database path must be absolute".to_string(),
        ));
    }

    #[cfg(unix)]
    let raw_bytes: &[u8] = {
        use std::os::unix::ffi::OsStrExt;
        database_path.as_os_str().as_bytes()
    };
    #[cfg(not(unix))]
    let raw_bytes: &[u8] = {
        let s = database_path.to_str().ok_or_else(|| {
            ObservationJournalError::SecurityViolation(
                "database path must be valid UTF-8 on non-Unix platforms".to_string(),
            )
        })?;
        s.as_bytes()
    };

    if raw_bytes.is_empty() || raw_bytes.contains(&0) {
        return Err(ObservationJournalError::SecurityViolation(
            "database path must not be empty or contain NUL bytes".to_string(),
        ));
    }

    const HEX_UPPER: &[u8; 16] = b"0123456789ABCDEF";
    let mut uri = String::with_capacity(raw_bytes.len() + 32);
    uri.push_str("file://");
    if raw_bytes[0] != b'/' {
        uri.push('/');
    }
    for &b in raw_bytes {
        if b.is_ascii_alphanumeric() || matches!(b, b'/' | b'-' | b'_' | b'.' | b'~') {
            uri.push(char::from(b));
        } else {
            uri.push('%');
            uri.push(char::from(HEX_UPPER[usize::from(b >> 4)]));
            uri.push(char::from(HEX_UPPER[usize::from(b & 0x0f)]));
        }
    }
    uri.push_str("?mode=ro&immutable=1");
    Ok(uri)
}

/// Errors returned by read-only SQLite state queries that must never create or mutate files.
#[derive(Debug, Error)]
pub enum ReadonlySqliteError {
    /// A clean immutable database snapshot is unavailable without recovery.
    #[error("clean immutable SQLite snapshot unavailable: {0}")]
    SnapshotUnavailable(String),
    /// Target directory or database file failed private path or symlink validation.
    #[error("sqlite read-only path failed security validation: {0}")]
    SecurityViolation(String),
    /// Target database or sidecar file exceeds the maximum allowed size.
    #[error("sqlite read-only file exceeds maximum size limit")]
    DatabaseTooLarge,
    /// Underlying filesystem or SQLite read-only I/O error.
    #[error("sqlite read-only I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// Core domain or query validation error.
    #[error(transparent)]
    Core(#[from] crate::CoreError),
}

impl From<ObservationJournalError> for ReadonlySqliteError {
    fn from(err: ObservationJournalError) -> Self {
        match err {
            ObservationJournalError::SecurityViolation(reason) => Self::SecurityViolation(reason),
            ObservationJournalError::JournalTooLarge | ObservationJournalError::RecordTooLarge => {
                Self::DatabaseTooLarge
            }
            ObservationJournalError::Io(io_err) => Self::Io(io_err),
            ObservationJournalError::Json(json_err) => Self::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                json_err.to_string(),
            )),
        }
    }
}

/// Executes `f` inside a strictly read-only SQLite deferred transaction on an existing `state.db`
/// without creating directories, creating database or sidecar files, running schema migrations,
/// recovering in-flight state, or modifying any rows or filesystem metadata.
pub(crate) fn with_existing_readonly_sqlite_tx<T, F>(
    database_path: &Path,
    f: F,
) -> Result<T, ReadonlySqliteError>
where
    F: FnOnce(&rusqlite::Transaction<'_>) -> Result<T, crate::CoreError>,
{
    const MAX_CORE_DB_BYTES: u64 = 64 * 1024 * 1024;

    let parent = database_path.parent().ok_or_else(|| {
        ReadonlySqliteError::SecurityViolation("database path has no parent directory".to_string())
    })?;
    let parent_pre_meta = validate_private_dir_metadata(parent)?;
    let db_pre_meta = validate_readonly_sqlite_file(
        database_path,
        &parent_pre_meta,
        MAX_CORE_DB_BYTES,
        "state.db",
    )?;

    let wal_path = sqlite_sidecar_path(database_path, "-wal");
    let shm_path = sqlite_sidecar_path(database_path, "-shm");
    // A stopped database must already be checkpointed. Even a read-only SQLite WAL
    // connection can write shared-memory read marks; do not open it or ignore WAL frames.
    for (path, label) in [(&wal_path, "state.db-wal"), (&shm_path, "state.db-shm")] {
        if inspect_readonly_sqlite_sidecar(path, &parent_pre_meta, MAX_CORE_DB_BYTES, label)?
            .is_some()
        {
            return Err(ReadonlySqliteError::SnapshotUnavailable(
                "residual WAL/SHM sidecars require recovery; stopped history cannot provide a clean immutable snapshot".to_string(),
            ));
        }
    }
    let uri = build_sqlite_readonly_immutable_uri(database_path)?;
    let mut conn = rusqlite::Connection::open_with_flags(
        &uri,
        rusqlite::OpenFlags::SQLITE_OPEN_URI
            | rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY
            | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|err| {
        ReadonlySqliteError::from(sqlite_readonly_error("immutable open failed", err))
    })?;

    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Deferred)
        .map_err(|err| {
            ReadonlySqliteError::from(sqlite_readonly_error("begin read transaction failed", err))
        })?;

    let schema_version: i64 = tx
        .query_row("SELECT version FROM schema_meta WHERE id = 1", [], |row| {
            row.get(0)
        })
        .map_err(|err| {
            ReadonlySqliteError::from(sqlite_readonly_error("schema_meta query failed", err))
        })?;
    if schema_version != i64::from(crate::SCHEMA_VERSION) {
        let found = u32::try_from(schema_version).unwrap_or(u32::MAX);
        return Err(ReadonlySqliteError::Core(
            crate::CoreError::IncompatibleSchemaVersion {
                found,
                expected: crate::SCHEMA_VERSION,
            },
        ));
    }

    let out = f(&tx)?;

    drop(tx);
    drop(conn);

    let parent_post_meta = validate_private_dir_metadata(parent)?;
    verify_unchanged_dir_metadata(
        &parent_pre_meta,
        &parent_post_meta,
        "state.db parent directory",
    )?;
    let db_post_meta = validate_readonly_sqlite_file(
        database_path,
        &parent_post_meta,
        MAX_CORE_DB_BYTES,
        "state.db",
    )?;
    verify_unchanged_file_metadata(&db_pre_meta, &db_post_meta, "state.db")?;

    verify_sqlite_sidecar_absent(&wal_path, "state.db-wal sidecar")?;
    verify_sqlite_sidecar_absent(&shm_path, "state.db-shm sidecar")?;

    Ok(out)
}

fn sqlite_readonly_core_error(context: &str, err: crate::CoreError) -> ObservationJournalError {
    ObservationJournalError::Io(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        format!("sqlite read-only {context}: {err}"),
    ))
}

fn readonly_table_exists(
    tx: &rusqlite::Transaction<'_>,
    table: &str,
) -> Result<bool, ObservationJournalError> {
    let count: i64 = tx
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?1",
            [table],
            |row| row.get(0),
        )
        .map_err(|err| sqlite_readonly_error("sqlite_master table lookup failed", err))?;
    Ok(count > 0)
}

#[allow(clippy::type_complexity)]
type ReadonlyWorkerExecutionRow = (
    String,
    String,
    String,
    String,
    String,
    String,
    String,
    String,
    String,
    i64,
    i64,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<i64>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<i64>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<i64>,
);

/// Reads one Worker execution row without mutating the database.
///
/// Malformed or partially written optional evidence is skipped instead of turning an otherwise
/// readable observation snapshot into an error. A missing optional rejection table is treated as
/// "no rejection recorded".
fn read_readonly_worker_execution(
    tx: &rusqlite::Transaction<'_>,
    binding_id: &str,
    item_id: &str,
    execution_ref: &str,
    rejection_table_exists: bool,
) -> Result<Option<crate::backlog_worker::WorkerBacklogExecution>, ObservationJournalError> {
    let row: Option<ReadonlyWorkerExecutionRow> = tx
        .query_row(
            "SELECT execution_ref, binding_id, item_id, approval_id,
                    subject_digest, task_id, task_digest,
                    acceptance_condition_digest, delivery_description_digest,
                    reservation_revision, reserved_at_ms, session_binding_id,
                    run_id, worker_id, profile_id, execution_binding_digest,
                    attached_at_ms, outcome, outcome_note, outcome_result_digest,
                    outcome_recorded_at_ms, completion_result_digest,
                    completion_delivery_digest, completion_note,
                    completion_evidence, completed_at_ms
             FROM backlog_worker_executions
             WHERE binding_id = ?1 AND item_id = ?2 AND execution_ref = ?3",
            rusqlite::params![binding_id, item_id, execution_ref],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                    row.get(6)?,
                    row.get(7)?,
                    row.get(8)?,
                    row.get(9)?,
                    row.get(10)?,
                    row.get(11)?,
                    row.get(12)?,
                    row.get(13)?,
                    row.get(14)?,
                    row.get(15)?,
                    row.get(16)?,
                    row.get(17)?,
                    row.get(18)?,
                    row.get(19)?,
                    row.get(20)?,
                    row.get(21)?,
                    row.get(22)?,
                    row.get(23)?,
                    row.get(24)?,
                    row.get(25)?,
                ))
            },
        )
        .optional()
        .map_err(|err| sqlite_readonly_error("query Worker backlog execution failed", err))?;

    let Some((
        stored_execution_ref,
        stored_binding_id,
        stored_item_id,
        approval_id,
        subject_digest,
        task_id,
        task_digest,
        acceptance_condition_digest,
        delivery_description_digest,
        reservation_revision,
        reserved_at_ms,
        session_binding_id,
        run_id,
        worker_id,
        profile_id,
        execution_binding_digest,
        attached_at_ms,
        outcome_raw,
        outcome_note,
        outcome_result_digest,
        outcome_recorded_at_ms,
        completion_result_digest,
        completion_delivery_digest,
        completion_note,
        completion_evidence,
        completed_at_ms,
    )) = row
    else {
        return Ok(None);
    };
    if stored_execution_ref != execution_ref
        || stored_binding_id != binding_id
        || stored_item_id != item_id
    {
        return Ok(None);
    }

    let dispatch_receipt = match (session_binding_id, run_id, worker_id, profile_id) {
        (None, None, None, None) => {
            if execution_binding_digest.is_some() || attached_at_ms.is_some() {
                return Ok(None);
            }
            None
        }
        (Some(session_binding_id), Some(run_id), Some(worker_id), Some(profile_id)) => {
            Some(crate::backlog_worker::WorkerBacklogDispatchReceipt {
                session_binding_id,
                run_id,
                worker_id,
                profile_id,
                execution_binding_digest,
            })
        }
        _ => return Ok(None),
    };

    let outcome = match outcome_raw {
        None => {
            if outcome_note.is_some()
                || outcome_result_digest.is_some()
                || outcome_recorded_at_ms.is_some()
            {
                return Ok(None);
            }
            None
        }
        Some(raw_outcome) => {
            let Some(outcome) = crate::backlog_worker::WorkerBacklogOutcome::from_str(&raw_outcome)
            else {
                return Ok(None);
            };
            let (Some(note), Some(recorded_at_ms)) = (outcome_note, outcome_recorded_at_ms) else {
                return Ok(None);
            };
            let result_digest = if outcome == crate::backlog_worker::WorkerBacklogOutcome::Unknown {
                if outcome_result_digest.is_some() {
                    return Ok(None);
                }
                None
            } else {
                let Some(result_digest) = outcome_result_digest else {
                    return Ok(None);
                };
                Some(result_digest)
            };
            Some(crate::backlog_worker::WorkerBacklogRecordedOutcome {
                outcome,
                note,
                result_digest,
                recorded_at_ms,
            })
        }
    };

    let completion = match (
        completion_result_digest,
        completion_delivery_digest,
        completion_note,
        completion_evidence,
        completed_at_ms,
    ) {
        (None, None, None, None, None) => None,
        (
            Some(result_digest),
            Some(delivery_digest),
            Some(acceptance_note),
            Some(acceptance_evidence),
            Some(completed_at_ms),
        ) => Some(crate::backlog_worker::WorkerBacklogCompletionRecord {
            result_digest,
            delivery_digest,
            acceptance_note,
            acceptance_evidence,
            completed_at_ms,
        }),
        _ => return Ok(None),
    };

    let acceptance_rejection = if rejection_table_exists {
        let rejection: Option<(String, String, String, String, i64, String, String)> = tx
            .query_row(
                "SELECT result_digest, delivery_digest, reason, evidence, rejected_at_ms,
                        binding_id, item_id
                 FROM backlog_worker_acceptance_rejections
                 WHERE execution_ref = ?1",
                [execution_ref],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                        row.get(6)?,
                    ))
                },
            )
            .optional()
            .map_err(|err| {
                sqlite_readonly_error("query Worker acceptance rejection failed", err)
            })?;
        match rejection {
            None => None,
            Some((
                result_digest,
                delivery_digest,
                reason,
                evidence,
                rejected_at_ms,
                stored_rejection_binding_id,
                stored_rejection_item_id,
            )) if stored_rejection_binding_id == binding_id
                && stored_rejection_item_id == item_id =>
            {
                Some(
                    crate::backlog_worker::WorkerBacklogAcceptanceRejectionRecord {
                        result_digest,
                        delivery_digest,
                        reason,
                        evidence,
                        rejected_at_ms,
                    },
                )
            }
            Some(_) => return Ok(None),
        }
    } else {
        None
    };

    Ok(Some(crate::backlog_worker::WorkerBacklogExecution {
        execution_ref: stored_execution_ref,
        binding_id: stored_binding_id,
        item_id: stored_item_id,
        authority: crate::backlog_worker::WorkerBacklogAuthority {
            approval_id,
            subject_digest,
            task_id,
            task_digest,
        },
        acceptance_condition_digest,
        delivery_description_digest,
        reservation_revision: convert_u64_column(
            "backlog_worker_executions",
            "reservation_revision",
            reservation_revision,
        )?,
        reserved_at_ms,
        dispatch_receipt,
        attached_at_ms,
        outcome,
        completion,
        acceptance_rejection,
    }))
}

/// Reads the additive backlog projection in bounded, read-only form.
///
/// The basic backlog tables are additive and may legitimately be absent from a legacy database.
/// Missing basic tables leave the whole backlog projection empty and unavailable; a missing
/// optional acceptance-rejection table is treated as "no rejection recorded" so older additive
/// execution tables remain readable.
fn read_readonly_backlog_tables(
    tx: &rusqlite::Transaction<'_>,
    snap: &mut ReadonlyCoreStateSnapshot,
) -> Result<(), ObservationJournalError> {
    for table in [
        "backlog_items",
        "backlog_history",
        "backlog_worker_executions",
    ] {
        if !readonly_table_exists(tx, table)? {
            snap.backlog_available = false;
            snap.backlog_items.clear();
            snap.backlog_history.clear();
            snap.backlog_worker_executions.clear();
            snap.backlog_binding_counts.clear();
            return Ok(());
        }
    }
    snap.backlog_available = true;
    let rejection_table_exists = readonly_table_exists(tx, "backlog_worker_acceptance_rejections")?;

    let binding_ids: Vec<String> = snap
        .bindings
        .iter()
        .map(|binding| binding.binding_id.clone())
        .collect();
    let history_limit = i64::try_from(MAX_WORKSPACE_CHAT_WORK_EVENTS_PER_CHAT).unwrap_or(i64::MAX);

    for binding_id in binding_ids {
        let (item_count, status_counts, current_worker_execution_count): (usize, _, usize) = tx
            .query_row(
                "SELECT COUNT(*),
                        COUNT(*) FILTER (WHERE status = 'todo'),
                        COUNT(*) FILTER (WHERE status = 'doing'),
                        COUNT(*) FILTER (WHERE status = 'blocked'),
                        COUNT(*) FILTER (WHERE status = 'done'),
                        COUNT(*) FILTER (
                            WHERE kind = 'worker' AND status IN ('doing', 'blocked')
                              AND current_execution_ref IS NOT NULL
                        )
                 FROM backlog_items WHERE binding_id = ?1",
                [&binding_id],
                |row| {
                    Ok((
                        row.get(0)?,
                        WorkspaceBacklogStatusCounts {
                            todo: row.get(1)?,
                            doing: row.get(2)?,
                            blocked: row.get(3)?,
                            done: row.get(4)?,
                        },
                        row.get(5)?,
                    ))
                },
            )
            .map_err(|err| sqlite_readonly_error("count backlog items failed", err))?;
        let history_count_raw: i64 = tx
            .query_row(
                "SELECT COUNT(*) FROM backlog_history WHERE binding_id = ?1",
                [&binding_id],
                |row| row.get(0),
            )
            .map_err(|err| sqlite_readonly_error("count backlog history failed", err))?;
        let worker_execution_count_raw: i64 = tx
            .query_row(
                "SELECT COUNT(*) FROM backlog_worker_executions
                 WHERE binding_id = ?1 AND session_binding_id IS NOT NULL",
                [&binding_id],
                |row| row.get(0),
            )
            .map_err(|err| {
                sqlite_readonly_error("count dispatched Worker backlog executions failed", err)
            })?;
        snap.backlog_binding_counts
            .push(ReadonlyBacklogBindingCounts {
                binding_id: binding_id.clone(),
                item_count,
                status_counts: (status_counts.sum() == Some(item_count)).then_some(status_counts),
                history_count: convert_usize_column("backlog_history", "count", history_count_raw)?,
                current_worker_execution_count,
                worker_execution_count: convert_usize_column(
                    "backlog_worker_executions",
                    "worker_execution_count",
                    worker_execution_count_raw,
                )?,
            });

        let mut binding_items = Vec::new();
        let mut stmt = tx
            .prepare_cached(
                "SELECT item_id FROM backlog_items
                 WHERE binding_id = ?1 AND status = ?2
                 ORDER BY rowid DESC
                 LIMIT ?3",
            )
            .map_err(|err| sqlite_readonly_error("prepare backlog items failed", err))?;
        for (status, limit) in
            backlog_item_window(status_counts, MAX_WORKSPACE_CHAT_WORK_ITEMS_PER_CHAT)
        {
            let item_ids = stmt
                .query_map(
                    rusqlite::params![&binding_id, status.as_str(), limit],
                    |row| row.get::<_, String>(0),
                )
                .map_err(|err| sqlite_readonly_error("query backlog items failed", err))?;
            for item_id in item_ids {
                let item_id = item_id
                    .map_err(|err| sqlite_readonly_error("read backlog item_id failed", err))?;
                let item = crate::backlog::load_backlog_item_conn(tx, &binding_id, &item_id)
                    .map_err(|err| sqlite_readonly_core_error("load backlog item failed", err))?;
                binding_items.push(item);
            }
        }
        sort_backlog_items(&mut binding_items);

        let history_rows: Vec<(i64, i64, String, String, i64)> = {
            let mut stmt = tx
                .prepare(
                    "SELECT rowid, revision, action, item_json, recorded_at_ms
                     FROM backlog_history
                     WHERE binding_id = ?1
                     ORDER BY rowid DESC
                     LIMIT ?2",
                )
                .map_err(|err| sqlite_readonly_error("prepare backlog history failed", err))?;
            let mut rows = stmt
                .query(rusqlite::params![&binding_id, history_limit])
                .map_err(|err| sqlite_readonly_error("query backlog history failed", err))?;
            let mut history_rows = Vec::new();
            while let Some(row) = rows
                .next()
                .map_err(|err| sqlite_readonly_error("step backlog history failed", err))?
            {
                history_rows.push((
                    row.get(0)
                        .map_err(|err| sqlite_readonly_error("read backlog rowid failed", err))?,
                    row.get(1).map_err(|err| {
                        sqlite_readonly_error("read backlog revision failed", err)
                    })?,
                    row.get(2)
                        .map_err(|err| sqlite_readonly_error("read backlog action failed", err))?,
                    row.get(3).map_err(|err| {
                        sqlite_readonly_error("read backlog item_json failed", err)
                    })?,
                    row.get(4).map_err(|err| {
                        sqlite_readonly_error("read backlog recorded_at_ms failed", err)
                    })?,
                ));
            }
            history_rows.reverse();
            history_rows
        };

        let mut history_execution_keys: Vec<(String, String)> = Vec::new();
        for (rowid, revision_raw, action, item_json, recorded_at_ms) in history_rows {
            let sequence = convert_u64_column("backlog_history", "rowid", rowid)?;
            let revision = convert_u64_column("backlog_history", "revision", revision_raw)?;
            let item: crate::backlog::BacklogItem = serde_json::from_str(&item_json)?;
            crate::backlog::validate_backlog_item(&item, &binding_id).map_err(|err| {
                sqlite_readonly_core_error("validate backlog history failed", err)
            })?;
            if item.revision != revision {
                return Err(ObservationJournalError::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "backlog history revision {revision} does not match snapshot revision {}",
                        item.revision
                    ),
                )));
            }
            if item.kind == crate::backlog::BacklogItemKind::Worker {
                if let Some(execution_ref) = item.current_execution_ref.clone() {
                    history_execution_keys.push((item.item_id.clone(), execution_ref));
                }
            }
            snap.backlog_history.push(ReadonlyBacklogHistoryRecord {
                binding_id: binding_id.clone(),
                item_id: item.item_id.clone(),
                revision,
                action,
                item,
                recorded_at_ms,
                sequence,
            });
        }

        // Current active work first (newest item first), then the exact retained history
        // references (newest history row first), then any remaining retained item references such
        // as a `Done` Worker item that keeps its current execution reference after guarded
        // completion. That ordering preserves outcome metadata for retained history rows while
        // still including a retained `Done` reference whose own history row was trimmed. The
        // deterministic order is applied before the bound so the most relevant attempts survive.
        let mut execution_keys: Vec<(String, String)> = Vec::new();
        let mut seen_execution_keys: BTreeSet<(String, String)> = BTreeSet::new();
        for item in binding_items.iter().rev().filter(|item| {
            matches!(
                item.status,
                crate::backlog::BacklogStatus::Doing | crate::backlog::BacklogStatus::Blocked
            )
        }) {
            if item.kind != crate::backlog::BacklogItemKind::Worker {
                continue;
            }
            let Some(execution_ref) = item.current_execution_ref.clone() else {
                continue;
            };
            let key = (item.item_id.clone(), execution_ref);
            if seen_execution_keys.insert(key.clone()) {
                execution_keys.push(key);
            }
        }
        for key in history_execution_keys.into_iter().rev() {
            if seen_execution_keys.insert(key.clone()) {
                execution_keys.push(key);
            }
        }
        for item in binding_items.iter().rev() {
            if item.kind != crate::backlog::BacklogItemKind::Worker {
                continue;
            }
            let Some(execution_ref) = item.current_execution_ref.clone() else {
                continue;
            };
            let key = (item.item_id.clone(), execution_ref);
            if seen_execution_keys.insert(key.clone()) {
                execution_keys.push(key);
            }
        }
        execution_keys.truncate(MAX_READONLY_BACKLOG_EXECUTIONS_PER_BINDING);
        for (item_id, execution_ref) in execution_keys {
            if let Some(execution) = read_readonly_worker_execution(
                tx,
                &binding_id,
                &item_id,
                &execution_ref,
                rejection_table_exists,
            )? {
                snap.backlog_worker_executions.push(execution);
            }
        }
        snap.backlog_items.extend(binding_items);
    }

    Ok(())
}

/// Reads `state.db` at `database_path` using `SQLITE_OPEN_READ_ONLY` without creating directories,
/// creating database files, running schema migrations, recovering in-flight state, or modifying
/// any rows.
pub fn read_core_state_readonly(
    database_path: &Path,
) -> Result<ReadonlyCoreStateSnapshot, ObservationJournalError> {
    const MAX_CORE_DB_BYTES: u64 = 64 * 1024 * 1024;

    let parent = database_path.parent().ok_or_else(|| {
        ObservationJournalError::SecurityViolation(
            "database path has no parent directory".to_string(),
        )
    })?;
    match fs::symlink_metadata(parent) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok(ReadonlyCoreStateSnapshot::default());
        }
        Err(err) => return Err(ObservationJournalError::Io(err)),
        Ok(_) => {}
    }
    let parent_pre_meta = validate_private_dir_metadata(parent)?;

    match fs::symlink_metadata(database_path) {
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            return Ok(ReadonlyCoreStateSnapshot::default());
        }
        Err(err) => return Err(ObservationJournalError::Io(err)),
        Ok(_) => {}
    }
    let db_pre_meta = validate_readonly_sqlite_file(
        database_path,
        &parent_pre_meta,
        MAX_CORE_DB_BYTES,
        "state.db",
    )?;

    let wal_path = sqlite_sidecar_path(database_path, "-wal");
    let shm_path = sqlite_sidecar_path(database_path, "-shm");
    let wal_pre_meta = inspect_readonly_sqlite_sidecar(
        &wal_path,
        &parent_pre_meta,
        MAX_CORE_DB_BYTES,
        "state.db-wal sidecar",
    )?;
    let shm_pre_meta = inspect_readonly_sqlite_sidecar(
        &shm_path,
        &parent_pre_meta,
        MAX_CORE_DB_BYTES,
        "state.db-shm sidecar",
    )?;

    let mut conn = match (&wal_pre_meta, &shm_pre_meta) {
        (Some(_), Some(_)) => rusqlite::Connection::open_with_flags(
            database_path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .map_err(|err| sqlite_readonly_error("open failed", err))?,
        (None, None) => {
            let uri = build_sqlite_readonly_immutable_uri(database_path)?;
            rusqlite::Connection::open_with_flags(
                &uri,
                rusqlite::OpenFlags::SQLITE_OPEN_URI
                    | rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY
                    | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )
            .map_err(|err| sqlite_readonly_error("immutable open failed", err))?
        }
        (Some(_), None) | (None, Some(_)) => {
            return Err(ObservationJournalError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "sqlite read-only inconsistent sidecar state: expected both -wal and -shm or neither",
            )));
        }
    };

    let tx = conn
        .transaction_with_behavior(rusqlite::TransactionBehavior::Deferred)
        .map_err(|err| sqlite_readonly_error("begin read transaction failed", err))?;

    let schema_version: i64 = tx
        .query_row("SELECT version FROM schema_meta WHERE id = 1", [], |row| {
            row.get(0)
        })
        .map_err(|err| sqlite_readonly_error("schema_meta query failed", err))?;
    if schema_version != i64::from(crate::SCHEMA_VERSION) {
        return Err(ObservationJournalError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "unsupported state.db schema_meta version {schema_version} (expected {})",
                crate::SCHEMA_VERSION
            ),
        )));
    }

    let mut snap = ReadonlyCoreStateSnapshot::default();

    {
        let mut stmt = tx
            .prepare(
                "SELECT binding_id, thread_uuid, label, delivered_seq, acked_seq
                 FROM bindings
                 ORDER BY rowid ASC",
            )
            .map_err(|err| sqlite_readonly_error("prepare bindings failed", err))?;
        let mut rows = stmt
            .query([])
            .map_err(|err| sqlite_readonly_error("query bindings failed", err))?;
        while let Some(row) = rows
            .next()
            .map_err(|err| sqlite_readonly_error("step bindings failed", err))?
        {
            let binding_id: String = row
                .get(0)
                .map_err(|err| sqlite_readonly_error("read bindings.binding_id failed", err))?;
            let thread_uuid: String = row
                .get(1)
                .map_err(|err| sqlite_readonly_error("read bindings.thread_uuid failed", err))?;
            // An approved external host uses a private receipt owner, never a Codex chat target.
            if crate::client_conversations::is_external_thread_ref(&thread_uuid) {
                continue;
            }
            let label: String = row
                .get(2)
                .map_err(|err| sqlite_readonly_error("read bindings.label failed", err))?;
            let delivered_seq_raw: i64 = row
                .get(3)
                .map_err(|err| sqlite_readonly_error("read bindings.delivered_seq failed", err))?;
            let acked_seq_raw: i64 = row
                .get(4)
                .map_err(|err| sqlite_readonly_error("read bindings.acked_seq failed", err))?;

            snap.bindings.push(ReadonlyBindingRecord {
                binding_id,
                thread_uuid,
                label,
                delivered_seq: convert_u64_column("bindings", "delivered_seq", delivered_seq_raw)?,
                acked_seq: convert_u64_column("bindings", "acked_seq", acked_seq_raw)?,
            });
        }
    }

    {
        let mut stmt = tx
            .prepare(
                "SELECT run_id, binding_id, revision, status, active_question_id,
                        started_at_ms, updated_at_ms, completed_at_ms, cancelled_at_ms
                 FROM runs
                 ORDER BY started_at_ms DESC, run_id ASC",
            )
            .map_err(|err| sqlite_readonly_error("prepare runs failed", err))?;
        let mut rows = stmt
            .query([])
            .map_err(|err| sqlite_readonly_error("query runs failed", err))?;
        while let Some(row) = rows
            .next()
            .map_err(|err| sqlite_readonly_error("step runs failed", err))?
        {
            let run_id: String = row
                .get(0)
                .map_err(|err| sqlite_readonly_error("read runs.run_id failed", err))?;
            let binding_id: String = row
                .get(1)
                .map_err(|err| sqlite_readonly_error("read runs.binding_id failed", err))?;
            let revision_raw: i64 = row
                .get(2)
                .map_err(|err| sqlite_readonly_error("read runs.revision failed", err))?;
            let status: String = row
                .get(3)
                .map_err(|err| sqlite_readonly_error("read runs.status failed", err))?;
            let active_question_id: Option<String> = row
                .get(4)
                .map_err(|err| sqlite_readonly_error("read runs.active_question_id failed", err))?;
            let started_at_ms: i64 = row
                .get(5)
                .map_err(|err| sqlite_readonly_error("read runs.started_at_ms failed", err))?;
            let updated_at_ms: i64 = row
                .get(6)
                .map_err(|err| sqlite_readonly_error("read runs.updated_at_ms failed", err))?;
            let completed_at_ms: Option<i64> = row
                .get(7)
                .map_err(|err| sqlite_readonly_error("read runs.completed_at_ms failed", err))?;
            let cancelled_at_ms: Option<i64> = row
                .get(8)
                .map_err(|err| sqlite_readonly_error("read runs.cancelled_at_ms failed", err))?;

            snap.runs.push(ReadonlyRunRecord {
                run_id,
                binding_id,
                revision: convert_u64_column("runs", "revision", revision_raw)?,
                status,
                active_question_id,
                started_at_ms,
                updated_at_ms,
                completed_at_ms,
                cancelled_at_ms,
            });
        }
    }

    {
        let mut stmt = tx
            .prepare(
                "SELECT worker_id, run_id, binding_id, revision, status, profile_id, profile_digest, provider,
                        requested_model, requested_effort, observed_model, observed_effort,
                        instruction, claim_id, attempt_count, execution_binding_json,
                        worktree_json, progress_json, outcome_json,
                        created_at_ms, updated_at_ms, started_at_ms, completed_at_ms,
                        cancel_requested_at_ms, cancel_reason
                 FROM workers
                 ORDER BY created_at_ms DESC, worker_id ASC",
            )
            .map_err(|err| sqlite_readonly_error("prepare workers failed", err))?;
        let mut rows = stmt
            .query([])
            .map_err(|err| sqlite_readonly_error("query workers failed", err))?;
        while let Some(row) = rows
            .next()
            .map_err(|err| sqlite_readonly_error("step workers failed", err))?
        {
            let worker_id: String = row
                .get(0)
                .map_err(|err| sqlite_readonly_error("read workers.worker_id failed", err))?;
            let run_id: String = row
                .get(1)
                .map_err(|err| sqlite_readonly_error("read workers.run_id failed", err))?;
            let binding_id: String = row
                .get(2)
                .map_err(|err| sqlite_readonly_error("read workers.binding_id failed", err))?;
            let revision_raw: i64 = row
                .get(3)
                .map_err(|err| sqlite_readonly_error("read workers.revision failed", err))?;
            let status: String = row
                .get(4)
                .map_err(|err| sqlite_readonly_error("read workers.status failed", err))?;
            let profile_id: String = row
                .get(5)
                .map_err(|err| sqlite_readonly_error("read workers.profile_id failed", err))?;
            let profile_digest: String = row
                .get(6)
                .map_err(|err| sqlite_readonly_error("read workers.profile_digest failed", err))?;
            let provider: String = row
                .get(7)
                .map_err(|err| sqlite_readonly_error("read workers.provider failed", err))?;
            let requested_model: String = row
                .get(8)
                .map_err(|err| sqlite_readonly_error("read workers.requested_model failed", err))?;
            let requested_effort: String = row.get(9).map_err(|err| {
                sqlite_readonly_error("read workers.requested_effort failed", err)
            })?;
            let observed_model: Option<String> = row
                .get(10)
                .map_err(|err| sqlite_readonly_error("read workers.observed_model failed", err))?;
            let observed_effort: Option<String> = row
                .get(11)
                .map_err(|err| sqlite_readonly_error("read workers.observed_effort failed", err))?;
            let instruction: String = row
                .get(12)
                .map_err(|err| sqlite_readonly_error("read workers.instruction failed", err))?;
            let claim_id: Option<String> = row
                .get(13)
                .map_err(|err| sqlite_readonly_error("read workers.claim_id failed", err))?;
            let attempt_count_raw: i64 = row
                .get(14)
                .map_err(|err| sqlite_readonly_error("read workers.attempt_count failed", err))?;
            let execution_binding_json: Option<String> = row.get(15).map_err(|err| {
                sqlite_readonly_error("read workers.execution_binding_json failed", err)
            })?;
            let worktree_json: String = row
                .get(16)
                .map_err(|err| sqlite_readonly_error("read workers.worktree_json failed", err))?;
            let progress_json: String = row
                .get(17)
                .map_err(|err| sqlite_readonly_error("read workers.progress_json failed", err))?;
            let outcome_json: Option<String> = row
                .get(18)
                .map_err(|err| sqlite_readonly_error("read workers.outcome_json failed", err))?;
            let created_at_ms: i64 = row
                .get(19)
                .map_err(|err| sqlite_readonly_error("read workers.created_at_ms failed", err))?;
            let updated_at_ms: i64 = row
                .get(20)
                .map_err(|err| sqlite_readonly_error("read workers.updated_at_ms failed", err))?;
            let started_at_ms: Option<i64> = row
                .get(21)
                .map_err(|err| sqlite_readonly_error("read workers.started_at_ms failed", err))?;
            let completed_at_ms: Option<i64> = row
                .get(22)
                .map_err(|err| sqlite_readonly_error("read workers.completed_at_ms failed", err))?;
            let cancel_requested_at_ms: Option<i64> = row.get(23).map_err(|err| {
                sqlite_readonly_error("read workers.cancel_requested_at_ms failed", err)
            })?;
            let cancel_reason: Option<String> = row
                .get(24)
                .map_err(|err| sqlite_readonly_error("read workers.cancel_reason failed", err))?;

            snap.workers.push(ReadonlyWorkerRecord {
                worker_id,
                run_id,
                binding_id,
                revision: convert_u64_column("workers", "revision", revision_raw)?,
                status,
                profile_id,
                profile_digest,
                provider,
                requested_model,
                requested_effort,
                observed_model,
                observed_effort,
                instruction,
                claim_id,
                attempt_count: convert_u32_column("workers", "attempt_count", attempt_count_raw)?,
                execution_binding_json,
                worktree_json,
                progress_json,
                outcome_json,
                created_at_ms,
                updated_at_ms,
                started_at_ms,
                completed_at_ms,
                cancel_requested_at_ms,
                cancel_reason,
            });
        }
    }

    {
        let mut stmt = tx
            .prepare(
                "SELECT event_id, binding_id, seq, run_id, revision, kind, important, created_at_ms
                 FROM events
                 ORDER BY binding_id ASC, seq ASC",
            )
            .map_err(|err| sqlite_readonly_error("prepare events failed", err))?;
        let mut rows = stmt
            .query([])
            .map_err(|err| sqlite_readonly_error("query events failed", err))?;
        while let Some(row) = rows
            .next()
            .map_err(|err| sqlite_readonly_error("step events failed", err))?
        {
            let event_id: String = row
                .get(0)
                .map_err(|err| sqlite_readonly_error("read events.event_id failed", err))?;
            let binding_id: String = row
                .get(1)
                .map_err(|err| sqlite_readonly_error("read events.binding_id failed", err))?;
            let seq_raw: i64 = row
                .get(2)
                .map_err(|err| sqlite_readonly_error("read events.seq failed", err))?;
            let run_id: String = row
                .get(3)
                .map_err(|err| sqlite_readonly_error("read events.run_id failed", err))?;
            let revision_raw: i64 = row
                .get(4)
                .map_err(|err| sqlite_readonly_error("read events.revision failed", err))?;
            let kind: String = row
                .get(5)
                .map_err(|err| sqlite_readonly_error("read events.kind failed", err))?;
            let important_raw: i64 = row
                .get(6)
                .map_err(|err| sqlite_readonly_error("read events.important failed", err))?;
            let created_at_ms: i64 = row
                .get(7)
                .map_err(|err| sqlite_readonly_error("read events.created_at_ms failed", err))?;

            snap.events.push(ReadonlyEventRecord {
                event_id,
                binding_id,
                seq: convert_u64_column("events", "seq", seq_raw)?,
                run_id,
                revision: convert_u64_column("events", "revision", revision_raw)?,
                kind,
                important: important_raw != 0,
                created_at_ms,
            });
        }
    }

    {
        let mut stmt = tx
            .prepare(
                "SELECT batch_id, binding_id, from_seq, to_seq, event_count, created_at_ms, acked_at_ms
                 FROM event_batches
                 ORDER BY created_at_ms ASC, batch_id ASC",
            )
            .map_err(|err| sqlite_readonly_error("prepare event_batches failed", err))?;
        let mut rows = stmt
            .query([])
            .map_err(|err| sqlite_readonly_error("query event_batches failed", err))?;
        while let Some(row) = rows
            .next()
            .map_err(|err| sqlite_readonly_error("step event_batches failed", err))?
        {
            let batch_id: String = row
                .get(0)
                .map_err(|err| sqlite_readonly_error("read event_batches.batch_id failed", err))?;
            let binding_id: String = row.get(1).map_err(|err| {
                sqlite_readonly_error("read event_batches.binding_id failed", err)
            })?;
            let from_seq_raw: i64 = row
                .get(2)
                .map_err(|err| sqlite_readonly_error("read event_batches.from_seq failed", err))?;
            let to_seq_raw: i64 = row
                .get(3)
                .map_err(|err| sqlite_readonly_error("read event_batches.to_seq failed", err))?;
            let event_count_raw: i64 = row.get(4).map_err(|err| {
                sqlite_readonly_error("read event_batches.event_count failed", err)
            })?;
            let created_at_ms: i64 = row.get(5).map_err(|err| {
                sqlite_readonly_error("read event_batches.created_at_ms failed", err)
            })?;
            let acked_at_ms: Option<i64> = row.get(6).map_err(|err| {
                sqlite_readonly_error("read event_batches.acked_at_ms failed", err)
            })?;

            snap.event_batches.push(ReadonlyEventBatchRecord {
                batch_id,
                binding_id,
                from_seq: convert_u64_column("event_batches", "from_seq", from_seq_raw)?,
                to_seq: convert_u64_column("event_batches", "to_seq", to_seq_raw)?,
                event_count: convert_usize_column("event_batches", "event_count", event_count_raw)?,
                created_at_ms,
                acked_at_ms,
            });
        }
    }

    {
        let mut stmt = tx
            .prepare(
                "SELECT binding_id, thread_uuid, status, claim_id, pending_since_seq,
                        latest_important_seq, covered_up_to_seq, claimed_at_ms, resolved_at_ms
                 FROM wakeups
                 ORDER BY binding_id ASC",
            )
            .map_err(|err| sqlite_readonly_error("prepare wakeups failed", err))?;
        let mut rows = stmt
            .query([])
            .map_err(|err| sqlite_readonly_error("query wakeups failed", err))?;
        while let Some(row) = rows
            .next()
            .map_err(|err| sqlite_readonly_error("step wakeups failed", err))?
        {
            let binding_id: String = row
                .get(0)
                .map_err(|err| sqlite_readonly_error("read wakeups.binding_id failed", err))?;
            let thread_uuid: String = row
                .get(1)
                .map_err(|err| sqlite_readonly_error("read wakeups.thread_uuid failed", err))?;
            if crate::client_conversations::is_external_thread_ref(&thread_uuid) {
                continue;
            }
            let status: String = row
                .get(2)
                .map_err(|err| sqlite_readonly_error("read wakeups.status failed", err))?;
            let claim_id: Option<String> = row
                .get(3)
                .map_err(|err| sqlite_readonly_error("read wakeups.claim_id failed", err))?;
            let pending_since_seq_raw: Option<i64> = row.get(4).map_err(|err| {
                sqlite_readonly_error("read wakeups.pending_since_seq failed", err)
            })?;
            let latest_important_seq_raw: i64 = row.get(5).map_err(|err| {
                sqlite_readonly_error("read wakeups.latest_important_seq failed", err)
            })?;
            let covered_up_to_seq_raw: i64 = row.get(6).map_err(|err| {
                sqlite_readonly_error("read wakeups.covered_up_to_seq failed", err)
            })?;
            let claimed_at_ms: Option<i64> = row
                .get(7)
                .map_err(|err| sqlite_readonly_error("read wakeups.claimed_at_ms failed", err))?;
            let resolved_at_ms: Option<i64> = row
                .get(8)
                .map_err(|err| sqlite_readonly_error("read wakeups.resolved_at_ms failed", err))?;

            let pending_since_seq = match pending_since_seq_raw {
                Some(val) => Some(convert_u64_column("wakeups", "pending_since_seq", val)?),
                None => None,
            };

            snap.wakeups.push(ReadonlyWakeupRecord {
                binding_id,
                thread_uuid,
                status,
                claim_id,
                pending_since_seq,
                latest_important_seq: convert_u64_column(
                    "wakeups",
                    "latest_important_seq",
                    latest_important_seq_raw,
                )?,
                covered_up_to_seq: convert_u64_column(
                    "wakeups",
                    "covered_up_to_seq",
                    covered_up_to_seq_raw,
                )?,
                claimed_at_ms,
                resolved_at_ms,
            });
        }
    }

    read_readonly_backlog_tables(&tx, &mut snap)?;

    drop(tx);
    drop(conn);

    let parent_post_meta = validate_private_dir_metadata(parent)?;
    verify_unchanged_dir_metadata(
        &parent_pre_meta,
        &parent_post_meta,
        "state.db parent directory",
    )?;
    let db_post_meta = validate_readonly_sqlite_file(
        database_path,
        &parent_post_meta,
        MAX_CORE_DB_BYTES,
        "state.db",
    )?;
    verify_unchanged_file_metadata(&db_pre_meta, &db_post_meta, "state.db")?;

    match (wal_pre_meta, shm_pre_meta) {
        (Some(wal_pre), Some(shm_pre)) => {
            let wal_post = inspect_readonly_sqlite_sidecar(
                &wal_path,
                &parent_post_meta,
                MAX_CORE_DB_BYTES,
                "state.db-wal sidecar",
            )?
            .ok_or_else(|| {
                ObservationJournalError::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "sqlite read-only state.db-wal sidecar disappeared during read",
                ))
            })?;
            verify_unchanged_file_metadata(&wal_pre, &wal_post, "state.db-wal sidecar")?;

            let shm_post = inspect_readonly_sqlite_sidecar(
                &shm_path,
                &parent_post_meta,
                MAX_CORE_DB_BYTES,
                "state.db-shm sidecar",
            )?
            .ok_or_else(|| {
                ObservationJournalError::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "sqlite read-only state.db-shm sidecar disappeared during read",
                ))
            })?;
            verify_unchanged_shm_metadata(&shm_pre, &shm_post, "state.db-shm sidecar")?;
        }
        (None, None) => {
            verify_sqlite_sidecar_absent(&wal_path, "state.db-wal sidecar")?;
            verify_sqlite_sidecar_absent(&shm_path, "state.db-shm sidecar")?;
        }
        (Some(_), None) | (None, Some(_)) => unreachable!(),
    }

    Ok(snap)
}

/// Wire schema version for [`WorkspaceSnapshot`] envelopes (`1`).
pub const WORKSPACE_SNAPSHOT_SCHEMA_VERSION: u32 = 1;

/// Default page limit for paginated [`ObservationRequest`] reads.
pub const DEFAULT_OBSERVATION_REQUEST_PAGE_LIMIT: usize = 50;

/// Maximum records returned per paginated [`ObservationRequest`] page (`200`).
pub const MAX_OBSERVATION_REQUEST_PAGE_LIMIT: usize = 200;

/// Maximum [`ObservationJob`] entries projected in a snapshot (`500`).
pub const MAX_OBSERVATION_JOBS: usize = 500;

/// Maximum [`ObservationRequest`] entries retained in the frontend request window (`1,000`).
pub const MAX_OBSERVATION_FRONTEND_REQUEST_WINDOW: usize = 1_000;

/// Maximum serialized UTF-8 byte size (`64 KiB`) of a single native sample sidecar file.
pub const MAX_WORKSPACE_NATIVE_SAMPLE_SIDECAR_BYTES: usize = 64 * 1024;

/// Maximum number of native sample sidecar files retained per observation source (`128`).
pub const MAX_WORKSPACE_NATIVE_SAMPLES_PER_SOURCE: usize = 128;

/// Maximum number of safe items retained in a [`WorkspaceMessagesWindow`] (`1,000`).
pub const MAX_WORKSPACE_MESSAGES_WINDOW: usize = 1_000;

/// Maximum backlog items retained per canonical chat in [`WorkspaceChatWork`] (`200`).
pub const MAX_WORKSPACE_CHAT_WORK_ITEMS_PER_CHAT: usize = 200;

/// Maximum backlog history events retained per canonical chat in [`WorkspaceChatWork`] (`500`).
pub const MAX_WORKSPACE_CHAT_WORK_EVENTS_PER_CHAT: usize = 500;

/// Maximum Worker presence rows retained per canonical chat in [`WorkspaceChatWork`] (`32`).
pub const MAX_WORKSPACE_CHAT_WORK_PRESENCE_PER_CHAT: usize = 32;

/// Maximum backlog items retained across all chats in [`WorkspaceSnapshot::chat_work`] (`1,000`).
pub const MAX_WORKSPACE_CHAT_WORK_ITEMS_TOTAL: usize = 1_000;

/// Maximum backlog history events retained across all chats in [`WorkspaceSnapshot::chat_work`]
/// (`2,000`).
pub const MAX_WORKSPACE_CHAT_WORK_EVENTS_TOTAL: usize = 2_000;

/// Maximum Worker presence rows retained across all chats in [`WorkspaceSnapshot::chat_work`]
/// (`64`).
pub const MAX_WORKSPACE_CHAT_WORK_PRESENCE_TOTAL: usize = 64;

/// Maximum Worker execution metadata rows retained per canonical chat in [`WorkspaceChatWork`]
/// (`32`).
pub const MAX_WORKSPACE_CHAT_WORK_EXECUTIONS_PER_CHAT: usize = 32;

/// Maximum Worker execution metadata rows retained across all chats in
/// [`WorkspaceSnapshot::chat_work`] (`128`).
pub const MAX_WORKSPACE_CHAT_WORK_EXECUTIONS_TOTAL: usize = 128;

/// Maximum shadow decision advisor badges retained per canonical chat in [`WorkspaceChatWork`]
/// (`32`).
pub const MAX_WORKSPACE_CHAT_WORK_DECISION_BADGES_PER_CHAT: usize = 32;

/// Maximum shadow decision advisor badges retained across all chats in
/// [`WorkspaceSnapshot::chat_work`] (`128`).
pub const MAX_WORKSPACE_CHAT_WORK_DECISION_BADGES_TOTAL: usize = 128;

/// Maximum Worker executions retained per binding while reading backlog evidence (`500`).
pub const MAX_READONLY_BACKLOG_EXECUTIONS_PER_BINDING: usize = 500;

/// Maximum age (`5,000 ms`) accepted for a fresh Worker presence sample, matching the runtime
/// presence DTO.
pub const MAX_WORKSPACE_BACKLOG_PRESENCE_SAMPLE_AGE_MS: u64 = 5_000;

/// Maximum structured job history records projected per `(source_id, binding_id)` (`64`),
/// matching the durable coworker ledger capacity.
pub const MAX_WORKSPACE_JOBS_PER_BINDING: usize = 64;

/// Maximum tasks projected per [`WorkspaceJobHistory`] (`64`),
/// matching the durable coworker ledger capacity.
pub const MAX_WORKSPACE_TASKS_PER_JOB: usize = 64;

/// Maximum attempts projected per [`WorkspaceTaskHistory`] (`16`),
/// matching the durable coworker ledger capacity.
pub const MAX_WORKSPACE_ATTEMPTS_PER_TASK: usize = 16;

/// Maximum task candidates projected per [`WorkspaceTaskHistory`] (`16`),
/// matching the durable coworker ledger capacity.
pub const MAX_WORKSPACE_CANDIDATES_PER_TASK: usize = 16;

/// Maximum run references projected per [`WorkspaceJobHistory`] (`256`).
pub const MAX_WORKSPACE_RUNS_PER_JOB: usize = 256;

/// Maximum outbox reservation/dispatch records projected per [`WorkspaceJobHistory`] (`256`),
/// matching the durable coworker ledger capacity.
pub const MAX_WORKSPACE_OUTBOX_PER_JOB: usize = 256;

/// Maximum combined integration candidates projected per [`WorkspaceJobHistory`] (`32`),
/// matching the durable coworker ledger capacity.
pub const MAX_WORKSPACE_COMBINED_CANDIDATES_PER_JOB: usize = 32;

/// Maximum correlated link identifiers retained per list inside [`WorkspaceRecordLinks`] (`64`).
pub const MAX_WORKSPACE_RECORD_LINKS_PER_LIST: usize = 64;

/// Maximum store-verified external resolution receipts retained per job history (`64`).
pub const MAX_WORKSPACE_EXTERNAL_RESOLUTIONS_PER_JOB: usize = 64;

/// Maximum covered-attention rows retained per external resolution (`65`): one explicit
/// job-level row plus up to [`MAX_WORKSPACE_TASKS_PER_JOB`] task rows.
pub const MAX_WORKSPACE_COVERED_ATTENTION_PER_RESOLUTION: usize = MAX_WORKSPACE_TASKS_PER_JOB + 1;

/// Initial native observation sampling interval in milliseconds (`2,000 ms` / `2 s`).
pub const WORKSPACE_SAMPLING_INTERVAL_MS: u64 = 2_000;

/// Native metadata read timeout in milliseconds (`750 ms`).
pub const WORKSPACE_METADATA_TIMEOUT_MS: u64 = 750;

/// Native sample staleness threshold in milliseconds (`10,000 ms` / `10 s`).
pub const WORKSPACE_SAMPLE_STALE_THRESHOLD_MS: u64 = 10_000;

const NIL_UUID_HYPHENATED: &str = "00000000-0000-0000-0000-000000000000";

/// Contract validation and bounding errors for workspace observation projections.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum WorkspaceContractError {
    /// A [`WorkspaceChatIdentity`] component was missing, malformed, or substituted with a
    /// non-identity token (such as a chat title, `sessionId`, or `job_id`).
    #[error("invalid workspace chat identity field `{field}`: {reason}")]
    InvalidChatIdentity {
        /// Name of the invalid identity field.
        field: &'static str,
        /// Human-readable validation failure reason.
        reason: String,
    },
    /// A [`WorkspaceNativeSample`] failed structural validation.
    #[error("invalid workspace native sample: {0}")]
    InvalidNativeSample(String),
    /// A native sample sidecar exceeded [`MAX_WORKSPACE_NATIVE_SAMPLE_SIDECAR_BYTES`].
    #[error("native sample sidecar size ({actual_bytes} bytes) exceeds {max_bytes}-byte limit")]
    SidecarTooLarge {
        /// Serialized byte length of the sidecar payload.
        actual_bytes: usize,
        /// Maximum permitted byte length (`65,536`).
        max_bytes: usize,
    },
    /// A `Messages` item attempted to use a forbidden or unrecognized source kind (such as a raw
    /// transcript or synthetic user message).
    #[error("forbidden or unrecognized workspace message source kind `{0}`")]
    ForbiddenMessageSource(String),
    /// Malformed UTF-8 or JSON payload when decoding a sidecar.
    #[error("invalid workspace JSON payload: {0}")]
    InvalidJson(String),
}

fn deserialize_null_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    T: Default + Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

fn default_unknown_token() -> String {
    "unknown".to_string()
}

fn deserialize_non_empty_or_unknown<'de, D>(deserializer: D) -> Result<String, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let raw = Option::<String>::deserialize(deserializer)?;
    Ok(sanitize_status_token(raw.as_deref()))
}

fn default_sampling_interval_ms() -> u64 {
    WORKSPACE_SAMPLING_INTERVAL_MS
}

fn default_metadata_timeout_ms() -> u64 {
    WORKSPACE_METADATA_TIMEOUT_MS
}

fn default_stale_threshold_ms() -> u64 {
    WORKSPACE_SAMPLE_STALE_THRESHOLD_MS
}

fn default_max_messages_window() -> usize {
    MAX_WORKSPACE_MESSAGES_WINDOW
}

fn default_max_summary_chars() -> usize {
    MAX_OBSERVATION_SUMMARY_CHARS
}

fn default_workspace_schema_version() -> u32 {
    WORKSPACE_SNAPSHOT_SCHEMA_VERSION
}

fn default_observation_job_state_unknown() -> ObservationJobState {
    ObservationJobState::Unknown
}

fn deserialize_workspace_job_state<'de, D>(deserializer: D) -> Result<ObservationJobState, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let raw = Option::<String>::deserialize(deserializer)?;
    let state = match raw.as_deref().map(str::trim) {
        Some("planning") => ObservationJobState::Planning,
        Some("ready") => ObservationJobState::Ready,
        Some("running") => ObservationJobState::Running,
        Some("reviewing") => ObservationJobState::Reviewing,
        Some("needs_user") => ObservationJobState::NeedsUser,
        Some("completed") => ObservationJobState::Completed,
        Some("failed") => ObservationJobState::Failed,
        _ => ObservationJobState::Unknown,
    };
    Ok(state)
}

fn default_observation_delivery_stage_unknown() -> ObservationDeliveryStage {
    ObservationDeliveryStage::Unknown
}

fn deserialize_workspace_delivery_stage<'de, D>(
    deserializer: D,
) -> Result<ObservationDeliveryStage, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let raw = Option::<String>::deserialize(deserializer)?;
    let stage = match raw.as_deref().map(str::trim) {
        Some("result_ready") => ObservationDeliveryStage::ResultReady,
        Some("notification_submitted") => ObservationDeliveryStage::NotificationSubmitted,
        Some("batch_delivered") => ObservationDeliveryStage::BatchDelivered,
        Some("batch_acknowledged") => ObservationDeliveryStage::BatchAcknowledged,
        Some("response_returned") => ObservationDeliveryStage::ResponseReturned,
        Some("failed") => ObservationDeliveryStage::Failed,
        _ => ObservationDeliveryStage::Unknown,
    };
    Ok(stage)
}

fn default_empty_observation_snapshot() -> ObservationSnapshot {
    ObservationSnapshot {
        schema_version: OBSERVATION_SCHEMA_VERSION,
        generated_at_ms: 0,
        sources: Vec::new(),
        jobs: Vec::new(),
        requests: Vec::new(),
        next_cursor: None,
        has_more: false,
        jobs_has_more: false,
        warnings: Vec::new(),
        warning_contexts: Vec::new(),
    }
}

fn sanitize_status_token(raw: Option<&str>) -> String {
    let Some(raw) = raw else {
        return default_unknown_token();
    };
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.len() > 64
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
        || contains_sensitive_marker(&trimmed.to_ascii_lowercase())
    {
        default_unknown_token()
    } else {
        trimmed.to_string()
    }
}

fn clean_opt_id(raw: Option<&str>) -> Option<String> {
    raw.and_then(validate_correlation_id)
}

fn clean_opt_summary(raw: Option<&str>) -> Option<String> {
    raw.map(sanitize_workspace_summary)
        .filter(|s| !s.is_empty())
}

fn clean_id_list(items: &[String], max_items: usize) -> Vec<String> {
    items
        .iter()
        .filter_map(|id| validate_correlation_id(id))
        .take(max_items)
        .collect()
}

fn cap_tail<T>(mut items: Vec<T>, max_len: usize) -> (Vec<T>, usize) {
    let omitted = items.len().saturating_sub(max_len);
    if omitted > 0 {
        items.drain(0..omitted);
    }
    (items, omitted)
}

fn is_forbidden_chat_identity_substitute_token(raw: &str) -> bool {
    let lower = raw.to_ascii_lowercase();
    lower.starts_with("job_")
        || lower.starts_with("job-")
        || lower.starts_with("job:")
        || lower.starts_with("plan_")
        || lower.starts_with("plan-")
        || lower.starts_with("plan:")
        || lower.starts_with("sess_")
        || lower.starts_with("sess-")
        || lower.starts_with("sess:")
        || lower.starts_with("session_")
        || lower.starts_with("session-")
        || lower.starts_with("session:")
        || lower.starts_with("sessionid")
}

fn validate_workspace_source_id(raw: &str) -> Result<String, WorkspaceContractError> {
    if raw.is_empty() || raw.len() > crate::MAX_LABEL_LEN || raw.trim() != raw {
        return Err(WorkspaceContractError::InvalidChatIdentity {
            field: "source_id",
            reason: "must be a non-empty trimmed identifier up to 128 bytes".to_string(),
        });
    }
    if !raw
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
    {
        return Err(WorkspaceContractError::InvalidChatIdentity {
            field: "source_id",
            reason: "must contain only ASCII [A-Za-z0-9_.-] characters".to_string(),
        });
    }
    if contains_sensitive_marker(&raw.to_ascii_lowercase()) {
        return Err(WorkspaceContractError::InvalidChatIdentity {
            field: "source_id",
            reason: "must not contain sensitive markers".to_string(),
        });
    }
    if is_forbidden_chat_identity_substitute_token(raw) {
        return Err(WorkspaceContractError::InvalidChatIdentity {
            field: "source_id",
            reason: "job_id, plan_id, or sessionId cannot replace source_id".to_string(),
        });
    }
    Ok(raw.to_string())
}

fn validate_workspace_binding_id(raw: &str) -> Result<String, WorkspaceContractError> {
    let Some(clean) = validate_correlation_id(raw) else {
        return Err(WorkspaceContractError::InvalidChatIdentity {
            field: "binding_id",
            reason: "must be a valid non-empty ASCII identifier up to 128 bytes".to_string(),
        });
    };
    if clean != raw {
        return Err(WorkspaceContractError::InvalidChatIdentity {
            field: "binding_id",
            reason: "must not contain leading or trailing whitespace".to_string(),
        });
    }
    if is_forbidden_chat_identity_substitute_token(&clean) {
        return Err(WorkspaceContractError::InvalidChatIdentity {
            field: "binding_id",
            reason: "job_id, plan_id, or sessionId cannot replace binding_id".to_string(),
        });
    }
    Ok(clean)
}

fn is_canonical_lowercase_non_nil_uuid(raw: &str) -> bool {
    if raw.len() != 36 || raw == NIL_UUID_HYPHENATED {
        return false;
    }
    for (idx, b) in raw.bytes().enumerate() {
        let is_hyphen = matches!(idx, 8 | 13 | 18 | 23);
        if is_hyphen {
            if b != b'-' {
                return false;
            }
        } else if !(b.is_ascii_digit() || (b'a'..=b'f').contains(&b)) {
            return false;
        }
    }
    true
}

fn validate_workspace_thread_uuid(raw: &str) -> Result<String, WorkspaceContractError> {
    if !is_canonical_lowercase_non_nil_uuid(raw) {
        return Err(WorkspaceContractError::InvalidChatIdentity {
            field: "thread_uuid",
            reason: "must be a canonical lowercase hyphenated non-nil UUID".to_string(),
        });
    }
    Ok(raw.to_string())
}

/// Validates that `raw` is a canonical trimmed absolute project path up to 512 UTF-8 bytes
/// without `//` / `.` / `..` segments, trailing slashes, control characters, or secret-like markers.
pub fn validate_canonical_project_scope(raw: &str) -> Result<String, WorkspaceContractError> {
    if raw.is_empty()
        || raw.len() > crate::MAX_WORKER_PATH_BYTES
        || raw.trim() != raw
        || !raw.starts_with('/')
        || raw.chars().any(char::is_control)
    {
        return Err(WorkspaceContractError::InvalidChatIdentity {
            field: "canonical_project_scope",
            reason: "must be a trimmed absolute path up to 512 UTF-8 bytes".to_string(),
        });
    }
    if raw.contains("//")
        || raw == "/."
        || raw == "/.."
        || raw.contains("/./")
        || raw.contains("/../")
        || raw.ends_with("/.")
        || raw.ends_with("/..")
        || (raw.len() > 1 && raw.ends_with('/'))
    {
        return Err(WorkspaceContractError::InvalidChatIdentity {
            field: "canonical_project_scope",
            reason: "must not contain '//', '.', '..', or trailing slashes".to_string(),
        });
    }
    if contains_sk_prefix_marker(&raw.to_ascii_lowercase()) {
        return Err(WorkspaceContractError::InvalidChatIdentity {
            field: "canonical_project_scope",
            reason: "must not contain secret-like tokens".to_string(),
        });
    }
    Ok(raw.to_string())
}

/// Sanitized workspace summary text paired with Unicode-safe truncation and redaction metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceSanitizedSummary {
    /// Sanitized text guaranteed to contain at most [`MAX_OBSERVATION_SUMMARY_CHARS`] Unicode scalar values.
    pub summary: String,
    /// `true` when the normalized text exceeded [`MAX_OBSERVATION_SUMMARY_CHARS`] and was truncated.
    pub truncated: bool,
    /// Original character count after control-character/whitespace normalization (or `None` when redacted).
    pub original_char_count: Option<usize>,
    /// `true` when sensitive marker detection replaced the text with `[redacted sensitive metadata]`.
    pub redacted: bool,
}

/// Sanitizes a workspace summary string, collapsing control characters and whitespace, redacting
/// secret-like markers, and enforcing a strict Unicode-safe [`MAX_OBSERVATION_SUMMARY_CHARS`]
/// (`240` scalar values, inclusive of `"..."`) character bound.
pub fn sanitize_workspace_summary_with_meta(raw: &str) -> WorkspaceSanitizedSummary {
    let collapsed: String = raw
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");

    let lower = collapsed.to_ascii_lowercase();
    if contains_sk_prefix_marker(&lower)
        || lower.contains("bearer ")
        || lower.contains("api_key")
        || lower.contains("apikey")
        || lower.contains("authorization:")
        || lower.contains("secret")
        || lower.contains("password")
    {
        return WorkspaceSanitizedSummary {
            summary: "[redacted sensitive metadata]".to_string(),
            truncated: false,
            original_char_count: None,
            redacted: true,
        };
    }

    let char_count = collapsed.chars().count();
    if char_count <= MAX_OBSERVATION_SUMMARY_CHARS {
        WorkspaceSanitizedSummary {
            summary: collapsed,
            truncated: false,
            original_char_count: Some(char_count),
            redacted: false,
        }
    } else {
        let keep = MAX_OBSERVATION_SUMMARY_CHARS.saturating_sub(3);
        let mut out: String = collapsed.chars().take(keep).collect();
        out.push_str("...");
        WorkspaceSanitizedSummary {
            summary: out,
            truncated: true,
            original_char_count: Some(char_count),
            redacted: false,
        }
    }
}

/// Sanitizes a workspace summary string to at most [`MAX_OBSERVATION_SUMMARY_CHARS`] (`240`)
/// Unicode scalar values (including `"..."` when truncated).
pub fn sanitize_workspace_summary(raw: &str) -> String {
    sanitize_workspace_summary_with_meta(raw).summary
}

/// Authoritative observational identity for a native conversation.
///
/// Always requires all four verified components: `source_id`, `binding_id`, `thread_uuid`, and
/// `canonical_project_scope`. Display titles (`thread_label`), shared-fork `sessionId` tokens, and
/// `job_id` / `plan_id` identifiers must never substitute for chat identity.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Default)]
pub struct WorkspaceChatIdentity {
    /// Validated observation source identifier (`default`, `src_...`, `ctx_...`).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub source_id: String,
    /// Validated scoped software `binding_id` (`bnd_...`, `apr_...`).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub binding_id: String,
    /// Canonical lowercase hyphenated non-nil native `thread_uuid`.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub thread_uuid: String,
    /// Verified canonical absolute project path scoping this conversation.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub canonical_project_scope: String,
}

impl WorkspaceChatIdentity {
    /// Constructs and validates an authoritative [`WorkspaceChatIdentity`].
    pub fn new(
        source_id: &str,
        binding_id: &str,
        thread_uuid: &str,
        canonical_project_scope: &str,
    ) -> Result<Self, WorkspaceContractError> {
        let identity = Self {
            source_id: validate_workspace_source_id(source_id)?,
            binding_id: validate_workspace_binding_id(binding_id)?,
            thread_uuid: validate_workspace_thread_uuid(thread_uuid)?,
            canonical_project_scope: validate_canonical_project_scope(canonical_project_scope)?,
        };
        Ok(identity)
    }

    /// Validates all four components of this [`WorkspaceChatIdentity`].
    pub fn validate(&self) -> Result<(), WorkspaceContractError> {
        let _ = validate_workspace_source_id(&self.source_id)?;
        let _ = validate_workspace_binding_id(&self.binding_id)?;
        let _ = validate_workspace_thread_uuid(&self.thread_uuid)?;
        let _ = validate_canonical_project_scope(&self.canonical_project_scope)?;
        Ok(())
    }

    /// Returns a collision-free length-prefixed UTF-8 canonical key (`wchat:v1:...`) when valid,
    /// or `None` if any identity component fails validation.
    pub fn canonical_key(&self) -> Option<String> {
        self.validate().ok()?;
        Some(format!(
            "wchat:v1:{}:{}:{}:{}:{}:{}:{}:{}",
            self.source_id.len(),
            self.source_id,
            self.binding_id.len(),
            self.binding_id,
            self.thread_uuid.len(),
            self.thread_uuid,
            self.canonical_project_scope.len(),
            self.canonical_project_scope,
        ))
    }
}

/// Native sampling and staleness policy carried by [`WorkspaceSnapshot`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceSamplingPolicy {
    /// Target background sampling interval in milliseconds (`2,000 ms` initial default).
    #[serde(default = "default_sampling_interval_ms")]
    pub interval_ms: u64,
    /// Exact-thread metadata read timeout in milliseconds (`750 ms` default).
    #[serde(default = "default_metadata_timeout_ms")]
    pub metadata_timeout_ms: u64,
    /// Sample age threshold in milliseconds beyond which a live sample degrades to `stale` (`10,000 ms` default).
    #[serde(default = "default_stale_threshold_ms")]
    pub stale_threshold_ms: u64,
    /// Structural invariant: assembling a [`WorkspaceSnapshot`] never resets native sample age (`false`).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub snapshot_resets_sample_age: bool,
}

impl Default for WorkspaceSamplingPolicy {
    fn default() -> Self {
        Self {
            interval_ms: WORKSPACE_SAMPLING_INTERVAL_MS,
            metadata_timeout_ms: WORKSPACE_METADATA_TIMEOUT_MS,
            stale_threshold_ms: WORKSPACE_SAMPLE_STALE_THRESHOLD_MS,
            snapshot_resets_sample_age: false,
        }
    }
}

impl WorkspaceSamplingPolicy {
    /// Normalizes invalid zero intervals/thresholds to contract defaults and forces
    /// `snapshot_resets_sample_age` to `false`.
    pub fn normalized(&self) -> Self {
        Self {
            interval_ms: if self.interval_ms == 0 {
                WORKSPACE_SAMPLING_INTERVAL_MS
            } else {
                self.interval_ms
            },
            metadata_timeout_ms: if self.metadata_timeout_ms == 0 {
                WORKSPACE_METADATA_TIMEOUT_MS
            } else {
                self.metadata_timeout_ms
            },
            stale_threshold_ms: if self.stale_threshold_ms == 0 {
                WORKSPACE_SAMPLE_STALE_THRESHOLD_MS
            } else {
                self.stale_threshold_ms
            },
            snapshot_resets_sample_age: false,
        }
    }
}

/// Availability state of a native sample, chat projection, or workspace sub-window.
///
/// Strictly separated from [`WorkspaceActivityState`] (`working`, `idle`, `waiting_for_approval`,
/// `waiting_for_input`, `unknown`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceAvailabilityState {
    /// Source/sample is connected, verified, and within the staleness threshold.
    Available,
    /// Native parent/transport route is disconnected.
    Disconnected,
    /// Last successful sample age exceeded the staleness threshold (`> 10,000 ms` by default).
    Stale,
    /// Sample or sub-window is missing, unverified, unreadable, or unrecognized.
    #[default]
    #[serde(other)]
    Unavailable,
}

impl WorkspaceAvailabilityState {
    /// Returns the canonical `snake_case` wire string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Available => "available",
            Self::Disconnected => "disconnected",
            Self::Stale => "stale",
            Self::Unavailable => "unavailable",
        }
    }
}

/// Fine-grained conversational activity state for a verified native chat sample.
///
/// Kept strictly separate from [`WorkspaceAvailabilityState`] (`available`, `disconnected`,
/// `stale`, `unavailable`). When availability is not [`WorkspaceAvailabilityState::Available`],
/// effective live activity degrades to [`Self::Unknown`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceActivityState {
    /// Native chat is actively executing a turn or tool call.
    Working,
    /// Native chat is connected, verified, and idle between turns.
    Idle,
    /// Conversation or bound workflow is waiting on explicit human approval.
    WaitingForApproval,
    /// Conversation or bound workflow is waiting on human question/input response.
    WaitingForInput,
    /// Conversational activity detail is unknown, unverified, or masked by non-available status.
    #[default]
    #[serde(other)]
    Unknown,
}

impl WorkspaceActivityState {
    /// Returns the canonical `snake_case` wire string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Working => "working",
            Self::Idle => "idle",
            Self::WaitingForApproval => "waiting_for_approval",
            Self::WaitingForInput => "waiting_for_input",
            Self::Unknown => "unknown",
        }
    }
}

/// Transport connection state reported by a [`WorkspaceNativeSample`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceConnectionState {
    /// Verified native route is connected.
    Connected,
    /// Verified native route is disconnected.
    Disconnected,
    /// Route is reachable in degraded mode (for example transient metadata timeout).
    Degraded,
    /// Connection state is missing, unverified, or unrecognized.
    #[default]
    #[serde(other)]
    Unavailable,
}

/// Sample freshness state computed relative to `last_success_at_ms` and `stale_threshold_ms`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceFreshnessState {
    /// Sample succeeded within `stale_threshold_ms`.
    Fresh,
    /// Sample age since `last_success_at_ms` exceeded `stale_threshold_ms`.
    Stale,
    /// Producer has recorded an attempt without any successful native read yet.
    NeverSucceeded,
    /// Freshness cannot be established (missing or invalid timestamps).
    #[default]
    #[serde(other)]
    Unknown,
}

/// Tri-state capability support indicator that degrades missing wire fields to `unknown`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceCapabilityState {
    /// Capability is verified as supported on the active route.
    Supported,
    /// Capability is verified as unsupported on the active route.
    Unsupported,
    /// Capability support is unknown or omitted.
    #[default]
    #[serde(other)]
    Unknown,
}

/// Evidence classification for [`WorkspaceConfiguredSelection`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceSelectionEvidence {
    /// Read from verified exact-thread native configuration metadata; never runtime execution telemetry.
    VerifiedConfiguration,
    /// Configuration selection metadata is unavailable, unverified, or stale.
    #[default]
    #[serde(other)]
    Unavailable,
}

/// Configured model and reasoning effort from verified exact-thread native metadata.
///
/// Explicitly labeled as configuration evidence (`verified_configuration`) and never counted as
/// runtime execution telemetry (`counts_as_runtime_telemetry` is always `false`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceConfiguredSelection {
    /// Configured / selected conversational model token, or `None` when unavailable.
    #[serde(default)]
    pub selected_model: Option<String>,
    /// Configured / selected conversational reasoning effort token, or `None` when unavailable.
    #[serde(default)]
    pub selected_effort: Option<String>,
    /// Evidence classification (`verified_configuration` or `unavailable`).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub evidence: WorkspaceSelectionEvidence,
    /// Structural invariant flag: configured selection is never runtime execution telemetry (`false`).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub counts_as_runtime_telemetry: bool,
}

impl WorkspaceConfiguredSelection {
    /// Constructs an unavailable selection record with `None` model/effort and `false` telemetry flag.
    pub const fn unavailable() -> Self {
        Self {
            selected_model: None,
            selected_effort: None,
            evidence: WorkspaceSelectionEvidence::Unavailable,
            counts_as_runtime_telemetry: false,
        }
    }

    /// Constructs a verified configuration selection from sanitized native metadata tokens.
    ///
    /// If both sanitized tokens are `None`, evidence degrades to [`WorkspaceSelectionEvidence::Unavailable`].
    pub fn verified(selected_model: Option<&str>, selected_effort: Option<&str>) -> Self {
        let clean_model = sanitize_observation_selection_token(selected_model);
        let clean_effort = sanitize_observation_selection_token(selected_effort);
        let evidence = if clean_model.is_some() || clean_effort.is_some() {
            WorkspaceSelectionEvidence::VerifiedConfiguration
        } else {
            WorkspaceSelectionEvidence::Unavailable
        };
        Self {
            selected_model: clean_model,
            selected_effort: clean_effort,
            evidence,
            counts_as_runtime_telemetry: false,
        }
    }

    /// Sanitizes tokens, clears unverified selections, and enforces `counts_as_runtime_telemetry = false`.
    pub fn normalized(&self) -> Self {
        match self.evidence {
            WorkspaceSelectionEvidence::VerifiedConfiguration => Self::verified(
                self.selected_model.as_deref(),
                self.selected_effort.as_deref(),
            ),
            WorkspaceSelectionEvidence::Unavailable => Self::unavailable(),
        }
    }
}

/// Connection and freshness metadata attached to a [`WorkspaceNativeSample`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceSampleConnection {
    /// Current route connection state.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub state: WorkspaceConnectionState,
    /// Sample freshness classification.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub freshness: WorkspaceFreshnessState,
    /// Optional verified route token (such as `managed_linux_desktop` or `paired_mcp`).
    #[serde(default)]
    pub route: Option<String>,
    /// Optional sanitized diagnostic summary (`<= 240` chars).
    #[serde(default)]
    pub diagnostic: Option<String>,
}

impl WorkspaceSampleConnection {
    /// Sanitizes optional `route` and `diagnostic` fields.
    pub fn normalized(&self) -> Self {
        let route = self.route.as_deref().and_then(validate_correlation_id);
        let diagnostic = self
            .diagnostic
            .as_deref()
            .map(sanitize_workspace_summary)
            .filter(|s| !s.is_empty());
        Self {
            state: self.state,
            freshness: self.freshness,
            route,
            diagnostic,
        }
    }
}

/// Route and backend capabilities reported on a [`WorkspaceNativeSample`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceNativeCapabilities {
    /// Whether exact-thread metadata read (`thread/read`) is supported.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub exact_thread_read: WorkspaceCapabilityState,
    /// Whether fine-grained conversational activity detail is supported.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub activity_detail: WorkspaceCapabilityState,
    /// Whether configured model/effort selection metadata is supported.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub configured_selection: WorkspaceCapabilityState,
    /// Whether wake-up notice delivery is supported on the bound route.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub wakeup_delivery: WorkspaceCapabilityState,
    /// Whether per-call native parent/thread identity verification is active.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub per_call_identity: WorkspaceCapabilityState,
}

/// Point-in-time native conversation sample persisted in a bounded (`<= 64 KiB`) sidecar or
/// embedded in a [`WorkspaceSnapshot`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceNativeSample {
    /// Authoritative four-part chat identity (`source_id`, `binding_id`, `thread_uuid`, `canonical_project_scope`).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub chat_identity: WorkspaceChatIdentity,
    /// Producer epoch token minted on sampler/backend startup; resets `sequence` across restarts.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub producer_epoch: String,
    /// Verified OS process instance (`pid`, `boot_id`, `start_ticks`) of the backend/sampler when known.
    #[serde(default)]
    pub backend_process_instance: Option<ObservationProcessInstance>,
    /// Monotonic sequence number within `(producer_epoch, backend_process_instance)`.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub sequence: u64,
    /// Timestamp (ms since Unix epoch) when this sample observation attempt occurred.
    #[serde(default, alias = "observed_at")]
    pub observed_at_ms: Option<i64>,
    /// Timestamp (ms since Unix epoch) of the most recent successful native read.
    #[serde(default, alias = "last_success_at")]
    pub last_success_at_ms: Option<i64>,
    /// Display-only sanitized title from a verified exact-thread native metadata read.
    ///
    /// Never part of chat identity and never fabricated for a failed, disconnected, or
    /// unverified observation. Legacy samples without this field parse unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thread_title: Option<String>,
    /// Availability state (`available`, `disconnected`, `stale`, `unavailable`).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub availability: WorkspaceAvailabilityState,
    /// Fine-grained activity state (`working`, `idle`, `waiting_for_approval`, `waiting_for_input`, `unknown`).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub activity: WorkspaceActivityState,
    /// Connection and freshness details.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub connection: WorkspaceSampleConnection,
    /// Route and backend capability states.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub capabilities: WorkspaceNativeCapabilities,
    /// Verified configuration selection (`selected_model` / `selected_effort`), never runtime telemetry.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub configured_selection: WorkspaceConfiguredSelection,
}

/// Evaluated live status of a [`WorkspaceNativeSample`] at a reference timestamp without mutating
/// the underlying sample timestamps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceEvaluatedNativeSample {
    /// Age in milliseconds since `last_success_at_ms`, or `None` when never succeeded or invalid.
    pub sample_age_ms: Option<i64>,
    /// Evaluated freshness state.
    pub freshness: WorkspaceFreshnessState,
    /// Effective availability (`available` degrades to `stale` once `sample_age_ms > stale_threshold_ms`).
    pub effective_availability: WorkspaceAvailabilityState,
    /// Effective live activity (`unknown` whenever `effective_availability != Available`).
    pub effective_activity: WorkspaceActivityState,
    /// Effective configured selection (`unavailable` whenever `effective_availability != Available`).
    pub effective_configured_selection: WorkspaceConfiguredSelection,
}

fn is_valid_process_instance_shape(instance: &ObservationProcessInstance) -> bool {
    instance.pid > 0
        && !instance.boot_id.is_empty()
        && instance.boot_id.len() <= crate::MAX_LABEL_LEN
        && instance.boot_id.trim() == instance.boot_id
        && instance.boot_id.bytes().all(|b| b.is_ascii_graphic())
}

impl WorkspaceNativeSample {
    /// Validates identity, `producer_epoch`, optional `backend_process_instance`, and timestamp ordering.
    pub fn validate(&self) -> Result<(), WorkspaceContractError> {
        self.chat_identity.validate()?;
        let Some(clean_epoch) = validate_correlation_id(&self.producer_epoch) else {
            return Err(WorkspaceContractError::InvalidNativeSample(
                "producer_epoch must be a valid non-empty ASCII token up to 128 bytes".to_string(),
            ));
        };
        if clean_epoch != self.producer_epoch {
            return Err(WorkspaceContractError::InvalidNativeSample(
                "producer_epoch must not contain leading or trailing whitespace".to_string(),
            ));
        }
        if let Some(instance) = &self.backend_process_instance {
            if !is_valid_process_instance_shape(instance) {
                return Err(WorkspaceContractError::InvalidNativeSample(
                    "backend_process_instance must carry non-zero pid and graphic ASCII boot_id"
                        .to_string(),
                ));
            }
        }
        if let (Some(obs), Some(succ)) = (self.observed_at_ms, self.last_success_at_ms) {
            if succ > obs {
                return Err(WorkspaceContractError::InvalidNativeSample(
                    "last_success_at_ms must not exceed observed_at_ms".to_string(),
                ));
            }
        }
        Ok(())
    }

    /// Normalizes untrusted or partial wire fields so invalid or non-available states safely
    /// degrade to `unknown` / `unavailable` without resetting `observed_at_ms` or `last_success_at_ms`.
    pub fn normalized(&self) -> Self {
        let valid_epoch = validate_correlation_id(&self.producer_epoch)
            .filter(|clean| clean == &self.producer_epoch)
            .unwrap_or_default();
        let valid_process = self
            .backend_process_instance
            .clone()
            .filter(is_valid_process_instance_shape);
        let identity_ok = self.chat_identity.validate().is_ok();
        let timestamps_consistent = match (self.observed_at_ms, self.last_success_at_ms) {
            (Some(obs), Some(succ)) => obs > 0 && succ > 0 && succ <= obs,
            (Some(obs), None) => obs > 0,
            (None, Some(_)) => false,
            (None, None) => true,
        };

        let mut availability = self.availability;
        if !identity_ok
            || valid_epoch.is_empty()
            || !timestamps_consistent
            || (availability == WorkspaceAvailabilityState::Available
                && (self.observed_at_ms.is_none() || self.last_success_at_ms.is_none()))
        {
            availability = WorkspaceAvailabilityState::Unavailable;
        }

        let activity = if availability == WorkspaceAvailabilityState::Available {
            self.activity
        } else {
            WorkspaceActivityState::Unknown
        };

        let configured_selection = if availability == WorkspaceAvailabilityState::Available {
            self.configured_selection.normalized()
        } else {
            WorkspaceConfiguredSelection::unavailable()
        };

        let mut connection = self.connection.normalized();
        if availability == WorkspaceAvailabilityState::Disconnected {
            connection.state = WorkspaceConnectionState::Disconnected;
        } else if availability == WorkspaceAvailabilityState::Unavailable
            && connection.state == WorkspaceConnectionState::Connected
        {
            connection.state = WorkspaceConnectionState::Unavailable;
        }

        // A title is display-only metadata from a verified exact-thread read. It is never
        // retained for a failed, disconnected, or otherwise non-available observation.
        let thread_title = if availability == WorkspaceAvailabilityState::Available
            && self.capabilities.exact_thread_read == WorkspaceCapabilityState::Supported
        {
            self.thread_title
                .as_deref()
                .map(|raw| sanitize_observation_label(raw, ""))
                .filter(|clean| !clean.is_empty())
        } else {
            None
        };

        Self {
            chat_identity: self.chat_identity.clone(),
            producer_epoch: valid_epoch,
            backend_process_instance: valid_process,
            sequence: self.sequence,
            observed_at_ms: self.observed_at_ms.filter(|&v| v > 0),
            last_success_at_ms: if timestamps_consistent {
                self.last_success_at_ms.filter(|&v| v > 0)
            } else {
                None
            },
            thread_title,
            availability,
            activity,
            connection,
            capabilities: self.capabilities.clone(),
            configured_selection,
        }
    }

    /// Evaluates sample age, staleness, availability, and live activity against `reference_now_ms`
    /// without modifying `observed_at_ms` or `last_success_at_ms`.
    pub fn evaluate_at(
        &self,
        reference_now_ms: i64,
        stale_threshold_ms: u64,
    ) -> WorkspaceEvaluatedNativeSample {
        let threshold_ms = if stale_threshold_ms == 0 {
            WORKSPACE_SAMPLE_STALE_THRESHOLD_MS
        } else {
            stale_threshold_ms
        };
        let norm = self.normalized();
        if self.validate().is_err() || norm.producer_epoch.is_empty() {
            return WorkspaceEvaluatedNativeSample {
                sample_age_ms: None,
                freshness: WorkspaceFreshnessState::Unknown,
                effective_availability: WorkspaceAvailabilityState::Unavailable,
                effective_activity: WorkspaceActivityState::Unknown,
                effective_configured_selection: WorkspaceConfiguredSelection::unavailable(),
            };
        }

        let Some(anchor_ms) = norm.last_success_at_ms else {
            let freshness = if norm.observed_at_ms.is_some() {
                WorkspaceFreshnessState::NeverSucceeded
            } else {
                WorkspaceFreshnessState::Unknown
            };
            let effective_availability = match norm.availability {
                WorkspaceAvailabilityState::Disconnected => {
                    WorkspaceAvailabilityState::Disconnected
                }
                _ => WorkspaceAvailabilityState::Unavailable,
            };
            return WorkspaceEvaluatedNativeSample {
                sample_age_ms: None,
                freshness,
                effective_availability,
                effective_activity: WorkspaceActivityState::Unknown,
                effective_configured_selection: WorkspaceConfiguredSelection::unavailable(),
            };
        };

        let delta_ms = reference_now_ms.saturating_sub(anchor_ms);
        let max_skew_ms = i64::try_from(threshold_ms).unwrap_or(i64::MAX);
        if delta_ms < -max_skew_ms {
            return WorkspaceEvaluatedNativeSample {
                sample_age_ms: None,
                freshness: WorkspaceFreshnessState::Unknown,
                effective_availability: WorkspaceAvailabilityState::Unavailable,
                effective_activity: WorkspaceActivityState::Unknown,
                effective_configured_selection: WorkspaceConfiguredSelection::unavailable(),
            };
        }

        let clamped_age_ms = delta_ms.max(0);
        let is_stale = u64::try_from(clamped_age_ms).unwrap_or(u64::MAX) > threshold_ms;
        let freshness = if is_stale {
            WorkspaceFreshnessState::Stale
        } else {
            WorkspaceFreshnessState::Fresh
        };

        let effective_availability = match norm.availability {
            WorkspaceAvailabilityState::Available => {
                if is_stale {
                    WorkspaceAvailabilityState::Stale
                } else {
                    WorkspaceAvailabilityState::Available
                }
            }
            WorkspaceAvailabilityState::Disconnected => WorkspaceAvailabilityState::Disconnected,
            WorkspaceAvailabilityState::Stale => WorkspaceAvailabilityState::Stale,
            WorkspaceAvailabilityState::Unavailable => WorkspaceAvailabilityState::Unavailable,
        };

        let effective_activity = if effective_availability == WorkspaceAvailabilityState::Available
        {
            norm.activity
        } else {
            WorkspaceActivityState::Unknown
        };

        let effective_configured_selection =
            if effective_availability == WorkspaceAvailabilityState::Available {
                norm.configured_selection
            } else {
                WorkspaceConfiguredSelection::unavailable()
            };

        WorkspaceEvaluatedNativeSample {
            sample_age_ms: Some(clamped_age_ms),
            freshness,
            effective_availability,
            effective_activity,
            effective_configured_selection,
        }
    }
}

/// Ordering and epoch reconciliation outcome for incoming [`WorkspaceNativeSample`] updates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkspaceSampleReconcileDecision {
    /// Accepted as the first valid sample for this chat identity.
    AcceptedInitial,
    /// Accepted because `sequence` strictly increased within the same producer epoch and process instance.
    AcceptedNextSequence,
    /// Accepted because `producer_epoch` rotated with a non-older `observed_at_ms`.
    AcceptedNewEpoch,
    /// Rejected because `incoming` failed identity, epoch, process-instance, or timestamp validation.
    RejectedInvalidSample,
    /// Rejected because `incoming.chat_identity` did not match `current.chat_identity`.
    RejectedMismatchedIdentity,
    /// Rejected because `incoming.sequence == current.sequence` within the same epoch.
    RejectedDuplicateSequence,
    /// Rejected because `incoming.sequence < current.sequence` within the same epoch.
    RejectedStaleSequence,
    /// Rejected because `producer_epoch` changed to an older or missing `observed_at_ms`.
    RejectedStaleEpoch,
    /// Rejected because `backend_process_instance` changed without minting a new `producer_epoch`.
    RejectedEpochProcessMismatch,
}

impl WorkspaceSampleReconcileDecision {
    /// Returns `true` when the incoming sample should replace the current sample.
    pub const fn is_accepted(self) -> bool {
        matches!(
            self,
            Self::AcceptedInitial | Self::AcceptedNextSequence | Self::AcceptedNewEpoch
        )
    }
}

/// Evaluates whether `incoming` supersedes `current` for the same [`WorkspaceChatIdentity`].
pub fn reconcile_workspace_native_sample(
    current: Option<&WorkspaceNativeSample>,
    incoming: &WorkspaceNativeSample,
) -> WorkspaceSampleReconcileDecision {
    if incoming.validate().is_err() {
        return WorkspaceSampleReconcileDecision::RejectedInvalidSample;
    }
    let Some(current) = current else {
        return WorkspaceSampleReconcileDecision::AcceptedInitial;
    };
    if current.validate().is_err() {
        return WorkspaceSampleReconcileDecision::AcceptedInitial;
    }
    if current.chat_identity != incoming.chat_identity {
        return WorkspaceSampleReconcileDecision::RejectedMismatchedIdentity;
    }
    if current.producer_epoch == incoming.producer_epoch {
        if current.backend_process_instance != incoming.backend_process_instance {
            return WorkspaceSampleReconcileDecision::RejectedEpochProcessMismatch;
        }
        return match incoming.sequence.cmp(&current.sequence) {
            std::cmp::Ordering::Greater => WorkspaceSampleReconcileDecision::AcceptedNextSequence,
            std::cmp::Ordering::Equal => {
                WorkspaceSampleReconcileDecision::RejectedDuplicateSequence
            }
            std::cmp::Ordering::Less => WorkspaceSampleReconcileDecision::RejectedStaleSequence,
        };
    }

    let Some(incoming_obs) = incoming.observed_at_ms else {
        return WorkspaceSampleReconcileDecision::RejectedStaleEpoch;
    };
    if let Some(current_obs) = current.observed_at_ms {
        if incoming_obs < current_obs {
            return WorkspaceSampleReconcileDecision::RejectedStaleEpoch;
        }
    }
    WorkspaceSampleReconcileDecision::AcceptedNewEpoch
}

/// Validates, normalizes, and serializes a [`WorkspaceNativeSample`] sidecar payload, enforcing
/// [`MAX_WORKSPACE_NATIVE_SAMPLE_SIDECAR_BYTES`] (`64 KiB`).
pub fn serialize_workspace_native_sample_sidecar(
    sample: &WorkspaceNativeSample,
) -> Result<Vec<u8>, WorkspaceContractError> {
    sample.validate()?;
    let normalized = sample.normalized();
    let bytes = serde_json::to_vec(&normalized)
        .map_err(|err| WorkspaceContractError::InvalidJson(err.to_string()))?;
    if bytes.len() > MAX_WORKSPACE_NATIVE_SAMPLE_SIDECAR_BYTES {
        return Err(WorkspaceContractError::SidecarTooLarge {
            actual_bytes: bytes.len(),
            max_bytes: MAX_WORKSPACE_NATIVE_SAMPLE_SIDECAR_BYTES,
        });
    }
    Ok(bytes)
}

/// Parses and normalizes a [`WorkspaceNativeSample`] sidecar byte slice after enforcing the
/// [`MAX_WORKSPACE_NATIVE_SAMPLE_SIDECAR_BYTES`] (`64 KiB`) cap.
pub fn parse_workspace_native_sample_sidecar(
    bytes: &[u8],
) -> Result<WorkspaceNativeSample, WorkspaceContractError> {
    if bytes.len() > MAX_WORKSPACE_NATIVE_SAMPLE_SIDECAR_BYTES {
        return Err(WorkspaceContractError::SidecarTooLarge {
            actual_bytes: bytes.len(),
            max_bytes: MAX_WORKSPACE_NATIVE_SAMPLE_SIDECAR_BYTES,
        });
    }
    let parsed: WorkspaceNativeSample = serde_json::from_slice(bytes)
        .map_err(|err| WorkspaceContractError::InvalidJson(err.to_string()))?;
    Ok(parsed.normalized())
}

/// Deduplicates native samples per chat via [`reconcile_workspace_native_sample`] and caps the
/// retained set at [`MAX_WORKSPACE_NATIVE_SAMPLES_PER_SOURCE`] (`128`) per `source_id`.
///
/// Returns `(retained_samples, omitted_count)`.
pub fn bound_workspace_native_samples_per_source(
    samples: Vec<WorkspaceNativeSample>,
) -> (Vec<WorkspaceNativeSample>, usize) {
    let mut omitted = 0usize;
    let mut latest_by_chat: std::collections::BTreeMap<String, WorkspaceNativeSample> =
        std::collections::BTreeMap::new();

    for sample in samples {
        let Some(chat_key) = sample.chat_identity.canonical_key() else {
            omitted += 1;
            continue;
        };
        if sample.validate().is_err() {
            omitted += 1;
            continue;
        }
        let normalized = sample.normalized();
        match latest_by_chat.get(&chat_key) {
            None => {
                latest_by_chat.insert(chat_key, normalized);
            }
            Some(existing) => {
                if reconcile_workspace_native_sample(Some(existing), &normalized).is_accepted() {
                    latest_by_chat.insert(chat_key, normalized);
                }
            }
        }
    }

    let mut by_source: std::collections::BTreeMap<String, Vec<(String, WorkspaceNativeSample)>> =
        std::collections::BTreeMap::new();
    for (chat_key, sample) in latest_by_chat {
        by_source
            .entry(sample.chat_identity.source_id.clone())
            .or_default()
            .push((chat_key, sample));
    }

    let mut retained = Vec::new();
    for (_source_id, mut group) in by_source {
        group.sort_by(|(left_key, left), (right_key, right)| {
            right
                .observed_at_ms
                .unwrap_or(i64::MIN)
                .cmp(&left.observed_at_ms.unwrap_or(i64::MIN))
                .then_with(|| right.sequence.cmp(&left.sequence))
                .then_with(|| left_key.cmp(right_key))
        });
        if group.len() > MAX_WORKSPACE_NATIVE_SAMPLES_PER_SOURCE {
            omitted += group.len() - MAX_WORKSPACE_NATIVE_SAMPLES_PER_SOURCE;
            group.truncate(MAX_WORKSPACE_NATIVE_SAMPLES_PER_SOURCE);
        }
        for (_key, sample) in group {
            retained.push(sample);
        }
    }

    (retained, omitted)
}

/// Summary projection of a canonical conversation in [`WorkspaceSnapshot::chats`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceChatSummary {
    /// Canonical four-part chat identity (`source_id`, `binding_id`, `thread_uuid`, `canonical_project_scope`).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub identity: WorkspaceChatIdentity,
    /// Display-only sanitized chat title (`<= 128` bytes); never part of chat identity.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub thread_label: String,
    /// Display-only sanitized project label (`<= 128` bytes); never part of chat identity.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub project_label: String,
    /// Evaluated availability state (`available`, `disconnected`, `stale`, `unavailable`).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub availability: WorkspaceAvailabilityState,
    /// Evaluated live activity state (`working`, `idle`, `waiting_for_approval`, `waiting_for_input`, `unknown`).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub activity: WorkspaceActivityState,
    /// Verified configured model/effort selection, or `unavailable`.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub configured_selection: WorkspaceConfiguredSelection,
    /// Count of active jobs associated with this chat.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub active_job_count: usize,
    /// Count of jobs/tasks currently requiring attention on this chat.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub attention_count: usize,
    /// Most recent observed update timestamp in milliseconds since Unix epoch.
    #[serde(default)]
    pub updated_at_ms: Option<i64>,
}

impl WorkspaceChatSummary {
    /// Sanitizes labels and enforces availability/activity/selection separation invariants.
    pub fn normalized(&self) -> Self {
        let identity_ok = self.identity.validate().is_ok();
        let availability = if identity_ok {
            self.availability
        } else {
            WorkspaceAvailabilityState::Unavailable
        };
        let activity = if availability == WorkspaceAvailabilityState::Available {
            self.activity
        } else {
            WorkspaceActivityState::Unknown
        };
        let configured_selection = if availability == WorkspaceAvailabilityState::Available {
            self.configured_selection.normalized()
        } else {
            WorkspaceConfiguredSelection::unavailable()
        };
        Self {
            identity: self.identity.clone(),
            thread_label: sanitize_observation_label(&self.thread_label, "Codex chat"),
            project_label: sanitize_observation_label(&self.project_label, "Project"),
            availability,
            activity,
            configured_selection,
            active_job_count: self.active_job_count,
            attention_count: self.attention_count,
            updated_at_ms: self.updated_at_ms.filter(|&v| v > 0),
        }
    }
}

/// Verification status of a [`WorkspaceAcceptanceProof`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceAcceptanceStatus {
    /// Verified by structured review/closure receipts; never inferred from worker exit status.
    VerifiedAccepted,
    /// Candidate produced and awaiting review or closure verification.
    PendingReview,
    /// Candidate was explicitly rejected or requested changes.
    Rejected,
    /// No accepted candidate exists yet.
    NotAccepted,
    /// Acceptance state is missing, degraded, or lacks required receipt proof.
    #[default]
    #[serde(other)]
    Unknown,
}

/// Structured acceptance proof kept strictly separate from worker completion and job result prose.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceAcceptanceProof {
    /// Current acceptance verification status.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub status: WorkspaceAcceptanceStatus,
    /// Accepted task-level candidate identifier when applicable.
    #[serde(default)]
    pub accepted_candidate_id: Option<String>,
    /// Integrated job-level combined candidate identifier when applicable.
    #[serde(default)]
    pub combined_candidate_id: Option<String>,
    /// Structured Reviewer verdict identifier when recorded.
    #[serde(default)]
    pub review_verdict_id: Option<String>,
    /// Durable Reviewer receipt identifier when recorded.
    #[serde(default)]
    pub review_receipt_id: Option<String>,
    /// Durable integration receipt identifier when recorded.
    #[serde(default)]
    pub integration_receipt_id: Option<String>,
    /// Single-Closure reservation identifier when recorded.
    #[serde(default)]
    pub closure_reservation_id: Option<String>,
    /// Accepted Closure verdict identifier required for job-level verified acceptance.
    #[serde(default)]
    pub closure_verdict_id: Option<String>,
    /// Timestamp (ms since Unix epoch) when acceptance proof was durably recorded.
    #[serde(default)]
    pub verified_at_ms: Option<i64>,
}

impl WorkspaceAcceptanceProof {
    /// Returns an `unknown` acceptance proof with no receipt identifiers.
    pub const fn unknown() -> Self {
        Self {
            status: WorkspaceAcceptanceStatus::Unknown,
            accepted_candidate_id: None,
            combined_candidate_id: None,
            review_verdict_id: None,
            review_receipt_id: None,
            integration_receipt_id: None,
            closure_reservation_id: None,
            closure_verdict_id: None,
            verified_at_ms: None,
        }
    }

    fn cleaned_ids(&self) -> Self {
        Self {
            status: self.status,
            accepted_candidate_id: clean_opt_id(self.accepted_candidate_id.as_deref()),
            combined_candidate_id: clean_opt_id(self.combined_candidate_id.as_deref()),
            review_verdict_id: clean_opt_id(self.review_verdict_id.as_deref()),
            review_receipt_id: clean_opt_id(self.review_receipt_id.as_deref()),
            integration_receipt_id: clean_opt_id(self.integration_receipt_id.as_deref()),
            closure_reservation_id: clean_opt_id(self.closure_reservation_id.as_deref()),
            closure_verdict_id: clean_opt_id(self.closure_verdict_id.as_deref()),
            verified_at_ms: self.verified_at_ms.filter(|&v| v > 0),
        }
    }

    /// Normalizes a task-level acceptance proof: `verified_accepted` requires a valid
    /// `accepted_candidate_id` plus at least one of `review_verdict_id` or `review_receipt_id`.
    pub fn normalized_for_task(&self) -> Self {
        let mut out = self.cleaned_ids();
        if out.status == WorkspaceAcceptanceStatus::VerifiedAccepted {
            let has_candidate = out.accepted_candidate_id.is_some();
            let has_review_proof =
                out.review_verdict_id.is_some() || out.review_receipt_id.is_some();
            if !(has_candidate && has_review_proof) {
                out.status = WorkspaceAcceptanceStatus::Unknown;
            }
        }
        out
    }

    /// Normalizes a job-level acceptance proof: `verified_accepted` requires both a valid
    /// `combined_candidate_id` and an accepted `closure_verdict_id`.
    pub fn normalized_for_job(&self) -> Self {
        let mut out = self.cleaned_ids();
        if out.status == WorkspaceAcceptanceStatus::VerifiedAccepted
            && (out.combined_candidate_id.is_none() || out.closure_verdict_id.is_none())
        {
            out.status = WorkspaceAcceptanceStatus::Unknown;
        }
        out
    }
}

/// Historical failure record kept separate from live [`WorkspaceAttentionState`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceHistoricalFailure {
    /// Optional durable failure record identifier.
    #[serde(default)]
    pub failure_id: Option<String>,
    /// Lifecycle stage where the failure occurred (`worker_execution`, `verification`, `review`, `integration`, `closure`, `dispatch`, or `unknown`).
    #[serde(
        default = "default_unknown_token",
        deserialize_with = "deserialize_non_empty_or_unknown"
    )]
    pub stage: String,
    /// Timestamp (ms since Unix epoch) when the failure was recorded.
    #[serde(default)]
    pub failed_at_ms: Option<i64>,
    /// Associated `task_id` when task-scoped.
    #[serde(default)]
    pub task_id: Option<String>,
    /// Associated 1-based task attempt number when applicable.
    #[serde(default)]
    pub attempt_no: Option<u32>,
    /// Associated core `run_id` when applicable.
    #[serde(default)]
    pub run_id: Option<String>,
    /// Associated `outbox_id` when applicable.
    #[serde(default)]
    pub outbox_id: Option<String>,
    /// Sanitized failure summary (`<= 240` chars).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub reason: String,
    /// Whether a subsequent retry, revision, or operator action moved past this failure while preserving its audit trail.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub superseded_or_resolved: bool,
}

impl WorkspaceHistoricalFailure {
    /// Sanitizes identifiers and bounds `reason` to [`MAX_OBSERVATION_SUMMARY_CHARS`].
    pub fn normalized(&self) -> Self {
        let clean_reason = sanitize_workspace_summary(&self.reason);
        Self {
            failure_id: clean_opt_id(self.failure_id.as_deref()),
            stage: sanitize_status_token(Some(&self.stage)),
            failed_at_ms: self.failed_at_ms.filter(|&v| v > 0),
            task_id: clean_opt_id(self.task_id.as_deref()),
            attempt_no: self.attempt_no,
            run_id: clean_opt_id(self.run_id.as_deref()),
            outbox_id: clean_opt_id(self.outbox_id.as_deref()),
            reason: if clean_reason.is_empty() {
                "Historical failure recorded".to_string()
            } else {
                clean_reason
            },
            superseded_or_resolved: self.superseded_or_resolved,
        }
    }
}

/// Classification of current live operator or coworker attention.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceAttentionKind {
    /// Waiting on explicit human plan/amendment approval.
    NeedsApproval,
    /// Waiting on human answer to a pending question.
    NeedsUserInput,
    /// Paused behind an active hold boundary.
    OnHold,
    /// Blocked on an unresolved outbox or interrupted effect requiring receipt reconciliation.
    UnresolvedEffect,
    /// Settled failure fence awaiting correction/replan decision.
    BlockedFailure,
    /// Candidate ready and awaiting review action.
    ReviewRequired,
    /// Explicitly no live attention needed.
    None,
    /// Attention state is unknown or unrecognized.
    #[default]
    #[serde(other)]
    Unknown,
}

/// Live attention state kept strictly separate from [`WorkspaceHistoricalFailure`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceAttentionState {
    /// Current attention category.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub kind: WorkspaceAttentionKind,
    /// Sanitized reason summary (`<= 240` chars).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub reason: String,
    /// Optional safe next-step guidance (`<= 240` chars).
    #[serde(default)]
    pub next_step: Option<String>,
    /// Active hold identifiers blocking advancement.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub blocking_hold_ids: Vec<String>,
    /// Unresolved outbox identifiers requiring reconciliation.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub blocking_outbox_ids: Vec<String>,
    /// Active question identifier when waiting on input.
    #[serde(default)]
    pub question_id: Option<String>,
    /// Timestamp (ms since Unix epoch) of the latest attention transition.
    #[serde(default)]
    pub updated_at_ms: Option<i64>,
}

impl WorkspaceAttentionState {
    /// Sanitizes summaries and bounds blocking ID lists.
    pub fn normalized(&self) -> Self {
        Self {
            kind: self.kind,
            reason: sanitize_workspace_summary(&self.reason),
            next_step: clean_opt_summary(self.next_step.as_deref()),
            blocking_hold_ids: clean_id_list(
                &self.blocking_hold_ids,
                MAX_WORKSPACE_RECORD_LINKS_PER_LIST,
            ),
            blocking_outbox_ids: clean_id_list(
                &self.blocking_outbox_ids,
                MAX_WORKSPACE_RECORD_LINKS_PER_LIST,
            ),
            question_id: clean_opt_id(self.question_id.as_deref()),
            updated_at_ms: self.updated_at_ms.filter(|&v| v > 0),
        }
    }
}

/// Single task execution attempt projected under [`WorkspaceTaskHistory::attempts`] (`<= 16` per task).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceTaskAttempt {
    /// 1-based attempt number within the task.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub attempt_no: u32,
    /// Attempt status token (`queued`, `running`, `completed`, `failed`, `cancelled`, `unknown`).
    #[serde(
        default = "default_unknown_token",
        deserialize_with = "deserialize_non_empty_or_unknown"
    )]
    pub status: String,
    /// Correlated core `run_id` when dispatched.
    #[serde(default)]
    pub run_id: Option<String>,
    /// Correlated durable `worker_id` when dispatched.
    #[serde(default)]
    pub worker_id: Option<String>,
    /// Correlated `outbox_id` reservation for this attempt.
    #[serde(default)]
    pub outbox_id: Option<String>,
    /// Requested vs. runtime-observed executor telemetry for this attempt.
    #[serde(default)]
    pub executor: Option<ObservationExecutor>,
    /// Start timestamp in milliseconds since Unix epoch.
    #[serde(default)]
    pub started_at_ms: Option<i64>,
    /// Finish timestamp in milliseconds since Unix epoch.
    #[serde(default)]
    pub finished_at_ms: Option<i64>,
    /// Sanitized attempt summary (`<= 240` chars).
    #[serde(default)]
    pub summary: Option<String>,
}

impl WorkspaceTaskAttempt {
    /// Sanitizes attempt identifiers and summary text.
    pub fn normalized(&self) -> Self {
        Self {
            attempt_no: self.attempt_no,
            status: sanitize_status_token(Some(&self.status)),
            run_id: clean_opt_id(self.run_id.as_deref()),
            worker_id: clean_opt_id(self.worker_id.as_deref()),
            outbox_id: clean_opt_id(self.outbox_id.as_deref()),
            executor: self.executor.clone(),
            started_at_ms: self.started_at_ms.filter(|&v| v > 0),
            finished_at_ms: self.finished_at_ms.filter(|&v| v > 0),
            summary: clean_opt_summary(self.summary.as_deref()),
        }
    }
}

/// Task output candidate projected under [`WorkspaceTaskHistory::candidates`] (`<= 16` per task).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceTaskCandidate {
    /// Stable candidate identifier (`cand_...`).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub candidate_id: String,
    /// Producing attempt number.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub attempt_no: u32,
    /// Producing durable `worker_id` when applicable.
    #[serde(default)]
    pub worker_id: Option<String>,
    /// Git commit SHA of the candidate worktree head when recorded.
    #[serde(default)]
    pub head_commit_sha: Option<String>,
    /// Git tree SHA of the candidate output when recorded.
    #[serde(default)]
    pub tree_sha: Option<String>,
    /// Whether automated verification gates passed (`None` when not yet run or unknown).
    #[serde(default)]
    pub verification_passed: Option<bool>,
    /// Review status token (`pending`, `accepted`, `changes_requested`, `invalidated`, `unknown`).
    #[serde(
        default = "default_unknown_token",
        deserialize_with = "deserialize_non_empty_or_unknown"
    )]
    pub review_status: String,
    /// Linked Reviewer verdict identifier when reviewed.
    #[serde(default)]
    pub review_verdict_id: Option<String>,
    /// Linked Reviewer receipt identifier when reviewed.
    #[serde(default)]
    pub review_receipt_id: Option<String>,
    /// Timestamp (ms since Unix epoch) when the candidate was sealed.
    #[serde(default)]
    pub produced_at_ms: Option<i64>,
    /// Sanitized candidate summary (`<= 240` chars).
    #[serde(default)]
    pub summary: Option<String>,
}

impl WorkspaceTaskCandidate {
    /// Sanitizes candidate identifiers and summary text.
    pub fn normalized(&self) -> Self {
        Self {
            candidate_id: validate_correlation_id(&self.candidate_id)
                .unwrap_or_else(default_unknown_token),
            attempt_no: self.attempt_no,
            worker_id: clean_opt_id(self.worker_id.as_deref()),
            head_commit_sha: clean_opt_id(self.head_commit_sha.as_deref()),
            tree_sha: clean_opt_id(self.tree_sha.as_deref()),
            verification_passed: self.verification_passed,
            review_status: sanitize_status_token(Some(&self.review_status)),
            review_verdict_id: clean_opt_id(self.review_verdict_id.as_deref()),
            review_receipt_id: clean_opt_id(self.review_receipt_id.as_deref()),
            produced_at_ms: self.produced_at_ms.filter(|&v| v > 0),
            summary: clean_opt_summary(self.summary.as_deref()),
        }
    }
}

/// Structured task history entry inside [`WorkspaceJobHistory::tasks`] (`<= 64` per job).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceTaskHistory {
    /// Stable task identifier within the job.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub task_id: String,
    /// Sanitized task title (`<= 128` bytes).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub title: String,
    /// Assigned workflow role (`coder`, `reviewer`, etc.).
    #[serde(default)]
    pub role: Option<String>,
    /// Declared task difficulty (`easy`, `medium`, `hard`).
    #[serde(default)]
    pub difficulty: Option<String>,
    /// Current task lifecycle stage (`pending`, `coding`, `verifying`, `reviewing`, `accepted`, `blocked`, `unknown`).
    #[serde(default)]
    pub stage: Option<String>,
    /// Truthful task status (`pending`, `running`, `ready_for_review`, `completed`, `accepted`, `failed`, `unknown`).
    #[serde(
        default = "default_unknown_token",
        deserialize_with = "deserialize_non_empty_or_unknown"
    )]
    pub status: String,
    /// Upstream task IDs that this task depends on (`<= 64`).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub depends_on: Vec<String>,
    /// Current 1-based attempt number (`0` before any attempt starts), kept separate from `attempts`.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub current_attempt_no: u32,
    /// Bounded attempt history (`<= 16` attempts/task).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub attempts: Vec<WorkspaceTaskAttempt>,
    /// Bounded candidate history (`<= 16` candidates/task).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub candidates: Vec<WorkspaceTaskCandidate>,
    /// Active candidate awaiting verification/review when applicable.
    #[serde(default)]
    pub active_candidate_id: Option<String>,
    /// Accepted candidate identifier when verified.
    #[serde(default)]
    pub accepted_candidate_id: Option<String>,
    /// Historical task failure audit record (distinct from `current_attention`).
    #[serde(default)]
    pub historical_failure: Option<WorkspaceHistoricalFailure>,
    /// Current live task attention state (distinct from `historical_failure`).
    #[serde(default)]
    pub current_attention: Option<WorkspaceAttentionState>,
    /// Verified task acceptance proof (distinct from worker completion).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub acceptance_proof: WorkspaceAcceptanceProof,
}

impl WorkspaceTaskHistory {
    fn normalized_with_omissions(&self) -> (Self, usize, usize) {
        let all_attempts = self
            .attempts
            .iter()
            .map(WorkspaceTaskAttempt::normalized)
            .collect();
        let (attempts, attempts_omitted) = cap_tail(all_attempts, MAX_WORKSPACE_ATTEMPTS_PER_TASK);

        let all_candidates = self
            .candidates
            .iter()
            .map(WorkspaceTaskCandidate::normalized)
            .collect();
        let (candidates, candidates_omitted) =
            cap_tail(all_candidates, MAX_WORKSPACE_CANDIDATES_PER_TASK);

        let normalized = Self {
            task_id: validate_correlation_id(&self.task_id).unwrap_or_else(default_unknown_token),
            title: sanitize_observation_label(&self.title, "Task"),
            role: clean_opt_id(self.role.as_deref()),
            difficulty: clean_opt_id(self.difficulty.as_deref()),
            stage: self
                .stage
                .as_deref()
                .map(|s| sanitize_status_token(Some(s))),
            status: sanitize_status_token(Some(&self.status)),
            depends_on: clean_id_list(&self.depends_on, MAX_WORKSPACE_TASKS_PER_JOB),
            current_attempt_no: self.current_attempt_no,
            attempts,
            candidates,
            active_candidate_id: clean_opt_id(self.active_candidate_id.as_deref()),
            accepted_candidate_id: clean_opt_id(self.accepted_candidate_id.as_deref()),
            historical_failure: self
                .historical_failure
                .as_ref()
                .map(WorkspaceHistoricalFailure::normalized),
            current_attention: self
                .current_attention
                .as_ref()
                .map(WorkspaceAttentionState::normalized),
            acceptance_proof: self.acceptance_proof.normalized_for_task(),
        };
        (normalized, attempts_omitted, candidates_omitted)
    }
}

/// Core/worker run reference projected under [`WorkspaceJobHistory::runs`] (`<= 256` per job).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceRunRecord {
    /// Core `run_id`.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub run_id: String,
    /// Optional durable `worker_id` associated with this run.
    #[serde(default)]
    pub worker_id: Option<String>,
    /// Owning software `binding_id`.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub binding_id: String,
    /// Correlated `task_id` when bound to a job task.
    #[serde(default)]
    pub task_id: Option<String>,
    /// Correlated 1-based task attempt number when applicable.
    #[serde(default)]
    pub attempt_no: Option<u32>,
    /// Assigned workflow role (`coder`, `reviewer`, `architect`, `orchestrator`, `closure`).
    #[serde(default)]
    pub role: Option<String>,
    /// Truthful run/worker status (`queued`, `claimed`, `running`, `completed`, `failed`, `cancelled`, `timed_out`, `unknown`).
    #[serde(
        default = "default_unknown_token",
        deserialize_with = "deserialize_non_empty_or_unknown"
    )]
    pub status: String,
    /// Requested vs. runtime-observed executor metadata.
    #[serde(default)]
    pub executor: Option<ObservationExecutor>,
    /// Run start timestamp in milliseconds since Unix epoch.
    #[serde(default)]
    pub started_at_ms: Option<i64>,
    /// Run finish timestamp in milliseconds since Unix epoch.
    #[serde(default)]
    pub finished_at_ms: Option<i64>,
    /// Latest run update timestamp in milliseconds since Unix epoch.
    #[serde(default)]
    pub updated_at_ms: Option<i64>,
}

impl WorkspaceRunRecord {
    /// Sanitizes run identifiers and status token.
    pub fn normalized(&self) -> Self {
        Self {
            run_id: validate_correlation_id(&self.run_id).unwrap_or_else(default_unknown_token),
            worker_id: self.worker_id.as_deref().and_then(validate_correlation_id),
            binding_id: validate_correlation_id(&self.binding_id)
                .unwrap_or_else(default_unknown_token),
            task_id: self.task_id.as_deref().and_then(validate_correlation_id),
            attempt_no: self.attempt_no,
            role: self.role.as_deref().and_then(validate_correlation_id),
            status: sanitize_status_token(Some(&self.status)),
            executor: self.executor.clone(),
            started_at_ms: self.started_at_ms.filter(|&v| v > 0),
            finished_at_ms: self.finished_at_ms.filter(|&v| v > 0),
            updated_at_ms: self.updated_at_ms.filter(|&v| v > 0),
        }
    }
}

/// Durable outbox reservation/dispatch entry projected under [`WorkspaceJobHistory::outbox`] (`<= 256` per job).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceOutboxRecord {
    /// Durable outbox record identifier (`outbox_...`).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub outbox_id: String,
    /// Idempotent request/reservation key when recorded.
    #[serde(default)]
    pub request_key: Option<String>,
    /// Outbox effect kind (`coder_dispatch`, `reviewer_dispatch`, `closure_dispatch`, `notification`, `unknown`).
    #[serde(
        default = "default_unknown_token",
        deserialize_with = "deserialize_non_empty_or_unknown"
    )]
    pub kind: String,
    /// Outbox lifecycle status (`reserved`, `dispatched`, `completed`, `failed`, `reconciled`, `unknown`).
    #[serde(
        default = "default_unknown_token",
        deserialize_with = "deserialize_non_empty_or_unknown"
    )]
    pub status: String,
    /// Target `task_id` when task-scoped.
    #[serde(default)]
    pub task_id: Option<String>,
    /// Target 1-based task attempt number when applicable.
    #[serde(default)]
    pub attempt_no: Option<u32>,
    /// Target workflow role when role-scoped.
    #[serde(default)]
    pub role: Option<String>,
    /// Linked `run_id` when dispatched.
    #[serde(default)]
    pub run_id: Option<String>,
    /// Linked `worker_id` when dispatched.
    #[serde(default)]
    pub worker_id: Option<String>,
    /// Durable completion/reconciliation receipt ID when settled.
    #[serde(default)]
    pub receipt_id: Option<String>,
    /// Job revision at which the effect was reserved.
    #[serde(default)]
    pub reserved_at_job_revision: Option<u64>,
    /// Latest job revision that updated this outbox record.
    #[serde(default)]
    pub updated_at_job_revision: Option<u64>,
    /// Sanitized diagnostic summary (`<= 240` chars).
    #[serde(default)]
    pub diagnostic: Option<String>,
}

impl WorkspaceOutboxRecord {
    /// Sanitizes outbox identifiers and diagnostic text.
    pub fn normalized(&self) -> Self {
        Self {
            outbox_id: validate_correlation_id(&self.outbox_id)
                .unwrap_or_else(default_unknown_token),
            request_key: clean_opt_id(self.request_key.as_deref()),
            kind: sanitize_status_token(Some(&self.kind)),
            status: sanitize_status_token(Some(&self.status)),
            task_id: clean_opt_id(self.task_id.as_deref()),
            attempt_no: self.attempt_no,
            role: clean_opt_id(self.role.as_deref()),
            run_id: clean_opt_id(self.run_id.as_deref()),
            worker_id: clean_opt_id(self.worker_id.as_deref()),
            receipt_id: clean_opt_id(self.receipt_id.as_deref()),
            reserved_at_job_revision: self.reserved_at_job_revision,
            updated_at_job_revision: self.updated_at_job_revision,
            diagnostic: clean_opt_summary(self.diagnostic.as_deref()),
        }
    }
}

/// Combined integration candidate projected under [`WorkspaceJobHistory::combined_candidates`] (`<= 32` per job).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceCombinedCandidate {
    /// Combined candidate identifier (`ccand_...`).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub combined_candidate_id: String,
    /// Job revision under which integration ran.
    #[serde(default)]
    pub job_revision: Option<u64>,
    /// Combined candidate status (`pending_checks`, `ready_for_closure`, `accepted`, `failed`, `invalidated`, `unknown`).
    #[serde(
        default = "default_unknown_token",
        deserialize_with = "deserialize_non_empty_or_unknown"
    )]
    pub status: String,
    /// Final integrated commit SHA when recorded.
    #[serde(default)]
    pub final_commit_sha: Option<String>,
    /// Final integrated tree SHA when recorded.
    #[serde(default)]
    pub final_tree_sha: Option<String>,
    /// Digest over integrated task candidates when recorded.
    #[serde(default)]
    pub candidate_digest: Option<String>,
    /// Reserved single-Closure identifier bound to this candidate.
    #[serde(default)]
    pub closure_reservation_id: Option<String>,
    /// Count of integrated validation checks recorded on this candidate.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub check_count: usize,
    /// Timestamp (ms since Unix epoch) when integrated.
    #[serde(default)]
    pub produced_at_ms: Option<i64>,
}

impl WorkspaceCombinedCandidate {
    /// Sanitizes combined candidate identifiers and status token.
    pub fn normalized(&self) -> Self {
        Self {
            combined_candidate_id: validate_correlation_id(&self.combined_candidate_id)
                .unwrap_or_else(default_unknown_token),
            job_revision: self.job_revision,
            status: sanitize_status_token(Some(&self.status)),
            final_commit_sha: clean_opt_id(self.final_commit_sha.as_deref()),
            final_tree_sha: clean_opt_id(self.final_tree_sha.as_deref()),
            candidate_digest: clean_opt_id(self.candidate_digest.as_deref()),
            closure_reservation_id: clean_opt_id(self.closure_reservation_id.as_deref()),
            check_count: self.check_count,
            produced_at_ms: self.produced_at_ms.filter(|&v| v > 0),
        }
    }
}

/// Safe job result summary kept separate from [`WorkspaceAcceptanceProof`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceJobResult {
    /// Outcome label (`completed`, `failed`, `stopped`, `ready_for_review`, `unknown`).
    #[serde(
        default = "default_unknown_token",
        deserialize_with = "deserialize_non_empty_or_unknown"
    )]
    pub outcome: String,
    /// Sanitized result summary (`<= 240` chars).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub summary: String,
    /// Timestamp (ms since Unix epoch) when the result summary was produced.
    #[serde(default)]
    pub produced_at_ms: Option<i64>,
    /// Delivery/ACK stage of the result (submission/ACK never proves human reading).
    #[serde(
        default = "default_observation_delivery_stage_unknown",
        deserialize_with = "deserialize_workspace_delivery_stage"
    )]
    pub delivery_stage: ObservationDeliveryStage,
    /// Optional Closure verdict identifier that produced the final summary.
    #[serde(default)]
    pub closure_verdict_id: Option<String>,
}

impl Default for WorkspaceJobResult {
    fn default() -> Self {
        Self {
            outcome: default_unknown_token(),
            summary: String::new(),
            produced_at_ms: None,
            delivery_stage: ObservationDeliveryStage::Unknown,
            closure_verdict_id: None,
        }
    }
}

impl WorkspaceJobResult {
    /// Sanitizes outcome, summary, and optional `closure_verdict_id`.
    pub fn normalized(&self) -> Self {
        Self {
            outcome: sanitize_status_token(Some(&self.outcome)),
            summary: sanitize_workspace_summary(&self.summary),
            produced_at_ms: self.produced_at_ms.filter(|&v| v > 0),
            delivery_stage: self.delivery_stage,
            closure_verdict_id: clean_opt_id(self.closure_verdict_id.as_deref()),
        }
    }
}

/// Follow-up lineage and upstream source record links for a [`WorkspaceJobHistory`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceRecordLinks {
    /// Source `plan_id` from which this job was approved.
    #[serde(default)]
    pub source_plan_id: Option<String>,
    /// Source `plan_revision` frozen by the approval.
    #[serde(default)]
    pub source_plan_revision: Option<u64>,
    /// Exact `approval_id` authorizing execution of this job.
    #[serde(default)]
    pub source_approval_id: Option<String>,
    /// Upstream `work_brief_id` when planned from a structured work brief.
    #[serde(default)]
    pub source_work_brief_id: Option<String>,
    /// Standing `planning_grant_id` used during planning, if any.
    #[serde(default)]
    pub planning_grant_id: Option<String>,
    /// Planning reservation identifier, if any.
    #[serde(default)]
    pub planning_reservation_id: Option<String>,
    /// Prior `job_id` superseded by this job revision/replan.
    #[serde(default)]
    pub supersedes_job_id: Option<String>,
    /// Newer follow-up `job_id` that superseded this job.
    #[serde(default)]
    pub superseded_by_job_id: Option<String>,
    /// Optional parent `job_id` for decomposed follow-up work.
    #[serde(default)]
    pub parent_job_id: Option<String>,
    /// Follow-up `job_id`s linked forward from this job (`<= 64`).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub follow_up_job_ids: Vec<String>,
    /// Bounded Architect advice record IDs consulted during planning (`<= 64`).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub architect_advice_ids: Vec<String>,
    /// Correlated [`ObservationRequest`] IDs linked to this job (`<= 64`).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub source_request_ids: Vec<String>,
}

impl WorkspaceRecordLinks {
    /// Sanitizes and bounds all link identifiers.
    pub fn normalized(&self) -> Self {
        let cap = MAX_WORKSPACE_RECORD_LINKS_PER_LIST;
        Self {
            source_plan_id: clean_opt_id(self.source_plan_id.as_deref()),
            source_plan_revision: self.source_plan_revision,
            source_approval_id: clean_opt_id(self.source_approval_id.as_deref()),
            source_work_brief_id: clean_opt_id(self.source_work_brief_id.as_deref()),
            planning_grant_id: clean_opt_id(self.planning_grant_id.as_deref()),
            planning_reservation_id: clean_opt_id(self.planning_reservation_id.as_deref()),
            supersedes_job_id: clean_opt_id(self.supersedes_job_id.as_deref()),
            superseded_by_job_id: clean_opt_id(self.superseded_by_job_id.as_deref()),
            parent_job_id: clean_opt_id(self.parent_job_id.as_deref()),
            follow_up_job_ids: clean_id_list(&self.follow_up_job_ids, cap),
            architect_advice_ids: clean_id_list(&self.architect_advice_ids, cap),
            source_request_ids: clean_id_list(&self.source_request_ids, cap),
        }
    }
}

/// Header summary of a job inside [`WorkspaceJobHistory::job`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceJobSummary {
    /// Observation source identifier scoping `job_id`.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub source_id: String,
    /// Durable job identifier within `source_id`.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub job_id: String,
    /// Scoped software `binding_id` when bound.
    #[serde(default)]
    pub binding_id: Option<String>,
    /// Canonical four-part chat identity when all verified components exist; never synthesized from `title`, `sessionId`, or `job_id`.
    #[serde(default)]
    pub chat_identity: Option<WorkspaceChatIdentity>,
    /// Sanitized human-readable job title (`<= 128` bytes).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub title: String,
    /// Monotonic job ledger revision number when backed by the coworker job ledger.
    #[serde(default)]
    pub job_revision: Option<u64>,
    /// High-level job lifecycle state (`unknown` when missing/unrecognized).
    #[serde(
        default = "default_observation_job_state_unknown",
        deserialize_with = "deserialize_workspace_job_state"
    )]
    pub state: ObservationJobState,
    /// Optional fine-grained ledger phase (`executing`, `integrating`, `closing`, `completed`, `stopped`, `failed`).
    #[serde(default)]
    pub phase: Option<String>,
    /// Approval status token (`approved`, `pending_approval`, `superseded`, `unknown`, etc.).
    #[serde(
        default = "default_unknown_token",
        deserialize_with = "deserialize_non_empty_or_unknown"
    )]
    pub approval_status: String,
    /// Execution status token (`not_started`, `running`, `ready_for_review`, `completed`, `accepted`, `failed`, `stopped`, `unknown`).
    #[serde(
        default = "default_unknown_token",
        deserialize_with = "deserialize_non_empty_or_unknown"
    )]
    pub execution_status: String,
    /// Review state token when applicable.
    #[serde(default)]
    pub review_state: Option<String>,
    /// Job creation timestamp in milliseconds since Unix epoch.
    #[serde(default)]
    pub created_at_ms: Option<i64>,
    /// Latest job update timestamp in milliseconds since Unix epoch.
    #[serde(default)]
    pub updated_at_ms: Option<i64>,
    /// Sanitized job summary (`<= 240` chars).
    #[serde(default)]
    pub summary: Option<String>,
}

impl Default for WorkspaceJobSummary {
    fn default() -> Self {
        Self {
            source_id: default_unknown_token(),
            job_id: default_unknown_token(),
            binding_id: None,
            chat_identity: None,
            title: "Job".to_string(),
            job_revision: None,
            state: ObservationJobState::Unknown,
            phase: None,
            approval_status: default_unknown_token(),
            execution_status: default_unknown_token(),
            review_state: None,
            created_at_ms: None,
            updated_at_ms: None,
            summary: None,
        }
    }
}

impl WorkspaceJobSummary {
    /// Sanitizes identifiers, drops invalid `chat_identity`, and bounds `title` / `summary`.
    pub fn normalized(&self) -> Self {
        let valid_source = validate_workspace_source_id(&self.source_id)
            .unwrap_or_else(|_| default_unknown_token());
        let valid_job_id =
            validate_correlation_id(&self.job_id).unwrap_or_else(default_unknown_token);
        let valid_binding = self
            .binding_id
            .as_deref()
            .and_then(|b| validate_workspace_binding_id(b).ok());
        let valid_chat = self
            .chat_identity
            .clone()
            .filter(|id| id.validate().is_ok() && id.source_id == valid_source);
        Self {
            source_id: valid_source,
            job_id: valid_job_id,
            binding_id: valid_binding,
            chat_identity: valid_chat,
            title: sanitize_observation_label(&self.title, "Job"),
            job_revision: self.job_revision,
            state: self.state,
            phase: self
                .phase
                .as_deref()
                .map(|p| sanitize_status_token(Some(p))),
            approval_status: sanitize_status_token(Some(&self.approval_status)),
            execution_status: sanitize_status_token(Some(&self.execution_status)),
            review_state: self
                .review_state
                .as_deref()
                .map(|r| sanitize_status_token(Some(r))),
            created_at_ms: self.created_at_ms.filter(|&v| v > 0),
            updated_at_ms: self.updated_at_ms.filter(|&v| v > 0),
            summary: self
                .summary
                .as_deref()
                .map(sanitize_workspace_summary)
                .filter(|s| !s.is_empty()),
        }
    }
}

/// Logical outcome recorded by a store-verified external resolution receipt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceExternalResolutionOutcome {
    /// Work was explicitly resolved outside the normal Threadlane workflow.
    ResolvedExternally,
    /// Unrecognized future outcome token; normalized receipts are rejected.
    #[default]
    #[serde(other)]
    Unknown,
}

/// Workspace coverage scope derived from a store-verified external resolution receipt relative to
/// the displayed target. The immutable stored receipt scope is never rewritten.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceExternalResolutionScope {
    /// The receipt independently covers the exact complete displayed job/plan.
    Job,
    /// The receipt covers only the explicitly listed displayed task identifiers. A stored
    /// `full_job` receipt whose genuine approval covered only a displayed-plan subset projects as
    /// task-scoped workspace coverage rather than claiming the whole job.
    Tasks,
    /// Unrecognized future scope token; normalized receipts are rejected.
    #[default]
    #[serde(other)]
    Unknown,
}

/// Read-time applicability of a preserved external resolution receipt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceExternalResolutionApplicability {
    /// The receipt still matches the exact current target scope and evidence.
    Applicable,
    /// The receipt is preserved as history but no longer matches the current target revision,
    /// runtime, plan, approval, or conversational-change evidence.
    Stale,
    /// Applicability could not be independently verified from the available read-only evidence.
    #[default]
    Unverified,
    /// Unrecognized future applicability token; normalized as unverified.
    #[serde(other)]
    Unknown,
}

impl WorkspaceExternalResolutionApplicability {
    /// Returns `true` only for [`Self::Applicable`].
    #[must_use]
    pub const fn is_applicable(self) -> bool {
        matches!(self, Self::Applicable)
    }
}

/// Attention row closed by an applicable external resolution receipt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceCoveredAttention {
    /// Task owning the closed attention row, or `None` for explicit job-level attention.
    #[serde(default)]
    pub task_id: Option<String>,
    /// Preserved attention details that were covered by the receipt.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub attention: WorkspaceAttentionState,
}

/// Store-verified external resolution receipt projected into a [`WorkspaceJobHistory`].
///
/// Applicability is a logical read-time attestation derived from the private binding ledger and
/// independent workflow, plan, authority, controller-runtime, ownership, host, and conversational
/// change evidence. It is not a durability/fsync witness and never grants execution authority.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceExternalResolution {
    /// Immutable receipt identifier (`exr_<32hex>`).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub receipt_id: String,
    /// Immutable caller-supplied idempotency key when valid.
    #[serde(default)]
    pub request_key: Option<String>,
    /// Operator-confirmed preview digest when valid.
    #[serde(default)]
    pub preview_digest: Option<String>,
    /// Logical outcome; only `resolved_externally` is accepted.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub outcome: WorkspaceExternalResolutionOutcome,
    /// Derived full-displayed-job or task-subset workspace coverage. The stored receipt scope
    /// remains immutable in the ledger.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub scope: WorkspaceExternalResolutionScope,
    /// Sorted concrete task identifiers declared by the immutable receipt (never broadened to
    /// cover unapproved displayed work).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub task_ids: Vec<String>,
    /// Read-time applicability classified by the store-backed reader.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub applicability: WorkspaceExternalResolutionApplicability,
    /// Sanitized operator explanation (`<= 240` chars).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub summary: String,
    /// Bounded informational evidence references.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub evidence_refs: Vec<String>,
    /// Receipt creation timestamp in milliseconds since Unix epoch.
    #[serde(default)]
    pub recorded_at_ms: Option<i64>,
    /// Exact displayed attention rows closed by this applicable receipt projection, including
    /// preserved legacy-fallback task/job details.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub covered_attention: Vec<WorkspaceCoveredAttention>,
}

impl WorkspaceExternalResolution {
    fn normalized(&self) -> Option<Self> {
        let receipt_id = validate_correlation_id(&self.receipt_id)?;
        if self.outcome != WorkspaceExternalResolutionOutcome::ResolvedExternally
            || self.scope == WorkspaceExternalResolutionScope::Unknown
        {
            return None;
        }
        let task_ids = clean_deduplicated_id_list(&self.task_ids, MAX_WORKSPACE_TASKS_PER_JOB);
        let mut applicability = match self.applicability {
            WorkspaceExternalResolutionApplicability::Unknown => {
                WorkspaceExternalResolutionApplicability::Unverified
            }
            other => other,
        };
        if self.scope == WorkspaceExternalResolutionScope::Tasks
            && task_ids.is_empty()
            && applicability == WorkspaceExternalResolutionApplicability::Applicable
        {
            applicability = WorkspaceExternalResolutionApplicability::Unverified;
        }
        let declared_tasks: BTreeSet<&str> = task_ids.iter().map(String::as_str).collect();
        let covered_attention_all: Vec<WorkspaceCoveredAttention> = self
            .covered_attention
            .iter()
            .filter_map(|covered| {
                let attention = covered.attention.normalized();
                match covered.task_id.as_deref() {
                    None => Some(WorkspaceCoveredAttention {
                        task_id: None,
                        attention,
                    }),
                    Some(raw_task_id) => {
                        let task_id = validate_correlation_id(raw_task_id)?;
                        if !declared_tasks.contains(task_id.as_str()) {
                            return None;
                        }
                        Some(WorkspaceCoveredAttention {
                            task_id: Some(task_id),
                            attention,
                        })
                    }
                }
            })
            .collect();
        let (covered_attention, _) = cap_tail(
            covered_attention_all,
            MAX_WORKSPACE_COVERED_ATTENTION_PER_RESOLUTION,
        );

        Some(Self {
            receipt_id,
            request_key: clean_opt_id(self.request_key.as_deref()),
            preview_digest: clean_opt_id(self.preview_digest.as_deref()),
            outcome: WorkspaceExternalResolutionOutcome::ResolvedExternally,
            scope: self.scope,
            task_ids,
            applicability,
            summary: sanitize_workspace_summary(&self.summary),
            evidence_refs: clean_deduplicated_id_list(
                &self.evidence_refs,
                MAX_WORKSPACE_RECORD_LINKS_PER_LIST,
            ),
            recorded_at_ms: self.recorded_at_ms.filter(|&v| v > 0),
            covered_attention,
        })
    }
}

fn clean_deduplicated_id_list(items: &[String], max_items: usize) -> Vec<String> {
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for item in items {
        if out.len() >= max_items {
            break;
        }
        let Some(clean) = validate_correlation_id(item) else {
            continue;
        };
        if seen.insert(clean.clone()) {
            out.push(clean);
        }
    }
    out
}

fn normalize_external_resolutions_with_omissions(
    items: &[WorkspaceExternalResolution],
) -> (Vec<WorkspaceExternalResolution>, usize) {
    let mut invalid_count = 0usize;
    let parsed: Vec<WorkspaceExternalResolution> = items
        .iter()
        .filter_map(|item| {
            let normalized = item.normalized();
            if normalized.is_none() {
                invalid_count += 1;
            }
            normalized
        })
        .collect();

    let mut seen_receipts = BTreeSet::new();
    let mut deduplicated_rev = Vec::with_capacity(parsed.len());
    for item in parsed.iter().rev() {
        if seen_receipts.insert(item.receipt_id.clone()) {
            deduplicated_rev.push(item.clone());
        }
    }
    deduplicated_rev.reverse();
    let duplicate_count = parsed.len().saturating_sub(deduplicated_rev.len());
    let (retained, cap_omitted) =
        cap_tail(deduplicated_rev, MAX_WORKSPACE_EXTERNAL_RESOLUTIONS_PER_JOB);
    (
        retained,
        invalid_count
            .saturating_add(duplicate_count)
            .saturating_add(cap_omitted),
    )
}

fn is_zero_usize(value: &usize) -> bool {
    *value == 0
}

/// Explicit per-collection omission accounting when [`WorkspaceJobHistory`] hits ledger bounds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceJobHistoryTruncation {
    /// Tasks omitted beyond [`MAX_WORKSPACE_TASKS_PER_JOB`] (`64`).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub tasks_omitted: usize,
    /// Task attempts omitted across tasks beyond [`MAX_WORKSPACE_ATTEMPTS_PER_TASK`] (`16`/task).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub attempts_omitted: usize,
    /// Task candidates omitted across tasks beyond [`MAX_WORKSPACE_CANDIDATES_PER_TASK`] (`16`/task).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub candidates_omitted: usize,
    /// Runs omitted beyond [`MAX_WORKSPACE_RUNS_PER_JOB`] (`256`).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub runs_omitted: usize,
    /// Outbox records omitted beyond [`MAX_WORKSPACE_OUTBOX_PER_JOB`] (`256`).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub outbox_omitted: usize,
    /// Combined candidates omitted beyond [`MAX_WORKSPACE_COMBINED_CANDIDATES_PER_JOB`] (`32`).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub combined_candidates_omitted: usize,
    /// External resolution receipts omitted because they were invalid, duplicate, or beyond
    /// [`MAX_WORKSPACE_EXTERNAL_RESOLUTIONS_PER_JOB`] (`64`). Omitted when zero for wire
    /// compatibility with older snapshots.
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "is_zero_usize"
    )]
    pub external_resolutions_omitted: usize,
}

/// Complete bounded job history projection (`<= 64` jobs/binding, `<= 500` total) with separated
/// `job`, `tasks` (`current_attempt_no`, `attempts`, `candidates`), `runs`, `outbox`,
/// `combined_candidates`, `result`, `links`, `historical_failure`, `current_attention`,
/// verified `acceptance_proof`, and store-verified `external_resolutions`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceJobHistory {
    /// Job header summary.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub job: WorkspaceJobSummary,
    /// Bounded task projections (`<= 64` tasks/job).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub tasks: Vec<WorkspaceTaskHistory>,
    /// Bounded core/worker run references (`<= 256` runs/job).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub runs: Vec<WorkspaceRunRecord>,
    /// Bounded durable outbox records (`<= 256` outbox records/job).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub outbox: Vec<WorkspaceOutboxRecord>,
    /// Bounded combined integration candidates (`<= 32` combined candidates/job).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub combined_candidates: Vec<WorkspaceCombinedCandidate>,
    /// Safe job result summary (distinct from `acceptance_proof`).
    #[serde(default)]
    pub result: Option<WorkspaceJobResult>,
    /// Follow-up lineage and source record links.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub links: WorkspaceRecordLinks,
    /// Historical job-level failure record (distinct from `current_attention`).
    #[serde(default)]
    pub historical_failure: Option<WorkspaceHistoricalFailure>,
    /// Current live job-level attention state (distinct from `historical_failure`).
    #[serde(default)]
    pub current_attention: Option<WorkspaceAttentionState>,
    /// Verified job-level acceptance proof (requires `combined_candidate_id` + `closure_verdict_id`).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub acceptance_proof: WorkspaceAcceptanceProof,
    /// Store-verified external resolution receipts and their read-time applicability.
    /// Omitted when empty so legacy snapshots retain their original wire shape.
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub external_resolutions: Vec<WorkspaceExternalResolution>,
    /// Omission counts recorded when capping child collections.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub truncation: WorkspaceJobHistoryTruncation,
}

impl WorkspaceJobHistory {
    /// Enforces all ledger-aligned bounds (`64` tasks/job, `16` attempts/task, `16` candidates/task,
    /// `256` runs/job, `256` outbox/job, `32` combined candidates/job), sanitizes summaries, and
    /// validates acceptance proofs.
    pub fn normalized(&self) -> Self {
        let tasks_omitted_extra = self.tasks.len().saturating_sub(MAX_WORKSPACE_TASKS_PER_JOB);
        let mut tasks = Vec::with_capacity(self.tasks.len().min(MAX_WORKSPACE_TASKS_PER_JOB));
        let mut attempts_omitted_extra = 0usize;
        let mut candidates_omitted_extra = 0usize;
        for raw_task in self.tasks.iter().take(MAX_WORKSPACE_TASKS_PER_JOB) {
            let (norm_task, att_omitted, cand_omitted) = raw_task.normalized_with_omissions();
            attempts_omitted_extra += att_omitted;
            candidates_omitted_extra += cand_omitted;
            tasks.push(norm_task);
        }

        let all_runs = self
            .runs
            .iter()
            .map(WorkspaceRunRecord::normalized)
            .collect();
        let (runs, runs_omitted_extra) = cap_tail(all_runs, MAX_WORKSPACE_RUNS_PER_JOB);

        let all_outbox = self
            .outbox
            .iter()
            .map(WorkspaceOutboxRecord::normalized)
            .collect();
        let (outbox, outbox_omitted_extra) = cap_tail(all_outbox, MAX_WORKSPACE_OUTBOX_PER_JOB);

        let all_combined = self
            .combined_candidates
            .iter()
            .map(WorkspaceCombinedCandidate::normalized)
            .collect();
        let (combined_candidates, combined_omitted_extra) =
            cap_tail(all_combined, MAX_WORKSPACE_COMBINED_CANDIDATES_PER_JOB);

        let (external_resolutions, external_resolutions_omitted_extra) =
            normalize_external_resolutions_with_omissions(&self.external_resolutions);

        Self {
            job: self.job.normalized(),
            tasks,
            runs,
            outbox,
            combined_candidates,
            result: self.result.as_ref().map(WorkspaceJobResult::normalized),
            links: self.links.normalized(),
            historical_failure: self
                .historical_failure
                .as_ref()
                .map(WorkspaceHistoricalFailure::normalized),
            current_attention: self
                .current_attention
                .as_ref()
                .map(WorkspaceAttentionState::normalized),
            acceptance_proof: self.acceptance_proof.normalized_for_job(),
            external_resolutions,
            truncation: WorkspaceJobHistoryTruncation {
                tasks_omitted: self
                    .truncation
                    .tasks_omitted
                    .saturating_add(tasks_omitted_extra),
                attempts_omitted: self
                    .truncation
                    .attempts_omitted
                    .saturating_add(attempts_omitted_extra),
                candidates_omitted: self
                    .truncation
                    .candidates_omitted
                    .saturating_add(candidates_omitted_extra),
                runs_omitted: self
                    .truncation
                    .runs_omitted
                    .saturating_add(runs_omitted_extra),
                outbox_omitted: self
                    .truncation
                    .outbox_omitted
                    .saturating_add(outbox_omitted_extra),
                combined_candidates_omitted: self
                    .truncation
                    .combined_candidates_omitted
                    .saturating_add(combined_omitted_extra),
                external_resolutions_omitted: self
                    .truncation
                    .external_resolutions_omitted
                    .saturating_add(external_resolutions_omitted_extra),
            },
        }
    }
}

/// Bounds job history projections to at most [`MAX_WORKSPACE_JOBS_PER_BINDING`] (`64`) per
/// `(source_id, binding_id)` scope and at most [`MAX_OBSERVATION_JOBS`] (`500`) across the snapshot.
pub fn bound_workspace_job_histories(
    histories: Vec<WorkspaceJobHistory>,
) -> (Vec<WorkspaceJobHistory>, usize) {
    let mut normalized_all: Vec<WorkspaceJobHistory> = histories
        .iter()
        .map(WorkspaceJobHistory::normalized)
        .collect();

    normalized_all.sort_by(|left, right| {
        right
            .job
            .updated_at_ms
            .unwrap_or(i64::MIN)
            .cmp(&left.job.updated_at_ms.unwrap_or(i64::MIN))
            .then_with(|| left.job.source_id.cmp(&right.job.source_id))
            .then_with(|| left.job.job_id.cmp(&right.job.job_id))
    });

    let mut per_binding_counts: std::collections::BTreeMap<(String, String), usize> =
        std::collections::BTreeMap::new();
    let mut retained = Vec::new();
    let mut omitted = 0usize;

    for item in normalized_all {
        if let Some(binding_id) = &item.job.binding_id {
            let key = (item.job.source_id.clone(), binding_id.clone());
            let count = per_binding_counts.entry(key).or_insert(0);
            if *count >= MAX_WORKSPACE_JOBS_PER_BINDING {
                omitted += 1;
                continue;
            }
            *count += 1;
        }
        if retained.len() >= MAX_OBSERVATION_JOBS {
            omitted += 1;
            continue;
        }
        retained.push(item);
    }

    (retained, omitted)
}

/// Permitted safe source kinds for [`WorkspaceMessageItem`] entries.
///
/// `Messages` may only be derived from existing safe summary, result, and question records.
/// Raw provider transcripts and synthetic user messages are structurally excluded.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceMessageSourceKind {
    /// Safe summary from a durable work brief.
    WorkBriefSummary,
    /// Safe summary from a proposed or approved plan revision.
    PlanSummary,
    /// Safe prompt summary from a structured run/workflow question.
    QuestionPrompt,
    /// Safe answer summary recorded on a structured run/workflow question.
    QuestionAnswer,
    /// Safe task candidate/attempt outcome summary.
    TaskResultSummary,
    /// Safe Reviewer verdict summary.
    ReviewVerdictSummary,
    /// Safe single-Closure completion summary.
    ClosureSummary,
    /// Safe job-level outcome/delivery summary.
    JobResultSummary,
    /// Safe settled-block or hold attention summary.
    AttentionSummary,
    /// Safe `240`-character observation journal summary.
    JournalSummary,
    /// Degraded fallback when deserializing an unrecognized wire token (rejected during projection).
    #[default]
    #[serde(other)]
    Unknown,
}

impl WorkspaceMessageSourceKind {
    /// Returns the canonical `snake_case` wire string.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::WorkBriefSummary => "work_brief_summary",
            Self::PlanSummary => "plan_summary",
            Self::QuestionPrompt => "question_prompt",
            Self::QuestionAnswer => "question_answer",
            Self::TaskResultSummary => "task_result_summary",
            Self::ReviewVerdictSummary => "review_verdict_summary",
            Self::ClosureSummary => "closure_summary",
            Self::JobResultSummary => "job_result_summary",
            Self::AttentionSummary => "attention_summary",
            Self::JournalSummary => "journal_summary",
            Self::Unknown => "unknown",
        }
    }

    /// Returns `true` only for the ten permitted safe summary/result/question sources.
    pub const fn is_permitted_safe_source(self) -> bool {
        !matches!(self, Self::Unknown)
    }
}

/// Validates a wire string against the closed allowlist of safe `Messages` source kinds.
///
/// Explicitly rejects `"transcript"`, `"raw_transcript"`, `"provider_transcript"`,
/// `"synthetic_user_message"`, `"unknown"`, and any other non-allowlisted kind.
pub fn validate_safe_workspace_message_source(
    raw_kind: &str,
) -> Result<WorkspaceMessageSourceKind, WorkspaceContractError> {
    match raw_kind.trim() {
        "work_brief_summary" => Ok(WorkspaceMessageSourceKind::WorkBriefSummary),
        "plan_summary" => Ok(WorkspaceMessageSourceKind::PlanSummary),
        "question_prompt" => Ok(WorkspaceMessageSourceKind::QuestionPrompt),
        "question_answer" => Ok(WorkspaceMessageSourceKind::QuestionAnswer),
        "task_result_summary" => Ok(WorkspaceMessageSourceKind::TaskResultSummary),
        "review_verdict_summary" => Ok(WorkspaceMessageSourceKind::ReviewVerdictSummary),
        "closure_summary" => Ok(WorkspaceMessageSourceKind::ClosureSummary),
        "job_result_summary" => Ok(WorkspaceMessageSourceKind::JobResultSummary),
        "attention_summary" => Ok(WorkspaceMessageSourceKind::AttentionSummary),
        "journal_summary" => Ok(WorkspaceMessageSourceKind::JournalSummary),
        other => Err(WorkspaceContractError::ForbiddenMessageSource(
            other.to_string(),
        )),
    }
}

/// Deterministic source ordering tuple for a [`WorkspaceMessageItem`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceMessageSourceOrder {
    /// Upstream recorded timestamp in milliseconds since Unix epoch, if known.
    #[serde(default)]
    pub recorded_at_ms: Option<i64>,
    /// Monotonic sequence or revision number within the source ledger (`0` when unsequenced).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub source_seq: u64,
    /// Secondary sub-record index (for example `0` = question prompt, `1` = question answer).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub sub_index: u32,
}

/// Scope metadata binding a [`WorkspaceMessageItem`] to its exact source, chat, job, task, and run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceMessageScope {
    /// Observation source identifier.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub source_id: String,
    /// Optional scoped software `binding_id`.
    #[serde(default)]
    pub binding_id: Option<String>,
    /// Optional canonical `thread_uuid`.
    #[serde(default)]
    pub thread_uuid: Option<String>,
    /// Optional verified canonical project scope path.
    #[serde(default)]
    pub canonical_project_scope: Option<String>,
    /// Populated only when all four verified chat identity components are valid.
    #[serde(default)]
    pub chat_identity: Option<WorkspaceChatIdentity>,
    /// Optional correlated `job_id`.
    #[serde(default)]
    pub job_id: Option<String>,
    /// Optional correlated `task_id`.
    #[serde(default)]
    pub task_id: Option<String>,
    /// Optional correlated `run_id`.
    #[serde(default)]
    pub run_id: Option<String>,
    /// Optional correlated 1-based task attempt number.
    #[serde(default)]
    pub attempt_no: Option<u32>,
}

impl WorkspaceMessageScope {
    /// Normalizes scope identifiers and derives `chat_identity` iff all four canonical fields pass validation.
    pub fn normalized(&self) -> (Self, Vec<String>) {
        let mut missing = Vec::new();
        let source_id = match validate_workspace_source_id(&self.source_id) {
            Ok(id) => id,
            Err(_) => {
                missing.push("source_id".to_string());
                default_unknown_token()
            }
        };
        let binding_id = match &self.binding_id {
            Some(raw) => match validate_workspace_binding_id(raw) {
                Ok(id) => Some(id),
                Err(_) => {
                    missing.push("binding_id".to_string());
                    None
                }
            },
            None => {
                missing.push("binding_id".to_string());
                None
            }
        };
        let thread_uuid = match &self.thread_uuid {
            Some(raw) => match validate_workspace_thread_uuid(raw) {
                Ok(id) => Some(id),
                Err(_) => {
                    missing.push("thread_uuid".to_string());
                    None
                }
            },
            None => {
                missing.push("thread_uuid".to_string());
                None
            }
        };
        let canonical_project_scope = match &self.canonical_project_scope {
            Some(raw) => match validate_canonical_project_scope(raw) {
                Ok(path) => Some(path),
                Err(_) => {
                    missing.push("canonical_project_scope".to_string());
                    None
                }
            },
            None => {
                missing.push("canonical_project_scope".to_string());
                None
            }
        };

        let explicit_valid = self.chat_identity.clone().filter(|id| {
            id.validate().is_ok()
                && id.source_id == source_id
                && binding_id.as_deref() == Some(id.binding_id.as_str())
                && thread_uuid.as_deref() == Some(id.thread_uuid.as_str())
                && canonical_project_scope.as_deref() == Some(id.canonical_project_scope.as_str())
        });
        let derived_chat = explicit_valid.or_else(|| {
            match (
                binding_id.as_deref(),
                thread_uuid.as_deref(),
                canonical_project_scope.as_deref(),
            ) {
                (Some(b), Some(t), Some(p)) => WorkspaceChatIdentity::new(&source_id, b, t, p).ok(),
                _ => None,
            }
        });

        let scope = Self {
            source_id,
            binding_id,
            thread_uuid,
            canonical_project_scope,
            chat_identity: derived_chat,
            job_id: self.job_id.as_deref().and_then(validate_correlation_id),
            task_id: self.task_id.as_deref().and_then(validate_correlation_id),
            run_id: self.run_id.as_deref().and_then(validate_correlation_id),
            attempt_no: self.attempt_no,
        };
        (scope, missing)
    }
}

/// Truncation, redaction, and missing-provenance metadata attached to a [`WorkspaceMessageItem`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceMessageCompleteness {
    /// Whether `summary` was truncated to fit [`MAX_OBSERVATION_SUMMARY_CHARS`] (`240` chars).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub summary_truncated: bool,
    /// Original character count prior to truncation when known.
    #[serde(default)]
    pub original_char_count: Option<usize>,
    /// Character cap enforced on `summary` (`240`).
    #[serde(default = "default_max_summary_chars")]
    pub max_summary_chars: usize,
    /// Whether `summary` was replaced due to sensitive marker detection.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub redacted: bool,
    /// Missing optional scope or ordering field names (`binding_id`, `recorded_at_ms`, etc.).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub missing_fields: Vec<String>,
    /// Optional safe explanation when the upstream record was partial or degraded (`<= 240` chars).
    #[serde(default)]
    pub incomplete_reason: Option<String>,
}

impl Default for WorkspaceMessageCompleteness {
    fn default() -> Self {
        Self {
            summary_truncated: false,
            original_char_count: None,
            max_summary_chars: MAX_OBSERVATION_SUMMARY_CHARS,
            redacted: false,
            missing_fields: Vec::new(),
            incomplete_reason: None,
        }
    }
}

/// Single safe summary/result/question item projected into [`WorkspaceMessagesWindow::items`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceMessageItem {
    /// Deterministic item identifier (`wmsg:v1:...`) derived from source scope, kind, and record ID.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub item_id: String,
    /// Permitted safe source kind (`work_brief_summary`, `question_prompt`, `closure_summary`, etc.).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub source_kind: WorkspaceMessageSourceKind,
    /// Stable upstream source record identifier (`brief_id`, `question_id`, `verdict_id`, `record_id`, etc.).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub source_record_id: String,
    /// Deterministic ordering coordinates within the source ledger.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub source_order: WorkspaceMessageSourceOrder,
    /// Scoped provenance (`source_id`, `binding_id`, `thread_uuid`, `canonical_project_scope`, `job_id`, `task_id`, `run_id`).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub scope: WorkspaceMessageScope,
    /// Optional safe workflow/actor role token (`coworker`, `orchestrator`, `architect`, `coder`, `reviewer`, `closure`, `operator`); never fabricates a synthetic human transcript turn.
    #[serde(default)]
    pub actor_role: Option<String>,
    /// Sanitized safe summary (`<= 240` Unicode scalar values).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub summary: String,
    /// Truncation, redaction, and missing-field metadata.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub completeness: WorkspaceMessageCompleteness,
}

/// Input specification for projecting a validated [`WorkspaceMessageItem`] from a safe source.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceMessageCandidateInput {
    /// Wire source kind string (validated against [`validate_safe_workspace_message_source`]).
    pub source_kind: String,
    /// Stable upstream source record identifier.
    pub source_record_id: String,
    /// Ordering metadata from the source record.
    pub source_order: WorkspaceMessageSourceOrder,
    /// Scope metadata for this item.
    pub scope: WorkspaceMessageScope,
    /// Optional safe workflow/actor role token.
    pub actor_role: Option<String>,
    /// Raw summary text to sanitize and bound to `240` chars.
    pub raw_summary: String,
    /// Whether the upstream source text was already pre-truncated before reaching this projection.
    pub upstream_truncated: bool,
    /// Optional safe reason when upstream data was incomplete.
    pub incomplete_reason: Option<String>,
}

fn format_workspace_message_item_id(
    source_id: &str,
    source_kind: WorkspaceMessageSourceKind,
    source_record_id: &str,
    sub_index: u32,
) -> String {
    let kind_str = source_kind.as_str();
    format!(
        "wmsg:v1:{}:{}:{}:{}:{}:{}:{}",
        source_id.len(),
        source_id,
        kind_str.len(),
        kind_str,
        source_record_id.len(),
        source_record_id,
        sub_index,
    )
}

fn compare_workspace_messages(
    left: &WorkspaceMessageItem,
    right: &WorkspaceMessageItem,
) -> std::cmp::Ordering {
    let left_has_ts = left.source_order.recorded_at_ms.is_some();
    let right_has_ts = right.source_order.recorded_at_ms.is_some();
    left_has_ts
        .cmp(&right_has_ts)
        .then_with(|| {
            left.source_order
                .recorded_at_ms
                .unwrap_or(0)
                .cmp(&right.source_order.recorded_at_ms.unwrap_or(0))
        })
        .then_with(|| {
            left.source_order
                .source_seq
                .cmp(&right.source_order.source_seq)
        })
        .then_with(|| {
            left.source_order
                .sub_index
                .cmp(&right.source_order.sub_index)
        })
        .then_with(|| left.scope.source_id.cmp(&right.scope.source_id))
        .then_with(|| left.source_kind.as_str().cmp(right.source_kind.as_str()))
        .then_with(|| left.source_record_id.cmp(&right.source_record_id))
        .then_with(|| left.item_id.cmp(&right.item_id))
}

impl WorkspaceMessageItem {
    /// Constructs a validated [`WorkspaceMessageItem`] from a safe summary/result/question source.
    ///
    /// Rejects raw transcript and synthetic user message kinds as well as invalid `source_record_id`
    /// or `scope.source_id` values.
    pub fn from_safe_input(
        input: WorkspaceMessageCandidateInput,
    ) -> Result<Self, WorkspaceContractError> {
        let kind = validate_safe_workspace_message_source(&input.source_kind)?;
        let _ = validate_workspace_source_id(&input.scope.source_id)?;
        let Some(clean_record_id) = validate_correlation_id(&input.source_record_id) else {
            return Err(WorkspaceContractError::InvalidNativeSample(
                "message source_record_id must be a valid non-empty ASCII identifier".to_string(),
            ));
        };
        let (norm_scope, mut missing_fields) = input.scope.normalized();
        let recorded_at_ms = input.source_order.recorded_at_ms.filter(|&v| v > 0);
        if recorded_at_ms.is_none() {
            missing_fields.push("recorded_at_ms".to_string());
        }
        let sanitized = sanitize_workspace_summary_with_meta(&input.raw_summary);
        let order = WorkspaceMessageSourceOrder {
            recorded_at_ms,
            source_seq: input.source_order.source_seq,
            sub_index: input.source_order.sub_index,
        };
        let item_id = format_workspace_message_item_id(
            &norm_scope.source_id,
            kind,
            &clean_record_id,
            order.sub_index,
        );
        let incomplete_reason = input
            .incomplete_reason
            .as_deref()
            .map(sanitize_workspace_summary)
            .filter(|s| !s.is_empty());

        Ok(Self {
            item_id,
            source_kind: kind,
            source_record_id: clean_record_id,
            source_order: order,
            scope: norm_scope,
            actor_role: input
                .actor_role
                .as_deref()
                .and_then(validate_correlation_id),
            summary: sanitized.summary,
            completeness: WorkspaceMessageCompleteness {
                summary_truncated: sanitized.truncated || input.upstream_truncated,
                original_char_count: sanitized.original_char_count,
                max_summary_chars: MAX_OBSERVATION_SUMMARY_CHARS,
                redacted: sanitized.redacted,
                missing_fields,
                incomplete_reason,
            },
        })
    }

    /// Normalizes a deserialized [`WorkspaceMessageItem`], returning `None` if its `source_kind` is
    /// not a permitted safe source or its `source_record_id` / `scope.source_id` is invalid.
    pub fn normalized_safe(&self) -> Option<Self> {
        if !self.source_kind.is_permitted_safe_source() {
            return None;
        }
        let _ = validate_workspace_source_id(&self.scope.source_id).ok()?;
        let clean_record_id = validate_correlation_id(&self.source_record_id)?;
        let (norm_scope, mut missing_fields) = self.scope.normalized();
        for existing in &self.completeness.missing_fields {
            if let Some(clean_name) = validate_correlation_id(existing) {
                if !missing_fields.contains(&clean_name) {
                    missing_fields.push(clean_name);
                }
            }
        }
        let recorded_at_ms = self.source_order.recorded_at_ms.filter(|&v| v > 0);
        if recorded_at_ms.is_none() && !missing_fields.iter().any(|f| f == "recorded_at_ms") {
            missing_fields.push("recorded_at_ms".to_string());
        }
        let sanitized = sanitize_workspace_summary_with_meta(&self.summary);
        let order = WorkspaceMessageSourceOrder {
            recorded_at_ms,
            source_seq: self.source_order.source_seq,
            sub_index: self.source_order.sub_index,
        };
        let item_id = format_workspace_message_item_id(
            &norm_scope.source_id,
            self.source_kind,
            &clean_record_id,
            order.sub_index,
        );
        let original_char_count = match (
            self.completeness.original_char_count,
            sanitized.original_char_count,
        ) {
            (_, None) => None,
            (Some(prev), Some(curr)) => Some(prev.max(curr)),
            (None, Some(curr)) => Some(curr),
        };
        let incomplete_reason = clean_opt_summary(self.completeness.incomplete_reason.as_deref());
        Some(Self {
            item_id,
            source_kind: self.source_kind,
            source_record_id: clean_record_id,
            source_order: order,
            scope: norm_scope,
            actor_role: clean_opt_id(self.actor_role.as_deref()),
            summary: sanitized.summary,
            completeness: WorkspaceMessageCompleteness {
                summary_truncated: self.completeness.summary_truncated || sanitized.truncated,
                original_char_count,
                max_summary_chars: MAX_OBSERVATION_SUMMARY_CHARS,
                redacted: self.completeness.redacted || sanitized.redacted,
                missing_fields,
                incomplete_reason,
            },
        })
    }
}

/// Bounded (`<= 1,000` items) safe `Messages` window carried by [`WorkspaceSnapshot::messages`].
///
/// Never requires raw provider transcripts (`requires_transcript == false`) and never permits
/// synthetic user messages (`allows_synthetic_user_messages == false`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceMessagesWindow {
    /// Window availability (`unavailable` when omitted on legacy snapshots; `available` when projected).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub availability: WorkspaceAvailabilityState,
    /// Ordered safe message items (`<= 1,000`).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub items: Vec<WorkspaceMessageItem>,
    /// Enforced window cap (`1,000`).
    #[serde(default = "default_max_messages_window")]
    pub max_items: usize,
    /// Count of older or invalid items omitted from `items`.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub omitted_count: usize,
    /// Whether additional safe items exist outside this window.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub has_more: bool,
    /// Whether `items` was truncated at `max_items` or omitted unsafe entries.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub truncated: bool,
    /// Structural invariant: `Messages` never requires raw provider conversation transcripts (`false`).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub requires_transcript: bool,
    /// Structural invariant: `Messages` never synthesizes human user messages (`false`).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub allows_synthetic_user_messages: bool,
}

impl Default for WorkspaceMessagesWindow {
    fn default() -> Self {
        Self {
            availability: WorkspaceAvailabilityState::Unavailable,
            items: Vec::new(),
            max_items: MAX_WORKSPACE_MESSAGES_WINDOW,
            omitted_count: 0,
            has_more: false,
            truncated: false,
            requires_transcript: false,
            allows_synthetic_user_messages: false,
        }
    }
}

impl WorkspaceMessagesWindow {
    /// Normalizes, deduplicates by `item_id`, deterministically orders, and bounds `items` to
    /// [`MAX_WORKSPACE_MESSAGES_WINDOW`] (`1,000`), forcing transcript/synthetic flags to `false`.
    pub fn normalized(&self) -> Self {
        let mut dropped_invalid = 0usize;
        let mut by_id: std::collections::BTreeMap<String, WorkspaceMessageItem> =
            std::collections::BTreeMap::new();
        for raw in &self.items {
            match raw.normalized_safe() {
                Some(clean) => {
                    by_id.insert(clean.item_id.clone(), clean);
                }
                None => {
                    dropped_invalid += 1;
                }
            }
        }
        let mut ordered: Vec<WorkspaceMessageItem> = by_id.into_values().collect();
        ordered.sort_by(compare_workspace_messages);

        let window_overflow = ordered.len().saturating_sub(MAX_WORKSPACE_MESSAGES_WINDOW);
        if window_overflow > 0 {
            ordered.drain(0..window_overflow);
        }

        let omitted_count = self
            .omitted_count
            .saturating_add(dropped_invalid)
            .saturating_add(window_overflow);
        let has_more = self.has_more || window_overflow > 0;
        let truncated = self.truncated || omitted_count > 0;

        Self {
            availability: self.availability,
            items: ordered,
            max_items: MAX_WORKSPACE_MESSAGES_WINDOW,
            omitted_count,
            has_more,
            truncated,
            requires_transcript: false,
            allows_synthetic_user_messages: false,
        }
    }
}

/// Projects a deterministic, bounded (`<= 1,000` items) [`WorkspaceMessagesWindow`] strictly from
/// safe summary, result, and question sources.
pub fn project_safe_workspace_messages(
    inputs: Vec<WorkspaceMessageCandidateInput>,
) -> Result<WorkspaceMessagesWindow, WorkspaceContractError> {
    let mut items = Vec::with_capacity(inputs.len());
    for input in inputs {
        items.push(WorkspaceMessageItem::from_safe_input(input)?);
    }
    let raw_window = WorkspaceMessagesWindow {
        availability: WorkspaceAvailabilityState::Available,
        items,
        max_items: MAX_WORKSPACE_MESSAGES_WINDOW,
        omitted_count: 0,
        has_more: false,
        truncated: false,
        requires_transcript: false,
        allows_synthetic_user_messages: false,
    };
    Ok(raw_window.normalized())
}

/// Top-level truncation and bound accounting on [`WorkspaceSnapshot`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceSnapshotBounds {
    /// Whether a runtime inventory could not be read or discovered completely.
    #[serde(
        default,
        skip_serializing_if = "std::ops::Not::not",
        deserialize_with = "deserialize_null_default"
    )]
    pub chat_inventory_incomplete: bool,
    /// Native samples omitted due to validation or the `128`/source cap.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub native_samples_omitted: usize,
    /// Job history projections omitted due to the `64`/binding or `500`/snapshot cap.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub job_histories_omitted: usize,
    /// Message items omitted from [`WorkspaceSnapshot::messages`] (`1,000` cap).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub messages_omitted: usize,
    /// Whether `observation.requests` was capped at [`MAX_OBSERVATION_REQUEST_PAGE_LIMIT`] (`200`).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub requests_capped: bool,
    /// Whether `observation.jobs` was capped at [`MAX_OBSERVATION_JOBS`] (`500`).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub jobs_capped: bool,
}

/// Availability of the durable backlog projection for one canonical chat.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[derive(Default)]
pub enum WorkspaceChatWorkAvailability {
    /// The additive backlog tables were readable for this chat's binding.
    Available,
    /// The source, binding, or additive backlog tables were unavailable; no work is inferred.
    #[default]
    Unavailable,
}

/// Availability of one actual host-adapter Worker presence observation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[derive(Default)]
pub enum WorkspaceBacklogPresenceAvailability {
    /// A current host sample proves a live worker process.
    Live,
    /// The worker execution is terminal and no live process is claimed.
    NonLive,
    /// Presence was not observed or could not be refreshed; never a human request.
    #[default]
    Unavailable,
}

/// Freshness of one actual host-adapter Worker presence sample.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[derive(Default)]
pub enum WorkspaceBacklogPresenceFreshness {
    /// The sample is within its bounded age.
    Fresh,
    /// A running sample is older than its bounded age.
    Stale,
    /// No running sample applies.
    #[default]
    NotApplicable,
}

/// One backlog history event projected from an actual durable history row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceBacklogEvent {
    /// Stable event identity derived from the actual durable `item_id` and `revision`.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub event_id: String,
    /// Actual SQLite history rowid, ascending within one canonical chat identity.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub sequence: u64,
    /// Actual durable backlog item identifier.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub item_id: String,
    /// Item revision produced by this history row.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub revision: u64,
    /// Actual durable history action token.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub action: String,
    /// Timestamp (ms) when the history row was committed.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub recorded_at_ms: i64,
    /// Item title at this history revision, retaining the authored language.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub title: String,
    /// Committed backlog status at this history revision.
    pub status: crate::backlog::BacklogStatus,
    /// Current execution reference at this history revision, when one existed.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub execution_ref: Option<String>,
    /// Operator-recorded outcome only for an actual matching `worker_outcome_recorded` row.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub outcome: Option<crate::backlog_worker::WorkerBacklogOutcome>,
    /// Bounded action note from the actual matching evidence, when one exists.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub note: Option<String>,
}

/// One actual host-adapter Worker presence observation correlated to a backlog execution.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceBacklogWorkerPresence {
    /// Backlog item whose current execution is observed.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub item_id: String,
    /// Exact guarded Worker execution reference.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub execution_ref: String,
    /// Frozen approval identifier from the execution ledger.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub approval_id: String,
    /// Frozen approved task identifier from the execution ledger.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub task_id: String,
    /// Exact dispatched run identifier.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub run_id: String,
    /// Exact dispatched worker identifier.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub worker_id: String,
    /// Current or most recent dispatcher claim identifier.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub claim_id: Option<String>,
    /// Host instance that produced the presence sample.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub host_instance_id: Option<String>,
    /// Runner-owned process invocation identifier.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub invocation_id: Option<String>,
    /// Monotonic software sequence within the process invocation.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub sequence: Option<u64>,
    /// Actual host-adapter availability classification.
    pub availability: WorkspaceBacklogPresenceAvailability,
    /// Actual host-adapter freshness classification.
    pub freshness: WorkspaceBacklogPresenceFreshness,
    /// True only for a fresh live presence sample that is also unexpired.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub live: bool,
    /// Original supervisor sample timestamp; never refreshed by projection.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub sampled_at_ms: Option<i64>,
    /// Original measured sample age; never reset by projection.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub sample_age_ms: Option<u64>,
    /// Bounded maximum sample age applied by the host adapter.
    #[serde(default = "default_workspace_backlog_presence_max_sample_age_ms")]
    pub max_sample_age_ms: u64,
    /// Original host-computed expiry timestamp; never extended by projection.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub expires_at_ms: Option<i64>,
}

fn default_workspace_backlog_presence_max_sample_age_ms() -> u64 {
    MAX_WORKSPACE_BACKLOG_PRESENCE_SAMPLE_AGE_MS
}

fn validate_backlog_presence_token(raw: &str, max_bytes: usize) -> Option<String> {
    if raw.is_empty()
        || raw.trim() != raw
        || raw.len() > max_bytes
        || !raw
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.' | b':'))
        || contains_sensitive_marker(&raw.to_ascii_lowercase())
    {
        return None;
    }
    Some(raw.to_string())
}

impl WorkspaceBacklogWorkerPresence {
    /// Returns a validated, sanitized copy of this presence sample, or `None` when required
    /// attempt identities, optional epoch tokens, or timestamp fields are malformed.
    fn normalized_safe(&self) -> Option<Self> {
        let item_id = validate_backlog_presence_token(&self.item_id, crate::MAX_LABEL_LEN)?;
        let execution_ref = validate_backlog_presence_token(&self.execution_ref, 512)?;
        let approval_id = validate_backlog_presence_token(&self.approval_id, crate::MAX_LABEL_LEN)?;
        let task_id = validate_backlog_presence_token(&self.task_id, crate::MAX_LABEL_LEN)?;
        let run_id = validate_backlog_presence_token(&self.run_id, crate::MAX_LABEL_LEN)?;
        let worker_id = validate_backlog_presence_token(&self.worker_id, crate::MAX_LABEL_LEN)?;
        let claim_id = match self.claim_id.as_deref() {
            None => None,
            Some(raw) => Some(validate_backlog_presence_token(raw, crate::MAX_LABEL_LEN)?),
        };
        let host_instance_id = match self.host_instance_id.as_deref() {
            None => None,
            Some(raw) => Some(validate_backlog_presence_token(raw, crate::MAX_LABEL_LEN)?),
        };
        let invocation_id = match self.invocation_id.as_deref() {
            None => None,
            Some(raw) => Some(validate_backlog_presence_token(raw, crate::MAX_LABEL_LEN)?),
        };
        let sampled_at_ms = match self.sampled_at_ms {
            None => None,
            Some(ts) if ts > 0 => Some(ts),
            Some(_) => return None,
        };
        let expires_at_ms = match self.expires_at_ms {
            None => None,
            Some(ts) if ts > 0 => Some(ts),
            Some(_) => return None,
        };
        let live = self.live
            && self.availability == WorkspaceBacklogPresenceAvailability::Live
            && self.freshness == WorkspaceBacklogPresenceFreshness::Fresh;

        Some(Self {
            item_id,
            execution_ref,
            approval_id,
            task_id,
            run_id,
            worker_id,
            claim_id,
            host_instance_id,
            invocation_id,
            sequence: self.sequence,
            availability: self.availability,
            freshness: self.freshness,
            live,
            sampled_at_ms,
            sample_age_ms: self.sample_age_ms,
            max_sample_age_ms: self.max_sample_age_ms,
            expires_at_ms,
        })
    }
}

/// Lifecycle status of one verified Worker execution attempt projected into workspace work.
///
/// This mirrors the durable runtime [`crate::worker::WorkerStatus`] exactly. A reservation or
/// dispatch receipt alone never produces `Running`; only an actual runtime record can.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceWorkerExecutionStatus {
    /// Worker run is queued but not yet claimed by the dispatcher.
    Queued,
    /// Worker run has been claimed before process launch.
    Claimed,
    /// Worker process is actually running.
    Running,
    /// Revision-checked cancellation has been requested.
    CancelRequested,
    /// Worker process completed successfully and awaits Coworker acceptance.
    Completed,
    /// Worker execution failed.
    Failed,
    /// Worker execution was cancelled.
    Cancelled,
    /// Worker execution exceeded its timeout budget.
    TimedOut,
    /// Worker execution outcome is uncertain.
    Unknown,
}

impl WorkspaceWorkerExecutionStatus {
    /// Returns the canonical `snake_case` wire representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Claimed => "claimed",
            Self::Running => "running",
            Self::CancelRequested => "cancel_requested",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
            Self::TimedOut => "timed_out",
            Self::Unknown => "unknown",
        }
    }
}

impl From<crate::worker::WorkerStatus> for WorkspaceWorkerExecutionStatus {
    fn from(status: crate::worker::WorkerStatus) -> Self {
        match status {
            crate::worker::WorkerStatus::Queued => Self::Queued,
            crate::worker::WorkerStatus::Claimed => Self::Claimed,
            crate::worker::WorkerStatus::Running => Self::Running,
            crate::worker::WorkerStatus::CancelRequested => Self::CancelRequested,
            crate::worker::WorkerStatus::Completed => Self::Completed,
            crate::worker::WorkerStatus::Failed => Self::Failed,
            crate::worker::WorkerStatus::Cancelled => Self::Cancelled,
            crate::worker::WorkerStatus::TimedOut => Self::TimedOut,
            crate::worker::WorkerStatus::Unknown => Self::Unknown,
        }
    }
}

/// Coworker acceptance state of a technically successful Worker execution.
///
/// A successful result remains [`Self::Pending`] until the guarded completion or rejection record
/// is committed. `None` on the execution record means acceptance is not applicable to that
/// outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceWorkerExecutionAcceptance {
    /// Technical success exists but Coworker acceptance has not been recorded.
    Pending,
    /// Guarded completion recorded an immutable Coworker acceptance.
    Accepted,
    /// A separate failed-acceptance rejection was recorded.
    Rejected,
}

impl WorkspaceWorkerExecutionAcceptance {
    /// Returns the canonical `snake_case` wire representation.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Accepted => "accepted",
            Self::Rejected => "rejected",
        }
    }
}

/// One bounded, read-only Worker execution attempt projected for a canonical chat.
///
/// The required identity fields always describe the exact durable backlog execution and its
/// dispatch receipt. Optional metadata is populated only from verified runtime records; absent
/// values stay `None` and are never inferred from notes, profile assignments, or current model
/// configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceWorkerExecution {
    /// Backlog item that owns this execution attempt.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub item_id: String,
    /// Software-generated guarded execution reference (`wbe_<uuid>`).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub execution_ref: String,
    /// Frozen approval identifier.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub approval_id: String,
    /// Frozen approved task identifier.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub task_id: String,
    /// Exact dispatched runtime session binding identifier.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub session_binding_id: String,
    /// Exact dispatched run identifier.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub run_id: String,
    /// Exact dispatched worker identifier.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub worker_id: String,
    /// Verified worker provider when observed.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub provider: Option<String>,
    /// Exact model requested by the frozen execution profile.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub requested_model: Option<String>,
    /// Model actually reported by provider telemetry, when available.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub observed_model: Option<String>,
    /// Exact reasoning effort requested by the frozen execution profile.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub requested_effort: Option<String>,
    /// Reasoning effort actually reported by provider telemetry, when available.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub observed_effort: Option<String>,
    /// Verified runtime Worker status (running or terminal) when a record exists.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub worker_status: Option<WorkspaceWorkerExecutionStatus>,
    /// Actual runtime start timestamp in milliseconds since the Unix epoch.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub started_at_ms: Option<i64>,
    /// Actual runtime finish timestamp in milliseconds since the Unix epoch.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub finished_at_ms: Option<i64>,
    /// Actual measured terminal duration in milliseconds when proven.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub duration_ms: Option<u64>,
    /// Frozen technical backlog outcome when recorded.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub outcome: Option<crate::backlog_worker::WorkerBacklogOutcome>,
    /// Separate Coworker acceptance state for a successful outcome.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub acceptance: Option<WorkspaceWorkerExecutionAcceptance>,
}

impl WorkspaceWorkerExecution {
    /// Returns a sanitized copy when all required execution identities are valid and bounded.
    fn normalized_safe(&self) -> Option<Self> {
        let item_id = validate_correlation_id(&self.item_id)?;
        let execution_ref = validate_correlation_id(&self.execution_ref)?;
        let approval_id = validate_correlation_id(&self.approval_id)?;
        let task_id = validate_correlation_id(&self.task_id)?;
        let session_binding_id = validate_correlation_id(&self.session_binding_id)?;
        let run_id = validate_correlation_id(&self.run_id)?;
        let worker_id = validate_correlation_id(&self.worker_id)?;

        let outcome = self.outcome;
        let acceptance = match (outcome, self.acceptance) {
            (Some(crate::backlog_worker::WorkerBacklogOutcome::Success), Some(acceptance)) => {
                Some(acceptance)
            }
            _ => None,
        };

        // Timestamps are optional measured telemetry. A non-positive value is not a valid Unix
        // epoch timestamp, and a finish earlier than its start is not a usable elapsed interval.
        // Reject those contradictory values instead of subtracting them; an explicitly measured
        // terminal duration is preserved independently.
        let raw_started_at_ms = self.started_at_ms.filter(|&value| value > 0);
        let raw_finished_at_ms = self.finished_at_ms.filter(|&value| value > 0);
        let (started_at_ms, finished_at_ms, derived_duration_ms) =
            match (raw_started_at_ms, raw_finished_at_ms) {
                (Some(started), Some(finished)) if finished >= started => {
                    let derived = finished
                        .checked_sub(started)
                        .and_then(|elapsed| u64::try_from(elapsed).ok());
                    (Some(started), Some(finished), derived)
                }
                (Some(_), Some(_)) => (None, None, None),
                (started, finished) => (started, finished, None),
            };
        let duration_ms = self.duration_ms.or(derived_duration_ms);

        Some(Self {
            item_id,
            execution_ref,
            approval_id,
            task_id,
            session_binding_id,
            run_id,
            worker_id,
            provider: sanitize_observation_selection_token(self.provider.as_deref()),
            requested_model: sanitize_observation_selection_token(self.requested_model.as_deref()),
            observed_model: sanitize_observation_selection_token(self.observed_model.as_deref()),
            requested_effort: sanitize_observation_selection_token(
                self.requested_effort.as_deref(),
            ),
            observed_effort: sanitize_observation_selection_token(self.observed_effort.as_deref()),
            worker_status: self.worker_status,
            started_at_ms,
            finished_at_ms,
            duration_ms,
            outcome,
            acceptance,
        })
    }
}

/// Verified shadow decision advisor provider projected on a [`WorkspaceDecisionBadge`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceDecisionAdvisorProvider {
    /// Jev shadow decision advisor (`jev_api`).
    Jev,
    /// OpenAI Decisions shadow advisor (`openai_decisions_api`).
    Openai,
}

impl WorkspaceDecisionAdvisorProvider {
    /// Returns the wire representation for this provider (`"jev"` or `"openai"`).
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Jev => "jev",
            Self::Openai => "openai",
        }
    }
}

/// Verified implementation difficulty grade projected on a [`WorkspaceDecisionBadge`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceDecisionDifficulty {
    /// Small isolated behavior-preserving edit.
    Easy,
    /// Bounded multi-step change within known module boundaries.
    Medium,
    /// Substantial uncertainty, concurrency, or cross-module integration complexity.
    Hard,
    /// High-risk architectural, security-critical, or multi-system redesign.
    Extreme,
}

impl WorkspaceDecisionDifficulty {
    /// Returns the wire representation for this difficulty grade.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Easy => "easy",
            Self::Medium => "medium",
            Self::Hard => "hard",
            Self::Extreme => "extreme",
        }
    }
}

/// Verified lifecycle state of a confirmed launched shadow decision consultation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceDecisionBadgeStatus {
    /// Confirmed launched consultation awaiting a validated advisor response.
    Pending,
    /// Confirmed launched consultation with a validated difficulty recommendation.
    Result,
    /// Confirmed launched consultation that genuinely failed or returned an advisor refusal.
    Failed,
}

impl WorkspaceDecisionBadgeStatus {
    /// Returns the wire representation for this badge lifecycle status.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Result => "result",
            Self::Failed => "failed",
        }
    }
}

/// Verified provenance of a completed or refused shadow decision advice payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkspaceDecisionAdviceSource {
    /// Newly returned from a live provider call (`provider_call_performed == true`).
    Fresh,
    /// Served from a validated shadow advice cache hit (`provider_call_performed == false`).
    Cached,
}

impl WorkspaceDecisionAdviceSource {
    /// Returns the wire representation for this advice provenance (`"fresh"` or `"cached"`).
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Fresh => "fresh",
            Self::Cached => "cached",
        }
    }
}

/// Compact, read-only shadow decision advisor badge projected for one current Worker backlog
/// execution.
///
/// Emitted only when a scoped, verified Forecast A record proves a launched shadow consultation
/// (`status == "launched"`). Skipped, missing, disabled, unavailable, tampered, or cross-scope
/// consultations emit no badge. Never carries raw prompts, summaries, paths, or secrets.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceDecisionBadge {
    /// Backlog item that owns this current execution.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub item_id: String,
    /// Exact current guarded Worker execution reference (`wbe_<uuid>`).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub execution_ref: String,
    /// Frozen approval identifier matching the current execution authority.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub approval_id: String,
    /// Frozen approved task identifier matching the current execution authority.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub task_id: String,
    /// Frozen 64-character lowercase hex SHA-256 approval subject digest.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub subject_digest: String,
    /// Verified shadow decision advisor provider selected at launch (`jev` or `openai`).
    pub provider: WorkspaceDecisionAdvisorProvider,
    /// Verified consultation lifecycle state (`pending`, `result`, or `failed`).
    pub status: WorkspaceDecisionBadgeStatus,
    /// Validated provider recommended difficulty when `status == result`.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_null_default"
    )]
    pub recommended_difficulty: Option<WorkspaceDecisionDifficulty>,
    /// Verified initial Coworker baseline difficulty from the frozen approved task, if known.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_null_default"
    )]
    pub coworker_difficulty: Option<WorkspaceDecisionDifficulty>,
    /// Verified provenance of a completed or refused advisor response (`fresh` or `cached`).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_null_default"
    )]
    pub advice_source: Option<WorkspaceDecisionAdviceSource>,
    /// Safe bounded advisor model identifier (explicitly distinct from the Worker model).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_null_default"
    )]
    pub advisor_model: Option<String>,
    /// Verified cache age in milliseconds when `advice_source == Some(Cached)`.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_null_default"
    )]
    pub cache_age_ms: Option<u64>,
    /// Safe bounded machine reason code when `status == failed` (for example `refusal` or `timeout`).
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_null_default"
    )]
    pub failure_reason_code: Option<String>,
    /// Whether `recommended_difficulty` agrees with `coworker_difficulty` when both are known.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_null_default"
    )]
    pub agrees_with_coworker: Option<bool>,
}

const MAX_DECISION_BADGE_JS_SAFE_INTEGER: u64 = 9_007_199_254_740_991;
const MAX_DECISION_REASON_CODE_BYTES: usize = 64;

fn is_lowercase_sha256_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

fn sanitize_decision_reason_code(raw: Option<&str>) -> Option<String> {
    let trimmed = raw?.trim();
    if trimmed.is_empty()
        || trimmed.len() > MAX_DECISION_REASON_CODE_BYTES
        || !trimmed
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
    {
        return None;
    }
    Some(trimmed.to_ascii_lowercase())
}

impl WorkspaceDecisionBadge {
    /// Returns a strictly validated, sanitized copy when every required identity and lifecycle
    /// invariant holds; otherwise returns `None` (fail-closed).
    pub fn normalized_safe(&self) -> Option<Self> {
        let item_id = validate_correlation_id(&self.item_id)?;
        let execution_ref = validate_correlation_id(&self.execution_ref)?;
        let approval_id = validate_correlation_id(&self.approval_id)?;
        let task_id = validate_correlation_id(&self.task_id)?;
        if !is_lowercase_sha256_hex(&self.subject_digest) {
            return None;
        }

        let advisor_model = sanitize_observation_selection_token(self.advisor_model.as_deref());

        let (
            recommended_difficulty,
            advice_source,
            cache_age_ms,
            failure_reason_code,
            agrees_with_coworker,
        ) = match self.status {
            WorkspaceDecisionBadgeStatus::Pending => {
                if self.recommended_difficulty.is_some()
                    || self.advice_source.is_some()
                    || self.cache_age_ms.is_some()
                    || self.failure_reason_code.is_some()
                    || self.agrees_with_coworker.is_some()
                {
                    return None;
                }
                (None, None, None, None, None)
            }
            WorkspaceDecisionBadgeStatus::Result => {
                let rec = self.recommended_difficulty?;
                let src = self.advice_source?;
                if self.failure_reason_code.is_some() {
                    return None;
                }
                let cache_age = match src {
                    WorkspaceDecisionAdviceSource::Fresh => {
                        if self.cache_age_ms.is_some() {
                            return None;
                        }
                        None
                    }
                    WorkspaceDecisionAdviceSource::Cached => {
                        let age = self.cache_age_ms?;
                        if age > MAX_DECISION_BADGE_JS_SAFE_INTEGER {
                            return None;
                        }
                        Some(age)
                    }
                };
                let agrees = match self.coworker_difficulty {
                    Some(coworker) => {
                        let expected = coworker == rec;
                        if let Some(provided) = self.agrees_with_coworker {
                            if provided != expected {
                                return None;
                            }
                        }
                        Some(expected)
                    }
                    None => {
                        if self.agrees_with_coworker.is_some() {
                            return None;
                        }
                        None
                    }
                };
                (Some(rec), Some(src), cache_age, None, agrees)
            }
            WorkspaceDecisionBadgeStatus::Failed => {
                if self.recommended_difficulty.is_some() || self.agrees_with_coworker.is_some() {
                    return None;
                }
                let cache_age = match self.advice_source {
                    Some(WorkspaceDecisionAdviceSource::Cached) => {
                        let age = self.cache_age_ms?;
                        if age > MAX_DECISION_BADGE_JS_SAFE_INTEGER {
                            return None;
                        }
                        Some(age)
                    }
                    Some(WorkspaceDecisionAdviceSource::Fresh) | None => {
                        if self.cache_age_ms.is_some() {
                            return None;
                        }
                        None
                    }
                };
                let reason = sanitize_decision_reason_code(self.failure_reason_code.as_deref());
                (None, self.advice_source, cache_age, reason, None)
            }
        };

        Some(Self {
            item_id,
            execution_ref,
            approval_id,
            task_id,
            subject_digest: self.subject_digest.clone(),
            provider: self.provider,
            status: self.status,
            recommended_difficulty,
            coworker_difficulty: self.coworker_difficulty,
            advice_source,
            advisor_model,
            cache_age_ms,
            failure_reason_code,
            agrees_with_coworker,
        })
    }
}

/// Per-chat truthful omission accounting for [`WorkspaceChatWork`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceChatWorkBounds {
    /// Backlog items omitted by validity, per-chat, or all-chat bounds.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub items_omitted: usize,
    /// Backlog history events omitted by validity, per-chat, or all-chat bounds.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub events_omitted: usize,
    /// Worker presence rows omitted by validity, per-chat, or all-chat bounds.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub presence_omitted: usize,
    /// Worker execution metadata rows omitted by validity, duplicate/conflicting identity, per-chat,
    /// or all-chat bounds.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub executions_omitted: usize,
    /// Decision advisor badges omitted by validity, duplicate/conflicting identity, stale
    /// execution, per-chat, or all-chat bounds.
    #[serde(
        default,
        skip_serializing_if = "is_zero_usize",
        deserialize_with = "deserialize_null_default"
    )]
    pub decision_badges_omitted: usize,
}

/// Bounded read-only backlog work for one canonical chat identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct WorkspaceChatWork {
    /// Exact canonical chat identity owning every item, event, and presence row.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub identity: WorkspaceChatIdentity,
    /// Whether the durable backlog projection was actually readable.
    pub availability: WorkspaceChatWorkAvailability,
    /// Exact binding-scoped backlog totals, when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub status_counts: Option<WorkspaceBacklogStatusCounts>,
    /// Bounded backlog item snapshots in stable creation order.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub items: Vec<crate::backlog::BacklogItem>,
    /// Bounded durable backlog history events in ascending sequence order.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub events: Vec<WorkspaceBacklogEvent>,
    /// Actual host-adapter Worker presence rows correlated to current executions.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub worker_presence: Vec<WorkspaceBacklogWorkerPresence>,
    /// Worker execution attempts in current/recent-first order, bounded to `<= 32` per chat.
    ///
    /// The projection preserves the durable read priority (current retained work first, then the
    /// newest retained history references) and rejects conflicting or duplicate identities instead
    /// of inventing an attempt.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub worker_executions: Vec<WorkspaceWorkerExecution>,
    /// Compact read-only shadow decision advisor badges scoped to current Worker executions,
    /// bounded to `<= 32` per chat.
    #[serde(
        default,
        skip_serializing_if = "Vec::is_empty",
        deserialize_with = "deserialize_null_default"
    )]
    pub decision_badges: Vec<WorkspaceDecisionBadge>,
    /// Truthful per-chat omission accounting.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub bounds: WorkspaceChatWorkBounds,
}

/// One current nonterminal Worker execution eligible for an actual host presence refresh.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceChatWorkPresenceCandidate {
    /// Backlog item owning the current execution.
    pub item_id: String,
    /// Exact guarded Worker execution reference.
    pub execution_ref: String,
    /// Frozen approval identifier.
    pub approval_id: String,
    /// Frozen approved task identifier.
    pub task_id: String,
    /// Exact dispatched session binding identifier.
    pub session_binding_id: String,
    /// Exact dispatched run identifier.
    pub run_id: String,
    /// Exact dispatched worker identifier.
    pub worker_id: String,
}

/// Bounded presence-refresh candidate page with truthful omission accounting.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct WorkspaceChatWorkPresenceCandidates {
    /// Candidates to refresh, in deterministic order.
    pub candidates: Vec<WorkspaceChatWorkPresenceCandidate>,
    /// Candidates omitted by the per-chat presence bound.
    pub omitted: usize,
}

impl WorkspaceChatWork {
    /// Normalizes this chat work projection to exact identity, stable order, unique source
    /// records, and the per-chat item/event/presence bounds.
    pub fn normalized(&self) -> Self {
        let identity = self.identity.clone();
        if identity.canonical_key().is_none() {
            return Self::default();
        }

        let mut bounds = self.bounds.clone();
        let mut items_by_id: BTreeMap<String, crate::backlog::BacklogItem> = BTreeMap::new();
        for item in &self.items {
            if item.binding_id != identity.binding_id
                || item.item_id.trim().is_empty()
                || item.revision == 0
            {
                bounds.items_omitted = bounds.items_omitted.saturating_add(1);
                continue;
            }
            match items_by_id.get(&item.item_id) {
                Some(existing) if existing.revision >= item.revision => {
                    bounds.items_omitted = bounds.items_omitted.saturating_add(1);
                }
                Some(_) => {
                    bounds.items_omitted = bounds.items_omitted.saturating_add(1);
                    items_by_id.insert(item.item_id.clone(), item.clone());
                }
                None => {
                    items_by_id.insert(item.item_id.clone(), item.clone());
                }
            }
        }
        let mut items: Vec<crate::backlog::BacklogItem> = items_by_id.into_values().collect();
        let status_counts = self.status_counts.filter(|counts| {
            self.availability == WorkspaceChatWorkAvailability::Available
                && counts.sum().is_some()
                && counts.covers(&items)
        });
        sort_backlog_items(&mut items);
        if items.len() > MAX_WORKSPACE_CHAT_WORK_ITEMS_PER_CHAT {
            let overflow = items.len() - MAX_WORKSPACE_CHAT_WORK_ITEMS_PER_CHAT;
            retain_latest_backlog_items(&mut items, MAX_WORKSPACE_CHAT_WORK_ITEMS_PER_CHAT);
            bounds.items_omitted = bounds.items_omitted.saturating_add(overflow);
        }

        let mut events_by_id: BTreeMap<String, WorkspaceBacklogEvent> = BTreeMap::new();
        for event in &self.events {
            if event.event_id.trim().is_empty()
                || event.action.trim().is_empty()
                || event.revision == 0
                || event.event_id != format!("{}:{}", event.item_id, event.revision)
            {
                bounds.events_omitted = bounds.events_omitted.saturating_add(1);
                continue;
            }
            match events_by_id.get(&event.event_id) {
                Some(existing) => {
                    let replace = event.sequence < existing.sequence
                        || (event.sequence == existing.sequence
                            && event.recorded_at_ms > existing.recorded_at_ms);
                    if replace {
                        bounds.events_omitted = bounds.events_omitted.saturating_add(1);
                        events_by_id.insert(event.event_id.clone(), event.clone());
                    } else {
                        bounds.events_omitted = bounds.events_omitted.saturating_add(1);
                    }
                }
                None => {
                    events_by_id.insert(event.event_id.clone(), event.clone());
                }
            }
        }
        let mut events: Vec<WorkspaceBacklogEvent> = events_by_id.into_values().collect();
        events.sort_by(|left, right| {
            left.sequence
                .cmp(&right.sequence)
                .then_with(|| left.event_id.cmp(&right.event_id))
        });
        if events.len() > MAX_WORKSPACE_CHAT_WORK_EVENTS_PER_CHAT {
            let overflow = events.len() - MAX_WORKSPACE_CHAT_WORK_EVENTS_PER_CHAT;
            events = events.split_off(overflow);
            bounds.events_omitted = bounds.events_omitted.saturating_add(overflow);
        }

        let mut presence_groups: BTreeMap<PresenceAttemptKey, Vec<WorkspaceBacklogWorkerPresence>> =
            BTreeMap::new();
        for raw_presence in &self.worker_presence {
            let Some(presence) = raw_presence.normalized_safe() else {
                bounds.presence_omitted = bounds.presence_omitted.saturating_add(1);
                continue;
            };
            let Some(owner_item) = items.iter().find(|item| item.item_id == presence.item_id)
            else {
                bounds.presence_omitted = bounds.presence_omitted.saturating_add(1);
                continue;
            };
            if owner_item.kind != crate::backlog::BacklogItemKind::Worker
                || !matches!(
                    owner_item.status,
                    crate::backlog::BacklogStatus::Doing | crate::backlog::BacklogStatus::Blocked
                )
                || owner_item.current_execution_ref.as_deref()
                    != Some(presence.execution_ref.as_str())
            {
                bounds.presence_omitted = bounds.presence_omitted.saturating_add(1);
                continue;
            }
            let key = PresenceAttemptKey {
                item_id: presence.item_id.clone(),
                execution_ref: presence.execution_ref.clone(),
                approval_id: presence.approval_id.clone(),
                task_id: presence.task_id.clone(),
                run_id: presence.run_id.clone(),
                worker_id: presence.worker_id.clone(),
            };
            presence_groups.entry(key).or_default().push(presence);
        }
        let mut worker_presence: Vec<WorkspaceBacklogWorkerPresence> =
            Vec::with_capacity(presence_groups.len());
        for group in presence_groups.into_values() {
            if let Some((winner, omitted)) = reconcile_presence_attempt_samples(group) {
                bounds.presence_omitted = bounds.presence_omitted.saturating_add(omitted);
                worker_presence.push(winner);
            }
        }
        worker_presence.sort_by(compare_presence_list_order);
        if worker_presence.len() > MAX_WORKSPACE_CHAT_WORK_PRESENCE_PER_CHAT {
            let overflow = worker_presence.len() - MAX_WORKSPACE_CHAT_WORK_PRESENCE_PER_CHAT;
            let keep = worker_presence.len() - overflow;
            worker_presence.truncate(keep);
            bounds.presence_omitted = bounds.presence_omitted.saturating_add(overflow);
        }

        let mut execution_groups: BTreeMap<String, Vec<WorkspaceWorkerExecution>> = BTreeMap::new();
        let mut execution_order: Vec<String> = Vec::new();
        for raw in &self.worker_executions {
            match raw.normalized_safe() {
                Some(clean) => {
                    if !execution_groups.contains_key(&clean.execution_ref) {
                        execution_order.push(clean.execution_ref.clone());
                    }
                    execution_groups
                        .entry(clean.execution_ref.clone())
                        .or_default()
                        .push(clean);
                }
                None => {
                    bounds.executions_omitted = bounds.executions_omitted.saturating_add(1);
                }
            }
        }

        // Deduplicate by the full stable attempt identity and reject conflicting observations of
        // the same execution reference instead of selecting an arbitrary row. The input order is
        // preserved because the durable projection already orders current/recent work first.
        let mut executions: Vec<WorkspaceWorkerExecution> = Vec::new();
        for execution_ref in execution_order {
            let Some(group) = execution_groups.remove(&execution_ref) else {
                continue;
            };
            let group_len = group.len();
            let mut unique: BTreeMap<String, WorkspaceWorkerExecution> = BTreeMap::new();
            for execution in group {
                unique
                    .entry(workspace_worker_execution_identity(&execution))
                    .or_insert(execution);
            }
            if unique.len() == 1 {
                bounds.executions_omitted = bounds
                    .executions_omitted
                    .saturating_add(group_len.saturating_sub(1));
                if let Some(execution) = unique.into_values().next() {
                    executions.push(execution);
                }
            } else {
                bounds.executions_omitted = bounds.executions_omitted.saturating_add(group_len);
            }
        }

        let mut retained_executions: Vec<WorkspaceWorkerExecution> =
            Vec::with_capacity(executions.len());
        for execution in executions {
            let Some(owner) = items.iter().find(|item| item.item_id == execution.item_id) else {
                bounds.executions_omitted = bounds.executions_omitted.saturating_add(1);
                continue;
            };
            if owner.kind != crate::backlog::BacklogItemKind::Worker {
                bounds.executions_omitted = bounds.executions_omitted.saturating_add(1);
                continue;
            }
            retained_executions.push(execution);
        }
        if retained_executions.len() > MAX_WORKSPACE_CHAT_WORK_EXECUTIONS_PER_CHAT {
            let overflow = retained_executions.len() - MAX_WORKSPACE_CHAT_WORK_EXECUTIONS_PER_CHAT;
            retained_executions.truncate(MAX_WORKSPACE_CHAT_WORK_EXECUTIONS_PER_CHAT);
            bounds.executions_omitted = bounds.executions_omitted.saturating_add(overflow);
        }

        let item_order_by_id: BTreeMap<&str, usize> = items
            .iter()
            .enumerate()
            .map(|(index, item)| (item.item_id.as_str(), index))
            .collect();
        let mut badge_groups: BTreeMap<(String, String), Vec<WorkspaceDecisionBadge>> =
            BTreeMap::new();
        for raw_badge in &self.decision_badges {
            let Some(badge) = raw_badge.normalized_safe() else {
                bounds.decision_badges_omitted = bounds.decision_badges_omitted.saturating_add(1);
                continue;
            };
            let Some(owner) = items.iter().find(|item| item.item_id == badge.item_id) else {
                bounds.decision_badges_omitted = bounds.decision_badges_omitted.saturating_add(1);
                continue;
            };
            if owner.kind != crate::backlog::BacklogItemKind::Worker
                || owner.current_execution_ref.as_deref() != Some(badge.execution_ref.as_str())
            {
                bounds.decision_badges_omitted = bounds.decision_badges_omitted.saturating_add(1);
                continue;
            }
            badge_groups
                .entry((badge.item_id.clone(), badge.execution_ref.clone()))
                .or_default()
                .push(badge);
        }

        let mut decision_badges: Vec<WorkspaceDecisionBadge> =
            Vec::with_capacity(badge_groups.len());
        for group in badge_groups.into_values() {
            let group_len = group.len();
            if let Some(winner) = reconcile_decision_badge_group(group) {
                bounds.decision_badges_omitted = bounds
                    .decision_badges_omitted
                    .saturating_add(group_len.saturating_sub(1));
                decision_badges.push(winner);
            } else {
                bounds.decision_badges_omitted =
                    bounds.decision_badges_omitted.saturating_add(group_len);
            }
        }
        decision_badges.sort_by(|left, right| {
            let left_order = item_order_by_id
                .get(left.item_id.as_str())
                .copied()
                .unwrap_or(usize::MAX);
            let right_order = item_order_by_id
                .get(right.item_id.as_str())
                .copied()
                .unwrap_or(usize::MAX);
            left_order
                .cmp(&right_order)
                .then_with(|| left.item_id.cmp(&right.item_id))
                .then_with(|| left.execution_ref.cmp(&right.execution_ref))
        });
        if decision_badges.len() > MAX_WORKSPACE_CHAT_WORK_DECISION_BADGES_PER_CHAT {
            let overflow = decision_badges.len() - MAX_WORKSPACE_CHAT_WORK_DECISION_BADGES_PER_CHAT;
            decision_badges = decision_badges.split_off(overflow);
            bounds.decision_badges_omitted =
                bounds.decision_badges_omitted.saturating_add(overflow);
        }

        Self {
            identity,
            availability: self.availability,
            status_counts,
            items,
            events,
            worker_presence,
            worker_executions: retained_executions,
            decision_badges,
            bounds,
        }
    }

    /// Fills missing metadata fields on the exact matching execution attempt.
    ///
    /// The required execution identity must match in full. Existing metadata is never overwritten,
    /// so a duplicate, stale, or later observation cannot rewrite the original terminal identity,
    /// model, effort, status, or duration. Returns `true` only when at least one field was filled.
    pub fn apply_worker_execution_metadata(&mut self, observed: &WorkspaceWorkerExecution) -> bool {
        let Some(clean) = observed.normalized_safe() else {
            return false;
        };
        let Some(target) = self.worker_executions.iter_mut().find(|existing| {
            existing.item_id == clean.item_id
                && existing.execution_ref == clean.execution_ref
                && existing.approval_id == clean.approval_id
                && existing.task_id == clean.task_id
                && existing.session_binding_id == clean.session_binding_id
                && existing.run_id == clean.run_id
                && existing.worker_id == clean.worker_id
        }) else {
            return false;
        };

        let mut changed = false;
        macro_rules! fill_metadata {
            ($field:ident) => {
                if target.$field.is_none() && clean.$field.is_some() {
                    target.$field = clean.$field;
                    changed = true;
                }
            };
        }
        fill_metadata!(provider);
        fill_metadata!(requested_model);
        fill_metadata!(observed_model);
        fill_metadata!(requested_effort);
        fill_metadata!(observed_effort);
        fill_metadata!(worker_status);
        if target.started_at_ms.is_none()
            && target.finished_at_ms.is_none()
            && target.duration_ms.is_none()
            && (clean.started_at_ms.is_some()
                || clean.finished_at_ms.is_some()
                || clean.duration_ms.is_some())
        {
            target.started_at_ms = clean.started_at_ms;
            target.finished_at_ms = clean.finished_at_ms;
            target.duration_ms = clean.duration_ms;
            changed = true;
        }
        changed
    }

    fn merge_from(&mut self, other: &Self) {
        if other.availability == WorkspaceChatWorkAvailability::Available {
            if self.availability == WorkspaceChatWorkAvailability::Unavailable {
                self.status_counts = other.status_counts;
            } else if self.status_counts != other.status_counts {
                self.status_counts = None;
            }
            self.availability = WorkspaceChatWorkAvailability::Available;
        }
        self.items.extend(other.items.iter().cloned());
        self.events.extend(other.events.iter().cloned());
        self.worker_presence
            .extend(other.worker_presence.iter().cloned());
        self.worker_executions
            .extend(other.worker_executions.iter().cloned());
        self.decision_badges
            .extend(other.decision_badges.iter().cloned());
        self.bounds.items_omitted = self
            .bounds
            .items_omitted
            .saturating_add(other.bounds.items_omitted);
        self.bounds.events_omitted = self
            .bounds
            .events_omitted
            .saturating_add(other.bounds.events_omitted);
        self.bounds.presence_omitted = self
            .bounds
            .presence_omitted
            .saturating_add(other.bounds.presence_omitted);
        self.bounds.executions_omitted = self
            .bounds
            .executions_omitted
            .saturating_add(other.bounds.executions_omitted);
        self.bounds.decision_badges_omitted = self
            .bounds
            .decision_badges_omitted
            .saturating_add(other.bounds.decision_badges_omitted);
    }
}

fn decision_badge_status_rank(status: WorkspaceDecisionBadgeStatus) -> u8 {
    match status {
        WorkspaceDecisionBadgeStatus::Result => 2,
        WorkspaceDecisionBadgeStatus::Failed => 1,
        WorkspaceDecisionBadgeStatus::Pending => 0,
    }
}

fn decision_badge_immutable_scope(
    badge: &WorkspaceDecisionBadge,
) -> (&str, &str, &str, WorkspaceDecisionAdvisorProvider) {
    (
        badge.approval_id.as_str(),
        badge.task_id.as_str(),
        badge.subject_digest.as_str(),
        badge.provider,
    )
}

fn compare_decision_badge_preference(
    left: &WorkspaceDecisionBadge,
    right: &WorkspaceDecisionBadge,
) -> std::cmp::Ordering {
    decision_badge_status_rank(right.status)
        .cmp(&decision_badge_status_rank(left.status))
        .then_with(|| {
            left.recommended_difficulty
                .cmp(&right.recommended_difficulty)
        })
        .then_with(|| left.advice_source.cmp(&right.advice_source))
        .then_with(|| left.coworker_difficulty.cmp(&right.coworker_difficulty))
        .then_with(|| {
            compare_opt_str_some_first(
                left.advisor_model.as_deref(),
                right.advisor_model.as_deref(),
            )
        })
        .then_with(|| compare_opt_u64_asc(left.cache_age_ms, right.cache_age_ms))
        .then_with(|| {
            compare_opt_str_some_first(
                left.failure_reason_code.as_deref(),
                right.failure_reason_code.as_deref(),
            )
        })
}

/// Reconciles duplicate observations of a single `(item_id, execution_ref)` decision badge.
///
/// Conflicting immutable scopes (`approval_id`, `task_id`, `subject_digest`, `provider`) or
/// conflicting terminal outcomes (`Result` vs `Failed`, or two `Result` badges with different
/// recommended difficulties/provenance) are quarantined (`None`) rather than picking arbitrarily.
fn reconcile_decision_badge_group(
    group: Vec<WorkspaceDecisionBadge>,
) -> Option<WorkspaceDecisionBadge> {
    let first = group.first()?;
    let expected_scope = decision_badge_immutable_scope(first);
    if group
        .iter()
        .any(|candidate| decision_badge_immutable_scope(candidate) != expected_scope)
    {
        return None;
    }

    let mut seen_result: Option<(
        Option<WorkspaceDecisionDifficulty>,
        Option<WorkspaceDecisionAdviceSource>,
    )> = None;
    let mut seen_failed = false;
    for candidate in &group {
        match candidate.status {
            WorkspaceDecisionBadgeStatus::Result => {
                let sig = (candidate.recommended_difficulty, candidate.advice_source);
                if let Some(prev) = seen_result {
                    if prev != sig {
                        return None;
                    }
                } else {
                    seen_result = Some(sig);
                }
            }
            WorkspaceDecisionBadgeStatus::Failed => {
                seen_failed = true;
            }
            WorkspaceDecisionBadgeStatus::Pending => {}
        }
    }
    if seen_result.is_some() && seen_failed {
        return None;
    }

    let mut best: Option<WorkspaceDecisionBadge> = None;
    for candidate in group {
        let replace = best.as_ref().is_none_or(|existing| {
            compare_decision_badge_preference(&candidate, existing) == std::cmp::Ordering::Less
        });
        if replace {
            best = Some(candidate);
        }
    }
    best
}

/// Stable attempt identity used to deduplicate projected Worker executions.
///
/// Only immutable identity fields participate; mutable runtime metadata (status, telemetry,
/// timing) may legitimately differ between two observations of the same attempt.
fn workspace_worker_execution_identity(execution: &WorkspaceWorkerExecution) -> String {
    format!(
        "{}|{}|{}|{}|{}|{}|{}",
        execution.item_id,
        execution.execution_ref,
        execution.approval_id,
        execution.task_id,
        execution.session_binding_id,
        execution.run_id,
        execution.worker_id,
    )
}

/// Stable durable attempt identity used to reject conflicting Worker execution observations.
fn workspace_backlog_execution_identity(
    execution: &crate::backlog_worker::WorkerBacklogExecution,
) -> String {
    let receipt = execution.dispatch_receipt.as_ref();
    format!(
        "{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}|{}",
        execution.binding_id,
        execution.item_id,
        execution.execution_ref,
        execution.authority.approval_id,
        execution.authority.subject_digest,
        execution.authority.task_id,
        execution.authority.task_digest,
        receipt
            .map(|receipt| receipt.session_binding_id.as_str())
            .unwrap_or_default(),
        receipt
            .map(|receipt| receipt.run_id.as_str())
            .unwrap_or_default(),
        receipt
            .map(|receipt| receipt.worker_id.as_str())
            .unwrap_or_default(),
        receipt
            .map(|receipt| receipt.profile_id.as_str())
            .unwrap_or_default(),
        receipt
            .and_then(|receipt| receipt.execution_binding_digest.as_deref())
            .unwrap_or_default(),
    )
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct PresenceAttemptKey {
    item_id: String,
    execution_ref: String,
    approval_id: String,
    task_id: String,
    run_id: String,
    worker_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct PresenceEpochKey {
    host_instance_id: Option<String>,
    invocation_id: String,
    claim_id: Option<String>,
}

fn presence_state_rank(presence: &WorkspaceBacklogWorkerPresence) -> u8 {
    if presence.availability == WorkspaceBacklogPresenceAvailability::NonLive {
        3
    } else if presence.live
        && presence.availability == WorkspaceBacklogPresenceAvailability::Live
        && presence.freshness == WorkspaceBacklogPresenceFreshness::Fresh
    {
        2
    } else if presence.availability == WorkspaceBacklogPresenceAvailability::Unavailable
        && presence.freshness != WorkspaceBacklogPresenceFreshness::Stale
    {
        1
    } else {
        0
    }
}

fn presence_availability_rank(availability: WorkspaceBacklogPresenceAvailability) -> u8 {
    match availability {
        WorkspaceBacklogPresenceAvailability::NonLive => 2,
        WorkspaceBacklogPresenceAvailability::Live => 1,
        WorkspaceBacklogPresenceAvailability::Unavailable => 0,
    }
}

fn presence_freshness_rank(freshness: WorkspaceBacklogPresenceFreshness) -> u8 {
    match freshness {
        WorkspaceBacklogPresenceFreshness::Fresh => 2,
        WorkspaceBacklogPresenceFreshness::NotApplicable => 1,
        WorkspaceBacklogPresenceFreshness::Stale => 0,
    }
}

fn compare_opt_i64_desc(left: Option<i64>, right: Option<i64>) -> std::cmp::Ordering {
    match (left, right) {
        (Some(l), Some(r)) => r.cmp(&l),
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (None, None) => std::cmp::Ordering::Equal,
    }
}

fn compare_opt_u64_desc(left: Option<u64>, right: Option<u64>) -> std::cmp::Ordering {
    match (left, right) {
        (Some(l), Some(r)) => r.cmp(&l),
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (None, None) => std::cmp::Ordering::Equal,
    }
}

fn compare_opt_u64_asc(left: Option<u64>, right: Option<u64>) -> std::cmp::Ordering {
    match (left, right) {
        (Some(l), Some(r)) => l.cmp(&r),
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (None, None) => std::cmp::Ordering::Equal,
    }
}

fn compare_opt_str_some_first(left: Option<&str>, right: Option<&str>) -> std::cmp::Ordering {
    match (left, right) {
        (Some(l), Some(r)) => l.cmp(r),
        (Some(_), None) => std::cmp::Ordering::Less,
        (None, Some(_)) => std::cmp::Ordering::Greater,
        (None, None) => std::cmp::Ordering::Equal,
    }
}

/// Strict total ordering for samples sharing the same attempt identity and concrete invocation
/// epoch (`host_instance_id`, `Some(invocation_id)`, `claim_id`) with `sequence: Some(_)`.
///
/// Monotonic `sequence` takes precedence first, followed by `sampled_at_ms`, and only on an exact
/// ordering tie falls back to fail-closed state rank (`non_live` > fresh `live` > `unavailable` >
/// stale/degraded) and deterministic field tie-breakers.
fn compare_presence_within_epoch(
    left: &WorkspaceBacklogWorkerPresence,
    right: &WorkspaceBacklogWorkerPresence,
) -> std::cmp::Ordering {
    compare_opt_u64_desc(left.sequence, right.sequence)
        .then_with(|| compare_opt_i64_desc(left.sampled_at_ms, right.sampled_at_ms))
        .then_with(|| presence_state_rank(right).cmp(&presence_state_rank(left)))
        .then_with(|| compare_opt_i64_desc(left.expires_at_ms, right.expires_at_ms))
        .then_with(|| compare_opt_u64_asc(left.sample_age_ms, right.sample_age_ms))
        .then_with(|| right.max_sample_age_ms.cmp(&left.max_sample_age_ms))
        .then_with(|| {
            presence_availability_rank(right.availability)
                .cmp(&presence_availability_rank(left.availability))
        })
        .then_with(|| {
            presence_freshness_rank(right.freshness).cmp(&presence_freshness_rank(left.freshness))
        })
        .then_with(|| right.live.cmp(&left.live))
}

/// Strict total ordering across distinct epochs (for example a restarted epoch whose `sequence`
/// reset to `1`) or unsequenced/epochless samples of the same attempt.
///
/// Wall-clock `sampled_at_ms` orders epochs first (an untimestamped epoch never supersedes a
/// timestamped epoch), followed by fail-closed state rank, `sequence`, remaining metadata, and
/// canonical epoch tokens.
fn compare_presence_cross_epoch(
    left: &WorkspaceBacklogWorkerPresence,
    right: &WorkspaceBacklogWorkerPresence,
) -> std::cmp::Ordering {
    compare_opt_i64_desc(left.sampled_at_ms, right.sampled_at_ms)
        .then_with(|| presence_state_rank(right).cmp(&presence_state_rank(left)))
        .then_with(|| compare_opt_u64_desc(left.sequence, right.sequence))
        .then_with(|| compare_opt_i64_desc(left.expires_at_ms, right.expires_at_ms))
        .then_with(|| compare_opt_u64_asc(left.sample_age_ms, right.sample_age_ms))
        .then_with(|| right.max_sample_age_ms.cmp(&left.max_sample_age_ms))
        .then_with(|| {
            presence_availability_rank(right.availability)
                .cmp(&presence_availability_rank(left.availability))
        })
        .then_with(|| {
            presence_freshness_rank(right.freshness).cmp(&presence_freshness_rank(left.freshness))
        })
        .then_with(|| right.live.cmp(&left.live))
        .then_with(|| {
            compare_opt_str_some_first(
                left.host_instance_id.as_deref(),
                right.host_instance_id.as_deref(),
            )
        })
        .then_with(|| {
            compare_opt_str_some_first(
                left.invocation_id.as_deref(),
                right.invocation_id.as_deref(),
            )
        })
        .then_with(|| {
            compare_opt_str_some_first(left.claim_id.as_deref(), right.claim_id.as_deref())
        })
}

/// Strict total ordering across distinct reconciled Worker attempts for bounded per-chat retention.
///
/// Ordering (`sampled_at_ms`, then `sequence`) precedes liveness; remaining fields break ties
/// deterministically by full attempt and epoch identity.
fn compare_presence_list_order(
    left: &WorkspaceBacklogWorkerPresence,
    right: &WorkspaceBacklogWorkerPresence,
) -> std::cmp::Ordering {
    compare_opt_i64_desc(left.sampled_at_ms, right.sampled_at_ms)
        .then_with(|| compare_opt_u64_desc(left.sequence, right.sequence))
        .then_with(|| right.live.cmp(&left.live))
        .then_with(|| presence_state_rank(right).cmp(&presence_state_rank(left)))
        .then_with(|| left.item_id.cmp(&right.item_id))
        .then_with(|| left.execution_ref.cmp(&right.execution_ref))
        .then_with(|| left.approval_id.cmp(&right.approval_id))
        .then_with(|| left.task_id.cmp(&right.task_id))
        .then_with(|| left.run_id.cmp(&right.run_id))
        .then_with(|| left.worker_id.cmp(&right.worker_id))
        .then_with(|| {
            compare_opt_str_some_first(
                left.host_instance_id.as_deref(),
                right.host_instance_id.as_deref(),
            )
        })
        .then_with(|| {
            compare_opt_str_some_first(
                left.invocation_id.as_deref(),
                right.invocation_id.as_deref(),
            )
        })
        .then_with(|| {
            compare_opt_str_some_first(left.claim_id.as_deref(), right.claim_id.as_deref())
        })
}

/// Two-stage transitive reconciliation for all valid samples of one immutable Worker attempt.
///
/// Stage 1 selects the highest-sequence sample within each concrete invocation epoch
/// `(host_instance_id, Some(invocation_id), claim_id)` when `sequence` is present.
/// Stage 2 selects the winning epoch (or unsequenced/epochless sample) by wall-clock
/// `sampled_at_ms` before state/liveness tie-breakers.
fn reconcile_presence_attempt_samples(
    samples: Vec<WorkspaceBacklogWorkerPresence>,
) -> Option<(WorkspaceBacklogWorkerPresence, usize)> {
    let omitted = samples.len().saturating_sub(1);
    let mut sequenced_by_epoch: BTreeMap<PresenceEpochKey, WorkspaceBacklogWorkerPresence> =
        BTreeMap::new();
    let mut cross_epoch_candidates: Vec<WorkspaceBacklogWorkerPresence> = Vec::new();

    for sample in samples {
        if let (Some(invocation_id), Some(_)) = (sample.invocation_id.as_ref(), sample.sequence) {
            let epoch_key = PresenceEpochKey {
                host_instance_id: sample.host_instance_id.clone(),
                invocation_id: invocation_id.clone(),
                claim_id: sample.claim_id.clone(),
            };
            let replace = sequenced_by_epoch.get(&epoch_key).is_none_or(|existing| {
                compare_presence_within_epoch(&sample, existing) == std::cmp::Ordering::Less
            });
            if replace {
                sequenced_by_epoch.insert(epoch_key, sample);
            }
        } else {
            cross_epoch_candidates.push(sample);
        }
    }

    cross_epoch_candidates.extend(sequenced_by_epoch.into_values());
    let mut best: Option<WorkspaceBacklogWorkerPresence> = None;
    for candidate in cross_epoch_candidates {
        let replace = best.as_ref().is_none_or(|existing| {
            compare_presence_cross_epoch(&candidate, existing) == std::cmp::Ordering::Less
        });
        if replace {
            best = Some(candidate);
        }
    }
    best.map(|winner| (winner, omitted))
}

/// Separate read-only workspace observation envelope that embeds [`ObservationSnapshot`] without
/// altering [`ObservationSnapshot`] or [`ObservationActor`] wire shapes or struct literals.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceSnapshot {
    /// Wire schema version (`1`).
    #[serde(default = "default_workspace_schema_version")]
    pub schema_version: u32,
    /// Timestamp (ms since Unix epoch) when this envelope was assembled.
    ///
    /// Assembling or regenerating a [`WorkspaceSnapshot`] never resets native sample age.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub generated_at_ms: i64,
    /// Native sampling and staleness policy (`2 s` interval, `750 ms` metadata timeout, `10 s` stale threshold).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub sampling_policy: WorkspaceSamplingPolicy,
    /// Preserved backward-compatible [`ObservationSnapshot`] payload.
    #[serde(default = "default_empty_observation_snapshot")]
    pub observation: ObservationSnapshot,
    /// Canonical chat summaries keyed by `(source_id, binding_id, thread_uuid, canonical_project_scope)`.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub chats: Vec<WorkspaceChatSummary>,
    /// Native conversation samples (`<= 128` per source, each sidecar `<= 64 KiB`).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub native_samples: Vec<WorkspaceNativeSample>,
    /// Structured job history projections (`<= 64` per binding, `<= 500` total).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub job_histories: Vec<WorkspaceJobHistory>,
    /// Safe `Messages` window (`<= 1,000` items; never requires transcripts or synthetic user messages).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub messages: WorkspaceMessagesWindow,
    /// Bounded read-only backlog work per canonical chat (`<= 1,000` items, `<= 2,000` events,
    /// `<= 32` Worker executions per chat / `<= 128` total, `<= 64` presence rows across all chats).
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub chat_work: Vec<WorkspaceChatWork>,
    /// Explicit truncation and bound accounting across all projected windows.
    #[serde(default, deserialize_with = "deserialize_null_default")]
    pub bounds: WorkspaceSnapshotBounds,
}

impl WorkspaceSnapshot {
    /// Creates a minimal normalized [`WorkspaceSnapshot`] around an existing [`ObservationSnapshot`].
    pub fn new(generated_at_ms: i64, observation: ObservationSnapshot) -> Self {
        Self {
            schema_version: WORKSPACE_SNAPSHOT_SCHEMA_VERSION,
            generated_at_ms,
            sampling_policy: WorkspaceSamplingPolicy::default(),
            observation,
            chats: Vec::new(),
            native_samples: Vec::new(),
            job_histories: Vec::new(),
            messages: WorkspaceMessagesWindow::default(),
            chat_work: Vec::new(),
            bounds: WorkspaceSnapshotBounds::default(),
        }
        .normalized()
    }

    /// Upgrades a legacy [`ObservationSnapshot`] into a [`WorkspaceSnapshot`] where missing new
    /// surfaces (`native_samples`, `messages`, unverified chat/job fields) degrade safely to
    /// `unknown` / `unavailable`.
    pub fn from_legacy_observation(observation: ObservationSnapshot) -> Self {
        let generated_at_ms = observation.generated_at_ms;
        let mut source_paths: std::collections::BTreeMap<String, String> =
            std::collections::BTreeMap::new();
        for src in &observation.sources {
            if let Some(path) = &src.project_path {
                if let Ok(clean_path) = validate_canonical_project_scope(path) {
                    source_paths.insert(src.id.clone(), clean_path);
                }
            }
        }

        let mut chats_by_key: std::collections::BTreeMap<String, WorkspaceChatSummary> =
            std::collections::BTreeMap::new();
        let mut histories = Vec::new();

        for job in &observation.jobs {
            let scope_path = job
                .project_path
                .as_deref()
                .and_then(|p| validate_canonical_project_scope(p).ok())
                .or_else(|| source_paths.get(&job.source_id).cloned());

            let maybe_identity = match (
                job.binding_id.as_deref(),
                job.thread_uuid.as_deref(),
                scope_path.as_deref(),
            ) {
                (Some(b), Some(t), Some(p)) => {
                    WorkspaceChatIdentity::new(&job.source_id, b, t, p).ok()
                }
                _ => None,
            };

            if let Some(identity) = &maybe_identity {
                if let Some(key) = identity.canonical_key() {
                    let is_active = matches!(
                        job.state,
                        ObservationJobState::Planning
                            | ObservationJobState::Ready
                            | ObservationJobState::Running
                            | ObservationJobState::Reviewing
                            | ObservationJobState::NeedsUser
                    ) || job.active_call_count > 0;
                    let needs_attention = job.state == ObservationJobState::NeedsUser;
                    let entry = chats_by_key
                        .entry(key)
                        .or_insert_with(|| WorkspaceChatSummary {
                            identity: identity.clone(),
                            thread_label: sanitize_observation_label(
                                job.thread_label.as_deref().unwrap_or("Codex chat"),
                                "Codex chat",
                            ),
                            project_label: sanitize_observation_label(
                                &job.project_label,
                                "Project",
                            ),
                            availability: WorkspaceAvailabilityState::Unavailable,
                            activity: WorkspaceActivityState::Unknown,
                            configured_selection: WorkspaceConfiguredSelection::unavailable(),
                            active_job_count: 0,
                            attention_count: 0,
                            updated_at_ms: job.updated_at_ms,
                        });
                    if is_active {
                        entry.active_job_count += 1;
                    }
                    if needs_attention {
                        entry.attention_count += 1;
                    }
                    if let Some(ts) = job.updated_at_ms {
                        if entry.updated_at_ms.is_none_or(|prev| ts > prev) {
                            entry.updated_at_ms = Some(ts);
                        }
                    }
                }
            }

            let tasks = job
                .tasks
                .iter()
                .map(|t| WorkspaceTaskHistory {
                    task_id: t.id.clone(),
                    title: t.title.clone(),
                    status: t.status.clone(),
                    depends_on: t.depends_on.clone(),
                    ..WorkspaceTaskHistory::default()
                })
                .collect();

            histories.push(WorkspaceJobHistory {
                job: WorkspaceJobSummary {
                    source_id: job.source_id.clone(),
                    job_id: job.id.clone(),
                    binding_id: job.binding_id.clone(),
                    chat_identity: maybe_identity,
                    title: job.title.clone(),
                    job_revision: None,
                    state: job.state,
                    phase: None,
                    approval_status: job.approval_status.clone(),
                    execution_status: job.execution_status.clone(),
                    review_state: job.review_state.clone(),
                    created_at_ms: None,
                    updated_at_ms: job.updated_at_ms,
                    summary: job.summary.clone(),
                },
                tasks,
                links: WorkspaceRecordLinks {
                    source_plan_id: job.plan_id.clone(),
                    source_plan_revision: job.plan_revision,
                    ..WorkspaceRecordLinks::default()
                },
                acceptance_proof: WorkspaceAcceptanceProof::unknown(),
                ..WorkspaceJobHistory::default()
            });
        }

        Self {
            schema_version: WORKSPACE_SNAPSHOT_SCHEMA_VERSION,
            generated_at_ms,
            sampling_policy: WorkspaceSamplingPolicy::default(),
            observation,
            chats: chats_by_key.into_values().collect(),
            native_samples: Vec::new(),
            job_histories: histories,
            messages: WorkspaceMessagesWindow::default(),
            chat_work: Vec::new(),
            bounds: WorkspaceSnapshotBounds::default(),
        }
        .normalized()
    }

    /// Normalizes all nested bounds, chat identities, sample freshness states (at `generated_at_ms`),
    /// job history projections, and safe `Messages` items without ever mutating
    /// `native_samples[*].observed_at_ms` or `native_samples[*].last_success_at_ms`.
    pub fn normalized(&self) -> Self {
        let policy = self.sampling_policy.normalized();

        let mut observation = self.observation.clone();
        let mut jobs_capped = false;
        if observation.jobs.len() > MAX_OBSERVATION_JOBS {
            observation.jobs.truncate(MAX_OBSERVATION_JOBS);
            observation.jobs_has_more = true;
            jobs_capped = true;
        }
        let mut requests_capped = false;
        if observation.requests.len() > MAX_OBSERVATION_REQUEST_PAGE_LIMIT {
            observation
                .requests
                .truncate(MAX_OBSERVATION_REQUEST_PAGE_LIMIT);
            observation.has_more = true;
            requests_capped = true;
        }

        let (native_samples, samples_omitted) =
            bound_workspace_native_samples_per_source(self.native_samples.clone());

        let mut evaluated_by_chat: std::collections::BTreeMap<
            String,
            (&WorkspaceNativeSample, WorkspaceEvaluatedNativeSample),
        > = std::collections::BTreeMap::new();
        for sample in &native_samples {
            if let Some(chat_key) = sample.chat_identity.canonical_key() {
                let eval = sample.evaluate_at(self.generated_at_ms, policy.stale_threshold_ms);
                evaluated_by_chat.insert(chat_key, (sample, eval));
            }
        }

        let mut chats_by_key: std::collections::BTreeMap<String, WorkspaceChatSummary> =
            std::collections::BTreeMap::new();
        for chat in &self.chats {
            let norm_chat = chat.normalized();
            let Some(chat_key) = norm_chat.identity.canonical_key() else {
                continue;
            };
            chats_by_key.insert(chat_key, norm_chat);
        }

        for (chat_key, (sample, eval)) in &evaluated_by_chat {
            let entry =
                chats_by_key
                    .entry(chat_key.clone())
                    .or_insert_with(|| WorkspaceChatSummary {
                        identity: sample.chat_identity.clone(),
                        thread_label: "Codex chat".to_string(),
                        project_label: "Project".to_string(),
                        availability: eval.effective_availability,
                        activity: eval.effective_activity,
                        configured_selection: eval.effective_configured_selection.clone(),
                        active_job_count: 0,
                        attention_count: 0,
                        updated_at_ms: sample.observed_at_ms,
                    });
            entry.availability = eval.effective_availability;
            entry.activity = eval.effective_activity;
            entry.configured_selection = eval.effective_configured_selection.clone();
            if let Some(obs_ms) = sample.observed_at_ms {
                if entry.updated_at_ms.is_none_or(|prev| obs_ms > prev) {
                    entry.updated_at_ms = Some(obs_ms);
                }
            }
        }

        let chats: Vec<WorkspaceChatSummary> = chats_by_key.into_values().collect();
        let (job_histories, jobs_hist_omitted) =
            bound_workspace_job_histories(self.job_histories.clone());
        let messages = self.messages.normalized();

        // Group raw `chat_work` rows by their complete canonical chat identity before normalizing
        // items, events, presence, and executions so multi-entry / mixed-source updates compose
        // without prematurely dropping presence or splitting conflicting execution identities.
        let mut chat_work_by_key: BTreeMap<String, WorkspaceChatWork> = BTreeMap::new();
        for work in &self.chat_work {
            let Some(chat_key) = work.identity.canonical_key() else {
                continue;
            };
            match chat_work_by_key.get_mut(&chat_key) {
                Some(existing) => existing.merge_from(work),
                None => {
                    chat_work_by_key.insert(chat_key, work.clone());
                }
            }
        }
        let mut chat_work: Vec<WorkspaceChatWork> = chat_work_by_key
            .into_values()
            .map(|work| work.normalized())
            .collect();
        chat_work.sort_by(|left, right| {
            left.identity
                .canonical_key()
                .cmp(&right.identity.canonical_key())
        });

        let mut total_items: usize = chat_work.iter().map(|work| work.items.len()).sum();
        let mut total_events: usize = chat_work.iter().map(|work| work.events.len()).sum();
        let mut total_presence: usize = chat_work
            .iter()
            .map(|work| work.worker_presence.len())
            .sum();
        let mut total_executions: usize = chat_work
            .iter()
            .map(|work| work.worker_executions.len())
            .sum();
        let mut total_decision_badges: usize = chat_work
            .iter()
            .map(|work| work.decision_badges.len())
            .sum();
        if total_items > MAX_WORKSPACE_CHAT_WORK_ITEMS_TOTAL {
            for work in chat_work.iter_mut().rev() {
                if total_items <= MAX_WORKSPACE_CHAT_WORK_ITEMS_TOTAL {
                    break;
                }
                let overflow = total_items - MAX_WORKSPACE_CHAT_WORK_ITEMS_TOTAL;
                let remove = overflow.min(work.items.len());
                if remove > 0 {
                    let keep = work.items.len() - remove;
                    retain_latest_backlog_items(&mut work.items, keep);
                    work.bounds.items_omitted = work.bounds.items_omitted.saturating_add(remove);
                    total_items -= remove;
                    let remaining_item_ids: BTreeSet<String> =
                        work.items.iter().map(|item| item.item_id.clone()).collect();
                    let presence_before = work.worker_presence.len();
                    work.worker_presence
                        .retain(|presence| remaining_item_ids.contains(&presence.item_id));
                    let removed_presence =
                        presence_before.saturating_sub(work.worker_presence.len());
                    if removed_presence > 0 {
                        work.bounds.presence_omitted = work
                            .bounds
                            .presence_omitted
                            .saturating_add(removed_presence);
                        total_presence = total_presence.saturating_sub(removed_presence);
                    }
                    let executions_before = work.worker_executions.len();
                    work.worker_executions
                        .retain(|execution| remaining_item_ids.contains(&execution.item_id));
                    let removed_executions =
                        executions_before.saturating_sub(work.worker_executions.len());
                    if removed_executions > 0 {
                        work.bounds.executions_omitted = work
                            .bounds
                            .executions_omitted
                            .saturating_add(removed_executions);
                        total_executions = total_executions.saturating_sub(removed_executions);
                    }
                    let badges_before = work.decision_badges.len();
                    work.decision_badges
                        .retain(|badge| remaining_item_ids.contains(&badge.item_id));
                    let removed_badges = badges_before.saturating_sub(work.decision_badges.len());
                    if removed_badges > 0 {
                        work.bounds.decision_badges_omitted = work
                            .bounds
                            .decision_badges_omitted
                            .saturating_add(removed_badges);
                        total_decision_badges =
                            total_decision_badges.saturating_sub(removed_badges);
                    }
                }
            }
        }

        if total_events > MAX_WORKSPACE_CHAT_WORK_EVENTS_TOTAL {
            for work in chat_work.iter_mut().rev() {
                if total_events <= MAX_WORKSPACE_CHAT_WORK_EVENTS_TOTAL {
                    break;
                }
                let overflow = total_events - MAX_WORKSPACE_CHAT_WORK_EVENTS_TOTAL;
                let remove = overflow.min(work.events.len());
                if remove > 0 {
                    work.events = work.events.split_off(remove);
                    work.bounds.events_omitted = work.bounds.events_omitted.saturating_add(remove);
                    total_events -= remove;
                }
            }
        }

        if total_presence > MAX_WORKSPACE_CHAT_WORK_PRESENCE_TOTAL {
            for work in chat_work.iter_mut().rev() {
                if total_presence <= MAX_WORKSPACE_CHAT_WORK_PRESENCE_TOTAL {
                    break;
                }
                let overflow = total_presence - MAX_WORKSPACE_CHAT_WORK_PRESENCE_TOTAL;
                let remove = overflow.min(work.worker_presence.len());
                if remove > 0 {
                    let keep = work.worker_presence.len() - remove;
                    work.worker_presence.truncate(keep);
                    work.bounds.presence_omitted =
                        work.bounds.presence_omitted.saturating_add(remove);
                    total_presence -= remove;
                }
            }
        }

        if total_executions > MAX_WORKSPACE_CHAT_WORK_EXECUTIONS_TOTAL {
            for work in chat_work.iter_mut().rev() {
                if total_executions <= MAX_WORKSPACE_CHAT_WORK_EXECUTIONS_TOTAL {
                    break;
                }
                let overflow = total_executions - MAX_WORKSPACE_CHAT_WORK_EXECUTIONS_TOTAL;
                let remove = overflow.min(work.worker_executions.len());
                if remove > 0 {
                    // Executions are retained in current/recent-first order, so the global bound
                    // drops the oldest tail instead of rewinding the retained work.
                    let keep = work.worker_executions.len() - remove;
                    work.worker_executions.truncate(keep);
                    work.bounds.executions_omitted =
                        work.bounds.executions_omitted.saturating_add(remove);
                    total_executions -= remove;
                }
            }
        }

        if total_decision_badges > MAX_WORKSPACE_CHAT_WORK_DECISION_BADGES_TOTAL {
            for work in chat_work.iter_mut().rev() {
                if total_decision_badges <= MAX_WORKSPACE_CHAT_WORK_DECISION_BADGES_TOTAL {
                    break;
                }
                let overflow =
                    total_decision_badges - MAX_WORKSPACE_CHAT_WORK_DECISION_BADGES_TOTAL;
                let remove = overflow.min(work.decision_badges.len());
                if remove > 0 {
                    work.decision_badges = work.decision_badges.split_off(remove);
                    work.bounds.decision_badges_omitted =
                        work.bounds.decision_badges_omitted.saturating_add(remove);
                    total_decision_badges -= remove;
                }
            }
        }

        let bounds = WorkspaceSnapshotBounds {
            chat_inventory_incomplete: self.bounds.chat_inventory_incomplete,
            native_samples_omitted: self
                .bounds
                .native_samples_omitted
                .saturating_add(samples_omitted),
            job_histories_omitted: self
                .bounds
                .job_histories_omitted
                .saturating_add(jobs_hist_omitted),
            messages_omitted: messages.omitted_count,
            requests_capped: self.bounds.requests_capped || requests_capped,
            jobs_capped: self.bounds.jobs_capped || jobs_capped,
        };

        Self {
            schema_version: WORKSPACE_SNAPSHOT_SCHEMA_VERSION,
            generated_at_ms: self.generated_at_ms,
            sampling_policy: policy,
            observation,
            chats,
            native_samples,
            job_histories,
            messages,
            chat_work,
            bounds,
        }
    }

    /// Re-assembles this [`WorkspaceSnapshot`] at `next_generated_at_ms`, updating `generated_at_ms`
    /// and re-evaluating sample staleness while preserving every sample's original `observed_at_ms`
    /// and `last_success_at_ms`.
    pub fn regenerate_at(&self, next_generated_at_ms: i64) -> Self {
        let mut next = self.clone();
        next.generated_at_ms = next_generated_at_ms;
        next.observation.generated_at_ms = next_generated_at_ms;
        next.normalized()
    }
}

/// First-seen ordered observations grouped by execution reference and full durable identity.
type BacklogExecutionIdentityGroups<'a> =
    BTreeMap<String, BTreeMap<String, &'a crate::backlog_worker::WorkerBacklogExecution>>;

/// Execution references whose observations agree on exactly one full durable identity.
type ResolvedBacklogExecutions<'a> =
    BTreeMap<String, &'a crate::backlog_worker::WorkerBacklogExecution>;

/// Projects one bounded read-only [`WorkspaceChatWork`] from verified core snapshots.
///
/// The identity is matched strictly by `source_id`-owned caller scope plus exact
/// `binding_id`/`thread_uuid`. Backlog tables without a matching verified chat identity never
/// create a chat, and unavailable tables never infer work from jobs, runs, or `Doing` names.
pub fn project_workspace_chat_work(
    identity: &WorkspaceChatIdentity,
    core_states: &[ReadonlyCoreStateSnapshot],
) -> WorkspaceChatWork {
    let mut work = WorkspaceChatWork {
        identity: identity.clone(),
        availability: WorkspaceChatWorkAvailability::Unavailable,
        ..WorkspaceChatWork::default()
    };
    if identity.canonical_key().is_none() {
        return WorkspaceChatWork::default();
    }

    let matching_states: Vec<&ReadonlyCoreStateSnapshot> = core_states
        .iter()
        .filter(|state| {
            state.bindings.iter().any(|binding| {
                binding.binding_id == identity.binding_id
                    && binding.thread_uuid == identity.thread_uuid
            })
        })
        .collect();

    let mut execution_groups: BacklogExecutionIdentityGroups<'_> = BTreeMap::new();
    let mut execution_order: Vec<String> = Vec::new();
    for state in &matching_states {
        for execution in &state.backlog_worker_executions {
            if execution.binding_id != identity.binding_id || execution.dispatch_receipt.is_none() {
                // A reservation without a dispatch receipt has no session/run/worker identity and
                // is never represented as an execution record.
                continue;
            }
            if !execution_groups.contains_key(&execution.execution_ref) {
                execution_order.push(execution.execution_ref.clone());
            }
            execution_groups
                .entry(execution.execution_ref.clone())
                .or_default()
                .entry(workspace_backlog_execution_identity(execution))
                .or_insert(execution);
        }
    }

    // A single execution reference is projected only when every observation agrees on the full
    // item/authority/receipt identity. Conflicting identities are rejected instead of silently
    // selecting one row; the durable execution total keeps the omission truthful.
    let mut resolved_executions: ResolvedBacklogExecutions<'_> = BTreeMap::new();
    let mut resolved_execution_order: Vec<String> = Vec::new();
    for execution_ref in execution_order {
        let Some(group) = execution_groups.remove(&execution_ref) else {
            continue;
        };
        if group.len() != 1 {
            continue;
        }
        let Some(execution) = group.into_values().next() else {
            continue;
        };
        resolved_execution_order.push(execution_ref.clone());
        resolved_executions.insert(execution_ref, execution);
    }

    for state in &matching_states {
        if state.backlog_available {
            work.availability = WorkspaceChatWorkAvailability::Available;
        }
        let retained_before = work.items.len();
        for item in &state.backlog_items {
            if item.binding_id == identity.binding_id {
                work.items.push(item.clone());
            }
        }
        let retained_items = work.items.len().saturating_sub(retained_before);
        if let Some(counts) = state
            .backlog_binding_counts
            .iter()
            .find(|counts| counts.binding_id == identity.binding_id)
        {
            if matching_states.len() == 1 && state.backlog_available {
                work.status_counts = counts.status_counts;
            }
            work.bounds.items_omitted = work
                .bounds
                .items_omitted
                .saturating_add(counts.item_count.saturating_sub(retained_items));
        }
    }

    for state in &matching_states {
        let retained_before = work.events.len();
        for history in &state.backlog_history {
            if history.binding_id != identity.binding_id {
                continue;
            }
            let execution = history
                .item
                .current_execution_ref
                .as_ref()
                .and_then(|execution_ref| resolved_executions.get(execution_ref))
                .filter(|execution| execution.item_id == history.item_id);
            let (outcome, note) = match history.action.as_str() {
                "worker_outcome_recorded" => match execution.and_then(|exec| exec.outcome.as_ref())
                {
                    Some(recorded) if recorded.recorded_at_ms == history.recorded_at_ms => {
                        (Some(recorded.outcome), Some(recorded.note.clone()))
                    }
                    _ => (None, None),
                },
                "completed" => (None, history.item.completion_note.clone()),
                "blocked" => (None, history.item.blocked_reason.clone()),
                _ => (None, None),
            };
            work.events.push(WorkspaceBacklogEvent {
                event_id: format!("{}:{}", history.item_id, history.revision),
                sequence: history.sequence,
                item_id: history.item.item_id.clone(),
                revision: history.revision,
                action: history.action.clone(),
                recorded_at_ms: history.recorded_at_ms,
                title: history.item.title.clone(),
                status: history.item.status,
                execution_ref: history.item.current_execution_ref.clone(),
                outcome,
                note,
            });
        }
        let retained_events = work.events.len().saturating_sub(retained_before);
        if let Some(counts) = state
            .backlog_binding_counts
            .iter()
            .find(|counts| counts.binding_id == identity.binding_id)
        {
            work.bounds.events_omitted = work
                .bounds
                .events_omitted
                .saturating_add(counts.history_count.saturating_sub(retained_events));
        }
    }

    for execution_ref in resolved_execution_order {
        let Some(execution) = resolved_executions.remove(&execution_ref) else {
            continue;
        };
        let Some(receipt) = execution.dispatch_receipt.as_ref() else {
            continue;
        };
        let outcome = execution.outcome.as_ref().map(|recorded| recorded.outcome);
        let acceptance = match (outcome, execution.completion.as_ref()) {
            (Some(crate::backlog_worker::WorkerBacklogOutcome::Success), Some(_)) => {
                Some(WorkspaceWorkerExecutionAcceptance::Accepted)
            }
            (Some(crate::backlog_worker::WorkerBacklogOutcome::Success), None)
                if execution.acceptance_rejection.is_some() =>
            {
                Some(WorkspaceWorkerExecutionAcceptance::Rejected)
            }
            (Some(crate::backlog_worker::WorkerBacklogOutcome::Success), None) => {
                Some(WorkspaceWorkerExecutionAcceptance::Pending)
            }
            _ => None,
        };
        work.worker_executions.push(WorkspaceWorkerExecution {
            item_id: execution.item_id.clone(),
            execution_ref: execution.execution_ref.clone(),
            approval_id: execution.authority.approval_id.clone(),
            task_id: execution.authority.task_id.clone(),
            session_binding_id: receipt.session_binding_id.clone(),
            run_id: receipt.run_id.clone(),
            worker_id: receipt.worker_id.clone(),
            provider: None,
            requested_model: None,
            observed_model: None,
            requested_effort: None,
            observed_effort: None,
            worker_status: None,
            started_at_ms: None,
            finished_at_ms: None,
            duration_ms: None,
            outcome,
            acceptance,
        });
    }
    let total_dispatched_executions: usize = matching_states
        .iter()
        .filter_map(|state| {
            state
                .backlog_binding_counts
                .iter()
                .find(|counts| counts.binding_id == identity.binding_id)
        })
        .map(|counts| counts.worker_execution_count)
        .sum();
    work.bounds.executions_omitted = work
        .bounds
        .executions_omitted
        .saturating_add(total_dispatched_executions.saturating_sub(work.worker_executions.len()));

    let mut normalized = work.normalized();
    let presence_candidates =
        workspace_chat_work_presence_candidates(identity, core_states, &normalized.items);
    normalized.bounds.presence_omitted = presence_candidates.omitted;
    normalized
}

/// Returns the bounded set of current nonterminal Worker executions that may be refreshed through
/// an actual host-adapter presence call.
///
/// A candidate requires an exact current execution reference, an attached dispatch receipt, and
/// no completion. A missing execution row or receipt produces no candidate and never a synthetic
/// presence row.
pub fn workspace_chat_work_presence_candidates(
    identity: &WorkspaceChatIdentity,
    core_states: &[ReadonlyCoreStateSnapshot],
    items: &[crate::backlog::BacklogItem],
) -> WorkspaceChatWorkPresenceCandidates {
    let item_ids: BTreeSet<&str> = items.iter().map(|item| item.item_id.as_str()).collect();
    let mut candidates_by_key: BTreeMap<(String, String), WorkspaceChatWorkPresenceCandidate> =
        BTreeMap::new();
    for item in items {
        if item.binding_id != identity.binding_id
            || !item_ids.contains(item.item_id.as_str())
            || item.kind != crate::backlog::BacklogItemKind::Worker
            || !matches!(
                item.status,
                crate::backlog::BacklogStatus::Doing | crate::backlog::BacklogStatus::Blocked
            )
        {
            continue;
        }
        let Some(execution_ref) = item.current_execution_ref.as_ref() else {
            continue;
        };
        for state in core_states {
            if !state.bindings.iter().any(|binding| {
                binding.binding_id == identity.binding_id
                    && binding.thread_uuid == identity.thread_uuid
            }) {
                continue;
            }
            let Some(execution) = state.backlog_worker_executions.iter().find(|execution| {
                execution.binding_id == identity.binding_id
                    && execution.item_id == item.item_id
                    && &execution.execution_ref == execution_ref
            }) else {
                continue;
            };
            if execution.completion.is_some() {
                continue;
            }
            let Some(receipt) = execution.dispatch_receipt.as_ref() else {
                continue;
            };
            candidates_by_key.insert(
                (item.item_id.clone(), execution_ref.clone()),
                WorkspaceChatWorkPresenceCandidate {
                    item_id: item.item_id.clone(),
                    execution_ref: execution_ref.clone(),
                    approval_id: execution.authority.approval_id.clone(),
                    task_id: execution.authority.task_id.clone(),
                    session_binding_id: receipt.session_binding_id.clone(),
                    run_id: receipt.run_id.clone(),
                    worker_id: receipt.worker_id.clone(),
                },
            );
        }
    }
    let total = candidates_by_key.len();
    let candidates: Vec<WorkspaceChatWorkPresenceCandidate> = candidates_by_key
        .into_values()
        .take(MAX_WORKSPACE_CHAT_WORK_PRESENCE_PER_CHAT)
        .collect();
    WorkspaceChatWorkPresenceCandidates {
        omitted: total.saturating_sub(candidates.len()),
        candidates,
    }
}

/// Parses either a [`WorkspaceSnapshot`] JSON envelope or a bare legacy [`ObservationSnapshot`]
/// JSON payload, normalizing missing fields safely to `unknown` / `unavailable`.
pub fn parse_workspace_snapshot_json(
    raw_json: &str,
) -> Result<WorkspaceSnapshot, serde_json::Error> {
    let value: serde_json::Value = serde_json::from_str(raw_json)?;
    if let serde_json::Value::Object(ref map) = value {
        let has_workspace_observation = map
            .get("observation")
            .is_some_and(serde_json::Value::is_object);
        let looks_like_legacy_observation = !has_workspace_observation
            && (map.contains_key("sources")
                || map.contains_key("requests")
                || (map.contains_key("jobs") && !map.contains_key("job_histories")));
        if looks_like_legacy_observation {
            let legacy: ObservationSnapshot = serde_json::from_value(value)?;
            return Ok(WorkspaceSnapshot::from_legacy_observation(legacy));
        }
    }
    let snapshot: WorkspaceSnapshot = serde_json::from_value(value)?;
    Ok(snapshot.normalized())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::Arc;

    static TEST_SEQ: AtomicU64 = AtomicU64::new(1);

    struct ScopedPrivateDir {
        path: PathBuf,
    }

    impl ScopedPrivateDir {
        fn new(label: &str) -> Self {
            let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
            let base =
                fs::canonicalize(std::env::temp_dir()).unwrap_or_else(|_| std::env::temp_dir());
            let path = base.join(format!(
                "threadlane-obs-test-{label}-{}-{seq}",
                std::process::id()
            ));
            if path.exists() {
                let _ = fs::remove_dir_all(&path);
            }
            fs::create_dir_all(&path).expect("create test dir");
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(&path, fs::Permissions::from_mode(0o700))
                    .expect("chmod 0700 test dir");
            }
            Self { path }
        }
    }

    impl Drop for ScopedPrivateDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    #[derive(Debug, Clone, PartialEq, Eq)]
    struct FileStateFingerprint {
        exists: bool,
        bytes: Vec<u8>,
        len: u64,
        mode: u32,
        uid: u32,
        gid: u32,
        dev: u64,
        ino: u64,
        mtime_sec: i64,
        mtime_nsec: i64,
        ctime_sec: i64,
        ctime_nsec: i64,
    }

    fn capture_file_fingerprint(path: &Path) -> FileStateFingerprint {
        match fs::symlink_metadata(path) {
            Ok(meta) => {
                let bytes = fs::read(path).expect("read file bytes for fingerprint");
                #[cfg(unix)]
                {
                    use std::os::unix::fs::{MetadataExt, PermissionsExt};
                    FileStateFingerprint {
                        exists: true,
                        bytes,
                        len: meta.len(),
                        mode: meta.permissions().mode() & 0o777,
                        uid: meta.uid(),
                        gid: meta.gid(),
                        dev: meta.dev(),
                        ino: meta.ino(),
                        mtime_sec: meta.mtime(),
                        mtime_nsec: meta.mtime_nsec(),
                        ctime_sec: meta.ctime(),
                        ctime_nsec: meta.ctime_nsec(),
                    }
                }
                #[cfg(not(unix))]
                {
                    FileStateFingerprint {
                        exists: true,
                        bytes,
                        len: meta.len(),
                        mode: 0,
                        uid: 0,
                        gid: 0,
                        dev: 0,
                        ino: 0,
                        mtime_sec: 0,
                        mtime_nsec: 0,
                        ctime_sec: 0,
                        ctime_nsec: 0,
                    }
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => FileStateFingerprint {
                exists: false,
                bytes: Vec::new(),
                len: 0,
                mode: 0,
                uid: 0,
                gid: 0,
                dev: 0,
                ino: 0,
                mtime_sec: 0,
                mtime_nsec: 0,
                ctime_sec: 0,
                ctime_nsec: 0,
            },
            Err(err) => panic!("unexpected metadata error for {}: {err}", path.display()),
        }
    }

    fn list_dir_names(dir: &Path) -> BTreeSet<String> {
        fs::read_dir(dir)
            .expect("read_dir")
            .map(|entry| {
                entry
                    .expect("dir entry")
                    .file_name()
                    .to_string_lossy()
                    .into_owned()
            })
            .collect()
    }

    fn sample_journal_record(
        record_id: &str,
        request_id: &str,
        phase: ObservationRecordPhase,
        state: ObservationCallState,
    ) -> ObservationJournalRecord {
        ObservationJournalRecord {
            record_id: record_id.to_string(),
            request_id: request_id.to_string(),
            parent_request_id: None,
            call_id: Some(format!("obsc_{record_id}")),
            phase,
            at_ms: 1_700_000_000_000,
            pid: Some(std::process::id()),
            process_instance: current_process_instance(),
            project_label: Some("threadlane".to_string()),
            project_path: None,
            binding_id: Some("bnd_test_1".to_string()),
            thread_uuid: Some("0196ed00-0000-7000-8000-000000000001".to_string()),
            thread_label: None,
            job_id: None,
            plan_id: Some("plan_test_1".to_string()),
            task_id: Some("task_1".to_string()),
            approval_id: None,
            operation: "context.workflow.propose".to_string(),
            title: "workflow propose".to_string(),
            state,
            actor: Some(ObservationActor::unknown(Some(
                "trusted_local_operator".to_string(),
            ))),
            executor: None,
            usage: None,
            delivery: Vec::new(),
            summary: Some("Safe structural summary".to_string()),
        }
    }

    #[test]
    fn read_core_state_readonly_keeps_open_backlog_rows_and_exact_scoped_totals() {
        use crate::backlog::{BacklogItemKind, BacklogStatus, NewBacklogItem};

        let dir = ScopedPrivateDir::new("core-backlog-status-counts");
        let db_path = dir.path.join("state.db");
        let thread = "0196ed00-0000-7000-8000-0000000000a1";
        let foreign_thread = "0196ed00-0000-7000-8000-0000000000a2";
        let mut core = crate::Core::open(&db_path).expect("open Core");
        let binding = core.create_binding(thread, "Backlog window").unwrap();
        let foreign = core.create_binding(foreign_thread, "Other chat").unwrap();
        let identity =
            WorkspaceChatIdentity::new("default", &binding.binding_id, thread, "/project")
                .expect("scoped identity");
        let create_item = |core: &mut crate::Core, binding_id: &str, key: &str, now| {
            core.create_backlog_item(
                binding_id,
                key,
                NewBacklogItem {
                    title: key.to_string(),
                    acceptance_condition: "Verify the backlog window".to_string(),
                    delivery_description: "One scoped backlog item".to_string(),
                    kind: BacklogItemKind::Coworker,
                },
                now,
            )
            .expect("create Coworker item")
        };
        let doing = create_item(&mut core, &binding.binding_id, "early-doing", 1_000);
        core.start_backlog_item(&binding.binding_id, "start-early", &doing.item_id, 1, 1_001)
            .expect("start older Doing item");
        let blocked = create_item(&mut core, &binding.binding_id, "early-blocked", 1_002);
        core.block_backlog_item(
            &binding.binding_id,
            "block-early",
            &blocked.item_id,
            1,
            "Waiting for a fixture",
            1_003,
        )
        .expect("block older item");
        create_item(&mut core, &foreign.binding_id, "foreign-todo", 1_004);
        let cap = MAX_WORKSPACE_CHAT_WORK_ITEMS_PER_CHAT;
        for index in 0..cap {
            let now = 2_000 + i64::try_from(index).unwrap() * 3;
            let item = create_item(
                &mut core,
                &binding.binding_id,
                &format!("history-{index}"),
                now,
            );
            core.start_backlog_item(
                &binding.binding_id,
                &format!("start-history-{index}"),
                &item.item_id,
                1,
                now + 1,
            )
            .unwrap();
            core.complete_backlog_item(
                &binding.binding_id,
                &format!("complete-history-{index}"),
                &item.item_id,
                2,
                "Verified",
                "Checked the fixture",
                now + 2,
            )
            .unwrap();
        }
        drop(core);
        // Observing an existing store does not require running the new index migration.
        rusqlite::Connection::open(&db_path)
            .unwrap()
            .execute_batch("DROP INDEX idx_backlog_items_binding_status")
            .unwrap();
        let snapshot = read_core_state_readonly(&db_path).expect("read legacy indexes");
        let work = project_workspace_chat_work(&identity, &[snapshot]);
        assert_eq!(work.items.len(), cap);
        assert_eq!(work.bounds.items_omitted, 2);
        assert_eq!(work.items[0].item_id, doing.item_id);
        assert_eq!(work.items[1].item_id, blocked.item_id);
        assert_eq!(work.items[2].title, "history-2");
        assert!(work
            .items
            .iter()
            .all(|item| item.binding_id == binding.binding_id));
        assert_eq!(
            serde_json::to_value(&work).unwrap()["status_counts"],
            serde_json::json!({"todo": 0, "doing": 1, "blocked": 1, "done": cap}),
        );

        let mut core = crate::Core::open(&db_path).expect("reopen Core");
        let todo = create_item(&mut core, &binding.binding_id, "older-todo", 3_000);
        for index in 0..cap {
            let now = 4_000 + i64::try_from(index).unwrap() * 2;
            let item = create_item(
                &mut core,
                &binding.binding_id,
                &format!("active-{index}"),
                now,
            );
            core.start_backlog_item(
                &binding.binding_id,
                &format!("start-active-{index}"),
                &item.item_id,
                1,
                now + 1,
            )
            .unwrap();
        }
        let snapshot = read_core_state_readonly(&db_path).expect("read with status index");
        let work = project_workspace_chat_work(&identity, std::slice::from_ref(&snapshot));
        assert_eq!(work.items.len(), cap);
        assert_eq!(work.bounds.items_omitted, cap + 3);
        assert_eq!(work.items[0].item_id, blocked.item_id);
        assert_eq!(work.items[1].item_id, todo.item_id);
        assert!(work.items[2..]
            .iter()
            .all(|item| item.status == BacklogStatus::Doing));
        assert_eq!(
            work.status_counts,
            Some(WorkspaceBacklogStatusCounts {
                doing: cap + 1,
                blocked: 1,
                todo: 1,
                done: cap
            }),
        );
        let wrong_thread =
            WorkspaceChatIdentity::new("default", &binding.binding_id, foreign_thread, "/project")
                .unwrap();
        let unscoped = project_workspace_chat_work(&wrong_thread, &[snapshot]);
        assert_eq!(
            unscoped.availability,
            WorkspaceChatWorkAvailability::Unavailable
        );
        assert_eq!(unscoped.status_counts, None);
        assert!(unscoped.items.is_empty());
    }

    #[test]
    fn read_core_state_readonly_projects_backlog_history_and_worker_execution_evidence() {
        let dir = ScopedPrivateDir::new("core-backlog-projection");
        let db_path = dir.path.join("state.db");
        let thread_a = "0196ed00-0000-7000-8000-0000000000a1";
        let thread_b = "0196ed00-0000-7000-8000-0000000000b1";
        let result_digest = "d".repeat(64);
        let delivery_digest = "e".repeat(64);

        let mut core = crate::Core::open(&db_path).expect("open Core");
        let binding_a = core
            .create_binding(thread_a, "Alpha Chat")
            .expect("binding a");
        let binding_b = core
            .create_binding(thread_b, "Beta Chat")
            .expect("binding b");
        let worker_item = core
            .create_backlog_item(
                &binding_a.binding_id,
                "create-worker-item",
                crate::backlog::NewBacklogItem {
                    title: "Implement the chat stream".to_string(),
                    acceptance_condition: "The stream shows committed backlog evidence".to_string(),
                    delivery_description: "Deliver the minimal stream projection".to_string(),
                    kind: crate::backlog::BacklogItemKind::Worker,
                },
                1_000,
            )
            .expect("create Worker item");
        let reserved = core
            .reserve_worker_backlog_execution_operator_attested(
                &binding_a.binding_id,
                "reserve-worker-item",
                &worker_item.item_id,
                1,
                crate::backlog_worker::WorkerBacklogAuthority {
                    approval_id: "apr_projection".to_string(),
                    subject_digest: "a".repeat(64),
                    task_id: "tsk_projection".to_string(),
                    task_digest: "b".repeat(64),
                },
                1_010,
            )
            .expect("reserve Worker execution");
        core.attach_worker_backlog_dispatch_receipt_operator_attested(
            &binding_a.binding_id,
            "attach-worker-item",
            &worker_item.item_id,
            &reserved.execution_ref,
            2,
            crate::backlog_worker::WorkerBacklogDispatchReceipt {
                session_binding_id: "sbx_projection".to_string(),
                run_id: "run_projection".to_string(),
                worker_id: "wrk_projection".to_string(),
                profile_id: "profile_projection".to_string(),
                execution_binding_digest: Some("c".repeat(64)),
            },
            1_020,
        )
        .expect("attach dispatch receipt");
        core.record_worker_backlog_outcome_operator_attested(
            &binding_a.binding_id,
            "outcome-worker-item",
            &worker_item.item_id,
            &reserved.execution_ref,
            3,
            crate::backlog_worker::WorkerBacklogOutcomeReport {
                outcome: crate::backlog_worker::WorkerBacklogOutcome::Success,
                note: "Verified technical success".to_string(),
                result_digest: Some(result_digest.clone()),
            },
            1_030,
        )
        .expect("record successful outcome");
        core.complete_worker_backlog_item_operator_attested(
            &binding_a.binding_id,
            "complete-worker-item",
            &worker_item.item_id,
            4,
            crate::backlog_worker::WorkerBacklogCompletion {
                execution_ref: reserved.execution_ref.clone(),
                result_digest,
                acceptance_note: "Accepted after checking delivery".to_string(),
                acceptance_evidence: "Checked the actual delivered artifact".to_string(),
                delivery_digest,
            },
            1_040,
        )
        .expect("complete Worker item");
        core.create_backlog_item(
            &binding_b.binding_id,
            "create-coworker-item",
            crate::backlog::NewBacklogItem {
                title: "Explain the result".to_string(),
                acceptance_condition: "The result is explained".to_string(),
                delivery_description: "Explain the delivered result".to_string(),
                kind: crate::backlog::BacklogItemKind::Coworker,
            },
            1_050,
        )
        .expect("create Coworker item");
        drop(core);

        let snapshot = read_core_state_readonly(&db_path).expect("read live backlog projection");
        assert!(snapshot.backlog_available);
        assert_eq!(snapshot.backlog_items.len(), 2);
        assert_eq!(snapshot.backlog_history.len(), 6);
        assert_eq!(snapshot.backlog_worker_executions.len(), 1);
        assert!(snapshot.backlog_worker_executions[0]
            .outcome
            .as_ref()
            .is_some_and(|outcome| {
                outcome.outcome == crate::backlog_worker::WorkerBacklogOutcome::Success
            }));
        assert!(snapshot.backlog_worker_executions[0].completion.is_some());
        assert!(snapshot.backlog_worker_executions[0]
            .acceptance_rejection
            .is_none());

        let identity_a = WorkspaceChatIdentity::new(
            "default",
            &binding_a.binding_id,
            thread_a,
            "/home/dev/repos/alpha",
        )
        .expect("identity a");
        let work_a = project_workspace_chat_work(&identity_a, std::slice::from_ref(&snapshot));
        assert_eq!(
            work_a.availability,
            WorkspaceChatWorkAvailability::Available
        );
        assert_eq!(work_a.items.len(), 1);
        assert_eq!(work_a.items[0].status, crate::backlog::BacklogStatus::Done);
        assert_eq!(work_a.items[0].item_id, worker_item.item_id);
        assert_eq!(work_a.events.len(), 5);
        let sequences: Vec<u64> = work_a.events.iter().map(|event| event.sequence).collect();
        let mut sorted_sequences = sequences.clone();
        sorted_sequences.sort_unstable();
        assert_eq!(sequences, sorted_sequences);
        let mut event_ids = BTreeSet::new();
        for event in &work_a.events {
            assert!(
                event_ids.insert(event.event_id.clone()),
                "event ids must be unique within a chat"
            );
            assert_eq!(
                event.event_id,
                format!("{}:{}", event.item_id, event.revision)
            );
        }
        let outcome_event = work_a
            .events
            .iter()
            .find(|event| event.action == "worker_outcome_recorded")
            .expect("outcome event");
        assert_eq!(
            outcome_event.outcome,
            Some(crate::backlog_worker::WorkerBacklogOutcome::Success)
        );
        assert_eq!(
            outcome_event.note.as_deref(),
            Some("Verified technical success")
        );
        let completed_event = work_a
            .events
            .iter()
            .find(|event| event.action == "completed")
            .expect("completed event");
        assert_eq!(
            completed_event.note.as_deref(),
            Some("Accepted after checking delivery")
        );

        assert_eq!(work_a.worker_executions.len(), 1);
        let execution = &work_a.worker_executions[0];
        assert_eq!(execution.item_id, worker_item.item_id);
        assert_eq!(execution.execution_ref, reserved.execution_ref);
        assert_eq!(execution.approval_id, "apr_projection");
        assert_eq!(execution.task_id, "tsk_projection");
        assert_eq!(execution.session_binding_id, "sbx_projection");
        assert_eq!(execution.run_id, "run_projection");
        assert_eq!(execution.worker_id, "wrk_projection");
        assert_eq!(
            execution.outcome,
            Some(crate::backlog_worker::WorkerBacklogOutcome::Success)
        );
        assert_eq!(
            execution.acceptance,
            Some(WorkspaceWorkerExecutionAcceptance::Accepted)
        );
        assert!(
            execution.provider.is_none()
                && execution.requested_model.is_none()
                && execution.worker_status.is_none()
                && execution.duration_ms.is_none(),
            "core projection never invents runtime metadata"
        );

        let mut duplicated = work_a.clone();
        duplicated.events.push(work_a.events[0].clone());
        let normalized = duplicated.normalized();
        assert_eq!(normalized.events.len(), work_a.events.len());
        assert!(normalized.bounds.events_omitted >= 1);

        let identity_b = WorkspaceChatIdentity::new(
            "default",
            &binding_b.binding_id,
            thread_b,
            "/home/dev/repos/beta",
        )
        .expect("identity b");
        let work_b = project_workspace_chat_work(&identity_b, &[snapshot]);
        assert_eq!(work_b.items.len(), 1);
        assert_eq!(work_b.items[0].binding_id, binding_b.binding_id);
        assert!(work_b
            .events
            .iter()
            .all(|event| event.item_id != worker_item.item_id));
    }

    #[test]
    fn project_workspace_chat_work_ignores_reservations_without_dispatch_identity() {
        let thread_uuid = "0196ed00-0000-7000-8000-0000000000e2";
        let identity = WorkspaceChatIdentity::new(
            "default",
            "bnd_exec_reservation",
            thread_uuid,
            "/home/dev/repos/exec-reservation",
        )
        .expect("reservation identity");
        let item = crate::backlog::BacklogItem {
            item_id: "blg_exec_reservation".to_string(),
            binding_id: identity.binding_id.clone(),
            revision: 2,
            title: "Reserved but not dispatched".to_string(),
            acceptance_condition: "Execution is dispatched".to_string(),
            delivery_description: "Deliver the reserved attempt".to_string(),
            kind: crate::backlog::BacklogItemKind::Worker,
            status: crate::backlog::BacklogStatus::Doing,
            blocked_reason: None,
            current_execution_ref: Some("wbe_22222222222222222222222222222222".to_string()),
            completion_note: None,
            completion_evidence: None,
            completed_at_ms: None,
            created_at_ms: 1,
            updated_at_ms: 2,
        };
        let reserved = crate::backlog_worker::WorkerBacklogExecution {
            execution_ref: "wbe_22222222222222222222222222222222".to_string(),
            binding_id: identity.binding_id.clone(),
            item_id: item.item_id.clone(),
            authority: crate::backlog_worker::WorkerBacklogAuthority {
                approval_id: "apr_reservation_only".to_string(),
                subject_digest: "a".repeat(64),
                task_id: "tsk_reservation_only".to_string(),
                task_digest: "b".repeat(64),
            },
            acceptance_condition_digest: "c".repeat(64),
            delivery_description_digest: "d".repeat(64),
            reservation_revision: 2,
            reserved_at_ms: 1_000,
            dispatch_receipt: None,
            attached_at_ms: None,
            outcome: None,
            completion: None,
            acceptance_rejection: None,
        };
        let state = ReadonlyCoreStateSnapshot {
            bindings: vec![ReadonlyBindingRecord {
                binding_id: identity.binding_id.clone(),
                thread_uuid: thread_uuid.to_string(),
                label: "Reservation chat".to_string(),
                delivered_seq: 0,
                acked_seq: 0,
            }],
            backlog_available: true,
            backlog_items: vec![item],
            backlog_worker_executions: vec![reserved],
            ..ReadonlyCoreStateSnapshot::default()
        };

        let work = project_workspace_chat_work(&identity, &[state]);
        assert_eq!(work.items.len(), 1);
        assert!(
            work.worker_executions.is_empty(),
            "a reservation without a dispatch receipt has no run/worker identity and is never Working"
        );
        assert!(work.worker_presence.is_empty());
    }

    #[test]
    fn workspace_worker_execution_projection_is_bounded_idempotent_and_never_creates_attempts() {
        let identity = WorkspaceChatIdentity::new(
            "default",
            "bnd_exec_cap",
            "0196ed00-0000-7000-8000-0000000000e1",
            "/home/dev/repos/exec-cap",
        )
        .expect("execution cap identity");
        let item = crate::backlog::BacklogItem {
            item_id: "blg_exec_cap".to_string(),
            binding_id: identity.binding_id.clone(),
            revision: 2,
            title: "Bounded execution projection".to_string(),
            acceptance_condition: "Execution metadata is verified".to_string(),
            delivery_description: "Deliver bounded execution metadata".to_string(),
            kind: crate::backlog::BacklogItemKind::Worker,
            status: crate::backlog::BacklogStatus::Doing,
            blocked_reason: None,
            current_execution_ref: Some("wbe_00000000000000000000000000000000".to_string()),
            completion_note: None,
            completion_evidence: None,
            completed_at_ms: None,
            created_at_ms: 1,
            updated_at_ms: 2,
        };
        let mut work = WorkspaceChatWork {
            identity: identity.clone(),
            availability: WorkspaceChatWorkAvailability::Available,
            items: vec![item],
            ..WorkspaceChatWork::default()
        };
        for index in 0..40u32 {
            work.worker_executions.push(WorkspaceWorkerExecution {
                item_id: "blg_exec_cap".to_string(),
                execution_ref: format!("wbe_{index:032x}"),
                approval_id: format!("apr_{index:032x}"),
                task_id: format!("tsk_{index:032x}"),
                session_binding_id: format!("sbx_{index:032x}"),
                run_id: format!("run_{index:032x}"),
                worker_id: format!("wrk_{index:032x}"),
                provider: Some("p".repeat(300)),
                requested_model: Some("requested-model".to_string()),
                observed_model: None,
                requested_effort: Some("high".to_string()),
                observed_effort: None,
                worker_status: None,
                started_at_ms: None,
                finished_at_ms: None,
                duration_ms: None,
                outcome: None,
                acceptance: None,
            });
        }
        work.worker_executions.push(WorkspaceWorkerExecution {
            item_id: "blg_exec_cap".to_string(),
            execution_ref: "wbe_00000000000000000000000000000000".to_string(),
            approval_id: "apr_00000000000000000000000000000000".to_string(),
            task_id: "tsk_00000000000000000000000000000000".to_string(),
            session_binding_id: "sbx_00000000000000000000000000000000".to_string(),
            run_id: "run_00000000000000000000000000000000".to_string(),
            worker_id: "wrk_00000000000000000000000000000000".to_string(),
            provider: None,
            requested_model: None,
            observed_model: None,
            requested_effort: None,
            observed_effort: None,
            worker_status: None,
            started_at_ms: None,
            finished_at_ms: None,
            duration_ms: None,
            outcome: None,
            acceptance: None,
        });

        let normalized = work.normalized();
        assert_eq!(
            normalized.worker_executions.len(),
            MAX_WORKSPACE_CHAT_WORK_EXECUTIONS_PER_CHAT
        );
        assert_eq!(
            normalized.bounds.executions_omitted,
            41 - MAX_WORKSPACE_CHAT_WORK_EXECUTIONS_PER_CHAT
        );
        assert_eq!(
            normalized.worker_executions[0].execution_ref, "wbe_00000000000000000000000000000000",
            "the retained bound keeps the current/recent-first input order"
        );
        assert_eq!(
            normalized.worker_executions[0]
                .provider
                .as_deref()
                .map(str::len),
            Some(128),
            "metadata strings are bounded to 128 UTF-8 bytes"
        );
        let idempotent = normalized.normalized();
        assert_eq!(
            idempotent.worker_executions, normalized.worker_executions,
            "normalizing an already bounded projection must preserve the original metadata"
        );
        assert_eq!(
            idempotent.bounds.executions_omitted,
            normalized.bounds.executions_omitted
        );

        let target = normalized.worker_executions[0].clone();
        let mut enriched = normalized.clone();
        {
            let target_index = enriched
                .worker_executions
                .iter()
                .position(|execution| execution.execution_ref == target.execution_ref)
                .expect("target execution remains present");
            let entry = &mut enriched.worker_executions[target_index];
            entry.provider = None;
            entry.requested_model = None;
            entry.observed_model = None;
            entry.requested_effort = None;
            entry.observed_effort = None;
            entry.worker_status = None;
            entry.started_at_ms = None;
            entry.finished_at_ms = None;
            entry.duration_ms = None;
        }
        let observed = WorkspaceWorkerExecution {
            item_id: target.item_id.clone(),
            execution_ref: target.execution_ref.clone(),
            approval_id: target.approval_id.clone(),
            task_id: target.task_id.clone(),
            session_binding_id: target.session_binding_id.clone(),
            run_id: target.run_id.clone(),
            worker_id: target.worker_id.clone(),
            provider: Some("opencode-go".to_string()),
            requested_model: Some("deepseek-v4.1-flash".to_string()),
            observed_model: Some("deepseek-v4.1-flash".to_string()),
            requested_effort: Some("max".to_string()),
            observed_effort: None,
            worker_status: Some(WorkspaceWorkerExecutionStatus::Completed),
            started_at_ms: Some(1_000),
            finished_at_ms: Some(4_500),
            duration_ms: Some(3_500),
            outcome: target.outcome,
            acceptance: target.acceptance,
        };

        assert!(enriched.apply_worker_execution_metadata(&observed));
        let enriched_target = enriched
            .worker_executions
            .iter()
            .find(|execution| execution.execution_ref == target.execution_ref)
            .expect("enriched execution remains present");
        assert_eq!(enriched_target.provider.as_deref(), Some("opencode-go"));
        assert_eq!(
            enriched_target.worker_status,
            Some(WorkspaceWorkerExecutionStatus::Completed)
        );
        assert_eq!(enriched_target.duration_ms, Some(3_500));

        let before_replay = enriched.clone();
        let mut divergent = observed.clone();
        divergent.provider = Some("a-different-provider".to_string());
        divergent.observed_model = Some("a-different-model".to_string());
        divergent.duration_ms = Some(1);
        assert!(
            !enriched.apply_worker_execution_metadata(&divergent),
            "a replay that changes no missing field must not rewrite original terminal metadata"
        );
        assert_eq!(enriched.worker_executions, before_replay.worker_executions);

        let mut wrong_identity = observed.clone();
        wrong_identity.session_binding_id = "sbx_ffffffffffffffffffffffffffffffff".to_string();
        assert!(!enriched.apply_worker_execution_metadata(&wrong_identity));
        assert_eq!(
            enriched.worker_executions.len(),
            before_replay.worker_executions.len(),
            "an unavailable or wrong-identity observation never creates a new execution"
        );

        let legacy_payload = serde_json::json!({
            "identity": identity,
            "availability": "unavailable",
            "items": [],
            "events": [],
            "worker_presence": [],
            "bounds": {},
        });
        let legacy: WorkspaceChatWork =
            serde_json::from_value(legacy_payload).expect("old payload without execution fields");
        assert!(legacy.worker_executions.is_empty());
        assert_eq!(legacy.bounds.executions_omitted, 0);
    }

    #[test]
    fn workspace_snapshot_caps_total_worker_executions_at_128_with_truthful_omissions() {
        let mut chats = Vec::new();
        for chat_index in 0..5u32 {
            let binding_id = format!("bnd_exec_total_{chat_index}");
            let item_id = format!("blg_exec_total_{chat_index}");
            let identity = WorkspaceChatIdentity::new(
                "default",
                &binding_id,
                &format!("0196ed00-0000-7000-8000-00000000{chat_index:04}"),
                &format!("/home/dev/repos/exec-total-{chat_index}"),
            )
            .expect("total cap identity");
            let item = crate::backlog::BacklogItem {
                item_id: item_id.clone(),
                binding_id: binding_id.clone(),
                revision: 1,
                title: "Total execution cap".to_string(),
                acceptance_condition: "Metadata is bounded".to_string(),
                delivery_description: "Deliver bounded metadata".to_string(),
                kind: crate::backlog::BacklogItemKind::Worker,
                status: crate::backlog::BacklogStatus::Doing,
                blocked_reason: None,
                current_execution_ref: None,
                completion_note: None,
                completion_evidence: None,
                completed_at_ms: None,
                created_at_ms: 1,
                updated_at_ms: 1,
            };
            let executions = (0..MAX_WORKSPACE_CHAT_WORK_EXECUTIONS_PER_CHAT)
                .map(|execution_index| WorkspaceWorkerExecution {
                    item_id: item_id.clone(),
                    execution_ref: format!("wbe_{chat_index:04}{execution_index:028x}"),
                    approval_id: format!("apr_{chat_index:04}{execution_index:028x}"),
                    task_id: format!("tsk_{chat_index:04}{execution_index:028x}"),
                    session_binding_id: format!("sbx_{chat_index:04}{execution_index:028x}"),
                    run_id: format!("run_{chat_index:04}{execution_index:028x}"),
                    worker_id: format!("wrk_{chat_index:04}{execution_index:028x}"),
                    ..WorkspaceWorkerExecution::default()
                })
                .collect();
            chats.push(WorkspaceChatWork {
                identity,
                availability: WorkspaceChatWorkAvailability::Available,
                items: vec![item],
                worker_executions: executions,
                ..WorkspaceChatWork::default()
            });
        }
        let snapshot = WorkspaceSnapshot {
            schema_version: WORKSPACE_SNAPSHOT_SCHEMA_VERSION,
            generated_at_ms: 0,
            sampling_policy: WorkspaceSamplingPolicy::default(),
            observation: default_empty_observation_snapshot(),
            chats: Vec::new(),
            native_samples: Vec::new(),
            job_histories: Vec::new(),
            messages: WorkspaceMessagesWindow::default(),
            chat_work: chats,
            bounds: WorkspaceSnapshotBounds::default(),
        }
        .normalized();

        let retained: usize = snapshot
            .chat_work
            .iter()
            .map(|work| work.worker_executions.len())
            .sum();
        let omitted: usize = snapshot
            .chat_work
            .iter()
            .map(|work| work.bounds.executions_omitted)
            .sum();
        assert_eq!(retained, MAX_WORKSPACE_CHAT_WORK_EXECUTIONS_TOTAL);
        assert_eq!(
            omitted,
            5 * MAX_WORKSPACE_CHAT_WORK_EXECUTIONS_PER_CHAT
                - MAX_WORKSPACE_CHAT_WORK_EXECUTIONS_TOTAL
        );
    }

    fn base_workspace_execution_for_timing() -> WorkspaceWorkerExecution {
        WorkspaceWorkerExecution {
            item_id: "blg_timing".to_string(),
            execution_ref: "wbe_00000000000000000000000000000001".to_string(),
            approval_id: "apr_00000000000000000000000000000001".to_string(),
            task_id: "tsk_00000000000000000000000000000001".to_string(),
            session_binding_id: "sbx_00000000000000000000000000000001".to_string(),
            run_id: "run_00000000000000000000000000000001".to_string(),
            worker_id: "wrk_00000000000000000000000000000001".to_string(),
            ..WorkspaceWorkerExecution::default()
        }
    }

    #[test]
    fn workspace_worker_execution_rejects_negative_and_unchecked_timing_without_panicking() {
        let mut minimum = base_workspace_execution_for_timing();
        minimum.started_at_ms = Some(i64::MIN);
        minimum.finished_at_ms = Some(0);
        let normalized = minimum.normalized_safe().expect("valid identity");
        assert_eq!(normalized.started_at_ms, None);
        assert_eq!(normalized.finished_at_ms, None);
        assert_eq!(normalized.duration_ms, None);

        let mut extreme = base_workspace_execution_for_timing();
        extreme.started_at_ms = Some(i64::MIN);
        extreme.finished_at_ms = Some(i64::MAX);
        let normalized = extreme.normalized_safe().expect("valid identity");
        assert_eq!(normalized.started_at_ms, None);
        assert_eq!(normalized.finished_at_ms, Some(i64::MAX));
        assert_eq!(normalized.duration_ms, None);

        let mut reversed_extreme = base_workspace_execution_for_timing();
        reversed_extreme.started_at_ms = Some(i64::MAX);
        reversed_extreme.finished_at_ms = Some(i64::MIN);
        let normalized = reversed_extreme.normalized_safe().expect("valid identity");
        assert_eq!(normalized.started_at_ms, Some(i64::MAX));
        assert_eq!(normalized.finished_at_ms, None);
        assert_eq!(normalized.duration_ms, None);

        let mut negative_start = base_workspace_execution_for_timing();
        negative_start.started_at_ms = Some(-1);
        negative_start.finished_at_ms = Some(5);
        let normalized = negative_start.normalized_safe().expect("valid identity");
        assert_eq!(normalized.started_at_ms, None);
        assert_eq!(normalized.finished_at_ms, Some(5));
        assert_eq!(normalized.duration_ms, None);

        let mut reversed = base_workspace_execution_for_timing();
        reversed.started_at_ms = Some(10);
        reversed.finished_at_ms = Some(5);
        let normalized = reversed.normalized_safe().expect("valid identity");
        assert_eq!(normalized.started_at_ms, None);
        assert_eq!(normalized.finished_at_ms, None);
        assert_eq!(normalized.duration_ms, None);

        let mut absent = base_workspace_execution_for_timing();
        absent.duration_ms = Some(777);
        let normalized = absent.normalized_safe().expect("valid identity");
        assert_eq!(normalized.started_at_ms, None);
        assert_eq!(normalized.finished_at_ms, None);
        assert_eq!(
            normalized.duration_ms,
            Some(777),
            "measured terminal duration is preserved independently of timestamps"
        );

        let mut measured = base_workspace_execution_for_timing();
        measured.started_at_ms = Some(2_000);
        measured.finished_at_ms = Some(1_500);
        measured.duration_ms = Some(321);
        let normalized = measured.normalized_safe().expect("valid identity");
        assert_eq!(normalized.duration_ms, Some(321));

        let mut normal = base_workspace_execution_for_timing();
        normal.started_at_ms = Some(1_000);
        normal.finished_at_ms = Some(4_500);
        let normalized = normal.normalized_safe().expect("valid identity");
        assert_eq!(normalized.started_at_ms, Some(1_000));
        assert_eq!(normalized.finished_at_ms, Some(4_500));
        assert_eq!(normalized.duration_ms, Some(3_500));
    }

    #[test]
    fn workspace_worker_execution_bounds_nullable_strings_to_128_utf8_bytes() {
        let mut execution = base_workspace_execution_for_timing();
        execution.provider = Some("é".repeat(100));
        execution.requested_model = Some(format!("{}é", "a".repeat(127)));
        execution.observed_model = Some("x".repeat(300));
        execution.requested_effort = Some("  max\n ".to_string());
        execution.observed_effort = Some("sk-secret-effort".to_string());
        let normalized = execution.normalized_safe().expect("valid identity");

        let provider = normalized.provider.expect("provider preserved");
        assert_eq!(provider, "é".repeat(64));
        assert_eq!(provider.len(), 128);
        assert!(provider.is_char_boundary(provider.len()));

        let requested_model = normalized.requested_model.expect("model preserved");
        assert_eq!(requested_model, "a".repeat(127));
        assert!(requested_model.len() <= crate::MAX_LABEL_LEN);

        let observed_model = normalized.observed_model.expect("model preserved");
        assert_eq!(observed_model.len(), 128);

        assert_eq!(normalized.requested_effort.as_deref(), Some("max"));
        assert_eq!(
            normalized.observed_effort, None,
            "secret-like nullable telemetry must not be kept"
        );

        let mut empty = base_workspace_execution_for_timing();
        empty.provider = Some("   \n\t ".to_string());
        let normalized = empty.normalized_safe().expect("valid identity");
        assert_eq!(normalized.provider, None);
    }

    #[test]
    fn workspace_worker_execution_running_metadata_never_creates_presence_or_liveness() {
        let identity = WorkspaceChatIdentity::new(
            "default",
            "bnd_running_metadata",
            "0196ed00-0000-7000-8000-0000000000f4",
            "/home/dev/repos/running-metadata",
        )
        .expect("identity");
        let item = crate::backlog::BacklogItem {
            item_id: "blg_running_metadata".to_string(),
            binding_id: identity.binding_id.clone(),
            revision: 2,
            title: "Running attempt".to_string(),
            acceptance_condition: "The attempt is checked".to_string(),
            delivery_description: "Deliver the running attempt".to_string(),
            kind: crate::backlog::BacklogItemKind::Worker,
            status: crate::backlog::BacklogStatus::Doing,
            blocked_reason: None,
            current_execution_ref: Some("wbe_0000000000000000000000000000000e".to_string()),
            completion_note: None,
            completion_evidence: None,
            completed_at_ms: None,
            created_at_ms: 1,
            updated_at_ms: 2,
        };
        let mut work = WorkspaceChatWork {
            identity,
            availability: WorkspaceChatWorkAvailability::Available,
            items: vec![item],
            worker_executions: vec![WorkspaceWorkerExecution {
                item_id: "blg_running_metadata".to_string(),
                execution_ref: "wbe_0000000000000000000000000000000e".to_string(),
                approval_id: "apr_running_metadata".to_string(),
                task_id: "tsk_running_metadata".to_string(),
                session_binding_id: "sbx_running_metadata".to_string(),
                run_id: "run_running_metadata".to_string(),
                worker_id: "wrk_running_metadata".to_string(),
                ..WorkspaceWorkerExecution::default()
            }],
            ..WorkspaceChatWork::default()
        };
        let observed = WorkspaceWorkerExecution {
            worker_status: Some(WorkspaceWorkerExecutionStatus::Running),
            started_at_ms: Some(1_000),
            ..work.worker_executions[0].clone()
        };

        assert!(work.apply_worker_execution_metadata(&observed));
        assert_eq!(
            work.worker_executions[0].worker_status,
            Some(WorkspaceWorkerExecutionStatus::Running)
        );
        assert_eq!(work.worker_executions[0].started_at_ms, Some(1_000));
        assert!(
            work.worker_presence.is_empty(),
            "a running runtime record is metadata, never a presence sample"
        );

        let normalized = work.normalized();
        assert_eq!(normalized.worker_executions.len(), 1);
        assert!(normalized.worker_presence.is_empty());
        assert!(
            !work.apply_worker_execution_metadata(&observed),
            "a duplicate observation never rewrites the retained attempt"
        );
        assert_eq!(work.worker_executions.len(), 1);
    }

    #[test]
    fn read_core_state_readonly_keeps_retained_done_worker_reference_without_history() {
        let dir = ScopedPrivateDir::new("done-worker-without-history");
        let db_path = dir.path.join("state.db");
        let thread = "0196ed00-0000-7000-8000-0000000000f1";
        let result_digest = "7".repeat(64);
        let delivery_digest = "8".repeat(64);

        let mut core = crate::Core::open(&db_path).expect("open Core");
        let binding = core
            .create_binding(thread, "Done without history")
            .expect("create binding");
        let item = core
            .create_backlog_item(
                &binding.binding_id,
                "create-done-no-history",
                crate::backlog::NewBacklogItem {
                    title: "Ship the done item".to_string(),
                    acceptance_condition: "The done item is checked".to_string(),
                    delivery_description: "Deliver the done item".to_string(),
                    kind: crate::backlog::BacklogItemKind::Worker,
                },
                1_000,
            )
            .expect("create Worker item");
        let reserved = core
            .reserve_worker_backlog_execution_operator_attested(
                &binding.binding_id,
                "reserve-done-no-history",
                &item.item_id,
                1,
                crate::backlog_worker::WorkerBacklogAuthority {
                    approval_id: "apr_done_no_history".to_string(),
                    subject_digest: "a".repeat(64),
                    task_id: "tsk_done_no_history".to_string(),
                    task_digest: "b".repeat(64),
                },
                1_010,
            )
            .expect("reserve Worker execution");
        core.attach_worker_backlog_dispatch_receipt_operator_attested(
            &binding.binding_id,
            "attach-done-no-history",
            &item.item_id,
            &reserved.execution_ref,
            2,
            crate::backlog_worker::WorkerBacklogDispatchReceipt {
                session_binding_id: "sbx_done_no_history".to_string(),
                run_id: "run_done_no_history".to_string(),
                worker_id: "wrk_done_no_history".to_string(),
                profile_id: "profile_done_no_history".to_string(),
                execution_binding_digest: None,
            },
            1_020,
        )
        .expect("attach dispatch receipt");
        core.record_worker_backlog_outcome_operator_attested(
            &binding.binding_id,
            "outcome-done-no-history",
            &item.item_id,
            &reserved.execution_ref,
            3,
            crate::backlog_worker::WorkerBacklogOutcomeReport {
                outcome: crate::backlog_worker::WorkerBacklogOutcome::Success,
                note: "Verified success".to_string(),
                result_digest: Some(result_digest.clone()),
            },
            1_030,
        )
        .expect("record outcome");
        core.complete_worker_backlog_item_operator_attested(
            &binding.binding_id,
            "complete-done-no-history",
            &item.item_id,
            4,
            crate::backlog_worker::WorkerBacklogCompletion {
                execution_ref: reserved.execution_ref.clone(),
                result_digest,
                acceptance_note: "Accepted".to_string(),
                acceptance_evidence: "Checked the delivered artifact".to_string(),
                delivery_digest,
            },
            1_040,
        )
        .expect("complete Worker item");
        drop(core);

        {
            let conn = rusqlite::Connection::open(&db_path).expect("open raw sqlite");
            conn.execute(
                "DELETE FROM backlog_history WHERE binding_id = ?1",
                [&binding.binding_id],
            )
            .expect("simulate trimmed history");
        }

        let snapshot = read_core_state_readonly(&db_path).expect("read retained Done execution");
        assert!(snapshot.backlog_history.is_empty());
        assert_eq!(snapshot.backlog_items.len(), 1);
        assert_eq!(
            snapshot.backlog_items[0].status,
            crate::backlog::BacklogStatus::Done
        );
        assert_eq!(snapshot.backlog_worker_executions.len(), 1);
        assert_eq!(
            snapshot.backlog_worker_executions[0].execution_ref,
            reserved.execution_ref
        );

        let identity = WorkspaceChatIdentity::new(
            "default",
            &binding.binding_id,
            thread,
            "/home/dev/repos/done-no-history",
        )
        .expect("identity");
        let work = project_workspace_chat_work(&identity, &[snapshot]);
        assert_eq!(work.items.len(), 1);
        assert_eq!(work.worker_executions.len(), 1);
        assert_eq!(
            work.worker_executions[0].execution_ref,
            reserved.execution_ref
        );
        assert_eq!(
            work.worker_executions[0].acceptance,
            Some(WorkspaceWorkerExecutionAcceptance::Accepted)
        );
    }

    #[test]
    fn project_workspace_chat_work_rejects_conflicting_execution_identities() {
        let thread = "0196ed00-0000-7000-8000-0000000000f2";
        let identity = WorkspaceChatIdentity::new(
            "default",
            "bnd_conflicting_execution",
            thread,
            "/home/dev/repos/conflicting-execution",
        )
        .expect("identity");
        let item = crate::backlog::BacklogItem {
            item_id: "blg_conflicting_execution".to_string(),
            binding_id: identity.binding_id.clone(),
            revision: 2,
            title: "Conflicting execution".to_string(),
            acceptance_condition: "The execution identity is exact".to_string(),
            delivery_description: "Deliver one exact execution".to_string(),
            kind: crate::backlog::BacklogItemKind::Worker,
            status: crate::backlog::BacklogStatus::Doing,
            blocked_reason: None,
            current_execution_ref: Some("wbe_0000000000000000000000000000000c".to_string()),
            completion_note: None,
            completion_evidence: None,
            completed_at_ms: None,
            created_at_ms: 1,
            updated_at_ms: 2,
        };
        let execution = crate::backlog_worker::WorkerBacklogExecution {
            execution_ref: "wbe_0000000000000000000000000000000c".to_string(),
            binding_id: identity.binding_id.clone(),
            item_id: item.item_id.clone(),
            authority: crate::backlog_worker::WorkerBacklogAuthority {
                approval_id: "apr_conflicting_execution".to_string(),
                subject_digest: "a".repeat(64),
                task_id: "tsk_conflicting_execution".to_string(),
                task_digest: "b".repeat(64),
            },
            acceptance_condition_digest: "c".repeat(64),
            delivery_description_digest: "d".repeat(64),
            reservation_revision: 2,
            reserved_at_ms: 1_000,
            dispatch_receipt: Some(crate::backlog_worker::WorkerBacklogDispatchReceipt {
                session_binding_id: "sbx_conflicting_execution".to_string(),
                run_id: "run_conflicting_execution".to_string(),
                worker_id: "wrk_conflicting_execution".to_string(),
                profile_id: "profile_conflicting_execution".to_string(),
                execution_binding_digest: None,
            }),
            attached_at_ms: Some(1_010),
            outcome: None,
            completion: None,
            acceptance_rejection: None,
        };
        let mut conflicting = execution.clone();
        conflicting.dispatch_receipt = Some(crate::backlog_worker::WorkerBacklogDispatchReceipt {
            session_binding_id: "sbx_conflicting_execution".to_string(),
            run_id: "run_conflicting_execution_other".to_string(),
            worker_id: "wrk_conflicting_execution".to_string(),
            profile_id: "profile_conflicting_execution".to_string(),
            execution_binding_digest: None,
        });
        let state = ReadonlyCoreStateSnapshot {
            bindings: vec![ReadonlyBindingRecord {
                binding_id: identity.binding_id.clone(),
                thread_uuid: thread.to_string(),
                label: "Conflicting execution chat".to_string(),
                delivered_seq: 0,
                acked_seq: 0,
            }],
            backlog_available: true,
            backlog_items: vec![item],
            backlog_worker_executions: vec![execution, conflicting],
            backlog_binding_counts: vec![ReadonlyBacklogBindingCounts {
                binding_id: identity.binding_id.clone(),
                item_count: 1,
                status_counts: None,
                history_count: 0,
                current_worker_execution_count: 1,
                worker_execution_count: 2,
            }],
            ..ReadonlyCoreStateSnapshot::default()
        };

        let work = project_workspace_chat_work(&identity, &[state]);
        assert!(
            work.worker_executions.is_empty(),
            "conflicting execution identities must never be projected as one attempt"
        );
        assert!(
            work.bounds.executions_omitted >= 2,
            "both conflicting observations must remain truthfully omitted"
        );
    }

    #[test]
    fn project_workspace_chat_work_preserves_history_outside_the_item_window_with_exact_outcome() {
        let thread = "0196ed00-0000-7000-8000-0000000000f3";
        let identity = WorkspaceChatIdentity::new(
            "default",
            "bnd_history_outside",
            thread,
            "/home/dev/repos/history-outside",
        )
        .expect("identity");
        let retained_item = crate::backlog::BacklogItem {
            item_id: "blg_newer_item".to_string(),
            binding_id: identity.binding_id.clone(),
            revision: 1,
            title: "Newer retained item".to_string(),
            acceptance_condition: "The newer item is retained".to_string(),
            delivery_description: "Deliver the newer item".to_string(),
            kind: crate::backlog::BacklogItemKind::Coworker,
            status: crate::backlog::BacklogStatus::Todo,
            blocked_reason: None,
            current_execution_ref: None,
            completion_note: None,
            completion_evidence: None,
            completed_at_ms: None,
            created_at_ms: 2_000,
            updated_at_ms: 2_000,
        };
        let historical_item = crate::backlog::BacklogItem {
            item_id: "blg_older_item".to_string(),
            binding_id: identity.binding_id.clone(),
            revision: 2,
            title: "Older historical item".to_string(),
            acceptance_condition: "The older item is checked".to_string(),
            delivery_description: "Deliver the older item".to_string(),
            kind: crate::backlog::BacklogItemKind::Worker,
            status: crate::backlog::BacklogStatus::Doing,
            blocked_reason: None,
            current_execution_ref: Some("wbe_0000000000000000000000000000000d".to_string()),
            completion_note: None,
            completion_evidence: None,
            completed_at_ms: None,
            created_at_ms: 1_000,
            updated_at_ms: 1_500,
        };
        let execution = crate::backlog_worker::WorkerBacklogExecution {
            execution_ref: "wbe_0000000000000000000000000000000d".to_string(),
            binding_id: identity.binding_id.clone(),
            item_id: historical_item.item_id.clone(),
            authority: crate::backlog_worker::WorkerBacklogAuthority {
                approval_id: "apr_history_outside".to_string(),
                subject_digest: "a".repeat(64),
                task_id: "tsk_history_outside".to_string(),
                task_digest: "b".repeat(64),
            },
            acceptance_condition_digest: "c".repeat(64),
            delivery_description_digest: "d".repeat(64),
            reservation_revision: 1,
            reserved_at_ms: 1_100,
            dispatch_receipt: Some(crate::backlog_worker::WorkerBacklogDispatchReceipt {
                session_binding_id: "sbx_history_outside".to_string(),
                run_id: "run_history_outside".to_string(),
                worker_id: "wrk_history_outside".to_string(),
                profile_id: "profile_history_outside".to_string(),
                execution_binding_digest: None,
            }),
            attached_at_ms: Some(1_110),
            outcome: Some(crate::backlog_worker::WorkerBacklogRecordedOutcome {
                outcome: crate::backlog_worker::WorkerBacklogOutcome::Success,
                note: "Preserved historical outcome".to_string(),
                result_digest: Some("e".repeat(64)),
                recorded_at_ms: 1_500,
            }),
            completion: None,
            acceptance_rejection: None,
        };
        let state = ReadonlyCoreStateSnapshot {
            bindings: vec![ReadonlyBindingRecord {
                binding_id: identity.binding_id.clone(),
                thread_uuid: thread.to_string(),
                label: "History outside window chat".to_string(),
                delivered_seq: 0,
                acked_seq: 0,
            }],
            backlog_available: true,
            backlog_items: vec![retained_item],
            backlog_history: vec![ReadonlyBacklogHistoryRecord {
                binding_id: identity.binding_id.clone(),
                item_id: historical_item.item_id.clone(),
                revision: historical_item.revision,
                action: "worker_outcome_recorded".to_string(),
                item: historical_item,
                recorded_at_ms: 1_500,
                sequence: 7,
            }],
            backlog_worker_executions: vec![execution],
            backlog_binding_counts: vec![ReadonlyBacklogBindingCounts {
                binding_id: identity.binding_id.clone(),
                item_count: 2,
                status_counts: None,
                history_count: 1,
                current_worker_execution_count: 1,
                worker_execution_count: 1,
            }],
            ..ReadonlyCoreStateSnapshot::default()
        };

        let work = project_workspace_chat_work(&identity, &[state]);
        assert_eq!(work.items.len(), 1, "only the retained item is projected");
        assert_eq!(work.items[0].item_id, "blg_newer_item");
        assert_eq!(work.events.len(), 1);
        assert_eq!(work.events[0].item_id, "blg_older_item");
        assert_eq!(work.events[0].action, "worker_outcome_recorded");
        assert_eq!(work.events[0].recorded_at_ms, 1_500);
        assert_eq!(
            work.events[0].outcome,
            Some(crate::backlog_worker::WorkerBacklogOutcome::Success)
        );
        assert_eq!(
            work.events[0].note.as_deref(),
            Some("Preserved historical outcome")
        );
    }

    #[test]
    fn read_core_state_readonly_legacy_without_backlog_tables_is_safe_and_unavailable() {
        let dir = ScopedPrivateDir::new("core-legacy-no-backlog");
        let db_path = dir.path.join("state.db");
        let valid_uuid = "0196ed00-0000-7000-8000-0000000000c1";
        {
            let mut core = crate::Core::open(&db_path).expect("open Core");
            core.create_binding(valid_uuid, "Legacy Chat")
                .expect("create binding");
        }
        {
            let conn = rusqlite::Connection::open(&db_path).expect("open raw sqlite");
            conn.execute_batch(
                "PRAGMA foreign_keys = OFF;
                 DROP TABLE backlog_worker_acceptance_rejections;
                 DROP TABLE backlog_worker_executions;
                 DROP TABLE backlog_history;
                 DROP TABLE backlog_command_dedup;
                 DROP TABLE backlog_items;",
            )
            .expect("drop additive backlog tables");
        }

        let snapshot =
            read_core_state_readonly(&db_path).expect("legacy database remains readable");
        assert_eq!(snapshot.bindings.len(), 1);
        assert!(!snapshot.backlog_available);
        assert!(snapshot.backlog_items.is_empty());
        assert!(snapshot.backlog_history.is_empty());
        assert!(snapshot.backlog_worker_executions.is_empty());
        assert!(snapshot.backlog_binding_counts.is_empty());

        let identity = WorkspaceChatIdentity::new(
            "default",
            "bnd_legacy_chat",
            valid_uuid,
            "/home/dev/repos/legacy",
        )
        .expect("legacy identity");
        let work = project_workspace_chat_work(&identity, &[snapshot]);
        assert_eq!(
            work.availability,
            WorkspaceChatWorkAvailability::Unavailable,
            "legacy missing tables never infer backlog work"
        );
        assert!(work.items.is_empty());
        assert!(work.events.is_empty());
    }

    #[test]
    fn read_core_state_readonly_preserves_optional_worker_acceptance_rejection() {
        let dir = ScopedPrivateDir::new("core-backlog-rejection");
        let db_path = dir.path.join("state.db");
        let thread = "0196ed00-0000-7000-8000-0000000000d1";
        let result_digest = "1".repeat(64);
        let delivery_digest = "2".repeat(64);

        let mut core = crate::Core::open(&db_path).expect("open Core");
        let binding = core
            .create_binding(thread, "Rejected Chat")
            .expect("binding");
        let item = core
            .create_backlog_item(
                &binding.binding_id,
                "create-rejected-item",
                crate::backlog::NewBacklogItem {
                    title: "Rejected delivery".to_string(),
                    acceptance_condition: "The delivery is accepted".to_string(),
                    delivery_description: "Deliver the rejected artifact".to_string(),
                    kind: crate::backlog::BacklogItemKind::Worker,
                },
                2_000,
            )
            .expect("create Worker item");
        let reserved = core
            .reserve_worker_backlog_execution_operator_attested(
                &binding.binding_id,
                "reserve-rejected-item",
                &item.item_id,
                1,
                crate::backlog_worker::WorkerBacklogAuthority {
                    approval_id: "apr_rejected".to_string(),
                    subject_digest: "a".repeat(64),
                    task_id: "tsk_rejected".to_string(),
                    task_digest: "b".repeat(64),
                },
                2_010,
            )
            .expect("reserve Worker execution");
        core.attach_worker_backlog_dispatch_receipt_operator_attested(
            &binding.binding_id,
            "attach-rejected-item",
            &item.item_id,
            &reserved.execution_ref,
            2,
            crate::backlog_worker::WorkerBacklogDispatchReceipt {
                session_binding_id: "sbx_rejected".to_string(),
                run_id: "run_rejected".to_string(),
                worker_id: "wrk_rejected".to_string(),
                profile_id: "profile_rejected".to_string(),
                execution_binding_digest: Some("c".repeat(64)),
            },
            2_020,
        )
        .expect("attach receipt");
        core.record_worker_backlog_outcome_operator_attested(
            &binding.binding_id,
            "outcome-rejected-item",
            &item.item_id,
            &reserved.execution_ref,
            3,
            crate::backlog_worker::WorkerBacklogOutcomeReport {
                outcome: crate::backlog_worker::WorkerBacklogOutcome::Success,
                note: "Technical execution succeeded".to_string(),
                result_digest: Some(result_digest.clone()),
            },
            2_030,
        )
        .expect("record success");
        core.reject_worker_backlog_acceptance_operator_attested(
            &binding.binding_id,
            "reject-acceptance",
            &item.item_id,
            4,
            crate::backlog_worker::WorkerBacklogAcceptanceRejection {
                execution_ref: reserved.execution_ref.clone(),
                result_digest,
                delivery_digest,
                reason: "The delivery did not meet acceptance".to_string(),
                evidence: "Checked the actual artifact against acceptance".to_string(),
            },
            2_040,
        )
        .expect("reject acceptance");
        drop(core);

        let snapshot = read_core_state_readonly(&db_path).expect("read rejection projection");
        let execution = snapshot
            .backlog_worker_executions
            .iter()
            .find(|execution| execution.execution_ref == reserved.execution_ref)
            .expect("execution row");
        let rejection = execution
            .acceptance_rejection
            .as_ref()
            .expect("optional rejection record");
        assert_eq!(rejection.reason, "The delivery did not meet acceptance");
        assert!(execution.completion.is_none());

        let identity = WorkspaceChatIdentity::new(
            "default",
            &binding.binding_id,
            thread,
            "/home/dev/repos/rejected",
        )
        .expect("identity");
        let work = project_workspace_chat_work(&identity, &[snapshot]);
        assert_eq!(work.items[0].status, crate::backlog::BacklogStatus::Blocked);
        let outcome_event = work
            .events
            .iter()
            .find(|event| event.action == "worker_outcome_recorded")
            .expect("outcome event");
        assert_eq!(
            outcome_event.outcome,
            Some(crate::backlog_worker::WorkerBacklogOutcome::Success),
            "the immutable technical outcome is not rewritten by acceptance rejection"
        );
        let blocked_event = work
            .events
            .iter()
            .find(|event| event.action == "blocked")
            .expect("blocked event");
        assert_eq!(
            blocked_event.note.as_deref(),
            Some("worker acceptance rejected: The delivery did not meet acceptance")
        );
    }

    #[test]
    fn read_core_state_readonly_missing_dir_or_db_returns_empty_without_creating_files() {
        let dir = ScopedPrivateDir::new("missing-db");
        let missing_parent_db = dir.path.join("nonexistent-subdir").join("state.db");
        let snap1 = read_core_state_readonly(&missing_parent_db)
            .expect("missing parent dir should return empty snapshot");
        assert_eq!(snap1, ReadonlyCoreStateSnapshot::default());
        assert!(!dir.path.join("nonexistent-subdir").exists());

        let missing_db = dir.path.join("state.db");
        let snap2 = read_core_state_readonly(&missing_db)
            .expect("missing database file should return empty snapshot");
        assert_eq!(snap2, ReadonlyCoreStateSnapshot::default());
        assert!(list_dir_names(&dir.path).is_empty());
    }

    #[test]
    fn read_core_state_readonly_reads_live_wal_and_closed_core_db_without_mutating_files_or_metadata(
    ) {
        let dir = ScopedPrivateDir::new("core-live-wal");
        let db_path = dir.path.join("state.db");
        let wal_path = dir.path.join("state.db-wal");
        let shm_path = dir.path.join("state.db-shm");
        let valid_uuid = "0196ed00-0000-7000-8000-000000000042";

        let mut core = crate::Core::open(&db_path).expect("open Core");
        let binding = core
            .create_binding(valid_uuid, "Primary Thread")
            .expect("create binding");
        let worker = core
            .execute(
                &binding.binding_id,
                crate::Command::StartWorker {
                    command_key: "seed_worker".to_string(),
                    profile_id: "profile_main".to_string(),
                    profile_digest: "a".repeat(64),
                    provider: "antigravity".to_string(),
                    requested_model: "gemini-4-argon-high".to_string(),
                    requested_effort: "high".to_string(),
                    base_commit: "a".repeat(40),
                    execution_binding: None,
                    instruction: "Implement test coverage".to_string(),
                    now_ms: 1_700_000_000_000,
                },
            )
            .expect("queue worker")
            .into_worker()
            .expect("worker output");
        let pulled = core
            .execute(
                &binding.binding_id,
                crate::Command::PullEvents {
                    after_seq: None,
                    limit: 20,
                    now_ms: 1_700_000_000_001,
                },
            )
            .expect("pull events")
            .into_event_batch()
            .expect("batch output");
        assert!(!pulled.batch_id.is_empty());

        // Perform a read on `core` so the WAL-index read mark in `-shm` already reflects the
        // latest WAL frame before taking the pre-read file fingerprint.
        let bindings = core.list_bindings().expect("list bindings");
        assert_eq!(bindings.len(), 1);
        assert!(
            wal_path.exists(),
            "live WAL file should exist while Core is open"
        );

        let dir_entries_before_live = list_dir_names(&dir.path);
        let db_before_live = capture_file_fingerprint(&db_path);
        let wal_before_live = capture_file_fingerprint(&wal_path);
        let shm_before_live = capture_file_fingerprint(&shm_path);

        let snap_live =
            read_core_state_readonly(&db_path).expect("read_core_state_readonly with live WAL");
        assert_eq!(snap_live.bindings.len(), 1);
        assert_eq!(snap_live.bindings[0].binding_id, binding.binding_id);
        assert_eq!(snap_live.bindings[0].thread_uuid, valid_uuid);
        assert_eq!(snap_live.runs.len(), 1);
        assert_eq!(snap_live.runs[0].run_id, worker.run_id);
        assert_eq!(snap_live.workers.len(), 1);
        assert_eq!(snap_live.workers[0].worker_id, worker.worker_id);
        assert!(snap_live.workers[0].to_worker_snapshot().is_some());
        assert!(!snap_live.events.is_empty());
        assert_eq!(snap_live.event_batches.len(), 1);
        assert_eq!(snap_live.wakeups.len(), 1);
        assert_eq!(snap_live.wakeups[0].binding_id, binding.binding_id);

        assert_eq!(list_dir_names(&dir.path), dir_entries_before_live);
        assert_eq!(capture_file_fingerprint(&db_path), db_before_live);
        assert_eq!(capture_file_fingerprint(&wal_path), wal_before_live);
        assert_eq!(capture_file_fingerprint(&shm_path), shm_before_live);

        // Close Core and verify reading the closed database also causes zero file or metadata changes.
        drop(core);

        let dir_entries_before_closed = list_dir_names(&dir.path);
        let db_before_closed = capture_file_fingerprint(&db_path);
        let wal_before_closed = capture_file_fingerprint(&wal_path);
        let shm_before_closed = capture_file_fingerprint(&shm_path);
        assert!(
            !wal_before_closed.exists && !shm_before_closed.exists,
            "WAL and SHM sidecars must be absent after Core drop"
        );

        let snap_closed =
            read_core_state_readonly(&db_path).expect("read_core_state_readonly after Core drop");
        assert_eq!(snap_closed, snap_live);
        assert_eq!(list_dir_names(&dir.path), dir_entries_before_closed);
        assert_eq!(capture_file_fingerprint(&db_path), db_before_closed);
        assert_eq!(capture_file_fingerprint(&wal_path), wal_before_closed);
        assert_eq!(capture_file_fingerprint(&shm_path), shm_before_closed);
        assert!(
            !wal_path.exists() && !shm_path.exists(),
            "WAL and SHM sidecars must remain absent after read_core_state_readonly"
        );
    }

    #[test]
    fn read_core_state_readonly_escapes_reserved_uri_characters_and_rejects_partial_sidecars() {
        let dir = ScopedPrivateDir::new("core-uri-and-sidecars");
        let reserved_subdir = dir.path.join("sub dir %25 ? # & = + ~");
        fs::create_dir(&reserved_subdir).expect("create reserved subdir");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&reserved_subdir, fs::Permissions::from_mode(0o700))
                .expect("chmod 0700 reserved subdir");
        }

        let db_path = reserved_subdir.join("state.db");
        let wal_path = reserved_subdir.join("state.db-wal");
        let shm_path = reserved_subdir.join("state.db-shm");
        let valid_uuid = "0196ed00-0000-7000-8000-000000000077";

        let uri = build_sqlite_readonly_immutable_uri(&db_path).expect("build escaped URI");
        assert!(uri.starts_with("file:///"));
        assert!(uri.ends_with(
            "/sub%20dir%20%2525%20%3F%20%23%20%26%20%3D%20%2B%20~/state.db?mode=ro&immutable=1"
        ));

        let mut core = crate::Core::open(&db_path).expect("open Core in reserved subdir");
        let binding = core
            .create_binding(valid_uuid, "Reserved URI Thread")
            .expect("create binding");
        drop(core);

        let dir_entries_before = list_dir_names(&reserved_subdir);
        let db_before = capture_file_fingerprint(&db_path);
        assert!(!wal_path.exists() && !shm_path.exists());

        let snap = read_core_state_readonly(&db_path)
            .expect("read_core_state_readonly on closed DB with reserved URI chars");
        assert_eq!(snap.bindings.len(), 1);
        assert_eq!(snap.bindings[0].binding_id, binding.binding_id);
        assert_eq!(list_dir_names(&reserved_subdir), dir_entries_before);
        assert_eq!(capture_file_fingerprint(&db_path), db_before);
        assert!(!wal_path.exists() && !shm_path.exists());

        // Exactly one sidecar present must fail closed without creating the missing sidecar.
        fs::write(&wal_path, b"").expect("create lone wal sidecar");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&wal_path, fs::Permissions::from_mode(0o600))
                .expect("chmod 0600 lone wal");
        }
        assert!(
            read_core_state_readonly(&db_path).is_err(),
            "lone -wal sidecar without -shm must fail closed"
        );
        assert!(!shm_path.exists(), "must not create missing -shm sidecar");
        fs::remove_file(&wal_path).expect("remove lone wal");

        fs::write(&shm_path, b"").expect("create lone shm sidecar");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&shm_path, fs::Permissions::from_mode(0o600))
                .expect("chmod 0600 lone shm");
        }
        assert!(
            read_core_state_readonly(&db_path).is_err(),
            "lone -shm sidecar without -wal must fail closed"
        );
        assert!(!wal_path.exists(), "must not create missing -wal sidecar");
        fs::remove_file(&shm_path).expect("remove lone shm");
    }

    #[test]
    fn read_core_state_readonly_validates_schema_version_and_propagates_prepare_query_row_and_conversion_errors(
    ) {
        let dir = ScopedPrivateDir::new("core-schema-and-errors");
        let db_path = dir.path.join("state.db");
        let valid_uuid = "0196ed00-0000-7000-8000-000000000099";

        // 1. Database without schema_meta must fail rather than returning an empty snapshot.
        {
            let conn = rusqlite::Connection::open(&db_path).expect("open raw sqlite");
            conn.execute_batch("CREATE TABLE dummy (id INTEGER PRIMARY KEY);")
                .expect("create dummy");
        }
        assert!(
            read_core_state_readonly(&db_path).is_err(),
            "missing schema_meta table must fail"
        );
        let _ = fs::remove_file(&db_path);

        // 2. Seed a real Core database.
        {
            let mut core = crate::Core::open(&db_path).expect("open Core");
            let binding = core
                .create_binding(valid_uuid, "Error Test")
                .expect("create binding");
            core.execute(
                &binding.binding_id,
                crate::Command::StartWorker {
                    command_key: "seed_error_worker".to_string(),
                    profile_id: "profile_1".to_string(),
                    profile_digest: "b".repeat(64),
                    provider: "antigravity".to_string(),
                    requested_model: "gemini-4-argon-high".to_string(),
                    requested_effort: "high".to_string(),
                    base_commit: "b".repeat(40),
                    execution_binding: None,
                    instruction: "Check error propagation".to_string(),
                    now_ms: 1_700_000_000_000,
                },
            )
            .expect("queue worker");
        }

        // 3. Stale or future schema_meta.version must be rejected before querying domain tables.
        for bad_version in [
            0_i64,
            i64::from(crate::SCHEMA_VERSION) - 1,
            i64::from(crate::SCHEMA_VERSION) + 1,
            99,
        ] {
            let conn = rusqlite::Connection::open(&db_path).expect("open rw");
            conn.execute(
                "UPDATE schema_meta SET version = ?1 WHERE id = 1",
                [bad_version],
            )
            .expect("set bad schema version");
            drop(conn);

            let err = read_core_state_readonly(&db_path)
                .expect_err("mismatched schema_meta.version must fail");
            assert!(
                err.to_string().contains("schema_meta"),
                "error should mention schema_meta: {err}"
            );
        }
        {
            let conn = rusqlite::Connection::open(&db_path).expect("open rw");
            conn.execute(
                "UPDATE schema_meta SET version = ?1 WHERE id = 1",
                [crate::SCHEMA_VERSION],
            )
            .expect("restore schema_meta.version");
        }
        assert!(read_core_state_readonly(&db_path).is_ok());

        // 4. Negative integer in a u64/u32 column must propagate a conversion error instead of clamping to 0.
        {
            let conn = rusqlite::Connection::open(&db_path).expect("open rw");
            conn.execute("UPDATE bindings SET delivered_seq = -7", [])
                .expect("set negative delivered_seq");
        }
        assert!(
            read_core_state_readonly(&db_path).is_err(),
            "negative delivered_seq must fail conversion"
        );
        {
            let conn = rusqlite::Connection::open(&db_path).expect("open rw");
            conn.execute("UPDATE bindings SET delivered_seq = 0", [])
                .expect("restore delivered_seq");
            conn.execute("UPDATE workers SET attempt_count = -1", [])
                .expect("set negative attempt_count");
        }
        assert!(
            read_core_state_readonly(&db_path).is_err(),
            "negative attempt_count must fail conversion"
        );
        {
            let conn = rusqlite::Connection::open(&db_path).expect("open rw");
            conn.execute("UPDATE workers SET attempt_count = 0", [])
                .expect("restore attempt_count");
        }

        // 5. Missing domain table (`DROP TABLE workers`) must fail rather than returning partial tables.
        {
            let conn = rusqlite::Connection::open(&db_path).expect("open rw");
            conn.execute_batch("DROP TABLE workers;")
                .expect("drop workers table");
        }
        assert!(
            read_core_state_readonly(&db_path).is_err(),
            "missing workers table must fail instead of returning partial snapshot"
        );
    }

    #[test]
    fn user_owned_0700_private_dir_and_journal_file_pass_proc_self_owner_validation_for_append_and_read(
    ) {
        let dir = ScopedPrivateDir::new("owner-validation");
        #[cfg(unix)]
        {
            use std::os::unix::fs::{MetadataExt, PermissionsExt};
            let dir_meta = fs::symlink_metadata(&dir.path).expect("stat test dir");
            assert_eq!(dir_meta.permissions().mode() & 0o777, 0o700);
            if let Ok(proc_target_meta) = fs::metadata("/proc/self") {
                assert_eq!(
                    dir_meta.uid(),
                    proc_target_meta.uid(),
                    "real 0700 temp dir must be owned by the current process owner resolved via fs::metadata(\"/proc/self\")"
                );
            }
        }

        validate_existing_private_dir_readonly(&dir.path)
            .expect("user-owned 0700 temp dir must pass validate_existing_private_dir_readonly");

        let rec = sample_journal_record(
            "obsrec_owner_check_1",
            "obsreq_owner_check_1",
            ObservationRecordPhase::Entry,
            ObservationCallState::Running,
        );
        append_journal_record(&dir.path, &rec)
            .expect("append_journal_record must succeed for user-owned 0700 directory");

        let journal_path = dir.path.join(OBSERVATION_JOURNAL_FILE_NAME);
        let file_meta =
            validate_existing_private_file_readonly(&journal_path, MAX_OBSERVATION_JOURNAL_BYTES)
                .expect(
                "user-owned 0600 journal file must pass validate_existing_private_file_readonly",
            );
        #[cfg(unix)]
        {
            use std::os::unix::fs::{MetadataExt, PermissionsExt};
            assert_eq!(file_meta.permissions().mode() & 0o777, 0o600);
            if let Ok(proc_target_meta) = fs::metadata("/proc/self") {
                assert_eq!(file_meta.uid(), proc_target_meta.uid());
            }
        }

        let (records, warnings) = read_journal_records_readonly(&dir.path)
            .expect("read_journal_records_readonly must succeed for user-owned 0700 directory");
        assert!(warnings.is_empty());
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].record_id, "obsrec_owner_check_1");
    }

    #[test]
    fn process_proof_requires_live_matching_instance_and_never_trusts_pid_alone_or_mismatched_proof(
    ) {
        let dir = ScopedPrivateDir::new("process-proof");
        let live_inst =
            current_process_instance().expect("Linux /proc should provide process instance");

        // 1. Bare PID without `process_instance` must never prove Running, even after journal round-trip.
        let mut bare_pid_rec = sample_journal_record(
            "obsrec_bare_pid",
            "obsreq_bare_pid",
            ObservationRecordPhase::Entry,
            ObservationCallState::Running,
        );
        bare_pid_rec.pid = Some(std::process::id());
        bare_pid_rec.process_instance = None;
        assert!(!bare_pid_rec.has_live_process_instance());
        assert_eq!(
            bare_pid_rec.resolve_in_flight_state(false),
            ObservationCallState::Unknown
        );

        append_journal_record(&dir.path, &bare_pid_rec).expect("append bare_pid_rec");
        let (read_back, warnings) = read_journal_records_readonly(&dir.path).expect("read journal");
        assert!(warnings.is_empty());
        assert_eq!(read_back.len(), 1);
        assert_eq!(read_back[0].process_instance, None);
        assert!(!read_back[0].has_live_process_instance());
        assert_eq!(
            read_back[0].resolve_in_flight_state(false),
            ObservationCallState::Unknown
        );

        // 2. Mismatched record.pid vs process_instance.pid must resolve to Unknown.
        let mut pid_mismatch = bare_pid_rec.clone();
        pid_mismatch.pid = Some(live_inst.pid.saturating_add(1));
        pid_mismatch.process_instance = Some(live_inst.clone());
        assert!(!pid_mismatch.has_live_process_instance());
        assert_eq!(
            pid_mismatch.resolve_in_flight_state(false),
            ObservationCallState::Unknown
        );

        // 3. Reused PID with wrong boot_id must resolve to Unknown.
        let mut wrong_boot = bare_pid_rec.clone();
        wrong_boot.pid = Some(live_inst.pid);
        wrong_boot.process_instance = Some(ObservationProcessInstance {
            pid: live_inst.pid,
            boot_id: "00000000-0000-0000-0000-000000000000".to_string(),
            start_ticks: live_inst.start_ticks,
        });
        assert!(!wrong_boot.has_live_process_instance());
        assert_eq!(
            wrong_boot.resolve_in_flight_state(false),
            ObservationCallState::Unknown
        );

        // 4. Reused PID with wrong start_ticks must resolve to Unknown.
        let mut wrong_ticks = bare_pid_rec.clone();
        wrong_ticks.pid = Some(live_inst.pid);
        wrong_ticks.process_instance = Some(ObservationProcessInstance {
            pid: live_inst.pid,
            boot_id: live_inst.boot_id.clone(),
            start_ticks: live_inst.start_ticks.saturating_add(1),
        });
        assert!(!wrong_ticks.has_live_process_instance());
        assert_eq!(
            wrong_ticks.resolve_in_flight_state(false),
            ObservationCallState::Unknown
        );

        // 5. Dead/non-existent PID must resolve to Unknown.
        let mut dead_pid = bare_pid_rec.clone();
        dead_pid.pid = Some(u32::MAX);
        dead_pid.process_instance = Some(ObservationProcessInstance {
            pid: u32::MAX,
            boot_id: live_inst.boot_id.clone(),
            start_ticks: live_inst.start_ticks,
        });
        assert!(!dead_pid.has_live_process_instance());
        assert_eq!(
            dead_pid.resolve_in_flight_state(false),
            ObservationCallState::Unknown
        );

        // 6. Genuinely live matching process instance resolves as Running.
        let mut live_rec = bare_pid_rec.clone();
        live_rec.pid = Some(live_inst.pid);
        live_rec.process_instance = Some(live_inst);
        assert!(live_rec.has_live_process_instance());
        assert_eq!(
            live_rec.resolve_in_flight_state(false),
            ObservationCallState::Running
        );

        // A live MCP server does not prove an individual request future is active.
        let mut mcp_rec = live_rec.clone();
        mcp_rec.operation = "mcp.paired.start_approved_task".to_string();
        assert!(mcp_rec.has_live_process_instance());
        assert_eq!(
            mcp_rec.resolve_in_flight_state(false),
            ObservationCallState::Unknown
        );
        assert_eq!(
            mcp_rec.resolve_in_flight_state(true),
            ObservationCallState::Running
        );

        // 7. Absent/dead process proof with a separately passed active worker receipt resolves as active.
        assert_eq!(
            bare_pid_rec.resolve_in_flight_state(true),
            ObservationCallState::Running
        );
        assert_eq!(
            dead_pid.resolve_in_flight_state(true),
            ObservationCallState::Running
        );
    }

    #[test]
    fn concurrent_cross_thread_journal_appends_preserve_every_complete_parseable_record() {
        let dir = ScopedPrivateDir::new("concurrent-append");
        let dir_path = Arc::new(dir.path.clone());
        let threads = 8usize;
        let per_thread = 25usize;

        let mut handles = Vec::with_capacity(threads);
        for t in 0..threads {
            let target_dir = Arc::clone(&dir_path);
            handles.push(std::thread::spawn(move || {
                for i in 0..per_thread {
                    let rec_id = format!("obsrec_t{t}_i{i}");
                    let req_id = format!("obsreq_t{t}_i{i}");
                    let mut rec = sample_journal_record(
                        &rec_id,
                        &req_id,
                        ObservationRecordPhase::Entry,
                        ObservationCallState::Running,
                    );
                    rec.summary =
                        Some(format!("Thread {t} record {i} padding {}", "x".repeat(120)));
                    append_journal_record(&target_dir, &rec).expect("concurrent append");
                }
            }));
        }

        for handle in handles {
            handle.join().expect("join writer thread");
        }

        let journal_path = dir.path.join(OBSERVATION_JOURNAL_FILE_NAME);
        let raw = fs::read_to_string(&journal_path).expect("read journal file");
        let raw_lines: Vec<&str> = raw.lines().collect();
        assert_eq!(raw_lines.len(), threads * per_thread);
        for line in &raw_lines {
            serde_json::from_str::<ObservationJournalRecord>(line)
                .expect("every raw JSONL line must parse cleanly");
        }

        let (records, warnings) =
            read_journal_records_readonly(&dir.path).expect("read_journal_records_readonly");
        assert!(warnings.is_empty(), "unexpected warnings: {warnings:?}");
        assert_eq!(records.len(), threads * per_thread);
        let unique_ids: BTreeSet<String> = records.into_iter().map(|r| r.record_id).collect();
        assert_eq!(unique_ids.len(), threads * per_thread);
    }

    #[test]
    fn malformed_and_truncated_journal_lines_emit_warnings_preserve_valid_rows_and_allow_later_append(
    ) {
        let dir = ScopedPrivateDir::new("malformed-truncated");
        let rec1 = sample_journal_record(
            "obsrec_valid_1",
            "obsreq_1",
            ObservationRecordPhase::Entry,
            ObservationCallState::Running,
        );
        let rec2 = sample_journal_record(
            "obsrec_valid_2",
            "obsreq_1",
            ObservationRecordPhase::Finish,
            ObservationCallState::Completed,
        );
        let rec3 = sample_journal_record(
            "obsrec_valid_3",
            "obsreq_2",
            ObservationRecordPhase::Entry,
            ObservationCallState::Running,
        );

        append_journal_record(&dir.path, &rec1).expect("append rec1");

        let journal_path = dir.path.join(OBSERVATION_JOURNAL_FILE_NAME);
        {
            let mut file = OpenOptions::new()
                .append(true)
                .open(&journal_path)
                .expect("open journal for malformed line");
            file.write_all(b"{\"record_id\":\"malformed_line\",bad_json}\n")
                .expect("write malformed line");
        }

        append_journal_record(&dir.path, &rec2).expect("append rec2");

        // Append a truncated JSON line at EOF without a trailing newline.
        {
            let mut file = OpenOptions::new()
                .append(true)
                .open(&journal_path)
                .expect("open journal for truncated line");
            file.write_all(b"{\"record_id\":\"truncated_eof\",\"request_id\":\"obsreq_trunc\"")
                .expect("write truncated line without newline");
        }

        let (records_before, warnings_before) =
            read_journal_records_readonly(&dir.path).expect("read with malformed + truncated");
        assert_eq!(records_before.len(), 2);
        assert_eq!(records_before[0].record_id, "obsrec_valid_1");
        assert_eq!(records_before[1].record_id, "obsrec_valid_2");
        assert_eq!(warnings_before.len(), 2);

        // Appending after a truncated EOF line (missing `\n`) must repair the newline boundary
        // so `rec3` is written on its own complete line and preserved.
        append_journal_record(&dir.path, &rec3).expect("append rec3 after truncated EOF line");

        let (records_after, warnings_after) =
            read_journal_records_readonly(&dir.path).expect("read after later append");
        assert_eq!(records_after.len(), 3);
        assert_eq!(records_after[0].record_id, "obsrec_valid_1");
        assert_eq!(records_after[1].record_id, "obsrec_valid_2");
        assert_eq!(records_after[2].record_id, "obsrec_valid_3");
        assert_eq!(warnings_after.len(), 2);
    }

    #[test]
    fn oversized_journal_over_16_mib_reads_newest_complete_tail_records_and_reports_partial_history(
    ) {
        let dir = ScopedPrivateDir::new("oversized-16mib");
        let journal_path = dir.path.join(OBSERVATION_JOURNAL_FILE_NAME);

        let early_rec = sample_journal_record(
            "obsrec_early_omitted",
            "obsreq_early",
            ObservationRecordPhase::Entry,
            ObservationCallState::Completed,
        );
        append_journal_record(&dir.path, &early_rec).expect("append early record");

        let mut filler_rec = sample_journal_record(
            "obsrec_filler",
            "obsreq_filler",
            ObservationRecordPhase::Progress,
            ObservationCallState::Running,
        );
        filler_rec.summary = Some("p".repeat(MAX_OBSERVATION_SUMMARY_CHARS));
        let mut filler_line = serde_json::to_vec(&filler_rec).expect("serialize filler");
        filler_line.push(b'\n');

        {
            let mut file = OpenOptions::new()
                .append(true)
                .open(&journal_path)
                .expect("open journal for filler");
            let mut written = fs::metadata(&journal_path).expect("meta").len();
            let target = MAX_OBSERVATION_JOURNAL_BYTES + 128 * 1024;
            let mut chunk = Vec::with_capacity(filler_line.len() * 64);
            for _ in 0..64 {
                chunk.extend_from_slice(&filler_line);
            }
            while written < target {
                file.write_all(&chunk).expect("write filler chunk");
                written += chunk.len() as u64;
            }
            file.flush().expect("flush filler");
        }

        let tail_rec_1 = sample_journal_record(
            "obsrec_tail_newest_1",
            "obsreq_tail",
            ObservationRecordPhase::Entry,
            ObservationCallState::Running,
        );
        let tail_rec_2 = sample_journal_record(
            "obsrec_tail_newest_2",
            "obsreq_tail",
            ObservationRecordPhase::Finish,
            ObservationCallState::Completed,
        );
        append_journal_record(&dir.path, &tail_rec_1).expect("append tail 1");
        append_journal_record(&dir.path, &tail_rec_2).expect("append tail 2");

        let size_before = fs::metadata(&journal_path).expect("meta before").len();
        assert!(size_before > MAX_OBSERVATION_JOURNAL_BYTES);

        let (records, warnings) =
            read_journal_records_readonly(&dir.path).expect("read oversized journal");
        let size_after = fs::metadata(&journal_path).expect("meta after").len();
        assert_eq!(
            size_before, size_after,
            "oversized read must not rotate, truncate, or delete the journal file"
        );
        assert_eq!(
            warnings.len(),
            1,
            "expected exactly 1 partial-history warning, got {warnings:?}"
        );
        assert!(
            warnings[0].contains("exceeds maximum read window")
                && warnings[0].contains("earlier history was omitted"),
            "unexpected warning text: {}",
            warnings[0]
        );
        assert!(
            !records
                .iter()
                .any(|r| r.record_id == "obsrec_early_omitted"),
            "earliest record outside the trailing 16 MiB window must be omitted"
        );
        assert!(records.len() > 2);
        let last_two = &records[records.len() - 2..];
        assert_eq!(last_two[0].record_id, "obsrec_tail_newest_1");
        assert_eq!(last_two[1].record_id, "obsrec_tail_newest_2");
    }

    #[test]
    fn cli_argv_metadata_redacts_secrets_prompts_unknown_flags_and_request_paths_preserving_only_structural_ids(
    ) {
        let raw_secret_1 = "sk-live-super-secret-key-987654321";
        let raw_secret_2 = "Bearer eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.secret";
        let raw_prompt = "Write a parser and include secret token xyz-999";
        let raw_instruction = "Internal worker instruction that must never be logged";
        let raw_summary = "Confidential plan summary text";
        let raw_reason = "Operator cancellation reason prose";
        let raw_answer = "Private user answer text";
        let raw_req_path_1 = "/home/operator/.private/requests/propose-secret.json";
        let raw_req_path_2 = "/tmp/inline-advice-request-payload.json";
        let raw_req_text = "{\"task_summary\":\"raw inline json request body\"}";
        let unknown_flag = "--unrecognized-custom-flag";
        let unknown_val = "unrecognized_flag_sensitive_value";

        let args = vec![
            "propose".to_string(),
            "--plan-id".to_string(),
            "plan_valid_101".to_string(),
            "--approval-id".to_string(),
            "apr_valid_202".to_string(),
            "--task-id=task_valid_303".to_string(),
            "--binding-id".to_string(),
            "bnd_valid_404".to_string(),
            "--parent-request-id".to_string(),
            "obsreq_parent_505".to_string(),
            "--role".to_string(),
            "coder".to_string(),
            "--difficulty=hard".to_string(),
            "--expected-revision".to_string(),
            "7".to_string(),
            "--request-file".to_string(),
            raw_req_path_1.to_string(),
            format!("--request={raw_req_path_2}"),
            "--prompt".to_string(),
            raw_prompt.to_string(),
            "--instruction".to_string(),
            raw_instruction.to_string(),
            "--summary".to_string(),
            raw_summary.to_string(),
            "--reason".to_string(),
            raw_reason.to_string(),
            "--answer".to_string(),
            raw_answer.to_string(),
            unknown_flag.to_string(),
            unknown_val.to_string(),
            format!("--api-header={raw_secret_2}"),
            raw_secret_1.to_string(),
            raw_req_text.to_string(),
        ];

        let meta = sanitize_cli_argv_metadata("context", "workflow", &args);
        assert_eq!(meta.operation, "context.workflow.propose");
        assert_eq!(meta.title, "workflow propose");
        assert_eq!(meta.plan_id.as_deref(), Some("plan_valid_101"));
        assert_eq!(meta.approval_id.as_deref(), Some("apr_valid_202"));
        assert_eq!(meta.task_id.as_deref(), Some("task_valid_303"));
        assert_eq!(meta.binding_id.as_deref(), Some("bnd_valid_404"));
        assert_eq!(meta.parent_request_id.as_deref(), Some("obsreq_parent_505"));
        assert_eq!(meta.role.as_deref(), Some("coder"));
        assert_eq!(meta.difficulty.as_deref(), Some("hard"));
        assert!(meta.safe_summary.contains("request_file=[redacted_path]"));
        assert!(meta.safe_summary.contains("plan_id=plan_valid_101"));
        assert!(meta.safe_summary.contains("approval_id=apr_valid_202"));
        assert!(meta.safe_summary.contains("task_id=task_valid_303"));
        assert!(meta.safe_summary.contains("binding_id=bnd_valid_404"));
        assert!(meta.safe_summary.contains("role=coder"));
        assert!(meta.safe_summary.contains("difficulty=hard"));
        assert!(meta.safe_summary.contains("expected_revision=7"));

        let combined_debug = format!("{meta:?}");
        for forbidden in [
            raw_secret_1,
            raw_secret_2,
            raw_prompt,
            raw_instruction,
            raw_summary,
            raw_reason,
            raw_answer,
            raw_req_path_1,
            raw_req_path_2,
            raw_req_text,
            unknown_flag,
            unknown_val,
        ] {
            assert!(
                !meta.safe_summary.contains(forbidden),
                "safe_summary leaked forbidden value: {forbidden}"
            );
            assert!(
                !combined_debug.contains(forbidden),
                "SafeArgvMetadata leaked forbidden value: {forbidden}"
            );
        }

        // Positional secret at index 0 and secret passed to `--plan-id` must also be rejected.
        let secret_pos_args = vec![
            "sk-positional-secret-000".to_string(),
            "--plan-id".to_string(),
            "sk-secret-plan-id".to_string(),
            "--task-id".to_string(),
            "task_clean_9".to_string(),
        ];
        let meta_pos = sanitize_cli_argv_metadata("context", "advice", &secret_pos_args);
        assert_eq!(meta_pos.operation, "context.advice.invoke");
        assert_eq!(meta_pos.plan_id, None);
        assert_eq!(meta_pos.task_id.as_deref(), Some("task_clean_9"));
        assert!(!format!("{meta_pos:?}").contains("sk-"));
    }

    #[test]
    fn append_journal_record_creates_reopens_and_recovers_journal_without_extra_files() {
        let dir = ScopedPrivateDir::new("append-reopen-recovery");
        assert!(list_dir_names(&dir.path).is_empty());

        let journal_path = dir.path.join(OBSERVATION_JOURNAL_FILE_NAME);
        let rec1 = sample_journal_record(
            "obsrec_reopen_1",
            "obsreq_reopen_1",
            ObservationRecordPhase::Entry,
            ObservationCallState::Running,
        );
        let rec2 = sample_journal_record(
            "obsrec_reopen_2",
            "obsreq_reopen_1",
            ObservationRecordPhase::Progress,
            ObservationCallState::Running,
        );
        let rec3 = sample_journal_record(
            "obsrec_reopen_3",
            "obsreq_reopen_1",
            ObservationRecordPhase::Finish,
            ObservationCallState::Completed,
        );

        append_journal_record(&dir.path, &rec1).expect("initial create and dir sync");
        assert_eq!(
            list_dir_names(&dir.path),
            BTreeSet::from([OBSERVATION_JOURNAL_FILE_NAME.to_string()])
        );
        let first_fp = capture_file_fingerprint(&journal_path);
        assert!(first_fp.exists);
        #[cfg(unix)]
        {
            assert_eq!(first_fp.mode, 0o600);
            assert_ne!(first_fp.ino, 0);
        }

        append_journal_record(&dir.path, &rec2).expect("reopen append and dir sync");
        let second_fp = capture_file_fingerprint(&journal_path);
        assert_eq!(second_fp.dev, first_fp.dev);
        assert_eq!(second_fp.ino, first_fp.ino);
        assert!(second_fp.len > first_fp.len);

        {
            let mut file = OpenOptions::new()
                .append(true)
                .open(&journal_path)
                .expect("open journal for partial tail");
            file.write_all(b"{\"record_id\":\"partial_tail\"")
                .expect("write partial tail without newline");
        }

        append_journal_record(&dir.path, &rec3).expect("recover after partial tail and sync");
        let third_fp = capture_file_fingerprint(&journal_path);
        assert_eq!(third_fp.dev, first_fp.dev);
        assert_eq!(third_fp.ino, first_fp.ino);
        assert_eq!(
            list_dir_names(&dir.path),
            BTreeSet::from([OBSERVATION_JOURNAL_FILE_NAME.to_string()])
        );

        let (records, warnings) =
            read_journal_records_readonly(&dir.path).expect("read recovered journal");
        assert_eq!(warnings.len(), 1);
        assert_eq!(records.len(), 3);
        assert_eq!(records[0].record_id, "obsrec_reopen_1");
        assert_eq!(records[1].record_id, "obsrec_reopen_2");
        assert_eq!(records[2].record_id, "obsrec_reopen_3");
    }

    #[test]
    fn append_journal_record_refuses_symlinks_and_dir_substitution_without_unrelated_writes() {
        let workspace = ScopedPrivateDir::new("dir-substitution");
        let target_dir = ScopedPrivateDir::new("symlink-target");
        let rec = sample_journal_record(
            "obsrec_sec_1",
            "obsreq_sec_1",
            ObservationRecordPhase::Entry,
            ObservationCallState::Running,
        );

        #[cfg(unix)]
        {
            use std::os::unix::fs::{symlink, PermissionsExt};

            let symlink_dir = workspace.path.join("store-symlink");
            symlink(&target_dir.path, &symlink_dir).expect("create directory symlink");
            let target_meta =
                validate_private_dir_metadata(&target_dir.path).expect("valid target dir");
            assert!(matches!(
                open_verified_private_dir(&symlink_dir, &target_meta),
                Err(ObservationJournalError::SecurityViolation(_))
            ));
            assert!(matches!(
                append_journal_record(&symlink_dir, &rec),
                Err(ObservationJournalError::SecurityViolation(_))
            ));
            assert!(list_dir_names(&target_dir.path).is_empty());

            let nested_real = target_dir.path.join("nested");
            fs::create_dir(&nested_real).expect("create nested target dir");
            fs::set_permissions(&nested_real, fs::Permissions::from_mode(0o700))
                .expect("chmod 0700 nested target dir");
            assert!(matches!(
                append_journal_record(&symlink_dir.join("nested"), &rec),
                Err(ObservationJournalError::SecurityViolation(_))
            ));
            assert!(list_dir_names(&nested_real).is_empty());
            fs::remove_dir(&nested_real).expect("remove nested target dir");
            fs::remove_file(&symlink_dir).expect("remove directory symlink");

            let outside_file = target_dir.path.join("outside.jsonl");
            fs::write(&outside_file, b"preserve-me\n").expect("seed outside file");
            fs::set_permissions(&outside_file, fs::Permissions::from_mode(0o600))
                .expect("chmod 0600 outside file");
            let outside_before = capture_file_fingerprint(&outside_file);
            let journal_symlink = workspace.path.join(OBSERVATION_JOURNAL_FILE_NAME);
            symlink(&outside_file, &journal_symlink).expect("create journal file symlink");
            assert!(matches!(
                append_journal_record(&workspace.path, &rec),
                Err(ObservationJournalError::SecurityViolation(_))
            ));
            assert_eq!(capture_file_fingerprint(&outside_file), outside_before);
            fs::remove_file(&journal_symlink).expect("remove journal file symlink");

            let active_dir = workspace.path.join("active-store");
            let replacement_dir = workspace.path.join("replacement-store");
            let displaced_dir = workspace.path.join("displaced-store");
            fs::create_dir(&active_dir).expect("create active_dir");
            fs::set_permissions(&active_dir, fs::Permissions::from_mode(0o700))
                .expect("chmod 0700 active_dir");
            fs::create_dir(&replacement_dir).expect("create replacement_dir");
            fs::set_permissions(&replacement_dir, fs::Permissions::from_mode(0o700))
                .expect("chmod 0700 replacement_dir");

            let dir_meta = validate_private_dir_metadata(&active_dir).expect("active_dir meta");
            let dir_file =
                open_verified_private_dir(&active_dir, &dir_meta).expect("open active_dir");
            revalidate_private_dir_identity(&active_dir, &dir_meta, Some(&dir_file))
                .expect("initial directory identity revalidation");

            fs::rename(&active_dir, &displaced_dir).expect("displace active_dir");
            fs::rename(&replacement_dir, &active_dir).expect("substitute replacement_dir");
            assert!(matches!(
                revalidate_private_dir_identity(&active_dir, &dir_meta, Some(&dir_file)),
                Err(ObservationJournalError::SecurityViolation(_))
            ));
            assert!(list_dir_names(&active_dir).is_empty());
            assert!(list_dir_names(&displaced_dir).is_empty());
        }
        #[cfg(not(unix))]
        {
            let _ = (&workspace, &target_dir, &rec);
        }
    }

    #[test]
    fn verified_mcp_context_preserves_scope_and_declared_role_evidence() {
        let exec = ObservationExecutor::local_mcp();
        assert_eq!(exec.tool.as_deref(), Some("threadlane_mcp"));
        assert_eq!(exec.provider.as_deref(), Some("local"));
        assert_eq!(exec.role, None);
        assert_eq!(exec.requested_model, None);
        assert_eq!(exec.observed_model, None);
        assert_eq!(exec.requested_effort, None);
        assert_eq!(exec.observed_effort, None);

        let ctx = VerifiedMcpObservationContext::new(
            "bnd_0196ed00-0000-7000-8000-000000000001",
            "0196ed00-0000-7000-8000-00000000000a",
            "  Alpha\nChat\tTitle  ",
            Path::new("/tmp/workspace/alpha-repo"),
            Some("proj_alpha"),
        );
        assert_eq!(ctx.thread_label, "AlphaChatTitle");
        assert_eq!(ctx.project_label, "alpha-repo");
        assert_eq!(
            ctx.project_path.as_deref(),
            Some("/tmp/workspace/alpha-repo")
        );
        assert_eq!(ctx.actor.label.as_deref(), Some("Codex · AlphaChatTitle"));
        assert_eq!(ctx.actor.role.as_deref(), Some("coworker"));
        assert_eq!(ctx.actor.source.as_deref(), Some("paired_mcp"));
        assert_eq!(ctx.actor.model, None);
        assert_eq!(ctx.actor.effort, None);
        assert_eq!(ctx.actor.evidence, ObservationActorEvidence::Configured);
        assert_eq!(
            ObservationActor::paired_follower("AlphaChatTitle"),
            ctx.actor
        );

        let legacy_actor: ObservationActor = serde_json::from_str(
            r#"{"label":"Codex · Legacy Chat","role":"follower","source":"paired_mcp","model":null,"effort":null,"evidence":"configured"}"#,
        )
        .expect("historical follower actor must still deserialize");
        assert_eq!(legacy_actor.role.as_deref(), Some("follower"));
        assert_eq!(legacy_actor.selected_model, None);
        assert_eq!(legacy_actor.selected_effort, None);
        assert_eq!(legacy_actor.evidence, ObservationActorEvidence::Configured);
        assert_eq!(
            serde_json::to_string(&legacy_actor).expect("re-serialize legacy actor"),
            r#"{"label":"Codex · Legacy Chat","role":"follower","source":"paired_mcp","model":null,"effort":null,"evidence":"configured"}"#,
            "omitted selected_model/selected_effort must be skipped when None"
        );

        let selected_ctx = ctx
            .clone()
            .with_selected_model(Some("  gpt-5-sol\n "), Some(" xhigh\t"));
        assert_eq!(selected_ctx.actor.model, None);
        assert_eq!(selected_ctx.actor.effort, None);
        assert_eq!(
            selected_ctx.actor.selected_model.as_deref(),
            Some("gpt-5-sol")
        );
        assert_eq!(selected_ctx.actor.selected_effort.as_deref(), Some("xhigh"));
        assert_eq!(
            selected_ctx.actor.evidence,
            ObservationActorEvidence::Configured
        );

        let mut refreshable = selected_ctx.clone();
        refreshable.refresh_thread_metadata(
            Some("Updated Chat"),
            Some("gpt-6-astra"),
            Some("high"),
        );
        assert_eq!(refreshable.thread_label, "Updated Chat");
        assert_eq!(
            refreshable.actor.label.as_deref(),
            Some("Codex · Updated Chat")
        );
        assert_eq!(refreshable.actor.model, None);
        assert_eq!(refreshable.actor.effort, None);
        assert_eq!(
            refreshable.actor.selected_model.as_deref(),
            Some("gpt-6-astra")
        );
        assert_eq!(refreshable.actor.selected_effort.as_deref(), Some("high"));

        // Secret-like tokens or empty strings are rejected, and clear_selected_model drops stale data.
        assert_eq!(
            sanitize_observation_selection_token(Some("sk-secret-model-token")),
            None
        );
        assert_eq!(sanitize_observation_selection_token(Some("   \n\t ")), None);
        refreshable.clear_selected_model();
        assert_eq!(refreshable.actor.selected_model, None);
        assert_eq!(refreshable.actor.selected_effort, None);

        assert!(ctx
            .matching_scope(
                "bnd_0196ed00-0000-7000-8000-000000000001",
                "0196ed00-0000-7000-8000-00000000000a"
            )
            .is_some());
        assert!(ctx
            .matching_scope(
                "bnd_0196ed00-0000-7000-8000-000000000002",
                "0196ed00-0000-7000-8000-00000000000a"
            )
            .is_none());
        assert!(ctx
            .matching_scope(
                "bnd_0196ed00-0000-7000-8000-000000000001",
                "0196ed00-0000-7000-8000-00000000000b"
            )
            .is_none());
    }

    #[test]
    fn verified_mcp_context_preserves_path_whitespace_and_bounds_display_labels() {
        let path = Path::new("/tmp/workspace/ spaced-repo ");
        let title = "🦀".repeat(crate::MAX_LABEL_LEN);
        let context = VerifiedMcpObservationContext::new("binding", "thread", &title, path, None);
        assert_eq!(context.project_path.as_deref(), path.to_str());
        assert_eq!(context.project_label, "spaced-repo");
        assert!(!context.thread_label.is_empty());
        assert!(context.thread_label.len() <= crate::MAX_LABEL_LEN);
        assert!(!context.thread_label.chars().any(char::is_control));

        let invalid_path = Path::new("/tmp/workspace/control\npath");
        let context =
            VerifiedMcpObservationContext::new("binding", "thread", "Chat", invalid_path, None);
        assert!(context.project_path.is_none());
    }

    #[test]
    fn list_activity_readonly_reads_bounded_history_and_validates_scope_without_mutation() {
        let dir = ScopedPrivateDir::new("readonly-activity");
        let db_path = dir.path.join("state.db");
        let thread_uuid = "0196ed00-0000-7000-8000-00000000000a";

        let (binding_id, run_id) = {
            let mut core = crate::Core::open(&db_path).expect("open core");
            let binding = core
                .create_binding(thread_uuid, "Stopped History Test")
                .expect("create binding");
            let out = core
                .execute(
                    &binding.binding_id,
                    crate::Command::StartDemo {
                        command_key: "cmd-ro-start-1".to_string(),
                        instruction: "Test stopped activity read".to_string(),
                        step_delay_ms: Some(100),
                        now_ms: 1_000,
                    },
                )
                .expect("start run");
            let run = match out {
                crate::CommandOutput::Run(r) => *r,
                other => panic!("unexpected output: {other:?}"),
            };
            core.tick(1_200).expect("tick 1");
            core.tick(1_400).expect("tick 2");
            (binding.binding_id, run.run_id)
        };

        let pre_snap = read_core_state_readonly(&db_path).expect("pre snapshot");
        let pre_meta = fs::symlink_metadata(&db_path).expect("pre db meta");

        let page1 = crate::Core::list_activity_readonly(
            &db_path,
            &binding_id,
            thread_uuid,
            None,
            None,
            1,
            Some(&run_id),
            None,
        )
        .expect("list_activity_readonly page 1");
        assert_eq!(page1.binding_id, binding_id);
        assert_eq!(page1.events.len(), 1);
        assert!(page1.has_more);
        assert!(page1.next_cursor.is_some());

        let page2 = crate::Core::list_activity_readonly(
            &db_path,
            &binding_id,
            thread_uuid,
            None,
            page1.next_cursor.as_deref(),
            10,
            Some(&run_id),
            None,
        )
        .expect("list_activity_readonly page 2");
        assert!(!page2.events.is_empty());
        assert!(page2.events[0].seq > page1.events[0].seq);

        let wrong_binding_err = crate::Core::list_activity_readonly(
            &db_path,
            "bnd_00000000000000000000000000000000",
            thread_uuid,
            None,
            None,
            10,
            None,
            None,
        )
        .expect_err("wrong binding must fail");
        assert!(matches!(
            wrong_binding_err,
            ReadonlySqliteError::Core(crate::CoreError::BindingNotFound { .. })
        ));

        let wrong_thread_err = crate::Core::list_activity_readonly(
            &db_path,
            &binding_id,
            "0196ed00-0000-7000-8000-00000000000b",
            None,
            None,
            10,
            None,
            None,
        )
        .expect_err("wrong thread_uuid must fail");
        assert!(matches!(
            wrong_thread_err,
            ReadonlySqliteError::Core(crate::CoreError::Validation {
                field: "thread_uuid",
                ..
            })
        ));

        let post_snap = read_core_state_readonly(&db_path).expect("post snapshot");
        let post_meta = fs::symlink_metadata(&db_path).expect("post db meta");
        assert_eq!(pre_snap, post_snap);
        assert_eq!(pre_meta.len(), post_meta.len());
        verify_unchanged_file_metadata(&pre_meta, &post_meta, "state.db")
            .expect("state.db metadata must be unchanged");

        // Residual sidecars are rejected before SQLite opens them, preserving bytes and metadata.
        for suffix in ["-wal", "-shm"] {
            let sidecar = sqlite_sidecar_path(&db_path, suffix);
            fs::write(&sidecar, b"residual sidecar").expect("write isolated sidecar");
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                fs::set_permissions(&sidecar, fs::Permissions::from_mode(0o600))
                    .expect("private sidecar");
            }
            let before = fs::symlink_metadata(&sidecar).expect("sidecar metadata");
            let err = crate::Core::list_activity_readonly(
                &db_path,
                &binding_id,
                thread_uuid,
                None,
                None,
                10,
                None,
                None,
            )
            .expect_err("residual sidecar must fail closed");
            assert!(matches!(err, ReadonlySqliteError::SnapshotUnavailable(_)));
            assert_eq!(
                fs::read(&sidecar).expect("sidecar bytes"),
                b"residual sidecar"
            );
            verify_unchanged_file_metadata(
                &before,
                &fs::symlink_metadata(&sidecar).expect("post sidecar"),
                "sidecar",
            )
            .expect("sidecar unchanged");
            fs::remove_file(sidecar).expect("remove isolated sidecar");
        }

        // A historical schema is rejected in place, without running migrations.
        let conn = rusqlite::Connection::open(&db_path).expect("open isolated schema fixture");
        conn.execute(
            "UPDATE schema_meta SET version = ?1 WHERE id = 1",
            [i64::from(crate::SCHEMA_VERSION) - 1],
        )
        .expect("set old schema");
        drop(conn);
        let old_schema_bytes = fs::read(&db_path).expect("old schema bytes");
        let old_schema_meta = fs::symlink_metadata(&db_path).expect("old schema metadata");
        let err = crate::Core::list_activity_readonly(
            &db_path,
            &binding_id,
            thread_uuid,
            None,
            None,
            10,
            None,
            None,
        )
        .expect_err("old schema must not be migrated");
        assert!(matches!(
            err,
            ReadonlySqliteError::Core(crate::CoreError::IncompatibleSchemaVersion { .. })
        ));
        assert_eq!(
            fs::read(&db_path).expect("unchanged old schema"),
            old_schema_bytes
        );
        verify_unchanged_file_metadata(
            &old_schema_meta,
            &fs::symlink_metadata(&db_path).expect("post schema metadata"),
            "state.db",
        )
        .expect("schema rejection leaves metadata unchanged");
    }

    #[test]
    fn observation_snapshot_deserializes_legacy_payload_without_warning_contexts() {
        let legacy_json = r#"{
            "schema_version": 1,
            "generated_at_ms": 1700000000000,
            "sources": [],
            "jobs": [],
            "requests": [],
            "next_cursor": null,
            "has_more": false,
            "jobs_has_more": false,
            "warnings": ["Skipped unreadable or invalid coworker workflow ledger in observation source."]
        }"#;

        let snapshot: ObservationSnapshot =
            serde_json::from_str(legacy_json).expect("legacy snapshot should deserialize");
        assert_eq!(snapshot.schema_version, OBSERVATION_SCHEMA_VERSION);
        assert_eq!(
            snapshot.warnings,
            vec!["Skipped unreadable or invalid coworker workflow ledger in observation source."]
        );
        assert!(snapshot.warning_contexts.is_empty());

        let serialized_empty =
            serde_json::to_value(&snapshot).expect("serialize snapshot with empty contexts");
        assert!(serialized_empty.get("warning_contexts").is_none());

        let mut with_context = snapshot;
        with_context
            .warning_contexts
            .push(ObservationWarningContext {
                warning:
                    "Skipped unreadable or invalid coworker workflow ledger in observation source."
                        .to_string(),
                source_id: Some("src_alpha".to_string()),
                origin: "jobs".to_string(),
            });
        let round_trip_json =
            serde_json::to_string(&with_context).expect("serialize snapshot with contexts");
        let round_trip: ObservationSnapshot =
            serde_json::from_str(&round_trip_json).expect("deserialize snapshot with contexts");
        assert_eq!(round_trip.warning_contexts, with_context.warning_contexts);
    }

    struct JournalConcurrencyFixture {
        hook_keys: Vec<TestJournalLockingStageKey>,
        held_flocks: Vec<Option<File>>,
        threads: std::collections::VecDeque<std::thread::JoinHandle<()>>,
    }

    impl JournalConcurrencyFixture {
        fn new() -> Self {
            Self {
                hook_keys: Vec::new(),
                held_flocks: Vec::new(),
                threads: std::collections::VecDeque::new(),
            }
        }

        fn register_locking_stage_hook(
            &mut self,
            dir: &Path,
            record_id: &str,
        ) -> std::sync::mpsc::Receiver<()> {
            let key = TestJournalLockingStageKey {
                dir: dir.to_path_buf(),
                record_id: record_id.to_string(),
            };
            let (tx, rx) = std::sync::mpsc::channel();
            let mut hooks = match TEST_JOURNAL_LOCKING_STAGE_HOOKS.lock() {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };
            hooks.insert(key.clone(), tx);
            drop(hooks);
            self.hook_keys.push(key);
            rx
        }

        fn hold_exclusive_flock(&mut self, journal_path: &Path) -> usize {
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .open(journal_path)
                .expect("open existing journal file for exclusive flock");
            file.lock_exclusive().expect("lock journal file");
            let idx = self.held_flocks.len();
            self.held_flocks.push(Some(file));
            idx
        }

        fn release_flock(&mut self, idx: usize) {
            if let Some(file) = self.held_flocks.get_mut(idx).and_then(Option::take) {
                let _ = file.unlock();
                drop(file);
            }
        }

        fn release_resources(&mut self) {
            let mut hooks = match TEST_JOURNAL_LOCKING_STAGE_HOOKS.lock() {
                Ok(guard) => guard,
                Err(poisoned) => poisoned.into_inner(),
            };
            while let Some(key) = self.hook_keys.pop() {
                hooks.remove(&key);
            }
            drop(hooks);
            for maybe_file in &mut self.held_flocks {
                if let Some(file) = maybe_file.take() {
                    let _ = file.unlock();
                    drop(file);
                }
            }
        }

        fn spawn<F>(&mut self, f: F)
        where
            F: FnOnce() + Send + 'static,
        {
            self.threads.push_back(std::thread::spawn(f));
        }

        fn join_all(&mut self) {
            self.release_resources();
            let mut first_panic: Option<Box<dyn std::any::Any + Send + 'static>> = None;
            while let Some(handle) = self.threads.pop_front() {
                if let Err(payload) = handle.join() {
                    if first_panic.is_none() {
                        first_panic = Some(payload);
                    }
                }
            }
            if let Some(payload) = first_panic {
                std::panic::resume_unwind(payload);
            }
        }
    }

    impl Drop for JournalConcurrencyFixture {
        fn drop(&mut self) {
            self.release_resources();
            while let Some(handle) = self.threads.pop_front() {
                let _ = handle.join();
            }
        }
    }

    fn journal_registry_contains_dir(locks: &JournalAppendLockRegistry, dir: &Path) -> bool {
        let dir_meta = validate_private_dir_metadata(dir).expect("valid test dir");
        let key = derive_journal_identity_key(dir, &dir_meta).expect("key");
        locks.contains_key(&key)
    }

    fn append_for_channel(dir: &Path, record: &ObservationJournalRecord) -> Result<(), String> {
        match append_journal_record(dir, record) {
            Ok(()) => Ok(()),
            Err(err) => Err(err.to_string()),
        }
    }

    fn append_with_locks_for_channel(
        dir: &Path,
        record: &ObservationJournalRecord,
        locks: &JournalAppendLockRegistry,
    ) -> Result<(), String> {
        match append_journal_record_with_locks(dir, record, locks) {
            Ok(()) => Ok(()),
            Err(err) => Err(err.to_string()),
        }
    }

    #[test]
    fn blocked_journal_flock_allows_unrelated_private_journal_append_before_release() {
        let dir_a = ScopedPrivateDir::new("flock-isolated-a");
        let dir_b = ScopedPrivateDir::new("flock-isolated-b");
        let mut fixture = JournalConcurrencyFixture::new();

        let seed_a = sample_journal_record(
            "obsrec_iso_a_seed",
            "obsreq_iso_a_seed",
            ObservationRecordPhase::Entry,
            ObservationCallState::Running,
        );
        append_journal_record(&dir_a.path, &seed_a).expect("seed journal A");

        let journal_a_path = dir_a.path.join(OBSERVATION_JOURNAL_FILE_NAME);
        let flock_a = fixture.hold_exclusive_flock(&journal_a_path);

        let rec_a = sample_journal_record(
            "obsrec_iso_a_blocked",
            "obsreq_iso_a_blocked",
            ObservationRecordPhase::Finish,
            ObservationCallState::Completed,
        );
        let entered_locking_a_rx =
            fixture.register_locking_stage_hook(&dir_a.path, &rec_a.record_id);

        let (done_a_tx, done_a_rx) = std::sync::mpsc::channel();
        let dir_a_path = dir_a.path.clone();
        let rec_a_clone = rec_a.clone();
        fixture.spawn(move || {
            let _ = done_a_tx.send(append_for_channel(&dir_a_path, &rec_a_clone));
        });

        let stage_timeout = std::time::Duration::from_secs(5);
        entered_locking_a_rx
            .recv_timeout(stage_timeout)
            .expect("appender A must enter locking stage before journal B starts");
        assert_eq!(
            done_a_rx.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        );

        let rec_b = sample_journal_record(
            "obsrec_iso_b_independent",
            "obsreq_iso_b_independent",
            ObservationRecordPhase::Entry,
            ObservationCallState::Running,
        );
        let (done_b_tx, done_b_rx) = std::sync::mpsc::channel();
        let dir_b_path = dir_b.path.clone();
        let rec_b_clone = rec_b.clone();
        fixture.spawn(move || {
            let _ = done_b_tx.send(append_for_channel(&dir_b_path, &rec_b_clone));
        });

        let b_timeout = std::time::Duration::from_secs(2);
        let b_result = done_b_rx
            .recv_timeout(b_timeout)
            .expect("unrelated journal B append must complete before journal A flock release");
        assert_eq!(b_result, Ok(()));

        let (records_b, warnings_b) =
            read_journal_records_readonly(&dir_b.path).expect("read journal B while A is locked");
        assert!(warnings_b.is_empty(), "unexpected warnings: {warnings_b:?}");
        assert_eq!(records_b.len(), 1);
        assert_eq!(records_b[0].record_id, "obsrec_iso_b_independent");

        assert_eq!(
            done_a_rx.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        );

        fixture.release_flock(flock_a);

        let a_result = done_a_rx
            .recv_timeout(stage_timeout)
            .expect("appender A must complete after journal A flock is released");
        assert_eq!(a_result, Ok(()));
        fixture.join_all();

        let (records_a, warnings_a) =
            read_journal_records_readonly(&dir_a.path).expect("read journal A after release");
        assert!(warnings_a.is_empty(), "unexpected warnings: {warnings_a:?}");
        assert_eq!(records_a.len(), 2);
        assert_eq!(records_a[0].record_id, "obsrec_iso_a_seed");
        assert_eq!(records_a[1].record_id, "obsrec_iso_a_blocked");
    }

    #[test]
    fn same_journal_multiwriter_repairs_missing_newline_and_serializes_aliased_paths() {
        let dir = ScopedPrivateDir::new("same-journal-alias-repair");
        let mut fixture = JournalConcurrencyFixture::new();

        let seed = sample_journal_record(
            "obsrec_same_seed",
            "obsreq_same_seed",
            ObservationRecordPhase::Entry,
            ObservationCallState::Running,
        );
        append_journal_record(&dir.path, &seed).expect("append seed");

        let journal_path = dir.path.join(OBSERVATION_JOURNAL_FILE_NAME);
        {
            let mut file = OpenOptions::new()
                .append(true)
                .open(&journal_path)
                .expect("open journal for partial tail");
            file.write_all(b"{\"record_id\":\"truncated_missing_newline\"")
                .expect("write partial tail without trailing newline");
        }

        let mut alias_os = dir.path.as_os_str().to_os_string();
        alias_os.push(std::path::MAIN_SEPARATOR_STR);
        let alias_dir = PathBuf::from(alias_os);

        let threads = 6usize;
        let per_thread = 20usize;
        let barrier = Arc::new(std::sync::Barrier::new(threads));

        for t in 0..threads {
            let target_dir = if t % 2 == 0 {
                dir.path.clone()
            } else {
                alias_dir.clone()
            };
            let start_gate = Arc::clone(&barrier);
            fixture.spawn(move || {
                start_gate.wait();
                for i in 0..per_thread {
                    let rec_id = format!("obsrec_same_t{t}_i{i}");
                    let req_id = format!("obsreq_same_t{t}_i{i}");
                    let mut rec = sample_journal_record(
                        &rec_id,
                        &req_id,
                        ObservationRecordPhase::Progress,
                        ObservationCallState::Running,
                    );
                    rec.summary = Some(format!("Alias writer {t} row {i} pad {}", "y".repeat(120)));
                    append_journal_record(&target_dir, &rec).expect("append");
                }
            });
        }
        fixture.join_all();

        let raw = fs::read_to_string(&journal_path).expect("read raw");
        assert!(raw.ends_with('\n'));
        let raw_lines: Vec<&str> = raw.lines().collect();
        assert_eq!(raw_lines.len(), 2 + threads * per_thread);
        serde_json::from_str::<ObservationJournalRecord>(raw_lines[0])
            .expect("seed line must remain valid JSON");
        assert_eq!(raw_lines[1], "{\"record_id\":\"truncated_missing_newline\"");
        for line in &raw_lines[2..] {
            serde_json::from_str::<ObservationJournalRecord>(line)
                .expect("every repaired concurrent line must parse cleanly");
        }

        let held_flock = fixture.hold_exclusive_flock(&journal_path);
        let held_rec_1 = sample_journal_record(
            "obsrec_same_held_1",
            "obsreq_same_held_1",
            ObservationRecordPhase::Entry,
            ObservationCallState::Running,
        );
        let held_rec_2 = sample_journal_record(
            "obsrec_same_held_2",
            "obsreq_same_held_2",
            ObservationRecordPhase::Finish,
            ObservationCallState::Completed,
        );
        let entered_rx = fixture.register_locking_stage_hook(&dir.path, &held_rec_1.record_id);

        let (done_1_tx, done_1_rx) = std::sync::mpsc::channel();
        let p1 = dir.path.clone();
        fixture.spawn(move || {
            let _ = done_1_tx.send(append_for_channel(&p1, &held_rec_1));
        });

        let timeout = std::time::Duration::from_secs(5);
        entered_rx
            .recv_timeout(timeout)
            .expect("first same-journal writer must enter locking stage before second writer");

        let (done_2_tx, done_2_rx) = std::sync::mpsc::channel();
        let p2 = alias_dir;
        fixture.spawn(move || {
            let _ = done_2_tx.send(append_for_channel(&p2, &held_rec_2));
        });

        assert_eq!(
            done_2_rx.try_recv(),
            Err(std::sync::mpsc::TryRecvError::Empty)
        );

        fixture.release_flock(held_flock);
        assert_eq!(done_1_rx.recv_timeout(timeout).expect("w1"), Ok(()));
        assert_eq!(done_2_rx.recv_timeout(timeout).expect("w2"), Ok(()));
        fixture.join_all();

        let (records, warnings) =
            read_journal_records_readonly(&dir.path).expect("read repaired same-journal records");
        assert_eq!(warnings.len(), 1);
        let expected_valid = 3 + threads * per_thread;
        assert_eq!(records.len(), expected_valid);
        let unique_ids: BTreeSet<String> = records.into_iter().map(|r| r.record_id).collect();
        assert_eq!(unique_ids.len(), expected_valid);
        assert!(unique_ids.contains("obsrec_same_held_1"));
        assert!(unique_ids.contains("obsrec_same_held_2"));
    }

    #[test]
    fn journal_append_lock_registry_prunes_dead_entries_and_fails_closed_at_active_capacity() {
        let probe_dir = ScopedPrivateDir::new("registry-prune-global");
        let probe_rec = sample_journal_record(
            "obsrec_prune_global",
            "obsreq_prune_global",
            ObservationRecordPhase::Entry,
            ObservationCallState::Running,
        );
        append_journal_record(&probe_dir.path, &probe_rec).expect("probe");
        let has_probe = journal_registry_contains_dir(&JOURNAL_APPEND_LOCKS, &probe_dir.path);
        assert!(!has_probe);

        let bounded = Arc::new(JournalAppendLockRegistry::new(2));
        for idx in 0..5 {
            let seq_dir = ScopedPrivateDir::new(&format!("registry-seq-{idx}"));
            let seq_rec = sample_journal_record(
                &format!("obsrec_seq_{idx}"),
                &format!("obsreq_seq_{idx}"),
                ObservationRecordPhase::Entry,
                ObservationCallState::Running,
            );
            append_journal_record_with_locks(&seq_dir.path, &seq_rec, &bounded)
                .expect("sequential distinct journal append must prune dead entries");
            assert_eq!(bounded.tracked_entry_count(), 0);
        }

        let dir_1 = ScopedPrivateDir::new("registry-cap-1");
        let dir_2 = ScopedPrivateDir::new("registry-cap-2");
        let dir_3 = ScopedPrivateDir::new("registry-cap-3");
        let mut fixture = JournalConcurrencyFixture::new();

        let seed_1 = sample_journal_record(
            "obsrec_cap_seed_1",
            "obsreq_cap_seed_1",
            ObservationRecordPhase::Entry,
            ObservationCallState::Running,
        );
        let seed_2 = sample_journal_record(
            "obsrec_cap_seed_2",
            "obsreq_cap_seed_2",
            ObservationRecordPhase::Entry,
            ObservationCallState::Running,
        );
        append_journal_record_with_locks(&dir_1.path, &seed_1, &bounded)
            .expect("seed journal 1 for bounded registry capacity test");
        append_journal_record_with_locks(&dir_2.path, &seed_2, &bounded)
            .expect("seed journal 2 for bounded registry capacity test");

        let journal_1 = dir_1.path.join(OBSERVATION_JOURNAL_FILE_NAME);
        let journal_2 = dir_2.path.join(OBSERVATION_JOURNAL_FILE_NAME);
        let flock_1 = fixture.hold_exclusive_flock(&journal_1);
        let flock_2 = fixture.hold_exclusive_flock(&journal_2);

        let rec_1 = sample_journal_record(
            "obsrec_cap_active_1",
            "obsreq_cap_active_1",
            ObservationRecordPhase::Finish,
            ObservationCallState::Completed,
        );
        let rec_2 = sample_journal_record(
            "obsrec_cap_active_2",
            "obsreq_cap_active_2",
            ObservationRecordPhase::Finish,
            ObservationCallState::Completed,
        );
        let entered_1_rx = fixture.register_locking_stage_hook(&dir_1.path, &rec_1.record_id);
        let entered_2_rx = fixture.register_locking_stage_hook(&dir_2.path, &rec_2.record_id);

        let (done_1_tx, done_1_rx) = std::sync::mpsc::channel();
        let p1 = dir_1.path.clone();
        let b1 = Arc::clone(&bounded);
        fixture.spawn(move || {
            let _ = done_1_tx.send(append_with_locks_for_channel(&p1, &rec_1, &b1));
        });

        let (done_2_tx, done_2_rx) = std::sync::mpsc::channel();
        let p2 = dir_2.path.clone();
        let b2 = Arc::clone(&bounded);
        fixture.spawn(move || {
            let _ = done_2_tx.send(append_with_locks_for_channel(&p2, &rec_2, &b2));
        });

        let timeout = std::time::Duration::from_secs(5);
        entered_1_rx
            .recv_timeout(timeout)
            .expect("first active journal writer must enter locking stage before capacity check");
        entered_2_rx
            .recv_timeout(timeout)
            .expect("second active journal writer must enter locking stage before capacity check");
        assert_eq!(bounded.tracked_entry_count(), 2);

        let rec_3 = sample_journal_record(
            "obsrec_cap_overflow_3",
            "obsreq_cap_overflow_3",
            ObservationRecordPhase::Entry,
            ObservationCallState::Running,
        );
        let overflow_err = append_journal_record_with_locks(&dir_3.path, &rec_3, &bounded)
            .expect_err("third distinct active journal must fail closed at capacity");
        let is_would_block = match overflow_err {
            ObservationJournalError::Io(ref io_err) => {
                io_err.kind() == std::io::ErrorKind::WouldBlock
            }
            _ => false,
        };
        assert!(is_would_block, "unexpected error: {overflow_err:?}");
        assert!(list_dir_names(&dir_3.path).is_empty());

        fixture.release_flock(flock_1);
        assert_eq!(done_1_rx.recv_timeout(timeout).expect("a1"), Ok(()));
        let has_dir_1 = journal_registry_contains_dir(&bounded, &dir_1.path);
        assert!(!has_dir_1);
        assert_eq!(bounded.tracked_entry_count(), 1);

        append_journal_record_with_locks(&dir_3.path, &rec_3, &bounded)
            .expect("third journal must succeed once an active slot is freed");

        fixture.release_flock(flock_2);
        assert_eq!(done_2_rx.recv_timeout(timeout).expect("a2"), Ok(()));
        fixture.join_all();
        assert_eq!(bounded.tracked_entry_count(), 0);
    }

    fn panic_payload_message(payload: &(dyn std::any::Any + Send)) -> String {
        if let Some(msg) = payload.downcast_ref::<&str>() {
            (*msg).to_string()
        } else if let Some(msg) = payload.downcast_ref::<String>() {
            msg.clone()
        } else {
            "<non-string panic payload>".to_string()
        }
    }

    #[test]
    fn journal_concurrency_fixture_joins_all_children_and_preserves_first_panic() {
        use std::sync::atomic::AtomicBool;

        let dir = ScopedPrivateDir::new("fixture-panic-join");
        let seed = sample_journal_record(
            "obsrec_fix_seed",
            "obsreq_fix_seed",
            ObservationRecordPhase::Entry,
            ObservationCallState::Running,
        );
        append_journal_record(&dir.path, &seed).expect("seed fixture");
        let journal_path = dir.path.join(OBSERVATION_JOURNAL_FILE_NAME);
        let wait = std::time::Duration::from_secs(5);

        let worker_lifetime = Arc::new(());
        let second_completed = Arc::new(AtomicBool::new(false));
        let third_ran = Arc::new(AtomicBool::new(false));

        let dir_for_join = dir.path.clone();
        let journal_for_join = journal_path.clone();
        let lifetime_for_join = Arc::clone(&worker_lifetime);
        let second_done_for_join = Arc::clone(&second_completed);
        let third_ran_for_join = Arc::clone(&third_ran);

        let join_unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let mut fixture = JournalConcurrencyFixture::new();
            let _held_flock = fixture.hold_exclusive_flock(&journal_for_join);

            let rec_2 = sample_journal_record(
                "obsrec_fix_child_2",
                "obsreq_fix_child_2",
                ObservationRecordPhase::Progress,
                ObservationCallState::Running,
            );
            let entered_child_2_rx =
                fixture.register_locking_stage_hook(&dir_for_join, &rec_2.record_id);

            let (panic_1_tx, panic_1_rx) = std::sync::mpsc::channel();
            let life_1 = Arc::clone(&lifetime_for_join);
            fixture.spawn(move || {
                let _guard = life_1;
                let _ = panic_1_rx.recv_timeout(wait);
                panic!("first worker intentional panic");
            });

            let life_2 = Arc::clone(&lifetime_for_join);
            let done_2 = Arc::clone(&second_done_for_join);
            let p2 = dir_for_join;
            fixture.spawn(move || {
                let _guard = life_2;
                append_journal_record(&p2, &rec_2).expect("child 2");
                done_2.store(true, Ordering::SeqCst);
            });

            let (panic_3_tx, panic_3_rx) = std::sync::mpsc::channel();
            let life_3 = lifetime_for_join;
            let ran_3 = third_ran_for_join;
            fixture.spawn(move || {
                let _guard = life_3;
                let _ = panic_3_rx.recv_timeout(wait);
                ran_3.store(true, Ordering::SeqCst);
                panic!("third worker secondary panic");
            });

            entered_child_2_rx
                .recv_timeout(wait)
                .expect("later child must enter locking stage while flock is held");
            assert!(!second_done_for_join.load(Ordering::SeqCst));

            let _ = panic_1_tx.send(());
            let _ = panic_3_tx.send(());
            fixture.join_all();
        }));

        let payload = join_unwind.expect_err("first panic");
        assert_eq!(
            panic_payload_message(payload.as_ref()),
            "first worker intentional panic"
        );
        assert!(second_completed.load(Ordering::SeqCst));
        assert!(third_ran.load(Ordering::SeqCst));
        assert_eq!(Arc::strong_count(&worker_lifetime), 1);

        let drop_lifetime = Arc::new(());
        let drop_child_completed = Arc::new(AtomicBool::new(false));
        let dir_for_drop = dir.path.clone();
        let journal_for_drop = journal_path;
        let life_for_drop = Arc::clone(&drop_lifetime);
        let done_for_drop = Arc::clone(&drop_child_completed);

        let drop_unwind = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let mut fixture = JournalConcurrencyFixture::new();
            let _held_flock = fixture.hold_exclusive_flock(&journal_for_drop);

            let rec_b = sample_journal_record(
                "obsrec_fix_drop_child",
                "obsreq_fix_drop_child",
                ObservationRecordPhase::Finish,
                ObservationCallState::Completed,
            );
            let entered_drop_rx =
                fixture.register_locking_stage_hook(&dir_for_drop, &rec_b.record_id);

            let life_a = Arc::clone(&life_for_drop);
            fixture.spawn(move || {
                let _guard = life_a;
                panic!("child panic during drop cleanup");
            });

            let life_b = life_for_drop;
            let done_b = Arc::clone(&done_for_drop);
            let pb = dir_for_drop;
            fixture.spawn(move || {
                let _guard = life_b;
                append_journal_record(&pb, &rec_b).expect("drop append");
                done_b.store(true, Ordering::SeqCst);
            });

            entered_drop_rx
                .recv_timeout(wait)
                .expect("drop child must enter locking stage before caller panic");
            assert!(!done_for_drop.load(Ordering::SeqCst));
            panic!("caller panic before join_all");
        }));

        let drop_payload = drop_unwind.expect_err("caller panic");
        assert_eq!(
            panic_payload_message(drop_payload.as_ref()),
            "caller panic before join_all"
        );
        assert!(drop_child_completed.load(Ordering::SeqCst));
        assert_eq!(Arc::strong_count(&drop_lifetime), 1);

        let (records, warnings) =
            read_journal_records_readonly(&dir.path).expect("read journal after fixture cleanup");
        assert!(warnings.is_empty(), "unexpected warnings: {warnings:?}");
        assert_eq!(records.len(), 3);
        assert_eq!(records[0].record_id, "obsrec_fix_seed");
        assert_eq!(records[1].record_id, "obsrec_fix_child_2");
        assert_eq!(records[2].record_id, "obsrec_fix_drop_child");
    }

    #[test]
    fn workspace_decision_badge_normalization_enforces_scope_conflicts_caps_and_legacy_compat() {
        let identity = WorkspaceChatIdentity::new(
            "default",
            "bnd_decision_norm",
            "0196ed00-0000-7000-8000-0000000000d5",
            "/home/dev/repos/decision-norm",
        )
        .expect("identity");

        // Legacy JSON without `decision_badges` / `decision_badges_omitted` deserializes cleanly,
        // and re-serializing an empty badge list omits both new fields for wire compatibility.
        let legacy_json = serde_json::json!({
            "identity": identity,
            "availability": "available",
            "items": [],
            "events": [],
            "worker_presence": [],
            "worker_executions": [],
            "bounds": {
                "items_omitted": 0,
                "events_omitted": 0,
                "presence_omitted": 0,
                "executions_omitted": 0
            }
        });
        let legacy: WorkspaceChatWork =
            serde_json::from_value(legacy_json).expect("legacy WorkspaceChatWork must deserialize");
        assert!(legacy.decision_badges.is_empty());
        assert_eq!(legacy.bounds.decision_badges_omitted, 0);
        let reserialized = serde_json::to_value(&legacy).expect("serialize legacy work");
        assert!(reserialized.get("decision_badges").is_none());
        assert!(reserialized["bounds"]
            .get("decision_badges_omitted")
            .is_none());

        let make_item = |item_id: &str,
                         title: &str,
                         kind: crate::backlog::BacklogItemKind,
                         exec_ref: Option<&str>,
                         created_at_ms: i64| crate::backlog::BacklogItem {
            item_id: item_id.to_string(),
            binding_id: identity.binding_id.clone(),
            revision: 2,
            title: title.to_string(),
            acceptance_condition: "Verified".to_string(),
            delivery_description: "Delivered".to_string(),
            kind,
            status: crate::backlog::BacklogStatus::Doing,
            blocked_reason: None,
            current_execution_ref: exec_ref.map(str::to_string),
            completion_note: None,
            completion_evidence: None,
            completed_at_ms: None,
            created_at_ms,
            updated_at_ms: created_at_ms + 1,
        };

        let digest_a = "a".repeat(64);
        let digest_b = "b".repeat(64);
        let digest_c = "c".repeat(64);

        let work = WorkspaceChatWork {
            identity: identity.clone(),
            availability: WorkspaceChatWorkAvailability::Available,
            items: vec![
                make_item(
                    "blg_same_title_1",
                    "Identical task title",
                    crate::backlog::BacklogItemKind::Worker,
                    Some("wbe_exec_1"),
                    1_000,
                ),
                make_item(
                    "blg_same_title_2",
                    "Identical task title",
                    crate::backlog::BacklogItemKind::Worker,
                    Some("wbe_exec_2"),
                    1_100,
                ),
                make_item(
                    "blg_conflict",
                    "Conflicting badge item",
                    crate::backlog::BacklogItemKind::Worker,
                    Some("wbe_exec_conflict"),
                    1_200,
                ),
                make_item(
                    "blg_coworker",
                    "Coworker item",
                    crate::backlog::BacklogItemKind::Coworker,
                    Some("wbe_coworker"),
                    1_300,
                ),
            ],
            decision_badges: vec![
                // Item 1: duplicate pending + fresh result -> result wins cleanly.
                WorkspaceDecisionBadge {
                    item_id: "blg_same_title_1".to_string(),
                    execution_ref: "wbe_exec_1".to_string(),
                    approval_id: "apr_1".to_string(),
                    task_id: "task_1".to_string(),
                    subject_digest: digest_a.clone(),
                    provider: WorkspaceDecisionAdvisorProvider::Jev,
                    status: WorkspaceDecisionBadgeStatus::Pending,
                    recommended_difficulty: None,
                    coworker_difficulty: Some(WorkspaceDecisionDifficulty::Medium),
                    advice_source: None,
                    advisor_model: Some("jev-2.5".to_string()),
                    cache_age_ms: None,
                    failure_reason_code: None,
                    agrees_with_coworker: None,
                },
                WorkspaceDecisionBadge {
                    item_id: "blg_same_title_1".to_string(),
                    execution_ref: "wbe_exec_1".to_string(),
                    approval_id: "apr_1".to_string(),
                    task_id: "task_1".to_string(),
                    subject_digest: digest_a.clone(),
                    provider: WorkspaceDecisionAdvisorProvider::Jev,
                    status: WorkspaceDecisionBadgeStatus::Result,
                    recommended_difficulty: Some(WorkspaceDecisionDifficulty::Hard),
                    coworker_difficulty: Some(WorkspaceDecisionDifficulty::Medium),
                    advice_source: Some(WorkspaceDecisionAdviceSource::Fresh),
                    advisor_model: Some("jev-2.5-pro".to_string()),
                    cache_age_ms: None,
                    failure_reason_code: None,
                    agrees_with_coworker: Some(false),
                },
                // Item 1 stale superseded execution -> must be dropped.
                WorkspaceDecisionBadge {
                    item_id: "blg_same_title_1".to_string(),
                    execution_ref: "wbe_exec_old".to_string(),
                    approval_id: "apr_old".to_string(),
                    task_id: "task_old".to_string(),
                    subject_digest: digest_a,
                    provider: WorkspaceDecisionAdvisorProvider::Openai,
                    status: WorkspaceDecisionBadgeStatus::Result,
                    recommended_difficulty: Some(WorkspaceDecisionDifficulty::Easy),
                    coworker_difficulty: Some(WorkspaceDecisionDifficulty::Medium),
                    advice_source: Some(WorkspaceDecisionAdviceSource::Cached),
                    advisor_model: Some("gpt-6-luna".to_string()),
                    cache_age_ms: Some(12_000),
                    failure_reason_code: None,
                    agrees_with_coworker: Some(false),
                },
                // Item 2 (parallel identical title): OpenAI pending remains independent.
                WorkspaceDecisionBadge {
                    item_id: "blg_same_title_2".to_string(),
                    execution_ref: "wbe_exec_2".to_string(),
                    approval_id: "apr_2".to_string(),
                    task_id: "task_2".to_string(),
                    subject_digest: digest_b,
                    provider: WorkspaceDecisionAdvisorProvider::Openai,
                    status: WorkspaceDecisionBadgeStatus::Pending,
                    recommended_difficulty: None,
                    coworker_difficulty: Some(WorkspaceDecisionDifficulty::Extreme),
                    advice_source: None,
                    advisor_model: Some("gpt-6-luna".to_string()),
                    cache_age_ms: None,
                    failure_reason_code: None,
                    agrees_with_coworker: None,
                },
                // Conflicting providers on the same execution -> quarantined.
                WorkspaceDecisionBadge {
                    item_id: "blg_conflict".to_string(),
                    execution_ref: "wbe_exec_conflict".to_string(),
                    approval_id: "apr_c".to_string(),
                    task_id: "task_c".to_string(),
                    subject_digest: digest_c.clone(),
                    provider: WorkspaceDecisionAdvisorProvider::Jev,
                    status: WorkspaceDecisionBadgeStatus::Pending,
                    recommended_difficulty: None,
                    coworker_difficulty: None,
                    advice_source: None,
                    advisor_model: None,
                    cache_age_ms: None,
                    failure_reason_code: None,
                    agrees_with_coworker: None,
                },
                WorkspaceDecisionBadge {
                    item_id: "blg_conflict".to_string(),
                    execution_ref: "wbe_exec_conflict".to_string(),
                    approval_id: "apr_c".to_string(),
                    task_id: "task_c".to_string(),
                    subject_digest: digest_c.clone(),
                    provider: WorkspaceDecisionAdvisorProvider::Openai,
                    status: WorkspaceDecisionBadgeStatus::Pending,
                    recommended_difficulty: None,
                    coworker_difficulty: None,
                    advice_source: None,
                    advisor_model: None,
                    cache_age_ms: None,
                    failure_reason_code: None,
                    agrees_with_coworker: None,
                },
                // Coworker item -> rejected.
                WorkspaceDecisionBadge {
                    item_id: "blg_coworker".to_string(),
                    execution_ref: "wbe_coworker".to_string(),
                    approval_id: "apr_cw".to_string(),
                    task_id: "task_cw".to_string(),
                    subject_digest: digest_c,
                    provider: WorkspaceDecisionAdvisorProvider::Jev,
                    status: WorkspaceDecisionBadgeStatus::Pending,
                    recommended_difficulty: None,
                    coworker_difficulty: None,
                    advice_source: None,
                    advisor_model: None,
                    cache_age_ms: None,
                    failure_reason_code: None,
                    agrees_with_coworker: None,
                },
                // Invalid digest -> rejected.
                WorkspaceDecisionBadge {
                    item_id: "blg_same_title_2".to_string(),
                    execution_ref: "wbe_exec_2".to_string(),
                    approval_id: "apr_2".to_string(),
                    task_id: "task_2".to_string(),
                    subject_digest: "not-a-sha256".to_string(),
                    provider: WorkspaceDecisionAdvisorProvider::Openai,
                    status: WorkspaceDecisionBadgeStatus::Pending,
                    recommended_difficulty: None,
                    coworker_difficulty: None,
                    advice_source: None,
                    advisor_model: None,
                    cache_age_ms: None,
                    failure_reason_code: None,
                    agrees_with_coworker: None,
                },
            ],
            ..WorkspaceChatWork::default()
        };

        let normalized = work.normalized();
        assert_eq!(normalized.decision_badges.len(), 2);
        assert_eq!(normalized.decision_badges[0].item_id, "blg_same_title_1");
        assert_eq!(
            normalized.decision_badges[0].provider,
            WorkspaceDecisionAdvisorProvider::Jev
        );
        assert_eq!(
            normalized.decision_badges[0].status,
            WorkspaceDecisionBadgeStatus::Result
        );
        assert_eq!(
            normalized.decision_badges[0].recommended_difficulty,
            Some(WorkspaceDecisionDifficulty::Hard)
        );
        assert_eq!(normalized.decision_badges[1].item_id, "blg_same_title_2");
        assert_eq!(
            normalized.decision_badges[1].provider,
            WorkspaceDecisionAdvisorProvider::Openai
        );
        assert_eq!(
            normalized.decision_badges[1].status,
            WorkspaceDecisionBadgeStatus::Pending
        );
        assert_eq!(normalized.bounds.decision_badges_omitted, 6);

        // Per-chat cap (32) and global cap (128).
        let mut chats = Vec::new();
        for chat_idx in 0..5u32 {
            let binding = format!("bnd_badge_cap_{chat_idx}");
            let chat_id = WorkspaceChatIdentity::new(
                "default",
                &binding,
                &format!("0196ed00-0000-7000-8000-00000001{chat_idx:04}"),
                &format!("/home/dev/repos/badge-cap-{chat_idx}"),
            )
            .expect("cap identity");
            let mut items = Vec::new();
            let mut badges = Vec::new();
            for item_idx in 0..36u32 {
                let item_id = format!("blg_cap_{chat_idx}_{item_idx:02}");
                let exec_ref = format!("wbe_cap_{chat_idx}_{item_idx:02}");
                items.push(crate::backlog::BacklogItem {
                    item_id: item_id.clone(),
                    binding_id: binding.clone(),
                    revision: 1,
                    title: format!("Task {item_idx}"),
                    acceptance_condition: "Pass".to_string(),
                    delivery_description: "Deliver".to_string(),
                    kind: crate::backlog::BacklogItemKind::Worker,
                    status: crate::backlog::BacklogStatus::Doing,
                    blocked_reason: None,
                    current_execution_ref: Some(exec_ref.clone()),
                    completion_note: None,
                    completion_evidence: None,
                    completed_at_ms: None,
                    created_at_ms: i64::from(item_idx) + 1,
                    updated_at_ms: i64::from(item_idx) + 1,
                });
                badges.push(WorkspaceDecisionBadge {
                    item_id,
                    execution_ref: exec_ref,
                    approval_id: format!("apr_{chat_idx}_{item_idx:02}"),
                    task_id: format!("task_{item_idx:02}"),
                    subject_digest: format!("{item_idx:064x}"),
                    provider: WorkspaceDecisionAdvisorProvider::Jev,
                    status: WorkspaceDecisionBadgeStatus::Pending,
                    recommended_difficulty: None,
                    coworker_difficulty: Some(WorkspaceDecisionDifficulty::Medium),
                    advice_source: None,
                    advisor_model: None,
                    cache_age_ms: None,
                    failure_reason_code: None,
                    agrees_with_coworker: None,
                });
            }
            chats.push(WorkspaceChatWork {
                identity: chat_id,
                availability: WorkspaceChatWorkAvailability::Available,
                items,
                decision_badges: badges,
                ..WorkspaceChatWork::default()
            });
        }
        let snapshot = WorkspaceSnapshot {
            schema_version: WORKSPACE_SNAPSHOT_SCHEMA_VERSION,
            generated_at_ms: 0,
            sampling_policy: WorkspaceSamplingPolicy::default(),
            observation: default_empty_observation_snapshot(),
            chats: Vec::new(),
            native_samples: Vec::new(),
            job_histories: Vec::new(),
            messages: WorkspaceMessagesWindow::default(),
            chat_work: chats,
            bounds: WorkspaceSnapshotBounds::default(),
        }
        .normalized();
        let total_retained: usize = snapshot
            .chat_work
            .iter()
            .map(|entry| entry.decision_badges.len())
            .sum();
        let total_omitted: usize = snapshot
            .chat_work
            .iter()
            .map(|entry| entry.bounds.decision_badges_omitted)
            .sum();
        assert_eq!(
            total_retained,
            MAX_WORKSPACE_CHAT_WORK_DECISION_BADGES_TOTAL
        );
        assert_eq!(
            total_omitted,
            5 * 36 - MAX_WORKSPACE_CHAT_WORK_DECISION_BADGES_TOTAL
        );
    }
}
