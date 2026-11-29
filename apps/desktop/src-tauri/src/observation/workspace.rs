use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs;
use std::future::Future;
use std::io::ErrorKind;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use threadlane_core::observation::{
    bound_workspace_job_histories, bound_workspace_native_samples_per_source,
    current_observation_time_ms, project_safe_workspace_messages, project_workspace_chat_work,
    read_core_state_readonly, reconcile_workspace_native_sample, sanitize_observation_label,
    sanitize_observation_summary, validate_correlation_id, workspace_chat_work_presence_candidates,
    ObservationJob, ObservationJobState, ObservationProcessInstance, ObservationRequest,
    ObservationSnapshotRequest, ReadonlyCoreStateSnapshot, WorkspaceAcceptanceProof,
    WorkspaceAcceptanceStatus, WorkspaceActivityState, WorkspaceAttentionKind,
    WorkspaceAttentionState, WorkspaceAvailabilityState, WorkspaceBacklogPresenceAvailability,
    WorkspaceBacklogPresenceFreshness, WorkspaceBacklogWorkerPresence, WorkspaceCapabilityState,
    WorkspaceChatIdentity, WorkspaceChatSummary, WorkspaceChatWork, WorkspaceChatWorkAvailability,
    WorkspaceConfiguredSelection, WorkspaceCoveredAttention, WorkspaceDecisionBadge,
    WorkspaceExternalResolutionScope, WorkspaceJobHistory, WorkspaceJobSummary,
    WorkspaceMessageCandidateInput, WorkspaceMessageItem, WorkspaceMessageScope,
    WorkspaceMessageSourceOrder, WorkspaceMessagesWindow, WorkspaceNativeSample,
    WorkspaceRecordLinks, WorkspaceSampleReconcileDecision, WorkspaceSamplingPolicy,
    WorkspaceSnapshot, WorkspaceSnapshotBounds, WorkspaceTaskHistory, WorkspaceWorkerExecution,
    MAX_OBSERVATION_JOBS, MAX_WORKSPACE_CHAT_WORK_EXECUTIONS_TOTAL,
    MAX_WORKSPACE_CHAT_WORK_PRESENCE_TOTAL, MAX_WORKSPACE_NATIVE_SAMPLES_PER_SOURCE,
    WORKSPACE_SNAPSHOT_SCHEMA_VERSION,
};
use threadlane_core::MAX_WORKER_PATH_BYTES;
use threadlane_host::ApprovedHostClient;
use threadlane_native::coworker_observation::{
    read_legacy_plan_external_resolutions_readonly, read_scoped_workspace_job_histories,
    LegacyPlanObservationScope, VerifiedLegacyPlanExternalResolutions, WorkspaceHistoryDiagnostic,
    WorkspaceHistoryDiagnosticKind, WorkspaceHistoryStores,
};
use threadlane_native::coworker_workflow::{CoworkerBindingLedger, CoworkerJobRecord};
use threadlane_native::decision_badge::{
    project_verified_decision_badge_readonly, DecisionBadgeLookupScope,
};
use threadlane_native::native_chat_observation::read_workspace_native_samples_readonly;
use threadlane_plans::store::{IndexedPlanObserver, ObservedPlanRevision, PlanObservation};
use threadlane_plans::{PlanRevision, PlanStatus, PlanStore};
use tokio::task::JoinSet;
use tokio::time::{timeout_at, Duration, Instant};

use crate::AppError;

use super::coworker_jobs::load_verified_coworker_ledgers;
use super::diagnostics::{
    ObservationWarningCollector, WARNING_ORIGIN_JOBS, WARNING_ORIGIN_SNAPSHOT,
};
use super::jobs::{
    is_safe_repository_path, resolve_thread_label, FALLBACK_VERIFIED_PROJECT_LABEL,
    MAX_PROJECTED_JOBS, MAX_PROJECTED_PLAN_BYTES, WARN_PLAN_LEDGER_INVALID,
    WARN_PLAN_PROJECTION_PARTIAL,
};
use super::sources::SourceSpec;
use super::{
    physical_store_inode_key, validate_snapshot_request, ObservationService,
    ValidatedSnapshotQuery, MAX_REQUEST_PAGE_LIMIT,
};

const CORE_STATE_DB_FILE_NAME: &str = "state.db";
const MAX_CACHED_NATIVE_SAMPLES_TOTAL: usize = 1_024;

const WARN_NATIVE_SAMPLES_READ_FAILED: &str =
    "Skipped unreadable or invalid native chat samples directory in observation source.";
const WARN_NATIVE_SAMPLE_SCOPE_REJECTED: &str =
    "Rejected native chat sample with non-canonical or overlapping project scope.";
const WARN_NATIVE_SAMPLE_REGRESSED: &str =
    "Ignored stale or regressed native chat sample update in observation source.";
const WARN_COWORKER_SCOPE_REJECTED: &str =
    "Rejected coworker job record whose scope did not match its binding ledger or project root.";

/// Maximum number of host presence calls allowed in flight at once.
const MAX_WORKSPACE_PRESENCE_REFRESH_CONCURRENCY: usize = 8;
/// Per-call host presence timeout in milliseconds.
const WORKSPACE_PRESENCE_REFRESH_PER_CALL_TIMEOUT_MS: u64 = 750;
/// Total host presence refresh timeout in milliseconds.
const WORKSPACE_PRESENCE_REFRESH_TOTAL_TIMEOUT_MS: u64 = 2_500;

/// One internal enrichment request for a current Worker execution or a known Worker execution
/// history row.
///
/// A query may request live presence, bounded runtime metadata, or both. Presence is the only
/// source of liveness; execution metadata never implies a live process.
#[derive(Debug, Clone)]
pub(crate) struct WorkspacePresenceQuery {
    pub(crate) chat_key: String,
    pub(crate) item_id: String,
    pub(crate) execution_ref: String,
    pub(crate) approval_id: String,
    pub(crate) task_id: String,
    pub(crate) expected_session_binding_id: String,
    pub(crate) expected_run_id: String,
    pub(crate) expected_worker_id: String,
    pub(crate) expected_subject_digest: Option<String>,
    pub(crate) expected_task_digest: Option<String>,
    pub(crate) authority_dir: PathBuf,
    pub(crate) sessions_dir: PathBuf,
    pub(crate) binding_id: String,
    pub(crate) thread_uuid: String,
    pub(crate) lookup_presence: bool,
    pub(crate) lookup_terminal_history: bool,
}

/// Synchronous workspace projection plus bounded host presence and Worker execution-metadata work
/// that needs async refresh.
pub(crate) struct WorkspaceSnapshotBundle {
    pub(crate) snapshot: WorkspaceSnapshot,
    pub(crate) presence_queries: Vec<WorkspacePresenceQuery>,
}

/// One actual host presence row and/or verified runtime execution summary keyed by the canonical
/// chat that owns the execution.
pub(crate) struct WorkspacePresenceResult {
    pub(crate) chat_key: String,
    pub(crate) presence: Option<WorkspaceBacklogWorkerPresence>,
    pub(crate) execution: Option<WorkspaceWorkerExecution>,
}

const VERIFIED_PENDING_PLAN_ATTENTION_REASON: &str =
    "The latest recorded published plan referenced by this job has no approval linked to the job.";
const PENDING_PLAN_ATTENTION_NEXT_STEP: &str =
    "Inspect the current plan and approval evidence before deciding whether approval or a revised plan is needed.";

/// Bounded in-memory native sample and verified-title reconciliation cache attached to
/// [`ObservationService`].
///
/// Preserves monotonic `(producer_epoch, backend_process_instance, sequence)` ordering across
/// snapshot refreshes without ever writing files, acquiring locks, or mutating sample timestamps.
/// A separately bounded accepted display title (or clearing tombstone) is retained across transient
/// failed or disconnected observations but never across out-of-order or stale producer updates.
#[derive(Debug, Clone, Default)]
pub(crate) struct BoundedSampleCache {
    inner: Arc<Mutex<BoundedSampleCacheState>>,
}

#[derive(Debug, Default)]
struct BoundedSampleCacheState {
    samples: BTreeMap<String, WorkspaceNativeSample>,
    verified_titles: BTreeMap<String, VerifiedNativeThreadTitle>,
}

/// Last verified exact-chat native title with the producer ordering that proved it.
///
/// A `None` title is an ordered tombstone: a fresh exact-thread read proved that the current title
/// is unknown, so older or equal-time observations must not resurrect it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct VerifiedNativeThreadTitle {
    title: Option<String>,
    producer_epoch: String,
    backend_process_instance: Option<ObservationProcessInstance>,
    sequence: u64,
    observed_at_ms: Option<i64>,
}

impl BoundedSampleCacheState {
    fn observe_verified_title(
        &mut self,
        chat_key: &str,
        sample: &WorkspaceNativeSample,
        reference_now_ms: i64,
    ) {
        let evaluated = sample.evaluate_at(
            reference_now_ms,
            WorkspaceSamplingPolicy::default().stale_threshold_ms,
        );
        if evaluated.effective_availability != WorkspaceAvailabilityState::Available
            || sample.capabilities.exact_thread_read != WorkspaceCapabilityState::Supported
        {
            // Stale, failed, disconnected, or unverified observations never replace a previously
            // verified title and never make unknown data authoritative.
            return;
        }

        let title = sample
            .thread_title
            .as_deref()
            .map(|raw| sanitize_observation_label(raw, ""))
            .filter(|clean| !clean.is_empty());
        let incoming = VerifiedNativeThreadTitle {
            title,
            producer_epoch: sample.producer_epoch.clone(),
            backend_process_instance: sample.backend_process_instance.clone(),
            sequence: sample.sequence,
            observed_at_ms: sample.observed_at_ms,
        };
        let supersedes = self
            .verified_titles
            .get(chat_key)
            .is_none_or(|cached| verified_title_supersedes(cached, &incoming));
        if supersedes {
            // Insert even an unusable title as a tombstone; only ordering metadata that actually
            // supersedes may clear the accepted display title.
            self.verified_titles.insert(chat_key.to_string(), incoming);
        }
    }

    fn verified_title(&self, chat_key: &str) -> Option<String> {
        self.verified_titles
            .get(chat_key)
            .and_then(|verified| verified.title.clone())
    }
}

/// Returns `true` only when `incoming` is newer than the title already proven for this exact chat.
///
/// Within one producer epoch, sequence must strictly increase and the backend process instance must
/// match. Across an epoch rotation, the new observation must carry a strictly newer wall-clock
/// observation time. This rejects out-of-order old-name resurrection after a restart.
fn verified_title_supersedes(
    cached: &VerifiedNativeThreadTitle,
    incoming: &VerifiedNativeThreadTitle,
) -> bool {
    if cached.producer_epoch == incoming.producer_epoch {
        cached.backend_process_instance == incoming.backend_process_instance
            && incoming.sequence > cached.sequence
    } else {
        match (cached.observed_at_ms, incoming.observed_at_ms) {
            (Some(cached_observed), Some(incoming_observed)) => incoming_observed > cached_observed,
            (None, Some(_)) => true,
            _ => false,
        }
    }
}

#[cfg(test)]
mod verified_title_order_tests {
    use super::{verified_title_supersedes, VerifiedNativeThreadTitle};
    use threadlane_core::observation::ObservationProcessInstance;

    fn title(
        epoch: &str,
        process: Option<ObservationProcessInstance>,
        sequence: u64,
        observed_at_ms: Option<i64>,
    ) -> VerifiedNativeThreadTitle {
        VerifiedNativeThreadTitle {
            title: Some("Verified title".to_string()),
            producer_epoch: epoch.to_string(),
            backend_process_instance: process,
            sequence,
            observed_at_ms,
        }
    }

    #[test]
    fn out_of_order_epoch_and_sequence_never_supersede_a_newer_verified_title() {
        let process_one = Some(ObservationProcessInstance {
            pid: 4242,
            boot_id: "boot-title-1".to_string(),
            start_ticks: 101,
        });
        let process_two = Some(ObservationProcessInstance {
            pid: 5151,
            boot_id: "boot-title-1".to_string(),
            start_ticks: 202,
        });
        let cached = title("epoch_two", process_one.clone(), 4, Some(2_000));

        assert!(verified_title_supersedes(
            &cached,
            &title("epoch_two", process_one.clone(), 5, Some(2_001))
        ));
        assert!(!verified_title_supersedes(
            &cached,
            &title("epoch_two", process_one.clone(), 4, Some(2_001))
        ));
        assert!(!verified_title_supersedes(
            &cached,
            &title("epoch_two", process_one.clone(), 3, Some(2_001))
        ));
        assert!(!verified_title_supersedes(
            &cached,
            &title("epoch_two", process_two, 5, Some(2_001))
        ));
        assert!(verified_title_supersedes(
            &cached,
            &title("epoch_three", None, 1, Some(2_001))
        ));
        assert!(!verified_title_supersedes(
            &cached,
            &title("epoch_three", None, 1, Some(2_000))
        ));
        assert!(!verified_title_supersedes(
            &cached,
            &title("epoch_three", None, 1, Some(1_999))
        ));
        assert!(!verified_title_supersedes(
            &cached,
            &title("epoch_three", None, 1, None)
        ));
        assert!(verified_title_supersedes(
            &title("epoch_three", None, 1, None),
            &title("epoch_four", None, 1, Some(1))
        ));
    }
}

impl BoundedSampleCache {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    fn reconcile_source_samples(
        &self,
        source_id: &str,
        reference_now_ms: i64,
        disk_samples_by_key: BTreeMap<String, WorkspaceNativeSample>,
        warnings: &mut Vec<String>,
    ) -> Vec<WorkspaceNativeSample> {
        let mut state = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());

        // Prune cached entries for this source whose sidecar is no longer present on disk.
        state.samples.retain(|key, existing| {
            existing.chat_identity.source_id != source_id || disk_samples_by_key.contains_key(key)
        });

        let mut reconciled = Vec::with_capacity(disk_samples_by_key.len());
        for (chat_key, candidate) in disk_samples_by_key {
            let chosen = match state.samples.get(&chat_key) {
                None => {
                    state.samples.insert(chat_key.clone(), candidate.clone());
                    candidate
                }
                Some(existing) => {
                    match reconcile_workspace_native_sample(Some(existing), &candidate) {
                        WorkspaceSampleReconcileDecision::AcceptedInitial
                        | WorkspaceSampleReconcileDecision::AcceptedNextSequence
                        | WorkspaceSampleReconcileDecision::AcceptedNewEpoch => {
                            state.samples.insert(chat_key.clone(), candidate.clone());
                            candidate
                        }
                        WorkspaceSampleReconcileDecision::RejectedDuplicateSequence => {
                            existing.clone()
                        }
                        WorkspaceSampleReconcileDecision::RejectedStaleSequence
                        | WorkspaceSampleReconcileDecision::RejectedStaleEpoch
                        | WorkspaceSampleReconcileDecision::RejectedEpochProcessMismatch => {
                            push_unique_string_warning(warnings, WARN_NATIVE_SAMPLE_REGRESSED);
                            existing.clone()
                        }
                        WorkspaceSampleReconcileDecision::RejectedInvalidSample
                        | WorkspaceSampleReconcileDecision::RejectedMismatchedIdentity => {
                            push_unique_string_warning(warnings, WARN_NATIVE_SAMPLE_REGRESSED);
                            continue;
                        }
                    }
                }
            };
            state.observe_verified_title(&chat_key, &chosen, reference_now_ms);
            reconciled.push(chosen);
        }

        enforce_cache_bounds(&mut state.samples);
        // Drop tombstones/titles whose bounded sample entry no longer exists. Snapshot the stale
        // keys first so the mutable removal never also borrows `samples`.
        let stale_title_keys: Vec<String> = state
            .verified_titles
            .keys()
            .filter(|key| !state.samples.contains_key(*key))
            .cloned()
            .collect();
        for key in stale_title_keys {
            state.verified_titles.remove(&key);
        }
        reconciled
    }

    fn verified_title(&self, chat_key: &str) -> Option<String> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .verified_title(chat_key)
    }
}

fn enforce_cache_bounds(cache: &mut BTreeMap<String, WorkspaceNativeSample>) {
    let mut keys_by_source: BTreeMap<String, Vec<(Option<i64>, u64, String)>> = BTreeMap::new();
    for (key, sample) in cache.iter() {
        keys_by_source
            .entry(sample.chat_identity.source_id.clone())
            .or_default()
            .push((sample.observed_at_ms, sample.sequence, key.clone()));
    }

    for entries in keys_by_source.values_mut() {
        if entries.len() > MAX_WORKSPACE_NATIVE_SAMPLES_PER_SOURCE {
            entries.sort_by(|left, right| {
                right
                    .0
                    .unwrap_or(i64::MIN)
                    .cmp(&left.0.unwrap_or(i64::MIN))
                    .then_with(|| right.1.cmp(&left.1))
                    .then_with(|| left.2.cmp(&right.2))
            });
            for (_, _, evicted_key) in entries.drain(MAX_WORKSPACE_NATIVE_SAMPLES_PER_SOURCE..) {
                cache.remove(&evicted_key);
            }
        }
    }

    if cache.len() > MAX_CACHED_NATIVE_SAMPLES_TOTAL {
        let mut all_entries: Vec<(Option<i64>, u64, String)> = cache
            .iter()
            .map(|(k, s)| (s.observed_at_ms, s.sequence, k.clone()))
            .collect();
        all_entries.sort_by(|left, right| {
            right
                .0
                .unwrap_or(i64::MIN)
                .cmp(&left.0.unwrap_or(i64::MIN))
                .then_with(|| right.1.cmp(&left.1))
                .then_with(|| left.2.cmp(&right.2))
        });
        for (_, _, evicted_key) in all_entries.drain(MAX_CACHED_NATIVE_SAMPLES_TOTAL..) {
            cache.remove(&evicted_key);
        }
    }
}

impl ObservationService {
    /// Projects a bounded, read-only [`WorkspaceSnapshot`] across configured and linked sources.
    ///
    /// Preserves the embedded legacy [`ObservationSnapshot`] contract while populating canonical
    /// `chats`, `native_samples`, `job_histories`, safe `messages`, and truncation `bounds`
    /// without creating directories, lockfiles, WAL sidecars, or mutating sample timestamps.
    pub(crate) fn workspace_snapshot(
        &self,
        request: Option<ObservationSnapshotRequest>,
    ) -> Result<WorkspaceSnapshot, AppError> {
        Ok(self.workspace_snapshot_bundle(request)?.snapshot)
    }

    /// Projects the synchronous workspace snapshot plus bounded presence and Worker execution
    /// metadata work for async refresh.
    pub(crate) fn workspace_snapshot_bundle(
        &self,
        request: Option<ObservationSnapshotRequest>,
    ) -> Result<WorkspaceSnapshotBundle, AppError> {
        let query = validate_snapshot_request(request.as_ref())?;
        let mut observation = self.snapshot(request)?;
        let generated_at_ms = observation.generated_at_ms;

        let registry = self.registry.clone();
        let inventory = registry.inventory();
        let mut chat_inventory_incomplete = inventory.chat_inventory_incomplete;

        let mut warning_collector = ObservationWarningCollector::new();
        seed_warning_collector_from_observation(&mut warning_collector, &observation);
        warning_collector.extend_inventory(inventory.warnings);

        let mut all_native_samples: Vec<WorkspaceNativeSample> = Vec::new();
        let mut native_samples_omitted = 0usize;
        let mut all_chats: BTreeMap<String, WorkspaceChatSummary> = BTreeMap::new();
        let mut all_chat_recency: BTreeMap<String, Option<i64>> = BTreeMap::new();
        let mut all_chat_work: Vec<WorkspaceChatWork> = Vec::new();
        let mut presence_queries: Vec<WorkspacePresenceQuery> = Vec::new();
        let mut all_job_histories: Vec<WorkspaceJobHistory> = Vec::new();
        let mut job_histories_omitted = 0usize;
        let mut message_candidates: Vec<WorkspaceMessageCandidateInput> = Vec::new();
        let mut invalid_messages_omitted = 0usize;

        // Track verified chat scopes by `(source_id, job_id)` and `(source_id, binding_id, thread_uuid)`
        // for strictly validated request/journal message correlation.
        let mut chat_by_source_job: BTreeMap<(String, String), WorkspaceChatIdentity> =
            BTreeMap::new();
        let mut chats_by_source_binding_thread: BTreeMap<
            (String, String, String),
            Vec<WorkspaceChatIdentity>,
        > = BTreeMap::new();

        let mut seen_source_ids = BTreeSet::new();
        let mut seen_physical_stores = BTreeSet::new();
        #[cfg(unix)]
        let mut seen_store_inodes = BTreeSet::new();

        for spec in &inventory.specs {
            if let Some(ref target_source_id) = query.source_id {
                if &spec.source.id != target_source_id {
                    continue;
                }
            }
            if !seen_source_ids.insert(spec.source.id.clone()) {
                continue;
            }
            if !seen_physical_stores.insert((
                spec.plans_dir.clone(),
                spec.authority_dir.clone(),
                spec.sessions_dir.clone(),
            )) {
                continue;
            }
            #[cfg(unix)]
            if let Some(inode_key) = physical_store_inode_key(spec) {
                if !seen_store_inodes.insert(inode_key) {
                    continue;
                }
            }

            chat_inventory_incomplete |= project_single_source_workspace(
                spec,
                &query,
                generated_at_ms,
                &observation.jobs,
                &observation.requests,
                &self.sample_cache,
                &mut warning_collector,
                &mut all_native_samples,
                &mut native_samples_omitted,
                &mut all_chats,
                &mut all_chat_recency,
                &mut all_chat_work,
                &mut presence_queries,
                &mut all_job_histories,
                &mut job_histories_omitted,
                &mut message_candidates,
                &mut chat_by_source_job,
                &mut chats_by_source_binding_thread,
            );
        }

        // Append safe journal summaries from already-validated projected requests.
        collect_request_journal_message_candidates(
            &observation.requests,
            &query,
            &chat_by_source_job,
            &chats_by_source_binding_thread,
            &mut message_candidates,
        );

        reconcile_observation_jobs_with_external_resolutions(
            &mut observation.jobs,
            &all_job_histories,
        );

        let (bounded_samples, extra_samples_omitted) =
            bound_workspace_native_samples_per_source(all_native_samples);
        native_samples_omitted = native_samples_omitted.saturating_add(extra_samples_omitted);

        let (bounded_histories, extra_histories_omitted) =
            bound_workspace_job_histories(all_job_histories);
        job_histories_omitted = job_histories_omitted.saturating_add(extra_histories_omitted);

        // If `query.job_id` is active, scope chats, chat work, and native samples to the target job's
        // verified chat.
        let (retained_chats, retained_chat_work, retained_samples) = if query.job_id.is_some() {
            let allowed_chat_keys: BTreeSet<String> = bounded_histories
                .iter()
                .filter_map(|h| h.job.chat_identity.as_ref()?.canonical_key())
                .collect();
            let chats = all_chats
                .into_iter()
                .filter(|(k, _)| allowed_chat_keys.contains(k))
                .map(|(_, v)| v)
                .collect();
            let chat_work = all_chat_work
                .into_iter()
                .filter(|work| {
                    work.identity
                        .canonical_key()
                        .is_some_and(|key| allowed_chat_keys.contains(&key))
                })
                .collect();
            let samples = bounded_samples
                .into_iter()
                .filter(|s| {
                    s.chat_identity
                        .canonical_key()
                        .is_some_and(|k| allowed_chat_keys.contains(&k))
                })
                .collect();
            (chats, chat_work, samples)
        } else {
            (
                all_chats.into_values().collect(),
                all_chat_work,
                bounded_samples,
            )
        };

        let messages = build_safe_messages_window(
            message_candidates,
            &mut invalid_messages_omitted,
            &mut warning_collector,
        );

        let (warnings, warning_contexts) = warning_collector.finish();
        observation.warnings = warnings;
        observation.warning_contexts = warning_contexts;

        let jobs_capped =
            observation.jobs_has_more || observation.jobs.len() > MAX_OBSERVATION_JOBS;
        let requests_capped = (observation.has_more && query.limit >= MAX_REQUEST_PAGE_LIMIT)
            || observation.requests.len() > MAX_REQUEST_PAGE_LIMIT;

        let snapshot = WorkspaceSnapshot {
            schema_version: WORKSPACE_SNAPSHOT_SCHEMA_VERSION,
            generated_at_ms,
            sampling_policy: WorkspaceSamplingPolicy::default(),
            observation,
            chats: retained_chats,
            native_samples: retained_samples,
            job_histories: bounded_histories,
            bounds: WorkspaceSnapshotBounds {
                chat_inventory_incomplete,
                native_samples_omitted,
                job_histories_omitted,
                messages_omitted: messages
                    .omitted_count
                    .saturating_add(invalid_messages_omitted),
                requests_capped,
                jobs_capped,
            },
            messages,
            chat_work: retained_chat_work,
        }
        .normalized();

        // Enrichment work is prepared only for records that survived job filtering and the
        // per-chat/all-chat bounds. Dropped records are already counted in their truthful bounds.
        let mut retained_presence_keys: BTreeSet<(String, String)> = BTreeSet::new();
        let mut retained_execution_keys: BTreeSet<(String, String, String)> = BTreeSet::new();
        for work in &snapshot.chat_work {
            let Some(chat_key) = work.identity.canonical_key() else {
                continue;
            };
            for item in &work.items {
                retained_presence_keys.insert((chat_key.clone(), item.item_id.clone()));
            }
            for execution in &work.worker_executions {
                retained_execution_keys.insert((
                    chat_key.clone(),
                    execution.item_id.clone(),
                    execution.execution_ref.clone(),
                ));
            }
        }
        presence_queries.retain(|query| {
            (query.lookup_presence
                && retained_presence_keys
                    .contains(&(query.chat_key.clone(), query.item_id.clone())))
                || (query.lookup_terminal_history
                    && retained_execution_keys.contains(&(
                        query.chat_key.clone(),
                        query.item_id.clone(),
                        query.execution_ref.clone(),
                    )))
        });
        let prepared_presence = prepare_workspace_presence_queries(presence_queries);
        let mut snapshot = snapshot;
        for (chat_key, omitted) in &prepared_presence.omitted_by_chat {
            if let Some(work) = snapshot
                .chat_work
                .iter_mut()
                .find(|work| work.identity.canonical_key().as_deref() == Some(chat_key.as_str()))
            {
                work.bounds.presence_omitted =
                    work.bounds.presence_omitted.saturating_add(*omitted);
            }
        }
        let mut snapshot = snapshot.normalized();
        restore_durable_chat_recency(&mut snapshot, &all_chat_recency);

        Ok(WorkspaceSnapshotBundle {
            snapshot,
            presence_queries: prepared_presence.retained,
        })
    }
}

#[allow(clippy::too_many_arguments)]
fn project_single_source_workspace(
    spec: &SourceSpec,
    query: &ValidatedSnapshotQuery,
    generated_at_ms: i64,
    projected_jobs: &[ObservationJob],
    projected_requests: &[ObservationRequest],
    sample_cache: &BoundedSampleCache,
    warning_collector: &mut ObservationWarningCollector,
    all_native_samples: &mut Vec<WorkspaceNativeSample>,
    native_samples_omitted: &mut usize,
    all_chats: &mut BTreeMap<String, WorkspaceChatSummary>,
    all_chat_recency: &mut BTreeMap<String, Option<i64>>,
    all_chat_work: &mut Vec<WorkspaceChatWork>,
    presence_queries: &mut Vec<WorkspacePresenceQuery>,
    all_job_histories: &mut Vec<WorkspaceJobHistory>,
    job_histories_omitted: &mut usize,
    message_candidates: &mut Vec<WorkspaceMessageCandidateInput>,
    chat_by_source_job: &mut BTreeMap<(String, String), WorkspaceChatIdentity>,
    chats_by_source_binding_thread: &mut BTreeMap<
        (String, String, String),
        Vec<WorkspaceChatIdentity>,
    >,
) -> bool {
    let source_id = &spec.source.id;
    let (core_states, mut chat_inventory_incomplete) = load_source_core_states_readonly(spec);

    // 1. Read native samples across deduplicated runtime_state_dirs in strictly read-only mode.
    let (source_samples, source_samples_omitted, sample_inventory_incomplete, sample_warnings) =
        read_and_reconcile_source_native_samples(spec, generated_at_ms, sample_cache);
    chat_inventory_incomplete |= sample_inventory_incomplete;
    *native_samples_omitted = native_samples_omitted.saturating_add(source_samples_omitted);
    warning_collector.extend_source(source_id, WARNING_ORIGIN_SNAPSHOT, sample_warnings);

    // 2. Discover candidate four-part chat identities strictly from:
    //    (a) verified full native sample identities,
    //    (b) trusted SourceSpec hints when ALL components exist,
    //    (c) verified coworker ledgers or already-projected scoped jobs with verified binding,
    //        thread_uuid, and canonical project scope.
    let mut candidate_chats: BTreeMap<String, WorkspaceChatIdentity> = BTreeMap::new();

    for sample in &source_samples {
        if let Some(key) = sample.chat_identity.canonical_key() {
            candidate_chats.insert(key, sample.chat_identity.clone());
        }
    }

    if let (Some(project_root), Some(binding_id), Some(thread_uuid)) = (
        spec.project_root_hint.as_ref(),
        spec.binding_id_hint.as_deref(),
        spec.thread_uuid_hint.as_deref(),
    ) {
        if let Some(identity) = project_root
            .to_str()
            .and_then(|p| verified_chat_identity_for_spec(spec, binding_id, thread_uuid, p))
        {
            if let Some(key) = identity.canonical_key() {
                candidate_chats.insert(key, identity);
            }
        }
    }

    let mut coworker_warnings = Vec::new();
    let coworker_ledgers = load_verified_coworker_ledgers(&spec.plans_dir, &mut coworker_warnings);
    warning_collector.extend_source(source_id, WARNING_ORIGIN_JOBS, coworker_warnings);

    let mut coworker_ledger_job_ids: BTreeSet<String> = BTreeSet::new();
    let mut coworker_jobs_by_id: BTreeMap<String, CoworkerJobRecord> = BTreeMap::new();
    collect_coworker_ledger_identities(
        spec,
        &coworker_ledgers,
        &mut candidate_chats,
        &mut coworker_ledger_job_ids,
        &mut coworker_jobs_by_id,
        warning_collector,
    );

    // Legacy-only projected jobs (excluding any coworker ledger jobs so tampered/unknown coworker
    // records never bypass ledger scope checks).
    for job in projected_jobs
        .iter()
        .filter(|j| &j.source_id == source_id && !coworker_ledger_job_ids.contains(&j.id))
    {
        if let (Some(binding_id), Some(thread_uuid), Some(project_path)) = (
            job.binding_id.as_deref(),
            job.thread_uuid.as_deref(),
            job.project_path.as_deref(),
        ) {
            if let Some(identity) =
                verified_chat_identity_for_spec(spec, binding_id, thread_uuid, project_path)
            {
                if let Some(key) = identity.canonical_key() {
                    candidate_chats.insert(key, identity);
                }
            }
        }
    }

    all_native_samples.extend(source_samples.iter().cloned());

    let samples_by_chat_key: BTreeMap<String, &WorkspaceNativeSample> = source_samples
        .iter()
        .filter_map(|s| Some((s.chat_identity.canonical_key()?, s)))
        .collect();

    // Look up the exact frozen revisions referenced by verified job histories.
    let mut plan_revisions = WorkspacePlanRevisions::open(&spec.plans_dir);

    let stores = WorkspaceHistoryStores::new(&spec.plans_dir)
        .with_authority_dir(&spec.authority_dir)
        .with_sessions_dir(&spec.sessions_dir);

    let mut native_projected_job_ids: BTreeSet<String> = BTreeSet::new();
    let mut deduped_plan_ids: BTreeSet<String> = BTreeSet::new();
    let mut chat_job_stats: BTreeMap<String, ChatJobStats> = BTreeMap::new();

    // 3. Read scoped coworker job histories for every verified chat identity.
    for (chat_key, identity) in &candidate_chats {
        register_verified_chat_lookup(identity, chats_by_source_binding_thread);

        match read_scoped_workspace_job_histories(identity, &stores) {
            Ok(scoped_read) => {
                *job_histories_omitted =
                    job_histories_omitted.saturating_add(scoped_read.jobs_omitted);
                record_history_diagnostics(source_id, &scoped_read.diagnostics, warning_collector);

                let stats = chat_job_stats.entry(chat_key.clone()).or_default();
                for mut history in scoped_read.jobs {
                    let job_id = history.job.job_id.clone();
                    stats.observe_history(&history);
                    chat_by_source_job
                        .insert((source_id.clone(), job_id.clone()), identity.clone());

                    if let Some(ref plan_id) = history.links.source_plan_id {
                        deduped_plan_ids.insert(plan_id.clone());
                    }

                    attach_correlated_request_ids(&mut history, projected_requests);

                    if query
                        .job_id
                        .as_ref()
                        .is_none_or(|target_job_id| target_job_id == &job_id)
                    {
                        collect_coworker_job_message_candidates(
                            identity,
                            &history,
                            coworker_jobs_by_id.get(&job_id),
                            &mut plan_revisions,
                            message_candidates,
                        );
                        if native_projected_job_ids.insert(job_id) {
                            all_job_histories.push(history);
                        }
                    } else {
                        native_projected_job_ids.insert(job_id);
                    }
                }
            }
            Err(diag) => {
                record_history_diagnostics(source_id, &[diag], warning_collector);
            }
        }
    }

    // 4. Seed fallback histories for genuine legacy-only plan/host jobs that were not projected
    //    or deduplicated by native coworker job history. Legacy completion NEVER claims verified
    //    acceptance proof.
    for legacy_job in projected_jobs.iter().filter(|j| &j.source_id == source_id) {
        if coworker_ledger_job_ids.contains(&legacy_job.id)
            || native_projected_job_ids.contains(&legacy_job.id)
            || deduped_plan_ids.contains(&legacy_job.id)
        {
            continue;
        }

        let mut pending_approval_verified = false;
        let verified_chat = match (
            legacy_job.binding_id.as_deref(),
            legacy_job.thread_uuid.as_deref(),
            legacy_job.project_path.as_deref(),
        ) {
            (Some(b), Some(t), Some(p)) => verified_chat_identity_for_spec(spec, b, t, p),
            _ => {
                // Published legacy plans without an approval omit `thread_uuid` and
                // `project_path`. Attach only the unique independently verified full chat
                // identity owned by the frozen plan revision's control binding.
                let fallback = resolve_legacy_pending_approval_chat(
                    spec,
                    legacy_job,
                    &candidate_chats,
                    &mut plan_revisions,
                );
                pending_approval_verified = fallback.is_some();
                fallback
            }
        };

        let legacy_task_ids: Vec<String> = legacy_job
            .tasks
            .iter()
            .map(|task| task.id.clone())
            .collect();
        let verified_external_resolutions = match (
            verified_chat.as_ref(),
            legacy_job.binding_id.as_deref(),
            legacy_job.thread_uuid.as_deref(),
            legacy_job.project_path.as_deref(),
            legacy_job.plan_id.as_deref(),
            legacy_job.plan_revision,
        ) {
            (
                Some(chat_identity),
                Some(binding_id),
                Some(thread_uuid),
                Some(project_scope),
                Some(plan_id),
                Some(plan_revision),
            ) => {
                let scope = LegacyPlanObservationScope {
                    binding_id,
                    thread_uuid,
                    canonical_project_scope: project_scope,
                    plan_id,
                    plan_revision,
                    task_ids: &legacy_task_ids,
                };
                match read_legacy_plan_external_resolutions_readonly(chat_identity, &stores, &scope)
                {
                    Ok(verified) => {
                        record_history_diagnostics(
                            source_id,
                            verified.diagnostics(),
                            warning_collector,
                        );
                        Some(verified)
                    }
                    Err(diag) => {
                        record_history_diagnostics(source_id, &[diag], warning_collector);
                        None
                    }
                }
            }
            _ => None,
        };
        let mut legacy_history = build_legacy_fallback_job_history_with_pending_approval(
            legacy_job,
            verified_chat,
            verified_external_resolutions.as_ref(),
            pending_approval_verified,
        );
        attach_correlated_request_ids(&mut legacy_history, projected_requests);

        if let Some(ref chat_id) = legacy_history.job.chat_identity {
            if let Some(chat_key) = chat_id.canonical_key() {
                chat_job_stats
                    .entry(chat_key)
                    .or_default()
                    .observe_history(&legacy_history);
                chat_by_source_job
                    .insert((source_id.clone(), legacy_job.id.clone()), chat_id.clone());
            }
        }

        if query
            .job_id
            .as_ref()
            .is_none_or(|target_job_id| target_job_id == &legacy_job.id)
        {
            collect_legacy_job_message_candidates(legacy_job, &legacy_history, message_candidates);
            all_job_histories.push(legacy_history);
        }
    }

    if let Some(warning) = plan_revisions.warning() {
        warning_collector.extend_source(source_id, WARNING_ORIGIN_JOBS, [warning.to_owned()]);
    }

    // 5. Assemble canonical WorkspaceChatSummary entries (including verified jobless native chats).
    let mut binding_thread_counts: BTreeMap<(String, String), usize> = BTreeMap::new();
    for identity in candidate_chats.values() {
        *binding_thread_counts
            .entry((identity.binding_id.clone(), identity.thread_uuid.clone()))
            .or_default() += 1;
    }
    // A binding alone does not provide a verified project scope for a chat row.
    // It still proves that chat discovery could not account for the entire runtime.
    chat_inventory_incomplete |=
        core_states
            .iter()
            .flat_map(|state| &state.bindings)
            .any(|binding| {
                !binding_thread_counts
                    .contains_key(&(binding.binding_id.clone(), binding.thread_uuid.clone()))
            });
    for (chat_key, identity) in candidate_chats {
        let stats = chat_job_stats.remove(&chat_key).unwrap_or_default();
        let native_sample = samples_by_chat_key.get(&chat_key).copied();

        let mut chat_work = if binding_thread_counts
            .get(&(identity.binding_id.clone(), identity.thread_uuid.clone()))
            .copied()
            .unwrap_or(0)
            == 1
        {
            project_workspace_chat_work(&identity, &core_states)
        } else {
            WorkspaceChatWork {
                identity: identity.clone(),
                availability: WorkspaceChatWorkAvailability::Unavailable,
                ..WorkspaceChatWork::default()
            }
        };
        if chat_work.availability == WorkspaceChatWorkAvailability::Available {
            let mut decision_badges = project_workspace_chat_decision_badges(
                &identity,
                &core_states,
                &chat_work.items,
                &spec.plans_dir,
                &spec.authority_dir,
            );
            if !decision_badges.is_empty() {
                chat_work.decision_badges.append(&mut decision_badges);
                chat_work = chat_work.normalized();
            }

            let presence_candidates =
                workspace_chat_work_presence_candidates(&identity, &core_states, &chat_work.items);
            for candidate in presence_candidates.candidates {
                presence_queries.push(WorkspacePresenceQuery {
                    chat_key: chat_key.clone(),
                    item_id: candidate.item_id,
                    execution_ref: candidate.execution_ref,
                    approval_id: candidate.approval_id,
                    task_id: candidate.task_id,
                    expected_session_binding_id: candidate.session_binding_id,
                    expected_run_id: candidate.run_id,
                    expected_worker_id: candidate.worker_id,
                    expected_subject_digest: None,
                    expected_task_digest: None,
                    authority_dir: spec.authority_dir.clone(),
                    sessions_dir: spec.sessions_dir.clone(),
                    binding_id: identity.binding_id.clone(),
                    thread_uuid: identity.thread_uuid.clone(),
                    lookup_presence: true,
                    lookup_terminal_history: false,
                });
            }
        }

        for execution in &chat_work.worker_executions {
            let authority = core_states
                .iter()
                .filter(|state| {
                    state.bindings.iter().any(|binding| {
                        binding.binding_id == identity.binding_id
                            && binding.thread_uuid == identity.thread_uuid
                    })
                })
                .flat_map(|state| state.backlog_worker_executions.iter())
                .find(|candidate| {
                    candidate.binding_id == identity.binding_id
                        && candidate.item_id == execution.item_id
                        && candidate.execution_ref == execution.execution_ref
                })
                .map(|candidate| &candidate.authority);
            presence_queries.push(WorkspacePresenceQuery {
                chat_key: chat_key.clone(),
                item_id: execution.item_id.clone(),
                execution_ref: execution.execution_ref.clone(),
                approval_id: execution.approval_id.clone(),
                task_id: execution.task_id.clone(),
                expected_session_binding_id: execution.session_binding_id.clone(),
                expected_run_id: execution.run_id.clone(),
                expected_worker_id: execution.worker_id.clone(),
                expected_subject_digest: authority
                    .map(|authority| authority.subject_digest.clone()),
                expected_task_digest: authority.map(|authority| authority.task_digest.clone()),
                authority_dir: spec.authority_dir.clone(),
                sessions_dir: spec.sessions_dir.clone(),
                binding_id: identity.binding_id.clone(),
                thread_uuid: identity.thread_uuid.clone(),
                lookup_presence: false,
                lookup_terminal_history: true,
            });
        }

        let updated_at_ms =
            chat_summary_updated_at_ms(stats.max_updated_at_ms, &identity, &chat_work);
        all_chat_recency.insert(chat_key.clone(), updated_at_ms);
        all_chat_work.push(chat_work);

        let thread_label = resolve_verified_chat_thread_label(
            &identity,
            sample_cache,
            &core_states,
            projected_jobs,
            projected_requests,
        );
        let project_label = derive_project_label(&identity.canonical_project_scope);

        let (availability, activity, configured_selection) = match native_sample {
            Some(sample) => {
                let eval = sample.evaluate_at(
                    generated_at_ms,
                    WorkspaceSamplingPolicy::default().stale_threshold_ms,
                );
                (
                    eval.effective_availability,
                    eval.effective_activity,
                    eval.effective_configured_selection,
                )
            }
            None => (
                WorkspaceAvailabilityState::Unavailable,
                WorkspaceActivityState::Unknown,
                WorkspaceConfiguredSelection::unavailable(),
            ),
        };

        let summary = WorkspaceChatSummary {
            identity,
            thread_label,
            project_label,
            availability,
            activity,
            configured_selection,
            active_job_count: stats.active_job_count,
            attention_count: stats.attention_count,
            updated_at_ms,
        }
        .normalized();

        all_chats.insert(chat_key, summary);
    }
    chat_inventory_incomplete
}

/// Projects verified, read-only shadow decision advisor badges for retained Worker items in one
/// canonical chat.
///
/// Only the item's exact `current_execution_ref` is inspected. Conflicting execution authority
/// rows across core snapshots fail closed (no badge). Missing, skipped, disabled, unavailable,
/// truncated, or cross-scope Forecast A / advice files emit no badge and never mutate disk state.
fn project_workspace_chat_decision_badges(
    identity: &WorkspaceChatIdentity,
    core_states: &[ReadonlyCoreStateSnapshot],
    items: &[threadlane_core::BacklogItem],
    plans_dir: &Path,
    authority_dir: &Path,
) -> Vec<WorkspaceDecisionBadge> {
    let matching_states: Vec<&ReadonlyCoreStateSnapshot> = core_states
        .iter()
        .filter(|state| {
            state.bindings.iter().any(|binding| {
                binding.binding_id == identity.binding_id
                    && binding.thread_uuid == identity.thread_uuid
            })
        })
        .collect();
    if matching_states.is_empty() {
        return Vec::new();
    }

    let mut badges = Vec::new();
    for item in items {
        if item.binding_id != identity.binding_id
            || item.kind != threadlane_core::BacklogItemKind::Worker
        {
            continue;
        }
        let Some(execution_ref) = item.current_execution_ref.as_deref() else {
            continue;
        };

        let mut matching_authorities: Vec<&threadlane_core::WorkerBacklogAuthority> = Vec::new();
        for state in &matching_states {
            for execution in &state.backlog_worker_executions {
                if execution.binding_id == identity.binding_id
                    && execution.item_id == item.item_id
                    && execution.execution_ref == execution_ref
                {
                    matching_authorities.push(&execution.authority);
                }
            }
        }
        let Some(first_authority) = matching_authorities.first().copied() else {
            continue;
        };
        if matching_authorities
            .iter()
            .any(|other| *other != first_authority)
        {
            continue;
        }

        if let Some(badge) = project_verified_decision_badge_readonly(DecisionBadgeLookupScope {
            plans_dir,
            authority_dir,
            binding_id: &identity.binding_id,
            thread_uuid: &identity.thread_uuid,
            canonical_project_scope: &identity.canonical_project_scope,
            item_id: &item.item_id,
            execution_ref,
            authority: first_authority,
        }) {
            badges.push(badge);
        }
    }
    badges
}

#[derive(Debug, Default)]
struct ChatJobStats {
    active_job_count: usize,
    attention_count: usize,
    max_updated_at_ms: Option<i64>,
}

impl ChatJobStats {
    fn observe_history(&mut self, history: &WorkspaceJobHistory) {
        let is_active = matches!(
            history.job.state,
            ObservationJobState::Planning
                | ObservationJobState::Ready
                | ObservationJobState::Running
                | ObservationJobState::Reviewing
                | ObservationJobState::NeedsUser
        );
        if is_active {
            self.active_job_count += 1;
        }
        let has_explicit_attention = history.current_attention.as_ref().is_some_and(|attn| {
            !matches!(
                attn.kind,
                WorkspaceAttentionKind::None | WorkspaceAttentionKind::Unknown
            )
        });
        let has_task_attention = history.tasks.iter().any(|task| {
            task.current_attention.as_ref().is_some_and(|attn| {
                !matches!(
                    attn.kind,
                    WorkspaceAttentionKind::None | WorkspaceAttentionKind::Unknown
                )
            })
        });
        let covered_by_full_external_resolution = history.external_resolutions.iter().any(|res| {
            res.applicability.is_applicable() && res.scope == WorkspaceExternalResolutionScope::Job
        });
        let needs_attention = has_explicit_attention
            || has_task_attention
            || (history.job.state == ObservationJobState::NeedsUser
                && !covered_by_full_external_resolution);
        if needs_attention {
            self.attention_count += 1;
        }
        if let Some(ts) = history.job.updated_at_ms {
            if self.max_updated_at_ms.is_none_or(|prev| ts > prev) {
                self.max_updated_at_ms = Some(ts);
            }
        }
    }
}

/// Folds durable conversation activity into one chat summary timestamp.
///
/// Native sample observation times describe collector freshness, not conversation activity, so they
/// never contribute here. Only the already-scoped job-history timestamp plus durable backlog items
/// and history events from the exact same source/binding/thread identity may advance the summary.
/// Older durable timestamps never rewind an already newer summary, and a chat without durable
/// activity keeps an honest `None`.
fn chat_summary_updated_at_ms(
    current: Option<i64>,
    identity: &WorkspaceChatIdentity,
    chat_work: &WorkspaceChatWork,
) -> Option<i64> {
    if chat_work.availability != WorkspaceChatWorkAvailability::Available
        || chat_work.identity != *identity
    {
        return current;
    }

    let mut updated_at_ms = current;
    for item in &chat_work.items {
        if item.binding_id != identity.binding_id {
            continue;
        }
        updated_at_ms = updated_at_ms.max(Some(item.updated_at_ms));
    }
    for event in &chat_work.events {
        updated_at_ms = updated_at_ms.max(Some(event.recorded_at_ms));
    }
    updated_at_ms
}

/// Restores durable conversation recency after general snapshot normalization.
///
/// General normalization re-derives live chat fields from native samples and may also seed sample-
/// only chats. That pass must not turn observation freshness into conversation activity, so the
/// already-computed durable timestamp map is authoritative here. Chats absent from the map were
/// observed without durable activity and keep an honest `None`.
fn restore_durable_chat_recency(
    snapshot: &mut WorkspaceSnapshot,
    durable_recency_by_chat: &BTreeMap<String, Option<i64>>,
) {
    for chat in &mut snapshot.chats {
        let Some(chat_key) = chat.identity.canonical_key() else {
            continue;
        };
        chat.updated_at_ms = durable_recency_by_chat
            .get(&chat_key)
            .copied()
            .flatten()
            .filter(|&updated_at_ms| updated_at_ms > 0);
    }
}

/// Applies the same store-verified external-resolution result to legacy `ObservationJob` reads.
///
/// Only an applicable full-job receipt that leaves no current attention replaces the projection
/// state with `unknown` plus the separate logical `resolved_externally` execution token. It never
/// fabricates `completed`, `verified_accepted`, worker outcomes, task stages, or delivery/ACK state.
fn reconcile_observation_jobs_with_external_resolutions(
    observation_jobs: &mut [ObservationJob],
    histories: &[WorkspaceJobHistory],
) {
    for observation_job in observation_jobs.iter_mut() {
        if observation_job.state == ObservationJobState::Completed {
            continue;
        }
        let Some(history) = histories.iter().find(|history| {
            history.job.source_id == observation_job.source_id
                && history.job.job_id == observation_job.id
        }) else {
            continue;
        };
        let has_applicable_full_receipt = history.external_resolutions.iter().any(|resolution| {
            resolution.applicability.is_applicable()
                && resolution.scope == WorkspaceExternalResolutionScope::Job
        });
        if !has_applicable_full_receipt
            || history.current_attention.is_some()
            || history
                .tasks
                .iter()
                .any(|task| task.current_attention.is_some())
        {
            continue;
        }
        observation_job.state = ObservationJobState::Unknown;
        observation_job.execution_status = "resolved_externally".to_string();
    }
}

fn read_and_reconcile_source_native_samples(
    spec: &SourceSpec,
    generated_at_ms: i64,
    sample_cache: &BoundedSampleCache,
) -> (Vec<WorkspaceNativeSample>, usize, bool, Vec<String>) {
    let mut disk_samples_by_key: BTreeMap<String, WorkspaceNativeSample> = BTreeMap::new();
    let mut omitted = 0usize;
    let mut inventory_incomplete = false;
    let mut warnings = Vec::new();

    let mut seen_paths = BTreeSet::new();
    #[cfg(unix)]
    let mut seen_inodes = BTreeSet::new();

    for state_dir in &spec.runtime_state_dirs {
        let normalized_dir = fs::canonicalize(state_dir).unwrap_or_else(|_| state_dir.clone());
        if !seen_paths.insert(normalized_dir) {
            continue;
        }
        match fs::symlink_metadata(state_dir) {
            Err(err) if err.kind() == ErrorKind::NotFound => continue,
            Err(_) => {
                inventory_incomplete = true;
                push_unique_string_warning(&mut warnings, WARN_NATIVE_SAMPLES_READ_FAILED);
                continue;
            }
            Ok(meta) => {
                #[cfg(unix)]
                if !meta.file_type().is_symlink() && !seen_inodes.insert((meta.dev(), meta.ino())) {
                    continue;
                }
                #[cfg(not(unix))]
                let _ = meta;
            }
        }

        match read_workspace_native_samples_readonly(
            state_dir,
            Some(&spec.source.id),
            generated_at_ms,
        ) {
            Ok(report) => {
                omitted = omitted.saturating_add(report.omitted_count);
                inventory_incomplete |= report.inventory_incomplete;
                for raw_warning in report.warnings {
                    let clean = sanitize_observation_summary(&raw_warning);
                    if !clean.is_empty() {
                        push_unique_string_warning(
                            &mut warnings,
                            &format!("Source {}: {clean}", spec.source.id),
                        );
                    }
                }

                for entry in report.entries {
                    let sample = entry.sample;
                    if sample.chat_identity.source_id != spec.source.id
                        || sample.validate().is_err()
                        || !is_verified_project_scope_for_spec(
                            spec,
                            &sample.chat_identity.canonical_project_scope,
                        )
                    {
                        omitted = omitted.saturating_add(1);
                        push_unique_string_warning(
                            &mut warnings,
                            WARN_NATIVE_SAMPLE_SCOPE_REJECTED,
                        );
                        continue;
                    }
                    let Some(chat_key) = sample.chat_identity.canonical_key() else {
                        omitted = omitted.saturating_add(1);
                        continue;
                    };

                    match disk_samples_by_key.get(&chat_key) {
                        None => {
                            disk_samples_by_key.insert(chat_key, sample);
                        }
                        Some(existing) => {
                            let decision =
                                reconcile_workspace_native_sample(Some(existing), &sample);
                            if decision.is_accepted() {
                                disk_samples_by_key.insert(chat_key, sample);
                            } else if !matches!(
                                decision,
                                WorkspaceSampleReconcileDecision::RejectedDuplicateSequence
                            ) {
                                omitted = omitted.saturating_add(1);
                                push_unique_string_warning(
                                    &mut warnings,
                                    WARN_NATIVE_SAMPLE_REGRESSED,
                                );
                            }
                        }
                    }
                }
            }
            Err(_) => {
                inventory_incomplete = true;
                push_unique_string_warning(&mut warnings, WARN_NATIVE_SAMPLES_READ_FAILED);
            }
        }
    }

    let reconciled = sample_cache.reconcile_source_samples(
        &spec.source.id,
        generated_at_ms,
        disk_samples_by_key,
        &mut warnings,
    );
    let (bounded, cap_omitted) = bound_workspace_native_samples_per_source(reconciled);
    (
        bounded,
        omitted.saturating_add(cap_omitted),
        inventory_incomplete,
        warnings,
    )
}

fn collect_coworker_ledger_identities(
    spec: &SourceSpec,
    ledgers: &[CoworkerBindingLedger],
    candidate_chats: &mut BTreeMap<String, WorkspaceChatIdentity>,
    coworker_ledger_job_ids: &mut BTreeSet<String>,
    coworker_jobs_by_id: &mut BTreeMap<String, CoworkerJobRecord>,
    warning_collector: &mut ObservationWarningCollector,
) {
    let mut scope_warnings = Vec::new();
    let mut seen_ids = BTreeSet::new();
    let mut conflicted_ids = BTreeSet::new();

    for ledger in ledgers {
        for job in &ledger.jobs {
            coworker_ledger_job_ids.insert(job.job_id.clone());
            if !seen_ids.insert(job.job_id.clone()) {
                conflicted_ids.insert(job.job_id.clone());
            }
        }
    }

    for ledger in ledgers {
        let Some(ref ledger_thread_uuid) = ledger.thread_uuid else {
            if !ledger.jobs.is_empty() {
                push_unique_string_warning(&mut scope_warnings, WARN_COWORKER_SCOPE_REJECTED);
            }
            continue;
        };

        for grant in &ledger.planning_grants {
            if grant.binding_id == ledger.binding_id && &grant.thread_uuid == ledger_thread_uuid {
                if let Some(identity) = verified_chat_identity_for_spec(
                    spec,
                    &grant.binding_id,
                    &grant.thread_uuid,
                    &grant.project_base.repository_path,
                ) {
                    if let Some(key) = identity.canonical_key() {
                        candidate_chats.insert(key, identity);
                    }
                }
            }
        }

        for job in &ledger.jobs {
            if conflicted_ids.contains(&job.job_id) {
                continue;
            }
            let repo_path = &job.work_brief.project_base.repository_path;
            let verified_identity = if job.binding_id == ledger.binding_id
                && &job.thread_uuid == ledger_thread_uuid
                && job.work_brief.binding_id == job.binding_id
                && job.work_brief.thread_uuid == job.thread_uuid
                && job.validate().is_ok()
            {
                verified_chat_identity_for_spec(spec, &job.binding_id, &job.thread_uuid, repo_path)
            } else {
                None
            };

            let Some(identity) = verified_identity else {
                push_unique_string_warning(&mut scope_warnings, WARN_COWORKER_SCOPE_REJECTED);
                continue;
            };

            if let Some(key) = identity.canonical_key() {
                candidate_chats.insert(key, identity);
                coworker_jobs_by_id.insert(job.job_id.clone(), job.clone());
            }
        }
    }

    warning_collector.extend_source(&spec.source.id, WARNING_ORIGIN_JOBS, scope_warnings);
}

fn verified_chat_identity_for_spec(
    spec: &SourceSpec,
    binding_id: &str,
    thread_uuid: &str,
    raw_project_path: &str,
) -> Option<WorkspaceChatIdentity> {
    let identity =
        WorkspaceChatIdentity::new(&spec.source.id, binding_id, thread_uuid, raw_project_path)
            .ok()?;
    is_verified_project_scope_for_spec(spec, &identity.canonical_project_scope).then_some(identity)
}

/// Resolves the narrow legacy published-plan case that has no chat tuple of its own.
///
/// The candidate pool already contains only full four-part identities from verified native
/// samples, trusted hints, verified ledgers, or fully scoped projected jobs. This helper never
/// synthesizes a tuple from titles, job/plan IDs, or partial metadata. Ambiguity across two
/// independently verified chats for the same control binding fails closed.
fn resolve_legacy_pending_approval_chat(
    spec: &SourceSpec,
    legacy_job: &ObservationJob,
    candidate_chats: &BTreeMap<String, WorkspaceChatIdentity>,
    plan_revisions: &mut WorkspacePlanRevisions,
) -> Option<WorkspaceChatIdentity> {
    if legacy_job.state != ObservationJobState::Planning
        || legacy_job.approval_status != "unapproved"
        || legacy_job.execution_status != "not_started"
        || legacy_job.thread_uuid.is_some()
        || legacy_job.project_path.is_some()
        || legacy_job
            .tasks
            .iter()
            .any(|task| task.status != "not_approved")
    {
        return None;
    }

    let binding_id = legacy_job.binding_id.as_deref()?;
    let plan_id = legacy_job.plan_id.as_deref()?;
    let plan_revision_number = legacy_job.plan_revision?;
    let plan_revision = plan_revisions.get(plan_id, plan_revision_number)?;
    if plan_revision.binding_id != binding_id || !plan_revision.status.is_active_published() {
        return None;
    }

    let mut matches = candidate_chats.values().filter(|identity| {
        identity.source_id == spec.source.id && identity.binding_id == binding_id
    });
    let identity = matches.next()?.clone();
    if matches.next().is_some() {
        return None;
    }
    Some(identity)
}

fn is_verified_project_scope_for_spec(spec: &SourceSpec, raw_path: &str) -> bool {
    if raw_path.is_empty()
        || raw_path.len() > MAX_WORKER_PATH_BYTES
        || raw_path.trim() != raw_path
        || !raw_path.starts_with('/')
        || raw_path == "/"
        || raw_path.chars().any(char::is_control)
        || raw_path.contains("//")
        || raw_path == "/."
        || raw_path == "/.."
        || raw_path.contains("/./")
        || raw_path.contains("/../")
        || raw_path.ends_with("/.")
        || raw_path.ends_with("/..")
        || raw_path.ends_with('/')
    {
        return false;
    }
    let path = Path::new(raw_path);
    if !is_safe_repository_path(path) {
        return false;
    }
    let Ok(meta) = fs::symlink_metadata(path) else {
        return false;
    };
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return false;
    }
    let Ok(canonical) = fs::canonicalize(path) else {
        return false;
    };
    if canonical != path || canonical.to_str() != Some(raw_path) {
        return false;
    }

    let store_dirs = [
        spec.registry_dir.as_path(),
        spec.plans_dir.as_path(),
        spec.authority_dir.as_path(),
        spec.sessions_dir.as_path(),
    ];
    for store_dir in store_dirs {
        let clean_store = fs::canonicalize(store_dir).unwrap_or_else(|_| store_dir.to_path_buf());
        if paths_overlap(&canonical, &clean_store) {
            return false;
        }
    }
    for rt_dir in &spec.runtime_state_dirs {
        let clean_rt = fs::canonicalize(rt_dir).unwrap_or_else(|_| rt_dir.clone());
        if paths_overlap(&canonical, &clean_rt) {
            return false;
        }
    }
    true
}

fn paths_overlap(left: &Path, right: &Path) -> bool {
    left.starts_with(right) || right.starts_with(left)
}

fn load_source_core_states_readonly(spec: &SourceSpec) -> (Vec<ReadonlyCoreStateSnapshot>, bool) {
    let mut snapshots = Vec::new();
    let mut inventory_incomplete = false;
    let mut seen_dirs = BTreeSet::new();
    for state_dir in &spec.runtime_state_dirs {
        let key = fs::canonicalize(state_dir).unwrap_or_else(|_| state_dir.clone());
        if !seen_dirs.insert(key) {
            continue;
        }
        let db_path = state_dir.join(CORE_STATE_DB_FILE_NAME);
        match read_core_state_readonly(&db_path) {
            Ok(snapshot) => snapshots.push(snapshot),
            Err(_) => inventory_incomplete = true,
        }
    }
    (snapshots, inventory_incomplete)
}

struct FrozenPlanHeader {
    binding_id: String,
    status: PlanStatus,
    summary: String,
    created_at_ms: i64,
}

impl From<PlanRevision> for FrozenPlanHeader {
    fn from(revision: PlanRevision) -> Self {
        Self {
            binding_id: revision.binding_id,
            status: revision.status,
            summary: revision.summary,
            created_at_ms: revision.created_at_ms,
        }
    }
}

#[derive(Default)]
struct WorkspacePlanRevisions {
    indexed: Option<IndexedPlanObserver>,
    cached: BTreeMap<(String, u64), Option<FrozenPlanHeader>>,
    invalid: bool,
}

impl WorkspacePlanRevisions {
    fn open(plans_dir: &Path) -> Self {
        if matches!(fs::symlink_metadata(plans_dir), Err(err) if err.kind() == ErrorKind::NotFound)
        {
            return Self::default();
        }
        match PlanStore::observe_readonly_at(
            plans_dir,
            2 * MAX_PROJECTED_JOBS,
            MAX_PROJECTED_PLAN_BYTES,
        ) {
            Ok(PlanObservation::Indexed(indexed)) => Self {
                indexed: Some(indexed),
                ..Self::default()
            },
            Ok(PlanObservation::Legacy(revisions)) => Self {
                cached: revisions
                    .into_iter()
                    .map(|rev| ((rev.plan_id.clone(), rev.revision), Some(rev.into())))
                    .collect(),
                ..Self::default()
            },
            Err(_) => Self {
                invalid: true,
                ..Self::default()
            },
        }
    }

    fn get(&mut self, plan_id: &str, revision: u64) -> Option<&FrozenPlanHeader> {
        let key = (plan_id.to_owned(), revision);
        if !self.cached.contains_key(&key) {
            let reader = self.indexed.as_mut()?;
            let header = match reader.exact(plan_id, revision) {
                Ok(ObservedPlanRevision::Found(rev)) => Some(rev.into()),
                Ok(ObservedPlanRevision::Missing) => None,
                Ok(ObservedPlanRevision::Omitted) => return None,
                Err(_) => {
                    self.invalid = true;
                    return None;
                }
            };
            self.cached.insert(key.clone(), header);
        }
        self.cached.get(&key)?.as_ref()
    }

    fn warning(&self) -> Option<&'static str> {
        if self
            .indexed
            .as_ref()
            .is_some_and(IndexedPlanObserver::omitted)
        {
            Some(WARN_PLAN_PROJECTION_PARTIAL)
        } else if self.invalid {
            Some(WARN_PLAN_LEDGER_INVALID)
        } else {
            None
        }
    }
}

#[derive(Debug, Default)]
struct PreparedWorkspacePresenceQueries {
    retained: Vec<WorkspacePresenceQuery>,
    omitted_by_chat: BTreeMap<String, usize>,
}

/// Deduplicates and globally bounds presence and execution-metadata work before any host
/// acquisition is prepared.
///
/// The retention key is the canonical four-part chat identity (`chat_key`) plus the exact
/// execution and task. Duplicate rows are merged so one acquisition can refresh presence and
/// execution metadata for the same execution. Only presence rows dropped by the frozen `64` global
/// bound are counted as per-chat omissions; execution metadata dropped by its own `128` bound never
/// removes the corresponding execution record.
fn prepare_workspace_presence_queries(
    mut queries: Vec<WorkspacePresenceQuery>,
) -> PreparedWorkspacePresenceQueries {
    queries.sort_by(|left, right| {
        left.chat_key
            .cmp(&right.chat_key)
            .then_with(|| left.execution_ref.cmp(&right.execution_ref))
            .then_with(|| left.task_id.cmp(&right.task_id))
            .then_with(|| left.item_id.cmp(&right.item_id))
            .then_with(|| left.approval_id.cmp(&right.approval_id))
            .then_with(|| left.binding_id.cmp(&right.binding_id))
            .then_with(|| left.thread_uuid.cmp(&right.thread_uuid))
            .then_with(|| {
                left.expected_session_binding_id
                    .cmp(&right.expected_session_binding_id)
            })
            .then_with(|| left.expected_run_id.cmp(&right.expected_run_id))
            .then_with(|| left.expected_worker_id.cmp(&right.expected_worker_id))
            .then_with(|| {
                left.expected_subject_digest
                    .cmp(&right.expected_subject_digest)
            })
            .then_with(|| left.expected_task_digest.cmp(&right.expected_task_digest))
    });

    let mut merged: Vec<WorkspacePresenceQuery> = Vec::with_capacity(queries.len());
    for query in queries {
        if let Some(last) = merged.last_mut() {
            if last.chat_key == query.chat_key
                && last.execution_ref == query.execution_ref
                && last.task_id == query.task_id
            {
                last.lookup_presence |= query.lookup_presence;
                last.lookup_terminal_history |= query.lookup_terminal_history;
                if last.expected_subject_digest.is_none() {
                    last.expected_subject_digest = query.expected_subject_digest;
                }
                if last.expected_task_digest.is_none() {
                    last.expected_task_digest = query.expected_task_digest;
                }
                continue;
            }
        }
        merged.push(query);
    }

    let mut omitted_by_chat: BTreeMap<String, usize> = BTreeMap::new();
    let mut presence_seen = 0usize;
    for query in merged.iter_mut() {
        if !query.lookup_presence {
            continue;
        }
        presence_seen = presence_seen.saturating_add(1);
        if presence_seen > MAX_WORKSPACE_CHAT_WORK_PRESENCE_TOTAL {
            query.lookup_presence = false;
            let count = omitted_by_chat.entry(query.chat_key.clone()).or_default();
            *count = count.saturating_add(1);
        }
    }

    let mut terminal_seen = 0usize;
    for query in merged.iter_mut() {
        if !query.lookup_terminal_history {
            continue;
        }
        terminal_seen = terminal_seen.saturating_add(1);
        if terminal_seen > MAX_WORKSPACE_CHAT_WORK_EXECUTIONS_TOTAL {
            query.lookup_terminal_history = false;
        }
    }

    let retained = merged
        .into_iter()
        .filter(|query| query.lookup_presence || query.lookup_terminal_history)
        .collect();
    PreparedWorkspacePresenceQueries {
        retained,
        omitted_by_chat,
    }
}

/// Splits one prepared query that requests both presence and execution metadata into two
/// independent acquisitions.
///
/// A slow or unavailable metadata read must never discard a presence sample that already completed
/// under the shared refresh deadline. Each part keeps the same absolute deadline and per-call
/// timeout, so this does not double any budget.
fn split_workspace_presence_query(query: WorkspacePresenceQuery) -> Vec<WorkspacePresenceQuery> {
    if query.lookup_presence && query.lookup_terminal_history {
        let mut presence = query.clone();
        presence.lookup_terminal_history = false;
        let mut metadata = query;
        metadata.lookup_presence = false;
        vec![presence, metadata]
    } else {
        vec![query]
    }
}

fn spawn_workspace_presence_acquisition<F, Fut>(
    in_flight: &mut JoinSet<Option<WorkspacePresenceResult>>,
    acquire: Arc<F>,
    query: WorkspacePresenceQuery,
    total_deadline: Instant,
    per_call_timeout: Duration,
) where
    F: Fn(WorkspacePresenceQuery) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Option<WorkspacePresenceResult>> + Send + 'static,
{
    in_flight.spawn(async move {
        let call_deadline = (Instant::now() + per_call_timeout).min(total_deadline);
        timeout_at(call_deadline, (*acquire)(query))
            .await
            .ok()
            .flatten()
    });
}

/// Pops the next acquisition job, preferring every presence lookup over metadata-only enrichment.
///
/// Presence is the only source of liveness. A shared FIFO would let earlier slow metadata jobs that
/// consume every concurrency slot starve a later fast presence lookup for the whole refresh
/// deadline, so presence jobs are drained first while metadata keeps its relative order.
fn pop_next_workspace_presence_query(
    presence_pending: &mut VecDeque<WorkspacePresenceQuery>,
    metadata_pending: &mut VecDeque<WorkspacePresenceQuery>,
) -> Option<WorkspacePresenceQuery> {
    presence_pending
        .pop_front()
        .or_else(|| metadata_pending.pop_front())
}

/// Runs bounded presence acquisitions under one absolute deadline.
///
/// The caller computes the deadline before preparation. A query that requests both presence and
/// execution metadata is split into independent acquisitions so a slow metadata read never
/// discards an already completed presence sample. Every presence lookup is scheduled before any
/// metadata-only enrichment while metadata keeps its relative order. At most `max_concurrency`
/// calls are active. Every call is independently cancelled at its per-call deadline or the total
/// deadline, whichever comes first. Results already completed at the total deadline are retained,
/// while pending join handles are aborted and drained so no detached acquisition survives the
/// refresh.
async fn collect_bounded_workspace_presence<F, Fut>(
    queries: Vec<WorkspacePresenceQuery>,
    total_deadline: Instant,
    per_call_timeout: Duration,
    max_concurrency: usize,
    acquire: F,
) -> Vec<WorkspacePresenceResult>
where
    F: Fn(WorkspacePresenceQuery) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Option<WorkspacePresenceResult>> + Send + 'static,
{
    let mut presence_pending: VecDeque<WorkspacePresenceQuery> = VecDeque::new();
    let mut metadata_pending: VecDeque<WorkspacePresenceQuery> = VecDeque::new();
    for query in queries.into_iter().flat_map(split_workspace_presence_query) {
        if query.lookup_presence {
            presence_pending.push_back(query);
        } else {
            metadata_pending.push_back(query);
        }
    }
    let mut in_flight: JoinSet<Option<WorkspacePresenceResult>> = JoinSet::new();
    let acquire = Arc::new(acquire);
    let max_concurrency = max_concurrency.max(1);
    let mut results = Vec::new();

    while in_flight.len() < max_concurrency && Instant::now() < total_deadline {
        let Some(query) =
            pop_next_workspace_presence_query(&mut presence_pending, &mut metadata_pending)
        else {
            break;
        };
        spawn_workspace_presence_acquisition(
            &mut in_flight,
            Arc::clone(&acquire),
            query,
            total_deadline,
            per_call_timeout,
        );
    }

    while !in_flight.is_empty() {
        if Instant::now() >= total_deadline {
            break;
        }
        match timeout_at(total_deadline, in_flight.join_next()).await {
            Ok(Some(joined)) => {
                if let Ok(Some(result)) = joined {
                    results.push(result);
                }
                let next = if Instant::now() < total_deadline {
                    pop_next_workspace_presence_query(&mut presence_pending, &mut metadata_pending)
                } else {
                    None
                };
                if let Some(query) = next {
                    spawn_workspace_presence_acquisition(
                        &mut in_flight,
                        Arc::clone(&acquire),
                        query,
                        total_deadline,
                        per_call_timeout,
                    );
                }
            }
            Ok(None) => break,
            Err(_) => break,
        }
    }

    // A task may have finished at the deadline but not yet been joined. Preserve it before aborting.
    while let Some(joined) = in_flight.try_join_next() {
        if let Ok(Some(result)) = joined {
            results.push(result);
        }
    }
    in_flight.abort_all();
    while let Some(joined) = in_flight.join_next().await {
        if let Ok(Some(result)) = joined {
            results.push(result);
        }
    }

    results.sort_by(|left, right| {
        let left_presence = left.presence.as_ref().map(|presence| {
            (
                &presence.item_id,
                &presence.execution_ref,
                &presence.task_id,
            )
        });
        let right_presence = right.presence.as_ref().map(|presence| {
            (
                &presence.item_id,
                &presence.execution_ref,
                &presence.task_id,
            )
        });
        let left_execution = left.execution.as_ref().map(|execution| {
            (
                &execution.item_id,
                &execution.execution_ref,
                &execution.task_id,
            )
        });
        let right_execution = right.execution.as_ref().map(|execution| {
            (
                &execution.item_id,
                &execution.execution_ref,
                &execution.task_id,
            )
        });
        left.chat_key
            .cmp(&right.chat_key)
            .then_with(|| left_presence.cmp(&right_presence))
            .then_with(|| left_execution.cmp(&right_execution))
    });
    results
}

/// Refreshes actual host presence and verified running/terminal Worker metadata for at most eight
/// bounded acquisitions concurrently.
///
/// The total `2.5 s` deadline starts before candidate preparation. Each call is bounded to
/// `750 ms`, and a timeout, missing store/session, scope mismatch, or failed call produces no
/// presence row and no invented execution metadata. Presence and execution metadata are acquired
/// independently, so a completed presence sample survives a slow metadata read. The host is never
/// started, and only read-only presence/execution-metadata routes are used.
pub(crate) async fn refresh_workspace_backlog_presence(
    queries: Vec<WorkspacePresenceQuery>,
) -> Vec<WorkspacePresenceResult> {
    let total_deadline =
        Instant::now() + Duration::from_millis(WORKSPACE_PRESENCE_REFRESH_TOTAL_TIMEOUT_MS);
    let prepared = prepare_workspace_presence_queries(queries);
    if prepared.retained.is_empty() {
        return Vec::new();
    }

    collect_bounded_workspace_presence(
        prepared.retained,
        total_deadline,
        Duration::from_millis(WORKSPACE_PRESENCE_REFRESH_PER_CALL_TIMEOUT_MS),
        MAX_WORKSPACE_PRESENCE_REFRESH_CONCURRENCY,
        |query: WorkspacePresenceQuery| async move {
            let mut presence_row = None;
            let mut execution_row = None;

            if query.lookup_presence {
                if let Ok(Some(presence)) = ApprovedHostClient::get_task_presence_readonly_at(
                    &query.authority_dir,
                    &query.sessions_dir,
                    &query.binding_id,
                    &query.thread_uuid,
                    &query.approval_id,
                    &query.task_id,
                )
                .await
                {
                    if let Some(owner) = presence.owner.as_ref() {
                        if owner.approval_id == query.approval_id
                            && owner.control_binding_id == query.binding_id
                            && owner.thread_uuid == query.thread_uuid
                            && owner.session_binding_id == query.expected_session_binding_id
                            && presence.binding_id == query.expected_session_binding_id
                            && presence.run_id == query.expected_run_id
                            && presence.worker_id == query.expected_worker_id
                        {
                            let availability_token = serde_json::to_value(presence.availability)
                                .ok()
                                .and_then(|value| value.as_str().map(str::to_string));
                            let freshness_token = serde_json::to_value(presence.freshness)
                                .ok()
                                .and_then(|value| value.as_str().map(str::to_string));
                            let availability = match availability_token.as_deref() {
                                Some("live") => WorkspaceBacklogPresenceAvailability::Live,
                                Some("non_live") => WorkspaceBacklogPresenceAvailability::NonLive,
                                _ => WorkspaceBacklogPresenceAvailability::Unavailable,
                            };
                            let freshness = match freshness_token.as_deref() {
                                Some("fresh") => WorkspaceBacklogPresenceFreshness::Fresh,
                                Some("stale") => WorkspaceBacklogPresenceFreshness::Stale,
                                _ => WorkspaceBacklogPresenceFreshness::NotApplicable,
                            };
                            // The current clock only evaluates expiry below; the original sample
                            // timestamps, measured age, and host-computed expiry are copied
                            // verbatim and never renewed.
                            let now_ms = current_observation_time_ms();
                            let process = presence.process.as_ref();
                            let live = presence.live
                                && availability == WorkspaceBacklogPresenceAvailability::Live
                                && freshness == WorkspaceBacklogPresenceFreshness::Fresh
                                && process.is_some()
                                && presence
                                    .expires_at_ms
                                    .is_some_and(|expires_at_ms| expires_at_ms > now_ms);

                            presence_row = Some(WorkspaceBacklogWorkerPresence {
                                item_id: query.item_id.clone(),
                                execution_ref: query.execution_ref.clone(),
                                approval_id: query.approval_id.clone(),
                                task_id: query.task_id.clone(),
                                run_id: query.expected_run_id.clone(),
                                worker_id: query.expected_worker_id.clone(),
                                claim_id: presence.claim_id.clone(),
                                host_instance_id: Some(owner.instance_id.clone()),
                                invocation_id: process.map(|process| process.invocation_id.clone()),
                                sequence: process.map(|process| process.sequence),
                                availability,
                                freshness,
                                live,
                                sampled_at_ms: presence.sampled_at_ms,
                                sample_age_ms: presence.sample_age_ms,
                                max_sample_age_ms: presence.max_sample_age_ms,
                                expires_at_ms: presence.expires_at_ms,
                            });
                        }
                    }
                }
            }

            if query.lookup_terminal_history {
                if let Ok(Some(summary)) =
                    ApprovedHostClient::get_task_terminal_summary_readonly_at(
                        &query.authority_dir,
                        &query.sessions_dir,
                        &query.binding_id,
                        &query.thread_uuid,
                        &query.approval_id,
                        &query.task_id,
                    )
                    .await
                {
                    let expected_subject = query.expected_subject_digest.as_deref();
                    let expected_task = query.expected_task_digest.as_deref();
                    if summary.approval_id == query.approval_id
                        && summary.binding_id == query.binding_id
                        && summary.thread_uuid == query.thread_uuid
                        && summary.task_id == query.task_id
                        && summary.session_binding_id == query.expected_session_binding_id
                        && summary.run_id == query.expected_run_id
                        && summary.worker_id == query.expected_worker_id
                        && expected_subject
                            .is_none_or(|expected| summary.subject_digest == expected)
                        && expected_task.is_none_or(|expected| summary.task_digest == expected)
                    {
                        execution_row = Some(WorkspaceWorkerExecution {
                            item_id: query.item_id.clone(),
                            execution_ref: query.execution_ref.clone(),
                            approval_id: query.approval_id.clone(),
                            task_id: query.task_id.clone(),
                            session_binding_id: query.expected_session_binding_id.clone(),
                            run_id: query.expected_run_id.clone(),
                            worker_id: query.expected_worker_id.clone(),
                            provider: summary.provider,
                            requested_model: summary.requested_model,
                            observed_model: summary.observed_model,
                            requested_effort: summary.requested_effort,
                            observed_effort: summary.observed_effort,
                            worker_status: Some(summary.worker_status.into()),
                            started_at_ms: summary.started_at_ms,
                            finished_at_ms: summary.finished_at_ms,
                            duration_ms: summary.duration_ms,
                            outcome: None,
                            acceptance: None,
                        });
                    }
                }
            }

            if presence_row.is_none() && execution_row.is_none() {
                None
            } else {
                Some(WorkspacePresenceResult {
                    chat_key: query.chat_key,
                    presence: presence_row,
                    execution: execution_row,
                })
            }
        },
    )
    .await
}

/// Applies actual host presence rows and verified execution metadata to the matching canonical
/// chat work, then re-normalizes bounds.
///
/// Execution metadata is merged only into an already projected execution with the exact required
/// identity. A duplicate or unavailable observation never creates a new execution attempt, and a
/// running status is never converted into presence or liveness.
pub(crate) fn apply_workspace_presence_results(
    snapshot: &mut WorkspaceSnapshot,
    results: Vec<WorkspacePresenceResult>,
) -> WorkspaceSnapshot {
    let mut presence_by_chat: BTreeMap<String, Vec<WorkspaceBacklogWorkerPresence>> =
        BTreeMap::new();
    let mut execution_by_chat: BTreeMap<String, Vec<WorkspaceWorkerExecution>> = BTreeMap::new();
    for result in results {
        if let Some(presence) = result.presence {
            presence_by_chat
                .entry(result.chat_key.clone())
                .or_default()
                .push(presence);
        }
        if let Some(execution) = result.execution {
            execution_by_chat
                .entry(result.chat_key)
                .or_default()
                .push(execution);
        }
    }
    for work in &mut snapshot.chat_work {
        let Some(chat_key) = work.identity.canonical_key() else {
            continue;
        };
        if let Some(rows) = presence_by_chat.remove(&chat_key) {
            work.worker_presence.extend(rows);
        }
        if let Some(rows) = execution_by_chat.remove(&chat_key) {
            for execution in rows {
                work.apply_worker_execution_metadata(&execution);
            }
        }
    }
    // Presence and execution metadata are liveness inputs, never conversation activity. Preserve
    // the already-durable chat recency across re-normalization instead of letting sample freshness
    // re-enter the summary timestamp.
    let durable_recency_by_chat: BTreeMap<String, Option<i64>> = snapshot
        .chats
        .iter()
        .filter_map(|chat| Some((chat.identity.canonical_key()?, chat.updated_at_ms)))
        .collect();
    let mut normalized = snapshot.normalized();
    restore_durable_chat_recency(&mut normalized, &durable_recency_by_chat);
    normalized
}

/// Returns the sanitized display title from the accepted ordered title cache for this exact chat.
///
/// The cache is the single display authority: an incoming raw sample can never jump ahead of the
/// ordering metadata that was actually accepted, and a `None` cached title is an ordered tombstone
/// that clears display back to the legacy fallbacks below. Failed or unverified samples never
/// contribute a title.
fn resolve_verified_chat_thread_label(
    identity: &WorkspaceChatIdentity,
    sample_cache: &BoundedSampleCache,
    core_states: &[ReadonlyCoreStateSnapshot],
    projected_jobs: &[ObservationJob],
    projected_requests: &[ObservationRequest],
) -> String {
    // A title accepted for this exact verified chat is authoritative for display and replaces a
    // stale Core binding alias. A last verified title is retained for the same chat across
    // transient failed/disconnected observations without extending Working freshness.
    if let Some(key) = identity.canonical_key() {
        if let Some(title) = sample_cache.verified_title(&key) {
            return title;
        }
    }

    if let Some(label) = resolve_thread_label(
        &identity.binding_id,
        &identity.thread_uuid,
        core_states,
        None,
    ) {
        return sanitize_observation_label(&label, "Codex chat");
    }

    for job in projected_jobs {
        if job.source_id == identity.source_id
            && job.binding_id.as_deref() == Some(identity.binding_id.as_str())
            && job.thread_uuid.as_deref() == Some(identity.thread_uuid.as_str())
        {
            if let Some(ref label) = job.thread_label {
                let clean = sanitize_observation_label(label, "");
                if !clean.is_empty() {
                    return clean;
                }
            }
        }
    }

    for req in projected_requests {
        if req.source_id == identity.source_id
            && req.binding_id.as_deref() == Some(identity.binding_id.as_str())
            && req.thread_uuid.as_deref() == Some(identity.thread_uuid.as_str())
        {
            if let Some(ref label) = req.thread_label {
                let clean = sanitize_observation_label(label, "");
                if !clean.is_empty() {
                    return clean;
                }
            }
        }
    }

    "Codex chat".to_string()
}

fn derive_project_label(canonical_project_scope: &str) -> String {
    let raw = Path::new(canonical_project_scope)
        .file_name()
        .and_then(|os| os.to_str())
        .unwrap_or(FALLBACK_VERIFIED_PROJECT_LABEL);
    sanitize_observation_label(raw, FALLBACK_VERIFIED_PROJECT_LABEL)
}

#[cfg(test)]
fn build_legacy_fallback_job_history(
    job: &ObservationJob,
    verified_chat: Option<WorkspaceChatIdentity>,
    verified_external_resolutions: Option<&VerifiedLegacyPlanExternalResolutions>,
) -> WorkspaceJobHistory {
    build_legacy_fallback_job_history_with_pending_approval(
        job,
        verified_chat,
        verified_external_resolutions,
        false,
    )
}

fn build_legacy_fallback_job_history_with_pending_approval(
    job: &ObservationJob,
    verified_chat: Option<WorkspaceChatIdentity>,
    verified_external_resolutions: Option<&VerifiedLegacyPlanExternalResolutions>,
    pending_approval_verified: bool,
) -> WorkspaceJobHistory {
    let tasks: Vec<WorkspaceTaskHistory> = job
        .tasks
        .iter()
        .map(|t| WorkspaceTaskHistory {
            task_id: t.id.clone(),
            title: t.title.clone(),
            status: t.status.clone(),
            depends_on: t.depends_on.clone(),
            current_attention: legacy_task_attention(&t.status, job.updated_at_ms),
            acceptance_proof: WorkspaceAcceptanceProof::unknown(),
            ..WorkspaceTaskHistory::default()
        })
        .collect();
    let has_task_attention = tasks.iter().any(|task| task.current_attention.is_some());
    // A failed legacy job is independent evidence from a ready-for-review or native-route task.
    // Keep its concrete failure attention instead of letting any task-level attention erase it.
    // An aggregate NeedsUser fallback remains suppressed while a task already carries the
    // specific human action, avoiding a duplicate generic request.
    let current_attention = if job.state == ObservationJobState::NeedsUser && has_task_attention {
        None
    } else if pending_approval_verified && job.state == ObservationJobState::Planning {
        Some(legacy_pending_approval_attention(job.updated_at_ms))
    } else {
        legacy_job_attention(job.state, job.updated_at_ms)
    };

    let mut history = WorkspaceJobHistory {
        job: WorkspaceJobSummary {
            source_id: job.source_id.clone(),
            job_id: job.id.clone(),
            binding_id: job.binding_id.clone(),
            chat_identity: verified_chat,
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
        current_attention,
        acceptance_proof: WorkspaceAcceptanceProof::unknown(),
        external_resolutions: verified_external_resolutions
            .map(|verified| verified.resolutions().to_vec())
            .unwrap_or_default(),
        ..WorkspaceJobHistory::default()
    };

    apply_legacy_external_resolution_coverage(&mut history);

    let full_coverage_proven =
        verified_external_resolutions.is_some_and(|verified| verified.has_applicable_full_job());
    if !full_coverage_proven
        && history.current_attention.is_none()
        && history
            .tasks
            .iter()
            .all(|task| task.current_attention.is_none())
    {
        // Partial or absent coverage must not let the original raw actionable attention state
        // disappear after all task-level needs were covered by multiple task-scoped receipts.
        history.current_attention = legacy_job_attention(history.job.state, job.updated_at_ms);
    }
    let full_external_resolution = full_coverage_proven
        && history.current_attention.is_none()
        && history
            .tasks
            .iter()
            .all(|task| task.current_attention.is_none());
    if full_external_resolution {
        // External resolution is a separate logical token: preserve the old fallback identity,
        // stored phase/outcomes, tasks, and acceptance proof without fabricating completion.
        history.job.state = ObservationJobState::Unknown;
        history.job.execution_status = "resolved_externally".to_string();
    }
    history.normalized()
}

/// Projects only concrete actionable legacy task evidence.
///
/// `not_approved` and unclassified `unknown` statuses remain informational raw task state. The
/// legacy DTO cannot distinguish an unverified observation from a real unresolved effect, so it
/// must not fabricate a live human-attention request from those statuses. Ordinary reason prose
/// uses short generic English and never repeats opaque task identifiers; typed task IDs remain in
/// [`WorkspaceTaskHistory::task_id`].
fn legacy_task_attention(
    status: &str,
    updated_at_ms: Option<i64>,
) -> Option<WorkspaceAttentionState> {
    let (kind, reason) = match status {
        "native_route_required" => (
            WorkspaceAttentionKind::NeedsUserInput,
            "A task requires the native Codex route.".to_string(),
        ),
        "failed" | "timed_out" => (
            WorkspaceAttentionKind::BlockedFailure,
            "A task is recorded as failed or timed out in the legacy observation.".to_string(),
        ),
        "ready_for_review" => (
            WorkspaceAttentionKind::ReviewRequired,
            "A task is recorded as ready for review.".to_string(),
        ),
        _ => return None,
    };
    Some(WorkspaceAttentionState {
        kind,
        reason,
        next_step: None,
        blocking_hold_ids: Vec::new(),
        blocking_outbox_ids: Vec::new(),
        question_id: None,
        updated_at_ms,
    })
}

/// Projects only concrete actionable legacy job evidence.
///
/// A generic `unknown` job state remains informational uncertainty. `needs_user` is an explicit
/// actionable state even when the legacy DTO lacks safe task-level detail; the conservative
/// [`WorkspaceAttentionKind::Unknown`] kind avoids inventing a more specific request category.
fn legacy_job_attention(
    state: ObservationJobState,
    updated_at_ms: Option<i64>,
) -> Option<WorkspaceAttentionState> {
    let (kind, reason) = match state {
        ObservationJobState::NeedsUser => (
            WorkspaceAttentionKind::Unknown,
            "The legacy observation records a user-attention requirement without task-level detail."
                .to_string(),
        ),
        ObservationJobState::Failed => (
            WorkspaceAttentionKind::BlockedFailure,
            "The legacy observation records a failed job without task-level failure detail."
                .to_string(),
        ),
        _ => return None,
    };
    Some(WorkspaceAttentionState {
        kind,
        reason,
        next_step: None,
        blocking_hold_ids: Vec::new(),
        blocking_outbox_ids: Vec::new(),
        question_id: None,
        updated_at_ms,
    })
}

/// Projects the narrowly verified published legacy plan that has not been approved or started.
///
/// The wording is software-owned metadata. It does not claim that a human read a message, grant
/// execution authority, or infer a more specific request from plan titles or task instructions.
fn legacy_pending_approval_attention(updated_at_ms: Option<i64>) -> WorkspaceAttentionState {
    WorkspaceAttentionState {
        kind: WorkspaceAttentionKind::NeedsApproval,
        reason: VERIFIED_PENDING_PLAN_ATTENTION_REASON.to_string(),
        next_step: Some(PENDING_PLAN_ATTENTION_NEXT_STEP.to_string()),
        blocking_hold_ids: Vec::new(),
        blocking_outbox_ids: Vec::new(),
        question_id: None,
        updated_at_ms,
    }
}

fn legacy_attention_is_coverable(attention: &WorkspaceAttentionState) -> bool {
    !matches!(
        attention.kind,
        WorkspaceAttentionKind::None
            | WorkspaceAttentionKind::Unknown
            | WorkspaceAttentionKind::UnresolvedEffect
    )
}

fn resolution_covers_all_displayed_tasks(
    task_ids: &[String],
    tasks: &[WorkspaceTaskHistory],
) -> bool {
    let declared: BTreeSet<&str> = task_ids.iter().map(String::as_str).collect();
    let displayed: BTreeSet<&str> = tasks.iter().map(|task| task.task_id.as_str()).collect();
    !displayed.is_empty() && declared.len() == task_ids.len() && declared == displayed
}

fn apply_legacy_external_resolution_coverage(history: &mut WorkspaceJobHistory) {
    let displayed_task_ids: BTreeSet<String> = history
        .tasks
        .iter()
        .map(|task| task.task_id.clone())
        .collect();
    let mut resolutions = std::mem::take(&mut history.external_resolutions);

    for resolution in &mut resolutions {
        resolution.covered_attention.clear();
        if !resolution.applicability.is_applicable() {
            continue;
        }
        let covers_all_displayed = resolution.scope == WorkspaceExternalResolutionScope::Job
            && resolution_covers_all_displayed_tasks(&resolution.task_ids, &history.tasks);
        let target_task_ids: BTreeSet<String> = if covers_all_displayed {
            displayed_task_ids.clone()
        } else {
            resolution.task_ids.iter().cloned().collect()
        };

        if covers_all_displayed {
            if let Some(attention) = history.current_attention.take() {
                if legacy_attention_is_coverable(&attention) {
                    resolution
                        .covered_attention
                        .push(WorkspaceCoveredAttention {
                            task_id: None,
                            attention,
                        });
                } else {
                    history.current_attention = Some(attention);
                }
            }
        }

        for task in &mut history.tasks {
            if !target_task_ids.contains(&task.task_id) {
                continue;
            }
            let Some(attention) = task.current_attention.take() else {
                continue;
            };
            if legacy_attention_is_coverable(&attention) {
                resolution
                    .covered_attention
                    .push(WorkspaceCoveredAttention {
                        task_id: Some(task.task_id.clone()),
                        attention,
                    });
            } else {
                task.current_attention = Some(attention);
            }
        }
    }

    history.external_resolutions = resolutions;
    if history.current_attention.is_none() {
        if let Some(attention) = history
            .tasks
            .iter()
            .find_map(|task| task.current_attention.clone())
        {
            history.current_attention = Some(attention);
        }
    }
}

fn attach_correlated_request_ids(
    history: &mut WorkspaceJobHistory,
    projected_requests: &[ObservationRequest],
) {
    for req in projected_requests {
        if req.source_id == history.job.source_id
            && req.job_id.as_deref() == Some(history.job.job_id.as_str())
            && !history.links.source_request_ids.contains(&req.id)
        {
            history.links.source_request_ids.push(req.id.clone());
        }
    }
}

fn register_verified_chat_lookup(
    identity: &WorkspaceChatIdentity,
    lookup: &mut BTreeMap<(String, String, String), Vec<WorkspaceChatIdentity>>,
) {
    let key = (
        identity.source_id.clone(),
        identity.binding_id.clone(),
        identity.thread_uuid.clone(),
    );
    let list = lookup.entry(key).or_default();
    if !list.contains(identity) {
        list.push(identity.clone());
    }
}

fn record_history_diagnostics(
    source_id: &str,
    diagnostics: &[WorkspaceHistoryDiagnostic],
    warning_collector: &mut ObservationWarningCollector,
) {
    let mut formatted = Vec::new();
    for diag in diagnostics {
        // Missing optional plans_dir on a fresh jobless source is expected when no jobs exist yet;
        // surface all scope-rejection, degraded-store, approval, runtime, and acceptance diagnostics.
        if diag.kind == WorkspaceHistoryDiagnosticKind::MissingStore && diag.job_id.is_none() {
            continue;
        }
        let msg = match &diag.job_id {
            Some(job_id) => format!("Source {source_id} (job {job_id}): {}", diag.message),
            None => format!("Source {source_id}: {}", diag.message),
        };
        push_unique_string_warning(&mut formatted, &msg);
    }
    warning_collector.extend_source(source_id, WARNING_ORIGIN_JOBS, formatted);
}

fn collect_coworker_job_message_candidates(
    identity: &WorkspaceChatIdentity,
    history: &WorkspaceJobHistory,
    raw_job: Option<&CoworkerJobRecord>,
    plan_revisions: &mut WorkspacePlanRevisions,
    out: &mut Vec<WorkspaceMessageCandidateInput>,
) {
    let job_scope = WorkspaceMessageScope {
        source_id: identity.source_id.clone(),
        binding_id: Some(identity.binding_id.clone()),
        thread_uuid: Some(identity.thread_uuid.clone()),
        canonical_project_scope: Some(identity.canonical_project_scope.clone()),
        chat_identity: Some(identity.clone()),
        job_id: Some(history.job.job_id.clone()),
        task_id: None,
        run_id: None,
        attempt_no: None,
    };

    // 1. Work brief summary (preserves exact recorded language without reading instructions/transcripts).
    if let Some(job_rec) = raw_job {
        if !job_rec.work_brief.summary.trim().is_empty() {
            out.push(WorkspaceMessageCandidateInput {
                source_kind: "work_brief_summary".to_string(),
                source_record_id: job_rec.work_brief.brief_id.clone(),
                source_order: WorkspaceMessageSourceOrder {
                    recorded_at_ms: history.job.created_at_ms,
                    source_seq: 1,
                    sub_index: 0,
                },
                scope: job_scope.clone(),
                actor_role: Some("coworker".to_string()),
                raw_summary: job_rec.work_brief.summary.clone(),
                upstream_truncated: false,
                incomplete_reason: None,
            });
        }
    }

    // 2. Verified frozen plan revision summary (`PlanRevision.summary` only; never task instructions).
    if let (Some(ref plan_id), Some(plan_rev_no)) = (
        &history.links.source_plan_id,
        history.links.source_plan_revision,
    ) {
        if let Some(plan_rev) = plan_revisions.get(plan_id, plan_rev_no) {
            if plan_rev.binding_id == identity.binding_id && !plan_rev.summary.trim().is_empty() {
                let plan_recorded_ms =
                    (plan_rev.created_at_ms > 0).then_some(plan_rev.created_at_ms);
                out.push(WorkspaceMessageCandidateInput {
                    source_kind: "plan_summary".to_string(),
                    source_record_id: format!("{plan_id}_r{plan_rev_no}"),
                    source_order: WorkspaceMessageSourceOrder {
                        recorded_at_ms: plan_recorded_ms,
                        source_seq: plan_rev_no,
                        sub_index: 0,
                    },
                    scope: job_scope.clone(),
                    actor_role: Some("orchestrator".to_string()),
                    raw_summary: plan_rev.summary.clone(),
                    upstream_truncated: false,
                    incomplete_reason: None,
                });
            }
        }
    }

    // 3. Task attempt result summaries and structured Reviewer verdict summaries.
    for task in &history.tasks {
        let candidate_verdict_summaries: BTreeSet<(u32, &str)> = task
            .candidates
            .iter()
            .filter_map(|c| {
                let _ = c.review_verdict_id.as_ref()?;
                Some((c.attempt_no, c.summary.as_deref()?))
            })
            .collect();

        for attempt in &task.attempts {
            if let Some(ref summary) = attempt.summary {
                if !summary.trim().is_empty()
                    && !candidate_verdict_summaries
                        .contains(&(attempt.attempt_no, summary.as_str()))
                {
                    let record_id = attempt
                        .outbox_id
                        .clone()
                        .or_else(|| attempt.run_id.clone())
                        .unwrap_or_else(|| {
                            format!(
                                "{}_{}_att_{}",
                                history.job.job_id, task.task_id, attempt.attempt_no
                            )
                        });
                    let mut task_scope = job_scope.clone();
                    task_scope.task_id = Some(task.task_id.clone());
                    task_scope.run_id = attempt.run_id.clone();
                    task_scope.attempt_no = Some(attempt.attempt_no);

                    out.push(WorkspaceMessageCandidateInput {
                        source_kind: "task_result_summary".to_string(),
                        source_record_id: record_id,
                        source_order: WorkspaceMessageSourceOrder {
                            recorded_at_ms: attempt.finished_at_ms.or(attempt.started_at_ms),
                            source_seq: u64::from(attempt.attempt_no),
                            sub_index: 0,
                        },
                        scope: task_scope,
                        actor_role: attempt
                            .executor
                            .as_ref()
                            .and_then(|e| e.role.clone())
                            .or_else(|| task.role.clone()),
                        raw_summary: summary.clone(),
                        upstream_truncated: false,
                        incomplete_reason: None,
                    });
                }
            }
        }

        for cand in &task.candidates {
            if let (Some(ref verdict_id), Some(ref summary)) =
                (&cand.review_verdict_id, &cand.summary)
            {
                if !summary.trim().is_empty() {
                    let mut cand_scope = job_scope.clone();
                    cand_scope.task_id = Some(task.task_id.clone());
                    cand_scope.attempt_no = Some(cand.attempt_no);

                    out.push(WorkspaceMessageCandidateInput {
                        source_kind: "review_verdict_summary".to_string(),
                        source_record_id: verdict_id.clone(),
                        source_order: WorkspaceMessageSourceOrder {
                            recorded_at_ms: cand.produced_at_ms,
                            source_seq: u64::from(cand.attempt_no),
                            sub_index: 1,
                        },
                        scope: cand_scope,
                        actor_role: Some("reviewer".to_string()),
                        raw_summary: summary.clone(),
                        upstream_truncated: false,
                        incomplete_reason: None,
                    });
                }
            }
        }
    }

    // 4. Verified Closure summary vs. general job result summary.
    if let Some(ref res) = history.result {
        if !res.summary.trim().is_empty() {
            let job_seq = history.job.job_revision.unwrap_or(0);
            if let Some(ref closure_verdict_id) = res.closure_verdict_id {
                if history.acceptance_proof.status == WorkspaceAcceptanceStatus::VerifiedAccepted {
                    out.push(WorkspaceMessageCandidateInput {
                        source_kind: "closure_summary".to_string(),
                        source_record_id: closure_verdict_id.clone(),
                        source_order: WorkspaceMessageSourceOrder {
                            recorded_at_ms: res
                                .produced_at_ms
                                .or(history.acceptance_proof.verified_at_ms),
                            source_seq: job_seq,
                            sub_index: 0,
                        },
                        scope: job_scope.clone(),
                        actor_role: Some("closure".to_string()),
                        raw_summary: res.summary.clone(),
                        upstream_truncated: false,
                        incomplete_reason: None,
                    });
                }
            } else {
                let incomplete_reason = (history.job.phase.as_deref() == Some("completed")
                    && history.acceptance_proof.status
                        != WorkspaceAcceptanceStatus::VerifiedAccepted)
                    .then(|| "Closure acceptance proof is missing or unverified.".to_string());
                out.push(WorkspaceMessageCandidateInput {
                    source_kind: "job_result_summary".to_string(),
                    source_record_id: format!("res_{}", history.job.job_id),
                    source_order: WorkspaceMessageSourceOrder {
                        recorded_at_ms: res.produced_at_ms.or(history.job.updated_at_ms),
                        source_seq: job_seq,
                        sub_index: 0,
                    },
                    scope: job_scope.clone(),
                    actor_role: Some("coworker".to_string()),
                    raw_summary: res.summary.clone(),
                    upstream_truncated: false,
                    incomplete_reason,
                });
            }
        }
    }

    // 5. Store-verified external resolution receipts. The message identity is the real receipt ID,
    // so Messages and Activity can link the same receipt without requiring a journal record.
    for (idx, resolution) in history.external_resolutions.iter().enumerate() {
        if resolution.summary.trim().is_empty() {
            continue;
        }
        let completed = resolution.applicability.is_applicable();
        out.push(WorkspaceMessageCandidateInput {
            source_kind: "attention_summary".to_string(),
            source_record_id: resolution.receipt_id.clone(),
            source_order: WorkspaceMessageSourceOrder {
                recorded_at_ms: resolution.recorded_at_ms.or(history.job.updated_at_ms),
                source_seq: history.job.job_revision.unwrap_or(0),
                sub_index: idx as u32,
            },
            scope: job_scope.clone(),
            actor_role: Some("operator".to_string()),
            raw_summary: resolution.summary.clone(),
            upstream_truncated: false,
            incomplete_reason: (!completed).then_some(
                "External resolution receipt is stale or unverified; it does not close blockers."
                    .to_string(),
            ),
        });
    }

    // 6. Live attention or pending user question summary.
    if let Some(ref attn) = history.current_attention {
        if !matches!(
            attn.kind,
            WorkspaceAttentionKind::None | WorkspaceAttentionKind::Unknown
        ) && !attn.reason.trim().is_empty()
        {
            let job_seq = history.job.job_revision.unwrap_or(0);
            if attn.kind == WorkspaceAttentionKind::NeedsUserInput {
                if let Some(ref question_id) = attn.question_id {
                    out.push(WorkspaceMessageCandidateInput {
                        source_kind: "question_prompt".to_string(),
                        source_record_id: question_id.clone(),
                        source_order: WorkspaceMessageSourceOrder {
                            recorded_at_ms: attn.updated_at_ms,
                            source_seq: job_seq,
                            sub_index: 0,
                        },
                        scope: job_scope,
                        actor_role: Some("coworker".to_string()),
                        raw_summary: attn.reason.clone(),
                        upstream_truncated: false,
                        incomplete_reason: None,
                    });
                    return;
                }
            }

            let record_id = attn
                .blocking_hold_ids
                .first()
                .cloned()
                .or_else(|| attn.blocking_outbox_ids.first().cloned())
                .unwrap_or_else(|| format!("attn_{}", history.job.job_id));
            out.push(WorkspaceMessageCandidateInput {
                source_kind: "attention_summary".to_string(),
                source_record_id: record_id,
                source_order: WorkspaceMessageSourceOrder {
                    recorded_at_ms: attn.updated_at_ms,
                    source_seq: job_seq,
                    sub_index: 0,
                },
                scope: job_scope,
                actor_role: Some("coworker".to_string()),
                raw_summary: attn.reason.clone(),
                upstream_truncated: false,
                incomplete_reason: None,
            });
        }
    }
}

fn collect_legacy_job_message_candidates(
    legacy_job: &ObservationJob,
    legacy_history: &WorkspaceJobHistory,
    out: &mut Vec<WorkspaceMessageCandidateInput>,
) {
    let chat_id = legacy_history.job.chat_identity.clone();
    let has_verified_chat = chat_id.is_some();

    let scope = WorkspaceMessageScope {
        source_id: chat_id
            .as_ref()
            .map(|c| c.source_id.clone())
            .unwrap_or_else(|| legacy_job.source_id.clone()),
        binding_id: chat_id
            .as_ref()
            .map(|c| c.binding_id.clone())
            .or_else(|| legacy_job.binding_id.clone()),
        thread_uuid: chat_id
            .as_ref()
            .map(|c| c.thread_uuid.clone())
            .or_else(|| legacy_job.thread_uuid.clone()),
        canonical_project_scope: chat_id.as_ref().map(|c| c.canonical_project_scope.clone()),
        chat_identity: chat_id,
        job_id: Some(legacy_job.id.clone()),
        task_id: None,
        run_id: None,
        attempt_no: None,
    };

    if let (Some(summary), Some(plan_id)) = (&legacy_job.summary, &legacy_job.plan_id) {
        if !summary.trim().is_empty() {
            let plan_rev = legacy_job.plan_revision.unwrap_or(0);
            out.push(WorkspaceMessageCandidateInput {
                source_kind: "plan_summary".to_string(),
                source_record_id: format!("{plan_id}_r{plan_rev}"),
                source_order: WorkspaceMessageSourceOrder {
                    recorded_at_ms: legacy_job.updated_at_ms,
                    source_seq: plan_rev,
                    sub_index: 0,
                },
                scope: scope.clone(),
                actor_role: Some("operator".to_string()),
                raw_summary: summary.clone(),
                upstream_truncated: false,
                incomplete_reason: None,
            });
        }
    }

    // Store-verified legacy-plan external resolution receipts keep the actual receipt ID as the
    // message identity so Jobs, Messages, and Activity can link the same row without a journal.
    for (idx, resolution) in legacy_history.external_resolutions.iter().enumerate() {
        if resolution.summary.trim().is_empty() {
            continue;
        }
        let completed = resolution.applicability.is_applicable();
        out.push(WorkspaceMessageCandidateInput {
            source_kind: "attention_summary".to_string(),
            source_record_id: resolution.receipt_id.clone(),
            source_order: WorkspaceMessageSourceOrder {
                recorded_at_ms: resolution.recorded_at_ms.or(legacy_job.updated_at_ms),
                source_seq: legacy_job.plan_revision.unwrap_or(0),
                sub_index: idx as u32,
            },
            scope: scope.clone(),
            actor_role: Some("operator".to_string()),
            raw_summary: resolution.summary.clone(),
            upstream_truncated: false,
            incomplete_reason: (!completed).then_some(
                "External resolution receipt is stale or unverified; it does not close blockers."
                    .to_string(),
            ),
        });
    }

    // Only the narrowly verified published/unapproved legacy plan emits a pending-approval
    // attention row. Other legacy attention kinds keep their existing message boundaries.
    if has_verified_chat {
        if let Some(attention) = legacy_history.current_attention.as_ref() {
            if attention.kind == WorkspaceAttentionKind::NeedsApproval
                && !attention.reason.trim().is_empty()
            {
                out.push(WorkspaceMessageCandidateInput {
                    source_kind: "attention_summary".to_string(),
                    source_record_id: format!("attn_{}", legacy_job.id),
                    source_order: WorkspaceMessageSourceOrder {
                        recorded_at_ms: legacy_job.updated_at_ms,
                        source_seq: legacy_job.plan_revision.unwrap_or(0),
                        sub_index: 1,
                    },
                    scope: scope.clone(),
                    actor_role: Some("coworker".to_string()),
                    raw_summary: attention.reason.clone(),
                    upstream_truncated: false,
                    incomplete_reason: None,
                });
            }
        }
    }
}

fn collect_request_journal_message_candidates(
    projected_requests: &[ObservationRequest],
    query: &ValidatedSnapshotQuery,
    chat_by_source_job: &BTreeMap<(String, String), WorkspaceChatIdentity>,
    chats_by_source_binding_thread: &BTreeMap<(String, String, String), Vec<WorkspaceChatIdentity>>,
    out: &mut Vec<WorkspaceMessageCandidateInput>,
) {
    for req in projected_requests {
        if let Some(ref target_source) = query.source_id {
            if &req.source_id != target_source {
                continue;
            }
        }
        if let Some(ref target_job) = query.job_id {
            if req.job_id.as_deref() != Some(target_job.as_str()) {
                continue;
            }
        }
        let Some(ref summary) = req.summary else {
            continue;
        };
        if summary.trim().is_empty() {
            continue;
        }

        let matched_chat = req
            .job_id
            .as_ref()
            .and_then(|jid| {
                chat_by_source_job
                    .get(&(req.source_id.clone(), jid.clone()))
                    .cloned()
            })
            .or_else(|| {
                let b = req.binding_id.as_ref()?;
                let t = req.thread_uuid.as_ref()?;
                let candidates = chats_by_source_binding_thread.get(&(
                    req.source_id.clone(),
                    b.clone(),
                    t.clone(),
                ))?;
                (candidates.len() == 1).then(|| candidates[0].clone())
            });

        let scope = WorkspaceMessageScope {
            source_id: req.source_id.clone(),
            binding_id: matched_chat
                .as_ref()
                .map(|c| c.binding_id.clone())
                .or_else(|| req.binding_id.clone()),
            thread_uuid: matched_chat
                .as_ref()
                .map(|c| c.thread_uuid.clone())
                .or_else(|| req.thread_uuid.clone()),
            canonical_project_scope: matched_chat
                .as_ref()
                .map(|c| c.canonical_project_scope.clone()),
            chat_identity: matched_chat,
            job_id: req.job_id.clone(),
            task_id: None,
            run_id: None,
            attempt_no: None,
        };

        let actor_role = req
            .executor
            .as_ref()
            .and_then(|e| e.role.as_deref())
            .and_then(validate_correlation_id)
            .or_else(|| req.actor.role.as_deref().and_then(validate_correlation_id));

        out.push(WorkspaceMessageCandidateInput {
            source_kind: "journal_summary".to_string(),
            source_record_id: req.id.clone(),
            source_order: WorkspaceMessageSourceOrder {
                recorded_at_ms: (req.updated_at_ms > 0).then_some(req.updated_at_ms),
                source_seq: 0,
                sub_index: 0,
            },
            scope,
            actor_role,
            raw_summary: summary.clone(),
            upstream_truncated: false,
            incomplete_reason: None,
        });
    }
}

fn build_safe_messages_window(
    candidates: Vec<WorkspaceMessageCandidateInput>,
    invalid_messages_omitted: &mut usize,
    warning_collector: &mut ObservationWarningCollector,
) -> WorkspaceMessagesWindow {
    let mut valid_inputs = Vec::with_capacity(candidates.len());
    for candidate in candidates {
        if WorkspaceMessageItem::from_safe_input(candidate.clone()).is_ok() {
            valid_inputs.push(candidate);
        } else {
            *invalid_messages_omitted = invalid_messages_omitted.saturating_add(1);
            warning_collector.push_snapshot(
                "Omitted workspace message candidate with invalid safe source or identifier."
                    .to_string(),
            );
        }
    }

    match project_safe_workspace_messages(valid_inputs) {
        Ok(window) => window,
        Err(_) => {
            warning_collector.push_snapshot(
                "Workspace messages projection degraded to an empty safe window.".to_string(),
            );
            WorkspaceMessagesWindow {
                availability: WorkspaceAvailabilityState::Available,
                ..WorkspaceMessagesWindow::default()
            }
            .normalized()
        }
    }
}

fn seed_warning_collector_from_observation(
    collector: &mut ObservationWarningCollector,
    observation: &threadlane_core::observation::ObservationSnapshot,
) {
    let mut contextualized: BTreeSet<&str> = BTreeSet::new();
    for ctx in &observation.warning_contexts {
        contextualized.insert(ctx.warning.as_str());
        if let Some(ref source_id) = ctx.source_id {
            collector.extend_source(source_id, &ctx.origin, std::iter::once(ctx.warning.clone()));
        } else if ctx.origin == "registry" {
            collector.extend_inventory(std::iter::once(ctx.warning.clone()));
        } else {
            collector.push_snapshot(ctx.warning.clone());
        }
    }
    for warning in &observation.warnings {
        if !contextualized.contains(warning.as_str()) {
            collector.push_snapshot(warning.clone());
        }
    }
}

fn push_unique_string_warning(warnings: &mut Vec<String>, message: &str) {
    if !warnings.iter().any(|existing| existing == message) {
        warnings.push(message.to_string());
    }
}

#[cfg(test)]
#[path = "workspace_tests.rs"]
mod workspace_tests;
