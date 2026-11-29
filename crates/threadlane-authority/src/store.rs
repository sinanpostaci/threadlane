use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs::{self, File};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use fs2::FileExt;
use rusqlite::{params, types::ValueRef, Connection};
use serde::{Deserialize, Serialize};
use threadlane::{WorkerProfileConfig, WorkerSpecTemplate, WorkersConfig};
use threadlane_core::Binding;
use threadlane_plans::indexed_ledger::{self, LedgerError, LedgerFile};
use threadlane_plans::{compile_plan_revision, PlanStore};
use threadlane_registry::{RegistryStore, ToolAdapter};
use threadlane_workers::{
    ensure_platform_supported, ensure_private_dir, open_private_lock_file,
    validate_absolute_no_symlink_components, DependencyInputPolicy, WorkerFilePermissions,
    WorkerProvider, DEPENDENCIES_MANIFEST_SUBDIR, MANIFESTS_SUBDIR,
};

use crate::error::AuthorityError;
use crate::types::{
    ApprovalRecord, ApprovalSummary, ApprovedTaskDispatch, ApprovedTaskRecord, MaterializedPlan,
    NativeRoute, OperatorApprovalIntent, OperatorApprovalIntentV2, OperatorApprovalPreview,
    OperatorApprovalRequest, OperatorApprovalRequestV2, APPROVALS_FILE_NAME,
    APPROVALS_LOCK_FILE_NAME, AUTHORITY_POLICY_VERSION, AUTHORITY_SCHEMA_VERSION,
    MAX_APPROVALS_IN_STORE, MAX_APPROVAL_MAX_PARALLEL, MAX_APPROVED_TASKS,
    MAX_APPROVED_WRITE_PATHS, MAX_AUTHORITY_STORE_BYTES, MAX_EXECUTABLE_PROFILES_PER_APPROVAL,
    MIN_APPROVAL_MAX_PARALLEL,
};
use crate::validation::{
    compute_authority_core_digest, compute_record_subject_digest, derive_approval_id,
    derive_command_key, derive_profile_id, is_task_scope_contained_in_operator_allowlist,
    resolve_and_validate_worker_executable, sha256_hex, validate_canonical_thread_uuid,
    validate_executable_worker_instruction, validate_identifier,
    validate_repository_and_base_commit, validate_required_changed_paths_at_base_commit,
    validate_revision, validate_sha256_hex, validate_v2_schema_version,
    validate_work_area_for_materialization, validate_worker_task_static,
    validate_write_scope_entry_at_base_commit, verify_approval_record_integrity,
};

const APPLICATION_ID: u32 = u32::from_be_bytes(*b"TLAU");
// Covers the field limits of 64 approved tasks, including worst-case JSON escaping.
const MAX_ROW_BYTES: usize = 64 * 1024 * 1024;
const APPROVAL_SCHEMA: &str = "
    CREATE TABLE approvals (
        storage_order INTEGER PRIMARY KEY,
        approval_id TEXT NOT NULL UNIQUE,
        subject_digest TEXT NOT NULL UNIQUE,
        binding_id TEXT NOT NULL,
        plan_id TEXT NOT NULL,
        plan_revision INTEGER NOT NULL CHECK(plan_revision > 0),
        payload BLOB NOT NULL
    ) STRICT;
    CREATE INDEX approvals_by_binding ON approvals (binding_id, storage_order);
    CREATE INDEX approvals_by_target ON approvals (plan_id, plan_revision, storage_order);
";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PersistedAuthorityLedger {
    schema_version: u32,
    approvals: Vec<ApprovalRecord>,
}

impl Default for PersistedAuthorityLedger {
    fn default() -> Self {
        Self {
            schema_version: AUTHORITY_SCHEMA_VERSION,
            approvals: Vec::new(),
        }
    }
}

struct ExclusiveLockGuard {
    file: File,
}

impl Drop for ExclusiveLockGuard {
    fn drop(&mut self) {
        let _ = self.file.unlock();
    }
}

/// Persistent, cross-process locked store for operator-only workflow [`ApprovalRecord`] artifacts
/// and deterministic [`MaterializedPlan`] worker configuration synthesis.
///
/// The authority store resides in its own private (`0700`/`0600`) directory separate from the
/// global [`RegistryStore`] and [`PlanStore`] directories.
#[derive(Debug)]
pub struct AuthorityStore {
    dir: PathBuf,
    approvals_path: PathBuf,
    lock_path: PathBuf,
    registry: Arc<RegistryStore>,
    plans: Arc<PlanStore>,
    in_process_lock: Mutex<()>,
}

/// Read-only indexed authority lookup for desktop observation.
#[doc(hidden)]
pub struct IndexedApprovalObserver {
    conn: Connection,
    path: PathBuf,
    remaining_targets: usize,
    remaining_bytes: usize,
    omitted: bool,
}

/// Observation states for an exact frozen plan revision.
#[doc(hidden)]
pub enum ObservedApproval {
    Unique(Box<ApprovalRecord>),
    Missing,
    Ambiguous,
    Omitted,
}

/// A coherent opening of either authority ledger format for observation.
#[doc(hidden)]
pub enum AuthorityObservation {
    Legacy(Vec<ApprovalRecord>),
    Indexed(IndexedApprovalObserver),
}

enum ObservedApprovalKey<'a> {
    Id(&'a str),
    Target(&'a str, u64),
}

impl IndexedApprovalObserver {
    pub fn omitted(&self) -> bool {
        self.omitted
    }

    pub fn find(
        &mut self,
        plan_id: &str,
        revision: u64,
    ) -> Result<ObservedApproval, AuthorityError> {
        validate_identifier("plan_id", plan_id)?;
        validate_revision("plan_revision", revision)?;
        self.read(ObservedApprovalKey::Target(plan_id, revision))
    }

    pub fn by_id(&mut self, approval_id: &str) -> Result<ObservedApproval, AuthorityError> {
        validate_identifier("approval_id", approval_id)?;
        self.read(ObservedApprovalKey::Id(approval_id))
    }

    fn read(&mut self, key: ObservedApprovalKey<'_>) -> Result<ObservedApproval, AuthorityError> {
        let Some(remaining) = self.remaining_targets.checked_sub(1) else {
            self.omitted = true;
            return Ok(ObservedApproval::Omitted);
        };
        self.remaining_targets = remaining;
        let sql_err = |err: rusqlite::Error| map_ledger_error(&self.path, err.into());
        let tx = self.conn.transaction().map_err(sql_err)?;
        let target_order = match key {
            ObservedApprovalKey::Id(_) => None,
            ObservedApprovalKey::Target(plan_id, revision) => {
                let mut statement = tx
                    .prepare_cached(
                        "SELECT storage_order FROM approvals
                     WHERE plan_id = ?1 AND plan_revision = ?2 ORDER BY storage_order LIMIT 2",
                    )
                    .map_err(sql_err)?;
                let mut rows = statement
                    .query(params![plan_id, revision])
                    .map_err(sql_err)?;
                let Some(row) = rows.next().map_err(sql_err)? else {
                    return Ok(ObservedApproval::Missing);
                };
                let first: i64 = row.get(0).map_err(sql_err)?;
                if rows.next().map_err(sql_err)?.is_some() {
                    return Ok(ObservedApproval::Ambiguous);
                }
                Some(first)
            }
        };
        let column = if target_order.is_some() {
            "storage_order"
        } else {
            "approval_id"
        };
        let query = format!(
            "SELECT approval_id, subject_digest, binding_id, plan_id, plan_revision, length(payload),
                    CASE WHEN length(payload) <= ?2 THEN payload END
             FROM approvals WHERE {column} = ?1"
        );
        let mut statement = tx.prepare_cached(&query).map_err(sql_err)?;
        let budget = self.remaining_bytes.min(MAX_ROW_BYTES) as i64;
        let mut rows = match key {
            ObservedApprovalKey::Id(id) => statement.query(params![id, budget]),
            ObservedApprovalKey::Target(_, _) => statement.query(params![target_order, budget]),
        }
        .map_err(sql_err)?;
        let Some(row) = rows.next().map_err(sql_err)? else {
            return Ok(ObservedApproval::Missing);
        };
        let id: String = row.get(0).map_err(sql_err)?;
        let digest: String = row.get(1).map_err(sql_err)?;
        let binding_id: String = row.get(2).map_err(sql_err)?;
        let plan_id: String = row.get(3).map_err(sql_err)?;
        let revision: u64 = row.get(4).map_err(sql_err)?;
        let size: usize = row.get(5).map_err(sql_err)?;
        if size > MAX_ROW_BYTES {
            return Err(map_ledger_error(
                &self.path,
                LedgerError::Format("oversized indexed approval record".into()),
            ));
        }
        let ValueRef::Blob(payload) = row.get_ref(6).map_err(sql_err)? else {
            self.omitted = true;
            return Ok(ObservedApproval::Omitted);
        };
        self.remaining_bytes -= size;
        let record = decode_indexed_approval(
            &self.path,
            &id,
            &digest,
            &binding_id,
            &plan_id,
            revision,
            payload,
        )?;
        Ok(ObservedApproval::Unique(Box::new(record)))
    }
}

impl AuthorityStore {
    /// Opens or initializes a private [`AuthorityStore`] in `dir` backed by the operator-provided
    /// [`RegistryStore`] and [`PlanStore`].
    ///
    /// Enforces private `0700` directory and `0600` file permissions, refuses symlink components,
    /// verifies that `dir` is separate from the registry and plan store directories, acquires a
    /// stable `fs2` cross-process lock (`authority.lock`), and validates any pre-existing ledger
    /// file (`approvals.json`) without overwriting corrupt state.
    pub fn open(
        dir: impl AsRef<Path>,
        registry: Arc<RegistryStore>,
        plans: Arc<PlanStore>,
    ) -> Result<Self, AuthorityError> {
        ensure_platform_supported().map_err(|err| AuthorityError::SecurityViolation {
            path: dir.as_ref().display().to_string(),
            reason: err.to_string(),
        })?;

        let raw_dir = dir.as_ref();
        let resolved_input = if raw_dir.is_absolute() {
            raw_dir.to_path_buf()
        } else {
            std::env::current_dir()?.join(raw_dir)
        };

        let dir_path =
            ensure_private_dir(&resolved_input, "authority store directory").map_err(|err| {
                AuthorityError::SecurityViolation {
                    path: resolved_input.display().to_string(),
                    reason: err.to_string(),
                }
            })?;

        if dir_path.starts_with(registry.config_dir())
            || registry.config_dir().starts_with(&dir_path)
        {
            return Err(AuthorityError::SecurityViolation {
                path: dir_path.display().to_string(),
                reason: format!(
                    "authority store directory `{}` must be separate from registry store directory `{}`",
                    dir_path.display(),
                    registry.config_dir().display()
                ),
            });
        }

        if dir_path.starts_with(plans.dir()) || plans.dir().starts_with(&dir_path) {
            return Err(AuthorityError::SecurityViolation {
                path: dir_path.display().to_string(),
                reason: format!(
                    "authority store directory `{}` must be separate from plan store directory `{}`",
                    dir_path.display(),
                    plans.dir().display()
                ),
            });
        }

        let approvals_path = dir_path.join(APPROVALS_FILE_NAME);
        let lock_path = dir_path.join(APPROVALS_LOCK_FILE_NAME);

        let store = Self {
            dir: dir_path,
            approvals_path,
            lock_path,
            registry,
            plans,
            in_process_lock: Mutex::new(()),
        };

        {
            let _in_proc = store
                .in_process_lock
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let _file_lock = store.acquire_exclusive_lock()?;
            if let AuthorityLedger::Indexed(conn) = store.read_ledger_locked(true)? {
                conn.prepare(
                    "SELECT approval_id, subject_digest, binding_id, payload FROM approvals",
                )
                .map_err(|err| map_ledger_error(&store.approvals_path, err.into()))?;
            }
        }

        Ok(store)
    }

    /// Returns the canonical private directory backing this [`AuthorityStore`].
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Returns the shared [`RegistryStore`] handle backing this authority store.
    ///
    /// This is a trusted Rust-only handle for sharing the exact operator-configured store and
    /// preserving `Arc` identity. It is never serialized or exposed through MCP responses.
    pub fn registry(&self) -> &Arc<RegistryStore> {
        &self.registry
    }

    /// Returns the shared [`PlanStore`] handle backing this authority store.
    ///
    /// This is a trusted Rust-only handle for sharing the exact operator-configured store and
    /// preserving `Arc` identity. It is never serialized or exposed through MCP responses.
    pub fn plans(&self) -> &Arc<PlanStore> {
        &self.plans
    }

    /// Returns the path to `approvals.json` inside [`Self::dir`].
    pub fn approvals_path(&self) -> &Path {
        &self.approvals_path
    }

    /// Returns the path to `authority.lock` inside [`Self::dir`].
    pub fn lock_path(&self) -> &Path {
        &self.lock_path
    }

    /// Prepares a read-only [`OperatorApprovalPreview`] from an [`OperatorApprovalIntent`]
    /// without persisting an approval record or mutating any store state.
    ///
    /// Retrieves the exact requested active published plan revision and current registry snapshot,
    /// computes `expected_plan_digest` via [`compile_plan_revision`] without auto-upgrading
    /// requested revisions, constructs the full [`OperatorApprovalRequest`], and delegates to
    /// [`Self::preview_for_operator`]. Any concurrent revision or digest change causes a
    /// validation mismatch rather than silent refreshing.
    pub fn prepare_for_operator(
        &self,
        intent: OperatorApprovalIntent,
    ) -> Result<OperatorApprovalPreview, AuthorityError> {
        self.prepare_for_operator_internal(intent, &BTreeMap::new())
    }

    /// Prepares a read-only [`OperatorApprovalPreview`] from a strict v2
    /// [`OperatorApprovalIntentV2`] carrying optional per-task `required_changed_paths`, without
    /// persisting an approval record or mutating any store state.
    pub fn prepare_for_operator_v2(
        &self,
        intent_v2: OperatorApprovalIntentV2,
    ) -> Result<OperatorApprovalPreview, AuthorityError> {
        validate_v2_schema_version(intent_v2.schema_version)?;
        self.prepare_for_operator_internal(intent_v2.intent, &intent_v2.task_required_changed_paths)
    }

    fn prepare_for_operator_internal(
        &self,
        intent: OperatorApprovalIntent,
        task_required_changed_paths: &BTreeMap<String, Vec<String>>,
    ) -> Result<OperatorApprovalPreview, AuthorityError> {
        let binding_id = validate_identifier("binding_id", &intent.binding_id)?;
        let thread_uuid = validate_canonical_thread_uuid("thread_uuid", &intent.thread_uuid)?;
        let plan_id = validate_identifier("plan_id", &intent.plan_id)?;
        let plan_revision = validate_revision("plan_revision", intent.plan_revision)?;
        let expected_registry_revision = validate_revision(
            "expected_registry_revision",
            intent.expected_registry_revision,
        )?;

        let plan = self
            .plans
            .get_revision(&plan_id, plan_revision)?
            .ok_or_else(|| AuthorityError::PlanNotFound {
                plan_id: plan_id.clone(),
                revision: plan_revision,
            })?;

        if plan.binding_id != binding_id {
            return Err(AuthorityError::BindingMismatch {
                plan_id: plan_id.clone(),
                expected_binding_id: plan.binding_id,
                actual_binding_id: binding_id,
            });
        }

        if !plan.status.is_active_published() {
            return Err(AuthorityError::UnpublishedOrSupersededPlan {
                plan_id: plan_id.clone(),
                revision: plan_revision,
                status: plan.status,
            });
        }

        let registry_snapshot =
            self.registry
                .snapshot()
                .map_err(|err| AuthorityError::Registry {
                    reason: err.to_string(),
                })?;

        if expected_registry_revision != plan.profile_revision
            || registry_snapshot.revision != expected_registry_revision
        {
            return Err(AuthorityError::StaleRegistryRevision {
                plan_id: plan_id.clone(),
                plan_revision,
                expected_registry_revision,
                plan_profile_revision: plan.profile_revision,
                actual_registry_revision: registry_snapshot.revision,
            });
        }

        let compiled_plan = compile_plan_revision(&plan, &registry_snapshot)?;

        let request = OperatorApprovalRequest {
            binding_id,
            thread_uuid,
            plan_id,
            plan_revision,
            expected_registry_revision,
            expected_plan_digest: compiled_plan.plan_digest,
            repository_path: intent.repository_path,
            base_commit: intent.base_commit,
            approved_task_ids: intent.approved_task_ids,
            approved_write_paths: intent.approved_write_paths,
            max_parallel: intent.max_parallel,
            budgets: intent.budgets,
        };

        self.preview_for_operator_internal(request, task_required_changed_paths)
    }

    /// Validates an [`OperatorApprovalRequest`] and returns a private [`OperatorApprovalPreview`]
    /// containing the actual normalized request, `subject_digest`, and frozen task records
    /// without writing `approvals.json` or starting any worker or host process.
    ///
    /// Note that opening [`AuthorityStore`] via [`Self::open`] may initialize the private
    /// authority directory and lock file (`authority.lock`), but [`Self::preview_for_operator`]
    /// never persists an approval record.
    pub fn preview_for_operator(
        &self,
        request: OperatorApprovalRequest,
    ) -> Result<OperatorApprovalPreview, AuthorityError> {
        self.preview_for_operator_internal(request, &BTreeMap::new())
    }

    /// Validates a strict v2 [`OperatorApprovalRequestV2`] (including per-task
    /// `required_changed_paths`) and returns a private [`OperatorApprovalPreview`] without writing
    /// `approvals.json` or starting any worker or host process.
    pub fn preview_for_operator_v2(
        &self,
        request_v2: OperatorApprovalRequestV2,
    ) -> Result<OperatorApprovalPreview, AuthorityError> {
        validate_v2_schema_version(request_v2.schema_version)?;
        self.preview_for_operator_internal(
            request_v2.request,
            &request_v2.task_required_changed_paths,
        )
    }

    fn preview_for_operator_internal(
        &self,
        request: OperatorApprovalRequest,
        task_required_changed_paths: &BTreeMap<String, Vec<String>>,
    ) -> Result<OperatorApprovalPreview, AuthorityError> {
        let record =
            self.build_validated_approval_record(request, task_required_changed_paths, 0)?;
        Ok(preview_from_record(&record))
    }

    /// Validates and persists an [`OperatorApprovalRequest`] only when the rebuilt candidate's
    /// `subject_digest` matches `expected_subject_digest` under the exclusive authority store lock.
    ///
    /// Enforces 64-character lowercase hex validation on `expected_subject_digest`, acquires the
    /// same in-process and cross-process ledger locks used for persistence, rebuilds the complete
    /// validated [`ApprovalRecord`] candidate against current store state, and verifies
    /// `record.subject_digest == expected_subject_digest` **before** returning any pre-existing
    /// idempotent summary or writing `approvals.json`.
    pub fn approve_confirmed(
        &self,
        request: OperatorApprovalRequest,
        expected_subject_digest: &str,
    ) -> Result<ApprovalSummary, AuthorityError> {
        let checked_digest =
            validate_sha256_hex("expected_subject_digest", expected_subject_digest)?;
        let now_ms = current_unix_epoch_ms()?;
        self.approve_at_internal(
            request,
            &BTreeMap::new(),
            now_ms,
            Some(&checked_digest),
            None,
        )
    }

    /// Validates and persists a strict v2 [`OperatorApprovalRequestV2`] (including per-task
    /// `required_changed_paths`) only when the rebuilt candidate's `subject_digest` matches
    /// `expected_subject_digest` under the exclusive authority store lock.
    pub fn approve_confirmed_v2(
        &self,
        request_v2: OperatorApprovalRequestV2,
        expected_subject_digest: &str,
    ) -> Result<ApprovalSummary, AuthorityError> {
        validate_v2_schema_version(request_v2.schema_version)?;
        let checked_digest =
            validate_sha256_hex("expected_subject_digest", expected_subject_digest)?;
        let now_ms = current_unix_epoch_ms()?;
        self.approve_at_internal(
            request_v2.request,
            &request_v2.task_required_changed_paths,
            now_ms,
            Some(&checked_digest),
            None,
        )
    }

    /// Reconstructs and verifies an exact normalized [`OperatorApprovalPreview`] (including any
    /// per-task `required_changed_paths`) and `expected_subject_digest` while holding the
    /// exclusive authority store lock, persisting the approval only on an exact match.
    pub fn approve_confirmed_preview(
        &self,
        preview: OperatorApprovalPreview,
        expected_subject_digest: &str,
    ) -> Result<ApprovalSummary, AuthorityError> {
        let checked_digest =
            validate_sha256_hex("expected_subject_digest", expected_subject_digest)?;
        let now_ms = current_unix_epoch_ms()?;
        self.approve_confirmed_preview_at(preview, now_ms, &checked_digest)
    }

    /// Reconstructs and verifies an exact normalized [`OperatorApprovalPreview`] (including any
    /// per-task `required_changed_paths`) and `expected_subject_digest` under the exclusive
    /// authority store lock using an explicit `created_at_ms` timestamp.
    pub fn approve_confirmed_preview_at(
        &self,
        preview: OperatorApprovalPreview,
        created_at_ms: i64,
        expected_subject_digest: &str,
    ) -> Result<ApprovalSummary, AuthorityError> {
        let checked_digest =
            validate_sha256_hex("expected_subject_digest", expected_subject_digest)?;
        let task_required_changed_paths = preview.task_required_changed_paths()?;
        self.approve_at_internal(
            preview.request.clone(),
            &task_required_changed_paths,
            created_at_ms,
            Some(&checked_digest),
            Some(&preview),
        )
    }

    /// Validates an operator approval request against the pinned plan revision, global registry,
    /// Git repository, base commit, CLI executables, and write scopes, persisting an immutable
    /// frozen [`ApprovalRecord`] and returning its bounded [`ApprovalSummary`].
    ///
    /// ## Security & Authority Invariants
    ///
    /// - **Operator-only**: Only the trusted operator CLI or Tauri control panel may call this
    ///   method; MCP tools must never call or expose `approve`.
    /// - **UI confirmation boundary**: The operator UI must explicitly display and confirm the
    ///   request parameters with the user; this method validates and records the artifact and does
    ///   not by itself prove human action.
    /// - **No execution or status side effects**: `approved != started` and `approved != accepted`.
    ///   This method never mutates `PlanStatus::Received` or `PlanStatus::Applied`, never spawns
    ///   workers, never performs Git merge/push, and never derives approval from worker text.
    /// - **Idempotent determinism**: Repeating an identical valid [`OperatorApprovalRequest`]
    ///   returns the existing immutable [`ApprovalSummary`] with its original creation timestamp.
    pub fn approve(
        &self,
        request: OperatorApprovalRequest,
    ) -> Result<ApprovalSummary, AuthorityError> {
        let now_ms = current_unix_epoch_ms()?;
        self.approve_at(request, now_ms)
    }

    /// Validates and persists an [`OperatorApprovalRequest`] using an explicit `created_at_ms`
    /// timestamp when creating a new record (preserving the original timestamp on idempotent
    /// repeats).
    pub fn approve_at(
        &self,
        request: OperatorApprovalRequest,
        created_at_ms: i64,
    ) -> Result<ApprovalSummary, AuthorityError> {
        self.approve_at_internal(request, &BTreeMap::new(), created_at_ms, None, None)
    }

    /// Validates and persists a strict v2 [`OperatorApprovalRequestV2`] (including per-task
    /// `required_changed_paths`).
    pub fn approve_v2(
        &self,
        request_v2: OperatorApprovalRequestV2,
    ) -> Result<ApprovalSummary, AuthorityError> {
        let now_ms = current_unix_epoch_ms()?;
        self.approve_at_v2(request_v2, now_ms)
    }

    /// Validates and persists a strict v2 [`OperatorApprovalRequestV2`] using an explicit
    /// `created_at_ms` timestamp when creating a new record.
    pub fn approve_at_v2(
        &self,
        request_v2: OperatorApprovalRequestV2,
        created_at_ms: i64,
    ) -> Result<ApprovalSummary, AuthorityError> {
        validate_v2_schema_version(request_v2.schema_version)?;
        self.approve_at_internal(
            request_v2.request,
            &request_v2.task_required_changed_paths,
            created_at_ms,
            None,
            None,
        )
    }

    fn approve_at_internal(
        &self,
        request: OperatorApprovalRequest,
        task_required_changed_paths: &BTreeMap<String, Vec<String>>,
        created_at_ms: i64,
        expected_subject_digest: Option<&str>,
        expected_preview: Option<&OperatorApprovalPreview>,
    ) -> Result<ApprovalSummary, AuthorityError> {
        let checked_expected_digest = match expected_subject_digest {
            Some(raw) => Some(validate_sha256_hex("expected_subject_digest", raw)?),
            None => None,
        };

        let _in_proc = self
            .in_process_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let _file_lock = self.acquire_exclusive_lock()?;
        let ledger = self.read_ledger_locked(true)?;

        let record = self.build_validated_approval_record(
            request,
            task_required_changed_paths,
            created_at_ms,
        )?;

        if let Some(supplied_preview) = expected_preview {
            let reconstructed_preview = preview_from_record(&record);
            if &reconstructed_preview != supplied_preview {
                return Err(AuthorityError::validation(
                    "preview",
                    "supplied approval preview does not match the reconstructed authoritative preview",
                ));
            }
        }

        if let Some(expected_digest) = checked_expected_digest.as_deref() {
            if record.subject_digest != expected_digest {
                return Err(AuthorityError::validation(
                    "expected_subject_digest",
                    format!(
                        "compiled approval subject_digest `{}` did not match expected_subject_digest `{expected_digest}`",
                        record.subject_digest
                    ),
                ));
            }
        }

        let existing = ledger.records(
            &self.approvals_path,
            ApprovalSelection::Identity(&record.approval_id, &record.subject_digest),
        )?;
        if let Some(existing) = existing.first() {
            if existing.approval_id != record.approval_id
                || existing.subject_digest != record.subject_digest
            {
                return Err(AuthorityError::CorruptStore {
                    path: self.approvals_path.display().to_string(),
                    reason: format!(
                        "conflicting approval_id `{}` / subject_digest `{}` in authority store",
                        existing.approval_id, existing.subject_digest
                    ),
                });
            }
            return Ok(existing.to_summary());
        }

        let summary = record.to_summary();
        ledger.insert(&self.approvals_path, record)?;
        Ok(summary)
    }

    /// Loads the complete private [`ApprovalRecord`] for `approval_id` (operator-only).
    ///
    /// Rereads and verifies the on-disk ledger under the cross-process lock before returning the
    /// record.
    pub fn get_for_operator(&self, approval_id: &str) -> Result<ApprovalRecord, AuthorityError> {
        validate_identifier("approval_id", approval_id)?;
        let _in_proc = self
            .in_process_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let _file_lock = self.acquire_exclusive_lock()?;
        self.read_ledger_locked(false)?
            .records(&self.approvals_path, ApprovalSelection::Id(approval_id))?
            .into_iter()
            .next()
            .ok_or_else(|| AuthorityError::ApprovalNotFound {
                approval_id: approval_id.to_string(),
            })
    }

    /// Reads and validates all [`ApprovalRecord`] entries from an existing private (`0700`)
    /// authority directory without creating the directory or acquiring/creating `authority.lock`.
    ///
    /// Shares the private-file, per-record bounds, schema, identity and digest checks used by
    /// [`Self::get_for_operator`].
    pub fn read_snapshot_readonly_at(
        dir: impl AsRef<Path>,
    ) -> Result<Vec<ApprovalRecord>, AuthorityError> {
        let dir_path = validate_existing_private_authority_dir(dir.as_ref())?;
        let approvals_path = dir_path.join(APPROVALS_FILE_NAME);
        AuthorityLedger::open(&approvals_path, false)?
            .records(&approvals_path, ApprovalSelection::All)
    }

    /// Opens a bounded observer if the approval store has converted. Legacy reads are handled
    /// separately so the desktop can preserve its existing partial JSON projection.
    #[doc(hidden)]
    pub fn indexed_observer_at(
        dir: &Path,
        max_targets: usize,
        max_bytes: usize,
    ) -> Result<Option<IndexedApprovalObserver>, AuthorityError> {
        let dir = validate_existing_private_authority_dir(dir)?;
        let path = dir.join(APPROVALS_FILE_NAME);
        if !matches!(
            LedgerFile::open(&path).map_err(|err| map_ledger_error(&path, err))?,
            LedgerFile::Indexed
        ) {
            return Ok(None);
        }
        open_indexed_observer(path, max_targets, max_bytes).map(Some)
    }

    /// Opens a bounded observer or a single legacy snapshot from the observed ledger descriptor.
    #[doc(hidden)]
    pub fn observe_readonly_at(
        dir: &Path,
        max_targets: usize,
        max_bytes: usize,
    ) -> Result<AuthorityObservation, AuthorityError> {
        let dir = validate_existing_private_authority_dir(dir)?;
        let path = dir.join(APPROVALS_FILE_NAME);
        match LedgerFile::open(&path).map_err(|err| map_ledger_error(&path, err))? {
            LedgerFile::Missing => Ok(AuthorityObservation::Legacy(Vec::new())),
            LedgerFile::Legacy(file) => Ok(AuthorityObservation::Legacy(
                read_legacy(file, &path)?.approvals,
            )),
            LedgerFile::Indexed => open_indexed_observer(path, max_targets, max_bytes)
                .map(AuthorityObservation::Indexed),
        }
    }

    /// Reads a binding's approval records without creating or acquiring `authority.lock`.
    pub fn read_binding_readonly_at(
        dir: impl AsRef<Path>,
        binding_id: &str,
    ) -> Result<Vec<ApprovalRecord>, AuthorityError> {
        validate_identifier("binding_id", binding_id)?;
        let dir_path = validate_existing_private_authority_dir(dir.as_ref())?;
        let path = dir_path.join(APPROVALS_FILE_NAME);
        AuthorityLedger::open(&path, false)?.records(&path, ApprovalSelection::Binding(binding_id))
    }

    /// Reads and validates a single private [`ApprovalRecord`] by `approval_id` from an existing
    /// private (`0700`) authority directory without creating the directory or acquiring/creating
    /// `authority.lock`.
    pub fn get_for_operator_readonly_at(
        dir: impl AsRef<Path>,
        approval_id: &str,
    ) -> Result<ApprovalRecord, AuthorityError> {
        validate_identifier("approval_id", approval_id)?;
        let dir_path = validate_existing_private_authority_dir(dir.as_ref())?;
        let approvals_path = dir_path.join(APPROVALS_FILE_NAME);
        AuthorityLedger::open(&approvals_path, false)?
            .records(&approvals_path, ApprovalSelection::Id(approval_id))?
            .into_iter()
            .next()
            .ok_or_else(|| AuthorityError::ApprovalNotFound {
                approval_id: approval_id.to_string(),
            })
    }

    /// Reads and validates all [`ApprovalRecord`] entries in [`Self::dir`] without acquiring or
    /// creating `authority.lock`.
    pub fn snapshot_readonly(&self) -> Result<Vec<ApprovalRecord>, AuthorityError> {
        Self::read_snapshot_readonly_at(&self.dir)
    }

    /// Reads and validates a single private [`ApprovalRecord`] by `approval_id` in [`Self::dir`]
    /// without acquiring or creating `authority.lock`.
    pub fn get_for_operator_readonly(
        &self,
        approval_id: &str,
    ) -> Result<ApprovalRecord, AuthorityError> {
        Self::get_for_operator_readonly_at(&self.dir, approval_id)
    }

    /// Lists bounded [`ApprovalSummary`] records for `binding_id` without exposing executable
    /// paths, credentials, or task instructions.
    pub fn list_for_binding(
        &self,
        binding_id: &str,
    ) -> Result<Vec<ApprovalSummary>, AuthorityError> {
        validate_identifier("binding_id", binding_id)?;
        let _in_proc = self
            .in_process_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let _file_lock = self.acquire_exclusive_lock()?;
        let approvals = self
            .read_ledger_locked(false)?
            .records(&self.approvals_path, ApprovalSelection::Binding(binding_id))?;
        Ok(approvals.iter().map(ApprovalRecord::to_summary).collect())
    }

    /// Materializes a persisted approval by `approval_id` for a specific runtime `session_binding`
    /// and private `work_area_root`.
    ///
    /// ## Enforcement & Synthesis Rules
    ///
    /// - Loads the trusted [`ApprovalRecord`] from disk by `approval_id` (never from caller data).
    /// - Enforces `session_binding.thread_uuid == record.thread_uuid`. The runtime session's
    ///   software-generated `session_binding.binding_id` may differ from the paired chat
    ///   `record.binding_id` and becomes the **only** entry in each generated profile's
    ///   `allowed_binding_ids`.
    /// - Rejects materialization if the source plan revision has been `Superseded` in
    ///   [`PlanStore`], while a newer unpublished `Draft` revision alone leaves the approved
    ///   published revision valid.
    /// - Validates `work_area_root` side-effect-free (canonical/non-symlink, private `0700` if
    ///   existing or inside an operator-owned ancestor directory if new, and non-overlapping with
    ///   `repository_path` or `.git`). Never calls `WorktreeManager::new`.
    /// - Synthesizes `WorkersConfig` for selected `antigravity` and `opencode_v2` tasks only
    ///   (`workers: None` for native-only approvals) and validates it via side-effect-free
    ///   [`WorkersConfig::validate`].
    pub fn materialize(
        &self,
        approval_id: &str,
        session_binding: &Binding,
        work_area_root: &Path,
    ) -> Result<MaterializedPlan, AuthorityError> {
        validate_identifier("approval_id", approval_id)?;
        validate_identifier("session_binding.binding_id", &session_binding.binding_id)?;
        let session_thread_uuid = validate_canonical_thread_uuid(
            "session_binding.thread_uuid",
            &session_binding.thread_uuid,
        )?;

        let record = self.get_for_operator(approval_id)?;

        if session_thread_uuid != record.thread_uuid {
            return Err(AuthorityError::ThreadUuidMismatch {
                approval_id: record.approval_id,
                expected_thread_uuid: record.thread_uuid,
                actual_thread_uuid: session_thread_uuid,
            });
        }

        let source_plan = self
            .plans
            .get_revision(&record.plan_id, record.plan_revision)?
            .ok_or_else(|| AuthorityError::PlanNotFound {
                plan_id: record.plan_id.clone(),
                revision: record.plan_revision,
            })?;

        if source_plan.binding_id != record.binding_id {
            return Err(AuthorityError::BindingMismatch {
                plan_id: record.plan_id.clone(),
                expected_binding_id: source_plan.binding_id,
                actual_binding_id: record.binding_id,
            });
        }

        if !source_plan.status.is_active_published() {
            return Err(AuthorityError::UnpublishedOrSupersededPlan {
                plan_id: record.plan_id.clone(),
                revision: record.plan_revision,
                status: source_plan.status,
            });
        }

        let (canonical_repo, normalized_base_commit) =
            validate_repository_and_base_commit(&record.repository_path, &record.base_commit)?;
        if canonical_repo != record.repository_path || normalized_base_commit != record.base_commit
        {
            return Err(AuthorityError::CorruptStore {
                path: self.approvals_path.display().to_string(),
                reason: format!(
                    "approval `{}` repository_path or base_commit no longer matches canonical target",
                    record.approval_id
                ),
            });
        }
        for op_path in &record.approved_write_paths {
            validate_write_scope_entry_at_base_commit(
                op_path,
                &canonical_repo,
                &normalized_base_commit,
                "approved_write_paths entry",
            )?;
        }

        let checked_work_area = validate_work_area_for_materialization(
            work_area_root,
            &record.repository_path,
            &self.dir,
            self.registry.config_dir(),
            self.plans.dir(),
        )?;

        let mut profiles = Vec::new();
        let mut task_dispatch = Vec::new();
        let mut native_routes = Vec::new();

        for task in &record.tasks {
            for task_path in &task.allowed_write_paths {
                validate_write_scope_entry_at_base_commit(
                    task_path,
                    &canonical_repo,
                    &normalized_base_commit,
                    "task allowed_write_paths entry",
                )?;
                if !is_task_scope_contained_in_operator_allowlist(
                    task_path,
                    &record.approved_write_paths,
                ) {
                    return Err(AuthorityError::UnapprovedTaskWriteScope {
                        task_id: task.task_id.clone(),
                        task_path: task_path.clone(),
                        reason: "task write scope is not covered componentwise by operator approved_write_paths".to_string(),
                    });
                }
            }
            if let Some(ref required_paths) = task.required_changed_paths {
                validate_required_changed_paths_at_base_commit(
                    &task.task_id,
                    required_paths,
                    &task.allowed_write_paths,
                    &canonical_repo,
                    &normalized_base_commit,
                )?;
            }
            if task.provider.is_some() {
                let profile_config = build_approved_worker_profile_config(
                    &record,
                    task,
                    &session_binding.binding_id,
                    &checked_work_area,
                    &self.approvals_path,
                )?;
                let profile_id = profile_config.profile_id.clone();
                let command_key =
                    task.command_key
                        .clone()
                        .ok_or_else(|| AuthorityError::CorruptStore {
                            path: self.approvals_path.display().to_string(),
                            reason: format!(
                                "worker task `{}` is missing command_key",
                                task.task_id
                            ),
                        })?;

                profiles.push(profile_config);

                task_dispatch.push(ApprovedTaskDispatch {
                    task_id: task.task_id.clone(),
                    task_digest: task.task_digest.clone(),
                    profile_id,
                    command_key,
                    instruction: task.instruction.clone(),
                });
            } else {
                native_routes.push(NativeRoute {
                    task_id: task.task_id.clone(),
                    task_digest: task.task_digest.clone(),
                    title: task.title.clone(),
                    instruction: task.instruction.clone(),
                    role: task.role,
                    difficulty: task.difficulty,
                    tool_id: task.tool_id.clone(),
                    adapter: task.adapter,
                    model_id: task.model_id.clone(),
                    model_arg: task.model_arg.clone(),
                    effort: task.effort.clone(),
                    depends_on: task.depends_on.clone(),
                    allowed_write_paths: task.allowed_write_paths.clone(),
                    thread_uuid: record.thread_uuid.clone(),
                    session_binding_id: session_binding.binding_id.clone(),
                });
            }
        }

        let workers = if profiles.is_empty() {
            None
        } else {
            let workers_config = WorkersConfig {
                max_parallel: record.max_parallel,
                profiles,
            };
            validate_workers_config_side_effect_free(&workers_config)?;
            Some(workers_config)
        };

        Ok(MaterializedPlan {
            approval_id: record.approval_id,
            subject_digest: record.subject_digest,
            workers,
            task_dispatch,
            native_routes,
        })
    }

    fn build_validated_approval_record(
        &self,
        request: OperatorApprovalRequest,
        task_required_changed_paths: &BTreeMap<String, Vec<String>>,
        created_at_ms: i64,
    ) -> Result<ApprovalRecord, AuthorityError> {
        let binding_id = validate_identifier("binding_id", &request.binding_id)?;
        let thread_uuid = validate_canonical_thread_uuid("thread_uuid", &request.thread_uuid)?;
        let plan_id = validate_identifier("plan_id", &request.plan_id)?;
        let plan_revision = validate_revision("plan_revision", request.plan_revision)?;
        let expected_registry_revision = validate_revision(
            "expected_registry_revision",
            request.expected_registry_revision,
        )?;
        let expected_plan_digest =
            validate_sha256_hex("expected_plan_digest", &request.expected_plan_digest)?;

        if !(MIN_APPROVAL_MAX_PARALLEL..=MAX_APPROVAL_MAX_PARALLEL).contains(&request.max_parallel)
        {
            return Err(AuthorityError::validation(
                "max_parallel",
                format!(
                    "max_parallel must be between {MIN_APPROVAL_MAX_PARALLEL} and {MAX_APPROVAL_MAX_PARALLEL} (got {})",
                    request.max_parallel
                ),
            ));
        }

        request
            .budgets
            .validate()
            .map_err(|err| AuthorityError::validation("budgets", err.to_string()))?;

        if request.approved_task_ids.is_empty()
            || request.approved_task_ids.len() > MAX_APPROVED_TASKS
        {
            return Err(AuthorityError::validation(
                "approved_task_ids",
                format!(
                    "approved_task_ids must contain between 1 and {MAX_APPROVED_TASKS} task IDs (got {})",
                    request.approved_task_ids.len()
                ),
            ));
        }

        let mut selected_task_set = BTreeSet::new();
        for task_id in &request.approved_task_ids {
            validate_identifier("approved_task_ids entry", task_id)?;
            if !selected_task_set.insert(task_id.clone()) {
                return Err(AuthorityError::validation(
                    "approved_task_ids",
                    format!("duplicate task_id `{task_id}` in approved_task_ids"),
                ));
            }
        }

        if task_required_changed_paths.len() > MAX_APPROVED_TASKS {
            return Err(AuthorityError::validation(
                "task_required_changed_paths",
                format!(
                    "task_required_changed_paths cannot reference more than {MAX_APPROVED_TASKS} tasks (got {})",
                    task_required_changed_paths.len()
                ),
            ));
        }
        for task_id in task_required_changed_paths.keys() {
            validate_identifier("task_required_changed_paths entry", task_id)?;
            if !selected_task_set.contains(task_id) {
                return Err(AuthorityError::validation(
                    "task_required_changed_paths",
                    format!(
                        "task_required_changed_paths references unselected or unknown task `{task_id}`"
                    ),
                ));
            }
        }

        if request.approved_write_paths.is_empty()
            || request.approved_write_paths.len() > MAX_APPROVED_WRITE_PATHS
        {
            return Err(AuthorityError::validation(
                "approved_write_paths",
                format!(
                    "approved_write_paths must contain between 1 and {MAX_APPROVED_WRITE_PATHS} entries (got {})",
                    request.approved_write_paths.len()
                ),
            ));
        }

        let plan = self
            .plans
            .get_revision(&plan_id, plan_revision)?
            .ok_or_else(|| AuthorityError::PlanNotFound {
                plan_id: plan_id.clone(),
                revision: plan_revision,
            })?;

        if plan.binding_id != binding_id {
            return Err(AuthorityError::BindingMismatch {
                plan_id: plan_id.clone(),
                expected_binding_id: plan.binding_id,
                actual_binding_id: binding_id,
            });
        }

        if !plan.status.is_active_published() {
            return Err(AuthorityError::UnpublishedOrSupersededPlan {
                plan_id: plan_id.clone(),
                revision: plan_revision,
                status: plan.status,
            });
        }

        let registry_snapshot =
            self.registry
                .snapshot()
                .map_err(|err| AuthorityError::Registry {
                    reason: err.to_string(),
                })?;

        if expected_registry_revision != plan.profile_revision
            || registry_snapshot.revision != expected_registry_revision
        {
            return Err(AuthorityError::StaleRegistryRevision {
                plan_id: plan_id.clone(),
                plan_revision,
                expected_registry_revision,
                plan_profile_revision: plan.profile_revision,
                actual_registry_revision: registry_snapshot.revision,
            });
        }

        let compiled_plan = compile_plan_revision(&plan, &registry_snapshot)?;
        if compiled_plan.plan_digest != expected_plan_digest {
            return Err(AuthorityError::PlanDigestMismatch {
                plan_id: plan_id.clone(),
                plan_revision,
                expected_plan_digest,
                actual_plan_digest: compiled_plan.plan_digest,
            });
        }

        let (canonical_repo, normalized_base_commit) =
            validate_repository_and_base_commit(&request.repository_path, &request.base_commit)?;

        for (label, store_dir) in [
            ("authority store", self.dir.as_path()),
            ("registry store", self.registry.config_dir()),
            ("plan store", self.plans.dir()),
        ] {
            if canonical_repo.starts_with(store_dir) || store_dir.starts_with(&canonical_repo) {
                return Err(AuthorityError::InvalidRepository {
                    path: canonical_repo.display().to_string(),
                    reason: format!(
                        "repository_path `{}` must not overlap {label} directory `{}`",
                        canonical_repo.display(),
                        store_dir.display()
                    ),
                });
            }
        }

        let mut validated_operator_write_paths =
            Vec::with_capacity(request.approved_write_paths.len());
        let mut seen_op_paths = BTreeSet::new();
        for op_path in &request.approved_write_paths {
            let validated = validate_write_scope_entry_at_base_commit(
                op_path,
                &canonical_repo,
                &normalized_base_commit,
                "approved_write_paths entry",
            )?;
            if !seen_op_paths.insert(validated.clone()) {
                return Err(AuthorityError::InvalidWriteScope {
                    path: op_path.clone(),
                    reason: format!("duplicate entry `{op_path}` in approved_write_paths"),
                });
            }
            validated_operator_write_paths.push(validated);
        }

        // Verify every requested task ID exists in the compiled plan.
        for requested_id in &request.approved_task_ids {
            if compiled_plan.task(requested_id).is_none() {
                return Err(AuthorityError::UnknownTask {
                    plan_id: plan_id.clone(),
                    plan_revision,
                    task_id: requested_id.clone(),
                });
            }
        }

        // Enforce transitive predecessor selection closure: new approvals must reject any
        // selection missing any direct or transitive predecessor, and must never silently
        // expand the approved task set.
        for compiled_task in &compiled_plan.tasks {
            if !selected_task_set.contains(&compiled_task.id) {
                continue;
            }
            let mut visited = BTreeSet::new();
            let mut missing_predecessors = BTreeSet::new();
            let mut queue: VecDeque<&str> = compiled_task
                .depends_on
                .iter()
                .map(String::as_str)
                .collect();

            while let Some(pred_id) = queue.pop_front() {
                if !visited.insert(pred_id.to_string()) {
                    continue;
                }
                let pred_task =
                    compiled_plan
                        .task(pred_id)
                        .ok_or_else(|| AuthorityError::UnknownTask {
                            plan_id: plan_id.clone(),
                            plan_revision,
                            task_id: pred_id.to_string(),
                        })?;
                if !selected_task_set.contains(pred_id) {
                    missing_predecessors.insert(pred_id.to_string());
                }
                for upstream in &pred_task.depends_on {
                    queue.push_back(upstream.as_str());
                }
            }

            if !missing_predecessors.is_empty() {
                let missing_list = missing_predecessors
                    .into_iter()
                    .collect::<Vec<_>>()
                    .join(", ");
                return Err(AuthorityError::validation(
                    "approved_task_ids",
                    format!(
                        "selected task `{}` is missing required transitive predecessor(s) in approved_task_ids: {missing_list}",
                        compiled_task.id
                    ),
                ));
            }
        }

        let mut frozen_tasks = Vec::with_capacity(selected_task_set.len());
        let mut canonical_approved_task_ids = Vec::with_capacity(selected_task_set.len());
        let mut executable_profile_count = 0usize;

        for compiled_task in &compiled_plan.tasks {
            if !selected_task_set.contains(&compiled_task.id) {
                continue;
            }

            if compiled_task.allowed_write_paths.is_empty() {
                return Err(AuthorityError::InvalidWriteScope {
                    path: String::new(),
                    reason: format!(
                        "selected task `{}` must have at least one allowed_write_paths entry",
                        compiled_task.id
                    ),
                });
            }

            let mut validated_task_write_paths =
                Vec::with_capacity(compiled_task.allowed_write_paths.len());
            for task_path in &compiled_task.allowed_write_paths {
                let checked_task_path = validate_write_scope_entry_at_base_commit(
                    task_path,
                    &canonical_repo,
                    &normalized_base_commit,
                    "task allowed_write_paths entry",
                )?;
                if !is_task_scope_contained_in_operator_allowlist(
                    &checked_task_path,
                    &validated_operator_write_paths,
                ) {
                    return Err(AuthorityError::UnapprovedTaskWriteScope {
                        task_id: compiled_task.id.clone(),
                        task_path: checked_task_path,
                        reason: "task write scope is not covered componentwise by operator approved_write_paths (file-exact or trailing-`/` directory prefix)".to_string(),
                    });
                }
                validated_task_write_paths.push(checked_task_path);
            }

            let validated_required_changed_paths =
                match task_required_changed_paths.get(&compiled_task.id) {
                    Some(raw_required) => Some(validate_required_changed_paths_at_base_commit(
                        &compiled_task.id,
                        raw_required,
                        &validated_task_write_paths,
                        &canonical_repo,
                        &normalized_base_commit,
                    )?),
                    None => None,
                };

            let (
                provider,
                canonical_executable,
                base_model,
                effort,
                cli_model_arg,
                standalone,
                file_permissions,
            ) = match compiled_task.adapter {
                ToolAdapter::Antigravity | ToolAdapter::OpencodeV2 | ToolAdapter::CodexCli
                    if compiled_task.adapter != ToolAdapter::CodexCli
                        || compiled_task.role == threadlane_registry::WorkflowRole::Coder =>
                {
                    executable_profile_count += 1;
                    if executable_profile_count > MAX_EXECUTABLE_PROFILES_PER_APPROVAL {
                        return Err(AuthorityError::validation(
                            "approved_task_ids",
                            format!(
                                "selected executable worker profile count ({executable_profile_count}) exceeds maximum of {MAX_EXECUTABLE_PROFILES_PER_APPROVAL}"
                            ),
                        ));
                    }

                    validate_executable_worker_instruction(&compiled_task.instruction).map_err(
                        |err| match err {
                            AuthorityError::Validation { field, reason } => {
                                AuthorityError::Validation {
                                    field,
                                    reason: format!("task `{}` {reason}", compiled_task.id),
                                }
                            }
                            other => other,
                        },
                    )?;

                    let (resolved_provider, canonical_exe) =
                        resolve_and_validate_worker_executable(
                            &compiled_task.tool_id,
                            &compiled_task.id,
                            compiled_task.adapter,
                            compiled_task.executable_path.as_deref(),
                        )?;

                    let (resolved_base_model, resolved_effort, resolved_cli_arg) =
                        validate_worker_task_static(
                            resolved_provider,
                            &canonical_exe,
                            &compiled_task.model_arg,
                            compiled_task.choice.effort.as_deref(),
                            &canonical_repo,
                            &normalized_base_commit,
                            &validated_task_write_paths,
                            &compiled_task.instruction,
                            &request.budgets,
                            &self.dir,
                        )?;

                    (
                        Some(resolved_provider),
                        Some(canonical_exe),
                        resolved_base_model,
                        resolved_effort,
                        Some(resolved_cli_arg),
                        Some(resolved_provider == WorkerProvider::OpenCodeV2),
                        Some(WorkerFilePermissions::TaskFiles),
                    )
                }
                ToolAdapter::CodexCli => (
                    None,
                    None,
                    compiled_task.model_arg.clone(),
                    compiled_task.choice.effort.clone(),
                    None,
                    None,
                    None,
                ),
                other => {
                    return Err(AuthorityError::UnsupportedTaskAdapter {
                        plan_id: plan_id.clone(),
                        task_id: compiled_task.id.clone(),
                        adapter: other,
                        reason: format!(
                            "adapter `{other}` is unsupported for headless worker execution; only `antigravity`, `opencode_v2`, and native follower `codex_cli` are supported"
                        ),
                    });
                }
            };

            let instruction_digest = sha256_hex(compiled_task.instruction.as_bytes());
            canonical_approved_task_ids.push(compiled_task.id.clone());
            frozen_tasks.push(ApprovedTaskRecord {
                task_id: compiled_task.id.clone(),
                title: compiled_task.title.clone(),
                instruction: compiled_task.instruction.clone(),
                instruction_digest,
                role: compiled_task.role,
                difficulty: compiled_task.difficulty,
                tool_id: compiled_task.tool_id.clone(),
                adapter: compiled_task.adapter,
                provider,
                canonical_executable,
                model_id: compiled_task.choice.model_id.clone(),
                model_arg: compiled_task.model_arg.clone(),
                base_model,
                effort,
                cli_model_arg,
                standalone,
                file_permissions,
                depends_on: compiled_task.depends_on.clone(),
                allowed_write_paths: validated_task_write_paths,
                required_changed_paths: validated_required_changed_paths,
                task_digest: compiled_task.task_digest.clone(),
                profile_id: None,
                command_key: None,
            });
        }

        let mut record = ApprovalRecord {
            approval_id: String::new(),
            subject_digest: String::new(),
            policy_version: AUTHORITY_POLICY_VERSION,
            binding_id,
            thread_uuid,
            plan_id,
            plan_revision,
            profile_id: compiled_plan.profile_id,
            registry_revision: expected_registry_revision,
            plan_digest: compiled_plan.plan_digest,
            repository_path: canonical_repo,
            base_commit: normalized_base_commit,
            approved_task_ids: canonical_approved_task_ids,
            approved_write_paths: validated_operator_write_paths,
            max_parallel: request.max_parallel,
            budgets: request.budgets,
            tasks: frozen_tasks,
            created_at_ms,
        };

        let core_digest = compute_authority_core_digest(&record)?;
        for task in &mut record.tasks {
            if task.provider.is_some() {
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
        }

        let subject_digest = compute_record_subject_digest(&record)?;
        let approval_id = derive_approval_id(&subject_digest);
        record.subject_digest = subject_digest;
        record.approval_id = approval_id;

        verify_approval_record_integrity(&record, &self.approvals_path)?;
        Ok(record)
    }

    fn acquire_exclusive_lock(&self) -> Result<ExclusiveLockGuard, AuthorityError> {
        let lock_file = open_private_lock_file(&self.lock_path, "authority store lock file")
            .map_err(|err| AuthorityError::SecurityViolation {
                path: self.lock_path.display().to_string(),
                reason: err.to_string(),
            })?;
        lock_file
            .lock_exclusive()
            .map_err(|err| AuthorityError::Io {
                operation: "lock_exclusive".to_string(),
                reason: err.to_string(),
            })?;
        Ok(ExclusiveLockGuard { file: lock_file })
    }

    fn read_ledger_locked(&self, writable: bool) -> Result<AuthorityLedger, AuthorityError> {
        validate_existing_private_authority_dir(&self.dir)?;
        AuthorityLedger::open(&self.approvals_path, writable)
    }
}

fn open_indexed_observer(
    path: PathBuf,
    max_targets: usize,
    max_bytes: usize,
) -> Result<IndexedApprovalObserver, AuthorityError> {
    let conn = indexed_ledger::open_index(&path, APPLICATION_ID, false)
        .map_err(|err| map_ledger_error(&path, err))?;
    Ok(IndexedApprovalObserver {
        conn,
        path,
        remaining_targets: max_targets,
        remaining_bytes: max_bytes,
        omitted: false,
    })
}

enum AuthorityLedger {
    Legacy(PersistedAuthorityLedger),
    Indexed(Connection),
}

#[derive(Clone, Copy)]
enum ApprovalSelection<'a> {
    All,
    Binding(&'a str),
    Id(&'a str),
    Identity(&'a str, &'a str),
}

impl AuthorityLedger {
    fn open(path: &Path, writable: bool) -> Result<Self, AuthorityError> {
        match LedgerFile::open(path).map_err(|err| map_ledger_error(path, err))? {
            LedgerFile::Missing => Ok(Self::Legacy(PersistedAuthorityLedger::default())),
            LedgerFile::Legacy(file) => Ok(Self::Legacy(read_legacy(file, path)?)),
            LedgerFile::Indexed => indexed_ledger::open_index(path, APPLICATION_ID, writable)
                .map(Self::Indexed)
                .map_err(|err| map_ledger_error(path, err)),
        }
    }

    fn records(
        &self,
        path: &Path,
        selection: ApprovalSelection<'_>,
    ) -> Result<Vec<ApprovalRecord>, AuthorityError> {
        let conn = match self {
            Self::Legacy(ledger) => {
                return Ok(ledger
                    .approvals
                    .iter()
                    .filter(|record| match selection {
                        ApprovalSelection::All => true,
                        ApprovalSelection::Binding(id) => record.binding_id == id,
                        ApprovalSelection::Id(id) => record.approval_id == id,
                        ApprovalSelection::Identity(id, digest) => {
                            record.approval_id == id || record.subject_digest == digest
                        }
                    })
                    .cloned()
                    .collect());
            }
            Self::Indexed(conn) => conn,
        };
        let clause = match selection {
            ApprovalSelection::All => "",
            ApprovalSelection::Binding(_) => "WHERE binding_id = ?2",
            ApprovalSelection::Id(_) => "WHERE approval_id = ?2",
            ApprovalSelection::Identity(_, _) => "WHERE approval_id = ?2 OR subject_digest = ?3",
        };
        let query = format!(
            "SELECT approval_id, subject_digest, binding_id, plan_id, plan_revision,
                    CASE WHEN length(payload) <= ?1 THEN payload END
             FROM approvals {clause} ORDER BY storage_order"
        );
        let sql_err = |err: rusqlite::Error| map_ledger_error(path, err.into());
        let mut stmt = conn.prepare(&query).map_err(sql_err)?;
        let max_bytes = MAX_ROW_BYTES as i64;
        let mut rows = match selection {
            ApprovalSelection::All => stmt.query(params![max_bytes]),
            ApprovalSelection::Binding(id) | ApprovalSelection::Id(id) => {
                stmt.query(params![max_bytes, id])
            }
            ApprovalSelection::Identity(id, digest) => stmt.query(params![max_bytes, id, digest]),
        }
        .map_err(sql_err)?;
        let mut records = Vec::new();
        while let Some(row) = rows.next().map_err(sql_err)? {
            let id: String = row.get(0).map_err(sql_err)?;
            let digest: String = row.get(1).map_err(sql_err)?;
            let binding_id: String = row.get(2).map_err(sql_err)?;
            let plan_id: String = row.get(3).map_err(sql_err)?;
            let plan_revision: u64 = row.get(4).map_err(sql_err)?;
            let ValueRef::Blob(payload) = row.get_ref(5).map_err(sql_err)? else {
                return Err(map_ledger_error(
                    path,
                    LedgerError::Format("invalid or oversized indexed approval record".into()),
                ));
            };
            let record = decode_indexed_approval(
                path,
                &id,
                &digest,
                &binding_id,
                &plan_id,
                plan_revision,
                payload,
            )?;
            records.push(record);
        }
        Ok(records)
    }

    fn insert(self, path: &Path, record: ApprovalRecord) -> Result<(), AuthorityError> {
        let storage_result = match self {
            Self::Legacy(mut ledger) => {
                ledger.approvals.push(record);
                let serialized = serde_json::to_vec_pretty(&ledger).map_err(|err| {
                    AuthorityError::validation(
                        "approvals",
                        format!("failed to serialize ledger: {err}"),
                    )
                })?;
                if serialized.len() <= MAX_AUTHORITY_STORE_BYTES
                    && ledger.approvals.len() <= MAX_APPROVALS_IN_STORE
                {
                    indexed_ledger::write_legacy(path, &serialized)
                } else {
                    let empty = serde_json::to_vec(&PersistedAuthorityLedger::default())
                        .map_err(|err| AuthorityError::validation("approvals", err.to_string()))?;
                    indexed_ledger::migrate(path, APPLICATION_ID, APPROVAL_SCHEMA, &empty, |tx| {
                        for entry in &ledger.approvals {
                            insert_indexed_approval(tx, entry)?;
                        }
                        Ok(())
                    })
                }
            }
            Self::Indexed(conn) => insert_indexed_approval(&conn, &record),
        };
        storage_result.map_err(|err| map_ledger_error(path, err))
    }
}

fn decode_indexed_approval(
    path: &Path,
    id: &str,
    digest: &str,
    binding_id: &str,
    plan_id: &str,
    plan_revision: u64,
    payload: &[u8],
) -> Result<ApprovalRecord, AuthorityError> {
    let record: ApprovalRecord = serde_json::from_slice(payload).map_err(|err| {
        map_ledger_error(
            path,
            LedgerError::Format(format!("invalid indexed approval: {err}")),
        )
    })?;
    if (
        record.approval_id.as_str(),
        record.subject_digest.as_str(),
        record.binding_id.as_str(),
        record.plan_id.as_str(),
        record.plan_revision,
    ) != (id, digest, binding_id, plan_id, plan_revision)
    {
        return Err(map_ledger_error(
            path,
            LedgerError::Format("indexed approval record key mismatch".into()),
        ));
    }
    verify_approval_record_integrity(&record, path)?;
    Ok(record)
}

fn insert_indexed_approval(conn: &Connection, record: &ApprovalRecord) -> Result<(), LedgerError> {
    let payload = serde_json::to_vec(record).map_err(|err| LedgerError::Format(err.to_string()))?;
    if payload.len() > MAX_ROW_BYTES {
        return Err(LedgerError::Format(
            "serialized approval record exceeds row limit".into(),
        ));
    }
    conn.execute(
        "INSERT INTO approvals (approval_id, subject_digest, binding_id, plan_id, plan_revision, payload)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            record.approval_id,
            record.subject_digest,
            record.binding_id,
            record.plan_id,
            record.plan_revision,
            payload
        ],
    )?;
    Ok(())
}

fn map_ledger_error(path: &Path, err: LedgerError) -> AuthorityError {
    match err {
        LedgerError::Io(err) => AuthorityError::from(err),
        LedgerError::Security(reason) => AuthorityError::SecurityViolation {
            path: path.display().to_string(),
            reason,
        },
        other => AuthorityError::CorruptStore {
            path: path.display().to_string(),
            reason: other.to_string(),
        },
    }
}

/// Projects a validated [`ApprovalRecord`] into its normalized [`OperatorApprovalPreview`].
fn preview_from_record(record: &ApprovalRecord) -> OperatorApprovalPreview {
    OperatorApprovalPreview {
        request: OperatorApprovalRequest {
            binding_id: record.binding_id.clone(),
            thread_uuid: record.thread_uuid.clone(),
            plan_id: record.plan_id.clone(),
            plan_revision: record.plan_revision,
            expected_registry_revision: record.registry_revision,
            expected_plan_digest: record.plan_digest.clone(),
            repository_path: record.repository_path.clone(),
            base_commit: record.base_commit.clone(),
            approved_task_ids: record.approved_task_ids.clone(),
            approved_write_paths: record.approved_write_paths.clone(),
            max_parallel: record.max_parallel,
            budgets: record.budgets.clone(),
        },
        subject_digest: record.subject_digest.clone(),
        tasks: record.tasks.clone(),
    }
}

/// Reconstructs frozen profile metadata for the strict and recorded-identity wrappers.
fn build_frozen_worker_profile_metadata(
    record: &ApprovalRecord,
    task: &ApprovedTaskRecord,
    session_binding_id: &str,
    work_area_root: &Path,
    store_path_label: &Path,
) -> Result<WorkerProfileConfig, AuthorityError> {
    if !task.is_frozen_headless_worker() {
        return Err(AuthorityError::CorruptStore {
            path: store_path_label.display().to_string(),
            reason: format!(
                "worker task `{}` has incomplete frozen execution pins",
                task.task_id
            ),
        });
    }
    let provider = task.provider.ok_or_else(|| AuthorityError::CorruptStore {
        path: store_path_label.display().to_string(),
        reason: format!("worker task `{}` is missing provider", task.task_id),
    })?;
    let executable =
        task.canonical_executable
            .clone()
            .ok_or_else(|| AuthorityError::CorruptStore {
                path: store_path_label.display().to_string(),
                reason: format!(
                    "worker task `{}` is missing canonical_executable",
                    task.task_id
                ),
            })?;
    let profile_id = task
        .profile_id
        .clone()
        .ok_or_else(|| AuthorityError::CorruptStore {
            path: store_path_label.display().to_string(),
            reason: format!("worker task `{}` is missing profile_id", task.task_id),
        })?;
    let command_key = task
        .command_key
        .clone()
        .ok_or_else(|| AuthorityError::CorruptStore {
            path: store_path_label.display().to_string(),
            reason: format!("worker task `{}` is missing command_key", task.task_id),
        })?;

    let standalone = provider == WorkerProvider::OpenCodeV2;
    let allowed_models = BTreeSet::from([task.base_model.clone()]);
    let allowed_write_paths: BTreeSet<String> = task.allowed_write_paths.iter().cloned().collect();

    let spec_template = WorkerSpecTemplate {
        provider,
        executable,
        model: task.base_model.clone(),
        effort: task.effort.clone(),
        allowed_models,
        standalone,
        session_id: None,
        repository_path: record.repository_path.clone(),
        base_commit: record.base_commit.clone(),
        work_area_root: work_area_root.to_path_buf(),
        allowed_write_paths,
        file_permissions: WorkerFilePermissions::TaskFiles,
        budgets: record.budgets.clone(),
    };

    let dependency_input = if task.depends_on.is_empty() {
        None
    } else {
        Some(DependencyInputPolicy {
            seal_path: work_area_root
                .join(MANIFESTS_SUBDIR)
                .join(DEPENDENCIES_MANIFEST_SUBDIR)
                .join(format!("{}.json", task.task_id)),
            approval_id: record.approval_id.clone(),
            approval_subject_digest: record.subject_digest.clone(),
            task_id: task.task_id.clone(),
            task_digest: task.task_digest.clone(),
            instruction_digest: task.instruction_digest.clone(),
            command_key,
        })
    };

    Ok(WorkerProfileConfig {
        profile_id,
        allowed_binding_ids: BTreeSet::from([session_binding_id.to_string()]),
        spec: spec_template,
        dependency_input,
    })
}

/// Synthesizes and validates the exact frozen [`WorkerProfileConfig`] for an approved headless
/// worker task (`antigravity` or `opencode_v2`) against `session_binding_id` and `work_area_root`.
///
/// Reused by both [`AuthorityStore::materialize`] and host execution-binding/profile validation
/// so static profile digests (`ValidatedWorkerProfile::profile_digest`) can never drift across
/// non-default budgets, efforts, or providers (`standalone == false` for Antigravity,
/// `standalone == true` for OpenCode Go).
pub fn build_approved_worker_profile_config(
    record: &ApprovalRecord,
    task: &ApprovedTaskRecord,
    session_binding_id: &str,
    work_area_root: &Path,
    store_path_label: &Path,
) -> Result<WorkerProfileConfig, AuthorityError> {
    let profile_config = build_frozen_worker_profile_metadata(
        record,
        task,
        session_binding_id,
        work_area_root,
        store_path_label,
    )?;

    // Validate full WorkerSpec (including TaskFiles permission rules for both AGY and OC).
    let full_spec = profile_config.spec.to_worker_spec(task.instruction.clone());
    full_spec
        .validate()
        .map_err(|err| AuthorityError::WorkersConfigInvalid {
            reason: format!(
                "profile `{}` spec validation failed: {err}",
                profile_config.profile_id
            ),
        })?;

    Ok(profile_config)
}

/// Computes the deterministic frozen profile 64-hex SHA-256 identity digest for an approved
/// headless worker task from recorded metadata alone.
///
/// This helper is strictly for read-only recorded-history identity verification and never grants
/// runtime execution, materialization, or dispatch authority.
pub fn compute_recorded_history_worker_profile_digest(
    record: &ApprovalRecord,
    task: &ApprovedTaskRecord,
    session_binding_id: &str,
    work_area_root: &Path,
    store_path_label: &Path,
) -> Result<String, AuthorityError> {
    let profile_config = build_frozen_worker_profile_metadata(
        record,
        task,
        session_binding_id,
        work_area_root,
        store_path_label,
    )?;
    threadlane::compute_frozen_profile_identity_digest(&profile_config).map_err(|err| {
        AuthorityError::WorkersConfigInvalid {
            reason: format!(
                "profile `{}` frozen identity digest failed: {err}",
                profile_config.profile_id
            ),
        }
    })
}

fn validate_workers_config_side_effect_free(
    workers_config: &WorkersConfig,
) -> Result<(), AuthorityError> {
    workers_config
        .validate()
        .map(|_| ())
        .map_err(|err| AuthorityError::WorkersConfigInvalid {
            reason: err.to_string(),
        })
}

fn validate_existing_private_authority_dir(dir: &Path) -> Result<PathBuf, AuthorityError> {
    ensure_platform_supported().map_err(|err| AuthorityError::SecurityViolation {
        path: dir.display().to_string(),
        reason: err.to_string(),
    })?;
    if dir.as_os_str().is_empty() {
        return Err(AuthorityError::SecurityViolation {
            path: String::new(),
            reason: "authority store directory path must not be empty".to_string(),
        });
    }
    let resolved_input = if dir.is_absolute() {
        dir.to_path_buf()
    } else {
        std::env::current_dir()?.join(dir)
    };
    let clean =
        validate_absolute_no_symlink_components(&resolved_input, "authority store directory")
            .map_err(|err| AuthorityError::SecurityViolation {
                path: resolved_input.display().to_string(),
                reason: err.to_string(),
            })?;
    let meta = fs::symlink_metadata(&clean).map_err(|err| AuthorityError::Io {
        operation: "symlink_metadata".to_string(),
        reason: err.to_string(),
    })?;
    if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
        return Err(AuthorityError::SecurityViolation {
            path: clean.display().to_string(),
            reason: "authority store directory must be an existing non-symlink directory"
                .to_string(),
        });
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = meta.permissions().mode() & 0o777;
        if mode & 0o077 != 0 {
            return Err(AuthorityError::SecurityViolation {
                path: clean.display().to_string(),
                reason: format!(
                    "authority store directory has non-private permissions {:04o} (expected 0700)",
                    mode
                ),
            });
        }
    }
    Ok(clean)
}

fn read_legacy(
    file: File,
    approvals_path: &Path,
) -> Result<PersistedAuthorityLedger, AuthorityError> {
    let open_meta = file.metadata()?;
    if open_meta.len() > MAX_AUTHORITY_STORE_BYTES as u64 {
        return Err(AuthorityError::CorruptStore {
            path: approvals_path.display().to_string(),
            reason: format!(
                "authority ledger file size ({} bytes) exceeds maximum of {MAX_AUTHORITY_STORE_BYTES} bytes",
                open_meta.len()
            ),
        });
    }

    let mut bytes = Vec::with_capacity(
        usize::try_from(open_meta.len())
            .unwrap_or(1024)
            .min(MAX_AUTHORITY_STORE_BYTES + 1),
    );
    file.take((MAX_AUTHORITY_STORE_BYTES as u64) + 1)
        .read_to_end(&mut bytes)
        .map_err(|err| AuthorityError::Io {
            operation: "read_ledger".to_string(),
            reason: err.to_string(),
        })?;

    if bytes.len() > MAX_AUTHORITY_STORE_BYTES {
        return Err(AuthorityError::CorruptStore {
            path: approvals_path.display().to_string(),
            reason: format!(
                "authority ledger exceeds maximum size of {MAX_AUTHORITY_STORE_BYTES} bytes"
            ),
        });
    }

    let ledger: PersistedAuthorityLedger =
        serde_json::from_slice(&bytes).map_err(|err| AuthorityError::CorruptStore {
            path: approvals_path.display().to_string(),
            reason: format!("invalid JSON in authority ledger: {err}"),
        })?;

    if ledger.schema_version != AUTHORITY_SCHEMA_VERSION {
        return Err(AuthorityError::CorruptStore {
            path: approvals_path.display().to_string(),
            reason: format!(
                "unsupported authority schema_version {} (expected {AUTHORITY_SCHEMA_VERSION})",
                ledger.schema_version
            ),
        });
    }

    if ledger.approvals.len() > MAX_APPROVALS_IN_STORE {
        return Err(AuthorityError::CorruptStore {
            path: approvals_path.display().to_string(),
            reason: format!(
                "authority ledger contains {} approvals, exceeding maximum of {MAX_APPROVALS_IN_STORE}",
                ledger.approvals.len()
            ),
        });
    }

    let mut seen_ids = BTreeSet::new();
    let mut seen_digests = BTreeSet::new();
    for record in &ledger.approvals {
        verify_approval_record_integrity(record, approvals_path)?;
        if !seen_ids.insert(record.approval_id.clone()) {
            return Err(AuthorityError::CorruptStore {
                path: approvals_path.display().to_string(),
                reason: format!("duplicate approval_id `{}` in ledger", record.approval_id),
            });
        }
        if !seen_digests.insert(record.subject_digest.clone()) {
            return Err(AuthorityError::CorruptStore {
                path: approvals_path.display().to_string(),
                reason: format!(
                    "duplicate subject_digest `{}` in ledger",
                    record.subject_digest
                ),
            });
        }
    }

    Ok(ledger)
}

fn current_unix_epoch_ms() -> Result<i64, AuthorityError> {
    let duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|err| AuthorityError::Io {
            operation: "system_clock".to_string(),
            reason: err.to_string(),
        })?;
    i64::try_from(duration.as_millis()).map_err(|err| AuthorityError::Io {
        operation: "system_clock_overflow".to_string(),
        reason: err.to_string(),
    })
}
