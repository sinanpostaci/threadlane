use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::Read;
use std::path::{Component, Path, PathBuf};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use fs2::FileExt;
use rusqlite::{params, types::ValueRef, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};

use crate::error::PlanError;
use crate::indexed_ledger::{self, LedgerError, LedgerFile};
use crate::types::{DeliveryReceipt, PlanChange, PlanRevision, PlanStatus};
use crate::validation::{
    validate_identifier, validate_js_safe_revision, validate_plan_revision, validate_plan_tasks,
    validate_summary, MAX_PLANS_IN_STORE, MAX_PLAN_STORE_BYTES, MAX_REVISIONS_PER_PLAN,
    PLAN_STORE_SCHEMA_VERSION,
};

const LEDGER_FILENAME: &str = "plans.json";
const LOCK_FILENAME: &str = "plans.lock";
const APPLICATION_ID: u32 = u32::from_be_bytes(*b"TLPL");
// Covers the field limits of 64 tasks, including worst-case JSON escaping.
const MAX_ROW_BYTES: usize = 64 * 1024 * 1024;
const PLAN_COLUMNS: &str =
    "plan_id, binding_id, revision, status, CASE WHEN length(payload) <= ?1 THEN payload END";
const PLAN_SCHEMA: &str = "
    CREATE TABLE plan_revisions (
        plan_id TEXT NOT NULL,
        binding_id TEXT NOT NULL,
        revision INTEGER NOT NULL CHECK (revision BETWEEN 1 AND 9007199254740991),
        status TEXT NOT NULL CHECK (status IN ('draft','published','received','applied','superseded')),
        payload BLOB NOT NULL,
        PRIMARY KEY (plan_id, revision)
    ) STRICT, WITHOUT ROWID;
    CREATE INDEX plans_by_binding ON plan_revisions (binding_id, plan_id, revision);
    CREATE INDEX published_plan_revisions ON plan_revisions (plan_id, revision)
        WHERE status IN ('published','received','applied');
";

impl From<LedgerError> for PlanError {
    fn from(err: LedgerError) -> Self {
        match err {
            LedgerError::Io(err) => Self::from(err),
            LedgerError::Security(reason) => Self::SecurityViolation(reason),
            other => Self::CorruptStore(other.to_string()),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PersistedPlanLedger {
    schema_version: u32,
    revisions: Vec<PlanRevision>,
}

impl Default for PersistedPlanLedger {
    fn default() -> Self {
        Self {
            schema_version: PLAN_STORE_SCHEMA_VERSION,
            revisions: Vec::new(),
        }
    }
}

/// Durable, cross-process locked, versioned plan ledger backed by a private directory (`0700`/`0600`).
#[derive(Debug)]
pub struct PlanStore {
    dir: PathBuf,
    ledger_path: PathBuf,
    lock_path: PathBuf,
    in_process_lock: Mutex<()>,
}

/// Private indexed reader for desktop observation. Limits counts and serialized bytes read,
/// independently of the capacity of the underlying durable store.
#[doc(hidden)]
pub struct IndexedPlanObserver {
    conn: Connection,
    remaining_reads: usize,
    remaining_bytes: usize,
    omitted: bool,
}

/// A coherent observation opening of either ledger format.
#[doc(hidden)]
pub enum PlanObservation {
    Legacy(Vec<PlanRevision>),
    Indexed(IndexedPlanObserver),
}

/// A lookup result that distinguishes omitted records from absent records.
#[doc(hidden)]
pub enum ObservedPlanRevision {
    Found(PlanRevision),
    Missing,
    Omitted,
}

enum PlanObservationKey {
    Head,
    Published,
    Exact(u64),
}

impl IndexedPlanObserver {
    pub fn omitted(&self) -> bool {
        self.omitted
    }

    /// Seeks successive plan IDs using the primary key. Historical payloads are skipped.
    pub fn first_heads(&mut self, limit: usize) -> Result<Vec<PlanRevision>, PlanError> {
        let mut heads = Vec::new();
        let mut after = String::new();
        for _ in 0..limit {
            let Some(plan_id) = self.next_plan_id(&after)? else {
                return Ok(heads);
            };
            if let ObservedPlanRevision::Found(head) = self.latest(&plan_id)? {
                heads.push(head);
            }
            after = plan_id;
        }
        self.omitted |= self.next_plan_id(&after)?.is_some();
        Ok(heads)
    }

    pub fn latest(&mut self, plan_id: &str) -> Result<ObservedPlanRevision, PlanError> {
        self.read(plan_id, PlanObservationKey::Head)
    }

    pub fn latest_published(&mut self, plan_id: &str) -> Result<ObservedPlanRevision, PlanError> {
        self.read(plan_id, PlanObservationKey::Published)
    }

    pub fn exact(
        &mut self,
        plan_id: &str,
        revision: u64,
    ) -> Result<ObservedPlanRevision, PlanError> {
        validate_js_safe_revision("revision", revision)?;
        self.read(plan_id, PlanObservationKey::Exact(revision))
    }

    fn next_plan_id(&self, after: &str) -> Result<Option<String>, PlanError> {
        let id: Option<String> = self
            .conn
            .prepare_cached(
                "SELECT CASE WHEN length(CAST(plan_id AS BLOB)) <= ?2 THEN plan_id END
             FROM plan_revisions WHERE plan_id > ?1 ORDER BY plan_id LIMIT 1",
            )
            .map_err(LedgerError::from)?
            .query_row(params![after, crate::MAX_ID_LEN as i64], |row| row.get(0))
            .optional()
            .map_err(LedgerError::from)?;
        Ok(id)
    }

    fn read(
        &mut self,
        plan_id: &str,
        key: PlanObservationKey,
    ) -> Result<ObservedPlanRevision, PlanError> {
        validate_identifier("plan_id", plan_id)?;
        let Some(remaining) = self.remaining_reads.checked_sub(1) else {
            self.omitted = true;
            return Ok(ObservedPlanRevision::Omitted);
        };
        self.remaining_reads = remaining;
        let clause = match key {
            PlanObservationKey::Head => "ORDER BY revision DESC LIMIT 1",
            PlanObservationKey::Published => {
                "AND status IN ('published','received','applied') ORDER BY revision DESC LIMIT 1"
            }
            PlanObservationKey::Exact(_) => "AND revision = ?3",
        };
        let query = format!(
            "SELECT binding_id, revision, status, length(payload),
                    CASE WHEN length(payload) <= ?1 THEN payload END
             FROM plan_revisions WHERE plan_id = ?2 {clause}"
        );
        let mut stmt = self
            .conn
            .prepare_cached(&query)
            .map_err(LedgerError::from)?;
        let remaining_bytes = self.remaining_bytes.min(MAX_ROW_BYTES) as i64;
        let mut rows = match key {
            PlanObservationKey::Exact(revision) => {
                stmt.query(params![remaining_bytes, plan_id, revision])
            }
            _ => stmt.query(params![remaining_bytes, plan_id]),
        }
        .map_err(LedgerError::from)?;
        let Some(row) = rows.next().map_err(LedgerError::from)? else {
            return Ok(ObservedPlanRevision::Missing);
        };
        let binding_id: String = row.get(0).map_err(LedgerError::from)?;
        let revision: u64 = row.get(1).map_err(LedgerError::from)?;
        let status: String = row.get(2).map_err(LedgerError::from)?;
        let size: usize = row.get(3).map_err(LedgerError::from)?;
        if size > MAX_ROW_BYTES {
            return Err(PlanError::CorruptStore(
                "oversized indexed plan revision".into(),
            ));
        }
        let ValueRef::Blob(payload) = row.get_ref(4).map_err(LedgerError::from)? else {
            self.omitted = true;
            return Ok(ObservedPlanRevision::Omitted);
        };
        self.remaining_bytes -= size;
        let decoded = decode_indexed_revision(plan_id, &binding_id, revision, &status, payload)?;
        validate_plan_revision(&decoded).map_err(|err| PlanError::CorruptStore(err.to_string()))?;
        Ok(ObservedPlanRevision::Found(decoded))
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

impl PlanStore {
    /// Opens or initializes a [`PlanStore`] in `dir`, enforcing private `0700`/`0600` permissions,
    /// symlink refusal, bounded reads, and structural ledger verification.
    pub fn open(dir: impl AsRef<Path>) -> Result<Self, PlanError> {
        ensure_platform_supported()?;
        let dir_path = ensure_private_dir(dir.as_ref(), "plan store directory")?;
        let ledger_path = dir_path.join(LEDGER_FILENAME);
        let lock_path = dir_path.join(LOCK_FILENAME);

        let store = Self {
            dir: dir_path,
            ledger_path,
            lock_path,
            in_process_lock: Mutex::new(()),
        };

        // Acquire cross-process lock on open and verify any pre-existing ledger file without
        // overwriting corrupt state.
        {
            let _in_proc = store
                .in_process_lock
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let _file_lock = store.acquire_exclusive_lock()?;
            match LedgerFile::open(&store.ledger_path)? {
                LedgerFile::Missing => {}
                LedgerFile::Legacy(file) => {
                    read_legacy(file, &store.ledger_path)?;
                }
                LedgerFile::Indexed => {
                    let conn =
                        indexed_ledger::open_index(&store.ledger_path, APPLICATION_ID, true)?;
                    conn.prepare(
                        "SELECT plan_id, binding_id, revision, status, payload FROM plan_revisions",
                    )
                    .map_err(LedgerError::from)?;
                }
            }
        }

        Ok(store)
    }

    /// Returns the canonical private directory backing this [`PlanStore`].
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Returns a snapshot of all persisted [`PlanRevision`] records in deterministic
    /// `(plan_id, revision)` ascending order.
    pub fn snapshot(&self) -> Result<Vec<PlanRevision>, PlanError> {
        let _in_proc = self
            .in_process_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let _file_lock = self.acquire_exclusive_lock()?;
        read_revisions(&self.ledger_path, PlanSelection::All)
    }

    /// Reads a complete validated snapshot without creating or acquiring `plans.lock`.
    pub fn read_snapshot_readonly_at(
        dir: impl AsRef<Path>,
    ) -> Result<Vec<PlanRevision>, PlanError> {
        let path = readonly_ledger_path(dir.as_ref())?;
        read_revisions(&path, PlanSelection::All)
    }

    /// Opens the indexed desktop observer if the store has converted. Legacy reads are handled
    /// separately so the desktop can preserve its existing partial JSON projection.
    #[doc(hidden)]
    pub fn indexed_observer_at(
        dir: &Path,
        max_reads: usize,
        max_bytes: usize,
    ) -> Result<Option<IndexedPlanObserver>, PlanError> {
        let path = readonly_ledger_path(dir)?;
        if !matches!(LedgerFile::open(&path)?, LedgerFile::Indexed) {
            return Ok(None);
        }
        open_indexed_observer(&path, max_reads, max_bytes).map(Some)
    }

    /// Opens a bounded desktop reader against the same format observed on the ledger descriptor.
    #[doc(hidden)]
    pub fn observe_readonly_at(
        dir: &Path,
        max_reads: usize,
        max_bytes: usize,
    ) -> Result<PlanObservation, PlanError> {
        let path = readonly_ledger_path(dir)?;
        match LedgerFile::open(&path)? {
            LedgerFile::Missing => Ok(PlanObservation::Legacy(Vec::new())),
            LedgerFile::Legacy(file) => {
                Ok(PlanObservation::Legacy(read_legacy(file, &path)?.revisions))
            }
            LedgerFile::Indexed => {
                open_indexed_observer(&path, max_reads, max_bytes).map(PlanObservation::Indexed)
            }
        }
    }

    /// Reads a binding's plan histories without creating or acquiring `plans.lock`.
    pub fn read_binding_readonly_at(
        dir: impl AsRef<Path>,
        binding_id: &str,
    ) -> Result<Vec<PlanRevision>, PlanError> {
        validate_identifier("binding_id", binding_id)?;
        let path = readonly_ledger_path(dir.as_ref())?;
        read_revisions(&path, PlanSelection::Binding(binding_id))
    }

    /// Reads a plan's history without creating or acquiring `plans.lock`.
    pub fn read_plan_readonly_at(
        dir: impl AsRef<Path>,
        plan_id: &str,
    ) -> Result<Vec<PlanRevision>, PlanError> {
        validate_identifier("plan_id", plan_id)?;
        let path = readonly_ledger_path(dir.as_ref())?;
        read_revisions(&path, PlanSelection::Plan(plan_id))
    }

    /// Returns all revisions for `plan_id` in ascending revision order (`1..=current_revision`).
    pub fn plan_revisions(&self, plan_id: &str) -> Result<Vec<PlanRevision>, PlanError> {
        validate_identifier("plan_id", plan_id)?;
        let _in_proc = self
            .in_process_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let _file_lock = self.acquire_exclusive_lock()?;
        read_revisions(&self.ledger_path, PlanSelection::Plan(plan_id))
    }

    /// Returns the latest (`current`) [`PlanRevision`] for `plan_id`, or `None` if `plan_id`
    /// does not exist in the ledger.
    pub fn latest_revision(&self, plan_id: &str) -> Result<Option<PlanRevision>, PlanError> {
        let revisions = self.plan_revisions(plan_id)?;
        Ok(revisions.into_iter().last())
    }

    /// Returns a specific `(plan_id, revision)` from the ledger if present.
    pub fn get_revision(
        &self,
        plan_id: &str,
        revision: u64,
    ) -> Result<Option<PlanRevision>, PlanError> {
        validate_identifier("plan_id", plan_id)?;
        validate_js_safe_revision("revision", revision)?;
        let revisions = self.plan_revisions(plan_id)?;
        Ok(revisions.into_iter().find(|rev| rev.revision == revision))
    }

    /// Returns the [`DeliveryReceipt`] for a specific `(plan_id, revision)` if present.
    pub fn delivery_receipt(
        &self,
        plan_id: &str,
        revision: u64,
    ) -> Result<Option<DeliveryReceipt>, PlanError> {
        Ok(self
            .get_revision(plan_id, revision)?
            .map(|rev| rev.delivery_receipt()))
    }

    /// Returns all [`DeliveryReceipt`] records for `plan_id` in ascending revision order.
    pub fn delivery_receipts(&self, plan_id: &str) -> Result<Vec<DeliveryReceipt>, PlanError> {
        let revisions = self.plan_revisions(plan_id)?;
        Ok(revisions
            .iter()
            .map(PlanRevision::delivery_receipt)
            .collect())
    }

    /// Applies an atomic compare-and-swap [`PlanChange`] against `expected_revision` (the current
    /// revision of `change.plan_id()`, or `0` when creating a new plan).
    ///
    /// - [`PlanChange::SaveDraft`] validates the DAG/scopes/bounds, increments the revision number
    ///   (`expected_revision + 1`), marks any prior unpublished `Draft` revision of `plan_id` as
    ///   [`PlanStatus::Superseded`], and leaves any prior published revision untouched until the
    ///   new draft is explicitly published.
    /// - [`PlanChange::Publish`], [`PlanChange::Receive`], and [`PlanChange::Apply`] transition the
    ///   current revision (`revision == expected_revision == current_revision`) in place, treat an
    ///   exact repeat of the same transition as an idempotent no-op, and reject out-of-order or
    ///   backwards mutations on published revisions.
    pub fn change(
        &self,
        expected_revision: u64,
        change: PlanChange,
    ) -> Result<PlanRevision, PlanError> {
        self.change_at(expected_revision, change, current_time_ms())
    }

    /// Applies [`PlanStore::change`] using an explicit `now_ms` timestamp for newly created
    /// draft revisions.
    pub fn change_at(
        &self,
        expected_revision: u64,
        change: PlanChange,
        now_ms: i64,
    ) -> Result<PlanRevision, PlanError> {
        validate_js_safe_revision("expected_revision", expected_revision)?;
        if now_ms < 0 {
            return Err(PlanError::validation(
                "created_at_ms",
                "timestamp must be non-negative",
            ));
        }

        let _in_proc = self
            .in_process_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let _file_lock = self.acquire_exclusive_lock()?;
        let plan_id = validate_identifier("plan_id", change.plan_id())?;
        let mut ledger = match LedgerFile::open(&self.ledger_path)? {
            LedgerFile::Legacy(file) => read_legacy(file, &self.ledger_path)?,
            LedgerFile::Missing => PersistedPlanLedger::default(),
            LedgerFile::Indexed => {
                return self.change_indexed_locked(&plan_id, expected_revision, change, now_ms);
            }
        };
        let updated = apply_change_to_ledger(&mut ledger, expected_revision, change, now_ms)?;
        let serialized = serde_json::to_vec_pretty(&ledger)?;
        if serialized.len() <= MAX_PLAN_STORE_BYTES
            && distinct_plan_count(&ledger.revisions) <= MAX_PLANS_IN_STORE
        {
            indexed_ledger::write_legacy(&self.ledger_path, &serialized)?;
        } else {
            let empty = serde_json::to_vec(&PersistedPlanLedger::default())?;
            indexed_ledger::migrate(
                &self.ledger_path,
                APPLICATION_ID,
                PLAN_SCHEMA,
                &empty,
                |tx| {
                    for revision in &ledger.revisions {
                        write_indexed_revision(tx, revision)?;
                    }
                    Ok::<_, PlanError>(())
                },
            )?;
        }
        Ok(updated)
    }

    fn change_indexed_locked(
        &self,
        plan_id: &str,
        expected_revision: u64,
        change: PlanChange,
        now_ms: i64,
    ) -> Result<PlanRevision, PlanError> {
        let mut conn = indexed_ledger::open_index(&self.ledger_path, APPLICATION_ID, true)?;
        let tx = conn.transaction().map_err(LedgerError::from)?;
        let mut ledger = read_indexed(&tx, PlanSelection::Plan(plan_id))?;
        let previous_statuses: Vec<_> = ledger.revisions.iter().map(|r| r.status).collect();
        let updated = apply_change_to_ledger(&mut ledger, expected_revision, change, now_ms)?;
        for (idx, revision) in ledger.revisions.iter().enumerate() {
            if previous_statuses.get(idx) != Some(&revision.status) {
                write_indexed_revision(&tx, revision)?;
            }
        }
        tx.commit().map_err(LedgerError::from)?;
        Ok(updated)
    }

    fn acquire_exclusive_lock(&self) -> Result<ExclusiveLockGuard, PlanError> {
        ensure_private_dir(&self.dir, "plan store directory")?;
        let file = open_private_lock_file(&self.lock_path, "plan store lock file")?;
        file.lock_exclusive().map_err(|err| {
            PlanError::Io(format!(
                "failed to lock {}: {err}",
                self.lock_path.display()
            ))
        })?;
        Ok(ExclusiveLockGuard { file })
    }
}

fn open_indexed_observer(
    path: &Path,
    max_reads: usize,
    max_bytes: usize,
) -> Result<IndexedPlanObserver, PlanError> {
    Ok(IndexedPlanObserver {
        conn: indexed_ledger::open_index(path, APPLICATION_ID, false)?,
        remaining_reads: max_reads,
        remaining_bytes: max_bytes,
        omitted: false,
    })
}

fn readonly_ledger_path(dir: &Path) -> Result<PathBuf, PlanError> {
    ensure_platform_supported()?;
    let dir = resolve_clean_path(dir, "plan store directory")?;
    let meta = fs::symlink_metadata(&dir)?;
    if !meta.file_type().is_dir() {
        return Err(PlanError::SecurityViolation(
            "plan store directory must be a non-symlink directory".to_string(),
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if meta.permissions().mode() & 0o077 != 0 {
            return Err(PlanError::SecurityViolation(
                "plan store directory must have private 0700 permissions".to_string(),
            ));
        }
    }
    Ok(dir.join(LEDGER_FILENAME))
}

#[derive(Clone, Copy)]
enum PlanSelection<'a> {
    All,
    Binding(&'a str),
    Plan(&'a str),
}

fn read_revisions(
    path: &Path,
    selection: PlanSelection<'_>,
) -> Result<Vec<PlanRevision>, PlanError> {
    match LedgerFile::open(path)? {
        LedgerFile::Missing => Ok(Vec::new()),
        LedgerFile::Legacy(file) => {
            let ledger = read_legacy(file, path)?;
            Ok(ledger
                .revisions
                .into_iter()
                .filter(|rev| match selection {
                    PlanSelection::All => true,
                    PlanSelection::Binding(id) => rev.binding_id == id,
                    PlanSelection::Plan(id) => rev.plan_id == id,
                })
                .collect())
        }
        LedgerFile::Indexed => {
            let conn = indexed_ledger::open_index(path, APPLICATION_ID, false)?;
            Ok(read_indexed(&conn, selection)?.revisions)
        }
    }
}

fn read_legacy(file: File, path: &Path) -> Result<PersistedPlanLedger, PlanError> {
    let mut buf = Vec::new();
    file.take(MAX_PLAN_STORE_BYTES as u64 + 1)
        .read_to_end(&mut buf)?;
    if buf.len() > MAX_PLAN_STORE_BYTES {
        return Err(PlanError::SecurityViolation(format!(
            "plan store ledger `{}` exceeded maximum read bound of {MAX_PLAN_STORE_BYTES} bytes",
            path.display()
        )));
    }
    let mut ledger: PersistedPlanLedger = serde_json::from_slice(&buf).map_err(|err| {
        PlanError::CorruptStore(format!("invalid JSON in `{LEDGER_FILENAME}`: {err}"))
    })?;
    if ledger.schema_version != PLAN_STORE_SCHEMA_VERSION {
        return Err(PlanError::CorruptStore(format!(
            "unsupported plan ledger schema version {} (expected {PLAN_STORE_SCHEMA_VERSION})",
            ledger.schema_version,
        )));
    }
    validate_and_normalize_ledger(&mut ledger)?;
    let count = distinct_plan_count(&ledger.revisions);
    if count > MAX_PLANS_IN_STORE {
        return Err(PlanError::CorruptStore(format!(
            "persisted plan count ({count}) exceeds limit of {MAX_PLANS_IN_STORE}",
        )));
    }
    Ok(ledger)
}

fn distinct_plan_count(ordered: &[PlanRevision]) -> usize {
    usize::from(!ordered.is_empty())
        + ordered
            .windows(2)
            .filter(|pair| pair[0].plan_id != pair[1].plan_id)
            .count()
}

fn read_indexed(
    conn: &Connection,
    selection: PlanSelection<'_>,
) -> Result<PersistedPlanLedger, PlanError> {
    let (clause, key) = match selection {
        PlanSelection::All => ("", None),
        // Read complete histories for the binding's plan IDs, so a malformed revision
        // claiming a different binding can't be hidden by the index filter.
        PlanSelection::Binding(id) => (
            "WHERE plan_id IN (SELECT plan_id FROM plan_revisions WHERE binding_id = ?2)",
            Some(id),
        ),
        PlanSelection::Plan(id) => ("WHERE plan_id = ?2", Some(id)),
    };
    let query =
        format!("SELECT {PLAN_COLUMNS} FROM plan_revisions {clause} ORDER BY plan_id, revision");
    let mut stmt = conn.prepare(&query).map_err(LedgerError::from)?;
    let mut rows = match key {
        Some(id) => stmt.query(params![MAX_ROW_BYTES as i64, id]),
        None => stmt.query(params![MAX_ROW_BYTES as i64]),
    }
    .map_err(LedgerError::from)?;
    let mut ledger = PersistedPlanLedger::default();
    while let Some(row) = rows.next().map_err(LedgerError::from)? {
        let plan_id: String = row.get(0).map_err(LedgerError::from)?;
        let binding_id: String = row.get(1).map_err(LedgerError::from)?;
        let revision: u64 = row.get(2).map_err(LedgerError::from)?;
        let status: String = row.get(3).map_err(LedgerError::from)?;
        let ValueRef::Blob(payload) = row.get_ref(4).map_err(LedgerError::from)? else {
            return Err(PlanError::CorruptStore(
                "invalid or oversized indexed plan revision".into(),
            ));
        };
        let decoded = decode_indexed_revision(&plan_id, &binding_id, revision, &status, payload)?;
        ledger.revisions.push(decoded);
    }
    validate_and_normalize_ledger(&mut ledger)?;
    Ok(ledger)
}

fn decode_indexed_revision(
    plan_id: &str,
    binding_id: &str,
    revision: u64,
    status: &str,
    payload: &[u8],
) -> Result<PlanRevision, PlanError> {
    let decoded: PlanRevision = serde_json::from_slice(payload)
        .map_err(|err| PlanError::CorruptStore(format!("invalid indexed plan revision: {err}")))?;
    if (
        decoded.plan_id.as_str(),
        decoded.binding_id.as_str(),
        decoded.revision,
        decoded.status.as_str(),
    ) != (plan_id, binding_id, revision, status)
    {
        return Err(PlanError::CorruptStore(
            "indexed plan revision key mismatch".into(),
        ));
    }
    Ok(decoded)
}

fn write_indexed_revision(conn: &Connection, revision: &PlanRevision) -> Result<(), PlanError> {
    let payload = serde_json::to_vec(revision)?;
    if payload.len() > MAX_ROW_BYTES {
        return Err(PlanError::validation(
            "revision",
            "serialized plan revision exceeds row limit",
        ));
    }
    conn.execute(
        "INSERT INTO plan_revisions (plan_id, binding_id, revision, status, payload)
         VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT (plan_id, revision) DO UPDATE
             SET status = excluded.status, payload = excluded.payload",
        params![
            revision.plan_id,
            revision.binding_id,
            revision.revision,
            revision.status.as_str(),
            payload
        ],
    )
    .map_err(LedgerError::from)?;
    Ok(())
}

fn apply_change_to_ledger(
    ledger: &mut PersistedPlanLedger,
    expected_revision: u64,
    change: PlanChange,
    now_ms: i64,
) -> Result<PlanRevision, PlanError> {
    match change {
        PlanChange::SaveDraft {
            plan_id,
            binding_id,
            profile_id,
            profile_revision,
            summary,
            tasks,
        } => {
            validate_identifier("plan_id", &plan_id)?;
            validate_identifier("binding_id", &binding_id)?;
            validate_identifier("profile_id", &profile_id)?;
            validate_js_safe_revision("profile_revision", profile_revision)?;
            validate_summary(&summary)?;
            validate_plan_tasks(&plan_id, &tasks)?;

            let mut existing_indices = Vec::new();
            for (idx, rev) in ledger.revisions.iter().enumerate() {
                if rev.plan_id == plan_id {
                    existing_indices.push(idx);
                }
            }

            let actual_revision = existing_indices
                .last()
                .map(|&idx| ledger.revisions[idx].revision)
                .unwrap_or(0);

            if expected_revision != actual_revision {
                return Err(PlanError::StaleRevision {
                    plan_id,
                    expected_revision,
                    actual_revision,
                });
            }

            if existing_indices.len() >= MAX_REVISIONS_PER_PLAN {
                return Err(PlanError::validation(
                    "revision",
                    format!("plan `{plan_id}` cannot exceed {MAX_REVISIONS_PER_PLAN} revisions"),
                ));
            }

            let mut created_at_ms = now_ms;
            if let Some(&first_idx) = existing_indices.first() {
                let expected_binding = &ledger.revisions[first_idx].binding_id;
                if expected_binding != &binding_id {
                    return Err(PlanError::BindingMismatch {
                        plan_id,
                        expected_binding_id: expected_binding.clone(),
                        actual_binding_id: binding_id,
                    });
                }
            }
            if let Some(&last_idx) = existing_indices.last() {
                let prev_created = ledger.revisions[last_idx].created_at_ms;
                if created_at_ms < prev_created {
                    created_at_ms = prev_created;
                }
            }

            let new_revision = actual_revision
                .checked_add(1)
                .ok_or_else(|| PlanError::validation("revision", "revision counter overflow"))?;
            validate_js_safe_revision("revision", new_revision)?;

            // Supersede any earlier unpublished Draft revisions of this plan while leaving
            // published/received/applied revisions untouched until the new draft is published.
            for &idx in &existing_indices {
                if ledger.revisions[idx].status == PlanStatus::Draft {
                    ledger.revisions[idx].status = PlanStatus::Superseded;
                }
            }

            let draft = PlanRevision {
                plan_id,
                binding_id,
                revision: new_revision,
                profile_id,
                profile_revision,
                summary,
                tasks,
                status: PlanStatus::Draft,
                created_at_ms,
            };

            ledger.revisions.push(draft.clone());
            ledger
                .revisions
                .sort_by(|a, b| a.plan_id.cmp(&b.plan_id).then(a.revision.cmp(&b.revision)));

            Ok(draft)
        }
        PlanChange::Publish { plan_id, revision } => transition_existing_revision(
            ledger,
            &plan_id,
            expected_revision,
            revision,
            PlanStatus::Published,
        ),
        PlanChange::Receive { plan_id, revision } => transition_existing_revision(
            ledger,
            &plan_id,
            expected_revision,
            revision,
            PlanStatus::Received,
        ),
        PlanChange::Apply { plan_id, revision } => transition_existing_revision(
            ledger,
            &plan_id,
            expected_revision,
            revision,
            PlanStatus::Applied,
        ),
    }
}

fn transition_existing_revision(
    ledger: &mut PersistedPlanLedger,
    plan_id: &str,
    expected_revision: u64,
    target_revision: u64,
    target_status: PlanStatus,
) -> Result<PlanRevision, PlanError> {
    validate_identifier("plan_id", plan_id)?;
    validate_js_safe_revision("revision", target_revision)?;

    let mut plan_indices = Vec::new();
    for (idx, rev) in ledger.revisions.iter().enumerate() {
        if rev.plan_id == plan_id {
            plan_indices.push(idx);
        }
    }

    let Some(&last_idx) = plan_indices.last() else {
        if expected_revision != 0 {
            return Err(PlanError::StaleRevision {
                plan_id: plan_id.to_string(),
                expected_revision,
                actual_revision: 0,
            });
        }
        return Err(PlanError::PlanNotFound {
            plan_id: plan_id.to_string(),
        });
    };

    let actual_revision = ledger.revisions[last_idx].revision;
    if expected_revision != actual_revision {
        return Err(PlanError::StaleRevision {
            plan_id: plan_id.to_string(),
            expected_revision,
            actual_revision,
        });
    }
    if target_revision != actual_revision {
        // If caller targeted an older published/superseded revision while expected_revision matched
        // current_revision, report stale revision or immutable published revision.
        return Err(PlanError::StaleRevision {
            plan_id: plan_id.to_string(),
            expected_revision: target_revision,
            actual_revision,
        });
    }

    let current_status = ledger.revisions[last_idx].status;

    // Idempotent repeat of exact same transition on current revision.
    if current_status == target_status {
        return Ok(ledger.revisions[last_idx].clone());
    }

    match (current_status, target_status) {
        (PlanStatus::Draft, PlanStatus::Published) => {
            // Re-validate revision invariants before publishing and mark all prior revisions of
            // `plan_id` as Superseded without altering their payload fields.
            validate_plan_revision(&ledger.revisions[last_idx])?;
            for &idx in &plan_indices {
                if idx != last_idx && ledger.revisions[idx].status != PlanStatus::Superseded {
                    ledger.revisions[idx].status = PlanStatus::Superseded;
                }
            }
            ledger.revisions[last_idx].status = PlanStatus::Published;
            Ok(ledger.revisions[last_idx].clone())
        }
        (PlanStatus::Published, PlanStatus::Received) => {
            ledger.revisions[last_idx].status = PlanStatus::Received;
            Ok(ledger.revisions[last_idx].clone())
        }
        (PlanStatus::Received, PlanStatus::Applied) => {
            ledger.revisions[last_idx].status = PlanStatus::Applied;
            Ok(ledger.revisions[last_idx].clone())
        }
        (
            PlanStatus::Received | PlanStatus::Applied | PlanStatus::Superseded,
            PlanStatus::Published,
        ) => Err(PlanError::ImmutablePublishedRevision {
            plan_id: plan_id.to_string(),
            revision: actual_revision,
            status: current_status,
            attempted_action: "publish".to_string(),
        }),
        _ => Err(PlanError::InvalidStateTransition {
            plan_id: plan_id.to_string(),
            revision: actual_revision,
            current_status,
            attempted_status: target_status,
        }),
    }
}

fn validate_and_normalize_ledger(ledger: &mut PersistedPlanLedger) -> Result<(), PlanError> {
    ledger
        .revisions
        .sort_by(|a, b| a.plan_id.cmp(&b.plan_id).then(a.revision.cmp(&b.revision)));

    let mut by_plan: BTreeMap<&str, Vec<&PlanRevision>> = BTreeMap::new();
    for rev in &ledger.revisions {
        validate_plan_revision(rev).map_err(|err| {
            PlanError::CorruptStore(format!(
                "invalid persisted plan `{}` revision {}: {err}",
                rev.plan_id, rev.revision
            ))
        })?;
        by_plan.entry(rev.plan_id.as_str()).or_default().push(rev);
    }

    for (plan_id, revs) in by_plan {
        if revs.len() > MAX_REVISIONS_PER_PLAN {
            return Err(PlanError::CorruptStore(format!(
                "plan `{plan_id}` has {} revisions (max {MAX_REVISIONS_PER_PLAN})",
                revs.len()
            )));
        }

        let expected_binding = &revs[0].binding_id;
        for (idx, rev) in revs.iter().enumerate() {
            let expected_rev_num = (idx as u64) + 1;
            if rev.revision != expected_rev_num {
                return Err(PlanError::CorruptStore(format!(
                    "plan `{plan_id}` has non-contiguous revision number {} at position {}",
                    rev.revision, expected_rev_num
                )));
            }
            if &rev.binding_id != expected_binding {
                return Err(PlanError::CorruptStore(format!(
                    "plan `{plan_id}` revision {} has inconsistent binding_id `{}` (expected `{}`)",
                    rev.revision, rev.binding_id, expected_binding
                )));
            }
        }
    }

    Ok(())
}

fn current_time_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|dur| i64::try_from(dur.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

fn ensure_platform_supported() -> Result<(), PlanError> {
    #[cfg(unix)]
    {
        Ok(())
    }
    #[cfg(not(unix))]
    {
        Err(PlanError::UnsupportedPlatform(
            "0700/0600 private plan ledger permissions are only implemented on Unix".to_string(),
        ))
    }
}

fn resolve_clean_path(path: &Path, label: &str) -> Result<PathBuf, PlanError> {
    if path.as_os_str().is_empty() {
        return Err(PlanError::SecurityViolation(format!(
            "{label} path must not be empty"
        )));
    }
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    validate_absolute_no_symlink_components(&abs, label)
}

fn validate_absolute_no_symlink_components(path: &Path, label: &str) -> Result<PathBuf, PlanError> {
    if path.as_os_str().is_empty() || !path.is_absolute() {
        return Err(PlanError::SecurityViolation(format!(
            "{label} `{}` must be a non-empty absolute path",
            path.display()
        )));
    }

    let mut current = PathBuf::new();
    let mut components = path.components().peekable();
    while let Some(comp) = components.next() {
        match comp {
            Component::Prefix(prefix) => current.push(prefix.as_os_str()),
            Component::RootDir => current.push(comp.as_os_str()),
            Component::CurDir | Component::ParentDir => {
                return Err(PlanError::SecurityViolation(format!(
                    "{label} `{}` must not contain `.` or `..` components",
                    path.display()
                )));
            }
            Component::Normal(part) => {
                current.push(part);
                let is_last = components.peek().is_none();
                match fs::symlink_metadata(&current) {
                    Ok(meta) => {
                        if meta.file_type().is_symlink() {
                            return Err(PlanError::SecurityViolation(format!(
                                "{label} `{}` traverses symlink component `{}`",
                                path.display(),
                                current.display()
                            )));
                        }
                        if !is_last && !meta.file_type().is_dir() {
                            return Err(PlanError::SecurityViolation(format!(
                                "{label} parent component `{}` is not a directory",
                                current.display()
                            )));
                        }
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                    Err(err) => return Err(PlanError::Io(err.to_string())),
                }
            }
        }
    }

    Ok(current)
}

fn ensure_private_dir(path: &Path, label: &str) -> Result<PathBuf, PlanError> {
    let checked = resolve_clean_path(path, label)?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt, PermissionsExt};

        let mut current = PathBuf::new();
        for comp in checked.components() {
            match comp {
                Component::Prefix(prefix) => current.push(prefix.as_os_str()),
                Component::RootDir => current.push(comp.as_os_str()),
                Component::CurDir | Component::ParentDir => {
                    return Err(PlanError::SecurityViolation(format!(
                        "{label} `{}` must not contain relative traversal components",
                        path.display()
                    )));
                }
                Component::Normal(part) => {
                    current.push(part);
                    match fs::symlink_metadata(&current) {
                        Ok(meta) => {
                            if meta.file_type().is_symlink() {
                                return Err(PlanError::SecurityViolation(format!(
                                    "{label} `{}` traverses symlink `{}`",
                                    path.display(),
                                    current.display()
                                )));
                            }
                            if !meta.file_type().is_dir() {
                                return Err(PlanError::SecurityViolation(format!(
                                    "{label} component `{}` is not a directory",
                                    current.display()
                                )));
                            }
                        }
                        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                            let mut builder = fs::DirBuilder::new();
                            builder.mode(0o700);
                            builder.create(&current)?;
                            fs::set_permissions(&current, fs::Permissions::from_mode(0o700))?;
                        }
                        Err(err) => return Err(PlanError::Io(err.to_string())),
                    }
                }
            }
        }

        let meta = fs::symlink_metadata(&checked)?;
        if meta.file_type().is_symlink() || !meta.file_type().is_dir() {
            return Err(PlanError::SecurityViolation(format!(
                "{label} `{}` must be a non-symlink directory",
                checked.display()
            )));
        }
        let mode = meta.permissions().mode() & 0o777;
        if mode & 0o077 != 0 {
            return Err(PlanError::SecurityViolation(format!(
                "{label} `{}` has non-private permissions {:04o} (expected 0700); refusing to chmod existing directory",
                checked.display(),
                mode
            )));
        }
    }

    Ok(checked)
}

fn validate_preexisting_private_file(path: &Path, label: &str) -> Result<(), PlanError> {
    let _ = validate_absolute_no_symlink_components(path, label)?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;

        match fs::symlink_metadata(path) {
            Ok(meta) => {
                if meta.file_type().is_symlink() {
                    return Err(PlanError::SecurityViolation(format!(
                        "{label} `{}` must not be a symlink",
                        path.display()
                    )));
                }
                if !meta.file_type().is_file() {
                    return Err(PlanError::SecurityViolation(format!(
                        "{label} `{}` must be a regular file",
                        path.display()
                    )));
                }
                let mode = meta.permissions().mode() & 0o777;
                if mode & 0o077 != 0 {
                    return Err(PlanError::SecurityViolation(format!(
                        "{label} `{}` has insecure permissions {:04o} (expected 0600)",
                        path.display(),
                        mode
                    )));
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(PlanError::Io(err.to_string())),
        }
    }

    Ok(())
}

fn open_private_lock_file(path: &Path, label: &str) -> Result<File, PlanError> {
    validate_preexisting_private_file(path, label)?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(path)?;

        let sym_meta = fs::symlink_metadata(path)?;
        if sym_meta.file_type().is_symlink() || !sym_meta.file_type().is_file() {
            return Err(PlanError::SecurityViolation(format!(
                "{label} `{}` must be a regular non-symlink file",
                path.display()
            )));
        }
        file.set_permissions(fs::Permissions::from_mode(0o600))?;
        Ok(file)
    }

    #[cfg(not(unix))]
    {
        Err(PlanError::UnsupportedPlatform(
            "private lock files are only supported on Unix".to_string(),
        ))
    }
}
