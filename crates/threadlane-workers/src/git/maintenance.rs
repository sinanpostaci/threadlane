use super::*;
use std::io::ErrorKind;
#[cfg(target_os = "linux")]
use std::os::unix::fs::MetadataExt;

const JOURNAL_LIMIT: u64 = 2 * MAX_MANIFEST_BYTES;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CleanupJournal {
    schema_version: u32,
    phase: CleanupPhase,
    manifest: WorktreeManifest,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum CleanupPhase {
    Prepared,
    CheckoutRemoved,
    Complete,
}

#[derive(Debug, PartialEq, Eq)]
struct Registration {
    path: PathBuf,
    branch: Option<String>,
    locked: bool,
    prunable: bool,
}

fn refusal(id: &str, reason: CleanupRefusalReason, detail: impl Into<String>) -> WorkerError {
    WorkerError::CleanupRefused {
        worktree_id: id.into(),
        reason,
        detail: detail.into(),
    }
}

fn journal_filename(id: &str) -> String {
    format!("{id}.cleanup")
}

fn path_exists(path: &Path) -> Result<bool, WorkerError> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(false),
        Err(err) => Err(err.into()),
    }
}

pub(super) fn ensure_no_cleanup_intent(dir: &Path, id: &str) -> Result<(), WorkerError> {
    if path_exists(&dir.join(journal_filename(id)))? {
        return Err(refusal(
            id,
            CleanupRefusalReason::UnexpectedBranchOrOwner,
            "worktree has a durable cleanup intent",
        ));
    }
    Ok(())
}

fn write_journal(dir: &Path, journal: &CleanupJournal) -> Result<(), WorkerError> {
    write_private_json_atomic(
        dir,
        &journal_filename(&journal.manifest.worktree_id),
        journal,
        "cleanup journal",
    )?;
    File::open(dir)?.sync_all()?;
    Ok(())
}

fn registrations(repository: &Path) -> Result<Vec<Registration>, WorkerError> {
    let bytes = run_sanitized_git_bytes(
        repository,
        &["worktree", "list", "--porcelain", "-z"],
        DEFAULT_MAX_GIT_OUTPUT_BYTES,
        DEFAULT_GIT_COMMAND_TIMEOUT_MS,
    )?
    .stdout_bytes;
    let output = std::str::from_utf8(&bytes)
        .map_err(|_| WorkerError::InvalidSpec("worktree registration is not UTF-8".into()))?;
    let mut result = Vec::new();
    for record in output.trim_end_matches('\0').split("\0\0") {
        let mut fields = record.split('\0');
        let path = fields
            .next()
            .and_then(|field| field.strip_prefix("worktree "))
            .ok_or_else(|| WorkerError::InvalidSpec("invalid Git worktree registration".into()))?;
        let mut registration = Registration {
            path: PathBuf::from(path),
            branch: None,
            locked: false,
            prunable: false,
        };
        for field in fields {
            let (label, value) = field.split_once(' ').unwrap_or((field, ""));
            match label {
                "branch" => registration.branch = Some(value.to_string()),
                "locked" => registration.locked = true,
                "prunable" => registration.prunable = true,
                "HEAD" | "detached" | "bare" => {}
                _ => {
                    return Err(WorkerError::InvalidSpec(
                        "unknown Git worktree registration field".into(),
                    ))
                }
            }
        }
        if !registration.path.is_absolute() {
            return Err(WorkerError::InvalidSpec(
                "Git worktree registration is not absolute".into(),
            ));
        }
        result.push(registration);
    }
    Ok(result)
}

fn checkout_registered(
    manifest: &WorktreeManifest,
    registrations: &[Registration],
) -> Result<bool, WorkerError> {
    let branch_ref = format!("refs/heads/{}", manifest.branch_name);
    let mut registered = false;
    for registration in registrations {
        if registration.path == manifest.checkout_path {
            if registered
                || registration.branch.as_deref() != Some(branch_ref.as_str())
                || registration.locked
                || registration.prunable
            {
                return Err(refusal(
                    &manifest.worktree_id,
                    CleanupRefusalReason::UnexpectedBranchOrOwner,
                    "checkout registration is locked, stale, duplicated or on an unexpected branch",
                ));
            }
            registered = true;
        } else if registration.branch.as_deref() == Some(branch_ref.as_str()) {
            return Err(refusal(
                &manifest.worktree_id,
                CleanupRefusalReason::UnexpectedBranchOrOwner,
                "branch is checked out in another worktree",
            ));
        }
    }
    Ok(registered)
}

fn branch_tip(manifest: &WorktreeManifest) -> Result<Option<String>, WorkerError> {
    let branch = format!("refs/heads/{}", manifest.branch_name);
    let result = run_sanitized_git_allow_nonzero(
        &manifest.repository_path,
        &["show-ref", "--verify", "--quiet", &branch],
        MAX_GIT_STDERR_BYTES,
        DEFAULT_GIT_COMMAND_TIMEOUT_MS,
    )?;
    match result.exit_code {
        Some(0) => resolve_commit_sha(&manifest.repository_path, &branch).map(Some),
        Some(1) => Ok(None),
        _ => Err(WorkerError::GitCommandFailed {
            command: "git show-ref --verify --quiet".into(),
            status: result.exit_code,
            stderr: result.stderr,
        }),
    }
}

fn validate_checkout(
    manifest: &WorktreeManifest,
    common_git_dir: &Path,
) -> Result<(), WorkerError> {
    let checkout = validate_existing_canonical_dir(&manifest.checkout_path, "worktree checkout")?;
    if resolve_repository_common_git_dir(&checkout)? != common_git_dir {
        return Err(refusal(
            &manifest.worktree_id,
            CleanupRefusalReason::UnexpectedBranchOrOwner,
            "checkout Git ownership does not match the work-area marker",
        ));
    }
    let index = run_sanitized_git_bytes(
        &checkout,
        &["ls-files", "-v", "-z"],
        DEFAULT_MAX_GIT_OUTPUT_BYTES,
        DEFAULT_GIT_COMMAND_TIMEOUT_MS,
    )?;
    if !checkout_entries_match_index(&checkout, &index.stdout_bytes)?
        || !is_worktree_clean(&checkout, DEFAULT_GIT_COMMAND_TIMEOUT_MS)?
        || resolve_commit_sha(&checkout, "HEAD")? != manifest.base_commit
    {
        return Err(refusal(&manifest.worktree_id, CleanupRefusalReason::DirtyWorktree,
            "checkout contains local changes, ignored files, hidden index entries or commits beyond its base"));
    }
    Ok(())
}

// Git status omits empty directories and special files. Every physical entry
// must match one index path or an ancestor of it, except for Git's link file.
fn checkout_entries_match_index(root: &Path, index: &[u8]) -> Result<bool, WorkerError> {
    let index = std::str::from_utf8(index)
        .map_err(|_| WorkerError::InvalidSpec("checkout index paths are not UTF-8".into()))?;
    let mut files = BTreeSet::new();
    let mut dirs = BTreeSet::new();
    for entry in index.split_terminator('\0') {
        let (tag, path) = entry
            .split_once(' ')
            .ok_or_else(|| WorkerError::InvalidSpec("unexpected checkout index listing".into()))?;
        if tag.len() != 1 || tag == "S" || tag.as_bytes()[0].is_ascii_lowercase() {
            return Ok(false);
        }
        let path = Path::new(path);
        files.insert(path);
        dirs.extend(
            path.ancestors()
                .skip(1)
                .filter(|parent| !parent.as_os_str().is_empty()),
        );
    }

    let mut visited = 0;
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            let relative = path.strip_prefix(root).expect("checkout descendant");
            visited += 1;
            if visited > DEFAULT_MAX_SCAN_ENTRIES
                || relative.components().count() > DEFAULT_MAX_SCAN_DEPTH
            {
                return Err(WorkerError::InvalidSpec(
                    "checkout filesystem scan exceeds its bounds".into(),
                ));
            }
            let ty = entry.file_type()?;
            if relative == Path::new(".git") && ty.is_file() {
                continue;
            }
            if ty.is_dir() && dirs.contains(relative) {
                pending.push(path);
            } else if !((ty.is_file() || ty.is_symlink()) && files.contains(relative)) {
                return Ok(false);
            }
        }
    }
    Ok(true)
}

fn local_process_roots() -> Result<Vec<PathBuf>, WorkerError> {
    #[cfg(target_os = "linux")]
    {
        let uid = current_euid();
        let mut paths = Vec::new();
        for entry in fs::read_dir("/proc")? {
            let entry = entry?;
            if !entry
                .file_name()
                .to_string_lossy()
                .bytes()
                .all(|byte| byte.is_ascii_digit())
            {
                continue;
            }
            match fs::metadata(entry.path()) {
                Ok(meta) if meta.uid() != uid => continue,
                Ok(_) => {}
                Err(err) if err.kind() == ErrorKind::NotFound => continue,
                Err(err) => return Err(err.into()),
            }
            match fs::read_link(entry.path().join("cwd")) {
                Ok(path) => paths.push(path),
                Err(err) if err.kind() == ErrorKind::NotFound => {}
                Err(err) => return Err(err.into()),
            }
        }
        Ok(paths)
    }
    #[cfg(not(target_os = "linux"))]
    Err(WorkerError::UnsupportedPlatform(
        "worktree occupancy is currently verified on Linux".into(),
    ))
}

fn canonical_protected_roots(roots: &[PathBuf]) -> Result<Vec<PathBuf>, WorkerError> {
    roots
        .iter()
        .map(|root| validate_existing_canonical_dir(root, "protected chat root"))
        .collect()
}

fn is_protected(checkout: &Path, roots: &[PathBuf]) -> bool {
    roots
        .iter()
        .any(|root| root.starts_with(checkout) || checkout.starts_with(root))
}

fn contains_process_cwd(checkout: &Path, working_directories: &[PathBuf]) -> bool {
    working_directories
        .iter()
        .any(|dir| dir.starts_with(checkout))
}

fn check_inactive_manifest(manifest: &WorktreeManifest) -> Result<(), WorkerError> {
    if manifest.job_active || manifest.active_job_pid.is_some() {
        return Err(refusal(
            &manifest.worktree_id,
            CleanupRefusalReason::ActiveJob,
            "worktree has an active or unreconciled Worker job marker",
        ));
    }
    Ok(())
}

struct CleanupLockGuard {
    file: File,
}

impl CleanupLockGuard {
    fn try_acquire(file: File) -> std::io::Result<Self> {
        file.try_lock_exclusive()?;
        Ok(Self { file })
    }

    #[cfg(unix)]
    fn verify_identity(&self, path: &Path, label: &str) -> Result<(), WorkerError> {
        verify_locked_private_file_unchanged(
            &self.file,
            path,
            &self.file.metadata()?,
            label,
            current_euid(),
        )
    }
}

impl Drop for CleanupLockGuard {
    fn drop(&mut self) {
        // A fork can retain the open file description even after this File closes.
        let _ = FileExt::unlock(&self.file);
    }
}

/// Acquires an existing managed host's gates before checking the worktree job lock.
fn stopped_host_gates(area: &Path, id: &str) -> Result<Vec<CleanupLockGuard>, WorkerError> {
    let Some(parent) = area.parent().filter(|_| area.ends_with("work-area")) else {
        return Ok(Vec::new());
    };
    let manifest = parent.join("host-manifest.json");
    let host_lock = parent.join("host.lock");
    let runtime = parent.join("runtime-state");
    if !path_exists(&manifest)? && !path_exists(&host_lock)? && !path_exists(&runtime)? {
        return Ok(Vec::new());
    }
    let inactive = || {
        refusal(
            id,
            CleanupRefusalReason::ActiveJob,
            "managed host or supervisor is active or its stopped state is unverified",
        )
    };
    let mut gates = Vec::new();
    for path in [host_lock, runtime.join("supervisor.lock")] {
        let gate =
            open_existing_private_lock_file(&path, "managed session gate")?.ok_or_else(inactive)?;
        let gate = CleanupLockGuard::try_acquire(gate).map_err(|_| inactive())?;
        #[cfg(unix)]
        gate.verify_identity(&path, "managed session gate")?;
        gates.push(gate);
    }
    let host: serde_json::Value = read_private_json(&manifest, JOURNAL_LIMIT, "host manifest")?;
    if host
        .get("schema_version")
        .and_then(serde_json::Value::as_u64)
        != Some(1)
        || host.get("phase").and_then(serde_json::Value::as_str) != Some("stopped")
        || host
            .get("approval_id")
            .and_then(serde_json::Value::as_str)
            .map(std::ffi::OsStr::new)
            != parent.file_name()
    {
        return Err(inactive());
    }
    // This diagnostic route cannot verify a host's dispatched work against its frozen authority.
    // Preserve every dispatched or unresolved session for receipt-verified handling.
    if path_exists(&parent.join("task-receipts.json"))?
        || path_exists(&parent.join("task-receipts.lock"))?
    {
        return Err(refusal(
            id,
            CleanupRefusalReason::UnexpectedBranchOrOwner,
            "managed session has dispatch evidence requiring host-level reconciliation",
        ));
    }
    Ok(gates)
}

fn prove_merged(manifest: &WorktreeManifest) -> Result<(), WorkerError> {
    let source = resolve_commit_sha(&manifest.repository_path, "HEAD")?;
    if !is_commit_ancestor(
        &manifest.repository_path,
        &manifest.base_commit,
        &source,
        DEFAULT_GIT_COMMAND_TIMEOUT_MS,
    )? {
        return Err(refusal(
            &manifest.worktree_id,
            CleanupRefusalReason::DirtyWorktree,
            "worktree base is unmerged in source HEAD; preserving branch and checkout",
        ));
    }
    Ok(())
}

/// Removes a clean, inactive owned checkout only after verifying that source HEAD contains its
/// base. Retains a durable receipt with the original ownership manifest and supports replay.
pub fn cleanup_worktree(request: &CleanupRequest) -> Result<CleanupReport, WorkerError> {
    cleanup_worktree_with_protected_roots(request, &[])
}

/// As cleanup_worktree, with independently identified open chat roots to protect.
pub fn cleanup_worktree_with_protected_roots(
    request: &CleanupRequest,
    protected_roots: &[PathBuf],
) -> Result<CleanupReport, WorkerError> {
    cleanup_worktree_inner(request, protected_roots, || Ok(()))
}

fn cleanup_worktree_inner(
    request: &CleanupRequest,
    protected_roots: &[PathBuf],
    after_remove: impl FnOnce() -> Result<(), WorkerError>,
) -> Result<CleanupReport, WorkerError> {
    let id = &request.worktree_id;
    validate_simple_identifier(id, "worktree_id")?;
    let area = validate_existing_canonical_dir(&request.work_area_root, "work_area_root").map_err(
        |err| {
            refusal(
                id,
                CleanupRefusalReason::MissingOrInvalidManifest,
                err.to_string(),
            )
        },
    )?;
    let ownership = verify_existing_work_area_marker(&area)?;
    let dir = area.join(MANIFESTS_SUBDIR);
    let journal_path = dir.join(journal_filename(id));
    let manifest_path = dir.join(format!("{id}.json"));
    if !path_exists(&journal_path)? && !path_exists(&manifest_path)? {
        return Err(refusal(
            id,
            CleanupRefusalReason::MissingOrInvalidManifest,
            "worktree manifest is missing",
        ));
    }
    let roots = canonical_protected_roots(protected_roots)?;
    let _host_gates = stopped_host_gates(&area, id)?;
    let lock_path = dir.join(format!("{id}.lock"));
    let lock = open_private_lock_file(&lock_path, "worktree job lock")?;
    let lock = CleanupLockGuard::try_acquire(lock).map_err(|_| {
        refusal(
            id,
            CleanupRefusalReason::ActiveJob,
            "worktree job lock is held",
        )
    })?;

    #[cfg(unix)]
    lock.verify_identity(&lock_path, "worktree job lock")?;
    let fresh_intent = !path_exists(&journal_path)?;
    let original = if path_exists(&manifest_path)? {
        Some(load_and_verify_manifest(&area, id)?)
    } else {
        None
    };
    let mut journal = if fresh_intent {
        CleanupJournal {
            schema_version: 1,
            phase: CleanupPhase::Prepared,
            manifest: original.ok_or_else(|| {
                refusal(
                    id,
                    CleanupRefusalReason::MissingOrInvalidManifest,
                    "worktree manifest disappeared",
                )
            })?,
        }
    } else {
        let journal: CleanupJournal =
            read_private_json(&journal_path, JOURNAL_LIMIT, "cleanup journal")?;
        let manifest = &journal.manifest;
        if journal.schema_version != 1
            || manifest.worktree_id != *id
            || manifest.work_area_root != area
            || manifest.manifest_path != manifest_path
            || !manifest
                .checkout_path
                .starts_with(area.join(CHECKOUTS_SUBDIR))
            || !manifest.branch_name.starts_with("threadlane/")
            || !original
                .as_ref()
                .map_or(journal.phase != CleanupPhase::Prepared, |original| {
                    original == manifest
                })
        {
            return Err(refusal(
                id,
                CleanupRefusalReason::MissingOrInvalidManifest,
                "ownership manifest and cleanup journal disagree",
            ));
        }
        journal
    };
    let manifest = &journal.manifest;
    validate_exact_40_hex_sha(&manifest.base_commit, "cleanup base commit")?;
    validate_absolute_no_symlink_components(&manifest.checkout_path, "worktree checkout")?;
    let report = CleanupReport {
        worktree_id: id.clone(),
        kind: manifest.kind,
        removed_checkout_path: manifest.checkout_path.clone(),
        removed_branch_name: manifest.branch_name.clone(),
        removed_manifest_path: manifest.manifest_path.clone(),
    };
    check_inactive_manifest(manifest)?;
    if manifest.partial_cleanup_accepted_head.is_some() {
        return Err(refusal(
            id,
            CleanupRefusalReason::UnexpectedBranchOrOwner,
            "integrated cleanup receipt requires its original proof",
        ));
    }
    let common = resolve_repository_common_git_dir(&manifest.repository_path)?;
    if common != ownership.repository_common_git_dir {
        return Err(refusal(
            id,
            CleanupRefusalReason::UnexpectedBranchOrOwner,
            "repository Git ownership changed",
        ));
    }
    let registered = checkout_registered(manifest, &registrations(&manifest.repository_path)?)?;
    let exists = path_exists(&manifest.checkout_path)?;
    let tip = branch_tip(manifest)?;
    if journal.phase == CleanupPhase::Complete {
        if exists || registered || tip.is_some() || path_exists(&manifest_path)? {
            return Err(refusal(
                id,
                CleanupRefusalReason::UnexpectedBranchOrOwner,
                "a retired worktree identity was reused",
            ));
        }
        return Ok(report);
    }
    if registered != exists
        || (fresh_intent && !exists)
        || (journal.phase == CleanupPhase::CheckoutRemoved && exists)
        || (journal.phase == CleanupPhase::Prepared && tip.is_none())
    {
        return Err(refusal(
            id,
            CleanupRefusalReason::UnexpectedBranchOrOwner,
            "checkout registration, filesystem or branch tip no longer matches cleanup intent",
        ));
    }
    if tip
        .as_deref()
        .is_some_and(|tip| tip != manifest.base_commit)
    {
        let reason = if fresh_intent {
            CleanupRefusalReason::DirtyWorktree
        } else {
            CleanupRefusalReason::UnexpectedBranchOrOwner
        };
        return Err(refusal(
            id,
            reason,
            "preserving unexpected commits on the checkout branch",
        ));
    }
    prove_merged(manifest)?;
    if exists {
        if is_protected(&manifest.checkout_path, &roots) {
            return Err(refusal(
                id,
                CleanupRefusalReason::ActiveJob,
                "worktree overlaps a protected chat root",
            ));
        }
        validate_checkout(manifest, &common)?;
        if contains_process_cwd(&manifest.checkout_path, &local_process_roots()?) {
            return Err(refusal(
                id,
                CleanupRefusalReason::ActiveJob,
                "worktree is in use by a local process",
            ));
        }
        if fresh_intent {
            write_journal(&dir, &journal)?;
        }
        if !checkout_registered(manifest, &registrations(&manifest.repository_path)?)? {
            return Err(refusal(
                id,
                CleanupRefusalReason::UnexpectedBranchOrOwner,
                "checkout registration disappeared before removal",
            ));
        }
        let checkout = manifest
            .checkout_path
            .to_str()
            .ok_or_else(|| WorkerError::InvalidSpec("checkout path must be UTF-8".into()))?;
        run_git(
            &manifest.repository_path,
            &["worktree", "remove", "--", checkout],
        )?;
        after_remove()?;
    }
    if journal.phase == CleanupPhase::Prepared {
        journal.phase = CleanupPhase::CheckoutRemoved;
        write_journal(&dir, &journal)?;
    }
    let manifest = &journal.manifest;
    if path_exists(&manifest.checkout_path)?
        || checkout_registered(manifest, &registrations(&manifest.repository_path)?)?
    {
        return Err(refusal(
            id,
            CleanupRefusalReason::UnexpectedBranchOrOwner,
            "checkout still exists or was re-registered",
        ));
    }
    prove_merged(manifest)?;
    if tip.is_some() {
        let branch = format!("refs/heads/{}", manifest.branch_name);
        // Compare-and-delete the exact already-merged tip. A concurrent ref change is preserved.
        run_git(
            &manifest.repository_path,
            &[
                "update-ref",
                "--no-deref",
                "-d",
                &branch,
                &manifest.base_commit,
            ],
        )?;
    }
    if path_exists(&manifest_path)? {
        fs::remove_file(&manifest_path)?;
        File::open(&dir)?.sync_all()?;
    }
    journal.phase = CleanupPhase::Complete;
    write_journal(&dir, &journal)?;
    Ok(report)
}

/// Read-only disk and cleanup preview for one repository and its selected work area.
#[derive(Debug, Serialize)]
pub struct WorktreeInventory {
    repository: PathBuf,
    work_area: PathBuf,
    work_area_bytes: Option<u64>,
    common_git_bytes: Option<u64>,
    work_area_manifest_bytes: Option<u64>,
    checkout_counts: BTreeMap<InventoryDisposition, usize>,
    managed_branch_count: usize,
    unmerged_managed_branch_count: usize,
    managed_branches_without_checkout: usize,
    worktrees: Vec<InventoryCheckout>,
}

#[derive(Debug, Serialize)]
struct InventoryCheckout {
    path: PathBuf,
    branch: Option<String>,
    worktree_id: Option<String>,
    disposition: InventoryDisposition,
    logical_bytes: Option<u64>,
    ignored_build_bytes: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
enum InventoryDisposition {
    Source,
    Protected,
    InUse,
    Dirty,
    Unmerged,
    CleanupCandidate,
    Uncertain,
}

const MAX_INVENTORY_ENTRIES: usize = 1_000_000;

fn logical_bytes(root: &Path) -> Option<u64> {
    fn visit(path: &Path, remaining: &mut usize, depth: usize) -> std::io::Result<u64> {
        if *remaining == 0 || depth > DEFAULT_MAX_SCAN_DEPTH {
            return Err(std::io::Error::other("disk inventory budget exceeded"));
        }
        *remaining -= 1;
        let meta = fs::symlink_metadata(path)?;
        if !meta.is_dir() {
            return Ok(meta.len());
        }
        let mut total = 0u64;
        for entry in fs::read_dir(path)? {
            total = total.saturating_add(visit(&entry?.path(), remaining, depth + 1)?);
        }
        Ok(total)
    }
    let mut remaining = MAX_INVENTORY_ENTRIES;
    visit(root, &mut remaining, 0).ok()
}

fn ignored_build_bytes(path: &Path) -> Option<u64> {
    let mut total = 0u64;
    for name in ["target", "node_modules"] {
        let candidate = path.join(name);
        match fs::symlink_metadata(&candidate) {
            Ok(meta) if meta.is_dir() => {}
            Ok(_) => continue,
            Err(err) if err.kind() == ErrorKind::NotFound => continue,
            Err(_) => return None,
        }
        let result = run_sanitized_git_allow_nonzero(
            path,
            &["check-ignore", "-q", "--", name],
            MAX_GIT_STDERR_BYTES,
            DEFAULT_GIT_COMMAND_TIMEOUT_MS,
        )
        .ok()?;
        match result.exit_code {
            Some(0) => total = total.saturating_add(logical_bytes(&candidate)?),
            Some(1) => {}
            _ => return None,
        }
    }
    Some(total)
}

/// Lists all registered worktrees in this repository. Cleanup preview is limited to the selected
/// owned work area. Unknown, inconsistent and unowned entries stay protected.
pub fn worktree_inventory(
    repository: &Path,
    work_area: &Path,
    protected_roots: &[PathBuf],
) -> Result<WorktreeInventory, WorkerError> {
    let repository = validate_existing_canonical_dir(repository, "repository")?;
    let area = validate_existing_canonical_dir(work_area, "work_area_root")?;
    let common = resolve_repository_common_git_dir(&repository)?;
    if verify_existing_work_area_marker(&area)?.repository_common_git_dir != common {
        return Err(WorkerError::InvalidSpec(
            "repository and work area do not match".into(),
        ));
    }
    let roots = canonical_protected_roots(protected_roots)?;
    let process_roots = local_process_roots();
    let registered = registrations(&repository)?;
    let branch_refs = run_git(
        &repository,
        &[
            "for-each-ref",
            "--format=%(refname)",
            "refs/heads/threadlane/",
        ],
    )?;
    let merged_refs: BTreeSet<_> = run_git(
        &repository,
        &[
            "for-each-ref",
            "--format=%(refname)",
            "--merged=HEAD",
            "refs/heads/threadlane/",
        ],
    )?
    .lines()
    .map(str::to_owned)
    .collect();
    let host_state_known = stopped_host_gates(&area, "inventory").is_ok();
    let mut worktrees = Vec::with_capacity(registered.len());
    let checkouts = area.join(CHECKOUTS_SUBDIR);
    for entry in &registered {
        let path = &entry.path;
        let id = path
            .file_name()
            .and_then(|id| id.to_str())
            .filter(|_| path.starts_with(&checkouts));
        let manifest = id
            .and_then(|id| load_and_verify_manifest(&area, id).ok())
            .filter(|m| &m.checkout_path == path);
        let disposition = if *path == repository {
            InventoryDisposition::Source
        } else if is_protected(path, &roots) {
            InventoryDisposition::Protected
        } else if process_roots
            .as_ref()
            .is_ok_and(|roots| contains_process_cwd(path, roots))
        {
            InventoryDisposition::InUse
        } else if process_roots.is_err() || !host_state_known {
            InventoryDisposition::Uncertain
        } else {
            manifest
                .as_ref()
                .map_or(InventoryDisposition::Uncertain, |manifest| {
                    preview_checkout(manifest, &common, &registered)
                })
        };
        let canonical = validate_existing_canonical_dir(path, "inventory checkout").is_ok();
        worktrees.push(InventoryCheckout {
            path: path.clone(),
            branch: entry.branch.clone(),
            worktree_id: manifest.map(|m| m.worktree_id),
            disposition,
            logical_bytes: canonical.then(|| logical_bytes(path)).flatten(),
            ignored_build_bytes: canonical.then(|| ignored_build_bytes(path)).flatten(),
        });
    }
    let registered_paths: BTreeSet<_> = registered.iter().map(|entry| &entry.path).collect();
    for kind in ["runs", "tasks"] {
        let container = checkouts.join(kind);
        if !path_exists(&container)? {
            continue;
        }
        validate_existing_canonical_dir(&container, "owned checkout group")?;
        for entry in fs::read_dir(container)? {
            let path = entry?.path();
            if registered_paths.contains(&path) {
                continue;
            }
            worktrees.push(InventoryCheckout {
                logical_bytes: logical_bytes(&path),
                path,
                branch: None,
                worktree_id: None,
                disposition: InventoryDisposition::Uncertain,
                ignored_build_bytes: None,
            });
        }
    }
    let mut checkout_counts = BTreeMap::new();
    for checkout in &worktrees {
        *checkout_counts.entry(checkout.disposition).or_insert(0) += 1;
    }
    let registered_managed: BTreeSet<_> = registered
        .iter()
        .filter_map(|entry| entry.branch.as_deref())
        .filter(|branch| branch.starts_with("refs/heads/threadlane/"))
        .collect();
    Ok(WorktreeInventory {
        repository,
        work_area_bytes: logical_bytes(&area),
        work_area_manifest_bytes: logical_bytes(&area.join(MANIFESTS_SUBDIR)),
        work_area: area,
        common_git_bytes: logical_bytes(&common),
        checkout_counts,
        managed_branch_count: branch_refs.lines().count(),
        unmerged_managed_branch_count: branch_refs
            .lines()
            .filter(|tip| !merged_refs.contains(*tip))
            .count(),
        managed_branches_without_checkout: branch_refs
            .lines()
            .filter(|name| !registered_managed.contains(*name))
            .count(),
        worktrees,
    })
}

fn preview_checkout(
    manifest: &WorktreeManifest,
    common: &Path,
    registered: &[Registration],
) -> InventoryDisposition {
    if check_inactive_manifest(manifest).is_err() {
        return InventoryDisposition::InUse;
    }
    match ensure_worktree_job_inactive_readonly(manifest) {
        Err(WorkerError::CleanupRefused {
            reason: CleanupRefusalReason::ActiveJob,
            ..
        }) => return InventoryDisposition::InUse,
        Err(_) => return InventoryDisposition::Uncertain,
        Ok(()) => {}
    }
    if manifest.partial_cleanup_accepted_head.is_some()
        || ensure_no_cleanup_intent(
            &manifest.work_area_root.join(MANIFESTS_SUBDIR),
            &manifest.worktree_id,
        )
        .is_err()
        || !checkout_registered(manifest, registered).is_ok_and(|present| present)
        || !resolve_repository_common_git_dir(&manifest.repository_path)
            .is_ok_and(|found| found == common)
    {
        return InventoryDisposition::Uncertain;
    }
    match validate_checkout(manifest, common) {
        Ok(()) => {}
        Err(WorkerError::CleanupRefused {
            reason: CleanupRefusalReason::DirtyWorktree,
            ..
        }) => {
            return InventoryDisposition::Dirty;
        }
        Err(_) => return InventoryDisposition::Uncertain,
    }
    match prove_merged(manifest) {
        Ok(()) => InventoryDisposition::CleanupCandidate,
        Err(WorkerError::CleanupRefused {
            reason: CleanupRefusalReason::DirtyWorktree,
            ..
        }) => InventoryDisposition::Unmerged,
        Err(_) => InventoryDisposition::Uncertain,
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    struct Fixture {
        _root: tempfile::TempDir,
        repository: PathBuf,
        area: PathBuf,
        base: String,
    }

    impl Fixture {
        fn new() -> Self {
            let root = tempfile::Builder::new()
                .permissions(fs::Permissions::from_mode(0o700))
                .tempdir()
                .unwrap();
            let repository = root.path().join("repo");
            fs::create_dir(&repository).unwrap();
            run_git(&repository, &["init", "-b", "main"]).unwrap();
            run_git(&repository, &["config", "user.name", "Maintenance Fixture"]).unwrap();
            run_git(
                &repository,
                &["config", "user.email", "fixture@example.invalid"],
            )
            .unwrap();
            fs::write(repository.join(".gitignore"), "/target/\n").unwrap();
            run_git(&repository, &["add", ".gitignore"]).unwrap();
            run_git(&repository, &["commit", "-m", "base"]).unwrap();
            let base = resolve_commit_sha(&repository, "HEAD").unwrap();
            let area = root.path().join("work-area");
            Self {
                _root: root,
                repository,
                area,
                base,
            }
        }

        fn worktree(&self, base: &str, label: &str) -> (WorktreeManifest, CleanupRequest) {
            let manifest = WorktreeManager::new(&self.repository, &self.area, base)
                .unwrap()
                .create_task_worktree(
                    "maintenance-test",
                    label,
                    &["test.txt".to_string()].into_iter().collect(),
                )
                .unwrap();
            let request = CleanupRequest {
                work_area_root: self.area.clone(),
                worktree_id: manifest.worktree_id.clone(),
            };
            (manifest, request)
        }

        fn unmerged_head(&self) -> String {
            run_git(&self.repository, &["switch", "-c", "unmerged"]).unwrap();
            run_git(
                &self.repository,
                &["commit", "--allow-empty", "-m", "unmerged base"],
            )
            .unwrap();
            let head = resolve_commit_sha(&self.repository, "HEAD").unwrap();
            run_git(&self.repository, &["switch", "main"]).unwrap();
            head
        }
    }

    #[test]
    fn cleanup_lock_releases_on_verification_refusal_with_a_retained_descriptor() {
        let lock_file = tempfile::NamedTempFile::new().unwrap();
        let other_file = tempfile::NamedTempFile::new().unwrap();
        let owner = lock_file.reopen().unwrap();
        let retained = owner.try_clone().unwrap();
        let contender = lock_file.reopen().unwrap();

        let verify = || {
            let guard = CleanupLockGuard::try_acquire(owner).expect("acquire cleanup lock");
            assert!(matches!(
                CleanupLockGuard::try_acquire(contender.try_clone().unwrap()),
                Err(error) if error.kind() == ErrorKind::WouldBlock
            ));
            guard.verify_identity(other_file.path(), "test lock")
        };
        assert!(matches!(verify(), Err(WorkerError::SecurityViolation(_))));

        let _retry = CleanupLockGuard::try_acquire(contender).expect("reacquire after refusal");
        assert!(matches!(
            retained.try_lock_exclusive(),
            Err(error) if error.kind() == ErrorKind::WouldBlock
        ));
    }

    #[test]
    fn unmerged_base_is_refused_before_removal_and_can_be_retried() {
        let fixture = Fixture::new();
        let head = fixture.unmerged_head();
        let (manifest, request) = fixture.worktree(&head, "unmerged");
        let before = fs::read(&manifest.manifest_path).unwrap();
        for _ in 0..2 {
            assert!(matches!(
                cleanup_worktree(&request),
                Err(WorkerError::CleanupRefused {
                    reason: CleanupRefusalReason::DirtyWorktree,
                    ..
                })
            ));
            assert!(manifest.checkout_path.is_dir());
            assert_eq!(branch_tip(&manifest).unwrap(), Some(head.clone()));
            assert_eq!(fs::read(&manifest.manifest_path).unwrap(), before);
        }
        run_git(&fixture.repository, &["merge", "--ff-only", "unmerged"]).unwrap();
        assert!(cleanup_worktree(&request).is_ok());
        assert!(!manifest.checkout_path.exists());
    }

    #[test]
    fn interruption_after_checkout_removal_resumes_using_original_manifest() {
        let fixture = Fixture::new();
        let (manifest, request) = fixture.worktree(&fixture.base, "interrupted");
        let checkpoint = manifest.manifest_path.with_extension("cleanup");
        let before = fs::read(&manifest.manifest_path).unwrap();
        assert!(cleanup_worktree_inner(&request, &[], || Err(io_interrupted())).is_err());
        assert!(!manifest.checkout_path.exists());
        assert_eq!(branch_tip(&manifest).unwrap(), Some(fixture.base));
        assert_eq!(fs::read(&manifest.manifest_path).unwrap(), before);
        let intent: CleanupJournal =
            read_private_json(&checkpoint, JOURNAL_LIMIT, "test journal").unwrap();
        assert_eq!(intent.phase, CleanupPhase::Prepared);
        assert!(begin_worktree_job(&fixture.area, &manifest.worktree_id).is_err());

        let report = cleanup_worktree(&request).expect("resume original cleanup");
        assert_eq!(report.worktree_id, manifest.worktree_id);
        assert_eq!(branch_tip(&manifest).unwrap(), None);
        assert!(!manifest.manifest_path.exists());
        let receipt: CleanupJournal =
            read_private_json(&checkpoint, JOURNAL_LIMIT, "test journal").unwrap();
        assert_eq!(receipt.phase, CleanupPhase::Complete);
        assert_eq!(receipt.manifest, manifest);
        let replay = cleanup_worktree(&request).expect("replay completed cleanup");
        assert_eq!(replay.removed_checkout_path, report.removed_checkout_path);
    }

    fn io_interrupted() -> WorkerError {
        std::io::Error::new(ErrorKind::Interrupted, "cut after directory removal").into()
    }

    #[test]
    fn moved_branch_is_retained_after_interruption() {
        let fixture = Fixture::new();
        let head = fixture.unmerged_head();
        let (manifest, request) = fixture.worktree(&fixture.base, "moved-branch");
        let branch = format!("refs/heads/{}", manifest.branch_name);
        let result = cleanup_worktree_inner(&request, &[], || {
            run_git(&fixture.repository, &["update-ref", &branch, &head])?;
            Ok(())
        });
        assert!(result.is_err());
        assert!(cleanup_worktree(&request).is_err());
        assert_eq!(branch_tip(&manifest).unwrap(), Some(head));
        assert!(manifest.manifest_path.is_file());
    }

    #[test]
    fn explicitly_protected_chat_roots_cover_ancestors_and_descendants() {
        let fixture = Fixture::new();
        let (manifest, request) = fixture.worktree(&fixture.base, "chat-overlap");
        let nested = manifest.checkout_path.join("chat");
        fs::create_dir(&nested).unwrap();
        let ancestor = fixture.area.join("checkouts/tasks");
        for root in [nested, ancestor] {
            let roots = [root];
            assert_eq!(
                worktree_inventory(&fixture.repository, &fixture.area, &roots)
                    .unwrap()
                    .checkout_counts[&InventoryDisposition::Protected],
                1
            );
            assert!(matches!(
                cleanup_worktree_with_protected_roots(&request, &roots),
                Err(WorkerError::CleanupRefused {
                    reason: CleanupRefusalReason::ActiveJob,
                    ..
                })
            ));
            assert!(manifest.checkout_path.is_dir());
        }
    }

    #[test]
    fn untracked_empty_directories_and_special_files_are_not_cleanup_candidates() {
        let fixture = Fixture::new();
        let (manifest, request) = fixture.worktree(&fixture.base, "untracked-directory");
        let empty = manifest.checkout_path.join("unknown/nested");
        fs::create_dir_all(&empty).unwrap();
        assert!(
            is_worktree_clean(&manifest.checkout_path, DEFAULT_GIT_COMMAND_TIMEOUT_MS).unwrap()
        );

        let check_preserved = || {
            let inventory = worktree_inventory(&fixture.repository, &fixture.area, &[]).unwrap();
            assert_eq!(
                inventory
                    .checkout_counts
                    .get(&InventoryDisposition::CleanupCandidate),
                None
            );
            assert_eq!(inventory.checkout_counts[&InventoryDisposition::Dirty], 1);
            assert!(matches!(
                cleanup_worktree(&request),
                Err(WorkerError::CleanupRefused {
                    reason: CleanupRefusalReason::DirtyWorktree,
                    ..
                })
            ));
            assert!(manifest.manifest_path.is_file());
            assert!(!manifest.manifest_path.with_extension("cleanup").exists());
            assert_eq!(
                branch_tip(&manifest).unwrap().as_deref(),
                Some(fixture.base.as_str())
            );
        };
        check_preserved();
        assert!(empty.is_dir());
        fs::remove_dir_all(manifest.checkout_path.join("unknown")).unwrap();

        let fifo = manifest.checkout_path.join("untracked.fifo");
        assert!(Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .unwrap()
            .success());
        assert!(
            is_worktree_clean(&manifest.checkout_path, DEFAULT_GIT_COMMAND_TIMEOUT_MS).unwrap()
        );
        check_preserved();
        assert!(fifo.exists());
    }

    #[test]
    fn cleanup_preserves_a_managed_host_with_dispatch_evidence_or_live_lock() {
        let fixture = Fixture::new();
        let (manifest, request) = fixture.worktree(&fixture.base, "host");
        let session = fixture.area.parent().unwrap();
        let approval_id = session.file_name().unwrap().to_str().unwrap();
        let runtime = ensure_private_dir(&session.join("runtime-state"), "runtime").unwrap();
        let host_gate = open_private_lock_file(&session.join("host.lock"), "host gate").unwrap();
        open_private_lock_file(&runtime.join("supervisor.lock"), "supervisor gate").unwrap();
        let host = |phase| {
            write_private_json_atomic(
                session,
                "host-manifest.json",
                &serde_json::json!({
                    "schema_version": 1,
                    "approval_id": approval_id,
                    "phase": phase,
                }),
                "fixture host manifest",
            )
            .unwrap()
        };
        host("ready");
        assert!(cleanup_worktree(&request).is_err(), "unreconciled phase");
        host("stopped");
        host_gate.try_lock_exclusive().unwrap();
        assert!(cleanup_worktree(&request).is_err(), "live host gate");
        FileExt::unlock(&host_gate).unwrap();
        write_private_json_atomic(
            session,
            "task-receipts.json",
            &serde_json::json!({
                "pending_intents": [{"task_id": "task_in_progress"}],
            }),
            "unresolved dispatch fixture",
        )
        .unwrap();
        assert!(
            cleanup_worktree(&request).is_err(),
            "dispatch evidence requires host reconciliation"
        );
        assert!(manifest.checkout_path.is_dir());
        assert!(manifest.manifest_path.is_file());
        assert_eq!(
            branch_tip(&manifest).unwrap().as_deref(),
            Some(fixture.base.as_str())
        );
    }

    #[test]
    fn inventory_and_cleanup_preserve_protected_occupied_dirty_and_uncertain_checkouts() {
        let fixture = Fixture::new();
        let (protected, protected_request) = fixture.worktree(&fixture.base, "chat");
        let (occupied, occupied_request) = fixture.worktree(&fixture.base, "process");
        let (dirty, dirty_request) = fixture.worktree(&fixture.base, "dirty");
        let (locked, locked_request) = fixture.worktree(&fixture.base, "locked");
        let (clean, _) = fixture.worktree(&fixture.base, "clean");
        let unmerged = fixture.unmerged_head();
        let (_unmerged, _) = fixture.worktree(&unmerged, "unmerged");
        let orphan = fixture.area.join("checkouts/tasks/unregistered");
        fs::create_dir(&orphan).unwrap();
        run_git(
            &fixture.repository,
            &["worktree", "lock", locked.checkout_path.to_str().unwrap()],
        )
        .unwrap();
        fs::create_dir(dirty.checkout_path.join("target")).unwrap();
        fs::write(dirty.checkout_path.join("target/build"), b"cache bytes").unwrap();
        struct ProcessHolder(std::process::Child);
        impl Drop for ProcessHolder {
            fn drop(&mut self) {
                let _ = self.0.kill();
                let _ = self.0.wait();
            }
        }
        let _holder = ProcessHolder(
            Command::new("sleep")
                .arg("20")
                .current_dir(&occupied.checkout_path)
                .spawn()
                .unwrap(),
        );

        {
            let protected_roots = [protected.checkout_path.clone()];
            let registrations_before = registrations(&fixture.repository).unwrap();
            let manifests = [&protected, &occupied, &dirty, &locked, &clean];
            let original_bytes: Vec<_> = manifests
                .iter()
                .map(|m| fs::read(&m.manifest_path).unwrap())
                .collect();
            let preview =
                worktree_inventory(&fixture.repository, &fixture.area, &protected_roots).unwrap();
            assert_eq!(
                registrations(&fixture.repository).unwrap(),
                registrations_before
            );
            for (manifest, bytes) in manifests.iter().zip(original_bytes) {
                assert_eq!(fs::read(&manifest.manifest_path).unwrap(), bytes);
                assert!(!manifest.manifest_path.with_extension("lock").exists());
                assert!(!manifest.manifest_path.with_extension("cleanup").exists());
            }
            assert_eq!(preview.checkout_counts[&InventoryDisposition::InUse], 1);
            assert_eq!(preview.checkout_counts[&InventoryDisposition::Protected], 1);
            assert_eq!(preview.checkout_counts[&InventoryDisposition::Dirty], 1);
            assert_eq!(
                preview.checkout_counts[&InventoryDisposition::CleanupCandidate],
                1
            );
            assert_eq!(preview.checkout_counts[&InventoryDisposition::Unmerged], 1);
            assert_eq!(preview.checkout_counts[&InventoryDisposition::Uncertain], 2);
            assert_eq!(
                preview
                    .worktrees
                    .iter()
                    .find(|item| item.path == dirty.checkout_path)
                    .unwrap()
                    .ignored_build_bytes,
                Some(11)
            );
            for request in [
                &protected_request,
                &occupied_request,
                &dirty_request,
                &locked_request,
            ] {
                assert!(cleanup_worktree_with_protected_roots(request, &protected_roots).is_err());
            }
            for manifest in manifests {
                assert!(manifest.checkout_path.is_dir());
                assert_eq!(
                    branch_tip(manifest).unwrap().as_deref(),
                    Some(fixture.base.as_str())
                );
            }
        }
    }
}
