use std::fs;
use std::path::{Path, PathBuf};

use clap::{Parser, Subcommand};
use serde::{Deserialize, Serialize};
use tokio::sync::watch;

#[cfg(unix)]
use crate::archive::{
    create_evidence_archive, restore_evidence_archive, verify_evidence_archive, EvidencePin,
};
use crate::error::WorkerError;
use crate::fs_safety::validate_absolute_no_symlink_components;
use crate::git::{
    cleanup_worktree_with_protected_roots, evaluate_diff_gate, execute_worker_task,
    worktree_inventory, CleanupRequest, WorkAcceptanceState, WorktreeManager, WorktreeManifest,
};
use crate::spec::WorkerSpec;

/// Maximum byte size permitted for a JSON worker spec file loaded by the CLI (512 KiB).
pub const MAX_SPEC_FILE_BYTES: u64 = 524_288;

/// Narrow trusted diagnostic CLI for exercising Threadlane's M2 worker and Git worktree foundation.
///
/// This binary is a local diagnostic tool and is not a public MCP launch interface.
#[derive(Debug, Parser)]
#[command(
    name = "threadlane-worker",
    version,
    about = "Narrow diagnostic CLI for Threadlane M2 worker process supervision and Git worktree isolation"
)]
pub struct WorkerCli {
    /// Diagnostic subcommand to execute.
    #[command(subcommand)]
    pub command: WorkerCommand,
}

/// Subcommands supported by `threadlane-worker`.
#[derive(Debug, Subcommand)]
pub enum WorkerCommand {
    /// Validate a JSON worker spec and output the resolved model and exact constructed argv.
    ValidateSpec {
        /// Path to the JSON worker specification file.
        #[arg(long)]
        spec: PathBuf,
    },
    /// Create an owned per-run integration worktree (and optional per-task worktree) from a spec.
    CreateWorktrees {
        /// Path to the JSON worker specification file.
        #[arg(long)]
        spec: PathBuf,
        /// Run identifier (`[A-Za-z0-9._-]`).
        #[arg(long)]
        run_id: String,
        /// Optional task identifier (`[A-Za-z0-9._-]`) to also create a per-task worktree.
        #[arg(long)]
        task_id: Option<String>,
    },
    /// Run a configured worker inside its owned task worktree and evaluate the post-run diff gate.
    Run {
        /// Path to the JSON worker specification file.
        #[arg(long)]
        spec: PathBuf,
        /// Run identifier used when creating a new task worktree.
        #[arg(long, default_value = "diag-run")]
        run_id: String,
        /// Task identifier used when creating a new task worktree.
        #[arg(long, default_value = "diag-task")]
        task_id: String,
        /// Optional existing owned task `worktree_id` inside `work_area_root` to execute in.
        #[arg(long)]
        worktree_id: Option<String>,
    },
    /// Evaluate the post-run Git diff gate on an existing owned worktree.
    DiffGate {
        /// Absolute path to the private work-area root directory.
        #[arg(long)]
        work_area: PathBuf,
        /// Owned worktree identifier (`<work_area>/manifests/<worktree_id>.json`).
        #[arg(long)]
        worktree_id: String,
    },
    /// Explicitly clean up an owned worktree using its private ownership manifest.
    Cleanup {
        /// Absolute path to the private work-area root directory.
        #[arg(long)]
        work_area: PathBuf,
        /// Owned worktree identifier (`<work_area>/manifests/<worktree_id>.json`).
        #[arg(long)]
        worktree_id: String,
        /// Canonical root of an open chat to protect. Repeat for each known root.
        #[arg(long = "protected-root")]
        protected_roots: Vec<PathBuf>,
    },
    /// Preview registered worktrees, local history, and pinned evidence archives without writes.
    Inventory {
        /// Absolute source repository path.
        #[arg(long)]
        repository: PathBuf,
        /// Absolute private work-area root associated with the repository.
        #[arg(long)]
        work_area: PathBuf,
        /// Canonical root of an open chat to protect. Repeat for each known root.
        #[arg(long = "protected-root")]
        protected_roots: Vec<PathBuf>,
        /// Existing private archive and independently recorded digest, as ABSOLUTE_PATH=SHA256.
        #[cfg(unix)]
        #[arg(long = "verified-archive")]
        archives: Vec<EvidencePin>,
        /// Existing directory holding plans.json and, after conversion, plans.sqlite3.
        #[cfg(unix)]
        #[arg(long)]
        plan_store: Option<PathBuf>,
        /// Existing directory holding approvals.json and, after conversion, approvals.sqlite3.
        #[cfg(unix)]
        #[arg(long)]
        approval_store: Option<PathBuf>,
    },
    /// Archive an original receipt and explicitly pinned delivery files.
    #[cfg(unix)]
    ArchiveCreate {
        /// Absolute directory containing the selected inputs.
        #[arg(long)]
        source_root: PathBuf,
        /// Absolute archive filename in an existing private directory outside the source root.
        #[arg(long)]
        archive: PathBuf,
        /// Original receipt as RELATIVE_PATH=SHA256.
        #[arg(long)]
        receipt: EvidencePin,
        /// An evidence file as RELATIVE_PATH=SHA256. Repeat for multiple files.
        #[arg(long = "file", required = true)]
        files: Vec<EvidencePin>,
    },
    /// Check the exact archive digest and each archived file without writes.
    #[cfg(unix)]
    ArchiveVerify {
        /// Absolute archive filename.
        #[arg(long)]
        archive: PathBuf,
        /// Archive digest recorded at creation.
        #[arg(long)]
        sha256: String,
    },
    /// Restore receipt and files into a new private directory and verify their hashes.
    #[cfg(unix)]
    ArchiveRestore {
        /// Absolute archive filename.
        #[arg(long)]
        archive: PathBuf,
        /// Archive digest recorded at creation.
        #[arg(long)]
        sha256: String,
        /// Absolute existing private directory in which to allocate the restore directory.
        #[arg(long)]
        restore_root: PathBuf,
    },
}

/// Structured output emitted by `threadlane-worker create-worktrees`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CreatedWorktreesReport {
    /// Newly created per-run integration worktree manifest.
    pub run_worktree: WorktreeManifest,
    /// Newly created per-task worktree manifest, if `--task-id` was provided.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task_worktree: Option<WorktreeManifest>,
}

/// Executes a parsed [`WorkerCli`] command and prints its structured JSON report to stdout.
pub async fn run_cli(cli: WorkerCli) -> Result<(), WorkerError> {
    match cli.command {
        WorkerCommand::ValidateSpec { spec } => {
            let worker_spec = load_worker_spec_file(&spec)?;
            let validation = worker_spec.validate()?;
            println!("{}", serde_json::to_string_pretty(&validation)?);
            Ok(())
        }
        WorkerCommand::CreateWorktrees {
            spec,
            run_id,
            task_id,
        } => {
            let worker_spec = load_worker_spec_file(&spec)?;
            let _validation = worker_spec.validate()?;
            let manager = WorktreeManager::new(
                &worker_spec.repository_path,
                &worker_spec.work_area_root,
                &worker_spec.base_commit,
            )?;
            let run_worktree = manager.create_run_worktree(&run_id)?;
            let task_worktree = match task_id {
                Some(ref tid) => Some(manager.create_task_worktree(
                    &run_id,
                    tid,
                    &worker_spec.allowed_write_paths,
                )?),
                None => None,
            };
            let report = CreatedWorktreesReport {
                run_worktree,
                task_worktree,
            };
            println!("{}", serde_json::to_string_pretty(&report)?);
            Ok(())
        }
        WorkerCommand::Run {
            spec,
            run_id,
            task_id,
            worktree_id,
        } => {
            let worker_spec = load_worker_spec_file(&spec)?;
            let (cancel_tx, mut cancel_rx) = watch::channel(false);
            tokio::spawn(async move {
                if tokio::signal::ctrl_c().await.is_ok() {
                    let _ = cancel_tx.send(true);
                }
            });

            let report = execute_worker_task(
                &worker_spec,
                &run_id,
                &task_id,
                worktree_id.as_deref(),
                &mut cancel_rx,
            )
            .await?;

            println!("{}", serde_json::to_string_pretty(&report)?);

            if report.overall_acceptance_state != WorkAcceptanceState::DiffGatePassedPendingReview {
                return Err(WorkerError::ExecutionFailed {
                    status: report.worker_report.status.as_str().to_string(),
                    detail: format!(
                        "overall_acceptance_state is `{:?}` (diff_gate.passed = {})",
                        report.overall_acceptance_state, report.diff_gate.passed
                    ),
                });
            }
            Ok(())
        }
        WorkerCommand::DiffGate {
            work_area,
            worktree_id,
        } => {
            let report = evaluate_diff_gate(&work_area, &worktree_id)?;
            println!("{}", serde_json::to_string_pretty(&report)?);
            if !report.passed {
                return Err(WorkerError::ExecutionFailed {
                    status: "diff_gate_failed".to_string(),
                    detail: format!(
                        "diff gate rejected {} violation(s)",
                        report.violations.len()
                    ),
                });
            }
            Ok(())
        }
        WorkerCommand::Cleanup {
            work_area,
            worktree_id,
            protected_roots,
        } => {
            let report = cleanup_worktree_with_protected_roots(
                &CleanupRequest {
                    work_area_root: work_area,
                    worktree_id,
                },
                &protected_roots,
            )?;
            println!("{}", serde_json::to_string_pretty(&report)?);
            Ok(())
        }
        WorkerCommand::Inventory {
            repository,
            work_area,
            protected_roots,
            #[cfg(unix)]
            archives,
            #[cfg(unix)]
            plan_store,
            #[cfg(unix)]
            approval_store,
        } => {
            let mut report = serde_json::to_value(worktree_inventory(
                &repository,
                &work_area,
                &protected_roots,
            )?)?;
            #[cfg(unix)]
            {
                let verified = archives.iter().map(|pin| {
                    verify_evidence_archive(Path::new(&pin.path), &pin.sha256).map(|archive| {
                        serde_json::json!({
                            "path": pin.path,
                            "sha256": archive.archive_sha256,
                            "evidence_file_count": archive.evidence.files.len(),
                            "logical_bytes": archive.evidence.receipt.bytes + archive.evidence.files.iter().map(|file| file.bytes).sum::<u64>()
                        })
                    })
                }).collect::<Result<Vec<_>, _>>()?;
                report["verified_archives"] = serde_json::to_value(verified)?;
                use crate::storage_inventory::{inspect, Store};
                if let Some(directory) = plan_store {
                    report["plan_store"] =
                        serde_json::to_value(inspect(&directory, Store::Plans)?)?;
                }
                if let Some(directory) = approval_store {
                    report["approval_store"] =
                        serde_json::to_value(inspect(&directory, Store::Approvals)?)?;
                }
            }
            println!("{}", serde_json::to_string_pretty(&report)?);
            Ok(())
        }
        #[cfg(unix)]
        WorkerCommand::ArchiveCreate {
            source_root,
            archive,
            receipt,
            files,
        } => {
            let report = create_evidence_archive(&source_root, &archive, &receipt, &files)?;
            println!("{}", serde_json::to_string_pretty(&report)?);
            Ok(())
        }
        #[cfg(unix)]
        WorkerCommand::ArchiveVerify { archive, sha256 } => {
            let report = verify_evidence_archive(&archive, &sha256)?;
            println!("{}", serde_json::to_string_pretty(&report)?);
            Ok(())
        }
        #[cfg(unix)]
        WorkerCommand::ArchiveRestore {
            archive,
            sha256,
            restore_root,
        } => {
            let report = restore_evidence_archive(&archive, &sha256, &restore_root)?;
            println!("{}", serde_json::to_string_pretty(&report)?);
            Ok(())
        }
    }
}

/// Loads and deserializes a [`WorkerSpec`] from a JSON file path.
pub fn load_worker_spec_file(path: &Path) -> Result<WorkerSpec, WorkerError> {
    let resolved = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };
    let checked = validate_absolute_no_symlink_components(&resolved, "worker spec file")?;
    let meta = fs::symlink_metadata(&checked)?;
    if meta.file_type().is_symlink() || !meta.file_type().is_file() {
        return Err(WorkerError::SecurityViolation(format!(
            "worker spec file `{}` must be a regular non-symlink file",
            path.display()
        )));
    }
    if meta.len() > MAX_SPEC_FILE_BYTES {
        return Err(WorkerError::InvalidSpec(format!(
            "worker spec file `{}` exceeds maximum size of {MAX_SPEC_FILE_BYTES} bytes",
            path.display()
        )));
    }
    let bytes = fs::read(&checked)?;
    let spec: WorkerSpec = serde_json::from_slice(&bytes)?;
    Ok(spec)
}
