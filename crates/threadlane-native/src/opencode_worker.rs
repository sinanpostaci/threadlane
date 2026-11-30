//! Explicit local OpenCode Worker prototype.

use std::error::Error;
use std::path::Path;

use clap::{Args, Parser, Subcommand};
use serde::Serialize;
use threadlane::external_clients::{OpenCodeScope, VerifiedOpenCodeScope};
use threadlane::{OperatorWorkerBacklogRequest, OperatorWorkerBacklogResponse, SupervisorClient};
use threadlane_authority::AuthorityStore;
use threadlane_core::client_conversations::OpenCodeConversationKey;
use threadlane_core::{BacklogStatus, WorkerBacklogNoticeSnapshot, WorkerStatus};
use threadlane_host::{ApprovedHostClient, TaskTerminalSummary};

use crate::external_worker::{self, ClientConfig, WorkerCommand, WorkerStores};

#[derive(Debug, Args)]
struct LocalSession {
    #[arg(long)]
    server_pid: u32,
    #[arg(long)]
    session: String,
}

#[derive(Debug, Subcommand)]
enum OpenCodeWorkerCommand {
    #[command(flatten)]
    Worker(WorkerCommand<LocalSession>),
    /// Observe the terminal status for one exact admitted Worker in a verified local chat.
    ObserveResult {
        #[command(flatten)]
        target: LocalSession,
        #[arg(long)]
        server_start_ticks: u64,
        #[arg(long)]
        server_boot_id: String,
        #[arg(long)]
        server_instance: String,
        #[arg(long)]
        approval_id: String,
        #[arg(long)]
        execution_ref: String,
    },
}

/// Command line for the explicit native OpenCode Worker prototype.
#[derive(Debug, Parser)]
#[command(version, about = "Opt-in OpenCode Worker pilot")]
pub struct OpenCodeWorkerCli {
    #[command(flatten)]
    scope: OpenCodeScope,
    #[command(flatten)]
    stores: WorkerStores,
    #[command(subcommand)]
    command: OpenCodeWorkerCommand,
}

/// Runs the explicit prototype CLI. Only its operator-only Record command can write approval.
pub async fn run(cli: OpenCodeWorkerCli) -> Result<(), Box<dyn Error>> {
    match cli.command {
        OpenCodeWorkerCommand::Worker(command) => {
            external_worker::run(
                ClientConfig::OpenCode(cli.scope),
                cli.stores,
                command,
                |target| (target.server_pid, target.session),
            )
            .await
        }
        OpenCodeWorkerCommand::ObserveResult {
            target,
            server_start_ticks,
            server_boot_id,
            server_instance,
            approval_id,
            execution_ref,
        } => {
            let supervisor = SupervisorClient::from_state_dir_lazy(cli.scope.state_dir())?;
            let resolve_scope = || {
                VerifiedOpenCodeScope::from_desktop_observation(
                    &cli.scope,
                    target.server_pid,
                    server_start_ticks,
                    &server_boot_id,
                    &server_instance,
                    &target.session,
                )
            };
            let scope = resolve_scope().await?;
            let snapshot = notice_snapshot(&supervisor, &scope, &approval_id).await?;
            let terminal = match snapshot.as_ref() {
                Some(snapshot) if snapshot.execution.execution_ref == execution_ref => {
                    let (authority, sessions) = cli.stores.host_store_paths();
                    let record =
                        AuthorityStore::get_for_operator_readonly_at(authority, &approval_id)?;
                    if record.repository_path != Path::new(&scope.key().project)
                        || record.approved_task_ids.len() != 1
                        || record.max_parallel != 1
                    {
                        return Err(
                            "Approval does not match the exact OpenCode project or Worker scope"
                                .into(),
                        );
                    }
                    ApprovedHostClient::get_task_terminal_summary_readonly_at(
                        authority,
                        sessions,
                        scope.binding_id(),
                        scope.authority_owner(),
                        &approval_id,
                        &snapshot.execution.authority.task_id,
                    )
                    .await?
                    .and_then(|summary| terminal_status(snapshot, &summary))
                }
                _ => None,
            };
            let notice = terminal.and_then(|status| {
                snapshot.as_ref().map(|snapshot| ResultNotice {
                    scope: scope.key(),
                    item_id: &snapshot.item.item_id,
                    execution_ref: &execution_ref,
                    status,
                })
            });
            if notice.is_some()
                && (resolve_scope().await? != scope
                    || notice_snapshot(&supervisor, &scope, &approval_id).await? != snapshot)
            {
                return Err(
                    "OpenCode scope or Worker state changed during result observation".into(),
                );
            }
            println!("{}", serde_json::to_string(&notice)?);
            Ok(())
        }
    }
}

async fn notice_snapshot(
    supervisor: &SupervisorClient,
    scope: &VerifiedOpenCodeScope,
    approval_id: &str,
) -> Result<Option<WorkerBacklogNoticeSnapshot>, Box<dyn Error>> {
    let request = OperatorWorkerBacklogRequest::GetNoticeContext {
        binding_id: scope.binding_id().into(),
        thread_uuid: scope.authority_owner().into(),
        approval_id: approval_id.into(),
    };
    match supervisor
        .worker_backlog_operator_attested(&request)
        .await?
    {
        OperatorWorkerBacklogResponse::NoticeContext { snapshot } => Ok(snapshot),
        _ => Err("Unexpected Worker notice snapshot response".into()),
    }
}

#[derive(Serialize)]
struct ResultNotice<'a> {
    scope: &'a OpenCodeConversationKey,
    item_id: &'a str,
    execution_ref: &'a str,
    status: ResultStatus,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum ResultStatus {
    ReadyForReview,
    Done,
    Failed,
    Cancelled,
    TimedOut,
    Rejected,
}

fn terminal_status(
    snapshot: &WorkerBacklogNoticeSnapshot,
    summary: &TaskTerminalSummary,
) -> Option<ResultStatus> {
    let execution = &snapshot.execution;
    let dispatch = execution.dispatch_receipt.as_ref()?;
    let authority = &execution.authority;
    if summary.finished_at_ms.is_none()
        || summary.approval_id != authority.approval_id
        || summary.subject_digest != authority.subject_digest
        || summary.task_id != authority.task_id
        || summary.task_digest != authority.task_digest
        || summary.binding_id != execution.binding_id
        || summary.session_binding_id != dispatch.session_binding_id
        || summary.run_id != dispatch.run_id
        || summary.worker_id != dispatch.worker_id
    {
        return None;
    }
    match (&summary.worker_status, snapshot.item.status) {
        (WorkerStatus::Completed, BacklogStatus::Done) if execution.completion.is_some() => {
            Some(ResultStatus::Done)
        }
        (WorkerStatus::Completed, BacklogStatus::Doing) => Some(ResultStatus::ReadyForReview),
        (WorkerStatus::Completed, BacklogStatus::Blocked)
            if execution.acceptance_rejection.is_some() =>
        {
            Some(ResultStatus::Rejected)
        }
        (WorkerStatus::Failed, BacklogStatus::Doing | BacklogStatus::Blocked) => {
            Some(ResultStatus::Failed)
        }
        (WorkerStatus::Cancelled, BacklogStatus::Doing | BacklogStatus::Blocked) => {
            Some(ResultStatus::Cancelled)
        }
        (WorkerStatus::TimedOut, BacklogStatus::Doing | BacklogStatus::Blocked) => {
            Some(ResultStatus::TimedOut)
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use threadlane_core::{
        BacklogItem, BacklogItemKind, WorkerBacklogAuthority, WorkerBacklogCompletionRecord,
        WorkerBacklogDispatchReceipt, WorkerBacklogExecution,
    };

    #[test]
    fn notice_requires_exact_finished_worker_and_preserves_acceptance_boundary() {
        let authority = WorkerBacklogAuthority {
            approval_id: "approval".into(),
            subject_digest: "a".repeat(64),
            task_id: "task".into(),
            task_digest: "b".repeat(64),
        };
        let dispatch = WorkerBacklogDispatchReceipt {
            session_binding_id: "session-binding".into(),
            run_id: "run".into(),
            worker_id: "worker".into(),
            profile_id: "profile".into(),
            execution_binding_digest: None,
        };
        let mut summary = TaskTerminalSummary {
            approval_id: authority.approval_id.clone(),
            subject_digest: authority.subject_digest.clone(),
            binding_id: "binding".into(),
            thread_uuid: "owner".into(),
            session_binding_id: dispatch.session_binding_id.clone(),
            task_id: authority.task_id.clone(),
            task_digest: authority.task_digest.clone(),
            run_id: dispatch.run_id.clone(),
            worker_id: dispatch.worker_id.clone(),
            provider: None,
            requested_model: None,
            observed_model: None,
            requested_effort: None,
            observed_effort: None,
            worker_status: WorkerStatus::Completed,
            started_at_ms: Some(100),
            finished_at_ms: Some(200),
            duration_ms: Some(100),
        };
        let mut snapshot = WorkerBacklogNoticeSnapshot {
            item: BacklogItem {
                item_id: "item".into(),
                binding_id: "binding".into(),
                revision: 2,
                title: "task".into(),
                acceptance_condition: "accept".into(),
                delivery_description: "deliver".into(),
                kind: BacklogItemKind::Worker,
                status: BacklogStatus::Doing,
                blocked_reason: None,
                current_execution_ref: Some("execution".into()),
                completion_note: None,
                completion_evidence: None,
                completed_at_ms: None,
                created_at_ms: 80,
                updated_at_ms: 100,
            },
            execution: WorkerBacklogExecution {
                execution_ref: "execution".into(),
                binding_id: "binding".into(),
                item_id: "item".into(),
                authority,
                acceptance_condition_digest: "c".repeat(64),
                delivery_description_digest: "d".repeat(64),
                reservation_revision: 2,
                reserved_at_ms: 100,
                dispatch_receipt: Some(dispatch),
                attached_at_ms: Some(110),
                outcome: None,
                completion: None,
                acceptance_rejection: None,
            },
        };
        assert_eq!(
            terminal_status(&snapshot, &summary),
            Some(ResultStatus::ReadyForReview)
        );

        summary.worker_id = "sibling-worker".into();
        assert_eq!(terminal_status(&snapshot, &summary), None);
        summary.worker_id = "worker".into();

        summary.worker_status = WorkerStatus::Unknown;
        assert_eq!(terminal_status(&snapshot, &summary), None);
        summary.worker_status = WorkerStatus::Failed;
        assert_eq!(
            terminal_status(&snapshot, &summary),
            Some(ResultStatus::Failed)
        );

        snapshot.item.status = BacklogStatus::Done;
        assert_eq!(terminal_status(&snapshot, &summary), None);
        summary.worker_status = WorkerStatus::Completed;
        assert_eq!(terminal_status(&snapshot, &summary), None);
        snapshot.execution.completion = Some(WorkerBacklogCompletionRecord {
            result_digest: "e".repeat(64),
            delivery_digest: "f".repeat(64),
            acceptance_note: "accepted".into(),
            acceptance_evidence: "checked".into(),
            completed_at_ms: 210,
        });
        assert_eq!(
            terminal_status(&snapshot, &summary),
            Some(ResultStatus::Done)
        );
        summary.finished_at_ms = None;
        assert_eq!(terminal_status(&snapshot, &summary), None);
    }
}
