//! Explicit local Antigravity Desktop Worker prototype.

use std::error::Error;

use clap::{Args, Parser};
use threadlane::external_clients::AntigravityScope;

use crate::external_worker::{self, ClientConfig, WorkerCommand, WorkerStores};

#[derive(Debug, Args)]
struct LocalSession {
    /// PID of the exact running Antigravity Desktop application selected by the operator.
    #[arg(long)]
    app_pid: u32,
    /// Exact Antigravity conversation UUID with a verified enrollment.
    #[arg(long)]
    session: String,
}

/// Command line for the explicit native Antigravity Desktop Worker prototype.
#[derive(Debug, Parser)]
#[command(version, about = "Opt-in Antigravity Desktop Worker pilot")]
pub struct AntigravityWorkerCli {
    #[command(flatten)]
    scope: AntigravityScope,
    #[command(flatten)]
    stores: WorkerStores,
    #[command(subcommand)]
    command: WorkerCommand<LocalSession>,
}

/// Runs the explicit prototype CLI. Only its operator-only Record command can write approval.
pub async fn run(cli: AntigravityWorkerCli) -> Result<(), Box<dyn Error>> {
    external_worker::run(
        ClientConfig::Antigravity(cli.scope),
        cli.stores,
        cli.command,
        |target| (target.app_pid, target.session),
    )
    .await
}
