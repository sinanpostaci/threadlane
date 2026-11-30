//! Explicit local OpenCode Worker prototype.

use std::error::Error;

use clap::{Args, Parser};
use threadlane::external_clients::OpenCodeScope;

use crate::external_worker::{self, ClientConfig, WorkerCommand, WorkerStores};

#[derive(Debug, Args)]
struct LocalSession {
    #[arg(long)]
    server_pid: u32,
    #[arg(long)]
    session: String,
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
    command: WorkerCommand<LocalSession>,
}

/// Runs the explicit prototype CLI. Only its operator-only Record command can write approval.
pub async fn run(cli: OpenCodeWorkerCli) -> Result<(), Box<dyn Error>> {
    external_worker::run(
        ClientConfig::OpenCode(cli.scope),
        cli.stores,
        cli.command,
        |target| (target.server_pid, target.session),
    )
    .await
}
