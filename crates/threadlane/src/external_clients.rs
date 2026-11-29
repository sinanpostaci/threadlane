//! Opt-in read-only conversation support for clients other than Codex.

use std::fs;
use std::path::{Path, PathBuf};

use clap::{Args, Subcommand, ValueEnum};
use serde::{Deserialize, Serialize};
use threadlane_core::client_conversations::{AntigravityObservation, OpenCodeConversationKey};

use crate::client::SupervisorClient;
use crate::error::Error;

mod antigravity;
mod linux;
mod opencode;
pub use opencode::{OpenCodeAdapter, VerifiedOpenCodeScope};

pub(crate) const OPENCODE_BINDING_PATH: &str = "/v1/operator/client-conversations/opencode";
pub(crate) const ANTIGRAVITY_OBSERVATION_PATH: &str =
    "/v1/operator/client-conversations/antigravity";

/// Commands for explicitly selected prototype integrations with external chat clients.
#[derive(Debug, Subcommand)]
pub enum ExternalClientCommand {
    /// Enroll one verified local OpenCode session for read-only tools.
    OpencodeEnroll {
        /// The PID of the foreground local OpenCode server launched by the operator.
        #[arg(long)]
        server_pid: u32,
        /// One exact session ID obtained from that OpenCode server.
        #[arg(long)]
        session: String,
        /// Fixed local server and project selection.
        #[command(flatten)]
        scope: OpenCodeScope,
    },
    /// Serve read-only MCP tools to a pinned, direct-parent OpenCode server over stdio.
    OpencodeMcp {
        /// Fixed local server and project selection.
        #[command(flatten)]
        scope: OpenCodeScope,
    },
    /// Record a bounded passive Antigravity App hook event from stdin.
    AntigravityHook {
        /// Private state directory of the running Threadlane supervisor.
        #[arg(long)]
        state_dir: PathBuf,
        /// Exact executable of the selected Antigravity App process, not the shell wrapper.
        #[arg(long)]
        app_executable: PathBuf,
        /// Canonical path of the single project observed through this hook configuration.
        #[arg(long)]
        project: PathBuf,
        /// Hook type declared at installation in the isolated workspace.
        #[arg(long)]
        event: AntigravityEvent,
    },
    /// Read recent passive Antigravity App observations for one canonical project.
    AntigravityObservations {
        /// Private state directory of the running Threadlane supervisor.
        #[arg(long)]
        state_dir: PathBuf,
        /// Canonical path of the single project to inspect.
        #[arg(long)]
        project: PathBuf,
    },
}

/// Selected local OpenCode server and workspace for the prototype.
#[derive(Debug, Args)]
pub struct OpenCodeScope {
    /// Private state directory of the running Threadlane supervisor.
    #[arg(long)]
    state_dir: PathBuf,
    /// Port of the dedicated server on 127.0.0.1.
    #[arg(long)]
    port: u16,
    /// Exact executable of the running server, not a shell wrapper.
    #[arg(long)]
    server_executable: PathBuf,
    /// Main OpenCode database file, checked through process metadata. Never opened for reading.
    #[arg(long)]
    server_database: PathBuf,
    /// Single canonical directory authorized for observation.
    #[arg(long)]
    project: PathBuf,
}

impl OpenCodeScope {
    /// Private Threadlane supervisor state directory selected by the operator.
    pub fn state_dir(&self) -> &Path {
        &self.state_dir
    }
}

/// Antigravity App hook types supported by passive capture.
#[derive(Debug, Clone, Copy, ValueEnum)]
pub enum AntigravityEvent {
    /// Antigravity SessionStart hook.
    SessionStart,
    /// Antigravity PreInvocation hook.
    PreInvocation,
    /// Antigravity Stop hook.
    Stop,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OpenCodeBindingRequest {
    pub(crate) key: OpenCodeConversationKey,
    pub(crate) enroll: bool,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OpenCodeBindingResponse {
    pub(crate) binding_id: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum AntigravityObservationRequest {
    Record { observation: AntigravityObservation },
    List { project: String },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum AntigravityObservationResponse {
    Recorded,
    Observations {
        entries: Vec<AntigravityObservation>,
    },
}

pub(crate) async fn run(command: ExternalClientCommand) -> Result<(), Error> {
    match command {
        ExternalClientCommand::OpencodeEnroll {
            server_pid,
            session,
            scope,
        } => {
            opencode::enroll(scope, server_pid, &session).await?;
        }
        ExternalClientCommand::OpencodeMcp { scope } => {
            opencode::serve_stdio(scope).await?;
        }
        ExternalClientCommand::AntigravityHook {
            state_dir,
            app_executable,
            project,
            event,
        } => {
            // On an observation miss, stdout still returns the hook's neutral response.
            let recorded =
                antigravity::record_hook(&state_dir, &app_executable, &project, event).await;
            match event {
                AntigravityEvent::Stop => println!(r#"{{"decision":""}}"#),
                _ => println!("{{}}"),
            }
            if recorded.is_err() {
                eprintln!("Threadlane did not record the Antigravity App hook observation");
            }
        }
        ExternalClientCommand::AntigravityObservations { state_dir, project } => {
            let client = SupervisorClient::from_state_dir(state_dir)?;
            let observation = AntigravityObservationRequest::List {
                project: canonical_project(&project)?,
            };
            println!(
                "{}",
                serde_json::to_string(&client.antigravity_observation(&observation).await?)?
            );
        }
    }
    Ok(())
}

fn canonical_absolute(input: &Path) -> Result<PathBuf, Error> {
    if !input.is_absolute() {
        return Err(Error::Transport(
            "client adapter requires absolute paths".into(),
        ));
    }
    fs::canonicalize(input)
        .map_err(|_| Error::Transport("client adapter path could not be resolved".into()))
}

fn canonical_project(input: &Path) -> Result<String, Error> {
    let path = canonical_absolute(input)?;
    if !path.is_dir() {
        return Err(Error::Transport(
            "client adapter project path is not a directory".into(),
        ));
    }
    path.into_os_string()
        .into_string()
        .map_err(|_| Error::Transport("client adapter project path is not UTF-8".into()))
}
