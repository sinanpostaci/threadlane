//! Explicit local OpenCode Worker prototype.

#[cfg(target_os = "linux")]
#[tokio::main]
async fn main() -> std::process::ExitCode {
    use clap::Parser;
    let cli = threadlane_native::opencode_worker::OpenCodeWorkerCli::parse();
    match threadlane_native::opencode_worker::run(cli).await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn main() -> std::process::ExitCode {
    eprintln!("The OpenCode Worker pilot requires Linux");
    std::process::ExitCode::FAILURE
}
