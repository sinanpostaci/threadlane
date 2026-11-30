//! Explicit local Antigravity Worker prototype.

#[cfg(target_os = "linux")]
#[tokio::main]
async fn main() -> std::process::ExitCode {
    use clap::Parser;
    let cli = threadlane_native::antigravity_worker::AntigravityWorkerCli::parse();
    match threadlane_native::antigravity_worker::run(cli).await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(not(target_os = "linux"))]
fn main() -> std::process::ExitCode {
    eprintln!("The Antigravity Worker pilot requires Linux");
    std::process::ExitCode::FAILURE
}
