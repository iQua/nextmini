/// The main entry point for the Nextmini dataplane node, with support for:
///
/// Single-node deployment: runs a single dataplane node, typically within a Docker container.
/// Multiple-node deployment: deploys multiple dataplane nodes in isolated network namespaces.
mod node;

use std::error::Error;
use std::future::Future;

use tokio::runtime;
use tokio::signal::unix::{SignalKind, signal};
use tracing::{Level, error, info};
use tracing_subscriber::filter::Targets;
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;

use node::conductor::Conductor;
use node::config::LocalConfig;
#[cfg(target_os = "linux")]
use node::namespace::manager::NamespaceManager;

/// `tracing_subscriber::fmt::init()`, but silent once nobody reads the log. Its complaint about that
/// panics if stderr is closed too, as after Ctrl+C on `... 2>&1 | tee log`, and a namespace
/// supervisor would end before it has cleaned up.
fn init_logging() {
    let targets = match std::env::var("RUST_LOG") {
        Ok(filter) => filter.parse().unwrap_or_else(|error| {
            eprintln!("Ignoring `RUST_LOG={filter:?}`: {error}");
            Targets::new()
        }),
        Err(_) => Targets::new().with_default(Level::INFO),
    };
    tracing_subscriber::fmt()
        .with_max_level(Level::TRACE)
        .log_internal_errors(false)
        .finish()
        .with(targets)
        .init();
}

/// Ends with Ctrl+C or `SIGTERM`, which `docker stop` sends. A container's first process ignores
/// both unless it listens for them. Listening starts with the call, not with the first poll.
fn stop_signal() -> std::io::Result<impl Future<Output = std::io::Result<()>>> {
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    Ok(async move {
        tokio::select! {
            _ = interrupt.recv() => {}
            _ = terminate.recv() => {}
        }
        Ok(())
    })
}

fn main() -> Result<(), Box<dyn Error>> {
    init_logging();

    let (config, program) = LocalConfig::from_cli();

    // checks if we should run in virtual network namespaces on the same machine
    if config.n_nodes > 1 {
        #[cfg(target_os = "linux")]
        {
            info!(
                "Started deploying {} dataplane nodes in isolated network namespaces.",
                config.n_nodes
            );
            NamespaceManager::new(config, program).spawn_all_nodes();
            return Ok(());
        }

        #[cfg(not(target_os = "linux"))]
        {
            drop(program);
            return Err(
                "Running multiple dataplane nodes with network namespaces requires Linux.".into(),
            );
        }
    }

    info!("Started deploying a single dataplane node.");
    let rt = runtime::Runtime::new().expect("Failed to create the Tokio runtime.");

    let deployed = rt.block_on(async { Conductor::deploy(config, stop_signal()?).await });
    if let Err(e) = deployed {
        error!("{e}");
        std::process::exit(1);
    }
    Ok(())
}
