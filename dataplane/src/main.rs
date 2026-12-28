/// The main entry point for the Nextmini dataplane node, with support for:
///
/// Single-node deployment: runs a single dataplane node, typically within a Docker container.
/// Multiple-node deployment: deploys multiple dataplane nodes in isolated network namespaces.
mod node;

use std::error::Error;

use tokio::runtime;
use tracing::{error, info};

use node::conductor::Conductor;
use node::config::LocalConfig;
#[cfg(target_os = "linux")]
use node::namespace::manager::NamespaceManager;

fn main() -> Result<(), Box<dyn Error>> {
    tracing_subscriber::fmt::init();

    let config = LocalConfig::new();

    // checks if we should run in virtual network namespaces on the same machine
    if config.n_nodes > 1 {
        #[cfg(target_os = "linux")]
        {
            info!(
                "Started deploying {} dataplane nodes in isolated network namespaces.",
                config.n_nodes
            );
            deploy_multiple(config);
            return Ok(());
        }

        #[cfg(not(target_os = "linux"))]
        {
            return Err(
                "Running multiple dataplane nodes with network namespaces requires Linux.".into(),
            );
        }
    }

    info!("Started deploying a single dataplane node.");
    let rt = runtime::Runtime::new().expect("Failed to create the Tokio runtime.");

    if let Err(e) = rt.block_on(Conductor::deploy(config, tokio::signal::ctrl_c())) {
        error!("{e}");
        std::process::exit(1);
    }
    Ok(())
}

// Deploys multiple dataplane nodes, each in its isolated network namespace.
#[cfg(target_os = "linux")]
fn deploy_multiple(config: LocalConfig) {
    let mut manager = NamespaceManager::new(config);

    manager.spawn_all_nodes();
}
