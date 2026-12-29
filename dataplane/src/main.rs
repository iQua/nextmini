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

    if let Err(e) = rt.block_on(Conductor::deploy(config, tokio::signal::ctrl_c())) {
        error!("{e}");
        std::process::exit(1);
    }
    Ok(())
}
