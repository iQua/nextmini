/// The conductor actor is a 'mastermind' who is reponsible for overseeing the entire operation of
/// the dataplane node, including the controller interface actor, the processors actor, and the local
/// interface actor. Optionally, from the Python interface, it also manages the controller interface actor.
use tokio_util::task::AbortOnDropHandle;
use tracing::info;

use nextmini_messages::{Protocol, SplitTcp};

use crate::node::config::LocalConfig;
use crate::node::controller::flowstats::FlowStatsReporterHandle;
use crate::node::controller::interface::ControllerInterfaceHandle;
use crate::node::controller::reporter::ControllerReporterHandle;
#[cfg(feature = "python-extension")]
use crate::node::integration_test;
use crate::node::local::interface::LocalInterfaceHandle;
use crate::node::local::turn::{Turner, Turns};
use crate::node::network::flow_stream::Flows;
use crate::node::network::quic::QuicServer;
use crate::node::network::tcp::TcpServer;
use crate::node::network::tcp_max::TcpMaxServer;
use crate::node::network::wireguard::owner::Tunnel;
use crate::node::processor::ProcessorHandle;
#[cfg(feature = "python-extension")]
use crate::node::python::interface::PythonInterfaceHandle;

pub struct Conductor {
    config: LocalConfig,
    #[cfg(target_os = "linux")]
    _exit: Option<super::forwarding::Rules>,

    /// the local interface readers and writers
    local_interface: LocalInterfaceHandle,

    /// the processors
    processors: ProcessorHandle,

    /// the reporter that allows the dataplane node to communicate with the controller
    reporter: ControllerReporterHandle,
    flowstats: FlowStatsReporterHandle,

    /// the WireGuard links and Tailscale clients, which end with the conductor
    links: Option<(Tunnel, AbortOnDropHandle<()>)>,

    /// the TUN reader's questions about split paths, until the node starts
    turns: Option<Turns>,

    /// the controller interface for sending messages upstream to the controller
    #[cfg(feature = "python-extension")]
    controller: ControllerInterfaceHandle,
}

impl Drop for Conductor {
    fn drop(&mut self) {
        // Readers hold processor handles, so dropping our own handle cannot signal shutdown.
        if let Some(homes) = self.processors.homes() {
            homes.end();
        }
    }
}

impl Conductor {
    /// Both launch modes must observe startup failures and conductor panics.
    pub async fn deploy(
        config: LocalConfig,
        interrupt: impl Future<Output = std::io::Result<()>>,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let node_id = config.node_id;
        let mut task = tokio::spawn(async move {
            Self::new(config).await?.run().await;
            Err::<(), String>("A Nextmini listener stopped.".into())
        });
        tokio::select! {
            result = &mut task => result?.map_err(|e| format!("Failed to start Nextmini: {e}"))?,
            signal = interrupt => {
                info!(node_id, "Received a stop signal, stopping Nextmini");
                task.abort();
                // Wait for the exit to restore its forwarding rules before the runtime stops.
                let _ = task.await;
                signal?;
            }
        }
        Ok(())
    }

    pub async fn new(config: LocalConfig) -> Result<Self, String> {
        config.check_exit()?;
        // connects the processors with its downstream local interface writers to send packets out
        let (controller_interface, reporter, flowstats_reporter, links) =
            ControllerInterfaceHandle::new(config.clone()).await?;

        let config = controller_interface.config.clone();
        let processors = controller_interface.processors.clone();

        #[cfg(target_os = "linux")]
        let exit = if config.allow_exit && config.entry.is_some() {
            Some(super::forwarding::Rules::exit(&config).map_err(|e| format!(
                "Cannot set up the exit on {}: {e}. Install iptables and give the node CAP_NET_ADMIN and write access to /proc/sys/net/ipv4/ip_forward.",
                config.tun_interface_name
            ))?)
        } else {
            None
        };

        let all = config.split_tcp == SplitTcp::All;
        let (turner, turns) = all.then(|| Turner::new(&config)).unzip();
        let local_interface: LocalInterfaceHandle = LocalInterfaceHandle::new(
            config.clone(),
            processors.clone(),
            flowstats_reporter.clone(),
            turner,
        );
        processors.connect_local_interface(local_interface.clone());

        #[cfg(feature = "python-extension")]
        if config.integration_test.enabled {
            let py_if = PythonInterfaceHandle::default();
            controller_interface
                .attach_python_interface(py_if.clone())
                .await;
            integration_test::spawn(config.clone(), controller_interface.clone(), py_if);
        }

        Ok(Conductor {
            config,
            #[cfg(target_os = "linux")]
            _exit: exit,
            local_interface,
            processors,
            reporter,
            flowstats: flowstats_reporter,
            links,
            turns,
            #[cfg(feature = "python-extension")]
            controller: controller_interface,
        })
    }

    pub async fn run(mut self) {
        let turns = self.turns.take();
        self.start(turns).await;

        // At this point, the conductor actor has finished normally
        info!("Nextmini is shutting down...");

        // handle the shutdown logic
        self.local_interface.shutdown().await;
    }

    /// Starts the server and, if needed, listens for incoming connections.
    async fn start(&self, turns: Option<Turns>) {
        info!(
            "Starting Nextmini node {} on {}:{}...",
            self.config.node_id, self.config.private_network_addr, self.config.private_network_port
        );

        // starts listening with either TCP or QUIC on published ports (private and/or public)
        let public_port = self.config.public_network_port.clone();
        let private_port = self.config.private_network_port.clone();
        let max_server_port = self.config.max_server_port;

        let quic = |port: &String| {
            let addr = format!("0.0.0.0:{port}");
            async move {
                QuicServer::new(
                    self.config.clone(),
                    self.processors.clone(),
                    self.reporter.clone(),
                )
                .start_listening(&addr)
                .await
            }
        };
        let flows = async {
            Flows {
                config: self.config.clone(),
                processors: self.processors.clone(),
                stats: self.flowstats.clone(),
                metrics: self.reporter.clone(),
                reader: turns.as_ref().map(|turns| turns.commands.clone()),
            }
            .listen(turns, self.links.as_ref().map(|(tunnel, _)| tunnel.clone()))
            .await
        };

        match self.config.protocol {
            Protocol::Tcp => {
                // uses TcpMaxServer to handle the connections for max operating mode and the SOCKS5
                // proxy. Port 0 says that no node needs it.
                let mut tcp_max_server = TcpMaxServer::new(self.processors.clone());

                // uses TcpServer to handle the connections for normal operating mode
                if public_port == private_port {
                    let mut tcp_server = TcpServer::new(
                        self.config.clone(),
                        self.processors.clone(),
                        self.reporter.clone(),
                    );

                    let tcp_max_server_addr = format!("{}:{}", "0.0.0.0", max_server_port);
                    let tcp_server_addr = format!("{}:{}", "0.0.0.0", public_port);

                    tokio::select! {
                        _ = tcp_max_server.start_listening(&tcp_max_server_addr), if max_server_port != 0 => {},
                        _ = tcp_server.start_listening(&tcp_server_addr) => {},
                    }
                } else {
                    let mut tcp_server_public = TcpServer::new(
                        self.config.clone(),
                        self.processors.clone(),
                        self.reporter.clone(),
                    );
                    let mut tcp_server_private = TcpServer::new(
                        self.config.clone(),
                        self.processors.clone(),
                        self.reporter.clone(),
                    );

                    let tcp_server_public_addr = format!("{}:{}", "0.0.0.0", public_port);
                    let tcp_server_private_addr = format!("{}:{}", "0.0.0.0", private_port);
                    let tcp_max_server_addr = format!("{}:{}", "0.0.0.0", max_server_port);

                    tokio::select! {
                                    _ = tcp_server_public.start_listening(&tcp_server_public_addr) => {},
                                    _ = tcp_server_private.start_listening(&tcp_server_private_addr) => {},
                                    _ = tcp_max_server.start_listening(&tcp_max_server_addr), if max_server_port != 0 => {},
                    }
                }
            }
            Protocol::Quic => {
                tokio::select! {
                    _ = quic(&public_port) => {},
                    _ = quic(&private_port), if public_port != private_port => {},
                    _ = flows, if max_server_port != 0 => {},
                }
            }
            Protocol::WireGuard => {
                if let Some((tunnel, _)) = &self.links {
                    // Lossless transfers and split TCP use QUIC connections beside the links.
                    let transfer_port = self.config.transfer_port.to_string();
                    tokio::select! {
                        _ = tunnel.closed() => {},
                        _ = quic(&transfer_port), if self.config.transfer_port != 0 => {},
                        _ = flows, if max_server_port != 0 => {},
                    }
                }
            }
        }
    }

    /// Returns a clone of the processor handle so external callers can attach additional interfaces.
    #[cfg(feature = "python-extension")]
    #[allow(dead_code)]
    pub fn processor_handle(&self) -> ProcessorHandle {
        // used by the optional `nextmini_py` extension to wire the in-process interface
        self.processors.clone()
    }

    /// Exposes the loaded `LocalConfig`, useful when bridging with language bindings.
    #[cfg(feature = "python-extension")]
    #[allow(dead_code)]
    pub fn local_config(&self) -> LocalConfig {
        // consumed by `nextmini_py` to mirror dataplane configuration inside Python
        self.config.clone()
    }

    /// Exposes a controller handle so bindings can emit DataplaneToController messages.
    #[cfg(feature = "python-extension")]
    #[allow(dead_code)]
    pub fn controller_handle(&self) -> ControllerInterfaceHandle {
        // consumed by `nextmini_py` to attach the Python interface and send messages upstream to the controller
        self.controller.clone()
    }
}
