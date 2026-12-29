/// The conductor actor is a 'mastermind' who is reponsible for overseeing the entire operation of
/// the dataplane node, including the controller interface actor, the processors actor, and the local
/// interface actor. Optionally, from the Python interface, it also manages the controller interface actor
/// and the lossless session manager actor.
use tracing::info;

use nextmini_messages::Protocol;

use crate::node::config::LocalConfig;
use crate::node::controller::flowstats::FlowStatsReporterHandle;
use crate::node::controller::interface::ControllerInterfaceHandle;
use crate::node::controller::reporter::ControllerReporterHandle;
#[cfg(feature = "python-extension")]
use crate::node::integration_test;
use crate::node::local::interface::LocalInterfaceHandle;
use crate::node::network::flow_stream::Flows;
use crate::node::network::quic::QuicServer;
use crate::node::network::tcp::TcpServer;
use crate::node::network::tcp_max::TcpMaxServer;
use crate::node::network::udp::UdpServer;
use crate::node::processor::ProcessorHandle;
#[cfg(feature = "python-extension")]
use crate::node::python::interface::PythonInterfaceHandle;
#[cfg(feature = "python-extension")]
use crate::node::session::api::LosslessRuntimeHandle;

pub struct Conductor {
    config: LocalConfig,

    /// the local interface readers and writers
    local_interface: LocalInterfaceHandle,

    /// the processors
    processors: ProcessorHandle,

    /// the reporter that allows the dataplane node to communicate with the controller
    reporter: ControllerReporterHandle,
    flowstats: FlowStatsReporterHandle,

    /// the controller interface for sending messages upstream to the controller
    #[cfg(feature = "python-extension")]
    controller: ControllerInterfaceHandle,

    /// the lossless session runtime
    #[cfg(feature = "python-extension")]
    lossless_runtime: LosslessRuntimeHandle,
}

impl Drop for Conductor {
    fn drop(&mut self) {
        // Readers hold processor handles, so dropping our own handle cannot signal shutdown.
        if let Some(homes) = self.processors.homes() {
            homes.send_replace(None);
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
            Ok::<_, String>(())
        });
        tokio::select! {
            result = &mut task => result?.map_err(|e| format!("Failed to start Nextmini: {e}"))?,
            signal = interrupt => {
                signal?;
                info!(node_id, "Received Ctrl+C, stopping Nextmini");
                task.abort();
            }
        }
        Ok(())
    }

    pub async fn new(config: LocalConfig) -> Result<Self, String> {
        // connects the processors with its downstream local interface writers to send packets out
        let (controller_interface, lossless_runtime, reporter, flowstats_reporter) =
            ControllerInterfaceHandle::new(config.clone()).await?;

        #[cfg(not(feature = "python-extension"))]
        let _ = lossless_runtime;
        let config = controller_interface.config.clone();
        let processors = controller_interface.processors.clone();

        let local_interface: LocalInterfaceHandle = LocalInterfaceHandle::new(
            config.clone(),
            processors.clone(),
            flowstats_reporter.clone(),
        );
        processors.connect_local_interface(local_interface.clone());

        #[cfg(feature = "python-extension")]
        if config.integration_test.enabled {
            let py_if =
                PythonInterfaceHandle::new(config.channel_capacity, config.channel_backpressure);
            processors.connect_python_interface(py_if.clone());
            controller_interface
                .attach_python_interface(py_if.clone())
                .await;
            integration_test::spawn(
                config.clone(),
                controller_interface.clone(),
                lossless_runtime.clone(),
                py_if,
            );
        }

        Ok(Conductor {
            config,
            local_interface,
            processors,
            reporter,
            flowstats: flowstats_reporter,
            #[cfg(feature = "python-extension")]
            controller: controller_interface,
            #[cfg(feature = "python-extension")]
            lossless_runtime,
        })
    }

    pub async fn run(&self) {
        self.start().await;

        // At this point, the conductor actor has finished normally
        info!("Nextmini is shutting down...");

        // handle the shutdown logic
        self.local_interface.shutdown().await;
    }

    /// Starts the server and, if needed, listens for incoming connections.
    pub async fn start(&self) {
        info!(
            "Starting Nextmini node {} on {}:{}...",
            self.config.node_id, self.config.private_network_addr, self.config.private_network_port
        );

        // starts listening with either TCP or QUIC on published ports (private and/or public)
        let public_port = self.config.public_network_port.clone();
        let private_port = self.config.private_network_port.clone();
        let max_server_port = self.config.max_server_port;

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
                let links = |port| async move {
                    QuicServer::new(
                        self.config.clone(),
                        self.processors.clone(),
                        self.reporter.clone(),
                    )
                    .start_listening(&format!("0.0.0.0:{port}"))
                    .await
                };
                let flows = async {
                    Flows {
                        config: self.config.clone(),
                        processors: self.processors.clone(),
                        stats: self.flowstats.clone(),
                        metrics: self.reporter.clone(),
                    }
                    .listen()
                    .await
                };
                tokio::select! {
                    _ = links(public_port) => {},
                    _ = links(private_port), if public_port != private_port => {},
                    _ = flows, if max_server_port != 0 => {},
                }
            }
            Protocol::Udp => {
                if public_port == private_port {
                    let mut udp_server = UdpServer::new(
                        self.config.clone(),
                        self.processors.clone(),
                        self.reporter.clone(),
                    );

                    let udp_addr = format!("{}:{}", "0.0.0.0", public_port);
                    udp_server.start_listening(&udp_addr).await;
                } else {
                    let mut udp_server_public = UdpServer::new(
                        self.config.clone(),
                        self.processors.clone(),
                        self.reporter.clone(),
                    );
                    let mut udp_server_private = UdpServer::new(
                        self.config.clone(),
                        self.processors.clone(),
                        self.reporter.clone(),
                    );

                    let public_addr = format!("{}:{}", "0.0.0.0", public_port);
                    let private_addr = format!("{}:{}", "0.0.0.0", private_port);

                    tokio::select! {
                        _ = udp_server_public.start_listening(&public_addr) => {},
                        _ = udp_server_private.start_listening(&private_addr) => {},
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

    /// Returns a clone of the lossless runtime handle for language bindings.
    #[cfg(feature = "python-extension")]
    #[allow(dead_code)]
    pub fn lossless_runtime_handle(&self) -> LosslessRuntimeHandle {
        // used by the optional `nextmini_py` extension to manage lossless sessions
        self.lossless_runtime.clone()
    }
}
