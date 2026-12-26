pub mod client;
pub mod device;
pub mod server;
pub mod state;

use smoltcp::iface::{Config, Interface, SocketHandle, SocketSet};
use smoltcp::socket::tcp;
use smoltcp::time::Instant;
use smoltcp::wire::{HardwareAddress, IpAddress, IpCidr};
use tokio::sync::mpsc;

use self::device::VirtualDevice;
use crate::node::NodeIdExt;
use crate::node::packet::Packet;

const SOCKET_BUFFER_SIZE: usize = 1048576;
pub const INVALID_FLOW_ID: u128 = u128::MAX;

/// Reserved flow ID for link probe packets.
/// Corresponds to src=127.0.0.1, dst=127.0.0.2, ports=0.
pub const PROBE_FLOW_ID: u128 = 0x7F00_0001_7F00_0002_0000_0000_0000_0000;

/// A type for sending packets to destinations in user-space TCP flows.
pub type UserSpaceSender = mpsc::Sender<Packet>;

fn tcp_endpoint(
    device: &mut VirtualDevice,
    now: Instant,
) -> (Interface, SocketSet<'static>, SocketHandle) {
    let config = &device.config;
    let ip = config
        .node_id
        .ip_addr(config.user_space_base_addr, config.local_netmask);
    let mut iface = Interface::new(Config::new(HardwareAddress::Ip), device, now);
    iface.update_ip_addrs(|addrs| {
        addrs.push(IpCidr::new(IpAddress::from(ip), 24)).unwrap();
    });

    let mut sockets = SocketSet::new(vec![]);
    let rx = tcp::SocketBuffer::new(vec![0; SOCKET_BUFFER_SIZE]);
    let tx = tcp::SocketBuffer::new(vec![0; SOCKET_BUFFER_SIZE]);
    let handle = sockets.add(tcp::Socket::new(rx, tx));
    (iface, sockets, handle)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node::config::LocalConfig;
    use crate::node::processor::{ProcessorHandle, ProcessorPacket};

    fn device(
        node_id: usize,
    ) -> (
        VirtualDevice,
        mpsc::Sender<Packet>,
        mpsc::Receiver<ProcessorPacket>,
    ) {
        let config = LocalConfig {
            node_id,
            num_packet_processors: 1,
            ..Default::default()
        };
        let (input, receiver) = mpsc::channel(config.channel_capacity);
        let (sender, output) = ProcessorHandle::new_sequential_stub_for_test(config.clone());
        (
            VirtualDevice {
                config,
                receiver,
                sender,
            },
            input,
            output,
        )
    }

    #[test]
    fn tcp_recovers_two_losses_in_one_window_before_retransmission_timeout() {
        let (mut client, to_client, mut from_client) = device(1);
        let (mut server, to_server, mut from_server) = device(2);
        let (mut client_iface, mut client_sockets, tx) = tcp_endpoint(&mut client, Instant::ZERO);
        let (mut server_iface, mut server_sockets, rx) = tcp_endpoint(&mut server, Instant::ZERO);

        let port = server.config.user_space_server_port;
        server_sockets
            .get_mut::<tcp::Socket>(rx)
            .listen(port)
            .unwrap();
        client_sockets
            .get_mut::<tcp::Socket>(tx)
            .connect(
                client_iface.context(),
                (server_iface.ipv4_addr().unwrap(), port),
                client.config.user_space_client_port,
            )
            .unwrap();

        // Leave enough data after the two holes to trigger duplicate ACKs.
        let payload = [0xAA; 16 * 1024];
        let mut sent = false;
        let mut dropped = Vec::new();
        // Use smoltcp's clock. The minimum retransmission timeout is one second.
        for ms in 0..100 {
            let now = Instant::from_millis(ms);
            client_iface.poll(now, &mut client, &mut client_sockets);
            let socket = client_sockets.get_mut::<tcp::Socket>(tx);
            if !sent && socket.can_send() {
                assert_eq!(socket.send_slice(&payload).unwrap(), payload.len());
                sent = true;
            }
            while let Ok(ProcessorPacket::ProcessPacket(packet)) = from_client.try_recv() {
                if packet.is_tcp_data() && dropped.len() < 2 {
                    dropped.push((ms, packet.seq_num()));
                    continue;
                }
                to_server.try_send(packet).unwrap();
            }

            server_iface.poll(now, &mut server, &mut server_sockets);
            while let Ok(ProcessorPacket::ProcessPacket(packet)) = from_server.try_recv() {
                to_client.try_send(packet).unwrap();
            }
            if server_sockets.get::<tcp::Socket>(rx).recv_queue() == payload.len() {
                break;
            }
        }

        assert_eq!(dropped.len(), 2);
        assert_eq!(dropped[0].0, dropped[1].0, "losses must precede any ACK");
        assert_ne!(dropped[0].1, dropped[1].1, "must lose distinct segments");
        let received = server_sockets.get::<tcp::Socket>(rx).recv_queue();
        assert_eq!(received, payload.len(), "TCP did not recover within 100 ms");
    }
}
