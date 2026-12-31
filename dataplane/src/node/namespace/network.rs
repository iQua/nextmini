use std::fs;
use std::io::ErrorKind;
use std::process::Command;
use std::process::Stdio;
use std::{fmt, net::Ipv4Addr, str::FromStr, time::Instant};

use futures_util::TryStreamExt;
use rtnetlink::packet_route::link::{LinkAttribute, LinkMessage};
use rtnetlink::{
    AddressHandle, Handle, LinkBridge, LinkUnspec, LinkVeth, RouteMessageBuilder, new_connection,
};
use tokio::time::timeout;
use tokio::time::{Duration, sleep};
use tracing::{debug, error, info, warn};

#[derive(Debug)]
pub enum NetworkError {
    ConnectionError(rtnetlink::Error),
    OperationError(String),
    AddressParseError(std::net::AddrParseError),
    Other(std::io::Error),
}

impl fmt::Display for NetworkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            NetworkError::ConnectionError(e) => write!(f, "Connection error: {}.", e),
            NetworkError::OperationError(msg) => write!(f, "Operation error: {}.", msg),
            NetworkError::AddressParseError(e) => write!(f, "Address parse error: {}.", e),
            NetworkError::Other(e) => write!(f, "IO error: {}.", e),
        }
    }
}

impl std::error::Error for NetworkError {}

fn cannot_run(program: &str) -> impl Fn(std::io::Error) -> NetworkError {
    move |e| NetworkError::OperationError(format!("Cannot run {program}: {e}"))
}

// Implementing From<T> for NetworkError allows you to use '?' in functions that return Result<T, NetworkError>
impl From<rtnetlink::Error> for NetworkError {
    fn from(err: rtnetlink::Error) -> Self {
        NetworkError::ConnectionError(err)
    }
}

impl From<std::net::AddrParseError> for NetworkError {
    fn from(err: std::net::AddrParseError) -> Self {
        NetworkError::AddressParseError(err)
    }
}

impl From<std::io::Error> for NetworkError {
    fn from(err: std::io::Error) -> Self {
        NetworkError::Other(err)
    }
}

async fn new_connection_with_timeout(
    attempts: u32,
    timeout_ms: u64,
    backoff_ms: u64,
) -> Result<Handle, NetworkError> {
    for attempt in 1..=attempts {
        let start = Instant::now();

        match timeout(Duration::from_millis(timeout_ms), async {
            new_connection()
        })
        .await
        {
            Ok(Ok((conn, handle, _))) => {
                tokio::spawn(conn);
                let elapsed = start.elapsed().as_millis();
                info!(
                    "Child netlink connection established in {} ms (attempt {} out of {}).",
                    elapsed, attempt, attempts
                );

                return Ok(handle);
            }
            Ok(Err(e)) => {
                error!(
                    "Child netlink new_connection failed (attempt {} out of {}): {}",
                    attempt, attempts, e
                );
            }
            Err(_) => {
                error!(
                    "Child netlink new_connection timed out after {} ms (attempt {} out of {}).",
                    timeout_ms, attempt, attempts
                );
            }
        }

        if attempt < attempts {
            sleep(Duration::from_millis(backoff_ms)).await;
        }
    }

    Err(NetworkError::OperationError(
        "Failed to establish child netlink connection after retries.".to_string(),
    ))
}

// A successful exclusive add establishes ownership. Keep the name even if the
// following lookup fails, so that partial setup also has a cleanup path.
struct OwnedLink {
    name: String,
    index: Option<u32>,
}

pub(super) struct RunNetwork {
    handle: Handle,
    tag: String,
    group: u32,
    links: Vec<OwnedLink>,
    delete_rules: Vec<Vec<String>>,
    forwarding_lock: Option<fs::File>,
    restore_forwarding: bool,
}

impl RunNetwork {
    pub(super) fn new(launcher: nix::unistd::Pid) -> Result<Self, NetworkError> {
        let (connection, handle, _) = new_connection()?;
        tokio::spawn(connection);
        Ok(Self {
            handle,
            tag: format!("nextmini:{launcher}"),
            group: rand::random_range(1..=i32::MAX as u32),
            links: Vec::new(),
            delete_rules: Vec::new(),
            forwarding_lock: None,
            restore_forwarding: false,
        })
    }

    async fn add_link(
        &mut self,
        name: &str,
        mut message: LinkMessage,
    ) -> Result<u32, NetworkError> {
        // RTM_NEWLINK uses CREATE | EXCL. Never adopt or retry over a namesake.
        // Linux applies the group during creation but can ignore IFLA_IFALIAS.
        message.attributes.push(LinkAttribute::Group(self.group));
        self.handle
            .link()
            .add(message)
            .execute()
            .await
            .map_err(|e| {
                NetworkError::OperationError(format!("Could not create link '{name}': {e}"))
            })?;
        self.links.push(OwnedLink {
            name: name.into(),
            index: None,
        });
        let link = self
            .handle
            .link()
            .get()
            .match_name(name)
            .execute()
            .try_next()
            .await?
            .ok_or_else(|| NetworkError::OperationError(format!("Missing new link '{name}'")))?;
        if !self.owns(&link) {
            return Err(NetworkError::OperationError(format!(
                "Link '{name}' changed during setup"
            )));
        }
        let index = link.header.index;
        self.links.last_mut().unwrap().index = Some(index);
        self.handle
            .link()
            .set(LinkUnspec::new_with_index(index).alias(&self.tag).build())
            .execute()
            .await?;
        Ok(index)
    }

    fn owns(&self, link: &LinkMessage) -> bool {
        link.attributes
            .iter()
            .any(|attr| matches!(attr, LinkAttribute::Group(id) if *id == self.group))
    }

    pub(super) async fn create_bridge(
        &mut self,
        name: &str,
        ip: Ipv4Addr,
        subnet: u8,
    ) -> Result<u32, NetworkError> {
        let bridge = LinkBridge::new(name).build();
        let index = self.add_link(name, bridge).await?;
        self.handle
            .address()
            .add(index, ip.into(), subnet)
            .execute()
            .await?;
        // Pin a local unicast MAC so adding ports keeps existing ARP entries valid.
        let mut mac = vec![0x02, 0x00];
        mac.extend(index.to_be_bytes());
        let bridge = LinkUnspec::new_with_index(index).address(mac).up().build();
        self.handle.link().set(bridge).execute().await?;
        Ok(index)
    }

    // A full bridge can be retried on the next shard. A name clash is fatal.
    pub(super) async fn create_veth(
        &mut self,
        bridge: u32,
        name: &str,
        peer: &str,
    ) -> Result<Option<(u32, u32)>, NetworkError> {
        let pair = LinkVeth::new(name, peer).build();
        let index = self.add_link(name, pair).await?;
        let peer_index = self
            .handle
            .link()
            .get()
            .match_name(peer)
            .execute()
            .try_next()
            .await?
            .ok_or_else(|| NetworkError::OperationError(format!("Missing veth peer '{peer}'")))?
            .header
            .index;
        let result = self
            .handle
            .link()
            .set(LinkUnspec::new_with_index(index).controller(bridge).build())
            .execute()
            .await;
        if let Err(rtnetlink::Error::NetlinkError(ref e)) = result
            && e.to_io().raw_os_error() == Some(nix::libc::EXFULL)
        {
            self.remove_link(self.links.last().unwrap()).await?;
            self.links.pop();
            return Ok(None);
        }
        result?;
        Ok(Some((index, peer_index)))
    }

    pub(super) async fn join_veth_to_ns(&self, index: u32, pid: u32) -> Result<(), NetworkError> {
        self.handle
            .link()
            .set(LinkUnspec::new_with_index(index).setns_by_pid(pid).build())
            .execute()
            .await?;
        Ok(())
    }

    pub(super) async fn bring_up(&self, index: u32) -> Result<(), NetworkError> {
        self.handle
            .link()
            .set(LinkUnspec::new_with_index(index).up().build())
            .execute()
            .await?;
        Ok(())
    }

    async fn remove_link(&self, link: &OwnedLink) -> Result<(), NetworkError> {
        let request = self.handle.link().get();
        let request = match link.index {
            Some(index) => request.match_index(index),
            None => request.match_name(&link.name),
        };
        // The kernel normally removes a veth when its peer's namespace exits.
        match request.execute().try_next().await {
            Ok(Some(current)) if self.owns(&current) => {
                let delete = self.handle.link().del(current.header.index);
                match delete.execute().await {
                    // It vanished with its namespace after the lookup.
                    Err(rtnetlink::Error::NetlinkError(e))
                        if e.to_io().raw_os_error() == Some(nix::libc::ENODEV) => {}
                    result => result?,
                }
            }
            Ok(_) => {}
            Err(rtnetlink::Error::NetlinkError(e))
                if e.to_io().raw_os_error() == Some(nix::libc::ENODEV) => {}
            Err(e) => return Err(e.into()),
        }
        Ok(())
    }

    pub(super) fn enable_forwarding(&mut self) -> Result<(), NetworkError> {
        const PATH: &str = "/proc/sys/net/ipv4/ip_forward";
        // A second opt-in run must not depend on a setting we will undo on exit.
        let lock = fs::File::open(PATH)?;
        lock.try_lock()
            .map_err(|e| NetworkError::OperationError(format!("Cannot reserve {PATH}: {e}")))?;
        self.forwarding_lock = Some(lock);
        if fs::read_to_string(PATH)?.trim() == "0" {
            fs::write(PATH, "1")?;
            self.restore_forwarding = true;
        }
        Ok(())
    }

    fn add_rule(&mut self, table: &str, chain: &str, args: &[&str]) -> Result<(), NetworkError> {
        let status = Command::new("iptables")
            .args(["-w", "2", "-t", table, "-C", chain])
            .args(args)
            .stderr(Stdio::null())
            .status()
            .map_err(cannot_run("iptables"))?;
        if status.success() {
            return Ok(());
        }
        let action = if table == "nat" { "-A" } else { "-I" };
        let mut rule = vec![
            "-w",
            "2",
            "-t",
            table,
            action,
            chain,
            "-m",
            "comment",
            "--comment",
            &self.tag,
        ];
        rule.extend_from_slice(args);
        if status.code() != Some(1) || !Command::new("iptables").args(&rule).status()?.success() {
            return Err(NetworkError::OperationError(format!(
                "Could not install {table} {chain} rule"
            )));
        }
        rule[4] = "-D";
        self.delete_rules
            .push(rule.into_iter().map(String::from).collect());
        Ok(())
    }

    pub(super) fn add_forward_rules(
        &mut self,
        bridge: &str,
        outbound: Option<&str>,
    ) -> Result<(), NetworkError> {
        self.add_rule(
            "filter",
            "FORWARD",
            &["-i", bridge, "-o", bridge, "-j", "ACCEPT"],
        )?;
        let Some(outbound) = outbound else {
            warn!(
                bridge,
                "No default IPv4 route, forwarding only between the nodes"
            );
            return Ok(());
        };
        self.add_rule(
            "filter",
            "FORWARD",
            &["-i", bridge, "-o", outbound, "-j", "ACCEPT"],
        )?;
        self.add_rule(
            "filter",
            "FORWARD",
            &[
                "-i",
                outbound,
                "-o",
                bridge,
                "-m",
                "state",
                "--state",
                "RELATED,ESTABLISHED",
                "-j",
                "ACCEPT",
            ],
        )
    }

    // The run's links share a group, so one rule covers every pair of its bridges.
    pub(super) fn add_bridge_forward_rule(&mut self) -> Result<(), NetworkError> {
        let group = self.group.to_string();
        self.add_rule(
            "filter",
            "FORWARD",
            &[
                "-m",
                "devgroup",
                "--src-group",
                &group,
                "--dst-group",
                &group,
                "-j",
                "ACCEPT",
            ],
        )
    }

    pub(super) fn add_nat(&mut self, cidr: &str, outbound: &str) -> Result<(), NetworkError> {
        self.add_rule(
            "nat",
            "POSTROUTING",
            &["-s", cidr, "-o", outbound, "-j", "MASQUERADE"],
        )
    }

    pub(super) async fn cleanup(&self) {
        for rule in self.delete_rules.iter().rev() {
            if !Command::new("iptables")
                .args(rule)
                .status()
                .is_ok_and(|s| s.success())
            {
                error!(?rule, "Failed to remove namespace rule");
            }
        }
        if self.restore_forwarding
            && let Err(e) = fs::write("/proc/sys/net/ipv4/ip_forward", "0")
        {
            error!("Failed to restore IPv4 forwarding: {e}");
        }
        for link in self.links.iter().rev() {
            if let Err(e) = self.remove_link(link).await {
                error!("Failed to remove namespace link '{}': {e}", link.name);
            }
        }
    }
}

pub(super) fn outbound_interface() -> Result<Option<String>, NetworkError> {
    let output = Command::new("ip")
        .args(["-4", "route", "show", "default"])
        .output()
        .map_err(cannot_run("ip"))?;
    if !output.status.success() {
        return Err(NetworkError::OperationError(
            "Could not query the default IPv4 route".into(),
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout)
        .split_whitespace()
        .skip_while(|word| *word != "dev")
        .nth(1)
        .map(str::to_owned))
}

impl RunNetwork {
    pub(super) async fn wait_for_veth_carrier(
        &self,
        veth_idx: u32,
        max_retries: u32,
        retry_interval_ms: u64,
    ) -> Result<(), NetworkError> {
        let handle = &self.handle;

        info!(
            "Waiting for veth interface {} to establish carrier.",
            veth_idx
        );

        for attempt in 1..=max_retries {
            match handle
                .link()
                .get()
                .match_index(veth_idx)
                .execute()
                .try_next()
                .await
            {
                Ok(Some(link)) => {
                    // Checks if the link has carrier
                    // In rtnetlink, we can check the operstate or flags
                    // IFF_LOWER_UP (0x10000) indicates carrier is present
                    let has_carrier = (link.header.flags.bits() & 0x10000) != 0;

                    if has_carrier {
                        info!(
                            "Veth interface {} established carrier after {} attempts.",
                            veth_idx, attempt
                        );
                        return Ok(());
                    }

                    // logs progress in the rare cases where more than 10 attempts were tried
                    if attempt % 10 == 0 {
                        info!(
                            "Waiting for veth {} carrier (attempt {} out of {}).",
                            veth_idx, attempt, max_retries
                        );
                    }
                }
                Ok(None) => {
                    return Err(NetworkError::OperationError(format!(
                        "Veth interface {} not found.",
                        veth_idx
                    )));
                }
                Err(e) => {
                    error!("Error checking veth {} carrier: {}.", veth_idx, e);
                }
            }

            sleep(Duration::from_millis(retry_interval_ms)).await;
        }

        Err(NetworkError::OperationError(format!(
            "Veth interface {} failed to establish carrier after {} attempts ({} seconds).",
            veth_idx,
            max_retries,
            (max_retries as u64 * retry_interval_ms) / 1000
        )))
    }
}

pub async fn setup_veth_peer(veth_idx: u32, ns_ip: &str, subnet: u8) -> Result<(), NetworkError> {
    let handle = new_connection_with_timeout(3, 1500, 200).await?;

    // sets veth peer address
    let veth_2_addr = std::net::IpAddr::V4(Ipv4Addr::from_str(ns_ip)?);

    // retry for a bounded amount of time; a permanent failure should not spin forever
    const ADDR_ADD_MAX_RETRIES: u32 = 1000;
    const ADDR_ADD_RETRY_DELAY_MS: u64 = 20;

    for attempt in 1..=ADDR_ADD_MAX_RETRIES {
        match AddressHandle::new(handle.clone())
            .add(veth_idx, veth_2_addr, subnet)
            .execute()
            .await
        {
            Ok(_) => break,
            Err(rtnetlink::Error::NetlinkError(msg))
                if msg.to_io().kind() == ErrorKind::AlreadyExists =>
            {
                // The address is already configured; treat as success.
                break;
            }
            Err(e) => {
                if attempt == ADDR_ADD_MAX_RETRIES {
                    return Err(NetworkError::OperationError(format!(
                        "Failed to add address {} on ifindex {} after {} attempts: {}.",
                        ns_ip, veth_idx, ADDR_ADD_MAX_RETRIES, e
                    )));
                }

                // Expected while the parent has not yet moved the interface into this namespace.
                debug!(
                    "Failed to add address {} on ifindex {} (attempt {} of {}): {}. Retrying in {} ms...",
                    ns_ip, veth_idx, attempt, ADDR_ADD_MAX_RETRIES, e, ADDR_ADD_RETRY_DELAY_MS
                );
                sleep(Duration::from_millis(ADDR_ADD_RETRY_DELAY_MS)).await;
            }
        }
    }

    // brings up the veth peer interface
    handle
        .link()
        .set(LinkUnspec::new_with_index(veth_idx).up().build())
        .execute()
        .await
        .map_err(|e| {
            NetworkError::OperationError(format!(
                "Set veth with idx {} to up failed: {}.",
                veth_idx, e
            ))
        })?;

    // adds a small delay to ensure the link state propagates properly
    sleep(Duration::from_millis(10)).await;

    // sets lo interface to up
    let lo_idx = handle
        .link()
        .get()
        .match_name("lo".to_string())
        .execute()
        .try_next()
        .await?
        .ok_or_else(|| NetworkError::OperationError("Failed to get lo index.".to_string()))?
        .header
        .index;

    handle
        .link()
        .set(LinkUnspec::new_with_index(lo_idx).up().build())
        .execute()
        .await
        .map_err(|e| {
            NetworkError::OperationError(format!(
                "Set lo interface with idx {} to up failed: {}.",
                lo_idx, e
            ))
        })?;

    Ok(())
}

/// Add a default route (0.0.0.0/0) via the specified gateway on the given interface index
/// inside the current network namespace. This enables outbound connectivity from the namespace
/// to networks reachable through the host bridge and beyond.
pub async fn add_default_route(veth_idx: u32, gateway_ip: &str) -> Result<(), NetworkError> {
    let handle = new_connection_with_timeout(3, 1500, 200).await?;

    let gateway = Ipv4Addr::from_str(gateway_ip)?;

    // Builds RouteMessage using the builder API from rtnetlink v0.18.
    let msg = RouteMessageBuilder::<Ipv4Addr>::new()
        .destination_prefix(Ipv4Addr::new(0, 0, 0, 0), 0)
        .gateway(gateway)
        .output_interface(veth_idx)
        .build();

    // Uses replace() to avoid errors if a default route already exists.
    match handle.route().add(msg).replace().execute().await {
        Ok(_) => {
            info!(
                "Installed default route via {} on ifindex {} inside namespace.",
                gateway_ip, veth_idx
            );
            Ok(())
        }
        Err(e) => {
            error!(
                "Failed to add default route via {} on ifindex {}: {}.",
                gateway_ip, veth_idx, e
            );
            Err(NetworkError::OperationError(format!(
                "Add default route failed: {}.",
                e
            )))
        }
    }
}
