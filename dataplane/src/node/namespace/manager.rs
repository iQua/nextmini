use std::collections::HashMap;
use std::error::Error;
use std::ffi::OsString;
use std::fs;
use std::io::{self, Read, Write};
use std::net::Ipv4Addr;
use std::num::NonZeroUsize;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::os::unix::net::UnixStream;
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::Command;
use std::ptr::NonNull;
use std::time::Duration;

use nix::errno::Errno;
use nix::libc;
use nix::sched::*;
use nix::sys::mman::{MapFlags, ProtFlags, mmap_anonymous, munmap};
use nix::sys::prctl;
use nix::sys::signal::{SigSet, Signal, kill, killpg};
use nix::sys::signalfd::{SfdFlags, SignalFd};
use nix::sys::wait::{WaitPidFlag, WaitStatus, waitpid};
use nix::unistd;
use nix::unistd::{ForkResult, Pid};
use tokio::io::unix::AsyncFd;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::runtime;
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep, sleep_until, timeout, timeout_at};
use tracing::{error, info, warn};
use url::Url;

use crate::node::conductor::Conductor;
use crate::node::config::{LocalConfig, NamespaceProgram};
use crate::node::namespace::network::{
    RunNetwork, add_default_route, outbound_interface, setup_veth_peer,
};

const STACK_SIZE: usize = 1024 * 1024;

// Linux bridge ports are capped (often 1024). Shard namespace nodes across multiple bridges to allow
// large experiments (e.g., 10,000 nodes).
const BRIDGE_SHARD_SUBNET: u8 = 22; // 1024 addresses per bridge subnet
const BRIDGE_NODE_OFFSET: u32 = 2; // reserve: network (.0), gateway (.1)

fn bridge_name_for_shard(base: &str, shard: usize) -> String {
    if shard == 0 {
        return base.to_string();
    }

    let prefix = base.trim_end_matches(|c: char| c.is_ascii_digit());
    if prefix.is_empty() || prefix == base {
        format!("{base}{shard}")
    } else {
        format!("{prefix}{shard}")
    }
}

struct MmapStack {
    ptr: NonNull<std::ffi::c_void>,
    len: usize,
}

impl MmapStack {
    fn new(len: usize) -> nix::Result<Self> {
        let length = NonZeroUsize::new(len).ok_or(nix::errno::Errno::EINVAL)?;
        let ptr = unsafe {
            mmap_anonymous(
                None,
                length,
                ProtFlags::PROT_READ | ProtFlags::PROT_WRITE,
                MapFlags::MAP_PRIVATE,
            )?
        };

        Ok(Self { ptr, len })
    }

    fn as_mut_slice(&mut self) -> &mut [u8] {
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr() as *mut u8, self.len) }
    }
}

impl Drop for MmapStack {
    fn drop(&mut self) {
        let _ = unsafe { munmap(self.ptr, self.len) };
    }
}

/// Generates a random suffix for hostname uniqueness.
fn random_suffix(len: usize) -> String {
    const CHARSET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZ\
                             abcdefghijklmnopqrstuvwxyz\
                             0123456789";
    (0..len)
        .map(|_| {
            let idx = rand::random_range(0..CHARSET.len());
            CHARSET[idx] as char
        })
        .collect()
}

struct Program {
    args: Vec<OsString>,
    template: toml::Table,
    directory: PathBuf,
}

impl Program {
    fn exec(&self, config: LocalConfig) -> Result<(), Box<dyn Error>> {
        let node = config.node_id;
        let mut table = self.template.clone();
        table.insert("node_id".into(), i64::try_from(node)?.into());
        table.insert("n_nodes".into(), 1.into());
        table.insert("subnet".into(), config.subnet.into());
        table.insert(
            "private_network_addr".into(),
            config.private_network_addr.into(),
        );
        table.insert(
            "public_network_addr".into(),
            config.public_network_addr.into(),
        );
        table.insert("controller_addr".into(), config.controller_addr.into());
        let path = self.directory.join(format!("{node}.toml"));
        fs::File::options()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)?
            .write_all(toml::to_string(&table)?.as_bytes())?;

        let (program, args) = self.args.split_first().ok_or("Missing namespace program")?;
        SigSet::empty().thread_set_mask()?;
        let error = Command::new(program)
            .args(args)
            .env("NEXTMINI_CONFIG", path)
            .env("NEXTMINI_NODE_ID", node.to_string())
            .exec();
        Err(format!("Failed to execute {program:?} for node {node}: {error}").into())
    }
}

pub struct NamespaceManager {
    config: LocalConfig,
    program: Option<Program>,
}

impl NamespaceManager {
    pub fn new(config: LocalConfig, program: Option<NamespaceProgram>) -> Self {
        let program = program.map(|(args, template)| Program {
            args,
            template,
            directory: std::env::temp_dir().join(format!("nextmini-{}", random_suffix(12))),
        });
        Self { config, program }
    }

    fn namespace_subnet_cidr(&self) -> Option<String> {
        let Ok(bridge_ip) = self.config.bridge_ip.parse::<Ipv4Addr>() else {
            error!(
                "Invalid bridge_ip '{}' for namespace configuration.",
                self.config.bridge_ip
            );
            return None;
        };

        if self.config.subnet > 32 {
            error!(
                "Invalid subnet '{}' for namespace configuration (must be <= 32).",
                self.config.subnet
            );
            return None;
        }

        let ip_u32 = u32::from(bridge_ip);
        let mask = if self.config.subnet == 0 {
            0
        } else {
            (!0u32) << (32 - self.config.subnet)
        };
        let network = Ipv4Addr::from(ip_u32 & mask);

        Some(format!("{}/{}", network, self.config.subnet))
    }

    pub fn spawn_all_nodes(&mut self) {
        if let Err(e) = self.launch() {
            error!("Namespace manager failed: {e}");
            std::process::exit(1);
        }
    }

    // SIGKILL cannot run a handler. Keep the user-facing PID as a small launcher
    // and let its child own the network until teardown, even if the launcher dies.
    fn launch(&self) -> Result<(), Box<dyn Error>> {
        let launcher = unistd::getpid();
        let mut signals = SigSet::empty();
        signals.add(Signal::SIGINT);
        signals.add(Signal::SIGTERM);
        // Blocking an ignored SIGHUP would make sigwait receive it even under nohup.
        let mut action = std::mem::MaybeUninit::uninit();
        // SAFETY: a null new action only queries the disposition. Success initializes action.
        let hup = unsafe {
            Errno::result(libc::sigaction(
                libc::SIGHUP,
                std::ptr::null(),
                action.as_mut_ptr(),
            ))?;
            action.assume_init()
        };
        if hup.sa_sigaction != libc::SIG_IGN {
            signals.add(Signal::SIGHUP);
        }
        signals.add(Signal::SIGCHLD);
        signals.thread_block()?;

        // SAFETY: namespace mode runs before main has started any runtime or threads.
        match unsafe { unistd::fork()? } {
            ForkResult::Parent { child } => loop {
                match signals.wait()? {
                    Signal::SIGCHLD => match waitpid(child, Some(WaitPidFlag::WNOHANG))? {
                        WaitStatus::Exited(_, 0) => return Ok(()),
                        WaitStatus::Exited(..) | WaitStatus::Signaled(..) => {
                            return Err("namespace supervisor exited unsuccessfully".into());
                        }
                        _ => continue,
                    },
                    signal => {
                        // An unreaped child PID cannot be recycled.
                        if let Err(e) = kill(child, signal)
                            && e != Errno::ESRCH
                        {
                            return Err(e.into());
                        }
                    }
                }
            },
            ForkResult::Child => {
                prctl::set_pdeathsig(Signal::SIGTERM)?;
                if unistd::getppid() != launcher {
                    return Ok(());
                }
                signals.remove(Signal::SIGCHLD);
                self.supervise(launcher, signals)
            }
        }
    }

    fn supervise(&self, launcher: Pid, signals: SigSet) -> Result<(), Box<dyn Error>> {
        let rt = runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let (shutdown, mut network) = {
            let _guard = rt.enter();
            (signal_fd(signals)?, RunNetwork::new(launcher)?)
        };
        // Only the supervisor owns the configs, so killing the launcher still cleans them up.
        if let Some(program) = &self.program {
            fs::DirBuilder::new()
                .mode(0o700)
                .create(&program.directory)?;
        }
        let mut children = Children {
            nodes: HashMap::new(),
            group_cleanup: self.program.as_ref().map(|_| JoinSet::new()),
            failed: false,
        };
        let result = self.spawn_nodes(&rt, launcher, &shutdown, &mut network, &mut children);
        rt.block_on(async {
            stop_children(children).await;
            network.cleanup().await;
        });
        if let Some(program) = &self.program
            && let Err(e) = fs::remove_dir_all(&program.directory)
        {
            error!(path = ?program.directory, "Failed to remove namespace configs: {e}");
        }
        result
    }

    fn spawn_nodes(
        &self,
        rt: &runtime::Runtime,
        launcher: Pid,
        shutdown: &AsyncFd<SignalFd>,
        network: &mut RunNetwork,
        children: &mut Children,
    ) -> Result<(), Box<dyn Error>> {
        const SHARD_SIZE: u32 = 1 << (32 - BRIDGE_SHARD_SUBNET);
        const MAX_NODES: u32 = SHARD_SIZE - BRIDGE_NODE_OFFSET - 2;
        let gateway = u32::from(self.config.bridge_ip.parse::<Ipv4Addr>()?);
        let gateway_offset = gateway % SHARD_SIZE;
        if gateway_offset == 0 || gateway_offset == SHARD_SIZE - 1 {
            return Err(format!(
                "Invalid /{BRIDGE_SHARD_SUBNET} gateway {}",
                self.config.bridge_ip
            )
            .into());
        }
        let poll_ms = self.config.carrier_poll_interval_ms;
        if poll_ms == 0 {
            return Err("carrier_poll_interval_ms must be positive".into());
        }
        let outbound = if self.config.auto_add_forward_rules || self.config.auto_add_nat {
            outbound_interface()?
        } else {
            None
        };
        // A node that ends while others still start is reported at once.
        let exited = {
            let _guard = rt.enter();
            signal_fd(Signal::SIGCHLD.into())?
        };
        let outbound = outbound.as_deref();
        let nat = if self.config.auto_add_nat {
            Some(outbound.ok_or("No default IPv4 interface for NAT")?)
        } else {
            None
        };
        let prefix = format!("nm{:x}-", launcher.as_raw());
        let base = if self.config.bridge_name == "isobr0" {
            format!("{prefix}br0")
        } else {
            self.config.bridge_name.clone()
        };
        let mut shard = 0;
        let mut shard_base = gateway - gateway_offset;
        let mut bridge = None;
        let mut position = 0;
        for idx in 0..self.config.n_nodes {
            let (bridge_ip, ns_ip, master, peer) = loop {
                // Finish and record each exclusive add before checking for shutdown.
                if shutdown.get_ref().read_signal()?.is_some() {
                    return Ok(());
                }
                if position == MAX_NODES {
                    shard += 1;
                    shard_base = shard_base
                        .checked_add(SHARD_SIZE)
                        .ok_or("Out of bridge addresses")?;
                    bridge = None;
                    position = 0;
                }
                let bridge_ip = Ipv4Addr::from(shard_base + gateway_offset);
                let bridge_index = match bridge {
                    Some(index) => index,
                    None => {
                        let name = bridge_name_for_shard(&base, shard);
                        let index = rt.block_on(network.create_bridge(
                            &name,
                            bridge_ip,
                            BRIDGE_SHARD_SUBNET,
                        ))?;
                        if shard == 0 && self.config.auto_enable_ip_forward {
                            network.enable_forwarding()?;
                        }
                        if self.config.auto_add_forward_rules {
                            network.add_forward_rules(&name, outbound)?;
                            if shard == 1 {
                                network.add_bridge_forward_rule()?;
                            }
                        }
                        if shard == 0
                            && let Some(interface) = nat
                        {
                            let cidr = self.namespace_subnet_cidr().ok_or("Invalid NAT subnet")?;
                            network.add_nat(&cidr, interface)?;
                        }
                        bridge = Some(index);
                        index
                    }
                };
                let pair = rt.block_on(network.create_veth(
                    bridge_index,
                    &format!("{prefix}{idx}a"),
                    &format!("{prefix}{idx}b"),
                ))?;
                let Some((master, peer)) = pair else {
                    if position == 0 {
                        return Err("Cannot attach a veth to an empty bridge".into());
                    }
                    position = MAX_NODES;
                    continue;
                };
                let host = BRIDGE_NODE_OFFSET + position;
                let ip = Ipv4Addr::from(
                    shard_base
                        + host
                        + u32::from(host >= gateway_offset && gateway_offset >= BRIDGE_NODE_OFFSET),
                );
                break (bridge_ip, ip, master, peer);
            };

            let mut config = self.config.clone();
            config.node_id = self
                .config
                .node_id_offset
                .checked_add(idx + 1)
                .ok_or("Node ID overflow")?;
            config.subnet = BRIDGE_SHARD_SUBNET;
            let node_id = config.node_id;
            let (parent, child_socket) = UnixStream::pair()?;
            let child = spawn_child(ChildProcessArgs {
                config,
                ns_ip: ns_ip.to_string(),
                veth_peer_idx: peer,
                handshake: child_socket,
                program: self.program.as_ref(),
                bridge_ip: bridge_ip.to_string(),
            })?;
            children.nodes.insert(child, node_id);
            if self.program.is_some() {
                // The child cannot exec until we acknowledge its handshake.
                unistd::setpgid(child, child)?;
            }
            rt.block_on(network.join_veth_to_ns(peer, child.as_raw() as u32))?;

            let ready = rt.block_on(async {
                let started = self.wait_for_node(network, master, parent);
                tokio::pin!(started);
                loop {
                    tokio::select! {
                        result = shutdown.readable() => {
                            let _ready = result?;
                            break Ok(false);
                        }
                        result = child_signal(&exited) => {
                            result?;
                            reap_children(children, None)?;
                        }
                        result = &mut started => break result.map(|()| true).map_err(|e| {
                            Box::<dyn Error>::from(format!("Node {node_id} did not start: {e}"))
                        }),
                    }
                }
            })?;
            if !ready {
                return Ok(());
            }
            position += 1;
        }
        rt.block_on(async {
            tokio::select! {
                biased;
                result = shutdown.readable() => result.map(drop).map_err(Into::into),
                result = wait_for_children(children, None) => result.map_err(Into::into),
            }
        })
    }

    async fn wait_for_node(
        &self,
        network: &RunNetwork,
        master: u32,
        parent: UnixStream,
    ) -> Result<(), Box<dyn Error>> {
        parent.set_nonblocking(true)?;
        let mut pipe = tokio::net::UnixStream::from_std(parent)?;
        sleep(Duration::from_millis(self.config.child_start_delay_ms)).await;
        let limit = Duration::from_millis(self.config.handshake_timeout_ms);
        if limit.is_zero() {
            return Err(
                format!("Timed out waiting for namespace handshake on ifindex {master}").into(),
            );
        }
        timeout(limit, pipe.read_u8()).await.map_err(|_| {
            format!("Timed out waiting for namespace handshake on ifindex {master}")
        })??;
        network.bring_up(master).await?;
        let poll_ms = self.config.carrier_poll_interval_ms;
        let retries = self.config.carrier_max_wait_ms / poll_ms;
        network
            .wait_for_veth_carrier(master, retries.try_into()?, poll_ms)
            .await?;
        // A short-lived program can take the veth with it before the carrier check.
        if self.program.is_some() {
            pipe.write_u8(1).await?;
        }
        sleep(Duration::from_millis(self.config.interval_between_spawn)).await;
        Ok(())
    }
}

fn spawn_child(args: ChildProcessArgs<'_>) -> nix::Result<Pid> {
    let supervisor = unistd::getpid();
    let mut args = Some(args);
    let cb = Box::new(move || {
        // Close the race where the supervisor dies just before prctl.
        if prctl::set_pdeathsig(Signal::SIGKILL).is_err()
            || unistd::getppid() != supervisor
            || SigSet::from(Signal::SIGINT).thread_set_mask().is_err()
        {
            return 1;
        }
        // Returning from clone ends only this thread. Open QUIC flows can keep others alive.
        std::process::exit(child_process(args.take().expect("clone callback runs once")) as i32)
    });
    let mut stack = MmapStack::new(STACK_SIZE)?;
    // SAFETY: the supervisor is single-threaded and outside the Tokio runtime.
    // The child gets a private copy of the stack and descriptors (no CLONE_VM/FILES).
    unsafe {
        clone(
            cb,
            stack.as_mut_slice(),
            CloneFlags::CLONE_NEWNET | CloneFlags::CLONE_NEWUTS,
            Some(Signal::SIGCHLD as i32),
        )
    }
}

// Cloned processes inherit Tokio's signal pipe. A different process can drain it.
fn signal_fd(signals: SigSet) -> io::Result<AsyncFd<SignalFd>> {
    let fd = SignalFd::with_flags(&signals, SfdFlags::SFD_NONBLOCK | SfdFlags::SFD_CLOEXEC)?;
    // SAFETY: SignalFd owns one descriptor for the lifetime of this registration.
    unsafe { Ok(AsyncFd::register(fd)?) }
}

struct Children {
    nodes: HashMap<Pid, usize>,
    group_cleanup: Option<JoinSet<()>>,
    failed: bool,
}

const GRACE: Duration = Duration::from_secs(2);

async fn child_signal(exited: &AsyncFd<SignalFd>) -> io::Result<()> {
    let mut ready = exited.readable().await?;
    if exited.get_ref().read_signal()?.is_none() {
        ready.clear_ready();
    }
    Ok(())
}

/// Reports and forgets every node that has ended by now.
fn reap_children(children: &mut Children, shutdown: Option<Instant>) -> io::Result<()> {
    while !children.nodes.is_empty() {
        let (pid, success, reason) = match waitpid(None, Some(WaitPidFlag::WNOHANG)) {
            Ok(WaitStatus::StillAlive) => break,
            Ok(WaitStatus::Exited(pid, code)) => (pid, code == 0, format!("with code {code}")),
            Ok(WaitStatus::Signaled(pid, sig, _)) => (pid, false, format!("on signal {sig}")),
            Ok(_) | Err(Errno::EINTR) => continue,
            Err(e) => return Err(e.into()),
        };
        let Some(node) = children.nodes.remove(&pid) else {
            continue;
        };
        children.failed |= !success;
        if shutdown.is_none() && (!success || children.group_cleanup.is_none()) {
            warn!(%pid, "Namespace node {node} exited {reason}");
        }
        // After shutdown's SIGTERM, signal 0 only checks whether the group still exists.
        let signal = shutdown.is_none().then_some(Signal::SIGTERM);
        if let Some(groups) = &mut children.group_cleanup
            && killpg(pid, signal).is_ok()
        {
            let deadline = shutdown.unwrap_or_else(|| Instant::now() + GRACE);
            groups.spawn(async move {
                sleep_until(deadline).await;
                let _ = killpg(pid, Signal::SIGKILL);
            });
        }
    }
    Ok(())
}

async fn wait_for_children(children: &mut Children, shutdown: Option<Instant>) -> io::Result<()> {
    let exited = signal_fd(Signal::SIGCHLD.into())?;
    loop {
        // A child may already have exited, and one SIGCHLD can cover several exits.
        reap_children(children, shutdown)?;
        if children.nodes.is_empty() {
            break;
        }
        child_signal(&exited).await?;
    }
    match (shutdown, children.group_cleanup.is_some()) {
        (None, false) => Err(io::Error::other("All namespace nodes exited")),
        (None, true) if children.failed => Err(io::Error::other("A namespace program failed")),
        _ => Ok(()),
    }
}

async fn stop_children(mut children: Children) {
    let programs = children.group_cleanup.is_some();
    let signal = |pid, sig| {
        if !programs || killpg(pid, sig).is_err() {
            let _ = kill(pid, sig);
        }
    };
    for &pid in children.nodes.keys() {
        signal(pid, Signal::SIGTERM);
    }
    let deadline = Instant::now() + GRACE;
    let wait = wait_for_children(&mut children, Some(deadline));
    let _ = timeout_at(deadline, wait).await;
    for pid in children.nodes.into_keys() {
        signal(pid, Signal::SIGKILL);
        let _ = waitpid(pid, None);
    }
    if let Some(groups) = children.group_cleanup {
        groups.join_all().await;
    }
}

/// Parameters required to spawn the child process inside a namespace.
struct ChildProcessArgs<'a> {
    config: LocalConfig,
    ns_ip: String,
    veth_peer_idx: u32,
    handshake: UnixStream,
    program: Option<&'a Program>,
    bridge_ip: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChildRuntimeFlavor {
    CurrentThread,
    MultiThread { worker_threads: usize },
}

fn child_runtime_flavor(num_packet_processors: usize) -> ChildRuntimeFlavor {
    if num_packet_processors > 1 {
        ChildRuntimeFlavor::MultiThread {
            worker_threads: num_packet_processors,
        }
    } else {
        ChildRuntimeFlavor::CurrentThread
    }
}

/// The child process that runs in its own isolated network namespace.
fn child_process(args: ChildProcessArgs<'_>) -> isize {
    let ChildProcessArgs {
        mut config,
        ns_ip,
        veth_peer_idx,
        mut handshake,
        program,
        bridge_ip,
    } = args;

    let node_id = config.node_id;
    info!("Child process started with node_id {node_id}.");

    // sets hostname for this namespace
    let ns_hostname = format!("nextmini-{}", random_suffix(5));
    unistd::sethostname(&ns_hostname).expect("Failed to set hostname.");

    // creates and runs the Tokio runtime
    let rt = match child_runtime_flavor(config.num_packet_processors) {
        ChildRuntimeFlavor::CurrentThread => runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("Failed to create the Tokio runtime."),
        ChildRuntimeFlavor::MultiThread { worker_threads } => {
            let mut builder = runtime::Builder::new_multi_thread();
            builder
                .worker_threads(worker_threads)
                .enable_all()
                .build()
                .expect("Failed to create the Tokio runtime.")
        }
    };

    let process = rt.block_on(async {
        // sets up veth interface (this brings up the peer side)
        setup_veth_peer(veth_peer_idx, &ns_ip, config.subnet).await?;

        // signal parent that peer interface is configured
        handshake.write_all(&[1])?;
        if program.is_some() {
            handshake.read_exact(&mut [0])?;
        }
        drop(handshake);

        // namespace nodes should advertise their namespace IPs to the controller
        config.private_network_addr = ns_ip.clone();
        config.public_network_addr = ns_ip.clone();

        // The child process is responsible for resolving loopback controller addresses. Within an
        // isolated network namespace, `127.0.0.1` refers to the namespace itself, not the host, so
        // we replace loopback hosts with the bridge gateway IP.
        let controller_addr = config.controller_addr.clone();
        let resolved_controller_addr = match Url::parse(&controller_addr) {
            Ok(mut url) => {
                let host = url.host_str().unwrap_or_default();
                let is_loopback =
                    host == "127.0.0.1" || host == "localhost" || host == "::1";

                if is_loopback {
                    info!(
                        "Controller address '{}' is loopback, replacing host with gateway IP '{}'.",
                        controller_addr, bridge_ip
                    );
                    if let Err(e) = url.set_host(Some(&bridge_ip)) {
                        warn!(
                            "Failed to rewrite controller host in '{}': {}. Using original address.",
                            controller_addr, e
                        );
                        controller_addr
                    } else {
                        url.to_string()
                    }
                } else {
                    controller_addr
                }
            }
            Err(e) => {
                warn!(
                    "Failed to parse controller address '{}': {}. Using original address.",
                    controller_addr, e
                );
                controller_addr
            }
        };

        config.controller_addr = resolved_controller_addr;

        // adds a default route via the host bridge inside this namespace to enable outbound traffic
        if let Err(e) = add_default_route(veth_peer_idx, &bridge_ip).await {
            error!(
                "Failed to add default route in namespace idx {} via {}: {}.",
                config.node_id, bridge_ip, e
            );
        }

        if let Some(program) = program {
            return program.exec(config);
        }
        let interrupt = signal_fd(Signal::SIGINT.into())?;
        Conductor::deploy(config, async { interrupt.readable().await.map(drop) }).await
    });

    if let Err(e) = process {
        error!("Child process of node {node_id} failed: {e}.");
        return 1;
    }

    info!("Child process finished.");
    0
}

#[cfg(test)]
mod tests {
    use super::{ChildRuntimeFlavor, child_runtime_flavor};

    #[test]
    fn child_runtime_uses_current_thread_for_single_processor() {
        assert_eq!(child_runtime_flavor(1), ChildRuntimeFlavor::CurrentThread);
    }

    #[test]
    fn child_runtime_uses_multi_thread_for_multiple_processors() {
        assert_eq!(
            child_runtime_flavor(4),
            ChildRuntimeFlavor::MultiThread { worker_threads: 4 }
        );
    }
}
