mod controller_helpers;
mod hash;

use std::collections::hash_map::DefaultHasher;
use std::fs;
use std::hash::{Hash, Hasher};
use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use bytes::Bytes;
use tracing::{error, info};

use nextmini_messages::GroupRouteTree;

use crate::node::config::{IntegrationNodeRole, IntegrationTestConfig, LocalConfig};
use crate::node::controller::interface::ControllerInterfaceHandle;
use crate::node::python::interface::PythonInterfaceHandle;
use crate::node::python::transfer::{self, SenderRequest};

use self::controller_helpers::ControllerHarness;
use self::hash::write_artifact_with_hash;

pub fn spawn(
    config: LocalConfig,
    controller: ControllerInterfaceHandle,
    events: PythonInterfaceHandle,
) {
    tokio::spawn(async move {
        run(config, controller, events).await;
    });
}

pub async fn run(
    config: LocalConfig,
    controller: ControllerInterfaceHandle,
    events: PythonInterfaceHandle,
) {
    let role = match config.integration_test.role_for_node(config.node_id) {
        Some(IntegrationNodeRole::Source) => IntegrationNodeRole::Source,
        Some(IntegrationNodeRole::Receiver) => IntegrationNodeRole::Receiver,
        Some(IntegrationNodeRole::Router) | None => return,
    };

    if let Err(err) = fs::create_dir_all(&config.integration_test.artifact_dir) {
        error!(
            node_id = config.node_id,
            artifact_dir = %config.integration_test.artifact_dir,
            "Failed to create integration artifact directory: {}",
            err
        );
        return;
    }

    let result = match role {
        IntegrationNodeRole::Source => run_source(config.clone(), controller, events).await,
        IntegrationNodeRole::Receiver => run_receiver(config.clone(), controller, events).await,
        IntegrationNodeRole::Router => Ok(()),
    };

    if let Err(err) = result {
        error!(
            case = %config.integration_test.case_name,
            node_id = config.node_id,
            "Integration test role failed: {}",
            err
        );
        let _ = write_status(
            &config.integration_test,
            config.node_id,
            role,
            &format!("error: {err}"),
        );
    }
}

async fn run_source(
    config: LocalConfig,
    controller: ControllerInterfaceHandle,
    events: PythonInterfaceHandle,
) -> Result<(), String> {
    let harness_cfg = &config.integration_test;
    let timeout = Duration::from_millis(harness_cfg.group_timeout_ms);
    let processors = controller.processors.clone();
    let mut control = ControllerHarness::new(controller, events);

    if !control.wait_for_topology_ready(timeout).await {
        return Err("timed out waiting for TopologyReady".to_string());
    }

    let (group_id, group_ip, src_node_id) = control
        .create_group(harness_cfg.group_label.clone(), timeout)
        .await?;

    write_group_info(harness_cfg, group_id, group_ip, src_node_id)?;

    match harness_cfg.trees.as_slice() {
        [] => return Err("integration_test.trees must contain at least one tree".to_string()),
        [tree] if tree.tree_id == 0 => {
            control
                .set_group_routes(group_id, src_node_id, tree.edges.clone(), timeout)
                .await?;
        }
        trees => {
            control
                .set_group_routes_multi(
                    group_id,
                    src_node_id,
                    trees
                        .iter()
                        .map(|tree| GroupRouteTree {
                            tree_id: tree.tree_id,
                            weight: None,
                            edges: tree.edges.clone(),
                        })
                        .collect(),
                    timeout,
                )
                .await?;
        }
    }

    wait_for_ready_receivers(harness_cfg, timeout).await?;

    let (source_buffer, total_bytes) = if harness_cfg.synthetic_payload {
        if harness_cfg.payload_size == 0 {
            return Err("synthetic payload size is zero".to_string());
        }
        write_synthetic_marker(
            harness_cfg,
            config.node_id,
            IntegrationNodeRole::Source,
            harness_cfg.payload_size,
        )?;
        (Bytes::new(), harness_cfg.payload_size)
    } else {
        let source_bytes = fs::read(&harness_cfg.payload_path).map_err(|err| {
            format!(
                "failed to read source file {}: {err}",
                harness_cfg.payload_path
            )
        })?;
        if source_bytes.is_empty() {
            return Err("source file is empty".to_string());
        }

        let source_artifact = source_artifact_path(harness_cfg);
        write_artifact_with_hash(&source_artifact, &source_bytes)?;
        let total_bytes = source_bytes.len() as u64;
        (Bytes::from(source_bytes), total_bytes)
    };

    let block_size = if harness_cfg.block_size > 0 {
        harness_cfg.block_size
    } else {
        config.lossless_runtime_config.default_block_size
    };

    let sid = multicast_session_id(group_id as u64, config.node_id);
    let sender_cfg = SenderRequest {
        session_id: sid,
        block_size,
        src_ip: config.user_space_address,
        dst_ip: group_ip,
        pacing: config.lossless_runtime_config.data_bucket.clone(),
        receiver_ids: harness_cfg.receiver_ids.clone(),
        total_bytes,
        source_buffer,
    };

    let sender = transfer::send(&processors, sender_cfg, None).await?;
    let session_id = sender.id;
    let transfer_started_at = Instant::now();
    if !sender.wait(Some(harness_cfg.receive_timeout_ms)).await? {
        let delivered = sender.result().unwrap().receivers;
        return Err(format!(
            "transfer {session_id} incomplete, delivered to {delivered:?}"
        ));
    }

    write_performance_metrics(
        harness_cfg,
        config.node_id,
        IntegrationNodeRole::Source,
        total_bytes,
        transfer_started_at.elapsed(),
    )?;

    write_status(
        harness_cfg,
        config.node_id,
        IntegrationNodeRole::Source,
        "ok",
    )?;
    info!(
        case = %harness_cfg.case_name,
        node_id = config.node_id,
        session_id,
        "Integration test source finished successfully."
    );
    Ok(())
}

async fn run_receiver(
    config: LocalConfig,
    controller: ControllerInterfaceHandle,
    events: PythonInterfaceHandle,
) -> Result<(), String> {
    let harness_cfg = &config.integration_test;
    let timeout = Duration::from_millis(harness_cfg.group_timeout_ms);
    let processors = controller.processors.clone();
    let mut control = ControllerHarness::new(controller, events);

    if !control.wait_for_topology_ready(timeout).await {
        return Err("timed out waiting for TopologyReady".to_string());
    }

    let (group_id, _, _) = wait_for_group_info(harness_cfg, timeout).await?;
    control.join_group(group_id, timeout).await?;
    let key = multicast_session_id(group_id as u64, harness_cfg.source_node_id);
    let expected = harness_cfg
        .synthetic_payload
        .then_some(harness_cfg.payload_size);
    let receiver = transfer::receive(&processors, key, None, expected).await?;
    write_ready_marker(harness_cfg, config.node_id)?;
    if !receiver.wait(Some(harness_cfg.receive_timeout_ms)).await? {
        let id = receiver.id;
        return Err(format!("receiver {id} stopped before object completion"));
    }
    let done = receiver.result().unwrap();
    finish_receiver(&config, receiver.id, done.buffer, done.elapsed)
}

fn finish_receiver(
    config: &LocalConfig,
    session_id: u64,
    data: Option<Bytes>,
    elapsed: Duration,
) -> Result<(), String> {
    let harness_cfg = &config.integration_test;
    if harness_cfg.synthetic_payload {
        write_synthetic_marker(
            harness_cfg,
            config.node_id,
            IntegrationNodeRole::Receiver,
            harness_cfg.payload_size,
        )?;
    } else {
        let source_bytes = fs::read(&harness_cfg.payload_path).map_err(|err| {
            format!(
                "failed to read source file {}: {err}",
                harness_cfg.payload_path
            )
        })?;
        if source_bytes.is_empty() {
            return Err("source file is empty".to_string());
        }

        let Some(sink_bytes) = data else {
            return Err("receiver sink missing for file-backed payload".to_string());
        };
        if sink_bytes != source_bytes {
            return Err(format!(
                "receiver session {session_id} payload differs from the source file"
            ));
        }

        write_artifact_with_hash(
            &receiver_artifact_path(harness_cfg, config.node_id),
            &sink_bytes,
        )?;
    }
    write_performance_metrics(
        harness_cfg,
        config.node_id,
        IntegrationNodeRole::Receiver,
        if harness_cfg.synthetic_payload {
            harness_cfg.payload_size
        } else {
            fs::metadata(receiver_artifact_path(harness_cfg, config.node_id))
                .map_err(|err| {
                    format!(
                        "failed to stat receiver artifact for node {}: {err}",
                        config.node_id
                    )
                })?
                .len()
        },
        elapsed,
    )?;
    write_status(
        harness_cfg,
        config.node_id,
        IntegrationNodeRole::Receiver,
        "ok",
    )?;
    info!(
        case = %harness_cfg.case_name,
        node_id = config.node_id,
        session_id,
        "Integration test receiver finished successfully."
    );
    Ok(())
}

async fn wait_for_ready_receivers(
    cfg: &IntegrationTestConfig,
    timeout: Duration,
) -> Result<(), String> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if cfg
            .receiver_ids
            .iter()
            .all(|node_id| ready_marker_path(cfg, *node_id).exists())
        {
            return Ok(());
        }

        if tokio::time::Instant::now() >= deadline {
            return Err(format!(
                "timed out waiting for receiver readiness markers in {}",
                cfg.artifact_dir
            ));
        }

        tokio::time::sleep(Duration::from_millis(cfg.poll_interval_ms)).await;
    }
}

async fn wait_for_group_info(
    cfg: &IntegrationTestConfig,
    timeout: Duration,
) -> Result<(usize, Ipv4Addr, usize), String> {
    let path = group_info_path(cfg);
    let deadline = tokio::time::Instant::now() + timeout;

    loop {
        if path.exists() {
            let contents = fs::read_to_string(&path)
                .map_err(|err| format!("failed to read group info {}: {err}", path.display()))?;
            return parse_group_info(&contents);
        }

        if tokio::time::Instant::now() >= deadline {
            return Err(format!("timed out waiting for {}", path.display()));
        }

        tokio::time::sleep(Duration::from_millis(cfg.poll_interval_ms)).await;
    }
}

fn parse_group_info(contents: &str) -> Result<(usize, Ipv4Addr, usize), String> {
    let mut group_id = None;
    let mut group_ip = None;
    let mut source_node_id = None;

    for line in contents.lines() {
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        match key.trim() {
            "group_id" => {
                group_id = value.trim().parse::<usize>().ok();
            }
            "group_ip" => {
                group_ip = value.trim().parse::<Ipv4Addr>().ok();
            }
            "source_node_id" => {
                source_node_id = value.trim().parse::<usize>().ok();
            }
            _ => {}
        }
    }

    match (group_id, group_ip, source_node_id) {
        (Some(group_id), Some(group_ip), Some(source_node_id)) => {
            Ok((group_id, group_ip, source_node_id))
        }
        _ => Err("group info file is incomplete".to_string()),
    }
}

/// Writes a file that another process polls for and reads, so that it never sees a part of it.
fn write_polled_file(path: &Path, contents: &str) -> std::io::Result<()> {
    let name = path.file_name().unwrap_or_default().to_string_lossy();
    let unfinished = path.with_file_name(format!(".{name}.tmp"));
    fs::write(&unfinished, contents)?;
    fs::rename(unfinished, path)
}

fn write_group_info(
    cfg: &IntegrationTestConfig,
    group_id: usize,
    group_ip: Ipv4Addr,
    source_node_id: usize,
) -> Result<(), String> {
    let path = group_info_path(cfg);
    let payload =
        format!("group_id={group_id}\ngroup_ip={group_ip}\nsource_node_id={source_node_id}\n");
    write_polled_file(&path, &payload)
        .map_err(|err| format!("failed to write group info {}: {err}", path.display()))
}

fn write_ready_marker(cfg: &IntegrationTestConfig, node_id: usize) -> Result<(), String> {
    fs::write(ready_marker_path(cfg, node_id), "ready\n")
        .map_err(|err| format!("failed to write readiness marker for node {node_id}: {err}"))
}

fn write_status(
    cfg: &IntegrationTestConfig,
    node_id: usize,
    role: IntegrationNodeRole,
    status: &str,
) -> Result<(), String> {
    write_polled_file(&status_path(cfg, node_id, role), &format!("{status}\n"))
        .map_err(|err| format!("failed to write status for node {node_id}: {err}"))
}

fn write_synthetic_marker(
    cfg: &IntegrationTestConfig,
    node_id: usize,
    role: IntegrationNodeRole,
    payload_bytes: u64,
) -> Result<(), String> {
    let payload =
        format!("synthetic=true\npayload_bytes={payload_bytes}\npattern=offset_mul31_plus7\n");
    fs::write(synthetic_marker_path(cfg, node_id, role), payload)
        .map_err(|err| format!("failed to write synthetic marker for node {node_id}: {err}"))
}

fn write_performance_metrics(
    cfg: &IntegrationTestConfig,
    node_id: usize,
    role: IntegrationNodeRole,
    payload_bytes: u64,
    duration: Duration,
) -> Result<(), String> {
    let duration_seconds = duration.as_secs_f64();
    let throughput_gbps = if duration_seconds > 0.0 {
        (payload_bytes as f64 * 8.0) / duration_seconds / 1_000_000_000.0
    } else {
        0.0
    };
    let path = performance_metrics_path(cfg, node_id, role);
    let role_label = match role {
        IntegrationNodeRole::Source => "source",
        IntegrationNodeRole::Receiver => "receiver",
        IntegrationNodeRole::Router => "router",
    };
    let payload = format!(
        "role={role_label}\nnode_id={node_id}\npayload_bytes={payload_bytes}\nduration_seconds={duration_seconds:.9}\nthroughput_gbps={throughput_gbps:.9}\n"
    );
    fs::write(&path, payload).map_err(|err| {
        format!(
            "failed to write performance metrics for node {node_id} to {}: {err}",
            path.display()
        )
    })
}

fn group_info_path(cfg: &IntegrationTestConfig) -> PathBuf {
    Path::new(&cfg.artifact_dir).join("group-info.txt")
}

fn ready_marker_path(cfg: &IntegrationTestConfig, node_id: usize) -> PathBuf {
    Path::new(&cfg.artifact_dir).join(format!("receiver-ready-{node_id}.txt"))
}

fn status_path(cfg: &IntegrationTestConfig, node_id: usize, role: IntegrationNodeRole) -> PathBuf {
    let label = match role {
        IntegrationNodeRole::Source => "source",
        IntegrationNodeRole::Receiver => "receiver",
        IntegrationNodeRole::Router => "router",
    };
    Path::new(&cfg.artifact_dir).join(format!("{label}-{node_id}.status"))
}

fn performance_metrics_path(
    cfg: &IntegrationTestConfig,
    node_id: usize,
    role: IntegrationNodeRole,
) -> PathBuf {
    let label = match role {
        IntegrationNodeRole::Source => "source",
        IntegrationNodeRole::Receiver => "receiver",
        IntegrationNodeRole::Router => "router",
    };
    Path::new(&cfg.artifact_dir).join(format!("{label}-{node_id}.metrics"))
}

fn synthetic_marker_path(
    cfg: &IntegrationTestConfig,
    node_id: usize,
    role: IntegrationNodeRole,
) -> PathBuf {
    let label = match role {
        IntegrationNodeRole::Source => "source",
        IntegrationNodeRole::Receiver => "receiver",
        IntegrationNodeRole::Router => "router",
    };
    Path::new(&cfg.artifact_dir).join(format!("{label}-{node_id}.synthetic"))
}

fn source_artifact_path(cfg: &IntegrationTestConfig) -> PathBuf {
    Path::new(&cfg.artifact_dir).join("source.bin")
}

fn receiver_artifact_path(cfg: &IntegrationTestConfig, node_id: usize) -> PathBuf {
    Path::new(&cfg.artifact_dir).join(format!("receiver-{node_id}.bin"))
}

fn multicast_session_id(group_id: u64, source_node_id: usize) -> u64 {
    let mut hasher = DefaultHasher::new();
    group_id.hash(&mut hasher);
    source_node_id.hash(&mut hasher);
    let raw = hasher.finish() & 0x7FFF_FFFF_FFFF_FFFF;
    raw | 0x8000_0000_0000_0000
}

#[cfg(test)]
mod tests {
    use std::io::Read;

    use super::*;

    #[test]
    fn replaces_a_polled_file_in_one_step() {
        let dir = std::env::temp_dir().join(format!("nextmini-polled-file-{}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("receiver-2.status");
        write_polled_file(&path, "first\n").unwrap();

        // A reader that opened the file before the second write still gets all of the first.
        let mut reader = fs::File::open(&path).unwrap();
        write_polled_file(&path, "second\n").unwrap();
        let mut seen = String::new();
        reader.read_to_string(&mut seen).unwrap();

        assert_eq!(seen, "first\n");
        assert_eq!(fs::read_to_string(&path).unwrap(), "second\n");
        assert_eq!(fs::read_dir(&dir).unwrap().count(), 1);
        fs::remove_dir_all(dir).unwrap();
    }
}
