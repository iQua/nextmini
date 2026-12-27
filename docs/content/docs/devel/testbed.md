---
title: "Linux network testbed"
description: "Run real Nextmini nodes, test recovery, and compare overlay traffic with local baselines."
---

Run these commands at the repository root. You need Bash, Git and Docker with
privileged Linux containers, cgroup v2, TUN, network namespaces, traffic control
and netfilter. The image supplies Python 3.13, pytest and the networking tools.
The kernel WireGuard case skips with a reason if the driver is unavailable.

```bash
./testbed/run e2e
./testbed/run e2e -k 'udp and killed' -v
./testbed/run e2e -k test_results
```

The first invocation downloads the toolchain and dependencies. Cargo builds
release binaries in a named Docker volume. Each invocation then starts one
privileged container with Docker networking disabled. Run only code you trust.
Each host has a fresh network namespace. The switch has no uplink. No host
routes, DNS settings, TUN devices or Tailscale state are needed.

The image and build volume use `nextmini-testbed-` followed by a checksum of
the checkout's absolute path. Each checkout builds its own binaries. The build
and test containers reserve the same name so a second invocation in the same
checkout cannot rebuild binaries while a run uses them. To override the default,
choose a unique `TESTBED_NAME` per checkout. Reusing a name across checkouts
can cause Cargo to reuse stale binaries.

```bash
TESTBED_NAME=nextmini-testbed-second ./testbed/run e2e
```

The Nextmini tests run TCP, UDP and QUIC links and max mode between two nodes
and across a three-node chain. Firewall rules prevent the chain endpoints from bypassing
the middle node. The tests use real TUN interfaces, a private Postgres cluster
and a controller. They check ping, UDP, single and parallel TCP checksums,
node replacement and controller replacement. For max mode they also open many
short connections, count the open files afterwards and cut off a node. After the controller restarts,
traffic can still flow while the nodes have no control sessions. That precise
failure is a strict pytest `xfail`. An unexpected pass calls for checking
registration and removing the marker.

The suite also checks NAT mappings from two outside servers, traffic shaping,
cleanup after failure, direct routing, WireGuard and official Tailscale nodes.
Headscale supplies the local control service, DERP relay and STUN server.
The Tailscale test blocks peer UDP to verify relay delivery. Measurements
require a direct peer path.

## Run the matrix

Keep the machine idle during the run. Use a dedicated output directory.

```bash
TESTBED_OUTPUT="$PWD/testbed/artifacts" ./testbed/run bench
./testbed/run bench --adapter direct --adapter nextmini-quic --scenario tcp8
```

The full matrix covers direct, kernel WireGuard, Tailscale and all three
Nextmini protocols. It rotates the order over five rounds for a total of 180
measurements when all adapters succeed. Use `--repeats` to increase the count.
Each arm starts a fresh pair of hosts. Results go to `testbed/artifacts/` by default.
Each attempt writes JSON with versions, source commit, release binary hashes,
CPU, kernel and the observations available at that point. Completed measurements
include interface MTUs, offloads, load, process counters and raw results.
If an arm fails, the runner records its error, continues the matrix and exits
nonzero after printing the table. The table counts failed and disturbed attempts.
Only attempts with status `ok` contribute to medians and ranges.

The adapters use different packet sizes and provide different protection on
the link between hosts. Compare encrypted paths separately from plaintext paths.

| Adapter | Encrypted on the underlay | Tunnel MTU in bytes |
| --- | --- | ---: |
| `direct` | No | No tunnel, 1,500-byte link |
| `nextmini-tcp`, `nextmini-udp` | No | 1,400 |
| `nextmini-quic` | Yes, QUIC | 1,400 |
| `wireguard` | Yes, WireGuard | 1,420 |
| `tailscale` | Yes, WireGuard | 1,280 |

| Scenario | Workload and result |
| --- | --- |
| `tcp1`, `tcp8` | Five seconds of iperf3 TCP with one or eight streams. Throughput counts delivered bytes over the receiver's interval. |
| `udp` | Five seconds at a requested 1 Gbit/s with 1,200-byte UDP payloads. Compare received throughput and loss. |
| `small` | Unpaced 64-byte UDP payloads. Compare received packets per second alongside loss. |
| `idle`, `loaded` | 250 pings at 10 ms intervals, alone or during a single TCP stream. Each run reports nearest-rank p50 and p99 over replies, plus missing probes. |

UDP loss compares actual sent and received payload bytes, including missing
packets at the end. The requested rate can exceed what the sender achieved.
Inspect `raw.client_end.sum_sent` before attributing low delivery to the network.
Use `raw.kernel_delta` to check for link drops, socket buffer errors and
retransmissions. An endpoint's counters cover both the tunnel and its payload.
The table summarizes per-run percentiles. It does not pool the latency samples.

**Compare adapters using the `whole VM` CPU row.** It divides busy CPU seconds
across the Linux VM by delivered decimal gigabytes. It includes both endpoints,
traffic generators, kernel workers, software interrupts and any unrelated VM
activity. WireGuard runs in the kernel. Adding process rows alone misses much of
its CPU cost. The process rows help locate where user and system CPU time went.
Idle latency has no bulk transfer to normalize against, so its CPU cost is blank.

Long-running processes use Linux clock ticks over the traffic window. Short-lived
tools use process accounting through exit. RSS is read from `/proc` one second
into the workload. The JSON keeps Postgres processes separate. Summing their
RSS counts shared pages more than once.

Before each measurement the runner waits for a one-second sample with less
than one busy VM core and less than half a core of user time outside its
cgroup. If outside user time averages at least half a core during the run,
or the container is throttled, it keeps the disturbed JSON and repeats the arm.
The Linux counters cannot identify competing work on the host outside the VM.

## Interpret a laptop run

The two endpoints share CPUs, memory and a kernel. Veth and TUN offloads
can change how many packets each process handles. The direct case measures
the local bridge and traffic generators. A paced UDP run can reach its cap
on several adapters. Scheduling, host load and thermal changes can dominate
small differences. Compare the ranges and inspect the raw counters before
drawing conclusions. These runs do not establish WAN performance, physical
NIC limits, relay throughput, or CPU cost on separate machines.

## Add a scenario

Add a name to `SCENARIOS` in `testbed/bench/measure.py`. For another UDP load,
add its payload size and iperf3 rate to `UDP`. For a different workload, start
its commands through the endpoint hosts in `measure`, wait for readiness,
record the raw observations and return numeric metrics with units in the names.
Include a parser or calculation test in `testbed/bench/test_results.py`.
Run the new scenario against direct and an overlay first. The matrix,
repetitions, load checks and table are shared. CI runs the end-to-end and
calculation tests with `./testbed/run e2e`. It never runs a benchmark matrix.

## Split TCP trial

On the `split-t1` branch, run `./testbed/run split` to exercise the separate
`split-t1` Cargo example. The normal node, controller and link protocol keep
their existing settings. The example has a fixed path and one permitted
destination IPv4 address. Use it only in the isolated lab. The test certificate
authenticates the server. The preceding node's IP filter does not authenticate
the client.

The lab starts the last node first, then an optional relay, then the entry.
Each hop listens on an ephemeral UDP port. The entry listens on an ephemeral
TCP port on loopback. It reads a SOCKS5 IPv4 CONNECT request and reports
success only after the last node has connected to the server. Each adjacent
pair shares one QUIC connection. Each application connection gets a separate
bidirectional stream on each link.

A stream starts with byte `0x07` and the 16-byte Nextmini flow ID in network
byte order. The reply is a one-byte SOCKS5 result. After a successful reply,
only application data follows. FIN closes one direction. A failed copy resets
the stream and aborts the adjacent TCP connection. Each direction has a 64 KiB
copy buffer. The stream send buffer and receive window are each 1 MiB.
These streams use separate listeners and cannot carry normal packet links.

For the Linux redirect case the lab gives the application its own UID. A
private nftables output rule redirects only that UID's TCP connections to
the remote virtual address. The entry looks up the original destination and
uses the same stream path. A test process watches the entry's PID and removes
the table even if the entry is killed. The kernel completes the local TCP
handshake before the remote dial. A remote refusal therefore resets an
already connected socket. The server sees the last node as its peer in both
cases.
