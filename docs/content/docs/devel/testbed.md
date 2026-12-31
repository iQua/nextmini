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
./testbed/run e2e -k test_tailnet -v --durations=0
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

The Nextmini tests run TCP, UDP, QUIC and WireGuard links, the last also without encryption, and max mode between two nodes
and across a three-node chain. Firewall rules prevent the chain endpoints from bypassing
the middle node. The tests use real TUN interfaces, a private Postgres cluster
and a controller. They check ping, UDP, single and parallel TCP checksums,
node replacement and controller replacement. For max mode they also open many
short connections, count the open files afterwards and cut off a node.

After a controller restart, all nodes must reconnect within 15 seconds and pass
a ping. The three-node restart tests keep checksummed transfers running while
the controller is down. They check delivery counts and recorded flow times for
a long flow, one that ends during the outage and one inserted after reconnect.
The suite also runs this check with lossless unicast over TCP and beside WireGuard links.

The four-node lossless tests run through two relays in ordinary and namespace
mode over TCP, QUIC, TCP with max mode enabled and beside WireGuard links. They check 15 overlapping
flows, a receiver limited to 5 kB/s and a controller restart. When a relay
dies, the sender must name the missing receiver within 15 seconds and leave
the finish time empty.

A ten-node TCP mesh must keep the same sockets across a controller restart.
Another test blocks one node's controller traffic for 40 seconds. Pings between
nodes must keep working. A flow inserted during the cut must start after the
node reconnects, with one control connection per node.

The split TCP tests send checksummed data through the SOCKS5 proxy in both
directions across one and two hops. They cover half-closed and reset
connections, a stalled reader, nodes that die and a controller that is down.
The namespace tests run two hops with TCP, QUIC, UDP and WireGuard links, max mode and
split TCP, and a ping across a QUIC ring of 60 nodes.

The suite also checks NAT mappings from two outside servers, traffic shaping,
cleanup after failure, direct routing and WireGuard.

## Test a private tailnet

The same peer tests run stock Tailscale 1.104.7 clients against the
[Nextmini controller](/docs/config/tailnet) and Headscale 0.29.7.
To run one server's cases, use `./testbed/run e2e -k 'test_tailnet and Nextmini'`
or replace `Nextmini` with `Headscale`. A separate Nextmini test starts a
fresh client and checks its identity, single-use key and logout in a
disposable PostgreSQL database.

Pull requests use the pinned clients. The **Tailscale stable** workflow runs
the tailnet tests every Tuesday with the latest release from Tailscale's
stable feed. You can also start it from the Actions tab. A failure appears
in that workflow and does not block pull requests. To repeat a run locally,
replace 1.106.6 with the version printed in the workflow log.

```bash
TESTBED_TAILSCALE_VERSION=1.106.6 ./testbed/run e2e -k test_tailnet -v
```

A separate `derper` 1.104.7 process provides the only relay and STUN server.
Both control servers send clients the SHA-256 hash of the relay's self-signed
certificate. The relay checks each new connection with the selected server
and refuses it if that server is unreachable. Clients use the lab's control
certificate and local host files. There is no public relay map or external
DNS resolver.

The tests check direct connectivity and block peer UDP to force ping and TCP
data through the relay. With both clients behind separate NAT gateways, easy
NAT preserves the UDP ports and allows a direct path. Hard NAT randomizes the
ports and the clients use the relay. The `tailscale` benchmark requires a direct
path before and after each run.

Both observers must notice a new peer and its logout within five seconds each.
Nextmini removes the node on logout. Headscale marks it expired and
offline. A stopped ephemeral node must disappear from both peer lists.
The testbed starts this timer while the other cases run. It uses a private
test switch to shorten Nextmini's 30 minutes to 10 seconds. Headscale
requires more than 65 seconds, so its test uses 66 seconds. A client
restart must preserve the address. A second machine cannot join with the
same single-use key.

A separate pair keeps pinging through a control server restart until both
clients see a new node join. No packets may be lost.

With Nextmini, a TCP client connects by address or MagicDNS name, directly
and through the relay. The server checks the caller's machine and user with
`tailscale whois`. It verifies each echoed message on the same connection
while the controller and then PostgreSQL restart. A second connection must
work while the controller is down. A machine owned by a different user
must fail to connect.

The tests use `tailscale debug derp` to try an unregistered identity and check
the relay log for the admission decision.

## Run the matrix

Keep the machine idle during the run. Use a dedicated output directory.

```bash
TESTBED_OUTPUT="$PWD/testbed/artifacts" ./testbed/run bench
./testbed/run bench --adapter direct --adapter nextmini-quic --scenario tcp8
```

The full matrix covers direct, kernel WireGuard, Tailscale and all four
Nextmini protocols. It rotates the order over five rounds for a total of 210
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
| `nextmini-wireguard` | Yes, WireGuard | 1,280 |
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
The relay now has its own `derper` row, so add it to `headscale` when comparing
process costs with earlier runs that used Headscale's built-in relay.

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
