---
title: "Test in a real network"
description: "Run real nodes, controllers and databases on your machine, cut their cables, kill them, and compare the kinds of links."
---

Your change passes its unit test. But does a node still come back when its neighbor dies in the middle of a download? Does the change also work over QUIC, over two hops, and while the controller is away?

The folder `testbed/` answers such questions. It builds whole networks inside one container: real nodes with TUN interfaces, a controller, a PostgreSQL, and cables that it can slow down or cut. You need no second machine, and your own network isn't touched.

## Run a test

You need Docker with privileged Linux containers, and Bash and Git. On macOS, Docker Desktop has all of it. On Linux, the kernel must offer cgroup v2, TUN, network namespaces, traffic control and netfilter. Everything else is in the image, also Python 3.13 and pytest. Run only code that you trust, because the container is privileged.

Start with one small test, in the folder of the repository:

```bash
./testbed/run e2e -k 'test_ping and tcp-2' -v
```

The first time, this takes a while: it downloads the tools and builds everything in release mode. Later, only your changes are built.

```text
testbed/e2e/test_nextmini.py::test_ping[tcp-2] PASSED                    [100%]

====================== 1 passed, 384 deselected in 0.97s =======================
```

What has happened? `testbed/run` built an image and compiled the code into a Docker volume. Then it started a container without any network and ran pytest in it. The test made a network for two nodes, started a controller and both nodes, and sent a ping in each direction. In the end, everything was gone again. If a process or an interface is left behind, the run fails.

Further ways to start it:

```bash
./testbed/run e2e                                # all tests, before a pull request
./testbed/run e2e -k 'wireguard and killed' -v   # only those with these words in the name
./testbed/run e2e -k test_split_tcp -v -x        # one file, and stop at the first failure
```

All options go to pytest. The names of the tests are sentences, so `-k` finds most things without a list. CI doesn't run these tests. That is why you should run all of them before you open a pull request that changes code.

**Two at once?** Each copy of the repository gets its own image and its own volume, because their names contain a number made from the path of the folder. A second run in the same folder is refused, so that it can't replace programs that are in use. If you set a name yourself, use a different one for each folder, or you will test old programs:

```bash
TESTBED_NAME=nextmini-testbed-second ./testbed/run e2e
```

## What a test looks like

Here is `test_ping` from `testbed/e2e/test_nextmini.py`:

```python
def test_ping(network):
    for src, dst in ((0, -1), (-1, 0)):
        assert network.hosts[src].ping(network.address(dst)), network.logs()
```

`network` is a running network. pytest calls the test once for each kind of link, with two nodes and with three in a row: TCP, max mode, QUIC, QUIC with split TCP, WireGuard with and without encryption. In the row of three, a firewall keeps the ends apart, so the packets must go over the middle.

The tools behind it:

| Name | File | What it does |
| --- | --- | --- |
| `Lab` | `testbed/lab.py` | One empty world. At its end, everything in it is removed. |
| `Host` | `testbed/lab.py` | A machine, which is a network namespace. `run` runs a command there, `start` a program in the background, `bind` opens a socket, `connect` plugs it into a switch with a rate, a delay or losses. |
| `Nextmini` | `testbed/adapters.py` | A controller and its nodes on such hosts. `net.hosts[0]` is the machine of node 1, `net.address(0)` its address in the network of Nextmini, and `net.logs()` the last lines of all logs. |
| `until` | `testbed/lab.py` | Waits until something is true, and fails after a limit |

[Your first change](/docs/extend/first-change#show-it-in-a-real-network) writes a test with them.

**When a test fails**, the message has the end of each log, with keys and other long words removed. Run only this test with `-v -x`, and add `-s` to see what it prints.

## What the tests cover

| Files | What they check |
| --- | --- |
| `test_nextmini.py` | Ping, UDP, single and parallel TCP with checksums over each kind of link. A node is killed and replaced. The controller restarts: all nodes must be back within 15 seconds. A mesh of ten nodes must keep its sockets meanwhile. One node loses its controller for 40 seconds: pings go on, and a flow inserted in this time starts afterwards. |
| `test_link_recovery.py` | A node is stopped or cut off for 15 seconds: the QUIC links must end and work again within 8 seconds. A TCP link that was reset comes back. After nodes and the controller have restarted, at the same time or while the neighbor dials, each pair has exactly one link. |
| `test_restart_load.py` | The controller restarts while checksummed transfers run. Flows that were running, that ended and that were added in between must all have the right times in the database. |
| `test_max_mode.py` | Many short connections leave no open files. A node that can't be reached doesn't stop the others. A download goes on after its relay restarts. |
| `test_split_tcp.py` | Downloads and uploads over one and two hops, half-closed and reset connections, a reader that stands still, nodes that die, and a controller that is away. With `"all"` also: the address that the server sees, a path that is blocked, answers that come too late, and a firewall on the first node. Each test checks whether the connection was split. |
| `test_lossless_transfer.py`, `test_plain_transfer.py`, `test_coded_transfer.py` | Transfers over two relays with TCP, QUIC, max mode and beside WireGuard: 15 at once, a receiver with 5 kB/s, a controller that restarts. If a relay dies, the sender must name the missing receiver within 15 seconds and leave the end empty. |
| `test_python_transfer.py`, `test_python_lifetime.py` | Python programs as nodes, and how they end |
| `test_namespace_mode.py` | Two hops with each kind of link, max mode and split TCP, programs in namespaces, a ring of 60 nodes, and cleanup after every kind of end |
| `test_tailnet.py`, `test_tailnet_nodes.py` | [Tailscale clients](#test-a-private-tailnet), alone and together with nodes |
| `test_topology.py`, `test_adapters.py` | The testbed itself: NAT, rate, delay, loss, cleanup after a failure, and the links without Nextmini |

The test with WireGuard in the kernel is skipped, with a reason, if the kernel has none.

## Test a private tailnet

These tests are for you if you change `controller/src/tailnet/`. They run unchanged Tailscale 1.104.7 clients, once against the [Nextmini controller](/docs/tailscale) and once against Headscale 0.29.7, and expect the same from both.

```bash
./testbed/run e2e -k test_tailnet -v --durations=0
./testbed/run e2e -k 'test_tailnet and Nextmini'
```

A relay of our own, `derper` 1.104.7, is the only relay and STUN server. It asks the control server about each new connection, and refuses it if it gets no answer. Clients know the relay by the SHA-256 hash of its certificate. Nothing reaches the internet.

What they check:

- **Direct and over the relay.** With UDP blocked, ping and TCP must go over the relay. Behind a NAT that keeps the ports, the direct way must work. Behind one that changes them, the relay must help.
- **Coming and going.** Others must notice a new machine and a logout within five seconds. A temporary machine must disappear after it stops. Nextmini waits 30 minutes for that, so the test uses a switch that shortens it to 10 seconds. Headscale needs more than 65 seconds and gets 66.
- **Names and users.** TCP by address and by MagicDNS name. The server asks `tailscale whois` who is calling. A machine of another user must fail.
- **Keys.** A machine keeps its address after a restart. A key for one machine refuses a second one. `tailscale debug derp` tries a stranger at the relay.
- **Restarts.** No ping may be lost while the control server restarts. Connections go on while the controller and then PostgreSQL restart, and a new one must work while the controller is away.

**A newer Tailscale.** Pull requests use the fixed version. Each Tuesday, the workflow **Tailscale stable** runs these tests with the latest stable version. A failure there blocks no pull request. You can repeat it with the version from its log:

```bash
TESTBED_TAILSCALE_VERSION=1.106.6 ./testbed/run e2e -k test_tailnet -v
```

## Measure the kinds of links [#run-the-matrix]

`./testbed/run bench` measures in the same kind of network. [Measure it yourself](/docs/performance/measure) is the lesson, with a small comparison to begin with. This is the whole matrix:

```bash
./testbed/run bench
./testbed/run bench --adapter direct --adapter nextmini-quic --scenario tcp8
```

Leave the machine alone meanwhile. Results go to `testbed/artifacts/`, or to the folder in `TESTBED_OUTPUT`. All six links, six scenarios and five rounds make 180 measurements. The order changes from round to round, and each measurement gets two fresh machines. `--repeats` sets another number of rounds.

| Adapter | Encrypted between the machines | MTU of the tunnel |
| --- | --- | ---: |
| `direct` | No | none, the cable has 1,500 |
| `nextmini-tcp` | No | 1,400 |
| `nextmini-quic` | Yes, QUIC | 1,400 |
| `nextmini-wireguard` | Yes, WireGuard | 1,280 |
| `wireguard` | Yes, WireGuard in the kernel | 1,420 |
| `tailscale` | Yes, WireGuard | 1,280 |

Packets and protection differ, so compare encrypted links with encrypted ones.

| Scenario | What happens |
| --- | --- |
| `tcp1`, `tcp8` | Five seconds of iperf3 with one or eight TCP connections. Counted are the bytes that arrived, in the time of the receiver. |
| `udp` | Five seconds at 1 Gbit/s with 1,200 bytes in each packet. Look at what arrived and what was lost. |
| `small` | 64 bytes in each packet, as fast as possible. Look at packets per second and at the loss. |
| `idle`, `loaded` | 250 pings, one every 10 ms, alone or beside a TCP connection. Each run gives p50 and p99 and the missing ones. |

**Each measurement is a JSON file** with versions, commit, checksums of the programs, CPU, kernel, MTU, load and raw results. If one fails, the others go on. The table at the end says how many failed or were disturbed, and uses only those with the status `ok`. The program then ends with an error.

Before each measurement, the runner waits for a quiet second: less than one busy core, and less than half a core of other programs. If others use more than that during the run, or the container was slowed down, it keeps the file as disturbed and measures again. It can't see what runs outside the virtual machine of Docker.

A few things to know when you read the files:

- **Loss** compares what was really sent with what arrived. The sender can be slower than asked. Look at `raw.client_end.sum_sent` before you blame the network.
- **Drops** in queues and sockets, and repeated packets, are in `raw.kernel_delta`. The counters of an end contain both the tunnel and its content.
- **CPU:** take the row `whole VM`. It divides the time of all busy cores by the gigabytes that arrived. It includes both ends, the programs that send, and the kernel. WireGuard works in the kernel, so the rows of single programs miss most of it. They show where the time went. For `idle`, the field is empty, because nothing is sent.
- **The relay** has a row of its own, `derper`. Earlier versions counted it in `headscale`.
- **Memory** is read one second after the start. PostgreSQL has several processes that share memory, so don't add them up.
- **Percentiles** are those of each run. The pings of several runs aren't thrown together.
- `tailscale` measures only if the direct way works before and after.

## Interpret a laptop run

Both ends share the processor, the memory and the kernel of one machine. The direct link measures only its bridge and the program that sends. UDP at a fixed rate reaches it with several links, so equal numbers say little. Other programs and heat can matter more than a small difference. Compare the ranges, and look into the raw counters before you conclude.

Such a run says nothing about the internet, a real network card, the speed of a relay, or the effort on separate machines.

## Add a scenario

1. Add a name to `SCENARIOS` in `testbed/bench/measure.py`. For another load of UDP, add its size and its iperf3 rate to `UDP`.
2. For something else, start your commands on the two hosts in `measure`. Wait until they are ready, keep the raw output, and return numbers with the unit in their names.
3. Test the calculation in `testbed/bench/test_results.py`. `./testbed/run e2e -k test_results` runs it.
4. Try it with `direct` and one more link before you run everything.

Order, repetition, the check for a quiet machine and the table come by themselves.

## Clean up

Nothing runs after a test. The image and the volume remain, so that the next run is fast. This removes those of the folder where you are:

```bash
name=nextmini-testbed-$(printf '%s' "$(pwd -P)" | cksum | cut -d' ' -f1)
docker volume rm "$name-target"
docker image rm "$name-env"
```

## What to remember

- Test with real nodes before a pull request. CI doesn't.
- `-k` picks tests by the words in their names.
- A test makes a world, breaks something in it, and checks that Nextmini recovers.
- Numbers from one machine compare links with each other. They don't say how fast a real network is.
