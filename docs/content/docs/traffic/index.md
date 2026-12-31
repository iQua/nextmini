---
title: "4. Send traffic"
description: "Ordinary programs, flows that the controller starts, multicast and distributed training."
---

The network stands. What do you send through it? You can start any program that uses IP, let the controller create flows of an exact size, or send the same data to several receivers at once.

Afterwards you can put the traffic of your experiment on the network and check that it arrived.

1. [HTTP throughput with curl](/docs/traffic/curl) downloads a file with an ordinary program.
2. [Flows defined by the controller](/docs/traffic/flows) sends three flows without any program of yours.
3. [User-space TCP scheduling](/docs/traffic/weighted-flows) lets two flows share a link by weight.
4. [Multicast flow lifecycle](/docs/traffic/multicast-group) creates a group by hand and sends it a message.
5. [Multicast in Docker](/docs/traffic/multicast-file) sends a large file to two receivers over two trees.
6. [PyTorch on four local nodes](/docs/traffic/pytorch) trains a model over the network.
