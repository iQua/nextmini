---
title: "4. Send traffic"
description: "Ordinary programs, flows of an exact size, one message for many receivers, and a program that is a node itself."
---

The network stands. What do you send through it? You can start any program that uses the network, let the controller create flows of an exact size, or send the same data to several receivers at once.

Afterwards you can put the traffic of your experiment on the network and check that it arrived.

**Programs and flows**

1. [Your own programs](/docs/traffic/programs): a web server on node 4 and a client on node 1, both unchanged.
2. [A download through a proxy](/docs/traffic/curl): client and server stand outside of the network.
3. [Flows from the controller](/docs/traffic/flows): exact amounts and rates, without a program.
4. [Weighted flows](/docs/traffic/weighted-flows): two flows share a link one to two.

**When every byte must arrive**

5. [Lossless transfers](/docs/traffic/lossless-transfers): the same flow twice, with TCP and without a single repeated byte.
6. [Multicast groups](/docs/traffic/multicast-groups): one address for many receivers, step by step.
7. [Error correction over several trees](/docs/traffic/error-correction): you stop a relay in the middle, and the file still arrives.

**Programs that use Nextmini directly**

8. [A Python program as a node](/docs/traffic/python-node): the node runs inside your program.
9. [Train a model with PyTorch](/docs/traffic/pytorch): four nodes agree on their gradients, and you calculate how much they send.
