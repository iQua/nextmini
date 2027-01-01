---
title: "8. How fast is it?"
description: "What keeps a node from carrying more, and the tricks that make it fast, each with its price."
---

How much traffic can a node carry, and what keeps it from carrying more? This chapter looks inside a node under full load. It explains the tricks that make Nextmini fast, what each one brought when we measured it, and what it costs.

Afterwards you can say where the time of a packet goes, which part of a node sets the speed, and why the same trick helps on one machine and hurts on another. You need [the way of a packet](/docs/how-it-works/packet) for it. Only the last page has commands.

Read the pages in order:

1. [Where the time goes](/docs/performance/time-budget) gives a packet one microsecond and looks at how it is spent.
2. [Every piece of state has one owner](/docs/performance/one-owner) shows how tasks work together without waiting for each other's locks.
3. [Which thread does what](/docs/performance/threads) follows a packet over the cores of a machine.
4. [Many packets at a time](/docs/performance/batches) shows how one system call moves forty packets.
5. [Copy less](/docs/performance/copy-less) leaves out copies, and finds one that is worth its time.
6. [Queues of the right length](/docs/performance/queues) computes how long a packet waits, and how much data a long link needs on the way.
7. [Many flows, many cores](/docs/performance/many-flows) divides the work and makes each decision only once.
8. [Fast error correction](/docs/performance/error-correction) computes as little as possible.
9. [What didn't help](/docs/performance/what-didnt-help) has the good ideas that we left out.
10. [What we measured](/docs/performance/results) puts Nextmini beside Tailscale and lists the largest effects of the chapter.
11. [Measure your own machine](/docs/performance/measure) compares Nextmini with others where you work.

## How to read the numbers

A speed says little without its machine. The pages use these names:

| Name | Machine |
| --- | --- |
| Laptop VM | Linux virtual machine with 18 virtual cores on an Apple M5 Max laptop |
| Cloud VM | Cloud virtual machine with 32 virtual cores, 24 of them used |
| Threadripper | AMD Threadripper PRO 5965WX with 24 cores, no virtualization |
| Desktop | Intel Core i7-13700K, no virtualization |
| Xeon server | Two Intel Xeon Silver 4210R, 20 threads of one processor used, power-saving clock, no virtualization |

- In each test, all nodes ran on the same machine. No packet crossed a real network. The page on the testbed says [what such numbers can and can't show](/docs/extend/testbed#interpret-a-laptop-run).
- We measured most tricks when we added them, in December 2026. If the code around a trick has changed since, the page says "an earlier version".
- Gbit/s counts the data that arrived, without headers. "One / eight" stands for one and eight TCP connections at the same time.
- "Not measured on its own" means that the trick came together with others, and we don't know its share.
