---
title: "1. How Nextmini works"
description: "What runs when you start an experiment, what happens to one packet and why some data gets lost and other data doesn't."
---

You have started an experiment, or you are about to. What happens inside?

This chapter answers with one small network, the five nodes from [your own experiment](/docs/own-experiment). You need no setting and no command to read it. Afterwards you can say

- which part of Nextmini does what,
- which way a packet takes, and who decided that,
- where data waits, where it gets lost and where it doesn't,
- what a second tree brings.

Read the pages in order. Each one takes a few minutes.

1. [The design at a glance](/docs/how-it-works/design): one controller that decides, many nodes that carry the packets.
2. [What the controller does](/docs/how-it-works/controller): five nodes become one network.
3. [The way of a packet](/docs/how-it-works/packet): from a program on node 1 to a program on node 4.
4. [Links between nodes](/docs/how-it-works/links): three kinds, and who can read what.
5. [When a queue is full](/docs/how-it-works/queues): what waits, what is dropped and how waiting travels back.
6. [A lossless transfer](/docs/how-it-works/lossless): the same slow link, but nothing is lost.
7. [Several trees and coded blocks](/docs/how-it-works/trees): twice as fast to two receivers, even if a relay fails.

If you want to know how the inside is built to be fast, go on with [chapter 8](/docs/performance) afterwards. If you want to change it, [chapter 9](/docs/extend) leads you through the code.
