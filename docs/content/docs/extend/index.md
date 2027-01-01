---
title: "9. Extend Nextmini"
description: "Find your way in the source code, make a first change, and test it in a real network."
---

You have an idea that no setting offers: another rule for what a full queue drops, a new way to choose a path, one more field in the database. Where in the code do you start? And how do you know that your change works?

Afterwards you can find the right file, change it without breaking its neighbors, and show with a test in a real network that it does what you want.

**First walk through once:**

1. [Find your way in the code](/docs/extend/code-tour) follows one packet and one setting through the source.
2. [Build and test](/docs/extend/build-and-test) sets up the tools and runs all checks.
3. [Your first change](/docs/extend/first-change) gives the queues a new rule, from the first line to the last check. Begin here if you like to learn by doing.

**Then read the part that you want to change:**

4. [Inside a node](/docs/extend/node): its tasks, and what each one owns
5. [Inside a lossless transfer](/docs/extend/transfers): streams, credit and lost receivers
6. [Inside the controller](/docs/extend/controller): how nodes join, and how a changed row reaches them
7. [Inside the Python module](/docs/extend/python-module): how a Python program becomes a node

**And test it:**

8. [Test in a real network](/docs/extend/testbed) runs real nodes on your machine, cuts cables and kills processes.
9. [Test multicast](/docs/extend/test-multicast) checks groups and trees in Docker.

One rule holds everywhere: **tasks share nothing.** Each piece of state belongs to one task, and the others send it messages. [Inside a node](/docs/extend/node#one-task-owns-it) shows what this means for your change.

What makes the code fast is in [chapter 8](/docs/performance). Read it before you change the way of a packet.
