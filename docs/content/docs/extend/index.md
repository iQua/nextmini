---
title: "9. Extend Nextmini"
description: "Find your way in the source code, change it and test the change."
---

You want to change how Nextmini schedules, routes or encrypts. Where in the code do you start, and how do you know that your change works?

Afterwards you can find the right file, build it and test it in a real network.

First the code:

1. [Source walkthrough](/docs/extend/code-tour) reads the source in the order in which it runs.
2. [Architectural design](/docs/extend/architecture) names the five crates and their files.
3. [Dataplane design](/docs/extend/node), [multicast groups](/docs/extend/multicast-groups) and the [Python API design](/docs/extend/python-module) give the exact rules and formats.

Then the tests:

4. [Build and test guide](/docs/extend/build-and-test) sets up the tools and runs all checks.
5. [Linux network testbed](/docs/extend/testbed) runs real nodes and takes them down again.
6. [Testing multicast](/docs/extend/test-multicast) checks groups and trees in Docker.
