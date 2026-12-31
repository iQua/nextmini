---
title: "5. Run it"
description: "In Docker, as thousands of nodes on one Linux machine, or on several machines."
---

You have described a network and its traffic. Where should it run, how do you read what happened, and what do you do if nothing happens?

The description of the network is the same everywhere. Only the way in which the nodes start is different. Afterwards you can

- choose the place that fits your experiment,
- start, look into and remove a run in each of these places,
- get the results out of the database, for one run or for many,
- find out why a run doesn't work.

Begin with the first page. Then read about the place that you have chosen, and after that the last three pages.

1. [Choose where to run](/docs/run/where-to-run): three places, and what each one can't show.
2. [Docker on one machine](/docs/run/many-containers): from five containers to 100.
3. [Many nodes on one Linux machine](/docs/run/namespace-mode): the five nodes once more, without containers.
4. [Your own program in each namespace](/docs/run/own-program): beside a node or in its place.
5. [Thousands of nodes](/docs/run/namespace-ring): what gets scarce, and how long the start takes.
6. [Stop it and clean up](/docs/run/stop-and-clean-up): also after a crash.
7. Two finished experiments without containers: [many flows](/docs/run/namespace-flows) between two nodes, and [one file to many receivers](/docs/run/namespace-lossless).
8. [Several machines](/docs/run/several-machines): the nodes use a real network.
9. [Let only invited nodes join](/docs/run/invites): for a network that isn't yours alone.
10. [Read the results](/docs/run/results): from the database into a file.
11. [Measure a link](/docs/run/measure-a-link): how much really fits through.
12. [When something fails](/docs/run/when-it-fails): five questions that find the place.
