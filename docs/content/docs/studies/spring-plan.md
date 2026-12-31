---
title: "Spring: plan your own network"
description: "Describe the nodes and links in one file, let the planner compute the trees, and see how it finds them."
---

For two workers, you can see the two trees with your own eyes. With seven workers and three relays, the plan for one network of the paper has 44 trees. Nobody finds them by looking. Which trees should carry the file, and how much of it?

A planner decides this. You give it the nodes and what each link can carry. It returns a list of trees.

You need the same things as for [the first page](/docs/studies/spring#what-you-need).

## Plan and send

1. In terminal 1, copy the network of the demo.

   ```bash
   cd ~/nextmini/examples/spring
   cp network.json my-network.json
   ```

2. Edit `my-network.json`, or keep it as it is for a first try. Give each node a unique name and a role. Use one `trainer`, at least one `worker` or `receiver`, and any number of `relay` nodes. A worker receives and may forward. A receiver is a leaf. A relay only forwards. IDs start at 1 in file order.

   Each entry in `links_mbps` is a directed triple such as `["T", "A", 5]`. Measure both directions if both can carry data. Omit absent links. Links into the trainer and links out of leaf receivers are ineligible. If a worker has no direct trainer link, the demo skips the star.

3. Plan and send.

   ```bash
   uv run plan.py my-network.json --output my-plan.json
   uv run demo.py my-network.json my-plan.json
   ```

4. Try the two options of the planner that are explained below.

   ```bash
   uv run plan.py my-network.json --max-hops 2 --output my-plan.json
   uv run plan.py my-network.json --prune-mbps 5 --output my-plan.json
   ```

5. Remove your files.

   ```bash
   rm my-network.json my-plan.json
   ```

## How the planner works

The planner first maximizes the common rate `rho_cf`. Each worker has a conceptual flow from the trainer. On a shared edge, the same transmitted data can serve several workers, so the largest conceptual flow sets the required capacity. This gives an upper bound.

The packing linear program assigns rates to trees. It maximizes their sum, `rho_pack`, while the sum over trees using each edge stays within that edge's capacity. Column generation adds one tree at a time. A link's price estimates how much rate the other trees would give up for 1 Mbps on that link, so a tree whose prices sum to less than 1 may add more rate than it displaces. The planner finds the cheapest directed Steiner tree and adds it if its cost is below 1 by more than `1e-9`. It repeats until no such tree remains.

The default pricing solver is HiGHS through `scipy.optimize.milp`. With a suitable Gurobi license, use `uv run --with gurobipy plan.py my-network.json --solver gurobi` to use the pricing solver from the paper. The larger instances exceed Gurobi's free size limit. The linear programs still use SciPy.

The planner checks rooted paths to every worker, edge loads and the achieved rate against the bound (Eqs. 9 and 10). This final check allows an absolute error of `1e-6` Mbps. A feasible packing below the bound gives a lower bound. Two options affect the result.

- `--max-hops 2` bounds every trainer-to-worker path in the pricing problem. A hop limit can put the original bound out of reach.
- `--prune-mbps 5` removes trees below 5 Mbps after verification. The certificate applies to the full family. The paper sums the surviving trees' original rates. The command prints that sum, then repacks the survivors by solving for new rates that can use the freed capacity. It exports only trees with positive rates.

`plan.json` contains only pairs of a dense tree ID starting at zero and a list of directed edges. For the two-worker network, the two routes are

```json
[[0, [[1, 2], [2, 3]]], [1, [[1, 3], [3, 2]]]]
```

This is the argument after the group ID in `set_group_routes_multi`. When it reads the routes, the demo uses the same packing program to recover their rates. Spring never paces trees by these weights.

## What to remember

- The bound says how fast it could go at best. The planner builds real trees and checks that they reach it.
- A limit for the hops, or leaving out slow trees, makes the plan simpler and sometimes slower.
