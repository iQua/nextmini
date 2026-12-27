#!/usr/bin/env python3
"""Run the baseline without terminating other experiments."""

import argparse
import asyncio


async def trigger_node(app_name: str, rank: int, length: int, reps: int, init: str, verify: bool):
    """Trigger one node via SSH."""
    # Build ringallreduce command directly
    verify_flag = "--verify" if verify else ""
    ringallreduce_cmd = (
        f"/usr/local/bin/ringallreduce "
        f"--ring /tmp/ring-baseline/ring.txt "
        f"--rank {rank} "
        f"--len {length} "
        f"--init {init} "
        f"--reps {reps} "
        f"{verify_flag}"
    )
    
    cmd = [
        "flyctl", "ssh", "console", "-a", app_name, "-C", ringallreduce_cmd
    ]
    
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT
    )
    
    # Stream output
    async for line in proc.stdout:
        decoded = line.decode().rstrip()
        print(f"[rank={rank}@{app_name}] {decoded}")
    
    if await proc.wait() != 0:
        raise SystemExit(f"Rank {rank} on {app_name} failed")


async def run_test(num_nodes: int, length: int, reps: int, init: str, verify: bool):
    """Run ring-allreduce test on all nodes."""
    print()
    print("  Starting ring-allreduce test...")
    print(f"   Nodes: {num_nodes}")
    print(f"   Tensor: {length} elements ({length * 4 / 1024 / 1024:.2f} MB)")
    print(f"   Init: {init}")
    print(f"   Reps: {reps}")
    print(f"   Verify: {verify}")
    print()
    
    # Trigger all nodes simultaneously (parallel SSH)
    tasks = []
    for i in range(num_nodes):
        app_name = f"baseline-ring-{i + 1}"
        task = trigger_node(app_name, i, length, reps, init, verify)
        tasks.append(task)
    
    await asyncio.gather(*tasks)
    
    print()
    print("  Test completed!")


async def main():
    parser = argparse.ArgumentParser(
        description="Run baseline ring-allreduce"
    )
    parser.add_argument("--num-nodes", type=int, default=10, help="Number of nodes")
    parser.add_argument("--len", type=int, default=2621440, help="Tensor length")
    parser.add_argument("--reps", type=int, default=10, help="Repetitions")
    parser.add_argument("--init", type=str, default="ones", choices=["rank", "ones", "random"])
    parser.add_argument("--verify", action="store_true", help="Enable verification")
    
    args = parser.parse_args()
    
    print("=" * 60)
    print("  Baseline Ring All-Reduce")
    print("=" * 60)
    print()
    
    await run_test(args.num_nodes, args.len, args.reps, args.init, args.verify)
    
    print()
    print("=" * 60)
    print("All done!")
    print("=" * 60)


if __name__ == "__main__":
    asyncio.run(main())

