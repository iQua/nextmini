#!/usr/bin/env python3
"""Preserve the old launcher command without terminating other experiments."""

import asyncio

from launch_ring_flyio_nossh_setup import main


if __name__ == "__main__":
    asyncio.run(main())
