import json
from pathlib import Path

import pytest

from testbed.lab import run, until


def resources():
    links = json.loads(run("ip", "-j", "link", "show"))
    pids = {p.name for p in Path("/proc").iterdir() if p.name.isdecimal()}
    return run("ip", "netns", "list"), [link["ifname"] for link in links], pids


@pytest.fixture(autouse=True, scope="session")
def no_leaks():
    before = resources()
    yield
    try:
        until(lambda: resources() == before, "initial namespaces, links and PIDs", timeout=3)
    except TimeoutError:
        assert resources() == before
