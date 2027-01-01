#!/usr/bin/env python3
"""Draws the pictures of chapter 5, "Run it".

    python3 docs/excalidraw/run_it.py            all drawings
    python3 docs/excalidraw/run_it.py invite     those whose name contains "invite"

It uses the parts, the colors and the rules of five_nodes.py. Machines are drawn with a gray outline.
"""

import sys

from five_nodes import (
    BLUE, CLEAR, GREEN, INK, MUTED, ORANGE, PAPER, PLAIN, PURPLE, Page, slots,
)

DRAWINGS = {}
MACHINE = (CLEAR, MUTED)


def drawing(name):
    def add(draw):
        DRAWINGS[name] = draw
        return draw

    return add


def machine(p, x, y, w, h, name):
    p.box(x, y, w, h, "", MACHINE)
    p.text(x + 14, y + 10, name, 16, MUTED, "left")


@drawing("run-places")
def run_places():
    p = Page()
    W, GAP, H, r = 246, 24, 210, 20
    left = [i * (W + GAP) for i in range(3)]
    titles = ("Docker", "Namespace mode", "Several machines")
    below = ("a container for each node", "thousands of processes\non one Linux machine", "real cables and distances")
    for x, title, words in zip(left, titles, below):
        p.text(x + W / 2, 0, title, 18)
        p.text(x + W / 2, 40 + H + 10, words, 16, MUTED)
    # Five containers on one machine.
    x = left[0]
    machine(p, x, 40, W, H, "One machine")
    at = {1: (45, 137), 2: (123, 97), 3: (123, 177), 4: (201, 97), 5: (201, 177)}
    for a, b in ((1, 2), (1, 3), (2, 4), (2, 5), (3, 4), (3, 5)):
        p.line((x + at[a][0], 40 + at[a][1]), (x + at[b][0], 40 + at[b][1]), color=MUTED)
    for n, (dx, dy) in at.items():
        p.box(x + dx - 27, 40 + dy - 27, 54, 54, "", (PAPER, BLUE[1]), dashed=True)
        p.circle(x + dx, 40 + dy, r, str(n), size=18)
    # Many small nodes on one machine.
    x = left[1]
    machine(p, x, 40, W, H, "One Linux machine")
    for row in range(6):
        for column in range(10):
            p.circle(x + 29 + column * 21, 92 + row * 24, 7, "", GREEN)
    # One node on each machine.
    x = left[2]
    spots = {1: (x, 128), 2: (x + 136, 48), 4: (x + 136, 166)}
    p.line((x + 110, 160), (x + 136, 116), color=BLUE[1], width=4)
    p.line((x + 191, 132), (x + 191, 166), color=BLUE[1], width=4)
    for n, (sx, sy) in spots.items():
        p.box(sx, sy, 110, 84, "", MACHINE)
        p.circle(sx + 55, sy + 42, r, str(n), size=18)
    return p


@drawing("run-bridges")
def run_bridges():
    p = Page()
    p.box(0, 0, 780, 304, "", MACHINE)
    p.text(14, 10, "One Linux machine", 16, MUTED, "left")
    for x, name, first, last in ((24, "First bridge, 172.16.8.1", 1, 1020), (416, "Second bridge, 172.16.12.1", 1021, 2040)):
        for i in range(5):
            cx = x + 34 + i * 68
            p.line((cx, 184), (cx, 212), color=MUTED)
            if i == 3:
                p.text(cx, 148, "…", 22, MUTED)
                continue
            number = {0: first, 1: first + 1, 2: first + 2, 4: last}[i]
            p.circle(cx, 158, 28, str(number), GREEN, 16)
        p.box(x, 212, 340, 42, name, ORANGE)
        p.text(x + 170, 262, "1,020 nodes at most", 16, MUTED)
    p.arrow((194, 125), (194, 60), (586, 60), (586, 125), color=BLUE[1], width=3, both=True)
    p.text(390, 34, "the machine itself passes packets from bridge to bridge", 16, BLUE[1])
    return p


@drawing("run-stop")
def run_stop():
    p = Page()
    steps = (
        ("Ctrl+C", "you stop\nthe launcher", PLAIN),
        ("Nodes", "are asked to stop,\nkilled after 2 s", GREEN),
        ("Rules", "of the firewall\nare removed", ORANGE),
        ("Bridge, links", "are removed", ORANGE),
    )
    W, GAP = 164, 42
    for i, (name, words, look) in enumerate(steps):
        x = i * (W + GAP)
        p.box(x, 0, W, 52, name, look, 18)
        p.text(x + W / 2, 62, words, 16, MUTED)
        if i:
            p.arrow((x - GAP + 5, 26), (x - 6, 26), color=INK)
    return p


@drawing("run-invite")
def run_invite():
    p = Page()
    p.box(290, 0, 200, 58, "Controller", BLUE, 20)
    for x, n in ((150, 1), (630, 2)):
        p.circle(x, 236, 32, str(n))
    p.circle(390, 236, 32, "?", (PAPER, ORANGE[1]), dashed=True)
    p.arrow((168, 206), (318, 64), color=BLUE[1], width=4, both=True)
    p.arrow((612, 206), (462, 64), color=BLUE[1], width=4, both=True)
    p.text(222, 108, "encrypted,\nwith the invite", 16, BLUE[1], "right")
    p.text(558, 108, "encrypted,\nwith the invite", 16, BLUE[1], "left")
    p.line((390, 200), (390, 124), color=ORANGE[1], width=3, dashed=True)
    p.line((380, 104), (400, 124), color=ORANGE[1], width=3)
    p.line((400, 104), (380, 124), color=ORANGE[1], width=3)
    p.text(390, 276, "no invite: refused", 16, ORANGE[1])
    p.line((150, 270), (150, 322), (630, 322), (630, 270), color=MUTED, width=3)
    p.text(390, 332, "the link between the nodes: protected only with QUIC or WireGuard", 16, INK)
    return p


@drawing("run-results")
def run_results():
    p = Page()
    rows = (
        ("Node 1", "I am here", "nodes", "who has joined"),
        ("Node 1", "flow 1 begins", "flows", "start, end and size"),
        ("Node 1", "flow 1 is complete", "flows", ""),
        ("Each node", "bytes to each neighbor,\nevery 5 seconds", "metrics", "how much, over which link"),
    )
    p.box(330, 0, 130, 296, "Controller", BLUE, 18)
    y = 10
    for who, what, table, meaning in rows:
        p.box(0, y, 110, 48, who, GREEN)
        p.arrow((114, y + 24), (325, y + 24))
        lines = what.count("\n") + 1
        p.text(219, y + 20 - 20 * lines if lines == 1 else y - 18, what, 16)
        if meaning:
            tall = 48 if table != "flows" else 122
            p.box(530, y, 230, tall, f"{table}\n{meaning}", PURPLE)
            p.arrow((464, y + tall / 2), (525, y + tall / 2))
        y += 74 if table != "flows" or meaning else 82
    p.text(645, 306, "tables in the database", 16, PURPLE[1])
    return p


@drawing("run-probe")
def run_probe():
    p = Page()
    p.circle(32, 74, 32, "2")
    p.circle(748, 74, 32, "1")
    size = 40
    first = 640
    for i, word in enumerate(("1", "2", "3", "…", "999", "1000")):
        x = first - i * 78
        p.box(x, 54, 58, size, word, BLUE, round=False)
    p.arrow((70, 74), (240, 74), color=BLUE[1], width=3)
    p.text(155, 30, "1,000 records", 16, BLUE[1])
    p.line((698, 104), (698, 138), color=ORANGE[1], width=3)
    p.line((308, 104), (308, 138), color=ORANGE[1], width=3)
    p.arrow((308, 122), (698, 122), color=ORANGE[1], width=3, both=True)
    p.text(503, 130, "node 1 measures the time from the first to the last", 16, ORANGE[1])
    return p


@drawing("run-checks")
def run_checks():
    p = Page()
    steps = (
        ("Registered?", "table nodes", GREEN), ("Linked?", "topology-ready\nin the log", GREEN),
        ("A route?", "table routes,\nboth directions", BLUE), ("Sent?", "table metrics,\nlink by link", PURPLE),
        ("Lost?", "“dropped” in\nthe node logs", ORANGE),
    )
    W, GAP = 132, 32
    for i, (name, where, look) in enumerate(steps):
        x = i * (W + GAP)
        p.box(x, 0, W, 56, name, look, 18)
        p.text(x + W / 2, 68, where, 16, MUTED)
        if i:
            p.arrow((x - GAP + 4, 28), (x - 5, 28))
    return p


if __name__ == "__main__":
    wanted = sys.argv[1] if len(sys.argv) > 1 else ""
    for name, draw in DRAWINGS.items():
        if wanted in name:
            draw().save(name)
