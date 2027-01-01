#!/usr/bin/env python3
"""Draws the pictures of chapter 2, "Describe the network", in the style of five_nodes.py.

    python3 docs/excalidraw/network.py [part of a name]
"""

import math
import sys

from five_nodes import (
    BLUE,
    DRAWINGS,
    GREEN,
    INK,
    MUTED,
    ORANGE,
    PAPER,
    PLAIN,
    PURPLE,
    Page,
    drawing,
    network,
    path,
    slots,
)

DRAWINGS.clear()  # only those of this file


def dots(p, points, links, r=11):
    for a, b in links:
        p.line(points[a], points[b], color=MUTED)
    for x, y in points:
        p._add("ellipse", x - r, y - r, 2 * r, 2 * r, backgroundColor=GREEN[0], strokeColor=GREEN[1])


@drawing("topology-shapes")
def topology_shapes():
    p = Page()
    circle = lambda cx, cy, r, n: [
        (cx + r * math.sin(2 * math.pi * i / n), cy - r * math.cos(2 * math.pi * i / n)) for i in range(n)
    ]
    n = 6
    dots(p, circle(80, 80, 66, n), [(a, b) for a in range(n) for b in range(a)])
    dots(p, circle(270, 80, 66, n), [(a, (a + 1) % n) for a in range(n)])
    # A torus of 3 by 3. The links around the edge leave the picture and come back on the other side.
    grid = [(400 + 54 * (i % 3), 26 + 54 * (i // 3)) for i in range(9)]
    for i in range(3):
        for (x, y), (u, v) in (((grid[0][0], grid[3 * i][1]), (-26, 0)), ((grid[i][0], grid[0][1]), (0, -26))):
            far = (grid[2][0], y) if u else (x, grid[6][1])
            p.line((x, y), (x + u, y + v), color=MUTED, dashed=True)
            p.line(far, (far[0] - u, far[1] - v), color=MUTED, dashed=True)
    dots(p, grid, [(i, i + 1) for i in range(9) if i % 3 < 2] + [(i, i + 3) for i in range(6)])
    # A fat tree with k = 4: 4 switches on top, then four groups of 2 and 2.
    core = [(610 + 44 * i, 14) for i in range(4)]
    upper = [(562 + 30 * i + 8 * (i // 2), 78) for i in range(8)]
    lower = [(x, 146) for x, _ in upper]
    points = core + upper + lower
    links = [(i, 4 + 2 * pod + i // 2) for pod in range(4) for i in range(4)]
    links += [(4 + 2 * pod + a, 12 + 2 * pod + b) for pod in range(4) for a in (0, 1) for b in (0, 1)]
    dots(p, points, links, 9)
    for x, name, size in (
        (80, "full_mesh", "6 nodes, 15 links"), (270, "ring", "6 nodes, 6 links"),
        (454, "torus", "9 nodes, 18 links"), (679, "fat_tree", "20 nodes, 32 links"),
    ):
        p.text(x, 178, name, 18)
        p.text(x, 204, size, 16, MUTED)
    return p


@drawing("addresses")
def addresses():
    p = Page()
    left = {1: 0, 2: 290, 4: 580}
    p.text(395, 0, "Nextmini's network, 10.0.0.0", 18, GREEN[1])
    p.text(395, 306, "Docker's network", 18, MUTED)
    for n, x in left.items():
        p.box(x, 40, 210, 176, "", GREEN)
        p.text(x + 14, 50, f"Node {n}", 18, GREEN[1], "left")
        p.box(x + 14, 84, 182, 42, f"utun  10.0.0.{n}", ORANGE)
        p.box(x + 14, 160, 182, 42, "eth0", ORANGE)
    p.box(0, 242, 790, 56, "", PLAIN)
    for x in left.values():
        p.line((x + 105, 205), (x + 105, 240), color=MUTED)
    blue = {"color": BLUE[1], "width": 4}
    p.arrow((213, 105), (287, 105), **blue)
    p.arrow((503, 105), (577, 105), **blue)
    p.arrow((105, 280), (685, 280), color=ORANGE[1], width=4)
    p.text(250, 46, "ping\n10.0.0.4", 16, BLUE[1])
    p.text(540, 249, "ping node4", 16, ORANGE[1])
    return p


@drawing("route-entries")
def route_entries():
    p = Page()
    network(p, labels=False)
    path(p, (1, 2, 4), BLUE)
    path(p, (1, 3, 4), ORANGE)
    rows = (
        ((-14, 192, 188), ("path 1: next is 2", "path 2: next is 3")),
        ((300, 0, 160), ("path 1: next is 4",)),
        ((300, 284, 160), (None, "path 2: next is 4")),
        ((600, -26, 160), ("path 1: the end", "path 2: the end")),
        ((612, 284, 136), ("nothing",)),
    )
    for (x, y, w), words in rows:
        for i, word in enumerate(w_ for w_ in words if w_):
            look = MUTED if word == "nothing" else BLUE[1] if "path 1" in word else ORANGE[1]
            p.text(x + w / 2, y + 24 * i, word, 16, look)
    return p


@drawing("rate-bucket")
def rate_bucket():
    p = Page()
    p.text(420, 0, "10 MB of allowance per second", 16, BLUE[1])
    p.arrow((420, 24), (420, 62), color=BLUE[1], width=4)
    p.box(330, 68, 180, 96, "", (BLUE[0], BLUE[1]))
    p.text(420, 92, "bucket\nup to 100 kB", 16)
    p.arrow((420, 168), (420, 206), color=BLUE[1], width=3)
    slots(p, 90, 212, 6, 5)
    p.text(192, 184, "Queue", 16, PURPLE[1])
    p.arrow((299, 229), (375, 229), color=INK)
    p.box(380, 210, 80, 38, "Link task", (PAPER, GREEN[1]))
    p.arrow((464, 229), (640, 229), color=BLUE[1], width=4)
    p.text(552, 200, "link to node 2")
    p.circle(676, 229, 30, "2", GREEN, 20)
    p.text(192, 256, "packets wait", 16, MUTED)
    p.text(420, 256, "takes 1,400 bytes of\nallowance for each packet", 16, MUTED)
    return p


@drawing("queue-turns")
def queue_turns():
    p = Page()

    def cells(x, y, words):
        for i, word in enumerate(words):
            look = PURPLE if word == "A" else ORANGE if word == "B" else PLAIN
            p.box(x + i * 32, y, 32, 32, word, look, round=False, dashed=word == "")

    p.text(0, 0, "fifo: one queue for all", 18, INK, "left")
    cells(0, 34, "BAAAAAAA")
    p.arrow((262, 50), (352, 50))
    p.text(370, 40, "B leaves after all the A in front of it", 16, MUTED, "left")
    p.text(0, 102, "wrr: one queue for each flow", 18, INK, "left")
    cells(0, 136, ("",) + ("A",) * 7)
    cells(0, 184, ("",) * 7 + ("B",))
    p.arrow((262, 152), (352, 170))
    p.arrow((262, 200), (352, 182))
    p.text(370, 166, "the queues take turns, so B leaves next", 16, MUTED, "left")
    return p


if __name__ == "__main__":
    wanted = sys.argv[1] if len(sys.argv) > 1 else ""
    for name, draw in DRAWINGS.items():
        if wanted in name:
            draw().save(name)
