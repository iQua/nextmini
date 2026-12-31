#!/usr/bin/env python3
"""Draws the pictures of chapter 7, "Studies".

    python3 docs/excalidraw/studies.py            all drawings
    python3 docs/excalidraw/studies.py spring     those whose name contains "spring"

It uses the parts, the colors and the rules of five_nodes.py.
"""

import sys

from five_nodes import BLUE, INK, MUTED, ORANGE, Page

DRAWINGS = {}


def drawing(name):
    def add(draw):
        DRAWINGS[name] = draw
        return draw

    return add


def edge(p, a, b, r=26, gap=6, shift=0, **look):
    """An arrow from the circle at a to the one at b, `shift` pixels to its right."""
    (x1, y1), (x2, y2) = a, b
    d = ((x2 - x1) ** 2 + (y2 - y1) ** 2) ** 0.5
    ux, uy = (x2 - x1) / d, (y2 - y1) / d
    sx, sy = -uy * shift, ux * shift
    r += gap
    p.arrow((x1 + ux * r + sx, y1 + uy * r + sy), (x2 - ux * r + sx, y2 - uy * r + sy), **look)


@drawing("study-shapes")
def study_shapes():
    p = Page()
    R = 20
    shapes = (
        ("Ring", "5 links", {1: (110, 40), 2: (200, 105), 3: (166, 205), 4: (54, 205), 5: (20, 105)},
         ((1, 2), (2, 3), (3, 4), (4, 5), (5, 1))),
        ("Five nodes", "6 links", {1: (20, 122), 2: (110, 62), 3: (110, 182), 4: (200, 62), 5: (200, 182)},
         ((1, 2), (1, 3), (2, 4), (2, 5), (3, 4), (3, 5))),
        ("Full mesh", "10 links", {1: (110, 40), 2: (200, 105), 3: (166, 205), 4: (54, 205), 5: (20, 105)},
         tuple((a, b) for a in range(1, 6) for b in range(a + 1, 6))),
    )
    for i, (name, links, at, edges) in enumerate(shapes):
        x = i * 280
        p.text(x + 110, -28, name, 18)
        for a, b in edges:
            p.line((x + at[a][0], at[a][1]), (x + at[b][0], at[b][1]), color=MUTED)
        for n, (cx, cy) in at.items():
            p.circle(x + cx, cy, R, str(n), size=18)
        p.text(x + 110, 240, links, 16, MUTED)
    return p


@drawing("study-trees")
def study_trees():
    p = Page()
    at = {1: (110, 30), 2: (30, 170), 3: (190, 170)}
    rate = {(1, 2): "800", (1, 3): "400", (2, 3): "800", (3, 2): "800"}
    trees = (
        ("A copy for each", ((1, 2), (1, 3)), "400"), ("Over node 2", ((1, 2), (2, 3)), "800"),
        ("Over node 3", ((1, 3), (3, 2)), "400"),
    )
    for i, (name, edges, result) in enumerate(trees):
        x = i * 280
        p.text(x + 110, -40, name, 18)
        for a, b in ((1, 2), (1, 3), (2, 3)):
            p.line((x + at[a][0], at[a][1]), (x + at[b][0], at[b][1]), color=MUTED, width=1, dashed=True)
        for a, b in edges:
            slow = rate[a, b] == "400"
            color = ORANGE[1] if slow else BLUE[1]
            edge(p, (x + at[a][0], at[a][1]), (x + at[b][0], at[b][1]), color=color, width=4)
            mx, my = x + (at[a][0] + at[b][0]) / 2, (at[a][1] + at[b][1]) / 2
            side = {(1, 2): (-28, -16), (1, 3): (28, -16), (2, 3): (0, 10), (3, 2): (0, 10)}[a, b]
            p.text(mx + side[0], my + side[1], rate[a, b], 16, color)
        for n, (cx, cy) in at.items():
            p.circle(x + cx, cy, 26, str(n), size=20)
        p.text(x + 110, 212, f"both get {result} Mbit/s", 16, INK)
    return p


@drawing("study-spring")
def study_spring():
    p = Page()
    at = {"T": (260, 32), "A": (60, 220), "B": (460, 220)}
    edge(p, at["T"], at["A"], r=32, color=BLUE[1], width=5)
    edge(p, at["A"], at["B"], r=32, shift=-12, color=BLUE[1], width=5)
    edge(p, at["T"], at["B"], r=32, color=ORANGE[1], width=3)
    edge(p, at["B"], at["A"], r=32, shift=-12, color=ORANGE[1], width=3)
    for name, (x, y) in at.items():
        p.circle(x, y, 32, name)
    p.text(310, 0, "trainer", 16, MUTED, "left")
    p.text(60, 262, "worker", 16, MUTED)
    p.text(460, 262, "worker", 16, MUTED)
    p.text(142, 92, "5 Mbps", 16, BLUE[1], "right")
    p.text(260, 178, "5 Mbps", 16, BLUE[1])
    p.text(378, 92, "3 Mbps", 16, ORANGE[1], "left")
    p.text(260, 242, "3 Mbps", 16, ORANGE[1])
    p.text(540, 80, "tree 0: T, A, B", 18, BLUE[1], "left")
    p.text(540, 112, "tree 1: T, B, A", 18, ORANGE[1], "left")
    p.text(540, 144, "together 8 Mbps", 18, INK, "left")
    return p


if __name__ == "__main__":
    wanted = sys.argv[1] if len(sys.argv) > 1 else ""
    for name, draw in DRAWINGS.items():
        if wanted in name:
            draw().save(name)
