#!/usr/bin/env python3
"""Draws the five nodes of the book, and everything that happens between them.

    python3 docs/excalidraw/five_nodes.py            all drawings
    python3 docs/excalidraw/five_nodes.py packet     those whose name contains "packet"

Each drawing becomes NAME.excalidraw here, and NAME-light.svg and NAME-dark.svg in docs/public/images. Change this
script, not its results. The nodes always have the same places, numbers and colors:

    green   a node                          blue    the path or tree over node 2, and the controller
    purple  a queue                         orange  the path or tree over node 3, and network interfaces

A drawing is at most 800 wide, so that its text keeps its size on the page. No text is smaller than 16.
"""

import json
import re
import sys
from pathlib import Path

from excalidraw_to_svg import excalidraw_to_svg

HERE = Path(__file__).resolve().parent
IMAGES = HERE.parent / "public/images"

INK, MUTED, PAPER = "#1e1e1e", "#5f6367", "#fffffe"
# fill and outline
BLUE, GREEN = ("#dbe9ff", "#3b6fb6"), ("#e7f5e9", "#4b9a5a")
ORANGE, PURPLE = ("#ffe8cc", "#d9880f"), ("#ece4ff", "#7b5cc4")
PLAIN = (PAPER, MUTED)
CLEAR = "transparent"

DRAWINGS = {}


def drawing(name):
    def add(draw):
        DRAWINGS[name] = draw
        return draw

    return add


class Page:
    """The elements of one drawing. Coordinates are in pixels of the page."""

    def __init__(self):
        self.elements = []

    def _add(self, kind, x, y, w, h, **own):
        n = len(self.elements) + 1
        self.elements.append(
            {
                "id": f"e{n}", "type": kind, "x": x, "y": y, "width": w, "height": h,
                "angle": 0, "strokeColor": INK, "backgroundColor": CLEAR, "fillStyle": "solid",
                "strokeWidth": 2, "strokeStyle": "solid", "roughness": 0, "opacity": 100,
                "groupIds": [], "frameId": None, "roundness": None, "seed": n, "version": 1,
                "versionNonce": n, "isDeleted": False, "boundElements": [],
                "updated": 1798700000000, "link": None, "locked": False,
            }
            | own
        )

    def text(self, x, y, words, size=16, color=INK, align="center"):
        """The first line starts at height y. x is the middle, the left or the right end."""
        lines = words.split("\n")
        w, h = max(len(line) for line in lines) * size * 0.52, len(lines) * size * 1.25
        left = {"center": x - w / 2, "left": x, "right": x - w}[align]
        self._add(
            "text", left, y, w, h, strokeColor=color, text=words, originalText=words,
            fontSize=size, fontFamily=2, textAlign=align, verticalAlign="top", lineHeight=1.25,
            containerId=None, autoResize=True,
        )

    def box(self, x, y, w, h, words="", look=PLAIN, size=16, dashed=False, color=INK, width=2, round=True):
        self._add(
            "rectangle", x, y, w, h, backgroundColor=look[0], strokeColor=look[1],
            strokeStyle="dashed" if dashed else "solid", roundness={"type": 3} if round else None,
            strokeWidth=width,
        )
        if words:
            lines = words.count("\n") + 1
            self.text(x + w / 2, y + (h - lines * size * 1.25) / 2, words, size, color)

    def line(self, *points, color=INK, width=2, dashed=False, head=None, tail=None):
        x, y = points[0]
        xs, ys = [p[0] for p in points], [p[1] for p in points]
        self._add(
            "arrow" if head or tail else "line", x, y, max(xs) - min(xs), max(ys) - min(ys),
            points=[[a - x, b - y] for a, b in points], strokeColor=color, strokeWidth=width,
            strokeStyle="dashed" if dashed else "solid", startBinding=None, endBinding=None,
            lastCommittedPoint=None, startArrowhead="triangle" if tail else None,
            endArrowhead="triangle" if head else None,
        )

    def arrow(self, *points, both=False, **look):
        self.line(*points, head=True, tail=both, **look)

    def circle(self, x, y, r, words, look=GREEN, size=22, dashed=False):
        self._add(
            "ellipse", x - r, y - r, 2 * r, 2 * r, backgroundColor=look[0], strokeColor=look[1],
            strokeStyle="dashed" if dashed else "solid",
        )
        self.text(x, y - size * 0.625, words, size)

    def save(self, name):
        file = HERE / f"{name}.excalidraw"
        scene = {
            "type": "excalidraw", "version": 2, "source": "five_nodes.py",
            "elements": self.elements, "appState": {"viewBackgroundColor": CLEAR}, "files": {},
        }
        file.write_text(json.dumps(scene, indent=1) + "\n")
        light = IMAGES / f"{name}-light.svg"
        excalidraw_to_svg(file, light, padding=6)
        svg = light.read_text()
        for line in (HERE / "dark.sed").read_text().splitlines():
            if rule := re.fullmatch(r"s/(#\w+)/(#\w+)/g", line):
                svg = svg.replace(rule[1], rule[2])
        light.with_name(f"{name}-dark.svg").write_text(svg)
        width, height = re.search(r'width="(\d+)" height="(\d+)"', svg).groups()
        print(f"{name}: width={{{width}}} height={{{height}}}")
        assert int(width) <= 812, f"{name} is too wide for the page"


# The five nodes. Every map of the network uses these places.
R = 32
AT = {1: (80, 150), 2: (380, 60), 3: (380, 240), 4: (680, 60), 5: (680, 240)}
LINKS = [(1, 2), (1, 3), (2, 4), (2, 5), (3, 4), (3, 5)]


def between(a, b, gap=6, shift=0):
    """The two ends of a line from node a to node b, `shift` pixels to its right."""
    (x1, y1), (x2, y2) = AT[a], AT[b]
    d = ((x2 - x1) ** 2 + (y2 - y1) ** 2) ** 0.5
    ux, uy = (x2 - x1) / d, (y2 - y1) / d
    sx, sy = -uy * shift, ux * shift
    r = R + gap
    return (x1 + ux * r + sx, y1 + uy * r + sy), (x2 - ux * r + sx, y2 - uy * r + sy)


def network(p, links=LINKS, dashed=(), labels=True):
    for a, b in links:
        p.line(*between(a, b, gap=1), color=MUTED)
    for n, (x, y) in AT.items():
        p.circle(x, y, R, str(n), dashed=n in dashed)
    if labels:
        for n, role in ((1, "source"), (2, "relay"), (3, "relay"), (4, "receiver"), (5, "receiver")):
            x, y = AT[n]
            above = n in (2, 4)
            p.text(x, y - 60 if above else y + 38, role, 16, MUTED)


def path(p, nodes, look, shift=0, width=4, dashed=False):
    for a, b in zip(nodes, nodes[1:]):
        p.arrow(*between(a, b, shift=shift), color=look[1], width=width, dashed=dashed)


@drawing("five-nodes")
def five_nodes():
    p = Page()
    network(p)
    for n, (x, y) in AT.items():
        above = n in (2, 4)
        p.text(x, y - 82 if above else y + 60, f"10.0.0.{n}")
    return p


@drawing("own-experiment")
def own_experiment():
    p = Page()
    network(p)
    path(p, (1, 2, 4), BLUE)
    p.text(205, 62, "10 MB/s", 18)
    p.text(530, 30, "route 1, 2, 4", 18, BLUE[1])
    p.box(-20, 238, 200, 58, "Flow of 50 MB\nfrom node 1 to node 4")
    p.line((80, 234), (80, 212), color=MUTED, dashed=True)
    return p


@drawing("packet-journey")
def packet_journey():
    p = Page()
    W, GAP = 204, 94
    left = [i * (W + GAP) for i in range(3)]
    for x, n, role in zip(left, (1, 2, 4), ("source", "relay", "receiver")):
        p.box(x, 0, W, 344, "", GREEN)
        p.text(x + 16, 10, f"Node {n}", 18, GREEN[1], "left")
        p.text(x + W - 16, 12, role, 16, MUTED, "right")
    row = {"app": 44, "tun": 118, "proc": 192, "queue": 276}
    H = 46

    def part(i, what, words, look):
        p.box(left[i] + 16, row[what], W - 32, H, words, look)

    down, up = W - 52, 52  # where the packet goes down and up in a node
    part(0, "app", "Program", PLAIN)
    part(0, "tun", "TUN interface", ORANGE)
    part(0, "proc", "Processor", (PAPER, GREEN[1]))
    part(0, "queue", "Queue for node 2", PURPLE)
    part(1, "proc", "Processor", (PAPER, GREEN[1]))
    part(1, "queue", "Queue for node 4", PURPLE)
    part(2, "app", "Program", PLAIN)
    part(2, "tun", "TUN interface", ORANGE)
    part(2, "proc", "Processor", (PAPER, GREEN[1]))
    blue = {"color": BLUE[1], "width": 4}

    def step(i, a, b, x):
        ends = (row[a] + H + 3, row[b] - 4) if row[a] < row[b] else (row[a] - 3, row[b] + H + 4)
        p.arrow((left[i] + x, ends[0]), (left[i] + x, ends[1]), **blue)

    mid = W / 2
    for a, b in (("app", "tun"), ("tun", "proc"), ("proc", "queue")):
        step(0, a, b, mid)
    step(1, "proc", "queue", mid)
    for a, b in (("proc", "tun"), ("tun", "app")):
        step(2, a, b, mid)
    for i in (0, 1):
        x = left[i] + W + GAP / 2
        y1, y2 = row["queue"] + H / 2, row["proc"] + H / 2
        p.arrow((left[i] + W - 12, y1), (x, y1), (x, y2), (left[i + 1] + 11, y2), **blue)
        p.text(x, y1 + 10, "link", 16, INK)
    return p


@drawing("packet-header")
def packet_header():
    p = Page()
    rows = (("From node 1\nto node 2", 255), ("From node 2\nto node 4", 254))
    p.text(297, 0, "Header, 28 bytes", 18, BLUE[1])
    p.text(633, 0, "The packet of the program", 18, MUTED)
    for i, (where, hops) in enumerate(rows):
        y = 34 + i * 96
        p.text(0, y + 14, where, 16, INK, "left")
        for x, w, words in (
            (112, 74, "path\n1"), (186, 74, "from\n1"), (260, 74, "to\n4"),
            (334, 84, f"hops left\n{hops}"), (418, 64, "label"),
        ):
            p.box(x, y, w, 68, words, ORANGE if words.startswith("hops") else BLUE, round=False)
        p.box(482, y, 302, 68, "10.0.0.1 to 10.0.0.4\nup to 1,400 bytes", round=False)
    return p


@drawing("packet-two-paths")
def packet_two_paths():
    p = Page()
    network(p)
    path(p, (1, 2, 4), BLUE)
    path(p, (1, 3, 4), ORANGE)
    p.text(198, 56, "flow A", 18, BLUE[1])
    p.text(198, 214, "flow B", 18, ORANGE[1])
    return p


if __name__ == "__main__":
    wanted = sys.argv[1] if len(sys.argv) > 1 else ""
    for name, draw in DRAWINGS.items():
        if wanted in name:
            draw().save(name)
