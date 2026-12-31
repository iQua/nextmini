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


@drawing("design")
def design():
    p = Page()
    p.box(-12, -170, 180, 56, "Your description\nof the network")
    p.box(290, -170, 180, 56, "Controller", BLUE, 20)
    p.box(592, -170, 180, 56, "Database", BLUE, 20)
    p.arrow((172, -142), (285, -142))
    p.arrow((475, -142), (587, -142), both=True)
    p.box(-12, -36, 784, 338, "", (CLEAR, GREEN[1]), dashed=True)
    p.arrow((380, -109), (380, -41), color=BLUE[1], width=3, both=True)
    p.text(394, -98, "settings, neighbors and routes down,\nready signals and results up", 16, BLUE[1], "left")
    network(p)
    p.text(4, -24, "Packets stay down here", 16, GREEN[1], "left")
    return p


@drawing("controller-start")
def controller_start():
    p = Page()
    two, c, one = 90, 400, 710
    steps = (
        (two, c, "I am node 2"), (c, two, "your settings and routes"),
        (one, c, "I am node 1"), (c, one, "your settings and routes,\nand where node 2 is"),
        (c, two, "where node 1 is"), None,
        (two, c, "my part is ready"), (one, c, "my part is ready"),
        "all are ready",
    )
    p.box(two - 75, 0, 150, 48, "Node 2", GREEN, 18)
    p.box(c - 75, 0, 150, 48, "Controller", BLUE, 18)
    p.box(one - 75, 0, 150, 48, "Node 1", GREEN, 18)
    bottom = 104 + 52 * len(steps) - 14
    for x in (two, c, one):
        p.line((x, 48), (x, bottom), color=MUTED, dashed=True)
    y = 104
    for step in steps:
        if step is None:
            p.arrow((one - 4, y), (two + 5, y), color=GREEN[1], width=4)
            p.text((c + one) / 2, y - 26, "opens the link to node 2", 16, GREEN[1])
        elif isinstance(step, str):
            for x in (two, one):
                p.arrow((c, y), (x + (5 if x < c else -5), y), color=BLUE[1], width=3)
                p.text((c + x) / 2, y - 26, step, 16, BLUE[1])
        else:
            a, b, words = step
            sign = 1 if b > a else -1
            down = a == c
            p.arrow((a, y), (b - 5 * sign, y), color=BLUE[1] if down else INK)
            p.text((a + b) / 2, y - 6 - 20 * (words.count("\n") + 1), words)
        y += 52
    return p


@drawing("links-who-reads")
def links_who_reads():
    p = Page()
    x = {1: 180, 2: 440, 4: 700}
    r = 30
    for row, (name, what) in enumerate((
        ("TCP", "readable everywhere"), ("QUIC", "encrypted on each link,\nreadable in node 2"),
        ("WireGuard", "encrypted from end to end,\nunreadable in node 2"),
    )):
        y = 40 + row * 122
        p.text(0, y - 12, name, 18, INK, "left")
        if name == "TCP":
            for a, b in ((1, 2), (2, 4)):
                p.line((x[a] + r, y), (x[b] - r, y), color=MUTED)
        elif name == "QUIC":
            for a, b in ((1, 2), (2, 4)):
                p.box(x[a] + r + 8, y - 15, x[b] - x[a] - 2 * r - 16, 30, "locked", BLUE)
        else:
            p.box(x[1] + r + 8, y - 15, x[4] - x[1] - 2 * r - 16, 30, "", BLUE)
            for middle in ((x[1] + x[2]) / 2, (x[2] + x[4]) / 2):
                p.text(middle, y - 10, "locked")
        for n, at in x.items():
            p.circle(at, y, r, str(n), GREEN, 20)
        p.text(x[2], y + 34, what.replace("\n", " "), 16, MUTED)
    return p


def slots(p, x, y, n, full, size=34, look=PURPLE, words=()):
    """A queue with n places. The first to leave is on the right."""
    for i in range(n):
        taken = i >= n - full
        p.box(x + i * size, y, size, size, look=look if taken else PLAIN, round=False, dashed=not taken)
    for i, word in enumerate(words):
        p.text(x + (n - 1 - i) * size + size / 2, y + size / 2 - 10, word)


@drawing("queue-full")
def queue_full():
    p = Page()
    p.circle(32, 160, R, "1")
    p.box(190, 0, 390, 316, "", GREEN)
    p.text(206, 10, "Node 2", 18, GREEN[1], "left")
    p.circle(764, 100, R, "4")
    p.circle(764, 238, R, "5")
    p.arrow((70, 160), (182, 160), color=BLUE[1], width=6)
    p.text(122, 100, "20 MB/s\nfor node 4", 16)
    slots(p, 296, 83, 7, 7)
    slots(p, 296, 221, 7, 1)
    p.text(415, 56, "Queue for node 4, full", 16, PURPLE[1])
    p.text(415, 194, "Queue for node 5", 16, PURPLE[1])
    p.arrow((210, 150), (244, 100), (290, 100), color=BLUE[1], width=4)
    p.arrow((210, 170), (244, 238), (290, 238), color=MUTED)
    p.arrow((541, 100), (725, 100), color=BLUE[1], width=3)
    p.arrow((541, 238), (725, 238), color=MUTED)
    p.text(660, 70, "10 MB/s", 16)
    p.text(660, 208, "free", 16)
    p.box(296, 135, 34, 34, look=(PAPER, ORANGE[1]), round=False, dashed=True)
    p.line((301, 140), (325, 164), color=ORANGE[1], width=3)
    p.line((325, 140), (301, 164), color=ORANGE[1], width=3)
    p.text(342, 142, "no place left: dropped", 16, ORANGE[1], "left")
    return p


@drawing("queue-waiting")
def queue_waiting():
    p = Page()
    for x, w, name in ((0, 330, "Node 1"), (424, 206, "Node 2")):
        p.box(x, 0, w, 172, "", GREEN)
        p.text(x + 14, 10, name, 18, GREEN[1], "left")
    p.circle(768, 88, R, "4")
    p.box(14, 65, 100, 46, "Program")
    p.arrow((118, 88), (160, 88), color=BLUE[1], width=4)
    slots(p, 165, 71, 4, 4)
    p.arrow((305, 88), (450, 88), color=BLUE[1], width=4)
    slots(p, 456, 71, 4, 4)
    p.arrow((596, 88), (731, 88), color=BLUE[1], width=3)
    p.text(680, 58, "10 MB/s")
    p.text(233, 42, "full", 16, PURPLE[1])
    p.text(524, 42, "full", 16, PURPLE[1])
    y = 146
    for number, a, b in (("1", 524, 377), ("2", 361, 233), ("3", 217, 64)):
        p.arrow((a, y), (b, y), color=ORANGE[1], width=3, dashed=True)
    for number, x in (("1", 524), ("2", 369), ("3", 225), ("4", 56)):
        p.circle(x, y, 13, number, (PAPER, ORANGE[1]), 16)
    p.text(377, 186, "waiting travels back to the source", 16, ORANGE[1])
    return p


@drawing("lossless-stream")
def lossless_stream():
    p = Page()
    for x, w, name, role in ((0, 236, "Node 1", "source"), (290, 220, "Node 2", "relay"), (564, 236, "Node 4", "receiver")):
        p.box(x, 0, w, 176, "", GREEN)
        p.text(x + 14, 10, name, 18, GREEN[1], "left")
        p.text(x + w - 14, 12, role, 16, MUTED, "right")
    p.text(63, 50, "to send", 16, MUTED)
    slots(p, 12, 76, 3, 3, look=PLAIN, words=("7", "8", "9"))
    p.text(180, 50, "queue", 16, PURPLE[1])
    slots(p, 146, 76, 2, 2, words=("5", "6"))
    p.arrow((117, 93), (142, 93))
    p.text(400, 50, "queue", 16, PURPLE[1])
    slots(p, 366, 76, 2, 2, words=("3", "4"))
    p.arrow((218, 93), (361, 93), color=BLUE[1], width=4)
    p.arrow((438, 93), (612, 93), color=BLUE[1], width=4)
    p.text(652, 50, "written", 16, MUTED)
    slots(p, 618, 76, 2, 2, look=BLUE, words=("1", "2"))
    p.arrow((682, 150), (118, 150), color=ORANGE[1], width=3, dashed=True)
    p.box(292, 137, 216, 26, "at the end: I have all", (PAPER, ORANGE[1]))
    return p


@drawing("trees-two")
def trees_two():
    p = Page()
    network(p)
    for a, b in ((1, 2), (2, 4), (2, 5)):
        path(p, (a, b), BLUE)
    for a, b in ((1, 3), (3, 4), (3, 5)):
        path(p, (a, b), ORANGE)
    p.text(198, 56, "tree 0", 18, BLUE[1])
    p.text(198, 214, "tree 1", 18, ORANGE[1])
    return p


@drawing("trees-block")
def trees_block():
    p = Page()
    s = 40

    def piece(x, y, word, look, dashed=False):
        p.box(x, y, s, s, word, look, 18, dashed=dashed, round=False)

    p.box(0, 40, 130, 230, "", GREEN)
    p.text(65, 50, "Node 1", 18, GREEN[1])
    for i, (word, look) in enumerate((("1", BLUE), ("2", ORANGE), ("3", BLUE), ("4", ORANGE))):
        piece(20 + (i % 2) * 50, 92 + (i // 2) * 50, word, look)
    p.text(65, 208, "one block,\nfour pieces", 16, MUTED)
    p.box(640, 40, 160, 230, "", GREEN)
    p.text(720, 50, "Node 4", 18, GREEN[1])
    for i, (word, look) in enumerate((("1", BLUE), ("2", ORANGE), ("3", BLUE), ("+", BLUE))):
        piece(675 + (i % 2) * 50, 92 + (i // 2) * 50, word, look)
    p.text(720, 208, "any four pieces\ngive the block", 16, MUTED)
    p.arrow((138, 90), (632, 90), color=BLUE[1], width=4)
    p.arrow((138, 210), (632, 210), color=ORANGE[1], width=4)
    p.text(150, 38, "tree 0, over node 2", 16, BLUE[1], "left")
    p.text(150, 238, "tree 1, over node 3", 16, ORANGE[1], "left")
    piece(480, 70, "1", BLUE)
    piece(400, 70, "3", BLUE)
    piece(210, 70, "+", BLUE)
    p.text(262, 38 + 78, "extra piece for the lost one", 16, INK, "left")
    piece(480, 190, "2", ORANGE)
    piece(300, 190, "4", (PAPER, ORANGE[1]), True)
    p.text(320, 238, "lost", 16, INK)
    return p


if __name__ == "__main__":
    wanted = sys.argv[1] if len(sys.argv) > 1 else ""
    for name, draw in DRAWINGS.items():
        if wanted in name:
            draw().save(name)
