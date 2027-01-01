#!/usr/bin/env python3
"""Draws the pictures of chapter 4, "Send traffic", in the style of five_nodes.py.

    python3 docs/excalidraw/traffic.py [part of a name]
"""

import sys

from five_nodes import BLUE, DRAWINGS, GREEN, INK, MUTED, ORANGE, PAPER, PLAIN, PURPLE, Page, drawing

DRAWINGS.clear()  # only those of this file


@drawing("program-places")
def program_places():
    p = Page()
    columns = ((0, "1. In the container"), (276, "2. Beside it, same network"), (552, "3. Outside, over a proxy"))
    for x, title in columns:
        p.text(x, 0, title, 18, INK, "left")
    # 1: the program is in the container of the node
    p.box(0, 38, 230, 210, "", GREEN)
    p.text(12, 48, "container of node 4", 16, GREEN[1], "left")
    p.box(45, 82, 140, 40, "program", ORANGE)
    # 2: a second container on top of the network of the node
    p.box(276, 38, 230, 90, "", ORANGE, dashed=True)
    p.text(288, 46, "its own container", 16, ORANGE[1], "left")
    p.box(321, 74, 140, 40, "program", ORANGE)
    p.box(276, 136, 230, 112, "", GREEN)
    # 3: the program is somewhere else
    p.box(597, 38, 140, 40, "program", ORANGE)
    p.box(552, 136, 230, 112, "", GREEN)
    for x, inner in ((0, "utun, 10.0.0.4"), (276, "utun, 10.0.0.4"), (552, "proxy, port 8081")):
        top = 140 if x == 0 else 148
        p.box(x + 35, top, 160, 38, inner, PURPLE if x == 552 else PLAIN)
        p.box(x + 65, 200, 100, 36, "node", (PAPER, GREEN[1]))
        p.arrow((x + 115, top + 40), (x + 115, 198), color=BLUE[1], width=3)
        p.arrow((x + 115, {0: 124, 276: 116, 552: 80}[x]), (x + 115, top - 2), color=BLUE[1], width=3)
    return p


@drawing("weights")
def weights():
    p = Page()

    def cells(x, y, words, look, size=36):
        for i in range(len(words)):
            p.box(x + i * size, y, size, size, words[i], look if isinstance(look, tuple) else look[words[i]], round=False)

    looks = {"A": BLUE, "B": ORANGE}
    p.text(0, 0, "Flow A, weight 1", 18, INK, "left")
    cells(0, 30, "AAAAA", BLUE)
    p.text(0, 116, "Flow B, weight 2", 18, INK, "left")
    cells(0, 146, "BBBBB", ORANGE)
    p.box(260, 78, 96, 58, "scheduler", (PAPER, GREEN[1]))
    p.arrow((184, 48), (258, 94))
    p.arrow((184, 164), (258, 120))
    p.arrow((360, 107), (408, 107))
    for i, word in enumerate("ABBABBABB"[::-1]):
        p.box(412 + i * 36, 89, 36, 36, word, looks[word], round=False)
    p.text(574, 56, "on the link", 16, MUTED)
    p.text(574, 138, "A gets a third, B two thirds", 16, MUTED)
    return p


@drawing("group-steps")
def group_steps():
    """Who says what before a group can carry data."""
    p = Page()
    at = {"Node 1": 90, "Controller": 390, "Nodes 3 and 6": 690}
    for name, x in at.items():
        p.box(x - 80, 0, 160, 42, name, PURPLE if name == "Controller" else GREEN)
        p.line((x, 46), (x, 342), color=MUTED, dashed=True)
    rows = (
        ("Node 1", "Controller", "1. create group job-42", INK),
        ("Controller", "Node 1", "2. it is number 1, 239.255.0.0", INK),
        ("Node 1", "Controller", "3. the tree: 1 to 3, 1 to 6", INK),
        ("Nodes 3 and 6", "Controller", "4. join group 1", INK),
        ("Controller", "Nodes 3 and 6", "5. your part of the tree", INK),
        ("Node 1", "Nodes 3 and 6", "6. hello", BLUE[1]),
    )
    for i, (a, b, words, color) in enumerate(rows):
        y = 88 + i * 48
        sign = 1 if at[b] > at[a] else -1
        p.arrow((at[a] + 6 * sign, y), (at[b] - 6 * sign, y), color=color, width=4 if i == 5 else 2)
        middle = (at[a] + at[b]) / 2 + (150 if i == 5 else 0)
        p.text(middle, y - 24, words, 16, color)
    return p


@drawing("python-node")
def python_node():
    p = Page()
    p.text(0, 0, "An ordinary program", 18, INK, "left")
    p.text(420, 0, "A Python program as a node", 18, INK, "left")
    p.box(0, 38, 330, 62, "program", ORANGE)
    p.box(0, 142, 330, 46, "operating system, utun", PLAIN)
    p.box(0, 230, 330, 62, "node, a process of its own", GREEN)
    for y in (102, 190):
        p.arrow((165, y), (165, y + 38), both=True, color=INK)
    p.box(420, 38, 330, 254, "", ORANGE)
    p.text(434, 48, "one process", 16, ORANGE[1], "left")
    p.box(450, 80, 270, 48, "your Python code", (PAPER, ORANGE[1]))
    p.box(450, 204, 270, 62, "node", GREEN)
    p.arrow((585, 132), (585, 200), both=True, color=INK)
    p.text(600, 156, "send, receive", 16, INK, "left")
    for x in (165, 585):
        p.arrow((x, 296), (x, 350), both=True, color=BLUE[1], width=3)
        p.text(x, 356, "links to other nodes", 16, MUTED)
    return p


@drawing("ring-gradients")
def ring_gradients():
    """Four nodes add up their gradients around a ring."""
    p = Page()
    at = {1: (60, 60), 4: (300, 60), 3: (300, 230), 2: (60, 230)}
    r = 32
    for n, (x, y) in at.items():
        p.circle(x, y, r, str(n))
    blue = {"color": BLUE[1], "width": 4}
    p.arrow((98, 60), (262, 60), **blue)
    p.arrow((300, 98), (300, 192), **blue)
    p.arrow((262, 230), (98, 230), **blue)
    p.arrow((60, 192), (60, 98), **blue)
    p.text(180, 134, "a quarter of the\ngradients at a time", 16, MUTED)
    for i, (title, words) in enumerate((
        ("First three steps: add", "Each node adds its own numbers\nto what it gets and passes it on."),
        ("Next three steps: copy", "Each quarter is complete somewhere.\nIt goes around once more."),
    )):
        y = 40 + i * 116
        p.text(400, y, title, 18, INK, "left")
        p.text(400, y + 30, words, 16, MUTED, "left")
    return p


if __name__ == "__main__":
    wanted = sys.argv[1] if len(sys.argv) > 1 else ""
    for name, draw in DRAWINGS.items():
        if wanted in name:
            draw().save(name)
