#!/usr/bin/env python3
"""Draws the pictures of chapter 3, "Choose the links", in the style of five_nodes.py.

    python3 docs/excalidraw/links.py [part of a name]
"""

import sys

from five_nodes import BLUE, DRAWINGS, GREEN, INK, MUTED, ORANGE, PLAIN, PURPLE, Page, drawing

DRAWINGS.clear()  # only those of this file


@drawing("wire-view")
def wire_view():
    """What a listener beside node 2 can read of one packet, with each kind of link."""
    p = Page()
    rows = (
        ("TCP", (("length", 80, PLAIN), ("path 1, 1 to 4", 150, PURPLE), ("10.0.0.1 to 10.0.0.4", 190, ORANGE),
                 ("the secret word is banana", 230, ORANGE))),
        ("QUIC", (("locked", 662, BLUE),)),
        ("WireGuard", (("path 1, 1 to 4", 150, PURPLE), ("locked", 506, BLUE))),
    )
    for i, (name, parts) in enumerate(rows):
        x, y = 124, i * 66
        p.text(0, y + 12, name, 18, INK, "left")
        for words, w, look in parts:
            p.box(x, y, w, 44, words, look, round=False)
            x += w + (6 if name == "WireGuard" else 4)
    return p


@drawing("lost-below")
def lost_below():
    """Packet B is lost by the network below. A TCP link holds C back, a WireGuard link does not."""
    p = Page()
    for row, (name, sent, came, note) in enumerate((
        ("TCP or QUIC", ("A", "B", "C", "", "B", ""), ("A", "", "", "", "B", "C"), "C waits in node 2 until B is there"),
        ("WireGuard", ("A", "B", "C", "", "", ""), ("A", "", "C", "", "", ""), "B never arrives, and nobody waits"),
    )):
        top = row * 210
        p.text(0, top, name, 18, INK, "left")
        for y, who, line in ((top + 34, "leaves node 1", sent), (top + 116, "node 2 passes on", came)):
            p.text(0, y + 9, who, 16, MUTED, "left")
            for i, word in enumerate(line):
                if word:
                    look = ORANGE if word == "B" else BLUE
                    p.box(170 + i * 82, y, 40, 38, word, look, round=False)
        for i, word in enumerate(sent):
            x = 190 + i * 82
            if not word:
                continue
            if word == "B" and i == 1:
                p.arrow((x, top + 74), (x, top + 90), color=ORANGE[1])
                p.text(x, top + 91, "lost", 16, ORANGE[1])
            elif word == "C" and row == 0:
                p.arrow((x, top + 74), (x + 3 * 82 - 4, top + 113), color=BLUE[1], dashed=True)
            else:
                p.arrow((x, top + 74), (x, top + 113), color=(ORANGE if word == "B" else BLUE)[1])
        p.text(170, top + 162, note, 16, MUTED, "left")
    p.arrow((170, 412), (640, 412), color=MUTED)
    p.text(652, 402, "time", 16, MUTED, "left")
    return p


@drawing("max-mode")
def max_mode():
    """The relay in normal mode and in max mode."""
    p = Page()
    for row, name in enumerate(("Normal mode", "Max mode")):
        top = row * 200
        p.text(0, top, name, 18, INK, "left")
        y = top + 92
        p.circle(32, y, 30, "1", GREEN, 20)
        p.circle(730, y, 30, "3", GREEN, 20)
        p.box(236, top + 30, 290, 124, "", GREEN)
        p.text(250, top + 36, "Node 2", 16, GREEN[1], "left")
        if row == 0:
            p.arrow((66, y), (246, y), color=MUTED, width=6)
            p.arrow((516, y), (696, y), color=MUTED, width=6)
            for x, w, words in ((252, 80, "read"), (341, 80, "route"), (430, 80, "queue")):
                p.box(x, y - 20, w, 40, words, PURPLE)
            p.text(150, y - 34, "one link for all", 16, MUTED)
            p.text(381, y + 32, "for every packet", 16, MUTED)
        else:
            for dy, look in ((-14, BLUE), (14, ORANGE)):
                p.arrow((64, y + dy), (698, y + dy), color=look[1], width=4)
                p.circle(381, y + dy, 7, "", look)
            p.text(150, y - 48, "one for each flow", 16, MUTED)
            p.text(381, y + 32, "joined in the kernel", 16, MUTED)
    return p


@drawing("split-tcp")
def split_tcp():
    """One TCP connection over the whole path, or one for each piece of it."""
    p = Page()
    x = {1: 150, 2: 425, 4: 700}
    for row, (name, loops, notes) in enumerate((
        ("Direct", ((1, 4),), ("a loss is repaired from end to end, in 40 ms",)),
        ("Split", ((1, 2), (2, 4)), ("repaired in 20 ms", "repaired in 20 ms")),
    )):
        y = 56 + row * 170
        p.text(0, y - 12, name, 18, INK, "left")
        for (a, b), note in zip(loops, notes):
            look = BLUE if row == 0 else ORANGE if a == 2 else BLUE
            left, right, high = x[a] + 24, x[b] - 24, y - 44
            low = y + 44
            p.arrow((left, y - 26), (left + 30, high), (right - 30, high), (right, y - 26), color=look[1], width=3)
            p.arrow((right, y + 26), (right - 30, low), (left + 30, low), (left, y + 26), color=look[1], width=3, dashed=True)
            p.text((x[a] + x[b]) / 2, low + 10, note, 16, MUTED)
        for a, b in ((1, 2), (2, 4)):
            p.line((x[a] + 32, y), (x[b] - 32, y), color=MUTED)
        for n, at in x.items():
            p.circle(at, y, 30, str(n), GREEN, 20)
    return p


if __name__ == "__main__":
    wanted = sys.argv[1] if len(sys.argv) > 1 else ""
    for name, draw in DRAWINGS.items():
        if wanted in name:
            draw().save(name)
