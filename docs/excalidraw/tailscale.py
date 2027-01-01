#!/usr/bin/env python3
"""Draws the pictures of chapter 6, "Connect Tailscale apps", in the style of five_nodes.py.

    python3 docs/excalidraw/tailscale.py [part of a name]
"""

import sys

from five_nodes import BLUE, DRAWINGS, GREEN, MUTED, ORANGE, PAPER, PLAIN, PURPLE, Page, drawing

DRAWINGS.clear()  # only those of this file


def crossed(p, x, y, color):
    for d in (1, -1):
        p.line((x - 9, y - 9 * d), (x + 9, y + 9 * d), color=color, width=4)


@drawing("tailnet-parts")
def tailnet_parts():
    """The control server introduces two machines. Their data goes directly, or over the relay."""
    p = Page()
    p.box(230, 0, 290, 66, "Control server\nNextmini's controller", PURPLE)
    p.box(0, 152, 150, 66, "Laptop\nwith the app", PLAIN)
    p.box(600, 152, 150, 66, "Desktop\nwith the app", PLAIN)
    p.box(290, 284, 170, 66, "Relay\nderper", ORANGE)
    p.arrow((60, 146), (224, 40), both=True, color=MUTED)
    p.arrow((690, 146), (526, 40), both=True, color=MUTED)
    p.text(375, 78, "keys and addresses, no data", 16, MUTED)
    p.arrow((156, 185), (594, 185), both=True, color=BLUE[1], width=6)
    p.text(375, 152, "data, locked", 18, BLUE[1])
    p.text(375, 198, "the direct way", 16, MUTED)
    p.arrow((90, 224), (284, 316), both=True, color=ORANGE[1], width=3, dashed=True)
    p.arrow((660, 224), (466, 316), both=True, color=ORANGE[1], width=3, dashed=True)
    p.text(375, 252, "if there is no direct way", 16, MUTED)
    return p


@drawing("tailnet-entry")
def tailnet_entry():
    """A packet from the laptop to node 4 is locked twice, one time after the other."""
    p = Page()
    y = 74
    p.box(0, y - 33, 120, 66, "Alice's\nlaptop", PLAIN)
    at = {1: 320, 2: 530, 4: 740}
    p.arrow((128, y), (at[1] - 40, y), color=BLUE[1], width=6)
    p.arrow((at[1] + 40, y), (at[2] - 40, y), color=GREEN[1], width=6)
    p.arrow((at[2] + 40, y), (at[4] - 40, y), color=GREEN[1], width=6)
    for n, x in at.items():
        p.circle(x, y, 33, str(n), GREEN)
    p.text(at[1], 8, "the entry", 16, MUTED)
    p.text(at[2], 8, "passes on", 16, MUTED)
    p.text(0, 138, "What is around the packet on its way:", 16, MUTED, "left")
    p.box(60, 172, 228, 62, "locked for node 1\nby the app", BLUE)
    p.box(292, 172, 56, 62, "open", ORANGE)
    p.box(352, 172, 388, 62, "locked for node 4\nby Nextmini", GREEN)
    p.line((at[1], y + 38), (at[1], 168), color=MUTED, dashed=True)
    p.line((at[4], y + 38), (at[4], 168), color=MUTED, dashed=True)
    return p


@drawing("tailnet-grant")
def tailnet_grant():
    """One grant: Bob may open port 80 of Alice's desktop, and nothing else."""
    p = Page()
    p.box(0, 62, 150, 66, "Bob's\nlaptop", PLAIN)
    p.box(500, 0, 250, 190, "", PLAIN)
    p.text(516, 10, "Alice's desktop", 16, MUTED, "left")
    p.box(520, 42, 210, 50, "port 80, photos", BLUE)
    p.box(520, 118, 210, 50, "port 22, login", PLAIN)
    p.arrow((156, 86), (514, 67), color=BLUE[1], width=4)
    p.text(325, 44, "granted", 16, BLUE[1])
    p.line((156, 104), (420, 136), color=ORANGE[1], width=3, dashed=True)
    crossed(p, 434, 138, ORANGE[1])
    p.text(300, 140, "no grant, no answer", 16, ORANGE[1])
    return p


@drawing("tailnet-node-rules")
def tailnet_node_rules():
    """The grants for node 4. Each arrow is one of them."""
    p = Page()
    p.box(0, 30, 170, 106, "Alice's laptop", PLAIN)
    p.box(0, 222, 170, 66, "Bob's laptop", PLAIN)
    p.box(300, 0, 110, 318, "", GREEN)
    p.text(355, 138, "Node 1\nthe entry", 16)
    p.box(560, 0, 200, 318, "", GREEN)
    p.text(576, 10, "Node 4", 18, GREEN[1], "left")
    p.box(580, 50, 160, 46, "sends its log", (PAPER, GREEN[1]))
    p.box(580, 128, 160, 46, "TCP 22, login", (PAPER, GREEN[1]))
    p.box(580, 222, 160, 46, "TCP 80, website", (PAPER, GREEN[1]))

    def way(y1, y2, look, back=False):
        points = ((176, y1), (296, (y1 + y2) / 2)), ((414, (y1 + y2) / 2), (574, y2))
        if back:
            p.arrow(points[1][1], points[1][0], color=look[1], width=4)
            p.arrow(points[0][1], points[0][0], color=look[1], width=4)
        else:
            p.line(*points[0], color=look[1], width=4)
            p.arrow(*points[1], color=look[1], width=4)

    way(52, 73, PURPLE, back=True)
    way(90, 148, BLUE)
    way(122, 236, BLUE)
    way(255, 254, ORANGE)
    p.text(236, 26, "UDP 514", 16, PURPLE[1])
    return p


if __name__ == "__main__":
    wanted = sys.argv[1] if len(sys.argv) > 1 else ""
    for name, draw in DRAWINGS.items():
        if wanted in name:
            draw().save(name)
