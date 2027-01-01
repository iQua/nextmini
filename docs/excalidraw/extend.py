#!/usr/bin/env python3
"""Draws the pictures of chapter 9, "Extend Nextmini".

    python3 docs/excalidraw/extend.py            all drawings
    python3 docs/excalidraw/extend.py tasks      those whose name contains "tasks"

It uses the parts, the colors and the rules of five_nodes.py. A box with a file name is a part of the code.
"""

import sys

from five_nodes import BLUE, CLEAR, GREEN, INK, MUTED, ORANGE, PLAIN, PURPLE, Page

DRAWINGS = {}
MACHINE = (CLEAR, MUTED)


def drawing(name):
    def add(draw):
        DRAWINGS[name] = draw
        return draw

    return add


@drawing("extend-packet")
def extend_packet():
    p = Page()
    W, GAP, H = 240, 40, 44
    left = [i * (W + GAP) for i in range(3)]
    for x, name in zip(left, ("Node 1", "Node 2", "Node 4")):
        p.box(x, 0, W, 470, "", GREEN)
        p.text(x + W / 2, 10, name, 18)
    steps = {
        0: (("local/reader_tso.rs", ORANGE), ("processor.rs", PLAIN), ("route.rs", BLUE),
            ("scheduler/queue.rs", PURPLE), ("network/tcp.rs", ORANGE)),
        1: (None, ("processor.rs", PLAIN), ("route.rs", BLUE), ("scheduler/queue.rs", PURPLE), ("network/tcp.rs", ORANGE)),
        2: (("local/writer_tso.rs", ORANGE), ("processor.rs", PLAIN), ("route.rs", BLUE), None, ("network/tcp.rs", ORANGE)),
    }
    y = [50 + i * 84 for i in range(5)]
    for column, boxes in steps.items():
        x = left[column]
        for row, box in enumerate(boxes):
            if box:
                p.box(x + 46, y[row], W - 60, H, box[0], box[1])
    down, up = BLUE[1], BLUE[1]
    for row in range(4):
        x = left[0] + 46 + (W - 60) / 2
        p.arrow((x, y[row] + H), (x, y[row + 1]), color=down, width=3)
    for row in (1, 2, 3):
        x = left[1] + 46 + (W - 60) / 2
        p.arrow((x, y[row] + H), (x, y[row + 1]), color=down, width=3)
    # Inside nodes 2 and 4, the packet that has arrived goes up to the processor first.
    for column in (1, 2):
        x = left[column] + 24
        p.arrow((left[column] + 46, y[4] + H / 2), (x, y[4] + H / 2), (x, y[1] + H / 2), (left[column] + 46, y[1] + H / 2),
                color=up, width=3)
    x = left[2] + 46 + (W - 60) / 2
    p.arrow((x + 30, y[1] + H), (x + 30, y[2]), color=up, width=3, both=True)
    p.arrow((x, y[1]), (x, y[0] + H), color=up, width=3)
    # The links run below the nodes.
    for a in (0, 1):
        x1, x2 = left[a] + 46 + (W - 60) / 2, left[a + 1] + 46 + 40
        p.arrow((x1, y[4] + H), (x1, 500), (x2, 500), (x2, y[4] + H), color=BLUE[1], width=3)
        p.text((x1 + x2) / 2, 508, "link", 16, MUTED)
    return p


@drawing("extend-setting")
def extend_setting():
    p = Page()
    p.box(0, 0, 210, 92, "", MACHINE)
    p.text(105, 12, "file of the node", 16, MUTED)
    p.text(105, 48, "queue_capacity", 18)
    p.box(0, 168, 210, 92, "", MACHINE)
    p.text(105, 180, "file of the controller", 16, MUTED)
    p.text(105, 216, "scheduler_type", 18)
    p.box(270, 168, 150, 92, "", BLUE)
    p.text(345, 180, "Controller", 16)
    p.text(345, 216, "Config", 18)
    p.box(480, 0, 320, 260, "", GREEN)
    p.text(640, 10, "Node", 16)
    p.box(500, 44, 280, 60, "LocalConfig", PLAIN, 18)
    p.box(500, 176, 280, 60, "scheduler/queue.rs", PURPLE, 18)
    p.arrow((210, 46), (460, 46), (460, 64), (500, 64), color=INK)
    p.arrow((210, 214), (270, 214), color=INK)
    p.arrow((420, 206), (460, 206), (460, 90), (500, 90), color=BLUE[1], width=3)
    p.text(450, 128, "StartUp", 16, BLUE[1], "right")
    p.arrow((640, 104), (640, 176), color=INK)
    return p


@drawing("extend-tasks")
def extend_tasks():
    p = Page()
    p.box(0, 0, 790, 462, "", GREEN)
    p.text(16, 10, "Node 2", 18, INK, "left")
    p.box(24, 50, 240, 64, "controller connection\nmessages that wait", BLUE)
    p.box(290, 50, 210, 64, "controller messages\nwhat was said so far", BLUE)
    p.box(560, 50, 210, 64, "statistics\nbytes, starts, ends", BLUE)
    p.box(24, 196, 200, 64, "TUN reader\nlast TCP flows", ORANGE)
    p.box(24, 300, 200, 64, "TUN writer", ORANGE)
    for d in (16, 8, 0):
        p.box(290 + d, 196 - d, 200, 168, "", PLAIN)
    p.text(390, 222, "processors", 18)
    p.text(390, 258, "each with its own\nrouting table\nand its own queue", 16, MUTED)
    p.box(560, 180, 210, 64, "queue of link 1\npackets, rate, weights", PURPLE)
    p.box(560, 262, 210, 64, "queue of link 2\npackets, rate, weights", PURPLE)
    p.box(560, 344, 210, 40, "readers of the links", ORANGE)
    p.box(290, 400, 200, 44, "connector", PLAIN)
    p.arrow((264, 82), (290, 82), both=True)
    p.arrow((395, 114), (395, 180))
    p.arrow((224, 228), (290, 228), color=BLUE[1], width=3)
    p.arrow((290, 332), (224, 332), color=BLUE[1], width=3)
    p.arrow((506, 212), (560, 212), color=BLUE[1], width=3)
    p.arrow((490, 294), (560, 294), color=BLUE[1], width=3)
    p.arrow((560, 358), (490, 358), color=BLUE[1], width=3)
    p.arrow((665, 180), (665, 114))
    p.arrow((390, 364), (390, 400))
    return p


@drawing("extend-head-drop")
def extend_head_drop():
    p = Page()
    S, G = 64, 8

    def queue(x, y, numbers, name):
        p.text(x, y - 34, name, 18, INK, "left")
        for i, n in enumerate(numbers):
            p.box(x + (len(numbers) - 1 - i) * (S + G), y, S, S, str(n), PURPLE, 22)

    # Before: three places are taken, and reading 4 comes from the left.
    p.text(0, 86, "Reading 4 arrives", 18, INK, "left")
    p.box(24, 124, S, S, "4", BLUE, 22)
    p.arrow((96, 156), (140, 156), color=INK)
    for i, n in enumerate((3, 2, 1)):
        p.box(148 + i * (S + G), 124, S, S, str(n), PURPLE, 22)
    p.text(148 + S / 2, 198, "new", 16, MUTED)
    p.text(148 + 2 * (S + G) + S / 2, 198, "old", 16, MUTED)
    p.arrow((380, 140), (430, 60), color=INK)
    p.arrow((380, 172), (430, 252), color=INK)
    queue(446, 30, (1, 2, 3), "TailDrop")
    p.box(716, 30, S, S, "4", MACHINE, 22, dashed=True, color=MUTED)
    p.text(748, 100, "lost", 16, MUTED)
    queue(446, 222, (2, 3, 4), "HeadDrop")
    p.box(716, 222, S, S, "1", MACHINE, 22, dashed=True, color=MUTED)
    p.text(748, 292, "lost", 16, MUTED)
    return p


@drawing("extend-join")
def extend_join():
    p = Page()
    columns = {"Node 1": 90, "Controller": 400, "Node 2": 710}
    looks = {"Node 1": GREEN, "Controller": BLUE, "Node 2": GREEN}
    for name, x in columns.items():
        p.box(x - 80, 0, 160, 44, name, looks[name], 18)
        p.line((x, 44), (x, 470), color=MUTED, dashed=True)
    a, c, b = columns.values()

    def says(y, start, end, words, color=INK):
        step = 6 if end > start else -6
        p.text((start + end) / 2, y - 24, words, 16, color)
        p.arrow((start + step, y), (end - step, y), color=color)

    says(92, b, c, "StartUp: I am node 2")
    p.box(c - 74, 112, 148, 42, "registered", BLUE, 16)
    says(190, c, a, "AddNodeAddress: node 2")
    says(230, c, b, "StartUp: your settings")
    says(284, c, b, "AddNode: node 1, dial it")
    says(338, c, b, "routes, rates, flows")
    says(392, b, a, "", GREEN[1])
    p.text(245, 368, "node 2 dials node 1", 16, GREEN[1])
    says(446, b, c, "NodeTopologyReady")
    return p


@drawing("extend-python")
def extend_python():
    p = Page()
    p.box(0, 0, 250, 300, "", MACHINE)
    p.text(125, 10, "your threads (Python)", 16, MUTED)
    p.box(340, 0, 440, 300, "", GREEN)
    p.text(560, 10, "the node (threads nextmini-py)", 16)
    for y, call, task, look, back in (
        (48, "send_to_node", "processor", PLAIN, False), (110, "recv", "processor", PLAIN, True),
        (172, "create_group", "controller connection", BLUE, False), (234, "group_is_ready", "controller messages", BLUE, True),
    ):
        p.box(24, y, 202, 44, call, ORANGE)
        p.box(430, y, 260, 44, task, look)
        ends = ((226, y + 22), (430, y + 22))
        p.arrow(*(reversed(ends) if back else ends), color=BLUE[1], width=3)
    p.text(295, 268, "channels", 16, MUTED)
    return p


if __name__ == "__main__":
    wanted = sys.argv[1] if len(sys.argv) > 1 else ""
    for name, draw in DRAWINGS.items():
        if wanted in name:
            draw().save(name)
