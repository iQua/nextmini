#!/usr/bin/env python3
"""Draws chapter 8, "How fast is it?", with the shapes and colors of five_nodes.py.

    python3 docs/excalidraw/performance.py          all drawings
    python3 docs/excalidraw/performance.py turns    those whose name contains "turns"

Each drawing becomes NAME.excalidraw here, and NAME-light.svg and NAME-dark.svg in docs/public/images. Lengths of bars
and blocks are to scale where the drawing has a time axis or a number beside the bar.
"""

import sys

from five_nodes import BLUE, GREEN, INK, MUTED, ORANGE, PAPER, PLAIN, PURPLE, Page

DRAWINGS = {}
TASK = (PAPER, GREEN[1])
WAY = {"color": BLUE[1], "width": 4}


def drawing(draw):
    DRAWINGS["perf-" + draw.__name__.replace("_", "-")] = draw
    return draw


@drawing
def budget():
    p = Page()
    for i, (speed, time, rate) in enumerate(
        ((1, 10.24, "98,000"), (10, 1.024, "980,000"), (100, 0.1024, "9,800,000"))
    ):
        y, w = i * 62, time * 40
        p.text(96, y + 9, f"{speed} Gbit/s", 18, INK, "right")
        p.box(112, y, w, 40, "", BLUE, round=False)
        unit = f"{time:.1f} µs" if time > 1.5 else f"{time:.2f} µs"
        p.text(112 + w + 12, y + 9, unit, 18, BLUE[1], "left")
        p.text(792, y + 10, f"{rate} packets a second", 16, MUTED, "right")
    return p


@drawing
def slowest_thread():
    p = Page()
    unit, left, H = 118, 136, 40
    rows = (("Thread A", 0.5, 0), ("Thread B", 1.0, 0.5), ("Thread C", 0.3, 1.5))
    for i, (name, work, start) in enumerate(rows):
        y = i * 62
        p.text(0, y, name, 18, INK, "left")
        p.text(0, y + 22, f"{work:.1f} µs each", 16, MUTED, "left")
        p.box(left, y, 5.5 * unit, H, "", PLAIN, dashed=True, round=False, width=1)
        for n in range(5):
            x = left + (start + n) * unit
            w = min(work, 5.5 - start - n) * unit
            if w > 0:
                p.box(x, y, w, H, str(n + 1), ORANGE if name.endswith("B") else BLUE, 18, round=False)
    y = 3 * 62 + 2
    p.line((left, y), (left + 5.5 * unit, y), color=MUTED)
    for t in range(6):
        x = left + t * unit
        p.line((x, y), (x, y + 8), color=MUTED)
        p.text(x, y + 12, f"{t} µs", 16, MUTED)
    return p


@drawing
def cipher():
    p = Page()
    for i, (name, time, rate, look) in enumerate(
        (("Encrypted", 1.10, "8.9 Gbit/s", ORANGE), ("Not encrypted", 0.38, "25.8 Gbit/s", BLUE))
    ):
        y, w = i * 62, time * 470
        p.text(120, y + 10, name, 18, INK, "right")
        p.box(136, y, w, 42, f"{time:.1f} µs", look, 18, round=False)
        p.text(136 + w + 12, y + 10, rate, 18, MUTED, "left")
    return p


@drawing
def quic_threads():
    p = Page()
    W, GAP, H = 122, 12, 44
    tasks = (
        ("TUN reader", ORANGE), ("Processor", TASK), ("Queue", PURPLE), ("Writer", TASK),
        ("QUIC library", TASK), ("UDP socket", ORANGE),
    )

    def tasks_at(y):
        for i, (name, look) in enumerate(tasks):
            p.box(i * (W + GAP) + 8, y, W - 16, H, name, look)
        for i in range(5):
            x = i * (W + GAP) + W - 8
            p.arrow((x + 2, y + H / 2), (x + 26, y + H / 2), **WAY)

    p.text(0, 0, "Before: every task on any core", 18, INK, "left")
    for i in range(6):
        p.box(i * (W + GAP), 30, W, 96, "", PLAIN, dashed=True)
        p.text(i * (W + GAP) + W / 2, 38, f"core {i + 1}", 16, MUTED)
    tasks_at(68)
    p.text(0, 156, "Now: one thread for the link, one for TUN", 18, INK, "left")
    p.box(0, 186, W, 96, "", GREEN)
    p.text(W / 2, 194, "tun", 16, GREEN[1])
    p.box(W + GAP, 186, 5 * W + 4 * GAP, 96, "", GREEN)
    p.text(W + GAP + (5 * W + 4 * GAP) / 2, 194, "quic", 16, GREEN[1])
    tasks_at(224)
    return p


@drawing
def link_threads():
    p = Page()
    p.box(176, 0, 440, 268, "", GREEN)
    p.text(196, 12, "Node 2", 18, GREEN[1], "left")
    rows = (
        (46, 60, "Thread quic\nthe link that node 2 dialed", PLAIN),
        (118, 60, "Thread quic\nboth links that node 2 accepted", PLAIN),
        (190, 60, "Thread tun\nonly while there is much to do", ORANGE),
    )
    for y, h, words, look in rows:
        p.box(208, y, 376, h, words, look)
    p.circle(40, 76, 32, "1")
    p.circle(752, 100, 32, "4")
    p.circle(752, 196, 32, "5")
    p.arrow((203, 76), (77, 76), color=INK)
    p.arrow((715, 106), (589, 140), color=INK)
    p.arrow((715, 190), (589, 156), color=INK)
    p.text(126, 48, "dials", 16, MUTED)
    p.text(664, 88, "dials", 16, MUTED)
    p.text(664, 184, "dials", 16, MUTED)
    return p


@drawing
def tun_moves():
    p = Page()
    left, H = 110, 44
    top, low = 34, 112
    for y, name in ((top, "quic"), (low, "tun")):
        p.text(0, y + 10, f"Thread {name}", 18, INK, "left")
        p.box(left, y, 682, H, "", PLAIN, dashed=True, round=False, width=1)
    for x in (138, 196, 254, 740):
        p.box(x, top, 12, H, "", ORANGE, round=False)
    p.box(312, top, 36, H, "", ORANGE, round=False)
    p.box(348, top, 262, H, "the link", (PAPER, GREEN[1]), round=False)
    p.box(348, low, 262, H, "reads and writes TUN", ORANGE, round=False)
    p.line((348, 26), (348, low + H + 12), color=BLUE[1], dashed=True)
    p.line((702, 26), (702, low + H + 12), color=BLUE[1], dashed=True)
    p.text(202, 6, "single pings", 16, MUTED)
    p.text(480, 6, "a download", 16, MUTED)
    p.text(746, 6, "a ping", 16, MUTED)
    p.text(348, low + H + 16, "64 packets within 1 ms", 16, BLUE[1])
    p.text(690, low + H + 16, "fewer than 64 in 100 ms", 16, BLUE[1])
    return p


@drawing
def busy_core():
    p = Page()
    W, H, GAP = 316, 30, 10
    for left, title, clock, blocks in (
        (0, "On the workers", "1.27 GHz",
         ((0, 0, 60), (2, 66, 44), (1, 116, 56), (3, 178, 40), (0, 224, 44), (2, 274, 42))),
        (392, "On a thread of its own", "1.93 GHz", ((1, 0, 316),)),
    ):
        x0 = left + 74
        p.text(x0, 0, title, 18, INK, "left")
        for core in range(4):
            y = 32 + core * (H + GAP)
            p.text(x0 - 10, y + 5, f"core {core + 1}", 16, MUTED, "right")
            p.box(x0, y, W, H, "", PLAIN, dashed=True, round=False, width=1)
        for core, x, w in blocks:
            p.box(x0 + x, 32 + core * (H + GAP), w, H, "", BLUE, round=False)
        p.text(x0 + W / 2, 32 + 4 * (H + GAP) + 4, f"busy cores run at {clock}", 16, BLUE[1])
    return p


@drawing
def relay_writer():
    p = Page()
    left, W, H = 150, 78, 40

    def block(n, slot, y, kind):
        look = BLUE if kind == "read" else GREEN
        p.box(left + slot * W, y, W, H, f"{kind} {n}", look, 16, round=False)

    p.text(0, 10, "One thread", 18, INK, "left")
    for n in range(4):
        block(n + 1, 2 * n, 0, "read")
        block(n + 1, 2 * n + 1, 0, "write")
    p.text(0, 98, "Two threads", 18, INK, "left")
    for n in range(4):
        block(n + 1, n, 66, "read")
        block(n + 1, n + 1, 110, "write")
    p.arrow((left, 172), (left + 8 * W, 172), color=MUTED)
    p.text(left + 8 * W, 180, "time", 16, MUTED, "right")
    return p


@drawing
def tun_offload():
    p = Page()
    left, W, H = 176, 616, 40

    def large(y, label, note):
        p.text(0, y, label, 18, INK, "left")
        p.text(0, y + 22, note, 16, MUTED, "left")
        p.box(left, y, 18, H, "", ORANGE, round=False)
        p.box(left + 18, y, W - 18, H, "one large packet, up to 64 KiB", BLUE, round=False)

    large(0, "Node 1 reads", "one system call")
    y = 88
    p.text(0, y, "On the way", 18, INK, "left")
    p.text(0, y + 22, "48 packets", 16, MUTED, "left")
    n, gap = 12, 8
    w = (W - (n - 1) * gap) / n
    for i in range(n):
        x = left + i * (w + gap)
        p.box(x, y, 12, H, "", ORANGE, round=False)
        p.box(x + 12, y, w - 12, H, "" if i != n - 2 else "…", BLUE, round=False)
    large(176, "Node 4 writes", "one system call")
    for y0, words in ((44, "cut, each piece gets a header"), (132, "joined again")):
        p.arrow((left + 110, y0), (left + 110, y0 + 40), **WAY)
        p.text(left + 130, y0 + 11, words, 16, INK, "left")
    return p


@drawing
def runs():
    p = Page()
    S, GAP = 62, 10
    left = 200

    def packet(x, y):
        p.box(x, y, 44, 26, "", BLUE, round=False)

    p.text(0, 8, "One by one", 18, INK, "left")
    p.text(0, 30, "8 messages, 8 places", 16, MUTED, "left")
    for i in range(8):
        p.box(left + i * (S + GAP), 0, S, 54, "", PURPLE)
        packet(left + i * (S + GAP) + 9, 14)
    p.text(0, 104, "As a run", 18, INK, "left")
    p.text(0, 126, "1 message, 1 place", 16, MUTED, "left")
    p.box(left, 86, 8 * 48 + 20, 72, "", PURPLE)
    for i in range(8):
        packet(left + 12 + i * 48, 122)
    p.text(left + 12, 94, "same flow, same route", 16, PURPLE[1], "left")
    for i in range(2):
        p.box(left + 8 * 48 + 20 + GAP + i * (S + GAP), 96, S, 54, "free", PLAIN, dashed=True)
    return p


@drawing
def turns():
    p = Page()
    left, H, packets, pause = 176, 44, 46, 26
    p.text(0, 0, "32 in a turn", 18, INK, "left")
    p.text(0, 22, "8 pauses", 16, MUTED, "left")
    p.text(0, 78, "256 in a turn", 18, INK, "left")
    p.text(0, 100, "1 pause", 16, MUTED, "left")
    for i in range(8):
        x = left + i * (packets + pause)
        p.box(x, 0, packets, H, "32", BLUE, round=False)
        p.box(x + packets, 0, pause, H, "", ORANGE, round=False)
    p.box(left, 78, 8 * packets, H, "256", BLUE, round=False)
    p.box(left + 8 * packets, 78, pause, H, "", ORANGE, round=False)
    p.text(left + 8 * packets + pause + 14, 91, "time for more packets", 16, MUTED, "left")
    p.box(left, 144, 18, 18, "", BLUE, round=False)
    p.text(left + 26, 143, "sends packets", 16, MUTED, "left")
    p.box(left + 170, 144, 18, 18, "", ORANGE, round=False)
    p.text(left + 196, 143, "lets the others run", 16, MUTED, "left")
    return p


@drawing
def datagrams():
    p = Page()
    left, w, H, gap = 176, 12, 40, 16

    def call(x, y, n):
        for i in range(n):
            p.box(x + i * w, y, w, H, "", BLUE, round=False, width=1)
        p.text(x + n * w / 2, y + H + 6, str(n), 16, MUTED)

    p.text(0, 0, "10 in a call", 18, INK, "left")
    p.text(0, 22, "5 system calls", 16, MUTED, "left")
    x = left
    for n in (10, 10, 10, 10, 4):
        call(x, 0, n)
        x += n * w + gap
    p.text(0, 92, "44 in a call", 18, INK, "left")
    p.text(0, 114, "1 system call", 16, MUTED, "left")
    call(left, 92, 44)
    return p


@drawing
def wireguard_messages():
    p = Page()
    left, scale, H, gap = 200, 4.4, 40, 12
    p.text(0, 0, "2 turns with 64", 18, INK, "left")
    p.text(0, 22, "4 UDP messages", 16, MUTED, "left")
    p.text(0, 70, "1 turn with 128", 18, INK, "left")
    p.text(0, 92, "3 UDP messages", 16, MUTED, "left")
    for y, sizes in ((0, (49, 15, 49, 15)), (70, (49, 49, 30))):
        x = left
        for n in sizes:
            p.box(x, y, n * scale, H, str(n), BLUE, 18, round=False)
            x += n * scale + gap
    return p


if __name__ == "__main__":
    wanted = sys.argv[1] if len(sys.argv) > 1 else ""
    for name, draw in DRAWINGS.items():
        if wanted in name:
            draw().save(name)
