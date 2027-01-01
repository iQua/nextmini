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
def owners():
    """One packet, three tasks, and what each of them owns."""
    p = Page()
    W, GAP, top = 184, 122, 30
    tasks = (
        ("Reads TUN", "the end that reads", "recent connections"),
        ("Processor", "the routes", "flows it has seen"),
        ("Link to node 2", "the queue", "the end that sends"),
    )
    for i, (name, *own) in enumerate(tasks):
        x = i * (W + GAP)
        p.box(x, top, W, 150, "", TASK)
        p.text(x + W / 2, top + 10, name, 18)
        for j, words in enumerate(own):
            p.box(x + 12, top + 44 + j * 50, W - 24, 40, words, GREEN)
        if i < 2:
            cx = x + W + (GAP - 48) / 2
            p.text(x + W + GAP / 2, top + 30, "channel", 16, PURPLE[1])
            for c in range(3):
                p.box(cx + c * 16, top + 58, 16, 32, "", BLUE if c == 1 else PURPLE, round=False)
            p.arrow((x + W + 3, top + 74), (cx - 3, top + 74), **WAY)
            p.arrow((cx + 51, top + 74), (x + W + GAP - 3, top + 74), **WAY)
    mid = W + GAP + W / 2
    p.box(mid - 110, 246, 220, 40, "Talks to the controller", TASK)
    p.arrow((mid, 243), (mid, top + 153), color=ORANGE[1], width=3)
    p.text(mid + 14, 202, "a new route", 16, ORANGE[1], "left")
    return p


@drawing
def route_copies():
    p = Page()
    W, GAP = 82, 14
    for left, title in ((0, "One table for all, with a lock"), (430, "A table for each processor")):
        p.text(left, 0, title, 18, INK, "left")
        for i in range(4):
            p.box(left + i * (W + GAP), 34, W, 40 if left == 0 else 104, "", TASK)
            p.text(left + i * (W + GAP) + W / 2, 44, f"Proc. {i + 1}", 16)
    xs = [i * (W + GAP) + W / 2 for i in range(4)]
    p.box(66, 142, 238, 44, "routes", ORANGE)
    for i, x in enumerate(xs):
        end = 110 + i * 50
        if i == 1:
            p.arrow((x, 77), (end, 139), **WAY)
        else:
            p.line((x, 77), (end, 139), color=ORANGE[1], dashed=True)
    p.text(185, 194, "processor 2 is at it, three wait", 16, ORANGE[1])
    for x in xs:
        p.box(430 + x - 33, 84, 66, 40, "routes", GREEN)
        p.arrow((430 + 185, 196), (430 + x, 141), color=BLUE[1], width=3)
    p.box(430 + 105, 198, 160, 36, "a new route", BLUE)
    return p


@drawing
def link_task():
    p = Page()

    def cells(x, y):
        for i in range(6):
            p.box(x + i * 18, y, 18, 36, "", PURPLE, round=False)

    p.text(0, 0, "Before: two tasks change one queue", 18, INK, "left")
    p.box(60, 34, 170, 60, "First task\nputs packets in", TASK)
    cells(310, 46)
    p.box(498, 34, 170, 60, "Second task\ntakes them out", TASK)
    p.arrow((2, 64), (57, 64), **WAY)
    p.arrow((233, 64), (307, 64), **WAY)
    p.arrow((421, 64), (495, 64), **WAY)
    p.arrow((671, 64), (726, 64), **WAY)
    p.text(364, 98, "shared counters, a bell,\na count of free places", 16, ORANGE[1])
    p.text(0, 166, "Now: one task owns it", 18, INK, "left")
    p.box(60, 198, 608, 92, "", TASK)
    p.text(145, 226, "takes them in", 16)
    cells(310, 218)
    p.text(583, 226, "sends them", 16)
    p.arrow((2, 236), (57, 236), **WAY)
    p.arrow((233, 236), (307, 236), **WAY)
    p.arrow((421, 236), (495, 236), **WAY)
    p.arrow((671, 236), (726, 236), **WAY)
    p.text(364, 262, "while a send waits, it goes on taking packets in", 16, GREEN[1])
    return p


@drawing
def small_task():
    """To scale: 330 pixels are one microsecond."""
    p = Page()
    left, scale = 150, 330
    parts = (("question", 0.65, ORANGE), ("choose", 0.41, BLUE), ("answer", 0.65, ORANGE))
    p.text(0, 9, "Ask a route task", 18, INK, "left")
    x = left
    for words, time, look in parts:
        p.box(x, 0, time * scale, 40, words, look, round=False)
        x += time * scale
    p.text(x + 10, 9, "1.71 µs", 18, ORANGE[1], "left")
    p.text(0, 69, "Own table", 18, INK, "left")
    p.box(left, 60, 0.41 * scale, 40, "choose", BLUE, round=False)
    p.text(left + 0.41 * scale + 10, 69, "0.41 µs", 18, BLUE[1], "left")
    return p


@drawing
def quic_threads():
    p = Page()
    W, GAP, H = 134, 32, 44
    tasks = (
        ("TUN reader", ORANGE), ("Processor", TASK), ("Link task", TASK), ("QUIC library", TASK), ("UDP socket", ORANGE),
    )

    def tasks_at(y):
        for i, (name, look) in enumerate(tasks):
            p.box(i * (W + GAP) + 8, y, W - 16, H, name, look)
        for i in range(4):
            x = i * (W + GAP) + W - 8
            p.arrow((x + 3, y + H / 2), (x + GAP + 13, y + H / 2), **WAY)

    p.text(0, 0, "On the workers: every task on any core", 18, INK, "left")
    for i in range(5):
        p.box(i * (W + GAP), 30, W, 96, "", PLAIN, dashed=True)
        p.text(i * (W + GAP) + W / 2, 38, f"core {i + 1}", 16, MUTED)
    tasks_at(68)
    p.text(0, 156, "Now: one thread for the link, one for TUN", 18, INK, "left")
    p.box(0, 186, W, 96, "", GREEN)
    p.text(W / 2, 194, "tun", 16, GREEN[1])
    p.box(W + GAP, 186, 4 * W + 3 * GAP, 96, "", GREEN)
    p.text(W + GAP + (4 * W + 3 * GAP) / 2, 194, "quic", 16, GREEN[1])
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


@drawing
def shared_buffer():
    p = Page()
    left, w, H = 220, 12, 44
    p.text(0, 0, "48 packets", 18, INK, "left")
    p.text(0, 22, "each with its own memory", 16, MUTED, "left")
    for i in range(48):
        p.box(left + i * w, 0, w - 4, H, "", BLUE, round=False, width=1)
    p.text(0, 76, "One buffer", 18, INK, "left")
    p.text(0, 98, "asked for once", 16, MUTED, "left")
    p.box(left - 4, 72, 48 * w + 4, H + 8, "", PLAIN, round=False)
    for i in range(48):
        p.box(left + i * w, 76, w - 4, H, "", BLUE, round=False, width=1)
    p.text(0, 156, "47 packets are gone", 18, INK, "left")
    p.text(0, 178, "the buffer stays", 16, MUTED, "left")
    p.box(left - 4, 152, 48 * w + 4, H + 8, "", PLAIN, round=False)
    p.box(left + 30 * w, 156, w - 4, H, "", ORANGE, round=False, width=1)
    return p


@drawing
def cold_memory():
    p = Page()
    for x, title in ((0, "Without a copy"), (424, "With a copy")):
        p.text(x, 0, title, 18, INK, "left")
        p.box(x, 34, 170, 200, "", PLAIN)
        p.text(x + 85, 44, "core 1", 16, MUTED)
        p.box(x + 250, 34, 122, 200, "", ORANGE)
        p.text(x + 311, 44, "core 2", 16, ORANGE[1])
        p.text(x + 311, 124, "busiest\nthread", 18, INK)
    spots = ((18, 70), (104, 102), (52, 134), (112, 166), (26, 198))
    for dx, y in spots:
        p.box(dx, y, 40, 26, "", BLUE, round=False)
        p.arrow((dx + 44, y + 13), (246, y + 13), color=INK)
    x = 424
    for i in range(5):
        p.box(x + 18, 80 + i * 26, 40, 26, "", BLUE, round=False)
        p.box(x + 112, 80 + i * 26, 40, 26, "", BLUE, round=False)
    p.arrow((x + 62, 145), (x + 108, 145), **WAY)
    p.arrow((x + 156, 145), (x + 246, 145), color=INK)
    return p


@drawing
def pages():
    p = Page()
    w = 12
    W, H, second = 32 * w, 16 * w, 32 * w + 28
    p.text(0, 0, "512 small pages, 512 stops", 18, INK, "left")
    p.box(0, 30, W, H, "", BLUE, round=False, width=1)
    for i in range(1, 32):
        p.line((i * w, 30), (i * w, 30 + H), color=BLUE[1], width=1)
    for i in range(1, 16):
        p.line((0, 30 + i * w), (W, 30 + i * w), color=BLUE[1], width=1)
    p.text(second, 0, "1 large page, 1 stop", 18, INK, "left")
    p.box(second, 30, W, H, "", BLUE, round=False)
    return p


@drawing
def splice():
    p = Page()
    for x, title, inside in ((0, "Copying", True), (424, "splice", False)):
        p.text(x + 184, 0, title, 18, INK)
        p.box(x, 32, 368, 84, "", GREEN)
        p.text(x + 14, 40, "node 2", 16, GREEN[1], "left")
        p.box(x, 136, 368, 92, "", PLAIN)
        p.text(x + 184, 144, "operating system", 16, MUTED)
        p.box(x + 14, 172, 92, 44, "socket", ORANGE)
        p.box(x + 262, 172, 92, 44, "socket", ORANGE)
        if inside:
            p.box(x + 138, 60, 92, 44, "memory", BLUE)
            p.arrow((x + 60, 168), (x + 60, 82), (x + 134, 82), **WAY)
            p.arrow((x + 234, 82), (x + 308, 82), (x + 308, 168), **WAY)
        else:
            p.box(x + 138, 172, 92, 44, "pipe", BLUE)
            p.arrow((x + 110, 194), (x + 134, 194), **WAY)
            p.arrow((x + 234, 194), (x + 258, 194), **WAY)
    return p


@drawing
def splice_effort():
    """To scale: 150 pixels are one second of CPU time for each gigabyte."""
    p = Page()
    left, scale = 92, 150
    rows = (("Copying", 1.02, 3.03, "4.05 s"), ("splice", 0.66, 2.81, "3.47 s"))
    for i, (name, relay, ends, total) in enumerate(rows):
        y = i * 62
        p.text(0, y + 9, name, 18, INK, "left")
        p.box(left, y, relay * scale, 40, "the relay", BLUE, round=False)
        p.box(left + relay * scale, y, ends * scale, 40, "both ends, with TUN", ORANGE, round=False)
        p.text(left + (relay + ends) * scale + 12, y + 9, total, 18, INK, "left")
    return p


@drawing
def results():
    p = Page()
    panels = (
        ("Gbit/s, longer is better", (17.11, 14.41, 16.62, 13.79), "{:.2f}"),
        ("CPU time per gigabyte, shorter is better", (1.74, 3.53, 1.94, 3.14), "{:.2f} s"),
        ("Typical ping, shorter is better", (0.80, 1.88, 0.91, 14.13), "{:.2f} ms"),
        ("Packets that TCP sent again, fewer is better", (175, 0, 13455, 544), "{:,}"),
    )
    p.box(0, 0, 24, 20, "", BLUE, round=False)
    p.text(32, 0, "Nextmini, a QUIC link", 16, INK, "left")
    p.box(220, 0, 24, 20, "", PURPLE, round=False)
    p.text(252, 0, "Tailscale", 16, INK, "left")
    for n, (title, values, form) in enumerate(panels):
        x, y = n % 2 * 414, 46 + n // 2 * 186
        p.text(x, y, title, 16, INK, "left")
        for i, value in enumerate(values):
            top = y + 30 + i * 29 + i // 2 * 12
            if i % 2 == 0:
                p.text(x, top + 16, ("one", "eight")[i // 2], 16, MUTED, "left")
            w = value / max(values) * 250
            if value:
                p.box(x + 48, top, w, 24, "", (BLUE, PURPLE)[i % 2], round=False)
            p.text(x + 48 + w + 8, top + 2, form.format(value), 16, INK, "left")
    return p


@drawing
def queue_length():
    p = Page()
    left, H = 150, 40
    for i, (places, wait) in enumerate((("1,000", 1.42), ("3,000", 3.43), ("10,000", 11.1))):
        y, w = i * 62, wait * 46
        p.text(left - 16, y + 9, f"{places} places", 18, INK, "right")
        p.box(left, y, w, H, "", PURPLE, round=False)
        p.text(left + w + 12, y + 9, f"{wait:.1f} ms", 18, PURPLE[1], "left")
    return p


@drawing
def reserve():
    p = Page()
    w, n, H = 15, 32, 48
    p.text(n * w / 2, 0, "1,000 places, all taken", 18, INK)
    for i in range(n):
        p.box(i * w, 30, w - 3, H, "", BLUE, round=False, width=1)
    x = n * w + 14
    p.box(x, 26, 8 * w + 5, H + 8, "", PLAIN, dashed=True, round=False)
    p.text(x + 62, 0, "256 in reserve", 18, INK)
    p.box(x + 4, 30, w - 3, H, "", ORANGE, round=False, width=1)
    p.box(x + 4 + w, 30, w - 3, H, "", ORANGE, round=False, width=1)
    p.box(664, 30, w - 3, H, "", ORANGE, round=False, width=1)
    p.arrow((659, 54), (625, 54), color=ORANGE[1], width=4)
    p.text(690, 44, "ping", 18, ORANGE[1], "left")
    p.box(664, 108, w - 3, H, "", BLUE, round=False, width=1)
    p.text(690, 122, "download", 18, BLUE[1], "left")
    p.arrow((659, 132), (560, 132), (560, 104), color=INK, width=4)
    p.text(548, 122, "dropped", 18, INK, "right")
    return p


@drawing
def in_flight():
    p = Page()
    left, H, ms = 158, 40, 8
    rows = (
        (0, "10 ms", "4 MiB", 1, 10),
        (64, "80 ms", "4 MiB", 1, 80),
        (128, "80 ms", "32 MiB", 8, 80),
    )
    for y, trip, limit, parcels, length in rows:
        p.text(0, y, f"{trip} round trip", 18, INK, "left")
        p.text(0, y + 22, f"{limit} on the way", 16, MUTED, "left")
        p.box(left, y, length * ms, H, "", PLAIN, dashed=True, round=False, width=1)
        for i in range(parcels):
            p.box(left + i * 10 * ms + 3, y + 5, 10 * ms - 6, H - 10, "4", BLUE, 16, round=False)
    return p


@drawing
def queue_bytes():
    p = Page()
    left, W, H = 190, 576, 44
    p.text(0, 0, "Pieces of 8 KiB", 18, INK, "left")
    p.text(0, 22, "64 places", 16, MUTED, "left")
    for i in range(64):
        p.box(left + i * 9, 0, 6, H, "", BLUE, round=False, width=1)
    p.text(0, 74, "Blocks of 256 KiB", 18, INK, "left")
    p.text(0, 96, "2 places", 16, MUTED, "left")
    for i in range(2):
        p.box(left + i * W / 2, 74, W / 2 - 3, H, "", BLUE, round=False)
    y = 74 + H + 16
    p.line((left, y), (left + W - 3, y), color=MUTED)
    for x in (left, left + W - 3):
        p.line((x, y - 5), (x, y + 5), color=MUTED)
    p.text(left + W / 2, y + 8, "512 KiB", 16, MUTED)
    return p


@drawing
def flows_to_processors():
    p = Page()
    looks = (BLUE, ORANGE, PURPLE)
    order = (0, 1, 0, 2, 1, 0, 2, 0, 1)
    p.text(0, 66, "Packets of three flows", 18, INK, "left")
    for i, flow in enumerate(order):
        p.box(i * 32, 98, 26, 44, str(order[: i + 1].count(flow)), looks[flow], 16, round=False)
    p.box(326, 90, 120, 60, "which flow?", TASK)
    p.arrow((292, 120), (322, 120), color=INK)
    counts = ((0,), (), (1, 2), ())
    for i, flows in enumerate(counts):
        y = i * 62
        p.box(520, y, 120, 46, f"processor {i + 1}", TASK)
        if flows:
            p.arrow((450, 120), (516, y + 23), color=INK)
        mine = [n for n in range(len(order)) if order[n] in flows]
        for k, n in enumerate(mine):
            label = str(order[: n + 1].count(order[n]))
            p.box(654 + k * 30, y + 3, 24, 40, label, looks[order[n]], 16, round=False)
        if not flows:
            p.text(654, y + 12, "free", 16, MUTED, "left")
    return p


@drawing
def max_mode():
    p = Page()
    looks = (BLUE, ORANGE, PURPLE, GREEN)
    for x, title in ((0, "Normal mode"), (424, "Max mode")):
        p.text(x, 0, title, 18, INK, "left")
        p.circle(x + 26, 106, 26, "1")
        p.circle(x + 346, 106, 26, "2")
    p.box(68, 88, 236, 36, "", PLAIN, round=False)
    for i in range(8):
        p.box(76 + i * 28.5, 94, 21, 24, "", looks[i % 4], round=False, width=1)
    p.text(186, 134, "one connection, one task", 16, MUTED)
    for row in range(4):
        y = 38 + row * 36
        p.box(492, y, 236, 28, "", PLAIN, round=False)
        for i in range(8):
            p.box(500 + i * 28.5, y + 4, 21, 20, "", looks[row], round=False, width=1)
    p.text(610, 186, "a connection and a task for each flow", 16, MUTED)
    return p


@drawing
def ticket():
    p = Page()
    for x, node in ((0, "1"), (336, "2"), (672, "4")):
        p.circle(x + 40, 106, 34, node)
    p.text(40, 0, "which path?\nonce for each flow", 16, INK)
    p.text(376, 0, "path 0?\nto node 4", 16, INK)
    p.text(712, 0, "that is me", 16, INK)
    for x in (40, 376, 712):
        p.line((x, 46), (x, 66), color=MUTED)
    for x in (80, 416):
        p.arrow((x, 106), (x + 252, 106), **WAY)
        p.box(x + 66, 78, 56, 56, "0", ORANGE, 18, round=False)
        p.box(x + 122, 78, 76, 56, "packet", BLUE, 16, round=False)
    return p


@drawing
def coded_block():
    p = Page()
    left, w, H = 142, 14, 44
    whole = left + 33 * w + 16
    p.text(0, 0, "All pieces arrive", 18, INK, "left")
    p.text(0, 22, "join them", 16, MUTED, "left")
    for i in range(32):
        p.box(left + i * w, 0, w - 3, H, "", BLUE, round=False, width=1)
    p.text(whole, 11, "nothing to compute", 18, BLUE[1], "left")
    y = 76
    p.text(0, y, "Piece 7 is lost", 18, INK, "left")
    p.text(0, y + 22, "one extra piece", 16, MUTED, "left")
    for i in range(33):
        if i == 6:
            p.box(left + i * w, y, w - 3, H, "", PLAIN, dashed=True, round=False, width=1)
        else:
            p.box(left + i * w, y, w - 3, H, "", ORANGE if i == 32 else BLUE, round=False, width=1)
    p.text(whole, y, "compute twice:", 18, ORANGE[1], "left")
    p.text(whole, y + 24, "at node 1, at node 4", 16, MUTED, "left")
    return p


@drawing
def encoder():
    p = Page()
    left, us, H = 200, 0.066, 40
    p.text(0, 0, "Prepare each time", 18, INK, "left")
    p.text(0, 22, "8,000 µs", 16, MUTED, "left")
    for i in range(32):
        p.box(left + i * 250 * us, 0, 250 * us - 3, H, "", ORANGE, round=False, width=1)
    p.text(0, 68, "Prepare once", 18, INK, "left")
    p.text(0, 90, "290 µs", 16, MUTED, "left")
    p.box(left, 68, 250 * us - 3, H, "", ORANGE, round=False, width=1)
    p.box(left + 250 * us - 3, 68, 40 * us + 1, H, "", BLUE, round=False, width=1)
    return p


@drawing
def dropped():
    p = Page()
    zero, scale, H = 610, 9.5, 30
    rows = (
        ("One thread for all links of a relay", -27, "27% slower"),
        ("Packets over QUIC without a copy", -21, "21% slower"),
        ("WireGuard's queues on the workers", -12, "12% slower"),
        ("A message for each packet of a run", -8, "8% slower"),
        ("Measure the round trip all the time", -6, "6% slower"),
        ("Four receiving sockets", -4, "4% slower"),
        ("Larger share for each tree", 0, "no change"),
    )
    for i, (name, change, label) in enumerate(rows):
        y = i * 42
        p.text(0, y + 5, name, 16, INK, "left")
        if change:
            p.box(zero + change * scale, y, -change * scale, H, "", ORANGE, round=False)
        p.text(zero + 14, y + 4, label, 18, ORANGE[1] if change else MUTED, "left")
    p.line((zero, -6), (zero, len(rows) * 42 - 6), color=INK)
    return p


@drawing
def in_turns():
    p = Page()
    left, w, H = 190, 74, 44
    p.box(left + 4 * w - 4, -8, 4 * w + 4, 176, "", PLAIN, dashed=True)
    for y, title, note, order in (
        (0, "One after the other", "B looks slower", "AAAABBBB"),
        (76, "In turns", "both are hit alike", "ABABABAB"),
    ):
        p.text(0, y, title, 18, INK, "left")
        p.text(0, y + 22, note, 16, MUTED, "left")
        for i, name in enumerate(order):
            p.box(left + i * w, y, w - 8, H, name, BLUE if name == "A" else ORANGE, 18, round=False)
    p.text(left + 6 * w - 4, 134, "the machine has other work", 16, MUTED)
    return p


if __name__ == "__main__":
    wanted = sys.argv[1] if len(sys.argv) > 1 else ""
    for name, draw in DRAWINGS.items():
        if wanted in name:
            draw().save(name)
