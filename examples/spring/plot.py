"""Run `uv run --extra plots plot.py` to redraw Figures 3–7 in figures/ as SVGs."""

from __future__ import annotations

import csv
from pathlib import Path
from statistics import mean, median, stdev
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from matplotlib.axes import Axes
    from matplotlib.figure import Figure

DATA = Path(__file__).with_name("data")
type Row = dict[str, str]

INK = "#1c3348"
TEAL = "#008275"
BLUE = "#3973b8"
ORANGE = "#d27826"
PURPLE = "#8252a6"
PALETTE = [INK, BLUE, TEAL, ORANGE, PURPLE, "#bd4267"]


def read(filename: str) -> list[Row]:
    with (DATA / filename).open(newline="") as file:
        return list(csv.DictReader(file))


def values(rows: list[Row], column: str, **settings: str | int) -> list[float]:
    """Empty cells denote measurements that do not apply or were not logged."""
    return [
        float(row[column])
        for row in rows
        if row[column]
        and all(row[key] == str(value) for key, value in settings.items())
    ]


def rates(rows: list[Row], **settings: str | int) -> list[float]:
    return values(rows, "throughput_mbps", **settings)


def extra_percent(symbols: float) -> float:
    # A 500 MiB object has 4,000 blocks of 128 KiB, with 16 source symbols each.
    return 100 * symbols / (4000 * 16)


def bars(
    ax: Axes,
    samples: list[list[float]],
    color: str | list[str],
    label: str = "",
    offset: float = 0,
) -> None:
    """Plot the mean of the transfers and one sample standard deviation."""
    ax.bar(
        [i + offset for i in range(len(samples))],
        [mean(group) for group in samples],
        width=0.34 if offset else 0.64,
        color=color,
        yerr=[stdev(group) for group in samples],
        error_kw={"capsize": 2, "linewidth": 1, "ecolor": INK},
        label=label,
    )


def planner(rows: list[Row], fig: Figure) -> None:
    # As in Fig. 3, omit the source-only case, which always returns one star.
    sizes = [4, 6, 8, 10, 12]
    families = [
        ("source_side_egress_relays", "Source-side egress relays", BLUE),
        ("receiver_forwarding", "Receiver forwarding", ORANGE),
        ("both", "Both", TEAL),
    ]
    panels = [
        ("solve_s", "(a) Solve time (s)", 1),
        ("trees", "(b) Number of trees", 1),
        ("rho_cf_mbps", "(c) Planned rate (Gbps)", 1000),
    ]
    for ax, (field, title, scale) in zip(fig.axes, panels, strict=True):
        ax.set_title(title, loc="left")
        ax.set_xticks(range(len(sizes)), [str(n) for n in sizes])
        ax.set_xlabel("Receivers")
        for i, (family, label, color) in enumerate(families):
            heights = [
                median(values(rows, field, family=family, workers=n)) / scale
                for n in sizes
            ]
            x = [j + (i - 1) * 0.25 for j in range(len(sizes))]
            ax.bar(x, heights, width=0.23, color=color, label=label)
            if field == "solve_s":
                ax.text(x[0], 0.24, f"{heights[0]:.2f}", ha="center", rotation=90)
    fig.legend(
        *fig.axes[0].get_legend_handles_labels(), loc="outside upper center", ncols=3
    )


def buffers(rows: list[Row], fig: Figure) -> None:
    prune, speed, extras = fig.axes
    thresholds = [0, 1, 5, 10, 20, 30]
    capacities = [2**i for i in range(9)]
    x = range(len(capacities))
    prune.set_title("(a) Throughput at C = 1 (Mbps)", loc="left")
    prune.set_xlabel("Pruning threshold (Mbps)")
    prune.set_xticks(range(len(thresholds)), [str(t or "Full") for t in thresholds])
    bars(
        prune,
        [rates(rows, threshold_mbps=t, buffer_symbols=1) for t in thresholds],
        PALETTE,
    )

    speed.set_title("(b) Throughput (Mbps)", loc="left")
    extras.set_title("(c) Extra symbols (%)", loc="left")
    for ax in (speed, extras):
        ax.set_xticks(x, [str(c) for c in capacities])
        ax.set_xlabel("Buffer capacity C (symbols)")
    extras.set_yscale("log")
    extras.set_yticks([2, 5, 20, 100], ["2", "5", "20", "100"])
    extras.minorticks_off()
    for t, color, marker in zip(thresholds, PALETTE, "o^sDvP", strict=True):
        group = [r for r in rows if int(r["threshold_mbps"]) == t]
        samples = [rates(group, buffer_symbols=c) for c in capacities]
        speed.errorbar(
            x,
            [mean(s) for s in samples],
            yerr=[stdev(s) for s in samples],
            marker=marker,
            color=color,
            elinewidth=0.8,
            capsize=1.5,
        )
        # Each group of three transfers has only one detailed log.
        counts = [
            values(group, "extra_symbols", buffer_symbols=c)[0] for c in capacities
        ]
        extras.plot(
            x,
            [extra_percent(count) for count in counts],
            marker=marker,
            color=color,
            label=f"{str(t) + ' Mbps' if t else 'Full'} ({group[0]['trees']} trees)",
        )
    fig.legend(loc="outside upper center", ncols=3)


def local(rows: list[Row], fig: Figure) -> None:
    relay, step = fig.axes
    relay.set_title("(a) Relay scaling (Mbps)", loc="left")
    relay.set_xlabel("Source-side egress relays")
    ks = range(9)
    relay.set_xticks(ks)
    relay.set_yticks(range(0, 1601, 400))
    bars(relay, [rates(rows, relays=k) for k in ks], TEAL, "Spring")
    plans = [values(rows, "planned_mbps", relays=k)[0] for k in ks]
    relay.plot(ks, plans, color=PURPLE, marker="o", label="Planned rate")
    relay.axhline(
        1000, color=INK, linestyle="--", linewidth=1, label="1 Gbps worker ingress"
    )

    step.set_title("(b) Mid-transfer slowdown (Mbps)", loc="left")
    step.set_xlabel("Slow-tree capacity (Mbps)")
    targets = [10, 20, 40, 60]
    step.set_xticks(range(len(targets)), [str(t) for t in targets])
    fixed = [rates(rows, slow_mbps=t, method="Fixed stripes") for t in targets]
    spring = [rates(rows, slow_mbps=t, method="Spring") for t in targets]
    bars(step, fixed, BLUE, "Fixed stripes", -0.18)
    bars(step, spring, TEAL, offset=0.18)
    fig.legend(loc="outside upper center", ncols=4)
    gain = mean(spring[0]) / mean(fixed[0])
    step.text(0.18, mean(spring[0]) + 7, f"{gain:.2f}×", ha="center", weight="bold")


def wan_settings(rows: list[Row], fig: Figure) -> None:
    prune, relay = fig.axes
    prune.set_title("(a) Throughput with two relays (Mbps)", loc="left")
    prune.set_xlabel("Pruning threshold (Mbps)")
    thresholds = [0, 1, 10, 20, 30, 40, 50, 60, 70, 80]
    prune.set_xticks(range(len(thresholds)), [str(t or "Full") for t in thresholds])
    bars(prune, [rates(rows, panel="a", threshold_mbps=t) for t in thresholds], ORANGE)

    relay.set_title("(b) Throughput by relay count (Mbps)", loc="left")
    relay.set_xlabel("Source-side relays at a 50 Mbps cutoff")
    counts = [0, 2, 3, 4, 5]
    relay.set_xticks(range(len(counts)), [str(k) for k in counts])
    bars(relay, [rates(rows, panel="b", relays=k) for k in counts], BLUE)


def wan_delivery(rows: list[Row], fig: Figure) -> None:
    topology, delivery = fig.axes
    topology.set_title("(a) Throughput for 3 GiB (Mbps)", loc="left")
    methods = ["Direct star", "Relay star", "Single tree", "Spring"]
    topology.set_xticks(range(len(methods)), methods)
    bars(
        topology,
        [rates(rows, panel="a", method=m) for m in methods],
        ["#7b8e9f", ORANGE, PURPLE, TEAL],
    )

    delivery.set_title("(b) Throughput by object (Mbps)", loc="left")
    objects = ["3 GiB", "Qwen3-8B"]
    delivery.set_xticks([0, 1], ["3 GiB", "Qwen3-8B (16.39 GB)"])
    for name, color, offset in [("Cloudcast", BLUE, -0.18), ("Spring", TEAL, 0.18)]:
        groups = [rates(rows, panel="b", object=obj, method=name) for obj in objects]
        bars(delivery, groups, color, name, offset)
    fig.legend(loc="outside upper right", ncols=2)


def main() -> None:
    from matplotlib import rcParams
    from matplotlib.figure import Figure

    output = Path("figures")
    output.mkdir(exist_ok=True)
    rcParams.update(
        {
            "font.size": 9,
            "figure.constrained_layout.h_pad": 0.09,
            "figure.constrained_layout.w_pad": 0.12,
            "axes.titleweight": "bold",
            "axes.titlepad": 12,
            "axes.labelpad": 8,
            "axes.labelcolor": INK,
            "text.color": INK,
            "xtick.color": INK,
            "ytick.color": INK,
            "xtick.major.size": 0,
            "ytick.major.size": 0,
            "grid.color": "#dce4eb",
            "lines.markersize": 4,
            "legend.frameon": False,
            "legend.handlelength": 1.5,
            "legend.columnspacing": 1.4,
            "svg.fonttype": "none",
            "svg.hashsalt": "spring",
        }
    )
    for stem, count, draw in [
        ("fig3-planner", 3, planner),
        ("fig4-buffers", 3, buffers),
        ("fig5-local", 2, local),
        ("fig6-wan-settings", 2, wan_settings),
        ("fig7-wan-delivery", 2, wan_delivery),
    ]:
        fig = Figure(figsize=(4.25 * count, 3.4), layout="constrained")
        axes = [fig.add_subplot(1, count, i + 1) for i in range(count)]
        for ax in axes:
            ax.set_axisbelow(True)
            ax.grid(axis="y")
            ax.spines[:].set_visible(False)
        draw(read(f"{stem}.csv"), fig)
        if draw in (wan_settings, wan_delivery):
            for ax in axes:
                ax.set_ylim(0, 1650)
                ax.set_yticks(range(0, 1601, 400))
        path = output / f"{stem}.svg"
        fig.savefig(path, metadata={"Date": None})
        print(path)


if __name__ == "__main__":
    main()
