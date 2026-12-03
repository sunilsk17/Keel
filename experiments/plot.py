#!/usr/bin/env python3
"""Draws the figures in docs/figures from the CSV files in experiments/results.

    python3 experiments/plot.py

Requires matplotlib and numpy.
"""

import csv
import os
import statistics
from collections import defaultdict

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.colors import LinearSegmentedColormap  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RESULTS = os.path.join(ROOT, "experiments", "results")
DOCS = os.path.join(ROOT, "docs", "figures")

SLOT = ["#257de0", "#f47230", "#00b894", "#f2a600"]
TEXT = "#191919"
TEXT2 = "#666666"
GRID = "#e6e6e6"
OFFERED = "#9a9a9a"
SHADE = "#f0f0f0"
BLUES = LinearSegmentedColormap.from_list(
    "blues", ["#f2f7fd", "#cce3fd", "#9dc8f7", "#6aabf1", "#338ced", "#2370cd", "#1757ac", "#0e3d7e"]
)

SYSTEM_COLOR = {"baseline": SLOT[0], "keel": SLOT[1]}
SYSTEM_LABEL = {"baseline": "Baseline", "keel": "Keel"}

plt.rcParams.update(
    {
        "font.family": "serif",
        "font.serif": ["Times", "Nimbus Roman", "Times New Roman", "DejaVu Serif"],
        "font.size": 8,
        "axes.labelsize": 8,
        "axes.titlesize": 8,
        "legend.fontsize": 7,
        "xtick.labelsize": 7,
        "ytick.labelsize": 7,
        "text.color": TEXT,
        "axes.labelcolor": TEXT,
        "axes.edgecolor": "#bdbdbd",
        "axes.linewidth": 0.6,
        "xtick.color": TEXT2,
        "ytick.color": TEXT2,
        "xtick.major.width": 0.6,
        "ytick.major.width": 0.6,
        "axes.grid": True,
        "grid.color": GRID,
        "grid.linewidth": 0.6,
        "grid.linestyle": "-",
        "axes.spines.top": False,
        "axes.spines.right": False,
        "legend.frameon": False,
        "lines.linewidth": 1.4,
        "lines.solid_capstyle": "round",
        "lines.solid_joinstyle": "round",
        "savefig.bbox": "tight",
        "savefig.pad_inches": 0.02,
    }
)

# Figure widths in inches.
COLUMN = 3.33
WIDE = 7.0


def read(name):
    path = os.path.join(RESULTS, name)
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def exists(name):
    """Whether a result file is present and not empty."""
    path = os.path.join(RESULTS, name)
    return os.path.exists(path) and os.path.getsize(path) > 0


def save(fig, name):
    os.makedirs(DOCS, exist_ok=True)
    fig.savefig(os.path.join(DOCS, name + ".png"), dpi=200)
    plt.close(fig)
    print("wrote", name)


def thousands(ax, axis="y"):
    fmt = matplotlib.ticker.FuncFormatter(lambda v, _: f"{v / 1000:g}k" if v >= 1000 else f"{v:g}")
    (ax.yaxis if axis == "y" else ax.xaxis).set_major_formatter(fmt)


# ---- timelines -------------------------------------------------------------


def wasted(r):
    """Commits that did no client any good: retries of writes that had
    already been applied, and writes whose client had stopped waiting."""
    return float(r["duplicates"]) + float(r["late"])


PAUSE_PANELS = [
    ("goodput", "Goodput\n(k ops/s)", 1000),
    ("attempts", "Requests sent\n(k ops/s)", 1000),
    ("leader_util", "Leader CPU\nbusy (fraction)", 1),
]
QUEUE_PANELS = [
    ("goodput", "Goodput\n(k ops/s)", 1000),
    ("client_queue", "Leader client\nqueue (k)", 1000),
    (wasted, "Wasted commits\n(k ops/s)", 1000),
]


def timeline(kind, window, event, panels=PAUSE_PANELS):
    runs = {s: read(f"timeline-{kind}-{s}.csv") for s in ("baseline", "keel")}
    fig, axes = plt.subplots(len(panels), 1, figsize=(COLUMN, 1.3 * len(panels)), sharex=True)
    for ax, (col, ylabel, scale) in zip(axes, panels):
        value = col if callable(col) else (lambda r, c=col: float(r[c]))
        ax.axvspan(window[0], window[1], color=SHADE, lw=0, zorder=0)
        if col == "goodput":
            rows = runs["baseline"]
            ax.plot([float(r["t"]) for r in rows], [float(r["offered"]) / scale for r in rows],
                    color=OFFERED, lw=0.8, zorder=1, label="Offered")
        for s, rows in runs.items():
            ax.plot([float(r["t"]) for r in rows], [value(r) / scale for r in rows],
                    color=SYSTEM_COLOR[s], label=SYSTEM_LABEL[s], zorder=2)
        ax.set_ylabel(ylabel)
        top = ax.get_ylim()[1]
        # A little room below zero keeps a collapsed series visible.
        ax.set_ylim(-0.03 * top, top)
        if col == "leader_util":
            ax.set_ylim(-0.03, 1.05)
    axes[0].text(sum(window) / 2, 1.02, event, transform=axes[0].get_xaxis_transform(),
                 ha="center", va="bottom", fontsize=7, color=TEXT2)
    handles, labels = axes[0].get_legend_handles_labels()
    order = [labels.index(x) for x in ("Baseline", "Keel", "Offered")]
    fig.legend([handles[i] for i in order], [labels[i] for i in order], loc="upper center",
               ncols=3, bbox_to_anchor=(0.55, 1.0), handlelength=1.4)
    axes[-1].set_xlabel("Time (s)")
    axes[-1].set_xlim(0, 30)
    fig.align_ylabels(axes)
    fig.tight_layout(rect=(0, 0, 1, 0.955), h_pad=0.5)
    return fig


# ---- metastability maps ----------------------------------------------------


def grid(rows, system):
    cells = defaultdict(list)
    for r in rows:
        if r["system"] == system:
            cells[(float(r["rate"]), float(r["duration_s"]))].append(float(r["ratio_after"]))
    rates = sorted({k[0] for k in cells})
    durs = sorted({k[1] for k in cells})
    z = [[statistics.mean(cells[(rate, d)]) if (rate, d) in cells else float("nan") for d in durs] for rate in rates]
    return rates, durs, z


# The randomized election timeout of the default configuration: 50 to 100
# ticks of 10 ms. Followers of a leader paused for less than the minimum
# never campaign.
ELECTION_TIMEOUT = (0.5, 1.0)


def metamap(name, title, systems=("baseline", "keel"), width=COLUMN):
    rows = read(name)
    fig, axes = plt.subplots(1, len(systems), figsize=(width, 2.05), sharey=True)
    im = None
    for ax, s in zip(axes, systems):
        rates, durs, z = grid(rows, s)
        im = ax.imshow([[min(v, 1.0) for v in row] for row in z], origin="lower", aspect="auto",
                       cmap=BLUES, vmin=0, vmax=1, interpolation="nearest")
        ax.set_xticks(range(len(durs)), [f"{d:g}" for d in durs], rotation=90)
        ax.set_yticks(range(len(rates)), [f"{r / 1000:g}k" for r in rates])
        ax.set_title(SYSTEM_LABEL[s], color=TEXT, pad=9 if title == "Pause" else 4)
        ax.set_xlabel(f"{title} duration (s)")
        ax.grid(False)
        for side in ("top", "right", "bottom", "left"):
            ax.spines[side].set_visible(False)
        ax.tick_params(length=0)
        # Mark the cells where the mean run never recovered.
        for i, row in enumerate(z):
            for j, v in enumerate(row):
                if v < 0.1:
                    ax.text(j, i, "×", ha="center", va="center", fontsize=6, color=TEXT2)
        if title == "Pause":
            # Bracket the pause durations that fall inside the election
            # timeout: shorter pauses never cause a failover, longer ones
            # always do.
            inside = [j for j, d in enumerate(durs) if ELECTION_TIMEOUT[0] <= d < ELECTION_TIMEOUT[1]]
            if inside:
                x0, x1 = inside[0] - 0.5, inside[-1] + 0.5
                y = len(rates) - 0.5
                ax.plot([x0, x0, x1, x1], [y + 0.15, y + 0.45, y + 0.45, y + 0.15], color=TEXT2,
                        lw=0.6, clip_on=False, solid_capstyle="butt")
                ax.text((x0 + x1) / 2, y + 0.55, "election timeout", ha="center", va="bottom",
                        fontsize=6, color=TEXT2, clip_on=False)
    axes[0].set_ylabel("Offered load (ops/s)")
    cb = fig.colorbar(im, ax=axes, fraction=0.05 if width == COLUMN else 0.025, pad=0.02)
    cb.set_label("Goodput / offered, last 5 s", fontsize=7)
    cb.outline.set_visible(False)
    cb.ax.tick_params(length=0, labelsize=6.5)
    return fig


# ---- steady state ----------------------------------------------------------


def steady():
    """Goodput and latency against offered load. The round-robin and
    priority inboxes are within 1% of the FIFO baseline everywhere, so the
    figure shows only the baseline and Keel."""
    rows = read("steady.csv")
    by = defaultdict(lambda: defaultdict(list))
    for r in rows:
        by[r["system"]][float(r["rate"])].append(r)
    fig, axes = plt.subplots(1, 2, figsize=(COLUMN, 1.95))
    rates = sorted({float(r["rate"]) for r in rows})
    axes[0].plot(rates, rates, color=OFFERED, lw=0.8, label="Offered")
    for s in ("baseline", "keel"):
        xs = sorted(by[s])
        good = [statistics.mean(float(r["goodput_after"]) for r in by[s][x]) for x in xs]
        p99 = [statistics.median(float(r["p99_after_ms"]) for r in by[s][x]) for x in xs]
        axes[0].plot(xs, good, color=SYSTEM_COLOR[s], label=SYSTEM_LABEL[s], marker="o", ms=2.5)
        keep = [(x, p) for x, p, g in zip(xs, p99, good) if g > 0]
        axes[1].plot([k[0] for k in keep], [k[1] for k in keep], color=SYSTEM_COLOR[s], marker="o", ms=2.5)
    axes[0].set_ylabel("Goodput (ops/s)")
    axes[0].set_ylim(-150, 6500)
    axes[1].set_ylabel("p99 latency (ms)")
    axes[1].set_yscale("log")
    for ax in axes:
        ax.set_xlabel("Offered load (ops/s)")
        ax.set_xticks([0, 5000, 10000])
        thousands(ax, "x")
    thousands(axes[0])
    # Above the panels, as in the timelines: inside, the legend would cover
    # the baseline's collapse.
    handles, labels = axes[0].get_legend_handles_labels()
    order = [labels.index(x) for x in ("Baseline", "Keel", "Offered")]
    fig.legend([handles[i] for i in order], [labels[i] for i in order], loc="upper center",
               ncols=3, bbox_to_anchor=(0.55, 1.0), handlelength=1.4)
    fig.tight_layout(rect=(0, 0, 1, 0.9), w_pad=1.2)
    return fig


# ---- ablation and client policies ------------------------------------------


ABLATION_LABEL = {
    "baseline": "Baseline", "K1": "K1 priority inbox", "K2": "K2 deadline drop", "K3": "K3 coalescing",
    "K4": "K4 admission", "K4+K5": "K4 + K5 retry hints", "keel-K1": "Keel without K1",
    "keel-K2": "Keel without K2", "keel-K3": "Keel without K3", "keel-K4": "Keel without K4",
    "keel-K5": "Keel without K5", "keel": "Keel",
}


def ablation():
    """Mean goodput ratio for each mechanism alone and for Keel without each
    mechanism: after a leader pause in four settings, and under sustained
    overload."""
    rows = read("ablation.csv")
    systems = list(dict.fromkeys(r["system"] for r in rows))
    panels = []
    for rate in sorted({float(r["rate"]) for r in rows}):
        for dur in sorted({float(r["duration_s"]) for r in rows}):
            sel = [r for r in rows if float(r["rate"]) == rate and float(r["duration_s"]) == dur]
            panels.append((f"{dur:g} s pause\n{rate / 1000:g}k ops/s", sel))
    if exists("ablation-overload.csv"):
        over = read("ablation-overload.csv")
        rate = float(over[0]["rate"])
        panels.append((f"No trigger\n{rate / 1000:g}k ops/s", over))
    fig, axes = plt.subplots(1, len(panels), figsize=(WIDE, 2.5), sharey=True)
    ys = list(range(len(systems)))[::-1]
    for ax, (title, sel) in zip(axes, panels):
        for y, s in zip(ys, systems):
            v = [min(float(r["ratio_after"]), 1.0) for r in sel if r["system"] == s]
            if not v:
                continue
            m = statistics.mean(v)
            color = SYSTEM_COLOR.get(s, OFFERED)
            ax.barh(y, m, height=0.62, color=color, lw=0)
            ax.text(m + 0.03, y, f"{m:.2f}", va="center", fontsize=6, color=TEXT)
        ax.set_xlim(0, 1.3)
        ax.set_xticks([0, 0.5, 1], ["0", "0.5", "1"])
        ax.set_title(title, color=TEXT, fontsize=7)
        ax.grid(axis="y", visible=False)
        ax.tick_params(axis="y", length=0)
        ax.axhline(5.5, color=GRID, lw=0.6)
    axes[0].set_yticks(ys, [ABLATION_LABEL.get(s, s) for s in systems])
    fig.tight_layout(w_pad=0.6, rect=(0, 0.04, 1, 1))
    fig.text(0.5, 0.01, "Goodput / offered, last 5 s (mean of seeds)", ha="center", va="bottom", fontsize=7)
    return fig


# Clients of the baseline back off; clients of Keel also honor hints. The
# policy colors follow the system colors for the two default pairings.
POLICIES = [("backoff", "Exponential backoff", SLOT[0]),
            ("pushback", "Backoff + retry hints", SLOT[1]),
            ("aggressive", "Aggressive (no backoff)", SLOT[2])]


def policies():
    rows = read("policies.csv")
    durs = sorted({float(r["duration_s"]) for r in rows})
    fig, axes = plt.subplots(len(durs), 2, figsize=(COLUMN, 1.2 * len(durs) + 0.5), sharex=True, sharey=True)
    for row, dur in zip(axes, durs):
        for ax, server in zip(row, ("baseline", "keel")):
            for pol, label, color in POLICIES:
                spec = server if (server, pol) == ("keel", "pushback") else f"{server}/{pol}"
                pts = defaultdict(list)
                for r in rows:
                    if r["system"] == spec and float(r["duration_s"]) == dur:
                        pts[float(r["rate"])].append(min(float(r["ratio_after"]), 1.0))
                if not pts:
                    continue
                xs = sorted(pts)
                ax.plot(xs, [statistics.mean(pts[x]) for x in xs], color=color, label=label, marker="o", ms=2.5)
            ax.set_ylim(-0.04, 1.08)
            thousands(ax, "x")
        row[0].set_ylabel(f"{dur:g} s pause\nGoodput / offered")
    for ax, server in zip(axes[0], ("baseline", "keel")):
        ax.set_title(f"{SYSTEM_LABEL[server]} servers", color=TEXT)
    for ax in axes[-1]:
        ax.set_xlabel("Offered load (ops/s)")
    handles, labels = [], []
    for ax in axes.flat:
        for h, lab in zip(*ax.get_legend_handles_labels()):
            if lab not in labels:
                handles.append(h)
                labels.append(lab)
    order = sorted(range(len(labels)), key=lambda i: ["aggressive", "backoff", "pushback"].index(
        next(p for p, lab, _ in POLICIES if lab == labels[i])))
    fig.legend([handles[i] for i in order], [labels[i] for i in order], loc="upper center", ncols=3,
               bbox_to_anchor=(0.53, 1.0), handlelength=1.2, columnspacing=0.8, fontsize=6.5)
    fig.align_ylabels(axes[:, 0])
    fig.tight_layout(rect=(0, 0, 1, 0.93), h_pad=0.6)
    return fig


# ---- real cluster ----------------------------------------------------------


REAL_PAUSES = [("shortpause", (10, 10.4), "0.4 s pause"), ("pause", (10, 12), "2 s pause")]


def real_rate(kind):
    rows = read(f"real/{kind}-baseline-1.csv")
    return statistics.mean(float(r["offered"]) for r in rows)


def real_pause():
    """Goodput of every real-cluster pause run: systems in rows, pause
    lengths in columns."""
    kinds = [k for k in REAL_PAUSES if exists(f"real/{k[0]}-baseline-1.csv")]
    fig, axes = plt.subplots(2, len(kinds), figsize=(WIDE if len(kinds) > 1 else COLUMN, 2.6),
                             sharex=True, squeeze=False)
    for col, (kind, window, label) in enumerate(kinds):
        rate = real_rate(kind)
        for row, s in enumerate(("baseline", "keel")):
            ax = axes[row][col]
            ax.axvspan(window[0], window[1], color=SHADE, lw=0, zorder=0)
            rep = 1
            while exists(f"real/{kind}-{s}-{rep}.csv"):
                rows = read(f"real/{kind}-{s}-{rep}.csv")
                t = [float(r["t"]) for r in rows]
                if rep == 1:
                    ax.plot(t, [float(r["offered"]) for r in rows], color=OFFERED, lw=0.8, zorder=1)
                ax.plot(t, [float(r["goodput"]) for r in rows], color=SYSTEM_COLOR[s], lw=1.0,
                        alpha=1.0 if rep == 1 else 0.5, zorder=2)
                rep += 1
            ax.set_ylim(bottom=0)
            thousands(ax)
            ax.set_title(f"{SYSTEM_LABEL[s]}, {label} at {rate / 1000:.1f}k ops/s ({rep - 1} runs)",
                         color=TEXT, loc="left", fontsize=7)
            if col == 0:
                ax.set_ylabel("Goodput (ops/s)")
        axes[-1][col].set_xlabel("Time (s)")
        axes[-1][col].set_xlim(0, 40)
    fig.align_ylabels(axes[:, 0])
    fig.tight_layout(h_pad=0.6, w_pad=1.2)
    return fig


def real_capacity():
    fig, ax = plt.subplots(figsize=(COLUMN, 1.8))
    rates_all = []
    series = [("baseline", "Baseline, real cluster", SLOT[0]), ("keel", "Keel, real cluster", SLOT[1]),
              ("keel-40ms", "Keel, 40 ms targets", SLOT[2])]
    for s, label, color in series:
        pts = []
        for rate in range(500, 20001, 500):
            name = f"real/steady-{s}-{rate}.csv"
            if not exists(name):
                continue
            rows = read(name)
            tail = [float(r["goodput"]) for r in rows if float(r["t"]) >= 5]
            pts.append((rate, statistics.mean(tail)))
        if pts:
            rates_all += [p[0] for p in pts]
            ax.plot([p[0] for p in pts], [p[1] for p in pts], color=color, marker="o", ms=2.5, label=label,
                    ls="-" if s != "keel-40ms" else (0, (3, 1.5)))
    if exists("steady.csv"):
        by = defaultdict(list)
        for r in read("steady.csv"):
            if r["system"] == "baseline":
                by[float(r["rate"])].append(float(r["goodput_after"]))
        xs = [x for x in sorted(by) if not rates_all or x <= max(rates_all)]
        ax.plot(xs, [statistics.mean(by[x]) for x in xs], color=TEXT2, lw=0.9, ls=(0, (1, 1.5)),
                label="Baseline, simulator")
    if rates_all:
        ax.plot([0, max(rates_all)], [0, max(rates_all)], color=OFFERED, lw=0.8)
    ax.set_xlabel("Offered load (ops/s)")
    ax.set_ylabel("Goodput (ops/s)")
    thousands(ax)
    thousands(ax, "x")
    ax.set_ylim(bottom=0)
    ax.legend(loc="upper left", handlelength=1.4)
    return fig


def main():
    if exists("timeline-pause-baseline.csv"):
        save(timeline("pause", (5, 7), "leader paused 2 s"), "timeline-pause")
    if exists("timeline-shortpause-baseline.csv"):
        save(timeline("shortpause", (5, 5.5), "leader paused 0.5 s", QUEUE_PANELS), "timeline-shortpause")
    if exists("map-pause.csv"):
        save(metamap("map-pause.csv", "Pause", width=WIDE), "map-pause")
    if exists("map-slowdisk.csv"):
        save(metamap("map-slowdisk.csv", "Slow disk"), "map-slowdisk")
    if exists("map-spike.csv"):
        save(metamap("map-spike.csv", "Spike"), "map-spike")
    if exists("steady.csv"):
        save(steady(), "steady")
    if exists("ablation.csv"):
        save(ablation(), "ablation")
    if exists("policies.csv"):
        save(policies(), "policies")
    if exists("real/pause-baseline-1.csv") or exists("real/shortpause-baseline-1.csv"):
        save(real_pause(), "real-pause")
    real = os.path.join(RESULTS, "real")
    if os.path.isdir(real) and any(n.startswith("steady-") for n in os.listdir(real)):
        save(real_capacity(), "real-capacity")


if __name__ == "__main__":
    main()
