#!/usr/bin/env python3
"""Render results/results.json as results/summary.png."""

import argparse
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch

BENCH = Path(__file__).resolve().parent
INK, MUTED, RULE, PAPER, CARD = "#14181f", "#5d6673", "#e3e6ea", "#f6f5f1", "#ffffff"
ICEPACK, ICEBERG, GOOD, BAD = "#1f6feb", "#9aa3ad", "#1a7f4b", "#b3261e"


def amount(value, unit):
    if unit == "MB":
        return f"{value / 1e6:,.0f} MB"
    if unit == "ms":
        return f"{value / 1000:,.1f} s" if value >= 10_000 else f"{value:,.0f} ms" if value >= 10 else f"{value:.1f} ms"
    if unit == "s":
        return f"{value:,.1f} s"
    return f"{value:,.0f}{unit}"


def panel(ax, title, note, icepack, iceberg, unit, log=False):
    ax.set_facecolor(CARD)
    values = [icepack, iceberg]
    bars = ax.barh([1, 0], values, color=[ICEPACK, ICEBERG], height=0.56, log=log)
    limit = max(values) * (60 if log else 1.75)
    ax.set_xlim((min(values) / 3 if log else 0), limit)
    for bar, value in zip(bars, values):
        ax.text(value * (1.25 if log else 1) + (0 if log else limit * 0.015),
                bar.get_y() + bar.get_height() / 2, amount(value, unit),
                va="center", ha="left", fontsize=15, color=INK, fontweight="bold")
    ax.set_yticks([1, 0], ["icepack", "Debezium\n+ Iceberg"], fontsize=13, color=INK)
    ax.set_xticks([])
    ax.minorticks_off()
    ax.tick_params(length=0)
    for side in ("top", "right", "bottom", "left"):
        ax.spines[side].set_visible(False)
    ax.set_title(title, loc="left", fontsize=17, fontweight="bold", color=INK, pad=24)
    ax.text(0, 1.03, note, transform=ax.transAxes, fontsize=11.5, color=MUTED, va="bottom")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results", type=Path, default=BENCH / "results" / "results.json")
    parser.add_argument("--out", type=Path, default=BENCH / "results" / "summary.png")
    args = parser.parse_args()
    r = json.loads(args.results.read_text())
    w, ingest, scan, crash = r["workload"], r["ingest"], r["scan_ms"], r["crash"]
    a, b = ingest["icepack"], ingest["iceberg"]

    plt.rcParams["font.family"] = "DejaVu Sans"
    fig = plt.figure(figsize=(10.8, 19.2), dpi=120, facecolor=PAPER)
    fig.text(0.06, 0.965, "icepack vs Debezium + Iceberg", fontsize=30, fontweight="bold", color=INK)
    fig.text(0.06, 0.944,
             f"{w['changes']:,} Postgres changes ({w['inserts']:,} inserts, {w['updates']:,} updates, "
             f"{w['deletes']:,} deletes)", fontsize=13.5, color=MUTED)
    fig.text(0.06, 0.929,
             f"Same Kafka topic of Debezium events for both. {r['environment']['cores']} cores, "
             f"{w['commit_interval_ms'] / 1000:g} s commit interval, median of {len(a['all_seconds'])} runs.",
             fontsize=13.5, color=MUTED)

    grid = fig.add_gridspec(4, 2, left=0.2, right=0.95, top=0.875, bottom=0.335,
                            hspace=0.95, wspace=0.75)
    panels = [
        ("Catch-up throughput", "changes per second, higher is better",
         a["changes_per_second"], b["changes_per_second"], "/s", False),
        ("Peak memory", "writer process vs Connect worker",
         a["peak_rss_bytes"], b["peak_rss_bytes"], "MB", False),
        ("CPU time", "core-seconds for the whole stream",
         a["cpu_seconds"], b["cpu_seconds"], "s", False),
        ("Files in the table", "data + delete files a reader opens",
         a["data_files"] + a["delete_files"], b["data_files"] + b["delete_files"], "", False),
        ("Full-table aggregate", "DuckDB, log scale",
         scan["full_aggregate"]["icepack"], scan["full_aggregate"]["iceberg"], "ms", True),
        ("One shop", "DuckDB, log scale",
         scan["one_shop"]["icepack"], scan["one_shop"]["iceberg"], "ms", True),
        ("One day by status", "DuckDB, log scale",
         scan["one_day_by_status"]["icepack"], scan["one_day_by_status"]["iceberg"], "ms", True),
        ("Table size on disk", "Parquet bytes, both compressed",
         a["table_bytes"], b["table_bytes"], "MB", False),
    ]
    for index, spec in enumerate(panels):
        panel(fig.add_subplot(grid[index // 2, index % 2]), *spec)

    box = fig.add_axes([0.06, 0.045, 0.88, 0.25])
    box.axis("off")
    box.add_patch(FancyBboxPatch((0, 0), 1, 1, boxstyle="round,pad=0,rounding_size=0.03",
                                 facecolor=CARD, edgecolor=RULE, linewidth=1.5,
                                 transform=box.transAxes))
    kills = crash["icepack"]["kills"]
    landed = sum(k["killed_while_running"] for k in kills)
    prefix = sum(k["matches_replay_prefix"] for k in kills)
    sink = crash["iceberg"]
    box.text(0.04, 0.86, "Crash test: kill -9 in the middle of a batch", fontsize=19,
             fontweight="bold", color=INK)
    lines = [
        (prefix == len(kills),
         f"icepack killed {landed} times mid-ingest. After every kill the table equalled\n"
         f"the first N changes replayed cleanly, where N is its committed offset."),
        (crash["icepack"]["matches_clean_replay"] and crash["icepack"]["matches_postgres"],
         f"After the last restart: {crash['icepack']['rows']:,} rows, identical to a run that was\n"
         f"never killed and to Postgres. No duplicate, no lost delete."),
        (sink["matches_postgres"],
         f"Iceberg sink killed {len(sink['kills'])} times: "
         + (f"{sink['rows']:,} rows, also identical to Postgres." if sink["matches_postgres"] else
            f"{sink['rows']:,} rows, {sink['rows_not_in_postgres']:,} not in Postgres,\n"
            f"{sink['postgres_rows_missing']:,} missing, {sink['duplicate_keys']:,} duplicate keys.")),
        (r["correctness"]["icepack_matches_postgres"] and r["correctness"]["iceberg_matches_postgres"],
         "Clean runs: both tables match Postgres row for row."),
    ]
    y = 0.70
    for ok, text in lines:
        box.text(0.04, y, "PASS" if ok else "FAIL", fontsize=13, fontweight="bold",
                 color=GOOD if ok else BAD, va="top")
        box.text(0.15, y, text, fontsize=13, color=INK, va="top", linespacing=1.45)
        y -= 0.115 + 0.075 * text.count("\n")
    fig.text(0.06, 0.018, f"icepack {r['environment']['icepack']}  |  {r['environment']['iceberg_sink']}",
             fontsize=10.5, color=MUTED)
    fig.savefig(args.out, facecolor=PAPER)
    print(args.out)


if __name__ == "__main__":
    main()
