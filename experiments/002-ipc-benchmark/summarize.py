#!/usr/bin/env python3
"""Summarize several results-*.json files (repetitions) into markdown tables.

Each cell shows the median across runs, with min-max in brackets when runs differ.
Usage: python3 summarize.py results/results-A.json results/results-B.json ...
"""
import json
import statistics
import sys
from collections import defaultdict

PROFILE_ORDER = ["iex", "sip", "max", "idle", "smoke"]


def cell(values, fmt="{:.0f}"):
    med = statistics.median(values)
    lo, hi = min(values), max(values)
    text = fmt.format(med)
    if len(values) > 1 and fmt.format(lo) != fmt.format(hi):
        text += f" ({fmt.format(lo)}–{fmt.format(hi)})"
    return text


def main(paths):
    runs = defaultdict(list)
    transports = []
    for path in paths:
        with open(path) as f:
            for row in json.load(f):
                key = (row["profile"], row["transport"])
                runs[key].append(row)
                if row["transport"] not in transports:
                    transports.append(row["transport"])
    profiles = sorted({p for p, _ in runs}, key=lambda p: PROFILE_ORDER.index(p) if p in PROFILE_ORDER else 99)
    print(f"Runs per cell: {max(len(v) for v in runs.values())}. Cells: median (min–max across runs).\n")
    for profile in profiles:
        print(f"### Profile `{profile}`\n")
        if profile == "idle":
            print("| transport | CPU, % of one core (publisher + 3 subscribers + broker) |")
            print("|---|---|")
            for t in transports:
                rows = runs.get((profile, t))
                if rows:
                    print(f"| {t} | {cell([r['cpu_cores'] * 100 for r in rows], '{:.1f}')} |")
            print()
            continue
        print("| transport | lost | p50 µs | p99 µs | p99.9 µs | max µs | CPU cores | CPU µs per delivered msg | slowest subscriber msg/s |")
        print("|---|---|---|---|---|---|---|---|---|")
        for t in transports:
            rows = runs.get((profile, t))
            if not rows:
                continue
            print(
                "| {} | {} | {} | {} | {} | {} | {} | {} | {} |".format(
                    t,
                    cell([r["lost"] for r in rows]),
                    cell([r["p50_us"] for r in rows]),
                    cell([r["p99_us"] for r in rows]),
                    cell([r["p999_us"] for r in rows]),
                    cell([r["max_us"] for r in rows]),
                    cell([r["cpu_cores"] for r in rows], "{:.2f}"),
                    cell([r["cpu_us_per_delivered_msg"] for r in rows], "{:.1f}"),
                    cell([r["min_receive_rate"] for r in rows]),
                )
            )
        print()


if __name__ == "__main__":
    main(sys.argv[1:])
