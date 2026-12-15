#!/usr/bin/env python3
"""Summarize breakwater stage-2 result files into a markdown table.

Reads results/<scenario>-<mode>-run<i>.json (written by cmd/loadgen)
and reports, per cell, the median across runs of: admitted clients,
success %, over-admission, attempts, and client-side latency
p50/p95/p99 (all attempts). Every number comes from the files; this
script only aggregates. Also appends the failure-injection outcomes
when those files exist.

Usage: python3 scripts/summarize.py [results-dir]
Writes results/SUMMARY.md and prints it.
"""
import glob
import json
import os
import statistics
import sys

RESULTS = sys.argv[1] if len(sys.argv) > 1 else os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "..", "results")

CELLS = [
    ("steady", "Steady (20 clients, 20s)"),
    ("herd", "Herd (1200 at once, no retry)"),
    ("herd-retry-naive", "Herd + immediate retry (x5)"),
    ("herd-retry-backoff", "Herd + backoff+jitter (30s deadline)"),
]
MODES = ["baseline", "hardened"]


def load(scenario, mode):
    runs = []
    for path in sorted(glob.glob(os.path.join(
            RESULTS, f"{scenario}-{mode}-run*.json"))):
        with open(path) as f:
            runs.append(json.load(f))
    return runs


def med(runs, key):
    return statistics.median(r[key] for r in runs)


def med_lat(runs, key):
    return statistics.median(r["latency_ms_all_attempts"][key] for r in runs)


lines = []
lines.append("## Stage-2 summary (medians of 3 runs per cell)")
lines.append("")
lines.append("| Scenario | Mode | Admitted (of 1200) | Success % | Over-admission "
             "| Attempts | p50 ms | p95 ms | p99 ms |")
lines.append("|---|---|---|---|---|---|---|---|---|")
for scenario, label in CELLS:
    for mode in MODES:
        runs = load(scenario, mode)
        if not runs:
            continue
        if scenario == "steady":
            admitted = f"{med(runs, 'admitted_clients'):.0f} sessions"
            success = "n/a (looping)"
        else:
            admitted = f"{med(runs, 'admitted_clients'):.0f}"
            success = f"{med(runs, 'success_pct'):.1f}"
        lines.append(
            f"| {label} | {mode} | {admitted} | {success} "
            f"| {med(runs, 'over_admission'):.0f} "
            f"| {med(runs, 'attempts'):.0f} "
            f"| {med_lat(runs, 'p50'):.0f} | {med_lat(runs, 'p95'):.0f} "
            f"| {med_lat(runs, 'p99'):.0f} |")

for name, title in [("failover-dbkill-baseline", "DB kill — baseline"),
                    ("failover-dbkill-hardened", "DB kill — hardened"),
                    ("failover-nodedrop-hardened", "Node drop — hardened")]:
    path = os.path.join(RESULTS, name + ".json")
    if not os.path.exists(path):
        continue
    with open(path) as f:
        r = json.load(f)
    inj = r.get("injection", {})
    lines.append("")
    lines.append(f"### Failure injection: {title}")
    lines.append("")
    lines.append(f"- scenario {r['scenario']}, mode {r['mode']}: "
                 f"attempts {r['attempts']}, admitted {r['admitted_clients']} "
                 f"of {r['clients']}, over-admission {r['over_admission']}")
    for k, v in inj.items():
        lines.append(f"- {k}: {v}")

out = "\n".join(lines) + "\n"
with open(os.path.join(RESULTS, "SUMMARY.md"), "w") as f:
    f.write(out)
print(out)
