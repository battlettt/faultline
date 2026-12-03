#!/usr/bin/env python3
"""Fail if the correct build gets slower or more wasteful than the saved baseline.

The other checks look for wrong data and for a cluster that stops. A mistake that only wastes
messages or time passes them all, so this compares total work and total events over fixed seeds.
Usage: check-cost.py [--bless]   (needs target/release/faultline)
"""
import json, os, subprocess, sys

BASE = "docs/results/cost-baseline.json"
SEEDS = "0..1000"
RUNS = [(p, r) for r in ("raft", "paxos", "vr") for p in ("mixed", "churn")] + [("old_entries", "raft")]
LESS_WORK, MORE_EVENTS = 0.98, 1.05

now = {}
for profile, protocol in RUNS:
    out = f"cost-{profile}-{protocol}.json"
    subprocess.run(
        ["./target/release/faultline", "sweep", "--seeds", SEEDS, "--profile", profile,
         "--protocol", protocol, "--out", out],
        check=True, stdout=subprocess.DEVNULL, timeout=900)
    s = json.load(open(out))[0]
    os.remove(out)
    now[f"{profile} {protocol}"] = {k: s[k] for k in ("ops_completed", "events")}

if "--bless" in sys.argv:
    json.dump(now, open(BASE, "w"), indent=1)
    print(open(BASE).read())
    sys.exit(0)

base = json.load(open(BASE))
bad = False
for k, b in base.items():
    work = now[k]["ops_completed"] / b["ops_completed"]
    events = now[k]["events"] / b["events"]
    wrong = work < LESS_WORK or events > MORE_EVENTS
    bad |= wrong
    print(f"{k}: work {work:.3f}, events {events:.3f}{'  TOO COSTLY' if wrong else ''}")
sys.exit(bad)
