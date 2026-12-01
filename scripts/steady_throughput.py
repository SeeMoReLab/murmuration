#!/usr/bin/env python3
"""Steady throughput of a run: the requests completed between 10% and 90% of the run's requests done, divided by the
time between those two completions (the throughput of Tables 3 and 4). Leaving out the first and last 10% leaves out
the ramp-up and the drain of the requests still in flight at the end.

  python3 -I scripts/steady_throughput.py <run.jsonl | run dir>...

Each request completes at sent_at_ms + total_ms, measured from the run's first send. Also prints the whole-run rate,
every request over the time from the first send to the last completion.
"""
import glob
import json
import os
import sys


def rates(path):
    rs = [json.loads(line) for line in open(path) if line.strip()]
    t0 = min(r.get("sent_at_ms", 0) for r in rs)
    done = sorted(r.get("sent_at_ms", 0) + r["total_ms"] - t0 for r in rs if r.get("success"))
    lo, hi = int(0.1 * len(rs)), int(0.9 * len(rs))
    steady = None
    if lo >= 1 and len(done) >= hi and done[hi - 1] > done[lo - 1]:
        steady = (hi - lo) / ((done[hi - 1] - done[lo - 1]) / 1000)
    whole = len(rs) / (done[-1] / 1000) if done and done[-1] > 0 else None
    return len(rs), len(done), steady, whole


def jsonl_of(arg):
    if os.path.isdir(arg):
        name = os.path.basename(os.path.normpath(arg))
        path = os.path.join(arg, name + ".jsonl")
        if os.path.exists(path):
            return path
        found = [p for p in glob.glob(os.path.join(arg, "*.jsonl")) if not p.endswith(".epochs.jsonl")]
        if len(found) != 1:
            raise SystemExit(f"{arg}: no single run JSONL in it")
        return found[0]
    return arg


def main():
    if len(sys.argv) < 2:
        raise SystemExit(__doc__)
    fmt = lambda x: "-" if x is None else f"{x:.1f}"
    for arg in sys.argv[1:]:
        path = jsonl_of(arg)
        n, ok, steady, whole = rates(path)
        print(f"{path}: steady {fmt(steady)} req/s, whole run {fmt(whole)} req/s ({ok} of {n} succeeded)")


if __name__ == "__main__":
    main()
