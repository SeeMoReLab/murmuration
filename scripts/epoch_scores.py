#!/usr/bin/env python3
"""Per-epoch reputation of a run, read from its nodes' message logs.

Every E-PRE-PREPARE in a message log (n<id>_log.txt[.gz]) carries the epoch
record ER_e with GS_e (each node's cp, PR and SQ per family after the epoch)
and TOT_e (the epoch's rewards and penalties per node, in units). An epoch
counts as stable when the logs hold 2f+1 E-COMMITs for its (view, epoch);
the record of that view is the certified one. Certified penalties, with
their instance and reason, come from the run's node log (<run>.log[.gz], or
raw/node<i>/node.log on a distributed run:
"[node i] EPOCH: e=E penalty TRACK on node O (instance p/n): reason").

usage: scripts/epoch_scores.py <run>.logs | <run dir> ...
writes <run>.epoch_scores.jsonl (one line per epoch) and
<run>.epoch_scores.csv (one row per epoch and node) next to it.
"""

import csv
import glob
import gzip
import json
import os
import re
import sys

LINE = re.compile(r"^\d+, (incoming|outgoing), (\w+)[^{]*?(\{.*\})\s*$")
PENALTY = re.compile(r"\[node (\d+)\] EPOCH: e=(\d+) penalty (\w+) on node (\d+) \(instance (\d+)/(\d+)\): (.*)$")


def opener(path):
    return gzip.open(path, "rt", errors="replace") if path.endswith(".gz") else open(path, errors="replace")


def records(obj):
    """Every epoch record (msg_type EPOCH/checkpoint) inside a decoded message."""
    if isinstance(obj, dict):
        if obj.get("msg_type") == "EPOCH/checkpoint":
            yield obj
        for v in obj.values():
            yield from records(v)
    elif isinstance(obj, list):
        for v in obj:
            yield from records(v)


def read_logs(paths):
    """(view, epoch) → record from the E-PRE-PREPAREs, and (view, epoch) → E-COMMIT voters."""
    recs, commits = {}, {}
    for path in paths:
        with opener(path) as f:
            for line in f:
                if "E-PRE-PREPARE" not in line and "E-COMMIT" not in line:
                    continue
                m = LINE.match(line)
                if not m:
                    continue
                try:
                    msg = json.loads(m.group(3))
                except json.JSONDecodeError:
                    continue
                kind = msg.get("msg_type", "")
                if kind.startswith("E-PRE-PREPARE"):
                    for rec in records(msg):
                        recs.setdefault((msg.get("view", 0), rec.get("epoch", 0)), rec)
                elif kind.startswith("E-COMMIT"):
                    key = (msg.get("view", 0), msg.get("epoch", 0))
                    commits.setdefault(key, set()).add(msg.get("node_id", 0))
    return recs, commits


def read_penalties(node_logs):
    """epoch → certified penalties, from the first node that logged them for that epoch."""
    out, by = {}, {}
    for path in node_logs:
        with opener(path) as f:
            for line in f:
                m = PENALTY.search(line)
                if not m:
                    continue
                node, e = int(m.group(1)), int(m.group(2))
                by.setdefault(e, {}).setdefault(node, []).append({
                    "track": m.group(3), "offender": int(m.group(4)),
                    "proposer_id": int(m.group(5)), "seq_num": int(m.group(6)), "reason": m.group(7).strip()})
    for e, nodes in by.items():
        out[e] = nodes[min(nodes)]
    return out


def run_paths(arg):
    """The run's message logs, the output prefix, and its node logs: <run>.log[.gz],
    else each node's raw/node<i>/node.log (distributed runs)."""
    arg = arg.rstrip("/")
    logs = sorted(glob.glob(os.path.join(arg, "**", "n*_log.txt*"), recursive=True))
    if arg.endswith(".logs"):
        prefix = arg[: -len(".logs")]
    else:
        prefix = os.path.join(arg, os.path.basename(arg))
    run_log = next((p for p in (prefix + ".log.gz", prefix + ".log") if os.path.exists(p)), None)
    node_logs = [run_log] if run_log else sorted(glob.glob(os.path.join(arg, "raw", "node*", "node.log*")))
    return logs, prefix, node_logs


def main(args):
    if not args:
        sys.exit(__doc__)
    for arg in args:
        logs, prefix, node_logs = run_paths(arg)
        if not logs:
            print(f"{arg}: no message logs", file=sys.stderr)
            continue
        recs, commits = read_logs(logs)
        penalties = read_penalties(node_logs)
        epochs = {}  # epoch → (view, record), the view with 2f+1 E-COMMITs, else the highest proposed
        for (view, e), rec in recs.items():
            n = len(rec.get("gs", []))
            stable = len(commits.get((view, e), ())) >= 2 * ((n - 1) // 3) + 1
            cur = epochs.get(e)
            if cur is None or (stable, view) > (cur[2], cur[0]):
                epochs[e] = (view, rec, stable)

        rows = []
        with open(prefix + ".epoch_scores.jsonl", "w") as out:
            for e in sorted(epochs):
                view, rec, stable = epochs[e]
                scores = [{"node": g.get("node_id", 0), "cp": int(g.get("cp", 0)), "pr": g.get("pr", 0),
                           "sq": {s["family"]: s.get("sq", 0) for s in g.get("sq", [])}} for g in rec.get("gs", [])]
                totals = [{"node": t.get("node_id", 0), "p": t.get("p", 0), "xp": t.get("xp", 0),
                           "s": {s["family"]: s.get("s", 0) for s in t.get("sq", [])},
                           "xs": {s["family"]: s.get("x", 0) for s in t.get("sq", [])}} for t in rec.get("totals", [])]
                out.write(json.dumps({"epoch": e, "view": view, "stable": stable,
                                      "proposer_id": rec.get("proposer_id", 0), "cp": int(rec.get("cp", 0)),
                                      "scores": scores, "totals": totals,
                                      "penalties": penalties.get(e, [])}) + "\n")
                tot = {t["node"]: t for t in totals}
                for s in scores:
                    t = tot.get(s["node"], {"p": 0, "xp": 0, "s": {}, "xs": {}})
                    row = {"epoch": e, "stable": int(stable), "proposer_id": rec.get("proposer_id", 0),
                           "node": s["node"], "pr": s["pr"]}
                    for fam in ("verification", "selection", "ranking"):
                        row["sq_" + fam] = s["sq"].get(fam, 0)
                    row["p"], row["xp"] = t["p"], t["xp"]
                    for fam in ("verification", "selection", "ranking"):
                        row["s_" + fam], row["x_" + fam] = t["s"].get(fam, 0), t["xs"].get(fam, 0)
                    rows.append(row)
        if rows:
            with open(prefix + ".epoch_scores.csv", "w", newline="") as f:
                w = csv.DictWriter(f, fieldnames=list(rows[0]))
                w.writeheader()
                w.writerows(rows)
        unstable = sum(1 for v in epochs.values() if not v[2])
        npen = sum(len(p) for p in penalties.values())
        print(f"{prefix}: {len(epochs)} epochs ({unstable} not stable in the logs), {npen} penalties"
              + ("" if node_logs else " (no node log)"))


if __name__ == "__main__":
    main(sys.argv[1:])
