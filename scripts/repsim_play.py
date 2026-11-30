#!/usr/bin/env python3
"""Replay a run's certified reputation with other rewards and penalties (a front end to cmd/repsim; builds bin/repsim).

  scripts/repsim_play.py <run dir> … [--set key=value …] [--scale node=k …] [--repeat N] [--window T] [--trace]

A run dir holds the run's *.epochs.jsonl and config.yaml. With none given, DEFAULT_RUNS (past runs under
experiments/final_runs/llm, no longer in the repo) is used.

  --set key=value   a reputation value, repeatable: participation_value, solution_value, protocol_penalty_value,
                    solution_penalty_value, gamma, delta, lambda, mu, pr_floor, pr_ceiling, sq_floor, sq_ceiling
  --scale node=k    multiply that node's penalty units by k in every epoch (rewards kept as recorded)
  --repeat N        play the run's epochs N times in a row
  --window T        memory.window (epochs in the score); default the run's config
  --trace           print every node's scores after every epoch

Prints per node: PR, SQ per family, R = PR + SQ per family, and its share of R per family.
"""
import argparse
import csv
import json
import os
import subprocess
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REPSIM = os.path.join(ROOT, "bin", "repsim")
DEFAULT_RUNS = [
    "experiments/final_runs/llm/exp6.2e_byz_exact_zone_r2",
    "experiments/final_runs/llm/exp6.3_byz_zone_fix_r5",
]
FAMS = ["verification", "selection", "ranking"]


def build():
    # (re)build bin/repsim when missing or older than its sources
    srcs = [os.path.join(ROOT, "cmd/repsim/main.go"), os.path.join(ROOT, "internal/node/repreplay.go"),
            os.path.join(ROOT, "internal/node/reputation.go")]
    if os.path.exists(REPSIM) and all(os.path.getmtime(REPSIM) >= os.path.getmtime(s) for s in srcs):
        return
    subprocess.run(["go", "build", "-o", REPSIM, "./cmd/repsim"], cwd=ROOT, check=True)


def epochs_file(run):
    # the run's <name>.epochs.jsonl
    for f in sorted(os.listdir(run)):
        if f.endswith(".epochs.jsonl"):
            return os.path.join(run, f)
    sys.exit(f"{run}: no *.epochs.jsonl")


def synth(src, scale, repeat, tmp):
    # the run's epochs, penalties scaled per node, played repeat times, renumbered 1, 2, …
    eps = [json.loads(l) for l in open(src) if l.strip()]
    out = os.path.join(tmp, "sim.epochs.jsonl")
    k = 0
    with open(out, "w") as f:
        for _ in range(repeat):
            for e in eps:
                e = json.loads(json.dumps(e))
                k += 1
                e["epoch"] = k
                for t in e.get("totals") or []:
                    m = scale.get(t["node"], 1.0)
                    t["xp"] = t.get("xp", 0) * m
                    for s in t.get("sq") or []:
                        s["x"] = s.get("x", 0) * m
                f.write(json.dumps(e) + "\n")
    return out, [e.get("proposer_id") for e in eps] * repeat


def replay(run, sets, scale, repeat, window):
    # run cmd/repsim with -trace; returns {epoch: {node: row}}
    with tempfile.TemporaryDirectory() as tmp:
        ep, proposers = synth(epochs_file(run), scale, repeat, tmp)
        tr = os.path.join(tmp, "trace.csv")
        args = [REPSIM, "-epochs", ep, "-config", os.path.join(run, "config.yaml"), "-trace", tr]
        for s in sets:
            args += ["-set", s]
        if window:
            args += ["-window", str(window)]
        p = subprocess.run(args, capture_output=True, text=True)
        if p.returncode:
            sys.exit(p.stderr or p.stdout)
        by = {}
        for r in csv.DictReader(open(tr)):
            by.setdefault(int(r["epoch"]), {})[int(r["node"])] = r
        return by, proposers, p.stdout


def units(stdout):
    # repsim's "units over the run" block
    lines = stdout.splitlines()
    for i, l in enumerate(lines):
        if l.startswith("units over the run"):
            j = i
            while j < len(lines) and lines[j].strip():
                j += 1
            return "\n".join(lines[i:j])
    return ""


def table(rows):
    # final scores, R and shares
    nodes = sorted(rows)
    R = {f: {n: float(rows[n]["pr"]) + float(rows[n]["sq_" + f]) for n in nodes} for f in FAMS}
    print(f"  {'node':>4} {'PR':>6} " + " ".join(f"{'SQ ' + f[:3]:>7}" for f in FAMS)
          + " " + " ".join(f"{'R ' + f[:3]:>7}" for f in FAMS) + "   share ver / sel / ran")
    for n in nodes:
        r = rows[n]
        sh = " / ".join(f"{100 * R[f][n] / sum(R[f].values()):5.1f}%" for f in FAMS)
        print(f"  {n:>4} {float(r['pr']):6.3f} " + " ".join(f"{float(r['sq_' + f]):7.3f}" for f in FAMS)
              + " " + " ".join(f"{R[f][n]:7.3f}" for f in FAMS) + f"   {sh}")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("runs", nargs="*", default=DEFAULT_RUNS)
    ap.add_argument("--set", action="append", default=[], metavar="key=value")
    ap.add_argument("--scale", action="append", default=[], metavar="node=k")
    ap.add_argument("--repeat", type=int, default=1)
    ap.add_argument("--window", type=int, default=0)
    ap.add_argument("--trace", action="store_true")
    a = ap.parse_args()
    scale = {int(k): float(v) for k, v in (s.split("=", 1) for s in a.scale)}
    build()
    for run in a.runs:
        run = run if os.path.isabs(run) else os.path.join(ROOT, run)
        by, proposers, out = replay(run, a.set, scale, a.repeat, a.window)
        print(f"== {os.path.basename(run.rstrip('/'))}  ({len(by)} epochs; "
              f"set: {', '.join(a.set) or 'run values'}; scale: {a.scale or 'none'}; repeat {a.repeat})")
        print(units(out))
        if a.trace:
            nodes = sorted(by[1])
            print("  epoch interval of  " + "  ".join(f"n{n}: PR    SQv   SQs   SQr " for n in nodes))
            for e in sorted(by):
                print(f"  {e:5d} {('node ' + str(proposers[e - 1])):>11}  " + "  ".join(
                    " ".join(f"{float(by[e][n][k]):5.2f}" for k in ("pr", "sq_verification", "sq_selection", "sq_ranking"))
                    + " " for n in nodes))
        print("  final:")
        table(by[max(by)])
        print()


if __name__ == "__main__":
    main()
