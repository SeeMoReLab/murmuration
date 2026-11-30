#!/usr/bin/env python3
"""End-to-end client latency split into LLM time and the rest, per run and per request type.

For each bench JSONL (solo or consensus) and each type: mean / p50 / p95 of
  total    the client's end-to-end latency (total_us, else total_ms)
  LLM      LLM generation + LLM judge on the critical path (llm_gen_*, llm_judge_*)
  non-LLM  total - LLM, split (means only) into waits (grace / timeout waits), compute (phases' work) and
           outside phases (transport, failover waits, reply checks); a solo run's non-LLM time is all compute
Percentiles are each column's own, so they don't add up; means do.

  python3 -I scripts/latency_split.py <run.jsonl> [<run.jsonl> ...]
"""
import json
import sys


def pct(xs, q):
    s = sorted(xs)
    return s[max(0, -(-int(q * 1000) * len(s) // 1000) - 1)] if s else 0  # nearest rank


def us(r, k):
    v = r.get(k + "_us")
    return v if v is not None else 1000 * (r.get(k + "_ms") or 0)


def stats(xs, d=1):
    return f"{sum(xs) / len(xs) / 1000:.{d}f} / {pct(xs, .5) / 1000:.{d}f} / {pct(xs, .95) / 1000:.{d}f}"


for path in sys.argv[1:]:
    recs = [json.loads(l) for l in open(path) if l.strip()]
    solo = all(r.get("n") == 1 for r in recs)
    print(f"== {path}  ({'solo' if solo else 'consensus'}, {len(recs)} requests)")
    print(f"   {'type':13s} {'n':>5s}  {'total ms':>22s}  {'LLM ms':>22s}  {'non-LLM ms':>26s}   non-LLM means: waits + compute + outside")
    for t in ["all", "verification", "selection", "ranking"]:
        rs = [r for r in recs if t == "all" or r.get("mode") == t]
        if not rs:
            continue
        tot = [us(r, "total") for r in rs]
        llm = [us(r, "llm_gen") + us(r, "llm_judge") for r in rs]
        non = [a - b for a, b in zip(tot, llm)]
        m = lambda k: sum(us(r, k) for r in rs) / len(rs) / 1000
        wait, comp, other = m("wait"), m("compute"), m("other")
        if solo:  # older solo JSONL kept the non-LLM time as other: it is compute
            comp, other = comp + other, 0.0
        print(f"   {t:13s} {len(rs):5d}  {stats(tot):>22s}  {stats(llm):>22s}  {stats(non, 3):>26s}   "
              f"{wait:.3f} + {comp:.3f} + {other:.3f}")
    print("   (mean / p50 / p95)")
