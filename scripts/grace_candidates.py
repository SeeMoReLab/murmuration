#!/usr/bin/env python3
"""Late candidates and rankings in selection / ranking rounds: those that arrived after the quorum (2f+1), during
the grace, and whether they changed the committed answer.

  scripts/grace_candidates.py <run>.jsonl …

Per committed selection / ranking request (its answering round):
  C        the candidates used (nodes[] with an answer); a peer's arrival from the prepare phase's responses, the
           proposer's from own_arrived_us (older JSONL: its inference_ms)
  late     a member of C arriving after the (2f+1)-th
  won      the late candidate's answer is the committed one
  decisive it won and no earlier member of C has the same text
Per committed ranking request, the same for the rank phase over L (every node not in excluded_rankers; the proposer's
own from own_arrived_us, older JSONL: judge_ms). With the record's rankings, the aggregation is re-run (weighted sum
of positions, lowest wins, ties to the lowest id) without the late candidate / late rankings: "changed" = another
winning answer.
"""
import json
import sys
from collections import Counter


def analyze(path):
    stats = {m: Counter() for m in ("selection", "ranking")}
    for line in open(path):
        r = json.loads(line)
        m = r.get("mode")
        if m not in stats or not r.get("success"):
            continue
        s = stats[m]
        s["committed"] += 1
        if m == "ranking":
            late_rankings(r, s)
        q = 2 * r["f"] + 1
        p = r["proposer_id"]
        prep = next((ph for ph in r.get("phases") or [] if ph["name"] == "prepare"), None)
        if prep is None:
            s["no_phases"] += 1
            continue
        arr = {x["node_id"]: x["arrived_us"] for x in prep.get("responses") or [] if x.get("valid")}
        cands = {nd["node_id"]: nd for nd in r.get("nodes") or [] if nd.get("answer")}
        if p in cands:
            if prep.get("own_in"):
                arr[p] = prep.get("own_arrived_us", 0)
            else:
                arr[p] = cands[p].get("inference_ms", 0) * 1000
                s["own_estimated"] += 1
        members = sorted((arr[i], i) for i in cands if i in arr)
        s[f"|C|={len(cands)}"] += 1
        if len(cands) < r["n"]:
            s["missing_one_or_more"] += 1
            if p not in cands:
                s["missing_own"] += 1
        if len(members) <= q:
            continue
        rankings = r.get("rankings") if m == "ranking" else None
        if rankings:
            s["cf_rounds"] += 1
            for _, i in members[q:]:
                w = aggregate(rankings, cands, drop_cand=i)
                if cands[w]["answer"] != r.get("answer"):
                    s["cf_changed"] += 1
                    s["cf_changed_own" if i == p else "cf_changed_peer"] += 1
        for k, (_, i) in enumerate(members[q:]):
            s["late"] += 1
            s["late_own" if i == p else "late_peer"] += 1
            text = cands[i]["answer"]
            if text == r.get("answer"):
                s["late_won"] += 1
                s["late_won_own" if i == p else "late_won_peer"] += 1
                earlier = {cands[j]["answer"] for _, j in members[: q + k]}
                if text not in earlier:
                    s["late_decisive"] += 1
                    s["late_decisive_own" if i == p else "late_decisive_peer"] += 1
        s["rounds_with_late"] += 1
    return stats


def aggregate(rankings, cands, drop_cand=None, drop_rankers=()):
    """The winner of the weighted sum of positions over rankings, as aggregateRankings."""
    ids = sorted(i for i in cands if i != drop_cand)
    total = {i: 0.0 for i in ids}
    for rk in sorted(rankings, key=lambda x: x["node_id"]):
        if rk["node_id"] in drop_rankers:
            continue
        order = [i for i in rk["order"] if i != drop_cand]
        for pos, i in enumerate(order):
            total[i] += rk["weight"] * pos
    best = None
    for i in ids:
        if best is None or total[i] < total[best]:
            best = i
    return best


def late_rankings(r, s):
    """Counts the rank phase's late rankings of committed ranking request r into s."""
    q, p, n = 2 * r["f"] + 1, r["proposer_id"], r["n"]
    rank = next((ph for ph in r.get("phases") or [] if ph["name"] == "rank"), None)
    if rank is None:
        return
    excluded = set(r.get("excluded_rankers") or [])
    arr = {x["node_id"]: x["arrived_us"] for x in rank.get("responses") or [] if x.get("valid")}
    if p not in excluded:
        if rank.get("own_in"):
            arr[p] = rank.get("own_arrived_us", 0)
        else:
            own = next((nd for nd in r.get("nodes") or [] if nd["node_id"] == p), {})
            arr[p] = own.get("judge_ms", 0) * 1000
            s["r_own_estimated"] += 1
    members = sorted((t, i) for i, t in arr.items() if i not in excluded)
    s["r_rounds"] += 1
    s[f"|L|={n - len(excluded)}"] += 1
    if p in excluded:
        s["r_missing_own"] += 1
    if len(members) <= q:
        return
    s["r_rounds_with_late"] += 1
    late = [i for _, i in members[q:]]
    for i in late:
        s["r_late"] += 1
        s["r_late_own" if i == p else "r_late_peer"] += 1
    rankings = r.get("rankings")
    if rankings:
        cands = {nd["node_id"]: nd for nd in r.get("nodes") or [] if nd.get("answer")}
        s["rcf_rounds"] += 1
        w = aggregate(rankings, cands, drop_rankers=set(late))
        if cands[w]["answer"] != r.get("answer"):
            s["rcf_changed"] += 1
            s["rcf_changed_own" if p in late else "rcf_changed_peer"] += 1


def pct(a, b):
    return f"{a} ({100 * a / b:.1f}%)" if b else str(a)


for path in sys.argv[1:]:
    print(path)
    for m, s in analyze(path).items():
        if not s["committed"]:
            continue
        c, L = s["committed"], s["late"]
        sizes = ", ".join(f"{k} {v}" for k, v in sorted(s.items()) if k.startswith("|C|="))
        est = f"; own arrival estimated in {s['own_estimated']}" if s["own_estimated"] else ""
        print(f"  {m}: {c} committed; {sizes}; own left out {s['missing_own']}{est}")
        print(f"    late candidate added in the grace: {pct(s['rounds_with_late'], c)} of rounds"
              f" (own {s['late_own']}, peer {s['late_peer']})")
        print(f"    late candidate won:                {pct(s['late_won'], L)} of those"
              f" (own {s['late_won_own']}, peer {s['late_won_peer']});"
              f" {pct(s['late_won'], c)} of rounds")
        print(f"    won with an answer no earlier candidate had (changed the winner):"
              f" {pct(s['late_decisive'], L)} (own {s['late_decisive_own']}, peer {s['late_decisive_peer']});"
              f" {pct(s['late_decisive'], c)} of rounds")
        if s["cf_rounds"]:
            print(f"    without it the aggregation picks another answer:"
                  f" {pct(s['cf_changed'], s['cf_rounds'])} of the rounds with one"
                  f" (own {s['cf_changed_own']}, peer {s['cf_changed_peer']}); {pct(s['cf_changed'], c)} of rounds")
        if m == "ranking" and s["r_rounds"]:
            lsizes = ", ".join(f"{k} {v}" for k, v in sorted(s.items()) if k.startswith("|L|="))
            est = f"; own arrival estimated in {s['r_own_estimated']}" if s["r_own_estimated"] else ""
            print(f"    rank phase: {lsizes}; own ranking left out {s['r_missing_own']}{est}")
            print(f"    late ranking added in the grace:   {pct(s['r_rounds_with_late'], s['r_rounds'])} of rounds"
                  f" (own {s['r_late_own']}, peer {s['r_late_peer']})")
            if s["rcf_rounds"]:
                print(f"    without it the aggregation picks another answer:"
                      f" {pct(s['rcf_changed'], s['rcf_rounds'])} of the rounds with one"
                      f" (own {s['rcf_changed_own']}, peer {s['rcf_changed_peer']}); {pct(s['rcf_changed'], c)} of rounds")
            else:
                print("    effect on the winner: not in this JSONL (no rankings recorded)")
