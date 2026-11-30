#!/usr/bin/env python3
"""Experiment 2 per benchmark: a benchmark's whole source (or a sample of it) as one test set.

Frozen copy (datasets/reproduce/code/); reproduce.py runs it from <work_dir>/llmbft/datasets/final_LLM_run_datasets/.

  exp2.1_gsm8k_test_1319.jsonl         its main test set (the socratic copies of the same questions left out)
  exp2.1_gsm8k_test_1000.jsonl         1,000 of it, drawn at random (SEED)
  exp2.1_math_test_5000.jsonl          its test split, all 7 subjects
  exp2.1_math_test_1000.jsonl          20% of it, each of the 7 subjects keeping its share, drawn at random within
                                       it (SEED), in file order
  exp2.1_math_level1-3_test_1000.jsonl 1,000 of its Level 1–3 problems (2,462), each level × subject keeping its
                                       share, drawn at random within it (SEED); "_tag" names a variant
  exp2.1_squad_validation_10570.jsonl  its validation split (SQuAD's dev set: no test split is public)
  exp2.1_squad_validation_1057.jsonl   10% of it, drawn at random (SEED), in file order
  exp2.1_squad_validation_1000.jsonl   1,000 of it, the same draw's first 1,000: a subset of the 1,057
  exp2.1_gsm8k_platinum_test_1209.jsonl   GSM8K-Platinum (madrylab): gsm8k's test set, mislabelled answers revised,
                                       ambiguous or flawed questions removed; dataset gsm8k (its scorer and rule)
  exp2.1_gsm8k_platinum_test_1000.jsonl   1,000 of it, drawn at random (SEED)
  exp2.2_bigobench_test_556.jsonl      both test sets (time 311, space 245 more), each problem_id once
  exp2.2_coffe_all_756.jsonl           function level 398, file level 358 (no split upstream)
  exp2.2_effibench_train_1000.jsonl    its one split
  exp2.2_mercury_train-eval_1887.jsonl train 1631, eval 256 (2 rows have no description)
  exp2.2_mercury_train-eval_1000.jsonl 1,000 of them, each difficulty keeping its share, drawn at random within it
  exp2.2_mercury_easy_train-eval_534.jsonl, exp2.2_mercury_medium_train-eval_….jsonl, exp2.2_mercury_hard_train-eval_306.jsonl
                                       every Easy / Medium / Hard problem
                                       (a filter on one named value, here difficulty, goes into the name)
  exp2.2_mercury_medium_train-eval_1000.jsonl  1,000 of its Medium problems, train and eval keeping their shares,
                                       drawn at random within each
  exp2.3_mt_bench_101_all_1388.jsonl   its 13 tasks (no split upstream)
  exp2.3_mt_bench_101_all_1000.jsonl   1,000 of them, each task keeping its share, drawn at random within it
  exp2.3_soda_eval_test_1224.jsonl     10% of its test split (12,237), drawn at random (SEED), in file order
  exp2.3_soda_eval_test_1000.jsonl     1,000 of it, the same draw's first 1,000: a subset of the 1,224
  exp2.3_wildbench_test_1024.jsonl     WildBench v2 (its one split), multi-turn tasks as a conversation
  exp2.3_wildbench_test_634.jsonl      … without primary tag Coding & Debugging, Reasoning or Math

The name ends with the upstream split(s) the tasks come from (all: the source has no split) and the task count.
The rows are build_prompts.py's for that benchmark (datasets/<family>/<benchmark>.jsonl), every row it builds —
also a row whose prompt another row already has (prompts.jsonl keeps only the first): bigobench's 8 Div. 1 /
Div. 2 copies, mt_bench_101's 1. Those get sample_id <benchmark>-src<upstream id>; the others keep their
prompts.jsonl id and its text (what the profiling runs sent; a row whose source text differs since — gsm8k's
first test question, a straight apostrophe there — is listed in the manifest). The prompt is the one experiment 2 sent: selection, the Goal detail and the trace-by-hand
sentence cut (LLM_api_check/build_selection_set.py), then SELECTION_HINT (build.py selection_task); ranking,
build.py ranking_task; verification, build.py verification_task (squad's "Answer:" cue → SPAN_REPLY, gold the
row's gold_answer). The source's groups (subset / split) spread evenly through the run, each in file order;
clients 25 / 25 / 25 / 25 (build.py label). Checks every prompt against prompts.jsonl and against the ones
exp2.2_selection.jsonl / exp2.3_ranking.jsonl sent. Updates their entries in manifest_benchmarks.json; no other
test set is removed.

  python3 -I datasets/final_LLM_run_datasets/build_benchmark_all.py [benchmark …]
"""
import json
import os
import random
import re
import sys
from collections import Counter

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
sys.path.insert(0, HERE)
sys.path.insert(0, os.path.join(ROOT, "datasets"))
sys.path.insert(0, os.path.join(ROOT, "LLM_api_check"))
import build_prompts  # noqa: E402
from build import SEED, SPLITS, label, ranking_task, selection_task, spread, verification_task  # noqa: E402
from build_selection_set import GOAL_DETAIL, TRACE_SENTENCE  # noqa: E402

# benchmark → (experiment, type, family, build_prompts generator)
BENCHMARKS = {
    "gsm8k": ("exp2.1", "verification", "deterministic", build_prompts.gsm8k),
    "math": ("exp2.1", "verification", "deterministic", build_prompts.math_),
    "squad": ("exp2.1", "verification", "deterministic", build_prompts.squad),
    "gsm8k_platinum": ("exp2.1", "verification", "deterministic", build_prompts.gsm8k_platinum),
    "bigobench": ("exp2.2", "selection", "efficiency", build_prompts.bigobench),
    "coffe": ("exp2.2", "selection", "efficiency", build_prompts.coffe),
    "effibench": ("exp2.2", "selection", "efficiency", build_prompts.effibench),
    "mercury": ("exp2.2", "selection", "efficiency", build_prompts.mercury),
    "mt_bench_101": ("exp2.3", "ranking", "open_ended", build_prompts.mt_bench_101),
    "soda_eval": ("exp2.3", "ranking", "open_ended", build_prompts.soda_eval),
    "wildbench": ("exp2.3", "ranking", "open_ended", build_prompts.wildbench),
}
# WildBench's primary tags but code, reasoning and math (as chatbot_arena leaves out code, reasoning, facts)
WILDBENCH_NO_CODE_REASONING_MATH = frozenset({
    "Information seeking", "Creative Writing", "Planning", "Editing", "Data Analysis", "Role playing",
    "Brainstorming", "Advice seeking"})
# benchmark → its test sets, each (the source fields a row must have — a set: one of its values —, the share
# (an int > 1: that many rows) of those rows taken — 1: all,
# else drawn at random[, a source field each of whose values keeps that share of its rows: largest remainder,
# drawn within each]); others: one, every row
VARIANTS = {"gsm8k": [({"subset": "main", "split": "test"}, 1.0), ({"subset": "main", "split": "test"}, 1000)],
            "math": [({"split": "test"}, 1.0), ({"split": "test"}, 0.20, "subset"),
                     ({"split": "test", "level": frozenset({"Level 1", "Level 2", "Level 3"}), "_tag": "level1-3"}, 1000,
                      ("level", "subset"))],
            "squad": [({"split": "validation"}, 1.0), ({"split": "validation"}, 0.10), ({"split": "validation"}, 1000)],
            "gsm8k_platinum": [({"split": "test"}, 1.0), ({"split": "test"}, 1000)],
            "mercury": [({}, 1.0), ({}, 1000, "difficulty"), ({"difficulty": "Easy"}, 1.0), ({"difficulty": "Medium"}, 1.0),
                        ({"difficulty": "Medium"}, 1000, "split"), ({"difficulty": "Hard"}, 1.0)],
            "mt_bench_101": [({}, 1.0), ({}, 1000, "subset")],
            "soda_eval": [({"split": "test"}, 0.10), ({"split": "test"}, 1000)],
            "wildbench": [({"split": "test"}, 1.0),
                          ({"split": "test", "primary_tag": WILDBENCH_NO_CODE_REASONING_MATH}, 1.0)]}
# Commented out: one test set per benchmark (VARIANTS lists several).
# SAMPLE = {"gsm8k": ({"subset": "main", "split": "test"}, 1.0),
#           "math": ({"split": "test"}, 0.20, "subset"),
#           "squad": ({"split": "validation"}, 0.10),
#           "soda_eval": ({"split": "test"}, 0.10)}
# benchmark → sample_id → why it is left out: a flawed problem (no correct answer from the problem as stated),
# swapped for another of the pool in sampled variants (select); whole-pool variants keep it
EXCLUDE = {
    "gsm8k_platinum": {
        "gsm8k_platinum-000584": "flawed: Bill buys a towing package whose price is never given; the gold (43,500) "
                                 "leaves it out, the models answer 'cannot be determined' (Platinum status consensus; "
                                 "the same question failed in both gsm8k runs, task 487)",
        "gsm8k_platinum-000950": "ambiguous: Jim's college loans — 'earn the money equivalent to the loans and the money "
                                 "lost' reads as total income ($300,000 at $75,000 a year: 4, the label, Platinum "
                                 "status verified) or the degree's extra income ($50,000 a year: 6, what gsm8k's own "
                                 "worked solution computes); the models split 4 / 6 (task 798; gsm8k task 789 in both "
                                 "earlier gsm8k runs)",
    },
    "squad": {
        "squad-002231": "flawed: 'What fueled Luther's concept of Christ and His Salvation?' — the passage says only "
                        "that his railing against the sale of indulgences was based on that concept; the gold ('sale "
                        "of indulgences') reverses it, and the models split between it and 'Luther's rediscovery of "
                        "Christ and His salvation' (squad 1,000 task 206: failed over at 19 s, a non-gold commit at "
                        "40 s, never committed in the third run)",
    },
}
# benchmark → the Go suite its tasks name as dataset (its validator rule and scorer), when not its own name
DATASET_NAME = {"gsm8k_platinum": "gsm8k"}
SENT = {"verification": "exp2.1_verification.jsonl.replaced", "selection": "exp2.2_selection.jsonl",
        "ranking": "exp2.3_ranking.jsonl"}
SPLIT_ORDER = ("train", "validation", "val", "eval", "test")  # how a name lists several splits


def source_key(src):
    """A source row's subset, split and upstream id (prompts.jsonl drops empty fields); rows without an id share
    one, told apart by their order."""
    return src.get("subset") or None, src.get("split") or None, str(src["benchmark_id"])


def stratum_counts(sizes, total):
    """total split over groups in proportion to their sizes (largest remainder; ties to the earlier group)."""
    whole = sum(sizes.values())
    exact = {g: total * n / whole for g, n in sizes.items()}
    out = {g: int(x) for g, x in exact.items()}
    for g in sorted(sizes, key=lambda g: -(exact[g] - out[g]))[:total - sum(out.values())]:
        out[g] += 1
    return out


def straight_quotes(s):
    """s with curly quotes made straight: the only way a prompts.jsonl row may differ from its source."""
    return s.translate(str.maketrans({"’": "'", "‘": "'", "“": '"', "”": '"'}))


def split_name(splits):
    """The file-name part for the upstream splits the tasks come from: all when the source has none."""
    if not splits:
        return "all"
    return "-".join(sorted(splits, key=lambda s: (SPLIT_ORDER.index(s) if s in SPLIT_ORDER else len(SPLIT_ORDER), s)))


def task_for(kind, sid, src, prompt, gold):
    if kind == "verification":
        return verification_task({"id": sid, "source": src, "prompt": prompt, "gold_answer": gold})
    if kind == "selection":
        return selection_task({"id": sid, "source": src, "prompt": TRACE_SENTENCE.sub("", GOAL_DETAIL.sub("", prompt))})
    return ranking_task({"id": sid, "source": src, "prompt": prompt})


def build(bench, manifest):
    """Every VARIANTS test set of bench; no other file is touched."""
    exp, kind, family, gen = BENCHMARKS[bench]
    known, seen = {}, Counter()  # (subset, split, upstream id, k-th such row) → its prompts.jsonl row
    with open(os.path.join(ROOT, "datasets", family, "prompts.jsonl")) as f:
        for line in f:
            r = json.loads(line)
            if r["source"]["benchmark"] == bench:
                key = source_key(r["source"])
                known[key + (seen[key],)] = r
                seen[key] += 1

    built, extra, differs, seen, skipped = [], [], [], Counter(), Counter()
    for rec in gen():
        if isinstance(rec, build_prompts.Skip):
            skipped[rec.reason] += 1
            continue
        src = {"benchmark": bench, **{k: v for k, v in rec["source"].items() if v not in (None, "")}}
        key = source_key(src)
        row = known.pop(key + (seen[key],), None)
        seen[key] += 1
        if row is None:  # prompts.jsonl left it out: its prompt is an earlier row's (build_prompts.build)
            sid = f"{bench}-src" + re.sub(r"[^A-Za-z0-9]+", "_", str(src["benchmark_id"]))
            extra.append({"sample_id": sid, **{k: src[k] for k in ("problem_name", "subset", "split") if k in src}})
            prompt, gold = rec["prompt"], rec.get("gold_answer")
        else:  # prompts.jsonl's text, the one the profiling runs sent
            sid, prompt, gold = row["id"], row["prompt"], row.get("gold_answer")
            if prompt != rec["prompt"]:
                if prompt != straight_quotes(rec["prompt"]):
                    raise SystemExit(f"{sid}: prompts.jsonl's prompt is not the source's")
                differs.append(sid)
        built.append((sid, src, prompt, gold))
    if known:
        raise SystemExit(f"{bench}: {len(known)} prompts.jsonl rows not rebuilt")
    for variant in VARIANTS.get(bench, [({}, 1.0)]):
        write_variant(bench, variant, built, extra, differs, skipped, manifest)


def matches(value, want):
    """A source field against a VARIANTS condition: equal, or one of a set."""
    return value in want if isinstance(want, frozenset) else value == want


def filters(want):
    """A variant's source-field conditions: its keys but the ones starting with "_" (options, e.g. _tag)."""
    return {k: v for k, v in want.items() if not k.startswith("_")}


def stratum(src, field):
    """A row's stratum: the value of field, or the values of a tuple of fields."""
    return tuple(src.get(f) for f in field) if isinstance(field, tuple) else src.get(field)


def draw(bench, built, pool, k, by):
    """k rows of pool drawn at random (SEED): per stratum of by[0] when by is given (largest remainder), else from
    the whole pool. A smaller draw is the start of a larger one (same seed), so it lies inside it."""
    if not by:
        return set(random.Random(f"{SEED}/{bench}").sample(pool, k))
    strata = {}
    for i in pool:
        strata.setdefault(stratum(built[i][1], by[0]), []).append(i)
    take = set()
    for g, n in stratum_counts({g: len(v) for g, v in strata.items()}, k).items():
        key = "/".join(map(str, g)) if isinstance(g, tuple) else g
        take |= set(random.Random(f"{SEED}/{bench}/{key}").sample(strata[g], n))
    return take


def select(bench, variant, built):
    """The rows of built a variant takes, in built's order, and the EXCLUDE swaps made: a sampled variant keeps
    its draw and puts a random other row of the pool (of the same stratum) in an excluded row's place, so every
    other task keeps its position; a whole-pool variant keeps every row, the excluded ones included (it is the
    benchmark as published)."""
    want, share, *by = variant
    excluded = EXCLUDE.get(bench, {})
    pool = [i for i, (_, src, _, _) in enumerate(built) if all(matches(src.get(k), v) for k, v in filters(want).items())]
    k = share if isinstance(share, int) and share > 1 else round(share * len(pool))  # rows taken
    if k > len(pool):
        raise SystemExit(f"{bench}: {k} rows wanted, {len(pool)} in the pool")
    take = set(pool) if share == 1 else draw(bench, built, pool, k, by)
    # The rows a replacement must avoid: those of this benchmark's largest sample drawn the same way (same filter
    # and strata), so every sampled variant picks the same replacement and a smaller sample stays inside a larger.
    ks = [v[1] if isinstance(v[1], int) and v[1] > 1 else round(v[1] * len(pool))
          for v in VARIANTS.get(bench, []) if v[1] != 1 and filters(v[0]) == filters(want) and tuple(v[2:]) == tuple(by)]
    outer = take | draw(bench, built, pool, max(ks + [k]), by) if share != 1 else take
    order, swaps = sorted(take), []
    for pos, i in enumerate(order):
        sid = built[i][0]
        if sid not in excluded:
            continue
        if share == 1:  # the whole benchmark, as published: kept
            continue
        same = (lambda j: stratum(built[j][1], by[0]) == stratum(built[i][1], by[0])) if by else (lambda j: True)
        free = [j for j in pool if j not in outer and j not in take and built[j][0] not in excluded and same(j)]
        j = random.Random(f"{SEED}/{bench}/replace/{sid}").choice(free)
        order[pos] = j
        take.add(j)
        swaps.append({"removed": sid, "reason": excluded[sid], "replacement": built[j][0]})
    return [built[i] for i in order if i is not None], swaps


# Commented out: no exclusions (EXCLUDE): a flawed problem stayed in every variant.
# def select(bench, variant, built):
#     """The rows of built a variant takes, in built's order."""
#     want, share, *by = variant
#     pool = [i for i, (_, src, _, _) in enumerate(built) if all(matches(src.get(k), v) for k, v in filters(want).items())]
#     k = share if isinstance(share, int) and share > 1 else round(share * len(pool))  # rows taken
#     if k > len(pool):
#         raise SystemExit(f"{bench}: {k} rows wanted, {len(pool)} in the pool")
#     if share == 1:
#         take = set(pool)
#     elif by:
#         strata = {}
#         for i in pool:
#             strata.setdefault(stratum(built[i][1], by[0]), []).append(i)
#         take = set()
#         for g, n in stratum_counts({g: len(v) for g, v in strata.items()}, k).items():
#             key = "/".join(map(str, g)) if isinstance(g, tuple) else g
#             take |= set(random.Random(f"{SEED}/{bench}/{key}").sample(strata[g], n))
#     else:
#         take = set(random.Random(f"{SEED}/{bench}").sample(pool, k))
#     return [b for i, b in enumerate(built) if i in take]


def describe(bench, variant):
    want, share, *by = variant
    want = filters(want)
    field = "×".join(by[0]) if by and isinstance(by[0], tuple) else (by[0] if by else "")
    how = ("every row" if share == 1 else (f"{share}" if isinstance(share, int) else f"{share:.0%}")
           + f", drawn at random (seed {SEED}/{bench}"
           + (f"/<{field}>; each {field} keeps its share" if by else "") + "), of the rows")
    said = {k: f"one of {', '.join(sorted(v))}" if isinstance(v, frozenset) else v for k, v in want.items()}
    return how + (" with " + "; ".join(f"{k} {v}" for k, v in said.items()) if want else " build_prompts.py builds")


def write_variant(bench, variant, built, extra, differs, skipped, manifest):
    exp, kind, family, _ = BENCHMARKS[bench]
    sent = {}  # sample_id → the prompt experiment 2 sent
    sent_path = os.path.join(HERE, SENT[kind])
    if os.path.exists(sent_path):  # a check only; absent in a rebuild from the upstream sources (datasets/reproduce)
        with open(sent_path) as f:
            for line in f:
                t = json.loads(line)
                if t["source_benchmark"] == bench:
                    sent[t["sample_id"]] = t["prompt"]
    rows_in, swaps = select(bench, variant, built)
    ids = {b[0] for b in rows_in}
    in_pool = {b[0] for b in built if all(matches(b[1].get(k), v) for k, v in filters(variant[0]).items())}
    sent = {sid: p for sid, p in sent.items() if sid in in_pool}  # experiment 2's tasks this variant's filter admits
    groups = {}
    for sid, src, prompt, gold in rows_in:
        task = task_for(kind, sid, src, prompt, gold)
        task["dataset"] = DATASET_NAME.get(bench, task["dataset"])
        if sid in sent and sent.pop(sid) != task["prompt"]:
            raise SystemExit(f"{sid}: prompt differs from the one experiment 2 sent")
        task["_split"] = src.get("split")
        groups.setdefault((src.get("subset"), src.get("split")), []).append(task)
    if sent and variant[1] == 1:
        raise SystemExit(f"{bench}: experiment 2's tasks not rebuilt: {sorted(sent)[:5]}")

    tasks = spread(list(groups.values()))
    splits = Counter(t.pop("_split") for t in tasks)
    tag = (variant[0]["_tag"] + "_" if "_tag" in variant[0] else "") + "".join(
        re.sub(r"[^a-z0-9]+", "", v.lower()) + "_" for k, v in filters(variant[0]).items()
        if k not in ("split", "subset") and isinstance(v, str))
    name = f"{exp}_{bench}_{tag}{split_name([s for s in splits if s])}_{len(tasks)}"
    rows = label(tasks, SPLITS["exp1_default"], SEED)
    with open(os.path.join(HERE, name + ".jsonl"), "w") as f:
        for r in rows:
            f.write(json.dumps(r, ensure_ascii=False) + "\n")
    kept = [e for e in extra if e["sample_id"] in ids]
    manifest[name + ".jsonl"] = {
        "from": f"datasets/{family}/{bench}.jsonl, " + describe(bench, variant),
        "tasks": len(rows),
        "splits": {s or "none": c for s, c in splits.items()},
        "groups": {"/".join(p for p in g if p) or "all": len(v) for g, v in groups.items()},
        "not_buildable": dict(skipped) if bench != "bigobench" else {},
        "kept_though_same_prompt": kept,
        "prompt_differs_from_source": [d for d in differs if d in ids],
        "excluded": swaps,
        "types": dict(Counter(r["type"] for r in rows)),
        "datasets": dict(Counter(r["dataset"] for r in rows)),
        "clients": dict(sorted(Counter(r["client_id"] for r in rows).items())),
    }
    print(f"{name}.jsonl: {len(rows)} tasks, groups {manifest[name + '.jsonl']['groups']}"
          + (f", not buildable {dict(skipped)}" if bench != "bigobench" and skipped else "")
          + (f", {len(kept)} kept though same prompt" if kept else ""))


# Commented out: one test set per benchmark, an older file of the same benchmark removed (VARIANTS keeps every size).
# def build(bench, manifest):
#     exp, kind, family, gen = BENCHMARKS[bench]
#     known, seen = {}, Counter()  # (subset, split, upstream id, k-th such row) → its prompts.jsonl row
#     with open(os.path.join(ROOT, "datasets", family, "prompts.jsonl")) as f:
#         for line in f:
#             r = json.loads(line)
#             if r["source"]["benchmark"] == bench:
#                 key = source_key(r["source"])
#                 known[key + (seen[key],)] = r
#                 seen[key] += 1
#     sent = {}  # sample_id → the prompt experiment 2 sent
#     with open(os.path.join(HERE, SENT[kind])) as f:
#         for line in f:
#             t = json.loads(line)
#             if t["source_benchmark"] == bench:
#                 sent[t["sample_id"]] = t["prompt"]
#
#     built, extra, differs, seen, skipped = [], [], [], Counter(), Counter()
#     for rec in gen():
#         if isinstance(rec, build_prompts.Skip):
#             skipped[rec.reason] += 1
#             continue
#         src = {"benchmark": bench, **{k: v for k, v in rec["source"].items() if v not in (None, "")}}
#         key = source_key(src)
#         row = known.pop(key + (seen[key],), None)
#         seen[key] += 1
#         if row is None:  # prompts.jsonl left it out: its prompt is an earlier row's (build_prompts.build)
#             sid = f"{bench}-src" + re.sub(r"[^A-Za-z0-9]+", "_", str(src["benchmark_id"]))
#             extra.append({"sample_id": sid, **{k: src[k] for k in ("problem_name", "subset", "split") if k in src}})
#             prompt, gold = rec["prompt"], rec.get("gold_answer")
#         else:  # prompts.jsonl's text, the one the profiling runs sent
#             sid, prompt, gold = row["id"], row["prompt"], row.get("gold_answer")
#             if prompt != rec["prompt"]:
#                 if prompt != straight_quotes(rec["prompt"]):
#                     raise SystemExit(f"{sid}: prompts.jsonl's prompt is not the source's")
#                 differs.append(sid)
#         built.append((sid, src, prompt, gold))
#     if known:
#         raise SystemExit(f"{bench}: {len(known)} prompts.jsonl rows not rebuilt")
#     if bench in SAMPLE:
#         want, share, *by = SAMPLE[bench]
#         pool = [i for i, (_, src, _, _) in enumerate(built) if all(src.get(k) == v for k, v in want.items())]
#         if by:
#             strata = {}
#             for i in pool:
#                 strata.setdefault(built[i][1].get(by[0]), []).append(i)
#             take = set()
#             for g, n in stratum_counts({g: len(v) for g, v in strata.items()}, round(share * len(pool))).items():
#                 take |= set(random.Random(f"{SEED}/{bench}/{g}").sample(strata[g], n))
#         else:
#             take = set(random.Random(f"{SEED}/{bench}").sample(pool, round(share * len(pool))))
#         built = [b for i, b in enumerate(built) if i in take]
#         extra = [e for e in extra if e["sample_id"] in {b[0] for b in built}]
#     groups = {}
#     for sid, src, prompt, gold in built:
#         task = task_for(kind, sid, src, prompt, gold)
#         if sid in sent and sent.pop(sid) != task["prompt"]:
#             raise SystemExit(f"{sid}: prompt differs from the one experiment 2 sent")
#         task["_split"] = src.get("split")
#         groups.setdefault((src.get("subset"), src.get("split")), []).append(task)
#     if sent and (bench not in SAMPLE or SAMPLE[bench][1] == 1):
#         raise SystemExit(f"{bench}: experiment 2's tasks not rebuilt: {sorted(sent)[:5]}")
#
#     tasks = spread(list(groups.values()))
#     splits = Counter(t.pop("_split") for t in tasks)
#     name = f"{exp}_{bench}_{split_name([s for s in splits if s])}_{len(tasks)}"
#     rows = label(tasks, SPLITS["exp1_default"], SEED)
#     for old in glob.glob(os.path.join(HERE, f"{exp}_{bench}.jsonl")) + glob.glob(os.path.join(HERE, f"{exp}_{bench}_*.jsonl")):
#         if os.path.basename(old) != name + ".jsonl":
#             os.remove(old)
#             manifest.pop(os.path.basename(old), None)
#     with open(os.path.join(HERE, name + ".jsonl"), "w") as f:
#         for r in rows:
#             f.write(json.dumps(r, ensure_ascii=False) + "\n")
#     manifest[name + ".jsonl"] = {
#         "from": f"datasets/{family}/{bench}.jsonl, " + (
#             ("every row with " if SAMPLE[bench][1] == 1 else f"{SAMPLE[bench][1]:.0%}, drawn at random (seed {SEED}/{bench}"
#              + (f"/<{SAMPLE[bench][2]}>; each {SAMPLE[bench][2]} keeps its share" if len(SAMPLE[bench]) > 2 else "")
#              + "), of the rows with ") + ", ".join(f"{k} {v}" for k, v in SAMPLE[bench][0].items())
#             if bench in SAMPLE else "every row build_prompts.py builds"),
#         "tasks": len(rows),
#         "splits": {s or "none": c for s, c in splits.items()},
#         "groups": {"/".join(p for p in g if p) or "all": len(v) for g, v in groups.items()},
#         "not_buildable": dict(skipped) if bench != "bigobench" else {},
#         "kept_though_same_prompt": extra,
#         "prompt_differs_from_source": [d for d in differs if d in {b[0] for b in built}],
#         "types": dict(Counter(r["type"] for r in rows)),
#         "datasets": dict(Counter(r["dataset"] for r in rows)),
#         "clients": dict(sorted(Counter(r["client_id"] for r in rows).items())),
#     }
#     print(f"{name}.jsonl: {len(rows)} tasks, groups {manifest[name + '.jsonl']['groups']}"
#           + (f", not buildable {dict(skipped)}" if bench != "bigobench" and skipped else "")
#           + (f", {len(extra)} kept though same prompt" if extra else ""))


def main():
    only = sys.argv[1:] or list(BENCHMARKS)
    for b in only:
        if b not in BENCHMARKS:
            raise SystemExit(f"unknown benchmark {b}; one of {', '.join(BENCHMARKS)}")
    path = os.path.join(HERE, "manifest_benchmarks.json")
    manifest = json.load(open(path)) if os.path.exists(path) else {}
    for b in only:
        build(b, manifest)
    with open(path, "w") as f:
        json.dump({k: v for k, v in sorted(manifest.items()) if os.path.exists(os.path.join(HERE, k))}, f, indent=1)
        f.write("\n")


# Commented out: bigobench only, written as exp2.2_bigobench.jsonl (build for every benchmark above).
# def main():
#     known = {}  # problem_id → its prompts.jsonl row
#     with open(PROMPTS) as f:
#         for line in f:
#             r = json.loads(line)
#             if r["source"]["benchmark"] == "bigobench":
#                 known[r["source"]["benchmark_id"]] = r
#     sent = {}  # sample_id → the prompt exp2.2 sent
#     with open(os.path.join(HERE, "exp2.2_selection.jsonl")) as f:
#         for line in f:
#             t = json.loads(line)
#             if t["source_benchmark"] == "bigobench":
#                 sent[t["sample_id"]] = t["prompt"]
#
#     by_subset, extra = {"time": [], "space": []}, []
#     for rec in build_prompts.bigobench():
#         if isinstance(rec, build_prompts.Skip):
#             continue  # a problem_id's later rows (its other solutions, or its copy in the other test set)
#         src = {"benchmark": "bigobench", **rec["source"]}
#         pid = src["benchmark_id"]
#         if pid in known:
#             if known[pid]["prompt"] != rec["prompt"]:
#                 raise SystemExit(f"problem {pid}: rebuilt prompt differs from prompts.jsonl")
#             sid = known[pid]["id"]
#         else:
#             sid = f"bigobench-pid{pid}"
#             extra.append({"sample_id": sid, "problem_name": src["problem_name"], "subset": src["subset"]})
#         task = selection_task({"id": sid, "source": src,
#                                "prompt": TRACE_SENTENCE.sub("", GOAL_DETAIL.sub("", rec["prompt"]))})
#         if sid in sent and sent.pop(sid) != task["prompt"]:
#             raise SystemExit(f"{sid}: prompt differs from the one exp2.2 sent")
#         task["subset"] = src["subset"]
#         by_subset[src["subset"]].append(task)
#     if sent:
#         raise SystemExit(f"exp2.2's bigobench tasks not rebuilt: {sorted(sent)}")
#     if len(known) + len(extra) != sum(map(len, by_subset.values())):
#         raise SystemExit("prompts.jsonl's bigobench problems not all rebuilt")
#
#     tasks = spread([by_subset["time"], by_subset["space"]])
#     subsets = Counter(t.pop("subset") for t in tasks)
#     rows = label(tasks, SPLITS["exp1_default"], SEED)
#     with open(os.path.join(HERE, NAME + ".jsonl"), "w") as f:
#         for r in rows:
#             f.write(json.dumps(r, ensure_ascii=False) + "\n")
#
#     path = os.path.join(HERE, "manifest_benchmarks.json")
#     manifest = json.load(open(path)) if os.path.exists(path) else {}
#     manifest[NAME + ".jsonl"] = {
#         "from": "datasets/efficiency/bigobench.jsonl (both test sets, each problem_id once)",
#         "tasks": len(rows),
#         "subsets": dict(subsets),
#         "kept_though_same_statement": extra,
#         "types": dict(Counter(r["type"] for r in rows)),
#         "datasets": dict(Counter(r["dataset"] for r in rows)),
#         "clients": dict(sorted(Counter(r["client_id"] for r in rows).items())),
#     }
#     with open(path, "w") as f:
#         json.dump(manifest, f, indent=1)
#         f.write("\n")
#     print(json.dumps(manifest[NAME + ".jsonl"], indent=1))


if __name__ == "__main__":
    main()
