#!/usr/bin/env python3
"""Task rows, client labels and spreading for the test sets of the real-LLM experiments (cmd/bench -testset).

Frozen copy (datasets/reproduce/code/), used only as a library by build_benchmark_all.py and build_mix.py: the
prompt each request type sends (verification_task, selection_task, ranking_task), the client splits of each
experiment (SPLITS, SCALING), and how tasks are spread through a run and dealt to clients (spread, interleave,
label). client-i heads with node i (cluster_config/config.llm.n<n>.yaml).
"""
import re
from collections import Counter

SEED = 67
SCALING = {"exp4.2_n7": 7, "exp4.3_n10": 10, "exp4.4_n13": 13}  # experiment 4: n clients, an equal share each
SPLITS = {"exp1_default": [25, 25, 25, 25],
          "exp3.1_load_40-20-20-20": [40, 20, 20, 20],
          "exp3.2_load_70-10-10-10": [70, 10, 10, 10],
          "exp3.3_load_100-0-0-0": [100, 0, 0, 0]}
CATEGORY = {"verification": "deterministic", "selection": "efficiency", "ranking": "open_ended"}

# 01_verification_tasks.ipynb: the closing "Answer:" cue of a squad prompt becomes SPAN_REPLY.
ANSWER_CUE = re.compile(r"\n\s*Answer:\s*$")
SPAN_REPLY = ("The answer is in the passage. Reply with only the shortest span copied from the passage that "
              "answers the question (a few words, not a sentence), without an 'Answer:' label.")
# 03_ranking_tasks.ipynb: the phase-1 (answer) prompt, ANSWER_INSTRUCTION and THINK_HINT before the task prompt.
ANSWER_INSTRUCTION = ("Do not make your answer unnecessarily long: answer the task fully, without padding, "
                      "repetition, or detail it does not ask for.")
THINK_HINT = "Think briefly. Pick one approach and check it once; do not re-verify repeatedly."
RANKING_DATASET = {"soda_eval": "soda", "mt_bench_101": "mtbench"}
# 02_selection_tasks.ipynb's THINK_HINT, after each prompt's own text.
SELECTION_HINT = ("Think briefly. Pick one approach and check it once; do not re-verify repeatedly. "
                  "If the description and the examples disagree, follow the examples and answer.")
CODE_MARKER = "### CODE_TESTS_BEGIN ###"  # validator.Code runs the sandbox only on a prompt carrying it


def shares(n, have):
    """n split equally over the benchmarks (have: benchmark → rows, in benchmark order), none above what it has;
    what a capped one can't take goes to the others, equally. A remainder goes to the earlier benchmarks."""
    out, left = {b: 0 for b in have}, n
    while left:
        open_ = [b for b in have if out[b] < have[b]]
        if not open_:
            raise SystemExit(f"{n} rows wanted, the benchmarks have {sum(have.values())}")
        base, extra = divmod(left, len(open_))
        for i, b in enumerate(open_):
            out[b] += min(base + (i < extra), have[b] - out[b])
        left = n - sum(out.values())
    return out


def verification_task(r):
    bench = r["source"]["benchmark"]
    prompt = ANSWER_CUE.sub(lambda m: "\n\n" + SPAN_REPLY, r["prompt"]) if bench == "squad" else r["prompt"]
    return {"category": CATEGORY["verification"], "type": "verification", "dataset": bench, "sample_id": r["id"],
            "prompt": prompt, "gold": r["gold_answer"], "source_benchmark": bench}


def ranking_task(r):
    bench = r["source"]["benchmark"]
    return {"category": CATEGORY["ranking"], "type": "ranking", "dataset": RANKING_DATASET[bench], "sample_id": r["id"],
            "prompt": f"{ANSWER_INSTRUCTION} {THINK_HINT}\n\n{r['prompt']}", "source_benchmark": bench}


def selection_task(r):
    bench = r["source"]["benchmark"]
    prompt = f"{r['prompt']}\n\n{SELECTION_HINT}"
    if CODE_MARKER in prompt:
        raise SystemExit(f"{r['id']}: prompt carries the CODE_TESTS markers (the Code validator would run the sandbox)")
    return {"category": CATEGORY["selection"], "type": "selection", "dataset": bench, "sample_id": r["id"],
            "prompt": prompt, "source_benchmark": bench}


def apportion(total, pct):
    """Largest remainder, as cmd/testgen does: counts summing to total, ties to the earlier key."""
    exact = [total * p / sum(pct) for p in pct]
    counts = [int(x) for x in exact]
    for i in sorted(range(len(pct)), key=lambda i: -(exact[i] - counts[i]))[:total - sum(counts)]:
        counts[i] += 1
    return counts


def per_type_counts(types, split):
    """(type, client index) → how many of that type's tasks the client sends: each type split over the clients by
    split, so every client gets each type in its share. Each client's total is apportion(len, split); a type's
    remainder units go to the clients furthest below their total (ties to the larger fraction, then lower index)."""
    total = sum(types.values())
    want = apportion(total, split)
    counts, have = {}, [0] * len(split)
    frac = {}
    for t in types:
        for c, p in enumerate(split):
            exact = types[t] * p / sum(split)
            counts[t, c] = int(exact)
            have[c] += int(exact)
            frac[t, c] = exact - int(exact)
    for t in types:
        for _ in range(types[t] - sum(counts[t, c] for c in range(len(split)))):
            c = max((c for c in range(len(split)) if split[c] > 0),
                    key=lambda c: (want[c] - have[c], frac[t, c], -c))
            counts[t, c] += 1
            have[c] += 1
    if have != want:
        raise SystemExit(f"per-client totals {have}, want {want}")
    return counts


def spread(groups):
    """The items of every group in one list, each group's items spaced evenly through it (group g's i-th item at
    position (i + ½) / len(g) of the way; ties to the earlier group), each group's own order kept: with 500 / 250 /
    250 items, every 4 in a row hold 2 / 1 / 1."""
    keyed = [((i + 0.5) / len(g), k, item) for k, g in enumerate(groups) for i, item in enumerate(g)]
    return [item for _, _, item in sorted(keyed, key=lambda x: (x[0], x[1]))]


def interleave(tasks):
    """tasks with each type spread evenly through the run (spread), and within a type each benchmark spread
    evenly, so no stretch of the run is all one type or all one slow benchmark."""
    by_type = {}
    for t in tasks:
        by_type.setdefault(t["type"], {}).setdefault(t["source_benchmark"], []).append(t)
    order = ("verification", "selection", "ranking")
    return spread([spread(list(by_type[ty].values())) for ty in order if ty in by_type])


def label(tasks, split, seed):
    """tasks in their order, each type's client labels spread evenly over that type's tasks (spread) by
    per_type_counts (one percent per client-i in split), so every client sends each type steadily through the
    run; τc per client down the file. seed is unused: the labels are dealt in a fixed order."""
    names = [f"client-{i}" for i in range(len(split))]
    types = Counter(t["type"] for t in tasks)
    counts = per_type_counts(dict(sorted(types.items())), split)
    labels = {}
    for t in types:
        labels[t] = spread([[names[c]] * counts[t, c] for c in range(len(split)) if counts[t, c]])
        labels[t].reverse()  # popped from the end: first label first
    clients = [labels[t["type"]].pop() for t in tasks]
    seq, out = Counter(), []
    for i, (t, c) in enumerate(zip(tasks, clients)):
        seq[c] += 1
        row = {"task_id": i + 1, "client_id": c, "timestamp": seq[c], "node_id": names.index(c), **t}
        if not row.get("gold"):
            row.pop("gold", None)
        out.append(row)
    return out

