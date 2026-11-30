#!/usr/bin/env python3
"""Build the test sets of the real-LLM experiments (Sections 7.3–7.8 of the paper) for cmd/bench -testset.

Frozen copy (datasets/reproduce/code/). reproduce.py uses it only as a library (task rows, client labels,
spreading); run alone it builds the first test sets from datasets/filtered_dataset and the profiling runs,
which are no longer in the repository — benchmark_mix/build_mix.py builds the sets the paper used.

client-i heads with node i (cluster_config/config.llm.n<n>.yaml). Experiments 1–3, 5 and 6 use 4 clients (n = 4);
experiment 4 one client per node, the 1000 tasks split equally over its n clients.

  exp1_default.jsonl              1000 tasks: 500 verification, 250 selection, 250 ranking; clients 25 / 25 / 25 / 25
                                  (also experiment 4.1, n = 4, and experiments 5, 6)
  exp4.2_n7.jsonl                 exp1's tasks in exp1's order, 7 clients: 143 × 6 + 142
  exp4.3_n10.jsonl                … 10 clients: 100 each
  exp4.4_n13.jsonl                … 13 clients: 77 × 12 + 76
  exp2.1_verification.jsonl       1000 verification
  exp2.2_selection.jsonl          1000 selection
  exp2.3_ranking.jsonl            1000 ranking
  exp3.1_load_40-20-20-20.jsonl   exp1's tasks in exp1's order, clients 40 / 20 / 20 / 20
  exp3.2_load_70-10-10-10.jsonl   … 70 / 10 / 10 / 10
  exp3.3_load_100-0-0-0.jsonl     … 100 / 0 / 0 / 0

Where the tasks come from:
- verification: the first rows of datasets/filtered_dataset/verification_all_correct.jsonl (every node correct on
  deepseek-luna; the ones correct in every other run first). The prompt is the one LLM_api_check's verification runs
  sent: squad's closing "Answer:" cue replaced by SPAN_REPLY (01_verification_tasks.ipynb, without_label); gsm8k and
  math as in the file. Dataset gsm8k | math | squad, gold the file's gold_answer.
- ranking: the rows of datasets/filtered_dataset/ranking.jsonl with the fastest measured rounds in RANK_RUN (a task
  with an errored call left out, and chatbot_arena's code / reasoning / facts prompts, CA_TYPES): exp2.3 the fastest
  1000, exp1 250 of those, an equal share per benchmark, each benchmark's fastest first. The prompt is the
  answer prompt 03_ranking_tasks.ipynb's burst runs sent: ANSWER_INSTRUCTION + THINK_HINT, then the task prompt.
  Dataset soda for soda_eval, mtbench for chatbot_arena and mt_bench_101 (no Go suite; mtbench's judge criterion is
  generic: helpfulness, accuracy, clarity, addressing the question). No gold.
- selection: the rows of datasets/filtered_dataset/selection.jsonl with the fastest measured rounds in SEL_RUN, the
  deepseek-luna burst run of all 1642 (round_end − round_start; a task with an errored call left out): exp2.2 the
  fastest 1000, exp1 250 of those, an equal share per benchmark, each benchmark's fastest first. The
  prompt is the one 02_selection_tasks.ipynb's burst runs sent: the task prompt, a blank line, SELECTION_HINT. Some
  carry the benchmark's own visible tests (effibench's example asserts, bigobench's example input / output) for the
  model to read; none has the CODE_TESTS markers, so the Code validator runs nothing (no sandbox) and ranks by its
  pure fallback: shorter answer first, then lexicographic. Dataset coffe | mercury | effibench | bigobench, no gold
  (the hidden tests stay in the filtered file's test_cases).

Each row is a cmd/testgen task (task_id, client_id, timestamp, node_id, category, type, dataset, sample_id,
prompt, gold) plus source_benchmark (the filtered file's benchmark; cmd/bench ignores it). Tasks are shuffled
together (SEED); timestamps are each client's τc, 1, 2, … down the file. Every prompt is checked against the
profiling run that sent it (manifest.json, prompt_checks).

  python3 -I datasets/final_LLM_run_datasets/build.py
"""
import csv
import json
import os
import random
import re
from collections import Counter

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
FILTERED = os.path.join(ROOT, "datasets", "filtered_dataset")
SEED = 67
TOTAL = 1000
DEFAULT_MIX = {"verification": 500, "selection": 250, "ranking": 250}
# Commented out: the clients are client-0 … client-(k−1) of each split (label).
# CLIENTS = ["client-0", "client-1", "client-2", "client-3"]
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
RANKING_DATASET = {"soda_eval": "soda", "chatbot_arena": "mtbench", "mt_bench_101": "mtbench", "wildbench": "mtbench"}
# 02_selection_tasks.ipynb's THINK_HINT, after each prompt's own text.
SELECTION_HINT = ("Think briefly. Pick one approach and check it once; do not re-verify repeatedly. "
                  "If the description and the examples disagree, follow the examples and answer.")
CODE_MARKER = "### CODE_TESTS_BEGIN ###"  # validator.Code runs the sandbox only on a prompt carrying it
# The slow selection tasks, left out: the burst50 qwen3-30b-luna run's 335 timed out on Qwen and its 100 slowest
# (selection.jsonl's last 435 rows).
SLOW_CSV = os.path.join(ROOT, "LLM_api_check", "results", "slow_requests.csv")


# chatbot_arena task types (hand-labelled from the prompt); the ones build_filtered_dataset.py puts last in
# ranking.jsonl are left out of the ranking sets.
CA_TYPES = os.path.join(ROOT, "LLM_api_check", "results", "chatbot_arena_types.csv")
CA_LEFT_OUT = ("code", "reasoning", "facts")


def chatbot_arena_last():
    with open(CA_TYPES) as f:
        return frozenset(r["task_id"] for r in csv.DictReader(f) if r["type"] in CA_LEFT_OUT)


# Commented out: used only by the commented-out exp1 verification draw in main.
# # Per verification task, the other verification runs in which some node missed it (LLM_api_check/
# # verification_cross_runs.py, lenient grading).
# CROSS_RUNS = os.path.join(ROOT, "LLM_api_check", "results", "verification_all_correct_cross_runs.csv")
#
#
# def not_correct_everywhere():
#     """The verification tasks not answered correctly by every node in every other run that had them (or in no
#     other run)."""
#     with open(CROSS_RUNS) as f:
#         return frozenset(r["id"] for r in csv.DictReader(f) if int(r["runs"]) == 0 or r["missed_lenient_in"])


def slow_tasks():
    with open(SLOW_CSV) as f:
        return frozenset(r["task_id"] for r in csv.DictReader(f))


# Commented out: selection only; fastest() takes the run.
# def selection_round_times():
#     """task id → its measured round time in SEL_RUN (round_end − round_start), for the tasks no call of which
#     ended in an error."""
#     csv.field_size_limit(1 << 30)
#     times, failed = {}, set()
#     with open(SEL_RUN) as f:
#         for r in csv.DictReader(f):
#             if r["phase"] != "answer":
#                 continue
#             times[r["id"]] = float(r["round_end"]) - float(r["round_start"])
#             if r["error"]:
#                 failed.add(r["id"])
#     return {i: t for i, t in times.items() if i not in failed}
#
#
# def fastest_selection(n_all, n_default):
#     """The n_all fastest selection tasks of SEL_RUN (ties by id), and n_default of them: shares(n_default) per
#     benchmark, each benchmark's fastest first. Each list in time order."""
#     with open(os.path.join(FILTERED, "selection.jsonl")) as f:
#         by_id = {r["id"]: r for r in (json.loads(line) for line in f if line.strip())}
#     times = selection_round_times()
#     ranked = sorted((i for i in times if i in by_id), key=lambda i: (times[i], i))[:n_all]
#     if len(ranked) < n_all:
#         raise SystemExit(f"{SEL_RUN}: {len(ranked)} selection tasks without an error, {n_all} wanted")
#     have = Counter(by_id[i]["source"]["benchmark"] for i in ranked)
#     want, taken, default = shares(n_default, dict(sorted(have.items()))), Counter(), []
#     for i in ranked:
#         b = by_id[i]["source"]["benchmark"]
#         if taken[b] < want[b]:
#             taken[b] += 1
#             default.append(by_id[i])
#     return [by_id[i] for i in ranked], default


def round_times(run):
    """task id → its measured round time in a run CSV (round_end − round_start), for the tasks no call of which
    ended in an error."""
    csv.field_size_limit(1 << 30)
    times, failed = {}, set()
    with open(run) as f:
        for r in csv.DictReader(f):
            times[r["id"]] = float(r["round_end"]) - float(r["round_start"])
            if r["error"]:
                failed.add(r["id"])
    return {i: t for i, t in times.items() if i not in failed}


def fastest(run, name, n_all, n_default, skip=frozenset()):
    """The n_all rows of a filtered file with the fastest rounds in run (ties by id; none errored, none in skip),
    and n_default of them: shares(n_default) per benchmark, each benchmark's fastest first. Each list in time
    order."""
    with open(os.path.join(FILTERED, name)) as f:
        by_id = {r["id"]: r for r in (json.loads(line) for line in f if line.strip())}
    times = round_times(run)
    ranked = sorted((i for i in times if i in by_id and i not in skip), key=lambda i: (times[i], i))[:n_all]
    if len(ranked) < n_all:
        raise SystemExit(f"{run}: {len(ranked)} tasks without an error, {n_all} wanted")
    have = Counter(by_id[i]["source"]["benchmark"] for i in ranked)
    want, taken, default = shares(n_default, dict(sorted(have.items()))), Counter(), []
    for i in ranked:
        b = by_id[i]["source"]["benchmark"]
        if taken[b] < want[b]:
            taken[b] += 1
            default.append(by_id[i])
    return [by_id[i] for i in ranked], default


# The profiling runs, to check that each rebuilt prompt is the one they sent (their CSVs store it escaped).
VERIF_RUN = os.path.join(ROOT, "LLM_api_check", "results", "01_verification_round_n4_burst100_deepseek-luna.csv")
SEL_RUN = os.path.join(ROOT, "LLM_api_check", "results", "02_selection_round_n4_burst100_hint_deepseek-luna.csv")
RANK_RUN = os.path.join(ROOT, "LLM_api_check", "results", "03_ranking_round_n4_burst40_refill4_hint_deepseek-luna.csv")


# Commented out: the first n rows of the file, whatever their benchmarks (exp1's selection came out all coffe).
# def rows(name, n):
#     """The first n rows of a filtered file."""
#     out = []
#     with open(os.path.join(FILTERED, name)) as f:
#         for line in f:
#             if len(out) == n:
#                 break
#             out.append(json.loads(line))
#     if len(out) < n:
#         raise SystemExit(f"{name}: {len(out)} rows, {n} wanted")
#     return out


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


def rows(name, n, skip=frozenset()):
    """n rows of a filtered file, shares(n) per benchmark, each benchmark's first rows in file order, none whose id
    is in skip; the rows keep the file's order."""
    with open(os.path.join(FILTERED, name)) as f:
        all_rows = [r for r in (json.loads(line) for line in f if line.strip()) if r["id"] not in skip]
    have = Counter(r["source"]["benchmark"] for r in all_rows)
    want = shares(n, dict(sorted(have.items())))
    taken, out = Counter(), []
    for r in all_rows:
        b = r["source"]["benchmark"]
        if taken[b] < want[b]:
            taken[b] += 1
            out.append(r)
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


# Commented out: client labels shuffled over every task at once, so a client's type mix was left to chance.
# def label(tasks, split, seed):
#     """tasks in their order, client labels shuffled over them by split (one percent per client-i), τc per client
#     down the file."""
#     names = [f"client-{i}" for i in range(len(split))]
#     clients = [c for c, k in zip(names, apportion(len(tasks), split)) for _ in range(k)]
#     # Commented out: the same seed as the task shuffle, so with as many labels as tasks both got one
#     # permutation and every task kept its unshuffled position's client (each type at one client).
#     # random.Random(seed).shuffle(clients)
#     random.Random(f"{seed}/clients").shuffle(clients)
#     seq, out = Counter(), []
#     for i, (t, c) in enumerate(zip(tasks, clients)):
#         seq[c] += 1
#         row = {"task_id": i + 1, "client_id": c, "timestamp": seq[c], "node_id": names.index(c), **t}
#         if not row.get("gold"):
#             row.pop("gold", None)
#         out.append(row)
#     return out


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


# Commented out: each type's client labels shuffled at random over its tasks.
# def label(tasks, split, seed):
#     """tasks in their order, each type's client labels shuffled over that type's tasks by per_type_counts (one
#     percent per client-i in split), τc per client down the file."""
#     names = [f"client-{i}" for i in range(len(split))]
#     types = Counter(t["type"] for t in tasks)
#     counts = per_type_counts(dict(sorted(types.items())), split)
#     labels = {}
#     for t in types:
#         labels[t] = [names[c] for c in range(len(split)) for _ in range(counts[t, c])]
#         random.Random(f"{seed}/clients/{t}").shuffle(labels[t])
#     clients = [labels[t["type"]].pop() for t in tasks]
#     seq, out = Counter(), []
#     for i, (t, c) in enumerate(zip(tasks, clients)):
#         seq[c] += 1
#         row = {"task_id": i + 1, "client_id": c, "timestamp": seq[c], "node_id": names.index(c), **t}
#         if not row.get("gold"):
#             row.pop("gold", None)
#         out.append(row)
#     return out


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


def write(name, tasks):
    with open(os.path.join(HERE, name + ".jsonl"), "w") as f:
        for t in tasks:
            f.write(json.dumps(t, ensure_ascii=False) + "\n")


def escaped(s):
    """How the LLM_api_check CSVs store a prompt."""
    return s.replace("\\", "\\\\").replace("\n", "\\n")


def check_against_runs(verification, selection, ranking):
    """Each rebuilt prompt equals the one the profiling run sent for that id (where the run had it)."""
    csv.field_size_limit(1 << 30)
    report = {}
    for path, tasks, role_col, role in ((VERIF_RUN, verification, "role", "proposer"),
                                        (SEL_RUN, selection, "phase", "answer"),
                                        (RANK_RUN, ranking, "phase", "answer")):
        if not os.path.exists(path):
            report[os.path.basename(path)] = "run CSV not found, not checked"
            continue
        sent = {}
        with open(path) as f:
            for r in csv.DictReader(f):
                if r.get(role_col) == role:
                    sent.setdefault(r["id"], r["input"])
        same = sum(1 for t in tasks if sent.get(t["sample_id"]) == escaped(t["prompt"]))
        missing = sum(1 for t in tasks if t["sample_id"] not in sent)
        report[os.path.basename(path)] = {"tasks": len(tasks), "prompt_as_sent": same, "not_in_run": missing}
        if same + missing != len(tasks):
            raise SystemExit(f"{path}: {len(tasks) - same - missing} rebuilt prompts differ from the ones the run sent")
    return report


def main():
    verification = [verification_task(r) for r in rows("verification_all_correct.jsonl", TOTAL)]
    # Commented out: each benchmark's first rows in file order, an equal share each, the slow list left out.
    # slow = slow_tasks()
    # selection = [selection_task(r) for r in rows("selection.jsonl", TOTAL, slow)]
    sel_all, sel_default = fastest(SEL_RUN, "selection.jsonl", TOTAL, DEFAULT_MIX["selection"])
    selection = [selection_task(r) for r in sel_all]
    # Commented out: each benchmark's first rows of ranking.jsonl, an equal share each (8 tasks with an errored call).
    # ranking = [ranking_task(r) for r in rows("ranking.jsonl", TOTAL)]
    rank_all, rank_default = fastest(RANK_RUN, "ranking.jsonl", TOTAL, DEFAULT_MIX["ranking"], chatbot_arena_last())
    ranking = [ranking_task(r) for r in rank_all]
    checks = check_against_runs(verification, selection, ranking)

    # exp1's tasks: the same shares rule at its own counts, so each benchmark's rows are a prefix of exp2's.
    # Commented out: exp1's verification only from the tasks correct in every other run too (math has just 83).
    # default = ([verification_task(r) for r in rows("verification_all_correct.jsonl", DEFAULT_MIX["verification"],
    #                                                not_correct_everywhere())]
    default = ([verification_task(r) for r in rows("verification_all_correct.jsonl", DEFAULT_MIX["verification"])]
               + [selection_task(r) for r in sel_default]
               + [ranking_task(r) for r in rank_default])
    exp2_ids = {t["sample_id"] for t in verification + selection + ranking}
    if any(t["sample_id"] not in exp2_ids for t in default):
        raise SystemExit("an exp1 task is not in experiment 2's sets")
    # Commented out: the tasks in a random order.
    # random.Random(SEED).shuffle(default)
    default = interleave(default)
    sets = {name: label(default, split, SEED) for name, split in SPLITS.items()}
    for name, n in SCALING.items():
        sets[name] = label(default, [1] * n, SEED)
    for name, tasks in (("exp2.1_verification", verification), ("exp2.2_selection", selection), ("exp2.3_ranking", ranking)):
        # Commented out: the tasks in a random order.
        # tasks = list(tasks)
        # random.Random(SEED).shuffle(tasks)
        tasks = interleave(tasks)
        sets[name] = label(tasks, SPLITS["exp1_default"], SEED)

    manifest = {"seed": SEED, "prompt_checks": checks, "sets": {}}
    for name in sorted(sets):
        tasks = sets[name]
        write(name, tasks)
        manifest["sets"][name + ".jsonl"] = {
            "tasks": len(tasks),
            "types": dict(Counter(t["type"] for t in tasks)),
            "clients": dict(sorted(Counter(t["client_id"] for t in tasks).items())),
            "source_benchmarks": dict(sorted(Counter(t["source_benchmark"] for t in tasks).items())),
        }
    with open(os.path.join(HERE, "manifest.json"), "w") as f:
        json.dump(manifest, f, indent=1)
        f.write("\n")
    print(json.dumps(manifest, indent=1))


if __name__ == "__main__":
    main()
