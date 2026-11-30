#!/usr/bin/env python3
"""Merge each dataset's subset/split files into one JSONL per dataset.

    datasets/{benchmark,unused}_datasets/<category>/<name>/<subset>/<split>.jsonl  ->  …/<category>/<name>.jsonl

Records are copied byte-for-byte; only a provenance prefix is spliced in after
the opening brace: {"_subset": ..., "_split": ..., <original fields>}. The
underscore keeps it clear of fields some datasets already have (soda_eval has
its own "split", math its own "type"). Held-out splits come first, since
cmd/bench -n reads from the top of the file.

The manifest is explicit rather than globbed so that ordering and exclusions
are deliberate. Excluded on purpose:
  hotpotqa/fullwiki/test, triviaqa/test    no gold answers
  evalperf/demo                            its 2 tasks are already in test
  bigobench/complexity_labels_light,
  bigobench/problem_and_human_solutions_list   labels / source pool, not tasks
  pie/knn_prompts/*                        C++, same 982 problems three times
  pie/sample/codex_greedy_outputs          model outputs, not tasks
  pie/problem_list                         metadata

Usage: python3 scripts/merge_datasets.py [datasets_dir]
"""

import json
import os
import sys

# (source path relative to the dataset dir, subset or None, split or None)
MANIFEST = {
    "unused_datasets/deterministic/gsm8k": [
        ("main/test.jsonl", "main", "test"),
        ("socratic/test.jsonl", "socratic", "test"),
        ("main/train.jsonl", "main", "train"),
        ("socratic/train.jsonl", "socratic", "train"),
    ],
    "benchmark_datasets/deterministic/gsm8k_platinum": [
        ("main/test.jsonl", "main", "test"),
    ],
    "unused_datasets/deterministic/hotpotqa": [
        ("distractor/validation.jsonl", "distractor", "validation"),
        ("fullwiki/validation.jsonl", "fullwiki", "validation"),
        ("distractor/train.jsonl", "distractor", "train"),
        ("fullwiki/train.jsonl", "fullwiki", "train"),
    ],
    "unused_datasets/deterministic/logiqa": [
        (f"{lang}/{split}.jsonl", lang, split)
        for split in ("test", "validation", "train")
        for lang in ("en", "zh")
    ],
    "benchmark_datasets/deterministic/math": [
        (f"{subject}/{split}.jsonl", subject, split)
        for split in ("test", "train")
        for subject in (
            "algebra",
            "counting_and_probability",
            "geometry",
            "intermediate_algebra",
            "number_theory",
            "prealgebra",
            "precalculus",
        )
    ],
    "unused_datasets/deterministic/natural_questions": [
        ("validation.jsonl", None, "validation"),
        ("train.jsonl", None, "train"),
    ],
    "benchmark_datasets/deterministic/squad": [
        ("validation.jsonl", None, "validation"),
        ("train.jsonl", None, "train"),
    ],
    "unused_datasets/deterministic/triviaqa": [
        ("validation.jsonl", None, "validation"),
        ("train.jsonl", None, "train"),
    ],
    "benchmark_datasets/efficiency/bigobench": [
        ("time_complexity_test_set.jsonl", "time", "test"),
        ("space_complexity_test_set.jsonl", "space", "test"),
    ],
    "benchmark_datasets/efficiency/coffe": [
        ("function_level.jsonl", "function_level", None),
        ("file_level.jsonl", "file_level", None),
    ],
    "benchmark_datasets/efficiency/effibench": [
        ("train.jsonl", None, "train"),
    ],
    "unused_datasets/efficiency/evalperf": [
        ("test.jsonl", None, "test"),
    ],
    "benchmark_datasets/efficiency/mercury": [
        ("eval.jsonl", None, "eval"),
        ("train.jsonl", None, "train"),
    ],
    "unused_datasets/efficiency/pie": [
        ("sample/py_reference.jsonl", "py_reference", None),
    ],
    "unused_datasets/open_ended/chatbot_arena": [
        ("train.jsonl", None, "train"),
    ],
    "unused_datasets/open_ended/mt_bench": [
        ("human.jsonl", "human", None),
        ("gpt4_pair.jsonl", "gpt4_pair", None),
    ],
    "benchmark_datasets/open_ended/mt_bench_101": [
        ("mtbench101.jsonl", None, None),
    ],
    "benchmark_datasets/open_ended/soda_eval": [
        ("test.jsonl", None, "test"),
        ("val.jsonl", None, "val"),
        ("train.jsonl", None, "train"),
    ],
    "unused_datasets/open_ended/wildbench": [
        ("v2/test.jsonl", "v2", "test"),
    ],
    "unused_datasets/open_ended/toqb": [
        ("food.jsonl", "food", None),
        ("taxi_s.jsonl", "taxi_s", None),
        ("taxi_m.jsonl", "taxi_m", None),
        ("taxi_sm.jsonl", "taxi_sm", None),
    ],
}


def provenance(subset, split):
    fields = []
    if subset is not None:
        fields.append(b'"_subset":' + json.dumps(subset).encode())
    if split is not None:
        fields.append(b'"_split":' + json.dumps(split).encode())
    return b",".join(fields)


def splice(line, prefix, where):
    if not line.startswith(b"{"):
        raise ValueError(f"{where}: record is not a JSON object")
    if not prefix:
        return line
    rest = line[1:].lstrip()
    sep = b"" if rest.startswith(b"}") else b","
    return b"{" + prefix + sep + rest


def merge(root, name, sources):
    out_path = os.path.join(root, name + ".jsonl")
    tmp_path = out_path + ".tmp"
    counts = {}
    with open(tmp_path, "wb") as out:
        for rel, subset, split in sources:
            src = os.path.join(root, name, rel)
            prefix = provenance(subset, split)
            n = 0
            with open(src, "rb") as f:
                for lineno, line in enumerate(f, 1):
                    line = line.strip()
                    if not line:
                        continue
                    out.write(splice(line, prefix, f"{src}:{lineno}"))
                    out.write(b"\n")
                    n += 1
            print(f"  {rel:45s} {n:>9,}")
            counts[(subset, split)] = n
    os.replace(tmp_path, out_path)
    print(f"{out_path}: {sum(counts.values()):,} lines")
    return out_path, counts


def check(path, expected):
    """Parse every output line and confirm per-source counts match what was written."""
    got = {}
    with open(path, "rb") as f:
        for line in f:
            rec = json.loads(line)
            key = (rec.get("_subset"), rec.get("_split"))
            got[key] = got.get(key, 0) + 1
    if got != expected:
        raise AssertionError(f"{path}: read back {got}, wrote {expected}")


def main():
    root = sys.argv[1] if len(sys.argv) > 1 else "datasets"
    for name, sources in MANIFEST.items():
        path, counts = merge(root, name, sources)
        check(path, counts)
    print("all outputs parse and match their sources")


if __name__ == "__main__":
    main()
