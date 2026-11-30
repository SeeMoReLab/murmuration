#!/bin/bash
# Step 1: download the upstream sources of the experiment-2 benchmarks, each pinned to one commit.
#
#   ./download.sh <raw_dir>
#
# Each commit is what the repository's main branch was on 2026-09-27, when the sources were first downloaded
# (no source has changed since, except GSM8K-Platinum and WildBench, added on 2026-11-19/20 at these same commits).
# A commit names fixed bytes, so the same command always gets the same files; raw.sha256 checks them.
# Layout: <raw_dir>/<family>/<benchmark>/<the repository's own paths>, as the first download had it.
# Needs: hf (pip install huggingface_hub), curl.
set -euo pipefail
RAW=${1:?usage: download.sh <raw_dir>}
mkdir -p "$RAW"
export HF_HUB_DISABLE_PROGRESS_BARS=1

hfget() { # family/benchmark repo commit file…
  local dest=$1 repo=$2 rev=$3; shift 3
  echo ">>> $dest  (huggingface.co/datasets/$repo @ ${rev:0:12})"
  hf download "$repo" "$@" --repo-type dataset --revision "$rev" --local-dir "$RAW/$dest" >/dev/null
}
ghget() { # family/benchmark repo commit path…
  local dest=$1 repo=$2 rev=$3; shift 3
  echo ">>> $dest  (github.com/$repo @ ${rev:0:12})"
  for p in "$@"; do
    mkdir -p "$(dirname "$RAW/$dest/$p")"
    curl -fsSL "https://raw.githubusercontent.com/$repo/$rev/$p" -o "$RAW/$dest/$p"
    if head -c 40 "$RAW/$dest/$p" | grep -q "^version https://git-lfs"; then  # a Git LFS pointer: fetch the file
      curl -fsSL "https://media.githubusercontent.com/media/$repo/$rev/$p" -o "$RAW/$dest/$p"
    fi
  done
}

# Verification (experiment 2.1)
hfget deterministic/gsm8k openai/gsm8k 740312add88f781978c0658806c59bc2815b9866 \
  main/test-00000-of-00001.parquet main/train-00000-of-00001.parquet \
  socratic/test-00000-of-00001.parquet socratic/train-00000-of-00001.parquet
hfget deterministic/gsm8k_platinum madrylab/gsm8k-platinum e762492455a1cf7967de89f05b6bef72fc713b66 \
  main/test-00000-of-00001.parquet
MATH_FILES=()
for s in algebra counting_and_probability geometry intermediate_algebra number_theory prealgebra precalculus; do
  MATH_FILES+=("$s/test-00000-of-00001.parquet" "$s/train-00000-of-00001.parquet")
done
hfget deterministic/math EleutherAI/hendrycks_math 21a5633873b6a120296cce3e2df9d5550074f4a3 "${MATH_FILES[@]}"
hfget deterministic/squad rajpurkar/squad 7b6d24c440a36b6815f21b70d25016731768db1f \
  plain_text/train-00000-of-00001.parquet plain_text/validation-00000-of-00001.parquet

# Selection (experiment 2.2)
hfget efficiency/bigobench facebook/BigOBench 4eaa570861b819eded824ac7f4e5e70f7a63c008 \
  data/time_complexity_test_set.jsonl data/space_complexity_test_set.jsonl
ghget efficiency/coffe JohnnyPeng18/Coffe 7979acb4f2b11cba6c81f3149f64f14a7931955f \
  datasets/function/data.json datasets/function/testcases.json datasets/function/stressful_testcases.json \
  datasets/function/best_solutions.json datasets/function/solutions.json \
  datasets/file/data.json datasets/file/testcases.json datasets/file/stressful_testcases.json \
  datasets/file/best_solutions.json datasets/file/solutions.json
hfget efficiency/effibench DONG19/EffiBench cdbb570f8e1940f3a60f55fc031bec8b91696571 \
  data/train-00000-of-00001-6d49726bd481163a.parquet
# EffiBench's visible example asserts (small_test_cases) are only in its GitHub copy
ghget efficiency/effibench_github huangd1999/EffiBench d29e43bccdfa6a9ba9e76c10d79e4b57aaa4a154 data/dataset.json
hfget efficiency/mercury Elfsong/Mercury 98946f8e1ab656b7acdbd308d0de1eade9b2aefe \
  data/eval-00000-of-00001.parquet data/train-00000-of-00001.parquet

# Ranking (experiment 2.3)
ghget open_ended/mt_bench_101 mtbench101/mt-bench-101 bc18b3e2c18c99164e11528f1a79c92083db5953 \
  data/subjective/mtbench101.jsonl
hfget open_ended/soda_eval Johndfm/soda_eval a70c2268e290f04096a0a0f3b1ea0a089cbdbe3b \
  data/test-00000-of-00001.parquet data/val-00000-of-00001.parquet data/train-00000-of-00001.parquet
hfget open_ended/wildbench allenai/WildBench 26c49eb39d7d5ce2099b0bbafed5a88dcce954ec \
  v2/test-00000-of-00001.parquet

echo "downloaded into $RAW"
