#!/usr/bin/env bash
# Builds the mock test sets for the runs without LLMs (scripts/deploy/gcp*_sizes.sh):
# one cmd/testgen config per (n, mix) in experiments/datasets/<DATASET>/ —
# n<n>_<mix>.yaml (config), .jsonl (test set), .mock.jsonl (mock answers, cmd/bench -mock).
# A test set already there is kept.
#
#   scripts/exp_datasets.sh                                   # every size × mix, defaults
#   SIZES=13 MIXES=mixed ANSWER_MIN=10 ANSWER_MAX=20 scripts/exp_datasets.sh
#   TASKS=100000 MIXES=exp1 ANSWER_SIZES=paper_experiments/run_results/mock_answer_sizes.json scripts/exp_datasets.sh
#
# ANSWER_SIZES draws each mock answer's size from measured sizes per category
# instead of ANSWER_MIN–ANSWER_MAX. MIXES=exp1 draws nothing: it repeats the LLM
# runs' test set for that n (BASE_DIR: n=4 exp1_default, n=7/10/13 exp4.x) up to TASKS.
# Default DATASET: tasks<TASKS>_seed<SEED>[_exp1]_{ans<MIN>-<MAX>|llmsizes}.
set -euo pipefail
cd "$(dirname "$0")/.."

SIZES=${SIZES:-"4 7 10 13"}
MIXES=${MIXES:-"mixed det eff open"}   # det/eff/open shares: mixed 34/33/33, plan 50/25/25, det, eff, open 100%; exp1 (above)
TASKS=${TASKS:-10000}
SEED=${SEED:-67}                       # test-set seed
ANSWER_MIN=${ANSWER_MIN:-100}          # mock answer size range, bytes
ANSWER_MAX=${ANSWER_MAX:-1000}
ANSWER_SIZES=${ANSWER_SIZES:-}         # json of measured sizes per category, in place of the range
DATASETS_DIR=${DATASETS_DIR:-experiments/datasets}
BASE_DIR=${BASE_DIR:-datasets/final_LLM_run_datasets/benchmark_mix} # the LLM runs' test sets (MIXES=exp1)
mtag=""; [[ " $MIXES " == *" exp1 "* ]] && mtag=_exp1   # in the default DATASET name
if [[ -n $ANSWER_SIZES ]]; then
  [[ -s $ANSWER_SIZES ]] || { echo "no answer sizes file $ANSWER_SIZES" >&2; exit 1; }
  DATASET=${DATASET:-tasks${TASKS}_seed${SEED}${mtag}_llmsizes}
else
  DATASET=${DATASET:-tasks${TASKS}_seed${SEED}${mtag}_ans${ANSWER_MIN}-${ANSWER_MAX}}
fi

DS="$DATASETS_DIR/$DATASET"
mkdir -p "$DS"
bin=$(mktemp -d)
trap 'rm -rf "$bin"' EXIT
go build -o "$bin/testgen" ./cmd/testgen

# test_config <n> <mix> — the cmd/testgen config of one (n, mix).
test_config() {
  local n=$1 mix=$2 cfg="$DS/n$1_$2.yaml" base=""
  if [[ $mix == exp1 ]]; then
    case $n in 4) base=exp1_default ;; 7) base=exp4.2_n7 ;; 10) base=exp4.3_n10 ;; 13) base=exp4.4_n13 ;;
      *) echo "no experiment 1 test set for n=$n" >&2; return 1 ;; esac
    base=$BASE_DIR/$base.jsonl
    [[ -s $base ]] || { echo "no base test set $base (built by build_mix.py, see datasets/reproduce/README.md)" >&2; return 1; }
  fi
  python3 - "$n" "$mix" "$TASKS" "$SEED" "$DS/n${n}_${mix}.jsonl" "$ANSWER_MIN" "$ANSWER_MAX" "$ANSWER_SIZES" "$base" > "$cfg" <<'PY'
import hashlib, json, sys
n, mix, tasks, seed, output, amin, amax = int(sys.argv[1]), sys.argv[2], int(sys.argv[3]), int(sys.argv[4]), sys.argv[5], int(sys.argv[6]), int(sys.argv[7])
sizes = json.load(open(sys.argv[8])) if sys.argv[8] else None  # category → measured answer sizes
base = sys.argv[9]  # exp1: the test set repeated, its categories as in the LLM runs (50 / 25 / 25)
shares = {'mixed': (34, 33, 33), 'plan': (50, 25, 25), 'exp1': (50, 25, 25), 'det': (100, 0, 0), 'eff': (0, 100, 0), 'open': (0, 0, 100)}[mix]

def split(k):  # k equal percentages summing to exactly 100
    p = [round(100 / k, 4)] * k
    p[-1] = round(100 - sum(p[:-1]), 4)
    return p

cats = [
    ('deterministic', 'verification', [
        ('gsm8k', 20, 'datasets/unused_datasets/deterministic/gsm8k.jsonl', '[test]', '[main]'),
        ('math', 20, 'datasets/benchmark_datasets/deterministic/math.jsonl', '[test]', None),
        ('squad', 15, 'datasets/benchmark_datasets/deterministic/squad.jsonl', '[validation]', None),
        ('logiqa', 15, 'datasets/unused_datasets/deterministic/logiqa.jsonl', '[test]', '[en]'),
        ('nq', 10, 'datasets/unused_datasets/deterministic/natural_questions.jsonl', '[validation]', None),
        ('triviaqa', 10, 'datasets/unused_datasets/deterministic/triviaqa.jsonl', '[validation]', None),
        ('hotpotqa', 10, 'datasets/unused_datasets/deterministic/hotpotqa.jsonl', '[validation]', None)]),
    ('efficiency', 'selection', [  # weighted by prompts on file, so none runs out first
        ('mercury', 38.4, 'datasets/benchmark_datasets/efficiency/mercury.jsonl', None, None),
        ('bigobench', 25.9, 'datasets/benchmark_datasets/efficiency/bigobench.jsonl', None, None),
        ('effibench', 20.3, 'datasets/benchmark_datasets/efficiency/effibench.jsonl', None, None),
        ('coffe', 15.4, 'datasets/benchmark_datasets/efficiency/coffe.jsonl', None, None)]),
    ('open_ended', 'ranking', [
        ('mtbench', 25, 'datasets/unused_datasets/open_ended/mt_bench.jsonl', None, None),
        ('soda', 25, 'datasets/benchmark_datasets/open_ended/soda_eval.jsonl', '[test]', None),
        ('toqb', 25, 'datasets/unused_datasets/open_ended/toqb.jsonl', None, '[food, taxi_s, taxi_m]'),
        ('chatbotarena', 25, 'datasets/unused_datasets/open_ended/chatbot_arena.jsonl', None, None)]),
]
print(f'# Generated by scripts/exp_datasets.sh: n={n}, mix={mix}')
print(f'total_tasks: {tasks}\nseed: {seed}\ncluster_config: cluster_config/config.n{n}.yaml\noutput: {output}')
if base:
    sha = hashlib.sha256(open(base, 'rb').read()).hexdigest()
    print(f'base: {base}  # sha256 {sha}')
else:
    print('allow_repeats: true\n\nclients:')
    for i, p in enumerate(split(n)):
        print(f'  client-{i}: {p}')
    print('\ncategories:')
    for (name, typ, ds), share in zip(cats, shares):
        if share == 0:
            continue
        print(f'  {name}:\n    percent: {share}\n    type: {typ}\n    datasets:')
        for suite, pct, path, splits, subsets in ds:
            extra = (f', splits: {splits}' if splits else '') + (f', subsets: {subsets}' if subsets else '')
            print(f'      {suite}: {{percent: {pct}, path: {path}{extra}}}')
print('\nmock_flag: true\nmock:')
winners = ', '.join(f'{i}: {p}' for i, p in enumerate(split(n)))
print(f'  selection_winners: {{{winners}}}\n  ranking_winners: {{{winners}}}\n  ranking_noise: 0.3')
if sizes:
    print('  answer_sizes:  # measured: ' + sizes.get('_source', sys.argv[8]))
    for (name, _, _), share in zip(cats, shares):
        if share:
            print(f'    {name}: [{", ".join(str(x) for x in sizes[name])}]')
else:
    print('  answer_bytes:')
    for (name, _, _), share in zip(cats, shares):
        if share:
            print(f'    {name}: {{min: {amin}, max: {amax}}}')
PY
  echo "$cfg"
}

for n in $SIZES; do
  for mix in $MIXES; do
    ts="$DS/n${n}_${mix}.jsonl"
    if [[ -s "$ts" && -s "${ts%.jsonl}.mock.jsonl" ]]; then echo "test set $ts exists"; continue; fi
    echo "generating $ts ($TASKS tasks)"
    "$bin/testgen" -test-config "$(test_config "$n" "$mix")"
  done
done
echo "dataset: $DS"
