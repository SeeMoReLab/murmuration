#!/usr/bin/env bash
# Solo baseline (cmd/bench -solo-node): each chosen node of a cluster config answers a test set alone — no consensus,
# no failover — one run per node, in turn. Real API calls (unless MOCK=1).
#
#   MODELS    required: node ids of CONFIG, or "all"; unset, lists them and exits.
#             llm.n4: 0 Luna medium, 1 DeepSeek high, 2 Luna low, 3 DeepSeek low.
#   CONFIG    cluster_config/config.$CONFIG.yaml (default llm.n4)
#   SETS/SET  test set $SETS/$SET.jsonl (default paper_experiments/datasets/llm/benchmark_mix/exp1_default;
#             copy it there as paper_experiments/README.md shows)
#   BYZ_RATE  % of requests the agent answers wrongly on purpose (default 0); >0 writes runs/<name>.byz.yaml
#             (seed SEED, default 42) for -byzantine-config
#   REQ_RATE  requests/s, open loop (default 50)
#   N         >0: only the first N tasks (smoke run; give it its own SOLO_OUT)
#   TAG       appended to each run's name;  BENCH_ARGS  extra cmd/bench flags
#   MOCK      1: mock LLM, no API key or call; names end in _mock
#   MONITOR   1 (default): CPU/memory per second via scripts/cpu_monitor.py;  GZIP  1 (default): gzip the log
#   BIN_DIR   prebuilt bench and analyze instead of building (COMMIT names their code)
#
# Output in SOLO_OUT (default experiments/LLM_solo): bin/, configs/, and per run runs/<name>.{jsonl, summary.txt,
# analyze.txt, cpu.tsv, cpu.txt, log.gz, meta, done, byz.yaml, experiment.md}, <name> =
# solo_<SET>_<CONFIG>_node<id>[_byz<BYZ_RATE>][_<TAG>][_mock]; runs/progress.txt; summary.md, summary.csv,
# experiments.md (scripts/llm_run_summary.py).
#
#   scripts/solo_run.sh                                                  # list the models
#   source .env && MODELS="0 3" scripts/solo_run.sh                      # nodes 0 and 3, honest, 50 req/s
#   source .env && MODELS=all BYZ_RATE=10 scripts/solo_run.sh            # all four, each 10% Byzantine
#   MOCK=1 N=100 MODELS=all SOLO_OUT=experiments/LLM_solo_smoke scripts/solo_run.sh   # dry run
set -euo pipefail
cd "$(dirname "$0")/.."

# Keep the Mac awake: a sleeping machine pauses every timer mid-run.
if [[ -z "${EXP_CAFFEINATED:-}" ]] && command -v caffeinate >/dev/null; then
  EXP_CAFFEINATED=1 exec caffeinate -i "$0" "$@"
fi

MODELS=${MODELS:-}
CONFIG=${CONFIG:-llm.n4}
SETS=${SETS:-paper_experiments/datasets/llm/benchmark_mix}  # the benchmark-drawn sets (build_mix.py, seed 67)
SET=${SET:-exp1_default}
BYZ_RATE=${BYZ_RATE:-0}
SEED=${SEED:-42}
REQ_RATE=${REQ_RATE:-50}
N=${N:-0}
TAG=${TAG:-}
BENCH_ARGS=${BENCH_ARGS:-}
MOCK=${MOCK:-0}
OUT=${SOLO_OUT:-experiments/LLM_solo} # its own name: an OUT exported for the LLM runs never redirects it
MONITOR=${MONITOR:-1}
GZIP=${GZIP:-1}
export -n GZIP # gzip reads $GZIP as extra arguments: never pass it on

cfg_src="cluster_config/config.$CONFIG.yaml"
[[ -f "$cfg_src" ]] || { echo "no $cfg_src" >&2; exit 1; }
[[ -s "$SETS/$SET.jsonl" ]] || { echo "no test set $SETS/$SET.jsonl" >&2; exit 1; }
(( REQ_RATE > 0 )) || { echo "REQ_RATE must be > 0" >&2; exit 1; }
unset LLM_CACHE_DIR # real models only: no on-disk cache answering in place of the API

# The node's block of the config: its provider, model, key and params.
node_block() { awk -v id="$1" '/^  - id:/ {on = ($3 == id)} /^[^ ]/ && !/^nodes:/ {on = 0} on' "$cfg_src"; }
ids=$(sed -nE 's/^  - id:[[:space:]]*([0-9]+).*/\1/p' "$cfg_src")
# One line per node: id, model, params (with their comment).
list_models() {
  for id in $ids; do
    b=$(node_block "$id")
    printf '  %s  %s  %s\n' "$id" "$(sed -nE 's/^[[:space:]]*model:[[:space:]]*"?([^"#]*)"?[[:space:]]*(#[[:space:]]*(.*))?$/\1 (\3)/p' <<< "$b" | sed 's/ *(/ (/')" \
      "$(sed -nE 's/^[[:space:]]*params:[[:space:]]*(.*)$/\1/p' <<< "$b")"
  done
}
if [[ -z "$MODELS" ]]; then
  echo "set MODELS to the node ids to run, or MODELS=all — $cfg_src has:" >&2
  list_models >&2
  exit 1
fi
[[ "$MODELS" == all ]] && MODELS=$(echo $ids)
for id in $MODELS; do
  [[ " $(echo $ids) " == *" $id "* ]] || { echo "MODELS: no node $id in $cfg_src (has: $(echo $ids))" >&2; exit 1; }
done

if [[ "$MOCK" != 1 ]]; then
  missing=()
  for id in $MODELS; do
    k=$(node_block "$id" | sed -nE 's/^[[:space:]]*api_key_env:[[:space:]]*"?([A-Za-z_][A-Za-z0-9_]*)"?.*/\1/p')
    [[ -z "$k" || -n "${!k:-}" || " ${missing[*]-} " == *" $k "* ]] || missing+=("$k")
  done
  (( ${#missing[@]} == 0 )) || { echo "not set: ${missing[*]} — run 'source .env' first" >&2; exit 1; }
fi

mkdir -p "$OUT"/{bin,configs,runs}
if [[ -n "${BIN_DIR:-}" ]]; then
  cp "$BIN_DIR/bench" "$BIN_DIR/analyze" "$OUT/bin/"
  commit=${COMMIT:-unknown}
else
  echo "building binaries"
  go build -o "$OUT/bin/bench" ./cmd/bench
  go build -o "$OUT/bin/analyze" ./cmd/analyze
  commit=$(git rev-parse --short HEAD 2>/dev/null || echo unknown)
  [[ -z "$(git status --porcelain -- cmd internal 2>/dev/null)" ]] || commit="$commit+uncommitted"
fi
cfg="$OUT/configs/config.$CONFIG.yaml"
cp "$cfg_src" "$cfg"
gap="$(( 1000000 / REQ_RATE ))us"

for id in $MODELS; do
  name="solo_${SET}_${CONFIG}_node${id}"
  [[ "$BYZ_RATE" != 0 ]] && name="${name}_byz${BYZ_RATE}"
  [[ -n "$TAG" ]] && name="${name}_${TAG}"
  [[ "$MOCK" == 1 ]] && name="${name}_mock"
  r="$OUT/runs/$name"
  if [[ -f "$r.done" ]]; then echo "[$name] done before, skipped" | tee -a "$OUT/runs/progress.txt"; continue; fi
  args=(-config "$cfg" -testset "$SETS/$SET.jsonl" -solo-node "$id"
        -pacing burst -burst 1 -burst-gap "$gap" -burst-window 0 -quiet -logdir "" -out "$r.jsonl")
  (( N > 0 )) && args+=(-n "$N")
  [[ "$MOCK" == 1 ]] && args+=(-mock-llm all)
  if [[ "$BYZ_RATE" != 0 ]]; then
    printf 'seed: %s\nnodes: {%s: %s}\n' "$SEED" "$id" "$BYZ_RATE" > "$r.byz.yaml"
    args+=(-byzantine-config "$r.byz.yaml")
  fi
  extra=()
  [[ -n "$BENCH_ARGS" ]] && read -r -a extra <<< "$BENCH_ARGS"
  args+=(${extra[@]+"${extra[@]}"})
  { echo "name: $name"; echo "n: 1"; echo "node: $id"; echo "config: $cfg_src"; echo "test_set: $SETS/$SET.jsonl"
    echo "byzantine_rate: $BYZ_RATE"; echo "req_rate: $REQ_RATE"; echo "commit: $commit"; echo "bench: ${args[*]}"
    echo "started: $(date '+%F %T')"; } > "$r.meta"
  echo "[$name] started $(date +%T): node $id alone, $SET, $REQ_RATE req/s, byzantine $BYZ_RATE%" | tee -a "$OUT/runs/progress.txt"
  rc=0
  "$OUT/bin/bench" "${args[@]}" \
    > "$r.summary.txt" 2> >(if [[ "$GZIP" == 1 ]]; then gzip -c > "$r.log.gz"; else cat > "$r.log"; fi) &
  bench_pid=$! mon_pid=""
  if [[ "$MONITOR" == 1 ]]; then
    python3 -I scripts/cpu_monitor.py --pid "$bench_pid" --out "$r.cpu.tsv" > "$r.cpu.txt" 2>&1 &
    mon_pid=$!
  fi
  wait "$bench_pid" || rc=$?
  [[ -n "$mon_pid" ]] && { wait "$mon_pid" 2>/dev/null || true; }
  echo "ended: $(date '+%F %T') (exit $rc)" >> "$r.meta"
  if [[ $rc -ne 0 ]]; then
    echo "[$name] FAILED $(date +%T): bench exited $rc — not marked done, a rerun redoes it" | tee -a "$OUT/runs/progress.txt"
    continue
  fi
  "$OUT/bin/analyze" -in "$r.jsonl" > "$r.analyze.txt" 2>&1 || true
  if grep -qE '^  all +: answered 0 /' "$r.summary.txt"; then # every call failed (a spend limit, a bad key): redo it
    echo "[$name] FAILED $(date +%T): no request answered — $(zcat -f "$r.log.gz" "$r.log" 2>/dev/null | grep -m1 -oE 'api error: [^.]*' || echo 'see the log') — not marked done, a rerun redoes it" | tee -a "$OUT/runs/progress.txt"
    continue
  fi
  touch "$r.done"
  echo "[$name] finished $(date +%T): $(grep -m1 '^  all ' "$r.summary.txt" | sed 's/^ *all *: //')" | tee -a "$OUT/runs/progress.txt"
  python3 -I scripts/llm_run_summary.py "$OUT" --run "$name" || true # runs/<name>.experiment.md; rebuilds summary.md / .csv, experiments.md
done

python3 -I scripts/llm_run_summary.py "$OUT" > /dev/null || true
echo "summary: $OUT/summary.md"
