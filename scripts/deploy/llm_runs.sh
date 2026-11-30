#!/usr/bin/env bash
# Real-LLM runs over a distributed deployment (NODES nodes, one client machine), on this
# machine (PROVIDER=local) or on GCP (PROVIDER=gcp, the default):
#
#   scripts/deploy/llm_runs.sh setup       launch the machines (unless launched), build the config,
#                                          ship the test sets and Byzantine configs
#   scripts/deploy/llm_runs.sh <key> …     run those experiments, one after another, each with its
#                                          per-epoch scores
#   scripts/deploy/llm_runs.sh sweep       one run per rate (or in-flight cap) of SWEEP_KEY's test set,
#                                          stopping after the first run with an LLM API error
#   scripts/deploy/llm_runs.sh teardown    local: stop leftover processes; gcp*: delete the VMs
#   scripts/deploy/llm_runs.sh list        the keys and their runs
#
#   keys: 1 2.1 2.2 2.3 3.1 3.2 3.3 4.2 4.3 4.4 5 6.1c 6.1s 6.2e 6.3, and 2.x.<benchmark>_<split>_<count>,
#         one per test set exp2.x_<…>.jsonl in paper_experiments/datasets/llm/single_benchmark
#         (2.x.<benchmark> alone when it has one). 4.2 / 4.3 / 4.4 need NODES=7 / 10 / 13, every
#         other key NODES=4. 5: experiment 1 on a multi-zone or multi-region deployment;
#         6.1c: node 3 down; 6.1s: node 3 silent; 6.2e, 6.3: Byzantine node 3.
#         The test sets are built by datasets/reproduce and copied into
#         paper_experiments/datasets/llm/ (paper_experiments/README.md, step 1).
#
# Every run starts fresh nodes and stops them at its end. API calls: every run bills.
#
# Env (default):
#   PROVIDER  local | gcp (one zone) | gcpregion | gcpgeo (gcp); gcpregion/gcpgeo put node i in
#             ZONES[i] and one client VM in each node's zone
#   TAG       in the run names <experiment>_<TAG> (local, zone, region, geo by PROVIDER)
#   OUT       where the runs land (experiments/LLM_run_<TAG>): OUT/runs/<name>/ as run.sh writes
#             it, plus <name>.epoch_scores.{jsonl,csv}; OUT/progress.txt
#   NODES     setup: the cluster size (4); one size per deployment (teardown before another)
#   CONFIG    setup: base config (cluster_config/config.llm.n<NODES>.yaml); CHECKPOINT_INTERVAL /
#             EPOCH_LAG are passed to gen_config.sh
#   EXP_SETS  setup: experiments 1-6's test sets (paper_experiments/datasets/llm/benchmark_mix)
#             if the default baseline is missing, setup can ship the sample baseline instead
#   ZONE NODE_TYPE CLIENT_TYPE   gcp setup (us-east4-c, n4a-highcpu-4, n4a-highcpu-2)
#   ZONES     gcpregion / gcpgeo setup, one zone per node (gcpregion: us-central1-a/b/c/f;
#             gcpgeo: us-east4-c us-east1-b us-west1-b us-west4-b)
#   YES       1: launch without asking
#   PACING    the bench's pacing flags for <key> runs (closed loop, at most 100 in flight)
#   N         >0: only the first N tasks (runs named <name>_n<N>)
#   FORCE     1: rerun a run whose summary is already in OUT
#   STOP_AFTER  each run's time limit from its first request (200s; 0: none)
#   MOCK      1: every node on the mock LLM, no API call (runs named <name>_mock)
#   SWEEP_KEY    sweep: the experiment whose test set and flags it uses (1)
#   SWEEP_N      sweep: its first SWEEP_N tasks (500; N takes its place)
#   SWEEP_LOOP   sweep: open (default) or closed
#   SWEEP_RATES  open loop: req/s ("30 40 50 60"), runs named <name>_r<rate>
#   SWEEP_INFLIGHT  closed loop: in-flight caps, multiples of 10 ("100 200 300 500"), runs <name>_c<cap>
#
#   PROVIDER=local scripts/deploy/llm_runs.sh setup
#   N=40 PROVIDER=local scripts/deploy/llm_runs.sh 1                       # a smoke run
#   PROVIDER=local scripts/deploy/llm_runs.sh teardown
#   scripts/deploy/llm_runs.sh setup && scripts/deploy/llm_runs.sh 2.1    # on GCP
set -euo pipefail
cd "$(dirname "$0")/../.."

# Keep the Mac awake: every run is driven from here.
if [[ -z "${EXP_CAFFEINATED:-}" ]] && command -v caffeinate >/dev/null; then
  EXP_CAFFEINATED=1 exec caffeinate -i "$0" "$@"
fi

export PROVIDER=${PROVIDER:-gcp}
case $PROVIDER in
  local)     TAG=${TAG:-local} ;;
  gcp)       TAG=${TAG:-zone} ;;
  gcpregion) TAG=${TAG:-region}; ZONES=${ZONES:-"us-central1-a us-central1-b us-central1-c us-central1-f"} ;;
  gcpgeo)    TAG=${TAG:-geo}; ZONES=${ZONES:-"us-east4-c us-east1-b us-west1-b us-west4-b"} ;;
  *)         echo "PROVIDER must be local, gcp, gcpregion or gcpgeo" >&2; exit 1 ;;
esac
OUT=${OUT:-experiments/LLM_run_$TAG}
ZONE=${ZONE:-us-east4-c}
NODE_TYPE=${NODE_TYPE:-n4a-highcpu-4}
CLIENT_TYPE=${CLIENT_TYPE:-n4a-highcpu-2}
NODES=${NODES:-4}
CONFIG=${CONFIG:-cluster_config/config.llm.n$NODES.yaml}
PACING=${PACING:-"-pacing burst -burst 10 -burst-gap 1ms -burst-window 10 -quiet"}
N=${N:-0}
FORCE=${FORCE:-0}
MOCK=${MOCK:-0}
STOP_AFTER=${STOP_AFTER:-200s}
SWEEP_RATES=${SWEEP_RATES:-"30 40 50 60"}
SWEEP_KEY=${SWEEP_KEY:-1}
SWEEP_N=${SWEEP_N:-500}
SWEEP_LOOP=${SWEEP_LOOP:-open}
SWEEP_INFLIGHT=${SWEEP_INFLIGHT:-"100 200 300 500"}
DEP=deployrun/$PROVIDER
SETS=paper_experiments/datasets/llm/single_benchmark
# Experiments 1-6's test sets (keys 1, 2.1-2.3, 3.x, 4.x, 5, 6.x): the benchmark-drawn sets (build_mix.py, seed 67;
# rebuilt and checked by datasets/reproduce, see paper_experiments/README.md). Setup ships them; re-run setup after
# changing it.
EXP_SETS_OVERRIDE=${EXP_SETS:-}
EXP_SETS=${EXP_SETS:-paper_experiments/datasets/llm/benchmark_mix}
# Experiment 2 per benchmark: one key per test set exp2.x_<benchmark>_<split>_<count>.jsonl, 2.x.<benchmark>_<split>_<count>
# (every such file in $SETS); 2.x.<benchmark> alone names a benchmark's only test set.
BENCH_KEYS=$(shopt -s nullglob; for f in "$SETS"/exp2.[123]_*_*.jsonl; do b=${f##*/}; b=${b%.jsonl}; echo "${b:3:3}.${b:7}"; done)
ORDER="1 2.1 2.2 2.3 3.1 3.2 3.3 4.2 4.3 4.4 5 6.1c 6.1s 6.2e 6.3 $(echo $BENCH_KEYS)"

# bench_set <key> — the basename of a 2.x.<name> key's test set: exp2.x_<name>.jsonl, else the one exp2.x_<name>_*.jsonl.
bench_set() {
  local p=${1%.${1#*.*.}} n=${1#*.*.}
  [[ -f $SETS/exp${p}_$n.jsonl ]] && { echo "exp${p}_$n.jsonl"; return; }
  local m=("$SETS/exp${p}_${n}"_*.jsonl)
  [[ ${#m[@]} == 1 && -f ${m[0]} ]] || {
    echo "key $1 names no single test set; one of:$(for f in "${m[@]}"; do [[ -f $f ]] && b=${f##*/} && echo -n " ${b:3:3}.${b:7:${#b}-13}"; done)" >&2
    return 1; }
  basename "${m[0]}"
}

# spec <key> — the run's name and its bench flags (files by the basenames setup ships).
spec() {
  local s
  case $1 in
    1)    s="exp1_default_${TAG} -testset exp1_default.jsonl" ;;
    5)    s="exp5_${TAG} -testset exp1_default.jsonl" ;;
    4.2)  s="exp4.2_n7_${TAG} -testset exp4.2_n7.jsonl" ;;
    4.3)  s="exp4.3_n10_${TAG} -testset exp4.3_n10.jsonl" ;;
    4.4)  s="exp4.4_n13_${TAG} -testset exp4.4_n13.jsonl" ;;
    2.1)  s="exp2.1_verification_${TAG} -testset exp2.1_verification.jsonl" ;;
    2.2)  s="exp2.2_selection_${TAG} -testset exp2.2_selection.jsonl" ;;
    2.3)  s="exp2.3_ranking_${TAG} -testset exp2.3_ranking.jsonl" ;;
    3.1)  s="exp3.1_load_40-20-20-20_${TAG} -testset exp3.1_load_40-20-20-20.jsonl" ;;
    3.2)  s="exp3.2_load_70-10-10-10_${TAG} -testset exp3.2_load_70-10-10-10.jsonl" ;;
    3.3)  s="exp3.3_load_100-0-0-0_${TAG} -testset exp3.3_load_100-0-0-0.jsonl" ;;
    6.1c) s="exp6.1_crash_${TAG} -testset exp1_default.jsonl -crash 3" ;;
    6.1s) s="exp6.1_crash_silent_${TAG} -testset exp1_default.jsonl -byzantine 3:crash_silent" ;;
    6.2e) s="exp6.2e_byz_exact_${TAG} -testset exp1_default.jsonl -byzantine-config byz_node3_solution_exact.yaml" ;;
    6.3)  s="exp6.3_byz_${TAG} -testset exp1_default.jsonl -byzantine-config byz_node3_protocol.yaml" ;;
    2.[123].*)
          local f; f=$(bench_set "$1") || return 1
          s="${f%.jsonl}_${TAG} -testset $f" ;;
    *)    return 1 ;;
  esac
  echo "$s"
}

mkdir -p "$OUT/runs"
log() { echo "[$(date '+%F %T')] $*" | tee -a "$OUT/progress.txt"; }

# llm_errors <run dir> — the run's LLM errors: the nodes' failed LLM calls (generation or
# judge) whose cause is not the protocol cancelling the call. Prints "<count> <first one>".
llm_errors() {
  local lines
  lines=$(cat "$1"/raw/node*/node.log 2>/dev/null |
    grep -E '\] (llm generate error|ranker error \()' |
    grep -v -E 'context canceled|context deadline exceeded' || true)
  if [[ -n $lines ]]; then
    echo "$(echo "$lines" | wc -l | tr -d ' ') $(echo "$lines" | head -1 | cut -c1-200)"
  else
    echo 0
  fi
}

# llm_cancelled <run dir> — LLM calls the protocol cut off (a phase ended, or the round timed out).
llm_cancelled() {
  cat "$1"/raw/node*/node.log 2>/dev/null | grep -E '\] (llm generate error|ranker error \()' |
    grep -c -E 'context canceled|context deadline exceeded' || true
}

# steady <jsonl> — requests per second between 10% and 90% of the requests done.
steady() {
  python3 -I - "$1" <<'PY'
import json, sys
rs = [json.loads(l) for l in open(sys.argv[1]) if l.strip()]
t0 = min(r.get("sent_at_ms", 0) for r in rs)
done = sorted(r.get("sent_at_ms", 0) + r["total_ms"] - t0 for r in rs if r.get("success"))
lo, hi = int(0.1 * len(rs)), int(0.9 * len(rs))
ok = len(done) >= hi and done[hi - 1] > done[lo - 1]
print("%.1f" % ((hi - lo) / ((done[hi - 1] - done[lo - 1]) / 1000)) if ok else "-")
PY
}

# run_one <name> <bench flags…> — one run into OUT/runs/<name>, then its per-epoch scores.
# Returns 0 when the run completed (or was already done), 1 when run.sh failed.
run_one() {
  local name=$1 dir=$OUT/runs/$1
  shift
  if [[ $FORCE != 1 && -f $dir/$name.summary.txt ]]; then
    log "skip $name (already in $dir; FORCE=1 to rerun)"; return 0
  fi
  log "start $name"
  local limit=()
  [[ $STOP_AFTER == 0 || $STOP_AFTER == 0s ]] || limit=(-stop-after "$STOP_AFTER")
  if FORCE=1 RUNS_DIR="$OUT/runs" scripts/deploy/run.sh "$name" "$@" ${limit[@]+"${limit[@]}"}; then
    scripts/epoch_scores.py "$dir" || log "epoch scores failed for $name"
    log "done $name — $(grep -m1 'consensus_success' "$dir/$name.summary.txt" | sed 's/^ *//')"
    return 0
  fi
  log "FAILED $name"
  return 1
}

deployed() {
  [[ -f $DEP/hosts.tsv && -f $DEP/stage/config.yaml ]] ||
    { echo "no $PROVIDER deployment — run: PROVIDER=$PROVIDER $0 setup" >&2; exit 1; }
}

case ${1:-} in
  ""|-h|--help)
    sed -n '2,/^set -euo/p' "$0" | sed '$d; s/^# \{0,1\}//'
    exit 0 ;;
  list)
    for k in $ORDER; do printf '  %-5s %s\n' "$k" "$(spec "$k")"; done
    exit 0 ;;
  setup)
    [[ -f .env ]] || { echo "no .env (the model API keys, shipped to the nodes)" >&2; exit 1; }
    testsets=(
      "$EXP_SETS/exp1_default.jsonl" "$EXP_SETS/exp2.1_verification.jsonl" "$EXP_SETS/exp2.2_selection.jsonl"
      "$EXP_SETS/exp2.3_ranking.jsonl" "$EXP_SETS/exp3.1_load_40-20-20-20.jsonl"
      "$EXP_SETS/exp3.2_load_70-10-10-10.jsonl" "$EXP_SETS/exp3.3_load_100-0-0-0.jsonl"
      "$EXP_SETS/exp4.2_n7.jsonl" "$EXP_SETS/exp4.3_n10.jsonl" "$EXP_SETS/exp4.4_n13.jsonl"
    )
    sample=paper_experiments/datasets/sample/exp1_default.jsonl
    if [[ -z $EXP_SETS_OVERRIDE && ! -f ${testsets[0]} && -f $sample ]]; then
      log "using sample baseline $sample"
      testsets=("$sample")
    fi
    for k in $BENCH_KEYS; do
      testsets+=("$SETS/$(bench_set "$k")")
    done
    for file in "${testsets[@]}"; do
      [[ -f $file ]] || { echo "not a file: $file" >&2; exit 1; }
    done
    if [[ -f $DEP/hosts.tsv ]]; then
      (( $(grep -c '^node' "$DEP/hosts.tsv") == NODES )) ||
        { echo "the $PROVIDER deployment has $(grep -c '^node' "$DEP/hosts.tsv") nodes, not NODES=$NODES — teardown first" >&2; exit 1; }
      log "$PROVIDER deployment already launched ($DEP/hosts.tsv) — configuring and shipping only"
    # Commented out: always 4 nodes.
    # elif [[ $PROVIDER == local ]]; then
    #   log "launching 4 node processes + 1 client process on this machine"
    #   scripts/deploy/local/launch.sh 4 1
    # elif [[ $PROVIDER == gcpregion || $PROVIDER == gcpgeo ]]; then
    #   log "launching 4 × $NODE_TYPE nodes in $ZONES, + 4 × $CLIENT_TYPE clients in their nodes' zones"
    #   NODES=4 CLIENT_MACHINES=4 NODE_TYPE=$NODE_TYPE CLIENT_TYPE=$CLIENT_TYPE ZONES=$ZONES CLIENT_ZONES=$ZONES \
    #     scripts/deploy/$PROVIDER/launch.sh
    # else
    #   log "launching 4 × $NODE_TYPE nodes + 1 × $CLIENT_TYPE client in $ZONE"
    #   NODES=4 CLIENT_MACHINES=1 NODE_TYPE=$NODE_TYPE CLIENT_TYPE=$CLIENT_TYPE GCP_ZONE=$ZONE \
    #     scripts/deploy/gcp/launch.sh
    # fi
    elif [[ $PROVIDER == local ]]; then
      log "launching $NODES node processes + 1 client process on this machine"
      scripts/deploy/local/launch.sh "$NODES" 1
    elif [[ $PROVIDER == gcpregion || $PROVIDER == gcpgeo ]]; then
      log "launching $NODES × $NODE_TYPE nodes in $ZONES, + $NODES × $CLIENT_TYPE clients in their nodes' zones"
      NODES=$NODES CLIENT_MACHINES=$NODES NODE_TYPE=$NODE_TYPE CLIENT_TYPE=$CLIENT_TYPE ZONES=$ZONES CLIENT_ZONES=$ZONES \
        scripts/deploy/$PROVIDER/launch.sh
    else
      log "launching $NODES × $NODE_TYPE nodes + 1 × $CLIENT_TYPE client in $ZONE"
      NODES=$NODES CLIENT_MACHINES=1 NODE_TYPE=$NODE_TYPE CLIENT_TYPE=$CLIENT_TYPE GCP_ZONE=$ZONE \
        scripts/deploy/gcp/launch.sh
    fi
    scripts/deploy/gen_config.sh "$CONFIG"
    SHIP_ENV=1 scripts/deploy/deploy.sh "${testsets[@]}" \
      paper_experiments/configs/byz_node3_protocol.yaml paper_experiments/configs/byz_node3_solution_exact.yaml
    log "setup done ($PROVIDER, $(grep -E 'checkpoint_interval|epoch_lag' "$DEP/stage/config.yaml" | awk '{printf "%s %s ", $1, $2}')) — run: PROVIDER=$PROVIDER $0 <key> … | sweep"
    exit 0 ;;
  teardown)
    scripts/deploy/$PROVIDER/teardown.sh
    log "$PROVIDER deployment torn down"
    exit 0 ;;
  sweep)
    deployed
    read -r -a a <<<"$(spec "$SWEEP_KEY")" || { echo "unknown SWEEP_KEY: $SWEEP_KEY" >&2; exit 1; }
    base=${a[0]}
    extra=()
    n=$N
    (( n > 0 )) || n=$SWEEP_N
    if (( n > 0 )); then base+="_n$n"; extra=(-n "$n"); fi
    if [[ $MOCK == 1 ]]; then base+="_mock"; extra+=(-mock-llm all); fi
    case $SWEEP_LOOP in
      open)   values=$SWEEP_RATES suffix=r unit="req/s" ;;
      closed) values=$SWEEP_INFLIGHT suffix=c unit="in flight" ;;
      *)      echo "SWEEP_LOOP must be open or closed" >&2; exit 1 ;;
    esac
    rows=()
    for v in $values; do
      [[ $v =~ ^[0-9]+$ && $v -gt 0 ]] || { echo "sweep values must be whole numbers, got $v" >&2; exit 1; }
      if [[ $SWEEP_LOOP == open ]]; then
        pace=(-pacing burst -burst 1 -burst-gap "$(( 1000000 / v ))us" -burst-window 0 -quiet)
      else
        (( v % 10 == 0 )) || { echo "in-flight caps must be multiples of 10, got $v" >&2; exit 1; }
        pace=(-pacing burst -burst 10 -burst-gap 1ms -burst-window "$(( v / 10 ))" -quiet)
      fi
      name=${base}_$suffix$v dir=$OUT/runs/${base}_$suffix$v
      if ! run_one "$name" "${a[@]:1}" "${pace[@]}" ${extra[@]+"${extra[@]}"}; then
        log "sweep stopped at $v $unit: the run failed"; break
      fi
      errs=$(llm_errors "$dir")
      sum=$dir/$name.summary.txt
      rows+=("$(printf '%5s %-9s  committed %-22s steady %6s, wall %6s req/s  latency %-50s  LLM errors %s, cut off %s  epoch refusals %s' \
        "$v" "$unit" "$(grep -m1 consensus_success "$sum" | sed 's/.*: *//')" "$(steady "$dir/$name.jsonl")" \
        "$(grep -m1 wall_time "$sum" | sed -E 's/.*, ([0-9.]+) samples\/s.*/\1/')" \
        "$(grep -m1 -E '^ +all +:' "$sum" | sed 's/^ *all *: *//; s/ *\[.*//')" "${errs%% *}" "$(llm_cancelled "$dir")" \
        "$(grep -m1 'epoch mismatches' "$sum" | sed 's/.*: *//; s/ refusals.*//')")")
      if [[ ${errs%% *} != 0 ]]; then
        log "sweep stopped at $v $unit: ${errs%% *} LLM error(s), e.g. ${errs#* }"
        break
      fi
    done
    log "sweep results ($OUT/runs/${base}_$suffix*):"
    for row in ${rows[@]+"${rows[@]}"}; do log "$row"; done
    exit 0 ;;
esac

# Runs: every argument a key.
for k in "$@"; do spec "$k" >/dev/null || { echo "unknown key: $k (see: $0 list)" >&2; exit 1; }; done
deployed
# A test set has one client per node: a key runs only on a deployment of its size.
have=$(grep -c '^node' "$DEP/hosts.tsv")
for k in "$@"; do
  case $k in 4.2) want=7 ;; 4.3) want=10 ;; 4.4) want=13 ;; *) want=4 ;; esac
  (( have == want )) || { echo "key $k needs $want nodes, the $PROVIDER deployment has $have (setup with NODES=$want)" >&2; exit 1; }
done
read -r -a pacing <<<"$PACING"
done_runs=() failed=()
for k in "$@"; do
  read -r -a a <<<"$(spec "$k")"
  name=${a[0]}
  extra=()
  if (( N > 0 )); then name+="_n$N"; extra=(-n "$N"); fi
  if [[ $MOCK == 1 ]]; then name+="_mock"; extra+=(-mock-llm all); fi
  if run_one "$name" "${a[@]:1}" "${pacing[@]}" ${extra[@]+"${extra[@]}"}; then
    done_runs+=("$name")
  else
    failed+=("$name")
  fi
done

log "finished: ${#done_runs[@]} run(s) done${failed[0]+, failed: ${failed[*]}}"
for name in ${done_runs[@]+"${done_runs[@]}"}; do
  printf '  %-36s %s\n' "$name" "$(grep -m1 -E '^ +all +:' "$OUT/runs/$name/$name.summary.txt" | sed 's/^ *all *: *//')"
done
