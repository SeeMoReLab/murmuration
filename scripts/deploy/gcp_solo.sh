#!/usr/bin/env bash
# Solo baseline runs (scripts/solo_run.sh, cmd/bench -solo-node) on one GCP VM: launches it, ships the
# binaries (built here), config, test sets and .env, runs solo_run.sh there and pulls the results back.
#
#   scripts/deploy/gcp_solo.sh setup      launch the VM (billable until teardown; asks unless YES=1)
#   scripts/deploy/gcp_solo.sh run        ship, start solo_run.sh on the VM, follow it, fetch at its end
#   scripts/deploy/gcp_solo.sh status     the VM's progress lines
#   scripts/deploy/gcp_solo.sh fetch      pull the VM's results here (again)
#   scripts/deploy/gcp_solo.sh teardown   fetch, then delete the VM and its firewall rules
#
# The run continues on the VM if the ssh drops; `run` again follows it. fetch merges the VM's runs
# into SOLO_OUT (a run of the same name is replaced) and rebuilds its summary.
#
# Env:
#   MODELS CONFIG SETS SET BYZ_RATE SEED REQ_RATE N TAG BENCH_ARGS MOCK   solo_run.sh's (run).
#             MODELS is required: node ids of CONFIG, or all; unset, the models are listed.
#             SETS: default paper_experiments/datasets/llm/benchmark_mix (single-benchmark sets:
#             paper_experiments/datasets/llm/single_benchmark)
#   SOLO_OUT  where the results land here (experiments/LLM_solo_gcp)
#   ZONE      setup: the VM's zone (us-east4-c)
#   MACHINE   setup: its machine type (n4a-highcpu-4)
#   VM_TAG    the VM's tag: name llmbft-<VM_TAG>-shared0, label, firewall rules (solo)
#   SPOT YES GCP_PROJECT   gcp/launch.sh's
#   POLL      seconds between progress checks while following a run (30)
#
#   YES=1 scripts/deploy/gcp_solo.sh setup
#   MODELS=all scripts/deploy/gcp_solo.sh run                  # all four models, honest, 50 req/s
#   MODELS="1 3" BYZ_RATE=10 scripts/deploy/gcp_solo.sh run    # DeepSeek high and low, 10% Byzantine
#   SETS=paper_experiments/datasets/llm/single_benchmark SET=exp2.1_squad_validation_1000 MODELS=all scripts/deploy/gcp_solo.sh run
#   scripts/deploy/gcp_solo.sh teardown
set -euo pipefail
cd "$(dirname "$0")/../.."

export DEPLOY_DIR=${GCP_SOLO_DIR:-$PWD/deployrun/gcpsolo} # its own deployment: never deployrun/gcp's
. scripts/deploy/lib.sh

VM_TAG=${VM_TAG:-solo}
ZONE=${ZONE:-us-east4-c}
MACHINE=${MACHINE:-n4a-highcpu-4}
OUT=${SOLO_OUT:-experiments/LLM_solo_gcp}
POLL=${POLL:-30}
SETS=${SETS:-paper_experiments/datasets/llm/benchmark_mix} # solo_run.sh's default
CONFIG=${CONFIG:-llm.n4}
SET=${SET:-exp1_default}
MOCK=${MOCK:-0}
REMOTE_OUT=experiments/LLM_solo

row() { hosts client | head -1; }
# remote <script> — run a bash script in the VM's working directory.
remote() { on "$(row)" "$1"; }

fetch() {
  [[ -f $HOSTS ]] || return 0
  remote true >/dev/null 2>&1 || { say "VM unreachable — nothing fetched (what $OUT holds is from an earlier fetch)"; return 1; }
  # Merged into OUT, never replacing it: a new VM holds only its own runs, OUT every run fetched before.
  local tmp; tmp=$(mktemp -d)
  pull "$(row)" "$REMOTE_OUT" "$tmp"
  pull "$(row)" logs "$OUT/remote" # solo_run.sh's own output
  mkdir -p "$OUT/runs"
  [[ -d $tmp/configs ]] && cp -R "$tmp/configs" "$OUT/"
  for f in "$tmp"/runs/*; do
    [[ -e $f && ${f##*/} != progress.txt ]] && cp "$f" "$OUT/runs/"
  done
  if [[ -f $tmp/runs/progress.txt ]]; then # the VM's progress lines this OUT doesn't have yet
    touch "$OUT/runs/progress.txt"
    grep -vxF -f "$OUT/runs/progress.txt" "$tmp/runs/progress.txt" >>"$OUT/runs/progress.txt" || true
  fi
  rm -rf "$tmp"
  python3 -I scripts/llm_run_summary.py "$OUT" >/dev/null || true # summary.md / .csv, experiments.md over every run in OUT
  say "results in $OUT (summary: $OUT/summary.md)"
}

# progress_from <n> — print the VM's progress lines after the first n; then "pid alive|dead", "finished <rc>" if it ended.
progress_from() {
  remote "tail -n +$(( $1 + 1 )) $REMOTE_OUT/runs/progress.txt 2>/dev/null
    pid=\$(cat logs/solo.pid 2>/dev/null || true)
    if [ -n \"\$pid\" ] && kill -0 \"\$pid\" 2>/dev/null; then echo __ALIVE__; fi
    if [ -f logs/solo.finished ]; then echo __FINISHED__ \$(cat logs/solo.finished); fi"
}

follow() {
  local seen=0 out lines alive rc
  say "following the run on the VM (every ${POLL}s; Ctrl-C stops following only — the run goes on)"
  while :; do
    out=$(progress_from "$seen") || { say "VM unreachable — retrying"; sleep "$POLL"; continue; }
    lines=$(grep -v '^__' <<<"$out" || true)
    if [[ -n $lines ]]; then echo "$lines"; seen=$(( seen + $(grep -c . <<<"$lines") )); fi
    rc=$(sed -n 's/^__FINISHED__ //p' <<<"$out")
    alive=$(grep -c '^__ALIVE__' <<<"$out" || true)
    if [[ -n $rc ]]; then
      (( rc == 0 )) && say "run ended" || say "solo_run.sh exited $rc — see $OUT/remote/solo.out"
      fetch
      return 0
    fi
    if (( alive == 0 )); then
      say "the run on the VM is gone without finishing — see $OUT/remote/solo.out"
      fetch
      return 1
    fi
    sleep "$POLL"
  done
}

case ${1:-} in
  ""|-h|--help)
    sed -n '2,/^set -euo/p' "$0" | sed '$d; s/^# \{0,1\}//'
    ;;
  setup)
    [[ -f $HOSTS ]] && die "already launched ($HOSTS) — teardown first"
    say "launching one $MACHINE in $ZONE (tag $VM_TAG)"
    TAG=$VM_TAG GCP_ZONE=$ZONE NODE_TYPE=$MACHINE NODES=1 CLIENT_MACHINES=1 SHARED_MACHINES=1 \
      scripts/deploy/gcp/launch.sh
    say "next: MODELS=… scripts/deploy/gcp_solo.sh run"
    ;;
  run)
    [[ -f $HOSTS ]] || die "no VM — run: scripts/deploy/gcp_solo.sh setup"
    if [[ $(remote 'pid=$(cat logs/solo.pid 2>/dev/null || true); [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null && echo yes || true') == yes ]]; then
      say "a run is already going on the VM — following it"
      follow; exit
    fi
    [[ -n ${MODELS:-} ]] || exec scripts/solo_run.sh # lists the models and exits
    [[ $MOCK == 1 || -f .env ]] || die "no .env (the model API keys, shipped to the VM)"
    cfg=cluster_config/config.$CONFIG.yaml
    [[ -f $cfg ]] || die "no $cfg"
    [[ -s $SETS/$SET.jsonl ]] || die "no test set $SETS/$SET.jsonl"
    r=$(row); arch=$(field "$r" 6)
    bin=$DEPLOY_DIR/bin; mkdir -p "$bin"
    say "building bench and analyze for linux/$arch"
    if [[ $arch == local ]]; then
      go build -o "$bin/bench" ./cmd/bench && go build -o "$bin/analyze" ./cmd/analyze
    else
      GOOS=linux GOARCH=$arch CGO_ENABLED=0 go build -o "$bin/bench" ./cmd/bench
      GOOS=linux GOARCH=$arch CGO_ENABLED=0 go build -o "$bin/analyze" ./cmd/analyze
    fi
    commit=$(git rev-parse --short HEAD 2>/dev/null || echo unknown)
    [[ -z "$(git status --porcelain -- cmd internal 2>/dev/null)" ]] || commit="$commit+uncommitted"
    # The VM's runner: solo_run.sh's settings, the keys, then solo_run.sh with the shipped binaries.
    runner=$DEPLOY_DIR/solo_remote.sh
    {
      echo '#!/usr/bin/env bash'
      echo 'set -a; [ -f .env ] && . ./.env; set +a'
      for v in MODELS CONFIG SETS SET BYZ_RATE SEED REQ_RATE N TAG BENCH_ARGS MOCK; do
        [[ -n ${!v:-} ]] && printf 'export %s=%q\n' "$v" "${!v}"
      done
      printf 'export BIN_DIR=bin SOLO_OUT=%q COMMIT=%q\n' "$REMOTE_OUT" "$commit"
      echo 'rc=0; bash scripts/solo_run.sh || rc=$?'
      echo 'echo $rc > logs/solo.finished'
    } >"$runner"
    say "shipping to the VM"
    push "$r" bin "$bin/bench" "$bin/analyze"
    push "$r" scripts scripts/solo_run.sh scripts/llm_run_summary.py scripts/cpu_monitor.py
    push "$r" cluster_config "$cfg"
    push "$r" "$SETS" "$SETS/$SET.jsonl"
    push "$r" . "$runner"
    [[ -f .env ]] && push "$r" . .env
    remote 'mkdir -p logs; rm -f logs/solo.finished
      nohup bash solo_remote.sh > logs/solo.out 2>&1 < /dev/null &
      echo $! > logs/solo.pid'
    say "started on the VM: MODELS=$MODELS, $SET, ${REQ_RATE:-50} req/s, byzantine ${BYZ_RATE:-0}%"
    follow
    ;;
  status)
    [[ -f $HOSTS ]] || die "no VM"
    out=$(progress_from 0)
    grep -v '^__' <<<"$out" || true
    if grep -q '^__FINISHED__' <<<"$out"; then echo "(ended: exit $(sed -n 's/^__FINISHED__ //p' <<<"$out"))"
    elif grep -q '^__ALIVE__' <<<"$out"; then echo "(running)"
    else echo "(no run going)"; fi
    ;;
  fetch)
    [[ -f $HOSTS ]] || die "no VM"
    fetch
    ;;
  teardown)
    if [[ -f $HOSTS ]]; then fetch || say "fetch failed — tearing down anyway"; fi
    scripts/deploy/gcp/teardown.sh
    rm -rf "$DEPLOY_DIR/bin" "$DEPLOY_DIR/solo_remote.sh"
    ;;
  *) die "unknown command $1 — setup | run | status | fetch | teardown" ;;
esac
