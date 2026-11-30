#!/usr/bin/env bash
# One distributed experiment over the hosts in hosts.tsv (after gen_config.sh
# and deploy.sh): start the nodes, start the client drivers at one shared time,
# wait for the run's checkpoint epochs, stop the nodes, pull every host's files
# and merge them into the JSONL, epochs file and summary of a cmd/bench run.
#
# Usage: scripts/deploy/run.sh <run-name> [bench args...]
#   bench args: cmd/bench flags for every role, files by the basenames deploy.sh shipped, e.g.
#     -testset n4_mixed.jsonl -mock n4_mixed.mock.jsonl -mock-llm all \
#     -pacing burst -burst 13 -burst-gap 100ms -quiet -node-log=false
#   Don't pass -out, -role, -id, -clients, -start-at, -dump-dir: run.sh sets them.
#   -crash <ids> leaves those nodes unstarted.
#
# Output: experiments/runs/<provider>/<run-name>/ — <run>.jsonl, <run>.epochs.jsonl,
# <run>.summary.txt, <run>.analyze.txt, raw/ (every host's files).
#
# Env: START_DELAY  s before the clients start (15; local 3)
#      READY_TIMEOUT  s for the nodes to connect (180)
#      MAX_CLOCK_OFFSET_MS  clock offset warned about (5)
#      FORCE=1      overwrite an existing run
#      RUNS_DIR     where the run directory goes (experiments/runs/<provider>)
#      NODE_GOGC / NODE_GOMEMLIMIT  the nodes' GOGC / GOMEMLIMIT (e.g. 400, 6GiB; unset: Go's defaults)
#      MERGE_ASYNC=1  merge and analyze in the background (log: <run>/merge.log)
set -euo pipefail
. "$(dirname "$0")/lib.sh"

RUN=${1:?usage: run.sh <run-name> [bench args...]}
shift
ARGS=("$@")
args_q() { [[ ${#ARGS[@]} -gt 0 ]] && printf '%q ' "${ARGS[@]}"; true; } # the bench args, quoted for a remote shell
PROV=$(provider)
OUT=${RUNS_DIR:-$REPO/experiments/runs/$PROV}/$RUN
[[ $OUT == /* ]] || OUT=$PWD/$OUT # a relative RUNS_DIR: the merge runs in another directory
if [[ -e $OUT && ${FORCE:-0} != 1 ]]; then die "$OUT exists (FORCE=1 to overwrite)"; fi
rm -rf "$OUT"
mkdir -p "$OUT/raw"
[[ -f $DEPLOY_DIR/stage/config.yaml ]] || die "not deployed — run gen_config.sh and deploy.sh"

local_run=0; [[ $PROV == local ]] && local_run=1
START_DELAY=${START_DELAY:-$(( local_run ? 3 : 15 ))}
READY_TIMEOUT=${READY_TIMEOUT:-180}
MAX_CLOCK_OFFSET_MS=${MAX_CLOCK_OFFSET_MS:-5}

# The nodes' GC settings, checked: they go into a remote shell command.
GCENV=""
if [[ -n ${NODE_GOGC:-} ]]; then
  [[ $NODE_GOGC =~ ^([0-9]+|off)$ ]] || die "NODE_GOGC must be a number or off, got $NODE_GOGC"
  GCENV+="GOGC=$NODE_GOGC "
fi
if [[ -n ${NODE_GOMEMLIMIT:-} ]]; then
  [[ $NODE_GOMEMLIMIT =~ ^[0-9]+(B|KiB|MiB|GiB|TiB)?$ ]] || die "NODE_GOMEMLIMIT must be like 6GiB, got $NODE_GOMEMLIMIT"
  GCENV+="GOMEMLIMIT=$NODE_GOMEMLIMIT "
fi

# -crash ids: nodes not started.
CRASH=""
for ((i = 0; i < ${#ARGS[@]}; i++)); do
  case ${ARGS[$i]} in
    -crash|--crash) CRASH=${ARGS[$((i + 1))]:-} ;;
    -crash=*|--crash=*) CRASH=${ARGS[$i]#*=} ;;
  esac
done
crashed() { [[ ",${CRASH// /}," == *",$1,"* ]]; }

{ echo "run: $RUN"; echo "provider: $PROV"; echo "args: $(args_q)"; echo "node gc: ${GCENV:-defaults}"; date; } >"$OUT/RUN"
cp "$HOSTS" "$OUT/hosts.tsv"
cp "$DEPLOY_DIR/stage/config.yaml" "$OUT/config.yaml"

NODES=()
while read -r row; do
  crashed "$(field "$row" 2)" && { say "node $(field "$row" 2): in -crash, not started"; continue; }
  NODES+=("$row")
done < <(hosts node)
CLIENTS=()
while read -r row; do CLIENTS+=("$row"); done < <(hosts client)
(( ${#NODES[@]} > 0 && ${#CLIENTS[@]} > 0 )) || die "need node and client rows"

# cleanup — on any exit, stop the nodes still running.
cleanup() {
  for row in "${NODES[@]}"; do
    on "$row" '[ -f out/node.pid ] && kill -TERM "$(cat out/node.pid)" 2>/dev/null; true' >/dev/null 2>&1 || true
  done
}
trap cleanup EXIT

# ── 1. nodes ─────────────────────────────────────────────────────────────────
for row in "${NODES[@]}"; do
  id=$(field "$row" 2)
  on "$row" "rm -rf out && mkdir -p out
set -a; [ -f .env ] && . ./.env; set +a
ulimit -n 65536 2>/dev/null || true
nohup env $GCENV./bench -role node -id $id -config config.yaml -logdir out/logs $(args_q) -dump-dir out >out/node.log 2>&1 </dev/null &
echo \$! >out/node.pid"
done
say "started ${#NODES[@]} nodes; waiting for them to connect"
deadline=$(( $(date +%s) + READY_TIMEOUT ))
for row in "${NODES[@]}"; do
  id=$(field "$row" 2)
  until [[ $(on "$row" "if [ -f out/node$id.ready ]; then echo ready; elif kill -0 \$(cat out/node.pid) 2>/dev/null; then echo wait; else echo dead; fi") == ready ]]; do
    st=$(on "$row" "kill -0 \$(cat out/node.pid) 2>/dev/null && echo up || echo dead")
    [[ $st == dead ]] && { on "$row" "tail -20 out/node.log" >&2; die "node $id exited"; }
    (( $(date +%s) < deadline )) || die "node $id not connected after ${READY_TIMEOUT}s"
    sleep 1
  done
done
say "all nodes connected"

# ── 2. clocks (send times share one timeline across machines) ────────────────
if (( ! local_run )); then
  for row in "${NODES[@]}" "${CLIENTS[@]}"; do
    off=$(on "$row" "chronyc tracking 2>/dev/null | awk '/System time/ {printf \"%.3f\", \$4 * 1000}'" || true)
    if [[ -z $off ]]; then
      say "WARNING: $(field "$row" 1) $(field "$row" 2): chronyc not available, clock offset unknown"
    elif awk -v o="$off" -v m="$MAX_CLOCK_OFFSET_MS" 'BEGIN { exit !(o > m) }'; then
      say "WARNING: $(field "$row" 1) $(field "$row" 2): clock offset ${off} ms > ${MAX_CLOCK_OFFSET_MS} ms"
    fi
  done
fi

# ── 3. clients ───────────────────────────────────────────────────────────────
START=$(( $(now_ms) + START_DELAY * 1000 ))
for row in "${CLIENTS[@]}"; do
  id=$(field "$row" 2)
  on "$row" "rm -rf out && mkdir -p out
ulimit -n 65536 2>/dev/null || true
nohup ./bench -role client -clients $id -config config.yaml $(args_q) -start-at $START -out out/client-$id.jsonl >out/client.log 2>&1 </dev/null &
echo \$! >out/client.pid"
done
say "started ${#CLIENTS[@]} client drivers; the run starts at $(date -r $((START / 1000)) +%H:%M:%S 2>/dev/null || date -d @$((START / 1000)) +%H:%M:%S)"
for row in "${CLIENTS[@]}"; do
  while [[ $(on "$row" "kill -0 \$(cat out/client.pid) 2>/dev/null && echo running || echo done") == running ]]; do sleep 5; done
done
for row in "${CLIENTS[@]}"; do
  id=$(field "$row" 2)
  pull "$row" out "$OUT/raw/client$id"
  [[ -f $OUT/raw/client$id/client-$id.meta.json ]] || { tail -20 "$OUT/raw/client$id/client.log" >&2; die "client driver $id failed (log in $OUT/raw/client$id)"; }
  grep -E "consensus_success|wall_time|in flight" "$OUT/raw/client$id/client.log" | sed "s/^/  client $id: /" || true
done

# ── 4. epochs: wait until the run's last intervals are certified ─────────────
first=${CLIENTS[0]}
on "$first" "rm -rf out/instances && mkdir -p out/instances" >/dev/null
push "$first" out/instances "$OUT"/raw/client*/client-*.meta.json
say "waiting for the checkpoint epochs"
on "$first" "./bench -role wait -config config.yaml $(args_q) -instances 'out/instances/*.meta.json' 2>&1 | tail -1"

# ── 5. stop the nodes; each writes its telemetry ─────────────────────────────
trap - EXIT
# Commented out: stopped and pulled one node at a time, the telemetry uncompressed.
# for row in "${NODES[@]}"; do on "$row" 'kill -TERM "$(cat out/node.pid)"'; done
# for row in "${NODES[@]}"; do
#   id=$(field "$row" 2)
#   for _ in $(seq 1 120); do
#     [[ $(on "$row" "kill -0 \$(cat out/node.pid) 2>/dev/null && echo up || echo down") == down ]] && break
#     sleep 1
#   done
#   pull "$row" out "$OUT/raw/node$id"
#   [[ -f $OUT/raw/node$id/node$id.telemetry.json ]] || say "WARNING: node $id wrote no telemetry (log: $OUT/raw/node$id/node.log)"
# done
stop_pull() { # stop_pull "<row>" — stop one node, wait for its telemetry, gzip it there, pull its out/
  local row=$1 id; id=$(field "$row" 2)
  on "$row" 'kill -TERM "$(cat out/node.pid)"' </dev/null
  for _ in $(seq 1 120); do
    [[ $(on "$row" "kill -0 \$(cat out/node.pid) 2>/dev/null && echo up || echo down" </dev/null) == down ]] && break
    sleep 1
  done
  on "$row" "[ -f out/node$id.telemetry.json ] && gzip -1 -f out/node$id.telemetry.json" </dev/null # ~10× smaller to pull
  pull "$row" out "$OUT/raw/node$id"
  [[ -f $OUT/raw/node$id/node$id.telemetry.json.gz || -f $OUT/raw/node$id/node$id.telemetry.json ]] ||
    say "WARNING: node $id wrote no telemetry (log: $OUT/raw/node$id/node.log)"
}
pids=() # every node at once
for row in "${NODES[@]}"; do stop_pull "$row" & pids+=($!); done
for p in "${pids[@]}"; do wait "$p" || true; done
say "nodes stopped, telemetry pulled"

# ── 6. merge, analyze ────────────────────────────────────────────────────────
# Commented out: the merge always ran here, holding up the next run or the teardown.
# (cd "$REPO" && go build -o "$DEPLOY_DIR/bin/bench-merge" ./cmd/bench)
# (cd "$DEPLOY_DIR/stage" && "$DEPLOY_DIR/bin/bench-merge" -role merge -config config.yaml ${ARGS[@]+"${ARGS[@]}"} \
#   -raw "$OUT/raw" -out "$OUT/$RUN.jsonl") 2>&1 | tee "$OUT/$RUN.summary.txt"
# (cd "$REPO" && go run ./cmd/analyze -in "$OUT/$RUN.jsonl") >"$OUT/$RUN.analyze.txt" 2>&1 || say "WARNING: cmd/analyze failed (see $OUT/$RUN.analyze.txt)"
# say "done: $OUT"
merge_run() { # merge_run <dir with config.yaml, the test set and bench-merge>
  (cd "$1" && ./bench-merge -role merge -config config.yaml ${ARGS[@]+"${ARGS[@]}"} \
    -raw "$OUT/raw" -out "$OUT/$RUN.jsonl") 2>&1 | tee "$OUT/$RUN.summary.txt"
  (cd "$REPO" && go run ./cmd/analyze -in "$OUT/$RUN.jsonl") >"$OUT/$RUN.analyze.txt" 2>&1 || say "WARNING: cmd/analyze failed (see $OUT/$RUN.analyze.txt)"
  say "done: $OUT"
}
MDIR=$OUT/.merge # this run's own copy of what the merge reads: a later deploy may replace the stage
rm -rf "$MDIR" && mkdir -p "$MDIR"
(cd "$REPO" && go build -o "$MDIR/bench-merge" ./cmd/bench)
cp "$DEPLOY_DIR/stage/config.yaml" "$MDIR/"
for f in "$DEPLOY_DIR/stage"/*; do # the test set: hard links, no copy (deploy.sh removes, never rewrites, stage files)
  [[ $(basename "$f") == config.yaml ]] || ln "$f" "$MDIR/" 2>/dev/null || cp "$f" "$MDIR/"
done
if [[ ${MERGE_ASYNC:-0} == 1 ]]; then # the machines are free now: merge in the background
  (merge_run "$MDIR" >"$OUT/merge.log" 2>&1; rm -rf "$MDIR") </dev/null &
  disown
  say "merging in the background: $OUT/merge.log (summary: $OUT/$RUN.summary.txt when done)"
else
  merge_run "$MDIR"
  rm -rf "$MDIR"
fi
