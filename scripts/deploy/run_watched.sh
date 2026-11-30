#!/usr/bin/env bash
# run.sh, watched: polls every node's status file (out/node<id>.status) every POLL s;
# on the first epoch mismatch it stops the run, marks its directory ABORTED and pulls
# every host's out/ into its raw/. Otherwise the run ends as run.sh ends it.
#
# Usage: scripts/deploy/run_watched.sh <run-name> [bench args...]   (as run.sh)
# Env: POLL (2), RUNS_DIR and run.sh's own.
# Exit: run.sh's status; 3 when the run was stopped for an epoch mismatch.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
. "$HERE/lib.sh"

RUN=${1:?usage: run_watched.sh <run-name> [bench args...]}
POLL=${POLL:-2}
OUT=${RUNS_DIR:-$REPO/experiments/runs/$(provider)}/$RUN

mismatches() { # the sum of every node's live epoch-mismatch count (0 before the status files exist)
  local row id c sum=0
  while read -r row; do
    id=$(field "$row" 2)
    c=$(on "$row" "awk '/^epoch_mismatches /{print \$2}' out/node$id.status 2>/dev/null" </dev/null 2>/dev/null || true)
    [[ $c =~ ^[0-9]+$ ]] && sum=$(( sum + c ))
  done < <(hosts node)
  echo "$sum"
}

stop_all() { # the client drivers and nodes run.sh started, then run.sh
  local row
  while read -r row; do
    on "$row" '[ -f out/client.pid ] && kill -TERM "$(cat out/client.pid)" 2>/dev/null; true' </dev/null >/dev/null 2>&1 || true
  done < <(hosts client)
  while read -r row; do
    on "$row" '[ -f out/node.pid ] && kill -TERM "$(cat out/node.pid)" 2>/dev/null; true' </dev/null >/dev/null 2>&1 || true
  done < <(hosts node)
  kill -TERM "$runpid" 2>/dev/null || true
  wait "$runpid" 2>/dev/null || true
}

# No status file of an earlier run may be read for this one.
while read -r row; do on "$row" 'rm -f out/node*.status' </dev/null >/dev/null 2>&1 || true; done < <(hosts node)

"$HERE/run.sh" "$@" &
runpid=$!
trap 'stop_all' INT TERM
while kill -0 "$runpid" 2>/dev/null; do
  sleep "$POLL"
  m=$(mismatches)
  if (( m > 0 )); then
    say "epoch mismatch: $m refusals — stopping $RUN"
    stop_all
    mkdir -p "$OUT"
    echo "stopped: $m epoch mismatches" >"$OUT/ABORTED"
    sleep 5 # the nodes write their telemetry and history on SIGTERM
    while read -r row; do # what each host wrote (status, history, telemetry), as run.sh would pull it
      pull "$row" out "$OUT/raw/$(field "$row" 1)$(field "$row" 2)"
    done < <(hosts)
    say "stopped; marked $OUT/ABORTED; hosts' files in $OUT/raw"
    exit 3
  fi
done
rc=0
wait "$runpid" || rc=$?
exit "$rc"
