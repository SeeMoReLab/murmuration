#!/usr/bin/env bash
# Live progress of the running experiment, per client driver: requests done of its
# jobs, committed, failed over, failed, every INTERVAL s. Ctrl-C stops it.
#
# Usage: PROVIDER=gcp scripts/deploy/progress.sh
#   up  seconds since the driver started (the run starts START_DELAY later)
# Env: INTERVAL (5), OUT (also print the last line of $OUT/progress.txt).
set -euo pipefail
. "$(dirname "$0")/lib.sh"

INTERVAL=${INTERVAL:-5}
OUT=${OUT:-}

# Runs on each client host: "<running|done> <jobs> <done> <committed> <failed over> <up s>", or "-" with no driver.
REMOTE=$(cat <<'R'
p=$(cat out/client.pid 2>/dev/null) || { echo -; exit 0; }
st=done; kill -0 "$p" 2>/dev/null && st=running
jobs=$(sed -n 's/.*: \([0-9][0-9]*\) of [0-9][0-9]* jobs.*/\1/p' out/client.log 2>/dev/null | head -1)
f=$(ls out/client-*.jsonl 2>/dev/null | head -1)
n=0 ok=0 fo=0
if [ -n "$f" ]; then
  n=$(wc -l <"$f" | tr -d ' ')
  ok=$(head -n "$n" "$f" | grep -c '"success":true' || true)
  fo=$(head -n "$n" "$f" | grep -c '"failed_over":true' || true)
fi
up=$(ps -o etimes= -p "$p" 2>/dev/null | tr -d ' ')
echo "$up" | grep -qx '[0-9][0-9]*' || up=-
echo "$st ${jobs:-?} $n $ok $fo ${up:--}"
R
)

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
rows=()
while read -r row; do rows+=("$row"); done < <(hosts client)
(( ${#rows[@]} )) || die "no client rows in $HOSTS"

printf '%-10s %-10s %-8s %11s %9s %11s %7s %6s\n' time driver state "done/jobs" committed "failed over" failed up
while true; do
  for k in "${!rows[@]}"; do on "${rows[$k]}" "$REMOTE" >"$tmp/$k" 2>/dev/null </dev/null & done
  wait
  now=$(date +%T)
  [[ -n $OUT && -f $OUT/progress.txt ]] && echo "$now run: $(tail -1 "$OUT/progress.txt" | sed 's/^\[[^]]*\] //')"
  for k in "${!rows[@]}"; do
    name="client$(field "${rows[$k]}" 2)"
    st="" jobs="" n="" ok="" fo="" up=""
    read -r st jobs n ok fo up <"$tmp/$k" || true
    if [[ -z $st || $st == - ]]; then
      printf '%-10s %-10s %s\n' "$now" "$name" "no driver"
    elif [[ ! $n =~ ^[0-9]+$ ]]; then
      printf '%-10s %-10s unreadable: %s\n' "$now" "$name" "$(tr '\n' ' ' <"$tmp/$k")"
    else
      printf '%-10s %-10s %-8s %11s %9s %11s %7s %5ss\n' "$now" "$name" "$st" "$n/$jobs" "$ok" "$fo" $((n - ok)) "$up"
    fi
  done
  sleep "$INTERVAL"
done
