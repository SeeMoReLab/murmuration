#!/usr/bin/env bash
# CPU and memory of every node (ROLES="node client": client drivers too) of the
# deployment, one line per host every INTERVAL s while a run goes on. Run it from a
# second terminal; Ctrl-C stops it. Linux hosts only (gcp*): top -b and /proc.
#
# Usage: PROVIDER=gcp scripts/deploy/monitor.sh
#   proc cpu / proc rss  the bench process's CPU (100% = one core) and resident memory
#   machine              the machine's CPU busy (all cores = 100%) and memory used/total
# Env: ROLES (node), INTERVAL (2), LOG (also append every line to this file).
set -euo pipefail
. "$(dirname "$0")/lib.sh"

ROLES=${ROLES:-node}
INTERVAL=${INTERVAL:-2}
LOG=${LOG:-}

# Runs on each host: "<proc cpu %> <rss KB> <machine busy %> <mem used MB> <mem total MB>", or "-" with no process.
REMOTE=$(cat <<'R'
p=$(cat out/node.pid 2>/dev/null || cat out/client.pid 2>/dev/null) || { echo -; exit 0; }
kill -0 "$p" 2>/dev/null || { echo -; exit 0; }
top -b -n 2 -d 1 -p "$p" | awk -v p="$p" '
  /^%Cpu/ { for (i = 2; i <= NF; i++) if ($i ~ /^id,?$/) idle = $(i-1) }
  $1 == p { cpu = $9 }
  END { printf "%s %s ", cpu + 0, 100 - idle }'
awk '/^VmRSS/ { printf "%s ", $2 }' /proc/"$p"/status
free -m | awk '/^Mem:/ { print $3, $2 }'
R
)

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
rows=()
for r in $ROLES; do while read -r row; do rows+=("$row"); done < <(hosts "$r"); done
(( ${#rows[@]} )) || die "no $ROLES rows in $HOSTS"

printf '%-10s %-14s %9s %9s %9s %15s\n' time host "proc cpu" "proc rss" machine "mem used/total"
while true; do
  for k in "${!rows[@]}"; do on "${rows[$k]}" "$REMOTE" >"$tmp/$k" 2>/dev/null </dev/null & done
  wait
  now=$(date +%T)
  for k in "${!rows[@]}"; do
    name="$(field "${rows[$k]}" 1)$(field "${rows[$k]}" 2)"
    cpu="" busy="" rss="" used="" total=""
    read -r cpu busy rss used total <"$tmp/$k" || true
    if [[ -z $cpu || $cpu == - ]]; then
      line=$(printf '%-10s %-14s %9s' "$now" "$name" "not running")
    elif [[ ! $rss =~ ^[0-9]+$ ]]; then
      line=$(printf '%-10s %-14s %9s' "$now" "$name" "unreadable: $(tr '\n' ' ' <"$tmp/$k")")
    else
      line=$(printf '%-10s %-14s %8s%% %7dMB %8s%% %8s/%sMB' "$now" "$name" "$cpu" $((rss / 1024)) "$busy" "$used" "$total")
    fi
    echo "$line"
    [[ -n $LOG ]] && echo "$line" >>"$LOG"
  done
  sleep "$INTERVAL"
done
