#!/usr/bin/env bash
# stop.sh — stop the nodes start.sh launched: SIGTERM to whatever listens on ports 50050–50053
# (cluster_config/config.yaml's addresses).
set -euo pipefail

DIR="$(cd "$(dirname "$0")" && pwd)"
PORTS=(50050 50051 50052 50053)
killed=0

for port in "${PORTS[@]}"; do
  # lsof -ti tcp:PORT returns the PID(s) of processes listening on that port
  pids=$(lsof -ti tcp:"$port" 2>/dev/null || true)
  if [[ -z "$pids" ]]; then
    echo "  Port $port — no process found"
    continue
  fi
  for pid in $pids; do
    if kill -TERM "$pid" 2>/dev/null; then
      echo "  Port $port — stopped PID $pid"
      killed=$((killed + 1))
    fi
  done
done

echo ""
if [[ $killed -eq 0 ]]; then
  echo "No PBFT nodes were running."
else
  echo "$killed node(s) stopped."
  echo "Logs preserved in: $DIR/logs/"
fi
