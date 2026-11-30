#!/usr/bin/env bash
# Local provider: stop every process a run left behind and remove the hosts'
# directories and hosts.tsv (the config, keys and binaries stay for the next launch).
set -euo pipefail
PROVIDER=local # state in deployrun/local
. "$(dirname "$0")/../lib.sh"

for d in "$DEPLOY_DIR"/hosts/*/; do
  [[ -d $d ]] || continue
  for f in "$d"out/*.pid; do
    [[ -f $f ]] && kill "$(cat "$f")" 2>/dev/null || true
  done
done
rm -rf "$DEPLOY_DIR/hosts"
rm -f "$HOSTS" "$DEPLOY_DIR/provider"
say "local hosts removed"
