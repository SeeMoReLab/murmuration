#!/usr/bin/env bash
# Local provider: every node and client machine is a process on this machine,
# each in its own directory under $DEPLOY_DIR/hosts/. Runs the same
# gen_config.sh → deploy.sh → run.sh path as a cloud deployment.
#
# Usage: scripts/deploy/local/launch.sh <nodes> [client_machines]
#   client_machines defaults to <nodes>; with fewer, client machine k runs
#   clients k, k+M, k+2M, … (M = client_machines).
set -euo pipefail
PROVIDER=local # state in deployrun/local
. "$(dirname "$0")/../lib.sh"

NODES=${1:?usage: launch.sh <nodes> [client_machines]}
MACHINES=${2:-$NODES}
(( MACHINES >= 1 && MACHINES <= NODES )) || die "client_machines must be in [1, $NODES]"

mkdir -p "$DEPLOY_DIR"
{
  echo "# role id private_ip ssh_host ssh_user arch"
  for ((i = 0; i < NODES; i++)); do echo "node $i 127.0.0.1 local - local"; done
  for ((k = 0; k < MACHINES; k++)); do
    ids=$k
    for ((c = k + MACHINES; c < NODES; c += MACHINES)); do ids="$ids+$c"; done
    echo "client $ids 127.0.0.1 local - local"
  done
} >"$HOSTS"
echo local >"$DEPLOY_DIR/provider"
say "wrote $HOSTS: $NODES nodes, $MACHINES client machines (local processes)"
