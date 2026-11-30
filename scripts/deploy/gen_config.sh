#!/usr/bin/env bash
# Build this deployment's cluster config and PKI from hosts.tsv.
#
# Usage: scripts/deploy/gen_config.sh [base_config]
#   base_config: default cluster_config/config.n<N>.yaml (N = node rows), else
#   cluster_config/config.yaml. Only each node's address changes:
#   <private_ip>:50050, or 50050+id when nodes share an IP (local provider).
# Env (each unset: the base config's value):
#   PORT_BASE            node port (50050)
#   CHECKPOINT_INTERVAL  consensus.checkpoint_interval
#   EPOCH_LAG            consensus.epoch_lag
#   EPOCH_WAIT_MS        consensus.epoch_wait_ms
#   CHECKPOINT_REPORT    consensus.checkpoint_report: pessimistic | optimistic | attempt
#   CHECKPOINT_GRACE_MS  consensus.checkpoint_grace_ms
#   NODE_SEC / CLIENT_SEC  every request type's timeouts node_sec / client_sec (whole s, client ≥ node)
#   ROUND_GRACE_MS       vote_grace_ms, candidate_grace_ms and ranking_grace_ms
#
# Writes $DEPLOY_DIR/stage/config.yaml and the PKI in $DEPLOY_DIR/keys
# (cmd/pki: missing pairs added, existing kept).
set -euo pipefail
. "$(dirname "$0")/lib.sh"

PORT_BASE=${PORT_BASE:-50050}
N=$(hosts node | wc -l | tr -d ' ')
(( N > 0 )) || die "no node rows in $HOSTS"
BASE=${1:-}
if [[ -z $BASE ]]; then
  BASE=$REPO/cluster_config/config.n$N.yaml
  [[ -f $BASE ]] || BASE=$REPO/cluster_config/config.yaml
fi
[[ -f $BASE ]] || die "base config not found: $BASE"

have=$(awk '/^nodes:/{n=1; next} /^[^ #]/{n=0} n && /^[[:space:]]*-[[:space:]]*id:/{c++} END{print c+0}' "$BASE")
(( have == N )) || die "$BASE has $have nodes, hosts.tsv has $N node rows"
grep -qE '^[[:space:]]+dir:[[:space:]]*"?keys"?[[:space:]]*$' "$BASE" || die "$BASE: pki.dir must be keys (relative), as in cluster_config/"

# id → address
shared=$(hosts node | awk '{print $3}' | sort | uniq -d | head -1)
addrs=$(hosts node | awk -v base="$PORT_BASE" -v shared="$shared" '{port = (shared != "") ? base + $2 : base; print $2, $3 ":" port}')

mkdir -p "$DEPLOY_DIR/stage" "$DEPLOY_DIR/bin"
ADDRS=$addrs awk '
  BEGIN { n = split(ENVIRON["ADDRS"], l, "\n"); for (i = 1; i <= n; i++) { split(l[i], f, " "); a[f[1]] = f[2] } }
  /^nodes:/ { innodes = 1; print; next }
  /^[^ #]/  { innodes = 0 }
  innodes && /^[[:space:]]*-[[:space:]]*id:/ { id = $0; sub(/.*id:[[:space:]]*/, "", id); sub(/[[:space:]#].*/, "", id) }
  innodes && /^[[:space:]]*address:/ && (id in a) { match($0, /^[[:space:]]*/); printf "%saddress: \"%s\"\n", substr($0, 1, RLENGTH), a[id]; next }
  { print }
' "$BASE" >"$DEPLOY_DIR/stage/config.yaml"
# set_consensus key value — set consensus.<key> in the staged config, adding it if absent.
set_consensus() {
  K=$1 V=$2 awk '
    $0 ~ "^[[:space:]]+" ENVIRON["K"] ":" { match($0, /^[[:space:]]*/); print substr($0, 1, RLENGTH) ENVIRON["K"] ": " ENVIRON["V"]; done = 1; next }
    { print }
    END { if (!done) exit 3 }
  ' "$DEPLOY_DIR/stage/config.yaml" >"$DEPLOY_DIR/stage/config.tmp" ||
  K=$1 V=$2 awk '{ print } /^consensus:/ { print "  " ENVIRON["K"] ": " ENVIRON["V"] }' \
    "$DEPLOY_DIR/stage/config.yaml" >"$DEPLOY_DIR/stage/config.tmp"
  mv "$DEPLOY_DIR/stage/config.tmp" "$DEPLOY_DIR/stage/config.yaml"
  say "$1: $2"
}
if [[ -n ${CHECKPOINT_INTERVAL:-} ]]; then
  [[ $CHECKPOINT_INTERVAL =~ ^[0-9]+$ ]] || die "CHECKPOINT_INTERVAL must be a number"
  set_consensus checkpoint_interval "$CHECKPOINT_INTERVAL"
fi
if [[ -n ${EPOCH_LAG:-} ]]; then
  [[ $EPOCH_LAG =~ ^[0-9]+$ ]] || die "EPOCH_LAG must be a number"
  set_consensus epoch_lag "$EPOCH_LAG"
fi
if [[ -n ${CHECKPOINT_REPORT:-} ]]; then
  [[ $CHECKPOINT_REPORT =~ ^(pessimistic|optimistic|attempt)$ ]] || die "CHECKPOINT_REPORT must be pessimistic, optimistic or attempt"
  set_consensus checkpoint_report "$CHECKPOINT_REPORT"
fi
if [[ -n ${CHECKPOINT_GRACE_MS:-} ]]; then
  [[ $CHECKPOINT_GRACE_MS =~ ^[0-9]+$ ]] || die "CHECKPOINT_GRACE_MS must be a number"
  set_consensus checkpoint_grace_ms "$CHECKPOINT_GRACE_MS"
fi
if [[ -n ${EPOCH_WAIT_MS:-} ]]; then
  [[ $EPOCH_WAIT_MS =~ ^[0-9]+$ ]] || die "EPOCH_WAIT_MS must be a number"
  set_consensus epoch_wait_ms "$EPOCH_WAIT_MS"
fi
# set_timeouts key seconds — set <key> (node_sec | client_sec) of every request type in consensus.timeouts.
set_timeouts() {
  K=$1 V=$2 awk '
    /^[[:space:]]+timeouts:/ { t = 1; print; next }
    t && /^[[:space:]]+(verification|selection|ranking):[[:space:]]*\{/ { sub(ENVIRON["K"] ":[[:space:]]*[0-9]+", ENVIRON["K"] ": " ENVIRON["V"]); print; next }
    t && !/^[[:space:]]*(#|$)/ && !/^[[:space:]]+(verification|selection|ranking):/ { t = 0 }
    { print }
  ' "$DEPLOY_DIR/stage/config.yaml" >"$DEPLOY_DIR/stage/config.tmp"
  mv "$DEPLOY_DIR/stage/config.tmp" "$DEPLOY_DIR/stage/config.yaml"
  say "timeouts $1: $2 s (every type)"
}
if [[ -n ${NODE_SEC:-} ]]; then
  [[ $NODE_SEC =~ ^[1-9][0-9]*$ ]] || die "NODE_SEC must be a whole number of seconds ≥ 1"
  set_timeouts node_sec "$NODE_SEC"
fi
if [[ -n ${CLIENT_SEC:-} ]]; then
  [[ $CLIENT_SEC =~ ^[1-9][0-9]*$ ]] || die "CLIENT_SEC must be a whole number of seconds ≥ 1"
  set_timeouts client_sec "$CLIENT_SEC"
fi
if [[ -n ${ROUND_GRACE_MS:-} ]]; then
  [[ $ROUND_GRACE_MS =~ ^[0-9]+$ ]] || die "ROUND_GRACE_MS must be a number"
  for k in vote_grace_ms candidate_grace_ms ranking_grace_ms; do set_consensus "$k" "$ROUND_GRACE_MS"; done
fi
say "config: $BASE → $DEPLOY_DIR/stage/config.yaml"
grep -E '^[[:space:]]*address:' "$DEPLOY_DIR/stage/config.yaml" | sed 's/^/    /'

(cd "$REPO" && go build -o "$DEPLOY_DIR/bin/pki" ./cmd/pki)
(cd "$DEPLOY_DIR" && bin/pki -config stage/config.yaml)
