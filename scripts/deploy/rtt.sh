#!/usr/bin/env bash
# TCP round-trip times between the deployment's machines, measured while no node
# runs: every host times COUNT TCP handshakes to every node's private address.
#
# Usage: scripts/deploy/rtt.sh [out]
#   out      where the table goes ($DEPLOY_DIR/rtt.tsv)
#   COUNT    handshakes per pair (30), GAP_MS between them (20)
#   RTT_PORT the listener's port on every node (50148, inside the firewall's node-port range)
# Output, one row per (from, to) pair, times in ms:
#   # from to count min p50 p95 mean
set -euo pipefail
. "$(dirname "$0")/lib.sh"

OUT=${1:-$DEPLOY_DIR/rtt.tsv}
COUNT=${COUNT:-30}
GAP_MS=${GAP_MS:-20}
RTT_PORT=${RTT_PORT:-50148}

nodes=$(hosts node | awk '{print "node" $2, $3}') # name, private ip
[[ -n $nodes ]] || die "no nodes in $HOSTS"

# A listener on every node: accept and close, nothing else.
listen_py="import socket, sys
s = socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
s.bind((sys.argv[1], int(sys.argv[2]))); s.listen(1024)
while True:
    c, _ = s.accept(); c.close()"
stop_listeners() {
  while read -r row; do
    on "$row" 'kill "$(cat rtt_listen.pid 2>/dev/null)" 2>/dev/null; rm -f rtt_listen.pid; true' >/dev/null 2>&1 || true
  done < <(hosts node)
}
trap stop_listeners EXIT
while read -r row; do
  on "$row" "kill \"\$(cat rtt_listen.pid 2>/dev/null)\" 2>/dev/null; true
    nohup python3 -c '$listen_py' $(field "$row" 3) $RTT_PORT >rtt_listen.log 2>&1 </dev/null & echo \$! >rtt_listen.pid" \
    || die "starting the listener on $(field "$row" 1)$(field "$row" 2) failed"
done < <(hosts node)
sleep 1

# From every host to every other node, all hosts at once (a handshake is a few
# packets: the hosts don't disturb each other's numbers).
probe_py="import socket, sys, time, statistics as st
me, count, gap, port = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]) / 1000, int(sys.argv[4])
for name, ip in zip(sys.argv[5::2], sys.argv[6::2]):
    if name == me: continue
    t = []
    for _ in range(count):
        s = socket.socket(); s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1); s.settimeout(5)
        a = time.perf_counter()
        try: s.connect((ip, port)); t.append((time.perf_counter() - a) * 1000)
        except OSError: pass
        finally: s.close()
        time.sleep(gap)
    if not t: print(me, name, 0, '-', '-', '-', '-'); continue
    t.sort()
    print(me, name, len(t), '%.3f' % t[0], '%.3f' % t[len(t) // 2], '%.3f' % t[min(len(t) - 1, int(0.95 * len(t)))], '%.3f' % st.mean(t))"
tmp=$(mktemp -d)
pids=()
i=0
while read -r row; do
  me=$(field "$row" 1)$(field "$row" 2)
  # shellcheck disable=SC2086 # the node list: name ip pairs, one word each
  on "$row" "python3 -c '$probe_py' $me $COUNT $GAP_MS $RTT_PORT $(echo $nodes)" >"$tmp/$i" 2>"$tmp/$i.err" &
  pids+=($!); i=$((i + 1))
done < <(hosts)
fail=0
for p in "${pids[@]}"; do wait "$p" || fail=1; done
{ echo "# from to count min_ms p50_ms p95_ms mean_ms   (TCP handshake to each node's private address, $COUNT per pair, $(date '+%Y-%m-%d %H:%M'))"
  cat "$tmp"/[0-9]* | sort -k1,1 -k2,2V; } >"$OUT"
(( fail == 0 )) || { cat "$tmp"/*.err >&2; rm -rf "$tmp"; die "probing from some host failed (see above); partial table in $OUT"; }
rm -rf "$tmp"
say "round trips: $OUT"
column -t "$OUT" 2>/dev/null || cat "$OUT"
