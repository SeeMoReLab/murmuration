#!/usr/bin/env bash
# Shared helpers for the scripts in scripts/deploy (Bash 3.2 compatible).
#
# Each provider's deployment lives in $DEPLOY_DIR = deployrun/<provider>
# (hosts, config, keys, binaries). PROVIDER (local, gcp, gcpgeo, gcpregion)
# picks one; unset, the only deployment there is is used.
#
# $DEPLOY_DIR/hosts.tsv, written by a provider's launch.sh, has one row per machine:
#
#   role  id  private_ip  ssh_host  ssh_user  arch
#
# role is node or client; a client machine's id is the client indexes it runs
# ("0" or "0+4"). ssh_host "local" is a process on this machine in
# $DEPLOY_DIR/hosts/<role><id>; arch is amd64, arm64 or local.

die() { echo "ERROR: $*" >&2; exit 1; }
say() { echo "[$(date +%H:%M:%S)] $*"; }

REPO=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
DEPLOY_ROOT=${DEPLOY_ROOT:-$REPO/deployrun} # one directory per provider's deployment
if [[ -n ${DEPLOY_DIR:-} ]]; then           # given: its provider is the one that launched it
  PROVIDER=${PROVIDER:-$(cat "$DEPLOY_DIR/provider" 2>/dev/null || true)}
else
  if [[ -z ${PROVIDER:-} ]]; then           # the one launched deployment
    found=$(cd "$DEPLOY_ROOT" 2>/dev/null && for d in */; do [[ -f $d/hosts.tsv ]] && echo "${d%/}"; done || true)
    case $(echo "$found" | grep -c .) in
      0) die "no deployment in $DEPLOY_ROOT — run a provider's launch.sh first, or set PROVIDER=local|gcp|gcpgeo|gcpregion" ;;
      1) PROVIDER=$found ;;
      *) die "deployments of $(echo $found) in $DEPLOY_ROOT — set PROVIDER to one of them" ;;
    esac
  fi
  [[ $PROVIDER =~ ^[a-z][a-z0-9]*$ ]] || die "PROVIDER must be a provider name (local, gcp, gcpgeo, gcpregion)"
  DEPLOY_DIR=$DEPLOY_ROOT/$PROVIDER          # this deployment's state: hosts, config, keys, binaries
fi
HOSTS=$DEPLOY_DIR/hosts.tsv
REMOTE_DIR=${REMOTE_DIR:-llmbft}           # on a remote host, under its home: each row works in $REMOTE_DIR/<role><id>, so rows sharing a machine don't collide
[[ -f $DEPLOY_DIR/ssh.env ]] && . "$DEPLOY_DIR/ssh.env"  # SSH_KEY, written by a cloud launch.sh

# hosts [role] — the rows of hosts.tsv, optionally one role only.
hosts() {
  [[ -f $HOSTS ]] || die "no $HOSTS — run a provider's launch.sh first"
  awk -v r="${1:-}" '!/^#/ && NF >= 6 && (r == "" || $1 == r)' "$HOSTS"
}

# provider — the provider that wrote hosts.tsv (local, gcp, gcpgeo, gcpregion).
provider() { cat "$DEPLOY_DIR/provider" 2>/dev/null || echo "${PROVIDER:-unknown}"; }

# host_dir role id — a local host's directory.
host_dir() { echo "$DEPLOY_DIR/hosts/$1$2"; }

# SSH: new hosts' keys accepted once, kept apart from ~/.ssh/known_hosts, one
# file per provider (cloud IPs get reused across launches; teardown.sh clears it).
KNOWN_HOSTS=$HOME/.ssh/llmbft_known_hosts_${PROVIDER:-unknown}
# One TCP connection per host, reused by every ssh and rsync (kept 2 min after
# the last use), so frequent polling isn't reset. SSH_MUX=0 turns it off.
MUX_PATH=$HOME/.ssh/llmbft-cm-%C
mux_opts() { [[ ${SSH_MUX:-1} == 0 ]] || echo "-o ControlMaster=auto -o ControlPath=$MUX_PATH -o ControlPersist=120"; }
ssh_cmd() {
  # shellcheck disable=SC2046 # mux_opts' words, unquoted on purpose (the path has no spaces)
  ssh -o StrictHostKeyChecking=accept-new -o UserKnownHostsFile="$KNOWN_HOSTS" \
      -o ConnectTimeout=10 -o BatchMode=yes -o ServerAliveInterval=30 $(mux_opts) \
      ${SSH_KEY:+-i "$SSH_KEY"} "$@"
}
rsync_ssh() { # the -e of rsync; quotes keep a key path with spaces in one piece
  echo "ssh -o StrictHostKeyChecking=accept-new -o UserKnownHostsFile='$KNOWN_HOSTS' -o ConnectTimeout=10 -o BatchMode=yes $(mux_opts)${SSH_KEY:+ -i '$SSH_KEY'}"
}

# on "<row>" <script> — run a bash script in a host's working directory.
on() {
  local role id ip host user arch
  read -r role id ip host user arch <<<"$1"
  if [[ $host == local ]]; then
    local d; d=$(host_dir "$role" "$id")
    mkdir -p "$d"
    (cd "$d" && bash -s <<<"$2")
  else
    ssh_cmd "$user@$host" "mkdir -p $REMOTE_DIR/$role$id && cd $REMOTE_DIR/$role$id && bash -s" <<<"$2"
  fi
}

# push "<row>" <dest> <src>... — copy local files into dest (relative to the host's working directory).
push() {
  local row=$1 dest=$2; shift 2
  local role id ip host user arch
  read -r role id ip host user arch <<<"$row"
  if [[ $host == local ]]; then
    local d; d="$(host_dir "$role" "$id")/$dest"
    mkdir -p "$d"
    cp -R "$@" "$d"/
  else
    ssh_cmd "$user@$host" "mkdir -p $REMOTE_DIR/$role$id/$dest" </dev/null
    rsync -az -e "$(rsync_ssh)" "$@" "$user@$host:$REMOTE_DIR/$role$id/$dest/" </dev/null
  fi
}

# pull "<row>" <dir> <local_dest> — copy what a host's dir (relative to its working directory) holds into local_dest.
pull() {
  local row=$1 path=$2 dest=$3
  local role id ip host user arch
  read -r role id ip host user arch <<<"$row"
  mkdir -p "$dest"
  if [[ $host == local ]]; then
    cp -R "$(host_dir "$role" "$id")/$path/." "$dest"/ 2>/dev/null || true
  else
    rsync -az -e "$(rsync_ssh)" "$user@$host:$REMOTE_DIR/$role$id/$path/" "$dest"/ </dev/null || true
  fi
}

# field "<row>" <n> — the row's n-th field (1-based).
field() { echo "$1" | awk -v n="$2" '{print $n}'; }

# now_ms — unix time in ms (whole seconds; macOS date has no %N).
now_ms() { echo $(( $(date +%s) * 1000 )); }
