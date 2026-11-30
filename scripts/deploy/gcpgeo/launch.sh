#!/usr/bin/env bash
# GCP across regions: one Compute Engine VM per node and per client machine, node i
# in ZONES[i mod Z], client machine k in CLIENT_ZONES[k mod C] (default ZONES), all on
# one VPC network; the node ports open among them and ssh from this machine. Writes
# hosts.tsv and zones.tsv (role, id, zone). gcpregion/launch.sh runs this script with
# ZONES_PROVIDER=gcpregion and its own settings.
#
# Usage: scripts/deploy/gcpgeo/launch.sh   (settings: gcpgeo/gcpgeo.env or the environment)
# Needs the gcloud CLI, logged in, and the Compute Engine API enabled. Quotas are per
# region (CPUs per family, in-use IPs) and global (CPUs). Creates billable VMs: asks
# first unless YES=1. Undo with gcpgeo/teardown.sh.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
PROVIDER=${ZONES_PROVIDER:-gcpgeo} # gcpgeo, or gcpregion when gcpregion/launch.sh runs this; state in deployrun/<provider>
case $PROVIDER in gcpgeo|gcpregion) ;; *) echo "ZONES_PROVIDER must be gcpgeo or gcpregion" >&2; exit 1 ;; esac
. "$HERE/../lib.sh"
command -v gcloud >/dev/null || die "the gcloud CLI is not installed (https://cloud.google.com/sdk/docs/install)"
. "$HERE/../$PROVIDER/$PROVIDER.env"
g() { gcloud --project "$GCP_PROJECT" --quiet "$@"; }

[[ -n $GCP_PROJECT ]] || die "set GCP_PROJECT (or gcloud config set project <id>)"
[[ $TAG =~ ^[a-z][a-z0-9-]{0,30}$ ]] || die "TAG must be lowercase letters, digits and -, starting with a letter"
NETTAG=llmbft-$TAG # the network tag the firewall rules match
if [[ -n $(g compute instances list --filter="labels.llmbft-run=$TAG" --format='value(name)') ]]; then
  die "VMs labelled llmbft-run=$TAG already exist — run $PROVIDER/teardown.sh or set another TAG"
fi
(( CLIENT_MACHINES >= 1 && CLIENT_MACHINES <= NODES )) || die "CLIENT_MACHINES must be in [1, $NODES]"
read -r -a ZS <<<"$ZONES"
read -r -a CZS <<<"${CLIENT_ZONES:-$ZONES}"
(( ${#ZS[@]} >= 1 && ${#CZS[@]} >= 1 )) || die "set ZONES"
[[ -n $MY_IP ]] || MY_IP=$(curl -fsS https://api.ipify.org | tr -d '[:space:]')

node_zone() { echo "${ZS[$(( $1 % ${#ZS[@]} ))]}"; }     # node_zone i
client_zone() { echo "${CZS[$(( $1 % ${#CZS[@]} ))]}"; } # client_zone k
USED_ZONES=$( { for ((i = 0; i < NODES; i++)); do node_zone $i; done
                for ((k = 0; k < CLIENT_MACHINES; k++)); do client_zone $k; done; } | awk '!seen[$0]++')

# offered <type> <zone> — die unless the zone offers the type. Each type only
# where it goes: the nodes' type in the node zones, the clients' in the client zones.
offered() {
  g compute machine-types describe "$1" --zone "$2" --format='value(name)' >/dev/null 2>&1 ||
    die "machine type $1 is not offered in $2 (gcloud compute machine-types list --filter=zone:$2)"
}
for z in $(for ((i = 0; i < NODES; i++)); do node_zone $i; done | awk '!seen[$0]++'); do offered "$NODE_TYPE" "$z"; done
for z in $(for ((k = 0; k < CLIENT_MACHINES; k++)); do client_zone $k; done | awk '!seen[$0]++'); do offered "$CLIENT_TYPE" "$z"; done
family() { echo "${1%%-*}"; }
# arch_of <type> — arm64 for the Arm families (Axion c4a and n4a, Ampere t2a), else amd64.
arch_of() { case $(family "$1") in c4a|n4a|t2a) echo arm64 ;; *) echo amd64 ;; esac; }
# disk_for <type> — c4/c4a/c4d/n4/n4a boot only from Hyperdisk.
disk_for() {
  [[ -n $DISK_TYPE ]] && { echo "$DISK_TYPE"; return; }
  case $(family "$1") in c4|c4a|c4d|n4|n4a) echo hyperdisk-balanced ;; *) echo pd-balanced ;; esac
}
cpus_of() { g compute machine-types describe "$1" --zone "$2" --format='value(guestCpus)'; } # cpus_of <type> <zone>
NODE_ARCH=$(arch_of "$NODE_TYPE"); CLIENT_ARCH=$(arch_of "$CLIENT_TYPE")
NODE_CPUS=$(cpus_of "$NODE_TYPE" "$(node_zone 0)"); CLIENT_CPUS=$(cpus_of "$CLIENT_TYPE" "$(client_zone 0)")

# SSH key: the given one, or a fresh ed25519 pair.
if [[ ! -f $SSH_KEY ]]; then
  ssh-keygen -q -t ed25519 -N "" -C llmbft -f "$SSH_KEY"
  say "generated ssh key $SSH_KEY"
fi
[[ -f $SSH_KEY.pub ]] || die "$SSH_KEY.pub not found"

# The plan, per region: which machines, how many VMs (in-use IP addresses, 8 by
# default) and vCPUs (CPUs per VM family, e.g. 24 for C4A by default).
PLAN=$( { for ((i = 0; i < NODES; i++)); do echo "$(node_zone $i) node$i $NODE_CPUS"; done
          for ((k = 0; k < CLIENT_MACHINES; k++)); do echo "$(client_zone $k) client$k $CLIENT_CPUS"; done; } )
SPOT_NOTE=""; [[ $SPOT == 1 ]] && SPOT_NOTE=" (Spot)"
cat <<INFO
About to launch in project $GCP_PROJECT, tag $TAG, across $(echo "$USED_ZONES" | wc -l | tr -d ' ') zones:
  $NODES × $NODE_TYPE ($NODE_ARCH) nodes, $CLIENT_MACHINES × $CLIENT_TYPE ($CLIENT_ARCH) client machines$SPOT_NOTE
$(echo "$PLAN" | awk '{ vms[$1]++; cpus[$1] += $3; who[$1] = who[$1] " " $2; if (!($1 in seen)) { seen[$1] = 1; order[++n] = $1 } }
  END { for (j = 1; j <= n; j++) { z = order[j]; printf "  %-24s %2d VMs, %3d vCPUs:%s\n", z, vms[z], cpus[z], who[z] } }')
  network $NETWORK; ssh from $MY_IP as $([[ $OSLOGIN == 1 ]] && echo "your OS Login user" || echo "$SSH_USER")
These are billable until $PROVIDER/teardown.sh.
INFO
if [[ ${YES:-0} != 1 ]]; then
  read -r -p "Launch? [y/N] " ok
  [[ $ok == y || $ok == Y ]] || die "not launched"
fi

mkdir -p "$DEPLOY_DIR"
STATE=$DEPLOY_DIR/$PROVIDER.state
{ echo "GCP_PROJECT=$GCP_PROJECT"; echo "ZONES='$ZONES'"; echo "TAG=$TAG"; } >"$STATE"

# Firewall: the node port among the VMs (by network tag, so in every region), ssh from here.
# Commented out: a rerun after a partial launch failed here, the rules existing.
# g compute firewall-rules create "llmbft-$TAG-internal" --network "$NETWORK" --direction INGRESS \
#   --allow "tcp:$PORT_BASE-$((PORT_BASE + 100))" --source-tags "$NETTAG" --target-tags "$NETTAG" >/dev/null
# echo "FW_INTERNAL=llmbft-$TAG-internal" >>"$STATE"
# g compute firewall-rules create "llmbft-$TAG-ssh" --network "$NETWORK" --direction INGRESS \
#   --allow tcp:22 --source-ranges "$MY_IP/32" --target-tags "$NETTAG" >/dev/null
# echo "FW_SSH=llmbft-$TAG-ssh" >>"$STATE"
# A rule that exists (a rerun) is kept; the ssh rule is pointed at this machine's address.
if g compute firewall-rules describe "llmbft-$TAG-internal" >/dev/null 2>&1; then :; else
  g compute firewall-rules create "llmbft-$TAG-internal" --network "$NETWORK" --direction INGRESS \
    --allow "tcp:$PORT_BASE-$((PORT_BASE + 100))" --source-tags "$NETTAG" --target-tags "$NETTAG" >/dev/null
fi
echo "FW_INTERNAL=llmbft-$TAG-internal" >>"$STATE"
if g compute firewall-rules describe "llmbft-$TAG-ssh" >/dev/null 2>&1; then
  g compute firewall-rules update "llmbft-$TAG-ssh" --source-ranges "$MY_IP/32" >/dev/null
else
  g compute firewall-rules create "llmbft-$TAG-ssh" --network "$NETWORK" --direction INGRESS \
    --allow tcp:22 --source-ranges "$MY_IP/32" --target-tags "$NETTAG" >/dev/null
fi
echo "FW_SSH=llmbft-$TAG-ssh" >>"$STATE"
say "firewall rules llmbft-$TAG-internal, llmbft-$TAG-ssh"

OPTS=()
[[ $SPOT == 1 ]] && OPTS+=(--provisioning-model SPOT --instance-termination-action DELETE)

# Metadata: the ssh key (or OS Login), and a startup script installing rsync
# for deploy.sh and chrony synced to the metadata server's NTP (in every region).
STARTUP=$DEPLOY_DIR/gcp-startup.sh
cat >"$STARTUP" <<'SH'
#!/bin/bash
export DEBIAN_FRONTEND=noninteractive
apt-get -o DPkg::Lock::Timeout=300 update -y
apt-get -o DPkg::Lock::Timeout=300 install -y rsync chrony
if ! grep -q metadata.google.internal /etc/chrony/chrony.conf; then
  echo "server metadata.google.internal prefer iburst" >>/etc/chrony/chrony.conf
  systemctl restart chrony
fi
touch /var/tmp/llmbft-ready
SH
META_FILES="startup-script=$STARTUP"
if [[ $OSLOGIN == 1 ]]; then
  g compute os-login ssh-keys add --key-file "$SSH_KEY.pub" >/dev/null
  SSH_USER=$(g compute os-login describe-profile --format='value(posixAccounts[0].username)')
  [[ -n $SSH_USER ]] || die "no OS Login user in your profile"
  META="enable-oslogin=TRUE"
else
  KEYS=$DEPLOY_DIR/gcp-ssh-keys
  echo "$SSH_USER:$(cat "$SSH_KEY.pub")" >"$KEYS"
  META_FILES="$META_FILES,ssh-keys=$KEYS"
  META="enable-oslogin=FALSE"
fi

# create <zone> <type> <name>... — VMs of one machine type in one zone, in one call.
create() {
  local zone=$1 type=$2; shift 2
  local img=debian-12
  [[ $(arch_of "$type") == arm64 ]] && img=debian-12-arm64
  g compute instances create "$@" --zone "$zone" --machine-type "$type" \
    --image-family "$img" --image-project debian-cloud \
    --boot-disk-size "${VOLUME_GB}GB" --boot-disk-type "$(disk_for "$type")" \
    --network "$NETWORK" --tags "$NETTAG" --labels "llmbft-run=$TAG" \
    --metadata "$META" --metadata-from-file "$META_FILES" \
    ${OPTS[@]+"${OPTS[@]}"} >/dev/null
}
# client_ids k — the clients client machine k runs: k, k+M, k+2M, … (M = CLIENT_MACHINES).
client_ids() {
  local ids=$1 c
  for ((c = $1 + CLIENT_MACHINES; c < NODES; c += CLIENT_MACHINES)); do ids="$ids+$c"; done
  echo "$ids"
}
vm() { echo "llmbft-$TAG-$1"; } # vm <role><index> — a VM's name

# Commented out: every VM was created, so a rerun after a partial launch failed on the ones that existed.
# # create_zone <zone> — that zone's nodes, then its client machines. The zones go in parallel.
# create_zone() {
#   local z=$1 i k names=()
#   for ((i = 0; i < NODES; i++)); do [[ $(node_zone $i) == "$z" ]] && names+=("$(vm node$i)"); done
#   if (( ${#names[@]} > 0 )); then create "$z" "$NODE_TYPE" "${names[@]}" || { echo "creating the nodes in $z failed" >&2; return 1; }; fi
#   names=()
#   for ((k = 0; k < CLIENT_MACHINES; k++)); do [[ $(client_zone $k) == "$z" ]] && names+=("$(vm client$k)"); done
#   if (( ${#names[@]} > 0 )); then create "$z" "$CLIENT_TYPE" "${names[@]}" || { echo "creating the client machines in $z failed" >&2; return 1; }; fi
# }
EXISTING=" $(g compute instances list --filter="labels.llmbft-run=$TAG" --format='value(name)' | tr '\n' ' ') "
missing() { [[ $EXISTING != *" $1 "* ]]; } # missing <name> — no VM of this run has that name yet
# create_zone <zone> — that zone's nodes, then its client machines, skipping the VMs that exist
# (a rerun after a partial launch creates only the missing ones). The zones go in parallel.
create_zone() {
  local z=$1 i k names=()
  for ((i = 0; i < NODES; i++)); do [[ $(node_zone $i) == "$z" ]] && missing "$(vm node$i)" && names+=("$(vm node$i)"); done
  if (( ${#names[@]} > 0 )); then create "$z" "$NODE_TYPE" "${names[@]}" || { echo "creating the nodes in $z failed" >&2; return 1; }; fi
  names=()
  for ((k = 0; k < CLIENT_MACHINES; k++)); do [[ $(client_zone $k) == "$z" ]] && missing "$(vm client$k)" && names+=("$(vm client$k)"); done
  if (( ${#names[@]} > 0 )); then create "$z" "$CLIENT_TYPE" "${names[@]}" || { echo "creating the client machines in $z failed" >&2; return 1; }; fi
}
pids=()
for z in $USED_ZONES; do create_zone "$z" & pids+=($!); done
failed=0
for p in "${pids[@]}"; do wait "$p" || failed=1; done
(( ! failed )) || die "creating VMs failed (quota in that region? capacity? try another zone there) — run $PROVIDER/teardown.sh"
LAUNCHED=$(g compute instances list --filter="labels.llmbft-run=$TAG" --format='value(name)' | wc -l | tr -d ' ')
WANT=$(( NODES + CLIENT_MACHINES ))
(( LAUNCHED == WANT )) || die "launched $LAUNCHED/$WANT VMs (quota? capacity?) — run $PROVIDER/teardown.sh"
say "launched $LAUNCHED VMs"

# hosts.tsv: each VM's internal and external address, by name; zones.tsv: where each machine runs.
ADDRS=$(g compute instances list --filter="labels.llmbft-run=$TAG" \
  --format='value(name,networkInterfaces[0].networkIP,networkInterfaces[0].accessConfigs[0].natIP)')
addr() { echo "$ADDRS" | awk -v n="$1" '$1 == n {print $2, $3}'; } # addr <name> — "private_ip public_ip"
for n in $(g compute instances list --filter="labels.llmbft-run=$TAG" --format='value(name)'); do
  [[ $(addr "$n" | wc -w) -eq 2 ]] || die "no internal and external address for $n (an org policy blocking external IPs?) — run $PROVIDER/teardown.sh"
done
{
  echo "# role id private_ip ssh_host ssh_user arch"
  for ((i = 0; i < NODES; i++)); do echo "node $i $(addr "$(vm node$i)") $SSH_USER $NODE_ARCH"; done
  for ((k = 0; k < CLIENT_MACHINES; k++)); do echo "client $(client_ids $k) $(addr "$(vm client$k)") $SSH_USER $CLIENT_ARCH"; done
} >"$HOSTS"
{
  echo "# role id zone"
  for ((i = 0; i < NODES; i++)); do echo "node $i $(node_zone $i)"; done
  for ((k = 0; k < CLIENT_MACHINES; k++)); do echo "client $(client_ids $k) $(client_zone $k)"; done
} >"$DEPLOY_DIR/zones.tsv"
echo "$PROVIDER" >"$DEPLOY_DIR/provider"
echo "SSH_KEY='$SSH_KEY'" >"$DEPLOY_DIR/ssh.env"
. "$DEPLOY_DIR/ssh.env"
say "wrote $HOSTS and $DEPLOY_DIR/zones.tsv"

# Wait for ssh and the startup script on every host.
while read -r row; do
  for _ in $(seq 1 60); do
    [[ $(on "$row" 'test -f /var/tmp/llmbft-ready && echo ok' 2>/dev/null) == ok ]] && break
    sleep 5
  done
  [[ $(on "$row" 'test -f /var/tmp/llmbft-ready && echo ok' 2>/dev/null) == ok ]] || die "$(field "$row" 1) $(field "$row" 2) ($(field "$row" 4)) not ready"
done < <(hosts)
say "all hosts reachable — next: scripts/deploy/gen_config.sh, then deploy.sh"
