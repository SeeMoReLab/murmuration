#!/usr/bin/env bash
# GCP provider: one Compute Engine VM per node and per client machine in one zone,
# the node ports open among them and ssh from this machine; writes hosts.tsv.
# SHARED_MACHINES=S launches only S machines and spreads the roles over them (setup
# checks within a small quota, not for measuring).
#
# Usage: scripts/deploy/gcp/launch.sh      (settings: gcp/gcp.env or the environment)
# Needs the gcloud CLI, logged in, and the Compute Engine API enabled. Creates
# billable VMs: asks first unless YES=1. Undo with gcp/teardown.sh.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
PROVIDER=gcp # state in deployrun/gcp
. "$HERE/../lib.sh"
command -v gcloud >/dev/null || die "the gcloud CLI is not installed (https://cloud.google.com/sdk/docs/install)"
. "$HERE/gcp.env"
g() { gcloud --project "$GCP_PROJECT" --quiet "$@"; }

[[ -n $GCP_PROJECT ]] || die "set GCP_PROJECT (or gcloud config set project <id>)"
[[ $TAG =~ ^[a-z][a-z0-9-]{0,30}$ ]] || die "TAG must be lowercase letters, digits and -, starting with a letter"
GCP_REGION=${GCP_ZONE%-*}
NETTAG=llmbft-$TAG # the network tag the firewall rules match
if [[ -n $(g compute instances list --filter="labels.llmbft-run=$TAG" --format='value(name)') ]]; then
  die "VMs labelled llmbft-run=$TAG already exist — run gcp/teardown.sh or set another TAG"
fi
(( CLIENT_MACHINES >= 1 && CLIENT_MACHINES <= NODES )) || die "CLIENT_MACHINES must be in [1, $NODES]"
if (( SHARED_MACHINES > 0 )); then CLIENT_TYPE=$NODE_TYPE; fi # the client roles run on the shared machines too
[[ -n $MY_IP ]] || MY_IP=$(curl -fsS https://api.ipify.org | tr -d '[:space:]')

for t in "$NODE_TYPE" "$CLIENT_TYPE"; do
  g compute machine-types describe "$t" --zone "$GCP_ZONE" --format='value(name)' >/dev/null 2>&1 ||
    die "machine type $t is not offered in $GCP_ZONE (gcloud compute machine-types list --filter=zone:$GCP_ZONE)"
done
family() { echo "${1%%-*}"; }
# arch_of <type> — arm64 for the Arm families (Axion c4a and n4a, Ampere t2a), else amd64.
arch_of() { case $(family "$1") in c4a|n4a|t2a) echo arm64 ;; *) echo amd64 ;; esac; }
# disk_for <type> — c4/c4a/c4d/n4/n4a boot only from Hyperdisk.
disk_for() {
  [[ -n $DISK_TYPE ]] && { echo "$DISK_TYPE"; return; }
  case $(family "$1") in c4|c4a|c4d|n4|n4a) echo hyperdisk-balanced ;; *) echo pd-balanced ;; esac
}
compact_ok() { case $(family "$1") in a2|a3|c2|c2d|c3|c3d|c4|c4a|c4d|g2|h3|n2|n2d|z3) true ;; *) false ;; esac; }
NODE_ARCH=$(arch_of "$NODE_TYPE"); CLIENT_ARCH=$(arch_of "$CLIENT_TYPE")
if [[ $PLACEMENT == compact ]] && ! compact_ok "$NODE_TYPE"; then
  PLACEMENT=none
  say "$NODE_TYPE: no compact placement for this family — placement none"
elif [[ $PLACEMENT == compact ]] && ! compact_ok "$CLIENT_TYPE"; then
  say "$CLIENT_TYPE: no compact placement for this family — only the nodes go in the placement policy"
fi
[[ $PLACEMENT == compact || $PLACEMENT == none ]] || die "PLACEMENT must be compact or none"
case $NODE_TYPE in e2-micro|e2-small|e2-medium|f1-*|g1-*)
  say "shared-core machine type: timings vary with CPU bursting — debug runs, not measurements" ;;
esac

# SSH key: the given one, or a fresh ed25519 pair.
if [[ ! -f $SSH_KEY ]]; then
  ssh-keygen -q -t ed25519 -N "" -C llmbft -f "$SSH_KEY"
  say "generated ssh key $SSH_KEY"
fi
[[ -f $SSH_KEY.pub ]] || die "$SSH_KEY.pub not found"

if (( SHARED_MACHINES > 0 )); then
  WHAT="$SHARED_MACHINES × $NODE_TYPE ($NODE_ARCH) shared machines running $NODES nodes and $CLIENT_MACHINES client machines"
else
  WHAT="$NODES × $NODE_TYPE ($NODE_ARCH) nodes, $CLIENT_MACHINES × $CLIENT_TYPE ($CLIENT_ARCH) client machines"
fi
SPOT_NOTE=""; [[ $SPOT == 1 ]] && SPOT_NOTE=" (Spot)"
cat <<INFO
About to launch in project $GCP_PROJECT, zone $GCP_ZONE, tag $TAG:
  $WHAT$SPOT_NOTE
  placement: $PLACEMENT; network $NETWORK; ssh from $MY_IP as $([[ $OSLOGIN == 1 ]] && echo "your OS Login user" || echo "$SSH_USER")
These are billable until gcp/teardown.sh.
INFO
if [[ ${YES:-0} != 1 ]]; then
  read -r -p "Launch? [y/N] " ok
  [[ $ok == y || $ok == Y ]] || die "not launched"
fi

mkdir -p "$DEPLOY_DIR"
STATE=$DEPLOY_DIR/gcp.state
{ echo "GCP_PROJECT=$GCP_PROJECT"; echo "GCP_ZONE=$GCP_ZONE"; echo "TAG=$TAG"; } >"$STATE"

# Firewall: the node port among the VMs, ssh from here.
g compute firewall-rules create "llmbft-$TAG-internal" --network "$NETWORK" --direction INGRESS \
  --allow "tcp:$PORT_BASE-$((PORT_BASE + 100))" --source-tags "$NETTAG" --target-tags "$NETTAG" >/dev/null
echo "FW_INTERNAL=llmbft-$TAG-internal" >>"$STATE"
g compute firewall-rules create "llmbft-$TAG-ssh" --network "$NETWORK" --direction INGRESS \
  --allow tcp:22 --source-ranges "$MY_IP/32" --target-tags "$NETTAG" >/dev/null
echo "FW_SSH=llmbft-$TAG-ssh" >>"$STATE"
say "firewall rules llmbft-$TAG-internal, llmbft-$TAG-ssh"

OPTS=(); PLACE_OPTS=() # PLACE_OPTS: only for the types compact placement takes (create)
if [[ $PLACEMENT == compact ]]; then
  g compute resource-policies create group-placement "llmbft-$TAG" --collocation collocated --region "$GCP_REGION" >/dev/null
  echo "POLICY=llmbft-$TAG" >>"$STATE"
  PLACE_OPTS+=(--resource-policies "llmbft-$TAG" --maintenance-policy TERMINATE)
fi
[[ $SPOT == 1 ]] && OPTS+=(--provisioning-model SPOT --instance-termination-action DELETE)
[[ -n $SUBNET ]] && OPTS+=(--subnet "$SUBNET")

# Metadata: the ssh key (or OS Login), and a startup script installing rsync
# for deploy.sh and chrony synced to the metadata server's NTP.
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

# create <type> <name>... — VMs of one machine type, in one call.
create() {
  local type=$1; shift
  local img=debian-12 place=()
  [[ $(arch_of "$type") == arm64 ]] && img=debian-12-arm64
  compact_ok "$type" && place=(${PLACE_OPTS[@]+"${PLACE_OPTS[@]}"}) # a client type without compact placement stays out of the policy
  g compute instances create "$@" --zone "$GCP_ZONE" --machine-type "$type" \
    --image-family "$img" --image-project debian-cloud \
    --boot-disk-size "${VOLUME_GB}GB" --boot-disk-type "$(disk_for "$type")" \
    --network "$NETWORK" --tags "$NETTAG" --labels "llmbft-run=$TAG" \
    --metadata "$META" --metadata-from-file "$META_FILES" \
    ${OPTS[@]+"${OPTS[@]}"} ${place[@]+"${place[@]}"} >/dev/null
}
# client_ids k — the clients client machine k runs: k, k+M, k+2M, … (M = CLIENT_MACHINES).
client_ids() {
  local ids=$1 c
  for ((c = $1 + CLIENT_MACHINES; c < NODES; c += CLIENT_MACHINES)); do ids="$ids+$c"; done
  echo "$ids"
}
vm() { echo "llmbft-$TAG-$1"; } # vm <role><index> — a VM's name

if (( SHARED_MACHINES > 0 )); then
  # Several roles per machine: node i on machine i mod S, client machine k on
  # machine (N+k) mod S. Each role works in its own directory; nodes sharing a
  # machine get their own ports (gen_config.sh). For checking the setup — the
  # roles share CPUs, so timings are not measurements.
  NAMES=(); for ((m = 0; m < SHARED_MACHINES; m++)); do NAMES+=("$(vm shared$m)"); done
  create "$NODE_TYPE" "${NAMES[@]}" || die "creating the VMs failed (quota? capacity?) — run gcp/teardown.sh"
else
  NAMES=(); for ((i = 0; i < NODES; i++)); do NAMES+=("$(vm node$i)"); done
  create "$NODE_TYPE" "${NAMES[@]}" || die "creating the node VMs failed (quota? capacity? try PLACEMENT=none or another type) — run gcp/teardown.sh"
  NAMES=(); for ((k = 0; k < CLIENT_MACHINES; k++)); do NAMES+=("$(vm client$k)"); done
  create "$CLIENT_TYPE" "${NAMES[@]}" || die "creating the client VMs failed (quota? capacity?) — run gcp/teardown.sh"
fi
LAUNCHED=$(g compute instances list --filter="labels.llmbft-run=$TAG" --format='value(name)' | wc -l | tr -d ' ')
WANT=$(( SHARED_MACHINES > 0 ? SHARED_MACHINES : NODES + CLIENT_MACHINES ))
(( LAUNCHED == WANT )) || die "launched $LAUNCHED/$WANT VMs (quota? capacity?) — run gcp/teardown.sh"
say "launched $LAUNCHED VMs"

# hosts.tsv: each VM's internal and external address, by name.
ADDRS=$(g compute instances list --filter="labels.llmbft-run=$TAG" \
  --format='value(name,networkInterfaces[0].networkIP,networkInterfaces[0].accessConfigs[0].natIP)')
addr() { echo "$ADDRS" | awk -v n="$1" '$1 == n {print $2, $3}'; } # addr <name> — "private_ip public_ip"
for n in $(g compute instances list --filter="labels.llmbft-run=$TAG" --format='value(name)'); do
  [[ $(addr "$n" | wc -w) -eq 2 ]] || die "no internal and external address for $n (an org policy blocking external IPs?) — run gcp/teardown.sh"
done
{
  echo "# role id private_ip ssh_host ssh_user arch"
  if (( SHARED_MACHINES > 0 )); then
    for ((i = 0; i < NODES; i++)); do
      echo "node $i $(addr "$(vm shared$(( i % SHARED_MACHINES )))") $SSH_USER $NODE_ARCH"
    done
    for ((k = 0; k < CLIENT_MACHINES; k++)); do
      echo "client $(client_ids $k) $(addr "$(vm shared$(( (NODES + k) % SHARED_MACHINES )))") $SSH_USER $NODE_ARCH"
    done
  else
    for ((i = 0; i < NODES; i++)); do echo "node $i $(addr "$(vm node$i)") $SSH_USER $NODE_ARCH"; done
    for ((k = 0; k < CLIENT_MACHINES; k++)); do echo "client $(client_ids $k) $(addr "$(vm client$k)") $SSH_USER $CLIENT_ARCH"; done
  fi
} >"$HOSTS"
echo gcp >"$DEPLOY_DIR/provider"
echo "SSH_KEY='$SSH_KEY'" >"$DEPLOY_DIR/ssh.env"
. "$DEPLOY_DIR/ssh.env"
say "wrote $HOSTS"

# Wait for ssh and the startup script on every host.
while read -r row; do
  for _ in $(seq 1 60); do
    [[ $(on "$row" 'test -f /var/tmp/llmbft-ready && echo ok' 2>/dev/null) == ok ]] && break
    sleep 5
  done
  [[ $(on "$row" 'test -f /var/tmp/llmbft-ready && echo ok' 2>/dev/null) == ok ]] || die "$(field "$row" 1) $(field "$row" 2) ($(field "$row" 4)) not ready"
done < <(hosts)
say "all hosts reachable — next: scripts/deploy/gen_config.sh, then deploy.sh"
