#!/usr/bin/env bash
# GCP provider: delete every VM labelled llmbft-run=<TAG>, then the firewall
# rules and the placement policy launch.sh created.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
PROVIDER=gcp # state in deployrun/gcp
. "$HERE/../lib.sh"
command -v gcloud >/dev/null || die "the gcloud CLI is not installed"
STATE=$DEPLOY_DIR/gcp.state
if [[ -f $STATE ]]; then . "$STATE"; else . "$HERE/gcp.env"; fi
g() { gcloud --project "$GCP_PROJECT" --quiet "$@"; }

VMS=$(g compute instances list --filter="labels.llmbft-run=$TAG" --format='value(name,zone.basename())')
if [[ -n $VMS ]]; then
  for zone in $(echo "$VMS" | awk '{print $2}' | sort -u); do
    names=$(echo "$VMS" | awk -v z="$zone" '$2 == z {print $1}')
    g compute instances delete $names --zone "$zone" >/dev/null
  done
  say "deleted $(echo "$VMS" | wc -l | tr -d ' ') VMs (label llmbft-run=$TAG)"
fi
for fw in "${FW_INTERNAL:-llmbft-$TAG-internal}" "${FW_SSH:-llmbft-$TAG-ssh}"; do
  g compute firewall-rules delete "$fw" >/dev/null 2>&1 && say "deleted firewall rule $fw"
done
POLICY=${POLICY:-llmbft-$TAG}
g compute resource-policies delete "$POLICY" --region "${GCP_ZONE%-*}" >/dev/null 2>&1 && say "deleted placement policy $POLICY"
rm -f "$STATE" "$HOSTS" "$DEPLOY_DIR/provider" "$DEPLOY_DIR/ssh.env" "$KNOWN_HOSTS" \
  "$DEPLOY_DIR/gcp-startup.sh" "$DEPLOY_DIR/gcp-ssh-keys"
say "teardown done"
