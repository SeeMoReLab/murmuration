#!/usr/bin/env bash
# GCP across regions: delete every VM labelled llmbft-run=<TAG>, in whatever
# zone, then the firewall rules launch.sh created.
set -euo pipefail
HERE=$(cd "$(dirname "$0")" && pwd)
PROVIDER=${ZONES_PROVIDER:-gcpgeo} # gcpgeo, or gcpregion when gcpregion/teardown.sh runs this; state in deployrun/<provider>
case $PROVIDER in gcpgeo|gcpregion) ;; *) echo "ZONES_PROVIDER must be gcpgeo or gcpregion" >&2; exit 1 ;; esac
. "$HERE/../lib.sh"
command -v gcloud >/dev/null || die "the gcloud CLI is not installed"
STATE=$DEPLOY_DIR/$PROVIDER.state
if [[ -f $STATE ]]; then . "$STATE"; else . "$HERE/../$PROVIDER/$PROVIDER.env"; fi
g() { gcloud --project "$GCP_PROJECT" --quiet "$@"; }

VMS=$(g compute instances list --filter="labels.llmbft-run=$TAG" --format='value(name,zone.basename())')
if [[ -n $VMS ]]; then
  pids=()
  for zone in $(echo "$VMS" | awk '{print $2}' | sort -u); do
    names=$(echo "$VMS" | awk -v z="$zone" '$2 == z {print $1}')
    g compute instances delete $names --zone "$zone" >/dev/null & pids+=($!)
  done
  for p in "${pids[@]}"; do wait "$p" || say "WARNING: a delete failed — check gcloud compute instances list --filter=labels.llmbft-run=$TAG"; done
  say "deleted $(echo "$VMS" | wc -l | tr -d ' ') VMs (label llmbft-run=$TAG)"
fi
for fw in "${FW_INTERNAL:-llmbft-$TAG-internal}" "${FW_SSH:-llmbft-$TAG-ssh}"; do
  g compute firewall-rules delete "$fw" >/dev/null 2>&1 && say "deleted firewall rule $fw"
done
rm -f "$STATE" "$HOSTS" "$DEPLOY_DIR/zones.tsv" "$DEPLOY_DIR/provider" "$DEPLOY_DIR/ssh.env" "$KNOWN_HOSTS" \
  "$DEPLOY_DIR/gcp-startup.sh" "$DEPLOY_DIR/gcp-ssh-keys"
say "teardown done"
