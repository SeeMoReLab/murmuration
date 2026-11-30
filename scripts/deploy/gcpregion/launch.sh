#!/usr/bin/env bash
# GCP regional: one VM per node and per client machine, spread over several
# zones of one region (gcpregion.env: node i in ZONES[i mod Z]). The same
# launcher as gcpgeo/, with its own settings, state (deployrun/gcpregion) and
# runs (experiments/runs/gcpregion).
#
# Usage: scripts/deploy/gcpregion/launch.sh   (settings: gcpregion/gcpregion.env or the environment)
# Creates billable VMs: it asks before launching unless YES=1. Undo with gcpregion/teardown.sh.
HERE=$(cd "$(dirname "$0")" && pwd)
ZONES_PROVIDER=gcpregion exec "$HERE/../gcpgeo/launch.sh" "$@"
