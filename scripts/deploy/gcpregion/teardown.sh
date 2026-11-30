#!/usr/bin/env bash
# GCP regional: delete every VM labelled llmbft-run=<TAG> (gcpregion.env: region),
# in whatever zone, then the firewall rules gcpregion/launch.sh created.
HERE=$(cd "$(dirname "$0")" && pwd)
ZONES_PROVIDER=gcpregion exec "$HERE/../gcpgeo/teardown.sh" "$@"
