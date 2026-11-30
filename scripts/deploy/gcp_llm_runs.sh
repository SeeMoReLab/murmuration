#!/usr/bin/env bash
# The GCP side of scripts/deploy/llm_runs.sh (every VM in one zone): the same commands and
# settings with PROVIDER=gcp, e.g. scripts/deploy/gcp_llm_runs.sh setup | <key> … | sweep | teardown.
exec env PROVIDER=gcp "$(dirname "$0")/llm_runs.sh" "$@"
