#!/usr/bin/env bash
# Mock-LLM sweeps on GCP across the zones of one region (gcpregion/), size after size: for each size launch n nodes + 2 client
# machines, configure (I, lag, grace, format), deploy, run RUNS times with run_watched.sh
# (on an epoch mismatch: again at lag+1, up to X_MAX), tear down, wait WAIT s, next size.
# The machines are torn down on any exit, Ctrl-C included.
#
# Usage: scripts/deploy/gcpregion_sizes.sh
#
# Env (default):
#   FORMAT   consensus.checkpoint_report: attempt | optimistic | pessimistic (attempt)
#   FORMATS  several formats, run one after another on the same machines, e.g. "optimistic attempt"
#   SIZES    n:I:lag:grace_ms:rate entries (rate = offered req/s, sent as a burst of rate/50 every
#            20 ms); consecutive entries of the same n reuse the machines
#            ("4:1000:7:500:5200 7:1000:7:500:3600 10:750:9:500:2600 13:500:13:500:2050")
#   RUNS     runs per size (5)
#   WINDOW   -burst-window W (0: open loop); W > 0 adds _w<W> to the run names
#   NODE_GOGC NODE_GOMEMLIMIT  the nodes' Go GC settings (unset: Go's defaults); add _gc<GOGC> / _ml<limit>
#   GC_SETTINGS  GC settings to alternate per run number, entries "default" or <GOGC>[:<GOMEMLIMIT>],
#            e.g. "default 400:6GiB"
#   X_MAX    the highest epoch lag a mismatch may step up to (10; 2·lag < memory.window)
#   DATASET  mock test-set directory with n<n>_<MIX>.{jsonl,mock.jsonl}
#            (experiments/datasets/tasks10000_seed67_ans100-1000; generate it first with
#            scripts/exp_datasets.sh); another adds _t<tasks>, a *_llmsizes one _llmsizes
#   MIX      test-set mix (mixed); any other adds _<MIX> to the run names
#   WAIT     seconds between one size's teardown and the next launch (120)
#   NODE_TYPE CLIENT_TYPE  machine types (c4a-highcpu-4; CLIENT_TYPE defaults to NODE_TYPE)
#   ZONES CLIENT_ZONES SPOT …  gcpregion/launch.sh's settings (gcpregion/gcpregion.env)
#   CLIENT_MACHINES  client machines (2)
#   EPOCH_WAIT_MS  passed to gen_config.sh (unset: the base config's)
#   MONITOR  1: record every host's CPU and memory each second (monitor.sh) into <run>/cpu.log
#   RUN_PREFIX  put in front of the run names (unset: nothing)
#   RUN_TAG  appended to the run names before _cp_run_<k> (unset: nothing)
# Runs: experiments/runs/gcpregion/[<RUN_PREFIX>]xl_n<n>_I<I>_x<lag>[_g<grace>]_r<rate>[_w<W>][_gc<GOGC>][_ml<limit>]_<FORMAT>[_t<tasks>][_<MIX>][_llmsizes][_<node family>][_cl<client type>][<RUN_TAG>]_cp_run_<k>
# (_g<grace> only when the grace is not 1000).
# Log: experiments/runs/gcpregion/gcpregion_sizes_<FORMAT>[+<FORMAT>…]_<date>.log
set -uo pipefail # no -e: one failed run must not end the sweep
HERE=$(cd "$(dirname "$0")" && pwd)
cd "$HERE/../.."
export PROVIDER=gcpregion
NODE_TYPE=${NODE_TYPE:-c4a-highcpu-4}
CLIENT_TYPE=${CLIENT_TYPE:-$NODE_TYPE}
mtag=""; [[ $NODE_TYPE != c4a-highcpu-4 ]] && mtag=_${NODE_TYPE%%-*} # the node family in the run names, unless the default c4a
ctag=""; [[ $CLIENT_TYPE != "$NODE_TYPE" ]] && ctag=_cl${CLIENT_TYPE//-/} # the client type, when it is not the nodes'
export YES=1 # unattended: launch.sh asks otherwise
export MERGE_ASYNC=1 # run.sh merges each run in the background: the next run or the teardown starts at once

FORMAT=${FORMAT:-attempt}
read -r -a formats <<<"${FORMATS:-$FORMAT}" # the formats each size runs, in order
for f in "${formats[@]}"; do [[ $f =~ ^(pessimistic|optimistic|attempt)$ ]] || { echo "FORMATS: $f is not pessimistic, optimistic or attempt" >&2; exit 1; }; done
ftag=$(IFS=+; echo "${formats[*]}") # the formats in the log name
SIZES=${SIZES:-"4:1000:7:500:5200 7:1000:7:500:3600 10:750:9:500:2600 13:500:13:500:2050"}
RUNS=${RUNS:-5}
X_MAX=${X_MAX:-10}
WINDOW=${WINDOW:-0}
[[ $WINDOW =~ ^[0-9]+$ ]] || { echo "WINDOW must be a number" >&2; exit 1; }
window=(); wtag="" # the -burst-window flag and run-name tag, when windowed
(( WINDOW > 0 )) && { window=(-burst-window "$WINDOW"); wtag=_w$WINDOW; }
read -r -a gcs <<<"${GC_SETTINGS:-current}" # the GC settings each run number goes through, in order
set_gc() { # set_gc <GC_SETTINGS entry> — the nodes' GC settings (run.sh passes them on) and their run-name tag
  case $1 in
    current) ;; # NODE_GOGC / NODE_GOMEMLIMIT as given
    default) NODE_GOGC=""; NODE_GOMEMLIMIT="" ;;
    *) NODE_GOGC=${1%%:*}; NODE_GOMEMLIMIT=""; [[ $1 == *:* ]] && NODE_GOMEMLIMIT=${1#*:} ;;
  esac
  export NODE_GOGC=${NODE_GOGC:-} NODE_GOMEMLIMIT=${NODE_GOMEMLIMIT:-}
  gctag="${NODE_GOGC:+_gc$NODE_GOGC}${NODE_GOMEMLIMIT:+_ml$NODE_GOMEMLIMIT}"
}
WAIT=${WAIT:-120}
DS=${DATASET:-$PWD/experiments/datasets/tasks10000_seed67_ans100-1000}
ttag="" # _t<tasks> unless the 10k test sets of the earlier runs
case $(basename "$DS") in tasks10000_*) ;; tasks*) ttag=_t$(basename "$DS" | sed -E 's/^tasks([0-9]+).*/\1/') ;; esac
MIX=${MIX:-mixed}
xtag=""; [[ $MIX != mixed ]] && xtag=_$MIX # the mix in the run names, unless the earlier runs' mixed
case $(basename "$DS") in *llmsizes*) xtag=${xtag}_llmsizes ;; esac # measured answer sizes, not a range
LOG=$PWD/experiments/runs/gcpregion/gcpregion_sizes_${ftag}_$(date +%Y%m%d-%H%M).log
mkdir -p "$(dirname "$LOG")"
exec > >(tee -a "$LOG") 2>&1

say() { echo "[$(date +%H:%M:%S)] $*"; }
launched=0
teardown() {
  (( launched )) || return 0
  say "tearing down"
  scripts/deploy/gcpregion/teardown.sh || say "WARNING: teardown failed — check gcloud compute instances list --filter=labels.llmbft-run=region"
  launched=0
}
trap teardown EXIT

push_config() { # the staged config to every host (binary and test sets are already there)
  ( . scripts/deploy/lib.sh
    while read -r row; do push "$row" . "$DEPLOY_DIR/stage/config.yaml"; done < <(hosts) )
}
trap 'say "interrupted"; exit 130' INT TERM

say "formats ${formats[*]}, sizes $SIZES, $RUNS runs each, $WAIT s between sizes; log $LOG"
first=1 prev_n="" # prev_n: the size the running machines were launched for
read -r -a entries <<<"$SIZES"
for ((ei = 0; ei < ${#entries[@]}; ei++)); do
  s=${entries[$ei]}
  IFS=: read -r n I x g r <<<"$s"
  FORMAT=${formats[0]} # the first format is deployed with the machines
  burst=$(( r / 50 ))
  gtag=""; [[ $g != 1000 ]] && gtag="_g$g"
  reuse=0; (( launched )) && [[ $n == "$prev_n" ]] && reuse=1 # the previous entry's machines, still up
  if (( ! first && ! reuse )); then say "waiting $WAIT s before n=$n"; sleep "$WAIT"; fi
  first=0

  say "##### n=$n: I=$I lag=$x grace=${g}ms rate=$r (burst $burst every 20ms)"
  if (( reuse )); then # same n as the previous entry: keep the machines, push this entry's config
    say "n=$n: same machines as the previous entry — only the config changes"
    if ! CHECKPOINT_GRACE_MS=$g CHECKPOINT_INTERVAL=$I EPOCH_LAG=$x CHECKPOINT_REPORT=$FORMAT scripts/deploy/gen_config.sh >/dev/null \
       || ! push_config; then
      say "n=$n: config failed — skipping this entry"; teardown; continue
    fi
  else
    existing=$( . scripts/deploy/gcpregion/gcpregion.env
      gcloud --project "$GCP_PROJECT" compute instances list --filter="labels.llmbft-run=$TAG" --format='value(name)' 2>/dev/null )
    if [[ -n $existing ]]; then # not this sweep's: never launch next to them, never tear them down
      say "VMs labelled for gcpregion already exist ($(echo $existing)) — another sweep's, or left over: stopping without touching them (gcpregion/teardown.sh removes them)"
      exit 1
    fi
    launched=1
    if ! NODES=$n CLIENT_MACHINES=${CLIENT_MACHINES:-2} NODE_TYPE=$NODE_TYPE CLIENT_TYPE=$CLIENT_TYPE scripts/deploy/gcpregion/launch.sh \
       || [[ ! -f deployrun/gcpregion/hosts.tsv ]]; then
      say "n=$n: launch failed — skipping this size"; teardown; continue
    fi
    if ! CHECKPOINT_GRACE_MS=$g CHECKPOINT_INTERVAL=$I EPOCH_LAG=$x CHECKPOINT_REPORT=$FORMAT scripts/deploy/gen_config.sh \
       || ! scripts/deploy/deploy.sh "$DS/n${n}_${MIX}.jsonl" "$DS/n${n}_${MIX}.mock.jsonl"; then
      say "n=$n: config or deploy failed — skipping this size"; teardown; continue
    fi
  fi
  prev_n=$n
  grep -E "checkpoint_report|checkpoint_interval|epoch_lag|checkpoint_grace_ms" deployrun/gcpregion/stage/config.yaml

  x0=$x # every format starts from the size's lag
  for j in "${!formats[@]}"; do
    FORMAT=${formats[$j]} x=$x0
    if (( j > 0 )); then # the next format on the same machines: only the config changes
      say "n=$n: format → $FORMAT (lag $x)"
      if ! CHECKPOINT_GRACE_MS=$g CHECKPOINT_INTERVAL=$I EPOCH_LAG=$x CHECKPOINT_REPORT=$FORMAT scripts/deploy/gen_config.sh >/dev/null \
         || ! push_config; then
        say "n=$n: config for $FORMAT failed — skipping it on this size"; continue
      fi
      grep -E "checkpoint_report|epoch_lag" deployrun/gcpregion/stage/config.yaml
    fi

    k=1 si=0 # run number k, GC setting gcs[si]
    while (( k <= RUNS )); do
      set_gc "${gcs[$si]}"
      run=${RUN_PREFIX:-}xl_n${n}_I${I}_x${x}${gtag}_r${r}${wtag}${gctag}_${FORMAT}${ttag}${xtag}${mtag}${ctag}${RUN_TAG:-}_cp_run_$k
      say "n=$n run $k/$RUNS (GC ${gcs[$si]}): $run"
      mon="" cpulog="$PWD/experiments/runs/$PROVIDER/$run.cpu.log" # beside the run directory: run.sh recreates it
      if [[ ${MONITOR:-0} == 1 ]]; then
        INTERVAL=1 ROLES="node client" LOG="$cpulog" scripts/deploy/monitor.sh >/dev/null 2>&1 &
        mon=$!
      fi
      scripts/deploy/run_watched.sh "$run" -testset "n${n}_${MIX}.jsonl" -mock "n${n}_${MIX}.mock.jsonl" -mock-llm all \
        -logdir '' -quiet -node-log=false -historydir out/history -pacing burst -burst "$burst" -burst-gap 20ms ${window[@]+"${window[@]}"}
      rc=$?
      if [[ -n $mon ]]; then
        kill "$mon" 2>/dev/null; wait "$mon" 2>/dev/null
        if [[ -d experiments/runs/$PROVIDER/$run ]]; then mv -f "$cpulog" "experiments/runs/$PROVIDER/$run/cpu.log" 2>/dev/null; fi
      fi
      [[ -d experiments/runs/gcpregion/$run ]] && cp deployrun/gcpregion/zones.tsv "experiments/runs/gcpregion/$run/" 2>/dev/null # which zone each machine ran in
      case $rc in
        0) say "n=$n run $k: done" ;;
        3) say "n=$n run $k: STOPPED for an epoch mismatch (ABORTED)" ;;
        *) say "n=$n run $k: FAILED (exit $rc)" ;;
      esac
      if (( rc == 3 && x < X_MAX )); then # same run number and GC setting again, one more epoch of lag
        x=$(( x + 1 ))
        say "n=$n: epoch lag → $x"
        if ! CHECKPOINT_GRACE_MS=$g CHECKPOINT_INTERVAL=$I EPOCH_LAG=$x CHECKPOINT_REPORT=$FORMAT scripts/deploy/gen_config.sh >/dev/null \
           || ! push_config; then
          say "n=$n: config for lag $x failed — skipping the rest of $FORMAT on this size"; break
        fi
        grep -E "epoch_lag" deployrun/gcpregion/stage/config.yaml
        continue
      fi
      si=$(( si + 1 ))
      if (( si == ${#gcs[@]} )); then si=0; k=$(( k + 1 )); fi
    done
  done
  next=${entries[$((ei + 1))]:-}
  if [[ ${next%%:*} == "$n" ]] && (( launched )); then # the next entry reuses these machines
    say "n=$n: keeping the machines for the next entry ($next)"
  else
    teardown
  fi
done
say "all sizes done; log $LOG (merges still running in the background write each run's merge.log and summary)"
