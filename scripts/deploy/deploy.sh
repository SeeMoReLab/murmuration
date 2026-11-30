#!/usr/bin/env bash
# Ship everything a run needs to every host in hosts.tsv.
#
# Usage: scripts/deploy/deploy.sh [file...]
#   Each file (test set, mock-answer file, Byzantine config, …) goes to every
#   host under its basename; name it by that basename in run.sh's args.
# Env: SHIP_ENV=1 also copies the repo's .env (LLM API keys) to the nodes;
#   FAN_OUT=1 (default on gcp*) uploads the files once, to the first host, which
#   serves them to the others on FAN_PORT (50149); FAN_OUT=0 uploads to every host.
#
# Every host gets: bench (built for its arch), config.yaml, the files, the
# PKI's public keys, and only its own private key(s).
set -euo pipefail
. "$(dirname "$0")/lib.sh"

STAGE=$DEPLOY_DIR/stage
[[ -f $STAGE/config.yaml ]] || die "no $STAGE/config.yaml — run gen_config.sh first"
[[ -d $DEPLOY_DIR/keys/public ]] || die "no PKI in $DEPLOY_DIR/keys — run gen_config.sh first"
find "$STAGE" -mindepth 1 -maxdepth 1 ! -name config.yaml -exec rm -rf {} + # only this deploy's files
for f in "$@"; do
  [[ -f $f ]] || die "not a file: $f"
  cp "$f" "$STAGE/"
done
if [[ ${SHIP_ENV:-0} == 1 ]]; then
  [[ -f $REPO/.env ]] || die "SHIP_ENV=1 but $REPO/.env does not exist"
fi

# One binary per arch.
for arch in $(hosts | awk '{print $6}' | sort -u); do
  out=$DEPLOY_DIR/bin/bench-$arch
  if [[ $arch == local ]]; then
    (cd "$REPO" && go build -o "$out" ./cmd/bench)
  else
    (cd "$REPO" && CGO_ENABLED=0 GOOS=linux GOARCH=$arch go build -o "$out" ./cmd/bench)
  fi
  say "built $out"
done

# deploy_host "<row>" — one host's files.
deploy_host() {
  local row=$1 role id arch
  role=$(field "$row" 1); id=$(field "$row" 2); arch=$(field "$row" 6)
  on "$row" "rm -rf keys out && mkdir -p keys/public keys/nodes keys/clients out" >/dev/null
  # Commented out: every file from this machine to every host.
  # push "$row" . "$STAGE"/*
  if [[ -n $seed && $row != "$seed" ]]; then # the files from the seed host, over the provider's network
    push "$row" . "$STAGE/config.yaml"
    on "$row" "$(fetch_script)"
  else
    push "$row" . "$STAGE"/*
  fi
  push "$row" . "$DEPLOY_DIR/bin/bench-$arch"
  on "$row" "mv -f bench-$arch bench && chmod +x bench"
  push "$row" keys/public "$DEPLOY_DIR"/keys/public/*
  if [[ $role == node ]]; then
    push "$row" keys/nodes "$DEPLOY_DIR/keys/nodes/node-$id.key"
    [[ ${SHIP_ENV:-0} == 1 ]] && push "$row" . "$REPO/.env"
  else
    local i
    for i in ${id//+/ }; do
      push "$row" keys/clients "$DEPLOY_DIR/keys/clients/client-$i.key"
    done
  fi
  on "$row" "chmod 600 keys/nodes/* keys/clients/* 2>/dev/null; true"
}

# Fan-out (FAN_OUT=1, the default on gcp*): this machine uploads the files once, to the first host
# (the seed), which serves them on its private address (FAN_PORT, inside the internal firewall
# rule's range) while every other host fetches them — a home uplink no longer carries them once
# per host. Only the files are served (from share/), never a key. FAN_OUT=0: from here to every host.
case $(provider) in gcp*) FAN_OUT=${FAN_OUT:-1} ;; *) FAN_OUT=${FAN_OUT:-0} ;; esac
FAN_PORT=${FAN_PORT:-50149}
files=()
while IFS= read -r f; do files+=("$(basename "$f")"); done < <(find "$STAGE" -mindepth 1 -maxdepth 1 -type f ! -name config.yaml)
seed=""
first=$(hosts | head -1)
if [[ $FAN_OUT == 1 && ${#files[@]} -gt 0 && $(hosts | wc -l) -gt 1 && $(field "$first" 4) != local ]] \
   && on "$first" "command -v python3" >/dev/null 2>&1; then
  seed=$first
fi
fetch_script() { # every staged file from the seed, retried
  echo "for f in ${files[*]}; do
    for t in 1 2 3 4 5; do
      python3 -c 'import sys, urllib.request as u; u.urlretrieve(sys.argv[1], sys.argv[2])' \
        'http://$(field "$seed" 3):$FAN_PORT/'\"\$f\" \"\$f.part\" && mv -f \"\$f.part\" \"\$f\" && break
      [ \$t = 5 ] && { echo \"fetching \$f from the seed failed\" >&2; exit 1; }
      sleep 2
    done
  done"
}

# Commented out: every host at once, each with every file from here.
# pids=()
# while read -r row; do
#   deploy_host "$row" &
#   pids+=($!)
# done < <(hosts)
# fail=0
# for p in "${pids[@]}"; do wait "$p" || fail=1; done
# (( fail == 0 )) || die "deploying to some host failed (see above)"
fail=0
if [[ -n $seed ]]; then # the seed first, then it serves the others
  say "fan-out: files to $(field "$seed" 1)$(field "$seed" 2) only, the other hosts fetch them from it"
  deploy_host "$seed" || die "deploying to the seed host failed (see above)"
  on "$seed" "rm -rf share && mkdir share && ln -f ${files[*]} share/ &&
    { nohup python3 -m http.server $FAN_PORT --bind $(field "$seed" 3) --directory share >share.log 2>&1 </dev/null & echo \$! >share.pid; } && sleep 1" \
    || die "starting the file server on the seed host failed"
fi
pids=()
while read -r row; do
  [[ $row == "$seed" ]] && continue
  deploy_host "$row" &
  pids+=($!)
done < <(hosts)
for p in ${pids[@]+"${pids[@]}"}; do wait "$p" || fail=1; done
[[ -n $seed ]] && on "$seed" 'kill "$(cat share.pid)" 2>/dev/null; rm -rf share share.pid; true' >/dev/null
(( fail == 0 )) || die "deploying to some host failed (see above)"
say "deployed to $(hosts | wc -l | tr -d ' ') hosts ($(provider))"
