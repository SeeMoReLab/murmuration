#!/usr/bin/env bash
# start.sh — launch the 4 nodes of cluster_config/config.yaml, each in its own Terminal.app window (macOS).
# Needs .env with the config's API keys (GEMINI_API_KEY, GROQ_API_KEY).
# Usage: ./start.sh [<byzantine behavior for node 3>]   (any cmd/node -byzantine value)
set -euo pipefail

DIR="$(cd "$(dirname "$0")" && pwd)"
ENV_FILE="$DIR/.env"

if [[ ! -f "$ENV_FILE" ]]; then
  echo "ERROR: .env file not found at $ENV_FILE"
  echo "       Create it with the API keys cluster_config/config.yaml uses, e.g. GEMINI_API_KEY=… and GROQ_API_KEY=…"
  exit 1
fi

# ── Every node needs the PKI (its own private key + everyone's public keys) ──
# cmd/pki creates any missing key pair and keeps existing ones, so running it
# before every start is safe; it fails (and so does this script) on a broken
# half pair rather than silently replacing a key.
cd "$DIR"
echo "Ensuring PKI..."
if ! go run ./cmd/pki -config "$DIR/cluster_config/config.yaml"; then
  echo "ERROR: PKI generation failed (see above); FORCE-regenerate with: make pki FORCE=1"
  exit 1
fi

# ── Build first so all terminals start instantly ──────────────────────────────
echo "Building..."
cd "$DIR"
go build -o bin/pbft-node ./cmd/node
go build -o bin/pbft-client ./cmd/client
echo "Build OK → bin/pbft-node  bin/pbft-client"

# ── Read optional byzantine override for node 3 ──────────────────────────────
# Usage: ./start.sh [always_reject | wrong_answer | silent | …]   (any cmd/node -byzantine value)
NODE3_BEHAVIOR="${1:-}"

# ── Create launcher directory (stable path, no macOS /tmp restrictions) ───────
LAUNCHERS="$DIR/.launchers"
mkdir -p "$LAUNCHERS"

# ── Write a launcher script per node ─────────────────────────────────────────
make_launcher() {
  local id=$1
  local byzantine=$2
  local script="$LAUNCHERS/node-${id}.sh"

  {
    printf '#!/usr/bin/env bash\n'
    printf 'clear\n'
    printf 'echo "=== PBFT Node %s starting ==="\n' "$id"
    printf 'echo "Dir: %q"\n' "$DIR"
    printf 'echo ""\n'
    printf 'cd %q\n' "$DIR"
    printf 'set -a; source %q; set +a\n' "$DIR/.env"
    printf 'echo "API keys loaded. Launching binary..."\n'
    printf 'echo ""\n'
    if [[ -n "$byzantine" ]]; then
      printf '%q --id %s --byzantine %s\n' "$DIR/bin/pbft-node" "$id" "$byzantine"
    else
      printf '%q --id %s\n' "$DIR/bin/pbft-node" "$id"
    fi
    printf 'echo ""\n'
    printf 'echo "=== Node %s exited (press Enter to close) ==="\n' "$id"
    printf 'read -r\n'
  } > "$script"

  chmod +x "$script"
  echo "$script"
}

# ── Open one new Terminal.app window and run the launcher script ──────────────
open_terminal() {
  local script_path=$1
  osascript -e "tell application \"Terminal\" to do script \"$script_path\""
}

# ── Print summary ─────────────────────────────────────────────────────────────
# Read the node table out of cluster_config/config.yaml rather than restating it here; the
# hardcoded copy silently outlived four model retirements.
echo ""
echo "Starting cluster..."
awk '
  /^nodes:/       { in_nodes = 1; next }
  !in_nodes       { next }
  /^  - id:/      { id = $3 }
  /address:/      { addr = $2; gsub(/"/, "", addr) }
  /provider:/     { prov = $2; gsub(/"/, "", prov) }
  /model:/        { model = $2; gsub(/"/, "", model)
                    printf "  Node %s — %-8s %-34s %s\n", id, prov, model, addr }
' "$DIR/cluster_config/config.yaml"
if [[ -n "$NODE3_BEHAVIOR" ]]; then
  echo "  (node 3 starting BYZANTINE: $NODE3_BEHAVIOR)"
fi
echo ""

# ── Launch ────────────────────────────────────────────────────────────────────
open_terminal "$(make_launcher 0 "")"
sleep 0.5
open_terminal "$(make_launcher 1 "")"
sleep 0.5
open_terminal "$(make_launcher 2 "")"
sleep 0.5
open_terminal "$(make_launcher 3 "$NODE3_BEHAVIOR")"

echo "4 Terminal windows opened."
echo "Launchers: $LAUNCHERS/"
echo "Logs:      $DIR/logs/node-{0,1,2,3}.log"
echo ""
echo "To stop all nodes: ./stop.sh"
