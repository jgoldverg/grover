#!/usr/bin/env bash
# Run a transfer on a FABRIC slice and take CPU profiles of both ends while it
# runs. Everything lands in experiments/profiles/<time>/: the transfer's
# output and send.prof (grover-a) and recv.prof (grover-b).
#
#   scripts/profile-transfer.sh <ssh_config> [extra grover transfer flags...]
#   scripts/profile-transfer.sh ~/testbeds/runs/grover-salt-star-wash/ssh_config
#   scripts/profile-transfer.sh ~/testbeds/runs/grover-salt-star-wash/ssh_config --protocol tcp

#
# The ssh config is the one the nodes' inventory names; it needs hosts grover-a
# and grover-b.
#
# Defaults: UDP, -P 16, BBR, 84.5 GiB synthetic -> discard://. Flags you pass
# come after the defaults, so they win. Needs groverd started with --pprof
# 127.0.0.1:6060 (scripts/deploy.py does this).
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
SSH_CONFIG="${1:?usage: $0 <ssh_config> [grover transfer flags...]}"
shift
WARMUP="${WARMUP:-5}"     # seconds into the transfer before profiling
SECONDS_PROFILED="${PROFILE_SECONDS:-10}"
OUT="$ROOT_DIR/experiments/profiles/$(date +%Y%m%d-%H%M%S)"

[[ -f "$SSH_CONFIG" ]] || { echo "no ssh config at $SSH_CONFIG" >&2; exit 1; }
mkdir -p "$OUT"
node() { ssh -F "$SSH_CONFIG" -o BatchMode=yes "$@"; }

# Check pprof is up on both nodes before spending a transfer on it.
for n in grover-a grover-b; do
  if ! node "$n" 'curl -sf -o /dev/null http://127.0.0.1:6060/debug/pprof/' ; then
    echo "$n: groverd is not serving profiles on 127.0.0.1:6060. Redeploy:" >&2
    echo "  scripts/deploy.py --inventory <the inventory.json next to $SSH_CONFIG>" >&2
    exit 1
  fi
done

echo "transfer running; output in $OUT/transfer.txt"
"$ROOT_DIR/bin/grover" transfer --route direct --protocol udp -P 16 --udp-flow bbr "$@" \
  grover-a:synthetic://90737418240/x.bin grover-b:discard:// > "$OUT/transfer.txt" 2>&1 &
transfer=$!

sleep "$WARMUP"
if ! kill -0 "$transfer" 2>/dev/null; then
  echo "the transfer ended within ${WARMUP}s, before profiling:" >&2
  cat "$OUT/transfer.txt" >&2
  exit 1
fi

# Profile both ends at the same time, into fresh files on each node.
echo "profiling both nodes for ${SECONDS_PROFILED}s"
take() { # node, local name
  local remote="/tmp/grover-$2"
  node "$1" "rm -f $remote && curl -sSf -o $remote 'http://127.0.0.1:6060/debug/pprof/profile?seconds=$SECONDS_PROFILED'" &&
    scp -q -F "$SSH_CONFIG" "$1:$remote" "$OUT/$2"
}
take grover-a send.prof & a=$!
take grover-b recv.prof & b=$!
ok=true
wait "$a" || { echo "grover-a: profiling failed" >&2; ok=false; }
wait "$b" || { echo "grover-b: profiling failed" >&2; ok=false; }

wait "$transfer" || echo "the transfer failed; see $OUT/transfer.txt" >&2
grep -E '^(throughput|elapsed|limited by)' "$OUT/transfer.txt" || true
for f in send.prof recv.prof; do
  [[ -s "$OUT/$f" ]] && echo "$OUT/$f" || { echo "missing or empty: $OUT/$f" >&2; ok=false; }
done
$ok
