#!/usr/bin/env bash
set -euo pipefail

SEED="${1:-42}"
PROFILE="${2:-apocalypse}"
DURATION="${3:-30s}"

echo "[1/3] Running Clippy determinism lints..."
cargo clippy --workspace --all-targets -- -D warnings

echo "[2/3] Running dual-replay determinism check (seed=${SEED}, profile=${PROFILE}, duration=${DURATION})..."
HASH_1=$(cargo run --release -p chaos-cli -- replay --seed "$SEED" --profile "$PROFILE" --sim-duration "$DURATION" --print-hash-only | tail -n 1 | tr -d '[:space:]')
HASH_2=$(cargo run --release -p chaos-cli -- replay --seed "$SEED" --profile "$PROFILE" --sim-duration "$DURATION" --print-hash-only | tail -n 1 | tr -d '[:space:]')

echo "Run 1 Blake3: $HASH_1"
echo "Run 2 Blake3: $HASH_2"

if [[ -z "$HASH_1" || "$HASH_1" != "$HASH_2" ]]; then
  echo "FAIL: Non-determinism detected! Hashes diverge or are empty."
  exit 1
fi

echo "[3/3] PASS: Bit-for-bit deterministic replay verified."
