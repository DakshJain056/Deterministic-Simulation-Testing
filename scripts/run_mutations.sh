#!/usr/bin/env bash
set -euo pipefail

SEEDS="${1:-500}"
echo "[1/2] Verifying clean baseline across ${SEEDS} seeds (profile: apocalypse)..."
cargo run --release -p chaos-cli -- fuzz --profile apocalypse --seeds "$SEEDS" --sim-duration 60s

echo "[2/2] Running 5-bug mutation benchmark across ${SEEDS} seeds per bug..."
cargo run --release -p chaos-cli -- benchmark-mutations --seeds "$SEEDS"
