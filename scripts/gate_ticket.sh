#!/usr/bin/env bash
set -euo pipefail

echo "=========================================="
echo "  chaos-sim Mechanical Ticket Gate"
echo "=========================================="

echo "[1/4] Checking Sans-IO crate isolation (crates/raft-core)..."
if grep -E '^(tokio|async-std|mio|reqwest|hyper)' crates/raft-core/Cargo.toml >/dev/null 2>&1; then
  echo "FAIL: Forbidden I/O or async dependency detected in crates/raft-core/Cargo.toml!"
  exit 1
fi
if grep -rnE 'std::(net|fs|thread|time::(Instant|SystemTime))' crates/raft-core/src >/dev/null 2>&1; then
  echo "FAIL: Forbidden std I/O, thread, or wall-clock usage found in crates/raft-core/src!"
  grep -rnE 'std::(net|fs|thread|time::(Instant|SystemTime))' crates/raft-core/src
  exit 1
fi
echo "OK: raft-core is strictly Sans-IO."

echo "[2/4] Checking for unfinished stubs (todo!/unimplemented!)..."
if grep -rnE 'todo!\(|unimplemented!\(' crates/ >/dev/null 2>&1; then
  echo "WARN: Found todo!() or unimplemented!() in crates/:"
  grep -rnE 'todo!\(|unimplemented!\(' crates/ || true
fi

echo "[3/4] Running Clippy with determinism rules (-D warnings)..."
cargo clippy --workspace --all-targets -- -D warnings

echo "[4/4] Running workspace test suite..."
cargo test --workspace

echo "=========================================="
echo "  PASS: All mechanical gates succeeded!"
echo "=========================================="
echo "Reminder: Update docs/memory/DECISIONS.md, WORKAROUNDS_AND_GOTCHAS.md, HANDOVER.md, and specs/STATUS.md."
