#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

echo "=========================================="
echo "  chaos-sim WASM Viewer Build"
echo "=========================================="

if ! command -v wasm-pack >/dev/null 2>&1; then
  echo "ERROR: 'wasm-pack' is not installed."
  echo ""
  echo "Install wasm-pack and the wasm32 target with:"
  echo "  cargo install wasm-pack"
  echo "  rustup target add wasm32-unknown-unknown"
  echo ""
  echo "Or download the prebuilt installer from:"
  echo "  https://rustwasm.github.io/wasm-pack/installer/"
  exit 1
fi

if [[ ! -f "crates/chaos-wasm/Cargo.toml" ]]; then
  echo "ERROR: crates/chaos-wasm/Cargo.toml not found."
  echo "Implement Ticket T18 (crates/chaos-wasm) before building the browser WASM bundle."
  exit 1
fi

if command -v rustup >/dev/null 2>&1; then
  if ! rustup target list --installed | grep -qx "wasm32-unknown-unknown"; then
    echo "ERROR: Rust target 'wasm32-unknown-unknown' is not installed."
    echo "Run: rustup target add wasm32-unknown-unknown"
    exit 1
  fi
fi

# --out-dir is resolved relative to the crate directory (crates/chaos-wasm -> viewer/pkg).
echo "Building crates/chaos-wasm into viewer/pkg/ (--release, --target web)..."
wasm-pack build crates/chaos-wasm --target web --out-dir ../../viewer/pkg --release

echo ""
echo "PASS: WASM bundle written to viewer/pkg/:"
ls -lh viewer/pkg/
echo ""
echo "Serve locally and open the Live WASM Chaos Lab:"
echo "  python3 -m http.server -d viewer 8080"
echo "  Open http://127.0.0.1:8080/index.html"
