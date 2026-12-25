#!/usr/bin/env bash
set -euo pipefail

echo "=========================================="
echo "  Installing V2 Tool Expansion (T14-T20)"
echo "=========================================="

chmod +x scripts/*.sh

if ! grep -q '| `T14` |' specs/STATUS.md 2>/dev/null; then
  cat << 'EOF' >> specs/STATUS.md
| `T14` | V2 Opt-2 | `oracle` | Hydrogen | TODO | 5 sequential models + NDJSON parser + history shrinker |
| `T15` | V2 Opt-2 | `chaos-cli` | Helium | TODO | `chaos-cli verify` CI gate + ASCII timeline + standalone HTML report |
| `T16` | V2 Opt-3 | `chaos-proxy` | Hydrogen | TODO | Protocol-agnostic Tokio TCP chaos proxy (asymmetric partitions/drops) |
| `T17` | V2 Opt-3 | `chaos-proxy`, `chaos-cli` | Hydrogen | TODO | Process SIGKILL nemesis + `chaos-cli proxy-test` end-to-end runner |
| `T18` | V2 Opt-4 | `chaos-wasm` | Hydrogen | TODO | Sans-IO `wasm-bindgen` bridge compiling cleanly to `wasm32` |
| `T19` | V2 Opt-4 | `viewer` | Helium | TODO | Dual-mode Live WASM Chaos Lab + Universal Trace/History Inspector |
| `T20` | V2 Final | `.github`, `README.md` | Hydrogen | TODO | GitHub Actions CI + Pages WASM deploy + Tool-Positioned README |
EOF
  echo "Appended T14-T20 to specs/STATUS.md."
else
  echo "T14-T20 already present in specs/STATUS.md (skipped)."
fi

echo ""
echo "Running quick audit of existing T00-T13 build..."
./scripts/gate_ticket.sh

echo ""
echo "V2 Expansion installed cleanly! Commit and launch Batch 7 from EXPANSION_GUIDE.md."
