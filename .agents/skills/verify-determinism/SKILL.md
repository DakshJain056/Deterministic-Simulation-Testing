---
name: verify-determinism
description: Runs the dual-replay Blake3 determinism CI gate and walks through exact divergence bisection if hashes mismatch.
---
# Skill: /verify-determinism

1. Run `./scripts/check_determinism.sh`.
2. If both runs produce the exact same Blake3 hash, record the hash in `docs/memory/HANDOVER.md`.
3. If the hashes diverge:
   - Export both runs to `/tmp/det_run1.json` and `/tmp/det_run2.json` and diff them to find the FIRST differing `(timestamp_ns, seq_id)`.
   - Inspect that exact handler for hidden nondeterminism (collection ordering, unseeded RNG, stale timer ordering, or uninitialized fields).
   - Fix the root cause, re-run `./scripts/check_determinism.sh`, and log the bug in `docs/memory/WORKAROUNDS_AND_GOTCHAS.md`.
