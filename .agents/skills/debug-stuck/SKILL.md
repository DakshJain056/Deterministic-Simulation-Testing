---
name: debug-stuck
description: Structured rescue protocol when an agent hits the same compiler error, Raft invariant violation, or test failure twice—prevents flailing and captures the workaround in institutional memory.
---
# Skill: /debug-stuck

Use this immediately when a fix fails twice. Do NOT apply random patches.

## Step 1: Freeze & Diagnose
1. Check `docs/memory/WORKAROUNDS_AND_GOTCHAS.md` to see if a similar issue already has a documented solution.
2. Quote the EXACT error message or failing assertion (file, line, expected vs actual).
3. Write a 3-sentence hypothesis explaining the root cause (e.g., off-by-one log index, stale timer firing after step-down, borrow split on `SimKernel`, missing `fsync` before reply).

## Step 2: Isolate With a Minimal Test
- Write the smallest possible single unit test (`cargo test <test_name> -- --nocapture`) that reproduces the failure in <1 second.
- If debugging a simulation seed failure, print the last 20 dispatched `(timestamp_ns, seq_id, event)` entries before the panic.

## Step 3: Apply Clean Fix (Never Weaken an Invariant!)
- NEVER silence a Clippy determinism error (`HashMap`, `Instant`, `thread_rng`) or weaken an oracle check to make a test pass.
- Fix the underlying bug cleanly and re-run `./scripts/gate_ticket.sh`.

## Step 4: Document for Future Agents & Human
- Immediately append a `GOTCHA-NNN` entry to `docs/memory/WORKAROUNDS_AND_GOTCHAS.md` explaining:
  - **Symptom**
  - **Root Cause**
  - **Fix / Workaround**
  - **Rule for Future Agents**
