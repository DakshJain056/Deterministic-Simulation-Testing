---
name: shrink-failure
description: Runs delta debugging (--shrink) on a failing seed, exports a compact TraceFile JSON, and verifies it in viewer/index.html.
---
# Skill: /shrink-failure

1. Given `--seed <S>` and `--inject-bug <B>`, run:
   `cargo run --release -p chaos-cli -- replay --seed <S> --inject-bug <B> --shrink --export-trace viewer/samples/<B>.json`
2. Verify the shrunk schedule still triggers the exact same violation with <= 5 chaos faults (or the minimum achievable).
3. Validate the JSON file has valid `metadata`, `events`, and `violation` fields matching `specs/contracts.md`.
4. Test loading the trace in `viewer/index.html` and confirm zero console errors.
