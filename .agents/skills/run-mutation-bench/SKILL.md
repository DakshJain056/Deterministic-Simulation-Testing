---
name: run-mutation-bench
description: Executes the 5-bug Raft mutation suite and baseline 1,000+ seed verification, producing real measured Markdown tables for README.md.
---
# Skill: /run-mutation-bench

1. Run `./scripts/run_mutations.sh`.
2. Confirm baseline (`--inject-bug=none`) has **0 safety violations** and **0 linearizability violations**.
3. Confirm ALL 5 bugs are caught by their expected oracles:
   - `figure8` -> State Machine Safety
   - `stale-leader-read` -> Linearizability Checker
   - `missing-fsync-vote` -> Election Safety
   - `missing-term-guard` -> Log Matching / Leader Append-Only
   - `unordered-commit` -> Linearizability / State Machine Safety
4. Record the exact output tables (Median Time to Detect in virtual ms & wall-clock ms + reproducible seed) into `docs/memory/HANDOVER.md` and `README.md`.
