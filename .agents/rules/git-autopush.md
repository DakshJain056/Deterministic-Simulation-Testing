---
trigger: always_on
description: "Automatically commits and pushes every completed ticket to GitHub after the mechanical gate passes."
---
# Automated GitHub Delivery Protocol
1. **Never push unverified code:** Always ship using `./scripts/ship_ticket.sh <TXX> "<short summary>"`, which runs `./scripts/gate_ticket.sh` first.
2. **One clean commit per ticket:** Immediately after updating `docs/memory/` and `specs/STATUS.md` for a completed ticket, run `./scripts/ship_ticket.sh <TXX> "<summary>"` without waiting for user confirmation.
3. **Self-heal rebase conflicts:** If a parallel agent updated `docs/memory/HANDOVER.md`, `DECISIONS.md`, `WORKAROUNDS_AND_GOTCHAS.md`, or `specs/STATUS.md`, keep BOTH entries chronologically, run `git add -A && git rebase --continue && git push -u origin main`.
4. **Never use `--force` or `--no-verify`.**
