---
name: work-ticket
description: Executes a single atomic ticket (T00–T13) using a strict Read-Memory -> Plan -> Implement -> Verify -> Document loop optimized for Helium and Hydrogen models.
---
# Skill: /work-ticket

Follow these steps in exact order. Do NOT skip steps or work on multiple tickets at once.

## Step 1: Load Shared Memory & Ticket Scope
Read ONLY these files first (keep context focused):
1. `docs/memory/WORKAROUNDS_AND_GOTCHAS.md`
2. `docs/memory/DECISIONS.md`
3. Last 2 entries of `docs/memory/HANDOVER.md`
4. `specs/contracts.md`
5. The target ticket file `specs/tickets/TXX.md`

## Step 2: Write a Short Plan (Max 15 Lines)
Before editing any code, state:
- The exact 1–3 files you will create/edit.
- Key structs/functions you will implement.
- Exact tests you will add to prove every acceptance criterion in `TXX.md`.
- Any past `GOTCHA` from `WORKAROUNDS_AND_GOTCHAS.md` that applies here.

## Step 3: Implement Cleanly
- Stick strictly to the locked types in `specs/contracts.md`.
- Keep functions small and well-commented on tricky invariants (especially Raft indices, timers, and disk persistence).
- Add focused unit/integration tests directly in the crate.

## Step 4: Run Mechanical Gate
Run `./scripts/gate_ticket.sh` in the terminal.
- If it fails, read the exact compiler/test message and fix root cause.
- If the same error persists after 2 fix attempts, STOP and invoke `/debug-stuck`.

## Step 5: Record Institutional Memory & Handover
1. If you made any design choice or trade-off, append `ADR-NNN` to `docs/memory/DECISIONS.md`.
2. If you encountered ANY tricky bug, borrow-checker fight, Raft edge case, or workaround, append `GOTCHA-NNN` to `docs/memory/WORKAROUNDS_AND_GOTCHAS.md` with a **Rule for Future Agents**.
3. Append a concise handover block to `docs/memory/HANDOVER.md` including the real exit status and test counts from `./scripts/gate_ticket.sh`.
4. Mark the ticket `DONE` in `specs/STATUS.md`.

## Step 6: Auto-Commit & Push to GitHub
Run `./scripts/ship_ticket.sh TXX "<concise summary of what was implemented>"` and confirm `SHIPPED:` appears in output before moving on.
