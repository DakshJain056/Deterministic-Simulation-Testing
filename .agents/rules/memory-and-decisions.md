---
trigger: always_on
description: "Mandatory institutional memory protocol: agents must read past gotchas/decisions first and document every non-obvious choice, bug workaround, and handover note."
---
# Institutional Memory & Decision Logging Protocol

You are part of a relay team of agents AND collaborating with a human engineer who wants to understand *why* choices were made and *how* bugs were solved.

## Before Editing Any File
1. Read `docs/memory/WORKAROUNDS_AND_GOTCHAS.md` and `docs/memory/DECISIONS.md`.
2. Read the latest entry in `docs/memory/HANDOVER.md`.

## During & After Every Ticket
1. **When you make a design choice or trade-off** (e.g., choosing a specific representation for log indexing, timer invalidation, or linearizability bitsets): append a short `ADR-NNN` entry to `docs/memory/DECISIONS.md` covering Context, Decision, Alternatives Considered, and Consequences.
2. **When you hit a bug, compiler fight, Raft subtlety, or workaround** (anything that took >1 attempt to fix): append a `GOTCHA-NNN` entry to `docs/memory/WORKAROUNDS_AND_GOTCHAS.md` covering Symptom, Root Cause, Fix/Workaround, and a bold **Rule for Future Agents**.
3. **Before finishing your turn**: append a handover block to `docs/memory/HANDOVER.md` with Ticket ID, Files Changed, Key Decisions/Workarounds Added, Exact Gate Command Results, and Next Ticket Hints.

Keep entries crisp and concrete (5–10 lines each). Never overwrite or delete previous entries—append chronologically.
