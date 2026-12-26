---
name: work-ticket
description: Execute or preview one chaos-sim ticket by ID, or select the next backend ticket from the local queue. Use for Sol and Luna handoffs, resuming one ticket, and checking prerequisites.
---

# Work one ticket

For next, resume, Q00–Q07 or T21–T68, read `specs/BACKEND_ROADMAP.md` from the project root and follow it exactly. Use the board for state and the selected card for scope. Run the roadmap reuse gate before editing code or tests. Inspect existing implementations and callers, state what can be reused, estimate production and test changes separately, and explain any intentional duplication. Check the staged quality report and required independent review before delivery. For completed backend work, stage only ticket changes and run the roadmap delivery procedure through remote SHA verification. A preview or planning request is read-only. Never load the entire backlog into context or start a second ticket.

For an explicitly requested historical T00–T20 task, read `AGENTS.md`, its mandatory memory and contracts, and only the requested card. Respect existing DONE records. Plan the exact file list and regression, run focused checks and `./scripts/gate_ticket.sh`, and record real results per repository rules. Invoke `$debug-stuck` after two repeated failures without progress. Do not ship without explicit authorization.
