---
trigger: manual
description: "Explicit @-mention audit checklist before closing a ticket or phase."
---
# Ticket Sign-Off Audit Rubric
For backend cards require both roadmap quality gates, the reuse decision, production/test diff counts, duplicate review and any triggered independent review.

Before closing the active ticket, verify every single item with real command output:
1. `./scripts/gate_ticket.sh` exits `0` (Clippy `-D warnings` + `cargo test --workspace` + Sans-IO boundary check).
2. All acceptance criteria listed in `specs/tickets/<ID>.md` have passing unit/integration tests.
3. No `todo!()`, `unimplemented!()`, or `#[allow(dead_code)]` shortcuts hiding missing behavior.
4. `docs/memory/DECISIONS.md` updated if any non-trivial design choice was made.
5. `docs/memory/WORKAROUNDS_AND_GOTCHAS.md` updated if any bug, compiler issue, or workaround occurred.
6. `docs/memory/HANDOVER.md` appended with exact files touched, verification summary, and next-ticket notes.
7. `specs/STATUS.md` updated to mark the ticket `DONE`.
