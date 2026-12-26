# chaos-sim Software Factory Constitution

## Mission
Build a dual-runtime, Sans-IO Raft cluster tested by a single-seed Deterministic Simulation Testing (DST) kernel, Jepsen-style linearizability checker, 5-bug mutation suite, and interactive Lamport trace viewer.

## Operating Mode (Optimized for Atomic Tickets)
1. **Work strictly ONE ticket at a time** from `specs/tickets/` (historical T00–T20, backend T21–T68 and Q00–Q07). Never expand scope beyond the active ticket's listed files.
   - Use the [status board](specs/STATUS.md) for ticket state and the selected card for scope and acceptance checks.
   - For backend work follow [the roadmap](specs/BACKEND_ROADMAP.md). A planning or review request never activates a ticket. Use one worker at a time and push each verified ticket to GitHub using the roadmap delivery procedure unless the user explicitly opts out.
   - **Before implementation**, follow the [reuse gate](specs/BACKEND_ROADMAP.md#reuse-gate). Search existing code and tests, inspect candidates and record the reuse decision before any implementation or test edits. Require the staged quality gate before delivery.
2. **Read Memory First (Mandatory):** Before writing any code, ALWAYS read:
   - `docs/memory/WORKAROUNDS_AND_GOTCHAS.md` (so you do not repeat solved bugs)
   - `docs/memory/HANDOVER.md` (last 2 entries for current repo state)
   - `docs/memory/DECISIONS.md` (to respect locked design decisions)
   - `specs/contracts.md` (locked Rust types & JSON schema)
3. **Never Modify Locked Contracts Silently:** Do not change public enums/structs in `specs/contracts.md` unless strictly necessary. If you must, update `specs/contracts.md`, log an ADR in `docs/memory/DECISIONS.md`, and note it in `docs/memory/HANDOVER.md`.
4. **Strict Sans-IO & Determinism:**
   - `crates/raft-core` MUST have zero I/O, zero `tokio`, zero threads, zero wall-clock time.
   - Never use `HashMap`, `HashSet`, `Instant`, `SystemTime`, or `rand::thread_rng` in `raft-core`, `sim-kernel`, or `oracle`. Always use `BTreeMap`, `BTreeSet`, `now_ns: u64`, and `&mut ChaCha8Rng`.
5. **Leave Institutional Memory (Mandatory):** Every ticket MUST update:
   - `docs/memory/DECISIONS.md` — why you chose approach A over B.
   - `docs/memory/WORKAROUNDS_AND_GOTCHAS.md` — every non-trivial compiler error, Raft edge case, or workaround you encountered, plus a 1-line rule for future agents.
   - `docs/memory/HANDOVER.md` — files touched, exact verification output, and notes for the next ticket.
   - `specs/STATUS.md` — mark ticket DONE only after all gates pass.
6. **Zero-Trust Verification:** Never claim a ticket is complete until `./scripts/gate_ticket.sh` exits `0` and you paste its real summary into `docs/memory/HANDOVER.md`. Never use `todo!()`, `unimplemented!()`, or fabricated benchmark numbers.
7. **Two-Strike Stuck Rule:** If you hit the same compiler error or failing test twice without progress, STOP editing blindly and run `/debug-stuck`.
