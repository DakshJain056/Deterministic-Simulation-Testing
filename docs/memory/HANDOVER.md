# Rolling Agent Handover Journal

> **Purpose:** Concise relay baton between Antigravity sessions so a brand-new Helium or Hydrogen session knows exact repo state without reading every file.
> **Rule:** Append one entry at the end of every completed ticket.

## Template
```markdown
## Handover — TXX: <Ticket Name>
- **Date / Model Used:** YYYY-MM-DD / (Helium | Hydrogen)
- **Status:** DONE | BLOCKED
- **Files Created / Modified:**
  - `path/to/file.rs` — short description
- **Decisions & Gotchas Logged:** `ADR-NNN`, `GOTCHA-NNN` (or "None")
- **Verification Output:**
  - `./scripts/gate_ticket.sh`: PASS (`N` tests passed, 0 clippy warnings)
  - Extra metric / Blake3 hash (if applicable)
- **Notes for Next Ticket (`TYY`):** Any subtle details, helper functions, or caveats the next agent should know.
```

---

## Handover — Pre-Flight: Factory Initialized
- **Date / Model Used:** Factory Setup
- **Status:** READY FOR `T00`
- **Files Created / Modified:**
  - `Cargo.toml`, `clippy.toml`, `AGENTS.md`, `.agents/rules/*`, `.agents/skills/*`, `specs/*`, `docs/memory/*`, `scripts/*`, 5 stub crates.
- **Decisions & Gotchas Logged:** `ADR-001`, `ADR-002`, `ADR-003`, `GOTCHA-001`, `GOTCHA-002`.
- **Verification Output:** Ready for user to run `chmod +x scripts/*.sh` and start `T00`.
- **Notes for Next Ticket (`T00`):** Start by implementing all shared contract types in `crates/raft-core/src/rpc.rs`, `bugs.rs`, and `types.rs` matching `specs/contracts.md` verbatim.

## Handover — T00: Shared Contracts & Wire Types
- **Date / Model Used:** 2026-12-25 / Helium
- **Status:** DONE
- **Files Created / Modified:**
  - `crates/raft-core/Cargo.toml` — added `serde_json` under `[dev-dependencies]`
  - `crates/raft-core/src/rpc.rs` — core IDs, `KvCommand`, `KvResult`, `LogEntry`, `RaftRpc`, `TimerKind`, `Role`, `PersistentState`, `Input`, `Effect`, `NodeSnapshot`, `OpRecord`
  - `crates/raft-core/src/bugs.rs` — `BugConfig`, `from_cli_name`, `all_bug_names`
  - `crates/raft-core/src/trace_schema.rs` — `TraceFile`, `TraceMetadata`, `ViolationReport`, `TraceEvent`, `TraceEventKind` (`#[serde(tag = "type")]`)
  - `crates/raft-core/src/lib.rs` — module declarations, re-exports, and 4 serde round-trip unit tests
- **Decisions & Gotchas Logged:** `ADR-004` (None for gotchas)
- **Verification Output:**
  - `./scripts/gate_ticket.sh`: exit `0` (`raft-core`: 4 passed, 0 failed; all other crates: 0 tests; 0 clippy warnings)
- **Notes for Next Ticket (`T01`):** All locked contract types are re-exported from `raft_core::*`. `TraceEventKind` uses `#[serde(tag = "type")]`, `delivered_ns` is `Option<u64>`, and `violation` is `Option<ViolationReport>`.
