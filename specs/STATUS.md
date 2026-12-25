# chaos-sim Factory Kanban Board

> Update this table ONLY after `./scripts/gate_ticket.sh` passes and `docs/memory/HANDOVER.md` is updated.

| Ticket | Phase | Crate(s) | Recommended Model | Status | Verification Metric / Notes |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `T00` | Phase 0 | `raft-core` | Helium | DONE | Shared contracts + serde round-trip tests (4 passed, 0 warnings) |
| `T01` | Phase 1 | `sim-kernel` | Helium | DONE | Discrete-event heap + ChaCha8Rng + 50k Ping-Pong Blake3 gate (2 passed) |
| `T02` | Phase 1 | `sim-kernel` | Helium | DONE | Directed asymmetric network + durable/volatile disk (8 tests in `sim-kernel`) |
| `T03` | Phase 2 | `raft-core` | Hydrogen | DONE | Raft state, election, persist-before-reply, Bugs 3 & 4 (11 tests in `raft-core`) |
| `T04` | Phase 2 | `raft-core` | Hydrogen | DONE | Log replication, fast-backtrack, strict commit, Bugs 1, 4 & 5 (15 tests) |
| `T05` | Phase 2 | `raft-core` / `sim-kernel` | Hydrogen | DONE | KV SM + `ReadIndex` + Bug 2 + 10k-op failover gate (17 + 8 + 1 passed) |
| `T06` | Phase 3 | `sim-kernel` | Helium | DONE | 5 profiles + fault masking + heal window + `ClientWorkload` (17 + 10 + 1 passed) |
| `T07` | Phase 4 | `oracle` | Helium | DONE | White-box invariants + `TraceRecorder` + `OracleObserver` (8 + 17 + 10 + 1 passed) |
| `T08` | Phase 4 | `oracle` | Hydrogen | DONE | Per-key Wing & Gong linearizability checker + witness-preserving counterexamples (16 + 17 + 10 + 1 passed) |
| `T09` | Phase 4 | `oracle` | Hydrogen | DONE | Delta-debugging `ddmin` fault minimizer + post-shrink trace truncation (18 + 17 + 10 + 1 passed) |
| `T10` | Phase 5 | `chaos-cli` | Helium | DONE | `rayon` fuzz/replay/shrink/mutation CLI (6 + 18 + 17 + 10 + 1 passed; determinism hash match; `GOTCHA-010` flagged) |
| `T11` | Phase 5 | `real-runtime` | Hydrogen | DONE | Localhost Tokio TCP + `sync_all` runtime; 66.0 ops/sec, 2 SIGKILLs, 196.5 ms avg failover, 148.3x DST baseline ratio (4 tests) |
| `T12` | Phase 5 | `viewer` | Helium | DONE | Zero-build HTML5 Canvas Lamport viewer (node + live browser verified, 0 JS errors; samples pending `T13`) |
| `T13` | Final | All / `README.md` | Hydrogen | DONE | 10k seeds (`0/0/0`), 5/5 mutation table (`run_mutations.sh 500`), shrunk samples verified in viewer, final `README.md` (59 tests passed) |
