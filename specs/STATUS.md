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
| `T14` | V2 Opt-2 | `oracle` | Hydrogen | DONE | 5 sequential models (`Kv` pre-swap `Cas`, `Register`, re-entrant `Lock`, `Counter`, `Queue`) + NDJSON parser + `ddmin` history shrinker (`sample_buggy_lock.jsonl`: `5 -> 2` ops; 70 workspace tests passed) |
| `T15` | V2 Opt-2 | `chaos-cli` | Helium | DONE | `chaos-cli verify` exit codes `0`/`1`/`2` + ASCII timeline + offline HTML report (`sample_valid_kv`: `0`, `sample_buggy_lock`: `1`, `5 -> 2` ops; 73 workspace tests passed) |
| `T16` | V2 Opt-3 | `chaos-proxy` | Hydrogen | DONE | Protocol-agnostic Tokio TCP chaos proxy (`config.rs`, `proxy.rs`, active-stream RST preemption, asymmetric links, blackhole, drop/delay; 6 async/unit tests, 79 workspace tests passed) |
| `T17` | V2 Opt-3 | `chaos-proxy`, `chaos-cli` | Hydrogen | DONE | RAII `ProcessGuard` + `ProcessNemesis` (`SIGKILL`/restart/`Drop`/panic/`SIGINT` reap) + `chaos-cli proxy-test` E2E (`83` workspace tests passed; binary smoke `kills=1, restarts=1, isolations=1`, `ALL_REAPED_OK`) |
| `T18` | V2 Opt-4 | `chaos-wasm` | Hydrogen | DONE | Sans-IO `wasm-bindgen` bridge (`WasmChaosLab`, `wasm32-unknown-unknown` check exit `0`, 5 native unit tests, 88 workspace tests passed) |
| `T19` | V2 Opt-4 | `viewer` | Helium | DONE | Dual-mode WASM Chaos Lab + Universal Inspector (`build_wasm_viewer.sh`, `TraceFile` + JSON/NDJSON `HistoryOp`, browser verified on `figure8.json`, `stale_leader_read.json`, `sample_buggy_lock.jsonl`, `sample_valid_kv.jsonl`, fallback banner; `88` tests passed; `wasm-pack` absent locally) |
| `T20` | V2 Final | `.github`, `README.md` | Hydrogen | DONE | CI + Pages WASM deploy workflows (`YAML_OK`) + tool-positioned `README.md` (`28/28` `T13` lines preserved, `25/25` links OK); `gate_ticket.sh` (`88` passed), `check_determinism.sh` (`00160bd3...`), `wasm32` check & `verify` quickstarts PASS |

## Backend queue

| ID | State | Worker | Pass | Priority | Requires | Card |
|---|---|---|---|---|---|---|
| T21 | DONE | Luna | 0 | P0 | no earlier ticket | [Establish the baseline and ticket rules](tickets/T21.md) |
| T22 | DONE | Sol | 0 | P0 | T21 | [Specify versioned backend boundaries](tickets/T22.md) |
| T23 | DONE | Sol | 0 | P0 | T22 | [Fail closed on unsuccessful proxy sessions](tickets/T23.md) |
| T24 | DONE | Sol | 0 | P0 | T22 | [Separate proof, input failure and exhausted search](tickets/T24.md) |
| T25 | DONE | Sol | 0 | P0 | T24 | [Harden history admission and timestamp bounds](tickets/T25.md) |
| T26 | DONE | Luna | 0 | P0 | T21 | [Repair Log Matching at the first mismatch](tickets/T26.md) |
| T27 | DONE | Sol | 1 | P0 | T25 | [Make both search engines stack-safe](tickets/T27.md) |
