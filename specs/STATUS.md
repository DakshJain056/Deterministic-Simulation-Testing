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

Follow [the worker roadmap](BACKEND_ROADMAP.md). Only this table tracks backend state. PLANNED is unclaimed. T63 stays CONDITIONAL unless compaction is selected.

| ID | State | Worker | Pass | Priority | Requires | Card |
|---|---|---|---|---|---|---|
| T21 | DONE | Luna | 0 | P0 | no earlier ticket | [Establish the baseline and ticket rules](tickets/T21.md) |
| T22 | DONE | Sol | 0 | P0 | T21 | [Specify versioned backend boundaries](tickets/T22.md) |
| T23 | DONE | Sol | 0 | P0 | T22 | [Fail closed on unsuccessful proxy sessions](tickets/T23.md) |
| T24 | DONE | Sol | 0 | P0 | T22 | [Separate proof, input failure and exhausted search](tickets/T24.md) |
| T25 | DONE | Sol | 0 | P0 | T24 | [Harden history admission and timestamp bounds](tickets/T25.md) |
| T26 | DONE | Luna | 0 | P0 | T21 | [Repair Log Matching at the first mismatch](tickets/T26.md) |
| T27 | DONE | Sol | 1 | P0 | T25 | [Make both search engines stack-safe](tickets/T27.md) |
| Q00 | DONE | Luna | Q | P0 | T27 | [Version the complete worker setup](tickets/Q00.md) |
| T28 | PLANNED | Sol | 1 | P1 | T27, Q00 | [Preserve the independent reference checker](tickets/T28.md) |
| Q01 | PLANNED | Sol | Q | P0 | T28 | [Retain partial verdicts in backend exports](tickets/Q01.md) |
| Q02 | PLANNED | Sol | Q | P0 | T28 | [Share the production search engine](tickets/Q02.md) |
| Q03 | PLANNED | Sol | Q | P1 | Q02 | [Read and validate one history snapshot](tickets/Q03.md) |
| Q04 | PLANNED | Sol | Q | P1 | Q02 | [Bound failure minimization work](tickets/Q04.md) |
| Q05 | PLANNED | Sol | Q | P1 | Q02 | [Measure queue growth and memory accounting](tickets/Q05.md) |
| Q06 | PLANNED | Luna | Q | P1 | Q01, Q02, Q03, Q04, Q05 | [Consolidate repetitive test fixtures](tickets/Q06.md) |
| Q07 | PLANNED | Astra | Q | P0 | Q06 | [Independently review the quality pass](tickets/Q07.md) |
| T29 | PLANNED | Sol | 1 | P1 | T25, Q07 | [Make history formats and semantics explicit](tickets/T29.md) |
| T30 | PLANNED | Sol | 1 | P0 | T28, T29 | [Preserve causal witnesses during history reduction](tickets/T30.md) |
| T31 | PLANNED | Sol | 1 | P0 | T22 | [Enforce the client identity contract](tickets/T31.md) |
| T32 | PLANNED | Sol | 1 | P1 | T31 | [Coalesce overlapping TCP retries](tickets/T32.md) |
| T33 | PLANNED | Sol | 1 | P0 | T32 | [Preserve TCP request identity and one deadline](tickets/T33.md) |
| T34 | PLANNED | Sol | 1 | P1 | T26, T31 | [Check actual state-machine applications](tickets/T34.md) |
| T35 | PLANNED | Sol | 1 | P1 | T34 | [Check Leader Completeness directly](tickets/T35.md) |
| T36 | PLANNED | Sol | 1 | P1 | T34 | [Exercise the ReadIndex barrier adversarially](tickets/T36.md) |
| T37 | PLANNED | Sol | 1 | P1 | T31 | [Bound replication by wire size](tickets/T37.md) |
| T38 | PLANNED | Sol | 2 | P0 | T22 | [Pin portable random sampling](tickets/T38.md) |
| T39 | PLANNED | Sol | 2 | P0 | T38, T24 | [Execute native and WASM golden replays](tickets/T39.md) |
| T40 | PLANNED | Sol | 2 | P1 | T38, T34 | [Hash complete execution evidence](tickets/T40.md) |
| T41 | PLANNED | Sol | 2 | P1 | T38 | [Fence automatic recoveries by crash generation](tickets/T41.md) |
| T42 | PLANNED | Sol | 2 | P1 | T38, T41, T34 | [Split active workload from quiet recovery](tickets/T42.md) |
| T43 | PLANNED | Sol | 2 | P1 | T33, T38 | [Share logical workload transitions](tickets/T43.md) |
| T44 | PLANNED | Sol | 2 | P1 | T43, T41 | [Route client requests and replies through virtual transport](tickets/T44.md) |
| T45 | PLANNED | Sol | 2 | P1 | T40, T42, T44 | [Record accurate RPC, retry and fault lifecycles](tickets/T45.md) |
| T46 | PLANNED | Sol | 2 | P1 | T45, T35, T24 | [Export structured failure and recovery evidence](tickets/T46.md) |
| T47 | PLANNED | Sol | 2 | P1 | T46, T39, T44 | [Unify batch and resumable simulation](tickets/T47.md) |
| T48 | PLANNED | Sol | 3 | P0 | T47, T30 | [Preserve the supplied shrink baseline](tickets/T48.md) |
| T49 | PLANNED | Sol | 3 | P1 | T48 | [Define and verify the shrink predicate](tickets/T49.md) |
| T50 | PLANNED | Sol | 3 | P1 | T35, T36, T41, T47 | [Separate atomic defects from historical scenarios](tickets/T50.md) |
| T51 | PLANNED | Sol | 3 | P1 | T24, T42, T49, T50 | [Make campaign and replay exit statuses enforce expectations](tickets/T51.md) |
| T52 | PLANNED | Sol | 3 | P1 | T51, T43 | [Measure comparable work and recovery](tickets/T52.md) |
| T53 | PLANNED | Sol | 4 | P1 | T23 | [Make proxy startup and shutdown transactional](tickets/T53.md) |
| T54 | PLANNED | Sol | 4 | P1 | T53 | [Give faults explicit ownership and full healing](tickets/T54.md) |
| T55 | PLANNED | Sol | 4 | P1 | T53 | [Implement directed transport policies](tickets/T55.md) |
| T56 | PLANNED | Sol | 4 | P1 | T55 | [Keep relay writes interruptible](tickets/T56.md) |
| T57 | PLANNED | Sol | 4 | P1 | T23, T53 | [Cover cancellation and reaping throughout the session](tickets/T57.md) |
| T58 | PLANNED | Sol | 4 | P1 | T33, T37, T57 | [Prove disk recovery before peer catch-up](tickets/T58.md) |
| T59 | PLANNED | Sol | 4 | P1 | T43, T58, T29 | [Check real client histories and benchmark feasibility](tickets/T59.md) |
| T60 | PLANNED | Sol | 4 | P1 | T54, T56, T57, T59 | [Provide a functional proxy integration example](tickets/T60.md) |
| T61 | PLANNED | Sol | 5 | P2 | T37, T58 | [Bound log copying and persistence cost](tickets/T61.md) |
| T62 | PLANNED | Sol | 5 | P2 | T61, T31 | [Bound deduplication with a retry contract](tickets/T62.md) |
| T63 | CONDITIONAL | Sol | 5 | P2 | T61, T62 | [Recover followers from compacted prefixes](tickets/T63.md) |
| T64 | PLANNED | Sol | 5 | P2 | T21 | [Strengthen mechanical checks](tickets/T64.md) |
| T65 | PLANNED | Sol | 5 | P1 | T28, T39, T46, T51, T60, T64, T52, T62 | [Install repeatable backend regression gates](tickets/T65.md) |
| T66 | PLANNED | Sol | 6 | P1 | T52, T65 | [Produce reproducible campaign artifacts](tickets/T66.md) |
| T67 | PLANNED | Sol | 6 | P1 | T66 | [Requalify the release candidate](tickets/T67.md) |
| T68 | PLANNED | Luna | 6 | P2 | T67 | [Align public claims and backend quickstarts](tickets/T68.md) |
