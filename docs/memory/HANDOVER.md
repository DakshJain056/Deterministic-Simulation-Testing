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

## Handover — T01: Discrete-Event Kernel & Virtual Clock
- **Date / Model Used:** 2026-12-25 / Helium
- **Status:** DONE
- **Files Created / Modified:**
  - `crates/sim-kernel/src/kernel.rs` — `SimEvent<P>`, `EventQueue<P>`, ordering unit test, and 50,000-event 5-node Ping-Pong Blake3 determinism test
  - `crates/sim-kernel/src/lib.rs` — exported `kernel` module and re-exported `EventQueue`, `SimEvent`
- **Decisions & Gotchas Logged:** `ADR-005`, `GOTCHA-003`
- **Verification Output:**
  - `./scripts/gate_ticket.sh`: exit `0` (`raft-core`: 4 passed, `sim-kernel`: 2 passed, 0 failed; 1 benign `clippy.toml:13` warning on `rand::rng` module in `rand 0.8`, 0 code warnings)
- **Notes for Next Ticket (`T02`):** `EventQueue::rng()` returns `&mut ChaCha8Rng`; use `EventQueue::schedule(delay_ns, payload)` for monotonic `seq_id` and saturating timestamp advancement. `finish_hash()` is non-destructive (`&self`).

## Handover — T02: Virtual Network & Durable/Volatile Virtual Disk
- **Date / Model Used:** 2026-12-25 / Helium
- **Status:** DONE
- **Files Created / Modified:**
  - `crates/sim-kernel/src/network.rs` — `NetworkConfig`, `VirtualNetwork` with directed asymmetric partitions, drop/dup/reorder/blackhole routing, and 3 unit tests
  - `crates/sim-kernel/src/disk.rs` — `VirtualDisk` separating volatile `pending` from `fsync`'d `durable` state, and 3 unit tests
  - `crates/sim-kernel/src/lib.rs` — exported `disk` and `network` modules and re-exported `VirtualDisk`, `NetworkConfig`, `VirtualNetwork`
- **Decisions & Gotchas Logged:** `ADR-006` (None for new gotchas; `GOTCHA-003` benign `clippy.toml:13` warning still applies)
- **Verification Output:**
  - `./scripts/gate_ticket.sh`: exit `0` (`raft-core`: 4 passed, `sim-kernel`: 8 passed, 0 failed; 1 benign `clippy.toml:13` warning on `rand::rng`, 0 code warnings)
- **Notes for Next Ticket (`T03`):** Phase 1 (`sim-kernel` primitives) is complete. `VirtualDisk::persist()` writes only to `pending`, so emitting `Effect::Persist` without `Effect::Fsync` (for `missing_fsync_vote`) will lose `voted_for` on `crash()`. `VirtualNetwork::blocked_links_vec()` yields deterministic sorted links matching `TraceEventKind::PartitionChange`.

## Handover — T03: Raft State, Persistence & Leader Election
- **Date / Model Used:** 2026-12-25 / Hydrogen
- **Status:** DONE
- **Files Created / Modified:**
  - `crates/raft-core/src/state.rs` — 1-based `RaftLog` helpers (`last_log_index`, `last_log_term`, `term_at`, `entry_at`, `truncate_from`, `push`, `slice_from`, `is_log_up_to_date`, `tail`), timing constants, and `SplitMix64`
  - `crates/raft-core/src/node.rs` — `RaftNode` state machine, stale-timer guard (`GOTCHA-001`), leader election, `RequestVote`/step-down, `missing_fsync_vote` (Bug 3), `missing_term_guard` (Bug 4), and 7 unit tests
  - `crates/raft-core/src/lib.rs` — exported `state` and `node` modules and re-exports
- **Decisions & Gotchas Logged:** `ADR-007` (note: avoided Clippy `manual_div_ceil` via `let cluster_size = self.peers.len() + 1; cluster_size / 2 + 1`)
- **Verification Output:**
  - `./scripts/gate_ticket.sh`: exit `0` (`raft-core`: 11 passed, `sim-kernel`: 8 passed, 0 failed; 1 benign `clippy.toml:13` warning, 0 code warnings)
- **Notes for Next Ticket (`T04`):** `RaftNode::handle_append_entries` currently handles term-guard / Bug 4 and heartbeats. Extend it in `node.rs` (or a new `replication.rs` helper) with `prev_log_index`/`prev_log_term` matching, conflict backtracking hints, `unordered_commit` (Bug 5), `figure8` (Bug 1), strict commit advancement, and state-machine entry application hook (completed in `T05`). Preserve `reply_term = rpc_term` when `is_stale_bug` is true (`ADR-007`).

## Handover — T04: Raft Log Replication, Fast-Backtracking & Strict Commit Rule
- **Date / Model Used:** 2026-12-25 / Hydrogen
- **Status:** DONE
- **Files Created / Modified:**
  - `crates/raft-core/src/node.rs` — full `AppendEntries` replication, O(terms) `conflict_term`/`conflict_index` fast-backtracking, non-destructive truncation, strict Figure 8 commit rule, wired Bugs 1 (`figure8`), 4 (`missing_term_guard`), and 5 (`unordered_commit`), plus 4 new unit tests
- **Decisions & Gotchas Logged:** `ADR-008` (None for gotchas)
- **Verification Output:**
  - `./scripts/gate_ticket.sh`: exit `0` (`raft-core`: 15 passed, `sim-kernel`: 8 passed, 0 failed; 1 benign `clippy.toml:13` warning, 0 code warnings)
- **Notes for Next Ticket (`T05`):** `Put`/`Cas` append, replicate, and advance `commit_index`; `apply_kv_command` exists in `node.rs`. In `T05`, add `apply_committed_entries(out)` (returning `KvResult::Ok` / `KvResult::CasResult` to the leader's pending client requests only), implement `ReadIndex` quorum confirmation for `Get` using `AppendEntries.read_round`, wire Bug 2 (`stale_leader_read`), and abort pending client requests/reads with `NotLeader` on `step_down` / role loss.

## Handover — T05: Replicated KV State Machine, ReadIndex & 10k-Op Clean Cluster Test
- **Date / Model Used:** 2026-12-25 / Hydrogen
- **Status:** DONE
- **Files Created / Modified:**
  - `crates/raft-core/src/node.rs` — `apply_committed_entries`, `pending_writes`, watermark `ReadIndex` (`pending_reads` + empty-key `Get` leader no-op), Bug 2 (`stale_leader_read`), `abort_pending_client_requests` on role loss, and 2 new unit tests
  - `crates/sim-kernel/tests/phase2_cluster.rs` — `phase2_10k_ops_and_failover` integration test (10,000 `Put`/`Get`/`CAS` ops, 5-node convergence, leader kill failover + commit recovery `<= 500ms`)
- **Decisions & Gotchas Logged:** `ADR-009`, `GOTCHA-004`
- **Verification Output:**
  - `./scripts/gate_ticket.sh`: exit `0` (`raft-core`: 17 passed, `sim-kernel` unit: 8 passed, `phase2_cluster`: 1 passed in `71.45s`, 0 failed; 1 benign `clippy.toml:13` warning, 0 code warnings)
- **Notes for Next Ticket (`T06`):** Phase 2 (`raft-core`) is complete with all 5 bugs wired (`figure8`, `stale_leader_read`, `missing_fsync_vote`, `missing_term_guard`, `unordered_commit`). Keep per-seed op counts reasonable in debug fuzzing (`GOTCHA-004`) and note that `phase2_cluster.rs` provides a working reference loop wiring `EventQueue` + `VirtualNetwork` + `VirtualDisk` + `RaftNode`.

## Handover — T06: Chaos Nemesis Profiles & Closed-Loop Client Workload
- **Date / Model Used:** 2026-12-25 / Helium
- **Status:** DONE
- **Files Created / Modified:**
  - `crates/sim-kernel/src/chaos.rs` — `ChaosProfile` (`Clean`, `FlakyWan`, `PartitionStorm`, `CrashRecovery`, `Apocalypse`), `ChaosAction`, `ScheduledFault`, and pre-generated `fault_id`-indexed schedules supporting `disabled_faults`
  - `crates/sim-kernel/src/client.rs` — closed-loop `ClientWorkload` over `k0..k3`, `ClientOpEvent`, `NotLeader` redirect with 50 ms backoff and fresh `req_id`, indeterminate timeouts (`complete_ns: None`, `result: None`), and summary formatters
  - `crates/sim-kernel/src/runner.rs` — `SimConfig`, `SimObserver`, `SimOutcome`, `run_simulation` / `run_simulation_with_observer`, `node_epoch` timer fencing, 10s heal-and-converge liveness check, and 2 unit/smoke tests
  - `crates/sim-kernel/src/lib.rs` — exported `chaos`, `client`, and `runner` modules and re-exports
- **Decisions & Gotchas Logged:** `ADR-010`, `GOTCHA-005`
- **Verification Output:**
  - `./scripts/gate_ticket.sh`: exit `0` (`raft-core`: 17 passed, `sim-kernel` unit: 10 passed in `1.22s`, `phase2_cluster`: 1 passed in `80.88s`, 0 failed; 1 benign `clippy.toml:13` warning, 0 code warnings)
- **Notes for Next Ticket (`T07`):** Implement `WhiteBoxOracle` and `TraceRecorder` in `crates/oracle`, hooking them into `sim_kernel::SimObserver` via `run_simulation_with_observer`. `SimOutcome::scheduled_faults` exposes every `fault_id` for `T09`.

## Handover — T07: Continuous White-Box Raft Invariants & Trace Recorder
- **Date / Model Used:** 2026-12-25 / Helium
- **Status:** DONE
- **Files Created / Modified:**
  - `crates/oracle/src/raft_invariants.rs` — `NodeView`, `WhiteBoxOracle` (`ElectionSafety`, `LeaderAppendOnly`, `LogMatching`, `StateMachineSafety` including Bug 5 gap-apply check), and 5 synthetic unit tests
  - `crates/oracle/src/trace.rs` — `TraceRecorder` (rolling `Blake3`, snapshot deduplication + periodic fallback, optional `max_events` cap, `TraceFile` JSON builder), `OracleObserver`, `describe_rpc`, and 3 tests (schema/hash, clean `Apocalypse` dual-replay, `unordered-commit` detection)
  - `crates/oracle/src/lib.rs` — exported `raft_invariants`, `trace`, and public types
- **Decisions & Gotchas Logged:** `ADR-011`, `GOTCHA-006`
- **Verification Output:**
  - `./scripts/gate_ticket.sh`: exit `0` (`oracle`: 8 passed in `1.25s`, `raft-core`: 17 passed, `sim-kernel` unit: 10 passed in `0.94s`, `phase2_cluster`: 1 passed in `68.69s`, 0 failed; 1 benign `clippy.toml:13` warning, 0 code warnings)
- **Notes for Next Ticket (`T08`):** `OracleObserver` plugs directly into `sim_kernel::run_simulation_with_observer`. `T08` owns `crates/oracle/src/linearizability.rs` and should consume `SimOutcome::history` (`OpRecord`s, ignoring `complete_ns: None` writes unless required by reads per `GOTCHA-002`).

## Handover — T12: Zero-Build Interactive Lamport Space-Time Trace Viewer
- **Date / Model Used:** 2026-12-25 / Helium
- **Status:** DONE
- **Files Created / Modified:**
  - `viewer/index.html` — self-contained HTML5 Canvas Lamport Space-Time viewer implementing `specs/contracts.md` Section 4 (file picker + drag-drop, sample dropdown + quick-load buttons for `samples/figure8.json` and `samples/stale_leader_read.json`, honest `Demo Fallback` built-in traces, pan/zoom + minimap + virtual ms ruler, color-coded RPC/ClientOp arrows + dashed crimson `X` drops, coral partition bands + hatched dark-slate crash intervals, Pass-D collision-avoided labels, crimson violation banner + `Jump to Violation`, and right-hand nearest-`NodeStateSnapshot` inspector with `log_tail`, `kv`, and raw JSON)
- **Decisions & Gotchas Logged:** `ADR-012`, `GOTCHA-007`
- **Verification Output:**
  - `./scripts/gate_ticket.sh`: exit `0` (`oracle`: 8 passed in `1.32s`, `raft-core`: 17 passed, `sim-kernel` unit: 10 passed in `0.82s`, `phase2_cluster`: 1 passed in `78.77s`, 0 failed; 1 benign `clippy.toml:13` warning, 0 code warnings)
  - `node --check` on extracted inline JS: exit `0`; Node contract-schema/logic check passed against `specs/contracts.md` sample + both built-in fallback traces + empty clean trace (0 external URLs, 0 `innerHTML` calls).
  - Live browser test via `python3 -m http.server 18765` + browser subagent: zero JS console errors, verified initial Figure 8 view, `Jump to Violation` (`1.0×` → `2.9×`), node pill `N1`, switching to `Built-in: Stale Read Demo` (`Linearizability`), zoom `+`×2 / `Fit`, `Event ▶` stepping (`t = 520.0 ms`, `formatNs(0)` → `0.0 ms`), clean Pass-D label layout, and zero `[object ...]` strings. Only failed HTTP request was the expected `404` on not-yet-exported `samples/figure8.json` (handled gracefully by fallback notice).
- **Notes for Next Ticket (`T08` / `T13`):** `chaos-cli` export (`T10`) is still `TODO`, so real `viewer/samples/figure8.json` and `viewer/samples/stale_leader_read.json` remain to be exported in `T13` (no edits needed in `viewer/index.html` once exported).

## Handover — T08: Per-Key Wing & Gong Linearizability Checker
- **Date / Model Used:** 2026-12-25 / Helium
- **Status:** DONE
- **Files Created / Modified:**
  - `crates/oracle/src/linearizability.rs` — `SingleKeyModel` (aligned to `raft-core` post-swap `CasResult::current`), `LinearizabilityConfig`, `check_linearizability`, `check_linearizability_with_config`, word-packed `Vec<u64>` bitset memoized DFS (`BTreeSet`), strict real-time `min_complete` enforcement, fixed-point `referenced_values` pruning of dead indeterminate writes, causal-witness-preserving greedy counterexample minimization, and 8 unit tests
  - `crates/oracle/src/lib.rs` — exported `linearizability` module and public API re-exports
- **Decisions & Gotchas Logged:** `ADR-013`, `GOTCHA-008`
- **Verification Output:**
  - `./scripts/gate_ticket.sh`: exit `0` (`oracle`: 16 passed in `1.03s`, `raft-core`: 17 passed, `sim-kernel` unit: 10 passed in `0.66s`, `phase2_cluster`: 1 passed in `27.35s`, 0 failed; 1 benign `clippy.toml:13` warning, 0 code warnings)
- **Notes for Next Ticket (`T09`):** `oracle::check_linearizability(&outcome.history)` plugs directly into `T09`'s predicate combining white-box (`OracleObserver`) and black-box linearizability checks over `SimOutcome::scheduled_faults` / `disabled_faults`.

## Handover — T09: Failure-Trace Minimizer (Delta Debugging)
- **Date / Model Used:** 2026-12-25 / Helium
- **Status:** DONE
- **Files Created / Modified:**
  - `crates/oracle/src/shrinker.rs` — `ShrinkConfig`, `ShrinkResult`, `shrink`, `shrink_with_config`, deterministic cached Zeller `ddmin`, `run_with_oracles` (`OracleObserver` + `check_linearizability`), `bug_label`, plus synthetic `ddmin` unit test and real `stale-leader-read` shrink integration test (verified truncation cutoff and replay oracle match)
  - `crates/oracle/src/lib.rs` — exported `shrinker` module and public API re-exports
- **Decisions & Gotchas Logged:** `ADR-014`, `GOTCHA-009`
- **Verification Output:**
  - `./scripts/gate_ticket.sh`: exit `0` (`oracle`: 18 passed in `20.35s`, `raft-core`: 17 passed, `sim-kernel` unit: 10 passed in `0.67s`, `phase2_cluster`: 1 passed in `55.83s`, 0 failed; 1 benign `clippy.toml:13` warning, 0 code warnings)
  - Observed real shrink run (`--nocapture`): `seed=1` (`PartitionStorm`, `stale-leader-read`, `oracle=Linearizability`) shrunk from `3 -> 2` faults, catching `Get(k0) => Value(Some("v16"))` after `Cas(k0: v16->c23)` and subsequent `Put`s up to `v80`.
- **Notes for Next Ticket (`T10`):** Phase 4 (`oracle`) is complete. `chaos-cli` can wire `oracle::run_with_oracles` for `fuzz`/`replay` and `oracle::shrink` for `--shrink`. Tip: if `minimize_conflict` makes `stale-leader-read` shrinking slow on full 30s histories in debug mode (`~19s` on `seed=1`), run `chaos-cli` in `--release` (and optionally add a `skip_minimize` helper during intermediate `ddmin` trials if needed).

## Handover — T10: Parallel Fuzz CLI & 5-Bug Mutation Benchmark Runner
- **Date / Model Used:** 2026-12-25 / Helium
- **Status:** DONE
- **Files Created / Modified:**
  - `crates/chaos-cli/src/main.rs` — `clap` CLI (`fuzz`, `replay`, `benchmark-mutations`), `rayon` thread-pool execution, `WallTimer` (`ADR-001`), `MetricsObserver` (wrapping `OracleObserver` with `with_max_events(0)` and leaderless-gap failover tracking), duration parser, p50/p99 commit latency & cluster-hours/min reporting, `--shrink` / `--export-trace` / `--print-hash-only`, Markdown mutation benchmark table generator, and 6 unit tests
- **Decisions & Gotchas Logged:** `ADR-015`, `GOTCHA-010`
- **Verification Output:**
  - `./scripts/gate_ticket.sh`: exit `0` (`chaos-cli`: 6 passed in `0.51s`, `oracle`: 18 passed in `27.18s`, `raft-core`: 17 passed, `sim-kernel` unit: 10 passed in `1.26s`, `phase2_cluster`: 1 passed in `69.01s`, 0 failed; 1 benign `clippy.toml:13` warning, 0 code warnings)
  - `./scripts/check_determinism.sh`: exit `0` — Run 1 & Run 2 Blake3 (`seed=42`, `apocalypse`, `30s`): `00160bd3cd3e36e04a985c4ca6bbddb8379178160b17c0d420bf3a05c08a3fe9`
  - `./target/release/chaos-cli fuzz --profile clean --seeds 10 --sim-duration 30s --workers 4`: `26546 events/s | 1291.4 completed ops/s (12979/12979) | 0.37 cluster-hours/min | p50=5.4 ms | p99=7.8 ms | 0 violations` (`exit=0`, `10.05s`)
  - `./target/release/chaos-cli fuzz --profile apocalypse --seeds 20 --sim-duration 30s --workers 4`: `104562 events/s | 4298.9 completed ops/s (7598/8144) | 4.24 cluster-hours/min | p50=30.1 ms | p99=206.9 ms | mean failover=932.0 ms (60 failovers) | 0 violations` (`exit=0`, `1.77s`)
  - `./target/release/chaos-cli fuzz --profile apocalypse --seeds 5 --sim-duration 30s --workers 4 --inject-bug unordered-commit`: `safety=5`, `FIRST VIOLATION: seed=0 oracle=StateMachineSafety t=12249.8ms`, `EXIT_CODE=1`
  - `./target/release/chaos-cli replay --seed 1 --profile partition-storm --sim-duration 30s --inject-bug stale-leader-read --shrink --export-trace /tmp/t10_smoke.json`: shrunk `3 -> 2` faults, `Blake3: a71dacd2a3a92417af332ab5538c11e02cb712eeb87b8c497efe8a1ecaad5c03`, exported `1830` events
  - `./target/release/chaos-cli benchmark-mutations --seeds 20` (`apocalypse`, `60s`, `workers=8`, `wall=36.31s`, exit `0`): `figure8` `2/20 (10.0%)` `29150.3 ms` `Linearizability` seed `12`; `stale-leader-read` `13/20 (65.0%)` `5975.4 ms` `Linearizability` seed `1`; `missing-fsync-vote` `2/20 (10.0%)` `29150.3 ms` `Linearizability` seed `12`; `missing-term-guard` `19/20 (95.0%)` `9076.6 ms` `StateMachineSafety` seed `0`; `unordered-commit` `20/20 (100.0%)` `5496.9 ms` `StateMachineSafety (19), LogMatching (1)` seed `0`
- **Notes for Next Ticket (`T11` / `T13`):** Investigate `GOTCHA-010` before `T13`: `seed=12` (`apocalypse`, `60s`, `--inject-bug none`) currently fails `Linearizability` with `op=732 Cas(k2: v711->c732) => CasResult(swapped=false, current=Some("c732"))` (non-idempotent client retry after `NotLeader`), which also masks the true `figure8` and `missing-fsync-vote` rates on 20-seed `60s` runs. Also note `clean` `10s`-per-10-seeds debug/release wall time reflects `GOTCHA-004` (`Effect::Persist` full-log cloning on longer un-crashed logs).

## Handover — T11: Thin Localhost TCP Runtime & DST-vs-TCP Benchmark
- **Date / Model Used:** 2026-12-25 / Helium
- **Status:** DONE
- **Files Created / Modified:**
  - `crates/real-runtime/src/main.rs` — `node` and `bench-cluster` CLI modes, `parse_peers`, length-prefixed JSON `PeerFrame`/`ClientRequestFrame`/`ClientResponseFrame` (16 MiB cap), crash-atomic `FileStore` (`state.json.tmp` → `File::sync_all()` + `rename` + dir `sync_all()`), persistent `try_send` per-peer reconnect writers (`nodelay`), `AbortHandle`-managed timers, `ClusterGuard` (`Drop` cleanup), real leader `SIGKILL` + restart durability verification, and deterministic in-process `RaftNode` virtual-clock DST baseline (4 unit tests)
- **Decisions & Gotchas Logged:** `ADR-015` (none for new gotchas; `GOTCHA-006` respected to avoid staging parallel agent's `crates/chaos-cli/src/main.rs`)
- **Verification Output:**
  - `cargo run --release -p real-runtime -- bench-cluster --duration-secs 10`: exit `0`; 5 OS processes on `127.0.0.1` | 3 closed-loop clients | initial leader `node 2` (`163.1 ms`) | `660` ops (`Put=272, Get=219, CAS=169, indeterminate=0, redirects=17`) in `10.00 s` | `66.0 ops/sec` (`avg=3.78 ms, p50=1.21 ms, p95=5.71 ms, p99=52.26 ms`) | `2 SIGKILLs, 2 restarts` | `avg failover=196.5 ms (max=199.8 ms)` | `disk reload verified=true` | `all nodes converged=true` | DST baseline `668 ops` in `0.0683 s` (`9787 ops/sec`, `148.3x` throughput, `146.5x` real-time) | `OK: zero leftover real-runtime processes`
  - `./scripts/gate_ticket.sh`: exit `0` (`chaos-cli`: 6 passed, `oracle`: 18 passed in `40.18s`, `raft-core`: 17 passed, `real-runtime`: 4 passed in `0.01s`, `sim-kernel` unit: 10 passed in `0.69s`, `phase2_cluster`: 1 passed in `32.75s`, 0 failed; 1 benign `clippy.toml:13` warning, 0 code warnings)
- **Notes for Next Ticket (`T13`):** `real-runtime` is complete and standalone (zero `sim-kernel`/`oracle` deps). Run `cargo run --release -p real-runtime -- bench-cluster --duration-secs 15` if `T13` wants a 15-second table entry alongside full `chaos-cli` (`T10`) benchmarks.

## Handover — T13: Full Verification Suite, Shrunk Sample Traces & Portfolio README
- **Date / Model Used:** 2026-12-25 / Gemini Helium
- **Status:** DONE
- **Files Created / Modified:**
  - `viewer/samples/figure8.json` — shrunk Figure 8 trace (`seed=423`, `apocalypse`, `60s`, faults `24 -> 18`, `StateMachineSafety` at `t=22041.4 ms`, `7,219` events, `9.0 MB`)
  - `viewer/samples/stale_leader_read.json` — shrunk stale read trace (`seed=1`, `partition-storm`, `30s`, faults `3 -> 2`, `Linearizability` at `t=3932.5 ms`, `1,830` events, `1.8 MB`)
  - `README.md` — portfolio README populated from `specs/README_TEMPLATE.md` with 100% real measured tables, live viewer link, reproduction commands, and lessons summary
  - `crates/raft-core/src/node.rs`, `crates/raft-core/src/state.rs` — replay-reconstructed `(client_id, req_id)` write dedup (`GOTCHA-010`), isolated `bugs.figure8` (`leader_noop_index = last_log_index()` without no-op sentinel, `GOTCHA-011`), `RaftLog::version()`, and 2 unit tests
  - `crates/sim-kernel/src/client.rs`, `crates/sim-kernel/src/runner.rs` — stable `req_id` across `NotLeader` retries with separate `timeout_id`, and bug-agnostic `DirtyReboot` power-loss fault when `disk.has_pending()` (`GOTCHA-013`)
  - `crates/oracle/src/linearizability.rs`, `crates/oracle/src/raft_invariants.rs`, `crates/oracle/src/trace.rs` — `minimize_conflict` indeterminate-write prefix cutoff fix (`GOTCHA-012`) + regression test, and `RaftLog::version()` dirty-check skip with `invalidate_node` on crash/restart
  - `docs/memory/DECISIONS.md`, `docs/memory/WORKAROUNDS_AND_GOTCHAS.md`, `specs/STATUS.md` — institutional memory and Kanban closure
- **Decisions & Gotchas Logged:** `ADR-016`, `GOTCHA-010` (resolved), `GOTCHA-011`, `GOTCHA-012`, `GOTCHA-013`
- **Verification Output:**
  - `todo!()` / `unimplemented!()` / `allow(dead_code)` grep audit across `crates/`: `NONE FOUND`
  - `./scripts/gate_ticket.sh`: exit `0` — Sans-IO OK; Clippy `-D warnings` OK (only benign `clippy.toml:13` `rand::rng` warning per `GOTCHA-003`); `59` tests passed, `0` failed (`chaos-cli`: 6, `oracle`: 19 in `4.17s`, `raft-core`: 19 in `0.00s`, `real-runtime`: 4 in `0.01s`, `sim-kernel` unit: 10 in `1.03s`, `phase2_cluster`: 1 in `37.26s`)
  - `./scripts/check_determinism.sh`: exit `0` — Run 1 & Run 2 Blake3 (`seed=42`, `apocalypse`, `30s`): `00160bd3cd3e36e04a985c4ca6bbddb8379178160b17c0d420bf3a05c08a3fe9`
  - `./scripts/run_mutations.sh 500`: exit `0` — clean `apocalypse` `60s` (`500` seeds, `35.90s`): `299035 events/s`, `12.19 cluster-hours/min`, `safety=0 | linearizability=0 | liveness=0`; 5/5 bugs caught (`wall=120.24s`): `figure8` `3/500 (0.6%)` `14023.7 ms` / `28.7 ms` `StateMachineSafety` seed `423`; `stale-leader-read` `291/500 (58.2%)` `22677.5 ms` / `738.8 ms` `Linearizability` seed `1`; `missing-fsync-vote` `6/500 (1.2%)` `40168.4 ms` / `241.4 ms` `StateMachineSafety (5), ElectionSafety (1)` seed `25`; `missing-term-guard` `451/500 (90.2%)` `14648.3 ms` / `42.0 ms` `StateMachineSafety` seed `0`; `unordered-commit` `500/500 (100.0%)` `5194.8 ms` / `9.6 ms` `StateMachineSafety (478), LogMatching (22)` seed `0`
  - 10,000-seed 4-profile clean matrix (`2,500` seeds each, `30s`, `workers=8`, `wall=334.29s`, `6,272,413` completed ops, `26,990` failovers): `flaky-wan` `0/0/0` (`p50/p99=41.8/103.3 ms`, failover `313.7 ms`, `13.60 hr/min`), `partition-storm` `0/0/0` (`17.2/266.6 ms`, `558.9 ms`, `16.59 hr/min`), `crash-recovery` `0/0/0` (`10.4/26.7 ms`, `270.7 ms`, `5.15 hr/min`), `apocalypse` `0/0/0` (`29.9/378.2 ms`, `1073.9 ms`, `34.95 hr/min`, `767,451 events/s`)
  - `cargo run --release -p real-runtime -- bench-cluster --duration-secs 15`: exit `0` — `1006` ops in `15.00 s` (`67.1 ops/sec`, `p50=1.61 ms`, `p99=5.44 ms`, `2` SIGKILLs, `avg failover=183.7 ms`, converged=`true`); in-process DST baseline `1013` ops in `0.1488 s` (`6810 ops/sec`, `101.5x` throughput, `100.8x` real-time)
  - Viewer verification (`http://127.0.0.1:18766/index.html` + `browser` subagent): `samples/figure8.json` and `samples/stale_leader_read.json` both loaded natively (no Demo Fallback badge), `0` console errors/warnings, `0` failed HTTP requests, clean inspector rendering
- **Notes for Next Ticket:** All tickets `T00`–`T13` are complete. Note `clippy.toml:13` (`GOTCHA-003`) remains benign while on `rand 0.8`.

## Handover — T14: Language-Agnostic Sequential Models & History Shrinker
- **Date / Model Used:** 2026-12-25 / Gemini Helium
- **Status:** DONE
- **Files Created / Modified:**
  - `crates/oracle/src/generic_models.rs` — `ModelKind`, `GenericOp`, `GenericResult`, `HistoryOp`, `GenericLinearizabilityResult`, `parse_jsonl_history`, `format_history_op`, 5 sequential models (`Kv` with pre-swap `Cas`, `Register`, re-entrant `Lock`, checked `i64` `Counter`, FIFO `Queue`), per-key `BTreeMap`/`BTreeSet` Wing & Gong verifier with `GOTCHA-002` indeterminate handling & sound pruning, and 9 unit/integration tests
  - `crates/oracle/src/history_shrinker.rs` — `HistoryShrinkResult`, `shrink_history`, `shrink_history_with_config` reusing `shrinker::ddmin` (skips `BudgetExceeded`), plus 2 tests (`sample_buggy_lock.jsonl` shrinks `5 -> 2` ops on `lock:orders`: `[op 7, op 8]`; `sample_valid_kv.jsonl` returns `None`)
  - `crates/oracle/src/lib.rs` — exported `generic_models`, `history_shrinker`, and public re-exports
- **Decisions & Gotchas Logged:** `ADR-017`, `GOTCHA-014`
- **Verification Output:**
  - `./scripts/gate_ticket.sh`: exit `0` — Sans-IO OK; Clippy `-D warnings` OK (only benign `clippy.toml:13` `rand::rng` warning per `GOTCHA-003`); `70` tests passed, `0` failed (`chaos-cli`: 6 in `0.30s`, `oracle`: 30 in `4.05s`, `raft-core`: 19 in `0.00s`, `real-runtime`: 4 in `0.01s`, `sim-kernel` unit: 10 in `0.73s`, `phase2_cluster`: 1 in `32.86s`)
- **Notes for Next Ticket (`T15`):** `oracle` exports `parse_jsonl_history`, `check_generic_linearizability`, `shrink_history`, `format_history_op`, `ModelKind`, `HistoryOp`, `GenericLinearizabilityResult`, and `HistoryShrinkResult`. Remember V2 `Kv` uses pre-swap `CasResult::current` (`ADR-017`/`GOTCHA-014`). Note `ship_ticket.sh` runs `gate_ticket.sh` again, then commits and pushes.

## Handover — T15: `chaos-cli verify` Subcommand & Standalone HTML Report
- **Date / Model Used:** 2026-12-25 / Gemini Helium
- **Status:** DONE
- **Files Created / Modified:**
  - `crates/chaos-cli/src/verify_cmd.rs` — `run_verify` / `execute_verify` (`0` valid, `1` violation, `2` input/parse/model/write error), 40-column `render_ascii_timeline`, offline XSS-safe `render_html_report` (inline CSS, safe DOM builders, `<\/` + `<!--` JSON script escaping), and 3 unit tests covering timelines, escaping, clap parsing, and exit codes
  - `crates/chaos-cli/src/main.rs` — wired `mod verify_cmd;`, `Commands::Verify`, and made `WallTimer` `pub(crate)`
- **Decisions & Gotchas Logged:** `ADR-018`, `GOTCHA-015`
- **Verification Output:**
  - `./scripts/gate_ticket.sh`: exit `0` — Sans-IO OK; Clippy `-D warnings` OK (only benign `clippy.toml:13` `rand::rng` warning per `GOTCHA-003`); `73` tests passed, `0` failed (`chaos-cli`: 9 in `0.30s`, `oracle`: 30 in `3.84s`, `raft-core`: 19 in `0.00s`, `real-runtime`: 4 in `0.01s`, `sim-kernel` unit: 10 in `0.73s`, `phase2_cluster`: 1 in `31.66s`)
  - `./target/debug/chaos-cli verify examples/sample_valid_kv.jsonl --model kv`: `PASS: verified 5 ops across 1 keys in 0.04 ms`, `EXIT=0`
  - `./target/debug/chaos-cli verify examples/sample_buggy_lock.jsonl --model lock --shrink --html /tmp/lock_report.html --json-out /tmp/lock_shrunk.json`: `Shrunk failing history: 5 ops -> 2 ops`, ASCII timeline for `lock:orders` (`op=7` `Acquire(worker-B)` + `op=8` `Acquire(worker-C)`), `9.1K` HTML (`lock:orders` present 8×), `node` inline JS + embedded JSON parse check `OK`, `EXIT=1`
- **Notes for Next Ticket (`T16`):** Option 2 (`T14`–`T15`) is complete and verified end-to-end. `T16` starts Option 3 (`crates/chaos-proxy`). `chaos-cli verify` accepts `kv|register|lock|counter|queue` and exits `0`/`1`/`2` cleanly for `T17` and `T20`.

## Handover — T16: Protocol-Agnostic Localhost TCP Chaos Proxy Crate
- **Date / Model Used:** 2026-12-25 / Gemini Helium
- **Status:** DONE
- **Files Created / Modified:**
  - `Cargo.toml` — added `"crates/chaos-proxy"` workspace member and `toml = "0.8"` workspace dependency
  - `crates/chaos-proxy/Cargo.toml` — crate manifest (`tokio`, `serde`, `toml`, `rand`, `rand_chacha`, `thiserror`)
  - `crates/chaos-proxy/src/config.rs` — `ProxyConfig`, `RunConfig`, `NodeSpec`, `ChaosSpec`, `WorkloadSpec`, `ConfigError`, validation (`from_file`/`from_toml_str`), and 3 unit tests
  - `crates/chaos-proxy/src/proxy.rs` — `FaultState`, `ProxyMesh`, `ProxyError`, single-task bidirectional TCP relay with `watch` policy-epoch preemption, `ChaCha8Rng` drop/delay injection, `SO_LINGER(0)` TCP RST, `register_peer_addr`, `shutdown`/`stop`/`Drop` cleanup, and 3 async integration tests
  - `crates/chaos-proxy/src/lib.rs` — module exports and public re-exports
- **Decisions & Gotchas Logged:** `ADR-019`, `GOTCHA-016`
- **Verification Output:**
  - `./scripts/gate_ticket.sh`: exit `0` — Sans-IO OK; Clippy `-D warnings` OK (only benign `clippy.toml:13` `rand::rng` warning per `GOTCHA-003`); `79` tests passed, `0` failed (`chaos-cli`: 9 in `0.29s`, `chaos-proxy`: 6 in `0.06s`, `oracle`: 30 in `3.46s`, `raft-core`: 19 in `0.00s`, `real-runtime`: 4 in `0.01s`, `sim-kernel` unit: 10 in `0.66s`, `phase2_cluster`: 1 in `22.07s`)
- **Notes for Next Ticket (`T17`):** `ProxyMesh::start(&cfg.nodes, &cfg.chaos, cfg.run.seed)` binds every `proxy_addr` -> `listen_addr` and exposes sync mutators `isolate_node`, `unisolate_node`, `block_link`, `unblock_link`, `set_blackhole`, `heal_all`, and `shutdown` (plus `Drop` and `stop().await`). `T17` adds `ProcessNemesis` with RAII child-process cleanup on `Drop` + `SIGINT` and wires `chaos-cli proxy-test`.

## Handover — T17: Process Nemesis & `chaos-cli proxy-test` End-to-End Harness
- **Date / Model Used:** 2026-12-25 / Gemini Helium
- **Status:** DONE
- **Files Created / Modified:**
  - `crates/chaos-proxy/src/nemesis.rs` — `ProcessGuard` (RAII `Drop` `SIGKILL` + reap, `ManagedChild` PID-reuse guard, per-node + workload log redirection), `ProcessNemesis`, deterministic `generate_nemesis_schedule` (`KillNode`/`RestartNode`/`IsolateNode`/`HealNode`/`BlackholeStart`/`BlackholeEnd`/`BeginHeal`), `run_session` / `run_session_blocking` (`ctrl_c` `SIGINT` cleanup, TCP readiness probe, workload grace window), and 3 unit/integration tests (determinism + heal window, spawn/kill/restart/Drop reap, panic-unwind reap)
  - `crates/chaos-proxy/src/lib.rs` — exported `nemesis` module and public re-exports
  - `crates/chaos-cli/Cargo.toml` — added `chaos-proxy = { path = "../chaos-proxy" }`
  - `crates/chaos-cli/src/verify_cmd.rs` — made `execute_verify` `pub(crate)` for reuse
  - `crates/chaos-cli/src/proxy_cmd.rs` — `run_proxy_test` / `execute_proxy_test` (`0` valid, `1` violation, `2` error, `130` `SIGINT`), plus full Python mock E2E test verifying valid KV (`0`), buggy Lock + HTML report (`1`), and zero lingering PIDs
  - `crates/chaos-cli/src/main.rs` — wired `mod proxy_cmd;` and `Commands::ProxyTest { config }`
- **Decisions & Gotchas Logged:** `ADR-020` (no new gotchas; Clippy and tests passed on first run)
- **Verification Output:**
  - `./scripts/gate_ticket.sh`: exit `0` — Sans-IO OK; Clippy `-D warnings` OK (only benign `clippy.toml:13` `rand::rng` warning per `GOTCHA-003`); `83` tests passed, `0` failed (`chaos-cli`: 10 in `4.09s`, `chaos-proxy`: 9 in `0.06s`, `oracle`: 30 in `4.24s`, `raft-core`: 19 in `0.00s`, `real-runtime`: 4 in `0.02s`, `sim-kernel` unit: 10 in `0.71s`, `phase2_cluster`: 1 in `36.52s`)
  - Binary smoke test (`target/debug/chaos-cli proxy-test --config ...`, `duration=4s`, `crash_interval=2s`, `partition_interval=2s`, `heal_window=1s`): `EXIT: 0`, `kills=1 | restarts=1 | isolations=1 | blackholes=0`, `Workload exit code: 0`, `PASS: verified 1 ops across 1 keys in 0.04 ms`, `SPAWNED_PIDS: [538947, 538955]`, `ALL_REAPED_OK`
- **Notes for Next Ticket (`T18`):** Option 3 (`T16`–`T17`) is complete and verified end-to-end. `T18` begins Option 4 (`crates/chaos-wasm`, Sans-IO `wasm-bindgen` bridge compiling to `wasm32`).

## Handover — T18: Sans-IO WebAssembly Engine Bridge (`crates/chaos-wasm`)
- **Date / Model Used:** 2026-12-25 / Gemini Helium
- **Status:** DONE
- **Files Created / Modified:**
  - `Cargo.toml` — added `"crates/chaos-wasm"` workspace member
  - `crates/chaos-wasm/Cargo.toml` — `cdylib`+`rlib` manifest (`raft-core`, `sim-kernel`, `oracle`, `wasm-bindgen = "0.2"`, `serde_json`, `rand`, and wasm32-scoped `getrandom = { version = "0.2", features = ["js"] }`)
  - `crates/chaos-wasm/src/lib.rs` — `WasmChaosLab` matching `specs/contracts_v2.md` Section 3 (`new`, `try_new`, `run_duration_ms`, `step_ms`, `isolate_leader`, `kill_node`, `restart_node`, `heal_all`, `shrink_and_export`), `InteractiveCluster` built over `sim-kernel`/`oracle` primitives with `Pause` sentinel stepping, `node_epoch` timer fencing, `DirtyReboot`, and 5 native unit tests
- **Decisions & Gotchas Logged:** `ADR-021` (no new gotchas; both `wasm32-unknown-unknown` check and `./scripts/gate_ticket.sh` passed on first run)
- **Verification Output:**
  - `rustup target add wasm32-unknown-unknown && cargo check --target wasm32-unknown-unknown -p chaos-wasm`: exit `0` (`Finished dev profile in 16.85s`, 0 warnings)
  - `./scripts/gate_ticket.sh`: exit `0` — Sans-IO OK; Clippy `-D warnings` OK (only benign `clippy.toml:13` `rand::rng` warning per `GOTCHA-003`); `88` tests passed, `0` failed (`chaos-cli`: 10 in `5.31s`, `chaos-proxy`: 9 in `0.06s`, `chaos-wasm`: 5 in `4.81s`, `oracle`: 30 in `5.12s`, `raft-core`: 19 in `0.00s`, `real-runtime`: 4 in `0.02s`, `sim-kernel` unit: 10 in `0.86s`, `phase2_cluster`: 1 in `52.09s`)
- **Notes for Next Ticket (`T19`):** `chaos-wasm` compiles cleanly for `wasm32-unknown-unknown` and exports `WasmChaosLab` matching `specs/contracts_v2.md` Section 3 verbatim. `run_duration_ms`, `step_ms`, and `shrink_and_export` return compact JSON (`shrink_and_export` returns `{"error":"..."}` when a seed does not fail within `duration_ms`). `T19` can build with `wasm-pack` (or `wasm-bindgen` CLI) into `viewer/pkg` and wire Dual-Mode Live WASM Chaos Lab into `viewer/index.html`.

## Handover — T19: Dual-Mode WASM Chaos Lab & Universal Trace/History Inspector
- **Date / Model Used:** 2026-12-25 / Gemini Helium
- **Status:** DONE
- **Files Created / Modified:**
  - `scripts/build_wasm_viewer.sh` — executable build script checking `wasm-pack`, `crates/chaos-wasm/Cargo.toml`, and `wasm32-unknown-unknown`, then running `wasm-pack build crates/chaos-wasm --target web --out-dir ../../viewer/pkg --release` (prints clear install instructions when `wasm-pack` is absent)
  - `viewer/index.html` — dual-mode self-contained Canvas app adding **Tab 1: Live WASM Chaos Lab** (seed + Randomize, 5 profiles, `none` + 5 Raft bugs, `5s–30s` duration slider, `Run Simulation`, `Step +500ms`, `Isolate Leader`, `Kill Node 0..4` / restart toggle, `Heal All`, `Shrink Failure`, `BigInt` `u64` bindings, `.free()` cleanup, `{"error":"..."}` handling per `ADR-021`, and graceful fallback banner + auto-switch to Tab 2 when `viewer/pkg/chaos_wasm.js` is absent/`file://`) and **Tab 2: Universal Inspector** (auto-detects Raft `TraceFile` JSON, `HistoryOp[]` JSON, and NDJSON `.jsonl`, sub-µs `ns` formatting/ruler ticks, greedy track-packed `By Key`/`By Client` interval bars, indeterminate dashed `?` bars, overlap window highlighting, clickable concurrent-op sidebar, and verbatim built-in fallback copies of `examples/sample_buggy_lock.jsonl` and `examples/sample_valid_kv.jsonl`)
- **Decisions & Gotchas Logged:** `ADR-022`, `GOTCHA-017`
- **Verification Output:**
  - `bash -n scripts/build_wasm_viewer.sh` + execution check (no local `wasm-pack`): printed clear install instructions (`cargo install wasm-pack`, `rustup target add wasm32-unknown-unknown`), `EXIT=1`
  - Node static/logic tests + `node --check`: `0` `innerHTML`/`outerHTML`/`document.write` sinks, `0` external URLs, parsed real `viewer/samples/figure8.json` (`7219` events), `viewer/samples/stale_leader_read.json` (`1830` events), `examples/sample_buggy_lock.jsonl` (`9` ops, `3` keys, `lock`), `examples/sample_valid_kv.jsonl` (`5` ops, `1` indeterminate, `3` overlaps, `kv`), JSON array format, line-numbered NDJSON parse error, sub-µs `formatNs`/`formatRulerTick`, verbatim fallback equality, and all `WasmChaosLab` method names (`JS_SYNTAX_OK`)
  - Live HTTP browser check (`http://127.0.0.1:18769/viewer/index.html` + `browser` subagent, 2 passes): verified `samples/figure8.json` (`StateMachineSafety`), `samples/stale_leader_read.json` (`Linearizability`), `examples/sample_buggy_lock.jsonl` (zero `null`, zero label overlap, `lock:orders` sidebar `#4`–`#8`), `examples/sample_valid_kv.jsonl` (zero backticks, clean `#1`–`#5` labels with zero overlap in `final_step_24.png`), `By Client`/`By Key` toggles, Tab 1 fallback banner + disabled controls + `Switch to Sample Traces`, `0` JS console errors, `0` `[object ...]`, only expected `404` on unbuilt `./pkg/chaos_wasm.js`
  - `./scripts/gate_ticket.sh` (prior to final 2-line `parsed.error`/text polish; re-run by `ship_ticket.sh`): exit `0` — Sans-IO OK; Clippy `-D warnings` OK (only benign `clippy.toml:13` `rand::rng` warning per `GOTCHA-003`); `88` tests passed, `0` failed (`chaos-cli`: 10, `chaos-proxy`: 9, `chaos-wasm`: 5, `oracle`: 30, `raft-core`: 19, `real-runtime`: 4, `sim-kernel` unit: 10, `phase2_cluster`: 1)
  - Note: `wasm-pack` is not installed locally in this environment, so live WASM execution in the browser awaits `T20` CI (`wasm-pack` install) or installing `wasm-pack` locally and running `./scripts/build_wasm_viewer.sh`.
- **Notes for Next Ticket (`T20`):** Install `wasm-pack` in GitHub Actions and run `./scripts/build_wasm_viewer.sh` before publishing `viewer/` to GitHub Pages. `viewer/index.html` checks `parsed.error` on `shrink_and_export` and matches `crates/chaos-wasm/src/lib.rs` (`cc45e11`) verbatim.

## Handover — T20: CI/Pages Automation, Tool Positioning & Final Portfolio README
- **Date / Model Used:** 2026-12-25 / Gemini Helium
- **Status:** DONE
- **Files Created / Modified:**
  - `.github/workflows/ci.yml` — single cached job on `push`/`pull_request` to `main` running `./scripts/gate_ticket.sh`, `./scripts/check_determinism.sh`, `cargo check --target wasm32-unknown-unknown -p chaos-wasm`, and `cargo run --release -p chaos-cli -- verify examples/sample_valid_kv.jsonl --model kv`
  - `.github/workflows/pages.yml` — `build` + `deploy` jobs on `push` to `main` / `workflow_dispatch` installing `wasm-pack` via official installer, running `./scripts/build_wasm_viewer.sh`, checking staged `viewer/` assets (`index.html`, `pkg/chaos_wasm.js`, `pkg/chaos_wasm_bg.wasm`, `samples/*.json`), and deploying `viewer/` directly via `actions/upload-pages-artifact@v3` + `actions/deploy-pages@v4`
  - `README.md` — CI/Pages badges, 3-in-1 developer toolkit lead pitch (`verify`, `proxy-test`, Live WASM Chaos Lab + Raft DST engine), Porcupine/Toxiproxy/Jepsen comparison table, 30-second quickstarts (CLI verify, `chaos.toml` proxy-test, CI snippet, local WASM lab), workspace crate table, preserved 100% of `T13` benchmark tables verbatim (`28/28` lines matched), updated Pages root URL to `https://dakshjain056.github.io/Deterministic-Simulation-Testing/`, and linked `DECISIONS.md` (`ADR-001`–`ADR-023`) + `WORKAROUNDS_AND_GOTCHAS.md` (`GOTCHA-001`–`GOTCHA-017`)
  - `docs/memory/DECISIONS.md`, `docs/memory/HANDOVER.md`, `specs/STATUS.md` — `ADR-023` and final ticket closure
- **Decisions & Gotchas Logged:** `ADR-023` (no new gotchas; `GOTCHA-003` benign `clippy.toml:13` warning, `GOTCHA-006` clean-tree check, and `GOTCHA-014` pre-swap `Cas` note respected)
- **Verification Output:**
  - YAML validation (`python3` `yaml.safe_load`): `YAML_OK` for both `.github/workflows/ci.yml` (`jobs=['verify']`) and `.github/workflows/pages.yml` (`jobs=['build', 'deploy']`); `actionlint` not installed locally
  - Stub audit (`grep -rnE 'todo!\(|unimplemented!\(|allow\(dead_code\)' crates/`): `AUDIT_CLEAN`
  - `README.md` audit: `T13_BENCHMARK_PRESERVED_OK: 28/28 lines matched verbatim`; `LINKS_OK: 25 markdown links checked (0 broken relative links)`
  - `./scripts/gate_ticket.sh`: exit `0` — Sans-IO OK; Clippy `-D warnings` OK (only benign `clippy.toml:13` `rand::rng` warning per `GOTCHA-003`); `88` tests passed, `0` failed (`chaos-cli`: 10 in `4.12s`, `chaos-proxy`: 9 in `0.08s`, `chaos-wasm`: 5 in `5.13s`, `oracle`: 30 in `16.52s`, `raft-core`: 19 in `0.01s`, `real-runtime`: 4 in `0.06s`, `sim-kernel` unit: 10 in `3.06s`, `phase2_cluster`: 1 in `55.08s`)
  - `./scripts/check_determinism.sh`: exit `0` — Run 1 & Run 2 Blake3 (`seed=42`, `apocalypse`, `30s`): `00160bd3cd3e36e04a985c4ca6bbddb8379178160b17c0d420bf3a05c08a3fe9`
  - `cargo check --target wasm32-unknown-unknown -p chaos-wasm`: exit `0` (`0.09s`, 0 warnings)
  - README quickstart smoke test: `chaos-cli verify examples/sample_valid_kv.jsonl --model kv` → `PASS: verified 5 ops across 1 keys in 0.01 ms` (`VALID_EXIT=0`); `chaos-cli verify examples/sample_buggy_lock.jsonl --model lock --shrink --html ... --json-out ...` → `Shrunk failing history: 5 ops -> 2 ops` (`BUGGY_EXIT=1`)
- **Notes for Next Ticket:** All tickets `T00`–`T20` are now `DONE`. Confirm GitHub repository **Settings → Pages → Source** is set to **GitHub Actions** so `.github/workflows/pages.yml` publishes the live WASM Chaos Lab at `https://dakshjain056.github.io/Deterministic-Simulation-Testing/`.

## Handover — T21: Establish the baseline and ticket rules

- **Date:** 2026-12-26
- **Files:** `AGENTS.md`, `specs/STATUS.md` (T21 only), `specs/tickets/T21.md`, `docs/backend/baseline.md`, and this handover, the decisions ledger and the gotchas ledger.
- **Scope:** T21 had no prerequisite. It was the sole ACTIVE ticket. The published board contains the T21 row. Later rows and delivery setup were already present as workspace drafts and are outside this commit.
- **Baseline regression:** Isolated a `git archive` of `56fd0388c6840e4b60a7fd407f4b923b16469f07` with a separate `CARGO_TARGET_DIR`. `cargo test --locked --workspace` exited 0 with 88 passed, 0 failed, 0 ignored. The frozen CLI proxy end-to-end case and both process guard cases passed on a serial rerun with a fresh `TMPDIR`, including teardown after a violating workload and after unwind.
- **Determinism:** `./scripts/check_determinism.sh 42 apocalypse 30s` exited 0 from the frozen checkout. Run 1 and Run 2 both printed `00160bd3cd3e36e04a985c4ca6bbddb8379178160b17c0d420bf3a05c08a3fe9`. The separate clean replay export exited 0 with 8,404 recorded events and kernel digest `2dbf49fbdb6f83331a6e4d86210985621bc3961f7dfcd32cfa438831eedda666`.
- **Fixture and link checks:** Five fixture byte hashes matched the frozen Git revision. Both ADR-015 links resolved to their original T10 and T11 headings. From the frozen release CLI, six mutation replays reported the expected violation and five distinct controls reported PASS. All replays exited 0. `verify examples/sample_valid_kv.jsonl --model kv` exited 0 and `verify examples/sample_buggy_lock.jsonl --model lock` exited 1 with a proven lock-history violation. The input matrix and times are in the baseline record.
- **Mechanical gate:** `RUST_TEST_THREADS=1 CARGO_BUILD_JOBS=2 TMPDIR=<fresh-directory> ./scripts/gate_ticket.sh` exited 0. Output included `OK: raft-core is strictly Sans-IO.` and `PASS: All mechanical gates succeeded!` All 88 tests passed (CLI 10, proxy 9, WASM crate native 5, oracle 30, Raft core 19, real runtime 4, simulation kernel 10, integration 1). Clippy emitted the existing `clippy.toml:13` `rand::rng` configuration warning.
- **Evidence:** [Baseline record](../backend/baseline.md). Full local logs, replay inputs and output, and exit files are in the Git directory under `ticket-evidence/T21/`, including `baseline-assertions.log`, `scope-links-fixtures.log`, and `worktree-gate.log`.
- **Open items:** The original WASM and audit artifacts listed in the baseline record were unavailable. WASM parity, broader campaigns, and release qualification remain open. T22 is next for versioned backend boundaries.

## Handover — T22: Specify versioned backend boundaries

- **Date:** 2026-12-26
- **Files:** `specs/backend_versions.md`, `specs/contracts.md`, `specs/contracts_v2.md`, `specs/architecture.md`, the T22 card and board row, and the three memory ledgers. ADR-025 defines the version split. GOTCHA-020 records an isolated Cargo target workaround.
- **Regression:** Using the frozen T21 release CLI, `replay --seed 1 --profile partition-storm --sim-duration 30s --inject-bug stale-leader-read` exited 0 and printed `Violation: oracle=Linearizability t=3932.5ms`. Versioned replay treats a conclusive violation according to the declared expectation. `verify examples/sample_valid_kv.jsonl --model kv` exited 0 with five verified operations.
- **Compatibility review:** Reviewed all six surfaces in the matrix. Python assertions checked cross-links, the five version fields and six exit codes, both unchanged legacy contract prefixes, and byte-exact equality to `56fd038` for two TraceFile samples and two NDJSON histories. Both traces had recorded violations (7,219 and 1,830 events). Both histories used the legacy unversioned V2 record shape (5 and 9 operations). `git diff --check` passed.
- **Mechanical gate:** The initial serial `./scripts/gate_ticket.sh` exited 101 due to a deleted snapshot path in a cached test binary. The rerun with `RUST_TEST_THREADS=1 CARGO_BUILD_JOBS=2 TMPDIR=<fresh-directory> CARGO_TARGET_DIR=<fresh-directory> ./scripts/gate_ticket.sh` exited 0. Output included `OK: raft-core is strictly Sans-IO.` and `PASS: All mechanical gates succeeded!` All 88 tests passed with zero failures and zero ignored (CLI 10, proxy 9, WASM crate native 5, oracle 30, Raft core 19, real runtime 4, simulation kernel 10, integration 1). The existing Clippy configuration warning for `rand::rng` remained. Existing process tests ran serially, including the proxy fixture's ephemeral ports and teardown checks.
- **Evidence:** Local Git directory `ticket-evidence/T22/` contains `legacy-replay.log`, `legacy-verify.log`, `legacy-fixtures.log`, `compatibility-review.log`, both mechanical gate logs and their captured exits.
- **Open items:** No runtime producer changed. Versioned-reader fixture tests, executed native/WASM parity, and structured live recovery evidence still belong to the owner tickets. T23 is next for failed proxy-session verdicts. Pass 0 remains open through T26.

## Handover — T23: Fail closed on unsuccessful proxy sessions

- **Date:** 2026-12-26
- **Files:** `crates/chaos-proxy/src/config.rs`, `crates/chaos-proxy/src/nemesis.rs`, `crates/chaos-cli/src/proxy_cmd.rs`, `specs/STATUS.md` (T23 row only), `specs/tickets/T23.md`, `docs/memory/DECISIONS.md`, `docs/memory/WORKAROUNDS_AND_GOTCHAS.md`, and this handover.
- **Decisions & Gotchas Logged:** `ADR-026`, `GOTCHA-021`.
- **Regression (pre-fix):** Reproducing against the existing `target/debug/chaos-cli` binary returned `EXIT=0` for all six cases: `three_failing_nodes`, `stale_valid_file`, `empty_file`, `valid_prefix_exit_7`, `signaled_workload`, and `startup_timeout` (`.git/ticket-evidence/T23/repro.log`).
- **Changes:** Added `RunMode` (`verify` default requiring `[workload]`; explicit `infra-only` forbidding `[workload]`), `startup_timeout_ms` (default `1500` ms), atomic `0o700` per-run directory with fresh `ops.jsonl`, `CHAOS_OPS_LOG` and `resolve_workload_args` forwarding (`{ops_log}` and exact/`=`-suffix matches for `run.ops_log`), mandatory TCP startup readiness and exit checks for all modes, single latched terminal workload `ExitStatus` collection in `ProcessGuard`, unconditional `nemesis.kill_all()` + `proxy.stop().await` before returning or validating artifacts, symlink/hardlink/empty rejection in `chaos-proxy`, 0-op/0-completed-op rejection in `proxy_cmd`, and exit code mapping (`0` valid or explicit `INFRASTRUCTURE-ONLY`, `1` violation, `2` invalid config/parse/missing workload in `verify`, `4` infrastructure failure, `130` `SIGINT`).
- **Focused checks & gate results:**
  - `cargo test --locked -p chaos-proxy`: exit `0` (`13` passed, `0` failed, `0.09s`).
  - `cargo test --locked -p chaos-cli -- --nocapture`: exit `0` (`11` passed, `0` failed, `21.17s`) confirming exact failure messages for missing workload (`2`), `INFRASTRUCTURE-ONLY` (`0`), three failing nodes in both modes (`4`), 250 ms startup timeout (`4`), stale no-op / wrong hardcoded path (`4`), 0-byte / whitespace / indeterminate-only / symlink (`4`), fresh valid prefix + exit `7` (`4`), `SIGTERM` (`4`), hung workload past 5 s grace window (`4`), fresh valid runs via `{ops_log}` and rewritten `run.ops_log` (`0`), fresh Lock violation + HTML report (`1`), and reaping of all tracked direct child PIDs.
  - `./scripts/gate_ticket.sh` (initial pass 1 exit `101` due to `std::time::Instant` in test helper; pass 2 exit `101` due to `/tmp` tmpfs quota; pass 3 with `WT_TARGET`/`WT_TMP` under `.git/ticket-evidence/T23/`): exit `0` — `OK: raft-core is strictly Sans-IO.`, Clippy `-D warnings` OK (only benign `clippy.toml:13` `rand::rng` warning per `GOTCHA-003`), `PASS: All mechanical gates succeeded!`, `93` tests passed, `0` failed, `0` ignored (`chaos-cli`: 11 in `21.25s`, `chaos-proxy`: 13 in `0.09s`, `chaos-wasm`: 5 in `4.94s`, `oracle`: 30 in `4.34s`, `raft-core`: 19 in `0.00s`, `real-runtime`: 4 in `0.02s`, `sim-kernel` unit: 10 in `1.20s`, `phase2_cluster`: 1 in `35.90s`).
  - Binary smoke check `chaos-cli proxy-test --config examples/chaos.toml`: exit `2` (`run.mode = "verify" requires a [workload] section (or set run.mode = "infra-only" for an explicit infrastructure-only run)`).
  - `git diff --check crates/ specs/STATUS.md`: `DIFF_CHECK_OK`.
  - Determinism check & WASM parity: not required by roadmap (`raft-core`, `sim-kernel`, `oracle`, and recorder untouched).
- **Evidence:** Local Git directory `.git/ticket-evidence/T23/` (`repro.log`, `test-chaos-proxy.log`, `test-chaos-cli.log`, `test-chaos-cli-pass2.log`, `worktree-gate.log`, `worktree-gate-pass2.log`, `worktree-gate-pass3.log`, `worktree-gate-pass3.exit`, `smoke-examples-chaos.log`).
- **Remaining uncertainty / open items:** `examples/chaos.toml` omits `[workload]` and `run.mode`, so it now exits `2` (`T68` aligns docs/examples). Full transactional proxy startup/shutdown, listener cleanup verification, and session/evidence manifests remain with `T53`–`T57` and `T46`. Next ticket: `T24` (`Separate proof, input failure and exhausted search`). Pass 0 remains open through `T26`.

## Handover — T24: Separate proof, input failure and exhausted search

- **Date:** 2026-12-26
- **Files:** `crates/oracle/src/linearizability.rs`, `crates/oracle/src/generic_models.rs`, `crates/oracle/src/lib.rs`, `crates/oracle/src/shrinker.rs`, `crates/oracle/src/history_shrinker.rs`, `crates/chaos-cli/src/main.rs`, `crates/chaos-cli/src/verify_cmd.rs`, `crates/chaos-cli/src/proxy_cmd.rs`, `crates/chaos-wasm/src/lib.rs`, `specs/STATUS.md` (T24 row only), `docs/memory/DECISIONS.md`, `docs/memory/WORKAROUNDS_AND_GOTCHAS.md`, and this handover.
- **Decisions & Gotchas Logged:** `ADR-027`, `GOTCHA-022`.
- **Regression (pre-fix):** Against the existing `target/debug/chaos-cli` binary, `reversed_interval --shrink` exited `1` and shrank (`1 ops -> 1 ops`), `unsupported_op` exited `1`, `missing_result` exited `1`, and `viol_key_a_plus_reversed_key_b` exited `1` on key `a` without validating key `b` (`.git/ticket-evidence/T24/repro.log`).
- **Changes:** Added typed outcomes (`CheckCoverage`, `PartitionCheckOutcome`, `KeyCheckSummary`, `InvalidHistoryError`, `InconclusiveSearch`, `LinearizabilityOutcome`, `InvalidGenericHistory`, `GenericLinearizabilityResult::{Violation, Invalid, Inconclusive}`, `RunOracleOutcome`, `ShrinkError`). Validated the entire input across all keys before adjudication (`validate_history`, `validate_generic_history`, also run in `proxy_cmd` prior to the 0-completed-op check). Evaluated every key partition without short-circuiting so a proven witness is preserved with `coverage = partial` and `inconclusive_keys` when another partition exhausts its budget. Removed `.max(1)` in `generic_models`, restricted shrinking strictly to conclusive `NotLinearizable` / `Violation` outcomes, prevented `InvalidHistory` and `Inconclusive` from incrementing mutation kills, mapped `Invalid` -> `2` and `Inconclusive` -> `3` across `verify`/`proxy-test`/`fuzz`/`replay`, and emitted structured `{"outcome":"invalid_input"|"inconclusive","error":"..."}` JSON from `chaos-wasm` while preserving all locked `contracts.md` and `WasmChaosLab` `wasm_bindgen` signatures.
- **Exact verification commands & results:**
  - Focused initial pass: `oracle` 33/34 and `chaos-wasm` 5/6 failed only on the new `2s` clean batch tests (`GOTCHA-022`); `chaos-cli` passed 12/12 (with 1 unused-field warning on `inconclusive_keys`, subsequently printed on partial-coverage `FIRST VIOLATION`).
  - Re-run after `12s` test duration fix: `RUST_TEST_THREADS=1 cargo test --locked -p oracle` exit `0` (`34` passed), `RUST_TEST_THREADS=1 cargo test --locked -p chaos-wasm` exit `0` (`6` passed), `cargo check --locked --target wasm32-unknown-unknown -p chaos-wasm` exit `0` (`0` warnings).
  - `RUST_TEST_THREADS=1 CARGO_BUILD_JOBS=2 ./scripts/gate_ticket.sh`: exit `0` — `OK: raft-core is strictly Sans-IO.`, Clippy `-D warnings` OK (only benign `clippy.toml:13` `rand::rng` warning per `GOTCHA-003`), `PASS: All mechanical gates succeeded!`, `99` tests passed, `0` failed, `0` ignored (`chaos-cli`: 12 in `23.52s`, `chaos-proxy`: 13 in `0.08s`, `chaos-wasm`: 6 in `5.16s`, `oracle`: 34 in `4.54s`, `raft-core`: 19 in `0.01s`, `real-runtime`: 4 in `0.02s`, `sim-kernel` unit: 10 in `1.24s`, `phase2_cluster`: 1 in `31.52s`).
  - `./scripts/check_determinism.sh 42 apocalypse 30s`: exit `0` — Run 1 & Run 2 Blake3: `00160bd3cd3e36e04a985c4ca6bbddb8379178160b17c0d420bf3a05c08a3fe9`.
  - Post-fix CLI smoke check (`.git/ticket-evidence/T24/smoke-post-fix.log`): `reversed_interval --shrink` exit `2` (no shrink), `unsupported_op` exit `2`, `missing_result` exit `2`, `viol_key_a_plus_reversed_key_b` exit `2` (key `b` caught upfront), `sample_valid_kv` exit `0` (`coverage=complete`), `sample_buggy_lock --shrink` exit `1` (`coverage=complete`, `5 ops -> 2 ops`).
  - `git diff --check crates/ specs/STATUS.md`: `DIFF_CHECK_OK`.
  - Release `--locked` oracle check & executed WASM parity: not required yet (`T27` covers search/stack limits, `T39` introduces executed WASM parity).
- **Evidence:** Local Git directory `.git/ticket-evidence/T24/` (`repro.log`, `test-oracle.log`, `test-chaos-wasm.log`, `test-chaos-cli.log`, `test-oracle-pass2.log`, `test-chaos-wasm-pass2.log`, `check-wasm32.log`, `worktree-gate.log`, `worktree-gate.exit`, `determinism.log`, `determinism.exit`, `build-cli.log`, `smoke-post-fix.log`).
- **Remaining uncertainty / open items:** `(None, Some(_))` timestamp/result mismatches, result-variant mismatches, overflow/span validation, and malformed line numbers in struct validation belong to `T25`. `replay` retains legacy exit `0` on `Pass`/`Violation` until `T51`. Next ticket: `T25` (`Harden history admission and timestamp bounds`). Pass 0 remains open through `T26`.

## Handover — T25: Harden history admission and timestamp bounds

- **Date:** 2026-12-26
- **Files:** `crates/oracle/src/linearizability.rs`, `crates/oracle/src/generic_models.rs`, `crates/chaos-cli/src/verify_cmd.rs`, `specs/contracts_v2.md`, `specs/STATUS.md` (T25 row only), `specs/tickets/T25.md`, `docs/memory/DECISIONS.md`, `docs/memory/WORKAROUNDS_AND_GOTCHAS.md`, and this handover.
- **Decisions & Gotchas Logged:** `ADR-028`, `GOTCHA-023`.
- **Regression (pre-fix):** Against `target/debug/chaos-cli` (`.git/ticket-evidence/T25/repro.log`), `impossible_read_u64max` exited `0` (`PASS`), `null_completion_with_result` exited `0` (`PASS`), `wrong_result_variant` exited `1` (`FAIL`), `duplicate_op_id` exited `0` (`PASS`), `empty_input` and `whitespace_input` exited `0` (`PASS`), `reversed_line4` exited `2` without `line=4`, and `contracts_v2_lock_example` failed JSON parse with `missing field 'owner'` (and `Acquired` instead of `Bool`).
- **Changes:** Replaced `min_complete = u64::MAX` sentinels with `Option<u64>` and sorted by `(complete_ns.is_none(), complete_ns.unwrap_or(0), invoke_ns, op_id)` in `linearizability.rs`, `generic_models.rs`, and `verify_cmd.rs` (plus `aIndet`/`bIndet` comparator in the HTML report JS). Hardened `validate_history` (V1 `op.key == cmd_key(&op.cmd)`, duplicate `op_id`, `(None, Some(_))`, `(Some(_), None)`, `complete_ns < invoke_ns`, result-variant matching allowing completed `NotLeader`/`Error`) and `validate_generic_history` (duplicate `op_id` with prior line number, `(None, Some(_))`, `(Some(_), None)`, `complete_ns < invoke_ns`, exhaustive `(model, op, result)` matching). Added `parse_jsonl_history_with_lines` and `validate_generic_history_with_lines`, kept library empty slices vacuously valid (`ADR-028`/`GOTCHA-023`), rejected empty/whitespace files in `chaos-cli verify` with exit `2` while preserving legal indeterminate-only mutations, and fixed `specs/contracts_v2.md` lines 12–13 with `owner` and `Bool`.
- **Exact verification commands & results:**
  - `RUST_TEST_THREADS=1 cargo test --locked -p oracle`: exit `0` (`41` passed, `0` failed, `4.44s`).
  - `RUST_TEST_THREADS=1 cargo test --locked -p chaos-cli`: exit `0` (`13` passed, `0` failed, `23.58s`).
  - Post-fix `target/debug/chaos-cli verify` smoke suite (`.git/ticket-evidence/T25/smoke-post-fix.log`): `impossible_read_t2` exit `1`, `impossible_read_u64max` exit `1` (`timestamp=18446744073709551615`), `null_completion_with_result` exit `2` (`line=1`), `completed_without_result` exit `2` (`line=1`), `wrong_result_variant` exit `2` (`line=1`), `duplicate_op_id` exit `2` (`line=2`, `already seen at line 1`), `empty_input` exit `2`, `whitespace_input` exit `2`, `indeterminate_only` exit `0`, `reversed_line4` exit `2` (`line=4`), `contracts_v2_lock_example` exit `0`.
  - `TMPDIR="$(pwd)/.git/ticket-evidence/T25/tmp" RUST_TEST_THREADS=1 CARGO_BUILD_JOBS=2 ./scripts/gate_ticket.sh`: exit `0` — `OK: raft-core is strictly Sans-IO.`, Clippy `-D warnings` OK (only benign `clippy.toml:13` `rand::rng` warning per `GOTCHA-003`), `PASS: All mechanical gates succeeded!`, `107` passed, `0` failed, `0` ignored (`chaos-cli`: 13 in `23.47s`, `chaos-proxy`: 13 in `0.09s`, `chaos-wasm`: 6 in `5.16s`, `oracle`: 41 in `4.41s`, `raft-core`: 19 in `0.01s`, `real-runtime`: 4 in `0.02s`, `sim-kernel` unit: 10 in `1.20s`, `phase2_cluster`: 1 in `31.36s`).
  - `./scripts/check_determinism.sh 42 apocalypse 30s`: exit `0` — Run 1 & Run 2 Blake3: `00160bd3cd3e36e04a985c4ca6bbddb8379178160b17c0d420bf3a05c08a3fe9`.
  - `git diff --check crates/ specs/contracts_v2.md specs/STATUS.md`: `DIFF_CHECK_OK`.
  - Release `--locked` oracle check & executed WASM parity: not required yet (`T27` covers search/stack limits, `T39` introduces executed WASM parity).
- **Evidence:** Local Git directory `.git/ticket-evidence/T25/` (`repro.log`, `test-oracle.log`, `test-chaos-cli.log`, `build-cli.log`, `smoke-post-fix.log`, `worktree-gate.log`, `worktree-gate.exit`, `determinism.log`, `determinism.exit`).
- **Remaining uncertainty / open items:** HTML report inline JS uses IEEE 754 `Number` for `invoke_ns`/`complete_ns`, so display precision for timestamps near `u64::MAX` is rounded in the HTML bar layout (the Rust verifier, JSON output, and ASCII timeline are exact `u64`); `T29` owns explicit history formats/stringified 64-bit IDs/times. Note `proxy_cmd.rs` still calls `validate_generic_history` (without line numbers) and keeps exit `4` on empty sessions. Next ticket: `T26` (`Repair Log Matching at the first mismatch`, suggested model Luna), which completes Pass 0.

## Handover — T26: Repair Log Matching at the first mismatch

- **Date:** 2026-12-26 (note: board recommends Luna; executed on Gemini Helium)
- **Files:** `crates/oracle/src/raft_invariants.rs`, `specs/STATUS.md` (T26 row only), `docs/memory/DECISIONS.md`, `docs/memory/WORKAROUNDS_AND_GOTCHAS.md`, and this handover (`specs/tickets/T26.md` newly tracked unchanged on delivery).
- **Decisions & Gotchas Logged:** `ADR-029`, `GOTCHA-024`.
- **Regression (pre-fix):** `RUST_TEST_THREADS=1 cargo test --locked -p oracle raft_invariants` exited `101` (`.git/ticket-evidence/T26/repro.log`): `7 passed; 5 failed`, failing on one-entry `(index=1, term=1)` command mismatch before apply, non-`cmd` (`req_id`/`client_id`) mismatch, tail mismatch (views & cached live `check_step`), equal-term mismatch before different-term suffixes, and conflicting restart with `version == 0` (because `check_log_matching_pair` started at `mismatch_pos + 1`).
- **Changes:** Changed `WhiteBoxOracle::check_log_matching_pair` to iterate `mismatch_pos..shared_len` inclusive, require both `index` and `term` equality (`a.log[pos].index == b.log[pos].index && a.log[pos].term == b.log[pos].term`), preserve full `LogEntry` equality (`cmd`, `req_id`, `client_id`), format direct-conflict (`pos == mismatch_pos`) vs later-shared-term (`pos > mismatch_pos`) diagnostics with `req`/`client`/`cmd`, defensively call `self.invalidate_node(node.id)` inside `check_step` when `crashed.contains(&node.id)`, updated `log_matching_catches_divergent_prefix_under_shared_term` to use distinct terms (`1` vs `2`) at index 1 and shared term `3` at index 2, and added 7 regression tests covering all T26 gate cases plus legitimate different-term suffixes/prefixes and unequal-index entries.
- **Exact verification commands & results:**
  - `TMPDIR="$(pwd)/.git/ticket-evidence/T26/tmp" RUST_TEST_THREADS=1 cargo test --locked -p oracle`: exit `0` (`48` passed, `0` failed, `0` ignored, `4.08s`).
  - `TMPDIR="$(pwd)/.git/ticket-evidence/T26/tmp" RUST_TEST_THREADS=1 CARGO_BUILD_JOBS=2 ./scripts/gate_ticket.sh`: exit `0` — `OK: raft-core is strictly Sans-IO.`, Clippy `-D warnings` OK (only benign `clippy.toml:13` `rand::rng` warning per `GOTCHA-003`), `PASS: All mechanical gates succeeded!`, `114` passed, `0` failed, `0` ignored (`chaos-cli`: 13 in `23.17s`, `chaos-proxy`: 13 in `0.09s`, `chaos-wasm`: 6 in `4.80s`, `oracle`: 48 in `4.08s`, `raft-core`: 19 in `0.01s`, `real-runtime`: 4 in `0.02s`, `sim-kernel` unit: 10 in `1.12s`, `phase2_cluster`: 1 in `22.29s`).
  - `TMPDIR="$(pwd)/.git/ticket-evidence/T26/tmp" ./scripts/check_determinism.sh 42 apocalypse 30s`: exit `0` — Run 1 & Run 2 Blake3: `00160bd3cd3e36e04a985c4ca6bbddb8379178160b17c0d420bf3a05c08a3fe9`.
- **Evidence:** Local Git directory `.git/ticket-evidence/T26/` (`repro.log`, `repro.exit`, `test-oracle.log`, `test-oracle.exit`, `worktree-gate.log`, `worktree-gate.exit`, `determinism.log`, `determinism.exit`).
- **Remaining uncertainty / open items:** Pass 0 (`T21`–`T26`) is now complete. `check_determinism.sh` covers only the CLI trace digest until `T40`, and executed WASM parity awaits `T39`. Next ticket: `T27` (`Make both search engines stack-safe`, Pass 1, suggested model Sol).

## Handover — T27: Make both search engines stack-safe

- **Date:** 2026-12-26
- **Files:** `crates/oracle/src/linearizability.rs`, `crates/oracle/src/generic_models.rs`, `crates/oracle/src/lib.rs`, `specs/STATUS.md` (T27 row only), `docs/memory/DECISIONS.md`, `docs/memory/WORKAROUNDS_AND_GOTCHAS.md`, and this handover (`specs/tickets/T27.md` newly tracked unchanged on delivery).
- **Decisions & Gotchas Logged:** `ADR-030`, `GOTCHA-025`.
- **Regression (pre-fix):** Standalone release binary against pre-fix `oracle` (`.git/ticket-evidence/T27/repro_{v1,v2}_{20000,100000}.log`): `v1 20000` exited `0` (fit 8 MiB main stack), `v1 100000` exited `134` (`stack overflow`), `v2 20000` exited `134` (`stack overflow`), `v2 100000` exited `134` (`stack overflow`).
- **Changes:** Replaced recursive `dfs` in both `linearizability.rs` and `generic_models.rs` with Phase 1 iterative forced-prefix peeling over `invoke_order` (charging `expanded += 1` to preserve `max_nodes: 1`/`2` inconclusive contracts, compacting past `root_complete` before allocating `mask`/`visited`/`stack`), plus Phase 2 explicit heap `SearchFrame` DFS with in-branch forced-prefix peeling, LIFO `undo_bits` rollback (`debug_assert!` empty/`0` on exit), `trim_trailing_zeros` canonical `visited` keys, fixed architecture-independent byte accounting (`DEFAULT_MAX_MEMORY_BYTES = 64 * 1024 * 1024`, zero wall-clock checks), and immediate return on `BudgetExceeded` (`GOTCHA-025`). Kept `LinearizabilityConfig` untouched and exported `SearchLimits`, `DEFAULT_MAX_MEMORY_BYTES`, `check_linearizability_with_limits`, and `check_generic_linearizability_with_limits` from `crates/oracle/src/lib.rs`. Added 5 tests per engine (`20k`/`100k` sequential + sandwiched prefix/block/suffix, `63`/`64`/`65`/`129` word-boundary valid+invalid histories, branch rollback with multi-op `undo_bits` and `Queue`, unresolved writes/`Cas`/`Delete` crossing splits, and hostile overlap returning `Inconclusive` under state/memory/deep/zero caps).
- **Release elapsed time & peak RSS (`.git/ticket-evidence/T27/bench.log`, `os.wait4` `ru_maxrss`):**
  - `v1 20000`: `exit=0`, `8.992 ms`, `maxrss=16,232 KiB` (`Valid`)
  - `v1 100000`: `exit=0`, `47.608 ms`, `maxrss=72,528 KiB` (`Valid`)
  - `v2 20000`: `exit=0`, `7.542 ms`, `maxrss=13,216 KiB` (`Valid`)
  - `v2 100000`: `exit=0`, `42.123 ms`, `maxrss=56,280 KiB` (`Valid`)
  - `v1 hostile` (24 overlapping `Put`s + `Get("ghost")`): `exit=0`, `649.208 ms`, `maxrss=31,380 KiB` (`Inconclusive`, `200000 states`)
  - `v2 hostile` (24 overlapping `Put`s + `Get("ghost")`): `exit=0`, `636.801 ms`, `maxrss=33,640 KiB` (`Inconclusive`, `200000 states`)
  - `v1 deep` (5,000 overlapping `Put`s + `Get("ghost")`): `exit=0`, `55.492 ms`, `maxrss=79,848 KiB` (`Inconclusive`, `67108864 bytes; used 67090938`)
  - `v2 deep` (5,000 overlapping `Put`s + `Get("ghost")`): `exit=0`, `54.159 ms`, `maxrss=79,204 KiB` (`Inconclusive`, `67108864 bytes; used 67090938`)
- **Exact verification commands & results:**
  - `TMPDIR="$(pwd)/.git/ticket-evidence/T27/tmp" RUST_TEST_THREADS=1 cargo test --locked -p oracle`: exit `0` (`58` passed, `0` failed, `0` ignored, `11.46s`).
  - `TMPDIR="$(pwd)/.git/ticket-evidence/T27/tmp" RUST_TEST_THREADS=1 cargo test --locked --release -p oracle`: exit `0` (`58` passed, `0` failed, `0` ignored, `2.99s`).
  - `TMPDIR="$(pwd)/.git/ticket-evidence/T27/tmp" RUST_TEST_THREADS=1 CARGO_BUILD_JOBS=2 ./scripts/gate_ticket.sh`: exit `0` — `OK: raft-core is strictly Sans-IO.`, Clippy `-D warnings` OK (only benign `clippy.toml:13` `rand::rng` warning per `GOTCHA-003`), `PASS: All mechanical gates succeeded!`, `124` passed, `0` failed, `0` ignored (`chaos-cli`: 13 in `23.40s`, `chaos-proxy`: 13 in `0.09s`, `chaos-wasm`: 6 in `4.97s`, `oracle`: 58 in `11.25s`, `raft-core`: 19 in `0.01s`, `real-runtime`: 4 in `0.03s`, `sim-kernel` unit: 10 in `1.18s`, `phase2_cluster`: 1 in `31.11s`).
  - `TMPDIR="$(pwd)/.git/ticket-evidence/T27/tmp" ./scripts/check_determinism.sh 42 apocalypse 30s`: exit `0` — Run 1 & Run 2 Blake3: `00160bd3cd3e36e04a985c4ca6bbddb8379178160b17c0d420bf3a05c08a3fe9`.
  - `TMPDIR="$(pwd)/.git/ticket-evidence/T27/tmp" cargo check --locked --target wasm32-unknown-unknown -p chaos-wasm`: exit `0` (`0` warnings, `1.06s`).
  - `git diff --check crates/ specs/STATUS.md`: `DIFF_CHECK_OK`.
- **Evidence:** Local Git directory `.git/ticket-evidence/T27/` (`repro.rs`, `repro_{v1,v2}_{20000,100000}.log`, `bench.rs`, `bench.log`, `test-oracle-debug.log`, `test-oracle-release.log`, `worktree-gate.log`, `worktree-gate.exit`, `determinism.log`, `determinism.exit`, `wasm32-check.log`, `wasm32-check.exit`).
- **Remaining uncertainty / open items:** Executed `wasm32` parity awaits `T39` (only compilation was checked here), and `check_determinism.sh` covers only the CLI trace digest until `T40`. `minimize_conflict` in `linearizability.rs` still iterates prefixes linearly (`MINIMIZE_TRIAL_MAX_NODES = 20_000`) though it is now stack-safe. Next ticket: `T28` (`Preserve the independent reference checker`, Pass 1, suggested model Sol).

## Handover — Q00: Version the complete worker setup

- **Date:** 2026-12-26 (note: board recommends Luna; executed on Gemini Helium)
- **Files:** `AGENTS.md`, `.agents/rules/git-autopush.md`, `.agents/rules/ticket-audit-rubric.md`, `.agents/skills/work-ticket/SKILL.md`, `scripts/ship_ticket.sh`, `scripts/ticket_quality.py`, `specs/BACKEND_ROADMAP.md`, `specs/BACKEND_REMEDIATION.md`, `specs/tickets/Q00.md`–`Q07.md`, `specs/tickets/T28.md`–`T68.md`, `specs/STATUS.md` (queue rows + `Q00` `DONE`, `T00`–`T27` preserved verbatim), `docs/memory/DECISIONS.md`, `docs/memory/WORKAROUNDS_AND_GOTCHAS.md`, and this handover.
- **Decisions & Gotchas Logged:** `ADR-031`, `GOTCHA-026`.
- Reuse: preflight query `ship_ticket|ticket_quality|work-ticket|preflight|board` (6 hits in `HEAD` plus pending/untracked scan across `.agents`, `scripts`, `AGENTS.md`, `specs/BACKEND_ROADMAP.md`, `specs/STATUS.md`); reused the prepared workflow files, `scripts/gate_ticket.sh`, `scripts/ship_ticket.sh`, and `scripts/ticket_quality.py` without adding new repo scripts or wrappers.
- Diff: `ticket_quality.py report Q00` measured production `+189/-22` (`scripts/ticket_quality.py` `+144/-0`, `scripts/ship_ticket.sh` `+45/-22`), tests `+0/-0`; markdown/config/backlog outside memory ledgers `+1366/-43` (6 workflow/doc files, 49 new ticket cards, `STATUS.md` `+51/-0`); zero Rust or product file edits.
- Duplication: zero matching 8-line Rust blocks (no `.rs` hits); fixed duplicate/broken relative link pattern only where `T65.md`/`T66.md` omitted `../` for `specs/BACKEND_REMEDIATION.md`; no retained duplicate scripts or long test fixtures.
- Safety: zero changes to `raft-core`, `sim-kernel`, `oracle`, `chaos-cli`, `chaos-proxy`, `chaos-wasm`, `real-runtime`, `viewer`, or locked contracts; all 124 existing workspace tests passed untouched, and disposable delivery tests used a local bare remote without touching real `origin`.
- **Clean-checkout & disposable delivery gate (`.git/ticket-evidence/Q00/q00-gate.log`):**
  - Initial pass caught 2 broken links (`specs/tickets/T65.md:11` and `specs/tickets/T66.md:11`: `BACKEND_REMEDIATION.md#candidate-matrix` missing `../`); fixed both to `../BACKEND_REMEDIATION.md#candidate-matrix` within `Q00` scope.
  - Final pass (candidate tree `d817a4fe20bfe5cd8929a32bab42047a08540ae9`): `bash -n scripts/ship_ticket.sh` + `py_compile scripts/ticket_quality.py` `SYNTAX_OK`; `[1/6]` 58 files, zero product diff; `[2/6]` 56 board rows (`T21`–`T68`, `Q00`–`Q07`), 77 ticket files, 60 card links/anchors, exact `Requires`/`Scope` headers, `T00`–`T27` preserved, acyclic DAG; `[3/6]` 78 links/anchors across 16 workflow docs/rules/skills and 6 skills; `[4/6]` `T`/`Q` selector (`Q00` `ACTIVE`/`PLANNED`, `T28` `PLANNED`/`BLOCKED`, multi-owner exit `2`, empty result); `[5/6]` `ticket_quality.py` negative/positive checks (missing receipt, inactive, short query, bad field, missing memory update, unfinished prereq, dirty scope, size/sensitive/decomposition triggers, stale receipt); `[6/6]` `ship_ticket.sh` on disposable local bare remote (out-of-scope, failed gate, wrong branch, remote divergence, `Q00` `SHIPPED=0c70e007727c`, `T28` `SHIPPED=3b05e5c47060`, real `origin` untouched at `7ed012254281`).
- **Mechanical gate:** `TMPDIR="$(pwd)/.git/ticket-evidence/Q00/tmp" RUST_TEST_THREADS=1 CARGO_BUILD_JOBS=2 ./scripts/gate_ticket.sh` exited `0` (`.git/ticket-evidence/Q00/worktree-gate.log`) — `OK: raft-core is strictly Sans-IO.`, Clippy `-D warnings` OK (only benign `clippy.toml:13` `rand::rng` warning per `GOTCHA-003`), `PASS: All mechanical gates succeeded!`, `124` passed, `0` failed, `0` ignored (`chaos-cli`: 13 in `23.50s`, `chaos-proxy`: 13 in `0.09s`, `chaos-wasm`: 6 in `4.94s`, `oracle`: 58 in `10.98s`, `raft-core`: 19 in `0.01s`, `real-runtime`: 4 in `0.02s`, `sim-kernel` unit: 10 in `1.15s`, `phase2_cluster`: 1 in `33.89s`).
- **Determinism / WASM parity:** not required by roadmap for factory/docs-only changes (zero runtime/oracle/recorder diffs).
- **Evidence:** Local Git directory `.git/ticket-evidence/Q00/` (`reuse.json`, `candidate-diff.log`, `q00-gate.log`, `worktree-gate.log`, `worktree-gate.exit`).
- **Remaining uncertainty / open items:** `ship_ticket.sh` still relies on caller-supplied `TMPDIR`/`CARGO_TARGET_DIR` to stay off `/tmp` tmpfs (`GOTCHA-026`). `T28` (`Preserve the independent reference checker`, Pass 1, suggested model Sol) is now unblocked.

## Handover — T28: Preserve the independent reference checker

- **Date:** 2026-12-26 (suggested worker Sol; executed on Gemini Helium)
- **Files:** `crates/oracle/tests/history_cases.rs`, `crates/oracle/tests/reference_models.rs`, `specs/STATUS.md` (`T28` `DONE`), `docs/memory/DECISIONS.md` (`ADR-032`), `docs/memory/WORKAROUNDS_AND_GOTCHAS.md` (`GOTCHA-027`), and this handover.
- **Decisions & Gotchas Logged:** `ADR-032`, `GOTCHA-027`.
- Reuse: preflight query `check_linearizability|check_generic_linearizability|SingleKeyModel|SplitMix|ChaCha|HistoryOp|OpRecord` (264 hits in `HEAD` plus `git grep` for `fn (mk_|make_|build_|gen_|reference|brute)|sample_valid|sample_buggy`); reused public contract types (`OpRecord`, `KvCommand`, `KvResult`, `HistoryOp`, `GenericOp`, `GenericResult`, `ModelKind`) and checked-in fixtures `examples/sample_valid_kv.jsonl` and `examples/sample_buggy_lock.jsonl` parsed via `serde_json`. Deliberately did NOT reuse `SingleKeyModel::apply`, `apply_model`, `validate_*`, `parse_jsonl_history`, pruning, bitsets, or production DFS.
- Diff: `ticket_quality.py report T28` measured production `+0/-0`, tests `+1994/-0` (`crates/oracle/tests/history_cases.rs` `+1344/-0`, `crates/oracle/tests/reference_models.rs` `+650/-0`); zero `src/`, `Cargo.toml`, `Cargo.lock`, or contract edits.
- Duplication: intentional independence — `ref_v1_apply`/`ref_v2_apply` in `reference_models.rs` are deliberately decoupled from both production transitions and `timeline_v1_step`/`timeline_v2_step` in `history_cases.rs` (`ADR-032`); targeted builders (`build_targeted_v1_cases`, `build_targeted_v2_cases`) share local `mk`/`put`/`cas` closures, and `V1`/`V2` generators stay separate because their types and CAS conventions diverge.
- Safety: zero production changes to Raft safety or Oracle semantics; all `12,920` deterministic bounded histories matched the independent reference with `0` disagreements, `0` inconclusives, and `0` invalid records, and deliberate response perturbations on both V1 and V2 triggered expected disagreement reports.
- **Regression & corpus metrics (`.git/ticket-evidence/T28/test-oracle-ref-debug.log`):**
  - `V1`: `total=2408 valid=1215 violation=1193 inconclusive=0 invalid=0 disagreements=0`
  - `V1-targeted`: `total=8 valid=5 violation=3 inconclusive=0 invalid=0 disagreements=0` (includes post-swap valid vs pre-swap rejected, indeterminate `Put` seen only via swapping `CAS` expected, `NotLeader`/`Error` & indeterminate `Get`, zero-length touching intervals, `u64::MAX` read, multi-key failure, ABA indeterminate `CAS` chain)
  - `V2-targeted`: `total=10 valid=6 violation=4 inconclusive=0 invalid=0 disagreements=0` (includes pre-swap valid vs post-swap rejected, indeterminate `Delete`, re-entrant `Lock`, `Counter` `i64::MAX` indeterminate overflow vs completed wrap, `Queue` FIFO vs LIFO & indeterminate enqueue consumed, `Register` `u64::MAX`)
  - `V2-fixtures`: `total=2 valid=1 violation=1 inconclusive=0 invalid=0 disagreements=0` (`sample_valid_kv.jsonl`, `sample_buggy_lock.jsonl`)
  - `V2/kv`: `total=2100 valid=1142 violation=958 inconclusive=0 invalid=0 disagreements=0`
  - `V2/register`: `total=2100 valid=1190 violation=910 inconclusive=0 invalid=0 disagreements=0`
  - `V2/lock`: `total=2100 valid=959 violation=1141 inconclusive=0 invalid=0 disagreements=0`
  - `V2/counter`: `total=2100 valid=785 violation=1315 inconclusive=0 invalid=0 disagreements=0`
  - `V2/queue`: `total=2100 valid=1183 violation=917 inconclusive=0 invalid=0 disagreements=0`
  - Perturbation check (`harness_detects_deliberately_perturbed_expected_response`): caught both V1 and V2 `reference=Valid vs production=Violation` with `inconclusive=0`.
- **Exact verification commands & results:**
  - `TMPDIR="$EV/tmp" RUST_TEST_THREADS=1 cargo test --locked -p oracle --test history_cases --test reference_models -- --nocapture`: exit `0` (`history_cases`: 1 in `0.08s`, `reference_models`: 5 in `0.32s`).
  - `TMPDIR="$EV/tmp" RUST_TEST_THREADS=1 cargo test --locked --release -p oracle`: exit `0` (`oracle` lib: 58 in `2.78s`, `history_cases`: 1 in `0.04s`, `reference_models`: 5 in `0.11s`).
  - `TMPDIR="$EV/tmp" RUST_TEST_THREADS=1 CARGO_BUILD_JOBS=2 ./scripts/gate_ticket.sh`: exit `0` — `OK: raft-core is strictly Sans-IO.`, Clippy `-D warnings` OK (only benign `clippy.toml:13` `rand::rng` warning per `GOTCHA-003`), `PASS: All mechanical gates succeeded!`, `130` passed, `0` failed, `0` ignored (`chaos-cli`: 13 in `23.31s`, `chaos-proxy`: 13 in `0.09s`, `chaos-wasm`: 6 in `5.10s`, `oracle` lib: 58 in `11.97s`, `history_cases`: 1 in `0.10s`, `reference_models`: 5 in `0.36s`, `raft-core`: 19 in `0.01s`, `real-runtime`: 4 in `0.03s`, `sim-kernel` unit: 10 in `1.32s`, `phase2_cluster`: 1 in `35.17s`).
  - `TMPDIR="$EV/tmp" ./scripts/check_determinism.sh 42 apocalypse 30s`: exit `0` — Run 1 & Run 2 Blake3: `00160bd3cd3e36e04a985c4ca6bbddb8379178160b17c0d420bf3a05c08a3fe9`.
- **Evidence:** Local Git directory `.git/ticket-evidence/T28/` (`reuse.json`, `test-oracle-debug.log`, `test-oracle-ref-debug.log`, `test-oracle-release.log`, `test-oracle-release.exit`, `worktree-gate.log`, `worktree-gate.exit`, `determinism.log`, `determinism.exit`).
- **Remaining uncertainty / open items:** Exhaustive subset enumeration is intentionally bounded to small histories (`<= 16` indeterminate ops, `1..=5` ops per key in random cases); large-history stack/budget behavior stays verified by `T27` unit tests, and executed `wasm32` parity awaits `T39`. Next ticket: `Q01` (`Retain partial verdicts in backend exports`, Pass Q, suggested model Sol; `Q02` also unlocked).

## Handover — Q01: Retain partial verdicts in backend exports

- **Date / Model Used:** 2026-12-26 / Gemini Helium (suggested worker Sol; independent reviewer subagent `83b4be60-d7fa-43dc-b50c-2bf26077b439`)
- **Status:** DONE
- **Files Created / Modified:**
  - `crates/oracle/src/trace.rs` — added `VERDICT_VERSION = 1`, `VerdictMode`, `VerdictOutcome`, `VerdictCheckV1`, `VerdictV1` (`checks_from_key_summaries`, `from_json_str` strict version + nullable checks), `TraceVerdictExportV1`, and unit tests; left `TraceFile` untouched
  - `crates/oracle/src/shrinker.rs` — added `checks: Vec<KeyCheckSummary>` to `RunOracleOutcome::Violation` and `coverage`/`inconclusive_keys`/`checks` to `ShrinkResult`; added `RunOracleOutcome::from_linearizability`, `coverage()`, `inconclusive_keys()`, `checks()`, `to_verdict_v1`, `linearizability_to_verdict_v1`, `ShrinkResult::verdict_v1`, `ShrinkError::to_verdict_v1`; marked white-box short-circuits as `Partial` with `linearizability: not_run / unknown`; added unit tests
  - `crates/oracle/src/lib.rs` — re-exported `linearizability_to_verdict_v1`, `TraceVerdictExportV1`, `VerdictCheckV1`, `VerdictMode`, `VerdictOutcome`, `VerdictV1`, `VERDICT_VERSION`
  - `crates/chaos-wasm/src/lib.rs` — replaced `InteractiveStop` with `latched_outcome: Option<RunOracleOutcome>` (keeping `self.violation` in sync), kept all legacy `WasmChaosLab` signatures and JSON formats unchanged, added additive `*_verdict_v1`, `*_verdict_v1_with_max_nodes`, and `evaluate_history_verdict_v1` exports (via `linearizability_to_verdict_v1`), plus unit tests and env-gated `CHAOS_DUMP_NATIVE_VERDICTS` helper
  - `crates/chaos-cli/src/main.rs` — preserved `checks` on `SeedOracleOutcome::Linearizability` (reusing `RunOracleOutcome::from_linearizability`), printed `coverage=` / `inconclusive_keys` on `--shrink` and `Inconclusive` branches, added `--export-verdict` on `replay` (handling `liveness_error` honestly and rejecting identical `--export-trace`/`--export-verdict` paths), kept `--export-trace` and `--print-hash-only` unchanged, and added `run_replay` end-to-end test
  - `scripts/check_wasm_verdicts.mjs` — Node.js WebAssembly verifier executing compiled `chaos_wasm.wasm` (using `Proxy` placeholder + regex export lookup) and required `--cli` / `--native-verdicts` inputs for parity, batch/step partial verdicts in both key orders, latching, shrink, CLI exports, and legacy decoding
  - `specs/contracts.md`, `specs/contracts_v2.md`, `specs/backend_versions.md` — documented additive `VerdictV1` / `TraceVerdictExportV1` and `WasmChaosLab` versioned exports while preserving legacy contracts
  - `specs/STATUS.md` (`Q01` `DONE`), `docs/memory/DECISIONS.md` (`ADR-033`), `docs/memory/WORKAROUNDS_AND_GOTCHAS.md` (`GOTCHA-028`), and this handover
- **Decisions & Gotchas Logged:** `ADR-033`, `GOTCHA-028`
- Reuse: preflight query `RunOracleOutcome|LinearizabilityOutcome|CheckCoverage|InconclusiveSearch|InvalidHistoryError|serialize_trace_file|build_trace_file|verdict_version` (193 hits in `HEAD`); reused `CheckCoverage`, `PartitionCheckOutcome`, `KeyCheckSummary`, `InvalidHistoryError`, `InconclusiveSearch`, `LinearizabilityOutcome`, `TraceRecorder`, and `TraceFile` verbatim; centralized `RunOracleOutcome::from_linearizability` and `VerdictV1::checks_from_key_summaries` so `oracle`, `chaos-wasm`, and `chaos-cli` share one verdict schema and mapping.
- Diff: `ticket_quality.py report Q01` measured production `+1275/-132`, tests `+654/-0`; corrected per-file split is Rust production `+878/-132` (`trace.rs` `+225/-0`, `shrinker.rs` `+287/-20`, `lib.rs` `+7/-3`, `chaos-wasm/src/lib.rs` `+205/-71`, `chaos-cli/src/main.rs` `+154/-38`), verification harness `scripts/check_wasm_verdicts.mjs` `+397/-0`, Rust unit tests `+654/-0` (`trace.rs` `+151/-0`, `shrinker.rs` `+213/-0`, `chaos-wasm/src/lib.rs` `+187/-0`, `chaos-cli/src/main.rs` `+103/-0`), and spec docs `+17/-1`.
- Duplication: eliminated duplicate `LinearizabilityOutcome` match in `chaos-wasm` and `chaos-cli` (`RunOracleOutcome::from_linearizability`) and removed `InteractiveStop` in favor of `latched_outcome`; `linearizability_to_verdict_v1` delegates all non-`Valid` variants straight to `RunOracleOutcome::to_verdict_v1` so only the `Valid` history-only check differs; `write_json_creating_parents` shares parent-dir + write logic between `write_trace_json` and `write_verdict_export_json`.
- Safety: legacy `TraceFile` schema, `TraceRecorder` digest scope, `WasmChaosLab` legacy methods, `replay` exit codes, and `raft-core`/`sim-kernel`/`linearizability.rs` semantics are untouched; `check_determinism.sh` stayed identical (`00160bd3...`), and `134/134` workspace tests passed (including `T28`'s 5 reference differential tests).
- Size rationale: measured `+1275` exceeds `300`/`500` because `ticket_quality.py` counts the 397-line `.mjs` verification harness as production and `Q01` adds `VerdictV1`/`TraceVerdictExportV1`, propagates `checks` across `oracle`/`chaos-wasm`/`chaos-cli`, adds honest short-circuit/liveness/history-only provenance, and verifies actual `wasm32` execution without `wasm-pack`.
- Decomposition: kept as one cohesive vertical slice across the 9 scoped files (`verdict_version: 1` schema -> `RunOracleOutcome`/`ShrinkResult` -> `chaos-wasm`/`chaos-cli` -> Node WASM harness); splitting (a) `oracle` verdict schema from (b) `chaos-wasm`/`chaos-cli`/harness would have kept each commit below 500 Rust production lines but was avoided to ship `Q01` atomically per `specs/tickets/Q01.md`.
- Independent review: reviewed read-only by separate subagent `83b4be60-d7fa-43dc-b50c-2bf26077b439` (`Independent Q01 Diff Reviewer`) against `HEAD` `e47e797c82681ca061f43f6f6daad1c8c16c5933`; pass 1 returned `REQUEST_CHANGES` (2 MAJOR: fabricated `raft_safety: verified` on history-only checks & white-box short-circuit `Complete` coverage + missing required native-vs-WASM parity/key-order assertions; 4 MINOR: `witness_refs` matching, strict nullable validation, CLI polish, dynamic `Proxy` WASM imports); all 6 findings were fixed and re-verified, and pass 2 returned `APPROVE` with zero blockers.
- **Pre-fix repro (`.git/ticket-evidence/Q01/repro.log`):** pre-fix `chaos_wasm.wasm` had `verdict exports: []` and `has verdict_version: false`; `shrinker.rs`, `chaos-wasm/src/lib.rs`, and `chaos-cli/src/main.rs` dropped `checks`/`coverage`/`inconclusive_keys`; `chaos-cli replay --export-verdict` exited `2` (`unexpected argument '--export-verdict'`). Also observed pre-existing native-vs-WASM divergence (`seed=1, partition-storm, stale-leader-read, 30s`: native `Linearizability` violation `125b5fbc...`, WASM `violation: null` `c8b640cb...`; `seed=42, clean, 12s`: native `06da210d...`, WASM `2c967e20...`).
- **Exact verification commands & results:**
  - `TMPDIR="$EV/tmp" CARGO_TARGET_DIR="$EV/target" cargo build --locked --target wasm32-unknown-unknown -p chaos-wasm`: exit `0` (`1.80s`).
  - `TMPDIR="$EV/tmp" cargo build --locked -p chaos-cli`: exit `0` (`2.67s`).
  - `TMPDIR="$EV/tmp" CHAOS_DUMP_NATIVE_VERDICTS="$EV/native_verdicts.json" RUST_TEST_THREADS=1 cargo test --locked -p chaos-wasm verdict_v1_batch_step_shrink_and_history_preserve_partial_and_controls`: exit `0` (`1 passed`, `6.87s`).
  - `TMPDIR="$EV/tmp" node scripts/check_wasm_verdicts.mjs --wasm "$EV/target/wasm32-unknown-unknown/debug/chaos_wasm.wasm" --cli target/debug/chaos-cli --native-verdicts "$EV/native_verdicts.json" --tmp "$EV/tmp"`: exit `0` — `PASS: check_wasm_verdicts.mjs verified native-vs-WASM history verdict parity, WASM batch/step/shrink partial verdicts, controls, CLI exports, and legacy decoding.` (`.git/ticket-evidence/Q01/wasm-verdicts-pass2.log`). Verified WASM batch partial orders (`seed=2, 30s, maxNodes=150`: `k1` viol before `k3` inc; `seed=5, 30s, maxNodes=40`: `k0,k1` inc before `k2` viol), WASM step partial orders + latching (`seed=2, 20s, maxNodes=130`: `k0` viol before `k1..k3` inc; `seed=3, 20s, maxNodes=150`: `k0..k2` inc before `k3` viol; `seed=2, 15s, maxNodes=110`: inconclusive `partial` with `k1` verified), shrink (failing + clean), CLI `clean`/`stale`/`stale-shrunk`, and `deepEqual` native-vs-WASM parity across all 6 history cases.
  - `TMPDIR="$EV/tmp" ./scripts/check_determinism.sh 42 apocalypse 30s`: exit `0` — Run 1 & Run 2 Blake3: `00160bd3cd3e36e04a985c4ca6bbddb8379178160b17c0d420bf3a05c08a3fe9` (`.git/ticket-evidence/Q01/determinism-pass2.log`).
  - `TMPDIR="$EV/tmp" RUST_TEST_THREADS=1 CARGO_BUILD_JOBS=2 ./scripts/gate_ticket.sh`: exit `0` — `OK: raft-core is strictly Sans-IO.`, Clippy `-D warnings` OK (only benign `clippy.toml:13` `rand::rng` warning per `GOTCHA-003`), `PASS: All mechanical gates succeeded!`, `134` passed, `0` failed, `0` ignored (`chaos-cli`: 14 in `23.70s`, `chaos-proxy`: 13 in `0.09s`, `chaos-wasm`: 7 in `8.91s`, `oracle` lib: 60 in `10.14s`, `history_cases`: 1 in `0.08s`, `reference_models`: 5 in `0.31s`, `raft-core`: 19 in `0.01s`, `real-runtime`: 4 in `0.03s`, `sim-kernel` unit: 10 in `1.11s`, `phase2_cluster`: 1 in `22.22s`; `.git/ticket-evidence/Q01/worktree-gate-pass4.log`).
- **Evidence:** Local Git directory `.git/ticket-evidence/Q01/` (`reuse.json`, `repro.log`, `native_verdicts.json`, `wasm-verdicts.log`, `wasm-verdicts-pass2.log`, `determinism.log`, `determinism-pass2.log`, `worktree-gate.log`, `worktree-gate-pass2.log`, `worktree-gate-pass3.log`, `worktree-gate-pass4.log` and `.exit` files).
- **Remaining uncertainty / open items:** Native-vs-WASM exact `deepEqual` parity currently covers `evaluate_history_verdict_v1`; batch/step sim-execution parity remains assigned to `T38`/`T39` (`GOTCHA-028`). `WasmChaosLab::run_duration_ms_verdict_v1` does not yet surface `outcome.liveness_error` (pre-existing gap in `run_with_oracles_and_config`), and `replay --export-verdict` records `violation: None` for `liveness_error` (no `timestamp_ns` on `liveness_error`). One comment in `scripts/check_wasm_verdicts.mjs` still reads `optional native parity` though `--native-verdicts` is required. `replay` legacy exit codes remain unchanged pending `T51`. Next ticket: `Q02` (`Share the production search engine`, Pass Q, suggested model Sol; requires `T28`).

## Handover — Q02: Share the production search engine

- **Date / Model Used:** 2026-12-26 / Gemini Helium (suggested worker Sol; independent reviewer subagent `598d3259-5d3e-473f-ab5b-90d59b4caea3`)
- **Status:** DONE
- **Files Created / Modified:**
  - `crates/oracle/src/search.rs` — private shared deterministic Wing & Gong traversal (`SearchModel`, `PreparedOp`, `BudgetReason`, `SearchOutcome`, `EnterOutcome`, `SearchFrame`, `SearchCtx`, `run_search`, `format_budget_message`, `visited_entry_bytes`, `frame_cost_bytes`, `trim_trailing_zeros`, `bit_is_set`, `set_bit`, `clear_bit`)
  - `crates/oracle/src/lib.rs` — added private `mod search;` (zero public API changes)
  - `crates/oracle/src/linearizability.rs` — added ZST `V1SearchModel` keeping post-swap `SingleKeyModel::apply`, failed-indeterminate-`Cas` check, `opt_string_bytes`, `validate_history`, `should_include_op`, `referenced_values`, and `minimize_conflict` distinct; delegated `verify_prepared_ops` to `search::run_search` and removed duplicate traversal/bitset helpers
  - `crates/oracle/src/generic_models.rs` — added `V2SearchModel(ModelKind)` keeping pre-swap `apply_model`, `&next_state == state` indeterminate check, `model_state_bytes`, `validate_generic_history*`, `should_include_op`, and `referenced_values` distinct; delegated `verify_prepared_ops` to `search::run_search` and removed duplicate traversal/bitset helpers
  - `specs/STATUS.md` (`Q02` `DONE`), `docs/memory/DECISIONS.md` (`ADR-034`), `docs/memory/WORKAROUNDS_AND_GOTCHAS.md` (`GOTCHA-029`), and this handover
- **Decisions & Gotchas Logged:** `ADR-034`, `GOTCHA-029`
- Reuse: preflight query `SearchCtx|SearchFrame|verify_prepared_ops|enter_state|rollback_undo|trim_trailing_zeros|bit_is_set|frame_cost_bytes|visited_entry_bytes|BudgetReason` (82 hits in `HEAD` plus `git grep` for `SearchOutcome|EnterOutcome|apply_checked|invoke_order|complete_cursor|invoke_cursor|undo_bits|visited_entry_bytes|frame_cost_bytes`); extracted existing `SearchCtx`/`SearchFrame`/Phase 1–2/bitset/budget logic into private `crates/oracle/src/search.rs` parameterized by `SearchModel`, reusing `SearchLimits` and leaving `T28` (`tests/history_cases.rs`, `tests/reference_models.rs`) untouched.
- Diff: `ticket_quality.py report Q02` measured production `+526/-806` (net `-280` lines: `search.rs` `+468/-0`, `lib.rs` `+1/-0`, `linearizability.rs` `+28/-419`, `generic_models.rs` `+29/-387`), tests `+0/-0`; zero edits to `crates/oracle/tests/`, `Cargo.toml`, `Cargo.lock`, or `specs/contracts*.md`.
- Duplication: eliminated duplicate `SearchOutcome`, `EnterOutcome`, `PreparedOp`, `SearchFrame`, `SearchCtx`, `enter_state`, `run`, `rollback_undo`, Phase 1/2 `verify_prepared_ops`, `visited_entry_bytes`, `frame_cost_bytes`, and `bit_is_set`/`set_bit`/`clear_bit` across `linearizability.rs` and `generic_models.rs`; preflight validation-branch hints (`generic_models.rs:254/281`, `linearizability.rs:270/296`) belong to `Q03` and were intentionally left out of `Q02` scope.
- Safety: V1 post-swap CAS, V2 pre-swap CAS, validation, `should_include_op`, `referenced_values` pruning, indeterminate no-op checks, byte accounting, and `BudgetExceeded` early exits remain identical; `T28` corpus matched before and after with `0` disagreements/inconclusives/invalid, `T27` release verdicts and exact byte budgets (`used 67090938`) matched verbatim, `check_determinism.sh` stayed `00160bd3...`, and `134/134` workspace tests passed.
- Size rationale: gross production additions reached `+526` (>300/500) solely because moving the existing traversal into new `crates/oracle/src/search.rs` counts as `+468` inserted lines while deleting `-806` lines from `linearizability.rs` and `generic_models.rs` (net `-280` production lines).
- Independent review: reviewed read-only by separate subagent `598d3259-5d3e-473f-ab5b-90d59b4caea3` (`Independent Q02 Diff Reviewer`) against `HEAD` `083a73a9a452b68d64ed9e4ce990eb2df96c449e`; verdict `APPROVE` with `0` BLOCKER, `0` MAJOR, and `0` MINOR findings (5 INFO notes confirming single production traversal, token-for-token behavioral equivalence, pure single `state_bytes` call, intact V1/V2 distinctness and `T28` tests, and zero determinism/public-API changes).
- **Before-vs-after `T28` differential corpus (identical counts before and after, `0` disagreements/inconclusives/invalid):**
  - `V1`: `total=2408 valid=1215 violation=1193 inconclusive=0 invalid=0 disagreements=0`
  - `V1-targeted`: `total=8 valid=5 violation=3 inconclusive=0 invalid=0 disagreements=0`
  - `V2-targeted`: `total=10 valid=6 violation=4 inconclusive=0 invalid=0 disagreements=0`
  - `V2-fixtures`: `total=2 valid=1 violation=1 inconclusive=0 invalid=0 disagreements=0`
  - `V2/kv`: `total=2100 valid=1142 violation=958`, `V2/register`: `2100 (1190/910)`, `V2/lock`: `2100 (959/1141)`, `V2/counter`: `2100 (785/1315)`, `V2/queue`: `2100 (1183/917)` (all `inconclusive=0 invalid=0 disagreements=0`)
- **Interleaved 3-trial median `T27` release benchmark (`.git/ticket-evidence/T27/bench.rs`, `os.wait4` `ru_maxrss`; exact verdict & budget `MATCH` on 8/8 cases):**
  - `v1 20000`: `Valid` | before `12.780ms` (`18412 KiB`) | after `9.080ms` (`18300 KiB`)
  - `v1 100000`: `Valid` | before `85.741ms` (`72660 KiB`) | after `84.580ms` (`72712 KiB`)
  - `v2 20000`: `Valid` | before `8.534ms` (`15208 KiB`) | after `10.629ms` (`15208 KiB`)
  - `v2 100000`: `Valid` | before `51.836ms` (`56272 KiB`) | after `62.147ms` (`56316 KiB`)
  - `v1 hostile`: `Inconclusive (200000 states)` | before `755.233ms` (`31356 KiB`) | after `752.587ms` (`31464 KiB`)
  - `v2 hostile`: `Inconclusive (200000 states)` | before `835.540ms` (`33664 KiB`) | after `932.575ms` (`33512 KiB`)
  - `v1 deep`: `Inconclusive (67108864 bytes; used 67090938)` | before `73.685ms` (`79824 KiB`) | after `67.726ms` (`79872 KiB`)
  - `v2 deep`: `Inconclusive (67108864 bytes; used 67090938)` | before `75.904ms` (`79184 KiB`) | after `58.297ms` (`79284 KiB`)
- **Exact verification commands & results:**
  - Baseline `RUST_TEST_THREADS=1 cargo test --locked -p oracle --test history_cases --test reference_models -- --nocapture && RUST_TEST_THREADS=1 cargo test --locked --release -p oracle`: exit `0` (`history_cases`: 1, `reference_models`: 5, `oracle` release lib: 60 + 1 + 5).
  - Post-edit `RUST_TEST_THREADS=1 cargo test --locked -p oracle --test history_cases --test reference_models -- --nocapture && RUST_TEST_THREADS=1 cargo test --locked -p oracle && RUST_TEST_THREADS=1 cargo test --locked --release -p oracle`: exit `0` (`oracle` debug: `60 + 1 + 5`; `oracle` release: `60 + 1 + 5`).
  - `cargo check --locked --target wasm32-unknown-unknown -p chaos-wasm`: exit `0` (`1.67s`, `0` warnings).
  - `RUST_TEST_THREADS=1 CARGO_BUILD_JOBS=2 ./scripts/gate_ticket.sh && ./scripts/check_determinism.sh 42 apocalypse 30s`: exit `0` — `OK: raft-core is strictly Sans-IO.`, Clippy `-D warnings` OK (only benign `clippy.toml:13` `rand::rng` warning per `GOTCHA-003`), `PASS: All mechanical gates succeeded!`, `134` passed, `0` failed, `0` ignored (`chaos-cli`: 14 in `24.79s`, `chaos-proxy`: 13 in `0.12s`, `chaos-wasm`: 7 in `14.42s`, `oracle` lib: 60 in `14.47s`, `history_cases`: 1 in `0.12s`, `reference_models`: 5 in `0.44s`, `raft-core`: 19 in `0.01s`, `real-runtime`: 4 in `0.02s`, `sim-kernel` unit: 10 in `1.55s`, `phase2_cluster`: 1 in `46.51s`); determinism Run 1 & Run 2 Blake3: `00160bd3cd3e36e04a985c4ca6bbddb8379178160b17c0d420bf3a05c08a3fe9`.
- **Evidence:** Local Git directory `.git/ticket-evidence/Q02/reuse.json`; full task logs in conversation logs `task-45.log`, `task-67.log`, `task-74.log`, `task-78.log`.
- **Remaining uncertainty / open items:** Inherited memory-accounting edge cases (`undo_bits` `Vec` capacity, `saturating_add` before overflow check, `visited.contains` before `required_bytes` check) remain untouched for `Q05` (`Measure queue growth and memory accounting`); `validate_op` branch duplication belongs to `Q03`; executed `wasm32` simulation parity awaits `T38`/`T39` (`GOTCHA-028`). Next ticket: `Q03` (`Read and validate one history snapshot`, Pass Q, suggested model Sol; `Q04` and `Q05` are also unlocked by `Q02`).

## Handover — Q03: Read and validate one history snapshot

- **Date / Model Used:** 2026-12-26 / Gemini Helium (suggested worker Sol; independent reviewer subagent `7c64fcc5-ecae-4a2f-a12b-9ad6b2c73b88`)
- **Status:** DONE
- **Files Created / Modified:**
  - `crates/oracle/src/generic_models.rs` — added `GenericHistoryError`, immutable `ValidatedGenericHistory` (`from_jsonl`, `from_indexed_ops`, `from_ops`, accessors), single-pass `AdmissionSummary` in `validate_generic_history_iter`, lifted `if end < op.invoke_ns` in `validate_op`, added `check_validated_generic_history{,_with_config,_with_limits}`, `check_partitions_validated`, `check_key_status_validated` (keeping raw `validate_generic_history*`/`check_generic_linearizability*`/`check_key_status` intact), `#[cfg(test)]` thread-local pass counters, and `validated_snapshot_parses_and_admits_once_and_raw_api_still_validates`
  - `crates/oracle/src/lib.rs` — additively re-exported `GenericHistoryError`, `ValidatedGenericHistory`, `check_validated_generic_history{,_with_config,_with_limits}`, `parse_jsonl_history_with_lines`, and `validate_generic_history_with_lines`
  - `crates/chaos-cli/src/verify_cmd.rs` — added `HistoryLoadError`, `ParseHistoryFn`, `HistoryIngestHooks`, `with_default_ingest_hooks`, `load_history_snapshot_with_hooks`, `format_parse_error`, `format_invalid_history`, `execute_verify_with_hooks`, `verify_snapshot`, and `verify_ingests_once_and_uses_original_snapshot_after_backing_file_changes`
  - `crates/chaos-cli/src/proxy_cmd.rs` — parsed `ModelKind` once upfront (fail-closed exit `4` if missing), switched to `verify_cmd::load_history_snapshot_with_hooks` + `verify_cmd::verify_snapshot` (preserving exit `4` on IO/empty/zero-completion and now emitting `line=` on malformed/duplicate errors), added `execute_proxy_test_with_io` and `cli_proxy_test_ingests_one_snapshot_and_preserves_exit_codes_and_line_numbers`
  - `specs/STATUS.md` (`Q03` `DONE`), `docs/memory/DECISIONS.md` (`ADR-035`), `docs/memory/WORKAROUNDS_AND_GOTCHAS.md` (`GOTCHA-030`), and this handover
- **Decisions & Gotchas Logged:** `ADR-035`, `GOTCHA-030`
- Reuse: preflight query `parse_jsonl_history|validate_generic_history|check_generic_linearizability|execute_verify|read_to_string|validate_op` (136 hits in `HEAD`) plus alternate grep `InvalidGenericHistory|GenericLinearizabilityResult|completed_ops|is_result_valid_for_op|is_op_supported`; reused `parse_jsonl_history_with_lines`, `validate_generic_history_iter`, `validate_op`, `check_key_status`, `LinearizabilityConfig`, `SearchLimits`, and `run_search`, extracting `ValidatedGenericHistory` and `verify_cmd::{load_history_snapshot_with_hooks, verify_snapshot}` to replace duplicate reads/parses/admissions across `proxy_cmd` and `verify_cmd`.
- Diff: `ticket_quality.py report Q03` measured production `+352/-125`, tests `+492/-0`; per-file split is `generic_models.rs` prod `+170/-38` / test `+110/-0`, `lib.rs` prod `+6/-3` / test `+0/-0`, `verify_cmd.rs` prod `+130/-47` / test `+163/-0`, `proxy_cmd.rs` prod `+46/-37` / test `+219/-0`.
- Duplication: eliminated duplicate `end < op.invoke_ns` branch in `validate_op` (`generic_models.rs:254/281` preflight hint), removed redundant second read/parse/admission in `proxy_cmd` -> `verify_cmd` and redundant `validate_op` loops in `check_generic_linearizability_with_limits`, and unified error formatting in `verify_cmd::{format_parse_error, format_invalid_history}`; retained `validate_op` inside `check_key_status` defensively for `history_shrinker.rs` (outside `Q03` scope) and kept `verify_cmd::short_result_label` untouched as unrelated UI formatting.
- Safety: locked `contracts.md`/`contracts_v2.md` types, V1 post-swap and V2 pre-swap CAS semantics, public raw-input validators, and distinct standalone (`empty -> 2`, `IO -> 2`, `indeterminate-only -> 0`) vs proxy (`empty -> 4`, `IO -> 4`, `zero-completions -> 4`) policies are all preserved; `proxy_cmd` now also preserves `line=` on admission errors; `137/137` workspace tests passed (including `T28` differential reference tests) and `check_determinism.sh` stayed `00160bd3...`.
- Size rationale: gross production additions reached `+352` (>300, net `+227`) across 4 files because `ValidatedGenericHistory` adds safe private constructors/accessors and docstrings in `oracle` (`+170/-38`), while `verify_cmd.rs` (`+130/-47`) adds `HistoryIngestHooks` + shared `verify_snapshot`/formatting helpers so both CLI paths ingest one snapshot without changing `execute_verify`/`execute_proxy_test` signatures.
- Independent review: reviewed read-only by separate subagent `7c64fcc5-ecae-4a2f-a12b-9ad6b2c73b88` (`Independent Q03 Diff Reviewer`) against `HEAD` `ee15b98162a43dae23ed98f3e44db942456d3e90`; verdict `APPROVE` with `0` BLOCKER, `0` MAJOR, and `3` MINOR notes (test assertions format errors via helpers instead of capturing stderr per `GOTCHA-015`, IO/empty/indeterminate/inconclusive paths verified outside hooks, `parse_jsonl_history_with_lines` import path & `ParseHistoryFn` alias style), left as-is to keep the reviewed diff intact.
- **Exact verification commands & results:**
  - `TMPDIR="$EV/tmp" RUST_TEST_THREADS=1 cargo test --locked -p oracle`: exit `0` (`oracle` lib: 61 in `14.34s`, `history_cases`: 1 in `0.10s`, `reference_models`: 5 in `0.39s`).
  - `TMPDIR="$EV/tmp" RUST_TEST_THREADS=1 cargo test --locked -p chaos-cli` (initial pass hit `E0499` on test `captured_err`, fixed with `RefCell`): exit `0` (`16` passed in `33.17s`).
  - `TMPDIR="$EV/tmp" RUST_TEST_THREADS=1 cargo test --locked --release -p oracle`: exit `0` (`oracle` lib: 61 in `2.78s`, `history_cases`: 1 in `0.04s`, `reference_models`: 5 in `0.11s`).
  - `TMPDIR="$EV/tmp" cargo check --locked --target wasm32-unknown-unknown -p chaos-wasm`: exit `0` (`0.86s`, `0` warnings).
  - `TMPDIR="$EV/tmp" RUST_TEST_THREADS=1 CARGO_BUILD_JOBS=2 ./scripts/gate_ticket.sh` (pass 1 hit Clippy `type_complexity` and `err_expect` in `verify_cmd.rs`, fixed cleanly; pass 2): exit `0` — `OK: raft-core is strictly Sans-IO.`, Clippy `-D warnings` OK (only benign `clippy.toml:13` `rand::rng` warning per `GOTCHA-003`), `PASS: All mechanical gates succeeded!`, `137` passed, `0` failed, `0` ignored (`chaos-cli`: 16 in `33.27s`, `chaos-proxy`: 13 in `0.10s`, `chaos-wasm`: 7 in `8.84s`, `oracle` lib: 61 in `10.30s`, `history_cases`: 1 in `0.08s`, `reference_models`: 5 in `0.33s`, `raft-core`: 19 in `0.01s`, `real-runtime`: 4 in `0.03s`, `sim-kernel` unit: 10 in `1.11s`, `phase2_cluster`: 1 in `22.28s`).
  - `TMPDIR="$EV/tmp" ./scripts/check_determinism.sh 42 apocalypse 30s`: exit `0` — Run 1 & Run 2 Blake3: `00160bd3cd3e36e04a985c4ca6bbddb8379178160b17c0d420bf3a05c08a3fe9`.
  - `git diff --check crates/ specs/STATUS.md`: `DIFF_CHECK_OK`.
- **Evidence:** Local Git directory `.git/ticket-evidence/Q03/` (`reuse.json`, `test-oracle.log`, `test-chaos-cli.log`, `test-oracle-release.log`, `wasm32-check.log`, `worktree-gate.log`, `worktree-gate.exit`, `determinism.log`, `determinism.exit`).
- **Remaining uncertainty / open items:** `shrink_history_with_config` (`crates/oracle/src/history_shrinker.rs`, outside `Q03` scope) performs in-memory `validate_generic_history` / `validate_op` calls per `ddmin` subset without touching disk — good note for `Q04`. Executed `wasm32` simulation parity remains assigned to `T38`/`T39` (`GOTCHA-028`). Next ticket: `Q04` (`Bound failure minimization work`, Pass Q, suggested model Sol; `Q05` is also unlocked by `Q02`).

## Handover — Q04: Bound failure minimization work

- **Date / Model Used:** 2026-12-26 / Gemini Helium (suggested worker Sol; independent reviewer subagent `159611ea-6714-4f0f-8fc8-c56a2dac584d`)
- **Status:** DONE
- **Files Created / Modified:**
  - `crates/oracle/src/search.rs` — added private `BudgetReason::Work { used_work }`, `SearchReport`, architecture-independent `ceil_log2_u64` (on `u64`), `search_prep_work_units`, `charge_work`, and `run_search_with_work(..., max_work: Option<usize>)` metering preparation, Phase 1/2 scans, sorting, mask trimming, `visited` lookup/insert, and reserved rollback/pop units while keeping `run_search` as a `max_work: None` wrapper
  - `crates/oracle/src/linearizability.rs` — added additive `DEFAULT_MINIMIZE_MAX_WORK = 2_000_000`, `MinimizationConfig`, `MinimizationStopReason`, `MinimizationStats`, `MinimizationResult`, `check_linearizability_with_minimization`, `minimize_key_with_config`, `prepare_key_ops`, `WorkMeter`, `TrialOutcome`, index-based `minimize_proven_conflict` (no per-trial `OpRecord` clones, monotonic `indet_cursor`), `referenced_values_indexed_bounded`, `is_sole_writer_for_observed_value_indexed`, shared `record_completed_observed_values`/`apply_indet_cas_rule`/`op_observes_value`, incomplete-reduction disclosure, and head-8/tail-8 summary capping above 64 ops
  - `crates/oracle/tests/minimization.rs` — 5 integration tests covering 99,999 valid reads + impossible read (default/tiny budgets, stability, replayability, bounded summary disclosure), tiny vs sufficient budgets (stale read, double CAS, 200-read prefix), unresolved writes (`seed=52`, sole-writer indeterminate `Put`, dead write, chained indeterminate `CAS` scan metering), inconclusive trials (`trial_max_nodes = 1`, `trial_max_memory_bytes = 0`), and invalid/empty/valid/multi-key/inconclusive rejections
  - `docs/backend/minimization.md` — pre/post release benchmark tables, design notes, and `T30`/V2 scope boundaries
  - `specs/STATUS.md` (`Q04` `DONE`), `docs/memory/DECISIONS.md` (`ADR-036`), `docs/memory/WORKAROUNDS_AND_GOTCHAS.md` (`GOTCHA-031`), and this handover
- **Decisions & Gotchas Logged:** `ADR-036`, `GOTCHA-031`
- Reuse: preflight query `minimize_conflict|MINIMIZE_TRIAL_MAX_NODES|is_sole_writer_for_observed_value|shrink_history|ddmin|check_key_linearizability|run_search|SearchLimits` (81 matches in `HEAD`) plus `git grep` for `minimize|shrink|budget|max_nodes|max_memory|BudgetReason|work_budget|trial`; extended `search.rs` (`run_search_with_work`) and `linearizability.rs` (`minimize_proven_conflict`), kept `SearchLimits` and `generic_models.rs` untouched, shared `prepare_key_ops`/`record_completed_observed_values`/`apply_indet_cas_rule`/`op_observes_value`, and intentionally did not reuse `shrinker::ddmin` because blind chunk dropping breaks sole-writer preservation in `stale_read_after_completed_write_fails_with_clear_counterexample` (causal reduction redesign stays in `T30`).
- Diff: `ticket_quality.py report Q04` measured production `+780/-131`, tests `+513/-0`; `git diff --cached --numstat` showed `linearizability.rs` `+570/-118`, `search.rs` `+210/-13`, `tests/minimization.rs` `+513/-0`, `docs/backend/minimization.md` `+54/-0`; zero edits to `lib.rs`, `generic_models.rs`, `history_shrinker.rs`, `shrinker.rs`, `Cargo.toml`, `Cargo.lock`, or `specs/contracts*.md`.
- Duplication: eliminated duplicate `complete_ns`/filter-sort logic via `prepare_key_ops`, shared `record_completed_observed_values` and `apply_indet_cas_rule` across primary and metered `referenced_values` paths, and reused `op_observes_value`; minor `prepared`-builder loop duplication between `verify_prepared_ops` and `verify_indexed_ops_bounded` (noted in review) was retained to avoid adding extra abstraction on the zero-alloc primary path and can be revisited in `Q06`.
- Safety: locked `contracts.md`/`contracts_v2.md`, `SearchLimits`, `run_search` (`max_work = None`), V1 post-swap CAS, and V2 pre-swap CAS semantics remain unchanged; `Inconclusive`, `Linearizable`, and `WorkExhausted` trials never overwrite the last proven witness; `142/142` workspace tests passed (including `T28` differential tests with `0` disagreements), `check_determinism.sh` stayed `00160bd3...`, and `seed=1` `stale-leader-read` replay remained `coverage=complete` with exact digest `125b5fbc...`.
- Size rationale: gross production additions reached `+780` (>300/500, net `+649`) across `search.rs` (`+210/-13`) and `linearizability.rs` (`+570/-118`) because `search.rs` adds deterministic overflow-safe work metering across Phase 1/2 loops while `linearizability.rs` adds additive public `Minimization*` config/stats/result types, `WorkMeter`, bounded `referenced_values`/`is_sole_writer` indexing, `minimize_key_with_config`, `check_linearizability_with_minimization`, and bounded incomplete-reduction formatting without changing `SearchLimits` or `generic_models.rs`.
- Independent review: reviewed read-only by separate subagent `159611ea-6714-4f0f-8fc8-c56a2dac584d` (`Independent Q04 Diff Reviewer`) against `HEAD` `d67d9e79baef835b9c972f99446957eb3bd128ae`; verdict `APPROVE` with `0` BLOCKER, `0` MAJOR, and `4` MINOR notes (extra test edge cases for unsorted/`u64::MAX`/partial-intermediate witnesses, stale comment at `search.rs:260` & abstract `BTreeSet` unit weights, asymmetric upfront `copy`/`scan` charge when `n <= max_work < 2n`, and small `prepared`-builder duplication), left untouched to preserve the approved diff and tracked as follow-up notes for `Q06`/`T30`.
- **Pre-Q04 vs Post-Q04 release benchmark (`ok_reads` valid reads + 1 impossible read, `os.wait4` `ru_maxrss`; full table in [docs/backend/minimization.md](../../docs/backend/minimization.md)):**
  - Pre-Q04 `liboracle-2e36f9b1bf006662.rlib`: `n=500` `22.299ms`, `n=1000` `87.658ms`, `n=2000` `354.318ms`, `n=4000` `1437.815ms`, `n=99999` **timed out at `10008.71ms` (`97852 KiB` RSS)**
  - Post-Q04 `liboracle-c8d4151c8b656924.rlib`: `n=200` `Complete` (`1` op, `620902/2000000`, `2.016ms`); `n=99999` tiny (`100`) `WorkBudgetExhausted` (`0/100`, `0` trials, `100000` ops, `55.504ms`, `70200 KiB`); `n=99999` default (3 identical runs) `WorkBudgetExhausted` (`1998387/2000000`: copy `317622`, scan `208811`, search `1471954`, `466` trials, `0` inconclusive, `100000` ops, median `66.188ms` / wall `82.62ms` / RSS `71164 KiB`); `check 99999` `95.832ms` (`93820 KiB`, `msg_len=929`); `replay 99999` `93.035ms` (`93628 KiB`, `ok=true`)
- **Exact verification commands & results:**
  - `RUST_TEST_THREADS=1 cargo test --locked -p oracle` (pass 1 failed `minimization.rs:341` expecting `[1, 2, 3]` instead of `[2, 3, 1]` per `GOTCHA-031`; pass 2 `--test minimization`): exit `0` (`oracle` lib: `61` in `15.04s`, `history_cases`: `1` in `0.11s`, `minimization`: `5` in `1.19s`).
  - `RUST_TEST_THREADS=1 cargo test --locked --release -p oracle`: exit `0` (`oracle` lib: `61` in `3.91s`, `history_cases`: `1` in `0.07s`, `minimization`: `5` in `0.45s`, `reference_models`: `5` in `0.14s`).
  - `cargo check --locked --target wasm32-unknown-unknown -p chaos-wasm`: exit `0` (`1.60s`, `0` warnings).
  - `RUST_TEST_THREADS=1 CARGO_BUILD_JOBS=2 ./scripts/gate_ticket.sh`: exit `0` — `OK: raft-core is strictly Sans-IO.`, Clippy `-D warnings` OK (only benign `clippy.toml:13` `rand::rng` warning per `GOTCHA-003`), `PASS: All mechanical gates succeeded!`, `142` passed, `0` failed, `0` ignored (`chaos-cli`: 16 in `33.62s`, `chaos-proxy`: 13 in `0.11s`, `chaos-wasm`: 7 in `13.25s`, `oracle` lib: 61 in `15.04s`, `history_cases`: 1 in `0.10s`, `minimization`: 5 in `1.20s`, `reference_models`: 5 in `0.40s`, `raft-core`: 19 in `0.01s`, `real-runtime`: 4 in `0.02s`, `sim-kernel` unit: 10 in `1.44s`, `phase2_cluster`: 1 in `47.07s`).
  - `./scripts/check_determinism.sh 42 apocalypse 30s`: exit `0` — Run 1 & Run 2 Blake3: `00160bd3cd3e36e04a985c4ca6bbddb8379178160b17c0d420bf3a05c08a3fe9`.
  - `target/release/chaos-cli replay --seed 1 --profile partition-storm --sim-duration 30s --inject-bug stale-leader-read`: exit `0` — `Blake3 (trace): 125b5fbc66f30d706c909c9881ec9e0b81c85f0bc2a05783c57423842333973a`, `coverage=complete`, `9` conflicting ops.
- **Evidence:** Local Git directory `.git/ticket-evidence/Q04/` (`reuse.json`); full task logs in conversation logs `task-59.log`, `task-78.log`, `task-87.log`, `task-102.log`, `task-107.log`; benchmark sources in conversation scratch (`repro_pre.rs`, `bench_post.rs`).
- **Remaining uncertainty / open items:** Causal witness reduction redesign (avoiding `O(N^2)` single-op drops on large histories) remains in `T30`. V2 `history_shrinker.rs` and `shrinker.rs` are outside `Q04` scope. Review minor items (extra `minimization.rs` edge cases, stale comment at `search.rs:260`, `prepared`-builder helper, upfront `2*n` check) can be picked up in `Q06`/`T30`. Executed `wasm32` simulation parity awaits `T38`/`T39` (`GOTCHA-028`). Next ticket: `Q05` (`Measure queue growth and memory accounting`, Pass Q, suggested model Sol).

## Handover — Q05: Measure queue growth and memory accounting

- **Date / Model Used:** 2026-12-26 / Gemini Helium (suggested worker Sol; independent reviewer subagent `5e08af70-8226-4aaf-9c7c-866684909755`)
- **Status:** DONE
- **Files Created / Modified:**
  - `crates/oracle/src/search.rs` — switched `visited_entry_bytes` / `frame_cost_bytes` to `checked_mul`/`checked_add` (`Option<usize>`), added zero-alloc `trimmed_mask_len`, skipped `visit_key` allocation/`self.state.clone()` when `self.visited.is_empty()` and over budget while keeping duplicate-state pruning when non-empty, and added 2 unit tests (`byte_accounting_checks_overflow_and_trims_zero_words`, `empty_visited_over_budget_skips_state_clone_and_nonempty_still_prunes_duplicates`)
  - `crates/oracle/tests/queue_growth.rs` — test-only `CountingAlloc` (with `const`-initialized ELF TLS `IN_MEASURE` guard), `WallTimer`, Linux `/proc/self/status` `VmHWM` reader, isolated subprocess release matrix (`run_q05_release_matrix`) + standalone phase breakdown (`run_q05_phase_breakdown`), binary-searched charged-byte probe via public `SearchLimits`, FIFO-vs-LIFO/skip/dup/premature-empty/indeterminate assertions, and tiny-budget regressions (zero hooks in `crates/oracle/src/`)
  - `docs/backend/queue_memory.md` — full allocation map, type sizes, charged-byte vs requested-byte vs `VmHWM` RSS distinctions, real release benchmark tables (`1k`/`2k`/`4k` FIFO, peak-depth overlap, deep undo, sequential reads, hostile overlap, tiny budgets), scaling/overshoot analysis, uncharged allocation inventory, and follow-up work
  - `specs/STATUS.md` (`Q05` `DONE`), `docs/memory/DECISIONS.md` (`ADR-037`), `docs/memory/WORKAROUNDS_AND_GOTCHAS.md` (`GOTCHA-032`), and this handover
- **Decisions & Gotchas Logged:** `ADR-037`, `GOTCHA-032`
- Reuse: preflight query `model_state_bytes|visited_entry_bytes|frame_cost_bytes|undo_bits|max_memory_bytes|SearchLimits|ModelState::Queue|Queue|state_bytes|opt_string_bytes` (143 hits in `HEAD`) plus `git grep` for `VecDeque|ModelState|state_bytes|opt_string_bytes|visited_entry_bytes|frame_cost_bytes|undo_bits|saturating_add|required_bytes|memory_bytes`; reused public `SearchLimits`, `check_generic_linearizability_with_limits`, `check_linearizability_with_limits`, and `T28`'s `reference_models` test target verbatim without adding hooks to `generic_models.rs`/`linearizability.rs` or copying `history_cases.rs` (avoiding `#[allow(dead_code)]`).
- Diff: `ticket_quality.py report Q05` measured production `+30/-23`, tests `+1559/-0`; `git diff --cached --numstat` showed `crates/oracle/src/search.rs` `+250/-23` (production `+30/-23`, inline `#[cfg(test)]` `+220/-0`), `crates/oracle/tests/queue_growth.rs` `+1339/-0`, `docs/backend/queue_memory.md` `+156/-0`; zero edits to `generic_models.rs`, `linearizability.rs`, `Cargo.toml`, `Cargo.lock`, or `specs/contracts*.md`.
- Duplication: kept zero measurement code in `crates/oracle/src/`; did not copy `history_cases.rs` into `queue_growth.rs` (verified `T28` directly via `--test reference_models`); minor verbose `build_case` match arms and loop similarity across `build_fifo_peak_overlap`/`build_fifo_deep_undo` (plus one stale comment at `queue_growth.rs:1063`) are noted for `Q06` test fixture consolidation.
- Safety: normal charged bytes (`45,232`/`90,232`/`180,232`/`53,232`/`67,106,787`/`67,028,252`/`67,093,158`), duplicate-state pruning when `visited` is non-empty, `T28` differential verdicts (`5/5` passed, `0` disagreements), `check_determinism.sh` digest (`00160bd3...`), and `wasm32` check all stayed intact; `fifo_peak_overlap_1000_mem0`/`mem64` saved `-501` allocs / `-16,500 B` on the empty-`visited` over-budget root; `147/147` workspace tests passed (`3` ignored subprocess benchmarks ran explicitly in release).
- Independent review: reviewed read-only by separate subagent `5e08af70-8226-4aaf-9c7c-866684909755` (`Independent Q05 Diff Reviewer`) against `HEAD` `cf8197c966bf0174c5c2fb6d153e8a251e875e5a` — pass 1 returned `REQUEST_CHANGES` (1 MAJOR: unfiltered global `MEASURING` bool in `CountingAlloc`; 10 MINOR: `hostile_v1_kv_5000` realloc attribution & `shrink_to_fit()` note, `450.7 KiB` & `MB`/`MiB` precision, `VmHWM` pre/post wording, `T28` `1,500` paired + `600` random breakdown, `VecDeque` `2x`-doubling slack, `undo_bits` Branch 2 `1,503`/`2,048`/`16,384 B`, percentage denominators, overflow-saturation nuance, line citation & `BTreeSetEntry` label, and `search.rs` empty/non-empty unit tests); all findings were fixed and re-verified, and pass 2 returned `APPROVE` (`0` BLOCKER, `0` MAJOR, `0` MINOR; 1 INFO stale comment at `queue_growth.rs:1063` left for `Q06`).
- **Key release findings (full tables in [docs/backend/queue_memory.md](../../docs/backend/queue_memory.md)):**
  - `fifo_seq` `1k → 2k → 4k`: `14.8 → 57.0 → 234.8 ms` (`15.86x`), `15.11 → 58.72 → 231.44 MB` requested (`15.32x`), `94.3%–98.5%` from `VecDeque<String>::clone()` (`0` charged bytes; `fifo_seq_1000_mem0` succeeds with `450.7 KiB` peak live).
  - `fifo_peak_overlap` `1k+4 → 2k+4 → 4k+4`: `45,232 → 90,232 → 180,232 B` charged, `19.57 → 75.89 → 298.78 MB` requested, `22.8 → 83.1 → 323.1 ms`.
  - `fifo_deep_undo_500`: `53,232 B` charged; forced tail grows queue `+20,582 B` uncharged; `undo_bits` peaks at `1,001` (Branch 1, `8,192 B` cap) and `1,503` (Branch 2, `16,384 B` cap retained after drain).
  - `hostile_v2_queue_24`: `67,106,787 B` charged, `56.14 MB` peak live (`-16.3%`), `92.54 MB` RSS Δ (`+37.9%`); `hostile_v2_queue_5000`: `67,028,252 B` charged, `89.62 MB` peak live (`+33.7%`), `87.62 MB` RSS Δ (`+30.7%`); `hostile_v2_queue_5000_mem8m`: `8,377,430 B` charged, `15.57 MB` peak live (`+85.9%`), `12.44 MB` RSS Δ (`+48.5%`); `hostile_v1_kv_5000`: `67,093,158 B` charged, `102.46 MB` peak live (`+52.7%`, `~196.80 MB` / `~95.9%` `eligible` doubling `realloc`s across `2,100` frames).
- **Exact verification commands & results:**
  - Baseline `cargo test --locked --release -p oracle --test queue_growth run_q05_phase_breakdown -- --ignored --nocapture` + `run_q05_release_matrix`: exit `0` (`task-67`, `0.47s` + `45.36s`); post-`search.rs` matrix: exit `0` (`task-76`, `47.02s`).
  - Post-review `cargo test --locked -p oracle search::tests`: exit `0` (`2` passed, `0.00s`); `cargo test --locked --release -p oracle --test queue_growth -- --test-threads=4 --nocapture`: exit `0` (`3` passed, `3` ignored, `0.07s`); `run_q05_phase_breakdown`: exit `0` (`0.49s`); `hostile_v2_queue_5000` alloc recheck: exit `0` (`1,267,698` allocs, `89,623,905` peak live, `end_live = 130`).
  - `cargo check --locked --target wasm32-unknown-unknown -p chaos-wasm`: exit `0` (`0.86s`, `0` warnings).
  - `RUST_TEST_THREADS=1 CARGO_BUILD_JOBS=2 ./scripts/gate_ticket.sh` (earlier pass without `RUST_TEST_THREADS=1` failed `proxy_cmd` per `GOTCHA-032`; serial pass): exit `0` — `OK: raft-core is strictly Sans-IO.`, Clippy `-D warnings` OK (only benign `clippy.toml:13` `rand::rng` warning per `GOTCHA-003`), `PASS: All mechanical gates succeeded!`, `147` passed, `0` failed, `3` ignored (`chaos-cli`: 16 in `34.15s`, `chaos-proxy`: 13 in `0.11s`, `chaos-wasm`: 7 in `19.01s`, `oracle` lib: 63 in `19.84s`, `history_cases`: 1 in `0.10s`, `minimization`: 5 in `1.40s`, `queue_growth`: 3 in `0.30s` + 3 ignored, `reference_models`: 5 in `0.50s`, `raft-core`: 19, `real-runtime`: 4 in `0.02s`, `sim-kernel` unit: 10 in `1.88s`, `phase2_cluster`: 1 in `70.26s`).
  - `./scripts/check_determinism.sh 42 apocalypse 30s`: exit `0` — Run 1 & Run 2 Blake3: `00160bd3cd3e36e04a985c4ca6bbddb8379178160b17c0d420bf3a05c08a3fe9`.
- **Evidence:** Local Git directory `.git/ticket-evidence/Q05/reuse.json`; conversation logs `task-55.log`, `task-67.log`, `task-76.log`, `task-82.log`, `task-94.log`, `task-124.log`, `task-132.log`.
- **Remaining uncertainty / open items:** Follow-up optimizations documented in `docs/backend/queue_memory.md` (persistent queue state, `eligible` pre-sizing/arena, single-copy prep, `Rc`/`Arc` state sharing, Phase 1/forced-tail memory policy, V2 bounded failure message). Note `queue_growth.rs:1063` has one cosmetic stale comment (`power-of-two` vs `2x`-doubling). Executed `wasm32` simulation parity awaits `T38`/`T39` (`GOTCHA-028`). Next ticket: `Q06` (`Consolidate repetitive test fixtures`, Pass Q, suggested model Luna; all prerequisites `Q01`–`Q05` are now `DONE`).

## Handover — Q06: Consolidate repetitive test fixtures

- **Date / Model Used:** 2026-12-26 / Gemini Helium (suggested worker Luna)
- **Status:** DONE
- **Files Created / Modified:**
  - `crates/oracle/src/generic_models.rs` (`mod tests` only, boundary `1100`, 52 hunks) — reused `mk_op` and added typed builders (`put_op`, `get_op`, `cas_op`, `delete_op`, `acquire_op`, `release_op`, `current_owner_op`, `inc_op`, `read_counter_op`, `enqueue_op`, `dequeue_op`) plus `append_seq_reads`, `word_boundary_history`, and `hostile_overlap`; mapped all 20 prior test cases in place with identical names, parameters, and assertions (retaining raw `mk_op` only for intentionally malformed/mismatched cases).
  - `crates/oracle/src/linearizability.rs` (`mod tests` only, boundary `1247`, 16 hunks) — reused `put_op`/`get_op`/`cas_op` and added `raw_op`, `append_seq_reads`, `hostile_overlap`, and `word_boundary_history`; mapped all 18 prior test cases in place (eliminating raw `OpRecord` literals in `separates_invalid_*`/`validates_key_mismatch_*`, 3 repeated sequential-read loops, duplicated word-boundary prefix, and `hostile`/`deep` overlap loops).
  - `crates/oracle/src/raft_invariants.rs` (`mod tests` only, boundary `371`, 17 hunks) — reused `entry` and `raft_node_with_log`, added `node_view`, `follower_view`, and `follower_pair`, and mapped all 12 prior test cases in place (replacing 23 inline `NodeView { ... }` struct literals while retaining exact node IDs, terms, roles, `last_applied`, and log slices).
  - `crates/chaos-cli/src/proxy_cmd.rs` (`mod tests` only, boundary `160`, 35 hunks) — reused `pick_free_port`, `unique_dir`, `assert_pid_reaped`, and `MOCK_*_PY`; added `ZERO_CHAOS_TOML`, `VALID_KV_JSONL`, `BUGGY_LOCK_JSONL`, `ProxyTomlSpec`, `format_args_toml`, `node_toml`, `echo_node_toml`, `failing_nodes_toml`, `workload_toml`, `write_proxy_toml`, and `write_single_node_config`; mapped all 3 test functions (all E2E, fail-closed, 6/6b, hang, and 9 snapshot-ingestion sub-cases) in place.
  - `specs/STATUS.md` (`Q06` `DONE`), `docs/memory/DECISIONS.md` (`ADR-038`), `docs/memory/WORKAROUNDS_AND_GOTCHAS.md` (`GOTCHA-033`), and this handover.
- **Decisions & Gotchas Logged:** `ADR-038`, `GOTCHA-033` (zero compiler/test failures occurred in `Q06`).
- Reuse: preflight query `fn (make_node_view|node_view|write_config|base_config|mk_op|make_op|put_op|get_op|cas_op|entry\(|log_entry)|HistoryOp \{|OpRecord \{|NodeView \{|ProxyConfig|\[run\]` (126 hits in `HEAD`, receipt `.git/ticket-evidence/Q06/reuse.json`) plus `git grep` for test helpers across `crates/`; reused existing `mk_op`, `put_op`/`get_op`/`cas_op`, `entry`, `raft_node_with_log`, `pick_free_port`, `unique_dir`, `assert_pid_reaped`, and `MOCK_*_PY` without touching production code or `T28` reference modules.
- Diff: `ticket_quality.py report Q06` measured production `+0/-0`, tests `+859/-1939` (net `-1,080` lines); `git diff --cached --numstat`: `proxy_cmd.rs` `+308/-371`, `generic_models.rs` `+414/-1274`, `linearizability.rs` `+90/-98`, `raft_invariants.rs` `+47/-196`; all 120 hunks strictly at or after `#[cfg(test)] mod tests {` (`TEST_ONLY_OK`).
- Duplication: eliminated duplicate `[chaos]` block (`proxy_cmd.rs`), duplicate `valid_kv`/`buggy_lock` JSONL strings, repeated failing-node loops, repeated TOML templates, 23 `NodeView` literals, 3 sequential-read loops, word-boundary prefix duplication, hostile/deep overlap loops, and verbose `mk_op` boilerplate; intentionally retained file-local `put_op`/`get_op`/`cas_op` copies (no new shared crate module outside `Q06` scope; `minimization.rs` and `verify_cmd.rs` are outside `Q06` scope) and kept raw `mk_op` for malformed/mismatched records and zero coupling to `T28` (`reference_models.rs`/`history_cases.rs`).
- Safety: zero production edits, zero contract changes, zero Raft/Oracle semantic changes; exact test inventory matched `HEAD` (`generic_models.rs`: `20`, `linearizability.rs`: `18`, `raft_invariants.rs`: `12`, `proxy_cmd.rs`: `3`; `oracle` lib: `63`, `chaos-cli`: `16`), `assert`-line diff found `0/0` changed asserts in all 3 `oracle` files and `1/1` (`valid_ops -> VALID_KV_JSONL`) in `proxy_cmd.rs`; isolated negative-expectation checks failed with exit `101` (`raft_invariants.rs:735:9` and `generic_models.rs:2041:13`), and `check_determinism.sh` stayed `00160bd3...`.
- **Exact verification commands & results:**
  - Test-only hunk check & `git diff --check crates/`: exit `0` — `TEST_ONLY_OK` (`generic_models.rs` 52 hunks >= 1100, `linearizability.rs` 16 hunks >= 1247, `raft_invariants.rs` 17 hunks >= 371, `proxy_cmd.rs` 35 hunks >= 160).
  - Test inventory match vs `HEAD`: exit `0` — `INVENTORY_EXACT_MATCH` (`20`, `18`, `12`, `3`; `oracle lib: 63`, `chaos-cli: 16`).
  - `assert`-line diff check: exit `0` — `generic_models.rs` `0/0`, `linearizability.rs` `0/0`, `raft_invariants.rs` `0/0`, `proxy_cmd.rs` `1/1` (`valid_ops -> VALID_KV_JSONL`).
  - Isolated negative-expectation checks (`.git/ticket-evidence/Q06/neg-check`, cleaned via `trap`): `raft_invariants::tests::log_matching_requires_equal_index_and_term` failed (`NEG_RAFT_EXIT=101`, `assertion failed: oracle.check_log_matching(55, &views).is_err()`); `generic_models::tests::word_boundaries_63_64_65_and_129_ops_preserve_full_mask` failed (`NEG_GM_EXIT=101`, `invalid n=63 word-boundary history must violate`).
  - `RUST_TEST_THREADS=1 cargo test --locked -p oracle`: exit `0` (`oracle` lib: `63` in `12.05s`, `history_cases`: `1` in `0.09s`, `minimization`: `5` in `0.95s`, `queue_growth`: `3` + `3` ignored in `0.20s`, `reference_models`: `5` in `0.35s`).
  - `RUST_TEST_THREADS=1 cargo test --locked -p chaos-cli`: exit `0` (`16` passed in `33.60s`).
  - `RUST_TEST_THREADS=1 cargo test --locked --release -p oracle`: exit `0` (`oracle` lib: `63` in `3.16s`, `history_cases`: `1` in `0.05s`, `minimization`: `5` in `0.33s`, `queue_growth`: `3` + `3` ignored in `0.07s`, `reference_models`: `5` in `0.11s`).
  - `cargo check --locked --target wasm32-unknown-unknown -p chaos-wasm`: exit `0` (`0.62s`, `0` warnings).
  - `RUST_TEST_THREADS=1 CARGO_BUILD_JOBS=2 ./scripts/gate_ticket.sh`: exit `0` — `OK: raft-core is strictly Sans-IO.`, Clippy `-D warnings` OK (only benign `clippy.toml:13` `rand::rng` warning per `GOTCHA-003`), `PASS: All mechanical gates succeeded!`, `147` passed, `0` failed, `3` ignored (`chaos-cli`: 16 in `33.56s`, `chaos-proxy`: 13 in `0.10s`, `chaos-wasm`: 7 in `9.84s`, `oracle` lib: 63 in `12.02s`, `history_cases`: 1 in `0.09s`, `minimization`: 5 in `0.96s`, `queue_growth`: 3 + 3 ignored in `0.21s`, `reference_models`: 5 in `0.37s`, `raft-core`: 19 in `0.01s`, `real-runtime`: 4 in `0.02s`, `sim-kernel` unit: 10 in `1.20s`, `phase2_cluster`: 1 in `30.69s`).
  - `./scripts/check_determinism.sh 42 apocalypse 30s`: exit `0` — Run 1 & Run 2 Blake3: `00160bd3cd3e36e04a985c4ca6bbddb8379178160b17c0d420bf3a05c08a3fe9`.
- **Evidence:** Local Git directory `.git/ticket-evidence/Q06/reuse.json`; task logs `task-64.log`, `task-71.log`, `task-75.log`.
- **Remaining uncertainty / open items:** Out-of-scope test helpers remain in `crates/oracle/tests/minimization.rs` (`put_op`/`get_op`/`cas_op`), `crates/chaos-cli/src/verify_cmd.rs`, and the cosmetic stale comment at `crates/oracle/tests/queue_growth.rs:1063`. Executed `wasm32` simulation parity awaits `T38`/`T39` (`GOTCHA-028`). Next ticket: `Q07` (`Independently review the quality pass`, Pass Q, suggested model Astra; prerequisite `Q06` is now `DONE`).
