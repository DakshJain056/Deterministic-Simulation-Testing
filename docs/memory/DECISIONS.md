# Architectural Decision Records (ADR Log)

> **Purpose:** Explains *why* design choices were made so the human author and later agents understand trade-offs without reverse-engineering the code.
> **Rule:** Append new entries at the bottom. Never delete past ADRs (mark superseded if changed).

## Template
```markdown
## ADR-NNN: <Short Title>
- **Date / Ticket:** YYYY-MM-DD / TXX
- **Status:** Accepted | Superseded by ADR-MMM
- **Context:** What problem or constraint forced this choice?
- **Decision:** What exact approach did we take?
- **Alternatives Considered:** What else could we have done, and why was it rejected?
- **Consequences / Notes for Later Agents:** What must future tickets respect because of this?
```

---

## ADR-001: Compiler-Enforced Determinism via `clippy.toml`
- **Date / Ticket:** Pre-flight / Factory Setup
- **Status:** Accepted
- **Context:** In Rust DST engines, a single accidental `HashMap` or `Instant::now()` silently destroys single-seed reproducibility. Prompt rules alone can be overlooked by smaller/faster models.
- **Decision:** Enforce `disallowed-types` (`HashMap`, `HashSet`, `Instant`, `SystemTime`) and `disallowed-methods` (`rand::thread_rng`, `rand::random`) in root `clippy.toml` and run `cargo clippy --workspace --all-targets -- -D warnings` on every ticket gate.
- **Alternatives Considered:** Relying only on code review or runtime assertions. Rejected because HashMap iteration nondeterminism may only manifest sporadically across runs.
- **Consequences / Notes for Later Agents:** Always use `BTreeMap`/`BTreeSet`. Only `crates/real-runtime` and `crates/chaos-cli` wall-clock benchmark timers may use narrowly scoped `#[allow(clippy::disallowed_types)]` with an explanatory comment.

## ADR-002: 1-Based Raft Log Indexing with Sentinel Index 0
- **Date / Ticket:** Pre-flight / Factory Setup
- **Status:** Accepted
- **Context:** The Raft paper uses 1-based log indexing (`prev_log_index = 0` means empty log). Mixing 0-based `Vec` indexing with 1-based Raft indices is the #1 source of off-by-one bugs.
- **Decision:** Store log entries in `raft-core` with explicit helper methods (`last_log_index()`, `term_at(index)`, `entry_at(index)`) where index `0` is always a sentinel `(index: 0, term: 0)` and the first real entry is at index `1`.
- **Alternatives Considered:** Raw 0-based `Vec` indexing with `- 1` scattered across RPC handlers. Rejected because it is error-prone during conflict backtracking and truncation.
- **Consequences / Notes for Later Agents:** `prev_log_index = 0, prev_log_term = 0` is always valid for an empty log. Never index `self.log[raft_idx]` directly without using helper accessors.

## ADR-003: Per-Key Partitioning for Jepsen-Style Linearizability Verification
- **Date / Ticket:** Pre-flight / Factory Setup
- **Status:** Accepted
- **Context:** Global linearizability verification is NP-complete and explodes exponentially on histories with >30 concurrent operations.
- **Decision:** Because `Put`, `Get`, and `CAS` operate on single keys independently, partition `OpRecord` histories by `key` and run memoized Wing & Gong DFS independently per key over a small high-contention keyspace (`k0..k4`).
- **Alternatives Considered:** Global multi-key checker. Rejected due to exponential runtime blowup with zero extra bug-finding power for single-key KV ops.
- **Consequences / Notes for Later Agents:** Keep client workloads concentrated on 3–5 keys (`k0..k4`) so concurrency bugs collide frequently while keeping per-key verification fast (milliseconds).

## ADR-004: Nullable Trace Fields & Canonical Bug Name Ordering
- **Date / Ticket:** 2026-12-25 / T00
- **Status:** Accepted
- **Context:** `specs/contracts.md` Section 4 shows a failing, delivered-RPC trace example, while downstream crates (`oracle`, `chaos-cli`, `viewer`) also need to serialize dropped RPCs and passing traces. `BugConfig` also needed an iterable list of injectable bugs for mutation runners.
- **Decision:** Model `TraceEventKind::RpcSent::delivered_ns` as `Option<u64>`, `TraceFile::violation` as `Option<ViolationReport>`, `PartitionChange::blocked_links` as `Vec<(NodeId, NodeId)>`, and expose `BugConfig::all_bug_names()` returning the 5 injectable bug names (excluding `"none"`).
- **Alternatives Considered:** Using sentinel `0` for undelivered timestamps or omitting `violation` with `skip_serializing_if`. Rejected because JSON `null` is unambiguous for `viewer/index.html` while `Some(...)` matches the exact schema in `specs/contracts.md`.
- **Consequences / Notes for Later Agents:** Downstream crates should emit `delivered_ns: None` when `dropped == true` and `violation: None` for passing traces. `BugConfig::all_bug_names()` is safe to iterate directly in mutation suites.

## ADR-005: Payload-Agnostic Ordering & Saturating Virtual Clock in `EventQueue`
- **Date / Ticket:** 2026-12-25 / T01
- **Status:** Accepted
- **Context:** `SimEvent<P>` sits inside `BinaryHeap<Reverse<SimEvent<P>>>`, which requires `Ord` and `Eq`. Deriving `Ord` would force every future simulation payload enum (including `RaftRpc` or nested structs) to implement `Ord`.
- **Decision:** Implement `PartialEq`, `Eq`, `PartialOrd`, and `Ord` manually on `SimEvent<P>` comparing strictly `(self.timestamp_ns, self.seq_id)`. Advance timestamps via `self.now_ns.saturating_add(delay_ns)` and assert monotonicity on `pop_next`.
- **Alternatives Considered:** `#[derive(Ord)]` on `SimEvent<P>`. Rejected because `RaftRpc`/`LogEntry` contain types that shouldn't require artificial `Ord` impls, and monotonic `seq_id` already defines a unique total order.
- **Consequences / Notes for Later Agents:** Never reuse a `seq_id` or compare `SimEvent` instances from different `EventQueue` instances; callers explicitly feed canonical bytes into `record_hash_bytes` to update the Blake3 digest.

## ADR-006: Directed Link Partitions, Jittered Reordering & Single-Slot `pending` Disk Buffer
- **Date / Ticket:** 2026-12-25 / T02
- **Status:** Accepted
- **Context:** Raft safety bugs (especially `missing-fsync-vote` and split-brain quorums) depend on asymmetric reachability, out-of-order/duplicated RPCs, and losing un-`fsync`'d writes on crash without disturbing previously durable state.
- **Decision:** Model `VirtualNetwork::blocked_links` as `BTreeSet<(NodeId, NodeId)>` (never undirected pairs), clamp probabilities to `[0.0, 1.0]`, add `[max, 4*max]` jitter on reordered packets, and sample duplicate delays independently. In `VirtualDisk::fsync()`, use `self.pending.take()` so repeated `fsync()` calls with no pending write leave `durable` intact.
- **Alternatives Considered:** Undirected partition sets (cannot express one-way asymmetric links) and unconditionally overwriting `self.durable = self.pending.take()` (would wipe durable state on a spurious `fsync()`).
- **Consequences / Notes for Later Agents:** `partition_isolate` and `partition_split` insert both directions explicitly, while `block_directed` inserts only `(from, to)`. `VirtualDisk::persist` replaces `pending` cleanly as a full `PersistentState` snapshot matching `Effect::Persist`.

## ADR-007: Zero-Dependency `SplitMix64` & Bug 3/4 Reply Semantics in `raft-core`
- **Date / Ticket:** 2026-12-25 / T03
- **Status:** Accepted
- **Context:** `raft-core` needs deterministic randomized election timeouts (150–300 ms) without adding external RNG crates or violating Sans-IO rules. Bugs 3 (`missing_fsync_vote`) and 4 (`missing_term_guard`) must be reliably observable by simulation oracles instead of accidentally neutralized by extra `Fsync`s or term echoes.
- **Decision:** Embed a tiny `SplitMix64` PRNG in `crates/raft-core/src/state.rs`, mixed with `node_id * 0x9E37_79B9_7F4A_7C15` so peers given a shared seed diverge. When `RequestVote` both advances term and grants a vote, emit a single `Effect::Persist` and skip `Effect::Fsync` if `bugs.missing_fsync_vote` is true. When `bugs.missing_term_guard` accepts a stale-term `AppendEntries`, reply with `term = rpc_term` (not `self.current_term`) and `success = true` without lowering `self.current_term`.
- **Alternatives Considered:** Adding `rand_chacha` to `raft-core` (rejected to keep `raft-core` minimal: only `serde`), or echoing `self.current_term` on Bug 4 replies (rejected because the stale leader would immediately step down and mask the bug).
- **Consequences / Notes for Later Agents:** T04 must preserve `reply_term = if is_stale_bug { term } else { self.current_term }` when extending `handle_append_entries` with full log replication and conflict backtracking.

## ADR-008: Stale-Safe `match_index`, Non-Destructive Truncation & Bug 5 Gap Safety
- **Date / Ticket:** 2026-12-25 / T04
- **Status:** Accepted
- **Context:** Under network reordering and duplicates, naive Raft `AppendEntries` handlers can truncate an already-replicated suffix, regress `match_index`, or commit unverified trailing entries. Bug 5 (`unordered_commit`) sends entries with log gaps that would panic `RaftLog::push`'s contiguity assertion if appended blindly.
- **Decision:** On follower `AppendEntries`, only truncate at the first `(index, term)` mismatch, persist/fsync only when the log changed, and compute both `AppendEntriesReply::match_index` and the `leader_commit` clamp from `last_new_index = prev_log_index + entries.len()`. On leader replies, update `match_index[from]` monotonically and clamp backtracked `next_index[from]` to `[match_index[from] + 1, last_log_index + 1]`. Under `bugs.unordered_commit`, apply incoming entries directly to `kv` / `last_applied` and only push into `RaftLog` when contiguous.
- **Alternatives Considered:** Reporting `self.log.last_log_index()` in `AppendEntriesReply::match_index` (rejected because out-of-order RPCs can falsely claim newer unmatched entries) or skipping `debug_assert_eq!` in `RaftLog` (rejected because strict contiguity catches real Raft bugs).
- **Consequences / Notes for Later Agents:** T05 can call `apply_committed_entries(out)` right after advancing `self.commit_index` in both leader and follower handlers, reusing `apply_kv_command`.

## ADR-009: Watermark `ReadIndex` & Empty-Key No-Op Entry on `become_leader`
- **Date / Ticket:** 2026-12-25 / T05
- **Status:** Accepted
- **Context:** A newly elected Raft leader must commit an entry from its own term before serving linearizable reads (Raft §8), even under read-only traffic. However, the locked `KvCommand` contract in `specs/contracts.md` has no `Noop` variant, and lossy networks can drop individual `ReadIndex` heartbeats.
- **Decision:** On `become_leader`, append a sentinel `KvCommand::Get { key: "" }` (`req_id: 0, client_id: 0`), record `leader_noop_index`, persist/fsync, and replicate it. For `Get(k)` (when `!bugs.stale_leader_read`), assign a monotonic `read_round` watermark, set `read_index = commit_index.max(leader_noop_index)`, attach the latest active `read_round` to every `AppendEntries` RPC, count any `current_term` reply with `reply.read_round >= r` as an ack for round `r` (even on log mismatch), and reply once `acks.len() >= quorum && last_applied >= read_index`. Abort `pending_writes` and `pending_reads` with `KvResult::NotLeader` on `step_down` or role loss.
- **Alternatives Considered:** Adding `KvCommand::Noop` (rejected to avoid breaking the locked `specs/contracts.md` wire schema) or requiring a client write after failover before serving reads (rejected because read-only traffic would stall indefinitely).
- **Consequences / Notes for Later Agents:** `apply_kv_command` treats `KvCommand::Get { key: "" }` as a pure no-op. In `T07`/`T08`, `StateMachineSafety` can compare `log[i].cmd` normally across nodes, and linearizability should only record external client ops (not `req_id == 0` no-ops).

## ADR-010: Pre-Generated Fault Schedules, `ClientWorkload` Redirect Semantics & `SimObserver` Hook
- **Date / Ticket:** 2026-12-25 / T06
- **Status:** Accepted
- **Context:** `T06` must support deterministic fault masking for delta debugging (`T09`), linearizability-safe retries over lossy/partitioned clusters, and future white-box oracle/trace attachment (`T07`–`T10`) without introducing a cyclic dependency (`oracle` already depends on `sim-kernel`).
- **Decision:** Pre-generate the entire `Vec<ScheduledFault>` from `seed ^ CHAOS_SEED_SALT` with stable sequential `fault_id: usize` entries so inserting IDs into `SimConfig::disabled_faults` skips faults without perturbing RNG draws or other fault timestamps. Model `NotLeader` replies as retries under the same `op_id` with a fresh `req_id` and 50 ms backoff, while timeouts finalize the `OpRecord` as indeterminate (`complete_ns: None`, `result: None`). Expose `SimObserver` in `runner.rs` (defaulting to `()`) returning `Result<(), ViolationReport>` from `on_step_complete`.
- **Alternatives Considered:** Generating faults lazily from the shared `EventQueue` RNG (rejected because masking one fault would shift later RNG draws during `--shrink`) or coupling `sim-kernel` directly to `oracle` (rejected due to cyclic crate dependencies).
- **Consequences / Notes for Later Agents:** `T07`–`T09` can implement `SimObserver` directly and call `run_simulation_with_observer(&cfg, &mut observer)`. Heal-window liveness probes use `HEAL_PROBE_CLIENT_ID = u64::MAX` and are excluded from `SimOutcome::history`.

## ADR-011: Incremental White-Box History, Gap-Apply Detection & `OracleObserver` Composition
- **Date / Ticket:** 2026-12-25 / T07
- **Status:** Accepted
- **Context:** `WhiteBoxOracle` runs after every single simulation step across 10k+ events, so naively cloning full logs or re-scanning committed entries on every step would worsen `O(N^2)` overhead (`GOTCHA-004`). Additionally, Bug 5 (`unordered_commit`) can advance `last_applied` beyond `log.len()` when entries skip a gap (`ADR-008`), and trace recording must stay decoupled from invariant checks while keeping passing-run memory bounded.
- **Decision:** Keep `WhiteBoxOracle` separate from `TraceRecorder` and compose both in `OracleObserver` (`SimObserver`). Compare `LeaderAppendOnly` prefixes in-place and `.extend_from_slice` only new entries; track `checked_applied: BTreeMap<NodeId, LogIndex>` (resetting to index `1` if `last_applied < prev_checked` after a node restart); treat `last_applied > log.len()` as an immediate `StateMachineSafety` violation; and let `TraceRecorder::with_max_events` cap stored `TraceEvent`s while continuing to feed every event into the rolling `Blake3` hasher. Force-record all live node snapshots right before returning `Err(ViolationReport)`.
- **Alternatives Considered:** Merging oracle checks into `TraceRecorder` (rejected to keep serialization and consensus assertions cleanly testable independently) or skipping `last_applied > log.len()` (rejected because Bug 5 gap applies would otherwise go undetected until a later conflicting contiguous apply).
- **Consequences / Notes for Later Agents:** `T08`/`T09`/`T10` can plug `OracleObserver` straight into `sim_kernel::run_simulation_with_observer` and combine white-box failures with post-run linearizability checks from `SimOutcome::history`.

## ADR-012: Zero-Build Canvas Architecture, Honest Fallback Demos & Pass-D Label Layout
- **Date / Ticket:** 2026-12-25 / T12
- **Status:** Accepted
- **Context:** `viewer/index.html` must run directly on GitHub Pages and via `file://` with zero npm/build step or CDN dependencies, adhere strictly to `specs/contracts.md` Section 4, handle dense Raft traces smoothly, and remain useful before `T10`/`T13` export real `viewer/samples/*.json` files.
- **Decision:** Build a single self-contained HTML/CSS/Canvas file using warm parchment styling, safe DOM builders (zero `innerHTML`), binary-search viewport culling, precomputed partition/crash intervals, per-node snapshot lookup (latest `<= t` with a "Jump to closer snapshot" action), and a priority-ordered Pass-D screen-space collision-avoiding label pass drawn above arrows. Quick-load buttons fetch `samples/figure8.json` and `samples/stale_leader_read.json` first and fall back to clearly badged `DEMO FALLBACK` traces on `file://` or HTTP 404.
- **Alternatives Considered:** SVG DOM rendering (degrades on thousands of RPC arrows) or external chart/font CDNs (breaks offline/`file://` zero-build guarantee) or omitting fallback traces (leaves a blank screen before `T13`).
- **Consequences / Notes for Later Agents:** `T13` can drop real exported `viewer/samples/figure8.json` and `viewer/samples/stale_leader_read.json` in place with zero changes to `viewer/index.html`; the viewer automatically switches its source badge from `Demo Fallback` to the loaded filename.

## ADR-013: Post-Swap `CasResult::current`, Dead-Write Fixed-Point Pruning & Causal-Witness Minimization
- **Date / Ticket:** 2026-12-25 / T08
- **Status:** Accepted
- **Context:** `SingleKeyModel` must match the live `raft-core` KV state machine across real simulation histories, stay tractable with many timed-out writes under `BTreeSet` memoization (`GOTCHA-002`, zero `HashSet`), and emit minimal yet human-readable counterexamples on failure.
- **Decision:** Model `CasResult::current` as post-swap `Some(new_value)` on `swapped: true` (matching `raft-core/src/node.rs:642-645`, `sim-kernel/src/client.rs:364-366`, and `phase2_cluster.rs:169-174`). Use word-packed `Vec<u64>` bitsets in `BTreeSet<(Vec<u64>, Option<String>)>`, enforce strict real-time order via `j.invoke_ns <= min_complete`, compute a fixed-point `referenced_values` set (including `expected` of swapping completed `CAS`es and chaining backwards through incomplete `CAS`es) to soundly prune unobserved incomplete writes, and preserve sole writers for observed/expected values during greedy counterexample minimization.
- **Alternatives Considered:** Returning pre-swap `expected` in `SingleKeyModel` (would false-positive every successful Raft `CAS`), or naive subset minimization (would drop the stale writer in `stale-leader-read` traces or drop `Put(init)`/`Cas1` in double-`CAS` failures).
- **Consequences / Notes for Later Agents:** `T09`/`T10`/`T13` can pass `SimOutcome::history` straight into `oracle::check_linearizability`. If `CasResult` semantics are ever changed to pre-swap, update `node.rs`, `client.rs`, `phase2_cluster.rs`, and `linearizability.rs` together.

## ADR-014: Fixed `duration_ns` During `ddmin`, Cached Chunk-First Shrinking & Post-Shrink Trace Truncation
- **Date / Ticket:** 2026-12-25 / T09
- **Status:** Accepted
- **Context:** Shrinking must isolate a 1-minimal `ChaosAction` fault mask reproducing the exact same `ViolationReport::oracle` while keeping `fault_id` stability (`ADR-010`) and producing compact `TraceFile`s for `viewer/index.html`.
- **Decision:** Keep `SimConfig::duration_ns` fixed across all `ddmin` replays, verify trailing faults (`timestamp_ns > V.timestamp_ns`) can be disabled before locking them into `base_disabled`, run Zeller `ddmin` (empty set first, then isolated chunks starting at `n = 2`, then complements, memoized via `BTreeSet<Vec<usize>>`), use `TraceRecorder::with_max_events(0)` during trial runs to keep `Blake3` identical without storing `TraceEvent`s, and truncate `trace_file.events` / `metadata.duration_ns` to `V.timestamp_ns + 500ms` only after the final shrunk replay.
- **Alternatives Considered:** Shortening `SimConfig::duration_ns` to `V.timestamp_ns + 500ms` inside `ddmin` (breaks `generate_fault_schedule` — see `GOTCHA-009`), or running only pairwise/single removal without chunk isolation (slower on long fault lists).
- **Consequences / Notes for Later Agents:** `T10`'s `--shrink` flag can call `oracle::shrink(&cfg)` directly and serialize `result.trace_file`. Both `WhiteBoxOracle` and `Linearizability` violations are supported transparently via `run_with_oracles`.

<a id="adr-015-cli-metrics"></a>

## ADR-015: `MetricsObserver` Wrapping, Trace-Hash CLI Contract & Exit-Code Semantics
- **Date / Ticket:** 2026-12-25 / T10
- **Status:** Accepted
- **Context:** `chaos-cli` must run parallel multi-seed fuzzing and 5-bug mutation benchmarks with low memory overhead while measuring leader failover times, commit latencies, and both white-box/black-box oracles without modifying `sim-kernel` or `oracle`, and must expose a deterministic `--print-hash-only` contract for `./scripts/check_determinism.sh`.
- **Decision:** Wrap `OracleObserver` (backed by `TraceRecorder::new().with_max_events(0)`) inside a CLI-local `MetricsObserver` that records leaderless failover gaps (`>=1 -> 0 -> >=1` live leaders after initial election, ignoring initial bootstrap and reporting `N/A` when zero failovers occur). Print `TraceRecorder::blake3_hash()` for `--print-hash-only` so it matches `TraceFile::metadata.blake3_hash`, isolate `std::time::Instant` in a single `WallTimer` struct with `#[allow(clippy::disallowed_types)]` (`ADR-001`), exit `1` from `fuzz` on any safety/linearizability/liveness failure (always picking the lowest failing seed deterministically), and exit `0` from `replay` (including `--shrink`/`--export-trace`) and `benchmark-mutations` when execution succeeds.
- **Alternatives Considered:** Adding failover metrics inside `sim-kernel` (violates `T10`'s `crates/chaos-cli`-only ownership), printing `SimOutcome::blake3_hash` (would differ from `TraceFile::metadata.blake3_hash`), or exiting non-zero from `replay` on an intentionally replayed bug (breaks export pipelines).
- **Consequences / Notes for Later Agents:** `T13` can run `chaos-cli fuzz`, `chaos-cli replay --shrink --export-trace`, and `chaos-cli benchmark-mutations` directly in `--release`. Note that `replay` exits `0` even when displaying a violation; check `fuzz` exit status or `TraceFile::violation` in automation.

<a id="adr-015-real-runtime"></a>

## ADR-015: `PeerFrame` Envelope, Two-Phase `FileStore` & Self-Contained DST Baseline in `real-runtime`
- **Date / Ticket:** 2026-12-25 / T11
- **Status:** Accepted
- **Context:** `T11` wraps `raft-core::RaftNode` in real Tokio TCP and `File::sync_all()` without modifying `specs/contracts.md` or `crates/real-runtime/Cargo.toml`, while reporting an empirical DST-vs-TCP ratio with zero fabricated numbers. `RequestVoteReply` and `AppendEntriesReply` omit the sender's `NodeId` on the wire, and `RaftNode` requires `Input::Message { from, rpc }`.
- **Decision:** Wrap peer RPCs in a `u32` BE length-prefixed JSON `PeerFrame { from, rpc }` envelope (16 MiB cap) on `--listen` (falling back to self's entry in `--peers`), keep client `KvCommand`/`Status` traffic on a separate `--client-addr` listener, implement crash-atomic persistence as `Effect::Persist` → write `state.json.tmp` and `Effect::Fsync` → `file.sync_all()` + `rename` + `dir.sync_all()`, manage child OS processes with a `Drop`-guarded `ClusterGuard`, and run an in-process single-threaded `RaftNode` virtual-clock baseline inside `bench-cluster` for an honest measured DST-vs-TCP ratio.
- **Alternatives Considered:** Adding `sim-kernel` to `crates/real-runtime/Cargo.toml` (rejected to keep `real-runtime` independent of the simulator and avoid `Cargo.toml`/`Cargo.lock` churn), multiplexing client and peer traffic on one port (rejected to keep peer RPC framing clean and isolate client timeouts), or hardcoding a DST speedup figure (forbidden by zero-trust rules).
- **Consequences / Notes for Later Agents:** Standalone `real-runtime node` proves `raft-core` runs cleanly with zero simulator crates. `bench-cluster` explicitly labels its DST comparison as an in-process baseline (omitting virtual disk/chaos/oracle overhead); `T13` should pair it with full `chaos-cli` (`T10`) measurements for `README.md`.

## ADR-016: Replay-Reconstructed Write Dedup, Isolated Bug 1, Dirty-Disk Power Loss & `RaftLog::version()`
- **Date / Ticket:** 2026-12-25 / T13 (approved prerequisite fixes)
- **Status:** Accepted
- **Context:** Running `T13`'s full verification exposed 4 real blockers outside `T13`'s initial file list: (1) non-idempotent `Put`/`Cas` retries (`GOTCHA-010`) failing 11/100 clean `apocalypse` 60s seeds, (2) `minimize_conflict` dropping indeterminate writes during prefix slicing (`seed=52`), (3) `become_leader`'s §8 no-op masking Bug 1 (`figure8`, 0/500 safety hits) and coarse 800–3200 ms crashes masking Bug 3 (`missing-fsync-vote`, 0/500), and (4) redundant full-log scans in `WhiteBoxOracle::check_step`.
- **Decision:** Keep `specs/contracts.md` untouched: (a) keep `req_id` constant across `ClientWorkload` `NotLeader` retries with a separate `timeout_id` and maintain `client_write_results: BTreeMap<(u64, u64), KvResult>` in `RaftNode` rebuilt during `apply_committed_entries`; (b) in `minimize_conflict`, retain all indeterminate writes with `invoke_ns <= cutoff_ns`; (c) under `bugs.figure8`, omit the no-op sentinel while keeping `leader_noop_index = self.log.last_log_index()` so `ReadIndex` stays safe; (d) trigger a bug-agnostic 40–150 ms `DirtyReboot` power-loss crash (50%, max 2 crashed) in `CrashRecovery`/`Apocalypse` only when `disk.has_pending()` is true after `step()`; and (e) add `RaftLog::version()` (excluded from `PartialEq`) so `WhiteBoxOracle::check_step` skips unchanged logs and resets via `invalidate_node` on crash/restart.
- **Alternatives Considered:** Changing `PersistentState` or `KvCommand` (breaks locked `specs/contracts.md`), branching chaos on `config.bugs` (dishonest), or weakening linearizability checks (hides real bugs).
- **Consequences / Notes for Later Agents:** Clean Raft always fsyncs before returning from `step()`, so `DirtyReboot` never fires or draws RNG on clean runs (preserving `seed=42`'s Blake3 digest `00160bd3...`). All 5 historical Raft bugs now trigger organically under `apocalypse` 60s (`5/5` caught, `0/0/0` across 10,000 clean seeds).

## ADR-017: V2 Generic Sequential Models — Pre-Swap `Cas`, Re-Entrant `Lock` & Unshrunk Checker API
- **Date / Ticket:** 2026-12-25 / T14
- **Status:** Accepted
- **Context:** Option 2 (`specs/contracts_v2.md` Section 1) adds 5 language-agnostic sequential models (`Kv`, `Register`, `Lock`, `Counter`, `Queue`) without touching V1 `T00`–`T13` APIs. `examples/sample_valid_kv.jsonl` line 4 encodes `CasResult { swapped: true, current: "v2" }` (pre-swap `expected`), contrasting with V1 `raft-core`/`SingleKeyModel` (`current: Some(new_value)`, `ADR-013`). `T14` also leaves `Lock::Acquire` re-entrancy to be documented.
- **Decision:** Implement V2 `Kv` `Cas` with standard pre-swap `compareAndExchange` semantics (`current: cur.clone()` on both `swapped: true` and `false`), implement `Lock::Acquire { owner }` as re-entrant (`Bool { ok: true }` iff `None` or `Some(owner)`), use `i64::checked_add` for `Counter::Inc`, prune only provably unobservable indeterminate ops (never pruning `Delete`, `Dequeue`, `Lock`, or `Counter` ops), skip no-op indeterminate transitions (`next_state == state`) in DFS, keep `check_generic_linearizability` unshrunk, and reuse `shrinker::ddmin` in `history_shrinker::shrink_history` (skipping `BudgetExceeded`).
- **Alternatives Considered:** Reusing V1 post-swap `CasResult::current` (fails `examples/sample_valid_kv.jsonl`), changing V1 `raft-core` to pre-swap (breaks `T00`–`T13` contracts/tests), non-re-entrant locks (diverges from `T14.md` line 19), or auto-shrinking inside `check_generic_linearizability` (hides original op count from `T15`'s `--shrink` CLI).
- **Consequences / Notes for Later Agents:** `T15` (`chaos-cli verify`) should call `parse_jsonl_history` + `check_generic_linearizability` and invoke `shrink_history` when `--shrink` is set. Do not copy `SingleKeyModel`'s post-swap `Cas` rule into V2 `generic_models`.

## ADR-018: `chaos-cli verify` Exit Codes, Testable `execute_verify` & Offline HTML Report
- **Date / Ticket:** 2026-12-25 / T15
- **Status:** Accepted
- **Context:** Option 2 needs a CI-ready CLI (`specs/contracts_v2.md` Section 1) with strict exit codes (`0` valid, `1` violation, `2` invalid input/model/IO), an ASCII interval timeline, optional shrunk JSON output, and a standalone zero-server HTML report, while staying strictly inside `crates/chaos-cli/src/{verify_cmd,main}.rs`.
- **Decision:** Keep `run_verify` as a thin `ExitCode::from(execute_verify(...))` wrapper so unit tests assert exact `u8` codes (`0`/`1`/`2`) alongside `Cli::try_parse_from`; reuse `pub(crate) WallTimer` from `main.rs`; render a 40-column monospace ASCII timeline; and generate a self-contained HTML artifact using inline parchment CSS, safe DOM builders (zero `innerHTML`, zero external URLs), HTML escaping, and `<\/`/`<!--` script-tag JSON escaping.
- **Alternatives Considered:** Adding a separate `tests/verify_cli.rs` file (expands outside `T15.md`'s listed files) or using `innerHTML` templating / CDN assets (violates offline zero-server and XSS-safety conventions from `ADR-012`).
- **Consequences / Notes for Later Agents:** `T17` (`proxy-test`) and CI workflows (`T20`) can invoke `chaos-cli verify` directly and rely on exit codes `0`/`1`/`2` plus standalone HTML artifacts.

## ADR-019: Protocol-Agnostic `ProxyMesh` Design — `watch` Policy Epochs, `Duration::ZERO` RST & Peer Address Registry
- **Date / Ticket:** 2026-12-25 / T16
- **Status:** Accepted
- **Context:** Option 3 (`specs/contracts_v2.md` Section 2) requires a protocol-agnostic Tokio TCP proxy that breaks long-lived active streams immediately on partition/blackhole activation, enforces asymmetric `block_link(from, to)`, and injects seeded latency/drops without modifying `raft-core`, `sim-kernel`, or `oracle`.
- **Decision:** Keep `chaos-proxy` free of Raft/oracle dependencies (`run.model` validated only as non-empty string; `workload` is `Option<WorkloadSpec>`). Hold `FaultState` behind `std::sync::RwLock` (never held across `.await`) paired with a `tokio::sync::watch<u64>` policy epoch and `watch<bool>` shutdown channel so synchronous mutators (`isolate_node`, `block_link`, `set_blackhole`, `heal_all`, `shutdown`) immediately wake idle and delayed single-task bidirectional relays. Use `tokio::time::Instant` (zero `#[allow(clippy::disallowed_types)]`), `ChaCha8Rng` derived per connection from `(seed, conn_id)`, `SO_LINGER(Duration::ZERO)` TCP RST on fault/partition drop, `Drop` + `stop().await` cleanup, and an optional `register_peer_addr(SocketAddr, node_id)` map for directed `block_link(from, to)` attribution.
- **Alternatives Considered:** Inspecting wire frames to infer `from` (violates protocol-agnosticism), adding `socket2` to `Cargo.toml` just for `SO_LINGER` (unnecessary dep churn), or polling partitions on a timer (leaves active streams hanging past activation).
- **Consequences / Notes for Later Agents:** `T17` (`ProcessNemesis` + `chaos-cli proxy-test`) can call `ProxyMesh` mutators synchronously from async tasks or cleanup guards; if directed link rules are needed against ephemeral source ports, bind/register peer source addresses (otherwise `isolate_node` and `set_blackhole` break all traffic to/from the target node immediately).

## ADR-020: PID-Reuse-Safe RAII `ProcessGuard`, Tokio Ownership in `chaos-proxy` & `execute_verify` Reuse
- **Date / Ticket:** 2026-12-25 / T17
- **Status:** Accepted
- **Context:** `T17` needs deterministic `SIGKILL` + restart scheduling, guaranteed cleanup of all child processes (normal exit, error, panic unwind, future cancellation, `SIGINT`), and `chaos-cli proxy-test --config <chaos.toml>` reusing Option 2's linearizability verifier without pulling Tokio into `chaos-cli/Cargo.toml` or duplicating verifier/HTML logic.
- **Decision:** Keep the Tokio runtime inside `chaos-proxy::run_session_blocking` so `chaos-cli/Cargo.toml` only adds `chaos-proxy`. Model each spawned node and optional workload in `ProcessGuard` as a `ManagedChild { child, pid, reaped }` that checks `try_wait()` before signaling and never signals raw saved PIDs after reaping, killing workload first and then all nodes idempotently in `Drop`. Race every wait point against `tokio::signal::ctrl_c()` (returning exit code `130` after cleanup). Expose `pub(crate) fn execute_verify` in `verify_cmd.rs` so `proxy_cmd.rs` reuses Option 2's exact verification/shrink/HTML pipeline (returning `0` valid, `1` violation, `2` missing workload output/config/parse error; skipping verification with a notice only when `[workload]` is omitted and `ops_log` does not exist).
- **Alternatives Considered:** Adding `tokio` directly to `chaos-cli` (unnecessary crate dependency expansion), storing raw PIDs for `kill -9` in `Drop` (PID-reuse hazard after reaping), or copying `verify_cmd` logic into `proxy_cmd`.
- **Consequences / Notes for Later Agents:** `chaos-proxy` and `chaos-cli proxy-test` never leave orphaned/zombie direct child processes across normal exits, panics, errors, or `SIGINT`. Note that `child.kill()` targets direct children; multi-process wrapper commands should `exec` their server binary. Option 3 (`T16`–`T17`) is complete; `T18` starts Option 4 (`crates/chaos-wasm`).

## ADR-021: `chaos-wasm` Target-Scoped `getrandom/js`, `try_new` Native Constructor & Dual Batch/Interactive Modes
- **Date / Ticket:** 2026-12-25 / T18
- **Status:** Accepted
- **Context:** `crates/chaos-wasm` compiles `raft-core`, `sim-kernel`, and `oracle` to `wasm32-unknown-unknown` via `#[wasm_bindgen]`. Transitive dep `rand_core 0.6.4` (pulled by `sim-kernel` -> `rand`/`rand_chacha`) depends on `getrandom 0.2.17`, which fails on `wasm32-unknown-unknown` without feature `"js"`. Additionally, `JsValue::from_str` panics on native targets during `cargo test --workspace`, `EventQueue` lacks a peek API for stepping, and `shrink_and_export` returns `String` rather than `Result<String, JsValue>` per `specs/contracts_v2.md` Section 3.
- **Decision:** Enable `getrandom = { version = "0.2", features = ["js"] }` strictly under `[target.'cfg(target_arch = "wasm32")'.dependencies]` in `crates/chaos-wasm/Cargo.toml`; expose pure-Rust `WasmChaosLab::try_new(...) -> Result<Self, String>` wrapped by `#[wasm_bindgen(constructor)] pub fn new(...) -> Result<WasmChaosLab, JsValue>`; keep `run_duration_ms` and `shrink_and_export` wired straight to `oracle::run_with_oracles` / `oracle::shrink` (returning JSON `{"error":"..."}` if shrinking a non-failing seed); and back `step_ms` + manual fault controls (`isolate_leader`, `kill_node`, `restart_node`, `heal_all`) with an `InteractiveCluster` using a `Pause` sentinel event, `node_epoch` timer fencing (`GOTCHA-005`), `DirtyReboot` (`GOTCHA-013`), and live post-step linearizability checks.
- **Alternatives Considered:** Adding `peek_next()` to `sim-kernel` (expands beyond `T18.md`'s 3-file scope), enabling `getrandom/js` unconditionally (unnecessary on non-wasm targets), or returning a plain non-JSON string from `shrink_and_export` on error (breaks `JSON.parse` callers in `T19`).
- **Consequences / Notes for Later Agents:** `T19` (`viewer/index.html`) can call `JSON.parse(...)` unconditionally on `run_duration_ms`, `step_ms`, and `shrink_and_export` (checking `data.error` for non-failing shrink attempts). `isolate_leader` is a no-op when leaderless; `heal_all` clears partitions/blackholes/clock skew and restarts any crashed nodes. Native tests should use `WasmChaosLab::try_new`.

## ADR-022: Dual-Mode `viewer/index.html` — Optional Dynamic WASM Import, Honest History Mode & Sub-`µs` Scale
- **Date / Ticket:** 2026-12-25 / T19
- **Status:** Accepted
- **Context:** `T19` upgrades `viewer/index.html` into a dual-mode **Live WASM Chaos Lab + Universal Trace/History Inspector** while remaining 100% zero-build, offline/`file://`-safe, free of external URLs/`innerHTML`, and usable before `viewer/pkg/chaos_wasm.js` is built. Option 2 sample histories (`examples/sample_*.jsonl`) also use nanosecond timestamps (`100..950 ns`) rather than Raft's millisecond scale.
- **Decision:** Keep a single self-contained HTML/CSS/Canvas file with two tabs (`Live WASM Chaos Lab`, `Universal Inspector`). Probe `./pkg/chaos_wasm.js` via dynamic `import()` only over HTTP (skip on `file://`), instantiate `WasmChaosLab` with `BigInt` for `u64` args (`seed`, `duration_ms`, `delta_ms`) and `Number` for `u32` (`node_id`), free replaced instances via `.free()`, handle `{"error": "..."}` JSON payloads per `ADR-021`, and auto-switch to pre-loaded `Universal Inspector` samples with an amber fallback banner when unavailable. Auto-detect Raft `TraceFile` JSON, `HistoryOp[]` JSON, and NDJSON `.jsonl` in `parseInputContent`; render `HistoryOp` swimlanes with greedy track packing (`By Key` default, `By Client` toggle), key filters, indeterminate dashed `?` bars, overlap window shading, and honest `HISTORY` status messaging pointing to `chaos-cli verify`.
- **Alternatives Considered:** Static `<script>` import of `pkg/chaos_wasm.js` (crashes viewer when unbuilt or opened via `file://`), embedding a JS Wing & Gong solver (duplicates `oracle` and risks semantic divergence), or clamping history durations to `1 ms` (flattens `100..950 ns` traces to `0 µs`).
- **Consequences / Notes for Later Agents:** `T20` (GitHub Pages deploy) can run `./scripts/build_wasm_viewer.sh` to populate `viewer/pkg/` and `viewer/index.html` will automatically boot directly into live interactive WASM mode with zero HTML edits.

## ADR-023: GitHub Actions CI, Root Pages WASM Deployment & Tool-Positioned README
- **Date / Ticket:** 2026-12-25 / T20
- **Status:** Accepted
- **Context:** `T20` packages the V1+V2 workspace as a public developer tool with CI verification, automated WASM browser deployment, and a README that positions `chaos-cli` against Porcupine/Toxiproxy/Jepsen without losing `T13`'s empirical Raft benchmarks.
- **Decision:** Keep `.github/workflows/ci.yml` as a single cached job (`dtolnay/rust-toolchain@stable` with `clippy` + `wasm32-unknown-unknown`, `Swatinem/rust-cache@v2`) running `gate_ticket.sh`, `check_determinism.sh`, `cargo check --target wasm32-unknown-unknown -p chaos-wasm`, and `chaos-cli verify examples/sample_valid_kv.jsonl --model kv` (reusing the `--release` binary built by `check_determinism.sh`). In `.github/workflows/pages.yml`, install `wasm-pack` via the official RustWasm `init.sh` installer, invoke `./scripts/build_wasm_viewer.sh`, verify required `viewer/` assets, deploy `viewer/` directly at the site root (`https://dakshjain056.github.io/Deterministic-Simulation-Testing/`) with `pages: write` / `id-token: write` and `cancel-in-progress: false`, and run on `push` to `main` + `workflow_dispatch`. Upgrade `README.md` with the 3-in-1 tool pitch, honest comparison table, 30-second quickstarts (noting V2 pre-swap `Cas`), and verbatim preservation of all `T13` tables (`28/28` lines matched).
- **Alternatives Considered:** Installing `wasm-pack` via `cargo install` (adds minutes of CI build time), deploying repo root instead of `viewer/` (exposes unrelated files and breaks `./pkg/chaos_wasm.js` resolution), or rewriting `T13` benchmark summaries (violates zero-trust preservation).
- **Consequences / Notes for Later Agents:** In GitHub repository settings, ensure Pages **Source** is set to **GitHub Actions** once pushed so `deploy-pages@v4` publishes live at `https://dakshjain056.github.io/Deterministic-Simulation-Testing/`. All planned tickets `T00`–`T20` are complete.

## ADR-024: Freeze the backend baseline and scope each ticket

- **Date / Ticket:** 2026-12-26 / T21
- **Status:** Accepted
- **Decision:** Pin baseline evidence to the audited commit and lockfile. Record fresh runs separately from historical audit observations. Use the board for ownership and the selected card for the write scope and gates. Give the existing ADR-015 entries [CLI](#adr-015-cli-metrics) and [runtime](#adr-015-real-runtime) aliases while keeping their original headings and text.
- **Alternatives considered:** Treating the historical audit observations as current checks would obscure unavailable artifacts. Renumbering either ADR-015 would change existing references. Shipping the full draft queue in T21 would exceed the selected card's scope.

## ADR-025: Independent backend versions and legacy readers

- **Date / Ticket:** 2026-12-26 / T22
- **Status:** Accepted for producer implementation in the designated tickets
- **Context:** The baseline replay can exit 0 with a known violation. Legacy traces do not establish coverage or dispatch, and V1 and V2 histories disagree on successful CAS result semantics.
- **Decision:** Version verdict, session, execution, fault and evidence independently. Preserve established readers and export new representations separately. Reject unsupported explicit versions and record missing evidence as unknown. Reserve execution version 1 for portable sampling of the historical stream topology and version 2 for isolated streams in the shared simulation session. Use per-node election derivation and an explicit generation.
- **Alternatives considered:** A single version across all outputs couples incompatible release cycles. Adding new event tags or semantic fields to the legacy trace can invalidate readers or misstate historical evidence. Splitting RNG streams during the portable sampler change would obscure the source of replay differences.
- **Consequences:** Producer tickets implement and test their applicable boundaries. The [registry](../../specs/backend_versions.md) assigns owners and compatibility gates. No runtime, Rust type, wire or durable-state implementation changed in T22.

## ADR-026: Fail-Closed Proxy Sessions, Run-Owned `ops.jsonl` & Explicit `RunMode`

- **Date / Ticket:** 2026-12-26 / T23
- **Status:** Accepted
- **Context:** Pre-T23 `chaos-proxy` and `chaos-cli proxy-test` returned exit `0` across failing startup nodes, startup timeouts, stale valid `ops_log` files, empty files, non-zero/signaled/hung workloads, and omitted `[workload]` configs. `ProcessGuard::has_live_workload` also re-polled `try_wait()`, allowing terminal workload statuses to be dropped.
- **Decision:** Add additive `#[serde(default)]` fields `run.mode: RunMode` (`verify` default requiring `[workload]`; explicit `infra-only` forbidding `[workload]`) and `run.startup_timeout_ms` (`1500` ms default) to `RunConfig`. In `run_session`, validate config up front, create an atomic `0o700` per-run directory with `ops.jsonl`, pass the exact path via `CHAOS_OPS_LOG` and `resolve_workload_args` (`{ops_log}` and exact/suffix `=` matches for `run.ops_log`), require TCP readiness and live node processes for all modes, latch the first terminal workload `ExitStatus` in `ProcessGuard`, tear down all direct children and `ProxyMesh` on every exit path before returning, reject missing/symlink/hardlink/0-byte artifacts in `chaos-proxy`, and reject 0-op or 0-completed-op histories in `proxy_cmd`. Map `InvalidConfig`/parse errors to exit `2`, infrastructure/readiness/workload/artifact failures to exit `4`, `SIGINT` to `130`, violations to `1`, and print `INFRASTRUCTURE-ONLY` on successful `infra-only` runs.
- **Alternatives Considered:** Deleting/reusing `cfg.run.ops_log` (risks destroying user files or racing concurrent runs), keeping `workload: None` as an implicit pass (conflates omitted config with verification), or pulling `oracle` into `chaos-proxy` for completed-op counting (breaks `ADR-019` protocol-agnosticism).
- **Consequences / Notes for Later Agents:** `examples/chaos.toml` omits `[workload]` and `run.mode`, so `proxy-test --config examples/chaos.toml` now exits `2` rather than falsely exiting `0` (doc alignment belongs to `T68`). `T53`–`T57` build transactional startup/shutdown and broader session lifecycle records on top of these fail-closed boundaries.

## ADR-027: Typed Linearizability Outcomes, Whole-Input Validation & Partial-Coverage Witness Preservation

- **Date / Ticket:** 2026-12-26 / T24
- **Status:** Accepted
- **Context:** Both checkers (`linearizability::check_linearizability`, `generic_models::check_generic_linearizability`) conflated malformed records, search budget exhaustion, and genuine linearizability violations inside `ViolationReport` / `GenericLinearizabilityResult::Violation`, validated per key mid-loop, short-circuited on the first failing/exhausted partition, and let `history_shrinker` shrink malformed records via `is_definite_failure()`.
- **Decision:** Replace lossy error reporting with typed outcomes (`LinearizabilityOutcome`, `GenericLinearizabilityResult` with `Valid`, `Violation`, `Invalid`, `Inconclusive`, plus shared `CheckCoverage`, `PartitionCheckOutcome`, `KeyCheckSummary`, `RunOracleOutcome`, and `ShrinkError`). Validate the entire input across all keys before searching any key (`validate_history` and `validate_generic_history`, also called in `proxy_cmd` before the 0-completed-op check). Check every key partition without short-circuiting so a proven witness is always preserved with `CheckCoverage::Partial` and `inconclusive_keys` when another partition exhausts its budget (independent of key order). Honor `max_nodes` literally in `generic_models` (removing `.max(1)`), refuse to shrink invalid or inconclusive inputs in both shrinkers, count only conclusive `Safety`/`Linearizability` violations as mutation kills, map `Invalid` -> exit `2` and `Inconclusive` -> exit `3` in `verify`/`fuzz`/`replay`, and emit structured `{"outcome":"invalid_input"|"inconclusive","error":"..."}` JSON in `chaos-wasm` without touching `specs/contracts.md` or `WasmChaosLab`'s `wasm_bindgen` signatures.
- **Alternatives Considered:** Keeping `Result<(), ViolationReport>` alongside a side-channel flag (allows callers to keep conflating outcomes), or short-circuiting on the first `Violation`/`BudgetExceeded` (loses either partial-coverage visibility or proven witnesses on later keys), or changing `replay`'s `0` exit code for valid/violating runs now (deferred to `T51`).
- **Consequences / Notes for Later Agents:** `T25` hardens history admission/timestamp bounds (`(None, Some(_))`, result-variant mismatches, overflow/span rules) on top of `validate_history`/`validate_generic_history`. `T51` adopts Verdict v1 expectations for `replay` pass/violation exits. `WasmChaosLab` error payloads keep `"error"` as a string for `viewer/index.html` compatibility while adding `"outcome"`.

## ADR-028: Optional `min_complete`, Strict History Admission & Line-Numbered `verify` Validation

- **Date / Ticket:** 2026-12-26 / T25
- **Status:** Accepted
- **Context:** Both linearizability checkers used `u64::MAX` as the sentinel for "no remaining completed ops" (silently returning `Valid` for impossible reads at `complete_ns = Some(u64::MAX)`), accepted `(None, Some(_))` records, duplicate `op_id`s, result-variant mismatches (turning schema bugs into `Violation`), and V1 `OpRecord.key` vs `KvCommand` key mismatches. `verify_cmd` also passed empty/whitespace files (`EXIT=0`) and dropped 1-based NDJSON line numbers on semantic validation errors; `specs/contracts_v2.md`'s lock example lacked `owner` and used `Acquired` instead of `Bool`.
- **Decision:** Track `min_complete: Option<u64>` and sort completed ops before indeterminate ones with `(op.complete_ns.is_none(), op.complete_ns.unwrap_or(0), op.invoke_ns, op.op_id)` across `linearizability.rs`, `generic_models.rs`, and `verify_cmd.rs` (plus `aIndet`/`bIndet` in HTML report JS). Validate V1 `op.key == cmd_key(&op.cmd)`, unique `op_id` across the full history, `(complete_ns, result)` pairing (rejecting both `(Some(_), None)` and `(None, Some(_))`), time order (`complete_ns >= invoke_ns`, preserving closed zero-length and touching intervals), and exhaustive `(cmd|model+op, result)` variant compatibility (retaining completed `NotLeader`/`Error` as excluded V1 replies). Add `parse_jsonl_history_with_lines` and `validate_generic_history_with_lines` without breaking `parse_jsonl_history`/`validate_generic_history` signatures; keep empty slices vacuously valid in library validators so `proxy_cmd` keeps returning exit `4` on empty session logs and `WasmChaosLab::step_ms` stays valid before traffic, while `chaos-cli verify` rejects empty/whitespace files with exit `2` and preserves legal indeterminate-only mutations. Fix `specs/contracts_v2.md` lines 12–13 with `owner` and `Bool`.
- **Alternatives Considered:** Making `validate_generic_history(&[], model)` return `Err` (breaks `proxy_cmd.rs`'s `T23` empty/whitespace exit-`4` classification outside `T25` scope), banning empty string keys or `op_id == 0` (not required and could reject valid external logs), or breaking `parse_jsonl_history`'s return type (disrupts callers outside `T25` scope).
- **Consequences / Notes for Later Agents:** `T27` (stack-safe search) and `T29` (explicit history formats/semantics) must preserve `min_complete: Option<u64>` and the full admission checks. Keep `validate_generic_history(&[], model)` aligned with `proxy_cmd.rs` unless `proxy_cmd` checks `ops.is_empty()` first.

## ADR-029: Check First Mismatch Position, `(index, term)` Equality & Crash Invalidation in `WhiteBoxOracle`

- **Date / Ticket:** 2026-12-26 / T26
- **Status:** Accepted
- **Context:** `WhiteBoxOracle::check_log_matching_pair` iterated `(mismatch_pos + 1)..shared_len` (skipping `mismatch_pos` itself) and compared only `.term`, allowing direct same-`(index, term)` conflicts in `cmd`, `req_id`, or `client_id` to pass `LogMatching` until apply (or forever on uncommitted tails). In addition, `check_step` skipped crashed nodes without invalidating `last_log_versions`, which could hide a restarted `RaftNode` initialized via `RaftLog::new` (`version == 0`) if a caller bypassed `OracleObserver::on_node_crash`.
- **Decision:** Scan `mismatch_pos..shared_len` (inclusive), match on `a.log[pos].index == b.log[pos].index && a.log[pos].term == b.log[pos].term`, retain complete `LogEntry` inequality (`a.log[pos] != b.log[pos]`, covering `cmd`, `req_id`, and `client_id`), emit a direct-conflict message when `pos == mismatch_pos` (and include `req`/`client` in both branches), and call `self.invalidate_node(node.id)` inside `check_step` when `crashed.contains(&node.id)`. Update the existing `log_matching_catches_divergent_prefix_under_shared_term` fixture to diverge on term at index 1 (`1` vs `2`) and share term `3` at index 2 so it tests its stated scenario rather than relying on the skipped-position bug.
- **Alternatives Considered:** Leaving `mismatch_pos + 1` and relying solely on `StateMachineSafety` (misses uncommitted/pre-apply conflicts and non-`cmd` field divergence); matching only `.term` without `.index` (could falsely report Log Matching on malformed misaligned indices); or leaving `check_step` dependent on external `invalidate_node` calls (fragile for direct `WhiteBoxOracle` callers when `RaftLog::new` resets `version` to `0`).
- **Consequences / Notes for Later Agents:** `T26` closes Pass 0 (`T21`–`T26` all `DONE`). `T34` (actual state-machine applications) and `T35` (Leader Completeness) build on strict pre-apply `LogMatching`. Note `check_determinism.sh` still covers only the CLI trace digest until `T40`, and executed WASM parity awaits `T39`.

## ADR-030: Iterative Search Frames, Forced-Prefix Peeling & Portable Deterministic Memory Bounds

- **Date / Ticket:** 2026-12-26 / T27
- **Status:** Accepted
- **Context:** Both linearizability checkers (`linearizability.rs` V1 and `generic_models.rs` V2) used recursive `dfs`, overflowing the main thread stack on 20k/100k sequential reads (`EXIT=134`). Calling `visited.insert((mask.to_vec(), state.clone()))` on full-width masks also multiplied memory for large histories, and `LinearizabilityConfig { max_nodes }` is constructed directly as a struct literal outside `oracle` (`verify_cmd.rs`, `chaos-wasm/src/lib.rs`).
- **Decision:** Keep `LinearizabilityConfig` unchanged and add additive `SearchLimits { max_nodes, max_memory_bytes }`, `DEFAULT_MAX_MEMORY_BYTES = 64 * 1024 * 1024`, `check_linearizability_with_limits`, and `check_generic_linearizability_with_limits`. Precompute `invoke_order` sorted by `(invoke_ns, idx)`. In Phase 1, iteratively peel strictly forced single-op prefixes at the root (`eligible_count == 1`, charging `expanded += 1` so existing `max_nodes: 1`/`2` sequential tests still return `Inconclusive`) without allocating `mask`, `visited`, or `stack`, then compact to `&prepared[root_complete..]`. In Phase 2, run an explicit-frame heap stack with in-branch forced-prefix peeling, flat LIFO `undo_bits` rollback, canonical `trim_trailing_zeros` mask keys in `visited`, and fixed architecture-independent byte weights (no host `size_of::<usize>()` or wall-clock checks). Stop immediately on `BudgetExceeded` (`States` or `Memory`).
- **Alternatives Considered:** Adding `max_memory_bytes` to `LinearizabilityConfig` (breaks struct literals outside `T27` scope), skipping `expanded += 1` during root peeling (breaks existing `max_nodes: 1`/`2` inconclusive tests across `oracle`, `chaos-cli`, and `chaos-wasm`), wall-clock timeouts inside `oracle` (breaks determinism), or charging host `size_of` (diverges between 32-bit `wasm32` and 64-bit native).
- **Consequences / Notes for Later Agents:** `T28` can validate both iterative engines against an independent reference checker. `T39` inherits identical byte-budget cutoffs across native and `wasm32`, though executed WASM parity still awaits `T39`. Legacy `check_*` and `check_*_with_config` signatures remain unchanged; `minimize_conflict` still scans prefixes linearly (`MINIMIZE_TRIAL_MAX_NODES = 20_000`) but runs stack-safely.

## ADR-031: Version the Worker Quality Gate, Staged Snapshot Delivery & Prepared Backlog

- **Date / Ticket:** 2026-12-26 / Q00
- **Status:** Accepted
- **Context:** The pre-existing local worker setup (roadmap, remediation plan, 49 new cards `Q00`–`Q07` and `T28`–`T68`, queue rows, updated rules/skill, `ticket_quality.py`, and snapshot-gated `ship_ticket.sh`) was unversioned against `HEAD` (`7ed012254281`). Historical `ship_ticket.sh` also used `git add -A` and `git pull --rebase` (`GOTCHA-006`).
- **Decision:** Publish the reviewed factory setup and prepared backlog in one `Q00` infrastructure commit with zero product diffs, preserving all `T00`–`T27` rows and prior memory history. Replace `git add -A` / auto-rebase delivery with explicit-path staging, `ticket_quality.py check`, scope verification against the card's `**Scope** —` line, `gate_ticket.sh` on a temporary `git checkout-index` snapshot, remote SHA verification, and fixed relative links in `specs/tickets/T65.md` and `specs/tickets/T66.md` (`../BACKEND_REMEDIATION.md#candidate-matrix`).
- **Alternatives Considered:** Leaving the setup unversioned (breaks clean-checkout reproducibility and risks `git add -A` sweeps), splitting `Q00` into multiple commits (contradicts the single bootstrap commit scope), or rewriting historical `T00`–`T27` rows (loses baseline provenance).
- **Consequences / Notes for Later Agents:** Subsequent backend tickets (`T28` onward) must run `ticket_quality.py preflight` before editing, `report` before finalizing, `check` on the staged commit, and `ship_ticket.sh` with `TMPDIR`/`CARGO_TARGET_DIR` on `/home` (`GOTCHA-021`/`GOTCHA-026`). `T28` is now unblocked (`T27` and `Q00` both `DONE`).

## ADR-032: Independent Test-Only Reference Enumerator & Separated Corpus Generators

- **Date / Ticket:** 2026-12-26 / T28
- **Status:** Accepted
- **Context:** Refactoring the two search engines (`Q02`), history ingestion (`Q03`), and minimization (`Q04`) requires a ground-truth oracle that cannot share bugs with production `SingleKeyModel::apply`, `apply_model`, `validate_*`, `referenced_values` pruning, bitset memoization, or forced-prefix peeling.
- **Decision:** Add two test-only integration files (`crates/oracle/tests/history_cases.rs` and `crates/oracle/tests/reference_models.rs`) reusing only public contract types and the checked-in `examples/sample_valid_kv.jsonl` / `examples/sample_buggy_lock.jsonl` fixtures (parsed directly with `serde_json`). Implement an explicit subset + real-time linear-extension enumerator (`!remaining.any(end < invoke_ns)`) directly against the locked V1 (post-swap CAS, ignores `NotLeader`/`Error` and indeterminate reads) and V2 (pre-swap CAS, re-entrant lock, checked `i64` counter, `Vec`-backed FIFO queue) specs, keeping `ref_*_apply` independent of both production and the generator's `timeline_*_step`. Count `conclusive_valid`, `conclusive_violation`, `inconclusive`, `invalid`, and `disagreements` separately, assert `0` inconclusives/invalid/disagreements across `2,408` V1 + `10,512` V2 histories, and test deliberate response perturbation.
- **Alternatives Considered:** Reusing `oracle::SingleKeyModel` or `apply_model` inside the reference (defeats transition independence), reusing `oracle::parse_jsonl_history` (couples fixture parsing to production), or adding an external property-testing crate (`Cargo.toml` outside `T28` scope).
- **Consequences / Notes for Later Agents:** `Q01`–`Q04` and `T30` can reuse `history_cases` and run `cargo test --locked -p oracle --test reference_models` as an independent safety net. Never import production transition, validation, pruning, or search helpers into `reference_models.rs`.

## ADR-033: Additive `VerdictV1` / `TraceVerdictExportV1` & Honest Per-Check Provenance
- **Date / Ticket:** 2026-12-26 / Q01
- **Status:** Accepted
- **Context:** `RunOracleOutcome::Violation` and `SeedOracleOutcome::Linearizability` dropped `checks: Vec<KeyCheckSummary>`, `ShrinkResult` and `chaos-wasm` batch/step/shrink paths dropped `coverage`, `inconclusive_keys`, and `checks`, and `chaos-cli replay` had no versioned verdict export. At the same time, legacy `TraceFile` readers, `WasmChaosLab` method signatures, and `replay` exit codes must stay intact (`specs/backend_versions.md`).
- **Decision:** Add `VERDICT_VERSION = 1`, `VerdictMode`, `VerdictOutcome`, `VerdictCheckV1`, `VerdictV1`, and `TraceVerdictExportV1 { verdict, trace }` in `crates/oracle/src/trace.rs` (re-exported from `oracle`), validating `verdict_version == 1` and explicit nullable fields in `from_json_str`. Propagate `checks` through `RunOracleOutcome::Violation`, `ShrinkResult`, and `SeedOracleOutcome::Linearizability`; centralize `RunOracleOutcome::from_linearizability`; add `linearizability_to_verdict_v1` so history-only evaluations never fabricate `raft_safety: verified`; mark white-box short-circuits as `coverage: Partial` with `linearizability: not_run / unknown`; surface `liveness_error` honestly in `chaos-cli replay --export-verdict`; and expose additive `--export-verdict` and `WasmChaosLab` `*_verdict_v1` / `evaluate_history_verdict_v1` entry points while leaving `TraceFile` and legacy WASM methods unchanged.
- **Alternatives Considered:** Adding `verdict_version` / `coverage` directly onto `TraceFile` (breaks legacy schema and digest scope), reusing `RunOracleOutcome::Pass` for history-only checks (fabricates `raft_safety: verified`), or replacing `WasmChaosLab`'s existing exports (breaks `viewer/index.html`).
- **Consequences / Notes for Later Agents:** External JSON consumers must decode via `VerdictV1::from_json_str` / `TraceVerdictExportV1::from_json_str` (`#[derive(Deserialize)]` alone bypasses version checks). `T51` adopts Verdict v1 CI exit codes for `replay`; `T38`/`T39` own portable RNG sampling and full native-vs-WASM simulation parity.

## ADR-034: Single Private Traversal Module (`search.rs`) with Static `SearchModel` Trait
- **Date / Ticket:** 2026-12-26 / Q02
- **Status:** Accepted
- **Context:** `linearizability.rs` (V1) and `generic_models.rs` (V2) maintained nearly line-for-line duplicate copies of `SearchCtx`, `SearchFrame`, forced-prefix peeling, bitset helpers, `trim_trailing_zeros`, `visited_entry_bytes`, `frame_cost_bytes`, `BudgetReason`, `SearchOutcome`, `EnterOutcome`, and Phase 1/2 `verify_prepared_ops` logic, creating drift risk across future `Q03`–`Q05` and `T29`–`T30` work.
- **Decision:** Extract one private module `crates/oracle/src/search.rs` (`mod search;` in `crates/oracle/src/lib.rs`) providing `pub(crate) trait SearchModel`, `PreparedOp<'a, T>`, `BudgetReason`, `SearchOutcome`, `run_search`, `format_budget_message`, and private bitset/accounting/frame helpers (`VISITED_ENTRY_OVERHEAD_BYTES`, `FRAME_OVERHEAD_BYTES`, and `trim_trailing_zeros` tightened to private). Keep `V1SearchModel` (ZST) in `linearizability.rs` and `V2SearchModel(ModelKind)` (1-byte `Copy`) in `generic_models.rs` so V1 post-swap CAS vs V2 pre-swap CAS, validation, `should_include_op`, `referenced_values` pruning, `apply_checked` indeterminate no-op rules, `state_bytes`, and `minimize_conflict` remain strictly distinct.
- **Alternatives Considered:** Moving `apply_checked` or `referenced_values` into `search.rs` (couples distinct V1/V2 CAS and pruning semantics), using trait objects (`&dyn SearchModel`, adds dynamic dispatch on the hot loop), or making `search` public (expands `oracle`'s public API unnecessarily).
- **Consequences / Notes for Later Agents:** `Q03` (shared history ingestion/validation), `Q04` (bounded minimization), and `Q05` (queue/memory accounting) operate on one traversal engine in `crates/oracle/src/search.rs`. Do not reintroduce parallel `SearchCtx` or bitset helpers inside `linearizability.rs` or `generic_models.rs`.
