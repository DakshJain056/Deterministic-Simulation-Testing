# Workarounds, Pitfalls & Gotchas Ledger

> **Purpose:** Living institutional memory of every tricky bug, borrow-checker fight, Raft edge case, or workaround discovered during development.
> **Mandatory Protocol:** READ this file before starting any ticket. APPEND here whenever you hit an issue that took >1 attempt to resolve.

## Template
```markdown
## GOTCHA-NNN: <Short Descriptive Name>
- **Ticket / Files:** TXX (`path/to/file.rs`)
- **Symptom:** Exact error message, failing invariant, or unexpected behavior.
- **Root Cause:** Why it actually happened.
- **Fix / Workaround:** Exact change that resolved it cleanly.
- **Rule for Future Agents:** One bold, actionable rule to prevent repeating this mistake.
```

---

## GOTCHA-001: Stale Timers Firing After Role Change or Reset
- **Ticket / Files:** Pre-flight Seed (`crates/raft-core`, `crates/sim-kernel`)
- **Symptom:** A node that just became Leader or just received a valid heartbeat abruptly starts an election a few milliseconds later.
- **Root Cause:** `SimKernel`'s `BinaryHeap` cannot efficiently cancel previously scheduled `TimerFired` events, so obsolete timers remain in the queue and eventually fire.
- **Fix / Workaround:** Assign every timer a monotonically increasing `timer_id: u64`. Store `active_election_timer: Option<u64>` and `active_heartbeat_timer: Option<u64>` on `RaftNode`, and drop any `TimerFired` whose `timer_id` does not match.
- **Rule for Future Agents:** **Always validate `timer_id` at the top of `handle_timer_fired` before mutating any Raft state.**

## GOTCHA-002: Indeterminate (Timed-Out) Client Writes in Linearizability Checks
- **Ticket / Files:** Pre-flight Seed (`crates/oracle/src/linearizability.rs`)
- **Symptom:** Linearizability checker reports false-positive violations when a client `Put` or `CAS` times out during a leader crash, even though the cluster behaved legally.
- **Root Cause:** A timed-out write has `complete_ns = None`: it may have committed on the cluster (observed by a later `Get`) OR may have been dropped before committing. Treating it strictly as "failed" or strictly as "succeeded" causes false alarms.
- **Fix / Workaround:** In the Wing & Gong DFS, allow any incomplete (`complete_ns == None`) write to EITHER be linearized at any point after its `invoke_ns` OR be omitted entirely if never observed.
- **Rule for Future Agents:** **Never force an indeterminate (`complete_ns: None`) client write to be linearized unless a subsequent read requires its effect.**

## GOTCHA-003: Benign Clippy Warning on `rand::rng` in `clippy.toml`
- **Ticket / Files:** T01 (`clippy.toml` line 13)
- **Symptom:** `cargo clippy` emits `warning: expected a function, found a module` pointing at `path = "rand::rng"` in `clippy.toml`, though exit status stays `0` even with `-D warnings`.
- **Root Cause:** The workspace uses `rand = "0.8"`, where `rand::rng` is a module (`rand::rng()` replaced `thread_rng()` in `rand 0.9`). Clippy validates `disallowed-methods` paths in `clippy.toml` when compiling crates that depend on `rand`.
- **Fix / Workaround:** Left `clippy.toml` untouched during T01 to respect ticket file scope; a maintenance pass can add `allow-invalid = true` to that entry or remove it while on `rand 0.8`.
- **Rule for Future Agents:** **Do not confuse the `clippy.toml:13` `rand::rng` warning with a determinism lint failure in your own crate; check your crate's actual diagnostics.**

## GOTCHA-004: `Effect::Persist` Full-Log Clone Is $O(N^2)$ on Long Debug Runs
- **Ticket / Files:** T05 (`crates/raft-core/src/node.rs`, `crates/sim-kernel/tests/phase2_cluster.rs`)
- **Symptom:** `phase2_10k_ops_and_failover` passes cleanly but takes `71.45s` in unoptimized debug builds (triggering Cargo's 60-second running notice).
- **Root Cause:** The locked `Effect::Persist { state: PersistentState }` contract clones the entire `Vec<LogEntry>` (including heap `String`s) on every write across all 5 nodes, making a 10,000-entry run do ~50M entry clones in debug mode.
- **Fix / Workaround:** Accepted the locked contract for `T05` so `gate_ticket.sh` stays green with zero contract churn. Future high-throughput fuzzing (`T10`, `T13`) should run in `--release` or keep per-seed logs short (hundreds of ops).
- **Rule for Future Agents:** **Expect `./scripts/gate_ticket.sh` to take ~70s in debug mode due to `phase2_10k_ops_and_failover`, and run multi-seed fuzzing/benchmarks in `--release` (or mark slow tests carefully only if explicitly agreed).**

## GOTCHA-005: `timer_id` Reuse Across Node Crash & Restart
- **Ticket / Files:** T06 (`crates/sim-kernel/src/runner.rs`)
- **Symptom:** A freshly restarted `RaftNode` starts with `next_timer_id = 1`, so an obsolete `TimerFired { timer_id: 1 }` scheduled before the crash would match the restarted node's active timer (`GOTCHA-001` alone only guards within one process lifetime).
- **Root Cause:** `EventQueue` retains stale `TimerFired` events across `CrashNode` / `RestartNode`, and `RaftNode::new` resets its internal `next_timer_id` counter to `1`.
- **Fix / Workaround:** Track a monotonic `node_epoch: Vec<u64>` in `SimRunner`, increment it on every `CrashNode`, stamp `TimerFired` payloads with `timer_epoch: Some(epoch)`, and drop mismatches before calling `RaftNode::step`.
- **Rule for Future Agents:** **Whenever recreating a `RaftNode` on restart inside a simulator, gate queued `TimerFired` events by a monotonic crash/restart epoch (not `timer_id` alone).**

## GOTCHA-006: `ship_ticket.sh` Sweeps Untracked Files via `git add -A` & Sandbox Blocks SSH
- **Ticket / Files:** T06 (`scripts/ship_ticket.sh`)
- **Symptom:** Running `./scripts/ship_ticket.sh` inside the default sandbox passed `gate_ticket.sh` and committed `viewer/index.html` (owned by a parallel agent) via `git add -A`, then failed on `git pull --rebase origin main` with `Bad owner or permissions on /etc/ssh/ssh_config.d/20-systemd-ssh-proxy.conf`.
- **Root Cause:** `scripts/ship_ticket.sh` stages everything with `git add -A`, and SSH remotes are blocked by sandbox isolation.
- **Fix / Workaround:** Soft-reset the unpushed commit (`git reset --soft HEAD~1`), unstage foreign files (`git restore --staged viewer/index.html`), commit only ticket-owned files, and run only `git pull --rebase origin main` and `git push -u origin main` outside the sandbox.
- **Rule for Future Agents:** **Check `git status` before shipping when parallel agents share the workspace; never sweep unrelated untracked files into your ticket commit, and only elevate `git pull`/`git push` for network/SSH.**

## GOTCHA-007: Depth-1 `flat()` in Vanilla DOM Builder & Broad `edit_file` Replacements
- **Ticket / Files:** T12 (`viewer/index.html`)
- **Symptom:** Passing `rows` (an array of `[labelEl, valueEl]` pairs returned by `buildDetailRow`) into `el("div", { class: "detail-list" }, rows)` would stringify nested arrays as `[object HTMLDivElement]` because `children.flat()` only flattens depth 1; separately, an `edit_file` call targeting a repeated 2-line `renderInspector(); requestDraw();` snippet inserted `ev.timestamp_ns` into two functions where `ev` was out of scope.
- **Root Cause:** `Array.prototype.flat()` defaults to depth `1`, and `edit_file` replaces every matching occurrence in the file.
- **Fix / Workaround:** Changed `children.flat()` to `children.flat(Infinity)`, switched all three `cursorClock` updates to safely read `state.selection ? state.selection.timestamp_ns : 0`, and verified zero `[object ...]` text plus zero JS console errors in a real browser.
- **Rule for Future Agents:** **Use `flat(Infinity)` in variadic DOM builders, include unique surrounding context in `edit_file` targets, and inspect the replacement count in every `edit_file` response.**

## GOTCHA-008: `T08` Ticket Spec vs Implemented `CasResult::current` Semantics
- **Ticket / Files:** T08 (`crates/oracle/src/linearizability.rs`, `crates/raft-core/src/node.rs`)
- **Symptom:** `specs/tickets/T08.md` line 17 specifies `CasResult { swapped: true, current: expected }`, while `crates/raft-core/src/node.rs:642-645`, its unit tests (`node.rs:1630-1635`), `sim-kernel/src/client.rs:364-366`, and `sim-kernel/tests/phase2_cluster.rs:169-174` all implement and assert `current: Some(new_value)` (post-swap value).
- **Root Cause:** `specs/contracts.md` left `CasResult::current`'s pre- vs post-swap meaning implicit, so `T05` implemented post-swap while `T08.md` assumed pre-swap. Because post-swap hides `expected` from `result.current`, naive value-reachability pruning would also miss indeterminate writes observed solely via a swapping `CAS`'s `expected` field.
- **Fix / Workaround:** Aligned `SingleKeyModel::apply` with the live `raft-core` contract (`current: Some(new_value)` on `swapped: true`) without expanding `T08` scope, and included `expected` of completed swapping `CAS`es in both `referenced_values` and `is_sole_writer_for_observed_value` (covered by `timed_out_put_observed_only_by_swapping_cas_expected_passes`).
- **Rule for Future Agents:** **Always verify `KvCommand`/`KvResult` semantics against `crates/raft-core/src/node.rs` before writing oracle models, and treat a swapping `CAS`'s `expected` as an observed value.**

## GOTCHA-009: Truncating `SimConfig::duration_ns` During `--shrink` Wipes Out the Fault Schedule
- **Ticket / Files:** T09 (`crates/oracle/src/shrinker.rs`, `crates/sim-kernel/src/chaos.rs`)
- **Symptom:** If a shrinker lowers `SimConfig::duration_ns` to `V.timestamp_ns + 500ms` before re-running `ddmin` on a 30s simulation (e.g., violation at `t = 3.9s`), `generate_fault_schedule` returns an empty `Vec` and `BeginHeal` fires immediately.
- **Root Cause:** `chaos.rs:156` computes `heal_start_ns = duration_ns.saturating_sub(HEAL_WINDOW_NS)` (10s) and feeds `heal_start_ns` directly into `rng.gen_range(...)` bounds, so changing `duration_ns` shifts every RNG draw and collapses the schedule whenever `duration_ns <= 11.1s`.
- **Fix / Workaround:** Hold `SimConfig::duration_ns` constant throughout all `ddmin` trials and the final shrunk replay; apply `truncate_after_violation_ns` (default 500 ms) only as a post-filter on `trace_file.events` and `trace_file.metadata.duration_ns`.
- **Rule for Future Agents:** **Never mutate `SimConfig::duration_ns` when replaying or shrinking a seed; truncate exported `TraceFile` events after capture instead.**

## GOTCHA-010: Clean-Build `seed=12` (`apocalypse`, `60s`) Fails Linearizability on `Cas` Retry
- **Ticket / Files:** T10 discovery (unmodified crates: `crates/raft-core/src/node.rs`, `crates/sim-kernel/src/client.rs`)
- **Symptom:** Running `chaos-cli benchmark-mutations --seeds 20` reported identical `2/20 (10.0%)` / `29150.3 ms` `Linearizability` hits for both `figure8` and `missing-fsync-vote` on `seed=12`. Replaying `seed=12` (`apocalypse`, `60s`) with `--inject-bug none` ALSO failed `Linearizability` at `t=39327.8ms` with `op=711 Put(k2=v711) => Ok; op=732 Cas(k2: v711->c732) => CasResult(swapped=false, current=Some("c732"))`.
- **Root Cause:** Likely non-idempotent client retry across `step_down`: `ClientWorkload` retries `NotLeader` under the same `op_id` with a fresh `req_id` (`ADR-010`), and `raft-core` has no `(client_id, op_id)` deduplication table. When attempt 1 commits and swaps `v711 -> c732` before the leader loses leadership and aborts `pending_writes` with `NotLeader`, attempt 2 observes its own write `"c732"` and returns `swapped=false`.
- **Fix / Workaround:** Left untouched during `T10` to strictly respect `crates/chaos-cli` ownership. Needs a follow-up fix in `raft-core`/`sim-kernel` (stable client request dedup session table or read-only/idempotent retry semantics) before `T13`'s clean 10k-seed run and final mutation table.
- **Rule for Future Agents:** **Always cross-check surprising `benchmark-mutations` hits against `--inject-bug none` on the same seed; a `Cas(expected->new)` returning `swapped=false, current=Some(new)` indicates a non-idempotent retry committing twice.**
- **Resolution (T13 prerequisite):** Resolved via stable `req_id` retries (separate `timeout_id`) in `crates/sim-kernel/src/client.rs` and replay-reconstructed `client_write_results: BTreeMap<(u64, u64), KvResult>` in `crates/raft-core/src/node.rs` (zero `contracts.md` changes). Verified clean on `seed=12`, `seed=52`, and 10,000/10,000 clean seeds across all 4 profiles.

## GOTCHA-011: `become_leader` No-Op Sentinel Mathematically Shadows `bugs.figure8` (and Omitting It Alone Breaks `ReadIndex`)
- **Ticket / Files:** T13 (`crates/raft-core/src/node.rs`)
- **Symptom:** `bugs.figure8` produced `0/500` `StateMachineSafety` violations in `apocalypse` 30s; simply skipping the no-op sentinel caused `8/100` `Linearizability` failures on stale `Get`s (`seed=22`: `Get(k1) => None` after completed `Put`s) instead of §5.4.2 Figure 8 overwrites.
- **Root Cause:** `send_append_entries_to` always sends through `last_log_index`, so bundling a current-term no-op entry guarantees no follower replicates a prior-term entry without also replicating the current-term no-op (making Figure 8 unreachable by Raft's election restriction). Omitting the no-op with `leader_noop_index = 0` then lets `ReadIndex` serve stale pre-election `kv` before `last_applied` catches up.
- **Fix / Workaround:** Under `bugs.figure8`, omit the no-op sentinel AND set `self.leader_noop_index = self.log.last_log_index()` so `ReadIndex` waits for pre-election writes to apply while prior-term commits remain exposed to Figure 8 overwrites (`3/500` `StateMachineSafety`, `0` `Linearizability` hits; `seed=423`).
- **Rule for Future Agents:** **Always isolate Raft §5.4.2 (`figure8`) from §8 (`ReadIndex`) and verify the triggering oracle matches the bug class (`StateMachineSafety`, not `Linearizability`).**

## GOTCHA-012: `minimize_conflict` Prefix Slice Drops Indeterminate Writes Sorted at `u64::MAX`
- **Ticket / Files:** T13 (`crates/oracle/src/linearizability.rs`)
- **Symptom:** Clean `seed=52` (`apocalypse`, `30s`) misreported a 3-op conflict at `t=5301.6ms` (`[op=21, op=25, op=40]`, claiming `op=40` observed an impossible `"v36"`) even though `op=36 Put(k0=v36)` was invoked at `3878.2ms` (before `op=40` completed).
- **Root Cause:** `relevant` is sorted by `(complete_ns.unwrap_or(u64::MAX), invoke_ns, op_id)`, placing all indeterminate writes at the end. Slicing `ops[..len]` discarded `op=36`, causing the prefix check to falsely fail before reaching the real `op=86` violation at `7024.1ms`.
- **Fix / Workaround:** For each completed cutoff `cutoff_ns = ops[len - 1].complete_ns`, include all indeterminate writes (`complete_ns.is_none()`) with `invoke_ns <= cutoff_ns`, plus regression test `minimize_conflict_preserves_indeterminate_write_within_prefix_cutoff`.
- **Rule for Future Agents:** **When slicing a completion-sorted history, always carry along indeterminate (`complete_ns: None`) writes invoked at or before the cutoff timestamp.**

## GOTCHA-013: Coarse Crash Windows Mask `missing-fsync-vote` Under Uniform Random Nemesis Schedules
- **Ticket / Files:** T13 (`crates/sim-kernel/src/runner.rs`)
- **Symptom:** `missing-fsync-vote` yielded `0/500` safety hits in `apocalypse` 30s and `0/200` in `crash-recovery` 30s.
- **Root Cause:** Random `CrashNode` windows (`800..=3200 ms`, spaced `0.9..2.6 s` apart) almost never crash a voter immediately after an un-`fsync`'d vote and reboot it while the same term is still active (elections last `150..300 ms`).
- **Fix / Workaround:** Added a bug-agnostic `DirtyReboot` power-loss fault (50% chance, `40..=150 ms` reboot, capped at `< 2` crashed) after `NodeInput` in `CrashRecovery`/`Apocalypse` whenever `disk.has_pending()` is true. Clean Raft always fsyncs before returning from `step()`, so clean runs never fire or consume RNG; `missing-fsync-vote` now catches `6/500` (`5` `StateMachineSafety`, `1` `ElectionSafety`, `seed=25`).
- **Rule for Future Agents:** **Model power-loss faults around un-`fsync`'d page-cache writes (`disk.has_pending()`), never by branching on `BugConfig`, and use sub-election-timeout reboot windows to catch double-vote bugs.**

## GOTCHA-014: V1 Post-Swap vs V2 Pre-Swap `CasResult::current` Divergence
- **Ticket / Files:** T14 (`crates/oracle/src/generic_models.rs`, `examples/sample_valid_kv.jsonl`)
- **Symptom:** Copying V1 `SingleKeyModel::apply` (`ADR-013`) into V2 `generic_models::Kv` would reject `examples/sample_valid_kv.jsonl` line 4 (`Cas(expected="v2", new_value="v3") => CasResult { swapped: true, current: "v2" }`).
- **Root Cause:** V1 `raft-core` implemented post-swap `current: Some(new_value)` (`GOTCHA-008`), whereas V2's external NDJSON contract/example uses standard pre-swap `compareAndExchange` (`current: expected`).
- **Fix / Workaround:** Kept V1 `SingleKeyModel` / `raft-core` untouched so `T00`–`T13` stay green, and implemented pre-swap `current: cur.clone()` in V2 `generic_models::Kv` (documented in `ADR-017`).
- **Rule for Future Agents:** **Never unify V1 `linearizability::SingleKeyModel` (post-swap `CAS`) with V2 `generic_models::Kv` (pre-swap `CAS`); document which convention any external client adapter logs.**

## GOTCHA-015: `CARGO_BIN_EXE_*` Unavailable in `src/` Unit Tests & `ExitCode` Lacks `PartialEq`
- **Ticket / Files:** T15 (`crates/chaos-cli/src/verify_cmd.rs`)
- **Symptom:** Calling `env!("CARGO_BIN_EXE_chaos-cli")` inside a `#[cfg(test)]` module under `src/` failed to compile, and `assert_eq!(run_verify(...), ExitCode::from(0))` would fail because `std::process::ExitCode` does not implement `PartialEq`.
- **Root Cause:** Cargo only injects `CARGO_BIN_EXE_<name>` for integration test targets under `tests/`, and `ExitCode` intentionally keeps its platform exit representation opaque.
- **Fix / Workaround:** Returned `u8` from `execute_verify(...)`, wrapped it with `ExitCode::from(...)` in `run_verify(...)`, verified flag parsing via `Cli::try_parse_from(...)` in `verify_cmd::tests`, and separately smoke-tested the compiled `target/debug/chaos-cli` binary end-to-end.
- **Rule for Future Agents:** **Keep CLI handler logic returning `u8` (or a small enum) when unit-testing inside `src/` without adding `tests/*.rs`, and only use `CARGO_BIN_EXE_*` inside `tests/` integration targets.**

## GOTCHA-016: `tokio::net::TcpStream::set_linger` Is Deprecated While `std`'s `tcp_linger` Is Unstable
- **Ticket / Files:** T16 (`crates/chaos-proxy/src/proxy.rs`)
- **Symptom:** Calling `stream.set_linger(Some(Duration::ZERO))` failed Clippy `-D warnings` with `use of deprecated method tokio::net::TcpStream::set_linger`; switching to `stream.into_std()?.set_linger(...)` failed with `error[E0658]: use of unstable library feature tcp_linger`.
- **Root Cause:** Tokio deprecated `set_linger` because non-zero linger timeouts block the async worker thread on drop, while `std::net::TcpStream::set_linger` remains nightly-only (issue #88494).
- **Fix / Workaround:** Scoped `#[allow(deprecated)]` strictly to `reset_stream(stream: TcpStream)` calling `stream.set_linger(Some(Duration::ZERO))`, which sends an immediate TCP RST without blocking or adding a `socket2` dependency.
- **Rule for Future Agents:** **Use a tightly scoped `#[allow(deprecated)]` helper when setting `Duration::ZERO` linger on `tokio::net::TcpStream` rather than attempting `std::net::TcpStream::set_linger`.**

## GOTCHA-017: `replaceChildren(null)` Renders Literal `"null"` & Narrow Bar Labels Overflow Neighbors
- **Ticket / Files:** T19 (`viewer/index.html`)
- **Symptom:** Live browser testing caught (1) a literal unstyled `null` chip inside the header metadata strip on `sample_buggy_lock.jsonl` when `indeterminateCount === 0`, and (2) interval bar labels for narrow bars (`#4 Cas(...)` and `#5 Get()` on `sample_valid_kv.jsonl`) overflowing right across adjacent bars on the same track.
- **Root Cause:** Unlike our `el()` helper (which skips `null`/`false`), native `Element.prototype.replaceChildren(...)` converts `null` arguments into `"null"` text nodes. Separately, `drawHistoryTimeline()` fell back to drawing labels at `x2 + 6` whenever `innerW < 54` without checking the next bar's `invoke_ns` on the same `(laneId, trackIdx)`.
- **Fix / Workaround:** Changed both `dom.metaStrip.replaceChildren(...)` calls to `dom.metaStrip.replaceChildren(...[...].filter(Boolean))`, precomputed `nextStartByOpIdx` per `(laneId, trackIdx)`, used progressive inside-bar truncation (`full` -> `#id op` -> `#id`) down to `innerW >= 30`, and restricted right-overflow labels strictly to open gaps `>= 44 px`. Also removed literal backticks from the `HISTORY` banner text.
- **Rule for Future Agents:** **Always `.filter(Boolean)` before spreading conditional nodes into native `replaceChildren(...)`, and always bound Canvas bar-overflow labels against the next neighbor on the same track.**

## GOTCHA-018: CI Rust `1.101.0` Fails `clippy::needless_range_loop` Passed by Local `1.94.1`
- **Ticket / Files:** T20 post-push CI (`crates/sim-kernel/tests/phase2_cluster.rs:294`)
- **Symptom:** GitHub Actions `ci.yml` (`dtolnay/rust-toolchain@stable`, Rust `1.101.0`) failed `./scripts/gate_ticket.sh` with exit code `101`: `error: the loop variable id is used to index cluster.nodes` (`-D clippy::needless-range-loop`), even though local `rustc 1.94.1` / `clippy 0.1.94` passed.
- **Root Cause:** Newer Clippy tightened `needless_range_loop` detection on `for id in 0..5 { cluster.nodes[id].snapshot(); }` where `id` is otherwise only interpolated into the `assert_eq!` message.
- **Fix / Workaround:** Replaced the range loop with `for (id, node) in cluster.nodes.iter().enumerate() { let snap = node.snapshot(); ... }`.
- **Rule for Future Agents:** **Prefer `.iter().enumerate()` over `for i in 0..N { slice[i] ... }` so newer CI Clippy versions never trip `needless_range_loop` under `-D warnings`.**

## GOTCHA-019: A baseline replay exit can accompany a violation

- **Ticket / Files:** T21 (`docs/backend/baseline.md`, frozen `chaos-cli replay`)
- **Behavior:** The old replay command returns exit 0 when it completes a replay that reports an injected violation. This is the historical contract in [ADR-015 for T10](DECISIONS.md#adr-015-cli-metrics). T21 changed documentation and found no new runtime failure.
- **Rule for Future Agents:** **Use the recorded verdict or trace violation field when comparing pre-remediation replays. Preserve known failures as data.**

## GOTCHA-020: Cached fixture paths can point to a deleted staged snapshot

- **Ticket / Files:** T22 verification, `crates/chaos-cli/src/verify_cmd.rs` and staged delivery gate.
- **Symptom:** The worktree mechanical gate exited 101 because `cli_verify_valid_buggy_and_invalid_exit_codes` tried to read the KV fixture from the deleted T21 staging snapshot. It returned 2 instead of 0.
- **Cause / recovery:** The reused target directory supplied a test binary with `env!("CARGO_MANIFEST_DIR")` compiled against the staged snapshot path. The fixture exists in the project. A fresh target directory rebuilds those binaries for the current checkout.
- **Rule for Future Agents:** **Use separate fresh Cargo target directories for the worktree gate and the staged snapshot whenever tests embed checkout paths.**

## GOTCHA-021: `/tmp` tmpfs Quota Exceeded & Workload Arg Rewriting in `proxy_cmd` Fixtures

- **Ticket / Files:** T23 (`crates/chaos-proxy/src/nemesis.rs`, `crates/chaos-cli/src/proxy_cmd.rs`)
- **Symptom:** (1) Full workspace `gate_ticket.sh` with `CARGO_TARGET_DIR` under `/tmp` failed with `Disk quota exceeded (os error 122)` because `/tmp` is a 3.8 GiB tmpfs (`203G` free on `/home`). (2) `stale_wrong_path` and `symlink_to_stale` test fixtures initially passed `stale_ops` (which equaled `run.ops_log`) as a workload argument, causing `resolve_workload_args` to rewrite the argument to `<run_dir>/ops.jsonl`. (3) Using `std::time::Instant` in `proxy_cmd::tests::assert_pid_reaped` tripped `clippy::disallowed-types` under `-D warnings`.
- **Root Cause:** Unclean temp target placement exceeded tmpfs quota; test arguments intentionally equal to `run.ops_log` matched the `contracts_v2.md` rewrite rule; and `clippy.toml` forbids `std::time::Instant` in `chaos-cli` outside narrowly allowed wall-clock helpers.
- **Fix / Workaround:** Place isolated Cargo target directories under `.git/ticket-evidence/TNN/` on `/home` (and remove them after verification), pass distinct paths (`wrong_hardcoded_ops.jsonl`, `symlink_target.jsonl`) in fixtures that simulate ignoring `CHAOS_OPS_LOG` or symlinking outside the run dir, and use a bounded `for _ in 0..200` sleep loop in `assert_pid_reaped`. Also quote paths when sourcing helper env files because the repo path contains spaces.
- **Rule for Future Agents:** **Put isolated Cargo target dirs on `/home` (not `/tmp` tmpfs), quote repo paths in shell scripts, avoid `std::time::Instant` in tests, and keep negative `proxy-test` fixture paths distinct from `run.ops_log`.**

## GOTCHA-022: `10s` Heal Window Yields Empty Client History in Short Batch Tests & `is_definite_failure` Shrank Malformed Inputs

- **Ticket / Files:** T24 (`crates/oracle/src/generic_models.rs`, `crates/oracle/src/shrinker.rs`, `crates/chaos-wasm/src/lib.rs`)
- **Symptom:** (1) Pre-fix `chaos-cli verify reversed.jsonl --model kv --shrink` exited `1` and printed `Shrunk failing history: 1 ops -> 1 ops` because `KeyCheckStatus::is_definite_failure()` matched `KeyCheckStatus::Malformed(_) | KeyCheckStatus::NotLinearizable(_)`. (2) New batch tests running `SimConfig` with `duration_ns = 2s` and `max_nodes = 1` returned `NoViolation` instead of `Inconclusive`.
- **Root Cause:** (1) `history_shrinker` treated malformed records as linearizability failures and validated per key instead of whole-input. (2) `sim-kernel` starts `BeginHeal` at `duration_ns.saturating_sub(10s)`, so a `2s` batch simulation enters the heal window at `t = 0` before generating >= 2 completed client ops per key (`client.history()` is empty, making linearizability trivially `Valid`).
- **Fix / Workaround:** Renamed/restricted the predicate to `KeyCheckStatus::is_linearizability_violation()` (matching `NotLinearizable` only) with upfront `validate_generic_history`, and used `12s` (`12_000` ms) for batch `SimConfig` tests needing active client traffic before the `10s` heal window (matching `replay_dual_hash_and_trace_export_roundtrip`).
- **Rule for Future Agents:** **Use `duration_ns > 10s` (e.g., `12s`) for batch `SimConfig` tests that require client workload ops, and never classify malformed records as shrinkable or killable violations.**

## GOTCHA-023: `u64::MAX` Sentinel Masked Impossible Reads & Library Empty-Slice Coupling with `proxy_cmd`

- **Ticket / Files:** T25 (`crates/oracle/src/linearizability.rs`, `crates/oracle/src/generic_models.rs`, `crates/chaos-cli/src/verify_cmd.rs`, `crates/chaos-cli/src/proxy_cmd.rs`)
- **Symptom:** (1) `chaos-cli verify` reported `PASS: verified 1 ops across 1 keys` (`EXIT=0`) for an impossible `Get => Value("ghost")` with `complete_ns = 18446744073709551615` (`u64::MAX`). (2) Rejecting `&[]` inside `validate_generic_history` would turn `proxy_cmd`'s `T23` `whitespace_file` case from exit `4` (infrastructure failure) into exit `2` (invalid input), and rejecting `&[]` in `validate_history` would break pre-traffic `WasmChaosLab::step_ms`.
- **Root Cause:** (1) Both Wing & Gong DFS loops initialized `min_complete = u64::MAX` and returned `Linearizable` when `min_complete == u64::MAX`, and sorted by `complete_ns.unwrap_or(u64::MAX)`, conflating `Some(u64::MAX)` with `None`. (2) `proxy_cmd.rs` runs `validate_generic_history(&ops, model)` before checking `ops.is_empty()`.
- **Fix / Workaround:** Switched `min_complete` to `Option<u64>`, sorted by `(complete_ns.is_none(), complete_ns.unwrap_or(0), invoke_ns, op_id)`, kept empty slices vacuously valid in library validators, and rejected `indexed_ops.is_empty()` in `chaos-cli verify` with exit `2`. Also added `parse_jsonl_history_with_lines` / `validate_generic_history_with_lines` so `verify_cmd` reports exact 1-based line numbers for semantic errors.
- **Rule for Future Agents:** **Never use `u64::MAX` as a timestamp sentinel for `Option<u64>` completion fields—use `Option<u64>` and sort by `(complete_ns.is_none(), complete_ns.unwrap_or(0), ...)`—and check `proxy_cmd.rs` before tightening empty-history behavior in `oracle`.**

## GOTCHA-024: `LogMatching` Skipped `mismatch_pos`, Existing Fixture Masked It & `RaftLog::new` Resets `version`

- **Ticket / Files:** T26 (`crates/oracle/src/raft_invariants.rs`)
- **Symptom:** All 5 new `LogMatching` regression tests returned `Ok(())` before the fix: one-entry `(index=1, term=1)` command mismatch, non-`cmd` (`req_id`/`client_id`) mismatch, tail mismatch (synthetic & live), equal-term mismatch before differing-term suffixes, and conflicting restart with `log.version() == 0`. Fixing the loop also broke the pre-existing `log_matching_catches_divergent_prefix_under_shared_term` assertion (`contains("index 2")`) because its fixture had equal `term = 1` at index 1 and previously only passed by skipping `mismatch_pos = 0`.
- **Root Cause:** `check_log_matching_pair` looped `(mismatch_pos + 1)..shared_len` instead of `mismatch_pos..shared_len`, and compared only `.term` without `.index`. Separately, `RaftLog::new` initializes `version = 0` (`state.rs:45`), so `check_step` skipping `crashed` nodes without `invalidate_node` leaves stale `version` cache entries for direct callers.
- **Fix / Workaround:** Changed the loop to `mismatch_pos..shared_len` checking both `.index` and `.term`, formatted direct (`pos == mismatch_pos`) vs later-shared-term messages with `req`/`client`/`cmd`, called `self.invalidate_node(node.id)` for crashed nodes in `check_step`, and updated `log_matching_catches_divergent_prefix_under_shared_term` to use differing terms (`1` vs `2`) at index 1 and shared term `3` at index 2.
- **Rule for Future Agents:** **Always inspect `mismatch_pos` itself in prefix-equality invariants, verify test fixtures do not accidentally pass via the bug being fixed, and invalidate version caches whenever a node is observed crashed.**

## GOTCHA-025: Continuing Sibling Search After `BudgetExceeded` Causes Exponential Hang on Hostile Overlaps

- **Ticket / Files:** T27 (`crates/oracle/src/linearizability.rs`, `crates/oracle/src/generic_models.rs`)
- **Symptom:** The new `hostile_overlap_returns_inconclusive_under_state_and_memory_bounds` debug test hung past `120s` even after switching both engines to explicit heap frames with deterministic state and memory caps.
- **Root Cause:** Inheriting the old recursive DFS behavior (`SearchOutcome::BudgetExceeded => hit_budget = true`) kept exploring every remaining sibling branch after hitting `max_nodes` or `max_memory_bytes`. On a 24-op or 5,000-op full overlap, unwinding through remaining siblings re-entered `enter_state` exponentially many times just to re-report `BudgetExceeded`.
- **Fix / Workaround:** Returned `SearchOutcome::BudgetExceeded(reason)` immediately in `SearchCtx::run()` on the first state or memory exhaustion (removing `frame.budget_reason` from `SearchFrame`). `hostile` (24 ops, `200_000` states) now completes in `~640 ms` and `deep` (5,000 ops, `64 MiB` cap) in `~55 ms` in release, with `debug` oracle finishing all 58 tests in `11.46s`.
- **Rule for Future Agents:** **Abort the current key's search immediately once a deterministic state or memory budget triggers; never scan remaining siblings after exhaustion (while still checking other key partitions independently).**

## GOTCHA-026: Relative `BACKEND_REMEDIATION.md` Links in `T65`/`T66` & `ship_ticket.sh` Snapshot Temp Location

- **Ticket / Files:** Q00 (`specs/tickets/T65.md`, `specs/tickets/T66.md`, `scripts/ship_ticket.sh`)
- **Symptom:** The Q00 clean-checkout link verifier flagged `MISSING FILE` for `BACKEND_REMEDIATION.md#candidate-matrix` in `specs/tickets/T65.md:11` and `specs/tickets/T66.md:11`. Separately, `scripts/ship_ticket.sh` creates its snapshot with `mktemp -d` and runs `./scripts/gate_ticket.sh` inside it, which would build into `/tmp` (3.8 GiB tmpfs per `GOTCHA-021`) unless redirected.
- **Root Cause:** Both ticket cards under `specs/tickets/` omitted the leading `../` when linking `specs/BACKEND_REMEDIATION.md`, unlike `../BACKEND_ROADMAP.md#execution` on line 13. `mktemp -d` and Cargo default to `/tmp` and `$snapshot/target` when `TMPDIR`/`CARGO_TARGET_DIR` are unset.
- **Fix / Workaround:** Updated both links to `../BACKEND_REMEDIATION.md#candidate-matrix` (within `Q00`'s `specs/tickets/` scope) and passed `TMPDIR` and `CARGO_TARGET_DIR` under `.git/ticket-evidence/Q00/` on `/home` when invoking `ship_ticket.sh` (cleaning the temporary target dir afterward).
- **Rule for Future Agents:** **Always validate ticket links relative to `specs/tickets/` (`../` for sibling `specs/` docs) and set `TMPDIR` and `CARGO_TARGET_DIR` on `/home` when running `scripts/ship_ticket.sh` on tmpfs-constrained hosts.**

## GOTCHA-027: `SplitMix64` Salt Multiplication Overflow Without Explicit `u64` Type

- **Ticket / Files:** T28 (`crates/oracle/tests/history_cases.rs`)
- **Symptom:** `generators_are_deterministic_and_meet_minimum_counts` panicked in debug mode with `attempt to multiply with overflow` on `salt * 0x9E37_79B9_7F4A_7C15` (`salt == 2`); switching to `salt.wrapping_mul(...)` alone failed with `E0689: can't call method wrapping_mul on ambiguous numeric type {integer}`.
- **Root Cause:** `let salt = match model { ... }` inferred `{integer}` rather than `u64` until typed, and debug overflow checks trapped the golden-ratio constant multiplication.
- **Fix / Workaround:** Annotated `let salt: u64 = match model { ... }` and used `salt.wrapping_mul(0x9E37_79B9_7F4A_7C15)`. No other compiler, Clippy, or oracle issues arose in `T28`.
- **Rule for Future Agents:** **Type integer seed/salt bindings explicitly as `u64` and use `wrapping_mul`/`wrapping_add` for `SplitMix64` constants.**

## GOTCHA-028: Executing `wasm-bindgen` `chaos_wasm.wasm` Without `wasm-pack`, Plus Pre-Existing WASM/Native Sim Divergence
- **Ticket / Files:** Q01 (`scripts/check_wasm_verdicts.mjs`, `crates/chaos-wasm/src/lib.rs`)
- **Symptom:** (1) `wasm-pack` and `wasm-bindgen` CLI are not installed locally, while `node v26.13.1` and `wasm32-unknown-unknown` target are installed. (2) Running `chaos_wasm.wasm` directly in Node revealed that simulated runs already diverge between native and `wasm32`: on `seed=1, partition-storm, stale-leader-read, 30s`, native returns `Linearizability` violation (`t=3932.5ms`, trace digest `125b5fbc...`) while `wasm32` returns `violation: null` (`c8b640cb...`); on `seed=42, clean, 12s`, native returns `06da210d...` vs `wasm32` `2c967e20...`. (3) In `wasm-bindgen 0.2.131`, exported method symbols include hash suffixes and JS-import names (e.g. `__wbg___wbindgen_jspi_spawn_poll_...`), and `Result`-returning constructors take a `retptr` buffer (`(ptr, errIdx, isErr)`).
- **Root Cause:** Local host lacks `wasm-pack`; pre-existing target-width RNG divergence is already scheduled for `T38`/`T39` (`specs/backend_versions.md`).
- **Fix / Workaround:** `scripts/check_wasm_verdicts.mjs` loads the raw `cargo build --locked --target wasm32-unknown-unknown -p chaos-wasm` output in Node.js via a `Proxy` for `__wbindgen_placeholder__` (preserving throwing `__wbg___wbindgen_throw_*`), regex export lookup (`^wasmchaoslab_<fn>_[0-9a-f]+$`), and `__wbindgen_malloc`/`__wbindgen_free` `retptr` marshaling. Native-vs-WASM `deepEqual` parity checks cover `evaluate_history_verdict_v1` (zero RNG), while WASM batch/step partial verdicts use verified WASM seeds (`seed=2/5` batch, `seed=2/3` step). Also, `proxy_cmd::tests::cli_proxy_test_fails_closed_on_unsuccessful_sessions_and_reaps_children` once hit a transient ephemeral-port collision (`duplicate proxy_addr 127.0.0.1:36173`) and passed on rerun.
- **Rule for Future Agents:** **Do not claim native-vs-WASM simulation parity before `T38`/`T39`; execute `chaos_wasm.wasm` directly in Node with a `Proxy` placeholder and regex-matched exports when `wasm-pack` is absent, and re-read `memory.buffer` after every WASM call that can grow linear memory.**

## GOTCHA-029: Compiling Standalone `T27` Benchmark Requires `--extern raft_core` (No Product Issues in `Q02`)
- **Ticket / Files:** Q02 (`crates/oracle/src/search.rs`, `crates/oracle/src/linearizability.rs`, `crates/oracle/src/generic_models.rs`)
- **Symptom:** Compiling `.git/ticket-evidence/T27/bench.rs` directly via `rustc` with only `--extern oracle=...` failed with `E0432: unresolved import raft_core`; no compiler, Clippy, Raft, or oracle failures occurred in `Q02` itself (the `search.rs` extraction passed all tests and Clippy on the first run).
- **Root Cause:** `bench.rs` imports `raft_core::{KvCommand, KvResult, OpRecord}` directly rather than through `oracle`. Also, writing `.git/ticket-evidence/` receipts or `.git/index.lock` inside the default sandbox hits `Read-only file system` (`ticket_quality.py preflight` and `git add`).
- **Fix / Workaround:** Pass both `--extern oracle=<latest liboracle-*.rlib>` and `--extern raft_core=<latest libraft_core-*.rlib>` selected by mtime when rebuilding `bench.rs`, and keep only `.git/`-writing commands (`preflight`, `git add`, `ship_ticket.sh`) elevated when sandboxed.
- **Rule for Future Agents:** **When compiling standalone harnesses against `target/release/deps`, pass explicit `--extern` flags for every directly imported workspace crate picked by mtime, and leave `Q02`'s shared `search.rs` traversal as the sole engine in `oracle`.**

## GOTCHA-030: Closure Multi-Borrows in `HistoryIngestHooks` Tests & Clippy `type_complexity` / `err_expect`
- **Ticket / Files:** Q03 (`crates/chaos-cli/src/proxy_cmd.rs`, `crates/chaos-cli/src/verify_cmd.rs`)
- **Symptom:** (1) Simultaneous `read`, `parse`, and `admit` test closures capturing `ingested_path` and `captured_err` failed borrow checking with `E0499: cannot borrow captured_err as mutable more than once at a time`. (2) `gate_ticket.sh` Clippy (`-D warnings`) flagged `clippy::type_complexity` on `parse: &'a mut dyn FnMut(&str) -> Result<Vec<(usize, HistoryOp)>, String>` and `clippy::err_expect` on `.err().expect(...)` in `verify_cmd.rs`.
- **Root Cause:** Holding all three `&mut dyn FnMut` closures inside `HistoryIngestHooks` keeps their captures alive simultaneously; Clippy rejects complex inline trait-object signatures and `.err().expect()` chains.
- **Fix / Workaround:** Wrapped `ingested_path` and `captured_err` in `std::cell::RefCell` inside the single-threaded test helper, extracted `type ParseHistoryFn<'a> = ...`, derived `Debug` on `HistoryLoadError`, and switched tests to `.expect_err(...)`. Zero production/Raft/oracle issues occurred in `Q03`.
- **Rule for Future Agents:** **Use `RefCell` for test variables shared across sibling hook closures, alias complex `dyn FnMut` trait objects, and prefer `.expect_err(...)` with `#[derive(Debug)]` under `-D warnings`.**

## GOTCHA-031: Matching `libraft_core` Hash for Standalone `rustc` Harnesses & Witness Ordering
- **Ticket / Files:** Q04 (`crates/oracle/tests/minimization.rs`, scratch `repro_pre.rs` / `bench_post.rs`)
- **Symptom:** (1) Compiling standalone release benchmark harnesses against `liboracle-2e36f9b1bf006662.rlib` with the newest `libraft_core-7f75e86c87d74e87.rlib` failed with `E0308: expected &[raft_core::rpc::OpRecord], found &[OpRecord]` (two distinct `raft_core` crate hashes in `target/release/deps`), and vice versa for `liboracle-c8d4151c8b656924.rlib`. (2) `unresolved_writes_prefix_cutoff_sole_writer_and_chained_cas_stay_sound_and_bounded` failed expecting `[1, 2, 3]` when `res_sole.witness` returned `[2, 3, 1]`.
- **Root Cause:** (1) `target/release/deps` retained multiple `libraft_core-*.rlib` builds from different feature/profile runs, so pairing by mtime alone mismatched the `raft_core` dependency hash linked inside the chosen `liboracle-*.rlib`. (2) `prepare_key_ops` sorts completed ops (`op=2`, `op=3`) before indeterminate ops (`op=1`).
- **Fix / Workaround:** Match each `liboracle-*.rlib` with the `libraft_core-*.rlib` hash it was compiled against (`16c19e22e6a863af` for pre-Q04 `2e36f9b1bf006662`; `7f75e86c87d74e87` for post-Q04 `c8d4151c8b656924`), and assert `vec![2, 3, 1]` matching `prepare_key_ops` order. Zero production, Clippy, or determinism issues occurred in `Q04`.
- **Rule for Future Agents:** **When linking standalone `rustc` harnesses against `target/release/deps`, match `libraft_core-*.rlib` to the exact `raft_core` crate hash linked into `liboracle-*.rlib` (on `E0308` duplicate-crate errors, try the matching hash), and expect completed ops before indeterminate ops in minimized V1 witnesses.**

## GOTCHA-032: Global `#[global_allocator]` Bool Noise, `libtest` Prefix & Serial `gate_ticket.sh`
- **Ticket / Files:** Q05 (`crates/oracle/tests/queue_growth.rs`, `crates/oracle/src/search.rs`)
- **Symptom:** (1) `run_q05_release_matrix` initially printed zero rows because `libtest` prefixed the first stdout line with `test measure_single_case_subprocess ... PERF ...`. (2) `CountingAlloc` gated only by a global `AtomicBool` recorded a transient `+2` alloc / `+144 B` spike (`end_live = 274` instead of `130`) during one run (and risked cross-thread bleed under parallel `cargo test`). (3) Pass 1 of the new `search.rs` duplicate-pruning test failed at `max_memory_bytes = 664` because the forced `op3` push needed `664 + 8 = 672 B`. (4) Running `./scripts/gate_ticket.sh` without `RUST_TEST_THREADS=1` failed `proxy_cmd::tests::cli_proxy_test_fails_closed_on_unsuccessful_sessions_and_reaps_children` (expected serial process test rule).
- **Root Cause:** (1) `line.starts_with("PERF ")` missed `libtest`'s inline test prefix. (2) Unfiltered global `MEASURING` counts allocations from sibling or `libtest` threads. (3) Forced `undo_bits` push adds `8 B` before duplicate pruning on Branch 2. (4) `proxy_cmd` tests require `RUST_TEST_THREADS=1` per roadmap.
- **Fix / Workaround:** Matched `line.find("PERF ").or_else(|| line.find("ALLOC "))`, added a zero-alloc `const { Cell::new(false) }` ELF `thread_local!` `IN_MEASURE` guard inside `CountingAlloc`, tightened the `search.rs` test thresholds to `671` (fails at `used_bytes: 664`) vs `672` (prunes duplicate `([3], 2)` -> `NotLinearizable`), and ran `RUST_TEST_THREADS=1 CARGO_BUILD_JOBS=2 ./scripts/gate_ticket.sh`. Zero Raft or oracle safety bugs occurred in `Q05`.
- **Rule for Future Agents:** **Always guard custom `#[global_allocator]` test counters with a `const`-initialized `thread_local!` flag (never a bare global `AtomicBool`), search substrings rather than `starts_with` when parsing `--nocapture` subprocess output from `libtest`, and always run `./scripts/gate_ticket.sh` with `RUST_TEST_THREADS=1`.**

## GOTCHA-033: No New Issues in `Q06` (`too_many_arguments` & `assert`-Line Audit Habit)
- **Ticket / Files:** Q06 (`crates/oracle/src/{generic_models,linearizability,raft_invariants}.rs`, `crates/chaos-cli/src/proxy_cmd.rs`)
- **Symptom:** None — all 4 refactored test modules compiled and passed debug/release tests, Clippy (`-D warnings`), `gate_ticket.sh`, `wasm32` check, and `check_determinism.sh` on the first run (`0` compiler errors, `0` code warnings, `0` test failures).
- **Root Cause:** N/A (proactively grouped `write_proxy_toml` parameters into `ProxyTomlSpec` before editing to stay under Clippy's 7-argument limit, and placed the isolated negative-expectation copy on `/home` under `.git/ticket-evidence/Q06/` per `GOTCHA-021`).
- **Fix / Workaround:** N/A. Added an `assert`-line diff check comparing removed vs added `assert` lines across `git diff --cached` (`0/0` in all 3 `oracle` files; `1/1` rename `valid_ops -> VALID_KV_JSONL` in `proxy_cmd.rs`).
- **Rule for Future Agents:** **During test-only refactors, group TOML/fixture parameters into a small struct to avoid `clippy::too_many_arguments`, verify every hunk sits at or after `#[cfg(test)] mod tests {`, and diff `assert` lines directly to prove no assertions were altered or dropped.**

## GOTCHA-034: Reused Cargo Metadata Hash for `liboracle-*.rlib` (No Product Issues in `Q07`)
- **Ticket / Files:** Q07 (`docs/backend/quality_review.md`, `.git/ticket-evidence/T27/bench.rs`)
- **Symptom:** None in production/tests — all 10 `Q07` verification commands exited `0` on the first run. One momentary audit check flagged `target/release/deps/liboracle-2e36f9b1bf006662.rlib` because `docs/backend/minimization.md:10` previously showed that same filename hash for a pre-`Q04` release build.
- **Root Cause:** Cargo derives `.rlib` filename hashes from crate/feature/dependency metadata rather than source contents, so rebuilding `oracle` in place overwrites the same hash (`liboracle-2e36f9b1bf006662.rlib`). Checking mtimes (`19:43:34`, newer than `crates/oracle/src/` `19:39:19`) and symbols (`oracle::search::SearchCtx`, `run_search_with_work`, `trimmed_mask_len`, `minimization incomplete`) confirmed it is `HEAD` (`e168a70`), whereas `liboracle-b758a6d165c2c07c.rlib` (`Dec 25 21:07`) is the stale pre-`Q02` artifact.
- **Fix / Workaround:** Verified both mtimes and embedded symbols inside `liboracle-2e36f9b1bf006662.rlib` and `t27_bench`, and recorded the 2 `MINOR` wording precision fixes in `docs/backend/quality_review.md` (`not recorded in baseline / grep-filtered` and `{hash}` vs `{trace_hash}`).
- **Rule for Future Agents:** **Never rely on a Cargo `.rlib` filename hash alone to tell pre- vs post-edit builds apart—check mtime and embedded symbols (or use a fresh `CARGO_TARGET_DIR`).**
