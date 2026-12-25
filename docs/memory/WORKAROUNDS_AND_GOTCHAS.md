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
