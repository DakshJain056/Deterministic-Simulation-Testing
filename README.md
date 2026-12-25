# chaos-sim: Deterministic Simulation Testing Engine & Sans-IO Raft Cluster

> Built in the lineage of FoundationDB and TigerBeetle (`VOPR`): a dual-runtime, Sans-IO Raft KV cluster verified by a single-seed deterministic chaos engine, per-key Wing & Gong linearizability oracle, delta-debugging trace minimizer, and interactive zero-build Lamport visualizer.

## 1. Mutation Testing Proof (5 Historical Raft Bugs)

Measured with `./scripts/run_mutations.sh 500` (`profile=apocalypse`, `500` seeds per bug, `sim_duration=60s`, `workers=8`, `wall=120.24s`). The clean baseline (`--inject-bug none`, `500` seeds, `wall=35.90s`) passed with **0 safety**, **0 linearizability**, and **0 liveness violations** (`299,035 events/s`, `12.19 cluster-hours/min`).

| Injected Bug | Detection Rate (500 seeds) | Median Time to Detect (Virtual) | Median Time to Detect (Wall-Clock) | Catching Oracle | Reproducible Command |
| :--- | :---: | :---: | :---: | :--- | :--- |
| **1. Raft Figure 8** | `3/500 (0.6%)` | `14023.7 ms` | `28.7 ms` | `StateMachineSafety` | `cargo run --release -p chaos-cli -- replay --seed 423 --profile apocalypse --sim-duration 60s --inject-bug figure8` |
| **2. Stale Leader Read** | `291/500 (58.2%)` | `22677.5 ms` | `738.8 ms` | `Linearizability` | `cargo run --release -p chaos-cli -- replay --seed 1 --profile apocalypse --sim-duration 60s --inject-bug stale-leader-read` |
| **3. Missing `fsync` on `voted_for`** | `6/500 (1.2%)` | `40168.4 ms` | `241.4 ms` | `StateMachineSafety (5), ElectionSafety (1)` | `cargo run --release -p chaos-cli -- replay --seed 25 --profile apocalypse --sim-duration 60s --inject-bug missing-fsync-vote` |
| **4. Missing Term Guard** | `451/500 (90.2%)` | `14648.3 ms` | `42.0 ms` | `StateMachineSafety` | `cargo run --release -p chaos-cli -- replay --seed 0 --profile apocalypse --sim-duration 60s --inject-bug missing-term-guard` |
| **5. Unordered Commit Apply** | `500/500 (100.0%)` | `5194.8 ms` | `9.6 ms` | `StateMachineSafety (478), LogMatching (22)` | `cargo run --release -p chaos-cli -- replay --seed 0 --profile apocalypse --sim-duration 60s --inject-bug unordered-commit` |

All 5/5 bugs pass clean verification (`--inject-bug none`) on their respective failing seeds.

## 2. DST Simulator vs. Real Localhost TCP Cluster (Same `raft-core`)

Both runtimes drive the exact same Sans-IO `raft-core::RaftNode` (`crates/raft-core` has zero `tokio`, zero `std::net`/`fs`/`thread`, zero wall-clock time).

- Real TCP run: `cargo run --release -p real-runtime -- bench-cluster --duration-secs 15` (`5` OS processes on `127.0.0.1`, `3` closed-loop clients, `File::sync_all()` + atomic rename persistence, `2` `SIGKILL`s & restarts, `avg failover=183.7 ms`, `max=197.0 ms`, `p50=1.61 ms / p99=5.44 ms`, `disk reload verified=true`, `all nodes converged=true`).
- Full DST run: `./target/release/chaos-cli fuzz --profile apocalypse --seeds 2500 --sim-duration 30s --workers 8` (includes virtual disk, asymmetric partitions, crashes, `WhiteBoxOracle`, and per-key linearizability verification).

| Metric | In-Process DST Baseline (`bench-cluster`) | Full DST Engine (`chaos-cli`, 8 workers) | Real Localhost TCP (`real-runtime`) |
| :--- | :--- | :--- | :--- |
| **Simulated Cluster-Hours / Wall-Clock Min** | `1.68 cluster-hours/min` (1 thread) | `34.95 cluster-hours/min` (8 workers) | `0.0167 cluster-hours/min` (`1.00x` real time) |
| **Speedup vs. Real Time** | `100.8x` (single-threaded baseline) | `2,097x` (parallel 8-worker fuzzing) | `1x baseline` |
| **Throughput (Ops/sec)** | `6,810 ops/sec` (`101.5x` TCP) | `29,705.8 completed ops/sec` (`442.7x` TCP) | `67.1 ops/sec` (`1,006` ops in `15.00 s`) |
| **Reproducibility** | `100% single-seed` | `100% bit-for-bit (Blake3)` | `Non-deterministic (OS/TCP/SIGKILL jitter)` |

## 3. Chaos Resilience Matrix (10,000 Seeds, Clean Implementation)

Every profile ran `2,500` seeds (`0..2500`) at `sim_duration=30s` with `workers=8` (total wall time: `334.29 s`, `6,272,413` completed ops / `6,438,565` total ops, `26,990` leader failovers, **0 safety**, **0 linearizability**, and **0 liveness violations**).

| Profile | Seeds | Safety Violations | Linearizability Violations | Liveness Violations | p50 / p99 Commit Latency | Mean Failover Time | Throughput (`events/s`, `cluster-hours/min`) |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| `flaky-wan` | `2,500` | `0` | `0` | `0` | `41.8 ms / 103.3 ms` | `313.7 ms` (`5,374` failovers) | `561,931/s`, `13.60 hr/min` (`68.93s`) |
| `partition-storm` | `2,500` | `0` | `0` | `0` | `17.2 ms / 266.6 ms` | `558.9 ms` (`7,184` failovers) | `517,655/s`, `16.59 hr/min` (`56.54s`) |
| `crash-recovery` | `2,500` | `0` | `0` | `0` | `10.4 ms / 26.7 ms` | `270.7 ms` (`6,156` failovers) | `289,453/s`, `5.15 hr/min` (`181.99s`) |
| `apocalypse` | `2,500` | `0` | `0` | `0` | `29.9 ms / 378.2 ms` | `1073.9 ms` (`8,276` failovers) | `767,451/s`, `34.95 hr/min` (`26.83s`) |

Reproduce any profile:

```bash
for profile in flaky-wan partition-storm crash-recovery apocalypse; do
  cargo run --release -p chaos-cli -- fuzz --profile "$profile" --seeds 2500 --sim-duration 30s --workers 8
done
```

## 4. Interactive Lamport Trace Viewer

Open [`viewer/index.html`](viewer/index.html) locally (via `python3 -m http.server --directory viewer` or drag-and-drop on `file://`) or via GitHub Pages at [dakshjain056.github.io/Deterministic-Simulation-Testing/viewer/](https://dakshjain056.github.io/Deterministic-Simulation-Testing/viewer/) to inspect pre-shrunk failure traces frame-by-frame with zero build step.

| Sample Trace | Size / Events | Faults Shrunk | Catching Oracle | Reproduce & Export Command |
| :--- | :---: | :---: | :--- | :--- |
| [`viewer/samples/figure8.json`](viewer/samples/figure8.json) | `9.0 MB` / `7,219` | `24 -> 18` | `StateMachineSafety` (`t=22041.4 ms`, index `184`) | `cargo run --release -p chaos-cli -- replay --seed 423 --profile apocalypse --sim-duration 60s --inject-bug figure8 --shrink --export-trace viewer/samples/figure8.json` |
| [`viewer/samples/stale_leader_read.json`](viewer/samples/stale_leader_read.json) | `1.8 MB` / `1,830` | `3 -> 2` | `Linearizability` (`t=3932.5 ms`, `Get(k0) => Some("v16")`) | `cargo run --release -p chaos-cli -- replay --seed 1 --profile partition-storm --sim-duration 30s --inject-bug stale-leader-read --shrink --export-trace viewer/samples/stale_leader_read.json` |

### Bit-for-Bit Determinism Verification

```bash
./scripts/check_determinism.sh
# Run 1 Blake3: 00160bd3cd3e36e04a985c4ca6bbddb8379178160b17c0d420bf3a05c08a3fe9
# Run 2 Blake3: 00160bd3cd3e36e04a985c4ca6bbddb8379178160b17c0d420bf3a05c08a3fe9
# [3/3] PASS: Bit-for-bit deterministic replay verified.
```

## 5. Engineering Decisions & Lessons Learned

Key architectural choices and hard-won Raft/DST lessons are tracked in [`docs/memory/DECISIONS.md`](docs/memory/DECISIONS.md) and [`docs/memory/WORKAROUNDS_AND_GOTCHAS.md`](docs/memory/WORKAROUNDS_AND_GOTCHAS.md):

- **Compiler-enforced determinism (`ADR-001`):** Root `clippy.toml` forbids `HashMap`, `HashSet`, `Instant`, `SystemTime`, and `rand::thread_rng`, gated on every ticket via `cargo clippy --workspace --all-targets -- -D warnings`.
- **1-based log sentinel & timer epoch fencing (`ADR-002`, `GOTCHA-001`, `GOTCHA-005`):** Eliminated off-by-one Raft indexing bugs and guarded queued `TimerFired` events with both per-node `timer_id` and crash/restart `node_epoch`.
- **Linearizable client write retries (`GOTCHA-010`, `ADR-016`):** Clean-build chaos fuzzing caught non-idempotent `CAS` retries committing twice across `NotLeader` step-down (`11/100` clean `apocalypse` 60s seeds); resolved with stable `req_id` retries (decoupled `timeout_id`) and a replay-reconstructed `(client_id, req_id)` deduplication table in `raft-core`.
- **Isolating historical Raft bugs from masking optimizations (`GOTCHA-011`, `GOTCHA-013`):** `become_leader`'s Raft §8 no-op sentinel mathematically shadowed `figure8` (and omitting it alone triggered `ReadIndex` bugs instead); fixing `leader_noop_index = last_log_index()` isolated true §5.4.2 `StateMachineSafety` failures. Adding a bug-agnostic dirty-disk power-loss fault (`has_pending()`) exposed `missing-fsync-vote` where coarse 800–3200 ms crash windows missed it.
- **Sound shrinking & linearizability diagnostics (`GOTCHA-002`, `GOTCHA-008`, `GOTCHA-009`, `GOTCHA-012`):** Preserved `SimConfig::duration_ns` during `ddmin`, aligned `CasResult::current` to post-swap semantics, retained indeterminate writes invoked before the prefix cutoff during `minimize_conflict`, and added `RaftLog::version()` dirty-checking in `WhiteBoxOracle` (cutting `oracle` debug tests from `40.18 s` to `4.08 s` and boosting full `apocalypse` throughput by `~3.8–4.6x`).
