# chaos-sim: Linearizability Verifier, Localhost Chaos Proxy & Live WASM DST Lab

[![CI](https://github.com/DakshJain056/Deterministic-Simulation-Testing/actions/workflows/ci.yml/badge.svg)](https://github.com/DakshJain056/Deterministic-Simulation-Testing/actions/workflows/ci.yml)
[![Deploy WASM Viewer to GitHub Pages](https://github.com/DakshJain056/Deterministic-Simulation-Testing/actions/workflows/pages.yml/badge.svg)](https://github.com/DakshJain056/Deterministic-Simulation-Testing/actions/workflows/pages.yml)

> **One Rust binary (`chaos-cli`) + one zero-build browser lab to catch concurrency and consensus bugs before production.** Built in the lineage of FoundationDB and TigerBeetle (`VOPR`).

**Live Interactive Browser Lab:** [dakshjain056.github.io/Deterministic-Simulation-Testing](https://dakshjain056.github.io/Deterministic-Simulation-Testing/) *(runs `raft-core` + `sim-kernel` + `oracle` compiled to WebAssembly right in your browser, plus a universal trace & NDJSON history inspector)*

---

## 3-in-1 Developer Toolkit

1. **Zero-Code Linearizability CLI + Automatic Counterexample Shrinker (`chaos-cli verify`)**
   Pipe operation histories (`.jsonl` NDJSON) from **Python, Go, Java, TypeScript, or Rust** clients into `chaos-cli verify`. Checks 5 built-in sequential models (`kv`, `register`, `lock`, `counter`, `queue`), handles indeterminate/timed-out writes soundly, shrinks failing histories via Zeller `ddmin`, prints an ASCII timeline, writes a standalone zero-server HTML report, and returns CI-friendly exit codes (`0` valid, `1` violation, `2` input/schema error).
2. **Single-Binary Localhost Chaos Proxy (`chaos-cli proxy-test`)**
   "Mini-Jepsen" for laptops and GitHub Actions. A protocol-agnostic Tokio TCP proxy mesh (`crates/chaos-proxy`) plus a deterministic `SIGKILL`/restart process nemesis with RAII + `SIGINT` cleanup. Injects latency, drops, asymmetric partitions, blackholes, and hard crashes against any clustered server binary, then automatically verifies and shrinks the workload's `ops.jsonl` history.
3. **Live Browser WASM Chaos Lab + Sans-IO Raft DST Proof Engine**
   Test-drive single-seed Deterministic Simulation Testing directly in the browser ([open live lab](https://dakshjain056.github.io/Deterministic-Simulation-Testing/)), inspect Lamport space-time RPC traces and shrunk Raft counterexamples, and review the full dual-runtime Sans-IO `raft-core` proof suite (`5/5` historical Raft bugs caught, `10,000/10,000` clean seeds passing, `2,097x` real-time parallel fuzzing).

---

## Why This vs. Porcupine, Toxiproxy, or Jepsen?

| Capability | Porcupine | Toxiproxy | Jepsen | `chaos-sim` |
| :--- | :---: | :---: | :---: | :---: |
| **Language-agnostic log checking** (Python/Go/Java/TS/Rust) | No *(Go library)* | No | No *(Clojure tests)* | **Yes** (`ops.jsonl` NDJSON CLI) |
| **Built-in models** (`kv`, `register`, `lock`, `counter`, `queue`) | Custom Go models | — | Custom Clojure models | **Yes** (5 built-in + exit `0`/`1`/`2`) |
| **Automatic counterexample shrinking** (`ddmin`) | Minimal visual history | — | Manual / nemesis | **Yes** (`--shrink` + JSON export) |
| **Offline HTML counterexample report** | Optional Go HTML | — | Plots/logs | **Yes** (zero-server self-contained HTML) |
| **TCP fault injection proxy** (delay/drop/partition/RST) | No | Yes | Yes *(iptables/tc)* | **Yes** (`chaos-proxy`, zero root) |
| **Process `SIGKILL` / restart nemesis with RAII cleanup** | No | No | Yes | **Yes** (`chaos-cli proxy-test`) |
| **Setup weight** | Go repo integration | Proxy + client code | Heavy (Clojure + multi-VM) | **Single binary + `chaos.toml`** *(localhost)* |
| **Live browser WASM DST lab & Lamport trace viewer** | No | No | No | **Yes** (zero-build GitHub Pages) |
| **Multi-machine datacenter / kernel-level faults** | No | No | **Yes** *(gold standard)* | No *(targets laptop & CI)* |

> **Honest positioning:** `chaos-sim` does not replace full multi-host Jepsen audits for bare-metal networking or filesystem corruption. It catches the vast majority of linearizability, retry, lock, and failover bugs in **seconds on a laptop or in GitHub Actions**, with zero root privileges or JVM/Clojure setup.

---

## 30-Second Quickstarts

Build once (or install onto `$PATH` with `cargo install --path crates/chaos-cli`):

```bash
cargo build --release -p chaos-cli
```

### A. Verify Any Service's NDJSON Operation Log (Zero Code Changes)

Log one JSON object per operation (schema in [`specs/contracts_v2.md`](specs/contracts_v2.md); `complete_ns: null` marks an indeterminate/timed-out op):

```json
{"op_id": 1, "client_id": 1, "key": "k0", "invoke_ns": 100, "complete_ns": 250, "op": {"type": "Put", "value": "v1"}, "result": {"type": "Ok"}}
{"op_id": 2, "client_id": 2, "key": "k0", "invoke_ns": 150, "complete_ns": 300, "op": {"type": "Get"}, "result": {"type": "Value", "value": "v1"}}
{"op_id": 3, "client_id": 3, "key": "k0", "invoke_ns": 320, "complete_ns": null, "op": {"type": "Put", "value": "v2"}, "result": null}
{"op_id": 4, "client_id": 1, "key": "k0", "invoke_ns": 400, "complete_ns": 500, "op": {"type": "Cas", "expected": "v2", "new_value": "v3"}, "result": {"type": "CasResult", "swapped": true, "current": "v2"}}
```

*(Note: `chaos-cli verify` uses standard pre-swap `CasResult.current` semantics — see `ADR-017` / `GOTCHA-014`.)*

```bash
# Valid KV history -> exit code 0
./target/release/chaos-cli verify examples/sample_valid_kv.jsonl --model kv

# Buggy distributed lock -> shrinks 5 ops -> 2 ops, prints ASCII timeline, writes offline HTML -> exit code 1
./target/release/chaos-cli verify examples/sample_buggy_lock.jsonl \
  --model lock \
  --shrink \
  --html lock-report.html \
  --json-out lock-shrunk.json
```

### B. Run a Localhost "Mini-Jepsen" Chaos Test (`chaos.toml`)

Start from the template at [`examples/chaos.toml`](examples/chaos.toml), point `[[nodes]]` at your server binary (Go, Python, Java, Rust, etc.) listening on `listen_addr` while connecting peers/clients through `proxy_addr`, and add a `[workload]` command that writes `ops.jsonl`:

```toml
[run]
duration_secs = 15
seed = 42
model = "kv"                  # kv | register | lock | counter | queue
shrink = true
html_report = "chaos-report.html"
ops_log = "proxy-ops.jsonl"

[chaos]
drop_prob = 0.05
min_delay_ms = 5
max_delay_ms = 40
partition_interval_secs = 4
crash_interval_secs = 6
heal_window_secs = 4

[[nodes]]
id = 0
listen_addr = "127.0.0.1:19100"
proxy_addr  = "127.0.0.1:19000"
cmd = "./my-kv-node"
args = ["--id", "0", "--listen", "127.0.0.1:19100", "--peers", "127.0.0.1:19000,127.0.0.1:19001,127.0.0.1:19002"]

[workload]
cmd = "python3"
args = ["my_client.py", "--target", "127.0.0.1:19000", "--out", "proxy-ops.jsonl"]
```

```bash
./target/release/chaos-cli proxy-test --config chaos.toml
# Exit codes: 0 = linearizable | 1 = violation found | 2 = config/input error | 130 = SIGINT (children reaped)
```

*(All direct child processes are killed and reaped on normal exit, errors, panics, and `SIGINT`. Wrapper scripts should `exec` the server binary.)*

### C. Add `chaos-cli verify` to GitHub Actions CI

```yaml
- name: Verify distributed history for linearizability
  run: |
    chaos-cli verify ops.jsonl --model kv --shrink --html chaos-report.html
```

### D. Run the Live WASM Chaos Lab Locally

```bash
# Requires: cargo install wasm-pack && rustup target add wasm32-unknown-unknown
./scripts/build_wasm_viewer.sh
python3 -m http.server -d viewer 8080
# Open http://127.0.0.1:8080/index.html
```

Even without building `viewer/pkg/`, `viewer/index.html` automatically falls back to the **Universal Inspector** mode where you can inspect Raft `TraceFile` JSON, `HistoryOp[]` JSON, and `.jsonl` NDJSON files (with pre-loaded `samples/figure8.json`, `samples/stale_leader_read.json`, `sample_buggy_lock.jsonl`, and `sample_valid_kv.jsonl`).

---

## Proof of Correctness: Dual-Runtime Sans-IO Raft Benchmarks

All numbers below are real measured outputs recorded in `T13` against the exact same Sans-IO `crates/raft-core` state machine.

### 1. Mutation Testing Proof (5 Historical Raft Bugs)

Measured with `./scripts/run_mutations.sh 500` (`profile=apocalypse`, `500` seeds per bug, `sim_duration=60s`, `workers=8`, `wall=120.24s`). The clean baseline (`--inject-bug none`, `500` seeds, `wall=35.90s`) passed with **0 safety**, **0 linearizability**, and **0 liveness violations** (`299,035 events/s`, `12.19 cluster-hours/min`).

| Injected Bug | Detection Rate (500 seeds) | Median Time to Detect (Virtual) | Median Time to Detect (Wall-Clock) | Catching Oracle | Reproducible Command |
| :--- | :---: | :---: | :---: | :--- | :--- |
| **1. Raft Figure 8** | `3/500 (0.6%)` | `14023.7 ms` | `28.7 ms` | `StateMachineSafety` | `cargo run --release -p chaos-cli -- replay --seed 423 --profile apocalypse --sim-duration 60s --inject-bug figure8` |
| **2. Stale Leader Read** | `291/500 (58.2%)` | `22677.5 ms` | `738.8 ms` | `Linearizability` | `cargo run --release -p chaos-cli -- replay --seed 1 --profile apocalypse --sim-duration 60s --inject-bug stale-leader-read` |
| **3. Missing `fsync` on `voted_for`** | `6/500 (1.2%)` | `40168.4 ms` | `241.4 ms` | `StateMachineSafety (5), ElectionSafety (1)` | `cargo run --release -p chaos-cli -- replay --seed 25 --profile apocalypse --sim-duration 60s --inject-bug missing-fsync-vote` |
| **4. Missing Term Guard** | `451/500 (90.2%)` | `14648.3 ms` | `42.0 ms` | `StateMachineSafety` | `cargo run --release -p chaos-cli -- replay --seed 0 --profile apocalypse --sim-duration 60s --inject-bug missing-term-guard` |
| **5. Unordered Commit Apply** | `500/500 (100.0%)` | `5194.8 ms` | `9.6 ms` | `StateMachineSafety (478), LogMatching (22)` | `cargo run --release -p chaos-cli -- replay --seed 0 --profile apocalypse --sim-duration 60s --inject-bug unordered-commit` |

All 5/5 bugs pass clean verification (`--inject-bug none`) on their respective failing seeds.

### 2. DST Simulator vs. Real Localhost TCP Cluster (Same `raft-core`)

Both runtimes drive the exact same Sans-IO `raft-core::RaftNode` (`crates/raft-core` has zero `tokio`, zero `std::net`/`fs`/`thread`, zero wall-clock time).

- Real TCP run: `cargo run --release -p real-runtime -- bench-cluster --duration-secs 15` (`5` OS processes on `127.0.0.1`, `3` closed-loop clients, `File::sync_all()` + atomic rename persistence, `2` `SIGKILL`s & restarts, `avg failover=183.7 ms`, `max=197.0 ms`, `p50=1.61 ms / p99=5.44 ms`, `disk reload verified=true`, `all nodes converged=true`).
- Full DST run: `./target/release/chaos-cli fuzz --profile apocalypse --seeds 2500 --sim-duration 30s --workers 8` (includes virtual disk, asymmetric partitions, crashes, `WhiteBoxOracle`, and per-key linearizability verification).

| Metric | In-Process DST Baseline (`bench-cluster`) | Full DST Engine (`chaos-cli`, 8 workers) | Real Localhost TCP (`real-runtime`) |
| :--- | :--- | :--- | :--- |
| **Simulated Cluster-Hours / Wall-Clock Min** | `1.68 cluster-hours/min` (1 thread) | `34.95 cluster-hours/min` (8 workers) | `0.0167 cluster-hours/min` (`1.00x` real time) |
| **Speedup vs. Real Time** | `100.8x` (single-threaded baseline) | `2,097x` (parallel 8-worker fuzzing) | `1x baseline` |
| **Throughput (Ops/sec)** | `6,810 ops/sec` (`101.5x` TCP) | `29,705.8 completed ops/sec` (`442.7x` TCP) | `67.1 ops/sec` (`1,006` ops in `15.00 s`) |
| **Reproducibility** | `100% single-seed` | `100% bit-for-bit (Blake3)` | `Non-deterministic (OS/TCP/SIGKILL jitter)` |

### 3. Chaos Resilience Matrix (10,000 Seeds, Clean Implementation)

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

### 4. Interactive Lamport Trace Viewer & Shrunk Failure Traces

Open [`viewer/index.html`](viewer/index.html) locally (via `python3 -m http.server -d viewer 8080` or drag-and-drop on `file://`) or via GitHub Pages at [dakshjain056.github.io/Deterministic-Simulation-Testing/](https://dakshjain056.github.io/Deterministic-Simulation-Testing/) to inspect pre-shrunk failure traces frame-by-frame with zero build step.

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

---

## Workspace Layout

| Crate / Directory | Role |
| :--- | :--- |
| [`crates/raft-core`](crates/raft-core) | Pure Sans-IO Raft state machine (zero I/O, zero `tokio`, zero threads, zero wall-clock time) |
| [`crates/sim-kernel`](crates/sim-kernel) | Discrete-event heap, virtual clock, directed asymmetric network, volatile/durable disk, 5 chaos profiles |
| [`crates/oracle`](crates/oracle) | White-box Raft invariants, V1/V2 per-key Wing & Gong linearizability checkers, `ddmin` fault & history shrinkers |
| [`crates/chaos-proxy`](crates/chaos-proxy) | Protocol-agnostic Tokio TCP chaos proxy mesh (`SO_LINGER(0)` RST, active-stream preemption) + RAII process nemesis |
| [`crates/chaos-cli`](crates/chaos-cli) | Unified CLI: `fuzz`, `replay`, `benchmark-mutations`, `verify`, `proxy-test` |
| [`crates/chaos-wasm`](crates/chaos-wasm) | `wasm-bindgen` bridge compiling `raft-core` + `sim-kernel` + `oracle` to `wasm32-unknown-unknown` |
| [`crates/real-runtime`](crates/real-runtime) | Standalone Tokio TCP + `File::sync_all()` Raft runner & DST-vs-TCP benchmark |
| [`viewer/index.html`](viewer/index.html) | Zero-build HTML5 Canvas Live WASM Chaos Lab + Universal Trace/History Inspector |
| [`examples/`](examples/) | Sample histories (`sample_valid_kv.jsonl`, `sample_buggy_lock.jsonl`) and `chaos.toml` template |

---

## Engineering Decisions & Lessons Learned

Key architectural choices and hard-won Raft/DST lessons are tracked in [`docs/memory/DECISIONS.md`](docs/memory/DECISIONS.md) and [`docs/memory/WORKAROUNDS_AND_GOTCHAS.md`](docs/memory/WORKAROUNDS_AND_GOTCHAS.md):

- **Compiler-enforced determinism (`ADR-001`):** Root `clippy.toml` forbids `HashMap`, `HashSet`, `Instant`, `SystemTime`, and `rand::thread_rng`, gated on every ticket via `cargo clippy --workspace --all-targets -- -D warnings`.
- **1-based log sentinel & timer epoch fencing (`ADR-002`, `GOTCHA-001`, `GOTCHA-005`):** Eliminated off-by-one Raft indexing bugs and guarded queued `TimerFired` events with both per-node `timer_id` and crash/restart `node_epoch`.
- **Linearizable client write retries (`GOTCHA-010`, `ADR-016`):** Clean-build chaos fuzzing caught non-idempotent `CAS` retries committing twice across `NotLeader` step-down (`11/100` clean `apocalypse` 60s seeds); resolved with stable `req_id` retries (decoupled `timeout_id`) and a replay-reconstructed `(client_id, req_id)` deduplication table in `raft-core`.
- **Isolating historical Raft bugs from masking optimizations (`GOTCHA-011`, `GOTCHA-013`):** `become_leader`'s Raft §8 no-op sentinel mathematically shadowed `figure8` (and omitting it alone triggered `ReadIndex` bugs instead); fixing `leader_noop_index = last_log_index()` isolated true §5.4.2 `StateMachineSafety` failures. Adding a bug-agnostic dirty-disk power-loss fault (`has_pending()`) exposed `missing-fsync-vote` where coarse 800–3200 ms crash windows missed it.
- **Sound shrinking & linearizability diagnostics (`GOTCHA-002`, `GOTCHA-008`, `GOTCHA-009`, `GOTCHA-012`):** Preserved `SimConfig::duration_ns` during `ddmin`, aligned V1 `CasResult::current` to post-swap semantics, retained indeterminate writes invoked before the prefix cutoff during `minimize_conflict`, and added `RaftLog::version()` dirty-checking in `WhiteBoxOracle` (cutting `oracle` debug tests from `40.18 s` to `4.08 s` and boosting full `apocalypse` throughput by `~3.8–4.6x`).
- **Tooling expansions (`ADR-017`–`ADR-022`, `GOTCHA-014`–`GOTCHA-017`):** Added 5 language-agnostic sequential models with standard pre-swap `Cas` in V2, offline XSS-safe HTML counterexample reports, `watch` policy-epoch TCP proxy preemption with `SO_LINGER(0)` RST and PID-reuse-safe RAII reaping, target-scoped `getrandom/js` WASM bridging, and a dual-mode browser lab that gracefully degrades when `viewer/pkg/` is unbuilt.

See [`docs/memory/DECISIONS.md`](docs/memory/DECISIONS.md) (`ADR-001`–`ADR-023`) and [`docs/memory/WORKAROUNDS_AND_GOTCHAS.md`](docs/memory/WORKAROUNDS_AND_GOTCHAS.md) (`GOTCHA-001`–`GOTCHA-017`) for the full engineering log.
