# chaos-sim Master Architecture Specification

Building a **Deterministic Simulation Testing (DST)** engine puts this project in the engineering lineage of **FoundationDB** and **TigerBeetle** (`VOPR`). We build a **dual-runtime, Sans-IO Raft cluster** tested by a **single-seed deterministic chaos engine**, audited by a **Jepsen-style linearizability checker**, and benchmarked directly against real localhost networking and 5 classic real-world distributed bugs.

---

## 1. Core Distributed Systems Concepts
1. **Consensus & Raft (Sections 1–5):** Terms, Leader Election, Log Replication, and Safety (leaders only commit entries from their *current* term).
2. **FLP Impossibility & Split-Brain:** Raft chooses **Safety (CP)** over **Availability (AP)** during partitions.
3. **Consistency Models & Linearizability:** Every client op appears atomic at a single point between invoke and complete; **ReadIndex** fixes Stale Leader Reads.
4. **Sans-IO Architecture:** Pure deterministic state machine `(State, Event) -> (NewState, Vec<Effect>)` with zero sockets, timers, disks, or system clocks inside `raft-core`.
5. **Deterministic Simulation Testing:** Drive virtual scheduling, networking and disk effects from an ordered event queue and one root seed. [Execution versions](backend_versions.md#execution-versions-and-root-seed) bind seed derivation, stream ownership and replay semantics.

---

## 2. Four Portfolio Differentiators

### A. Real-World Comparison: DST Simulator vs. Real TCP Cluster
Wire the *exact same* `raft-core` into:
1. **DST Engine** (`sim-kernel`): single-threaded virtual network/clock/disk.
2. **Real Localhost TCP Harness** (`real-runtime`): 5 real OS processes over `127.0.0.1` TCP sockets + `File::sync_all()` + fault injection (`SIGKILL` / proxy drops).

Metrics to report:
- **Simulation Speedup:** Simulated cluster-hours per wall-clock minute (target: 500x–2,000x faster than real time).
- **Reproducibility:** 100% single-seed replay vs. non-reproducible real-network flakiness.
- **Throughput:** Operations simulated per second under heavy chaos.

### B. Mutation Testing Against 5 Famous Real-World Distributed Bugs
Toggleable behind CLI flags (`--inject-bug=<name>`), benchmarked across 500+ seeds:

| Injected Bug | CLI Flag | What Goes Wrong | Oracle That Catches It |
| :--- | :--- | :--- | :--- |
| **1. Raft Figure 8 Bug** | `figure8` | Leader commits entry from a *previous* term purely by majority count. | **State Machine Safety** |
| **2. Stale Leader Read** | `stale-leader-read` | Leader answers `Get(k)` from local memory without `ReadIndex` quorum check. | **Linearizability Checker** |
| **3. Missing `fsync` on `voted_for`** | `missing-fsync-vote` | Crash wipes volatile `voted_for`, causing double-vote in same term on restart. | **Election Safety** |
| **4. Missing Term Regression Guard** | `missing-term-guard` | Node accepts `AppendEntries` from a stale term without rejecting/stepping down. | **Log Matching / Leader Append-Only** |
| **5. Unordered Commit Application** | `unordered-commit` | Node applies entries to KV store before confirming log prefix match. | **Linearizability & State Machine Safety** |

### C. Jepsen-Style Linearizability Checker (Per-Key Wing & Gong)
Black-box verification of client `Invoke(op)` and `Complete(res)` histories partitioned by key, handling indeterminate (timed-out) writes and returning minimal conflicting counterexamples.

### D. Interactive Lamport Space-Time Trace Visualizer (`viewer/index.html`)
Zero-build HTML5 Canvas viewer showing horizontal lifelines (Nodes 0–4 + Clients), color-coded RPC arrows (dropped marked with `X`), shaded partition/crash bands, violation jump banner, and click-to-inspect node state.

---

## 3. Phased Roadmap & Exit Criteria

- **Phase 1 (`sim-kernel`):** Total-order min-heap `(timestamp_ns, seq_id)`, single `ChaCha8Rng`, virtual disk (`durable_log` vs `pending_buffer`, `Persist`, `Fsync`, crash wipe), directed asymmetric network `BTreeSet<(NodeId, NodeId)>`.
  - *Exit Gate:* Dual-run 50,000-event simulation with `--seed 42` yields bit-for-bit identical `Blake3` hash.
- **Phase 2 (`raft-core`):** Pure Sans-IO Raft (election, heartbeats, fast-backtracking `conflict_term`/`conflict_index`, strict current-term commit rule, `ReadIndex`, `BTreeMap` KV store with `Put`/`Get`/`CAS`, 5 `BugConfig` flags).
  - *Exit Gate:* 5-node cluster processes 10,000 `Put`/`Get`/`CAS` ops with 0 errors and recovers from leader kill in <500ms simulated time.
- **Phase 3 (`sim-kernel/chaos.rs`):** 4 profiles (`flaky-wan`, `partition-storm`, `crash-recovery`, `apocalypse`) + mandatory final 10s quiet heal-and-converge liveness check.
- **Phase 4 (`oracle`):** Continuous white-box Raft invariants after every step (`ElectionSafety`, `LeaderAppendOnly`, `LogMatching`, `StateMachineSafety`), per-key Wing & Gong linearizability checker, and `--shrink` delta-debugging trace minimizer.
- **Phase 5 (`real-runtime`, `chaos-cli`, `viewer`):** Thin Tokio TCP runtime, `rayon` multi-core CLI (`fuzz`, `replay`, `benchmark-mutations`), interactive Canvas viewer, and pre-loaded shrunk traces (`figure8`, `stale-leader-read`).

## 4. Execution and evidence boundaries

The simulation owns virtual time and deterministic RNG state. The real runtime
shares the Sans-IO Raft core and records observed process and TCP behavior.
The [compatibility matrix](backend_versions.md#compatibility-matrix) defines
the versioned interfaces and the evidence required for native/WASM parity and
real-runtime verdicts. The phased exit criteria above describe the historical
implementation milestones.
