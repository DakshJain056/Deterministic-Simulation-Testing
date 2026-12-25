# Backend baseline at `56fd038`

T21 captured the starting point for backend remediation on 2026-12-26. The frozen source revision is `56fd0388c6840e4b60a7fd407f4b923b16469f07`. The SHA-256 of its `Cargo.lock` is `266eb3a6098973da5f29463e7778a067d093002f1d616e308ef1007009cf5dac`.

The native run used Linux `7.3.5-arch1-1` on `x86_64`, with an Intel Core i5-10300H (8 logical CPUs) and 7.6 GiB of RAM. It used `rustc 1.94.1 (e408947bf)`, Cargo `1.94.1 (29ea6fb6a)`, and Clippy `0.1.94 (e408947bf)`. The machine also had Rust `1.99.1` and the `wasm32-unknown-unknown` target installed for the active toolchain.

## Native verification

Native evidence was regenerated from a separate `git archive` extraction of the frozen revision with a dedicated Cargo target directory. Run from that extraction:

```sh
cargo test --locked --workspace
./scripts/check_determinism.sh 42 apocalypse 30s
cargo run --locked --release -p chaos-cli -- replay --seed 42 --profile apocalypse --sim-duration 30s --inject-bug none --export-trace /tmp/chaos-baseline-42.json
```

The locked workspace suite passed 88 tests with zero failures or ignored tests. The separate determinism check and trace export both exited 0. The dual replay and exported trace agree on the recorder digest. The export contains 8,404 recorded events. The CLI separately reported 8,558 kernel events and 363 client operations.

| Blake3 stream | Digest |
|---|---|
| Trace recorder | `00160bd3cd3e36e04a985c4ca6bbddb8379178160b17c0d420bf3a05c08a3fe9` |
| Kernel | `2dbf49fbdb6f83331a6e4d86210985621bc3961f7dfcd32cfa438831eedda666` |

The old CLI replayed all five published Apocalypse mutation inputs and the separate Partition Storm example. Each mutation produced the violation shown below. All five distinct no-bug controls reported PASS at the same seed, profile, and requested duration. Replay returned 0 in each case, including the runs that printed a violation.

| Profile | Seed | Requested duration | Mutation | Observed verdict |
|---|---:|---:|---|---|
| Apocalypse | 423 | 60s | `figure8` | StateMachineSafety at 20,476.8 ms |
| Apocalypse | 1 | 60s | `stale-leader-read` | Linearizability at 48,713.3 ms |
| Apocalypse | 25 | 60s | `missing-fsync-vote` | StateMachineSafety at 50,043.0 ms |
| Apocalypse | 0 | 60s | `missing-term-guard` | StateMachineSafety at 29,508.4 ms |
| Apocalypse | 0 | 60s | `unordered-commit` | StateMachineSafety at 16,594.1 ms |
| Partition Storm | 1 | 30s | `stale-leader-read` | Linearizability at 3,932.5 ms |

## Preserved fixtures

The original fixture bytes are addressable at the frozen revision. The SHA-256 values below cover the files, while the replay digests cover the recorder and kernel streams.

| Fixture | Contents checked | SHA-256 |
|---|---|---|
| [Figure 8 trace](../../viewer/samples/figure8.json) | 7,219 events, `StateMachineSafety` | `04cea0c59adbb4d7c61b3bae112063d629fbe97b46c86b8bdfb54d1f9b31f5c1` |
| [Stale leader read trace](../../viewer/samples/stale_leader_read.json) | 1,830 events, `Linearizability` | `4151ca0c2592925f3bc74272b4516875e71bee56b7e99ed7cd0c02a947c9a22a` |
| [Buggy lock history](../../examples/sample_buggy_lock.jsonl) | 9 records | `c1f9a4a903b84cc9a0c15a88ebf0380d441c6469c79c09b4e5026715930ea699` |
| [Valid KV history](../../examples/sample_valid_kv.jsonl) | 5 records | `99a2216e9c1147cb9c0d1479538e48565b971e277d7184ec5c3c8e97e69229ef` |
| [Proxy example input](../../examples/chaos.toml) | Frozen config bytes | `85632332ecf3fd511301f9845f1c0bd0323ec02a6e7cf00eec2a7a1c0b31788d` |

The old CLI returned exit 0 for `verify examples/sample_valid_kv.jsonl --model kv` and exit 1 for `verify examples/sample_buggy_lock.jsonl --model lock`, with a violation on `lock:orders`.

## Historical audit evidence

The [T21 card](../../specs/tickets/T21.md#audit-evidence-to-preserve) records the two audit reviews' reported WASM run, native campaigns, reference enumeration, shrinking timings, real-runtime run, and trace cross-check. The original WASM bundle and driver, clean campaign and reference-search corpora, shrink timing logs, real-runtime history and process logs, and eight raw cross-check traces were unavailable to T21. The two checked-in shrunk traces are available as historical fixtures.

The earlier executed WASM run reported 9,432 events for seed 42, Apocalypse, 30 seconds, with recorder digest `e1aa6875a6fe0a83903b6212d7abbd99639ec9c38d06e8d9c47813888a6c6104`. Native/WASM parity and the first divergent draw remain open. The historical point measurements do not qualify release behavior. The card lists the evidence gaps, including exhaustive Raft proof and physical power-loss qualification.

## Decision references

- [ADR-015 for T10, CLI metrics and replay verdicts](../memory/DECISIONS.md#adr-015-cli-metrics)
- [ADR-015 for T11, peer framing and persistence](../memory/DECISIONS.md#adr-015-real-runtime)
