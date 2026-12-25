---
trigger: glob
globs: "crates/raft-core/**/*.rs, crates/sim-kernel/**/*.rs, crates/oracle/**/*.rs"
description: "Enforces strict bit-for-bit determinism, priority queue total ordering, and timer generation guards."
---
# Determinism Guardrails (Core Crates)
- Priority queue ordering key MUST be `(timestamp_ns: u64, seq_id: u64)` wrapped in `std::cmp::Reverse`. Never break ties arbitrarily.
- Every scheduled timer MUST carry a unique monotonic `timer_id: u64`. `RaftNode` MUST store the active `election_timer_id` / `heartbeat_timer_id` and immediately ignore any `Input::TimerFired` with a mismatched ID.
- Use `BTreeMap` and `BTreeSet` everywhere—never `HashMap` or `HashSet`.
- Never depend on floating-point formatting in hashes; hash deterministic integer/enum encodings into `blake3::Hasher`.
- `crates/raft-core/Cargo.toml` MUST NOT include `tokio`, `std::net`, `std::fs`, or `std::thread`.
