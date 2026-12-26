# Queue Growth & Deterministic Memory Accounting (`Q05`)

> All measurement adapters live strictly outside deterministic production code (`crates/oracle/tests/queue_growth.rs`).
> Production `crates/oracle/src/generic_models.rs` and `crates/oracle/src/linearizability.rs` remain free of allocator hooks, wall-clock timers, and `size_of::<usize>()`-dependent accounting (`ADR-030`).

## 1. Three Distinct Memory Metrics

| Metric | Source | Purpose |
| :--- | :--- | :--- |
| **Deterministic charged bytes** | `SearchLimits::max_memory_bytes` enforced inside `crates/oracle/src/search.rs` | Portable, architecture-independent cutoff (`visited_bytes + live_frame_bytes`) using fixed constants: `64` B/visited entry, `64` B/frame, `8` B/mask word, `8` B/candidate, `8` B/`undo_bits` push, plus `SearchModel::state_bytes`. |
| **Requested allocator bytes** | Test-only `CountingAlloc` wrapping `std::alloc::System` in `crates/oracle/tests/queue_growth.rs` | Exact `layout.size()` requested across `alloc`, `alloc_zeroed`, and `realloc` (both cumulative `total_req_bytes` and `peak_live_bytes` delta during one call). Does not include malloc chunk headers or alignment rounding. |
| **Process RSS (`VmHWM`)** | Linux `/proc/self/status` (`VmHWM:` before and after call; `VmRSS:` also logged) in an isolated fresh subprocess per case | Real OS resident pages including glibc malloc rounding (32 B minimum chunk + metadata), fragmentation, spare `Vec`/`VecDeque` capacity, and the test-binary baseline (`~3.0–4.3 MiB`). |

## 2. Allocation Map

### 2.1 Measured 64-bit Linux Type Sizes (`run_q05_phase_breakdown`)

`HistoryOp = 144 B`, `OpRecord = 168 B`, `GenericOp = 48 B`, `GenericResult = 32 B`, `String = 24 B`, `Vec<u64> = 24 B`, `VecDeque<String> = 32 B`, `BTreeSet<(Vec<u64>, VecDeque<String>)> = 24 B`, `usize = 8 B`.

### 2.2 Phase-by-Phase Allocation & Charge Inventory

| Phase / Site | Allocation | Charged by `SearchLimits::max_memory_bytes`? |
| :--- | :--- | :--- |
| **Partitioning (`by_key`)** | `generic_models.rs:509-512`, `linearizability.rs:452-455`: `BTreeMap<String, Vec<Op>>` clones every `HistoryOp` / `OpRecord` (including key/op/result `String`s). | **No** |
| **Per-key prep (`relevant`)** | `generic_models.rs:949-961`, `linearizability.rs:615-630`: clones all included ops a second time into `relevant: Vec<Op>` and sorts in place. | **No** |
| **Dead-write pruning (`referenced_values`)** | `generic_models.rs:991-1059`, `linearizability.rs:725-746`: `BTreeSet<String>` cloning every observed value/item string (`Queue` stores every dequeued `Some(item)`). | **No** |
| **Prepared slice (`prepared`)** | `generic_models.rs:1063-1095`: `Vec<PreparedOp<'_, Op>>` (`ops.len()` entries). | **No** |
| **Diagnostic formatting** | `generic_models.rs:969-975`: allocates `Vec<String>` and joined message for every relevant op on `NotLinearizable` (unlike V1 `Q04`'s head-8/tail-8 cap above 64 ops). | **No** |
| **`invoke_order` / `active_invoke_order` / `mask`** | `search.rs:442`, `549`, `562`: `Vec<usize>` (`len * 8 B`), filtered `Vec<usize>`, and `Vec<u64>` (`ceil(active/64) * 8 B`). | **No** |
| **Phase 1 forced-prefix peeling** | `search.rs:445-526`: calls `apply_checked` on every strictly forced step without allocating `mask`/`visited`/`stack`; checks `max_nodes` only. | **No** (`max_mem = 0` succeeds) |
| **Queue transitions (`apply_model`)** | `generic_models.rs:772-781`: every `Enqueue` and `Dequeue` executes `q.clone()` + `push_back(item.clone())` / `pop_front()`, cloning the entire `VecDeque<String>` and every live `String` inside it. | **Only at Phase 2 branch points** (via `model_state_bytes`); **no** during Phase 1 or Phase 2 forced runs |
| **`eligible` / `SearchFrame::candidates`** | `search.rs:180`, `323`: grows `Vec::new()` via `push` (doubling capacity, no `shrink_to_fit`) and moves it into `SearchFrame`. | **Only `candidates.len() * 8 B`** (spare doubling capacity uncharged) |
| **Lookup key (`visit_key`)** | `search.rs:292`: allocates `self.mask[..trimmed_len].to_vec()` + `self.state.clone()`. Post-`Q05`, skipped when `self.visited.is_empty()` and entry+frame exceed budget (`search.rs:286-290`). | Transiently uncharged on every lookup prior to `insert` (including duplicates and non-empty over-budget rejections) |
| **Memoization (`visited`)** | `search.rs:313`: stores `(Vec<u64>, M::State)` in `BTreeSet`. | **Yes**: `64 + trimmed_len * 8 + state_bytes` (`Vec<u64>`/`VecDeque`/`String` spare cap & glibc rounding uncharged) |
| **Search frame (`stack`)** | `search.rs:317-327`: pushes `SearchFrame` with a second `self.state.clone()`. | **Yes**: `64 + candidates.len() * 8 + state_bytes` (`stack` Vec spare capacity uncharged) |
| **Forced-step rollback (`undo_bits`)** | `search.rs:90`, `144-150`, `230-231`: `push(forced_idx)` adds `8 B`; `drain(undo_start..)` subtracts `removed * 8 B` without shrinking capacity. | **Only `len * 8 B`** (retained `capacity()` uncharged) |
| **Backtrack restore** | `search.rs:357`, `392`: `self.state = parent.state.clone()` on every sibling failure and frame pop. | Transient clone uncharged |

### 2.3 `state_bytes` Formulas

- V1 (`crates/oracle/src/linearizability.rs:584-589`): `None => 16`, `Some(s) => 32 + s.len()`.
- V2 (`crates/oracle/src/generic_models.rs:910-919`): `OptString(None) => 16`, `OptString(Some(s)) => 32 + s.len()`, `Counter(_) => 16`, `Queue(q) => 32 + sum(32 + item.len())`.

## 3. Standalone Preparation vs Queue-Clone Breakdown (`run_q05_phase_breakdown`)

Input: pure sequential FIFO of `depth` `Enqueue("item-XXXX")` (9-byte payload) followed by `depth` matching `Dequeue`s (`ops = 2 * depth`).

| `ops` | Peak Depth | Prep Allocs | Prep Req Bytes | Prep Peak Live | Queue-Clone Allocs | Queue-Clone Reallocs | Queue-Clone Req Bytes | Cloned Items | `VecDeque` Spare Slots | Max `q.cap()` | Peak `model_state_bytes` | Peak `VecDeque` + `String` Live Bytes |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 500 | 5,587 | 651,396 | 457,458 | 251,500 | 499 | 14,242,644 | 250,000 | 124,755 | 998 | 20,532 | 28,452 |
| 2,000 | 1,000 | 11,172 | 1,303,856 | 914,914 | 1,003,000 | 999 | 56,985,144 | 1,000,000 | 499,505 | 1,998 | 41,032 | 56,952 |
| 4,000 | 2,000 | 22,339 | 2,607,744 | 1,829,826 | 4,006,000 | 1,999 | 227,970,144 | 4,000,000 | 1,999,005 | 3,998 | 82,032 | 113,952 |

`undo_bits` retained-capacity check (`fifo_deep_undo_500`):
- Branch 1 (`overlap-b` failure, `peak_len = 1,001`): `peak_cap = 1,024` (`8,192 B`); after `drain(0..)`, `retained_cap = 1,024` (`8,192 B` still held by `Vec`) while `live_frame_bytes` charged for `undo_bits` drops to `0 B`.
- Branch 2 (`overlap-a` success, `peak_len = 1,503`, `53,232 - 41,208 = 12,024 B`): `peak_cap = 2,048` (`16,384 B`); after `drain(0..)`, `retained_cap = 2,048` (`16,384 B` still held by `Vec`) while charged drops to `0 B`.

## 4. Release-Mode Benchmark Matrix (Post-`Q05` `search.rs`)

Commands:
- `cargo test --locked --release -p oracle --test queue_growth run_q05_phase_breakdown -- --ignored --nocapture`
- `cargo test --locked --release -p oracle --test queue_growth run_q05_release_matrix -- --ignored --nocapture`

All runs use `max_nodes = 200,000` and `max_memory_bytes = 67,108,864` (`64 MiB`) unless noted. `Charged` reports either the `used <bytes>` value from the memory-budget error message or the exact binary-searched `min_passing_charged` threshold via `SearchLimits::max_memory_bytes`. `RSS Δ` is `(post_hwm_kib - pre_hwm_kib) * 1024`.

### 4.1 Growing FIFO & Deep-Undo Workloads

| Case | Ops | Limit (`max_mem`) | Elapsed (µs) | Allocs / Reallocs | Total Req Bytes | Peak Live Bytes | RSS `pre → post HWM` (KiB) | RSS Δ (B) | Charged Bytes | Verdict |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| `fifo_seq_1000` | 1,000 | 64 MiB | 14,800 | 257,258 / 515 | 15,109,696 | 461,522 | 3,212 → 3,820 | 622,592 | 0 | `Valid` |
| `fifo_seq_2000` | 2,000 | 64 MiB | 57,019 | 1,014,510 / 1,017 | 58,720,632 | 922,434 | 3,408 → 4,580 | 1,200,128 | 0 | `Valid` |
| `fifo_seq_4000` | 4,000 | 64 MiB | 234,790 | 4,029,007 / 2,019 | 231,440,064 | 1,844,258 | 3,808 → 5,916 | 2,158,592 | 0 | `Valid` |
| `fifo_seq_1000_mem0` | 1,000 | 0 B | 15,343 | 257,258 / 515 | 15,109,696 | 461,522 | 3,212 → 3,824 | 626,688 | 0 | `Valid` |
| `fifo_peak_overlap_1000` | 1,004 | 64 MiB | 22,803 | 389,563 / 533 | 19,571,563 | 469,995 | 3,256 → 3,800 | 557,056 | 45,232 | `Valid` |
| `fifo_peak_overlap_2000` | 2,004 | 64 MiB | 83,144 | 1,529,064 / 1,037 | 75,891,417 | 938,431 | 3,388 → 4,620 | 1,261,568 | 90,232 | `Valid` |
| `fifo_peak_overlap_4000` | 4,004 | 64 MiB | 323,089 | 6,058,062 / 2,041 | 298,779,525 | 1,874,831 | 3,824 → 6,360 | 2,596,864 | 180,232 | `Valid` |
| `fifo_peak_overlap_1000_mem0` | 1,004 | 0 B | 8,001 | 131,539 / 522 | 10,986,103 | 462,186 | 3,328 → 3,736 | 417,792 | 0 (exceeded) | `Inconclusive (mem)` |
| `fifo_peak_overlap_1000_mem64` | 1,004 | 64 B | 6,676 | 131,539 / 522 | 10,986,104 | 462,186 | 3,204 → 3,812 | 622,592 | 0 (exceeded) | `Inconclusive (mem)` |
| `fifo_deep_undo_500` | 2,004 | 64 MiB | 90,838 | 1,777,564 / 1,539 | 102,100,249 | 923,098 | 3,420 → 4,720 | 1,331,200 | 53,232 | `Valid` |

Exact charged-byte verification:
- `fifo_peak_overlap_1000` (`depth = 500`): `entry (64 + 0 + 20,532) + frame (64 + 2*8 + 20,532) + 503 * 8 undo = 41,208 + 4,024 = 45,232 B`.
- `fifo_peak_overlap_2000` (`depth = 1,000`): `82,208 + 1,003 * 8 = 90,232 B`.
- `fifo_peak_overlap_4000` (`depth = 2,000`): `164,208 + 2,003 * 8 = 180,232 B`.
- `fifo_deep_undo_500` (`depth = 500`, `tail = 500`): `41,208 + 1,503 * 8 = 53,232 B`.

### 4.2 Sequential Reads (Constant-Size State Baseline)

| Case | Ops | Elapsed (µs) | Allocs / Reallocs | Total Req Bytes | Peak Live Bytes | RSS `pre → post HWM` (KiB) | Charged Bytes | Verdict |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| `seq_reads_v2_kv_1000` | 1,000 | 404 | 3,176 / 16 | 820,536 | 443,522 | 3,204 → 3,652 | 0 | `Valid` |
| `seq_reads_v2_kv_2000` | 2,000 | 1,872 | 6,343 / 18 | 1,641,424 | 886,434 | 3,364 → 4,092 | 0 | `Valid` |
| `seq_reads_v2_kv_4000` | 4,000 | 1,416 | 12,673 / 20 | 3,281,792 | 1,772,258 | 3,808 → 5,148 | 0 | `Valid` |
| `seq_reads_v2_queue_1000` | 1,000 | 363 | 3,176 / 16 | 820,536 | 443,522 | 3,180 → 3,692 | 0 | `Valid` |
| `seq_reads_v2_queue_2000` | 2,000 | 779 | 6,343 / 18 | 1,641,424 | 886,434 | 3,384 → 4,044 | 0 | `Valid` |
| `seq_reads_v2_queue_4000` | 4,000 | 1,483 | 12,673 / 20 | 3,281,792 | 1,772,258 | 3,800 → 5,136 | 0 | `Valid` |
| `seq_reads_v1_kv_1000` | 1,000 | 824 | 5,175 / 16 | 917,064 | 520,674 | 3,348 → 3,740 | 0 | `Valid` |
| `seq_reads_v1_kv_2000` | 2,000 | 1,386 | 10,342 / 18 | 1,834,864 | 1,040,738 | 3,496 → 4,432 | 0 | `Valid` |
| `seq_reads_v1_kv_4000` | 4,000 | 2,153 | 20,672 / 20 | 3,669,760 | 2,080,866 | 3,928 → 5,880 | 0 | `Valid` |

### 4.3 Hostile Overlap & Tiny Budgets

| Case | Ops | Limit (`max_mem`) | Elapsed (µs) | Allocs / Reallocs | Total Req Bytes | Peak Live Bytes | RSS `pre → post HWM` (KiB) | RSS Δ (B) | Charged Bytes | Verdict |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| `hostile_v2_queue_24` | 25 | 64 MiB | 1,112,200 | 10,616,094 / 105,765 | 447,918,851 | 56,142,712 (-16.3%) | 3,144 → 93,516 | 92,540,928 (+37.9%) | 67,106,787 | `Inconclusive (mem)` |
| `hostile_v2_queue_24_mem0` | 25 | 0 B | 23 | 147 / 12 | 28,954 | 17,280 | 3,036 → 3,184 | 151,552 | 0 | `Inconclusive (mem)` |
| `hostile_v2_queue_24_mem16k` | 25 | 16 KiB | 80 | 622 / 69 | 58,306 | 28,212 | 3,016 → 3,188 | 176,128 | 15,272 | `Inconclusive (mem)` |
| `hostile_v2_queue_5000`\* | 5,001 | 64 MiB | 133,599 | 1,267,698 / 10,943 | 185,899,808 | 89,623,905 (+33.7%) | 4,004 → 89,572 | 87,621,632 (+30.7%) | 67,028,252 | `Inconclusive (mem)` |
| `hostile_v2_queue_5000_mem8m` | 5,001 | 8 MiB | 17,712 | 74,932 / 2,197 | 32,110,455 | 15,570,529 (+85.9%) | 4,132 → 16,284 | 12,443,648 (+48.5%) | 8,377,430 | `Inconclusive (mem)` |
| `hostile_v1_kv_24` | 25 | 64 MiB | 898,350 | 7,316,606 / 1,552,654 | 210,945,627 | 18,849,449 (-13.5%) | 3,004 → 32,360 | 30,060,544 (+38.0%) | 21,781,411 | `Inconclusive (states=200k)` |
| `hostile_v1_kv_5000` | 5,001 | 64 MiB | 86,784 | 46,708 / 21,958 | 205,131,133 | 102,456,473 (+52.7%) | 4,296 → 80,620 | 78,155,776 (+16.5%) | 67,093,158 | `Inconclusive (mem)` |

\* `ALLOC` row shows the reproducible result (`1,267,698` allocs, `89,623,905` peak live, `end_live = 130` for the live `Inconclusive(message)` `String`). One intermediate run before `CountingAlloc` added its `IN_MEASURE` thread-local guard captured a transient `+2` alloc / `+144 B` spike from another thread (`end_live = 274`); after adding `IN_MEASURE` TLS filtering, re-runs are strictly thread-isolated.

## 5. Surgical `search.rs` Change (Pre- vs Post-`Q05`)

Two overflow/allocation hardening edits in `crates/oracle/src/search.rs` (zero change to normal charged bytes, verdicts, or public API):
1. `visited_entry_bytes` and `frame_cost_bytes` now use `checked_mul`/`checked_add` returning `Option<usize>` instead of `saturating_add`/`saturating_mul` (closing the `saturating_add` note flagged in `Q02` without relying on the accidental secondary overflow in `entry.checked_add(frame)` caused by the `64 B` overheads).
2. Zero-alloc `trimmed_mask_len` computes the trimmed length before allocating `visit_key`. When `self.visited.is_empty()` and entry+frame exceed `max_memory_bytes` (or overflow), `enter_state` returns `BudgetExceeded(Memory)` immediately without allocating `trimmed_mask` or cloning `self.state`. When `self.visited` is non-empty, lookup stays ahead of budget rejection so duplicate states (which add 0 bytes) continue to prune.

Measured effect on `fifo_peak_overlap_1000_mem0` and `fifo_peak_overlap_1000_mem64`:
- Pre-`Q05`: `132,040` allocs, `4,418,907` / `4,418,908` `alloc_bytes`.
- Post-`Q05`: `131,539` allocs (**`-501` allocs**: 500 `String`s + 1 `VecDeque` buffer), `4,402,407` / `4,402,408` `alloc_bytes` (**`-16,500 B`** = `500 * (24 + 9)`).
- `hostile_v2_queue_24_mem0` stays at `147` allocs because the root `VecDeque::new()` and empty `trimmed_mask` do not allocate.

## 6. Scaling & Overshoot Analysis

*(Note: decimal `MB` = `10^6` B; binary `KiB` = `1,024` B, `MiB` = `1,048,576` B.)*

1. **Quadratic `O(N^2)` Queue cloning:** Doubling `fifo_seq` from `1k → 2k → 4k` multiplies elapsed time by `3.85x` then `4.12x` (`15.86x` overall: `14.8 ms → 234.8 ms`) and requested bytes by `3.89x` then `3.94x` (`15.32x` overall: `15.11 MB → 231.44 MB`), because `VecDeque<String>::clone()` copies `k^2 = (N/2)^2` `String`s across `k` enqueues + `k` dequeues. Comparing standalone `clone_req_bytes` (Section 3) to full `fifo_seq_*` `Total Req Bytes` (Section 4.1) gives `94.3%` (`1k`), `97.0%` (`2k`), and `98.5%` (`4k`); within Section 3 alone (`clone_req / (prep_req + clone_req)`), the shares are `95.6%`, `97.8%`, and `98.9%`. By contrast, `seq_reads_v2_kv` and `seq_reads_v2_queue` (empty `Dequeue`) scale linearly (`2.00x` per doubling: `0.82 MB → 1.64 MB → 3.28 MB`).
2. **Peak-depth `Queue` charging scales linearly with depth (`O(depth)`):** `fifo_peak_overlap` charges `45,232 → 90,232 → 180,232 B` (`+45,000 B` per `+500` depth), while cloning jumps to `298.78 MB` (`323.1 ms`) at `4k+4` ops.
3. **Why `peak_live_bytes` overshoots charged bytes on deep overlaps (`+33.7%` to `+85.9%`):**
   - `hostile_v1_kv_5000` pushes `2,100` frames (`candidates.len()` shrinking from `5,001` down to `2,902`: `905` frames hit `8,192` slots / `64 KiB` where `5,001 * 8 = 40,008 B` is charged and `25,528 B` is spare; `1,195` frames hit `4,096` slots / `32 KiB`). `eligible: Vec<usize>` doubling accounts for `~196.80 MB` of `realloc_new_bytes` (`~95.9%` of `205.13 MB` total, excluding initial `32 B` allocs, plus `~65.5 KB` on the final rejected frame); the remaining `~6.4 MB` of the `203.35 MB` `realloc_new_bytes` comes from `by_key`, `relevant`, and `stack: Vec<SearchFrame>`.
   - `hostile_v2_queue_5000_mem8m` (`+85.9%` live overshoot, `+48.5%` RSS overshoot) amplifies the fixed uncharged input/prep working set (`by_key`, `relevant`, `invoke_order`, `active_invoke_order`) against a smaller `8 MiB` cap.
4. **Why RSS overshoots charged bytes even when `peak_live_bytes` is under (`hostile_v2_queue_24`: `-16.3%` live vs `+37.9%` RSS; `hostile_v1_kv_24`: `-13.5%` live vs `+38.0%` RSS):**
   - For short 9-byte `"item-XXXX"` strings, `model_state_bytes` charges `32 + 9 = 41 B/item` while raw requested `VecDeque` slot + `String` data is `24 + 9 = 33 B/item`, so `peak_live_bytes` sits *below* charged bytes.
   - However, glibc malloc allocates a minimum 32-byte chunk (24 B usable + 8 B header) per 9-byte `String` plus `BTreeSet` node overhead and `VecDeque` `2x`-doubling slack on `push_back` (since `VecDeque::clone()` allocates exact `len`, `max_q_cap` reaches `998 / 1,998 / 3,998` rather than powers of two), pushing actual OS RSS delta `+37.9%` (`92.54 MB`) above the `67.11 MB` charge.
5. **Phase 1 and forced-tail overshoot:**
   - `fifo_seq_1000_mem0` succeeds with `max_memory_bytes = 0` (`15.11 MB` requested, `450.7 KiB` peak live), because Phase 1 only checks `max_nodes`.
   - `fifo_deep_undo_500` grows the queue from `500` to `1,002` items (`+20,582 B` model state) during a forced Phase 2 tail while charging `500 * 8 = 4,000 B` for the tail enqueues (`overlap-a` adds 1 more forced push = `4,008 B`; Branch 1 reaches `1,001 * 8 = 8,008 B` before rollback and Branch 2 reaches `1,503 * 8 = 12,024 B`, retaining `16,384 B` capacity after draining).

## 7. FIFO Ordering & Tiny-Budget Verification

- `cargo test --locked --release -p oracle --test reference_models` (`T28`): **5/5 passed** (`0` disagreements across `ModelKind::Queue`'s `2,100` deterministic cases — `1,500` paired valid/perturbed + `600` random — plus targeted FIFO-vs-LIFO + indeterminate enqueue cases).
- `crates/oracle/tests/queue_growth.rs`:
  - `fifo_ordering_accepts_exact_order_and_rejects_lifo_and_mutations`: accepts sequential `depth = 64`, `peak_overlap(64)`, `deep_undo(64, 64)`, indeterminate consumed and dropped enqueues; rejects LIFO reversal, skipped head, duplicate dequeue, and premature empty dequeue.
  - `tiny_budgets_behave_deterministically_and_never_flip_verdicts`: verifies `max_nodes` in `[0, 1, 2, 50]` stops Phase 1 sequentially, `max_memory_bytes` in `[0, 64, 256, 1024]` returns `Inconclusive (search memory budget)` on overlapping and hostile `Queue` histories, and `min_passing - 1` fails while `min_passing` succeeds.

## 8. Documented Follow-Up Work

1. **Structural / persistent queue state (`generic_models.rs`):** replace `VecDeque<String>` cloning with an `Arc`/`Rc`-backed persistent queue (or head/tail index over shared immutable storage) to drop `O(N^2)` sequential cloning to `O(N)`.
2. **Eliminate `candidates: Vec<usize>` doubling overhead and slack (`search.rs`):** pre-size `eligible` / use a reusable scratch buffer or arena slice to eliminate the `~196.80 MB` (`~95.9%`) growth `realloc` traffic in `hostile_v1_kv_5000`; `shrink_to_fit()` alone removes retained spare capacity (`25,528 B`/frame at `5,001` ops) while adding one extra `realloc` per frame.
3. **Avoid duplicate `HistoryOp` cloning during preparation (`generic_models.rs`, `linearizability.rs`):** borrow `&[HistoryOp]` or partition by index instead of cloning into both `by_key` and `relevant`.
4. **Eliminate double `self.state.clone()` on push (`search.rs:292`, `318`)**: share immutable state handles (`Rc`/`Arc`) between `visited` and `SearchFrame` so push clones one pointer instead of a full `VecDeque<String>`.
5. **Decide Phase 1 & forced-tail memory-budget policy (`search.rs`):** decide explicitly whether `max_memory_bytes` should remain strictly Phase 2 `visited + frames + undo` or also bound forced-tail `state_bytes` growth and `undo_bits` capacity.
6. **Cap V2 `NotLinearizable` diagnostic string (`generic_models.rs:969-975`)**: match `Q04`'s bounded head/tail summary above 64 ops (`T30` / follow-up).
