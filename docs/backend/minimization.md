# Bounded V1 conflict minimization (`Q04`)

`Q04` adds a deterministic cumulative work bound to V1 single-key conflict minimization (`crates/oracle/src/linearizability.rs` and `crates/oracle/src/search.rs`) without redesigning causal reduction (deferred to `T30`).

## Pre-Q04 behavior

Before `Q04`, `minimize_conflict` ran an unbounded prefix-cutoff scan followed by single-operation greedy drops:

- Every trial cloned `OpRecord` vectors, scanned all remaining indeterminate operations (`O(N * M)`), ran unbounded fixed-point `referenced_values` passes, and executed `run_search` up to `MINIMIZE_TRIAL_MAX_NODES = 20_000` states per trial with no cumulative work cap.
- On sequential valid reads followed by one impossible `Get(k0) => Some("ghost")` in release mode (`liboracle-2e36f9b1bf006662.rlib`, `os.wait4` peak RSS):

| `ok_reads` | Timed out | Process wall (ms) | Internal elapsed (ms) | Peak RSS (KiB) | Output |
|---:|---|---:|---:|---:|---|
| 500 | no | 30.85 | 22.299 | 13,708 | 1-op witness |
| 1,000 | no | 91.24 | 87.658 | 13,976 | 1-op witness |
| 2,000 | no | 363.77 | 354.318 | 14,252 | 1-op witness |
| 4,000 | no | 1,443.12 | 1,437.815 | 14,252 | 1-op witness |
| 99,999 | yes (10s cap) | 10,008.71 | — | 97,852 | killed before output |

## Design changes

- **`crates/oracle/src/search.rs`**: Added private `BudgetReason::Work { used_work }`, `SearchReport { outcome, work_units }`, architecture-independent `ceil_log2_u64` (computed on `u64`), and `run_search_with_work(..., max_work: Option<usize>)`. Existing `run_search` delegates with `max_work: None`, keeping primary V1/V2 searches and `T27`/`T28` byte-budget and differential behavior unchanged. When `max_work` is `Some(limit)`, preparation (`n + n * ceil(log2(n))`), Phase 1 scans and forced steps, compaction, Phase 2 cursor/eligible scans, sorting, mask trimming, `visited` lookup/insert, and reserved rollback/pop units are checked before execution so `work_units <= limit`.
- **`crates/oracle/src/linearizability.rs`**:
  - Added additive `DEFAULT_MINIMIZE_MAX_WORK = 2_000_000`, `MinimizationConfig`, `MinimizationStopReason` (`Complete`, `WorkBudgetExhausted`, `TrialInconclusive`), `MinimizationStats`, `MinimizationResult`, `check_linearizability_with_minimization`, and `minimize_key_with_config`.
  - Preserved all existing signatures (`check_linearizability`, `check_linearizability_with_config`, `check_linearizability_with_limits`) and kept `SearchLimits` unchanged so `generic_models.rs` requires no edits.
  - Replaced per-trial `OpRecord` vector cloning with index slices into `ops`, replaced the quadratic indeterminate scan in Phase 1 with a monotonic `indet_cursor` (relying on `prepare_key_ops` ordering completed ops before `invoke_ns`-sorted indeterminate ops), and metered `referenced_values_indexed_bounded` (including each fixed-point iteration over indeterminate `CAS` operations) and `is_sole_writer_for_observed_value_indexed`.
  - Shared `record_completed_observed_values`, `apply_indet_cas_rule`, `op_observes_value`, and `prepare_key_ops` so primary search incurs zero extra index-vector allocations.
  - Guaranteed that `TrialOutcome::Inconclusive` and `TrialOutcome::WorkExhausted` never replace `active` (the last proven `NotLinearizable` witness). When reduction finishes incomplete, `ViolationReport::message` explicitly discloses `minimization incomplete` with the stop reason, work used/limit, trial count, and inconclusive trial count. Witnesses exceeding 64 operations keep all operations in `MinimizationResult::witness` while summarizing the first 8 and last 8 operations in `ViolationReport::message`.

## Post-Q04 release measurements

Measured on `liboracle-c8d4151c8b656924.rlib` (`rustc --edition 2021 -O`), one fresh process per row via `os.wait4` (`ru_maxrss`). The `stats` rows call `minimize_key_with_config` (primary proof + bounded minimization); `check` rows call `check_linearizability_with_minimization`; `replay` calls `check_linearizability` on the full 100,000-op history.

| Mode | `ok_reads` | Work used / limit | Copy / Scan / Search | Trials (inconcl.) | Complete / Stop | Witness ops | Internal (ms) | Wall (ms) | Peak RSS (KiB) |
|---|---:|---:|---:|---:|---|---:|---:|---:|---:|
| `stats` | 200 | 620,902 / 2,000,000 | 80,601 / 40,601 / 499,700 | 400 (0) | true / `Complete` | 1 | 2.016 | 10.10 | 14,904 |
| `stats` | 500 | 2,000,000 / 2,000,000 | 241,091 / 120,796 / 1,638,113 | 490 (0) | false / `WorkBudgetExhausted` | 501 | 4.320 | 6.46 | 14,904 |
| `stats` | 1,000 | 1,995,233 / 2,000,000 | 241,591 / 121,296 / 1,632,346 | 490 (0) | false / `WorkBudgetExhausted` | 1,001 | 3.864 | 4.90 | 15,092 |
| `stats` | 2,000 | 1,997,233 / 2,000,000 | 242,591 / 122,296 / 1,632,346 | 490 (0) | false / `WorkBudgetExhausted` | 2,001 | 3.956 | 5.00 | 15,092 |
| `stats` | 4,000 | 1,999,763 / 2,000,000 | 243,611 / 123,806 / 1,632,346 | 489 (0) | false / `WorkBudgetExhausted` | 4,001 | 4.559 | 5.94 | 15,092 |
| `stats` | 99,999 | 0 / 100 | 0 / 0 / 0 | 0 (0) | false / `WorkBudgetExhausted` | 100,000 | 55.504 | 76.82 | 70,200 |
| `stats` (run 1) | 99,999 | 1,998,387 / 2,000,000 | 317,622 / 208,811 / 1,471,954 | 466 (0) | false / `WorkBudgetExhausted` | 100,000 | 70.486 | 89.57 | 71,164 |
| `stats` (run 2) | 99,999 | 1,998,387 / 2,000,000 | 317,622 / 208,811 / 1,471,954 | 466 (0) | false / `WorkBudgetExhausted` | 100,000 | 52.544 | 73.90 | 71,220 |
| `stats` (run 3) | 99,999 | 1,998,387 / 2,000,000 | 317,622 / 208,811 / 1,471,954 | 466 (0) | false / `WorkBudgetExhausted` | 100,000 | 66.188 | 82.62 | 71,080 |
| `check` | 99,999 | — / 2,000,000 | — | — | incomplete (`msg_len=929`) | 100,000 | 95.832 | 113.37 | 93,820 |
| `check` | 99,999 | — / 100 | — | — | incomplete (`msg_len=917`) | 100,000 | 81.777 | 97.60 | 93,092 |
| `replay` | 99,999 | — | — | — | `Violation` (`ok=true`) | 100,000 | 93.035 | 107.66 | 93,628 |

All three repeated `stats 99,999` default runs recorded identical `work_used`, `copy_work`, `scan_work`, `search_work`, `trials_run`, `stop_reason`, and `witness_len` (median internal time `66.188 ms`, median wall `82.62 ms`, median peak RSS `71,164 KiB`). The `check` summary message stays 929 bytes (vs megabytes for formatting all 100,000 entries verbatim) and includes both the first 8 reads and the trailing impossible `op=100000`.

## Scope boundaries

- Causal witness reduction redesign (preserving minimal causal chains across arbitrary prefixes or large failing histories without `O(N^2)` single-op dropping) remains assigned to `T30`.
- V2 `history_shrinker.rs` and simulation fault `shrinker.rs` are outside `Q04` scope.
