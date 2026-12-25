//! Per-key Wing & Gong / Porcupine-style linearizability checker for `Put`, `Get`, and `CAS`.
//!
//! Partitions histories by key (`ADR-003`) and handles indeterminate timed-out writes
//! (`complete_ns: None`, `result: None`) per `GOTCHA-002`.

use raft_core::{KvCommand, KvResult, OpRecord, ViolationReport};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// Default DFS node expansion limit per key before reporting an inconclusive search.
pub const DEFAULT_MAX_NODES: usize = 200_000;

/// Default deterministic byte cap for visited states, search frames, and rollback logs per key.
///
/// Uses fixed architecture-independent byte weights so native 64-bit and `wasm32` targets enforce
/// identical search cutoffs without relying on wall-clock timers.
pub const DEFAULT_MAX_MEMORY_BYTES: usize = 64 * 1024 * 1024;

/// Conservative per-trial budget used during minimal counterexample extraction.
const MINIMIZE_TRIAL_MAX_NODES: usize = 20_000;

/// Fixed architecture-independent accounting overhead per `visited` entry.
pub(crate) const VISITED_ENTRY_OVERHEAD_BYTES: usize = 64;

/// Fixed architecture-independent accounting overhead per live search frame.
pub(crate) const FRAME_OVERHEAD_BYTES: usize = 64;

/// Coverage attained across all key partitions during a linearizability check.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckCoverage {
    /// Every key partition finished without invalid input or search exhaustion.
    Complete,
    /// At least one key partition finished conclusively, while another was inconclusive.
    Partial,
    /// Input validation failed before search, or no partition finished conclusively.
    Unknown,
}

impl CheckCoverage {
    /// Returns the canonical snake_case label.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Complete => "complete",
            Self::Partial => "partial",
            Self::Unknown => "unknown",
        }
    }
}

/// Independent outcome for a single key partition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "outcome", rename_all = "snake_case")]
pub enum PartitionCheckOutcome {
    Verified,
    Violation { message: String },
    Inconclusive { message: String },
}

/// Independent per-key check result preserved alongside the aggregate verdict.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeyCheckSummary {
    pub key: String,
    pub outcome: PartitionCheckOutcome,
    pub coverage: CheckCoverage,
}

/// Malformed V1 history record rejected before linearizability search.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InvalidHistoryError {
    pub key: String,
    pub op_id: u64,
    pub message: String,
}

/// Incomplete search metadata returned when a key partition exhausts `max_nodes`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InconclusiveSearch {
    pub key: String,
    pub timestamp_ns: u64,
    pub message: String,
    pub coverage: CheckCoverage,
    pub inconclusive_keys: Vec<String>,
    pub checks: Vec<KeyCheckSummary>,
}

/// Typed outcome returned by the V1 `OpRecord` linearizability checker.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum LinearizabilityOutcome {
    /// All key partitions finished conclusively with zero violations.
    Valid,
    /// At least one key partition produced a proven counterexample witness.
    ///
    /// If another partition exhausted its search budget, `coverage` is [`CheckCoverage::Partial`]
    /// and `inconclusive_keys` lists those partitions.
    Violation {
        report: ViolationReport,
        coverage: CheckCoverage,
        inconclusive_keys: Vec<String>,
        checks: Vec<KeyCheckSummary>,
    },
    /// Input validation failed before search; no partition was adjudicated.
    Invalid(InvalidHistoryError),
    /// No violation was proven and at least one key partition exhausted its search budget.
    Inconclusive(InconclusiveSearch),
}

impl LinearizabilityOutcome {
    /// Returns `true` iff every partition was proven linearizable.
    pub fn is_valid(&self) -> bool {
        matches!(self, Self::Valid)
    }

    /// Returns the aggregate coverage across all key partitions.
    pub fn coverage(&self) -> CheckCoverage {
        match self {
            Self::Valid => CheckCoverage::Complete,
            Self::Violation { coverage, .. } => *coverage,
            Self::Invalid(_) => CheckCoverage::Unknown,
            Self::Inconclusive(inc) => inc.coverage,
        }
    }

    /// Returns the proven violation witness, if any (`None` for invalid or inconclusive outcomes).
    pub fn violation_report(&self) -> Option<&ViolationReport> {
        match self {
            Self::Violation { report, .. } => Some(report),
            Self::Valid | Self::Invalid(_) | Self::Inconclusive(_) => None,
        }
    }

    /// Returns per-key check summaries recorded when search ran and did not return `Valid`.
    pub fn checks(&self) -> &[KeyCheckSummary] {
        match self {
            Self::Violation { checks, .. } => checks,
            Self::Inconclusive(inc) => &inc.checks,
            Self::Valid | Self::Invalid(_) => &[],
        }
    }
}

/// Configuration controlling linearizability search bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LinearizabilityConfig {
    /// Maximum memoized DFS states expanded per key before stopping.
    pub max_nodes: usize,
}

impl Default for LinearizabilityConfig {
    fn default() -> Self {
        Self {
            max_nodes: DEFAULT_MAX_NODES,
        }
    }
}

/// Deterministic per-key search limits combining state-expansion and memory caps.
///
/// Wall-clock cancellation stays outside the deterministic `oracle` crate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SearchLimits {
    /// Maximum states expanded per key (including forced-prefix steps).
    pub max_nodes: usize,
    /// Maximum deterministic accounted bytes for visited states, search frames, and rollback logs.
    pub max_memory_bytes: usize,
}

impl SearchLimits {
    /// Builds limits from a legacy [`LinearizabilityConfig`] using [`DEFAULT_MAX_MEMORY_BYTES`].
    pub const fn from_config(config: &LinearizabilityConfig) -> Self {
        Self {
            max_nodes: config.max_nodes,
            max_memory_bytes: DEFAULT_MAX_MEMORY_BYTES,
        }
    }
}

impl Default for SearchLimits {
    fn default() -> Self {
        Self {
            max_nodes: DEFAULT_MAX_NODES,
            max_memory_bytes: DEFAULT_MAX_MEMORY_BYTES,
        }
    }
}

impl From<&LinearizabilityConfig> for SearchLimits {
    fn from(config: &LinearizabilityConfig) -> Self {
        Self::from_config(config)
    }
}

/// Sequential reference model for a single KV key (initial state is `None`).
#[derive(Debug, Clone, Copy, Default)]
pub struct SingleKeyModel;

impl SingleKeyModel {
    /// Applies `cmd` to `state`, returning `(next_state, result)`.
    ///
    /// Matches `raft-core`'s `apply_kv_command` convention: on a swapping `CAS`,
    /// `KvResult::CasResult::current` reports the post-swap value (`Some(new_value)`),
    /// and on a failed `CAS`, it reports the unchanged `state`.
    pub fn apply(state: &Option<String>, cmd: &KvCommand) -> (Option<String>, KvResult) {
        match cmd {
            KvCommand::Put { value, .. } => (Some(value.clone()), KvResult::Ok),
            KvCommand::Get { .. } => (state.clone(), KvResult::Value(state.clone())),
            KvCommand::Cas {
                expected,
                new_value,
                ..
            } => {
                if state == expected {
                    (
                        Some(new_value.clone()),
                        KvResult::CasResult {
                            swapped: true,
                            current: Some(new_value.clone()),
                        },
                    )
                } else {
                    (
                        state.clone(),
                        KvResult::CasResult {
                            swapped: false,
                            current: state.clone(),
                        },
                    )
                }
            }
        }
    }
}

/// Validates every record in `history` before any per-key search begins.
///
/// An empty slice is accepted as vacuously valid at the library boundary (e.g. pre-traffic
/// interactive simulation steps).
pub fn validate_history(history: &[OpRecord]) -> Result<(), InvalidHistoryError> {
    let mut seen_op_ids = BTreeSet::new();
    for op in history {
        let command_key = cmd_key(&op.cmd);
        if op.key != command_key {
            return Err(InvalidHistoryError {
                key: op.key.clone(),
                op_id: op.op_id,
                message: format!(
                    "Key '{}': op {} ({}) has command key '{}' which does not match record key '{}'",
                    op.key,
                    op.op_id,
                    format_op(op),
                    command_key,
                    op.key
                ),
            });
        }
        if !seen_op_ids.insert(op.op_id) {
            return Err(InvalidHistoryError {
                key: op.key.clone(),
                op_id: op.op_id,
                message: format!(
                    "Key '{}': duplicate op_id {} ({})",
                    op.key,
                    op.op_id,
                    format_op(op)
                ),
            });
        }
        match (op.complete_ns, &op.result) {
            (Some(end), Some(res)) => {
                if end < op.invoke_ns {
                    return Err(InvalidHistoryError {
                        key: op.key.clone(),
                        op_id: op.op_id,
                        message: format!(
                            "Key '{}': op {} ({}) has complete_ns < invoke_ns",
                            op.key,
                            op.op_id,
                            format_op(op)
                        ),
                    });
                }
                if !is_result_valid_for_cmd(&op.cmd, res) {
                    return Err(InvalidHistoryError {
                        key: op.key.clone(),
                        op_id: op.op_id,
                        message: format!(
                            "Key '{}': op {} ({}) has mismatched result variant for command",
                            op.key,
                            op.op_id,
                            format_op(op)
                        ),
                    });
                }
            }
            (Some(end), None) => {
                if end < op.invoke_ns {
                    return Err(InvalidHistoryError {
                        key: op.key.clone(),
                        op_id: op.op_id,
                        message: format!(
                            "Key '{}': op {} ({}) has complete_ns < invoke_ns",
                            op.key,
                            op.op_id,
                            format_op(op)
                        ),
                    });
                }
                return Err(InvalidHistoryError {
                    key: op.key.clone(),
                    op_id: op.op_id,
                    message: format!(
                        "Key '{}': completed op {} ({}) has missing result",
                        op.key,
                        op.op_id,
                        format_op(op)
                    ),
                });
            }
            (None, Some(_)) => {
                return Err(InvalidHistoryError {
                    key: op.key.clone(),
                    op_id: op.op_id,
                    message: format!(
                        "Key '{}': indeterminate op {} ({}) has complete_ns=None with present result",
                        op.key,
                        op.op_id,
                        format_op(op)
                    ),
                });
            }
            (None, None) => {}
        }
    }
    Ok(())
}

fn cmd_key(cmd: &KvCommand) -> &str {
    match cmd {
        KvCommand::Put { key, .. } | KvCommand::Get { key } | KvCommand::Cas { key, .. } => {
            key.as_str()
        }
    }
}

fn is_result_valid_for_cmd(cmd: &KvCommand, result: &KvResult) -> bool {
    matches!(
        (cmd, result),
        (_, KvResult::NotLeader { .. } | KvResult::Error(_))
            | (KvCommand::Put { .. }, KvResult::Ok)
            | (KvCommand::Get { .. }, KvResult::Value(_))
            | (KvCommand::Cas { .. }, KvResult::CasResult { .. })
    )
}

/// Checks whether `history` is linearizable under [`LinearizabilityConfig::default`].
pub fn check_linearizability(history: &[OpRecord]) -> LinearizabilityOutcome {
    check_linearizability_with_limits(history, &SearchLimits::default())
}

/// Validates the entire `history`, then checks every key partition independently via iterative
/// Wing & Gong search without discarding a proven witness when another partition is inconclusive.
pub fn check_linearizability_with_config(
    history: &[OpRecord],
    config: &LinearizabilityConfig,
) -> LinearizabilityOutcome {
    check_linearizability_with_limits(history, &SearchLimits::from_config(config))
}

/// Validates the entire `history`, then checks every key partition independently with explicit
/// deterministic state and memory limits.
pub fn check_linearizability_with_limits(
    history: &[OpRecord],
    limits: &SearchLimits,
) -> LinearizabilityOutcome {
    if let Err(err) = validate_history(history) {
        return LinearizabilityOutcome::Invalid(err);
    }

    let mut by_key: BTreeMap<String, Vec<OpRecord>> = BTreeMap::new();
    for op in history {
        by_key.entry(op.key.clone()).or_default().push(op.clone());
    }

    let mut checks = Vec::with_capacity(by_key.len());
    let mut inconclusive_keys = Vec::new();
    let mut has_conclusive = false;
    let mut first_violation: Option<ViolationReport> = None;
    let mut first_inconclusive: Option<(String, u64, String)> = None;

    for (key, ops) in by_key {
        match check_key_linearizability(&key, &ops, limits) {
            KeyCheckOutcome::Valid => {
                has_conclusive = true;
                checks.push(KeyCheckSummary {
                    key,
                    outcome: PartitionCheckOutcome::Verified,
                    coverage: CheckCoverage::Complete,
                });
            }
            KeyCheckOutcome::Violation(report) => {
                has_conclusive = true;
                checks.push(KeyCheckSummary {
                    key,
                    outcome: PartitionCheckOutcome::Violation {
                        message: report.message.clone(),
                    },
                    coverage: CheckCoverage::Complete,
                });
                if first_violation.is_none() {
                    first_violation = Some(report);
                }
            }
            KeyCheckOutcome::Inconclusive {
                timestamp_ns,
                message,
            } => {
                checks.push(KeyCheckSummary {
                    key: key.clone(),
                    outcome: PartitionCheckOutcome::Inconclusive {
                        message: message.clone(),
                    },
                    coverage: CheckCoverage::Unknown,
                });
                inconclusive_keys.push(key.clone());
                if first_inconclusive.is_none() {
                    first_inconclusive = Some((key, timestamp_ns, message));
                }
            }
        }
    }

    let coverage = if inconclusive_keys.is_empty() {
        CheckCoverage::Complete
    } else if has_conclusive {
        CheckCoverage::Partial
    } else {
        CheckCoverage::Unknown
    };

    if let Some(report) = first_violation {
        return LinearizabilityOutcome::Violation {
            report,
            coverage,
            inconclusive_keys,
            checks,
        };
    }

    if let Some((key, timestamp_ns, message)) = first_inconclusive {
        return LinearizabilityOutcome::Inconclusive(InconclusiveSearch {
            key,
            timestamp_ns,
            message,
            coverage,
            inconclusive_keys,
            checks,
        });
    }

    LinearizabilityOutcome::Valid
}

enum KeyCheckOutcome {
    Valid,
    Violation(ViolationReport),
    Inconclusive { timestamp_ns: u64, message: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BudgetReason {
    States,
    Memory { used_bytes: usize },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SearchOutcome {
    Linearizable,
    NotLinearizable,
    BudgetExceeded(BudgetReason),
}

enum EnterOutcome {
    Linearizable,
    NotLinearizable,
    BudgetExceeded(BudgetReason),
    PushedFrame,
}

#[derive(Debug, Clone)]
struct PreparedOp<'a> {
    record: &'a OpRecord,
    is_complete: bool,
}

struct SearchFrame {
    state: Option<String>,
    complete_cursor: usize,
    invoke_cursor: usize,
    undo_start: usize,
    chosen_op: Option<usize>,
    candidates: Vec<usize>,
    next_cand: usize,
    frame_bytes: usize,
}

struct SearchCtx<'a> {
    ops: &'a [PreparedOp<'a>],
    complete_count: usize,
    invoke_order: &'a [usize],
    limits: SearchLimits,
    mask: Vec<u64>,
    state: Option<String>,
    complete_cursor: usize,
    invoke_cursor: usize,
    visited: BTreeSet<(Vec<u64>, Option<String>)>,
    visited_bytes: usize,
    live_frame_bytes: usize,
    undo_bits: Vec<usize>,
    stack: Vec<SearchFrame>,
    expanded: usize,
}

impl<'a> SearchCtx<'a> {
    fn would_exceed_memory(&self, extra_bytes: usize) -> bool {
        match self
            .visited_bytes
            .checked_add(self.live_frame_bytes)
            .and_then(|used| used.checked_add(extra_bytes))
        {
            Some(total) => total > self.limits.max_memory_bytes,
            None => true,
        }
    }

    fn total_bytes(&self) -> usize {
        self.visited_bytes.saturating_add(self.live_frame_bytes)
    }

    fn advance_complete_cursor(&mut self) {
        while self.complete_cursor < self.complete_count
            && bit_is_set(&self.mask, self.complete_cursor)
        {
            self.complete_cursor += 1;
        }
    }

    fn advance_invoke_cursor(&mut self) {
        while self.invoke_cursor < self.invoke_order.len()
            && bit_is_set(&self.mask, self.invoke_order[self.invoke_cursor])
        {
            self.invoke_cursor += 1;
        }
    }

    fn rollback_undo(&mut self, undo_start: usize, chosen_op: Option<usize>) {
        let removed = self.undo_bits.len() - undo_start;
        for idx in self.undo_bits.drain(undo_start..) {
            clear_bit(&mut self.mask, idx);
        }
        self.live_frame_bytes = self
            .live_frame_bytes
            .saturating_sub(removed.saturating_mul(8));
        if let Some(bit) = chosen_op {
            clear_bit(&mut self.mask, bit);
        }
    }

    fn enter_state(&mut self, chosen_op: Option<usize>) -> EnterOutcome {
        let undo_start = self.undo_bits.len();
        self.advance_complete_cursor();

        let candidates = loop {
            if self.complete_cursor >= self.complete_count {
                return EnterOutcome::Linearizable;
            }
            let Some(min_complete) = self.ops[self.complete_cursor].record.complete_ns else {
                unreachable!("ops[0..complete_count] are all completed ops");
            };

            self.advance_invoke_cursor();
            let mut eligible = Vec::new();
            let mut p = self.invoke_cursor;
            while p < self.invoke_order.len() {
                let idx = self.invoke_order[p];
                if self.ops[idx].record.invoke_ns > min_complete {
                    break;
                }
                if !bit_is_set(&self.mask, idx) {
                    eligible.push(idx);
                }
                p += 1;
            }

            if eligible.len() == 1 {
                // `complete_cursor` is unlinearized and invoked `<= min_complete`, so it must be
                // the sole eligible op and is strictly forced next.
                let forced_idx = eligible[0];
                debug_assert_eq!(forced_idx, self.complete_cursor);
                if self.expanded >= self.limits.max_nodes {
                    self.rollback_undo(undo_start, chosen_op);
                    return EnterOutcome::BudgetExceeded(BudgetReason::States);
                }
                if self.would_exceed_memory(8) {
                    let used_bytes = self.total_bytes();
                    self.rollback_undo(undo_start, chosen_op);
                    return EnterOutcome::BudgetExceeded(BudgetReason::Memory { used_bytes });
                }
                self.expanded += 1;

                let Some(next_state) = apply_checked(&self.state, &self.ops[forced_idx]) else {
                    self.rollback_undo(undo_start, chosen_op);
                    return EnterOutcome::NotLinearizable;
                };
                set_bit(&mut self.mask, forced_idx);
                self.undo_bits.push(forced_idx);
                self.live_frame_bytes = self.live_frame_bytes.saturating_add(8);
                self.state = next_state;
                self.advance_complete_cursor();
                continue;
            }

            // Preserve historical deterministic order: completed ops (earliest completion first)
            // before indeterminate writes (invoke order).
            eligible.sort_unstable();
            break eligible;
        };

        if self.expanded >= self.limits.max_nodes {
            self.rollback_undo(undo_start, chosen_op);
            return EnterOutcome::BudgetExceeded(BudgetReason::States);
        }

        let trimmed_mask = trim_trailing_zeros(&self.mask);
        let entry_bytes = visited_entry_bytes(&trimmed_mask, &self.state);
        let frame_bytes = frame_cost_bytes(candidates.len(), &self.state);
        let visit_key = (trimmed_mask, self.state.clone());

        if self.visited.contains(&visit_key) {
            self.rollback_undo(undo_start, chosen_op);
            return EnterOutcome::NotLinearizable;
        }

        let required_bytes = match entry_bytes.checked_add(frame_bytes) {
            Some(b) => b,
            None => {
                let used_bytes = self.total_bytes();
                self.rollback_undo(undo_start, chosen_op);
                return EnterOutcome::BudgetExceeded(BudgetReason::Memory { used_bytes });
            }
        };
        if self.would_exceed_memory(required_bytes) {
            let used_bytes = self.total_bytes();
            self.rollback_undo(undo_start, chosen_op);
            return EnterOutcome::BudgetExceeded(BudgetReason::Memory { used_bytes });
        }

        self.visited.insert(visit_key);
        self.visited_bytes = self.visited_bytes.saturating_add(entry_bytes);
        self.expanded += 1;

        self.stack.push(SearchFrame {
            state: self.state.clone(),
            complete_cursor: self.complete_cursor,
            invoke_cursor: self.invoke_cursor,
            undo_start,
            chosen_op,
            candidates,
            next_cand: 0,
            frame_bytes,
        });
        self.live_frame_bytes = self.live_frame_bytes.saturating_add(frame_bytes);
        EnterOutcome::PushedFrame
    }

    fn run(&mut self) -> SearchOutcome {
        match self.enter_state(None) {
            EnterOutcome::Linearizable => return SearchOutcome::Linearizable,
            EnterOutcome::NotLinearizable => return SearchOutcome::NotLinearizable,
            EnterOutcome::BudgetExceeded(reason) => return SearchOutcome::BudgetExceeded(reason),
            EnterOutcome::PushedFrame => {}
        }

        while !self.stack.is_empty() {
            let next_cand = {
                let frame = self.stack.last_mut().expect("stack is non-empty");
                if frame.next_cand >= frame.candidates.len() {
                    None
                } else {
                    let idx = frame.candidates[frame.next_cand];
                    frame.next_cand += 1;
                    Some(idx)
                }
            };

            let Some(cand_idx) = next_cand else {
                let finished = self.stack.pop().expect("stack is non-empty");
                self.live_frame_bytes = self.live_frame_bytes.saturating_sub(finished.frame_bytes);
                self.rollback_undo(finished.undo_start, finished.chosen_op);

                if let Some(parent) = self.stack.last() {
                    self.state = parent.state.clone();
                    self.complete_cursor = parent.complete_cursor;
                    self.invoke_cursor = parent.invoke_cursor;
                } else {
                    debug_assert!(self.undo_bits.is_empty());
                    debug_assert_eq!(self.live_frame_bytes, 0);
                    return SearchOutcome::NotLinearizable;
                }
                continue;
            };

            let Some(next_state) = apply_checked(&self.state, &self.ops[cand_idx]) else {
                continue;
            };

            set_bit(&mut self.mask, cand_idx);
            self.state = next_state;
            match self.enter_state(Some(cand_idx)) {
                EnterOutcome::Linearizable => return SearchOutcome::Linearizable,
                // Stop immediately once a deterministic state or memory limit is reached so the
                // checker never burns exponential work scanning remaining sibling branches.
                EnterOutcome::BudgetExceeded(reason) => {
                    return SearchOutcome::BudgetExceeded(reason);
                }
                EnterOutcome::PushedFrame => {}
                EnterOutcome::NotLinearizable => {
                    let parent = self.stack.last().expect("parent frame exists");
                    self.state = parent.state.clone();
                    self.complete_cursor = parent.complete_cursor;
                    self.invoke_cursor = parent.invoke_cursor;
                }
            }
        }

        unreachable!("search exits when the root frame pops")
    }
}

fn apply_checked(state: &Option<String>, op: &PreparedOp<'_>) -> Option<Option<String>> {
    let (next_state, model_result) = SingleKeyModel::apply(state, &op.record.cmd);
    if op.is_complete {
        if op.record.result.as_ref() != Some(&model_result) {
            return None;
        }
    } else if let KvCommand::Cas { .. } = op.record.cmd {
        // Linearizing a failed indeterminate CAS is a no-op identical to skipping it.
        if matches!(model_result, KvResult::CasResult { swapped: false, .. }) {
            return None;
        }
    }
    Some(next_state)
}

fn opt_string_bytes(state: &Option<String>) -> usize {
    match state {
        None => 16,
        Some(s) => 32usize.saturating_add(s.len()),
    }
}

fn visited_entry_bytes(trimmed_mask: &[u64], state: &Option<String>) -> usize {
    VISITED_ENTRY_OVERHEAD_BYTES
        .saturating_add(trimmed_mask.len().saturating_mul(8))
        .saturating_add(opt_string_bytes(state))
}

fn frame_cost_bytes(candidate_count: usize, state: &Option<String>) -> usize {
    FRAME_OVERHEAD_BYTES
        .saturating_add(candidate_count.saturating_mul(8))
        .saturating_add(opt_string_bytes(state))
}

pub(crate) fn trim_trailing_zeros(mask: &[u64]) -> Vec<u64> {
    let end = mask.iter().rposition(|&w| w != 0).map_or(0, |i| i + 1);
    mask[..end].to_vec()
}

pub(crate) fn format_budget_message(
    key: &str,
    limits: &SearchLimits,
    op_count: usize,
    reason: BudgetReason,
) -> String {
    match reason {
        BudgetReason::States => {
            format!(
                "Key '{key}': search budget ({} states) exceeded across {op_count} ops",
                limits.max_nodes
            )
        }
        BudgetReason::Memory { used_bytes } => {
            format!(
                "Key '{key}': search memory budget ({} bytes; used {used_bytes}) exceeded across {op_count} ops",
                limits.max_memory_bytes
            )
        }
    }
}

fn check_key_linearizability(
    key: &str,
    raw_ops: &[OpRecord],
    limits: &SearchLimits,
) -> KeyCheckOutcome {
    let mut relevant: Vec<OpRecord> = raw_ops
        .iter()
        .filter(|op| should_include_op(op))
        .cloned()
        .collect();
    relevant.sort_by_key(|op| {
        (
            op.complete_ns.is_none(),
            op.complete_ns.unwrap_or(0),
            op.invoke_ns,
            op.op_id,
        )
    });

    match verify_prepared_ops(&relevant, limits) {
        SearchOutcome::Linearizable => KeyCheckOutcome::Valid,
        SearchOutcome::BudgetExceeded(reason) => {
            let timestamp_ns = relevant
                .iter()
                .map(|op| op.complete_ns.unwrap_or(op.invoke_ns))
                .max()
                .unwrap_or(0);
            KeyCheckOutcome::Inconclusive {
                timestamp_ns,
                message: format_budget_message(key, limits, relevant.len(), reason),
            }
        }
        SearchOutcome::NotLinearizable => {
            let minimal = minimize_conflict(&relevant);
            let timestamp_ns = minimal
                .iter()
                .map(|op| op.complete_ns.unwrap_or(op.invoke_ns))
                .max()
                .unwrap_or(0);
            let details: Vec<String> = minimal.iter().map(format_op).collect();
            KeyCheckOutcome::Violation(ViolationReport {
                timestamp_ns,
                oracle: "Linearizability".to_string(),
                message: format!(
                    "Key '{key}': no valid linearization for {} conflicting ops: [{}]",
                    minimal.len(),
                    details.join("; ")
                ),
            })
        }
    }
}

fn should_include_op(op: &OpRecord) -> bool {
    match (&op.complete_ns, &op.result) {
        (Some(_), Some(KvResult::NotLeader { .. } | KvResult::Error(_))) => false,
        (Some(_), Some(_)) => true,
        // Indeterminate writes (`GOTCHA-002`) may commit or be dropped; incomplete reads have no effect.
        (None, None) => matches!(op.cmd, KvCommand::Put { .. } | KvCommand::Cas { .. }),
        (None, Some(_)) | (Some(_), None) => false,
    }
}

/// Computes the smallest set of values that an indeterminate write could usefully produce.
///
/// Any incomplete write whose written value is not in this set can never be observed by a
/// completed `Get`/`CAS` (nor chain into an incomplete `CAS` that is), so dropping it is sound.
fn referenced_values(ops: &[OpRecord]) -> BTreeSet<String> {
    let mut values = BTreeSet::new();
    for op in ops {
        if op.complete_ns.is_none() {
            continue;
        }
        match &op.result {
            Some(KvResult::Value(Some(v))) => {
                values.insert(v.clone());
            }
            Some(KvResult::CasResult {
                swapped: true,
                current: Some(v),
            }) => {
                values.insert(v.clone());
                // Post-swap `current` hides `expected`, yet a swapping CAS implicitly observed `expected`.
                if let KvCommand::Cas {
                    expected: Some(exp),
                    ..
                } = &op.cmd
                {
                    values.insert(exp.clone());
                }
            }
            Some(KvResult::CasResult {
                swapped: false,
                current: Some(v),
            }) => {
                values.insert(v.clone());
            }
            _ => {}
        }
    }

    loop {
        let mut changed = false;
        for op in ops {
            if op.complete_ns.is_some() {
                continue;
            }
            if let KvCommand::Cas {
                expected: Some(exp),
                new_value,
                ..
            } = &op.cmd
            {
                if values.contains(new_value) && values.insert(exp.clone()) {
                    changed = true;
                }
            }
        }
        if !changed {
            break;
        }
    }

    values
}

fn verify_prepared_ops(ops: &[OpRecord], limits: &SearchLimits) -> SearchOutcome {
    let ref_vals = referenced_values(ops);
    let mut prepared = Vec::with_capacity(ops.len());
    let mut complete_count = 0usize;

    for op in ops {
        let is_complete = op.complete_ns.is_some();
        if !is_complete {
            let written = written_value(&op.cmd);
            if !written.is_some_and(|v| ref_vals.contains(v)) {
                continue;
            }
        } else {
            debug_assert_eq!(
                prepared.len(),
                complete_count,
                "completed ops must precede indeterminate ops"
            );
            complete_count += 1;
        }
        prepared.push(PreparedOp {
            record: op,
            is_complete,
        });
    }

    if complete_count == 0 {
        return SearchOutcome::Linearizable;
    }

    let mut invoke_order: Vec<usize> = (0..prepared.len()).collect();
    invoke_order.sort_by_key(|&idx| (prepared[idx].record.invoke_ns, idx));

    // Phase 1: peel strictly forced single-op prefixes at the root without allocating mask/visited/stack.
    let mut state: Option<String> = None;
    let mut root_complete = 0usize;
    let mut root_invoke = 0usize;
    let mut expanded = 0usize;

    while root_complete < complete_count {
        let forced_op = &prepared[root_complete];
        let Some(min_complete) = forced_op.record.complete_ns else {
            unreachable!("prepared[0..complete_count] are all completed ops");
        };
        debug_assert!(forced_op.record.invoke_ns <= min_complete);

        while root_invoke < invoke_order.len() && invoke_order[root_invoke] < root_complete {
            root_invoke += 1;
        }

        let mut p = root_invoke;
        let mut eligible_count = 0usize;
        while p < invoke_order.len() {
            let idx = invoke_order[p];
            if prepared[idx].record.invoke_ns > min_complete {
                break;
            }
            if idx >= root_complete {
                eligible_count += 1;
                if eligible_count > 1 {
                    break;
                }
            }
            p += 1;
        }

        if eligible_count != 1 {
            break;
        }

        if expanded >= limits.max_nodes {
            return SearchOutcome::BudgetExceeded(BudgetReason::States);
        }
        expanded += 1;

        match apply_checked(&state, forced_op) {
            Some(next_state) => {
                state = next_state;
                root_complete += 1;
            }
            None => return SearchOutcome::NotLinearizable,
        }
    }

    if root_complete == complete_count {
        return SearchOutcome::Linearizable;
    }

    // Phase 2: compact past the permanently linearized root prefix and run iterative frame-based DFS.
    let active = &prepared[root_complete..];
    let active_complete_count = complete_count - root_complete;
    let active_invoke_order: Vec<usize> = invoke_order[root_invoke..]
        .iter()
        .copied()
        .filter(|&idx| idx >= root_complete)
        .map(|idx| idx - root_complete)
        .collect();

    let words = active.len().div_ceil(64);
    let mut ctx = SearchCtx {
        ops: active,
        complete_count: active_complete_count,
        invoke_order: &active_invoke_order,
        limits: *limits,
        mask: vec![0u64; words],
        state,
        complete_cursor: 0,
        invoke_cursor: 0,
        visited: BTreeSet::new(),
        visited_bytes: 0,
        live_frame_bytes: 0,
        undo_bits: Vec::new(),
        stack: Vec::new(),
        expanded,
    };
    ctx.run()
}

/// Shrinks a nonlinearizable single-key history down to a minimal conflicting subset while
/// preserving causal writers for observed values (so stale-read reports name the stale writer).
fn minimize_conflict(ops: &[OpRecord]) -> Vec<OpRecord> {
    if ops.len() <= 2 {
        return ops.to_vec();
    }

    let trial_limits = SearchLimits {
        max_nodes: MINIMIZE_TRIAL_MAX_NODES,
        max_memory_bytes: DEFAULT_MAX_MEMORY_BYTES,
    };

    // First narrow to the earliest failing completion cutoff while keeping all indeterminate
    // writes invoked at or before that cutoff (sorted after all completed ops, including `u64::MAX`).
    let mut active = ops.to_vec();
    for len in 1..=ops.len() {
        let Some(cutoff_ns) = ops[len - 1].complete_ns else {
            break;
        };
        let mut prefix = Vec::with_capacity(len);
        prefix.extend_from_slice(&ops[..len]);
        for op in ops.iter().skip(len) {
            if op.complete_ns.is_none() && op.invoke_ns <= cutoff_ns {
                prefix.push(op.clone());
            }
        }
        if verify_prepared_ops(&prefix, &trial_limits) == SearchOutcome::NotLinearizable {
            active = prefix;
            break;
        }
    }

    // Greedily drop operations whose removal still produces a definite failure.
    let mut i = 0;
    while i < active.len() {
        if is_sole_writer_for_observed_value(&active, i) {
            i += 1;
            continue;
        }
        let mut candidate = Vec::with_capacity(active.len() - 1);
        candidate.extend_from_slice(&active[..i]);
        candidate.extend_from_slice(&active[i + 1..]);

        if verify_prepared_ops(&candidate, &trial_limits) == SearchOutcome::NotLinearizable {
            active = candidate;
        } else {
            i += 1;
        }
    }

    active
}

fn is_sole_writer_for_observed_value(ops: &[OpRecord], idx: usize) -> bool {
    let Some(val) = written_value(&ops[idx].cmd) else {
        return false;
    };
    let observed = ops.iter().enumerate().any(|(j, op)| {
        j != idx
            && op.complete_ns.is_some()
            && match &op.result {
                Some(KvResult::Value(Some(v))) => v == val,
                Some(KvResult::CasResult {
                    swapped: true,
                    current: Some(v),
                }) => {
                    v == val
                        || matches!(
                            &op.cmd,
                            KvCommand::Cas { expected: Some(exp), .. } if exp == val
                        )
                }
                Some(KvResult::CasResult {
                    swapped: false,
                    current: Some(v),
                }) => v == val,
                _ => false,
            }
    });
    if !observed {
        return false;
    }
    let other_writers = ops
        .iter()
        .enumerate()
        .any(|(j, op)| j != idx && written_value(&op.cmd) == Some(val));
    !other_writers
}

fn written_value(cmd: &KvCommand) -> Option<&str> {
    match cmd {
        KvCommand::Put { value, .. } => Some(value.as_str()),
        KvCommand::Cas { new_value, .. } => Some(new_value.as_str()),
        KvCommand::Get { .. } => None,
    }
}

#[inline]
fn bit_is_set(mask: &[u64], idx: usize) -> bool {
    (mask[idx / 64] & (1u64 << (idx % 64))) != 0
}

#[inline]
fn set_bit(mask: &mut [u64], idx: usize) {
    mask[idx / 64] |= 1u64 << (idx % 64);
}

#[inline]
fn clear_bit(mask: &mut [u64], idx: usize) {
    mask[idx / 64] &= !(1u64 << (idx % 64));
}

fn format_op(op: &OpRecord) -> String {
    let cmd = match &op.cmd {
        KvCommand::Put { key, value } => format!("Put({key}={value})"),
        KvCommand::Get { key } => format!("Get({key})"),
        KvCommand::Cas {
            key,
            expected,
            new_value,
        } => {
            let exp = expected.as_deref().unwrap_or("None");
            format!("Cas({key}: {exp}->{new_value})")
        }
    };
    let end = match op.complete_ns {
        Some(t) => t.to_string(),
        None => "?".to_string(),
    };
    let res = match &op.result {
        Some(KvResult::Ok) => "Ok".to_string(),
        Some(KvResult::Value(v)) => format!("Value({v:?})"),
        Some(KvResult::CasResult { swapped, current }) => {
            format!("CasResult(swapped={swapped}, current={current:?})")
        }
        Some(KvResult::NotLeader { leader_hint }) => format!("NotLeader({leader_hint:?})"),
        Some(KvResult::Error(e)) => format!("Error({e})"),
        None => "Indeterminate".to_string(),
    };
    format!("op={} [{}..={}] {} => {}", op.op_id, op.invoke_ns, end, cmd, res)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn put_op(op_id: u64, key: &str, value: &str, invoke: u64, complete: Option<u64>) -> OpRecord {
        OpRecord {
            op_id,
            client_id: 1,
            key: key.to_string(),
            invoke_ns: invoke,
            complete_ns: complete,
            cmd: KvCommand::Put {
                key: key.to_string(),
                value: value.to_string(),
            },
            result: complete.map(|_| KvResult::Ok),
        }
    }

    fn get_op(
        op_id: u64,
        key: &str,
        invoke: u64,
        complete: u64,
        val: Option<&str>,
    ) -> OpRecord {
        OpRecord {
            op_id,
            client_id: 2,
            key: key.to_string(),
            invoke_ns: invoke,
            complete_ns: Some(complete),
            cmd: KvCommand::Get {
                key: key.to_string(),
            },
            result: Some(KvResult::Value(val.map(str::to_string))),
        }
    }

    fn cas_op(
        op_id: u64,
        key: &str,
        expected: Option<&str>,
        new_value: &str,
        invoke: u64,
        complete: Option<u64>,
        outcome: Option<(bool, Option<&str>)>,
    ) -> OpRecord {
        OpRecord {
            op_id,
            client_id: 3,
            key: key.to_string(),
            invoke_ns: invoke,
            complete_ns: complete,
            cmd: KvCommand::Cas {
                key: key.to_string(),
                expected: expected.map(str::to_string),
                new_value: new_value.to_string(),
            },
            result: outcome.map(|(swapped, current)| KvResult::CasResult {
                swapped,
                current: current.map(str::to_string),
            }),
        }
    }

    #[test]
    fn valid_concurrent_put_get_cas_overlapping_history_passes() {
        let history = vec![
            put_op(1, "x", "1", 0, Some(50)),
            get_op(2, "x", 10, 60, Some("1")),
            cas_op(
                3,
                "x",
                Some("1"),
                "2",
                20,
                Some(80),
                Some((true, Some("2"))),
            ),
            // Overlapping read may linearize before or after CAS; seeing "2" is valid.
            get_op(4, "x", 40, 90, Some("2")),
            // Independent key verifies partitioning.
            put_op(5, "y", "a", 0, Some(10)),
            get_op(6, "y", 15, 25, Some("a")),
        ];
        assert_eq!(
            check_linearizability(&history),
            LinearizabilityOutcome::Valid
        );
    }

    #[test]
    fn stale_read_after_completed_write_fails_with_clear_counterexample() {
        let history = vec![
            put_op(1, "x", "1", 0, Some(10)),
            // Unrelated op must be stripped from minimal counterexample.
            get_op(2, "x", 12, 15, Some("1")),
            put_op(3, "x", "2", 20, Some(100)),
            get_op(4, "x", 105, 110, Some("1")),
        ];
        let LinearizabilityOutcome::Violation {
            report: err,
            coverage,
            inconclusive_keys,
            ..
        } = check_linearizability(&history)
        else {
            panic!("stale read must produce a conclusive Violation");
        };
        assert_eq!(coverage, CheckCoverage::Complete);
        assert!(inconclusive_keys.is_empty());
        assert_eq!(err.oracle, "Linearizability");
        assert_eq!(err.timestamp_ns, 110);
        assert!(err.message.contains("Key 'x'"), "msg: {}", err.message);
        assert!(err.message.contains("op=1"), "msg: {}", err.message);
        assert!(err.message.contains("op=3"), "msg: {}", err.message);
        assert!(err.message.contains("op=4"), "msg: {}", err.message);
        assert!(!err.message.contains("op=2"), "unrelated op kept: {}", err.message);
    }

    #[test]
    fn timed_out_put_observed_by_later_get_passes() {
        let history = vec![
            put_op(1, "x", "1", 0, Some(10)),
            put_op(2, "x", "9", 20, None),
            get_op(3, "x", 50, 60, Some("9")),
        ];
        assert_eq!(
            check_linearizability(&history),
            LinearizabilityOutcome::Valid
        );
    }

    #[test]
    fn timed_out_put_never_observed_passes() {
        let history = vec![
            put_op(1, "x", "1", 0, Some(10)),
            put_op(2, "x", "9", 20, None),
            get_op(3, "x", 50, 60, Some("1")),
        ];
        assert_eq!(
            check_linearizability(&history),
            LinearizabilityOutcome::Valid
        );
    }

    #[test]
    fn timed_out_put_invoked_after_read_cannot_justify_earlier_value() {
        let history = vec![
            get_op(1, "x", 10, 20, Some("9")),
            put_op(2, "x", "9", 50, None),
        ];
        let LinearizabilityOutcome::Violation { report: err, .. } =
            check_linearizability(&history)
        else {
            panic!("future write cannot satisfy past read");
        };
        assert_eq!(err.oracle, "Linearizability");
        assert!(err.message.contains("op=1"), "msg: {}", err.message);
    }

    #[test]
    fn conflicting_concurrent_cas_both_swapping_from_same_initial_value_fails() {
        let history = vec![
            put_op(1, "x", "init", 0, Some(10)),
            cas_op(
                2,
                "x",
                Some("init"),
                "a",
                20,
                Some(60),
                Some((true, Some("a"))),
            ),
            cas_op(
                3,
                "x",
                Some("init"),
                "b",
                25,
                Some(65),
                Some((true, Some("b"))),
            ),
        ];
        let LinearizabilityOutcome::Violation { report: err, .. } =
            check_linearizability(&history)
        else {
            panic!("double CAS swap must fail");
        };
        assert_eq!(err.oracle, "Linearizability");
        assert_eq!(err.timestamp_ns, 65);
        assert!(err.message.contains("op=2"), "msg: {}", err.message);
        assert!(err.message.contains("op=3"), "msg: {}", err.message);
    }

    #[test]
    fn chained_indeterminate_cas_and_many_unobserved_timeouts_scale_cleanly() {
        let mut history = vec![put_op(1, "x", "0", 0, Some(10))];
        // 20 unobserved timed-out writes must be soundly pruned with zero 2^20 blowup.
        for i in 0..20u64 {
            history.push(put_op(10 + i, "x", &format!("dead{i}"), 15 + i, None));
        }
        // Chained indeterminate CAS (0 -> mid -> final) observed by a later Get.
        history.push(cas_op(40, "x", Some("0"), "mid", 40, None, None));
        history.push(cas_op(41, "x", Some("mid"), "final", 45, None, None));
        history.push(get_op(42, "x", 80, 90, Some("final")));
        assert_eq!(
            check_linearizability(&history),
            LinearizabilityOutcome::Valid
        );
    }

    #[test]
    fn timed_out_put_observed_only_by_swapping_cas_expected_passes() {
        let history = vec![
            put_op(1, "x", "init", 10, None),
            cas_op(
                2,
                "x",
                Some("init"),
                "next",
                30,
                Some(50),
                Some((true, Some("next"))),
            ),
        ];
        assert_eq!(
            check_linearizability(&history),
            LinearizabilityOutcome::Valid
        );
    }

    #[test]
    fn minimize_conflict_preserves_indeterminate_write_within_prefix_cutoff() {
        // Mirrors seed=52: op=36 is an indeterminate Put invoked before op=40 completes,
        // while the true violation occurs later at op=86 (self-observing duplicate CAS).
        let history = vec![
            cas_op(
                21,
                "k0",
                None,
                "c21",
                100,
                Some(150),
                Some((true, Some("c21"))),
            ),
            put_op(36, "k0", "v36", 200, None),
            cas_op(
                40,
                "k0",
                None,
                "c40",
                250,
                Some(300),
                Some((false, Some("v36"))),
            ),
            put_op(70, "k0", "v70", 400, Some(450)),
            cas_op(
                86,
                "k0",
                Some("v70"),
                "c86",
                500,
                Some(600),
                Some((false, Some("c86"))),
            ),
        ];
        let LinearizabilityOutcome::Violation { report: err, .. } =
            check_linearizability(&history)
        else {
            panic!("op=86 must fail linearizability");
        };
        assert_eq!(err.timestamp_ns, 600, "unexpected msg: {}", err.message);
        assert!(err.message.contains("op=86"), "msg: {}", err.message);
        assert!(!err.message.contains("op=40"), "msg: {}", err.message);
    }

    #[test]
    fn separates_invalid_inconclusive_and_partial_witness_outcomes() {
        // 1. Valid KV with a 1-state budget is inconclusive (not a violation).
        let valid_kv = vec![
            put_op(1, "k0", "v1", 0, Some(10)),
            get_op(2, "k0", 20, 30, Some("v1")),
        ];
        match check_linearizability_with_config(&valid_kv, &LinearizabilityConfig { max_nodes: 1 })
        {
            LinearizabilityOutcome::Inconclusive(inc) => {
                assert_eq!(inc.key, "k0");
                assert_eq!(inc.coverage, CheckCoverage::Unknown);
                assert_eq!(inc.inconclusive_keys, vec!["k0"]);
            }
            other => panic!("expected Inconclusive, got {other:?}"),
        }
        assert!(matches!(
            check_linearizability_with_config(&valid_kv, &LinearizabilityConfig { max_nodes: 0 }),
            LinearizabilityOutcome::Inconclusive(_)
        ));

        // 2. Whole-input validation rejects reversed interval or missing result even if key 'a' violates.
        let viol_plus_reversed = vec![
            get_op(1, "a", 10, 20, Some("ghost")),
            get_op(2, "b", 50, 10, None),
        ];
        match check_linearizability(&viol_plus_reversed) {
            LinearizabilityOutcome::Invalid(err) => {
                assert_eq!(err.key, "b");
                assert_eq!(err.op_id, 2);
                assert!(err.message.contains("complete_ns < invoke_ns"));
            }
            other => panic!("expected Invalid, got {other:?}"),
        }

        let viol_plus_missing_result = vec![
            get_op(1, "a", 10, 20, Some("ghost")),
            OpRecord {
                op_id: 2,
                client_id: 1,
                key: "b".into(),
                invoke_ns: 0,
                complete_ns: Some(10),
                cmd: KvCommand::Get { key: "b".into() },
                result: None,
            },
        ];
        assert!(matches!(
            check_linearizability(&viol_plus_missing_result),
            LinearizabilityOutcome::Invalid(err) if err.key == "b" && err.op_id == 2
        ));

        // 3. Definite violation witness is preserved when another partition is inconclusive,
        //    regardless of lexicographical key order, with partial coverage recorded.
        let inconclusive_then_viol = vec![
            put_op(1, "a_big", "1", 0, Some(10)),
            put_op(2, "a_big", "2", 11, Some(20)),
            put_op(3, "a_big", "3", 21, Some(30)),
            get_op(4, "a_big", 31, 40, Some("3")),
            get_op(5, "b_viol", 10, 20, Some("ghost")),
        ];
        match check_linearizability_with_config(
            &inconclusive_then_viol,
            &LinearizabilityConfig { max_nodes: 2 },
        ) {
            LinearizabilityOutcome::Violation {
                report,
                coverage,
                inconclusive_keys,
                checks,
            } => {
                assert_eq!(coverage, CheckCoverage::Partial);
                assert_eq!(inconclusive_keys, vec!["a_big"]);
                assert!(report.message.contains("Key 'b_viol'"));
                assert_eq!(checks.len(), 2);
                assert!(matches!(
                    checks[0].outcome,
                    PartitionCheckOutcome::Inconclusive { .. }
                ));
                assert!(matches!(
                    checks[1].outcome,
                    PartitionCheckOutcome::Violation { .. }
                ));
            }
            other => panic!("expected Violation with Partial coverage, got {other:?}"),
        }

        let viol_then_inconclusive = vec![
            get_op(1, "a_viol", 10, 20, Some("ghost")),
            put_op(2, "b_big", "1", 0, Some(10)),
            put_op(3, "b_big", "2", 11, Some(20)),
            put_op(4, "b_big", "3", 21, Some(30)),
            get_op(5, "b_big", 31, 40, Some("3")),
        ];
        match check_linearizability_with_config(
            &viol_then_inconclusive,
            &LinearizabilityConfig { max_nodes: 2 },
        ) {
            LinearizabilityOutcome::Violation {
                report,
                coverage,
                inconclusive_keys,
                ..
            } => {
                assert_eq!(coverage, CheckCoverage::Partial);
                assert_eq!(inconclusive_keys, vec!["b_big"]);
                assert!(report.message.contains("Key 'a_viol'"));
            }
            other => panic!("expected Violation with Partial coverage, got {other:?}"),
        }
    }

    #[test]
    fn impossible_reads_fail_at_both_2_and_u64_max() {
        for done in [2u64, u64::MAX] {
            let history = vec![get_op(1, "k0", 0, done, Some("ghost"))];
            match check_linearizability(&history) {
                LinearizabilityOutcome::Violation { report, .. } => {
                    assert_eq!(report.timestamp_ns, done);
                    assert!(report.message.contains("op=1"), "msg: {}", report.message);
                }
                other => panic!("expected Violation at complete_ns={done}, got {other:?}"),
            }
        }

        // Zero-length impossible read at u64::MAX must also fail.
        let zero_at_max = vec![get_op(1, "k0", u64::MAX, u64::MAX, Some("ghost"))];
        assert!(matches!(
            check_linearizability(&zero_at_max),
            LinearizabilityOutcome::Violation { report, .. } if report.timestamp_ns == u64::MAX
        ));

        // Indeterminate Put invoked at u64::MAX can still justify a Get at [u64::MAX..=u64::MAX].
        let indet_at_max = vec![
            put_op(1, "k0", "v", u64::MAX, None),
            get_op(2, "k0", u64::MAX, u64::MAX, Some("v")),
        ];
        assert_eq!(
            check_linearizability(&indet_at_max),
            LinearizabilityOutcome::Valid
        );
    }

    #[test]
    fn validates_key_mismatch_result_pairs_variants_and_op_identity() {
        // V1 key A vs command key B mismatch.
        for cmd in [
            KvCommand::Get { key: "B".into() },
            KvCommand::Put {
                key: "B".into(),
                value: "v".into(),
            },
            KvCommand::Cas {
                key: "B".into(),
                expected: None,
                new_value: "v".into(),
            },
        ] {
            let result = match &cmd {
                KvCommand::Get { .. } => KvResult::Value(None),
                KvCommand::Put { .. } => KvResult::Ok,
                KvCommand::Cas { .. } => KvResult::CasResult {
                    swapped: true,
                    current: Some("v".into()),
                },
            };
            let mismatch = vec![OpRecord {
                op_id: 1,
                client_id: 1,
                key: "A".into(),
                invoke_ns: 0,
                complete_ns: Some(10),
                cmd,
                result: Some(result),
            }];
            assert!(matches!(
                check_linearizability(&mismatch),
                LinearizabilityOutcome::Invalid(err)
                    if err.key == "A" && err.op_id == 1 && err.message.contains("does not match")
            ));
        }

        // Null completion with any result is invalid (including NotLeader/Error).
        for bad_res in [
            KvResult::Ok,
            KvResult::Value(None),
            KvResult::NotLeader { leader_hint: None },
            KvResult::Error("err".into()),
        ] {
            let null_with_res = vec![OpRecord {
                op_id: 7,
                client_id: 1,
                key: "k".into(),
                invoke_ns: 0,
                complete_ns: None,
                cmd: KvCommand::Put {
                    key: "k".into(),
                    value: "v".into(),
                },
                result: Some(bad_res),
            }];
            assert!(matches!(
                check_linearizability(&null_with_res),
                LinearizabilityOutcome::Invalid(err)
                    if err.op_id == 7 && err.message.contains("complete_ns=None")
            ));
        }

        // Result variant mismatches are rejected before DFS.
        let wrong_variants = vec![
            (
                KvCommand::Put {
                    key: "k".into(),
                    value: "v".into(),
                },
                KvResult::Value(Some("v".into())),
            ),
            (KvCommand::Get { key: "k".into() }, KvResult::Ok),
            (
                KvCommand::Cas {
                    key: "k".into(),
                    expected: None,
                    new_value: "v".into(),
                },
                KvResult::Ok,
            ),
            (
                KvCommand::Cas {
                    key: "k".into(),
                    expected: None,
                    new_value: "v".into(),
                },
                KvResult::Value(None),
            ),
        ];
        for (idx, (cmd, result)) in wrong_variants.into_iter().enumerate() {
            let ops = vec![OpRecord {
                op_id: (idx + 1) as u64,
                client_id: 1,
                key: "k".into(),
                invoke_ns: 0,
                complete_ns: Some(5),
                cmd,
                result: Some(result),
            }];
            assert!(matches!(
                check_linearizability(&ops),
                LinearizabilityOutcome::Invalid(err) if err.message.contains("mismatched result variant")
            ));
        }

        // Completed NotLeader/Error replies remain valid and ignored.
        let non_linearized = vec![
            OpRecord {
                op_id: 1,
                client_id: 1,
                key: "k".into(),
                invoke_ns: 0,
                complete_ns: Some(5),
                cmd: KvCommand::Get { key: "k".into() },
                result: Some(KvResult::NotLeader {
                    leader_hint: Some(2),
                }),
            },
            OpRecord {
                op_id: 2,
                client_id: 1,
                key: "k".into(),
                invoke_ns: 6,
                complete_ns: Some(10),
                cmd: KvCommand::Put {
                    key: "k".into(),
                    value: "v".into(),
                },
                result: Some(KvResult::Error("aborted".into())),
            },
        ];
        assert_eq!(
            check_linearizability(&non_linearized),
            LinearizabilityOutcome::Valid
        );

        // Duplicate op_id (even across different keys) is rejected.
        let dup_id = vec![
            put_op(42, "a", "1", 0, Some(10)),
            put_op(42, "b", "2", 0, Some(10)),
        ];
        assert!(matches!(
            check_linearizability(&dup_id),
            LinearizabilityOutcome::Invalid(err)
                if err.key == "b" && err.op_id == 42 && err.message.contains("duplicate op_id")
        ));

        // Empty slice remains vacuously valid at the library boundary.
        assert_eq!(check_linearizability(&[]), LinearizabilityOutcome::Valid);
    }

    #[test]
    fn handles_zero_length_and_touching_intervals() {
        // Zero-length Put and Get at t=0 and t=10.
        let zero_len = vec![
            put_op(1, "k", "a", 0, Some(0)),
            get_op(2, "k", 10, 10, Some("a")),
        ];
        assert_eq!(
            check_linearizability(&zero_len),
            LinearizabilityOutcome::Valid
        );

        // Touching closed intervals [0..=10] and [10..=20] overlap at instant 10.
        let touching_before = vec![
            put_op(1, "k", "a", 0, Some(10)),
            get_op(2, "k", 10, 20, None),
        ];
        assert_eq!(
            check_linearizability(&touching_before),
            LinearizabilityOutcome::Valid
        );
        let touching_after = vec![
            put_op(1, "k", "a", 0, Some(10)),
            get_op(2, "k", 10, 10, Some("a")),
        ];
        assert_eq!(
            check_linearizability(&touching_after),
            LinearizabilityOutcome::Valid
        );

        // Strictly disjoint [0..=10] then [11..=20] forbids reading stale None.
        let disjoint = vec![
            put_op(1, "k", "a", 0, Some(10)),
            get_op(2, "k", 11, 20, None),
        ];
        assert!(matches!(
            check_linearizability(&disjoint),
            LinearizabilityOutcome::Violation { .. }
        ));
    }

    #[test]
    fn sequential_20k_and_100k_reads_complete_without_abort() {
        for n in [20_000u64, 100_000u64] {
            let mut history = Vec::with_capacity(n as usize);
            for i in 0..n {
                history.push(get_op(i + 1, "k0", i * 10, i * 10 + 5, None));
            }
            assert_eq!(
                check_linearizability(&history),
                LinearizabilityOutcome::Valid,
                "n={n} sequential reads must pass without stack overflow"
            );
        }

        // Prefix + small concurrent block + suffix exercises root compaction and mask trimming.
        let mut sandwiched = Vec::with_capacity(20_005);
        for i in 0..10_000u64 {
            sandwiched.push(get_op(i + 1, "k0", i * 10, i * 10 + 5, None));
        }
        let base = 100_000u64;
        sandwiched.push(put_op(10_001, "k0", "a", base, Some(base + 50)));
        sandwiched.push(put_op(10_002, "k0", "b", base + 5, Some(base + 55)));
        sandwiched.push(get_op(10_003, "k0", base + 60, base + 65, Some("a")));
        for i in 0..10_000u64 {
            let t = base + 70 + i * 10;
            sandwiched.push(get_op(10_004 + i, "k0", t, t + 5, Some("a")));
        }
        assert_eq!(
            check_linearizability(&sandwiched),
            LinearizabilityOutcome::Valid
        );
    }

    #[test]
    fn word_boundaries_63_64_65_and_129_ops_preserve_full_mask() {
        for n in [63usize, 64, 65, 129] {
            // Keep active.len() == n by placing an unresolved write invoked at t=0
            // whose value is observed by the final Get, spanning all n-2 earlier reads.
            let mut valid = Vec::with_capacity(n);
            valid.push(put_op(1, "k0", "late", 0, None));
            for i in 0..(n - 2) {
                let t = 10 + (i as u64) * 10;
                valid.push(get_op((i + 2) as u64, "k0", t, t + 5, None));
            }
            let last_t = 10 + ((n - 2) as u64) * 10;
            valid.push(get_op(n as u64, "k0", last_t, last_t + 5, Some("late")));
            assert_eq!(
                check_linearizability(&valid),
                LinearizabilityOutcome::Valid,
                "valid n={n} word-boundary history failed"
            );

            // Once the unresolved write is observed at step n-2, step n-1 cannot observe None.
            let mut invalid = Vec::with_capacity(n);
            invalid.push(put_op(1, "k0", "late", 0, None));
            for i in 0..(n - 3) {
                let t = 10 + (i as u64) * 10;
                invalid.push(get_op((i + 2) as u64, "k0", t, t + 5, None));
            }
            let t_obs = 10 + ((n - 3) as u64) * 10;
            invalid.push(get_op(
                (n - 1) as u64,
                "k0",
                t_obs,
                t_obs + 5,
                Some("late"),
            ));
            let t_stale = t_obs + 10;
            invalid.push(get_op(n as u64, "k0", t_stale, t_stale + 5, None));
            assert!(
                matches!(
                    check_linearizability(&invalid),
                    LinearizabilityOutcome::Violation { .. }
                ),
                "invalid n={n} word-boundary history must violate"
            );
        }
    }

    #[test]
    fn branch_rollback_restores_mask_state_and_forced_peels() {
        // Branch 1 tries Put("a") -> Put("b") (state="b"), iteratively peels 3 forced ops
        // (Get("b"), Get("b"), Put("x")), then fails on Get("a"). Rollback must clear all
        // peeled bits and state so Branch 2 (Put("b") -> Put("a") -> forced chain) succeeds.
        let history = vec![
            put_op(1, "k0", "a", 0, Some(50)),
            put_op(2, "k0", "b", 0, Some(50)),
            get_op(3, "k0", 60, 70, Some("a")),
            get_op(4, "k0", 80, 90, Some("a")),
            put_op(5, "k0", "x", 100, Some(110)),
            get_op(6, "k0", 120, 130, Some("x")),
        ];
        assert_eq!(
            check_linearizability(&history),
            LinearizabilityOutcome::Valid
        );

        // Branch 1 peels 3 forced ops (op 3 Put("x"), op 4 Get("x"), op 5 Get("x")) into
        // `undo_bits`, fails at op 6 (Get("y")), rolls back all 3 bits + op 2, then Branch 2
        // does the same and returns a conclusive Violation with `undo_bits` and `live_frame_bytes`
        // asserted empty/zero on exit.
        let multi_peel_rollback_viol = vec![
            put_op(1, "k0", "a", 0, Some(50)),
            put_op(2, "k0", "b", 0, Some(50)),
            put_op(3, "k0", "x", 60, Some(70)),
            get_op(4, "k0", 80, 90, Some("x")),
            get_op(5, "k0", 100, 110, Some("x")),
            get_op(6, "k0", 120, 130, Some("y")),
        ];
        assert!(matches!(
            check_linearizability(&multi_peel_rollback_viol),
            LinearizabilityOutcome::Violation { .. }
        ));
    }

    #[test]
    fn unresolved_writes_crossing_split_are_preserved() {
        // Unresolved Put invoked at t=25 crosses [20..=30], [40..=50], and [60..=70].
        let valid_put = vec![
            put_op(1, "k0", "init", 0, Some(10)),
            get_op(2, "k0", 20, 30, Some("init")),
            put_op(3, "k0", "late", 25, None),
            get_op(4, "k0", 40, 50, Some("init")),
            get_op(5, "k0", 60, 70, Some("late")),
        ];
        assert_eq!(
            check_linearizability(&valid_put),
            LinearizabilityOutcome::Valid
        );

        // Once the unresolved Put is observed at [40..=50], [60..=70] cannot revert to "init".
        let invalid_put = vec![
            put_op(1, "k0", "init", 0, Some(10)),
            put_op(2, "k0", "late", 25, None),
            get_op(3, "k0", 40, 50, Some("late")),
            get_op(4, "k0", 60, 70, Some("init")),
        ];
        assert!(matches!(
            check_linearizability(&invalid_put),
            LinearizabilityOutcome::Violation { .. }
        ));

        // Unresolved Cas crossing a split stays eligible until observed.
        let valid_cas = vec![
            put_op(1, "k0", "init", 0, Some(10)),
            get_op(2, "k0", 20, 30, Some("init")),
            cas_op(3, "k0", Some("init"), "mid", 25, None, None),
            get_op(4, "k0", 40, 50, Some("init")),
            get_op(5, "k0", 60, 70, Some("mid")),
        ];
        assert_eq!(
            check_linearizability(&valid_cas),
            LinearizabilityOutcome::Valid
        );
    }

    #[test]
    fn hostile_overlap_returns_inconclusive_under_state_and_memory_bounds() {
        let mut hostile = Vec::with_capacity(25);
        for i in 0..24u64 {
            hostile.push(put_op(i + 1, "k0", &format!("v{i}"), 0, Some(100)));
        }
        hostile.push(get_op(25, "k0", 0, 100, Some("ghost")));

        // 1. Default state budget catches combinatorial explosion without abort or false verdict.
        match check_linearizability(&hostile) {
            LinearizabilityOutcome::Inconclusive(inc) => {
                assert_eq!(inc.key, "k0");
                assert_eq!(inc.coverage, CheckCoverage::Unknown);
                assert!(
                    inc.message.contains("search budget"),
                    "unexpected msg: {}",
                    inc.message
                );
            }
            other => panic!("expected Inconclusive (state budget), got {other:?}"),
        }

        // 2. Deterministic memory budget triggers cleanly even with a huge state limit.
        let mem_limits = SearchLimits {
            max_nodes: 1_000_000,
            max_memory_bytes: 16 * 1024,
        };
        match check_linearizability_with_limits(&hostile, &mem_limits) {
            LinearizabilityOutcome::Inconclusive(inc) => {
                assert_eq!(inc.key, "k0");
                assert!(
                    inc.message.contains("search memory budget"),
                    "unexpected msg: {}",
                    inc.message
                );
            }
            other => panic!("expected Inconclusive (memory budget), got {other:?}"),
        }

        // 3. Deep 5k-op concurrent overlap stays stack-safe and terminates via memory budget.
        let mut deep = Vec::with_capacity(5_001);
        for i in 0..5_000u64 {
            deep.push(put_op(i + 1, "k0", &format!("d{i}"), 0, Some(10_000)));
        }
        deep.push(get_op(5_001, "k0", 0, 10_000, Some("ghost")));
        let deep_limits = SearchLimits {
            max_nodes: 200_000,
            max_memory_bytes: 8 * 1024 * 1024,
        };
        assert!(matches!(
            check_linearizability_with_limits(&deep, &deep_limits),
            LinearizabilityOutcome::Inconclusive(inc)
                if inc.message.contains("search memory budget")
        ));

        // 4. Zero memory cap rejects any branching history immediately.
        let zero_mem = SearchLimits {
            max_nodes: 100,
            max_memory_bytes: 0,
        };
        let two_concurrent = vec![
            put_op(1, "k0", "a", 0, Some(10)),
            get_op(2, "k0", 0, 10, Some("a")),
        ];
        assert!(matches!(
            check_linearizability_with_limits(&two_concurrent, &zero_mem),
            LinearizabilityOutcome::Inconclusive(inc)
                if inc.message.contains("search memory budget")
        ));
    }
}
