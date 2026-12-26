//! Shared deterministic, stack-safe Wing & Gong linearizability traversal.
//!
//! Used privately by both V1 (`linearizability`) and V2 (`generic_models`) checkers so forced
//! prefix peeling, packed bitmasks, explicit heap frames, rollback accounting, memoization, and
//! deterministic state/memory budgets live in a single production implementation while keeping each
//! model's validation, transition semantics, and dead-write pruning distinct.

use crate::linearizability::SearchLimits;
use std::collections::BTreeSet;

/// Fixed architecture-independent accounting overhead per `visited` entry.
const VISITED_ENTRY_OVERHEAD_BYTES: usize = 64;

/// Fixed architecture-independent accounting overhead per live search frame.
const FRAME_OVERHEAD_BYTES: usize = 64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BudgetReason {
    States,
    Memory { used_bytes: usize },
    Work { used_work: usize },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SearchOutcome {
    Linearizable,
    NotLinearizable,
    BudgetExceeded(BudgetReason),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SearchReport {
    pub(crate) outcome: SearchOutcome,
    pub(crate) work_units: usize,
}

enum EnterOutcome {
    Linearizable,
    NotLinearizable,
    BudgetExceeded(BudgetReason),
    PushedFrame,
}

#[derive(Debug, Clone)]
pub(crate) struct PreparedOp<'a, T> {
    pub(crate) record: &'a T,
    pub(crate) is_complete: bool,
}

/// Model-specific hooks supplied to [`run_search`] by V1 and V2 checkers.
pub(crate) trait SearchModel {
    type Op;
    type State: Clone + Ord;

    fn initial_state(&self) -> Self::State;
    fn invoke_ns(&self, op: &Self::Op) -> u64;
    fn complete_ns(&self, op: &Self::Op) -> Option<u64>;
    fn apply_checked(
        &self,
        state: &Self::State,
        op: &PreparedOp<'_, Self::Op>,
    ) -> Option<Self::State>;
    fn state_bytes(&self, state: &Self::State) -> usize;
}

struct SearchFrame<S> {
    state: S,
    complete_cursor: usize,
    invoke_cursor: usize,
    undo_start: usize,
    chosen_op: Option<usize>,
    candidates: Vec<usize>,
    next_cand: usize,
    frame_bytes: usize,
}

struct SearchCtx<'a, M: SearchModel> {
    model: &'a M,
    ops: &'a [PreparedOp<'a, M::Op>],
    complete_count: usize,
    invoke_order: &'a [usize],
    limits: SearchLimits,
    mask: Vec<u64>,
    state: M::State,
    complete_cursor: usize,
    invoke_cursor: usize,
    visited: BTreeSet<(Vec<u64>, M::State)>,
    visited_bytes: usize,
    live_frame_bytes: usize,
    undo_bits: Vec<usize>,
    stack: Vec<SearchFrame<M::State>>,
    expanded: usize,
    max_work: Option<usize>,
    work_units: usize,
}

impl<'a, M: SearchModel> SearchCtx<'a, M> {
    #[inline]
    fn charge_work(&mut self, delta: usize) -> bool {
        charge_work(&mut self.work_units, self.max_work, delta)
    }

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

    fn advance_complete_cursor(&mut self) -> bool {
        while self.complete_cursor < self.complete_count
            && bit_is_set(&self.mask, self.complete_cursor)
        {
            if !self.charge_work(1) {
                return false;
            }
            self.complete_cursor += 1;
        }
        true
    }

    fn advance_invoke_cursor(&mut self) -> bool {
        while self.invoke_cursor < self.invoke_order.len()
            && bit_is_set(&self.mask, self.invoke_order[self.invoke_cursor])
        {
            if !self.charge_work(1) {
                return false;
            }
            self.invoke_cursor += 1;
        }
        true
    }

    fn rollback_undo(&mut self, undo_start: usize, chosen_op: Option<usize>) {
        // Each undo entry already reserved 1 rollback work unit when pushed in `enter_state`.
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
        if !self.advance_complete_cursor() {
            self.rollback_undo(undo_start, chosen_op);
            return EnterOutcome::BudgetExceeded(BudgetReason::Work {
                used_work: self.work_units,
            });
        }

        let candidates = loop {
            if self.complete_cursor >= self.complete_count {
                return EnterOutcome::Linearizable;
            }
            let Some(min_complete) = self.model.complete_ns(self.ops[self.complete_cursor].record)
            else {
                unreachable!("ops[0..complete_count] are all completed ops");
            };

            if !self.advance_invoke_cursor() {
                self.rollback_undo(undo_start, chosen_op);
                return EnterOutcome::BudgetExceeded(BudgetReason::Work {
                    used_work: self.work_units,
                });
            }
            let mut eligible = Vec::new();
            let mut p = self.invoke_cursor;
            while p < self.invoke_order.len() {
                if !self.charge_work(1) {
                    self.rollback_undo(undo_start, chosen_op);
                    return EnterOutcome::BudgetExceeded(BudgetReason::Work {
                        used_work: self.work_units,
                    });
                }
                let idx = self.invoke_order[p];
                if self.model.invoke_ns(self.ops[idx].record) > min_complete {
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
                // Charge 1 for `apply_checked` + 1 reserving the eventual undo rollback.
                if !self.charge_work(2) {
                    self.rollback_undo(undo_start, chosen_op);
                    return EnterOutcome::BudgetExceeded(BudgetReason::Work {
                        used_work: self.work_units,
                    });
                }
                self.expanded += 1;

                let Some(next_state) = self
                    .model
                    .apply_checked(&self.state, &self.ops[forced_idx])
                else {
                    self.rollback_undo(undo_start, chosen_op);
                    return EnterOutcome::NotLinearizable;
                };
                set_bit(&mut self.mask, forced_idx);
                self.undo_bits.push(forced_idx);
                self.live_frame_bytes = self.live_frame_bytes.saturating_add(8);
                self.state = next_state;
                if !self.advance_complete_cursor() {
                    self.rollback_undo(undo_start, chosen_op);
                    return EnterOutcome::BudgetExceeded(BudgetReason::Work {
                        used_work: self.work_units,
                    });
                }
                continue;
            }

            // Preserve historical deterministic order: completed ops (earliest completion first)
            // before indeterminate writes (invoke order).
            let sort_cost = eligible.len().saturating_mul(ceil_log2_u64(eligible.len()));
            if !self.charge_work(sort_cost) {
                self.rollback_undo(undo_start, chosen_op);
                return EnterOutcome::BudgetExceeded(BudgetReason::Work {
                    used_work: self.work_units,
                });
            }
            eligible.sort_unstable();
            break eligible;
        };

        if self.expanded >= self.limits.max_nodes {
            self.rollback_undo(undo_start, chosen_op);
            return EnterOutcome::BudgetExceeded(BudgetReason::States);
        }

        // Charge trimming `mask`, lookup in `visited`, and reserved frame push/pop cost.
        let lookup_cost = self
            .mask
            .len()
            .saturating_add(ceil_log2_u64(self.visited.len().saturating_add(1)))
            .saturating_add(1);
        if !self.charge_work(lookup_cost) {
            self.rollback_undo(undo_start, chosen_op);
            return EnterOutcome::BudgetExceeded(BudgetReason::Work {
                used_work: self.work_units,
            });
        }

        let trimmed_len = trimmed_mask_len(&self.mask);
        let state_bytes = self.model.state_bytes(&self.state);
        let budget_check = visited_entry_bytes(trimmed_len, state_bytes).and_then(|entry| {
            frame_cost_bytes(candidates.len(), state_bytes)
                .and_then(|frame| entry.checked_add(frame).map(|req| (entry, frame, req)))
        });
        let over_budget = !matches!(
            budget_check,
            Some((_, _, required_bytes)) if !self.would_exceed_memory(required_bytes)
        );
        // Avoid allocating `trimmed_mask` or cloning `self.state` when the table is empty and the
        // entry cannot fit under `max_memory_bytes`. When non-empty, keep lookup ahead of rejection
        // so already-visited duplicates (which add zero bytes) still prune without failing budget.
        if self.visited.is_empty() && over_budget {
            let used_bytes = self.total_bytes();
            self.rollback_undo(undo_start, chosen_op);
            return EnterOutcome::BudgetExceeded(BudgetReason::Memory { used_bytes });
        }

        let visit_key = (self.mask[..trimmed_len].to_vec(), self.state.clone());

        if self.visited.contains(&visit_key) {
            self.rollback_undo(undo_start, chosen_op);
            return EnterOutcome::NotLinearizable;
        }

        let Some((entry_bytes, frame_bytes, _)) = budget_check.filter(|_| !over_budget) else {
            let used_bytes = self.total_bytes();
            self.rollback_undo(undo_start, chosen_op);
            return EnterOutcome::BudgetExceeded(BudgetReason::Memory { used_bytes });
        };

        // Reserve 1 unit for `visited.insert` + frame push and 1 unit for the eventual frame pop.
        if !self.charge_work(2) {
            self.rollback_undo(undo_start, chosen_op);
            return EnterOutcome::BudgetExceeded(BudgetReason::Work {
                used_work: self.work_units,
            });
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

            if !self.charge_work(1) {
                return SearchOutcome::BudgetExceeded(BudgetReason::Work {
                    used_work: self.work_units,
                });
            }
            let Some(next_state) = self
                .model
                .apply_checked(&self.state, &self.ops[cand_idx])
            else {
                continue;
            };

            set_bit(&mut self.mask, cand_idx);
            self.state = next_state;
            match self.enter_state(Some(cand_idx)) {
                EnterOutcome::Linearizable => return SearchOutcome::Linearizable,
                // Stop immediately once a deterministic state, memory, or work limit is reached so
                // the checker never burns exponential work scanning remaining sibling branches.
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

/// Runs Phase 1 root forced-prefix peeling followed by Phase 2 iterative frame-based DFS.
///
/// Callers must place all `complete_count` completed operations first (sorted by completion time,
/// then invocation time, then `op_id`), followed by indeterminate operations.
pub(crate) fn run_search<M: SearchModel>(
    model: &M,
    prepared: &[PreparedOp<'_, M::Op>],
    complete_count: usize,
    limits: &SearchLimits,
) -> SearchOutcome {
    run_search_with_work(model, prepared, complete_count, limits, None).outcome
}

/// Same traversal as [`run_search`], additionally enforcing and reporting an optional cumulative
/// deterministic work limit across `invoke_order` preparation, scans, sorting, and expansions.
pub(crate) fn run_search_with_work<M: SearchModel>(
    model: &M,
    prepared: &[PreparedOp<'_, M::Op>],
    complete_count: usize,
    limits: &SearchLimits,
    max_work: Option<usize>,
) -> SearchReport {
    debug_assert!(complete_count <= prepared.len());
    if complete_count == 0 {
        return SearchReport {
            outcome: SearchOutcome::Linearizable,
            work_units: 0,
        };
    }

    let mut work_units = 0usize;
    let prep_cost = search_prep_work_units(prepared.len());
    if !charge_work(&mut work_units, max_work, prep_cost) {
        return SearchReport {
            outcome: SearchOutcome::BudgetExceeded(BudgetReason::Work { used_work: 0 }),
            work_units: 0,
        };
    }

    let mut invoke_order: Vec<usize> = (0..prepared.len()).collect();
    invoke_order.sort_by_key(|&idx| (model.invoke_ns(prepared[idx].record), idx));

    // Phase 1: peel strictly forced single-op prefixes at the root without allocating mask/visited/stack.
    let mut state = model.initial_state();
    let mut root_complete = 0usize;
    let mut root_invoke = 0usize;
    let mut expanded = 0usize;

    while root_complete < complete_count {
        let forced_op = &prepared[root_complete];
        let Some(min_complete) = model.complete_ns(forced_op.record) else {
            unreachable!("prepared[0..complete_count] are all completed ops");
        };
        debug_assert!(model.invoke_ns(forced_op.record) <= min_complete);

        while root_invoke < invoke_order.len() && invoke_order[root_invoke] < root_complete {
            if !charge_work(&mut work_units, max_work, 1) {
                return SearchReport {
                    outcome: SearchOutcome::BudgetExceeded(BudgetReason::Work {
                        used_work: work_units,
                    }),
                    work_units,
                };
            }
            root_invoke += 1;
        }

        let mut p = root_invoke;
        let mut eligible_count = 0usize;
        while p < invoke_order.len() {
            if !charge_work(&mut work_units, max_work, 1) {
                return SearchReport {
                    outcome: SearchOutcome::BudgetExceeded(BudgetReason::Work {
                        used_work: work_units,
                    }),
                    work_units,
                };
            }
            let idx = invoke_order[p];
            if model.invoke_ns(prepared[idx].record) > min_complete {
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
            return SearchReport {
                outcome: SearchOutcome::BudgetExceeded(BudgetReason::States),
                work_units,
            };
        }
        if !charge_work(&mut work_units, max_work, 1) {
            return SearchReport {
                outcome: SearchOutcome::BudgetExceeded(BudgetReason::Work {
                    used_work: work_units,
                }),
                work_units,
            };
        }
        expanded += 1;

        match model.apply_checked(&state, forced_op) {
            Some(next_state) => {
                state = next_state;
                root_complete += 1;
            }
            None => {
                return SearchReport {
                    outcome: SearchOutcome::NotLinearizable,
                    work_units,
                };
            }
        }
    }

    if root_complete == complete_count {
        return SearchReport {
            outcome: SearchOutcome::Linearizable,
            work_units,
        };
    }

    // Phase 2: compact past the permanently linearized root prefix and run iterative frame-based DFS.
    let active = &prepared[root_complete..];
    let active_complete_count = complete_count - root_complete;
    let words = active.len().div_ceil(64);
    let compact_cost = (invoke_order.len() - root_invoke).saturating_add(words);
    if !charge_work(&mut work_units, max_work, compact_cost) {
        return SearchReport {
            outcome: SearchOutcome::BudgetExceeded(BudgetReason::Work {
                used_work: work_units,
            }),
            work_units,
        };
    }

    let active_invoke_order: Vec<usize> = invoke_order[root_invoke..]
        .iter()
        .copied()
        .filter(|&idx| idx >= root_complete)
        .map(|idx| idx - root_complete)
        .collect();

    let mut ctx = SearchCtx {
        model,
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
        max_work,
        work_units,
    };
    let outcome = ctx.run();
    debug_assert!(max_work.is_none_or(|limit| ctx.work_units <= limit));
    SearchReport {
        outcome,
        work_units: ctx.work_units,
    }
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
        BudgetReason::Work { used_work } => {
            format!(
                "Key '{key}': search work budget (used {used_work}) exceeded across {op_count} ops"
            )
        }
    }
}

/// Architecture-independent `ceil(log2(n))` computed on `u64` values (`0` for `n <= 1`).
pub(crate) fn ceil_log2_u64(n: usize) -> usize {
    let n = n as u64;
    if n <= 1 {
        0
    } else {
        (64 - (n - 1).leading_zeros()) as usize
    }
}

fn search_prep_work_units(op_count: usize) -> usize {
    let sort_work = op_count.saturating_mul(ceil_log2_u64(op_count));
    op_count.saturating_add(sort_work)
}

#[inline]
fn charge_work(work_units: &mut usize, max_work: Option<usize>, delta: usize) -> bool {
    match max_work {
        None => {
            *work_units = work_units.saturating_add(delta);
            true
        }
        Some(limit) => match work_units.checked_add(delta) {
            Some(next) if next <= limit => {
                *work_units = next;
                true
            }
            _ => false,
        },
    }
}

fn visited_entry_bytes(trimmed_mask_words: usize, state_bytes: usize) -> Option<usize> {
    VISITED_ENTRY_OVERHEAD_BYTES
        .checked_add(trimmed_mask_words.checked_mul(8)?)?
        .checked_add(state_bytes)
}

fn frame_cost_bytes(candidate_count: usize, state_bytes: usize) -> Option<usize> {
    FRAME_OVERHEAD_BYTES
        .checked_add(candidate_count.checked_mul(8)?)?
        .checked_add(state_bytes)
}

fn trimmed_mask_len(mask: &[u64]) -> usize {
    mask.iter().rposition(|&w| w != 0).map_or(0, |i| i + 1)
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    struct ToyModel {
        reject_states: &'static [usize],
    }

    #[derive(Clone, Copy)]
    struct ToyOp {
        invoke: u64,
        complete: Option<u64>,
        delta: usize,
    }

    impl SearchModel for ToyModel {
        type Op = ToyOp;
        type State = usize;

        fn initial_state(&self) -> Self::State {
            0
        }

        fn invoke_ns(&self, op: &Self::Op) -> u64 {
            op.invoke
        }

        fn complete_ns(&self, op: &Self::Op) -> Option<u64> {
            op.complete
        }

        fn apply_checked(
            &self,
            state: &Self::State,
            op: &PreparedOp<'_, Self::Op>,
        ) -> Option<Self::State> {
            let next = state + op.record.delta;
            if self.reject_states.contains(&next) {
                None
            } else {
                Some(next)
            }
        }

        fn state_bytes(&self, _state: &Self::State) -> usize {
            32
        }
    }

    #[derive(PartialEq, Eq, PartialOrd, Ord)]
    struct TrackedState<'a> {
        val: usize,
        clones: &'a Cell<usize>,
    }

    struct TrackedCloneModel<'a> {
        clones: &'a Cell<usize>,
    }

    impl<'a> Clone for TrackedState<'a> {
        fn clone(&self) -> Self {
            self.clones.set(self.clones.get() + 1);
            Self {
                val: self.val,
                clones: self.clones,
            }
        }
    }

    impl<'a> SearchModel for TrackedCloneModel<'a> {
        type Op = ToyOp;
        type State = TrackedState<'a>;

        fn initial_state(&self) -> Self::State {
            TrackedState {
                val: 0,
                clones: self.clones,
            }
        }

        fn invoke_ns(&self, op: &Self::Op) -> u64 {
            op.invoke
        }

        fn complete_ns(&self, op: &Self::Op) -> Option<u64> {
            op.complete
        }

        fn apply_checked(
            &self,
            state: &Self::State,
            op: &PreparedOp<'_, Self::Op>,
        ) -> Option<Self::State> {
            Some(TrackedState {
                val: state.val + op.record.delta,
                clones: self.clones,
            })
        }

        fn state_bytes(&self, _state: &Self::State) -> usize {
            32
        }
    }

    #[test]
    fn byte_accounting_checks_overflow_and_trims_zero_words() {
        assert_eq!(visited_entry_bytes(0, 16), Some(80));
        assert_eq!(visited_entry_bytes(3, 41), Some(129));
        assert_eq!(visited_entry_bytes(usize::MAX, 0), None);
        assert_eq!(visited_entry_bytes(1, usize::MAX), None);

        assert_eq!(frame_cost_bytes(0, 16), Some(80));
        assert_eq!(frame_cost_bytes(2, 41), Some(121));
        assert_eq!(frame_cost_bytes(usize::MAX, 0), None);
        assert_eq!(frame_cost_bytes(1, usize::MAX), None);

        assert_eq!(trimmed_mask_len(&[]), 0);
        assert_eq!(trimmed_mask_len(&[0, 0]), 0);
        assert_eq!(trimmed_mask_len(&[1, 0, 2, 0]), 3);
    }

    #[test]
    fn empty_visited_over_budget_skips_state_clone_and_nonempty_still_prunes_duplicates() {
        // 1. Empty `visited` + over-budget root returns `BudgetExceeded(Memory)` with 0 clones.
        let ops = [
            ToyOp {
                invoke: 0,
                complete: Some(10),
                delta: 1,
            },
            ToyOp {
                invoke: 0,
                complete: Some(10),
                delta: 1,
            },
        ];
        let prepared: Vec<PreparedOp<'_, ToyOp>> = ops
            .iter()
            .map(|r| PreparedOp {
                record: r,
                is_complete: true,
            })
            .collect();
        let clones = Cell::new(0);
        let outcome = run_search(
            &TrackedCloneModel { clones: &clones },
            &prepared,
            2,
            &SearchLimits {
                max_nodes: 100,
                max_memory_bytes: 0,
            },
        );
        assert_eq!(
            outcome,
            SearchOutcome::BudgetExceeded(BudgetReason::Memory { used_bytes: 0 })
        );
        assert_eq!(clones.get(), 0);

        // 2. Non-empty `visited` still prunes duplicate `([3], state=2)` even when inserting a new
        //    entry at that point would exceed `max_memory_bytes` (`656 + 216 = 872 > 672`).
        let ops_dup = [
            ToyOp {
                invoke: 0,
                complete: Some(10),
                delta: 1,
            },
            ToyOp {
                invoke: 0,
                complete: Some(10),
                delta: 1,
            },
            ToyOp {
                invoke: 0,
                complete: Some(10),
                delta: 10,
            },
            ToyOp {
                invoke: 0,
                complete: Some(10),
                delta: 10,
            },
        ];
        let prepared_dup: Vec<PreparedOp<'_, ToyOp>> = ops_dup
            .iter()
            .map(|r| PreparedOp {
                record: r,
                is_complete: true,
            })
            .collect();
        let model_dup = ToyModel {
            reject_states: &[10, 11, 22],
        };
        assert_eq!(
            run_search(
                &model_dup,
                &prepared_dup,
                4,
                &SearchLimits {
                    max_nodes: 100,
                    max_memory_bytes: 671,
                },
            ),
            SearchOutcome::BudgetExceeded(BudgetReason::Memory { used_bytes: 664 })
        );
        assert_eq!(
            run_search(
                &model_dup,
                &prepared_dup,
                4,
                &SearchLimits {
                    max_nodes: 100,
                    max_memory_bytes: 672,
                },
            ),
            SearchOutcome::NotLinearizable
        );
    }
}
