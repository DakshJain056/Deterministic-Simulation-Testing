//! Deterministic delta-debugging (`ddmin`) failure minimizer over `ChaosAction` fault IDs.

use crate::linearizability::{
    check_linearizability_with_config, CheckCoverage, InconclusiveSearch, InvalidHistoryError,
    KeyCheckSummary, LinearizabilityConfig, LinearizabilityOutcome,
};
use crate::trace::{
    OracleObserver, TraceRecorder, VerdictCheckV1, VerdictMode, VerdictOutcome, VerdictV1,
    VERDICT_VERSION,
};
use raft_core::{BugConfig, TraceFile, ViolationReport};
use sim_kernel::{run_simulation_with_observer, SimConfig, SimOutcome};
use std::collections::BTreeSet;
use std::fmt;

/// Default post-violation window retained when truncating exported shrunk traces (500 ms).
pub const DEFAULT_TRUNCATE_AFTER_VIOLATION_NS: u64 = 500_000_000;

/// Configuration for [`shrink_with_config`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShrinkConfig {
    /// If `Some(window_ns)`, truncate `trace_file.events` and `metadata.duration_ns` to
    /// `violation.timestamp_ns + window_ns` without altering `SimConfig::duration_ns` during replay.
    pub truncate_after_violation_ns: Option<u64>,
    /// State budget passed to linearizability checks during shrinking.
    pub linearizability: LinearizabilityConfig,
}

impl Default for ShrinkConfig {
    fn default() -> Self {
        Self {
            truncate_after_violation_ns: Some(DEFAULT_TRUNCATE_AFTER_VIOLATION_NS),
            linearizability: LinearizabilityConfig::default(),
        }
    }
}

/// Typed combined outcome from white-box Raft invariants and post-run linearizability.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunOracleOutcome {
    /// Neither a white-box violation, malformed history, nor exhausted search occurred.
    Pass,
    /// A conclusive white-box invariant violation or linearizability counterexample witness.
    Violation {
        report: ViolationReport,
        coverage: CheckCoverage,
        inconclusive_keys: Vec<String>,
        checks: Vec<KeyCheckSummary>,
    },
    /// Client history failed validation before linearizability search ran.
    InvalidHistory(InvalidHistoryError),
    /// No violation was proven and at least one key partition exhausted its search budget.
    Inconclusive(InconclusiveSearch),
}

impl RunOracleOutcome {
    /// Converts a [`LinearizabilityOutcome`] without dropping coverage, missing keys, or per-key checks.
    pub fn from_linearizability(outcome: LinearizabilityOutcome) -> Self {
        match outcome {
            LinearizabilityOutcome::Valid => Self::Pass,
            LinearizabilityOutcome::Violation {
                report,
                coverage,
                inconclusive_keys,
                checks,
            } => Self::Violation {
                report,
                coverage,
                inconclusive_keys,
                checks,
            },
            LinearizabilityOutcome::Invalid(err) => Self::InvalidHistory(err),
            LinearizabilityOutcome::Inconclusive(inc) => Self::Inconclusive(inc),
        }
    }

    /// Returns the proven violation witness, if any.
    pub fn violation_report(&self) -> Option<&ViolationReport> {
        match self {
            Self::Violation { report, .. } => Some(report),
            Self::Pass | Self::InvalidHistory(_) | Self::Inconclusive(_) => None,
        }
    }

    /// Returns the aggregate check coverage across evaluated checks.
    pub fn coverage(&self) -> CheckCoverage {
        match self {
            Self::Pass => CheckCoverage::Complete,
            Self::Violation { coverage, .. } => *coverage,
            Self::InvalidHistory(_) => CheckCoverage::Unknown,
            Self::Inconclusive(inc) => inc.coverage,
        }
    }

    /// Returns partition keys whose search remained inconclusive.
    pub fn inconclusive_keys(&self) -> &[String] {
        match self {
            Self::Violation {
                inconclusive_keys, ..
            } => inconclusive_keys,
            Self::Inconclusive(inc) => &inc.inconclusive_keys,
            Self::Pass | Self::InvalidHistory(_) => &[],
        }
    }

    /// Returns per-key linearizability check summaries, if search produced them.
    pub fn checks(&self) -> &[KeyCheckSummary] {
        match self {
            Self::Violation { checks, .. } => checks,
            Self::Inconclusive(inc) => &inc.checks,
            Self::Pass | Self::InvalidHistory(_) => &[],
        }
    }

    /// Builds a versioned [`VerdictV1`] preserving witness, coverage, inconclusive keys, and checks.
    pub fn to_verdict_v1(&self, mode: VerdictMode) -> VerdictV1 {
        match self {
            Self::Pass => VerdictV1 {
                verdict_version: VERDICT_VERSION,
                mode,
                outcome: VerdictOutcome::Verified,
                reason: "all_checks_passed".to_string(),
                coverage: CheckCoverage::Complete,
                inconclusive_keys: Vec::new(),
                violation: None,
                invalid_input: None,
                checks: vec![
                    VerdictCheckV1 {
                        scope: "raft_safety".to_string(),
                        key: None,
                        outcome: "verified".to_string(),
                        reason: "no_safety_violation".to_string(),
                        coverage: CheckCoverage::Complete,
                        witness_refs: Vec::new(),
                    },
                    VerdictCheckV1 {
                        scope: "linearizability".to_string(),
                        key: None,
                        outcome: "verified".to_string(),
                        reason: "all_partitions_linearizable".to_string(),
                        coverage: CheckCoverage::Complete,
                        witness_refs: Vec::new(),
                    },
                ],
            },
            Self::Violation {
                report,
                coverage,
                inconclusive_keys,
                checks,
            } => {
                let reason = if report.oracle == "Linearizability" {
                    "linearizability_violation"
                } else {
                    "safety_violation"
                };
                let verdict_checks = if checks.is_empty() {
                    vec![
                        VerdictCheckV1 {
                            scope: "raft_safety".to_string(),
                            key: None,
                            outcome: "violation".to_string(),
                            reason: report.message.clone(),
                            coverage: CheckCoverage::Complete,
                            witness_refs: vec![format!(
                                "violation:{}:{}",
                                report.oracle, report.timestamp_ns
                            )],
                        },
                        VerdictCheckV1 {
                            scope: "linearizability".to_string(),
                            key: None,
                            outcome: "not_run".to_string(),
                            reason: "skipped_after_safety_violation".to_string(),
                            coverage: CheckCoverage::Unknown,
                            witness_refs: Vec::new(),
                        },
                    ]
                } else {
                    VerdictV1::checks_from_key_summaries(checks, Some(report))
                };
                VerdictV1 {
                    verdict_version: VERDICT_VERSION,
                    mode,
                    outcome: VerdictOutcome::Violation,
                    reason: reason.to_string(),
                    coverage: *coverage,
                    inconclusive_keys: inconclusive_keys.clone(),
                    violation: Some(report.clone()),
                    invalid_input: None,
                    checks: verdict_checks,
                }
            }
            Self::InvalidHistory(err) => VerdictV1 {
                verdict_version: VERDICT_VERSION,
                mode,
                outcome: VerdictOutcome::InvalidInput,
                reason: "invalid_history".to_string(),
                coverage: CheckCoverage::Unknown,
                inconclusive_keys: Vec::new(),
                violation: None,
                invalid_input: Some(err.clone()),
                checks: vec![VerdictCheckV1 {
                    scope: "history_admission".to_string(),
                    key: Some(err.key.clone()),
                    outcome: "invalid_input".to_string(),
                    reason: format!("op {}: {}", err.op_id, err.message),
                    coverage: CheckCoverage::Unknown,
                    witness_refs: Vec::new(),
                }],
            },
            Self::Inconclusive(inc) => VerdictV1 {
                verdict_version: VERDICT_VERSION,
                mode,
                outcome: VerdictOutcome::Inconclusive,
                reason: "search_budget_exhausted".to_string(),
                coverage: inc.coverage,
                inconclusive_keys: inc.inconclusive_keys.clone(),
                violation: None,
                invalid_input: None,
                checks: VerdictV1::checks_from_key_summaries(&inc.checks, None),
            },
        }
    }
}

/// Converts a history-only [`LinearizabilityOutcome`] into [`VerdictV1`] without fabricating
/// a `raft_safety` check when no Raft cluster or white-box oracle ran.
pub fn linearizability_to_verdict_v1(
    outcome: &LinearizabilityOutcome,
    mode: VerdictMode,
) -> VerdictV1 {
    if matches!(outcome, LinearizabilityOutcome::Valid) {
        return VerdictV1 {
            verdict_version: VERDICT_VERSION,
            mode,
            outcome: VerdictOutcome::Verified,
            reason: "all_partitions_linearizable".to_string(),
            coverage: CheckCoverage::Complete,
            inconclusive_keys: Vec::new(),
            violation: None,
            invalid_input: None,
            checks: vec![VerdictCheckV1 {
                scope: "linearizability".to_string(),
                key: None,
                outcome: "verified".to_string(),
                reason: "all_partitions_linearizable".to_string(),
                coverage: CheckCoverage::Complete,
                witness_refs: Vec::new(),
            }],
        };
    }
    RunOracleOutcome::from_linearizability(outcome.clone()).to_verdict_v1(mode)
}

/// Typed failure returned when shrinking cannot minimize a conclusive violation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShrinkError {
    NoViolation(String),
    InvalidHistory(InvalidHistoryError),
    Inconclusive(InconclusiveSearch),
    Internal(String),
}

impl ShrinkError {
    /// Converts a shrink failure into a versioned [`VerdictV1`] preserving structured cause details.
    pub fn to_verdict_v1(&self, mode: VerdictMode) -> VerdictV1 {
        match self {
            Self::NoViolation(msg) => VerdictV1 {
                verdict_version: VERDICT_VERSION,
                mode,
                outcome: VerdictOutcome::ExpectationUnmet,
                reason: "no_violation_to_shrink".to_string(),
                coverage: CheckCoverage::Complete,
                inconclusive_keys: Vec::new(),
                violation: None,
                invalid_input: None,
                checks: vec![VerdictCheckV1 {
                    scope: "shrink".to_string(),
                    key: None,
                    outcome: "expectation_unmet".to_string(),
                    reason: msg.clone(),
                    coverage: CheckCoverage::Complete,
                    witness_refs: Vec::new(),
                }],
            },
            Self::InvalidHistory(err) => {
                RunOracleOutcome::InvalidHistory(err.clone()).to_verdict_v1(mode)
            }
            Self::Inconclusive(inc) => {
                RunOracleOutcome::Inconclusive(inc.clone()).to_verdict_v1(mode)
            }
            Self::Internal(msg) => VerdictV1 {
                verdict_version: VERDICT_VERSION,
                mode,
                outcome: VerdictOutcome::InfrastructureFailure,
                reason: "shrink_internal_error".to_string(),
                coverage: CheckCoverage::Unknown,
                inconclusive_keys: Vec::new(),
                violation: None,
                invalid_input: None,
                checks: vec![VerdictCheckV1 {
                    scope: "shrink".to_string(),
                    key: None,
                    outcome: "infrastructure_failure".to_string(),
                    reason: msg.clone(),
                    coverage: CheckCoverage::Unknown,
                    witness_refs: Vec::new(),
                }],
            },
        }
    }
}

impl fmt::Display for ShrinkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoViolation(msg) | Self::Internal(msg) => f.write_str(msg),
            Self::InvalidHistory(err) => {
                write!(
                    f,
                    "Invalid client history (key='{}', op={}): {}",
                    err.key, err.op_id, err.message
                )
            }
            Self::Inconclusive(inc) => {
                write!(
                    f,
                    "Inconclusive linearizability search (key='{}', coverage={}): {}",
                    inc.key,
                    inc.coverage.as_str(),
                    inc.message
                )
            }
        }
    }
}

impl std::error::Error for ShrinkError {}

/// Output of minimizing a failing simulation seed.
#[derive(Debug, Clone)]
pub struct ShrinkResult {
    /// Number of scheduled faults occurring at or before the initial violation timestamp.
    pub original_fault_count: usize,
    /// Number of faults remaining enabled in the 1-minimal failing schedule.
    pub minimal_fault_count: usize,
    /// Exact `SimConfig::disabled_faults` mask reproducing the shrunk violation.
    pub disabled_faults: BTreeSet<usize>,
    /// Contract-compliant [`TraceFile`] captured from the final shrunk replay (`shrunk: true`).
    pub trace_file: TraceFile,
    /// Coverage attained during the final shrunk replay's oracle evaluation.
    pub coverage: CheckCoverage,
    /// Partition keys whose search remained inconclusive during the final shrunk replay.
    pub inconclusive_keys: Vec<String>,
    /// Per-key check summaries recorded during the final shrunk replay.
    pub checks: Vec<KeyCheckSummary>,
}

impl ShrinkResult {
    /// Builds a versioned [`VerdictV1`] from the final shrunk replay's violation and coverage.
    pub fn verdict_v1(&self, mode: VerdictMode) -> VerdictV1 {
        let Some(report) = self.trace_file.violation.clone() else {
            return ShrinkError::Internal(
                "ShrinkResult missing violation report on trace_file".to_string(),
            )
            .to_verdict_v1(mode);
        };
        RunOracleOutcome::Violation {
            report,
            coverage: self.coverage,
            inconclusive_keys: self.inconclusive_keys.clone(),
            checks: self.checks.clone(),
        }
        .to_verdict_v1(mode)
    }
}

/// Minimizes the fault schedule for a failing `config` using [`ShrinkConfig::default`].
pub fn shrink(config: &SimConfig) -> Result<ShrinkResult, ShrinkError> {
    shrink_with_config(config, &ShrinkConfig::default())
}

/// Minimizes `config`'s `ChaosAction` fault IDs using deterministic Zeller `ddmin` while
/// holding `seed`, `profile`, `bugs`, and `duration_ns` fixed so fault IDs never shift.
/// Refuses to shrink passing, malformed, or budget-exhausted runs.
pub fn shrink_with_config(
    config: &SimConfig,
    shrink_cfg: &ShrinkConfig,
) -> Result<ShrinkResult, ShrinkError> {
    let mut initial_cfg = config.clone();
    initial_cfg.disabled_faults.clear();

    let (initial_outcome, _, initial_oracle) =
        run_with_oracles_and_config(&initial_cfg, false, &shrink_cfg.linearizability);
    let target_violation = match initial_oracle {
        RunOracleOutcome::Violation { report, .. } => report,
        RunOracleOutcome::Pass => {
            return Err(ShrinkError::NoViolation(format!(
                "Seed {} ({}, {}) did not trigger any safety or linearizability violation",
                config.seed,
                config.profile.as_str(),
                bug_label(&config.bugs)
            )));
        }
        RunOracleOutcome::InvalidHistory(err) => return Err(ShrinkError::InvalidHistory(err)),
        RunOracleOutcome::Inconclusive(inc) => return Err(ShrinkError::Inconclusive(inc)),
    };
    let target_oracle = target_violation.oracle.clone();

    let all_fault_ids: Vec<usize> = initial_outcome
        .scheduled_faults
        .iter()
        .map(|f| f.fault_id)
        .collect();
    let active_up_to_violation: Vec<usize> = initial_outcome
        .scheduled_faults
        .iter()
        .filter(|f| f.timestamp_ns <= target_violation.timestamp_ns)
        .map(|f| f.fault_id)
        .collect();
    let original_fault_count = active_up_to_violation.len();

    // Verify faults after `target_violation.timestamp_ns` are irrelevant before locking them out.
    let trailing_disabled = complement_mask(&all_fault_ids, &active_up_to_violation);
    let (candidate_pool, base_disabled) = if trailing_disabled.is_empty() {
        (active_up_to_violation.clone(), BTreeSet::new())
    } else if reproduces_oracle(
        config,
        &trailing_disabled,
        &target_oracle,
        &shrink_cfg.linearizability,
    ) {
        (active_up_to_violation.clone(), trailing_disabled)
    } else {
        (all_fault_ids.clone(), BTreeSet::new())
    };

    let minimal_active = ddmin(&candidate_pool, |keep| {
        let mut mask = base_disabled.clone();
        mask.extend(complement_mask(&candidate_pool, keep));
        reproduces_oracle(config, &mask, &target_oracle, &shrink_cfg.linearizability)
    });

    let mut disabled_faults = base_disabled;
    disabled_faults.extend(complement_mask(&candidate_pool, &minimal_active));
    let minimal_fault_count = minimal_active.len();

    // Capture the final trace from the minimal failing mask.
    let mut final_cfg = config.clone();
    final_cfg.disabled_faults = disabled_faults.clone();
    let (final_outcome, recorder, final_oracle) =
        run_with_oracles_and_config(&final_cfg, true, &shrink_cfg.linearizability);
    let (violation, coverage, inconclusive_keys, checks) = match final_oracle {
        RunOracleOutcome::Violation {
            report,
            coverage,
            inconclusive_keys,
            checks,
        } => (report, coverage, inconclusive_keys, checks),
        RunOracleOutcome::Pass => {
            return Err(ShrinkError::Internal(
                "Internal shrink error: final minimal mask did not reproduce violation".to_string(),
            ));
        }
        RunOracleOutcome::InvalidHistory(err) => return Err(ShrinkError::InvalidHistory(err)),
        RunOracleOutcome::Inconclusive(inc) => return Err(ShrinkError::Inconclusive(inc)),
    };
    if violation.oracle != target_oracle {
        return Err(ShrinkError::Internal(format!(
            "Internal shrink error: expected oracle '{target_oracle}', got '{}'",
            violation.oracle
        )));
    }

    let mut trace_file = recorder.build_trace_file(
        final_cfg.seed,
        final_cfg.profile.as_str(),
        &bug_label(&final_cfg.bugs),
        final_cfg.node_count as usize,
        final_outcome.duration_ns,
        true,
        Some(violation),
    );

    if let (Some(window_ns), Some(v)) = (
        shrink_cfg.truncate_after_violation_ns,
        trace_file.violation.as_ref(),
    ) {
        let cutoff_ns = v.timestamp_ns.saturating_add(window_ns);
        trace_file.events.retain(|ev| ev.timestamp_ns <= cutoff_ns);
        trace_file.metadata.duration_ns = trace_file.metadata.duration_ns.min(cutoff_ns);
    }

    Ok(ShrinkResult {
        original_fault_count,
        minimal_fault_count,
        disabled_faults,
        trace_file,
        coverage,
        inconclusive_keys,
        checks,
    })
}

/// Deterministic Zeller `ddmin` returning a 1-minimal subset of `items` satisfying `predicate`.
///
/// Tries the empty set first, then isolated chunks (halves, quarters, ...), then chunk
/// complements, caching tested subsets so each mask runs at most once.
pub fn ddmin<F>(items: &[usize], mut predicate: F) -> Vec<usize>
where
    F: FnMut(&[usize]) -> bool,
{
    if items.is_empty() {
        return Vec::new();
    }

    let mut tested: BTreeSet<Vec<usize>> = BTreeSet::new();
    let mut check = |candidate: &[usize]| -> bool {
        let key = candidate.to_vec();
        if !tested.insert(key) {
            return false;
        }
        predicate(candidate)
    };

    if check(&[]) {
        return Vec::new();
    }

    let mut active = items.to_vec();
    let mut n = 2usize;

    while !active.is_empty() {
        let chunks = n.min(active.len());
        let ranges = partition_ranges(active.len(), chunks);

        // First try keeping each chunk alone (for `chunks == 2`, tests first half then second half).
        let mut reduced = None;
        for &(start, end) in &ranges {
            let slice = &active[start..end];
            if slice.len() < active.len() && check(slice) {
                reduced = Some((slice.to_vec(), 2usize));
                break;
            }
        }
        if let Some((next_active, next_n)) = reduced {
            active = next_active;
            n = next_n;
            continue;
        }

        // Next try dropping each chunk (skipping `chunks == 2` where complements equal the halves).
        if chunks > 2 {
            for &(start, end) in &ranges {
                let mut complement = Vec::with_capacity(active.len() - (end - start));
                complement.extend_from_slice(&active[..start]);
                complement.extend_from_slice(&active[end..]);
                if check(&complement) {
                    let next_n = (chunks - 1).max(2);
                    reduced = Some((complement, next_n));
                    break;
                }
            }
            if let Some((next_active, next_n)) = reduced {
                active = next_active;
                n = next_n;
                continue;
            }
        }

        if chunks >= active.len() {
            break;
        }
        n = (chunks * 2).min(active.len());
    }

    active
}

/// Runs a single simulation with both white-box Raft invariants and post-run linearizability.
pub fn run_with_oracles(
    config: &SimConfig,
    keep_full_trace: bool,
) -> (SimOutcome, TraceRecorder, RunOracleOutcome) {
    run_with_oracles_and_config(config, keep_full_trace, &LinearizabilityConfig::default())
}

/// Runs a single simulation with white-box Raft invariants and a custom linearizability config.
pub fn run_with_oracles_and_config(
    config: &SimConfig,
    keep_full_trace: bool,
    lin_config: &LinearizabilityConfig,
) -> (SimOutcome, TraceRecorder, RunOracleOutcome) {
    let recorder = if keep_full_trace {
        TraceRecorder::new()
    } else {
        // Keep Blake3 rolling hashes accurate during ddmin trials without storing trace Vecs.
        TraceRecorder::new().with_max_events(0)
    };
    let mut observer = OracleObserver::new(recorder);
    let outcome = run_simulation_with_observer(config, &mut observer);
    let oracle_outcome = if let Some(report) = outcome.violation.clone() {
        RunOracleOutcome::Violation {
            report,
            coverage: CheckCoverage::Partial,
            inconclusive_keys: Vec::new(),
            checks: Vec::new(),
        }
    } else {
        RunOracleOutcome::from_linearizability(check_linearizability_with_config(
            &outcome.history,
            lin_config,
        ))
    };
    (outcome, observer.recorder, oracle_outcome)
}

/// Formats active bug flags into the canonical `TraceMetadata::injected_bug` string.
pub fn bug_label(bugs: &BugConfig) -> String {
    let mut names = Vec::new();
    if bugs.figure8 {
        names.push("figure8");
    }
    if bugs.stale_leader_read {
        names.push("stale-leader-read");
    }
    if bugs.missing_fsync_vote {
        names.push("missing-fsync-vote");
    }
    if bugs.missing_term_guard {
        names.push("missing-term-guard");
    }
    if bugs.unordered_commit {
        names.push("unordered-commit");
    }
    if names.is_empty() {
        "none".to_string()
    } else {
        names.join("+")
    }
}

fn reproduces_oracle(
    base_config: &SimConfig,
    disabled_faults: &BTreeSet<usize>,
    target_oracle: &str,
    lin_config: &LinearizabilityConfig,
) -> bool {
    let mut cfg = base_config.clone();
    cfg.disabled_faults = disabled_faults.clone();
    let (_, _, oracle_outcome) = run_with_oracles_and_config(&cfg, false, lin_config);
    matches!(
        oracle_outcome,
        RunOracleOutcome::Violation { ref report, .. } if report.oracle == target_oracle
    )
}

fn complement_mask(universe: &[usize], keep: &[usize]) -> BTreeSet<usize> {
    let kept: BTreeSet<usize> = keep.iter().copied().collect();
    universe
        .iter()
        .copied()
        .filter(|id| !kept.contains(id))
        .collect()
}

fn partition_ranges(len: usize, chunks: usize) -> Vec<(usize, usize)> {
    let mut ranges = Vec::with_capacity(chunks);
    let base = len / chunks;
    let rem = len % chunks;
    let mut start = 0;
    for i in 0..chunks {
        let size = base + usize::from(i < rem);
        let end = start + size;
        if size > 0 {
            ranges.push((start, end));
        }
        start = end;
    }
    ranges
}

#[cfg(test)]
mod tests {
    use super::*;
    use sim_kernel::ChaosProfile;

    #[test]
    fn ddmin_finds_minimal_pair_single_and_empty_subsets() {
        let items: Vec<usize> = (0..16).collect();

        // Pair interaction scattered across both halves.
        let pair = ddmin(&items, |s| s.contains(&3) && s.contains(&12));
        assert_eq!(pair, vec![3, 12]);

        // Single fault inside the second half.
        let single = ddmin(&items, |s| s.contains(&11));
        assert_eq!(single, vec![11]);

        // Bug reproduces with zero faults enabled.
        let empty = ddmin(&items, |_| true);
        assert!(empty.is_empty());
    }

    #[test]
    fn shrink_minimizes_real_faulty_simulation_preserving_same_oracle() {
        let bugs = BugConfig::from_cli_name("stale-leader-read").unwrap();
        let profile = ChaosProfile::PartitionStorm;
        let (failing_cfg, original_oracle) = (0u64..40)
            .find_map(|seed| {
                let cfg = SimConfig::new(seed, profile, bugs);
                let (out, _, oracle_outcome) = run_with_oracles(&cfg, false);
                let v = oracle_outcome.violation_report()?;
                let active = out
                    .scheduled_faults
                    .iter()
                    .filter(|f| f.timestamp_ns <= v.timestamp_ns)
                    .count();
                if active >= 2 {
                    Some((cfg, v.oracle.clone()))
                } else {
                    None
                }
            })
            .expect("expected a failing stale-leader-read seed within 0..40");

        let result = shrink(&failing_cfg).expect("shrink must succeed on failing seed");
        assert!(result.trace_file.metadata.shrunk);
        assert_eq!(
            result.trace_file.metadata.injected_bug,
            "stale-leader-read"
        );
        let v = result.trace_file.violation.as_ref().unwrap();
        assert_eq!(v.oracle, original_oracle);
        let cutoff = v
            .timestamp_ns
            .saturating_add(DEFAULT_TRUNCATE_AFTER_VIOLATION_NS);
        assert!(result.trace_file.metadata.duration_ns <= cutoff);
        assert!(result
            .trace_file
            .events
            .iter()
            .all(|ev| ev.timestamp_ns <= cutoff));
        assert!(
            result.minimal_fault_count < result.original_fault_count,
            "expected shrink ({} -> {}) to drop at least one fault",
            result.original_fault_count,
            result.minimal_fault_count
        );

        // Verify replay with returned disabled_faults reproduces the exact same oracle.
        let mut replay_cfg = failing_cfg.clone();
        replay_cfg.disabled_faults = result.disabled_faults.clone();
        let (_, _, replay_outcome) = run_with_oracles(&replay_cfg, false);
        assert_eq!(
            replay_outcome
                .violation_report()
                .expect("replayed mask must still fail")
                .oracle,
            original_oracle
        );
    }

    #[test]
    fn shrink_refuses_budget_exhausted_clean_simulation() {
        let mut cfg = SimConfig::new(42, ChaosProfile::Clean, BugConfig::default());
        // Exceed the 10s heal window so client traffic produces >= 2 completed ops per key.
        cfg.duration_ns = 12_000_000_000;
        let shrink_cfg = ShrinkConfig {
            truncate_after_violation_ns: None,
            linearizability: LinearizabilityConfig { max_nodes: 1 },
        };
        match shrink_with_config(&cfg, &shrink_cfg) {
            Err(ShrinkError::Inconclusive(inc)) => {
                assert!(inc.message.contains("search budget"));
            }
            other => panic!("expected ShrinkError::Inconclusive, got {other:?}"),
        }
    }

    #[test]
    fn verdict_v1_preserves_partial_violation_and_controls_in_both_key_orders() {
        use raft_core::{KvCommand, KvResult, OpRecord};

        let make_viol_ops = |key: &str, base_id: u64| {
            vec![OpRecord {
                op_id: base_id,
                client_id: 1,
                key: key.to_string(),
                invoke_ns: 10,
                complete_ns: Some(20),
                cmd: KvCommand::Get {
                    key: key.to_string(),
                },
                result: Some(KvResult::Value(Some("ghost".to_string()))),
            }]
        };
        let make_exhaust_ops = |key: &str, base_id: u64| {
            (0..6u64)
                .map(|i| OpRecord {
                    op_id: base_id + i,
                    client_id: i,
                    key: key.to_string(),
                    invoke_ns: 100 + i,
                    complete_ns: Some(200 + i),
                    cmd: KvCommand::Put {
                        key: key.to_string(),
                        value: format!("v{i}"),
                    },
                    result: Some(KvResult::Ok),
                })
                .collect::<Vec<_>>()
        };
        let tight = LinearizabilityConfig { max_nodes: 2 };

        for (viol_key, inc_key) in [("a", "b"), ("b", "a")] {
            let mut history = make_viol_ops(viol_key, 1);
            history.extend(make_exhaust_ops(inc_key, 10));
            let lin = check_linearizability_with_config(&history, &tight);
            let run_outcome = RunOracleOutcome::from_linearizability(lin);
            assert_eq!(run_outcome.coverage(), CheckCoverage::Partial);
            assert_eq!(run_outcome.inconclusive_keys(), &[inc_key.to_string()]);
            assert_eq!(run_outcome.checks().len(), 2);

            let verdict = run_outcome.to_verdict_v1(VerdictMode::Diagnostic);
            assert_eq!(verdict.verdict_version, VERDICT_VERSION);
            assert_eq!(verdict.outcome, VerdictOutcome::Violation);
            assert_eq!(verdict.coverage, CheckCoverage::Partial);
            assert_eq!(verdict.inconclusive_keys, vec![inc_key.to_string()]);
            let report = verdict.violation.as_ref().expect("witness preserved");
            assert_eq!(report.oracle, "Linearizability");
            assert!(report.message.contains(&format!("Key '{viol_key}'")));
            assert_eq!(verdict.checks.len(), 2);
            let viol_check = verdict
                .checks
                .iter()
                .find(|c| c.key.as_deref() == Some(viol_key))
                .unwrap();
            let inc_check = verdict
                .checks
                .iter()
                .find(|c| c.key.as_deref() == Some(inc_key))
                .unwrap();
            assert_eq!(viol_check.outcome, "violation");
            assert_eq!(viol_check.coverage, CheckCoverage::Complete);
            assert_eq!(viol_check.witness_refs.len(), 1);
            assert_eq!(inc_check.outcome, "inconclusive");
            assert_eq!(inc_check.coverage, CheckCoverage::Unknown);
            assert!(inc_check.witness_refs.is_empty());
        }

        // Complete, invalid, and wholly inconclusive controls.
        let valid = RunOracleOutcome::from_linearizability(check_linearizability_with_config(
            &[OpRecord {
                op_id: 1,
                client_id: 1,
                key: "k0".to_string(),
                invoke_ns: 10,
                complete_ns: Some(20),
                cmd: KvCommand::Get {
                    key: "k0".to_string(),
                },
                result: Some(KvResult::Value(None)),
            }],
            &tight,
        ))
        .to_verdict_v1(VerdictMode::Diagnostic);
        assert_eq!(valid.outcome, VerdictOutcome::Verified);
        assert_eq!(valid.coverage, CheckCoverage::Complete);
        assert!(valid.inconclusive_keys.is_empty());

        let invalid = RunOracleOutcome::from_linearizability(check_linearizability_with_config(
            &[OpRecord {
                op_id: 2,
                client_id: 1,
                key: "k0".to_string(),
                invoke_ns: 30,
                complete_ns: Some(20),
                cmd: KvCommand::Get {
                    key: "k0".to_string(),
                },
                result: Some(KvResult::Value(None)),
            }],
            &tight,
        ))
        .to_verdict_v1(VerdictMode::Diagnostic);
        assert_eq!(invalid.outcome, VerdictOutcome::InvalidInput);
        assert_eq!(invalid.coverage, CheckCoverage::Unknown);
        assert_eq!(invalid.invalid_input.as_ref().unwrap().op_id, 2);

        let all_inc = RunOracleOutcome::from_linearizability(check_linearizability_with_config(
            &make_exhaust_ops("k0", 1),
            &tight,
        ))
        .to_verdict_v1(VerdictMode::Diagnostic);
        assert_eq!(all_inc.outcome, VerdictOutcome::Inconclusive);
        assert_eq!(all_inc.coverage, CheckCoverage::Unknown);
        assert_eq!(all_inc.inconclusive_keys, vec!["k0".to_string()]);
        assert!(all_inc.violation.is_none());

        // History-only linearizability_to_verdict_v1 must not fabricate raft_safety: verified.
        let history_valid =
            linearizability_to_verdict_v1(&LinearizabilityOutcome::Valid, VerdictMode::Diagnostic);
        assert_eq!(history_valid.outcome, VerdictOutcome::Verified);
        assert_eq!(history_valid.checks.len(), 1);
        assert_eq!(history_valid.checks[0].scope, "linearizability");

        // White-box short-circuit records linearizability as not_run/unknown and coverage partial.
        let wb_verdict = RunOracleOutcome::Violation {
            report: ViolationReport {
                timestamp_ns: 42,
                oracle: "StateMachineSafety".to_string(),
                message: "diverged".to_string(),
            },
            coverage: CheckCoverage::Partial,
            inconclusive_keys: Vec::new(),
            checks: Vec::new(),
        }
        .to_verdict_v1(VerdictMode::Diagnostic);
        assert_eq!(wb_verdict.coverage, CheckCoverage::Partial);
        assert_eq!(wb_verdict.checks.len(), 2);
        assert_eq!(wb_verdict.checks[0].scope, "raft_safety");
        assert_eq!(wb_verdict.checks[1].scope, "linearizability");
        assert_eq!(wb_verdict.checks[1].outcome, "not_run");
        assert_eq!(wb_verdict.checks[1].coverage, CheckCoverage::Unknown);

        // ShrinkResult::verdict_v1 preserves partial coverage, inconclusive_keys, and checks.
        let trace = TraceRecorder::new().build_trace_file(
            1,
            "partition-storm",
            "stale-leader-read",
            5,
            100,
            true,
            Some(ViolationReport {
                timestamp_ns: 50,
                oracle: "Linearizability".to_string(),
                message: "Key 'k0': stale".to_string(),
            }),
        );
        let sr = ShrinkResult {
            original_fault_count: 3,
            minimal_fault_count: 2,
            disabled_faults: BTreeSet::new(),
            trace_file: trace,
            coverage: CheckCoverage::Partial,
            inconclusive_keys: vec!["k1".to_string()],
            checks: vec![
                crate::linearizability::KeyCheckSummary {
                    key: "k0".to_string(),
                    outcome: crate::linearizability::PartitionCheckOutcome::Violation {
                        message: "Key 'k0': stale".to_string(),
                    },
                    coverage: CheckCoverage::Complete,
                },
                crate::linearizability::KeyCheckSummary {
                    key: "k1".to_string(),
                    outcome: crate::linearizability::PartitionCheckOutcome::Inconclusive {
                        message: "budget exhausted".to_string(),
                    },
                    coverage: CheckCoverage::Unknown,
                },
            ],
        };
        let sr_verdict = sr.verdict_v1(VerdictMode::Diagnostic);
        assert_eq!(sr_verdict.outcome, VerdictOutcome::Violation);
        assert_eq!(sr_verdict.coverage, CheckCoverage::Partial);
        assert_eq!(sr_verdict.inconclusive_keys, vec!["k1".to_string()]);
        assert_eq!(sr_verdict.checks[0].witness_refs, vec!["violation:Linearizability:50"]);

        // ShrinkError::InvalidHistory and ShrinkError::Inconclusive preserve structured causes.
        let err_inv = ShrinkError::InvalidHistory(InvalidHistoryError {
            key: "k0".to_string(),
            op_id: 9,
            message: "reversed".to_string(),
        })
        .to_verdict_v1(VerdictMode::Diagnostic);
        assert_eq!(err_inv.outcome, VerdictOutcome::InvalidInput);
        assert_eq!(err_inv.invalid_input.as_ref().unwrap().op_id, 9);

        let err_inc = ShrinkError::Inconclusive(InconclusiveSearch {
            key: "k1".to_string(),
            timestamp_ns: 77,
            message: "budget exhausted".to_string(),
            coverage: CheckCoverage::Unknown,
            inconclusive_keys: vec!["k1".to_string()],
            checks: vec![],
        })
        .to_verdict_v1(VerdictMode::Diagnostic);
        assert_eq!(err_inc.outcome, VerdictOutcome::Inconclusive);
        assert_eq!(err_inc.inconclusive_keys, vec!["k1".to_string()]);
    }
}
