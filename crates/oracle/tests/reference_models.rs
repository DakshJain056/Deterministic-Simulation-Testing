//! Independent brute-force linearizability reference checker (test-only).
//!
//! Deliberately decoupled from production `SingleKeyModel::apply`, `apply_model`, pruning,
//! bitset memoization, validation helpers, and search loops. Enumerates explicit subsets of
//! indeterminate mutating operations and searches all valid real-time linear extensions per key
//! directly against the locked V1 (`specs/contracts.md`, post-swap CAS) and V2
//! (`specs/contracts_v2.md`, pre-swap CAS, re-entrant lock, checked `i64` counter, FIFO queue)
//! specifications.

mod history_cases;

use history_cases::{
    build_targeted_v1_cases, build_targeted_v2_cases, generate_v1_cases,
    generate_v2_cases_for_model, load_sample_buggy_lock, load_sample_valid_kv, V1Case, V2Case,
};
use oracle::{
    check_generic_linearizability_with_limits, check_linearizability_with_limits, GenericOp,
    GenericResult, GenericLinearizabilityResult, HistoryOp, LinearizabilityOutcome, ModelKind,
    SearchLimits,
};
use raft_core::{KvCommand, KvResult, OpRecord};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RefVerdict {
    Valid,
    Violation,
}

#[derive(Debug, Default)]
struct ComparisonStats {
    total: usize,
    conclusive_valid: usize,
    conclusive_violation: usize,
    inconclusive: usize,
    invalid: usize,
    disagreements: Vec<String>,
}

// ---------------------------------------------------------------------------
// Independent V1 reference (post-swap CAS, ignores NotLeader/Error and reads)
// ---------------------------------------------------------------------------

fn ref_v1_apply(state: &Option<String>, cmd: &KvCommand) -> (Option<String>, KvResult) {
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

fn ref_v1_linear_ext_exists(
    ops: &[&OpRecord],
    used: &mut [bool],
    remaining_count: usize,
    state: &Option<String>,
) -> bool {
    if remaining_count == 0 {
        return true;
    }
    for (idx, op) in ops.iter().enumerate() {
        if used[idx] {
            continue;
        }
        // Real-time constraint: no remaining completed op may finish strictly before `op` starts.
        let blocked = ops.iter().enumerate().any(|(other_idx, other)| {
            !used[other_idx]
                && other_idx != idx
                && match other.complete_ns {
                    Some(end) => end < op.invoke_ns,
                    None => false,
                }
        });
        if blocked {
            continue;
        }
        let (next_state, expected_result) = ref_v1_apply(state, &op.cmd);
        if let Some(observed) = &op.result {
            if observed != &expected_result {
                continue;
            }
        }
        used[idx] = true;
        if ref_v1_linear_ext_exists(ops, used, remaining_count - 1, &next_state) {
            used[idx] = false;
            return true;
        }
        used[idx] = false;
    }
    false
}

fn ref_v1_check_key(ops: &[OpRecord]) -> RefVerdict {
    let mut required = Vec::new();
    let mut optional_mutating = Vec::new();

    for op in ops {
        match (&op.complete_ns, &op.result) {
            (Some(_), Some(KvResult::NotLeader { .. } | KvResult::Error(_))) => {}
            (Some(_), Some(_)) => required.push(op),
            (None, None) => {
                if matches!(op.cmd, KvCommand::Put { .. } | KvCommand::Cas { .. }) {
                    optional_mutating.push(op);
                }
            }
            (None, Some(_)) | (Some(_), None) => {
                panic!("reference received malformed V1 op {}", op.op_id);
            }
        }
    }

    assert!(
        optional_mutating.len() <= 16,
        "too many indeterminate V1 ops for exhaustive subset enumeration"
    );
    let subset_count = 1usize << optional_mutating.len();
    for mask in 0..subset_count {
        let mut selected = required.clone();
        for (bit, op) in optional_mutating.iter().enumerate() {
            if (mask & (1usize << bit)) != 0 {
                selected.push(*op);
            }
        }
        let mut used = vec![false; selected.len()];
        if ref_v1_linear_ext_exists(&selected, &mut used, selected.len(), &None) {
            return RefVerdict::Valid;
        }
    }
    RefVerdict::Violation
}

fn ref_check_v1(history: &[OpRecord]) -> RefVerdict {
    let mut by_key: BTreeMap<String, Vec<OpRecord>> = BTreeMap::new();
    for op in history {
        by_key.entry(op.key.clone()).or_default().push(op.clone());
    }
    for ops in by_key.values() {
        if ref_v1_check_key(ops) == RefVerdict::Violation {
            return RefVerdict::Violation;
        }
    }
    RefVerdict::Valid
}

// ---------------------------------------------------------------------------
// Independent V2 reference (pre-swap CAS, re-entrant lock, checked i64, FIFO)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
enum RefState {
    Opt(Option<String>),
    Cnt(i64),
    Que(Vec<String>),
}

impl RefState {
    fn initial(model: ModelKind) -> Self {
        match model {
            ModelKind::Kv | ModelKind::Register | ModelKind::Lock => Self::Opt(None),
            ModelKind::Counter => Self::Cnt(0),
            ModelKind::Queue => Self::Que(Vec::new()),
        }
    }
}

fn ref_v2_apply(
    model: ModelKind,
    state: &RefState,
    op: &GenericOp,
) -> Option<(RefState, GenericResult)> {
    match (model, state, op) {
        (ModelKind::Kv, RefState::Opt(_), GenericOp::Put { value })
        | (ModelKind::Register, RefState::Opt(_), GenericOp::Put { value }) => {
            Some((RefState::Opt(Some(value.clone())), GenericResult::Ok))
        }
        (ModelKind::Kv, RefState::Opt(cur), GenericOp::Get)
        | (ModelKind::Register, RefState::Opt(cur), GenericOp::Get) => Some((
            RefState::Opt(cur.clone()),
            GenericResult::Value { value: cur.clone() },
        )),
        (ModelKind::Kv, RefState::Opt(_), GenericOp::Delete) => {
            Some((RefState::Opt(None), GenericResult::Ok))
        }
        (
            ModelKind::Kv,
            RefState::Opt(cur),
            GenericOp::Cas {
                expected,
                new_value,
            },
        ) => {
            if cur == expected {
                Some((
                    RefState::Opt(Some(new_value.clone())),
                    GenericResult::CasResult {
                        swapped: true,
                        current: cur.clone(),
                    },
                ))
            } else {
                Some((
                    RefState::Opt(cur.clone()),
                    GenericResult::CasResult {
                        swapped: false,
                        current: cur.clone(),
                    },
                ))
            }
        }
        (ModelKind::Lock, RefState::Opt(cur), GenericOp::Acquire { owner }) => {
            if cur.is_none() || cur.as_deref() == Some(owner.as_str()) {
                Some((
                    RefState::Opt(Some(owner.clone())),
                    GenericResult::Bool { ok: true },
                ))
            } else {
                Some((
                    RefState::Opt(cur.clone()),
                    GenericResult::Bool { ok: false },
                ))
            }
        }
        (ModelKind::Lock, RefState::Opt(cur), GenericOp::Release { owner }) => {
            if cur.as_deref() == Some(owner.as_str()) {
                Some((RefState::Opt(None), GenericResult::Bool { ok: true }))
            } else {
                Some((
                    RefState::Opt(cur.clone()),
                    GenericResult::Bool { ok: false },
                ))
            }
        }
        (ModelKind::Lock, RefState::Opt(cur), GenericOp::CurrentOwner) => Some((
            RefState::Opt(cur.clone()),
            GenericResult::Owner { owner: cur.clone() },
        )),
        (ModelKind::Counter, RefState::Cnt(cur), GenericOp::Inc { delta }) => {
            let next = cur.checked_add(*delta)?;
            Some((RefState::Cnt(next), GenericResult::Int { value: next }))
        }
        (ModelKind::Counter, RefState::Cnt(cur), GenericOp::ReadCounter) => {
            Some((RefState::Cnt(*cur), GenericResult::Int { value: *cur }))
        }
        (ModelKind::Queue, RefState::Que(q), GenericOp::Enqueue { item }) => {
            let mut next = q.clone();
            next.push(item.clone());
            Some((RefState::Que(next), GenericResult::Ok))
        }
        (ModelKind::Queue, RefState::Que(q), GenericOp::Dequeue) => {
            let mut next = q.clone();
            let item = if next.is_empty() {
                None
            } else {
                Some(next.remove(0))
            };
            Some((RefState::Que(next), GenericResult::Item { item }))
        }
        _ => None,
    }
}

fn ref_v2_is_mutating(op: &GenericOp) -> bool {
    !matches!(
        op,
        GenericOp::Get | GenericOp::CurrentOwner | GenericOp::ReadCounter
    )
}

fn ref_v2_linear_ext_exists(
    model: ModelKind,
    ops: &[&HistoryOp],
    used: &mut [bool],
    remaining_count: usize,
    state: &RefState,
) -> bool {
    if remaining_count == 0 {
        return true;
    }
    for (idx, op) in ops.iter().enumerate() {
        if used[idx] {
            continue;
        }
        let blocked = ops.iter().enumerate().any(|(other_idx, other)| {
            !used[other_idx]
                && other_idx != idx
                && match other.complete_ns {
                    Some(end) => end < op.invoke_ns,
                    None => false,
                }
        });
        if blocked {
            continue;
        }
        let Some((next_state, expected_result)) = ref_v2_apply(model, state, &op.op) else {
            continue;
        };
        if let Some(observed) = &op.result {
            if observed != &expected_result {
                continue;
            }
        }
        used[idx] = true;
        if ref_v2_linear_ext_exists(model, ops, used, remaining_count - 1, &next_state) {
            used[idx] = false;
            return true;
        }
        used[idx] = false;
    }
    false
}

fn ref_v2_check_key(model: ModelKind, ops: &[HistoryOp]) -> RefVerdict {
    let mut required = Vec::new();
    let mut optional_mutating = Vec::new();

    for op in ops {
        match (&op.complete_ns, &op.result) {
            (Some(_), Some(_)) => required.push(op),
            (None, None) => {
                if ref_v2_is_mutating(&op.op) {
                    optional_mutating.push(op);
                }
            }
            (None, Some(_)) | (Some(_), None) => {
                panic!("reference received malformed V2 op {}", op.op_id);
            }
        }
    }

    assert!(
        optional_mutating.len() <= 16,
        "too many indeterminate V2 ops for exhaustive subset enumeration"
    );
    let init = RefState::initial(model);
    let subset_count = 1usize << optional_mutating.len();
    for mask in 0..subset_count {
        let mut selected = required.clone();
        for (bit, op) in optional_mutating.iter().enumerate() {
            if (mask & (1usize << bit)) != 0 {
                selected.push(*op);
            }
        }
        let mut used = vec![false; selected.len()];
        if ref_v2_linear_ext_exists(model, &selected, &mut used, selected.len(), &init) {
            return RefVerdict::Valid;
        }
    }
    RefVerdict::Violation
}

fn ref_check_v2(history: &[HistoryOp], model: ModelKind) -> RefVerdict {
    let mut by_key: BTreeMap<String, Vec<HistoryOp>> = BTreeMap::new();
    for op in history {
        by_key.entry(op.key.clone()).or_default().push(op.clone());
    }
    for ops in by_key.values() {
        if ref_v2_check_key(model, ops) == RefVerdict::Violation {
            return RefVerdict::Violation;
        }
    }
    RefVerdict::Valid
}

// ---------------------------------------------------------------------------
// Differential comparison harness
// ---------------------------------------------------------------------------

fn compare_v1_case(
    case_name: &str,
    ref_ops: &[OpRecord],
    prod_ops: &[OpRecord],
    stats: &mut ComparisonStats,
) {
    stats.total += 1;
    let ref_verdict = ref_check_v1(ref_ops);
    let prod_outcome = check_linearizability_with_limits(prod_ops, &SearchLimits::default());
    match prod_outcome {
        LinearizabilityOutcome::Valid => {
            stats.conclusive_valid += 1;
            if ref_verdict != RefVerdict::Valid {
                stats.disagreements.push(format!(
                    "V1 {case_name}: reference={ref_verdict:?} vs production=Valid"
                ));
            }
        }
        LinearizabilityOutcome::Violation { report, .. } => {
            stats.conclusive_violation += 1;
            if ref_verdict != RefVerdict::Violation {
                stats.disagreements.push(format!(
                    "V1 {case_name}: reference={ref_verdict:?} vs production=Violation ({})",
                    report.message
                ));
            }
        }
        LinearizabilityOutcome::Inconclusive(inc) => {
            stats.inconclusive += 1;
            stats.disagreements.push(format!(
                "V1 {case_name}: unexpected Inconclusive ({})",
                inc.message
            ));
        }
        LinearizabilityOutcome::Invalid(err) => {
            stats.invalid += 1;
            stats.disagreements.push(format!(
                "V1 {case_name}: unexpected Invalid ({})",
                err.message
            ));
        }
    }
}

fn compare_v2_case(
    case_name: &str,
    model: ModelKind,
    ref_ops: &[HistoryOp],
    prod_ops: &[HistoryOp],
    stats: &mut ComparisonStats,
) {
    stats.total += 1;
    let ref_verdict = ref_check_v2(ref_ops, model);
    let prod_outcome =
        check_generic_linearizability_with_limits(prod_ops, model, &SearchLimits::default());
    match prod_outcome {
        GenericLinearizabilityResult::Valid => {
            stats.conclusive_valid += 1;
            if ref_verdict != RefVerdict::Valid {
                stats.disagreements.push(format!(
                    "V2/{} {case_name}: reference={ref_verdict:?} vs production=Valid",
                    model.as_str()
                ));
            }
        }
        GenericLinearizabilityResult::Violation { message, .. } => {
            stats.conclusive_violation += 1;
            if ref_verdict != RefVerdict::Violation {
                stats.disagreements.push(format!(
                    "V2/{} {case_name}: reference={ref_verdict:?} vs production=Violation ({message})",
                    model.as_str()
                ));
            }
        }
        GenericLinearizabilityResult::Inconclusive { message, .. } => {
            stats.inconclusive += 1;
            stats.disagreements.push(format!(
                "V2/{} {case_name}: unexpected Inconclusive ({message})",
                model.as_str()
            ));
        }
        GenericLinearizabilityResult::Invalid { message, .. } => {
            stats.invalid += 1;
            stats.disagreements.push(format!(
                "V2/{} {case_name}: unexpected Invalid ({message})",
                model.as_str()
            ));
        }
    }
}

fn assert_clean_stats(label: &str, stats: &ComparisonStats) {
    println!(
        "{label}: total={} valid={} violation={} inconclusive={} invalid={} disagreements={}",
        stats.total,
        stats.conclusive_valid,
        stats.conclusive_violation,
        stats.inconclusive,
        stats.invalid,
        stats.disagreements.len()
    );
    assert_eq!(
        stats.inconclusive, 0,
        "{label}: expected 0 inconclusives, got {} ({:?})",
        stats.inconclusive, stats.disagreements
    );
    assert_eq!(
        stats.invalid, 0,
        "{label}: expected 0 invalid cases, got {} ({:?})",
        stats.invalid, stats.disagreements
    );
    assert!(
        stats.disagreements.is_empty(),
        "{label}: {} disagreements (first 5): {:?}",
        stats.disagreements.len(),
        &stats.disagreements[..stats.disagreements.len().min(5)]
    );
    assert!(
        stats.conclusive_valid > 0 && stats.conclusive_violation > 0,
        "{label}: corpus must exercise both valid ({}) and violating ({}) verdicts",
        stats.conclusive_valid,
        stats.conclusive_violation
    );
}

#[test]
fn differential_v1_corpus_matches_independent_reference() {
    let cases: Vec<V1Case> = generate_v1_cases();
    assert!(cases.len() >= 2_400);
    let mut stats = ComparisonStats::default();
    for case in &cases {
        compare_v1_case(&case.name, &case.ops, &case.ops, &mut stats);
    }
    assert_clean_stats("V1", &stats);
}

#[test]
fn differential_v2_all_models_match_independent_reference() {
    let targeted = build_targeted_v2_cases();
    let mut targeted_stats = ComparisonStats::default();
    for case in &targeted {
        compare_v2_case(&case.name, case.model, &case.ops, &case.ops, &mut targeted_stats);
    }
    assert_clean_stats("V2-targeted", &targeted_stats);

    let fixtures = [load_sample_valid_kv(), load_sample_buggy_lock()];
    let mut fixture_stats = ComparisonStats::default();
    for case in &fixtures {
        compare_v2_case(&case.name, case.model, &case.ops, &case.ops, &mut fixture_stats);
    }
    assert_eq!(fixture_stats.conclusive_valid, 1);
    assert_eq!(fixture_stats.conclusive_violation, 1);
    assert_clean_stats("V2-fixtures", &fixture_stats);

    for model in [
        ModelKind::Kv,
        ModelKind::Register,
        ModelKind::Lock,
        ModelKind::Counter,
        ModelKind::Queue,
    ] {
        let cases: Vec<V2Case> = generate_v2_cases_for_model(model);
        assert!(cases.len() >= 2_000, "{model:?} had {} cases", cases.len());
        let mut stats = ComparisonStats::default();
        for case in &cases {
            compare_v2_case(&case.name, case.model, &case.ops, &case.ops, &mut stats);
        }
        assert_clean_stats(&format!("V2/{}", model.as_str()), &stats);
    }
}

#[test]
fn v1_and_v2_cas_conventions_diverge_as_specified() {
    let targeted_v1 = build_targeted_v1_cases();
    let mut v1_stats = ComparisonStats::default();
    for case in &targeted_v1 {
        compare_v1_case(&case.name, &case.ops, &case.ops, &mut v1_stats);
    }
    assert_clean_stats("V1-targeted", &v1_stats);

    let v1_post = targeted_v1
        .iter()
        .find(|c| c.name == "v1_target_cas_post_swap_valid")
        .unwrap();
    let v1_pre = targeted_v1
        .iter()
        .find(|c| c.name == "v1_target_cas_pre_swap_rejected")
        .unwrap();
    assert_eq!(ref_check_v1(&v1_post.ops), RefVerdict::Valid);
    assert_eq!(ref_check_v1(&v1_pre.ops), RefVerdict::Violation);

    let targeted_v2 = build_targeted_v2_cases();
    let v2_pre = targeted_v2
        .iter()
        .find(|c| c.name == "v2_target_kv_cas_pre_swap_valid")
        .unwrap();
    let v2_post = targeted_v2
        .iter()
        .find(|c| c.name == "v2_target_kv_cas_post_swap_rejected")
        .unwrap();
    assert_eq!(ref_check_v2(&v2_pre.ops, ModelKind::Kv), RefVerdict::Valid);
    assert_eq!(
        ref_check_v2(&v2_post.ops, ModelKind::Kv),
        RefVerdict::Violation
    );
}

#[test]
fn harness_detects_deliberately_perturbed_expected_response() {
    // V1: feed the reference a valid history and production a perturbed Get response (and vice versa).
    let base_v1 = vec![
        OpRecord {
            op_id: 1,
            client_id: 1,
            key: "k0".into(),
            invoke_ns: 1,
            complete_ns: Some(2),
            cmd: KvCommand::Put {
                key: "k0".into(),
                value: "v1".into(),
            },
            result: Some(KvResult::Ok),
        },
        OpRecord {
            op_id: 2,
            client_id: 2,
            key: "k0".into(),
            invoke_ns: 3,
            complete_ns: Some(4),
            cmd: KvCommand::Get { key: "k0".into() },
            result: Some(KvResult::Value(Some("v1".into()))),
        },
    ];
    let mut bad_v1 = base_v1.clone();
    bad_v1[1].result = Some(KvResult::Value(Some("tampered".into())));

    let mut v1_stats = ComparisonStats::default();
    compare_v1_case("perturbed_v1_response", &base_v1, &bad_v1, &mut v1_stats);
    assert_eq!(v1_stats.inconclusive, 0);
    assert_eq!(v1_stats.disagreements.len(), 1);
    assert!(v1_stats.disagreements[0].contains("reference=Valid vs production=Violation"));

    // V2: perturb one expected response from `sample_valid_kv.jsonl` (`Get` returns `"tampered"`).
    let base_v2 = load_sample_valid_kv().ops;
    let mut bad_v2 = base_v2.clone();
    bad_v2[4].result = Some(GenericResult::Value {
        value: Some("tampered".into()),
    });

    let mut v2_stats = ComparisonStats::default();
    compare_v2_case(
        "perturbed_v2_response",
        ModelKind::Kv,
        &base_v2,
        &bad_v2,
        &mut v2_stats,
    );
    assert_eq!(v2_stats.inconclusive, 0);
    assert_eq!(v2_stats.disagreements.len(), 1);
    assert!(v2_stats.disagreements[0].contains("reference=Valid vs production=Violation"));
}
