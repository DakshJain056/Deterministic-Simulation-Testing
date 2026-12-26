//! Integration tests for bounded V1 conflict minimization (`Q04`).

use oracle::linearizability::{
    check_linearizability, check_linearizability_with_minimization, minimize_key_with_config,
    MinimizationConfig, MinimizationStopReason, SearchLimits, DEFAULT_MAX_MEMORY_BYTES,
    DEFAULT_MINIMIZE_MAX_WORK,
};
use oracle::LinearizabilityOutcome;
use raft_core::{KvCommand, KvResult, OpRecord};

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

fn get_op(op_id: u64, key: &str, invoke: u64, complete: u64, val: Option<&str>) -> OpRecord {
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

fn seq_reads_plus_ghost(ok_reads: u64) -> Vec<OpRecord> {
    let mut history = Vec::with_capacity((ok_reads + 1) as usize);
    for i in 0..ok_reads {
        history.push(get_op(i + 1, "k0", i * 10, i * 10 + 5, None));
    }
    let last_t = ok_reads * 10;
    history.push(get_op(
        ok_reads + 1,
        "k0",
        last_t,
        last_t + 5,
        Some("ghost"),
    ));
    history
}

fn assert_replayable_violation(witness: &[OpRecord]) {
    let no_minimize = MinimizationConfig {
        max_work: 0,
        ..MinimizationConfig::default()
    };
    match check_linearizability_with_minimization(witness, &SearchLimits::default(), &no_minimize) {
        LinearizabilityOutcome::Violation { .. } => {}
        other => panic!(
            "retained witness ({} ops) failed to replay as Violation: {other:?}",
            witness.len()
        ),
    }
}

#[test]
fn bounded_99999_reads_plus_impossible_read_stops_deterministically_and_replays() {
    let history = seq_reads_plus_ghost(99_999);
    let limits = SearchLimits::default();
    let default_cfg = MinimizationConfig::default();
    assert_eq!(default_cfg.max_work, DEFAULT_MINIMIZE_MAX_WORK);

    let first = minimize_key_with_config(&history, &limits, &default_cfg)
        .expect("100k history must be proven nonlinearizable");
    let second = minimize_key_with_config(&history, &limits, &default_cfg)
        .expect("repeated run must succeed identically");

    // Stability across repeated invocations.
    assert_eq!(first, second);

    let stats = first.stats;
    assert_eq!(stats.work_limit, DEFAULT_MINIMIZE_MAX_WORK);
    assert_eq!(
        stats.work_used,
        stats.copy_work + stats.scan_work + stats.search_work
    );
    assert!(stats.work_used <= stats.work_limit);
    assert!(stats.copy_work > 0 && stats.scan_work > 0 && stats.search_work > 0);
    assert!(stats.trials_run > 0);
    assert!(!stats.complete);
    assert_eq!(stats.stop_reason, MinimizationStopReason::WorkBudgetExhausted);
    assert_eq!(first.witness.len(), 100_000);
    assert_replayable_violation(&first.witness);

    // Public default entrypoint must disclose incomplete reduction with a bounded summary.
    match check_linearizability(&history) {
        LinearizabilityOutcome::Violation { report, .. } => {
            assert_eq!(report.oracle, "Linearizability");
            assert_eq!(report.timestamp_ns, 999_995);
            assert!(
                report.message.contains("minimization incomplete"),
                "msg: {}",
                report.message
            );
            assert!(
                report.message.contains("work budget"),
                "msg: {}",
                report.message
            );
            assert!(
                report.message.contains("op=100000"),
                "tail ghost read missing from summary: {}",
                report.message
            );
            assert!(
                report.message.len() < 4096,
                "summary unexpectedly large: {} bytes",
                report.message.len()
            );
        }
        other => panic!("expected Violation, got {other:?}"),
    }

    // Tiny budget rejects even initial index/scan charging without running a single trial.
    let tiny = MinimizationConfig {
        max_work: 100,
        ..MinimizationConfig::default()
    };
    let tiny_res = minimize_key_with_config(&history, &limits, &tiny)
        .expect("tiny-budget run must still retain full witness");
    assert_eq!(tiny_res.stats.work_used, 0);
    assert_eq!(tiny_res.stats.trials_run, 0);
    assert!(!tiny_res.stats.complete);
    assert_eq!(
        tiny_res.stats.stop_reason,
        MinimizationStopReason::WorkBudgetExhausted
    );
    assert_eq!(tiny_res.witness.len(), 100_000);
}

#[test]
fn tiny_and_sufficient_budgets_on_stale_read_double_cas_and_seq_prefix() {
    let limits = SearchLimits::default();

    // 1. Stale read with unrelated reads.
    let stale = vec![
        put_op(1, "k0", "v1", 0, Some(10)),
        get_op(2, "k0", 11, 15, Some("v1")),
        get_op(3, "k0", 16, 20, Some("v1")),
        put_op(4, "k0", "v2", 25, Some(40)),
        get_op(5, "k0", 45, 50, Some("v1")),
    ];
    for tiny_limit in [0usize, 5, 25] {
        let cfg = MinimizationConfig {
            max_work: tiny_limit,
            ..MinimizationConfig::default()
        };
        let res = minimize_key_with_config(&stale, &limits, &cfg).expect("must violate");
        assert!(!res.stats.complete);
        assert_eq!(
            res.stats.stop_reason,
            MinimizationStopReason::WorkBudgetExhausted
        );
        assert!(res.stats.work_used <= tiny_limit);
        assert_eq!(res.witness.len(), stale.len());
        assert_replayable_violation(&res.witness);

        match check_linearizability_with_minimization(&stale, &limits, &cfg) {
            LinearizabilityOutcome::Violation { report, .. } => {
                assert!(
                    report.message.contains("minimization incomplete"),
                    "tiny_limit={tiny_limit} msg: {}",
                    report.message
                );
            }
            other => panic!("expected Violation, got {other:?}"),
        }
    }

    let full_stale = minimize_key_with_config(&stale, &limits, &MinimizationConfig::default())
        .expect("must violate");
    assert!(full_stale.stats.complete);
    assert_eq!(full_stale.stats.stop_reason, MinimizationStopReason::Complete);
    assert_eq!(full_stale.stats.inconclusive_trials, 0);
    let ids: Vec<u64> = full_stale.witness.iter().map(|op| op.op_id).collect();
    assert_eq!(ids, vec![1, 4, 5]);
    assert_replayable_violation(&full_stale.witness);

    match check_linearizability(&stale) {
        LinearizabilityOutcome::Violation { report, .. } => {
            assert!(!report.message.contains("minimization incomplete"));
            assert!(report.message.contains("op=1") && report.message.contains("op=4"));
        }
        other => panic!("expected Violation, got {other:?}"),
    }

    // 2. Conflicting double-CAS with unrelated reads before/after.
    let double_cas = vec![
        put_op(1, "k0", "init", 0, Some(10)),
        get_op(2, "k0", 11, 15, Some("init")),
        cas_op(
            3,
            "k0",
            Some("init"),
            "a",
            20,
            Some(60),
            Some((true, Some("a"))),
        ),
        cas_op(
            4,
            "k0",
            Some("init"),
            "b",
            25,
            Some(65),
            Some((true, Some("b"))),
        ),
        get_op(5, "k0", 70, 75, Some("b")),
    ];
    let cas_tiny = minimize_key_with_config(
        &double_cas,
        &limits,
        &MinimizationConfig {
            max_work: 20,
            ..MinimizationConfig::default()
        },
    )
    .expect("must violate");
    assert!(!cas_tiny.stats.complete);
    assert_replayable_violation(&cas_tiny.witness);

    let cas_full = minimize_key_with_config(&double_cas, &limits, &MinimizationConfig::default())
        .expect("must violate");
    assert!(cas_full.stats.complete);
    assert_eq!(
        cas_full.witness.iter().map(|o| o.op_id).collect::<Vec<_>>(),
        vec![1, 3, 4]
    );
    assert_replayable_violation(&cas_full.witness);

    // 3. Moderate sequential prefix (200 ok reads + ghost) shrinks completely under default budget.
    let seq_200 = seq_reads_plus_ghost(200);
    let seq_full = minimize_key_with_config(&seq_200, &limits, &MinimizationConfig::default())
        .expect("must violate");
    let seq_full_repeat =
        minimize_key_with_config(&seq_200, &limits, &MinimizationConfig::default())
            .expect("must violate");
    assert_eq!(seq_full, seq_full_repeat);
    assert!(seq_full.stats.complete);
    assert_eq!(seq_full.stats.stop_reason, MinimizationStopReason::Complete);
    assert_eq!(seq_full.witness.len(), 1);
    assert_eq!(seq_full.witness[0].op_id, 201);
    assert_replayable_violation(&seq_full.witness);
}

#[test]
fn unresolved_writes_prefix_cutoff_sole_writer_and_chained_cas_stay_sound_and_bounded() {
    let limits = SearchLimits::default();
    let default_cfg = MinimizationConfig::default();

    // Case A: seed=52 pattern — indeterminate Put(v36) within op=40 cutoff prevents false prefix.
    let seed52 = vec![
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
    let res52 = minimize_key_with_config(&seed52, &limits, &default_cfg).expect("must violate");
    assert!(res52.stats.complete);
    let ids52: Vec<u64> = res52.witness.iter().map(|op| op.op_id).collect();
    assert!(ids52.contains(&86), "ids: {ids52:?}");
    assert!(!ids52.contains(&40), "ids: {ids52:?}");
    assert_replayable_violation(&res52.witness);

    // Case B: indeterminate Put is the sole writer for an observed value in a failing history.
    let sole_indet = vec![
        put_op(1, "k0", "late", 0, None),
        get_op(2, "k0", 10, 20, Some("late")),
        get_op(3, "k0", 30, 40, None),
    ];
    let res_sole =
        minimize_key_with_config(&sole_indet, &limits, &default_cfg).expect("must violate");
    assert!(res_sole.stats.complete);
    assert_eq!(
        res_sole.witness.iter().map(|o| o.op_id).collect::<Vec<_>>(),
        vec![2, 3, 1]
    );
    assert_replayable_violation(&res_sole.witness);

    // Case C: unobserved dead indeterminate write is dropped under sufficient budget, kept on tiny.
    let dead_plus_ghost = vec![
        put_op(1, "k0", "dead1", 0, None),
        put_op(2, "k0", "dead2", 5, None),
        get_op(3, "k0", 10, 20, Some("ghost")),
    ];
    let dead_tiny = minimize_key_with_config(
        &dead_plus_ghost,
        &limits,
        &MinimizationConfig {
            max_work: 5,
            ..default_cfg
        },
    )
    .expect("must violate");
    assert!(!dead_tiny.stats.complete);
    assert_eq!(dead_tiny.witness.len(), 3);
    assert_replayable_violation(&dead_tiny.witness);

    let dead_full =
        minimize_key_with_config(&dead_plus_ghost, &limits, &default_cfg).expect("must violate");
    assert!(dead_full.stats.complete);
    assert_eq!(
        dead_full.witness.iter().map(|o| o.op_id).collect::<Vec<_>>(),
        vec![3]
    );
    assert_replayable_violation(&dead_full.witness);

    // Case D: chained indeterminate CASes exercise fixed-point scan metering without overflow.
    let mut chained = vec![put_op(1, "k0", "v0", 0, Some(10))];
    for i in 0..40u64 {
        chained.push(cas_op(
            10 + i,
            "k0",
            Some(&format!("v{i}")),
            &format!("v{}", i + 1),
            15 + i,
            None,
            None,
        ));
    }
    chained.push(get_op(100, "k0", 100, 110, Some("v40")));
    chained.push(get_op(101, "k0", 120, 130, Some("v0")));

    let chain_tight = minimize_key_with_config(
        &chained,
        &limits,
        &MinimizationConfig {
            max_work: 500,
            ..default_cfg
        },
    )
    .expect("must violate");
    assert!(!chain_tight.stats.complete);
    assert_eq!(
        chain_tight.stats.stop_reason,
        MinimizationStopReason::WorkBudgetExhausted
    );
    assert!(chain_tight.stats.work_used <= 500);
    assert!(chain_tight.stats.scan_work > 0);
    assert_replayable_violation(&chain_tight.witness);
}

#[test]
fn inconclusive_trial_never_replaces_proven_witness() {
    let limits = SearchLimits::default();
    let history = vec![
        put_op(1, "k0", "a", 0, Some(10)),
        get_op(2, "k0", 15, 20, Some("a")),
        put_op(3, "k0", "b", 25, Some(30)),
        get_op(4, "k0", 35, 40, Some("a")),
    ];

    // Per-trial node limit of 1 forces every non-trivial trial to return BudgetExceeded(States).
    let tight_nodes = MinimizationConfig {
        max_work: DEFAULT_MINIMIZE_MAX_WORK,
        trial_max_nodes: 1,
        trial_max_memory_bytes: DEFAULT_MAX_MEMORY_BYTES,
    };
    let res = minimize_key_with_config(&history, &limits, &tight_nodes).expect("must violate");
    assert!(!res.stats.complete);
    assert_eq!(
        res.stats.stop_reason,
        MinimizationStopReason::TrialInconclusive
    );
    assert!(res.stats.inconclusive_trials > 0);
    assert_eq!(res.witness.len(), history.len());
    assert_replayable_violation(&res.witness);

    match check_linearizability_with_minimization(&history, &limits, &tight_nodes) {
        LinearizabilityOutcome::Violation { report, .. } => {
            assert!(
                report.message.contains("minimization incomplete"),
                "msg: {}",
                report.message
            );
            assert!(
                report.message.contains("trials inconclusive"),
                "msg: {}",
                report.message
            );
        }
        other => panic!("expected Violation, got {other:?}"),
    }

    // Per-trial memory limit of 0 forces concurrent trials to return BudgetExceeded(Memory).
    let overlapping = vec![
        put_op(1, "k0", "a", 0, Some(100)),
        put_op(2, "k0", "b", 0, Some(100)),
        get_op(3, "k0", 0, 100, Some("ghost")),
    ];
    let zero_mem = MinimizationConfig {
        max_work: DEFAULT_MINIMIZE_MAX_WORK,
        trial_max_nodes: 20_000,
        trial_max_memory_bytes: 0,
    };
    let mem_res =
        minimize_key_with_config(&overlapping, &limits, &zero_mem).expect("must violate");
    assert!(!mem_res.stats.complete);
    assert!(mem_res.stats.inconclusive_trials > 0);
    assert_eq!(
        mem_res.stats.stop_reason,
        MinimizationStopReason::TrialInconclusive
    );
    assert_eq!(mem_res.witness.len(), overlapping.len());
    assert_replayable_violation(&mem_res.witness);
}

#[test]
fn minimize_key_rejects_empty_valid_invalid_multikey_and_inconclusive_primary() {
    let limits = SearchLimits::default();
    let cfg = MinimizationConfig::default();

    assert_eq!(minimize_key_with_config(&[], &limits, &cfg), None);

    let valid = vec![
        put_op(1, "k0", "v1", 0, Some(10)),
        get_op(2, "k0", 15, 20, Some("v1")),
    ];
    assert_eq!(minimize_key_with_config(&valid, &limits, &cfg), None);

    let invalid = vec![get_op(1, "k0", 50, 10, Some("ghost"))];
    assert_eq!(minimize_key_with_config(&invalid, &limits, &cfg), None);

    let multi_key = vec![
        get_op(1, "k0", 0, 10, Some("ghost")),
        get_op(2, "k1", 0, 10, Some("ghost")),
    ];
    assert_eq!(minimize_key_with_config(&multi_key, &limits, &cfg), None);

    let viol_3 = vec![
        put_op(1, "k0", "a", 0, Some(10)),
        put_op(2, "k0", "b", 15, Some(20)),
        get_op(3, "k0", 25, 30, Some("ghost")),
    ];
    assert_eq!(
        minimize_key_with_config(
            &viol_3,
            &SearchLimits {
                max_nodes: 1,
                max_memory_bytes: DEFAULT_MAX_MEMORY_BYTES,
            },
            &cfg,
        ),
        None
    );
}
