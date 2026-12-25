//! Black-box delta-debugging (`ddmin`) shrinker for generic [`HistoryOp`] histories.
//!
//! Reuses [`crate::shrinker::ddmin`] to reduce a violating key's operation log to a
//! 1-minimal subset that still deterministically fails linearizability under the same model.

use crate::generic_models::{check_key_status, validate_generic_history, HistoryOp, ModelKind};
use crate::linearizability::LinearizabilityConfig;
use crate::shrinker::ddmin;
use std::collections::BTreeMap;

/// Output of shrinking a violating key's generic history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryShrinkResult {
    /// Key whose linearizability check failed.
    pub key: String,
    /// Number of operations present on `key` before shrinking.
    pub original_op_count: usize,
    /// Number of operations remaining in `minimal_ops`.
    pub minimal_op_count: usize,
    /// 1-minimal subset of operations on `key` reproducing the violation.
    pub minimal_ops: Vec<HistoryOp>,
    /// Failure diagnostic computed from `minimal_ops`.
    pub message: String,
}

/// Finds the first violating key in `ops` (in deterministic `BTreeMap` order) and shrinks it
/// using [`LinearizabilityConfig::default`]. Returns `None` if input is invalid, inconclusive,
/// or valid.
pub fn shrink_history(ops: &[HistoryOp], model: ModelKind) -> Option<HistoryShrinkResult> {
    shrink_history_with_config(ops, model, &LinearizabilityConfig::default())
}

/// Validates the entire history, then finds the first conclusively violating key in `ops` and
/// shrinks its operations via Zeller `ddmin` while holding `model` and `config.max_nodes` constant.
/// Neither invalid nor budget-exhausted histories are shrunk.
pub fn shrink_history_with_config(
    ops: &[HistoryOp],
    model: ModelKind,
    config: &LinearizabilityConfig,
) -> Option<HistoryShrinkResult> {
    if validate_generic_history(ops, model).is_err() {
        return None;
    }

    let mut by_key: BTreeMap<String, Vec<HistoryOp>> = BTreeMap::new();
    for op in ops {
        by_key.entry(op.key.clone()).or_default().push(op.clone());
    }

    for (key, key_ops) in by_key {
        let status = check_key_status(&key, &key_ops, model, config.max_nodes);
        if !status.is_linearizability_violation() {
            continue;
        }

        let original_op_count = key_ops.len();
        let indices: Vec<usize> = (0..original_op_count).collect();
        let minimal_indices = ddmin(&indices, |keep| {
            let subset: Vec<HistoryOp> = keep.iter().map(|&idx| key_ops[idx].clone()).collect();
            check_key_status(&key, &subset, model, config.max_nodes).is_linearizability_violation()
        });

        let minimal_ops: Vec<HistoryOp> = minimal_indices
            .into_iter()
            .map(|idx| key_ops[idx].clone())
            .collect();
        let final_status = check_key_status(&key, &minimal_ops, model, config.max_nodes);
        let message = final_status.violation_message()?.to_string();

        return Some(HistoryShrinkResult {
            key,
            original_op_count,
            minimal_op_count: minimal_ops.len(),
            minimal_ops,
            message,
        });
    }

    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::generic_models::{
        check_generic_linearizability, parse_jsonl_history, GenericLinearizabilityResult,
        GenericOp, GenericResult,
    };

    #[test]
    fn shrinks_sample_buggy_lock_to_two_conflicting_acquires() {
        let raw = include_str!("../../../examples/sample_buggy_lock.jsonl");
        let ops = parse_jsonl_history(raw).expect("sample_buggy_lock.jsonl must parse");
        let shrunk = shrink_history(&ops, ModelKind::Lock).expect("must find and shrink violation");

        assert_eq!(shrunk.key, "lock:orders");
        assert_eq!(shrunk.original_op_count, 5);
        assert!(
            shrunk.minimal_op_count <= 3,
            "expected <= 3 ops, got {}: {:?}",
            shrunk.minimal_op_count,
            shrunk.minimal_ops
        );
        assert_eq!(shrunk.minimal_op_count, 2);
        let ids: Vec<u64> = shrunk.minimal_ops.iter().map(|op| op.op_id).collect();
        assert_eq!(ids, vec![7, 8]);

        // Confirm the shrunk subset independently fails linearizability.
        assert!(matches!(
            check_generic_linearizability(&shrunk.minimal_ops, ModelKind::Lock),
            GenericLinearizabilityResult::Violation { key, .. } if key == "lock:orders"
        ));
    }

    #[test]
    fn valid_history_returns_none_and_stale_kv_shrinks_minimally() {
        let valid_raw = include_str!("../../../examples/sample_valid_kv.jsonl");
        let valid_ops = parse_jsonl_history(valid_raw).expect("sample_valid_kv.jsonl must parse");
        assert_eq!(shrink_history(&valid_ops, ModelKind::Kv), None);

        let stale_kv = vec![
            HistoryOp {
                op_id: 1,
                client_id: 1,
                key: "k0".into(),
                invoke_ns: 0,
                complete_ns: Some(10),
                op: GenericOp::Put { value: "a".into() },
                result: Some(GenericResult::Ok),
            },
            HistoryOp {
                op_id: 2,
                client_id: 2,
                key: "k0".into(),
                invoke_ns: 15,
                complete_ns: Some(25),
                op: GenericOp::Get,
                result: Some(GenericResult::Value {
                    value: Some("a".into()),
                }),
            },
            HistoryOp {
                op_id: 3,
                client_id: 1,
                key: "k0".into(),
                invoke_ns: 30,
                complete_ns: Some(40),
                op: GenericOp::Put { value: "b".into() },
                result: Some(GenericResult::Ok),
            },
            HistoryOp {
                op_id: 4,
                client_id: 3,
                key: "k0".into(),
                invoke_ns: 45,
                complete_ns: None,
                op: GenericOp::Put {
                    value: "unused".into(),
                },
                result: None,
            },
            HistoryOp {
                op_id: 5,
                client_id: 2,
                key: "k0".into(),
                invoke_ns: 50,
                complete_ns: Some(60),
                op: GenericOp::Get,
                result: Some(GenericResult::Value {
                    value: Some("a".into()),
                }),
            },
        ];
        let shrunk = shrink_history(&stale_kv, ModelKind::Kv).expect("must shrink stale KV read");
        assert_eq!(shrunk.key, "k0");
        assert_eq!(shrunk.original_op_count, 5);
        let ids: Vec<u64> = shrunk.minimal_ops.iter().map(|op| op.op_id).collect();
        // Under pure black-box ddmin, `[op 5]` alone (reading `"a"` with no writer) is 1-minimal.
        assert_eq!(ids, vec![5]);
        assert!(matches!(
            check_generic_linearizability(&shrunk.minimal_ops, ModelKind::Kv),
            GenericLinearizabilityResult::Violation { .. }
        ));
    }

    #[test]
    fn refuses_to_shrink_invalid_or_budget_exhausted_histories() {
        let valid_raw = include_str!("../../../examples/sample_valid_kv.jsonl");
        let valid_ops = parse_jsonl_history(valid_raw).expect("sample_valid_kv.jsonl must parse");
        assert_eq!(
            shrink_history_with_config(
                &valid_ops,
                ModelKind::Kv,
                &LinearizabilityConfig { max_nodes: 1 },
            ),
            None
        );

        let reversed = vec![HistoryOp {
            op_id: 1,
            client_id: 1,
            key: "k0".into(),
            invoke_ns: 50,
            complete_ns: Some(10),
            op: GenericOp::Get,
            result: Some(GenericResult::Value { value: None }),
        }];
        assert_eq!(shrink_history(&reversed, ModelKind::Kv), None);

        // Even when key 'a' violates, a reversed interval on key 'b' blocks shrinking.
        let viol_plus_invalid = vec![
            HistoryOp {
                op_id: 1,
                client_id: 1,
                key: "a".into(),
                invoke_ns: 10,
                complete_ns: Some(20),
                op: GenericOp::Get,
                result: Some(GenericResult::Value {
                    value: Some("ghost".into()),
                }),
            },
            HistoryOp {
                op_id: 2,
                client_id: 2,
                key: "b".into(),
                invoke_ns: 50,
                complete_ns: Some(10),
                op: GenericOp::Get,
                result: Some(GenericResult::Value { value: None }),
            },
        ];
        assert_eq!(shrink_history(&viol_plus_invalid, ModelKind::Kv), None);
    }
}
