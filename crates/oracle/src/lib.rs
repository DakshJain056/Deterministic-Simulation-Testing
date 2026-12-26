//! White-box Raft invariants, Wing & Gong linearizability verifier, trace recorder, and delta shrinker.

pub mod generic_models;
pub mod history_shrinker;
pub mod linearizability;
pub mod raft_invariants;
mod search;
pub mod shrinker;
pub mod trace;

pub use generic_models::{
    check_generic_linearizability, check_generic_linearizability_with_config,
    check_generic_linearizability_with_limits, check_validated_generic_history,
    check_validated_generic_history_with_config, check_validated_generic_history_with_limits,
    format_history_op, parse_jsonl_history, parse_jsonl_history_with_lines,
    validate_generic_history, validate_generic_history_with_lines, GenericHistoryError,
    GenericLinearizabilityResult, GenericOp, GenericResult, HistoryOp, InvalidGenericHistory,
    ModelKind, ValidatedGenericHistory,
};
pub use history_shrinker::{shrink_history, shrink_history_with_config, HistoryShrinkResult};
pub use linearizability::{
    check_linearizability, check_linearizability_with_config, check_linearizability_with_limits,
    validate_history, CheckCoverage, InconclusiveSearch, InvalidHistoryError, KeyCheckSummary,
    LinearizabilityConfig, LinearizabilityOutcome, PartitionCheckOutcome, SearchLimits,
    SingleKeyModel, DEFAULT_MAX_MEMORY_BYTES, DEFAULT_MAX_NODES,
};
pub use raft_invariants::{NodeView, WhiteBoxOracle};
pub use shrinker::{
    bug_label, ddmin, linearizability_to_verdict_v1, run_with_oracles, run_with_oracles_and_config,
    shrink, shrink_with_config, RunOracleOutcome, ShrinkConfig, ShrinkError, ShrinkResult,
    DEFAULT_TRUNCATE_AFTER_VIOLATION_NS,
};
pub use trace::{
    describe_rpc, OracleObserver, TraceRecorder, TraceVerdictExportV1, VerdictCheckV1,
    VerdictMode, VerdictOutcome, VerdictV1, VERDICT_VERSION,
};
