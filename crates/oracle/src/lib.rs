//! White-box Raft invariants, Wing & Gong linearizability verifier, trace recorder, and delta shrinker.

pub mod generic_models;
pub mod history_shrinker;
pub mod linearizability;
pub mod raft_invariants;
pub mod shrinker;
pub mod trace;

pub use generic_models::{
    check_generic_linearizability, check_generic_linearizability_with_config, format_history_op,
    parse_jsonl_history, GenericLinearizabilityResult, GenericOp, GenericResult, HistoryOp,
    ModelKind,
};
pub use history_shrinker::{shrink_history, shrink_history_with_config, HistoryShrinkResult};
pub use linearizability::{
    check_linearizability, check_linearizability_with_config, LinearizabilityConfig,
    SingleKeyModel, DEFAULT_MAX_NODES,
};
pub use raft_invariants::{NodeView, WhiteBoxOracle};
pub use shrinker::{
    bug_label, ddmin, run_with_oracles, shrink, shrink_with_config, ShrinkConfig, ShrinkResult,
    DEFAULT_TRUNCATE_AFTER_VIOLATION_NS,
};
pub use trace::{describe_rpc, OracleObserver, TraceRecorder};
