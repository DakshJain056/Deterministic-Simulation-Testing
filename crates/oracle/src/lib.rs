//! White-box Raft invariants, Wing & Gong linearizability verifier, trace recorder, and delta shrinker.

pub mod linearizability;
pub mod raft_invariants;
pub mod shrinker;
pub mod trace;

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
