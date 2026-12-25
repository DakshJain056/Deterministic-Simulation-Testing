//! White-box Raft invariants, Wing & Gong linearizability verifier, trace recorder, and delta shrinker.

pub mod linearizability;
pub mod raft_invariants;
pub mod trace;

pub use linearizability::{
    check_linearizability, check_linearizability_with_config, LinearizabilityConfig,
    SingleKeyModel, DEFAULT_MAX_NODES,
};
pub use raft_invariants::{NodeView, WhiteBoxOracle};
pub use trace::{describe_rpc, OracleObserver, TraceRecorder};
