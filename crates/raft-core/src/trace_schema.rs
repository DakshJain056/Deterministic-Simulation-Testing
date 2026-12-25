//! JSON trace schema shared between `oracle` and `viewer/index.html`.
//! Locked against `specs/contracts.md` Section 4.

use crate::rpc::{NodeId, NodeSnapshot, Term};
use serde::{Deserialize, Serialize};

/// Top-level exported trace artifact consumed by `viewer/index.html`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceFile {
    pub metadata: TraceMetadata,
    pub violation: Option<ViolationReport>,
    pub events: Vec<TraceEvent>,
}

/// Run metadata describing the seed, chaos profile, and final determinism digest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceMetadata {
    pub seed: u64,
    pub profile: String,
    pub injected_bug: String,
    pub node_count: usize,
    pub duration_ns: u64,
    pub blake3_hash: String,
    pub shrunk: bool,
}

/// Oracle failure summary attached when a simulation violates an invariant.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ViolationReport {
    pub timestamp_ns: u64,
    pub oracle: String,
    pub message: String,
}

/// Sequenced timestamped event inside a [`TraceFile`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceEvent {
    pub seq_id: u64,
    pub timestamp_ns: u64,
    pub kind: TraceEventKind,
}

/// Tagged payload matching the `"type": "..."` objects in `specs/contracts.md` Section 4.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum TraceEventKind {
    RpcSent {
        from: NodeId,
        to: NodeId,
        rpc_name: String,
        term: Term,
        delivered_ns: Option<u64>,
        dropped: bool,
        summary: String,
    },
    NodeCrash {
        node: NodeId,
        crashed: bool,
    },
    PartitionChange {
        blocked_links: Vec<(NodeId, NodeId)>,
    },
    ClientOp {
        op_id: u64,
        client_id: u64,
        phase: String,
        target_node: NodeId,
        summary: String,
    },
    NodeStateSnapshot {
        snapshot: NodeSnapshot,
    },
}
