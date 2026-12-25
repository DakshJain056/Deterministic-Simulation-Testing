//! Core Raft identifiers, RPC messages, node I/O contracts, and linearizability records.
//! Locked against `specs/contracts.md` Sections 1 and 3.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Unique identifier for a cluster node.
pub type NodeId = u32;
/// Monotonically increasing Raft election term.
pub type Term = u64;
/// 1-based Raft log index; 0 is a sentinel entry with term 0.
pub type LogIndex = u64;

/// State-machine command replicated through the Raft log.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum KvCommand {
    Put {
        key: String,
        value: String,
    },
    Get {
        key: String,
    },
    Cas {
        key: String,
        expected: Option<String>,
        new_value: String,
    },
}

/// Result returned to a client for a [`KvCommand`].
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum KvResult {
    Ok,
    Value(Option<String>),
    CasResult {
        swapped: bool,
        current: Option<String>,
    },
    NotLeader {
        leader_hint: Option<NodeId>,
    },
    Error(String),
}

/// Single replicated entry in the Raft log.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogEntry {
    pub index: LogIndex,
    pub term: Term,
    pub req_id: u64,
    pub client_id: u64,
    pub cmd: KvCommand,
}

/// Peer-to-peer Raft RPC envelope.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum RaftRpc {
    RequestVote {
        term: Term,
        candidate_id: NodeId,
        last_log_index: LogIndex,
        last_log_term: Term,
    },
    RequestVoteReply {
        term: Term,
        vote_granted: bool,
    },
    AppendEntries {
        term: Term,
        leader_id: NodeId,
        prev_log_index: LogIndex,
        prev_log_term: Term,
        entries: Vec<LogEntry>,
        leader_commit: LogIndex,
        /// Non-zero when carrying a ReadIndex quorum confirmation round.
        read_round: u64,
    },
    AppendEntriesReply {
        term: Term,
        success: bool,
        match_index: LogIndex,
        /// Fast-backtracking hints when `success == false`.
        conflict_term: Option<Term>,
        conflict_index: LogIndex,
        /// Echoes `AppendEntries.read_round` for ReadIndex confirmation.
        read_round: u64,
    },
}

/// Logical timers requested by a Raft node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum TimerKind {
    Election,
    Heartbeat,
}

/// Consensus role of a Raft node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

/// Durable Raft state persisted before replying to RPCs or granting votes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistentState {
    pub current_term: Term,
    pub voted_for: Option<NodeId>,
    /// Index 0 is NOT stored here (sentinel handled via helper); store real entries starting at index 1.
    pub log: Vec<LogEntry>,
}

/// External event fed into the Sans-IO Raft state machine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Input {
    Message {
        from: NodeId,
        rpc: RaftRpc,
    },
    TimerFired {
        timer_id: u64,
        kind: TimerKind,
    },
    ClientRequest {
        req_id: u64,
        client_id: u64,
        cmd: KvCommand,
    },
}

/// Side effect emitted by the Sans-IO Raft state machine for the runtime to execute.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Effect {
    Send {
        to: NodeId,
        rpc: RaftRpc,
    },
    SetTimer {
        timer_id: u64,
        kind: TimerKind,
        delay_ns: u64,
    },
    Persist {
        state: PersistentState,
    },
    Fsync,
    ClientReply {
        req_id: u64,
        client_id: u64,
        result: KvResult,
    },
}

/// Snapshot exposed for white-box oracle and trace viewer (read-only inspection).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeSnapshot {
    pub id: NodeId,
    pub role: Role,
    pub current_term: Term,
    pub voted_for: Option<NodeId>,
    pub commit_index: LogIndex,
    pub last_applied: LogIndex,
    pub log_len: usize,
    pub log_tail: Vec<LogEntry>,
    pub kv: BTreeMap<String, String>,
}

/// Recorded client operation interval for linearizability verification.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpRecord {
    pub op_id: u64,
    pub client_id: u64,
    pub key: String,
    pub invoke_ns: u64,
    /// `None` if the operation timed out / outcome is indeterminate.
    pub complete_ns: Option<u64>,
    pub cmd: KvCommand,
    pub result: Option<KvResult>,
}
