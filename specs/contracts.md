# Locked Workspace Contracts (`specs/contracts.md`)

> **CRITICAL:** These definitions are the single source of truth shared across all 5 crates and `viewer/index.html`.
> Never rename fields or break enum variants without logging an ADR in `docs/memory/DECISIONS.md` and updating this file first.

---

## 1. Core Identifiers & Raft Types (`crates/raft-core/src/rpc.rs`)

```rust
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub type NodeId = u32;
pub type Term = u64;
pub type LogIndex = u64; // 1-based; 0 is sentinel (term 0)

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum KvCommand {
    Put { key: String, value: String },
    Get { key: String },
    Cas { key: String, expected: Option<String>, new_value: String },
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum KvResult {
    Ok,
    Value(Option<String>),
    CasResult { swapped: bool, current: Option<String> },
    NotLeader { leader_hint: Option<NodeId> },
    Error(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogEntry {
    pub index: LogIndex,
    pub term: Term,
    pub req_id: u64,
    pub client_id: u64,
    pub cmd: KvCommand,
}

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
        /// Fast-backtracking hints when success == false
        conflict_term: Option<Term>,
        conflict_index: LogIndex,
        /// Echoes AppendEntries.read_round for ReadIndex confirmation
        read_round: u64,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum TimerKind {
    Election,
    Heartbeat,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistentState {
    pub current_term: Term,
    pub voted_for: Option<NodeId>,
    /// Index 0 is NOT stored here (or sentinel handled via helper); store real entries starting at index 1.
    pub log: Vec<LogEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Input {
    Message { from: NodeId, rpc: RaftRpc },
    TimerFired { timer_id: u64, kind: TimerKind },
    ClientRequest { req_id: u64, client_id: u64, cmd: KvCommand },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Effect {
    Send { to: NodeId, rpc: RaftRpc },
    SetTimer { timer_id: u64, kind: TimerKind, delay_ns: u64 },
    Persist { state: PersistentState },
    Fsync,
    ClientReply { req_id: u64, client_id: u64, result: KvResult },
}

/// Snapshot exposed for white-box oracle & trace viewer (read-only inspection).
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
```

---

## 2. Toggleable Bug Config (`crates/raft-core/src/bugs.rs`)

```rust
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BugConfig {
    /// Bug 1: Leader commits log entry from a previous term purely by majority count.
    pub figure8: bool,
    /// Bug 2: Leader serves Get(k) locally without ReadIndex quorum confirmation.
    pub stale_leader_read: bool,
    /// Bug 3: Node skips Effect::Fsync after persisting voted_for on RequestVote.
    pub missing_fsync_vote: bool,
    /// Bug 4: Node accepts AppendEntries from a stale term without rejecting.
    pub missing_term_guard: bool,
    /// Bug 5: Node applies incoming entries before verifying log prefix match.
    pub unordered_commit: bool,
}

impl BugConfig {
    pub fn from_cli_name(name: &str) -> Result<Self, String> {
        let mut cfg = Self::default();
        match name {
            "none" => {}
            "figure8" => cfg.figure8 = true,
            "stale-leader-read" => cfg.stale_leader_read = true,
            "missing-fsync-vote" => cfg.missing_fsync_vote = true,
            "missing-term-guard" => cfg.missing_term_guard = true,
            "unordered-commit" => cfg.unordered_commit = true,
            other => return Err(format!("Unknown bug flag: {other}")),
        }
        Ok(cfg)
    }
}
```

---

## 3. Linearizability History Record (`crates/raft-core/src/rpc.rs` or `crates/oracle`)

```rust
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpRecord {
    pub op_id: u64,
    pub client_id: u64,
    pub key: String,
    pub invoke_ns: u64,
    pub complete_ns: Option<u64>, // None if timed out / indeterminate
    pub cmd: KvCommand,
    pub result: Option<KvResult>,
}
```

---

## 4. Trace JSON Schema (Shared between `oracle` and `viewer/index.html`)

Exported `trace.json` MUST follow this exact top-level structure:

```json
{
  "metadata": {
    "seed": 42,
    "profile": "apocalypse",
    "injected_bug": "figure8",
    "node_count": 5,
    "duration_ns": 14200000000,
    "blake3_hash": "a1b2c3...",
    "shrunk": true
  },
  "violation": {
    "timestamp_ns": 14200000000,
    "oracle": "StateMachineSafety",
    "message": "Node 1 applied Put(k0=v2) at index 7 while Node 3 applied Put(k0=v1) at index 7"
  },
  "events": [
    {
      "seq_id": 102,
      "timestamp_ns": 150000000,
      "kind": {
        "type": "RpcSent",
        "from": 0,
        "to": 1,
        "rpc_name": "RequestVote",
        "term": 2,
        "delivered_ns": 162000000,
        "dropped": false,
        "summary": "term=2 last_idx=4"
      }
    },
    {
      "seq_id": 105,
      "timestamp_ns": 200000000,
      "kind": {
        "type": "NodeCrash",
        "node": 0,
        "crashed": true
      }
    },
    {
      "seq_id": 106,
      "timestamp_ns": 250000000,
      "kind": {
        "type": "PartitionChange",
        "blocked_links": [[0, 1], [1, 0], [0, 2]]
      }
    },
    {
      "seq_id": 107,
      "timestamp_ns": 260000000,
      "kind": {
        "type": "ClientOp",
        "op_id": 12,
        "client_id": 100,
        "phase": "Invoke",
        "target_node": 1,
        "summary": "Put(k0=v2)"
      }
    },
    {
      "seq_id": 108,
      "timestamp_ns": 260000000,
      "kind": {
        "type": "NodeStateSnapshot",
        "snapshot": {
          "id": 1,
          "role": "Leader",
          "current_term": 2,
          "voted_for": 1,
          "commit_index": 5,
          "last_applied": 5,
          "log_len": 6,
          "log_tail": [],
          "kv": {"k0": "v2"}
        }
      }
    }
  ]
}
```
*(In Rust, use `#[serde(tag = "type")]` on `TraceEventKind` so JSON matches the exact `"type": "..."` objects above.)*

## 5. Backend versions

[Versioned backend boundaries](backend_versions.md) govern additive evidence,
fault and execution contracts. The legacy TraceFile in section 4 remains an
inspection format with its original numeric types and digest scope. Its
nullable violation field reports the presence of a recorded violation.
Evidence coverage is unknown unless supplied separately. Core public types,
RPCs, durable state and V1 post-swap CAS semantics retain their existing contracts.

Additive versioned verdict exports (`VerdictV1` with `verdict_version: 1` and
`TraceVerdictExportV1 { verdict, trace }`) live in `crates/oracle/src/trace.rs`
and are re-exported from `oracle`. Consumers that need coverage, inconclusive
keys, or per-key checks must read the versioned export and validate
`verdict_version == 1`. Legacy `TraceFile` readers remain unchanged.
