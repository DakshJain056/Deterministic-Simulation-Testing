//! Trace recorder, rolling Blake3 event hasher, `TraceFile` JSON builder, and `OracleObserver`.

use crate::raft_invariants::WhiteBoxOracle;
use raft_core::{
    LogIndex, NodeId, NodeSnapshot, RaftNode, RaftRpc, Role, Term, TraceEvent, TraceEventKind,
    TraceFile, TraceMetadata, ViolationReport,
};
use sim_kernel::SimObserver;
use std::collections::{BTreeMap, BTreeSet};

/// Compact key capturing observable Raft state changes so snapshots avoid redundant spam.
type SnapshotFingerprint = (RoleKey, Term, Option<NodeId>, LogIndex, LogIndex, usize);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RoleKey {
    Follower,
    Candidate,
    Leader,
}

impl From<Role> for RoleKey {
    fn from(role: Role) -> Self {
        match role {
            Role::Follower => Self::Follower,
            Role::Candidate => Self::Candidate,
            Role::Leader => Self::Leader,
        }
    }
}

/// Records simulation events into the locked [`TraceFile`] schema while computing a rolling `Blake3` hash.
pub struct TraceRecorder {
    next_seq_id: u64,
    events: Vec<TraceEvent>,
    hasher: blake3::Hasher,
    max_events: Option<usize>,
    last_snapshot_state: BTreeMap<NodeId, SnapshotFingerprint>,
    snapshot_interval_ns: u64,
    last_periodic_snapshot_ns: u64,
}

impl Default for TraceRecorder {
    fn default() -> Self {
        Self::new()
    }
}

impl TraceRecorder {
    /// Creates an unbounded trace recorder with a 1-second periodic snapshot fallback.
    pub fn new() -> Self {
        Self {
            next_seq_id: 0,
            events: Vec::new(),
            hasher: blake3::Hasher::new(),
            max_events: None,
            last_snapshot_state: BTreeMap::new(),
            snapshot_interval_ns: 1_000_000_000,
            last_periodic_snapshot_ns: 0,
        }
    }

    /// Caps stored `TraceEvent` entries while still hashing every dispatched event.
    pub fn with_max_events(mut self, max_events: usize) -> Self {
        self.max_events = Some(max_events);
        self
    }

    /// Overrides the periodic snapshot interval in virtual nanoseconds.
    pub fn with_snapshot_interval_ns(mut self, interval_ns: u64) -> Self {
        self.snapshot_interval_ns = interval_ns;
        self
    }

    /// Returns all retained [`TraceEvent`] records.
    pub fn events(&self) -> &[TraceEvent] {
        &self.events
    }

    /// Returns the total count of events observed (and hashed), including any dropped by `max_events`.
    pub fn total_events_hashed(&self) -> u64 {
        self.next_seq_id
    }

    /// Returns the lowercase hexadecimal rolling `Blake3` digest over all observed events.
    pub fn blake3_hash(&self) -> String {
        self.hasher.finalize().to_hex().to_string()
    }

    /// Appends one event, assigns its monotonic `seq_id`, and updates the rolling `Blake3` hash.
    pub fn record(&mut self, timestamp_ns: u64, kind: TraceEventKind) {
        let seq_id = self.next_seq_id;
        self.next_seq_id += 1;

        hash_trace_event(&mut self.hasher, seq_id, timestamp_ns, &kind);

        let within_cap = self
            .max_events
            .is_none_or(|cap| self.events.len() < cap);
        if within_cap {
            self.events.push(TraceEvent {
                seq_id,
                timestamp_ns,
                kind,
            });
        }
    }

    /// Records `NodeStateSnapshot` entries for any live node whose key state changed
    /// or when `snapshot_interval_ns` has elapsed since the previous periodic capture.
    pub fn maybe_record_snapshots(
        &mut self,
        timestamp_ns: u64,
        nodes: &[RaftNode],
        crashed: &BTreeSet<NodeId>,
    ) {
        let periodic_due = self.snapshot_interval_ns > 0
            && timestamp_ns.saturating_sub(self.last_periodic_snapshot_ns)
                >= self.snapshot_interval_ns;
        if periodic_due {
            self.last_periodic_snapshot_ns = timestamp_ns;
        }

        for node in nodes {
            if crashed.contains(&node.id) {
                continue;
            }
            let fp: SnapshotFingerprint = (
                RoleKey::from(node.role),
                node.current_term,
                node.voted_for,
                node.commit_index,
                node.last_applied,
                node.log.len(),
            );
            let changed = self.last_snapshot_state.get(&node.id) != Some(&fp);
            if changed || periodic_due {
                self.last_snapshot_state.insert(node.id, fp);
                let snapshot = node.snapshot();
                self.record(timestamp_ns, TraceEventKind::NodeStateSnapshot { snapshot });
            }
        }
    }

    /// Force-records snapshots for all live nodes (used immediately when an invariant fails).
    pub fn record_all_snapshots(
        &mut self,
        timestamp_ns: u64,
        nodes: &[RaftNode],
        crashed: &BTreeSet<NodeId>,
    ) {
        for node in nodes {
            if crashed.contains(&node.id) {
                continue;
            }
            let snapshot: NodeSnapshot = node.snapshot();
            self.record(timestamp_ns, TraceEventKind::NodeStateSnapshot { snapshot });
        }
    }

    /// Builds a contract-compliant [`TraceFile`] ready for JSON export and `viewer/index.html`.
    #[allow(clippy::too_many_arguments)]
    pub fn build_trace_file(
        &self,
        seed: u64,
        profile: &str,
        injected_bug: &str,
        node_count: usize,
        duration_ns: u64,
        shrunk: bool,
        violation: Option<ViolationReport>,
    ) -> TraceFile {
        TraceFile {
            metadata: TraceMetadata {
                seed,
                profile: profile.to_string(),
                injected_bug: injected_bug.to_string(),
                node_count,
                duration_ns,
                blake3_hash: self.blake3_hash(),
                shrunk,
            },
            violation,
            events: self.events.clone(),
        }
    }

    /// Serializes a [`TraceFile`] as pretty-printed JSON matching `specs/contracts.md`.
    pub fn to_json_pretty(trace: &TraceFile) -> Result<String, serde_json::Error> {
        serde_json::to_string_pretty(trace)
    }
}

impl SimObserver for TraceRecorder {
    fn on_rpc_sent(
        &mut self,
        timestamp_ns: u64,
        from: NodeId,
        to: NodeId,
        rpc: &RaftRpc,
        delivered_ns: Option<u64>,
        dropped: bool,
    ) {
        let (rpc_name, term, summary) = describe_rpc(rpc);
        self.record(
            timestamp_ns,
            TraceEventKind::RpcSent {
                from,
                to,
                rpc_name: rpc_name.to_string(),
                term,
                delivered_ns,
                dropped,
                summary,
            },
        );
    }

    fn on_node_crash(&mut self, timestamp_ns: u64, node: NodeId, crashed: bool) {
        if crashed {
            self.last_snapshot_state.remove(&node);
        }
        self.record(timestamp_ns, TraceEventKind::NodeCrash { node, crashed });
    }

    fn on_partition_change(&mut self, timestamp_ns: u64, blocked_links: &[(NodeId, NodeId)]) {
        self.record(
            timestamp_ns,
            TraceEventKind::PartitionChange {
                blocked_links: blocked_links.to_vec(),
            },
        );
    }

    fn on_client_op(
        &mut self,
        timestamp_ns: u64,
        op_id: u64,
        client_id: u64,
        phase: &str,
        target_node: NodeId,
        summary: &str,
    ) {
        self.record(
            timestamp_ns,
            TraceEventKind::ClientOp {
                op_id,
                client_id,
                phase: phase.to_string(),
                target_node,
                summary: summary.to_string(),
            },
        );
    }

    fn on_step_complete(
        &mut self,
        timestamp_ns: u64,
        nodes: &[RaftNode],
        crashed: &BTreeSet<NodeId>,
    ) -> Result<(), ViolationReport> {
        self.maybe_record_snapshots(timestamp_ns, nodes, crashed);
        Ok(())
    }
}

/// Combined [`SimObserver`] running [`WhiteBoxOracle`] checks and [`TraceRecorder`] after every step.
pub struct OracleObserver {
    pub oracle: WhiteBoxOracle,
    pub recorder: TraceRecorder,
}

impl Default for OracleObserver {
    fn default() -> Self {
        Self::new(TraceRecorder::new())
    }
}

impl OracleObserver {
    /// Wraps a configured [`TraceRecorder`] with a fresh [`WhiteBoxOracle`].
    pub fn new(recorder: TraceRecorder) -> Self {
        Self {
            oracle: WhiteBoxOracle::new(),
            recorder,
        }
    }
}

impl SimObserver for OracleObserver {
    fn on_rpc_sent(
        &mut self,
        timestamp_ns: u64,
        from: NodeId,
        to: NodeId,
        rpc: &RaftRpc,
        delivered_ns: Option<u64>,
        dropped: bool,
    ) {
        self.recorder
            .on_rpc_sent(timestamp_ns, from, to, rpc, delivered_ns, dropped);
    }

    fn on_node_crash(&mut self, timestamp_ns: u64, node: NodeId, crashed: bool) {
        self.oracle.invalidate_node(node);
        self.recorder.on_node_crash(timestamp_ns, node, crashed);
    }

    fn on_partition_change(&mut self, timestamp_ns: u64, blocked_links: &[(NodeId, NodeId)]) {
        self.recorder
            .on_partition_change(timestamp_ns, blocked_links);
    }

    fn on_client_op(
        &mut self,
        timestamp_ns: u64,
        op_id: u64,
        client_id: u64,
        phase: &str,
        target_node: NodeId,
        summary: &str,
    ) {
        self.recorder
            .on_client_op(timestamp_ns, op_id, client_id, phase, target_node, summary);
    }

    fn on_step_complete(
        &mut self,
        timestamp_ns: u64,
        nodes: &[RaftNode],
        crashed: &BTreeSet<NodeId>,
    ) -> Result<(), ViolationReport> {
        self.recorder
            .maybe_record_snapshots(timestamp_ns, nodes, crashed);
        if let Err(report) = self.oracle.check_step(timestamp_ns, nodes, crashed) {
            self.recorder
                .record_all_snapshots(timestamp_ns, nodes, crashed);
            return Err(report);
        }
        Ok(())
    }
}

/// Formats `(rpc_name, term, summary)` matching the `TraceEventKind::RpcSent` examples in `specs/contracts.md`.
pub fn describe_rpc(rpc: &RaftRpc) -> (&'static str, Term, String) {
    match rpc {
        RaftRpc::RequestVote {
            term,
            candidate_id,
            last_log_index,
            last_log_term,
        } => (
            "RequestVote",
            *term,
            format!("term={term} cand={candidate_id} last_idx={last_log_index} last_term={last_log_term}"),
        ),
        RaftRpc::RequestVoteReply { term, vote_granted } => (
            "RequestVoteReply",
            *term,
            format!("term={term} granted={vote_granted}"),
        ),
        RaftRpc::AppendEntries {
            term,
            prev_log_index,
            entries,
            leader_commit,
            read_round,
            ..
        } => (
            "AppendEntries",
            *term,
            format!(
                "term={term} prev={prev_log_index} n={} commit={leader_commit} rd={read_round}",
                entries.len()
            ),
        ),
        RaftRpc::AppendEntriesReply {
            term,
            success,
            match_index,
            read_round,
            ..
        } => (
            "AppendEntriesReply",
            *term,
            format!("term={term} ok={success} match={match_index} rd={read_round}"),
        ),
    }
}

fn hash_trace_event(hasher: &mut blake3::Hasher, seq_id: u64, timestamp_ns: u64, kind: &TraceEventKind) {
    hasher.update(&seq_id.to_le_bytes());
    hasher.update(&timestamp_ns.to_le_bytes());
    match kind {
        TraceEventKind::RpcSent {
            from,
            to,
            rpc_name,
            term,
            delivered_ns,
            dropped,
            summary,
        } => {
            hasher.update(&[1, u8::from(*dropped)]);
            hasher.update(&from.to_le_bytes());
            hasher.update(&to.to_le_bytes());
            hash_str(hasher, rpc_name);
            hasher.update(&term.to_le_bytes());
            hasher.update(&delivered_ns.unwrap_or(u64::MAX).to_le_bytes());
            hash_str(hasher, summary);
        }
        TraceEventKind::NodeCrash { node, crashed } => {
            hasher.update(&[2, u8::from(*crashed)]);
            hasher.update(&node.to_le_bytes());
        }
        TraceEventKind::PartitionChange { blocked_links } => {
            hasher.update(&[3]);
            hasher.update(&(blocked_links.len() as u64).to_le_bytes());
            for (a, b) in blocked_links {
                hasher.update(&a.to_le_bytes());
                hasher.update(&b.to_le_bytes());
            }
        }
        TraceEventKind::ClientOp {
            op_id,
            client_id,
            phase,
            target_node,
            summary,
        } => {
            hasher.update(&[4]);
            hasher.update(&op_id.to_le_bytes());
            hasher.update(&client_id.to_le_bytes());
            hash_str(hasher, phase);
            hasher.update(&target_node.to_le_bytes());
            hash_str(hasher, summary);
        }
        TraceEventKind::NodeStateSnapshot { snapshot } => {
            let role_byte: u8 = match snapshot.role {
                Role::Follower => 0,
                Role::Candidate => 1,
                Role::Leader => 2,
            };
            hasher.update(&[5, role_byte]);
            hasher.update(&snapshot.id.to_le_bytes());
            hasher.update(&snapshot.current_term.to_le_bytes());
            hasher.update(&snapshot.voted_for.unwrap_or(u32::MAX).to_le_bytes());
            hasher.update(&snapshot.commit_index.to_le_bytes());
            hasher.update(&snapshot.last_applied.to_le_bytes());
            hasher.update(&(snapshot.log_len as u64).to_le_bytes());
            hasher.update(&(snapshot.kv.len() as u64).to_le_bytes());
            for (k, v) in &snapshot.kv {
                hash_str(hasher, k);
                hash_str(hasher, v);
            }
        }
    }
}

fn hash_str(hasher: &mut blake3::Hasher, s: &str) {
    hasher.update(&(s.len() as u64).to_le_bytes());
    hasher.update(s.as_bytes());
}

#[cfg(test)]
mod tests {
    use super::*;
    use raft_core::BugConfig;
    use sim_kernel::{run_simulation_with_observer, ChaosProfile, SimConfig};

    #[test]
    fn trace_recorder_emits_contract_json_and_deterministic_blake3() {
        let build = |dropped: bool| {
            let mut rec = TraceRecorder::new();
            rec.record(
                150_000_000,
                TraceEventKind::RpcSent {
                    from: 0,
                    to: 1,
                    rpc_name: "RequestVote".into(),
                    term: 2,
                    delivered_ns: if dropped { None } else { Some(162_000_000) },
                    dropped,
                    summary: "term=2 last_idx=4".into(),
                },
            );
            rec.record(
                200_000_000,
                TraceEventKind::NodeCrash {
                    node: 0,
                    crashed: true,
                },
            );
            rec.record(
                250_000_000,
                TraceEventKind::PartitionChange {
                    blocked_links: vec![(0, 1), (1, 0), (0, 2)],
                },
            );
            rec.record(
                260_000_000,
                TraceEventKind::ClientOp {
                    op_id: 12,
                    client_id: 100,
                    phase: "Invoke".into(),
                    target_node: 1,
                    summary: "Put(k0=v2)".into(),
                },
            );
            rec
        };

        let rec_a = build(false);
        let rec_b = build(false);
        let rec_dropped = build(true);

        assert_eq!(rec_a.blake3_hash(), rec_b.blake3_hash());
        assert_ne!(rec_a.blake3_hash(), rec_dropped.blake3_hash());

        let file = rec_a.build_trace_file(
            42,
            "apocalypse",
            "none",
            5,
            300_000_000,
            false,
            None,
        );
        let json = TraceRecorder::to_json_pretty(&file).unwrap();
        let parsed: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed["metadata"]["seed"], 42);
        assert_eq!(parsed["violation"], serde_json::Value::Null);
        assert_eq!(parsed["events"][0]["kind"]["type"], "RpcSent");
        assert_eq!(parsed["events"][1]["kind"]["type"], "NodeCrash");
        assert_eq!(parsed["events"][2]["kind"]["type"], "PartitionChange");
        assert_eq!(parsed["events"][3]["kind"]["type"], "ClientOp");
    }

    #[test]
    fn oracle_observer_passes_clean_apocalypse_and_matches_dual_replay_hash() {
        let cfg = SimConfig::new(42, ChaosProfile::Apocalypse, BugConfig::default());

        let mut obs_a = OracleObserver::new(TraceRecorder::new().with_max_events(500));
        let out_a = run_simulation_with_observer(&cfg, &mut obs_a);

        let mut obs_b = OracleObserver::new(TraceRecorder::new().with_max_events(500));
        let out_b = run_simulation_with_observer(&cfg, &mut obs_b);

        assert!(out_a.violation.is_none(), "unexpected violation: {:?}", out_a.violation);
        assert!(out_a.liveness_error.is_none(), "unexpected liveness error: {:?}", out_a.liveness_error);
        assert_eq!(out_a.blake3_hash, out_b.blake3_hash);
        assert_eq!(obs_a.recorder.blake3_hash(), obs_b.recorder.blake3_hash());
        assert_eq!(obs_a.recorder.events().len(), 500);
        assert!(obs_a.recorder.total_events_hashed() > 500);
    }

    #[test]
    fn oracle_observer_catches_unordered_commit_bug_during_simulation() {
        let cfg = SimConfig::new(
            42,
            ChaosProfile::PartitionStorm,
            BugConfig::from_cli_name("unordered-commit").unwrap(),
        );
        let mut obs = OracleObserver::new(TraceRecorder::new());
        let out = run_simulation_with_observer(&cfg, &mut obs);
        let violation = out
            .violation
            .expect("unordered-commit must trigger a white-box safety violation");
        assert!(
            matches!(
                violation.oracle.as_str(),
                "StateMachineSafety" | "LogMatching" | "LeaderAppendOnly" | "ElectionSafety"
            ),
            "unexpected oracle name: {}",
            violation.oracle
        );
    }
}
