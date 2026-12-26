//! Trace recorder, rolling Blake3 event hasher, `TraceFile` JSON builder, and `OracleObserver`.

use crate::linearizability::{CheckCoverage, InvalidHistoryError, KeyCheckSummary, PartitionCheckOutcome};
use crate::raft_invariants::WhiteBoxOracle;
use raft_core::{
    LogIndex, NodeId, NodeSnapshot, RaftNode, RaftRpc, Role, Term, TraceEvent, TraceEventKind,
    TraceFile, TraceMetadata, ViolationReport,
};
use serde::{Deserialize, Serialize};
use sim_kernel::SimObserver;
use std::collections::{BTreeMap, BTreeSet};

/// Explicit schema version for [`VerdictV1`] JSON exports (`specs/backend_versions.md`).
pub const VERDICT_VERSION: u32 = 1;

/// Execution mode carried on [`VerdictV1`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerdictMode {
    Ci,
    Diagnostic,
}

/// Top-level outcome values defined by Verdict version 1 (`specs/backend_versions.md`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VerdictOutcome {
    Verified,
    Violation,
    ExpectationUnmet,
    InvalidInput,
    Inconclusive,
    InfrastructureFailure,
    Interrupted,
}

/// Per-check entry preserved inside [`VerdictV1::checks`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerdictCheckV1 {
    pub scope: String,
    pub key: Option<String>,
    pub outcome: String,
    pub reason: String,
    pub coverage: CheckCoverage,
    pub witness_refs: Vec<String>,
}

/// Versioned verdict object (`verdict_version: 1`) preserving coverage and per-key checks.
///
/// External readers MUST decode through [`VerdictV1::from_json_str`] so `verdict_version == 1`
/// and required nullable fields are enforced without silent downgrading.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerdictV1 {
    pub verdict_version: u32,
    pub mode: VerdictMode,
    pub outcome: VerdictOutcome,
    pub reason: String,
    pub coverage: CheckCoverage,
    pub inconclusive_keys: Vec<String>,
    pub violation: Option<ViolationReport>,
    pub invalid_input: Option<InvalidHistoryError>,
    pub checks: Vec<VerdictCheckV1>,
}

impl VerdictV1 {
    /// Converts per-key linearizability summaries into [`VerdictCheckV1`] entries.
    ///
    /// Attaches `witness_refs` strictly to the check matching `violation.message`
    /// (`Key '<key>': ...`); if `violation` does not match any linearizability summary,
    /// appends a `raft_safety` check carrying the witness reference.
    pub fn checks_from_key_summaries(
        summaries: &[KeyCheckSummary],
        violation: Option<&ViolationReport>,
    ) -> Vec<VerdictCheckV1> {
        let mut attached_witness = false;
        let mut checks: Vec<VerdictCheckV1> = summaries
            .iter()
            .map(|summary| match &summary.outcome {
                PartitionCheckOutcome::Verified => VerdictCheckV1 {
                    scope: format!("linearizability:{}", summary.key),
                    key: Some(summary.key.clone()),
                    outcome: "verified".to_string(),
                    reason: "partition_linearizable".to_string(),
                    coverage: summary.coverage,
                    witness_refs: Vec::new(),
                },
                PartitionCheckOutcome::Violation { message } => {
                    let key_prefix = format!("Key '{}':", summary.key);
                    let witness_refs = match violation {
                        Some(report)
                            if !attached_witness
                                && report.oracle == "Linearizability"
                                && report.message.starts_with(&key_prefix) =>
                        {
                            attached_witness = true;
                            vec![format!(
                                "violation:{}:{}",
                                report.oracle, report.timestamp_ns
                            )]
                        }
                        _ => Vec::new(),
                    };
                    VerdictCheckV1 {
                        scope: format!("linearizability:{}", summary.key),
                        key: Some(summary.key.clone()),
                        outcome: "violation".to_string(),
                        reason: message.clone(),
                        coverage: summary.coverage,
                        witness_refs,
                    }
                }
                PartitionCheckOutcome::Inconclusive { message } => VerdictCheckV1 {
                    scope: format!("linearizability:{}", summary.key),
                    key: Some(summary.key.clone()),
                    outcome: "inconclusive".to_string(),
                    reason: message.clone(),
                    coverage: summary.coverage,
                    witness_refs: Vec::new(),
                },
            })
            .collect();

        if let Some(report) = violation {
            if !attached_witness {
                checks.push(VerdictCheckV1 {
                    scope: "raft_safety".to_string(),
                    key: None,
                    outcome: "violation".to_string(),
                    reason: report.message.clone(),
                    coverage: CheckCoverage::Complete,
                    witness_refs: vec![format!("violation:{}:{}", report.oracle, report.timestamp_ns)],
                });
            }
        }
        checks
    }

    /// Parses and validates a versioned [`VerdictV1`] JSON document.
    ///
    /// Rejects missing, malformed, or unsupported `verdict_version` values and omitted nullable
    /// fields without downgrading.
    pub fn from_json_str(raw: &str) -> Result<Self, String> {
        let value: serde_json::Value =
            serde_json::from_str(raw).map_err(|err| format!("Invalid verdict JSON: {err}"))?;
        validate_verdict_object(&value)?;
        serde_json::from_value(value).map_err(|err| format!("Invalid VerdictV1 payload: {err}"))
    }

    /// Serializes this verdict as compact JSON.
    pub fn to_json_string(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(self)
    }

    /// Serializes this verdict as pretty-printed JSON.
    pub fn to_json_pretty(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string_pretty(self)
    }
}

/// Companion export bundling a [`VerdictV1`] with an optional legacy [`TraceFile`].
///
/// Legacy `TraceFile` readers continue consuming `--export-trace` / `TraceFile` directly without
/// schema changes, while version-aware consumers MUST decode through
/// [`TraceVerdictExportV1::from_json_str`] to validate `verdict.verdict_version` and nullable keys.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceVerdictExportV1 {
    pub verdict: VerdictV1,
    pub trace: Option<TraceFile>,
}

impl TraceVerdictExportV1 {
    /// Parses and validates a [`TraceVerdictExportV1`] JSON document, checking `verdict.verdict_version`.
    pub fn from_json_str(raw: &str) -> Result<Self, String> {
        let value: serde_json::Value = serde_json::from_str(raw)
            .map_err(|err| format!("Invalid verdict export JSON: {err}"))?;
        let obj = value
            .as_object()
            .ok_or_else(|| "Expected JSON object for TraceVerdictExportV1".to_string())?;
        let verdict_val = obj
            .get("verdict")
            .ok_or_else(|| "Missing required field 'verdict'".to_string())?;
        if !obj.contains_key("trace") {
            return Err("Missing required field 'trace'".to_string());
        }
        validate_verdict_object(verdict_val)?;
        serde_json::from_value(value)
            .map_err(|err| format!("Invalid TraceVerdictExportV1 payload: {err}"))
    }

    /// Serializes this export envelope as compact JSON.
    pub fn to_json_string(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(self)
    }

    /// Serializes this export envelope as pretty-printed JSON.
    pub fn to_json_pretty(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string_pretty(self)
    }
}

fn validate_verdict_object(value: &serde_json::Value) -> Result<(), String> {
    let obj = value
        .as_object()
        .ok_or_else(|| "Expected JSON object for VerdictV1".to_string())?;
    let version = obj
        .get("verdict_version")
        .ok_or_else(|| "Missing required field 'verdict_version'".to_string())?;
    let Some(num) = version.as_u64() else {
        return Err(format!(
            "Unsupported or malformed verdict_version: {version} (expected integer {VERDICT_VERSION})"
        ));
    };
    if num != u64::from(VERDICT_VERSION) {
        return Err(format!(
            "Unsupported verdict_version: {num} (expected {VERDICT_VERSION})"
        ));
    }
    for field in ["violation", "invalid_input"] {
        if !obj.contains_key(field) {
            return Err(format!("Missing required nullable field '{field}'"));
        }
    }
    if let Some(checks) = obj.get("checks").and_then(|c| c.as_array()) {
        for (idx, check) in checks.iter().enumerate() {
            let check_obj = check
                .as_object()
                .ok_or_else(|| format!("Expected JSON object for checks[{idx}]"))?;
            if !check_obj.contains_key("key") {
                return Err(format!("Missing required nullable field 'checks[{idx}].key'"));
            }
        }
    }
    Ok(())
}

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

    #[test]
    fn verdict_v1_and_trace_export_validate_version_and_preserve_legacy_trace() {
        let rec = TraceRecorder::new();
        let trace = rec.build_trace_file(7, "clean", "none", 5, 1_000, false, None);
        let verdict = VerdictV1 {
            verdict_version: VERDICT_VERSION,
            mode: VerdictMode::Diagnostic,
            outcome: VerdictOutcome::Violation,
            reason: "linearizability_violation".to_string(),
            coverage: CheckCoverage::Partial,
            inconclusive_keys: vec!["k1".to_string()],
            violation: Some(ViolationReport {
                timestamp_ns: 500,
                oracle: "Linearizability".to_string(),
                message: "Key 'k0': stale read".to_string(),
            }),
            invalid_input: None,
            checks: VerdictV1::checks_from_key_summaries(
                &[
                    KeyCheckSummary {
                        key: "k0".to_string(),
                        outcome: PartitionCheckOutcome::Violation {
                            message: "Key 'k0': stale read".to_string(),
                        },
                        coverage: CheckCoverage::Complete,
                    },
                    KeyCheckSummary {
                        key: "k1".to_string(),
                        outcome: PartitionCheckOutcome::Inconclusive {
                            message: "budget exhausted".to_string(),
                        },
                        coverage: CheckCoverage::Unknown,
                    },
                ],
                Some(&ViolationReport {
                    timestamp_ns: 500,
                    oracle: "Linearizability".to_string(),
                    message: "Key 'k0': stale read".to_string(),
                }),
            ),
        };
        let export = TraceVerdictExportV1 {
            verdict: verdict.clone(),
            trace: Some(trace.clone()),
        };
        let json = export.to_json_pretty().unwrap();
        let decoded = TraceVerdictExportV1::from_json_str(&json).unwrap();
        assert_eq!(decoded, export);
        assert_eq!(decoded.verdict.verdict_version, 1);
        assert_eq!(decoded.verdict.coverage, CheckCoverage::Partial);
        assert_eq!(decoded.verdict.inconclusive_keys, vec!["k1"]);
        assert_eq!(decoded.verdict.checks[0].witness_refs, vec!["violation:Linearizability:500"]);

        // Legacy TraceFile JSON stays decodable without verdict_version.
        let legacy_json = TraceRecorder::to_json_pretty(&trace).unwrap();
        let legacy_val: serde_json::Value = serde_json::from_str(&legacy_json).unwrap();
        assert!(legacy_val.get("verdict_version").is_none());
        let legacy_decoded: TraceFile = serde_json::from_str(&legacy_json).unwrap();
        assert_eq!(legacy_decoded, trace);

        // Missing, malformed, and unsupported verdict_version must be rejected.
        let v_json = verdict.to_json_string().unwrap();
        let mut obj: serde_json::Value = serde_json::from_str(&v_json).unwrap();
        obj.as_object_mut().unwrap().remove("verdict_version");
        assert!(VerdictV1::from_json_str(&obj.to_string())
            .unwrap_err()
            .contains("verdict_version"));
        for bad in [
            serde_json::json!(2),
            serde_json::json!(0),
            serde_json::json!("1"),
            serde_json::json!(1.5),
            serde_json::json!(null),
        ] {
            let mut bad_obj: serde_json::Value = serde_json::from_str(&v_json).unwrap();
            bad_obj["verdict_version"] = bad;
            assert!(
                VerdictV1::from_json_str(&bad_obj.to_string()).is_err(),
                "expected rejection for verdict_version={bad_obj}"
            );
        }
        assert!(TraceVerdictExportV1::from_json_str(&legacy_json).is_err());
        let mut bad_export: serde_json::Value = serde_json::from_str(&json).unwrap();
        bad_export["verdict"]["verdict_version"] = serde_json::json!(2);
        assert!(TraceVerdictExportV1::from_json_str(&bad_export.to_string())
            .unwrap_err()
            .contains("verdict_version"));
        assert!(TraceVerdictExportV1::from_json_str("[]")
            .unwrap_err()
            .contains("Expected JSON object"));
        let mut omitted_trace: serde_json::Value = serde_json::from_str(&json).unwrap();
        omitted_trace.as_object_mut().unwrap().remove("trace");
        assert!(TraceVerdictExportV1::from_json_str(&omitted_trace.to_string())
            .unwrap_err()
            .contains("trace"));
        let mut omitted_viol: serde_json::Value = serde_json::from_str(&v_json).unwrap();
        omitted_viol.as_object_mut().unwrap().remove("violation");
        assert!(VerdictV1::from_json_str(&omitted_viol.to_string())
            .unwrap_err()
            .contains("violation"));

        // Witness attaches to the matching key rather than blindly picking the first Violation entry.
        let report_k1 = ViolationReport {
            timestamp_ns: 777,
            oracle: "Linearizability".to_string(),
            message: "Key 'k1': stale read".to_string(),
        };
        let matched = VerdictV1::checks_from_key_summaries(
            &[
                KeyCheckSummary {
                    key: "k0".to_string(),
                    outcome: PartitionCheckOutcome::Violation {
                        message: "Key 'k0': other".to_string(),
                    },
                    coverage: CheckCoverage::Complete,
                },
                KeyCheckSummary {
                    key: "k1".to_string(),
                    outcome: PartitionCheckOutcome::Violation {
                        message: "Key 'k1': stale read".to_string(),
                    },
                    coverage: CheckCoverage::Complete,
                },
            ],
            Some(&report_k1),
        );
        assert!(matched[0].witness_refs.is_empty());
        assert_eq!(matched[1].witness_refs, vec!["violation:Linearizability:777"]);

        // If report doesn't match any linearizability summary, append a raft_safety check carrying it.
        let safety = ViolationReport {
            timestamp_ns: 999,
            oracle: "StateMachineSafety".to_string(),
            message: "diverged".to_string(),
        };
        let appended = VerdictV1::checks_from_key_summaries(
            &[KeyCheckSummary {
                key: "k0".to_string(),
                outcome: PartitionCheckOutcome::Verified,
                coverage: CheckCoverage::Complete,
            }],
            Some(&safety),
        );
        assert_eq!(appended.len(), 2);
        assert_eq!(appended[1].scope, "raft_safety");
        assert_eq!(
            appended[1].witness_refs,
            vec!["violation:StateMachineSafety:999"]
        );
    }
}
