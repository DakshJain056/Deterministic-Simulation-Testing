//! Continuous white-box Raft safety invariants run after every simulation step.

use raft_core::{KvCommand, LogEntry, LogIndex, NodeId, RaftNode, Role, Term, ViolationReport};
use std::collections::{BTreeMap, BTreeSet};

/// Lightweight read-only view of a live Raft node used by [`WhiteBoxOracle`].
///
/// Decouples invariant checks from full [`RaftNode`] construction so unit tests can
/// feed synthetic states directly.
#[derive(Debug, Clone, Copy)]
pub struct NodeView<'a> {
    pub id: NodeId,
    pub role: Role,
    pub current_term: Term,
    pub last_applied: LogIndex,
    /// 1-based real log entries where `log[0].index == 1`.
    pub log: &'a [LogEntry],
}

impl<'a> NodeView<'a> {
    /// Builds a [`NodeView`] borrowing directly from a live [`RaftNode`].
    pub fn from_raft_node(node: &'a RaftNode) -> Self {
        Self {
            id: node.id,
            role: node.role,
            current_term: node.current_term,
            last_applied: node.last_applied,
            log: node.log.as_slice(),
        }
    }

    fn entry_at(&self, index: LogIndex) -> Option<&'a LogEntry> {
        if index == 0 {
            return None;
        }
        let pos = usize::try_from(index - 1).ok()?;
        self.log.get(pos)
    }
}

/// Stateful white-box Raft safety oracle tracking cluster history across crashes and restarts.
#[derive(Debug, Clone, Default)]
pub struct WhiteBoxOracle {
    /// Maps each election term to the unique node observed as Leader in that term.
    pub term_leaders: BTreeMap<Term, NodeId>,
    /// Tracks the longest prefix observed while `(term, leader_id)` held `Role::Leader`.
    pub leader_logs: BTreeMap<(Term, NodeId), Vec<LogEntry>>,
    /// Global record of the first command observed applied at each 1-based `LogIndex`.
    pub applied_entries: BTreeMap<LogIndex, KvCommand>,
    /// High-water mark already validated per node to avoid re-scanning unchanged prefixes.
    checked_applied: BTreeMap<NodeId, LogIndex>,
    /// Last `RaftLog::version()` verified per live node during `check_step`.
    last_log_versions: BTreeMap<NodeId, u64>,
    /// Last `RaftLog::version()` verified per `(term, leader_id)` during `check_step`.
    last_leader_versions: BTreeMap<(Term, NodeId), u64>,
}

impl WhiteBoxOracle {
    /// Creates an empty white-box oracle with no recorded history.
    pub fn new() -> Self {
        Self::default()
    }

    /// Invalidates cached log-version checks for `node_id` (call on crash or restart).
    pub fn invalidate_node(&mut self, node_id: NodeId) {
        self.last_log_versions.remove(&node_id);
        self.last_leader_versions.retain(|&(_, id), _| id != node_id);
    }

    /// Runs all 4 white-box Raft invariants over all non-crashed nodes in `nodes`.
    ///
    /// Uses `RaftLog::version()` to skip redundant `LeaderAppendOnly` and `LogMatching`
    /// scans when a node's log has not mutated since the previous step.
    pub fn check_step(
        &mut self,
        timestamp_ns: u64,
        nodes: &[RaftNode],
        crashed: &BTreeSet<NodeId>,
    ) -> Result<(), ViolationReport> {
        let mut live = Vec::with_capacity(nodes.len());
        let mut versions = Vec::with_capacity(nodes.len());
        let mut changed_ids = BTreeSet::new();

        for node in nodes {
            if crashed.contains(&node.id) {
                self.invalidate_node(node.id);
                continue;
            }
            let ver = node.log.version();
            if self.last_log_versions.get(&node.id) != Some(&ver) {
                changed_ids.insert(node.id);
            }
            live.push(NodeView::from_raft_node(node));
            versions.push((node.id, ver));
        }

        self.check_election_safety(timestamp_ns, &live)?;

        for (view, &(_, ver)) in live.iter().zip(versions.iter()) {
            if view.role != Role::Leader {
                continue;
            }
            let key = (view.current_term, view.id);
            if self.last_leader_versions.get(&key) == Some(&ver) {
                continue;
            }
            self.check_leader_append_only(timestamp_ns, std::slice::from_ref(view))?;
            self.last_leader_versions.insert(key, ver);
        }

        if !changed_ids.is_empty() {
            for i in 0..live.len() {
                let a = &live[i];
                for b in &live[i + 1..] {
                    if !changed_ids.contains(&a.id) && !changed_ids.contains(&b.id) {
                        continue;
                    }
                    self.check_log_matching_pair(timestamp_ns, a, b)?;
                }
            }
            for (id, ver) in versions {
                self.last_log_versions.insert(id, ver);
            }
        }

        self.check_state_machine_safety(timestamp_ns, &live)?;
        Ok(())
    }

    /// Runs all 4 white-box Raft invariants over a slice of live [`NodeView`]s.
    pub fn check_views(
        &mut self,
        timestamp_ns: u64,
        live_nodes: &[NodeView<'_>],
    ) -> Result<(), ViolationReport> {
        self.check_election_safety(timestamp_ns, live_nodes)?;
        self.check_leader_append_only(timestamp_ns, live_nodes)?;
        self.check_log_matching(timestamp_ns, live_nodes)?;
        self.check_state_machine_safety(timestamp_ns, live_nodes)?;
        Ok(())
    }

    /// **ElectionSafety:** at most one distinct `NodeId` may hold `Role::Leader` in any `Term`.
    pub fn check_election_safety(
        &mut self,
        timestamp_ns: u64,
        live_nodes: &[NodeView<'_>],
    ) -> Result<(), ViolationReport> {
        for view in live_nodes {
            if view.role != Role::Leader {
                continue;
            }
            if let Some(&prev_leader) = self.term_leaders.get(&view.current_term) {
                if prev_leader != view.id {
                    return Err(ViolationReport {
                        timestamp_ns,
                        oracle: "ElectionSafety".into(),
                        message: format!(
                            "Multiple leaders in term {}: node {} and node {}",
                            view.current_term, prev_leader, view.id
                        ),
                    });
                }
            } else {
                self.term_leaders.insert(view.current_term, view.id);
            }
        }
        Ok(())
    }

    /// **LeaderAppendOnly:** a leader never overwrites or shortens entries in its own log during its term.
    pub fn check_leader_append_only(
        &mut self,
        timestamp_ns: u64,
        live_nodes: &[NodeView<'_>],
    ) -> Result<(), ViolationReport> {
        for view in live_nodes {
            if view.role != Role::Leader {
                continue;
            }
            let key = (view.current_term, view.id);
            if let Some(prev) = self.leader_logs.get_mut(&key) {
                if view.log.len() < prev.len() {
                    return Err(ViolationReport {
                        timestamp_ns,
                        oracle: "LeaderAppendOnly".into(),
                        message: format!(
                            "Leader {} in term {} shortened its log from {} to {} entries",
                            view.id,
                            view.current_term,
                            prev.len(),
                            view.log.len()
                        ),
                    });
                }
                for (pos, old_entry) in prev.iter().enumerate() {
                    let cur_entry = &view.log[pos];
                    if cur_entry != old_entry {
                        return Err(ViolationReport {
                            timestamp_ns,
                            oracle: "LeaderAppendOnly".into(),
                            message: format!(
                                "Leader {} in term {} overwrote log index {} (was term={} {:?}, now term={} {:?})",
                                view.id,
                                view.current_term,
                                old_entry.index,
                                old_entry.term,
                                old_entry.cmd,
                                cur_entry.term,
                                cur_entry.cmd
                            ),
                        });
                    }
                }
                if view.log.len() > prev.len() {
                    prev.extend_from_slice(&view.log[prev.len()..]);
                }
            } else {
                self.leader_logs.insert(key, view.log.to_vec());
            }
        }
        Ok(())
    }

    /// **LogMatching:** if two live logs contain an entry with the same index and term,
    /// their entire prefixes `1..=index` must be identical.
    pub fn check_log_matching(
        &self,
        timestamp_ns: u64,
        live_nodes: &[NodeView<'_>],
    ) -> Result<(), ViolationReport> {
        for i in 0..live_nodes.len() {
            let a = &live_nodes[i];
            for b in &live_nodes[i + 1..] {
                self.check_log_matching_pair(timestamp_ns, a, b)?;
            }
        }
        Ok(())
    }

    fn check_log_matching_pair(
        &self,
        timestamp_ns: u64,
        a: &NodeView<'_>,
        b: &NodeView<'_>,
    ) -> Result<(), ViolationReport> {
        let shared_len = a.log.len().min(b.log.len());
        let mut first_mismatch: Option<usize> = None;
        for pos in 0..shared_len {
            if a.log[pos] != b.log[pos] {
                first_mismatch = Some(pos);
                break;
            }
        }
        let Some(mismatch_pos) = first_mismatch else {
            return Ok(());
        };
        // Raft Log Matching: if two logs share `(index, term)` at `pos`, all entries `..=pos`
        // (including `pos` itself) must be identical.
        for pos in mismatch_pos..shared_len {
            if a.log[pos].index == b.log[pos].index && a.log[pos].term == b.log[pos].term {
                let matching_idx = a.log[pos].index;
                let mismatch_idx = a.log[mismatch_pos].index;
                let message = if pos == mismatch_pos {
                    format!(
                        "Nodes {} and {} share term {} at index {} with conflicting entries (req={} client={} {:?} vs req={} client={} {:?})",
                        a.id,
                        b.id,
                        a.log[pos].term,
                        matching_idx,
                        a.log[pos].req_id,
                        a.log[pos].client_id,
                        a.log[pos].cmd,
                        b.log[pos].req_id,
                        b.log[pos].client_id,
                        b.log[pos].cmd
                    )
                } else {
                    format!(
                        "Nodes {} and {} share term {} at index {} but diverge at index {} (term={} req={} client={} {:?} vs term={} req={} client={} {:?})",
                        a.id,
                        b.id,
                        a.log[pos].term,
                        matching_idx,
                        mismatch_idx,
                        a.log[mismatch_pos].term,
                        a.log[mismatch_pos].req_id,
                        a.log[mismatch_pos].client_id,
                        a.log[mismatch_pos].cmd,
                        b.log[mismatch_pos].term,
                        b.log[mismatch_pos].req_id,
                        b.log[mismatch_pos].client_id,
                        b.log[mismatch_pos].cmd
                    )
                };
                return Err(ViolationReport {
                    timestamp_ns,
                    oracle: "LogMatching".into(),
                    message,
                });
            }
        }
        Ok(())
    }

    /// **StateMachineSafety:** no two nodes may apply different commands at the same `LogIndex`,
    /// and a node must not advance `last_applied` past its own log length.
    pub fn check_state_machine_safety(
        &mut self,
        timestamp_ns: u64,
        live_nodes: &[NodeView<'_>],
    ) -> Result<(), ViolationReport> {
        for view in live_nodes {
            if view.last_applied > view.log.len() as LogIndex {
                return Err(ViolationReport {
                    timestamp_ns,
                    oracle: "StateMachineSafety".into(),
                    message: format!(
                        "Node {} advanced last_applied to {} beyond its log length {} (out-of-order apply)",
                        view.id,
                        view.last_applied,
                        view.log.len()
                    ),
                });
            }

            let prev_checked = self.checked_applied.get(&view.id).copied().unwrap_or(0);
            // If the node restarted, last_applied reset to 0, so re-verify from index 1.
            let start_idx = if view.last_applied < prev_checked {
                1
            } else {
                prev_checked + 1
            };

            for idx in start_idx..=view.last_applied {
                if let Some(entry) = view.entry_at(idx) {
                    self.record_applied(timestamp_ns, view.id, idx, &entry.cmd)?;
                }
            }
            self.checked_applied.insert(view.id, view.last_applied);
        }
        Ok(())
    }

    /// Records that `node_id` applied `cmd` at `index`, failing if another command was already recorded there.
    pub fn record_applied(
        &mut self,
        timestamp_ns: u64,
        node_id: NodeId,
        index: LogIndex,
        cmd: &KvCommand,
    ) -> Result<(), ViolationReport> {
        if let Some(existing) = self.applied_entries.get(&index) {
            if existing != cmd {
                return Err(ViolationReport {
                    timestamp_ns,
                    oracle: "StateMachineSafety".into(),
                    message: format!(
                        "Node {} applied {:?} at index {} while {:?} was previously applied at index {}",
                        node_id, cmd, index, existing, index
                    ),
                });
            }
        } else {
            self.applied_entries.insert(index, cmd.clone());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(index: LogIndex, term: Term, key: &str, value: &str) -> LogEntry {
        LogEntry {
            index,
            term,
            req_id: index,
            client_id: 1,
            cmd: KvCommand::Put {
                key: key.into(),
                value: value.into(),
            },
        }
    }

    #[test]
    fn clean_cluster_views_pass_all_four_invariants() {
        let mut oracle = WhiteBoxOracle::new();
        let log = vec![entry(1, 1, "k0", "v1"), entry(2, 2, "k1", "v2")];
        let views = vec![
            NodeView {
                id: 0,
                role: Role::Leader,
                current_term: 2,
                last_applied: 2,
                log: &log,
            },
            NodeView {
                id: 1,
                role: Role::Follower,
                current_term: 2,
                last_applied: 2,
                log: &log,
            },
            NodeView {
                id: 2,
                role: Role::Follower,
                current_term: 2,
                last_applied: 1,
                log: &log[..1],
            },
        ];
        assert!(oracle.check_views(100, &views).is_ok());

        let extended = vec![
            entry(1, 1, "k0", "v1"),
            entry(2, 2, "k1", "v2"),
            entry(3, 2, "k0", "v3"),
        ];
        let step2 = vec![NodeView {
            id: 0,
            role: Role::Leader,
            current_term: 2,
            last_applied: 3,
            log: &extended,
        }];
        assert!(oracle.check_views(200, &step2).is_ok());
    }

    #[test]
    fn election_safety_catches_two_leaders_in_same_term_across_steps() {
        let mut oracle = WhiteBoxOracle::new();
        let empty: [LogEntry; 0] = [];

        let step1 = [NodeView {
            id: 0,
            role: Role::Leader,
            current_term: 3,
            last_applied: 0,
            log: &empty,
        }];
        assert!(oracle.check_views(10, &step1).is_ok());

        let step2 = [NodeView {
            id: 2,
            role: Role::Leader,
            current_term: 3,
            last_applied: 0,
            log: &empty,
        }];
        let err = oracle.check_views(20, &step2).unwrap_err();
        assert_eq!(err.oracle, "ElectionSafety");
        assert_eq!(err.timestamp_ns, 20);
        assert!(err.message.contains("term 3"));
    }

    #[test]
    fn leader_append_only_catches_truncation_and_overwrite() {
        let mut oracle = WhiteBoxOracle::new();
        let initial = vec![entry(1, 1, "k0", "v1"), entry(2, 1, "k0", "v2")];
        let ok_view = [NodeView {
            id: 1,
            role: Role::Leader,
            current_term: 1,
            last_applied: 0,
            log: &initial,
        }];
        assert!(oracle.check_views(10, &ok_view).is_ok());

        // Truncated log while still leader in term 1.
        let truncated = [NodeView {
            id: 1,
            role: Role::Leader,
            current_term: 1,
            last_applied: 0,
            log: &initial[..1],
        }];
        let err = oracle.check_views(20, &truncated).unwrap_err();
        assert_eq!(err.oracle, "LeaderAppendOnly");

        // Overwritten entry at index 2 while still leader in term 1.
        let overwritten_log = vec![entry(1, 1, "k0", "v1"), entry(2, 1, "k0", "evil")];
        let overwritten = [NodeView {
            id: 1,
            role: Role::Leader,
            current_term: 1,
            last_applied: 0,
            log: &overwritten_log,
        }];
        let err2 = oracle.check_views(30, &overwritten).unwrap_err();
        assert_eq!(err2.oracle, "LeaderAppendOnly");
    }

    #[test]
    fn log_matching_catches_divergent_prefix_under_shared_term() {
        let mut oracle = WhiteBoxOracle::new();
        // Divergent terms at index 1 (1 vs 2) would be a legal fork alone,
        // so sharing term 3 at index 2 is what violates Log Matching.
        let log_a = vec![entry(1, 1, "k0", "v1"), entry(2, 3, "k0", "v2")];
        let log_b = vec![entry(1, 2, "k0", "DIFFERENT"), entry(2, 3, "k0", "v2")];
        let views = [
            NodeView {
                id: 0,
                role: Role::Follower,
                current_term: 2,
                last_applied: 0,
                log: &log_a,
            },
            NodeView {
                id: 3,
                role: Role::Follower,
                current_term: 2,
                last_applied: 0,
                log: &log_b,
            },
        ];
        let err = oracle.check_views(50, &views).unwrap_err();
        assert_eq!(err.oracle, "LogMatching");
        assert!(err.message.contains("index 2"));
        assert!(err.message.contains("index 1"));
    }

    #[test]
    fn state_machine_safety_catches_conflicting_apply_and_gap_apply() {
        let mut oracle = WhiteBoxOracle::new();
        let cmd1 = KvCommand::Put {
            key: "k0".into(),
            value: "v1".into(),
        };
        let cmd2 = KvCommand::Put {
            key: "k0".into(),
            value: "v2".into(),
        };
        assert!(oracle.record_applied(10, 0, 5, &cmd1).is_ok());
        let err = oracle.record_applied(20, 3, 5, &cmd2).unwrap_err();
        assert_eq!(err.oracle, "StateMachineSafety");
        assert!(err.message.contains("index 5"));

        // Out-of-order apply beyond node's log length (Bug 5 gap) must also trip immediately.
        let mut oracle_gap = WhiteBoxOracle::new();
        let short_log = vec![entry(1, 1, "k0", "v1")];
        let gap_view = [NodeView {
            id: 2,
            role: Role::Follower,
            current_term: 1,
            last_applied: 3,
            log: &short_log,
        }];
        let err_gap = oracle_gap.check_views(40, &gap_view).unwrap_err();
        assert_eq!(err_gap.oracle, "StateMachineSafety");
        assert!(err_gap.message.contains("beyond its log length"));
    }

    fn raft_node_with_log(id: NodeId, log: Vec<LogEntry>) -> RaftNode {
        use raft_core::{BugConfig, PersistentState};
        let peers = [0, 1]
            .into_iter()
            .filter(|&peer| peer != id)
            .collect();
        RaftNode::new(
            id,
            peers,
            PersistentState {
                current_term: log.last().map_or(0, |e| e.term),
                voted_for: None,
                log,
            },
            BugConfig::default(),
            42,
        )
    }

    #[test]
    fn log_matching_catches_one_entry_same_term_mismatch_before_apply() {
        let log_a = vec![entry(1, 1, "k0", "v1")];
        let log_b = vec![entry(1, 1, "k0", "v2")];

        let mut oracle = WhiteBoxOracle::new();
        let views = [
            NodeView {
                id: 0,
                role: Role::Follower,
                current_term: 1,
                last_applied: 0,
                log: &log_a,
            },
            NodeView {
                id: 1,
                role: Role::Follower,
                current_term: 1,
                last_applied: 0,
                log: &log_b,
            },
        ];
        let err = oracle.check_views(10, &views).unwrap_err();
        assert_eq!(err.oracle, "LogMatching");
        assert!(err.message.contains("index 1"));
        assert!(err.message.contains("term 1"));

        // Repeat through version-cached live check_step before any apply.
        let mut live_oracle = WhiteBoxOracle::new();
        let nodes = [raft_node_with_log(0, log_a), raft_node_with_log(1, log_b)];
        let crashed = BTreeSet::new();
        let err_live = live_oracle.check_step(10, &nodes, &crashed).unwrap_err();
        assert_eq!(err_live.oracle, "LogMatching");
        assert!(err_live.message.contains("index 1"));
    }

    #[test]
    fn log_matching_catches_same_term_mismatch_on_non_cmd_fields() {
        let mut entry_b = entry(1, 1, "k0", "v1");
        entry_b.req_id = 99;
        let log_a = vec![entry(1, 1, "k0", "v1")];
        let log_b = vec![entry_b];

        let mut oracle = WhiteBoxOracle::new();
        let views = [
            NodeView {
                id: 0,
                role: Role::Follower,
                current_term: 1,
                last_applied: 0,
                log: &log_a,
            },
            NodeView {
                id: 1,
                role: Role::Follower,
                current_term: 1,
                last_applied: 0,
                log: &log_b,
            },
        ];
        let err = oracle.check_views(15, &views).unwrap_err();
        assert_eq!(err.oracle, "LogMatching");
        assert!(err.message.contains("index 1"));
        assert!(err.message.contains("req=1"));
        assert!(err.message.contains("req=99"));

        let mut entry_c = entry(1, 1, "k0", "v1");
        entry_c.client_id = 7;
        let nodes = [
            raft_node_with_log(0, log_a),
            raft_node_with_log(1, vec![entry_c]),
        ];
        let mut live_oracle = WhiteBoxOracle::new();
        let err_client = live_oracle
            .check_step(16, &nodes, &BTreeSet::new())
            .unwrap_err();
        assert_eq!(err_client.oracle, "LogMatching");
        assert!(err_client.message.contains("client=1"));
        assert!(err_client.message.contains("client=7"));
    }

    #[test]
    fn log_matching_catches_tail_mismatch_in_views_and_cached_live_steps() {
        let prefix = vec![entry(1, 1, "k0", "v1"), entry(2, 1, "k1", "v2")];
        let mut log_a = prefix.clone();
        log_a.push(entry(3, 2, "k0", "alpha"));
        let mut log_b = prefix.clone();
        log_b.push(entry(3, 2, "k0", "beta"));

        let mut oracle = WhiteBoxOracle::new();
        let views = [
            NodeView {
                id: 0,
                role: Role::Follower,
                current_term: 2,
                last_applied: 0,
                log: &log_a,
            },
            NodeView {
                id: 1,
                role: Role::Follower,
                current_term: 2,
                last_applied: 0,
                log: &log_b,
            },
        ];
        let err = oracle.check_views(20, &views).unwrap_err();
        assert_eq!(err.oracle, "LogMatching");
        assert!(err.message.contains("index 3"));
        assert!(err.message.contains("term 2"));

        // Start from a passing cached prefix, then push conflicting tail entries.
        let mut live_oracle = WhiteBoxOracle::new();
        let mut nodes = [
            raft_node_with_log(0, prefix.clone()),
            raft_node_with_log(1, prefix),
        ];
        let crashed = BTreeSet::new();
        assert!(live_oracle.check_step(10, &nodes, &crashed).is_ok());

        nodes[0].log.push(entry(3, 2, "k0", "alpha"));
        nodes[1].log.push(entry(3, 2, "k0", "beta"));
        let err_live = live_oracle.check_step(25, &nodes, &crashed).unwrap_err();
        assert_eq!(err_live.oracle, "LogMatching");
        assert!(err_live.message.contains("index 3"));
    }

    #[test]
    fn log_matching_catches_equal_term_after_earlier_fork_and_mismatch_before_diff_term_suffix() {
        // Earlier different-term fork at index 2, then shared term 4 at index 3.
        let log_a = vec![
            entry(1, 1, "k0", "v1"),
            entry(2, 2, "k0", "fork-a"),
            entry(3, 4, "k0", "after-fork"),
        ];
        let log_b = vec![
            entry(1, 1, "k0", "v1"),
            entry(2, 3, "k0", "fork-b"),
            entry(3, 4, "k0", "after-fork"),
        ];
        let mut oracle = WhiteBoxOracle::new();
        let views = [
            NodeView {
                id: 0,
                role: Role::Follower,
                current_term: 4,
                last_applied: 0,
                log: &log_a,
            },
            NodeView {
                id: 1,
                role: Role::Follower,
                current_term: 4,
                last_applied: 0,
                log: &log_b,
            },
        ];
        let err = oracle.check_views(30, &views).unwrap_err();
        assert_eq!(err.oracle, "LogMatching");
        assert!(err.message.contains("index 3"));
        assert!(err.message.contains("index 2"));

        // Equal-term mismatch at index 2 followed by differing-term suffixes at index 3.
        let log_c = vec![
            entry(1, 1, "k0", "v1"),
            entry(2, 2, "k0", "same-term-a"),
            entry(3, 3, "k0", "suffix-c"),
        ];
        let log_d = vec![
            entry(1, 1, "k0", "v1"),
            entry(2, 2, "k0", "same-term-b"),
            entry(3, 4, "k0", "suffix-d"),
        ];
        let views_cd = [
            NodeView {
                id: 0,
                role: Role::Follower,
                current_term: 4,
                last_applied: 0,
                log: &log_c,
            },
            NodeView {
                id: 1,
                role: Role::Follower,
                current_term: 4,
                last_applied: 0,
                log: &log_d,
            },
        ];
        let err_cd = oracle.check_views(35, &views_cd).unwrap_err();
        assert_eq!(err_cd.oracle, "LogMatching");
        assert!(err_cd.message.contains("index 2"));
        assert!(err_cd.message.contains("term 2"));
    }

    #[test]
    fn log_matching_catches_conflicting_restart_with_same_log_version() {
        let log_a = vec![entry(1, 1, "k0", "v1")];
        let log_b = vec![entry(1, 1, "k0", "restarted-conflict")];

        // Case 1: caller explicitly invalidates the crashed node before restart.
        let mut oracle_explicit = WhiteBoxOracle::new();
        let mut nodes = [
            raft_node_with_log(0, log_a.clone()),
            raft_node_with_log(1, log_a.clone()),
        ];
        assert!(oracle_explicit
            .check_step(10, &nodes, &BTreeSet::new())
            .is_ok());

        oracle_explicit.invalidate_node(1);
        nodes[1] = raft_node_with_log(1, log_b.clone());
        assert_eq!(nodes[1].log.version(), 0);
        let err = oracle_explicit
            .check_step(20, &nodes, &BTreeSet::new())
            .unwrap_err();
        assert_eq!(err.oracle, "LogMatching");
        assert!(err.message.contains("index 1"));

        // Case 2: direct check_step observes node 1 in `crashed` without an external invalidate call.
        let mut oracle_implicit = WhiteBoxOracle::new();
        let mut nodes2 = [
            raft_node_with_log(0, log_a.clone()),
            raft_node_with_log(1, log_a),
        ];
        assert!(oracle_implicit
            .check_step(10, &nodes2, &BTreeSet::new())
            .is_ok());

        let mut crashed = BTreeSet::new();
        crashed.insert(1);
        assert!(oracle_implicit.check_step(15, &nodes2, &crashed).is_ok());

        nodes2[1] = raft_node_with_log(1, log_b);
        assert_eq!(nodes2[1].log.version(), 0);
        let err2 = oracle_implicit
            .check_step(20, &nodes2, &BTreeSet::new())
            .unwrap_err();
        assert_eq!(err2.oracle, "LogMatching");
        assert!(err2.message.contains("index 1"));
    }

    #[test]
    fn log_matching_allows_legitimate_different_term_suffixes_and_prefixes() {
        let log_a = vec![
            entry(1, 1, "k0", "v1"),
            entry(2, 2, "k0", "old-a2"),
            entry(3, 2, "k0", "old-a3"),
        ];
        let log_b = vec![
            entry(1, 1, "k0", "v1"),
            entry(2, 3, "k0", "new-b2"),
            entry(3, 4, "k0", "new-b3"),
        ];
        let mut oracle = WhiteBoxOracle::new();
        let views = [
            NodeView {
                id: 0,
                role: Role::Follower,
                current_term: 2,
                last_applied: 1,
                log: &log_a,
            },
            NodeView {
                id: 1,
                role: Role::Follower,
                current_term: 4,
                last_applied: 1,
                log: &log_b,
            },
        ];
        assert!(oracle.check_views(40, &views).is_ok());

        let nodes = [raft_node_with_log(0, log_a), raft_node_with_log(1, log_b)];
        assert!(oracle.check_step(45, &nodes, &BTreeSet::new()).is_ok());

        // Strict matching prefix is also legal.
        let shorter = vec![entry(1, 1, "k0", "v1")];
        let prefix_nodes = [
            raft_node_with_log(0, shorter),
            raft_node_with_log(1, vec![entry(1, 1, "k0", "v1"), entry(2, 3, "k0", "tail")]),
        ];
        let mut prefix_oracle = WhiteBoxOracle::new();
        assert!(prefix_oracle
            .check_step(50, &prefix_nodes, &BTreeSet::new())
            .is_ok());
    }

    #[test]
    fn log_matching_requires_equal_index_and_term() {
        let log_a = vec![entry(1, 1, "k0", "a")];
        let log_b = vec![entry(2, 1, "k0", "b")];
        let views = [
            NodeView {
                id: 0,
                role: Role::Follower,
                current_term: 1,
                last_applied: 0,
                log: &log_a,
            },
            NodeView {
                id: 1,
                role: Role::Follower,
                current_term: 1,
                last_applied: 0,
                log: &log_b,
            },
        ];
        let oracle = WhiteBoxOracle::new();
        assert!(oracle.check_log_matching(55, &views).is_ok());
    }
}
