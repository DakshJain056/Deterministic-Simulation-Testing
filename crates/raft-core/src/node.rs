//! Pure Sans-IO Raft node state machine (`Input -> Vec<Effect>`).
//!
//! Ticket T03 implements state management, 1-based log access, stale-timer guards,
//! leader election (`RequestVote` / `RequestVoteReply`), term step-down, and the
//! `missing_fsync_vote` (Bug 3) and `missing_term_guard` (Bug 4) toggles.

use crate::bugs::BugConfig;
use crate::rpc::{
    Effect, Input, KvCommand, KvResult, LogEntry, LogIndex, NodeId, NodeSnapshot, PersistentState,
    RaftRpc, Role, Term, TimerKind,
};
use crate::state::{
    RaftLog, SplitMix64, ELECTION_TIMEOUT_MAX_NS, ELECTION_TIMEOUT_MIN_NS, HEARTBEAT_INTERVAL_NS,
    SNAPSHOT_LOG_TAIL_LEN,
};
use std::collections::{BTreeMap, BTreeSet};

/// In-flight client `Get` waiting on `ReadIndex` quorum confirmation and state-machine catch-up.
#[derive(Debug, Clone)]
struct PendingRead {
    req_id: u64,
    client_id: u64,
    key: String,
    read_index: LogIndex,
    acks: BTreeSet<NodeId>,
}

/// Deterministic Sans-IO Raft consensus node with zero I/O, threads, or wall-clock access.
#[derive(Debug, Clone)]
pub struct RaftNode {
    pub id: NodeId,
    /// Sorted, deduplicated list of peer node IDs (excluding `self.id`).
    pub peers: Vec<NodeId>,
    pub bugs: BugConfig,
    pub role: Role,
    pub current_term: Term,
    pub voted_for: Option<NodeId>,
    pub log: RaftLog,
    pub commit_index: LogIndex,
    pub last_applied: LogIndex,
    pub leader_id: Option<NodeId>,
    /// Leader replication cursor per peer (initialized to `last_log_index + 1`).
    pub next_index: BTreeMap<NodeId, LogIndex>,
    /// Highest log index known replicated on each peer.
    pub match_index: BTreeMap<NodeId, LogIndex>,
    /// Votes granted in the current candidate term.
    pub votes_received: BTreeSet<NodeId>,
    /// Materialized replicated KV state machine.
    pub kv: BTreeMap<String, String>,
    /// Pending client writes keyed by log index: `(term, req_id, client_id)`.
    pending_writes: BTreeMap<LogIndex, (Term, u64, u64)>,
    /// Committed write deduplication table `(client_id, req_id) -> KvResult`, rebuilt deterministically via log replay.
    client_write_results: BTreeMap<(u64, u64), KvResult>,
    /// Pending client reads keyed by monotonic `read_round` (watermark protocol).
    pending_reads: BTreeMap<u64, PendingRead>,
    next_read_round: u64,
    /// Index of the current-term no-op entry appended on `become_leader` (0 if none).
    leader_noop_index: LogIndex,
    next_timer_id: u64,
    active_election_timer: Option<u64>,
    active_heartbeat_timer: Option<u64>,
    rng: SplitMix64,
}

impl RaftNode {
    /// Creates a Raft node initialized from durable `persisted` state and a deterministic `seed`.
    pub fn new(
        id: NodeId,
        mut peers: Vec<NodeId>,
        persisted: PersistentState,
        bugs: BugConfig,
        seed: u64,
    ) -> Self {
        peers.retain(|&p| p != id);
        peers.sort_unstable();
        peers.dedup();

        // Mix node ID into the seed so nodes initialized with a shared cluster seed diverge.
        let mixed_seed = seed ^ u64::from(id).wrapping_mul(0x9E37_79B9_7F4A_7C15);

        Self {
            id,
            peers,
            bugs,
            role: Role::Follower,
            current_term: persisted.current_term,
            voted_for: persisted.voted_for,
            log: RaftLog::new(persisted.log),
            commit_index: 0,
            last_applied: 0,
            leader_id: None,
            next_index: BTreeMap::new(),
            match_index: BTreeMap::new(),
            votes_received: BTreeSet::new(),
            kv: BTreeMap::new(),
            pending_writes: BTreeMap::new(),
            client_write_results: BTreeMap::new(),
            pending_reads: BTreeMap::new(),
            next_read_round: 0,
            leader_noop_index: 0,
            next_timer_id: 1,
            active_election_timer: None,
            active_heartbeat_timer: None,
            rng: SplitMix64::new(mixed_seed),
        }
    }

    /// Schedules the node's initial election timer upon boot or restart.
    pub fn start(&mut self) -> Vec<Effect> {
        let mut out = Vec::new();
        self.reset_election_timer(&mut out);
        out
    }

    /// Returns the strict majority quorum size for this cluster.
    pub fn quorum_size(&self) -> usize {
        let cluster_size = self.peers.len() + 1;
        cluster_size / 2 + 1
    }

    /// Captures the current durable state (`current_term`, `voted_for`, `log`).
    pub fn persistent_state(&self) -> PersistentState {
        PersistentState {
            current_term: self.current_term,
            voted_for: self.voted_for,
            log: self.log.to_vec(),
        }
    }

    /// Captures a read-only inspection snapshot for white-box oracles and trace export.
    pub fn snapshot(&self) -> NodeSnapshot {
        NodeSnapshot {
            id: self.id,
            role: self.role,
            current_term: self.current_term,
            voted_for: self.voted_for,
            commit_index: self.commit_index,
            last_applied: self.last_applied,
            log_len: self.log.len(),
            log_tail: self.log.tail(SNAPSHOT_LOG_TAIL_LEN),
            kv: self.kv.clone(),
        }
    }

    /// Processes a single external event and returns all side effects for the runtime to execute.
    pub fn step(&mut self, input: Input) -> Vec<Effect> {
        let mut out = Vec::new();
        match input {
            Input::TimerFired { timer_id, kind } => self.handle_timer_fired(timer_id, kind, &mut out),
            Input::Message { from, rpc } => self.handle_message(from, rpc, &mut out),
            Input::ClientRequest {
                req_id,
                client_id,
                cmd,
            } => self.handle_client_request(req_id, client_id, cmd, &mut out),
        }
        out
    }

    fn handle_timer_fired(&mut self, timer_id: u64, kind: TimerKind, out: &mut Vec<Effect>) {
        // GOTCHA-001: Always validate timer_id before mutating any Raft state.
        match kind {
            TimerKind::Election => {
                if self.active_election_timer != Some(timer_id) {
                    return;
                }
                self.active_election_timer = None;
                if self.role != Role::Leader {
                    self.start_election(out);
                }
            }
            TimerKind::Heartbeat => {
                if self.active_heartbeat_timer != Some(timer_id) {
                    return;
                }
                self.active_heartbeat_timer = None;
                if self.role == Role::Leader {
                    self.broadcast_append_entries(out);
                    self.schedule_heartbeat_timer(out);
                }
            }
        }
    }

    fn handle_message(&mut self, from: NodeId, rpc: RaftRpc, out: &mut Vec<Effect>) {
        match rpc {
            RaftRpc::RequestVote {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
            } => self.handle_request_vote(from, term, candidate_id, last_log_index, last_log_term, out),
            RaftRpc::RequestVoteReply { term, vote_granted } => {
                self.handle_request_vote_reply(from, term, vote_granted, out);
            }
            RaftRpc::AppendEntries {
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
                read_round,
            } => self.handle_append_entries(
                from,
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
                read_round,
                out,
            ),
            RaftRpc::AppendEntriesReply {
                term,
                success,
                match_index,
                conflict_term,
                conflict_index,
                read_round,
            } => self.handle_append_entries_reply(
                from,
                term,
                success,
                match_index,
                conflict_term,
                conflict_index,
                read_round,
                out,
            ),
        }
    }

    fn start_election(&mut self, out: &mut Vec<Effect>) {
        self.role = Role::Candidate;
        self.current_term += 1;
        self.voted_for = Some(self.id);
        self.leader_id = None;
        self.votes_received.clear();
        self.votes_received.insert(self.id);
        self.active_heartbeat_timer = None;

        // Bug 3: skip fsync after persisting self-vote when missing_fsync_vote is enabled.
        self.emit_persist(out, !self.bugs.missing_fsync_vote);
        self.reset_election_timer(out);

        let last_log_index = self.log.last_log_index();
        let last_log_term = self.log.last_log_term();
        for &peer in &self.peers {
            out.push(Effect::Send {
                to: peer,
                rpc: RaftRpc::RequestVote {
                    term: self.current_term,
                    candidate_id: self.id,
                    last_log_index,
                    last_log_term,
                },
            });
        }

        if self.votes_received.len() >= self.quorum_size() {
            self.become_leader(out);
        }
    }

    fn handle_request_vote(
        &mut self,
        from: NodeId,
        term: Term,
        candidate_id: NodeId,
        last_log_index: LogIndex,
        last_log_term: Term,
        out: &mut Vec<Effect>,
    ) {
        if term < self.current_term {
            out.push(Effect::Send {
                to: from,
                rpc: RaftRpc::RequestVoteReply {
                    term: self.current_term,
                    vote_granted: false,
                },
            });
            return;
        }

        let mut term_changed = false;
        if term > self.current_term {
            self.step_down(term, out);
            term_changed = true;
        }

        let can_vote = self.voted_for.is_none() || self.voted_for == Some(candidate_id);
        let up_to_date = self.log.is_log_up_to_date(last_log_index, last_log_term);

        if can_vote && up_to_date {
            self.voted_for = Some(candidate_id);
            // Emit Persist (+ Fsync unless Bug 3 is enabled) BEFORE replying vote_granted = true.
            self.emit_persist(out, !self.bugs.missing_fsync_vote);
            self.reset_election_timer(out);
            out.push(Effect::Send {
                to: from,
                rpc: RaftRpc::RequestVoteReply {
                    term: self.current_term,
                    vote_granted: true,
                },
            });
        } else {
            if term_changed {
                self.emit_persist(out, true);
            }
            out.push(Effect::Send {
                to: from,
                rpc: RaftRpc::RequestVoteReply {
                    term: self.current_term,
                    vote_granted: false,
                },
            });
        }
    }

    fn handle_request_vote_reply(
        &mut self,
        from: NodeId,
        term: Term,
        vote_granted: bool,
        out: &mut Vec<Effect>,
    ) {
        if term > self.current_term {
            self.step_down(term, out);
            self.emit_persist(out, true);
            return;
        }
        if self.role != Role::Candidate || term < self.current_term {
            return;
        }
        if vote_granted {
            self.votes_received.insert(from);
            if self.votes_received.len() >= self.quorum_size() {
                self.become_leader(out);
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_append_entries(
        &mut self,
        from: NodeId,
        term: Term,
        leader_id: NodeId,
        prev_log_index: LogIndex,
        prev_log_term: Term,
        entries: Vec<LogEntry>,
        leader_commit: LogIndex,
        read_round: u64,
        out: &mut Vec<Effect>,
    ) {
        // Bug 4: accept stale-term AppendEntries instead of rejecting when missing_term_guard is true.
        if term < self.current_term && !self.bugs.missing_term_guard {
            out.push(Effect::Send {
                to: from,
                rpc: RaftRpc::AppendEntriesReply {
                    term: self.current_term,
                    success: false,
                    match_index: 0,
                    conflict_term: None,
                    conflict_index: self.log.last_log_index() + 1,
                    read_round,
                },
            });
            return;
        }

        let is_stale_bug = term < self.current_term && self.bugs.missing_term_guard;
        if term > self.current_term {
            self.step_down(term, out);
            self.emit_persist(out, true);
        } else if self.role != Role::Follower {
            self.role = Role::Follower;
            self.votes_received.clear();
            self.active_heartbeat_timer = None;
            self.leader_id = Some(leader_id);
            self.abort_pending_client_requests(out);
        }

        self.leader_id = Some(leader_id);
        self.reset_election_timer(out);

        // ADR-007: echo rpc term under Bug 4 so the stale leader does not immediately step down.
        let reply_term = if is_stale_bug { term } else { self.current_term };

        // Bug 5: skip prev_log_index/prev_log_term consistency check and prematurely apply entries.
        if self.bugs.unordered_commit {
            let mut max_idx = prev_log_index;
            let mut log_modified = false;
            for entry in entries {
                max_idx = max_idx.max(entry.index);
                self.apply_kv_command(&entry.cmd);
                self.last_applied = self.last_applied.max(entry.index);
                if entry.index <= self.log.last_log_index() {
                    if self.log.term_at(entry.index) != Some(entry.term) {
                        self.log.truncate_from(entry.index);
                        self.log.push(entry);
                        log_modified = true;
                    }
                } else if entry.index == self.log.last_log_index() + 1 {
                    self.log.push(entry);
                    log_modified = true;
                }
            }
            if log_modified {
                self.emit_persist(out, true);
            }
            if max_idx > self.commit_index {
                self.commit_index = max_idx;
            }
            if leader_commit > self.commit_index {
                self.commit_index = leader_commit;
            }
            out.push(Effect::Send {
                to: from,
                rpc: RaftRpc::AppendEntriesReply {
                    term: reply_term,
                    success: true,
                    match_index: max_idx,
                    conflict_term: None,
                    conflict_index: 0,
                    read_round,
                },
            });
            return;
        }

        // Strict Raft §5.3 prefix check with O(terms) fast-backtracking hints.
        match self.log.term_at(prev_log_index) {
            None => {
                out.push(Effect::Send {
                    to: from,
                    rpc: RaftRpc::AppendEntriesReply {
                        term: reply_term,
                        success: false,
                        match_index: 0,
                        conflict_term: None,
                        conflict_index: self.log.last_log_index() + 1,
                        read_round,
                    },
                });
                return;
            }
            Some(local_term) if local_term != prev_log_term => {
                let mut conflict_index = prev_log_index;
                while conflict_index > 1 && self.log.term_at(conflict_index - 1) == Some(local_term)
                {
                    conflict_index -= 1;
                }
                out.push(Effect::Send {
                    to: from,
                    rpc: RaftRpc::AppendEntriesReply {
                        term: reply_term,
                        success: false,
                        match_index: 0,
                        conflict_term: Some(local_term),
                        conflict_index,
                        read_round,
                    },
                });
                return;
            }
            Some(_) => {}
        }

        // Only truncate on an actual (index, term) conflict so stale duplicate RPCs stay harmless.
        let last_new_index = prev_log_index + entries.len() as LogIndex;
        let mut log_modified = false;
        let mut iter = entries.into_iter();
        while let Some(entry) = iter.next() {
            if let Some(existing_term) = self.log.term_at(entry.index) {
                if existing_term != entry.term {
                    self.log.truncate_from(entry.index);
                    self.log.push(entry);
                    for remaining in iter {
                        self.log.push(remaining);
                    }
                    log_modified = true;
                    break;
                }
            } else {
                self.log.push(entry);
                for remaining in iter {
                    self.log.push(remaining);
                }
                log_modified = true;
                break;
            }
        }

        if log_modified {
            self.emit_persist(out, true);
        }

        // Raft Figure 2 step 5: clamp leader_commit by index of last new entry.
        if leader_commit > self.commit_index {
            let new_commit = leader_commit.min(last_new_index);
            if new_commit > self.commit_index {
                self.commit_index = new_commit;
                self.apply_committed_entries(out);
            }
        }

        out.push(Effect::Send {
            to: from,
            rpc: RaftRpc::AppendEntriesReply {
                term: reply_term,
                success: true,
                match_index: last_new_index,
                conflict_term: None,
                conflict_index: 0,
                read_round,
            },
        });
    }

    #[allow(clippy::too_many_arguments)]
    fn handle_append_entries_reply(
        &mut self,
        from: NodeId,
        term: Term,
        success: bool,
        match_index: LogIndex,
        conflict_term: Option<Term>,
        conflict_index: LogIndex,
        read_round: u64,
        out: &mut Vec<Effect>,
    ) {
        if term > self.current_term {
            self.step_down(term, out);
            self.emit_persist(out, true);
            return;
        }
        if self.role != Role::Leader || term < self.current_term {
            return;
        }

        // Any reply in current_term confirms leader authority even if log prefix mismatched.
        if read_round > 0 {
            self.record_read_ack(from, read_round);
            self.flush_ready_reads(out);
        }

        if !success {
            let target_next = if let Some(c_term) = conflict_term {
                if let Some(last_with_term) = self.find_last_index_with_term(c_term) {
                    last_with_term + 1
                } else {
                    conflict_index
                }
            } else {
                conflict_index
            };
            let min_next = self.match_index.get(&from).copied().unwrap_or(0) + 1;
            let max_next = self.log.last_log_index() + 1;
            let new_next = target_next.max(min_next).min(max_next);
            let prev_next = self.next_index.get(&from).copied().unwrap_or(max_next);
            if new_next < prev_next {
                self.next_index.insert(from, new_next);
                self.send_append_entries_to(from, out);
            }
            return;
        }

        let prev_match = self.match_index.get(&from).copied().unwrap_or(0);
        if match_index > prev_match {
            self.match_index.insert(from, match_index);
            let next_idx = (match_index + 1).min(self.log.last_log_index() + 1);
            self.next_index.insert(from, next_idx);
            if next_idx <= self.log.last_log_index() {
                self.send_append_entries_to(from, out);
            }
        }
        self.advance_commit_index(out);
    }

    fn advance_commit_index(&mut self, out: &mut Vec<Effect>) {
        let quorum = self.quorum_size();
        for n in (self.commit_index + 1..=self.log.last_log_index()).rev() {
            let mut replicas = 1usize; // self
            for &peer in &self.peers {
                if self.match_index.get(&peer).copied().unwrap_or(0) >= n {
                    replicas += 1;
                }
            }
            if replicas >= quorum {
                // Bug 1 (Figure 8): omit current-term check when bugs.figure8 is enabled.
                if self.bugs.figure8 || self.log.term_at(n) == Some(self.current_term) {
                    self.commit_index = n;
                    break;
                }
            }
        }
        self.apply_committed_entries(out);
        self.flush_ready_reads(out);
    }

    fn apply_committed_entries(&mut self, out: &mut Vec<Effect>) {
        while self.commit_index > self.last_applied {
            let next_idx = self.last_applied + 1;
            let Some(entry) = self.log.entry_at(next_idx).cloned() else {
                // Avoid panicking if Bug 5 (unordered_commit) created a log gap.
                break;
            };
            self.last_applied = next_idx;
            let result = if entry.client_id != 0
                && matches!(entry.cmd, KvCommand::Put { .. } | KvCommand::Cas { .. })
            {
                if let Some(cached) = self
                    .client_write_results
                    .get(&(entry.client_id, entry.req_id))
                {
                    cached.clone()
                } else {
                    let computed = self.apply_kv_command(&entry.cmd);
                    self.client_write_results
                        .insert((entry.client_id, entry.req_id), computed.clone());
                    computed
                }
            } else {
                self.apply_kv_command(&entry.cmd)
            };
            if let Some((pending_term, req_id, client_id)) = self.pending_writes.remove(&next_idx) {
                if pending_term == entry.term && self.role == Role::Leader {
                    out.push(Effect::ClientReply {
                        req_id,
                        client_id,
                        result,
                    });
                }
            }
        }
    }

    fn find_last_index_with_term(&self, target_term: Term) -> Option<LogIndex> {
        (1..=self.log.last_log_index())
            .rev()
            .find(|&idx| self.log.term_at(idx) == Some(target_term))
    }

    fn apply_kv_command(&mut self, cmd: &KvCommand) -> KvResult {
        match cmd {
            KvCommand::Put { key, value } => {
                self.kv.insert(key.clone(), value.clone());
                KvResult::Ok
            }
            KvCommand::Cas {
                key,
                expected,
                new_value,
            } => {
                let current = self.kv.get(key).cloned();
                if current == *expected {
                    self.kv.insert(key.clone(), new_value.clone());
                    KvResult::CasResult {
                        swapped: true,
                        current: Some(new_value.clone()),
                    }
                } else {
                    KvResult::CasResult {
                        swapped: false,
                        current,
                    }
                }
            }
            KvCommand::Get { key } => {
                if key.is_empty() {
                    // Internal leader no-op sentinel appended on become_leader.
                    KvResult::Value(None)
                } else {
                    KvResult::Value(self.kv.get(key).cloned())
                }
            }
        }
    }

    fn record_read_ack(&mut self, from: NodeId, read_round: u64) {
        // Watermark rule: a reply echoing read_round confirms every pending read <= read_round.
        for (&round, pending) in &mut self.pending_reads {
            if round <= read_round {
                pending.acks.insert(from);
            }
        }
    }

    fn flush_ready_reads(&mut self, out: &mut Vec<Effect>) {
        if self.role != Role::Leader {
            return;
        }
        let quorum = self.quorum_size();
        let ready_rounds: Vec<u64> = self
            .pending_reads
            .iter()
            .filter(|(_, p)| p.acks.len() >= quorum && self.last_applied >= p.read_index)
            .map(|(&round, _)| round)
            .collect();

        for round in ready_rounds {
            if let Some(pending) = self.pending_reads.remove(&round) {
                let value = self.kv.get(&pending.key).cloned();
                out.push(Effect::ClientReply {
                    req_id: pending.req_id,
                    client_id: pending.client_id,
                    result: KvResult::Value(value),
                });
            }
        }
    }

    fn abort_pending_client_requests(&mut self, out: &mut Vec<Effect>) {
        let hint = self.leader_id;
        let writes = std::mem::take(&mut self.pending_writes);
        for (_, (_, req_id, client_id)) in writes {
            out.push(Effect::ClientReply {
                req_id,
                client_id,
                result: KvResult::NotLeader { leader_hint: hint },
            });
        }
        let reads = std::mem::take(&mut self.pending_reads);
        for (_, pending) in reads {
            out.push(Effect::ClientReply {
                req_id: pending.req_id,
                client_id: pending.client_id,
                result: KvResult::NotLeader { leader_hint: hint },
            });
        }
    }

    fn handle_client_request(
        &mut self,
        req_id: u64,
        client_id: u64,
        cmd: KvCommand,
        out: &mut Vec<Effect>,
    ) {
        if self.role != Role::Leader {
            out.push(Effect::ClientReply {
                req_id,
                client_id,
                result: KvResult::NotLeader {
                    leader_hint: self.leader_id,
                },
            });
            return;
        }

        match cmd {
            KvCommand::Put { .. } | KvCommand::Cas { .. } => {
                if client_id != 0 {
                    if let Some(cached) = self.client_write_results.get(&(client_id, req_id)) {
                        out.push(Effect::ClientReply {
                            req_id,
                            client_id,
                            result: cached.clone(),
                        });
                        return;
                    }
                }
                let index = self.log.last_log_index() + 1;
                let entry = LogEntry {
                    index,
                    term: self.current_term,
                    req_id,
                    client_id,
                    cmd,
                };
                self.log.push(entry);
                self.pending_writes
                    .insert(index, (self.current_term, req_id, client_id));
                self.emit_persist(out, true);
                self.broadcast_append_entries(out);
                self.advance_commit_index(out);
            }
            KvCommand::Get { key } => {
                // Bug 2: serve stale local state without ReadIndex quorum confirmation.
                if self.bugs.stale_leader_read {
                    out.push(Effect::ClientReply {
                        req_id,
                        client_id,
                        result: KvResult::Value(self.kv.get(&key).cloned()),
                    });
                    return;
                }

                self.next_read_round += 1;
                let round = self.next_read_round;
                let read_index = self.commit_index.max(self.leader_noop_index);
                let mut acks = BTreeSet::new();
                acks.insert(self.id);
                self.pending_reads.insert(
                    round,
                    PendingRead {
                        req_id,
                        client_id,
                        key,
                        read_index,
                        acks,
                    },
                );
                if self.quorum_size() == 1 {
                    self.flush_ready_reads(out);
                } else {
                    self.broadcast_append_entries(out);
                }
            }
        }
    }

    fn become_leader(&mut self, out: &mut Vec<Effect>) {
        self.role = Role::Leader;
        self.leader_id = Some(self.id);
        self.active_election_timer = None;
        self.next_index.clear();
        self.match_index.clear();
        self.pending_writes.clear();
        self.pending_reads.clear();

        let next_idx = self.log.last_log_index() + 1;
        for &peer in &self.peers {
            self.next_index.insert(peer, next_idx);
            self.match_index.insert(peer, 0);
        }

        // Raft §8: append a current-term no-op (empty-key Get sentinel) so commit_index advances
        // even under read-only traffic, keeping locked KvCommand contract unchanged.
        // Under Bug 1 (figure8), omit the no-op sentinel so uncommitted prior-term entries are not
        // implicitly bundled with a current-term entry (which would otherwise mask Figure 8).
        // Still keep leader_noop_index at the existing log tail so ReadIndex does not serve stale
        // un-applied pre-election writes (isolating Bug 1 from Bug 2 / ReadIndex).
        if self.bugs.figure8 {
            self.leader_noop_index = self.log.last_log_index();
        } else {
            let noop_entry = LogEntry {
                index: next_idx,
                term: self.current_term,
                req_id: 0,
                client_id: 0,
                cmd: KvCommand::Get { key: String::new() },
            };
            self.log.push(noop_entry);
            self.leader_noop_index = next_idx;
            self.emit_persist(out, true);
        }

        self.broadcast_append_entries(out);
        self.advance_commit_index(out);
        self.schedule_heartbeat_timer(out);
    }

    fn broadcast_append_entries(&self, out: &mut Vec<Effect>) {
        for &peer in &self.peers {
            self.send_append_entries_to(peer, out);
        }
    }

    fn send_append_entries_to(&self, peer: NodeId, out: &mut Vec<Effect>) {
        let next_idx = self.next_index.get(&peer).copied().unwrap_or(1).max(1);
        let prev_log_index = next_idx.saturating_sub(1);
        let prev_log_term = self.log.term_at(prev_log_index).unwrap_or(0);
        let entries = self.log.slice_from(next_idx);
        let read_round = if self.pending_reads.is_empty() {
            0
        } else {
            self.next_read_round
        };
        out.push(Effect::Send {
            to: peer,
            rpc: RaftRpc::AppendEntries {
                term: self.current_term,
                leader_id: self.id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit: self.commit_index,
                read_round,
            },
        });
    }

    fn step_down(&mut self, new_term: Term, out: &mut Vec<Effect>) {
        self.current_term = new_term;
        self.voted_for = None;
        self.role = Role::Follower;
        self.leader_id = None;
        self.leader_noop_index = 0;
        self.votes_received.clear();
        self.active_heartbeat_timer = None;
        self.abort_pending_client_requests(out);
        self.reset_election_timer(out);
    }

    fn reset_election_timer(&mut self, out: &mut Vec<Effect>) {
        let timer_id = self.alloc_timer_id();
        self.active_election_timer = Some(timer_id);
        let delay_ns = self
            .rng
            .gen_range_u64(ELECTION_TIMEOUT_MIN_NS, ELECTION_TIMEOUT_MAX_NS);
        out.push(Effect::SetTimer {
            timer_id,
            kind: TimerKind::Election,
            delay_ns,
        });
    }

    fn schedule_heartbeat_timer(&mut self, out: &mut Vec<Effect>) {
        let timer_id = self.alloc_timer_id();
        self.active_heartbeat_timer = Some(timer_id);
        out.push(Effect::SetTimer {
            timer_id,
            kind: TimerKind::Heartbeat,
            delay_ns: HEARTBEAT_INTERVAL_NS,
        });
    }

    fn alloc_timer_id(&mut self) -> u64 {
        let id = self.next_timer_id;
        self.next_timer_id += 1;
        id
    }

    fn emit_persist(&self, out: &mut Vec<Effect>, include_fsync: bool) {
        out.push(Effect::Persist {
            state: self.persistent_state(),
        });
        if include_fsync {
            out.push(Effect::Fsync);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rpc::LogEntry;
    use std::cmp::Reverse;
    use std::collections::BinaryHeap;

    #[derive(Debug, Clone)]
    struct TestEvent {
        ts: u64,
        seq: u64,
        node: NodeId,
        input: Input,
    }

    impl PartialEq for TestEvent {
        fn eq(&self, other: &Self) -> bool {
            (self.ts, self.seq) == (other.ts, other.seq)
        }
    }
    impl Eq for TestEvent {}
    impl PartialOrd for TestEvent {
        fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
            Some(self.cmp(other))
        }
    }
    impl Ord for TestEvent {
        fn cmp(&self, other: &Self) -> std::cmp::Ordering {
            (self.ts, self.seq).cmp(&(other.ts, other.seq))
        }
    }

    fn empty_state() -> PersistentState {
        PersistentState {
            current_term: 0,
            voted_for: None,
            log: Vec::new(),
        }
    }

    fn make_entry(index: LogIndex, term: Term) -> LogEntry {
        LogEntry {
            index,
            term,
            req_id: index,
            client_id: 1,
            cmd: KvCommand::Put {
                key: "k0".into(),
                value: format!("v{index}"),
            },
        }
    }

    fn run_cluster_until_ms(
        seed: u64,
        duration_ms: u64,
        drop_votes_first_round: bool,
    ) -> Vec<RaftNode> {
        let all_ids: Vec<NodeId> = (0..5).collect();
        let mut nodes: Vec<RaftNode> = all_ids
            .iter()
            .map(|&id| RaftNode::new(id, all_ids.clone(), empty_state(), BugConfig::default(), seed))
            .collect();
        let mut heap: BinaryHeap<Reverse<TestEvent>> = BinaryHeap::new();
        let mut seq = 0u64;
        let mut push_ev = |ts: u64, node: NodeId, input: Input, heap: &mut BinaryHeap<Reverse<TestEvent>>| {
            heap.push(Reverse(TestEvent { ts, seq, node, input }));
            seq += 1;
        };

        for node in &mut nodes {
            let effects = node.start();
            for eff in effects {
                if let Effect::SetTimer {
                    timer_id,
                    kind,
                    delay_ns,
                } = eff
                {
                    push_ev(delay_ns, node.id, Input::TimerFired { timer_id, kind }, &mut heap);
                }
            }
        }

        let end_ns = duration_ms * 1_000_000;
        while let Some(Reverse(ev)) = heap.pop() {
            if ev.ts > end_ns {
                break;
            }
            let from = ev.node;
            let effects = nodes[from as usize].step(ev.input);
            for eff in effects {
                match eff {
                    Effect::SetTimer {
                        timer_id,
                        kind,
                        delay_ns,
                    } => {
                        push_ev(ev.ts + delay_ns, from, Input::TimerFired { timer_id, kind }, &mut heap);
                    }
                    Effect::Send { to, rpc } => {
                        if drop_votes_first_round {
                            if let RaftRpc::RequestVoteReply { term: 1, .. } = rpc {
                                continue;
                            }
                        }
                        push_ev(ev.ts + 5_000_000, to, Input::Message { from, rpc }, &mut heap);
                    }
                    Effect::Persist { .. } | Effect::Fsync | Effect::ClientReply { .. } => {}
                }
            }
        }
        nodes
    }

    #[test]
    fn raft_log_one_based_sentinel_truncation_and_up_to_date() {
        let mut log = RaftLog::new(Vec::new());
        assert_eq!(log.last_log_index(), 0);
        assert_eq!(log.last_log_term(), 0);
        assert_eq!(log.term_at(0), Some(0));
        assert_eq!(log.entry_at(0), None);
        assert_eq!(log.term_at(1), None);

        log.push(make_entry(1, 1));
        log.push(make_entry(2, 2));
        log.push(make_entry(3, 2));
        assert_eq!(log.last_log_index(), 3);
        assert_eq!(log.last_log_term(), 2);
        assert_eq!(log.term_at(1), Some(1));
        assert_eq!(log.slice_from(2).len(), 2);

        // Higher term beats longer lower-term log; equal term compares index.
        assert!(log.is_log_up_to_date(1, 3));
        assert!(!log.is_log_up_to_date(10, 1));
        assert!(!log.is_log_up_to_date(2, 2));
        assert!(log.is_log_up_to_date(3, 2));

        log.truncate_from(2);
        assert_eq!(log.last_log_index(), 1);
        assert_eq!(log.last_log_term(), 1);
        log.truncate_from(0);
        assert!(log.is_empty());
        assert_eq!(log.term_at(0), Some(0));
    }

    #[test]
    fn five_nodes_elect_exactly_one_leader() {
        let nodes = run_cluster_until_ms(42, 600, false);
        let leaders: Vec<NodeId> = nodes
            .iter()
            .filter(|n| n.role == Role::Leader)
            .map(|n| n.id)
            .collect();
        assert_eq!(leaders.len(), 1, "expected exactly 1 leader, got {leaders:?}");
    }

    #[test]
    fn split_vote_triggers_new_term_and_elects_leader() {
        let nodes = run_cluster_until_ms(7, 900, true);
        let leaders: Vec<&RaftNode> = nodes.iter().filter(|n| n.role == Role::Leader).collect();
        assert_eq!(leaders.len(), 1);
        assert!(leaders[0].current_term >= 2, "leader must advance past split-vote term 1");
    }

    #[test]
    fn stale_timer_id_is_ignored() {
        let mut node = RaftNode::new(0, vec![0, 1, 2, 3, 4], empty_state(), BugConfig::default(), 1);
        let start_effects = node.start();
        let first_timer = match start_effects[0] {
            Effect::SetTimer {
                timer_id,
                kind: TimerKind::Election,
                ..
            } => timer_id,
            _ => panic!("expected initial election SetTimer"),
        };

        // Receiving a valid heartbeat resets active_election_timer.
        let _ = node.step(Input::Message {
            from: 1,
            rpc: RaftRpc::AppendEntries {
                term: 1,
                leader_id: 1,
                prev_log_index: 0,
                prev_log_term: 0,
                entries: Vec::new(),
                leader_commit: 0,
                read_round: 0,
            },
        });

        let effects = node.step(Input::TimerFired {
            timer_id: first_timer,
            kind: TimerKind::Election,
        });
        assert!(effects.is_empty(), "stale election timer must be dropped");
        assert_eq!(node.role, Role::Follower);
        assert_eq!(node.current_term, 1);
    }

    #[test]
    fn candidate_with_behind_log_is_denied_vote() {
        let persisted = PersistentState {
            current_term: 2,
            voted_for: None,
            log: vec![make_entry(1, 1), make_entry(2, 2)],
        };
        let mut node = RaftNode::new(0, vec![0, 1, 2], persisted, BugConfig::default(), 5);
        let effects = node.step(Input::Message {
            from: 1,
            rpc: RaftRpc::RequestVote {
                term: 3,
                candidate_id: 1,
                last_log_index: 5,
                last_log_term: 1, // lower term despite longer log
            },
        });
        assert!(effects.contains(&Effect::Fsync));
        assert!(effects.iter().any(|e| matches!(
            e,
            Effect::Send {
                to: 1,
                rpc: RaftRpc::RequestVoteReply {
                    term: 3,
                    vote_granted: false
                }
            }
        )));
    }

    #[test]
    fn missing_fsync_vote_omits_fsync_and_normal_mode_persists_before_reply() {
        // Normal mode emits Persist, Fsync, then RequestVoteReply(true).
        let mut safe = RaftNode::new(0, vec![0, 1, 2], empty_state(), BugConfig::default(), 11);
        let safe_eff = safe.step(Input::Message {
            from: 1,
            rpc: RaftRpc::RequestVote {
                term: 1,
                candidate_id: 1,
                last_log_index: 0,
                last_log_term: 0,
            },
        });
        let p_idx = safe_eff.iter().position(|e| matches!(e, Effect::Persist { .. })).unwrap();
        let f_idx = safe_eff.iter().position(|e| matches!(e, Effect::Fsync)).unwrap();
        let r_idx = safe_eff
            .iter()
            .position(|e| matches!(e, Effect::Send { rpc: RaftRpc::RequestVoteReply { vote_granted: true, .. }, .. }))
            .unwrap();
        assert!(p_idx < f_idx && f_idx < r_idx);

        // Bug 3 omits Effect::Fsync on both RequestVote grant and election start.
        let bugs = BugConfig {
            missing_fsync_vote: true,
            ..BugConfig::default()
        };
        let mut buggy = RaftNode::new(0, vec![0, 1, 2], empty_state(), bugs, 11);
        let vote_eff = buggy.step(Input::Message {
            from: 1,
            rpc: RaftRpc::RequestVote {
                term: 1,
                candidate_id: 1,
                last_log_index: 0,
                last_log_term: 0,
            },
        });
        assert!(vote_eff.iter().any(|e| matches!(e, Effect::Persist { .. })));
        assert!(!vote_eff.iter().any(|e| matches!(e, Effect::Fsync)));

        let start_eff = buggy.start();
        let timer_id = match start_eff[0] {
            Effect::SetTimer { timer_id, .. } => timer_id,
            _ => panic!("expected timer"),
        };
        let elect_eff = buggy.step(Input::TimerFired {
            timer_id,
            kind: TimerKind::Election,
        });
        assert!(elect_eff.iter().any(|e| matches!(e, Effect::Persist { .. })));
        assert!(!elect_eff.iter().any(|e| matches!(e, Effect::Fsync)));
    }

    #[test]
    fn missing_term_guard_accepts_stale_append_entries() {
        let persisted = PersistentState {
            current_term: 5,
            voted_for: None,
            log: Vec::new(),
        };
        let stale_ae = Input::Message {
            from: 1,
            rpc: RaftRpc::AppendEntries {
                term: 2,
                leader_id: 1,
                prev_log_index: 0,
                prev_log_term: 0,
                entries: Vec::new(),
                leader_commit: 0,
                read_round: 0,
            },
        };

        let mut safe = RaftNode::new(0, vec![0, 1, 2], persisted.clone(), BugConfig::default(), 3);
        let safe_eff = safe.step(stale_ae.clone());
        assert!(safe_eff.iter().any(|e| matches!(
            e,
            Effect::Send {
                rpc: RaftRpc::AppendEntriesReply {
                    term: 5,
                    success: false,
                    ..
                },
                ..
            }
        )));

        let bugs = BugConfig {
            missing_term_guard: true,
            ..BugConfig::default()
        };
        let mut buggy = RaftNode::new(0, vec![0, 1, 2], persisted, bugs, 3);
        let buggy_eff = buggy.step(stale_ae);
        assert!(buggy_eff.iter().any(|e| matches!(
            e,
            Effect::Send {
                rpc: RaftRpc::AppendEntriesReply {
                    term: 2,
                    success: true,
                    ..
                },
                ..
            }
        )));
    }

    #[test]
    fn lagging_follower_catches_up_in_at_most_three_rounds_via_fast_backtrack() {
        let leader_state = PersistentState {
            current_term: 3,
            voted_for: Some(0),
            log: vec![
                make_entry(1, 1),
                make_entry(2, 1),
                make_entry(3, 1),
                make_entry(4, 3),
                make_entry(5, 3),
            ],
        };
        // Follower diverges at index 3 with four stale entries from term 2.
        let follower_state = PersistentState {
            current_term: 2,
            voted_for: Some(1),
            log: vec![
                make_entry(1, 1),
                make_entry(2, 1),
                make_entry(3, 2),
                make_entry(4, 2),
                make_entry(5, 2),
                make_entry(6, 2),
            ],
        };

        let mut leader = RaftNode::new(0, vec![0, 1, 2], leader_state, BugConfig::default(), 1);
        leader.role = Role::Leader;
        leader.leader_id = Some(0);
        leader.next_index.insert(1, 6);
        leader.match_index.insert(1, 0);
        let mut follower =
            RaftNode::new(1, vec![0, 1, 2], follower_state, BugConfig::default(), 2);

        let mut out = Vec::new();
        leader.send_append_entries_to(1, &mut out);

        let mut rounds = 0usize;
        let mut pending: Vec<(NodeId, NodeId, RaftRpc)> = out
            .into_iter()
            .filter_map(|e| match e {
                Effect::Send { to, rpc } => Some((0, to, rpc)),
                _ => None,
            })
            .collect();

        while let Some((from, to, rpc)) = pending.pop() {
            let effects = if to == 1 {
                rounds += 1;
                follower.step(Input::Message { from, rpc })
            } else {
                leader.step(Input::Message { from, rpc })
            };
            for eff in effects {
                if let Effect::Send { to: next_to, rpc } = eff {
                    pending.push((to, next_to, rpc));
                }
            }
            if follower.log == leader.log {
                break;
            }
            assert!(rounds <= 3, "fast backtracking took too many rounds ({rounds})");
        }

        assert_eq!(follower.log, leader.log);
        assert!(rounds <= 3, "expected <= 3 rounds, took {rounds}");
    }

    #[test]
    fn figure8_rule_blocks_prior_term_commit_unless_bug_enabled() {
        let make_leader = |figure8: bool| {
            let persisted = PersistentState {
                current_term: 2,
                voted_for: Some(0),
                log: vec![make_entry(1, 1), make_entry(2, 2)],
            };
            let bugs = BugConfig {
                figure8,
                ..BugConfig::default()
            };
            let mut node = RaftNode::new(0, vec![0, 1, 2, 3, 4], persisted, bugs, 9);
            node.role = Role::Leader;
            node.leader_id = Some(0);
            for peer in 1..5 {
                node.next_index.insert(peer, 3);
                node.match_index.insert(peer, 0);
            }
            node
        };

        // Prior-term entry 1 replicated on majority {0, 1, 2}, current-term entry 2 only on {0}.
        let mut safe = make_leader(false);
        safe.step(Input::Message {
            from: 1,
            rpc: RaftRpc::AppendEntriesReply {
                term: 2,
                success: true,
                match_index: 1,
                conflict_term: None,
                conflict_index: 0,
                read_round: 0,
            },
        });
        safe.step(Input::Message {
            from: 2,
            rpc: RaftRpc::AppendEntriesReply {
                term: 2,
                success: true,
                match_index: 1,
                conflict_term: None,
                conflict_index: 0,
                read_round: 0,
            },
        });
        assert_eq!(
            safe.commit_index, 0,
            "strict Raft must NOT commit prior-term entry by count alone"
        );

        // Once current-term entry 2 reaches majority {0, 1, 2}, commit advances to 2.
        safe.step(Input::Message {
            from: 1,
            rpc: RaftRpc::AppendEntriesReply {
                term: 2,
                success: true,
                match_index: 2,
                conflict_term: None,
                conflict_index: 0,
                read_round: 0,
            },
        });
        safe.step(Input::Message {
            from: 2,
            rpc: RaftRpc::AppendEntriesReply {
                term: 2,
                success: true,
                match_index: 2,
                conflict_term: None,
                conflict_index: 0,
                read_round: 0,
            },
        });
        assert_eq!(safe.commit_index, 2);

        // Bug 1 (figure8 = true) commits prior-term entry 1 immediately on majority count.
        let mut buggy = make_leader(true);
        buggy.step(Input::Message {
            from: 1,
            rpc: RaftRpc::AppendEntriesReply {
                term: 2,
                success: true,
                match_index: 1,
                conflict_term: None,
                conflict_index: 0,
                read_round: 0,
            },
        });
        buggy.step(Input::Message {
            from: 2,
            rpc: RaftRpc::AppendEntriesReply {
                term: 2,
                success: true,
                match_index: 1,
                conflict_term: None,
                conflict_index: 0,
                read_round: 0,
            },
        });
        assert_eq!(buggy.commit_index, 1);
    }

    #[test]
    fn duplicate_stale_append_entries_never_truncates_matching_suffix() {
        let persisted = PersistentState {
            current_term: 2,
            voted_for: None,
            log: vec![make_entry(1, 2), make_entry(2, 2), make_entry(3, 2)],
        };
        let mut follower = RaftNode::new(1, vec![0, 1, 2], persisted, BugConfig::default(), 4);
        let eff = follower.step(Input::Message {
            from: 0,
            rpc: RaftRpc::AppendEntries {
                term: 2,
                leader_id: 0,
                prev_log_index: 0,
                prev_log_term: 0,
                entries: vec![make_entry(1, 2)],
                leader_commit: 0,
                read_round: 0,
            },
        });
        assert_eq!(follower.log.last_log_index(), 3);
        assert!(eff.iter().any(|e| matches!(
            e,
            Effect::Send {
                rpc: RaftRpc::AppendEntriesReply {
                    success: true,
                    match_index: 1,
                    ..
                },
                ..
            }
        )));
    }

    #[test]
    fn unordered_commit_skips_prefix_check_and_mutates_kv() {
        let bugs = BugConfig {
            unordered_commit: true,
            ..BugConfig::default()
        };
        let mut buggy = RaftNode::new(1, vec![0, 1, 2], empty_state(), bugs, 8);
        let eff = buggy.step(Input::Message {
            from: 0,
            rpc: RaftRpc::AppendEntries {
                term: 1,
                leader_id: 0,
                prev_log_index: 5, // huge gap on empty follower log
                prev_log_term: 1,
                entries: vec![make_entry(6, 1)],
                leader_commit: 6,
                read_round: 0,
            },
        });
        assert_eq!(buggy.kv.get("k0").map(String::as_str), Some("v6"));
        assert_eq!(buggy.last_applied, 6);
        assert!(eff.iter().any(|e| matches!(
            e,
            Effect::Send {
                rpc: RaftRpc::AppendEntriesReply {
                    success: true,
                    match_index: 6,
                    ..
                },
                ..
            }
        )));
    }

    #[test]
    fn read_index_waits_for_quorum_and_noop_while_stale_bug_bypasses() {
        let mut leader = RaftNode::new(0, vec![0, 1, 2], empty_state(), BugConfig::default(), 21);
        leader.current_term = 1;
        leader.voted_for = Some(0);
        leader.become_leader(&mut Vec::new());
        assert_eq!(leader.leader_noop_index, 1);

        // Client Get arrives before no-op commits: must NOT reply yet, must broadcast read_round=1.
        let eff = leader.step(Input::ClientRequest {
            req_id: 77,
            client_id: 10,
            cmd: KvCommand::Get { key: "k0".into() },
        });
        assert!(
            !eff.iter().any(|e| matches!(e, Effect::ClientReply { .. })),
            "ReadIndex must not reply before quorum ack and noop commit"
        );
        assert!(eff.iter().any(|e| matches!(
            e,
            Effect::Send {
                rpc: RaftRpc::AppendEntries { read_round: 1, .. },
                ..
            }
        )));

        // Follower 1 acks read_round=1 with match_index=0 (log behind): read_round quorum met,
        // but noop (index 1) not yet applied -> still must wait!
        let eff_behind = leader.step(Input::Message {
            from: 1,
            rpc: RaftRpc::AppendEntriesReply {
                term: 1,
                success: false,
                match_index: 0,
                conflict_term: None,
                conflict_index: 1,
                read_round: 1,
            },
        });
        assert!(
            !eff_behind.iter().any(|e| matches!(e, Effect::ClientReply { .. })),
            "ReadIndex must wait until last_applied >= leader_noop_index"
        );

        // Once follower 1 replicates index 1, noop commits/applies and Get resolves cleanly!
        let eff_ready = leader.step(Input::Message {
            from: 1,
            rpc: RaftRpc::AppendEntriesReply {
                term: 1,
                success: true,
                match_index: 1,
                conflict_term: None,
                conflict_index: 0,
                read_round: 1,
            },
        });
        assert_eq!(leader.last_applied, 1);
        assert!(leader.kv.is_empty(), "no-op sentinel must not mutate KV");
        assert!(eff_ready.iter().any(|e| matches!(
            e,
            Effect::ClientReply {
                req_id: 77,
                client_id: 10,
                result: KvResult::Value(None),
            }
        )));

        // Bug 2 (stale_leader_read) replies immediately without sending AppendEntries.
        let bugs = BugConfig {
            stale_leader_read: true,
            ..BugConfig::default()
        };
        let mut buggy = RaftNode::new(0, vec![0, 1, 2], empty_state(), bugs, 21);
        buggy.role = Role::Leader;
        buggy.leader_id = Some(0);
        buggy.kv.insert("k0".into(), "stale".into());
        let buggy_eff = buggy.step(Input::ClientRequest {
            req_id: 88,
            client_id: 10,
            cmd: KvCommand::Get { key: "k0".into() },
        });
        assert!(!buggy_eff.iter().any(|e| matches!(e, Effect::Send { .. })));
        assert!(buggy_eff.iter().any(|e| matches!(
            e,
            Effect::ClientReply {
                req_id: 88,
                client_id: 10,
                result: KvResult::Value(Some(v)),
            } if v == "stale"
        )));
    }

    #[test]
    fn cas_swaps_conditionally_and_step_down_aborts_pending_requests() {
        let mut leader = RaftNode::new(0, vec![0, 1, 2], empty_state(), BugConfig::default(), 5);
        leader.current_term = 1;
        leader.become_leader(&mut Vec::new());

        // Commit Put(k0=v1) at index 2.
        let _ = leader.step(Input::ClientRequest {
            req_id: 1,
            client_id: 100,
            cmd: KvCommand::Put {
                key: "k0".into(),
                value: "v1".into(),
            },
        });
        let put_reply = leader.step(Input::Message {
            from: 1,
            rpc: RaftRpc::AppendEntriesReply {
                term: 1,
                success: true,
                match_index: 2,
                conflict_term: None,
                conflict_index: 0,
                read_round: 0,
            },
        });
        assert!(put_reply.iter().any(|e| matches!(
            e,
            Effect::ClientReply {
                req_id: 1,
                client_id: 100,
                result: KvResult::Ok,
            }
        )));

        // Matching CAS swaps to v2.
        let _ = leader.step(Input::ClientRequest {
            req_id: 2,
            client_id: 100,
            cmd: KvCommand::Cas {
                key: "k0".into(),
                expected: Some("v1".into()),
                new_value: "v2".into(),
            },
        });
        let cas_ok = leader.step(Input::Message {
            from: 1,
            rpc: RaftRpc::AppendEntriesReply {
                term: 1,
                success: true,
                match_index: 3,
                conflict_term: None,
                conflict_index: 0,
                read_round: 0,
            },
        });
        assert!(cas_ok.iter().any(|e| matches!(
            e,
            Effect::ClientReply {
                req_id: 2,
                client_id: 100,
                result: KvResult::CasResult {
                    swapped: true,
                    current: Some(v),
                },
            } if v == "v2"
        )));

        // Failing CAS leaves value as v2.
        let _ = leader.step(Input::ClientRequest {
            req_id: 3,
            client_id: 100,
            cmd: KvCommand::Cas {
                key: "k0".into(),
                expected: Some("v1".into()),
                new_value: "v3".into(),
            },
        });
        let cas_fail = leader.step(Input::Message {
            from: 1,
            rpc: RaftRpc::AppendEntriesReply {
                term: 1,
                success: true,
                match_index: 4,
                conflict_term: None,
                conflict_index: 0,
                read_round: 0,
            },
        });
        assert!(cas_fail.iter().any(|e| matches!(
            e,
            Effect::ClientReply {
                req_id: 3,
                client_id: 100,
                result: KvResult::CasResult {
                    swapped: false,
                    current: Some(v),
                },
            } if v == "v2"
        )));

        // Pending write + pending read must abort with NotLeader when stepping down.
        let _ = leader.step(Input::ClientRequest {
            req_id: 4,
            client_id: 100,
            cmd: KvCommand::Put {
                key: "k0".into(),
                value: "v4".into(),
            },
        });
        let _ = leader.step(Input::ClientRequest {
            req_id: 5,
            client_id: 100,
            cmd: KvCommand::Get { key: "k0".into() },
        });
        let abort_eff = leader.step(Input::Message {
            from: 2,
            rpc: RaftRpc::AppendEntriesReply {
                term: 2,
                success: false,
                match_index: 0,
                conflict_term: None,
                conflict_index: 1,
                read_round: 0,
            },
        });
        let aborted: Vec<u64> = abort_eff
            .iter()
            .filter_map(|e| match e {
                Effect::ClientReply {
                    req_id,
                    result: KvResult::NotLeader { .. },
                    ..
                } => Some(*req_id),
                _ => None,
            })
            .collect();
        assert_eq!(aborted, vec![4, 5]);
    }

    #[test]
    fn duplicate_client_write_req_id_is_idempotent_across_leader_failover() {
        let mut leader = RaftNode::new(0, vec![0, 1, 2], empty_state(), BugConfig::default(), 7);
        leader.current_term = 1;
        leader.become_leader(&mut Vec::new());

        // Commit Put(k0=v1) at index 2 and Cas(k0: v1->c2) at index 3 with client_id=10, req_id=42.
        let _ = leader.step(Input::ClientRequest {
            req_id: 1,
            client_id: 10,
            cmd: KvCommand::Put {
                key: "k0".into(),
                value: "v1".into(),
            },
        });
        let _ = leader.step(Input::ClientRequest {
            req_id: 42,
            client_id: 10,
            cmd: KvCommand::Cas {
                key: "k0".into(),
                expected: Some("v1".into()),
                new_value: "c2".into(),
            },
        });
        let _ = leader.step(Input::Message {
            from: 1,
            rpc: RaftRpc::AppendEntriesReply {
                term: 1,
                success: true,
                match_index: 3,
                conflict_term: None,
                conflict_index: 0,
                read_round: 0,
            },
        });
        assert_eq!(leader.kv.get("k0").map(String::as_str), Some("c2"));

        // Retry of the already-committed (client_id=10, req_id=42) returns the cached swap result
        // without appending a duplicate log entry or returning swapped=false.
        let retry_eff = leader.step(Input::ClientRequest {
            req_id: 42,
            client_id: 10,
            cmd: KvCommand::Cas {
                key: "k0".into(),
                expected: Some("v1".into()),
                new_value: "c2".into(),
            },
        });
        assert_eq!(leader.log.last_log_index(), 3);
        assert!(retry_eff.iter().any(|e| matches!(
            e,
            Effect::ClientReply {
                req_id: 42,
                client_id: 10,
                result: KvResult::CasResult {
                    swapped: true,
                    current: Some(v),
                },
            } if v == "c2"
        )));

        // Replaying a log that already holds a duplicate entry (simulating pre-reply failover)
        // must also skip double-applying the command.
        let persisted = PersistentState {
            current_term: 2,
            voted_for: Some(0),
            log: vec![
                LogEntry {
                    index: 1,
                    term: 1,
                    req_id: 1,
                    client_id: 10,
                    cmd: KvCommand::Put {
                        key: "k0".into(),
                        value: "v1".into(),
                    },
                },
                LogEntry {
                    index: 2,
                    term: 1,
                    req_id: 42,
                    client_id: 10,
                    cmd: KvCommand::Cas {
                        key: "k0".into(),
                        expected: Some("v1".into()),
                        new_value: "c2".into(),
                    },
                },
                LogEntry {
                    index: 3,
                    term: 2,
                    req_id: 42,
                    client_id: 10,
                    cmd: KvCommand::Cas {
                        key: "k0".into(),
                        expected: Some("v1".into()),
                        new_value: "c2".into(),
                    },
                },
            ],
        };
        let mut replayed = RaftNode::new(0, vec![0, 1, 2], persisted, BugConfig::default(), 9);
        replayed.role = Role::Leader;
        replayed.leader_id = Some(0);
        replayed.pending_writes.insert(3, (2, 42, 10));
        replayed.commit_index = 3;
        let mut out = Vec::new();
        replayed.apply_committed_entries(&mut out);
        assert!(out.iter().any(|e| matches!(
            e,
            Effect::ClientReply {
                req_id: 42,
                client_id: 10,
                result: KvResult::CasResult {
                    swapped: true,
                    current: Some(v),
                },
            } if v == "c2"
        )));
    }

    #[test]
    fn figure8_become_leader_omits_noop_sentinel() {
        let persisted = PersistentState {
            current_term: 2,
            voted_for: Some(0),
            log: vec![make_entry(1, 1)],
        };
        let bugs = BugConfig {
            figure8: true,
            ..BugConfig::default()
        };
        let mut buggy = RaftNode::new(0, vec![0, 1, 2], persisted.clone(), bugs, 13);
        buggy.become_leader(&mut Vec::new());
        assert_eq!(buggy.leader_noop_index, 1);
        assert_eq!(buggy.log.last_log_index(), 1);

        let mut safe = RaftNode::new(0, vec![0, 1, 2], persisted, BugConfig::default(), 13);
        safe.become_leader(&mut Vec::new());
        assert_eq!(safe.leader_noop_index, 2);
        assert_eq!(safe.log.last_log_index(), 2);
    }
}
