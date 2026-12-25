//! Closed-loop small-keyspace KV client workload tracking `OpRecord` intervals.

use raft_core::{KvCommand, KvResult, NodeId, OpRecord};
use rand::Rng;
use rand_chacha::ChaCha8Rng;
use std::collections::BTreeMap;

/// Default high-contention keyspace (`k0..k3`) for linearizability verification (`ADR-003`).
pub const DEFAULT_KEYS: [&str; 4] = ["k0", "k1", "k2", "k3"];
/// Backoff before retrying a `NotLeader` reply so leaderless periods do not spin.
pub const NOT_LEADER_RETRY_DELAY_NS: u64 = 50_000_000;

/// Action emitted by [`ClientWorkload`] back to the simulation runner.
#[derive(Debug, Clone)]
pub enum ClientAction {
    /// Submit `cmd` to `target` with unique attempt ID `req_id` belonging to `op_id`.
    SendRequest {
        target: NodeId,
        req_id: u64,
        op_id: u64,
        client_id: u64,
        cmd: KvCommand,
        delay_ns: u64,
    },
    /// Schedule a timeout check for `(client_id, timeout_id)` after `timeout_ns`.
    ScheduleTimeout {
        client_id: u64,
        timeout_id: u64,
        delay_ns: u64,
    },
    /// Schedule the next think-time wakeup for `client_id`.
    ScheduleThink { client_id: u64, delay_ns: u64 },
}

/// Completed or timed-out client operation metadata emitted for trace observers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientOpEvent {
    pub op_id: u64,
    pub client_id: u64,
    pub target: NodeId,
    pub summary: String,
}

/// Active attempt owned by a single closed-loop client.
#[derive(Debug, Clone)]
struct InFlightOp {
    op_id: u64,
    req_id: u64,
    timeout_id: u64,
    key: String,
    cmd: KvCommand,
    target: NodeId,
    deadline_ns: u64,
}

/// Closed-loop multi-client workload driver recording full [`OpRecord`] history.
///
/// Clients keep at most one logical operation in flight at a time, redirect on
/// `KvResult::NotLeader { leader_hint }`, and finalize timed-out operations as
/// indeterminate (`complete_ns: None`, `result: None`) per `GOTCHA-002`.
#[derive(Debug, Clone)]
pub struct ClientWorkload {
    node_count: u32,
    client_count: u32,
    think_ns: u64,
    timeout_ns: u64,
    keys: Vec<String>,
    next_op_id: u64,
    next_req_id: u64,
    next_timeout_id: u64,
    leader_hint: Option<NodeId>,
    last_known_values: BTreeMap<String, String>,
    in_flight: BTreeMap<u64, InFlightOp>,
    req_to_client: BTreeMap<u64, u64>,
    history: Vec<OpRecord>,
    op_index: BTreeMap<u64, usize>,
    stopped: bool,
}

impl ClientWorkload {
    /// Creates a new workload generator with `client_count` closed-loop clients (`1..=client_count`).
    pub fn new(node_count: u32, client_count: u32, think_ns: u64, timeout_ns: u64) -> Self {
        Self {
            node_count: node_count.max(1),
            client_count,
            think_ns,
            timeout_ns,
            keys: DEFAULT_KEYS.iter().map(|k| (*k).to_string()).collect(),
            next_op_id: 1,
            next_req_id: 1,
            next_timeout_id: 1,
            leader_hint: None,
            last_known_values: BTreeMap::new(),
            in_flight: BTreeMap::new(),
            req_to_client: BTreeMap::new(),
            history: Vec::new(),
            op_index: BTreeMap::new(),
            stopped: false,
        }
    }

    /// Returns the IDs of all closed-loop clients (`1..=client_count`, avoiding internal `0`).
    pub fn client_ids(&self) -> Vec<u64> {
        (1..=u64::from(self.client_count)).collect()
    }

    /// Stops issuing new client operations (used when entering the final heal window).
    pub fn stop(&mut self) {
        self.stopped = true;
    }

    /// Returns `true` when new workload ops have been halted.
    pub fn is_stopped(&self) -> bool {
        self.stopped
    }

    /// Returns the recorded operation history (including indeterminate timed-out ops).
    pub fn history(&self) -> &[OpRecord] {
        &self.history
    }

    /// Consumes the workload and returns its recorded [`OpRecord`] vector.
    pub fn into_history(self) -> Vec<OpRecord> {
        self.history
    }

    /// Invokes a fresh operation for `client_id` if idle and not stopped.
    pub fn on_think(
        &mut self,
        client_id: u64,
        now_ns: u64,
        rng: &mut ChaCha8Rng,
    ) -> Vec<ClientAction> {
        if self.stopped || self.in_flight.contains_key(&client_id) {
            return Vec::new();
        }
        let op_id = self.next_op_id;
        self.next_op_id += 1;
        let req_id = self.next_req_id;
        self.next_req_id += 1;
        let timeout_id = self.next_timeout_id;
        self.next_timeout_id += 1;

        let (key, cmd) = self.generate_cmd(op_id, rng);
        let target = self
            .leader_hint
            .filter(|&n| n < self.node_count)
            .unwrap_or_else(|| rng.gen_range(0..self.node_count));

        let idx = self.history.len();
        self.history.push(OpRecord {
            op_id,
            client_id,
            key: key.clone(),
            invoke_ns: now_ns,
            complete_ns: None,
            cmd: cmd.clone(),
            result: None,
        });
        self.op_index.insert(op_id, idx);

        self.in_flight.insert(
            client_id,
            InFlightOp {
                op_id,
                req_id,
                timeout_id,
                key,
                cmd: cmd.clone(),
                target,
                deadline_ns: now_ns.saturating_add(self.timeout_ns),
            },
        );
        self.req_to_client.insert(req_id, client_id);

        vec![
            ClientAction::SendRequest {
                target,
                req_id,
                op_id,
                client_id,
                cmd,
                delay_ns: 0,
            },
            ClientAction::ScheduleTimeout {
                client_id,
                timeout_id,
                delay_ns: self.timeout_ns,
            },
        ]
    }

    /// Handles a `ClientReply` from a Raft node, returning any retry or think-time actions.
    ///
    /// Returns `(Some(event), actions)` when the logical op completed,
    /// or `(None, actions)` for stale replies or `NotLeader` redirects.
    pub fn on_reply(
        &mut self,
        from_node: NodeId,
        req_id: u64,
        result: KvResult,
        now_ns: u64,
        rng: &mut ChaCha8Rng,
    ) -> (Option<ClientOpEvent>, Vec<ClientAction>) {
        let Some(client_id) = self.req_to_client.remove(&req_id) else {
            return (None, Vec::new());
        };
        let Some(active) = self.in_flight.get(&client_id).cloned() else {
            return (None, Vec::new());
        };
        if active.req_id != req_id {
            return (None, Vec::new());
        }

        if let KvResult::NotLeader { leader_hint } = result {
            let next_target = match leader_hint.filter(|&n| n < self.node_count && n != from_node) {
                Some(hint) => {
                    self.leader_hint = Some(hint);
                    hint
                }
                None => {
                    if self.leader_hint == Some(from_node) {
                        self.leader_hint = None;
                    }
                    (from_node + 1) % self.node_count
                }
            };

            if self.stopped || now_ns >= active.deadline_ns {
                self.in_flight.remove(&client_id);
                return (None, self.maybe_schedule_think(client_id, rng));
            }

            // Keep req_id stable across retries of the same logical op_id so Raft deduplicates writes (GOTCHA-010).
            let new_timeout_id = self.next_timeout_id;
            self.next_timeout_id += 1;
            let remaining_ns = active.deadline_ns.saturating_sub(now_ns).max(1);
            let retry_delay = NOT_LEADER_RETRY_DELAY_NS.min(remaining_ns);

            if let Some(slot) = self.in_flight.get_mut(&client_id) {
                slot.timeout_id = new_timeout_id;
                slot.target = next_target;
            }
            self.req_to_client.insert(active.req_id, client_id);

            let actions = vec![
                ClientAction::SendRequest {
                    target: next_target,
                    req_id: active.req_id,
                    op_id: active.op_id,
                    client_id,
                    cmd: active.cmd,
                    delay_ns: retry_delay,
                },
                ClientAction::ScheduleTimeout {
                    client_id,
                    timeout_id: new_timeout_id,
                    delay_ns: remaining_ns,
                },
            ];
            return (None, actions);
        }

        // Definite reply: record completion timestamp and update optimistic hints.
        self.leader_hint = Some(from_node);
        self.in_flight.remove(&client_id);
        self.update_value_hints(&active.key, &active.cmd, &result);

        let summary = format_result_summary(&active.cmd, &result);
        if let Some(&idx) = self.op_index.get(&active.op_id) {
            let rec = &mut self.history[idx];
            rec.complete_ns = Some(now_ns);
            rec.result = Some(result);
        }

        (
            Some(ClientOpEvent {
                op_id: active.op_id,
                client_id,
                target: active.target,
                summary,
            }),
            self.maybe_schedule_think(client_id, rng),
        )
    }

    /// Handles a client timeout event, leaving `complete_ns = None` / `result = None`.
    pub fn on_timeout(
        &mut self,
        client_id: u64,
        timeout_id: u64,
        rng: &mut ChaCha8Rng,
    ) -> (Option<ClientOpEvent>, Vec<ClientAction>) {
        let Some(active) = self.in_flight.get(&client_id).cloned() else {
            return (None, Vec::new());
        };
        if active.timeout_id != timeout_id {
            return (None, Vec::new());
        }

        self.in_flight.remove(&client_id);
        self.req_to_client.remove(&active.req_id);
        if self.leader_hint == Some(active.target) {
            self.leader_hint = None;
        }
        let summary = format!("Timeout({})", format_cmd_summary(&active.cmd));
        (
            Some(ClientOpEvent {
                op_id: active.op_id,
                client_id,
                target: active.target,
                summary,
            }),
            self.maybe_schedule_think(client_id, rng),
        )
    }

    fn maybe_schedule_think(
        &self,
        client_id: u64,
        rng: &mut ChaCha8Rng,
    ) -> Vec<ClientAction> {
        if self.stopped {
            return Vec::new();
        }
        let min_delay = self.think_ns / 2;
        let max_delay = self.think_ns.saturating_add(min_delay).max(min_delay + 1);
        let delay_ns = rng.gen_range(min_delay..=max_delay);
        vec![ClientAction::ScheduleThink {
            client_id,
            delay_ns,
        }]
    }

    fn generate_cmd(&self, op_id: u64, rng: &mut ChaCha8Rng) -> (String, KvCommand) {
        let key = self.keys[rng.gen_range(0..self.keys.len())].clone();
        let roll: u8 = rng.gen_range(0..100);
        let cmd = if roll < 40 {
            KvCommand::Put {
                key: key.clone(),
                value: format!("v{op_id}"),
            }
        } else if roll < 75 {
            KvCommand::Get { key: key.clone() }
        } else {
            let expected = match rng.gen_range(0..3) {
                0 => self.last_known_values.get(&key).cloned(),
                1 => None,
                _ => Some(format!("stale{}", rng.gen_range(0..4))),
            };
            KvCommand::Cas {
                key: key.clone(),
                expected,
                new_value: format!("c{op_id}"),
            }
        };
        (key, cmd)
    }

    fn update_value_hints(&mut self, key: &str, cmd: &KvCommand, result: &KvResult) {
        match (cmd, result) {
            (KvCommand::Put { value, .. }, KvResult::Ok) => {
                self.last_known_values.insert(key.to_string(), value.clone());
            }
            (KvCommand::Get { .. }, KvResult::Value(Some(val))) => {
                self.last_known_values.insert(key.to_string(), val.clone());
            }
            (KvCommand::Get { .. }, KvResult::Value(None)) => {
                self.last_known_values.remove(key);
            }
            (KvCommand::Cas { .. }, KvResult::CasResult { current: Some(val), .. }) => {
                self.last_known_values.insert(key.to_string(), val.clone());
            }
            (KvCommand::Cas { .. }, KvResult::CasResult { current: None, .. }) => {
                self.last_known_values.remove(key);
            }
            _ => {}
        }
    }
}

/// Compact human-readable description of a [`KvCommand`] for trace viewers.
pub fn format_cmd_summary(cmd: &KvCommand) -> String {
    match cmd {
        KvCommand::Put { key, value } => format!("Put({key}={value})"),
        KvCommand::Get { key } => format!("Get({key})"),
        KvCommand::Cas {
            key,
            expected,
            new_value,
        } => {
            let exp = expected.as_deref().unwrap_or("None");
            format!("Cas({key}: {exp}->{new_value})")
        }
    }
}

/// Compact human-readable description of a completed [`KvResult`].
pub fn format_result_summary(cmd: &KvCommand, result: &KvResult) -> String {
    match result {
        KvResult::Ok => format!("{} => Ok", format_cmd_summary(cmd)),
        KvResult::Value(v) => format!("{} => {:?}", format_cmd_summary(cmd), v),
        KvResult::CasResult { swapped, current } => {
            format!("{} => swapped={swapped} cur={current:?}", format_cmd_summary(cmd))
        }
        KvResult::NotLeader { leader_hint } => format!("NotLeader({leader_hint:?})"),
        KvResult::Error(msg) => format!("Error({msg})"),
    }
}
