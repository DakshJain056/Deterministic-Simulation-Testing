//! Integrated deterministic Raft cluster runner combining `EventQueue`, `VirtualNetwork`,
//! `VirtualDisk`, `ChaosProfile` fault schedules, `ClientWorkload`, and the heal window.

use crate::chaos::{
    generate_fault_schedule, is_fault_enabled, ChaosAction, ChaosProfile, ScheduledFault,
    HEAL_WINDOW_NS,
};
use crate::client::{format_cmd_summary, ClientAction, ClientWorkload};
use crate::disk::VirtualDisk;
use crate::kernel::EventQueue;
use crate::network::{NetworkConfig, VirtualNetwork};
use raft_core::{
    BugConfig, Effect, Input, KvCommand, KvResult, NodeId, NodeSnapshot, OpRecord, RaftNode,
    RaftRpc, Role, TimerKind, ViolationReport,
};
use rand::Rng;
use std::collections::BTreeSet;

/// Salt mixed into restarted node seeds so rebooted timers diverge deterministically.
const RESTART_SEED_SALT: u64 = 0x51A7_E7E1_D00D_1234;
/// Dedicated client ID used by the heal-window liveness probe `Put`.
const HEAL_PROBE_CLIENT_ID: u64 = u64::MAX;
/// Initial request ID range reserved for heal-window liveness probes.
const HEAL_PROBE_REQ_BASE: u64 = 1_000_000_000_000;
/// Maximum virtual time allowed for trailing heartbeats to converge logs after heal `Put`.
const HEAL_FLUSH_NS: u64 = 1_500_000_000;
/// Delay between heal-window probe retries while waiting for election stabilization.
const HEAL_RETRY_DELAY_NS: u64 = 100_000_000;

/// Configuration for a single deterministic cluster simulation run.
#[derive(Debug, Clone)]
pub struct SimConfig {
    pub seed: u64,
    pub profile: ChaosProfile,
    pub bugs: BugConfig,
    pub node_count: u32,
    pub duration_ns: u64,
    pub client_count: u32,
    pub client_think_ns: u64,
    pub client_timeout_ns: u64,
    /// Fault IDs skipped without altering RNG or other fault timestamps (used by `--shrink`).
    pub disabled_faults: BTreeSet<usize>,
}

impl SimConfig {
    /// Creates a standard 5-node, 30-second configuration for `seed` and `profile`.
    pub fn new(seed: u64, profile: ChaosProfile, bugs: BugConfig) -> Self {
        Self {
            seed,
            profile,
            bugs,
            node_count: 5,
            duration_ns: 30_000_000_000,
            client_count: 3,
            client_think_ns: 40_000_000,
            client_timeout_ns: 1_000_000_000,
            disabled_faults: BTreeSet::new(),
        }
    }
}

/// Optional observer hook allowing `oracle` (`T07`–`T09`) to inspect every step and record traces
/// without introducing a cyclic dependency between `sim-kernel` and `oracle`.
pub trait SimObserver {
    fn on_rpc_sent(
        &mut self,
        _timestamp_ns: u64,
        _from: NodeId,
        _to: NodeId,
        _rpc: &RaftRpc,
        _delivered_ns: Option<u64>,
        _dropped: bool,
    ) {
    }

    fn on_node_crash(&mut self, _timestamp_ns: u64, _node: NodeId, _crashed: bool) {}

    fn on_partition_change(&mut self, _timestamp_ns: u64, _blocked_links: &[(NodeId, NodeId)]) {}

    fn on_client_op(
        &mut self,
        _timestamp_ns: u64,
        _op_id: u64,
        _client_id: u64,
        _phase: &str,
        _target_node: NodeId,
        _summary: &str,
    ) {
    }

    /// Invoked after every processed event; returning `Err(report)` aborts the run immediately.
    fn on_step_complete(
        &mut self,
        _timestamp_ns: u64,
        _nodes: &[RaftNode],
        _crashed: &BTreeSet<NodeId>,
    ) -> Result<(), ViolationReport> {
        Ok(())
    }
}

impl SimObserver for () {}

/// Complete summary of a finished simulation run.
#[derive(Debug, Clone)]
pub struct SimOutcome {
    pub seed: u64,
    pub profile: ChaosProfile,
    pub duration_ns: u64,
    pub blake3_hash: String,
    pub events_processed: u64,
    pub scheduled_faults: Vec<ScheduledFault>,
    pub faults_applied: usize,
    pub history: Vec<OpRecord>,
    pub final_snapshots: Vec<NodeSnapshot>,
    pub heal_leader: Option<NodeId>,
    pub heal_put_committed: bool,
    pub logs_converged: bool,
    pub liveness_error: Option<String>,
    pub violation: Option<ViolationReport>,
}

#[derive(Debug, Clone)]
enum SimPayload {
    NodeInput {
        node: NodeId,
        /// Matches `node_epoch[node]` for `TimerFired` so pre-crash timers never collide on restart.
        timer_epoch: Option<u64>,
        input: Input,
    },
    ClientThink { client_id: u64 },
    ClientTimeout { client_id: u64, timeout_id: u64 },
    ChaosFault { fault_id: usize, action: ChaosAction },
    /// Short power-cycle reboot triggered after a bug-agnostic dirty-disk crash (`has_pending()`).
    DirtyReboot { node: NodeId },
    BeginHeal,
    HealProbeTick,
    CheckHealDone,
    SimEnd,
}

/// Runs a full single-seed simulation with no external observer attached.
pub fn run_simulation(config: &SimConfig) -> SimOutcome {
    let mut observer = ();
    run_simulation_with_observer(config, &mut observer)
}

/// Runs a full single-seed simulation, invoking `observer` on network, fault, client, and step events.
pub fn run_simulation_with_observer<O: SimObserver>(
    config: &SimConfig,
    observer: &mut O,
) -> SimOutcome {
    let all_ids: Vec<NodeId> = (0..config.node_count).collect();
    let disks: Vec<VirtualDisk> = (0..config.node_count).map(|_| VirtualDisk::new()).collect();
    let nodes: Vec<RaftNode> = all_ids
        .iter()
        .map(|&id| {
            RaftNode::new(
                id,
                all_ids.clone(),
                disks[id as usize].recover(),
                config.bugs,
                config.seed,
            )
        })
        .collect();
    let network = VirtualNetwork::new(config.profile.base_network_config());
    let scheduled_faults = generate_fault_schedule(
        config.seed,
        config.profile,
        config.node_count,
        config.duration_ns,
    );
    let client = ClientWorkload::new(
        config.node_count,
        config.client_count,
        config.client_think_ns,
        config.client_timeout_ns,
    );

    let mut runner = SimRunner {
        config,
        all_ids,
        queue: EventQueue::new(config.seed),
        network,
        disks,
        nodes,
        crashed: BTreeSet::new(),
        node_epoch: vec![0; config.node_count as usize],
        restart_counts: vec![0; config.node_count as usize],
        clock_scale: vec![1.0; config.node_count as usize],
        client,
        faults_applied: 0,
        events_processed: 0,
        in_heal: false,
        heal_put_req_id: None,
        heal_put_committed: false,
        heal_probe_seq: 0,
        heal_probe_target: 0,
        heal_flush_scheduled: false,
        violation: None,
    };

    runner.bootstrap(&scheduled_faults);

    while let Some(ev) = runner.queue.pop_next() {
        runner.record_event_hash(ev.timestamp_ns, ev.seq_id, &ev.payload);
        runner.events_processed += 1;

        let should_stop = runner.dispatch(ev.payload, observer);
        if should_stop {
            break;
        }
        if let Err(report) =
            observer.on_step_complete(runner.queue.now_ns(), &runner.nodes, &runner.crashed)
        {
            runner.violation = Some(report);
            break;
        }
    }

    let (heal_leader, logs_converged, liveness_error) = runner.evaluate_liveness();
    let final_snapshots = runner.nodes.iter().map(RaftNode::snapshot).collect();

    SimOutcome {
        seed: config.seed,
        profile: config.profile,
        duration_ns: runner.queue.now_ns(),
        blake3_hash: runner.queue.finish_hash(),
        events_processed: runner.events_processed,
        scheduled_faults,
        faults_applied: runner.faults_applied,
        history: runner.client.into_history(),
        final_snapshots,
        heal_leader,
        heal_put_committed: runner.heal_put_committed,
        logs_converged,
        liveness_error,
        violation: runner.violation,
    }
}

struct SimRunner<'a> {
    config: &'a SimConfig,
    all_ids: Vec<NodeId>,
    queue: EventQueue<SimPayload>,
    network: VirtualNetwork,
    disks: Vec<VirtualDisk>,
    nodes: Vec<RaftNode>,
    crashed: BTreeSet<NodeId>,
    node_epoch: Vec<u64>,
    restart_counts: Vec<u64>,
    clock_scale: Vec<f64>,
    client: ClientWorkload,
    faults_applied: usize,
    events_processed: u64,
    in_heal: bool,
    heal_put_req_id: Option<u64>,
    heal_put_committed: bool,
    heal_probe_seq: u64,
    heal_probe_target: NodeId,
    heal_flush_scheduled: bool,
    violation: Option<ViolationReport>,
}

impl<'a> SimRunner<'a> {
    fn bootstrap(&mut self, scheduled_faults: &[ScheduledFault]) {
        let mut dummy_observer = ();
        for id in 0..self.config.node_count {
            let effects = self.nodes[id as usize].start();
            self.apply_effects(id, effects, &mut dummy_observer);
        }

        // Schedule all enabled chaos faults; disabled faults stay out of the queue without shifting IDs.
        for fault in scheduled_faults {
            if is_fault_enabled(fault.fault_id, &self.config.disabled_faults) {
                self.queue.schedule(
                    fault.timestamp_ns,
                    SimPayload::ChaosFault {
                        fault_id: fault.fault_id,
                        action: fault.action.clone(),
                    },
                );
            }
        }

        // Stagger initial client invocations deterministically.
        for client_id in self.client.client_ids() {
            let delay = self.queue.rng().gen_range(250_000_000..=600_000_000);
            self.queue.schedule(delay, SimPayload::ClientThink { client_id });
        }

        let heal_start_ns = self.config.duration_ns.saturating_sub(HEAL_WINDOW_NS);
        self.queue.schedule(heal_start_ns, SimPayload::BeginHeal);
        self.queue.schedule(self.config.duration_ns, SimPayload::SimEnd);
    }

    fn dispatch<O: SimObserver>(&mut self, payload: SimPayload, observer: &mut O) -> bool {
        match payload {
            SimPayload::NodeInput {
                node,
                timer_epoch,
                input,
            } => {
                if self.crashed.contains(&node) {
                    return false;
                }
                if let Some(epoch) = timer_epoch {
                    if epoch != self.node_epoch[node as usize] {
                        return false;
                    }
                }
                let effects = self.nodes[node as usize].step(input);
                self.apply_effects(node, effects, observer);
                // Bug-agnostic dirty-disk power-loss fault: clean Raft always fsyncs before returning
                // from step(), so this never fires (nor draws RNG) unless a node leaves pending writes.
                if !self.in_heal
                    && matches!(
                        self.config.profile,
                        ChaosProfile::CrashRecovery | ChaosProfile::Apocalypse
                    )
                    && self.disks[node as usize].has_pending()
                    && !self.crashed.contains(&node)
                    && self.crashed.len() < 2
                    && self.queue.rng().gen_bool(0.5)
                {
                    let reboot_delay_ns = self.queue.rng().gen_range(40..=150) * 1_000_000;
                    self.apply_chaos_action(ChaosAction::CrashNode { node }, observer);
                    self.queue
                        .schedule(reboot_delay_ns, SimPayload::DirtyReboot { node });
                }
                false
            }
            SimPayload::ClientThink { client_id } => {
                let now = self.queue.now_ns();
                let actions = self.client.on_think(client_id, now, self.queue.rng());
                self.apply_client_actions(actions, observer);
                false
            }
            SimPayload::ClientTimeout {
                client_id,
                timeout_id,
            } => {
                let now = self.queue.now_ns();
                let (trace_info, actions) =
                    self.client
                        .on_timeout(client_id, timeout_id, self.queue.rng());
                if let Some(ev) = trace_info {
                    observer.on_client_op(
                        now,
                        ev.op_id,
                        ev.client_id,
                        "Timeout",
                        ev.target,
                        &ev.summary,
                    );
                }
                self.apply_client_actions(actions, observer);
                false
            }
            SimPayload::ChaosFault { fault_id: _, action } => {
                if !self.in_heal {
                    self.apply_chaos_action(action, observer);
                    self.faults_applied += 1;
                }
                false
            }
            SimPayload::DirtyReboot { node } => {
                if !self.in_heal && self.crashed.remove(&node) {
                    self.restart_node(node, observer);
                }
                false
            }
            SimPayload::BeginHeal => {
                self.begin_heal(observer);
                false
            }
            SimPayload::HealProbeTick => {
                if !self.heal_put_committed {
                    self.send_heal_probe(observer);
                }
                false
            }
            SimPayload::CheckHealDone => true,
            SimPayload::SimEnd => true,
        }
    }

    fn apply_effects<O: SimObserver>(
        &mut self,
        from: NodeId,
        effects: Vec<Effect>,
        observer: &mut O,
    ) {
        let now = self.queue.now_ns();
        for eff in effects {
            match eff {
                Effect::Send { to, rpc } => {
                    let delays = self.network.route_message(from, to, self.queue.rng());
                    if delays.is_empty() {
                        observer.on_rpc_sent(now, from, to, &rpc, None, true);
                    } else {
                        for delay in delays {
                            let delivered_ns = now.saturating_add(delay);
                            observer.on_rpc_sent(now, from, to, &rpc, Some(delivered_ns), false);
                            self.queue.schedule(
                                delay,
                                SimPayload::NodeInput {
                                    node: to,
                                    timer_epoch: None,
                                    input: Input::Message {
                                        from,
                                        rpc: rpc.clone(),
                                    },
                                },
                            );
                        }
                    }
                }
                Effect::SetTimer {
                    timer_id,
                    kind,
                    delay_ns,
                } => {
                    let scale = self.clock_scale[from as usize];
                    let scaled = ((delay_ns as f64) * scale).round().max(1.0) as u64;
                    let epoch = self.node_epoch[from as usize];
                    self.queue.schedule(
                        scaled,
                        SimPayload::NodeInput {
                            node: from,
                            timer_epoch: Some(epoch),
                            input: Input::TimerFired { timer_id, kind },
                        },
                    );
                }
                Effect::Persist { state } => {
                    self.disks[from as usize].persist(state);
                }
                Effect::Fsync => {
                    self.disks[from as usize].fsync();
                }
                Effect::ClientReply {
                    req_id,
                    client_id,
                    result,
                } => {
                    if client_id == HEAL_PROBE_CLIENT_ID {
                        self.handle_heal_probe_reply(req_id, result, observer);
                        continue;
                    }
                    let (trace_info, actions) =
                        self.client
                            .on_reply(from, req_id, result, now, self.queue.rng());
                    if let Some(ev) = trace_info {
                        observer.on_client_op(
                            now,
                            ev.op_id,
                            ev.client_id,
                            "Complete",
                            ev.target,
                            &ev.summary,
                        );
                    }
                    self.apply_client_actions(actions, observer);
                }
            }
        }
    }

    fn apply_client_actions<O: SimObserver>(
        &mut self,
        actions: Vec<ClientAction>,
        observer: &mut O,
    ) {
        let now = self.queue.now_ns();
        for action in actions {
            match action {
                ClientAction::SendRequest {
                    target,
                    req_id,
                    op_id,
                    client_id,
                    cmd,
                    delay_ns,
                } => {
                    if delay_ns == 0 {
                        observer.on_client_op(
                            now,
                            op_id,
                            client_id,
                            "Invoke",
                            target,
                            &format_cmd_summary(&cmd),
                        );
                    }
                    self.queue.schedule(
                        delay_ns,
                        SimPayload::NodeInput {
                            node: target,
                            timer_epoch: None,
                            input: Input::ClientRequest {
                                req_id,
                                client_id,
                                cmd,
                            },
                        },
                    );
                }
                ClientAction::ScheduleTimeout {
                    client_id,
                    timeout_id,
                    delay_ns,
                } => {
                    self.queue.schedule(
                        delay_ns,
                        SimPayload::ClientTimeout {
                            client_id,
                            timeout_id,
                        },
                    );
                }
                ClientAction::ScheduleThink {
                    client_id,
                    delay_ns,
                } => {
                    self.queue
                        .schedule(delay_ns, SimPayload::ClientThink { client_id });
                }
            }
        }
    }

    fn apply_chaos_action<O: SimObserver>(&mut self, action: ChaosAction, observer: &mut O) {
        let now = self.queue.now_ns();
        match action {
            ChaosAction::IsolateLeader { fallback_node } => {
                let target = self
                    .live_leaders()
                    .first()
                    .copied()
                    .unwrap_or(fallback_node);
                self.network.partition_isolate(target, &self.all_ids);
                observer.on_partition_change(now, &self.network.blocked_links_vec());
            }
            ChaosAction::SplitCluster { group_a, group_b } => {
                self.network.heal_all();
                self.network.partition_split(&group_a, &group_b);
                observer.on_partition_change(now, &self.network.blocked_links_vec());
            }
            ChaosAction::AsymmetricPartition { from, to } => {
                self.network.block_directed(from, to);
                observer.on_partition_change(now, &self.network.blocked_links_vec());
            }
            ChaosAction::HealPartitions => {
                self.network.heal_all();
                observer.on_partition_change(now, &self.network.blocked_links_vec());
            }
            ChaosAction::CrashNode { node } => {
                if !self.crashed.contains(&node) {
                    self.crashed.insert(node);
                    self.node_epoch[node as usize] += 1;
                    self.disks[node as usize].crash();
                    observer.on_node_crash(now, node, true);
                }
            }
            ChaosAction::RestartNode { node } => {
                if self.crashed.remove(&node) {
                    self.restart_node(node, observer);
                }
            }
            ChaosAction::StartBlackhole => {
                self.network.config.blackhole_active = true;
            }
            ChaosAction::EndBlackhole => {
                self.network.config.blackhole_active = false;
            }
            ChaosAction::SetClockSkew { node, scale } => {
                if let Some(slot) = self.clock_scale.get_mut(node as usize) {
                    *slot = scale.clamp(0.25, 4.0);
                }
            }
        }
    }

    fn restart_node<O: SimObserver>(&mut self, node: NodeId, observer: &mut O) {
        let now = self.queue.now_ns();
        self.restart_counts[node as usize] += 1;
        let restart_seed = self
            .config
            .seed
            .wrapping_add(RESTART_SEED_SALT.wrapping_mul(self.restart_counts[node as usize]));
        let recovered = self.disks[node as usize].recover();
        self.nodes[node as usize] = RaftNode::new(
            node,
            self.all_ids.clone(),
            recovered,
            self.config.bugs,
            restart_seed,
        );
        observer.on_node_crash(now, node, false);
        let effects = self.nodes[node as usize].start();
        self.apply_effects(node, effects, observer);
    }

    fn begin_heal<O: SimObserver>(&mut self, observer: &mut O) {
        let now = self.queue.now_ns();
        self.in_heal = true;
        self.client.stop();

        // Restore clean, symmetric network and reset all per-node clock skews.
        self.network.heal_all();
        self.network.config = NetworkConfig::default();
        self.network.config.max_latency_ns = 5_000_000;
        self.clock_scale.fill(1.0);
        observer.on_partition_change(now, &[]);

        // Restart every crashed node deterministically.
        let to_restart: Vec<NodeId> = self.crashed.iter().copied().collect();
        for node in to_restart {
            self.crashed.remove(&node);
            self.restart_node(node, observer);
        }

        // Wait briefly for a stable leader election before submitting the heal-window probe Put.
        self.queue
            .schedule(1_000_000_000, SimPayload::HealProbeTick);
    }

    fn send_heal_probe<O: SimObserver>(&mut self, observer: &mut O) {
        if self.heal_put_committed {
            return;
        }
        let target = self
            .live_leaders()
            .first()
            .copied()
            .unwrap_or(self.heal_probe_target % self.config.node_count);
        self.heal_probe_seq += 1;
        let req_id = HEAL_PROBE_REQ_BASE + self.heal_probe_seq;
        self.heal_put_req_id = Some(req_id);
        let cmd = KvCommand::Put {
            key: "k0".into(),
            value: format!("heal-{}", self.config.seed),
        };
        observer.on_client_op(
            self.queue.now_ns(),
            req_id,
            HEAL_PROBE_CLIENT_ID,
            "Invoke",
            target,
            &format_cmd_summary(&cmd),
        );
        self.queue.schedule(
            0,
            SimPayload::NodeInput {
                node: target,
                timer_epoch: None,
                input: Input::ClientRequest {
                    req_id,
                    client_id: HEAL_PROBE_CLIENT_ID,
                    cmd,
                },
            },
        );
        // Retry periodically in case the election was still in flight.
        self.queue
            .schedule(HEAL_RETRY_DELAY_NS * 5, SimPayload::HealProbeTick);
    }

    fn handle_heal_probe_reply<O: SimObserver>(
        &mut self,
        req_id: u64,
        result: KvResult,
        observer: &mut O,
    ) {
        if self.heal_put_committed || self.heal_put_req_id != Some(req_id) {
            return;
        }
        match result {
            KvResult::Ok => {
                self.heal_put_committed = true;
                observer.on_client_op(
                    self.queue.now_ns(),
                    req_id,
                    HEAL_PROBE_CLIENT_ID,
                    "Complete",
                    self.heal_probe_target,
                    "HealPut => Ok",
                );
                if !self.heal_flush_scheduled {
                    self.heal_flush_scheduled = true;
                    // Allow trailing heartbeats to replicate and apply the final commit_index.
                    self.queue
                        .schedule(HEAL_FLUSH_NS, SimPayload::CheckHealDone);
                }
            }
            KvResult::NotLeader { leader_hint } => {
                self.heal_probe_target = leader_hint
                    .filter(|&n| n < self.config.node_count)
                    .unwrap_or_else(|| (self.heal_probe_target + 1) % self.config.node_count);
                self.queue
                    .schedule(HEAL_RETRY_DELAY_NS, SimPayload::HealProbeTick);
            }
            _ => {}
        }
    }

    fn live_leaders(&self) -> Vec<NodeId> {
        let mut leaders: Vec<(u64, NodeId)> = self
            .nodes
            .iter()
            .filter(|n| !self.crashed.contains(&n.id) && n.role == Role::Leader)
            .map(|n| (n.current_term, n.id))
            .collect();
        // Prefer highest term first when choosing a target leader.
        leaders.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        leaders.into_iter().map(|(_, id)| id).collect()
    }

    fn evaluate_liveness(&self) -> (Option<NodeId>, bool, Option<String>) {
        if self.violation.is_some() {
            return (self.live_leaders().first().copied(), false, None);
        }
        if !self.crashed.is_empty() {
            return (
                None,
                false,
                Some(format!("crashed nodes remain after heal: {:?}", self.crashed)),
            );
        }
        let leaders = self.live_leaders();
        let heal_leader = leaders.first().copied();
        if leaders.len() != 1 {
            return (
                heal_leader,
                false,
                Some(format!("expected exactly 1 leader after heal, found {leaders:?}")),
            );
        }
        if !self.heal_put_committed {
            return (
                heal_leader,
                false,
                Some("heal-window Put did not commit before end of simulation".into()),
            );
        }

        let reference = &self.nodes[0];
        for node in &self.nodes[1..] {
            if node.log.as_slice() != reference.log.as_slice() {
                return (
                    heal_leader,
                    false,
                    Some(format!(
                        "node {} log (len {}) diverged from node 0 (len {})",
                        node.id,
                        node.log.len(),
                        reference.log.len()
                    )),
                );
            }
            if node.kv != reference.kv {
                return (
                    heal_leader,
                    false,
                    Some(format!(
                        "node {} KV state diverged from node 0 after heal",
                        node.id
                    )),
                );
            }
        }
        (heal_leader, true, None)
    }

    fn record_event_hash(&mut self, timestamp_ns: u64, seq_id: u64, payload: &SimPayload) {
        self.queue.record_hash_bytes(&timestamp_ns.to_le_bytes());
        self.queue.record_hash_bytes(&seq_id.to_le_bytes());
        let tag: u8 = match payload {
            SimPayload::NodeInput {
                node,
                timer_epoch,
                input,
            } => {
                self.queue.record_hash_bytes(&node.to_le_bytes());
                self.queue
                    .record_hash_bytes(&timer_epoch.unwrap_or(u64::MAX).to_le_bytes());
                match input {
                    Input::Message { from, rpc } => {
                        self.queue.record_hash_bytes(&from.to_le_bytes());
                        self.hash_rpc(rpc);
                        1
                    }
                    Input::TimerFired { timer_id, kind } => {
                        self.queue.record_hash_bytes(&timer_id.to_le_bytes());
                        let k: u8 = if *kind == TimerKind::Election { 0 } else { 1 };
                        self.queue.record_hash_bytes(&[k]);
                        2
                    }
                    Input::ClientRequest {
                        req_id,
                        client_id,
                        cmd,
                    } => {
                        self.queue.record_hash_bytes(&req_id.to_le_bytes());
                        self.queue.record_hash_bytes(&client_id.to_le_bytes());
                        hash_cmd(cmd, &mut self.queue);
                        3
                    }
                }
            }
            SimPayload::ClientThink { client_id } => {
                self.queue.record_hash_bytes(&client_id.to_le_bytes());
                4
            }
            SimPayload::ClientTimeout {
                client_id,
                timeout_id,
            } => {
                self.queue.record_hash_bytes(&client_id.to_le_bytes());
                self.queue.record_hash_bytes(&timeout_id.to_le_bytes());
                5
            }
            SimPayload::ChaosFault { fault_id, .. } => {
                self.queue.record_hash_bytes(&(*fault_id as u64).to_le_bytes());
                6
            }
            SimPayload::DirtyReboot { node } => {
                self.queue.record_hash_bytes(&node.to_le_bytes());
                11
            }
            SimPayload::BeginHeal => 7,
            SimPayload::HealProbeTick => 8,
            SimPayload::CheckHealDone => 9,
            SimPayload::SimEnd => 10,
        };
        self.queue.record_hash_bytes(&[tag]);
    }

    fn hash_rpc(&mut self, rpc: &RaftRpc) {
        match rpc {
            RaftRpc::RequestVote {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
            } => {
                self.queue.record_hash_bytes(&[10]);
                self.queue.record_hash_bytes(&term.to_le_bytes());
                self.queue.record_hash_bytes(&candidate_id.to_le_bytes());
                self.queue.record_hash_bytes(&last_log_index.to_le_bytes());
                self.queue.record_hash_bytes(&last_log_term.to_le_bytes());
            }
            RaftRpc::RequestVoteReply { term, vote_granted } => {
                self.queue.record_hash_bytes(&[11, u8::from(*vote_granted)]);
                self.queue.record_hash_bytes(&term.to_le_bytes());
            }
            RaftRpc::AppendEntries {
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
                read_round,
            } => {
                self.queue.record_hash_bytes(&[12]);
                self.queue.record_hash_bytes(&term.to_le_bytes());
                self.queue.record_hash_bytes(&leader_id.to_le_bytes());
                self.queue.record_hash_bytes(&prev_log_index.to_le_bytes());
                self.queue.record_hash_bytes(&prev_log_term.to_le_bytes());
                self.queue.record_hash_bytes(&(entries.len() as u64).to_le_bytes());
                self.queue.record_hash_bytes(&leader_commit.to_le_bytes());
                self.queue.record_hash_bytes(&read_round.to_le_bytes());
                for entry in entries {
                    self.queue.record_hash_bytes(&entry.index.to_le_bytes());
                    self.queue.record_hash_bytes(&entry.term.to_le_bytes());
                    self.queue.record_hash_bytes(&entry.req_id.to_le_bytes());
                    hash_cmd(&entry.cmd, &mut self.queue);
                }
            }
            RaftRpc::AppendEntriesReply {
                term,
                success,
                match_index,
                conflict_term,
                conflict_index,
                read_round,
            } => {
                self.queue.record_hash_bytes(&[13, u8::from(*success)]);
                self.queue.record_hash_bytes(&term.to_le_bytes());
                self.queue.record_hash_bytes(&match_index.to_le_bytes());
                self.queue
                    .record_hash_bytes(&conflict_term.unwrap_or(u64::MAX).to_le_bytes());
                self.queue.record_hash_bytes(&conflict_index.to_le_bytes());
                self.queue.record_hash_bytes(&read_round.to_le_bytes());
            }
        }
    }
}

fn hash_cmd<P>(cmd: &KvCommand, queue: &mut EventQueue<P>) {
    match cmd {
        KvCommand::Put { key, value } => {
            queue.record_hash_bytes(&[1]);
            queue.record_hash_bytes(key.as_bytes());
            queue.record_hash_bytes(&[0xff]);
            queue.record_hash_bytes(value.as_bytes());
        }
        KvCommand::Get { key } => {
            queue.record_hash_bytes(&[2]);
            queue.record_hash_bytes(key.as_bytes());
        }
        KvCommand::Cas {
            key,
            expected,
            new_value,
        } => {
            queue.record_hash_bytes(&[3]);
            queue.record_hash_bytes(key.as_bytes());
            queue.record_hash_bytes(&[0xff]);
            if let Some(exp) = expected {
                queue.record_hash_bytes(&[1]);
                queue.record_hash_bytes(exp.as_bytes());
            } else {
                queue.record_hash_bytes(&[0]);
            }
            queue.record_hash_bytes(&[0xff]);
            queue.record_hash_bytes(new_value.as_bytes());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_four_chaos_profiles_heal_and_converge_without_deadlock() {
        for profile in ChaosProfile::chaos_profiles() {
            let cfg = SimConfig::new(42, profile, BugConfig::default());
            let outcome = run_simulation(&cfg);
            assert!(
                outcome.liveness_error.is_none(),
                "profile {:?} failed heal check: {:?}",
                profile,
                outcome.liveness_error
            );
            assert!(
                outcome.heal_leader.is_some(),
                "profile {:?} has no leader after heal",
                profile
            );
            assert!(
                outcome.heal_put_committed,
                "profile {:?} failed to commit heal-window Put",
                profile
            );
            assert!(
                outcome.logs_converged,
                "profile {:?} logs did not converge after heal",
                profile
            );
            assert!(
                !outcome.history.is_empty(),
                "profile {:?} produced empty client history",
                profile
            );
            assert!(
                outcome.faults_applied > 0,
                "profile {:?} applied zero faults",
                profile
            );
        }
    }

    #[test]
    fn simulation_is_deterministic_and_supports_fault_masking() {
        let cfg_a = SimConfig::new(77, ChaosProfile::Apocalypse, BugConfig::default());
        let out_a = run_simulation(&cfg_a);
        let out_b = run_simulation(&cfg_a);

        assert_eq!(out_a.blake3_hash, out_b.blake3_hash);
        assert_eq!(out_a.events_processed, out_b.events_processed);
        assert_eq!(out_a.history, out_b.history);

        let mut cfg_masked = cfg_a.clone();
        cfg_masked.disabled_faults = (0..out_a.scheduled_faults.len()).collect();
        let out_masked = run_simulation(&cfg_masked);
        assert_eq!(out_masked.faults_applied, 0);
        assert_eq!(
            out_masked.scheduled_faults.len(),
            out_a.scheduled_faults.len(),
            "masking faults must preserve fault_id schedule"
        );
        assert!(out_masked.liveness_error.is_none());
    }
}
