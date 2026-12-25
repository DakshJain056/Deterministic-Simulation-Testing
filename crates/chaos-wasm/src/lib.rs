//! Sans-IO WebAssembly bridge exposing `raft-core` + `sim-kernel` + `oracle`
//! to `viewer/index.html` via `#[wasm_bindgen]`.

use oracle::{
    bug_label, check_linearizability_with_config, run_with_oracles_and_config, shrink_with_config,
    InconclusiveSearch, InvalidHistoryError, LinearizabilityConfig, LinearizabilityOutcome,
    OracleObserver, RunOracleOutcome, ShrinkConfig, ShrinkError, TraceRecorder,
};
use raft_core::{
    BugConfig, Effect, Input, NodeId, RaftNode, Role, TraceFile, ViolationReport,
};
use rand::Rng;
use sim_kernel::{
    format_cmd_summary, generate_fault_schedule, ChaosAction, ChaosProfile, ClientAction,
    ClientWorkload, EventQueue, SimConfig, SimObserver, VirtualDisk, VirtualNetwork,
};
use std::collections::BTreeSet;
use wasm_bindgen::prelude::*;

/// Standard cluster size for browser simulations.
const DEFAULT_NODE_COUNT: u32 = 5;
/// Standard closed-loop client count for browser simulations.
const DEFAULT_CLIENT_COUNT: u32 = 3;
/// Think time between consecutive ops per client (40 ms).
const DEFAULT_CLIENT_THINK_NS: u64 = 40_000_000;
/// Client operation timeout before marking indeterminate (1 s).
const DEFAULT_CLIENT_TIMEOUT_NS: u64 = 1_000_000_000;
/// Salt mixed into restarted node seeds so rebooted election timers diverge deterministically.
const RESTART_SEED_SALT: u64 = 0x51A7_E7E1_D00D_1234;
/// Horizon for pre-generated interactive chaos faults (120 s; heal window excluded).
const INTERACTIVE_FAULT_HORIZON_NS: u64 = 120_000_000_000;
const NS_PER_MS: u64 = 1_000_000;

/// Browser-playable deterministic Raft chaos lab implementing `specs/contracts_v2.md` Section 3.
#[wasm_bindgen]
pub struct WasmChaosLab {
    seed: u64,
    profile: ChaosProfile,
    bugs: BugConfig,
    bug_name: String,
    interactive: InteractiveCluster,
}

impl WasmChaosLab {
    /// Pure-Rust constructor returning `Result<Self, String>` for native tests and wrappers.
    pub fn try_new(seed: u64, profile: &str, injected_bug: &str) -> Result<Self, String> {
        let parsed_profile = ChaosProfile::from_cli_name(profile)?;
        let parsed_bugs = BugConfig::from_cli_name(injected_bug)?;
        let bug_name = bug_label(&parsed_bugs);
        let interactive = InteractiveCluster::new(seed, parsed_profile, parsed_bugs);
        Ok(Self {
            seed,
            profile: parsed_profile,
            bugs: parsed_bugs,
            bug_name,
            interactive,
        })
    }

    fn make_sim_config(&self, duration_ms: u64) -> SimConfig {
        let mut cfg = SimConfig::new(self.seed, self.profile, self.bugs);
        cfg.node_count = DEFAULT_NODE_COUNT;
        cfg.duration_ns = duration_ms.saturating_mul(NS_PER_MS);
        cfg.client_count = DEFAULT_CLIENT_COUNT;
        cfg.client_think_ns = DEFAULT_CLIENT_THINK_NS;
        cfg.client_timeout_ns = DEFAULT_CLIENT_TIMEOUT_NS;
        cfg
    }

    fn run_duration_ms_with_lin_config(
        &self,
        duration_ms: u64,
        lin_config: &LinearizabilityConfig,
    ) -> String {
        let cfg = self.make_sim_config(duration_ms);
        let (outcome, recorder, oracle_outcome) =
            run_with_oracles_and_config(&cfg, true, lin_config);
        match oracle_outcome {
            RunOracleOutcome::Pass => {
                let trace_file = recorder.build_trace_file(
                    cfg.seed,
                    cfg.profile.as_str(),
                    &self.bug_name,
                    cfg.node_count as usize,
                    outcome.duration_ns,
                    false,
                    None,
                );
                serialize_trace_file(&trace_file)
            }
            RunOracleOutcome::Violation { report, .. } => {
                let trace_file = recorder.build_trace_file(
                    cfg.seed,
                    cfg.profile.as_str(),
                    &self.bug_name,
                    cfg.node_count as usize,
                    outcome.duration_ns,
                    false,
                    Some(report),
                );
                serialize_trace_file(&trace_file)
            }
            RunOracleOutcome::InvalidHistory(err) => serialize_invalid_history(&err),
            RunOracleOutcome::Inconclusive(inc) => serialize_inconclusive(&inc),
        }
    }

    fn step_ms_with_lin_config(
        &mut self,
        delta_ms: u64,
        lin_config: &LinearizabilityConfig,
    ) -> String {
        self.interactive.step_ms_with_lin_config(delta_ms, lin_config)
    }

    fn shrink_and_export_with_lin_config(
        &self,
        duration_ms: u64,
        lin_config: &LinearizabilityConfig,
    ) -> String {
        let cfg = self.make_sim_config(duration_ms);
        let shrink_cfg = ShrinkConfig {
            linearizability: *lin_config,
            ..ShrinkConfig::default()
        };
        match shrink_with_config(&cfg, &shrink_cfg) {
            Ok(result) => serialize_trace_file(&result.trace_file),
            Err(ShrinkError::NoViolation(msg)) => {
                serde_json::json!({ "outcome": "no_violation", "error": msg }).to_string()
            }
            Err(ShrinkError::InvalidHistory(err)) => serialize_invalid_history(&err),
            Err(ShrinkError::Inconclusive(inc)) => serialize_inconclusive(&inc),
            Err(ShrinkError::Internal(msg)) => {
                serde_json::json!({ "outcome": "internal_error", "error": msg }).to_string()
            }
        }
    }
}

#[wasm_bindgen]
impl WasmChaosLab {
    /// Constructs a new `WasmChaosLab` for `(seed, profile, injected_bug)`.
    #[wasm_bindgen(constructor)]
    pub fn new(seed: u64, profile: &str, injected_bug: &str) -> Result<WasmChaosLab, JsValue> {
        Self::try_new(seed, profile, injected_bug).map_err(|err| JsValue::from_str(&err))
    }

    /// Runs a full batch simulation matching `chaos-cli` verbatim and returns `TraceFile` JSON
    /// (or a structured `{"outcome":"invalid_input"|"inconclusive","error":"..."}` JSON object).
    pub fn run_duration_ms(&mut self, duration_ms: u64) -> String {
        self.run_duration_ms_with_lin_config(duration_ms, &LinearizabilityConfig::default())
    }

    /// Advances the interactive cluster by `delta_ms` virtual milliseconds and returns `TraceFile` JSON
    /// (or a structured `{"outcome":"invalid_input"|"inconclusive","error":"..."}` JSON object).
    ///
    /// If an invariant, linearizability violation, invalid history, or inconclusive check has
    /// already latched, returns the frozen result without advancing simulation state.
    pub fn step_ms(&mut self, delta_ms: u64) -> String {
        self.step_ms_with_lin_config(delta_ms, &LinearizabilityConfig::default())
    }

    /// Bidirectionally isolates the highest-term live leader (no-op if no leader is currently live).
    pub fn isolate_leader(&mut self) {
        self.interactive.isolate_leader();
    }

    /// Crashes `node_id`, discarding un-`fsync`'d page-cache writes and fencing stale timers.
    pub fn kill_node(&mut self, node_id: u32) {
        self.interactive.kill_node(node_id);
    }

    /// Restarts a crashed `node_id` from durable `VirtualDisk` state.
    pub fn restart_node(&mut self, node_id: u32) {
        self.interactive.restart_node(node_id);
    }

    /// Clears all partitions, blackholes, and clock skew, and restarts any crashed nodes.
    pub fn heal_all(&mut self) {
        self.interactive.heal_all();
    }

    /// Runs `oracle::shrink` for `(seed, profile, bugs, duration_ms)` and returns shrunk `TraceFile` JSON.
    ///
    /// If the seed does not produce a conclusive failure, returns a JSON object with `"outcome"` and `"error"`.
    pub fn shrink_and_export(&self, duration_ms: u64) -> String {
        self.shrink_and_export_with_lin_config(duration_ms, &LinearizabilityConfig::default())
    }
}

fn serialize_trace_file(trace_file: &TraceFile) -> String {
    serde_json::to_string(trace_file)
        .unwrap_or_else(|err| serde_json::json!({ "error": err.to_string() }).to_string())
}

fn serialize_invalid_history(err: &InvalidHistoryError) -> String {
    serde_json::json!({
        "outcome": "invalid_input",
        "error": format!(
            "Invalid client history (key='{}', op={}): {}",
            err.key, err.op_id, err.message
        ),
        "key": err.key,
        "op_id": err.op_id,
    })
    .to_string()
}

fn serialize_inconclusive(inc: &InconclusiveSearch) -> String {
    serde_json::json!({
        "outcome": "inconclusive",
        "error": inc.message,
        "key": inc.key,
        "coverage": inc.coverage.as_str(),
        "inconclusive_keys": inc.inconclusive_keys,
    })
    .to_string()
}

#[derive(Debug, Clone)]
enum InteractivePayload {
    NodeInput {
        node: NodeId,
        /// Matches `node_epoch[node]` for `TimerFired` so pre-crash timers cannot fire after restart (`GOTCHA-005`).
        timer_epoch: Option<u64>,
        input: Input,
    },
    ClientThink {
        client_id: u64,
    },
    ClientTimeout {
        client_id: u64,
        timeout_id: u64,
    },
    ChaosFault {
        action: ChaosAction,
    },
    /// Short power-cycle reboot triggered after a bug-agnostic dirty-disk crash (`has_pending()`).
    DirtyReboot {
        node: NodeId,
    },
    Pause,
}

enum InteractiveStop {
    Invalid(InvalidHistoryError),
    Inconclusive(InconclusiveSearch),
}

/// Step-by-step deterministic cluster wrapper built directly over `sim-kernel` and `oracle` primitives.
struct InteractiveCluster {
    seed: u64,
    profile: ChaosProfile,
    bugs: BugConfig,
    bug_name: String,
    all_ids: Vec<NodeId>,
    queue: EventQueue<InteractivePayload>,
    network: VirtualNetwork,
    disks: Vec<VirtualDisk>,
    nodes: Vec<RaftNode>,
    crashed: BTreeSet<NodeId>,
    node_epoch: Vec<u64>,
    restart_counts: Vec<u64>,
    clock_scale: Vec<f64>,
    client: ClientWorkload,
    observer: OracleObserver,
    violation: Option<ViolationReport>,
    non_violation_stop: Option<InteractiveStop>,
}

impl InteractiveCluster {
    fn new(seed: u64, profile: ChaosProfile, bugs: BugConfig) -> Self {
        let all_ids: Vec<NodeId> = (0..DEFAULT_NODE_COUNT).collect();
        let disks: Vec<VirtualDisk> = (0..DEFAULT_NODE_COUNT)
            .map(|_| VirtualDisk::new())
            .collect();
        let nodes: Vec<RaftNode> = all_ids
            .iter()
            .map(|&id| {
                RaftNode::new(
                    id,
                    all_ids.clone(),
                    disks[id as usize].recover(),
                    bugs,
                    seed,
                )
            })
            .collect();
        let network = VirtualNetwork::new(profile.base_network_config());
        let client = ClientWorkload::new(
            DEFAULT_NODE_COUNT,
            DEFAULT_CLIENT_COUNT,
            DEFAULT_CLIENT_THINK_NS,
            DEFAULT_CLIENT_TIMEOUT_NS,
        );
        let observer = OracleObserver::new(TraceRecorder::new());
        let bug_name = bug_label(&bugs);

        let mut cluster = Self {
            seed,
            profile,
            bugs,
            bug_name,
            all_ids,
            queue: EventQueue::new(seed),
            network,
            disks,
            nodes,
            crashed: BTreeSet::new(),
            node_epoch: vec![0; DEFAULT_NODE_COUNT as usize],
            restart_counts: vec![0; DEFAULT_NODE_COUNT as usize],
            clock_scale: vec![1.0; DEFAULT_NODE_COUNT as usize],
            client,
            observer,
            violation: None,
            non_violation_stop: None,
        };
        cluster.bootstrap();
        cluster
    }

    fn bootstrap(&mut self) {
        let mut dummy_observer = ();
        for id in 0..DEFAULT_NODE_COUNT {
            let effects = self.nodes[id as usize].start();
            self.apply_effects(id, effects, &mut dummy_observer);
        }

        let scheduled = generate_fault_schedule(
            self.seed,
            self.profile,
            DEFAULT_NODE_COUNT,
            INTERACTIVE_FAULT_HORIZON_NS,
        );
        for fault in scheduled {
            self.queue.schedule(
                fault.timestamp_ns,
                InteractivePayload::ChaosFault {
                    action: fault.action,
                },
            );
        }

        for client_id in self.client.client_ids() {
            let delay = self.queue.rng().gen_range(250_000_000..=600_000_000);
            self.queue
                .schedule(delay, InteractivePayload::ClientThink { client_id });
        }

        // Capture initial follower snapshots at t = 0.
        self.observer
            .recorder
            .maybe_record_snapshots(0, &self.nodes, &self.crashed);
    }

    fn step_ms_with_lin_config(
        &mut self,
        delta_ms: u64,
        lin_config: &LinearizabilityConfig,
    ) -> String {
        if self.violation.is_none() && self.non_violation_stop.is_none() {
            let delay_ns = delta_ms.saturating_mul(NS_PER_MS);
            self.queue.schedule(delay_ns, InteractivePayload::Pause);

            while let Some(ev) = self.queue.pop_next() {
                if matches!(ev.payload, InteractivePayload::Pause) {
                    break;
                }
                self.dispatch(ev.payload);
                if let Err(report) = self.observer.on_step_complete(
                    self.queue.now_ns(),
                    &self.nodes,
                    &self.crashed,
                ) {
                    self.violation = Some(report);
                    break;
                }
            }

            if self.violation.is_none() && !self.client.history().is_empty() {
                match check_linearizability_with_config(self.client.history(), lin_config) {
                    LinearizabilityOutcome::Valid => {}
                    LinearizabilityOutcome::Violation { report, .. } => {
                        self.observer.recorder.record_all_snapshots(
                            self.queue.now_ns(),
                            &self.nodes,
                            &self.crashed,
                        );
                        self.violation = Some(report);
                    }
                    LinearizabilityOutcome::Invalid(err) => {
                        self.observer.recorder.record_all_snapshots(
                            self.queue.now_ns(),
                            &self.nodes,
                            &self.crashed,
                        );
                        self.non_violation_stop = Some(InteractiveStop::Invalid(err));
                    }
                    LinearizabilityOutcome::Inconclusive(inc) => {
                        self.observer.recorder.record_all_snapshots(
                            self.queue.now_ns(),
                            &self.nodes,
                            &self.crashed,
                        );
                        self.non_violation_stop = Some(InteractiveStop::Inconclusive(inc));
                    }
                }
            }
        }
        match &self.non_violation_stop {
            Some(InteractiveStop::Invalid(err)) => serialize_invalid_history(err),
            Some(InteractiveStop::Inconclusive(inc)) => serialize_inconclusive(inc),
            None => serialize_trace_file(&self.build_trace_file()),
        }
    }

    fn isolate_leader(&mut self) {
        if let Some(leader) = self.live_leaders().first().copied() {
            let now = self.queue.now_ns();
            self.network.partition_isolate(leader, &self.all_ids);
            self.observer
                .on_partition_change(now, &self.network.blocked_links_vec());
        }
    }

    fn kill_node(&mut self, node: NodeId) {
        if node >= DEFAULT_NODE_COUNT {
            return;
        }
        if self.crashed.insert(node) {
            let now = self.queue.now_ns();
            self.node_epoch[node as usize] += 1;
            self.disks[node as usize].crash();
            self.observer.on_node_crash(now, node, true);
        }
    }

    fn restart_node(&mut self, node: NodeId) {
        if node >= DEFAULT_NODE_COUNT {
            return;
        }
        if self.crashed.remove(&node) {
            self.do_restart_node(node);
        }
    }

    fn heal_all(&mut self) {
        let now = self.queue.now_ns();
        self.network.heal_all();
        self.network.config.blackhole_active = false;
        self.clock_scale.fill(1.0);
        self.observer.on_partition_change(now, &[]);

        let to_restart: Vec<NodeId> = self.crashed.iter().copied().collect();
        for node in to_restart {
            self.crashed.remove(&node);
            self.do_restart_node(node);
        }
    }

    fn build_trace_file(&self) -> TraceFile {
        self.observer.recorder.build_trace_file(
            self.seed,
            self.profile.as_str(),
            &self.bug_name,
            DEFAULT_NODE_COUNT as usize,
            self.queue.now_ns(),
            false,
            self.violation.clone(),
        )
    }

    fn dispatch(&mut self, payload: InteractivePayload) {
        let mut observer = std::mem::take(&mut self.observer);
        match payload {
            InteractivePayload::NodeInput {
                node,
                timer_epoch,
                input,
            } => {
                if self.crashed.contains(&node) {
                    self.observer = observer;
                    return;
                }
                if let Some(epoch) = timer_epoch {
                    if epoch != self.node_epoch[node as usize] {
                        self.observer = observer;
                        return;
                    }
                }
                let effects = self.nodes[node as usize].step(input);
                self.apply_effects(node, effects, &mut observer);

                // Match sim-kernel's bug-agnostic dirty-disk power-loss fault (GOTCHA-013).
                if matches!(
                    self.profile,
                    ChaosProfile::CrashRecovery | ChaosProfile::Apocalypse
                ) && self.disks[node as usize].has_pending()
                    && !self.crashed.contains(&node)
                    && self.crashed.len() < 2
                    && self.queue.rng().gen_bool(0.5)
                {
                    let reboot_delay_ns = self.queue.rng().gen_range(40..=150) * NS_PER_MS;
                    self.apply_chaos_action(ChaosAction::CrashNode { node }, &mut observer);
                    self.queue
                        .schedule(reboot_delay_ns, InteractivePayload::DirtyReboot { node });
                }
            }
            InteractivePayload::ClientThink { client_id } => {
                let now = self.queue.now_ns();
                let actions = self.client.on_think(client_id, now, self.queue.rng());
                self.apply_client_actions(actions, &mut observer);
            }
            InteractivePayload::ClientTimeout {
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
                self.apply_client_actions(actions, &mut observer);
            }
            InteractivePayload::ChaosFault { action } => {
                self.apply_chaos_action(action, &mut observer);
            }
            InteractivePayload::DirtyReboot { node } => {
                if self.crashed.remove(&node) {
                    self.restart_node_with_observer(node, &mut observer);
                }
            }
            InteractivePayload::Pause => {}
        }
        self.observer = observer;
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
                                InteractivePayload::NodeInput {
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
                        InteractivePayload::NodeInput {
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
                    client_id: _,
                    result,
                } => {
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
                        InteractivePayload::NodeInput {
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
                        InteractivePayload::ClientTimeout {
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
                        .schedule(delay_ns, InteractivePayload::ClientThink { client_id });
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
                if self.crashed.insert(node) {
                    self.node_epoch[node as usize] += 1;
                    self.disks[node as usize].crash();
                    observer.on_node_crash(now, node, true);
                }
            }
            ChaosAction::RestartNode { node } => {
                if self.crashed.remove(&node) {
                    self.restart_node_with_observer(node, observer);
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

    fn do_restart_node(&mut self, node: NodeId) {
        let mut observer = std::mem::take(&mut self.observer);
        self.restart_node_with_observer(node, &mut observer);
        self.observer = observer;
    }

    fn restart_node_with_observer<O: SimObserver>(&mut self, node: NodeId, observer: &mut O) {
        let now = self.queue.now_ns();
        self.restart_counts[node as usize] += 1;
        let restart_seed = self
            .seed
            .wrapping_add(RESTART_SEED_SALT.wrapping_mul(self.restart_counts[node as usize]));
        let recovered = self.disks[node as usize].recover();
        self.nodes[node as usize] = RaftNode::new(
            node,
            self.all_ids.clone(),
            recovered,
            self.bugs,
            restart_seed,
        );
        observer.on_node_crash(now, node, false);
        let effects = self.nodes[node as usize].start();
        self.apply_effects(node, effects, observer);
    }

    fn live_leaders(&self) -> Vec<NodeId> {
        let mut leaders: Vec<(u64, NodeId)> = self
            .nodes
            .iter()
            .filter(|n| !self.crashed.contains(&n.id) && n.role == Role::Leader)
            .map(|n| (n.current_term, n.id))
            .collect();
        leaders.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        leaders.into_iter().map(|(_, id)| id).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use raft_core::TraceEventKind;

    #[test]
    fn try_new_validates_profile_and_bug_names() {
        assert!(WasmChaosLab::try_new(1, "clean", "none").is_ok());
        assert!(WasmChaosLab::try_new(1, "unknown-profile", "none").is_err());
        assert!(WasmChaosLab::try_new(1, "apocalypse", "unknown-bug").is_err());
    }

    #[test]
    fn run_duration_ms_catches_figure8_and_exports_valid_trace_json() {
        let mut lab = WasmChaosLab::try_new(423, "apocalypse", "figure8").unwrap();
        let json = lab.run_duration_ms(60_000);
        let trace: TraceFile = serde_json::from_str(&json).expect("valid TraceFile JSON");

        assert_eq!(trace.metadata.seed, 423);
        assert_eq!(trace.metadata.profile, "apocalypse");
        assert_eq!(trace.metadata.injected_bug, "figure8");
        assert_eq!(trace.metadata.node_count, 5);
        assert!(!trace.metadata.shrunk);
        assert_eq!(trace.metadata.blake3_hash.len(), 64);
        assert!(!trace.events.is_empty());

        let violation = trace.violation.expect("figure8 seed=423 must fail");
        assert_eq!(violation.oracle, "StateMachineSafety");
    }

    #[test]
    fn run_duration_ms_catches_stale_leader_read_and_exports_valid_trace_json() {
        let mut lab = WasmChaosLab::try_new(1, "partition-storm", "stale-leader-read").unwrap();
        let json = lab.run_duration_ms(30_000);
        let trace: TraceFile = serde_json::from_str(&json).expect("valid TraceFile JSON");

        assert_eq!(trace.metadata.seed, 1);
        assert_eq!(trace.metadata.profile, "partition-storm");
        assert_eq!(trace.metadata.injected_bug, "stale-leader-read");
        assert!(!trace.metadata.shrunk);

        let violation = trace
            .violation
            .expect("stale-leader-read seed=1 must fail");
        assert_eq!(violation.oracle, "Linearizability");
    }

    #[test]
    fn interactive_step_and_fault_controls_are_deterministic_and_emit_events() {
        let run_script = || {
            let mut lab = WasmChaosLab::try_new(42, "clean", "none").unwrap();
            let t0: TraceFile = serde_json::from_str(&lab.step_ms(500)).unwrap();
            assert_eq!(t0.metadata.duration_ns, 500 * NS_PER_MS);
            assert!(t0.violation.is_none());

            // Leader should be elected after 500 ms on a clean network.
            lab.isolate_leader();
            lab.kill_node(99); // Out-of-range node ID must be ignored safely.
            let target_kill = lab
                .interactive
                .live_leaders()
                .first()
                .copied()
                .unwrap_or(0);
            let kill_id = if target_kill == 0 { 1 } else { 0 };
            lab.kill_node(kill_id);
            let t1: TraceFile = serde_json::from_str(&lab.step_ms(400)).unwrap();
            assert_eq!(t1.metadata.duration_ns, 900 * NS_PER_MS);
            assert!(t1.events.len() > t0.events.len());
            assert!(t1.events.iter().any(|ev| matches!(
                &ev.kind,
                TraceEventKind::PartitionChange { blocked_links } if !blocked_links.is_empty()
            )));
            assert!(t1.events.iter().any(|ev| matches!(
                ev.kind,
                TraceEventKind::NodeCrash { node, crashed: true } if node == kill_id
            )));

            lab.restart_node(kill_id);
            lab.heal_all();
            let t2: TraceFile = serde_json::from_str(&lab.step_ms(500)).unwrap();
            assert!(t2.events.iter().any(|ev| matches!(
                ev.kind,
                TraceEventKind::NodeCrash { node, crashed: false } if node == kill_id
            )));
            assert!(t2.events.iter().any(|ev| matches!(
                &ev.kind,
                TraceEventKind::PartitionChange { blocked_links } if blocked_links.is_empty()
            )));
            assert!(t2.violation.is_none());
            t2.metadata.blake3_hash
        };

        let hash_a = run_script();
        let hash_b = run_script();
        assert_eq!(hash_a, hash_b);
    }

    #[test]
    fn shrink_and_export_minimizes_stale_leader_read_and_reports_clean_seed_error() {
        let failing = WasmChaosLab::try_new(1, "partition-storm", "stale-leader-read").unwrap();
        let shrunk_json = failing.shrink_and_export(30_000);
        let trace: TraceFile = serde_json::from_str(&shrunk_json).expect("valid shrunk TraceFile");
        assert!(trace.metadata.shrunk);
        assert_eq!(trace.metadata.injected_bug, "stale-leader-read");
        assert_eq!(
            trace.violation.expect("shrunk trace must preserve violation").oracle,
            "Linearizability"
        );

        let clean = WasmChaosLab::try_new(42, "clean", "none").unwrap();
        let err_json = clean.shrink_and_export(2_000);
        let err_val: serde_json::Value = serde_json::from_str(&err_json).expect("valid error JSON");
        assert_eq!(err_val["outcome"], "no_violation");
        assert!(err_val["error"].is_string());
    }

    #[test]
    fn wasm_reports_inconclusive_distinctly_for_run_step_and_shrink() {
        let one_state = LinearizabilityConfig { max_nodes: 1 };

        // Exceed the 10s heal window so batch runs generate >= 2 completed ops on a key.
        let batch = WasmChaosLab::try_new(42, "clean", "none").unwrap();
        let batch_val: serde_json::Value =
            serde_json::from_str(&batch.run_duration_ms_with_lin_config(12_000, &one_state))
                .expect("valid inconclusive JSON");
        assert_eq!(batch_val["outcome"], "inconclusive");
        assert!(batch_val["violation"].is_null());
        assert!(batch_val["error"].is_string());

        let shrink_val: serde_json::Value =
            serde_json::from_str(&batch.shrink_and_export_with_lin_config(12_000, &one_state))
                .expect("valid shrink inconclusive JSON");
        assert_eq!(shrink_val["outcome"], "inconclusive");
        assert!(shrink_val["violation"].is_null());
        assert!(shrink_val["error"].is_string());

        let mut interactive = WasmChaosLab::try_new(42, "clean", "none").unwrap();
        let step_val: serde_json::Value =
            serde_json::from_str(&interactive.step_ms_with_lin_config(2_000, &one_state))
                .expect("valid step inconclusive JSON");
        assert_eq!(step_val["outcome"], "inconclusive");
        assert!(step_val["violation"].is_null());
        assert!(step_val["error"].is_string());
        assert!(interactive.interactive.violation.is_none());
    }
}
