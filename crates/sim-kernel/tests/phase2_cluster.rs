//! Phase 2 exit-gate integration test: 5 Sans-IO `RaftNode`s wired into `sim-kernel`.

use raft_core::{BugConfig, Effect, Input, KvCommand, KvResult, NodeId, RaftNode, Role};
use sim_kernel::{EventQueue, NetworkConfig, VirtualDisk, VirtualNetwork};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone)]
enum SimPayload {
    NodeInput { node: NodeId, input: Input },
}

struct TestCluster {
    queue: EventQueue<SimPayload>,
    network: VirtualNetwork,
    disks: Vec<VirtualDisk>,
    nodes: Vec<RaftNode>,
    crashed: BTreeSet<NodeId>,
    pending_client: BTreeMap<u64, KvCommand>,
    completed_ok: usize,
    errors: Vec<String>,
    known_leader: Option<NodeId>,
    expected_kv: BTreeMap<String, String>,
}

impl TestCluster {
    fn new(seed: u64, node_count: u32) -> Self {
        let all_ids: Vec<NodeId> = (0..node_count).collect();
        let disks: Vec<VirtualDisk> = (0..node_count).map(|_| VirtualDisk::new()).collect();
        let nodes: Vec<RaftNode> = all_ids
            .iter()
            .map(|&id| {
                RaftNode::new(
                    id,
                    all_ids.clone(),
                    disks[id as usize].recover(),
                    BugConfig::default(),
                    seed,
                )
            })
            .collect();
        let network = VirtualNetwork::new(NetworkConfig {
            drop_prob: 0.0,
            dup_prob: 0.0,
            reorder_prob: 0.0,
            min_latency_ns: 1_000_000, // 1 ms
            max_latency_ns: 4_000_000, // 4 ms
            blackhole_active: false,
        });
        let mut cluster = Self {
            queue: EventQueue::new(seed),
            network,
            disks,
            nodes,
            crashed: BTreeSet::new(),
            pending_client: BTreeMap::new(),
            completed_ok: 0,
            errors: Vec::new(),
            known_leader: None,
            expected_kv: BTreeMap::new(),
        };
        for id in 0..node_count {
            let effects = cluster.nodes[id as usize].start();
            cluster.apply_effects(id, effects);
        }
        cluster
    }

    fn current_leader(&self) -> Option<NodeId> {
        self.nodes
            .iter()
            .find(|n| !self.crashed.contains(&n.id) && n.role == Role::Leader)
            .map(|n| n.id)
    }

    fn kill_node(&mut self, id: NodeId) {
        self.crashed.insert(id);
        self.disks[id as usize].crash();
        if self.known_leader == Some(id) {
            self.known_leader = None;
        }
    }

    fn apply_effects(&mut self, from: NodeId, effects: Vec<Effect>) {
        for eff in effects {
            match eff {
                Effect::Send { to, rpc } => {
                    let delays = self.network.route_message(from, to, self.queue.rng());
                    for delay in delays {
                        self.queue.schedule(
                            delay,
                            SimPayload::NodeInput {
                                node: to,
                                input: Input::Message {
                                    from,
                                    rpc: rpc.clone(),
                                },
                            },
                        );
                    }
                }
                Effect::SetTimer {
                    timer_id,
                    kind,
                    delay_ns,
                } => {
                    self.queue.schedule(
                        delay_ns,
                        SimPayload::NodeInput {
                            node: from,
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
                    let Some(cmd) = self.pending_client.remove(&req_id) else {
                        continue;
                    };
                    match result {
                        KvResult::NotLeader { leader_hint } => {
                            if let Some(hint) = leader_hint {
                                self.known_leader = Some(hint);
                            }
                            let target = self.current_leader().unwrap_or(0);
                            self.submit_client_request(target, req_id, cmd);
                        }
                        KvResult::Error(msg) => {
                            self.errors.push(format!("req {req_id} failed: {msg}"));
                        }
                        KvResult::Ok => {
                            if let KvCommand::Put { key, value } = cmd {
                                self.expected_kv.insert(key, value);
                            } else {
                                self.errors.push(format!("req {req_id} returned Ok for non-Put"));
                            }
                            self.completed_ok += 1;
                        }
                        KvResult::Value(actual) => {
                            if let KvCommand::Get { key } = cmd {
                                let expected = self.expected_kv.get(&key).cloned();
                                if actual != expected {
                                    self.errors.push(format!(
                                        "req {req_id} Get({key}): expected {expected:?}, got {actual:?}"
                                    ));
                                }
                            } else {
                                self.errors.push(format!("req {req_id} returned Value for non-Get"));
                            }
                            self.completed_ok += 1;
                        }
                        KvResult::CasResult { swapped, current } => {
                            if let KvCommand::Cas {
                                key,
                                expected,
                                new_value,
                            } = cmd
                            {
                                let model_cur = self.expected_kv.get(&key).cloned();
                                let should_swap = model_cur == expected;
                                let expected_cur = if should_swap {
                                    self.expected_kv.insert(key.clone(), new_value.clone());
                                    Some(new_value)
                                } else {
                                    model_cur
                                };
                                if swapped != should_swap || current != expected_cur {
                                    self.errors.push(format!(
                                        "req {req_id} Cas({key}): expected ({should_swap}, {expected_cur:?}), got ({swapped}, {current:?})"
                                    ));
                                }
                            } else {
                                self.errors
                                    .push(format!("req {req_id} returned CasResult for non-Cas"));
                            }
                            self.completed_ok += 1;
                        }
                    }
                }
            }
        }
    }

    fn submit_client_request(&mut self, target: NodeId, req_id: u64, cmd: KvCommand) {
        self.pending_client.insert(req_id, cmd.clone());
        self.queue.schedule(
            0,
            SimPayload::NodeInput {
                node: target,
                input: Input::ClientRequest {
                    req_id,
                    client_id: 1,
                    cmd,
                },
            },
        );
    }

    fn step_one(&mut self) -> bool {
        let Some(ev) = self.queue.pop_next() else {
            return false;
        };
        let SimPayload::NodeInput { node, input } = ev.payload;
        if self.crashed.contains(&node) {
            return true;
        }
        let effects = self.nodes[node as usize].step(input);
        self.apply_effects(node, effects);
        true
    }

    fn wait_for_leader(&mut self, timeout_ns: u64) -> NodeId {
        let deadline = self.queue.now_ns() + timeout_ns;
        while self.queue.now_ns() <= deadline {
            if let Some(leader) = self.current_leader() {
                self.known_leader = Some(leader);
                return leader;
            }
            if !self.step_one() {
                break;
            }
        }
        panic!("no leader elected within {timeout_ns} ns");
    }

    fn run_until_complete(&mut self, max_ns: u64) {
        let deadline = self.queue.now_ns() + max_ns;
        while !self.pending_client.is_empty() && self.queue.now_ns() <= deadline {
            if !self.step_one() {
                break;
            }
        }
    }
}

#[test]
fn phase2_10k_ops_and_failover() {
    let mut cluster = TestCluster::new(42, 5);
    let leader = cluster.wait_for_leader(1_000_000_000);

    // Run 10,000 sequential Put / Get / CAS operations over a hot 5-key keyspace.
    const TOTAL_OPS: u64 = 10_000;
    for req_id in 1..=TOTAL_OPS {
        let key = format!("k{}", req_id % 5);
        let cmd = match req_id % 3 {
            0 => KvCommand::Put {
                key,
                value: format!("v{req_id}"),
            },
            1 => KvCommand::Get { key },
            _ => {
                let expected = if req_id % 2 == 0 {
                    cluster.expected_kv.get(&key).cloned()
                } else {
                    Some("stale-expected".into())
                };
                KvCommand::Cas {
                    key,
                    expected,
                    new_value: format!("cas{req_id}"),
                }
            }
        };
        let target = cluster.known_leader.unwrap_or(leader);
        cluster.submit_client_request(target, req_id, cmd);
        cluster.run_until_complete(500_000_000);
        assert!(
            cluster.pending_client.is_empty(),
            "op {req_id} stalled at {} ns",
            cluster.queue.now_ns()
        );
    }

    assert_eq!(cluster.completed_ok, TOTAL_OPS as usize);
    assert!(cluster.errors.is_empty(), "errors: {:?}", cluster.errors);

    // Verify all 5 snapshots reflect identical replicated KV state.
    let expected_kv = cluster.expected_kv.clone();
    // Advance briefly so trailing heartbeats propagate final commit_index to all followers.
    let flush_until = cluster.queue.now_ns() + 100_000_000;
    while cluster.queue.now_ns() <= flush_until {
        if !cluster.step_one() {
            break;
        }
    }
    for (id, node) in cluster.nodes.iter().enumerate() {
        let snap = node.snapshot();
        assert_eq!(snap.kv, expected_kv, "node {id} KV diverged");
    }

    // Kill the active leader and prove failover + resumed commit completes within 500 ms.
    let old_leader = cluster.current_leader().expect("active leader before kill");
    let kill_time_ns = cluster.queue.now_ns();
    cluster.kill_node(old_leader);

    let new_leader = cluster.wait_for_leader(500_000_000);
    assert_ne!(new_leader, old_leader);

    let post_failover_req = TOTAL_OPS + 1;
    cluster.submit_client_request(
        new_leader,
        post_failover_req,
        KvCommand::Put {
            key: "k0".into(),
            value: "after-failover".into(),
        },
    );
    cluster.run_until_complete(500_000_000);
    let recovery_ns = cluster.queue.now_ns() - kill_time_ns;

    assert!(cluster.pending_client.is_empty(), "post-failover write stalled");
    assert!(cluster.errors.is_empty(), "post-failover errors: {:?}", cluster.errors);
    assert_eq!(cluster.completed_ok, (TOTAL_OPS + 1) as usize);
    assert!(
        recovery_ns <= 500_000_000,
        "failover + commit recovery took {} ms (> 500 ms)",
        recovery_ns / 1_000_000
    );

    assert_eq!(cluster.nodes[new_leader as usize].snapshot().role, Role::Leader);
}
