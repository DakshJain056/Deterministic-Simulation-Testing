//! Virtual fault-injecting network with directed asymmetric partitions.

use raft_core::NodeId;
use rand::Rng;
use rand_chacha::ChaCha8Rng;
use std::collections::BTreeSet;

/// Fault and latency parameters controlling [`VirtualNetwork::route_message`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct NetworkConfig {
    pub drop_prob: f64,
    pub dup_prob: f64,
    pub reorder_prob: f64,
    pub min_latency_ns: u64,
    pub max_latency_ns: u64,
    pub blackhole_active: bool,
}

impl Default for NetworkConfig {
    fn default() -> Self {
        Self {
            drop_prob: 0.0,
            dup_prob: 0.0,
            reorder_prob: 0.0,
            min_latency_ns: 1_000_000,
            max_latency_ns: 10_000_000,
            blackhole_active: false,
        }
    }
}

/// Deterministic in-memory network model supporting asymmetric partitions, drops, reordering, and duplicates.
#[derive(Debug, Clone)]
pub struct VirtualNetwork {
    pub config: NetworkConfig,
    /// Directed blocked edges `(from, to)`; blocking `(0, 1)` does not block `(1, 0)`.
    pub blocked_links: BTreeSet<(NodeId, NodeId)>,
}

impl VirtualNetwork {
    /// Creates a new unpartitioned virtual network with the given configuration.
    pub fn new(config: NetworkConfig) -> Self {
        Self {
            config,
            blocked_links: BTreeSet::new(),
        }
    }

    /// Blocks traffic strictly from `from` to `to` without affecting `to -> from`.
    pub fn block_directed(&mut self, from: NodeId, to: NodeId) {
        if from != to {
            self.blocked_links.insert((from, to));
        }
    }

    /// Bidirectionally isolates `node` from every other node in `all_nodes`.
    pub fn partition_isolate(&mut self, node: NodeId, all_nodes: &[NodeId]) {
        for &peer in all_nodes {
            if peer != node {
                self.blocked_links.insert((node, peer));
                self.blocked_links.insert((peer, node));
            }
        }
    }

    /// Bidirectionally partitions `group_a` from `group_b`.
    pub fn partition_split(&mut self, group_a: &[NodeId], group_b: &[NodeId]) {
        for &a in group_a {
            for &b in group_b {
                if a != b {
                    self.blocked_links.insert((a, b));
                    self.blocked_links.insert((b, a));
                }
            }
        }
    }

    /// Clears all directed partitions.
    pub fn heal_all(&mut self) {
        self.blocked_links.clear();
    }

    /// Returns `true` if `from -> to` is currently blocked by a blackhole or partition rule.
    pub fn is_blocked(&self, from: NodeId, to: NodeId) -> bool {
        self.config.blackhole_active || self.blocked_links.contains(&(from, to))
    }

    /// Returns all currently blocked directed links in deterministic sorted order.
    pub fn blocked_links_vec(&self) -> Vec<(NodeId, NodeId)> {
        self.blocked_links.iter().copied().collect()
    }

    /// Routes one RPC from `from` to `to`, returning:
    /// - `0` delays if blackholed, partitioned, or dropped,
    /// - `1` delay for normal or reordered delivery,
    /// - `2` delays if duplicated.
    pub fn route_message(&self, from: NodeId, to: NodeId, rng: &mut ChaCha8Rng) -> Vec<u64> {
        if self.is_blocked(from, to) {
            return Vec::new();
        }

        let drop_prob = self.config.drop_prob.clamp(0.0, 1.0);
        if drop_prob > 0.0 && rng.gen_bool(drop_prob) {
            return Vec::new();
        }

        let mut delay = self.sample_latency(rng);
        let reorder_prob = self.config.reorder_prob.clamp(0.0, 1.0);
        if reorder_prob > 0.0 && rng.gen_bool(reorder_prob) {
            delay = delay.saturating_add(self.sample_reorder_jitter(rng));
        }

        let dup_prob = self.config.dup_prob.clamp(0.0, 1.0);
        if dup_prob > 0.0 && rng.gen_bool(dup_prob) {
            let dup_delay = self.sample_latency(rng);
            vec![delay, dup_delay]
        } else {
            vec![delay]
        }
    }

    fn sample_latency(&self, rng: &mut ChaCha8Rng) -> u64 {
        let min = self.config.min_latency_ns;
        let max = self.config.max_latency_ns.max(min);
        rng.gen_range(min..=max)
    }

    fn sample_reorder_jitter(&self, rng: &mut ChaCha8Rng) -> u64 {
        let min = self.config.min_latency_ns;
        let max = self.config.max_latency_ns.max(min);
        let base = max.max(1);
        let upper = base.saturating_mul(4);
        rng.gen_range(base..=upper)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::SeedableRng;

    #[test]
    fn asymmetric_partition_blocks_one_direction_only() {
        let mut net = VirtualNetwork::new(NetworkConfig::default());
        net.block_directed(0, 1);
        let mut rng = ChaCha8Rng::seed_from_u64(42);

        assert!(net.is_blocked(0, 1));
        assert!(!net.is_blocked(1, 0));
        assert!(net.route_message(0, 1, &mut rng).is_empty());

        let reverse = net.route_message(1, 0, &mut rng);
        assert_eq!(reverse.len(), 1);
        assert!(reverse[0] >= net.config.min_latency_ns);
        assert!(reverse[0] <= net.config.max_latency_ns);

        net.heal_all();
        assert_eq!(net.route_message(0, 1, &mut rng).len(), 1);
    }

    #[test]
    fn isolate_split_and_heal_manage_directed_edges() {
        let mut net = VirtualNetwork::new(NetworkConfig::default());
        let nodes = [0, 1, 2, 3, 4];

        net.partition_isolate(0, &nodes);
        for peer in 1..5 {
            assert!(net.is_blocked(0, peer));
            assert!(net.is_blocked(peer, 0));
        }
        assert!(!net.is_blocked(1, 2));
        assert_eq!(net.blocked_links_vec().len(), 8);

        net.heal_all();
        assert!(net.blocked_links.is_empty());

        net.partition_split(&[0, 1], &[2, 3, 4]);
        assert!(!net.is_blocked(0, 1));
        assert!(!net.is_blocked(2, 4));
        assert!(net.is_blocked(0, 2));
        assert!(net.is_blocked(4, 1));
        assert_eq!(net.blocked_links_vec().len(), 12);
    }

    #[test]
    fn blackhole_drop_reorder_and_duplicate_behave_deterministically() {
        let mut rng_a = ChaCha8Rng::seed_from_u64(99);
        let mut rng_b = ChaCha8Rng::seed_from_u64(99);

        let blackhole = VirtualNetwork::new(NetworkConfig {
            blackhole_active: true,
            ..NetworkConfig::default()
        });
        assert!(blackhole.route_message(0, 1, &mut rng_a).is_empty());

        let always_drop = VirtualNetwork::new(NetworkConfig {
            drop_prob: 1.0,
            ..NetworkConfig::default()
        });
        assert!(always_drop.route_message(0, 1, &mut rng_a).is_empty());

        let dup_and_reorder = VirtualNetwork::new(NetworkConfig {
            drop_prob: 0.0,
            dup_prob: 1.0,
            reorder_prob: 1.0,
            min_latency_ns: 100,
            max_latency_ns: 200,
            blackhole_active: false,
        });
        let d_a = dup_and_reorder.route_message(0, 1, &mut rng_a);
        let _ = blackhole.route_message(0, 1, &mut rng_b);
        let _ = always_drop.route_message(0, 1, &mut rng_b);
        let d_b = dup_and_reorder.route_message(0, 1, &mut rng_b);

        assert_eq!(d_a.len(), 2);
        assert_eq!(d_a, d_b);
        assert!(d_a[0] >= 300, "reordered packet must carry extra jitter delay");
        assert!((100..=200).contains(&d_a[1]));
    }
}
