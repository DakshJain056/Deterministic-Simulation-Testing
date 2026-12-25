//! Deterministic chaos profiles and indexed fault schedules for delta debugging.

use crate::network::NetworkConfig;
use raft_core::NodeId;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

/// Length of the final recovery/liveness window (10 simulated seconds).
pub const HEAL_WINDOW_NS: u64 = 10_000_000_000;
/// Duration of an injected packet blackhole (2 simulated seconds).
pub const BLACKHOLE_DURATION_NS: u64 = 2_000_000_000;

/// Salt mixed with simulation seed so fault generation is independent of runtime RNG calls.
const CHAOS_SEED_SALT: u64 = 0xC4A0_5EED_CAFE_BABE;

/// Named composable fault-injection profiles.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum ChaosProfile {
    Clean,
    FlakyWan,
    PartitionStorm,
    CrashRecovery,
    Apocalypse,
}

impl ChaosProfile {
    /// Canonical lowercase CLI / metadata name.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Clean => "clean",
            Self::FlakyWan => "flaky-wan",
            Self::PartitionStorm => "partition-storm",
            Self::CrashRecovery => "crash-recovery",
            Self::Apocalypse => "apocalypse",
        }
    }

    /// Parses a CLI profile string into a [`ChaosProfile`].
    pub fn from_cli_name(name: &str) -> Result<Self, String> {
        match name {
            "clean" => Ok(Self::Clean),
            "flaky-wan" => Ok(Self::FlakyWan),
            "partition-storm" => Ok(Self::PartitionStorm),
            "crash-recovery" => Ok(Self::CrashRecovery),
            "apocalypse" => Ok(Self::Apocalypse),
            other => Err(format!("Unknown chaos profile: {other}")),
        }
    }

    /// Returns the 4 fault-injecting chaos profiles (excluding `Clean`).
    pub fn chaos_profiles() -> [Self; 4] {
        [
            Self::FlakyWan,
            Self::PartitionStorm,
            Self::CrashRecovery,
            Self::Apocalypse,
        ]
    }

    /// Base network parameters active before the final heal window.
    pub fn base_network_config(&self) -> NetworkConfig {
        match self {
            Self::Clean => NetworkConfig {
                drop_prob: 0.0,
                dup_prob: 0.0,
                reorder_prob: 0.0,
                min_latency_ns: 1_000_000,
                max_latency_ns: 5_000_000,
                blackhole_active: false,
            },
            Self::FlakyWan => NetworkConfig {
                drop_prob: 0.08,
                dup_prob: 0.04,
                reorder_prob: 0.12,
                min_latency_ns: 5_000_000,
                max_latency_ns: 40_000_000,
                blackhole_active: false,
            },
            Self::PartitionStorm => NetworkConfig {
                drop_prob: 0.03,
                dup_prob: 0.02,
                reorder_prob: 0.05,
                min_latency_ns: 2_000_000,
                max_latency_ns: 15_000_000,
                blackhole_active: false,
            },
            Self::CrashRecovery => NetworkConfig {
                drop_prob: 0.02,
                dup_prob: 0.02,
                reorder_prob: 0.03,
                min_latency_ns: 1_000_000,
                max_latency_ns: 10_000_000,
                blackhole_active: false,
            },
            Self::Apocalypse => NetworkConfig {
                drop_prob: 0.10,
                dup_prob: 0.05,
                reorder_prob: 0.15,
                min_latency_ns: 2_000_000,
                max_latency_ns: 25_000_000,
                blackhole_active: false,
            },
        }
    }
}

/// Individual deterministic nemesis mutation injected into the simulated cluster.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ChaosAction {
    /// Bidirectionally isolates the current leader (or `fallback_node` if leaderless).
    IsolateLeader { fallback_node: NodeId },
    /// Bidirectionally splits the cluster into two disjoint subsets (e.g. 2 vs 3).
    SplitCluster {
        group_a: Vec<NodeId>,
        group_b: Vec<NodeId>,
    },
    /// Blocks one directed link `from -> to` without affecting `to -> from`.
    AsymmetricPartition { from: NodeId, to: NodeId },
    /// Clears all active network partitions.
    HealPartitions,
    /// Crashes `node`, dropping un-`fsync`'d writes in `VirtualDisk::pending`.
    CrashNode { node: NodeId },
    /// Restarts `node` from `VirtualDisk::recover()`.
    RestartNode { node: NodeId },
    /// Starts a packet blackhole dropping all in-flight RPC sends.
    StartBlackhole,
    /// Ends an active packet blackhole.
    EndBlackhole,
    /// Scales timer delays requested by `node` by `scale` to emulate clock skew.
    SetClockSkew { node: NodeId, scale: f64 },
}

/// Indexed chaos event so delta-debugging (`--shrink`) can toggle faults cleanly by `fault_id`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ScheduledFault {
    pub fault_id: usize,
    pub timestamp_ns: u64,
    pub action: ChaosAction,
}

/// Pre-generates a deterministic, sorted fault schedule strictly inside `[min_start, heal_start_ns)`.
///
/// Fault IDs are assigned sequentially starting at `0` and remain stable regardless of
/// which IDs are later placed into `disabled_faults` during shrinking.
pub fn generate_fault_schedule(
    seed: u64,
    profile: ChaosProfile,
    node_count: u32,
    duration_ns: u64,
) -> Vec<ScheduledFault> {
    if profile == ChaosProfile::Clean || node_count < 2 {
        return Vec::new();
    }
    let heal_start_ns = duration_ns.saturating_sub(HEAL_WINDOW_NS);
    let min_start_ns = 600_000_000u64; // Allow initial leader election before chaos begins.
    if heal_start_ns <= min_start_ns + 500_000_000 {
        return Vec::new();
    }

    let mut rng = ChaCha8Rng::seed_from_u64(seed ^ CHAOS_SEED_SALT);
    let mut raw: Vec<(u64, ChaosAction)> = Vec::new();
    let max_concurrent_crashes = usize::min(2, ((node_count - 1) / 2).max(1) as usize);
    let mut crash_windows: Vec<(u64, u64, NodeId)> = Vec::new();

    // Schedule per-node timer skew for realistic drift across elections/heartbeats.
    let skew_count = match profile {
        ChaosProfile::FlakyWan => 1,
        ChaosProfile::PartitionStorm => 1,
        ChaosProfile::CrashRecovery => 2,
        ChaosProfile::Apocalypse => node_count.min(3),
        ChaosProfile::Clean => 0,
    };
    for _ in 0..skew_count {
        let t = rng.gen_range(min_start_ns..heal_start_ns.saturating_sub(500_000_000));
        let node = rng.gen_range(0..node_count);
        let scale = match profile {
            ChaosProfile::Apocalypse => rng.gen_range(60..=160) as f64 / 100.0,
            _ => rng.gen_range(75..=135) as f64 / 100.0,
        };
        raw.push((t, ChaosAction::SetClockSkew { node, scale }));
    }

    // Schedule periodic 2-second blackholes when enabled by profile.
    let max_blackholes = match profile {
        ChaosProfile::FlakyWan => 1,
        ChaosProfile::PartitionStorm => 1,
        ChaosProfile::CrashRecovery => 0,
        ChaosProfile::Apocalypse => 2,
        ChaosProfile::Clean => 0,
    };
    let mut bh_cursor = min_start_ns + rng.gen_range(1_000_000_000..=3_000_000_000);
    for _ in 0..max_blackholes {
        if bh_cursor + BLACKHOLE_DURATION_NS >= heal_start_ns {
            break;
        }
        raw.push((bh_cursor, ChaosAction::StartBlackhole));
        raw.push((bh_cursor + BLACKHOLE_DURATION_NS, ChaosAction::EndBlackhole));
        bh_cursor = bh_cursor
            .saturating_add(BLACKHOLE_DURATION_NS)
            .saturating_add(rng.gen_range(3_000_000_000..=6_000_000_000));
    }

    // Main fault loop advancing across the active chaos window.
    let (step_min_ms, step_max_ms) = match profile {
        ChaosProfile::FlakyWan => (2_500, 5_000),
        ChaosProfile::PartitionStorm => (1_200, 2_800),
        ChaosProfile::CrashRecovery => (1_200, 2_600),
        ChaosProfile::Apocalypse => (900, 2_200),
        ChaosProfile::Clean => return Vec::new(),
    };

    let mut t = min_start_ns;
    while t < heal_start_ns.saturating_sub(400_000_000) {
        let roll: u8 = rng.gen_range(0..100);
        match profile {
            ChaosProfile::FlakyWan => {
                if roll < 50 {
                    let (from, to) = random_pair(node_count, &mut rng);
                    raw.push((t, ChaosAction::AsymmetricPartition { from, to }));
                } else {
                    raw.push((t, ChaosAction::HealPartitions));
                }
            }
            ChaosProfile::PartitionStorm => {
                if roll < 25 {
                    let fallback_node = rng.gen_range(0..node_count);
                    raw.push((t, ChaosAction::IsolateLeader { fallback_node }));
                } else if roll < 55 {
                    let (group_a, group_b) = random_split(node_count, &mut rng);
                    raw.push((t, ChaosAction::SplitCluster { group_a, group_b }));
                } else if roll < 78 {
                    let (from, to) = random_pair(node_count, &mut rng);
                    raw.push((t, ChaosAction::AsymmetricPartition { from, to }));
                } else {
                    raw.push((t, ChaosAction::HealPartitions));
                }
            }
            ChaosProfile::CrashRecovery => {
                if roll < 55 {
                    schedule_crash_window(
                        t,
                        heal_start_ns,
                        node_count,
                        max_concurrent_crashes,
                        &mut crash_windows,
                        &mut raw,
                        &mut rng,
                    );
                } else if roll < 80 {
                    let (from, to) = random_pair(node_count, &mut rng);
                    raw.push((t, ChaosAction::AsymmetricPartition { from, to }));
                } else {
                    raw.push((t, ChaosAction::HealPartitions));
                }
            }
            ChaosProfile::Apocalypse => {
                if roll < 18 {
                    let fallback_node = rng.gen_range(0..node_count);
                    raw.push((t, ChaosAction::IsolateLeader { fallback_node }));
                } else if roll < 36 {
                    let (group_a, group_b) = random_split(node_count, &mut rng);
                    raw.push((t, ChaosAction::SplitCluster { group_a, group_b }));
                } else if roll < 54 {
                    let (from, to) = random_pair(node_count, &mut rng);
                    raw.push((t, ChaosAction::AsymmetricPartition { from, to }));
                } else if roll < 82 {
                    schedule_crash_window(
                        t,
                        heal_start_ns,
                        node_count,
                        max_concurrent_crashes,
                        &mut crash_windows,
                        &mut raw,
                        &mut rng,
                    );
                } else {
                    raw.push((t, ChaosAction::HealPartitions));
                }
            }
            ChaosProfile::Clean => {}
        }

        let delta_ns = rng.gen_range(step_min_ms..=step_max_ms) * 1_000_000;
        t = t.saturating_add(delta_ns);
    }

    // Sort strictly by timestamp while keeping insertion order for ties.
    raw.sort_by_key(|(ts, _)| *ts);
    raw.into_iter()
        .enumerate()
        .map(|(fault_id, (timestamp_ns, action))| ScheduledFault {
            fault_id,
            timestamp_ns,
            action,
        })
        .collect()
}

/// Returns `true` if `fault_id` is enabled (not masked out by `disabled_faults`).
pub fn is_fault_enabled(fault_id: usize, disabled_faults: &BTreeSet<usize>) -> bool {
    !disabled_faults.contains(&fault_id)
}

fn schedule_crash_window(
    start_ns: u64,
    heal_start_ns: u64,
    node_count: u32,
    max_concurrent: usize,
    crash_windows: &mut Vec<(u64, u64, NodeId)>,
    out: &mut Vec<(u64, ChaosAction)>,
    rng: &mut ChaCha8Rng,
) {
    crash_windows.retain(|&(_, end, _)| end > start_ns);
    if crash_windows.len() >= max_concurrent {
        return;
    }
    let candidates: Vec<NodeId> = (0..node_count)
        .filter(|id| !crash_windows.iter().any(|&(_, _, n)| n == *id))
        .collect();
    if candidates.is_empty() {
        return;
    }
    let node = candidates[rng.gen_range(0..candidates.len())];
    let dur_ns = rng.gen_range(800..=3_200) * 1_000_000;
    let end_ns = start_ns
        .saturating_add(dur_ns)
        .min(heal_start_ns.saturating_sub(100_000_000));
    if end_ns <= start_ns + 200_000_000 {
        return;
    }
    crash_windows.push((start_ns, end_ns, node));
    out.push((start_ns, ChaosAction::CrashNode { node }));
    out.push((end_ns, ChaosAction::RestartNode { node }));
}

fn random_pair(node_count: u32, rng: &mut ChaCha8Rng) -> (NodeId, NodeId) {
    let from = rng.gen_range(0..node_count);
    let offset = rng.gen_range(1..node_count);
    let to = (from + offset) % node_count;
    (from, to)
}

fn random_split(node_count: u32, rng: &mut ChaCha8Rng) -> (Vec<NodeId>, Vec<NodeId>) {
    let mut ids: Vec<NodeId> = (0..node_count).collect();
    // Deterministic Fisher-Yates shuffle.
    for i in (1..ids.len()).rev() {
        let j = rng.gen_range(0..=i);
        ids.swap(i, j);
    }
    let split_at = (ids.len() / 2).max(1);
    let mut group_a = ids[..split_at].to_vec();
    let mut group_b = ids[split_at..].to_vec();
    group_a.sort_unstable();
    group_b.sort_unstable();
    (group_a, group_b)
}
