//! Multi-core fuzz runner, deterministic single-seed replayer, and mutation benchmark CLI.

mod proxy_cmd;
mod verify_cmd;

use clap::{Parser, Subcommand};
use oracle::{
    bug_label, check_linearizability, linearizability::PartitionCheckOutcome, run_with_oracles,
    shrink, CheckCoverage, InconclusiveSearch, InvalidHistoryError, KeyCheckSummary,
    OracleObserver, RunOracleOutcome, ShrinkError, TraceRecorder, TraceVerdictExportV1,
    VerdictCheckV1, VerdictMode, VerdictOutcome, VerdictV1, VERDICT_VERSION,
};
use raft_core::{BugConfig, KvCommand, NodeId, RaftNode, Role, TraceFile, ViolationReport};
use rayon::prelude::*;
use sim_kernel::{run_simulation_with_observer, ChaosProfile, SimConfig, SimObserver};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

#[derive(Debug, Parser)]
#[command(
    name = "chaos-cli",
    about = "Deterministic Simulation Testing CLI for Sans-IO Raft"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Run seeds 0..N in parallel via rayon and report throughput, latency, failover, and violations.
    Fuzz {
        /// Fault-injection profile: clean|flaky-wan|partition-storm|crash-recovery|apocalypse.
        #[arg(long)]
        profile: String,
        /// Number of deterministic seeds to run (0..seeds).
        #[arg(long)]
        seeds: u64,
        /// Virtual simulation duration per seed (e.g. 30s, 60s, 500ms, 2m).
        #[arg(long, default_value = "60s")]
        sim_duration: String,
        /// Number of rayon worker threads (0 = auto-detect logical CPUs).
        #[arg(long, default_value_t = 0)]
        workers: usize,
        /// Optional Raft bug to inject (default: none).
        #[arg(long, default_value = "none")]
        inject_bug: String,
    },
    /// Deterministically replay a single seed with optional shrinking, trace export, or hash-only output.
    Replay {
        /// Simulation seed to replay.
        #[arg(long)]
        seed: u64,
        /// Fault-injection profile: clean|flaky-wan|partition-storm|crash-recovery|apocalypse.
        #[arg(long)]
        profile: String,
        /// Virtual simulation duration (e.g. 30s, 60s).
        #[arg(long, default_value = "30s")]
        sim_duration: String,
        /// Optional Raft bug to inject (default: none).
        #[arg(long, default_value = "none")]
        inject_bug: String,
        /// Run delta debugging (ddmin) to isolate a minimal failing fault mask.
        #[arg(long)]
        shrink: bool,
        /// Export the recorded TraceFile JSON to this path.
        #[arg(long)]
        export_trace: Option<PathBuf>,
        /// Export a versioned VerdictV1 + TraceFile JSON envelope (verdict_version: 1) to this path.
        #[arg(long)]
        export_verdict: Option<PathBuf>,
        /// Print ONLY the final Blake3 hex digest to stdout (used by check_determinism.sh).
        #[arg(long)]
        print_hash_only: bool,
    },
    /// Run the 5-bug Raft mutation suite and print a Markdown benchmark table.
    BenchmarkMutations {
        /// Number of seeds (0..seeds) to run per injected bug.
        #[arg(long)]
        seeds: u64,
        /// Fault-injection profile (default: apocalypse).
        #[arg(long, default_value = "apocalypse")]
        profile: String,
        /// Virtual simulation duration per seed (default: 60s).
        #[arg(long, default_value = "60s")]
        sim_duration: String,
        /// Number of rayon worker threads (0 = auto-detect logical CPUs).
        #[arg(long, default_value_t = 0)]
        workers: usize,
    },
    /// Verify any language's NDJSON operation history for linearizability (CI gate).
    Verify {
        /// Path to the NDJSON history file (.jsonl).
        path: PathBuf,
        /// Sequential reference model: kv|register|lock|counter|queue.
        #[arg(long)]
        model: String,
        /// Run delta debugging (ddmin) to shrink failing histories to a minimal subset.
        #[arg(long)]
        shrink: bool,
        /// Optional path to write a standalone zero-server HTML counterexample report.
        #[arg(long)]
        html: Option<PathBuf>,
        /// Optional path to write the (shrunk) counterexample Vec<HistoryOp> JSON.
        #[arg(long)]
        json_out: Option<PathBuf>,
    },
    /// Run a localhost TCP chaos proxy + process nemesis + workload harness from chaos.toml.
    ProxyTest {
        /// Path to the chaos.toml configuration file.
        #[arg(long)]
        config: PathBuf,
    },
}

/// Narrowly scoped wall-clock timer used strictly for CLI benchmark reporting (`ADR-001`).
#[allow(clippy::disallowed_types)]
pub(crate) struct WallTimer(std::time::Instant);

impl WallTimer {
    #[allow(clippy::disallowed_types)]
    pub(crate) fn start() -> Self {
        Self(std::time::Instant::now())
    }

    pub(crate) fn elapsed_secs_f64(&self) -> f64 {
        self.0.elapsed().as_secs_f64()
    }

    pub(crate) fn elapsed_ms_f64(&self) -> f64 {
        self.0.elapsed().as_secs_f64() * 1_000.0
    }
}

/// Wraps `OracleObserver` to capture leaderless failover gaps without allocating trace event vectors.
struct MetricsObserver {
    inner: OracleObserver,
    had_leader: bool,
    leader_gap_start_ns: Option<u64>,
    failover_times_ns: Vec<u64>,
}

impl MetricsObserver {
    fn new(max_events: usize) -> Self {
        Self {
            inner: OracleObserver::new(TraceRecorder::new().with_max_events(max_events)),
            had_leader: false,
            leader_gap_start_ns: None,
            failover_times_ns: Vec::new(),
        }
    }

    fn record_leader_state(
        &mut self,
        timestamp_ns: u64,
        nodes: &[RaftNode],
        crashed: &BTreeSet<NodeId>,
    ) {
        let has_live_leader = nodes
            .iter()
            .any(|n| !crashed.contains(&n.id) && n.role == Role::Leader);

        if has_live_leader {
            if let Some(gap_start) = self.leader_gap_start_ns.take() {
                self.failover_times_ns
                    .push(timestamp_ns.saturating_sub(gap_start));
            }
            self.had_leader = true;
        } else if self.had_leader && self.leader_gap_start_ns.is_none() {
            self.leader_gap_start_ns = Some(timestamp_ns);
        }
    }
}

impl SimObserver for MetricsObserver {
    fn on_rpc_sent(
        &mut self,
        timestamp_ns: u64,
        from: NodeId,
        to: NodeId,
        rpc: &raft_core::RaftRpc,
        delivered_ns: Option<u64>,
        dropped: bool,
    ) {
        self.inner
            .on_rpc_sent(timestamp_ns, from, to, rpc, delivered_ns, dropped);
    }

    fn on_node_crash(&mut self, timestamp_ns: u64, node: NodeId, crashed: bool) {
        self.inner.on_node_crash(timestamp_ns, node, crashed);
    }

    fn on_partition_change(&mut self, timestamp_ns: u64, blocked_links: &[(NodeId, NodeId)]) {
        self.inner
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
        self.inner
            .on_client_op(timestamp_ns, op_id, client_id, phase, target_node, summary);
    }

    fn on_step_complete(
        &mut self,
        timestamp_ns: u64,
        nodes: &[RaftNode],
        crashed: &BTreeSet<NodeId>,
    ) -> Result<(), ViolationReport> {
        self.record_leader_state(timestamp_ns, nodes, crashed);
        self.inner.on_step_complete(timestamp_ns, nodes, crashed)
    }
}

#[derive(Debug, Clone)]
enum SeedOracleOutcome {
    Pass,
    Safety(ViolationReport),
    Linearizability {
        report: ViolationReport,
        coverage: CheckCoverage,
        inconclusive_keys: Vec<String>,
        checks: Vec<KeyCheckSummary>,
    },
    InvalidHistory(InvalidHistoryError),
    Inconclusive(InconclusiveSearch),
}

impl SeedOracleOutcome {
    fn violation_report(&self) -> Option<&ViolationReport> {
        match self {
            Self::Safety(r) | Self::Linearizability { report: r, .. } => Some(r),
            Self::Pass | Self::InvalidHistory(_) | Self::Inconclusive(_) => None,
        }
    }
}

#[derive(Debug, Clone)]
struct SeedRunResult {
    seed: u64,
    duration_ns: u64,
    events_processed: u64,
    completed_ops: u64,
    total_ops: u64,
    write_latencies_ns: Vec<u64>,
    failover_times_ns: Vec<u64>,
    oracle_outcome: SeedOracleOutcome,
    liveness_error: Option<String>,
    wall_ms: f64,
}

#[derive(Debug, Clone)]
struct FuzzSummary {
    seeds: u64,
    wall_secs: f64,
    total_sim_ns: u128,
    total_events: u64,
    total_completed_ops: u64,
    total_ops: u64,
    p50_commit_ms: Option<f64>,
    p99_commit_ms: Option<f64>,
    mean_failover_ms: Option<f64>,
    failover_count: usize,
    safety_violations: u64,
    linearizability_violations: u64,
    invalid_histories: u64,
    inconclusive_seeds: u64,
    partial_coverage_seeds: u64,
    liveness_violations: u64,
    first_violation: Option<(u64, SeedOracleOutcome)>,
    first_invalid: Option<(u64, InvalidHistoryError)>,
    first_inconclusive: Option<(u64, InconclusiveSearch)>,
    first_liveness: Option<(u64, String)>,
}

#[derive(Debug, Clone)]
struct BugBenchmarkRow {
    bug_name: String,
    detected: u64,
    total_seeds: u64,
    invalid_seeds: u64,
    inconclusive_seeds: u64,
    partial_coverage_seeds: u64,
    median_ttd_virtual_ms: Option<f64>,
    median_ttd_wall_ms: Option<f64>,
    triggering_oracle: String,
    first_seed: Option<u64>,
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let result = match cli.command {
        Commands::Fuzz {
            profile,
            seeds,
            sim_duration,
            workers,
            inject_bug,
        } => run_fuzz(&profile, seeds, &sim_duration, workers, &inject_bug),
        Commands::Replay {
            seed,
            profile,
            sim_duration,
            inject_bug,
            shrink: do_shrink,
            export_trace,
            export_verdict,
            print_hash_only,
        } => run_replay(
            seed,
            &profile,
            &sim_duration,
            &inject_bug,
            do_shrink,
            export_trace.as_deref(),
            export_verdict.as_deref(),
            print_hash_only,
        ),
        Commands::BenchmarkMutations {
            seeds,
            profile,
            sim_duration,
            workers,
        } => run_benchmark_mutations(seeds, &profile, &sim_duration, workers),
        Commands::Verify {
            path,
            model,
            shrink: do_shrink,
            html,
            json_out,
        } => {
            return verify_cmd::run_verify(
                &path,
                &model,
                do_shrink,
                html.as_deref(),
                json_out.as_deref(),
            );
        }
        Commands::ProxyTest { config } => {
            return proxy_cmd::run_proxy_test(&config);
        }
    };

    match result {
        Ok(code) => code,
        Err(err) => {
            eprintln!("error: {err}");
            ExitCode::FAILURE
        }
    }
}

fn run_fuzz(
    profile_str: &str,
    seeds: u64,
    duration_str: &str,
    workers: usize,
    bug_str: &str,
) -> Result<ExitCode, String> {
    let profile = ChaosProfile::from_cli_name(profile_str)?;
    let duration_ns = parse_duration_ns(duration_str)?;
    let bugs = BugConfig::from_cli_name(bug_str)?;
    let pool = build_rayon_pool(workers)?;
    let effective_workers = if workers == 0 {
        rayon::current_num_threads()
    } else {
        workers
    };

    let timer = WallTimer::start();
    let results: Vec<SeedRunResult> = pool.install(|| {
        (0..seeds)
            .into_par_iter()
            .map(|seed| execute_seed_with_metrics(seed, profile, duration_ns, bugs))
            .collect()
    });
    let wall_secs = timer.elapsed_secs_f64();

    let summary = aggregate_fuzz_results(&results, wall_secs);
    let safe_wall = summary.wall_secs.max(1e-9);
    let events_per_sec = summary.total_events as f64 / safe_wall;
    let ops_per_sec = summary.total_completed_ops as f64 / safe_wall;
    let total_sim_secs = summary.total_sim_ns as f64 / 1_000_000_000.0;
    let cluster_hours_per_min = total_sim_secs / (60.0 * safe_wall);

    println!("=== chaos-cli fuzz summary ===");
    println!(
        "Profile: {} | Bug: {} | Seeds: {} | Sim/seed: {} | Workers: {} | Wall: {:.2}s",
        profile.as_str(),
        bug_label(&bugs),
        summary.seeds,
        duration_str,
        effective_workers,
        summary.wall_secs
    );
    println!(
        "Throughput: {:.0} events/s | {:.1} completed ops/s ({} completed / {} total) | {:.2} cluster-hours/min",
        events_per_sec,
        ops_per_sec,
        summary.total_completed_ops,
        summary.total_ops,
        cluster_hours_per_min
    );
    println!(
        "Commit latency (Put/CAS): p50={} | p99={}",
        format_opt_ms(summary.p50_commit_ms),
        format_opt_ms(summary.p99_commit_ms)
    );
    if summary.failover_count > 0 {
        println!(
            "Mean leader failover time: {} ({} failovers)",
            format_opt_ms(summary.mean_failover_ms),
            summary.failover_count
        );
    } else {
        println!("Mean leader failover time: N/A (0 failovers)");
    }
    println!(
        "Violations: safety={} | linearizability={} | liveness={}",
        summary.safety_violations, summary.linearizability_violations, summary.liveness_violations
    );
    println!(
        "Non-conclusive: invalid={} | inconclusive={} | partial_coverage={}",
        summary.invalid_histories, summary.inconclusive_seeds, summary.partial_coverage_seeds
    );

    let bug_flag = if bugs == BugConfig::default() {
        String::new()
    } else {
        format!(" --inject-bug {}", bug_label(&bugs))
    };

    if let Some((fail_seed, kind)) = &summary.first_violation {
        if let Some(report) = kind.violation_report() {
            println!(
                "FIRST VIOLATION: seed={} oracle={} t={:.1}ms msg=\"{}\"",
                fail_seed,
                report.oracle,
                report.timestamp_ns as f64 / 1_000_000.0,
                report.message
            );
            if let SeedOracleOutcome::Linearizability {
                coverage: CheckCoverage::Partial,
                inconclusive_keys,
                checks,
                ..
            } = kind
            {
                if !inconclusive_keys.is_empty() {
                    let conclusive = checks
                        .iter()
                        .filter(|c| !matches!(c.outcome, PartitionCheckOutcome::Inconclusive { .. }))
                        .count();
                    println!(
                        "Partial coverage on seed={fail_seed} ({conclusive}/{} key(s) conclusive); inconclusive key(s): {}",
                        checks.len(),
                        inconclusive_keys.join(", ")
                    );
                }
            }
            println!(
                "Reproduce: chaos-cli replay --seed {} --profile {} --sim-duration {}{}",
                fail_seed,
                profile.as_str(),
                duration_str,
                bug_flag
            );
        }
    }

    if let Some((bad_seed, err)) = &summary.first_invalid {
        eprintln!(
            "FIRST INVALID HISTORY: seed={} key='{}' op={} msg=\"{}\"",
            bad_seed, err.key, err.op_id, err.message
        );
        return Ok(ExitCode::from(2));
    }

    if summary.first_violation.is_some() {
        return Ok(ExitCode::FAILURE);
    }

    if let Some((inc_seed, inc)) = &summary.first_inconclusive {
        println!(
            "FIRST INCONCLUSIVE: seed={} key='{}' coverage={} msg=\"{}\"",
            inc_seed,
            inc.key,
            inc.coverage.as_str(),
            inc.message
        );
        return Ok(ExitCode::from(3));
    }

    if let Some((fail_seed, msg)) = &summary.first_liveness {
        println!("FIRST LIVENESS FAILURE: seed={fail_seed} msg=\"{msg}\"");
        println!(
            "Reproduce: chaos-cli replay --seed {} --profile {} --sim-duration {}{}",
            fail_seed,
            profile.as_str(),
            duration_str,
            bug_flag
        );
        return Ok(ExitCode::FAILURE);
    }

    Ok(ExitCode::SUCCESS)
}

#[allow(clippy::too_many_arguments)]
fn run_replay(
    seed: u64,
    profile_str: &str,
    duration_str: &str,
    bug_str: &str,
    do_shrink: bool,
    export_path: Option<&Path>,
    export_verdict_path: Option<&Path>,
    print_hash_only: bool,
) -> Result<ExitCode, String> {
    let profile = ChaosProfile::from_cli_name(profile_str)?;
    let duration_ns = parse_duration_ns(duration_str)?;
    let bugs = BugConfig::from_cli_name(bug_str)?;
    if let (Some(trace_path), Some(verdict_path)) = (export_path, export_verdict_path) {
        if trace_path == verdict_path {
            return Err(format!(
                "--export-trace and --export-verdict must point to different files ('{}')",
                trace_path.display()
            ));
        }
    }
    let mut cfg = SimConfig::new(seed, profile, bugs);
    cfg.duration_ns = duration_ns;

    if do_shrink {
        let result = match shrink(&cfg) {
            Ok(res) => res,
            Err(err) => {
                if let Some(path) = export_verdict_path {
                    let export = TraceVerdictExportV1 {
                        verdict: err.to_verdict_v1(VerdictMode::Diagnostic),
                        trace: None,
                    };
                    write_verdict_export_json(path, &export)?;
                }
                return match err {
                    ShrinkError::InvalidHistory(invalid) => {
                        eprintln!(
                            "error: invalid client history (key='{}', op={}): {}",
                            invalid.key, invalid.op_id, invalid.message
                        );
                        Ok(ExitCode::from(2))
                    }
                    ShrinkError::Inconclusive(inc) => {
                        eprintln!(
                            "inconclusive: linearizability search incomplete (key='{}', coverage={}, inconclusive_keys=[{}]): {}",
                            inc.key,
                            inc.coverage.as_str(),
                            inc.inconclusive_keys.join(", "),
                            inc.message
                        );
                        Ok(ExitCode::from(3))
                    }
                    other => Err(other.to_string()),
                };
            }
        };
        let hash = result.trace_file.metadata.blake3_hash.clone();
        if let Some(path) = export_path {
            write_trace_json(path, &result.trace_file)?;
        }
        if let Some(path) = export_verdict_path {
            let export = TraceVerdictExportV1 {
                verdict: result.verdict_v1(VerdictMode::Diagnostic),
                trace: Some(result.trace_file.clone()),
            };
            write_verdict_export_json(path, &export)?;
        }
        if print_hash_only {
            println!("{hash}");
            return Ok(ExitCode::SUCCESS);
        }
        println!("=== chaos-cli replay (shrunk) ===");
        println!(
            "Seed: {} | Profile: {} | Bug: {} | Faults: {} -> {} | Blake3: {}",
            seed,
            profile.as_str(),
            bug_label(&bugs),
            result.original_fault_count,
            result.minimal_fault_count,
            hash
        );
        if let Some(v) = &result.trace_file.violation {
            println!(
                "Violation: oracle={} t={:.1}ms coverage={} msg=\"{}\"",
                v.oracle,
                v.timestamp_ns as f64 / 1_000_000.0,
                result.coverage.as_str(),
                v.message
            );
            if !result.inconclusive_keys.is_empty() {
                println!("Inconclusive keys: {}", result.inconclusive_keys.join(", "));
            }
        }
        if let Some(path) = export_path {
            println!(
                "Exported {} events to {}",
                result.trace_file.events.len(),
                path.display()
            );
        }
        if let Some(path) = export_verdict_path {
            println!("Exported verdict v1 to {}", path.display());
        }
        return Ok(ExitCode::SUCCESS);
    }

    let keep_full_trace = export_path.is_some() || export_verdict_path.is_some();
    let (outcome, recorder, oracle_outcome) = run_with_oracles(&cfg, keep_full_trace);
    let trace_hash = recorder.blake3_hash();
    let violation = oracle_outcome.violation_report().cloned();
    let trace_file = if keep_full_trace {
        Some(recorder.build_trace_file(
            cfg.seed,
            cfg.profile.as_str(),
            &bug_label(&cfg.bugs),
            cfg.node_count as usize,
            outcome.duration_ns,
            false,
            violation,
        ))
    } else {
        None
    };

    if let (Some(path), Some(tf)) = (export_path, trace_file.as_ref()) {
        write_trace_json(path, tf)?;
    }
    if let (Some(path), Some(tf)) = (export_verdict_path, trace_file) {
        let verdict = match (&oracle_outcome, &outcome.liveness_error) {
            (RunOracleOutcome::Pass, Some(msg)) => VerdictV1 {
                verdict_version: VERDICT_VERSION,
                mode: VerdictMode::Diagnostic,
                outcome: VerdictOutcome::Violation,
                reason: "liveness_violation".to_string(),
                coverage: CheckCoverage::Complete,
                inconclusive_keys: Vec::new(),
                violation: None,
                invalid_input: None,
                checks: vec![
                    VerdictCheckV1 {
                        scope: "raft_safety".to_string(),
                        key: None,
                        outcome: "verified".to_string(),
                        reason: "no_safety_violation".to_string(),
                        coverage: CheckCoverage::Complete,
                        witness_refs: Vec::new(),
                    },
                    VerdictCheckV1 {
                        scope: "linearizability".to_string(),
                        key: None,
                        outcome: "verified".to_string(),
                        reason: "all_partitions_linearizable".to_string(),
                        coverage: CheckCoverage::Complete,
                        witness_refs: Vec::new(),
                    },
                    VerdictCheckV1 {
                        scope: "liveness".to_string(),
                        key: None,
                        outcome: "violation".to_string(),
                        reason: msg.clone(),
                        coverage: CheckCoverage::Complete,
                        witness_refs: Vec::new(),
                    },
                ],
            },
            _ => oracle_outcome.to_verdict_v1(VerdictMode::Diagnostic),
        };
        let export = TraceVerdictExportV1 {
            verdict,
            trace: Some(tf),
        };
        write_verdict_export_json(path, &export)?;
    }

    if print_hash_only {
        println!("{trace_hash}");
        return Ok(ExitCode::SUCCESS);
    }

    println!("=== chaos-cli replay ===");
    println!(
        "Seed: {} | Profile: {} | Bug: {} | Sim: {:.1}ms | Events: {} | Ops: {}",
        seed,
        profile.as_str(),
        bug_label(&bugs),
        outcome.duration_ns as f64 / 1_000_000.0,
        outcome.events_processed,
        outcome.history.len()
    );
    println!("Blake3 (trace):  {trace_hash}");
    println!("Blake3 (kernel): {}", outcome.blake3_hash);
    let exit_code = match &oracle_outcome {
        RunOracleOutcome::Violation {
            report: v,
            coverage,
            inconclusive_keys,
            ..
        } => {
            println!(
                "Violation: oracle={} t={:.1}ms coverage={} msg=\"{}\"",
                v.oracle,
                v.timestamp_ns as f64 / 1_000_000.0,
                coverage.as_str(),
                v.message
            );
            if !inconclusive_keys.is_empty() {
                println!("Inconclusive keys: {}", inconclusive_keys.join(", "));
            }
            ExitCode::SUCCESS
        }
        RunOracleOutcome::InvalidHistory(err) => {
            eprintln!(
                "Invalid history: key='{}' op={} msg=\"{}\"",
                err.key, err.op_id, err.message
            );
            ExitCode::from(2)
        }
        RunOracleOutcome::Inconclusive(inc) => {
            println!(
                "Inconclusive: key='{}' coverage={} inconclusive_keys=[{}] msg=\"{}\"",
                inc.key,
                inc.coverage.as_str(),
                inc.inconclusive_keys.join(", "),
                inc.message
            );
            ExitCode::from(3)
        }
        RunOracleOutcome::Pass => {
            if let Some(msg) = &outcome.liveness_error {
                println!("Liveness error: {msg}");
            } else {
                println!("Result: PASS (no safety, linearizability, or liveness violations)");
            }
            ExitCode::SUCCESS
        }
    };
    if let Some(path) = export_path {
        println!(
            "Exported {} events to {}",
            recorder.events().len(),
            path.display()
        );
    }
    if let Some(path) = export_verdict_path {
        println!("Exported verdict v1 to {}", path.display());
    }

    Ok(exit_code)
}

fn run_benchmark_mutations(
    seeds: u64,
    profile_str: &str,
    duration_str: &str,
    workers: usize,
) -> Result<ExitCode, String> {
    let profile = ChaosProfile::from_cli_name(profile_str)?;
    let duration_ns = parse_duration_ns(duration_str)?;
    let pool = build_rayon_pool(workers)?;
    let effective_workers = if workers == 0 {
        rayon::current_num_threads()
    } else {
        workers
    };

    let bench_timer = WallTimer::start();
    let mut rows = Vec::new();
    for bug_name in BugConfig::all_bug_names() {
        let bugs = BugConfig::from_cli_name(bug_name)?;
        let results: Vec<SeedRunResult> = pool.install(|| {
            (0..seeds)
                .into_par_iter()
                .map(|seed| execute_seed_with_metrics(seed, profile, duration_ns, bugs))
                .collect()
        });
        rows.push(summarize_bug_row(bug_name, seeds, &results));
    }
    let total_wall_secs = bench_timer.elapsed_secs_f64();

    println!(
        "Mutation benchmark (profile=`{}`, seeds={}, sim_duration=`{}`, workers={}, wall={:.2}s):",
        profile.as_str(),
        seeds,
        duration_str,
        effective_workers,
        total_wall_secs
    );
    println!();
    print!("{}", format_mutation_table(&rows));

    let total_invalid: u64 = rows.iter().map(|r| r.invalid_seeds).sum();
    let total_inconclusive: u64 = rows.iter().map(|r| r.inconclusive_seeds).sum();
    let total_partial: u64 = rows.iter().map(|r| r.partial_coverage_seeds).sum();
    if total_invalid > 0 || total_inconclusive > 0 || total_partial > 0 {
        println!();
        println!(
            "Non-conclusive (excluded from mutation kills): invalid={total_invalid} | inconclusive={total_inconclusive} | partial_coverage={total_partial}"
        );
    }

    let mut repros = Vec::new();
    for row in &rows {
        if let Some(seed) = row.first_seed {
            repros.push(format!(
                "- `{}`: `chaos-cli replay --seed {} --profile {} --sim-duration {} --inject-bug {}`",
                row.bug_name,
                seed,
                profile.as_str(),
                duration_str,
                row.bug_name
            ));
        }
    }
    if !repros.is_empty() {
        println!();
        println!("First reproducible failing seeds:");
        for line in repros {
            println!("{line}");
        }
    }

    if total_invalid > 0 {
        return Ok(ExitCode::from(2));
    }
    Ok(ExitCode::SUCCESS)
}

fn execute_seed_with_metrics(
    seed: u64,
    profile: ChaosProfile,
    duration_ns: u64,
    bugs: BugConfig,
) -> SeedRunResult {
    let mut cfg = SimConfig::new(seed, profile, bugs);
    cfg.duration_ns = duration_ns;

    let timer = WallTimer::start();
    let mut observer = MetricsObserver::new(0);
    let outcome = run_simulation_with_observer(&cfg, &mut observer);
    let oracle_outcome = if let Some(report) = outcome.violation {
        SeedOracleOutcome::Safety(report)
    } else {
        match RunOracleOutcome::from_linearizability(check_linearizability(&outcome.history)) {
            RunOracleOutcome::Pass => SeedOracleOutcome::Pass,
            RunOracleOutcome::Violation {
                report,
                coverage,
                inconclusive_keys,
                checks,
            } => SeedOracleOutcome::Linearizability {
                report,
                coverage,
                inconclusive_keys,
                checks,
            },
            RunOracleOutcome::InvalidHistory(err) => SeedOracleOutcome::InvalidHistory(err),
            RunOracleOutcome::Inconclusive(inc) => SeedOracleOutcome::Inconclusive(inc),
        }
    };
    let wall_ms = timer.elapsed_ms_f64();

    let mut completed_ops = 0u64;
    let mut write_latencies_ns = Vec::new();
    for op in &outcome.history {
        if let (Some(end_ns), Some(_)) = (op.complete_ns, op.result.as_ref()) {
            completed_ops += 1;
            if matches!(op.cmd, KvCommand::Put { .. } | KvCommand::Cas { .. }) {
                write_latencies_ns.push(end_ns.saturating_sub(op.invoke_ns));
            }
        }
    }

    SeedRunResult {
        seed,
        duration_ns: outcome.duration_ns,
        events_processed: outcome.events_processed,
        completed_ops,
        total_ops: outcome.history.len() as u64,
        write_latencies_ns,
        failover_times_ns: observer.failover_times_ns,
        oracle_outcome,
        liveness_error: outcome.liveness_error,
        wall_ms,
    }
}

fn aggregate_fuzz_results(results: &[SeedRunResult], wall_secs: f64) -> FuzzSummary {
    let mut total_sim_ns = 0u128;
    let mut total_events = 0u64;
    let mut total_completed_ops = 0u64;
    let mut total_ops = 0u64;
    let mut all_write_latencies = Vec::new();
    let mut all_failovers = Vec::new();
    let mut safety_violations = 0u64;
    let mut linearizability_violations = 0u64;
    let mut invalid_histories = 0u64;
    let mut inconclusive_seeds = 0u64;
    let mut partial_coverage_seeds = 0u64;
    let mut liveness_violations = 0u64;
    let mut first_violation: Option<(u64, SeedOracleOutcome)> = None;
    let mut first_invalid: Option<(u64, InvalidHistoryError)> = None;
    let mut first_inconclusive: Option<(u64, InconclusiveSearch)> = None;
    let mut first_liveness: Option<(u64, String)> = None;

    for r in results {
        total_sim_ns += u128::from(r.duration_ns);
        total_events += r.events_processed;
        total_completed_ops += r.completed_ops;
        total_ops += r.total_ops;
        all_write_latencies.extend_from_slice(&r.write_latencies_ns);
        all_failovers.extend_from_slice(&r.failover_times_ns);

        match &r.oracle_outcome {
            SeedOracleOutcome::Safety(_) => {
                safety_violations += 1;
                if first_violation
                    .as_ref()
                    .is_none_or(|(best_seed, _)| r.seed < *best_seed)
                {
                    first_violation = Some((r.seed, r.oracle_outcome.clone()));
                }
            }
            SeedOracleOutcome::Linearizability { coverage, .. } => {
                linearizability_violations += 1;
                if *coverage == CheckCoverage::Partial {
                    partial_coverage_seeds += 1;
                }
                if first_violation
                    .as_ref()
                    .is_none_or(|(best_seed, _)| r.seed < *best_seed)
                {
                    first_violation = Some((r.seed, r.oracle_outcome.clone()));
                }
            }
            SeedOracleOutcome::InvalidHistory(err) => {
                invalid_histories += 1;
                if first_invalid
                    .as_ref()
                    .is_none_or(|(best_seed, _)| r.seed < *best_seed)
                {
                    first_invalid = Some((r.seed, err.clone()));
                }
            }
            SeedOracleOutcome::Inconclusive(inc) => {
                inconclusive_seeds += 1;
                if inc.coverage == CheckCoverage::Partial {
                    partial_coverage_seeds += 1;
                }
                if first_inconclusive
                    .as_ref()
                    .is_none_or(|(best_seed, _)| r.seed < *best_seed)
                {
                    first_inconclusive = Some((r.seed, inc.clone()));
                }
            }
            SeedOracleOutcome::Pass => {
                if let Some(msg) = &r.liveness_error {
                    liveness_violations += 1;
                    if first_liveness
                        .as_ref()
                        .is_none_or(|(best_seed, _)| r.seed < *best_seed)
                    {
                        first_liveness = Some((r.seed, msg.clone()));
                    }
                }
            }
        }
    }

    all_write_latencies.sort_unstable();
    let p50_commit_ms =
        percentile_ns(&all_write_latencies, 0.50).map(|ns| ns as f64 / 1_000_000.0);
    let p99_commit_ms =
        percentile_ns(&all_write_latencies, 0.99).map(|ns| ns as f64 / 1_000_000.0);

    let failover_count = all_failovers.len();
    let mean_failover_ms = if failover_count == 0 {
        None
    } else {
        let sum: u128 = all_failovers.iter().copied().map(u128::from).sum();
        Some((sum as f64 / failover_count as f64) / 1_000_000.0)
    };

    FuzzSummary {
        seeds: results.len() as u64,
        wall_secs,
        total_sim_ns,
        total_events,
        total_completed_ops,
        total_ops,
        p50_commit_ms,
        p99_commit_ms,
        mean_failover_ms,
        failover_count,
        safety_violations,
        linearizability_violations,
        invalid_histories,
        inconclusive_seeds,
        partial_coverage_seeds,
        liveness_violations,
        first_violation,
        first_invalid,
        first_inconclusive,
        first_liveness,
    }
}

fn summarize_bug_row(bug_name: &str, total_seeds: u64, results: &[SeedRunResult]) -> BugBenchmarkRow {
    let mut virtual_ttd_ms = Vec::new();
    let mut wall_ttd_ms = Vec::new();
    let mut oracle_counts: BTreeMap<String, u64> = BTreeMap::new();
    let mut first_seed: Option<u64> = None;
    let mut invalid_seeds = 0u64;
    let mut inconclusive_seeds = 0u64;
    let mut partial_coverage_seeds = 0u64;

    for r in results {
        match &r.oracle_outcome {
            SeedOracleOutcome::Safety(report) => {
                virtual_ttd_ms.push(report.timestamp_ns as f64 / 1_000_000.0);
                wall_ttd_ms.push(r.wall_ms);
                *oracle_counts.entry(report.oracle.clone()).or_insert(0) += 1;
                if first_seed.is_none_or(|best| r.seed < best) {
                    first_seed = Some(r.seed);
                }
            }
            SeedOracleOutcome::Linearizability {
                report, coverage, ..
            } => {
                virtual_ttd_ms.push(report.timestamp_ns as f64 / 1_000_000.0);
                wall_ttd_ms.push(r.wall_ms);
                *oracle_counts.entry(report.oracle.clone()).or_insert(0) += 1;
                if *coverage == CheckCoverage::Partial {
                    partial_coverage_seeds += 1;
                }
                if first_seed.is_none_or(|best| r.seed < best) {
                    first_seed = Some(r.seed);
                }
            }
            SeedOracleOutcome::InvalidHistory(_) => {
                invalid_seeds += 1;
            }
            SeedOracleOutcome::Inconclusive(inc) => {
                inconclusive_seeds += 1;
                if inc.coverage == CheckCoverage::Partial {
                    partial_coverage_seeds += 1;
                }
            }
            SeedOracleOutcome::Pass => {}
        }
    }

    let detected = virtual_ttd_ms.len() as u64;
    let triggering_oracle = format_oracle_breakdown(&oracle_counts);

    BugBenchmarkRow {
        bug_name: bug_name.to_string(),
        detected,
        total_seeds,
        invalid_seeds,
        inconclusive_seeds,
        partial_coverage_seeds,
        median_ttd_virtual_ms: median_f64(&mut virtual_ttd_ms),
        median_ttd_wall_ms: median_f64(&mut wall_ttd_ms),
        triggering_oracle,
        first_seed,
    }
}

fn format_oracle_breakdown(counts: &BTreeMap<String, u64>) -> String {
    if counts.is_empty() {
        return "—".to_string();
    }
    if counts.len() == 1 {
        return counts.keys().next().cloned().unwrap_or_else(|| "—".into());
    }
    let mut pairs: Vec<(&String, &u64)> = counts.iter().collect();
    pairs.sort_by(|a, b| b.1.cmp(a.1).then_with(|| a.0.cmp(b.0)));
    pairs
        .into_iter()
        .map(|(name, count)| format!("{name} ({count})"))
        .collect::<Vec<_>>()
        .join(", ")
}

fn format_mutation_table(rows: &[BugBenchmarkRow]) -> String {
    let mut out = String::new();
    out.push_str("| Injected Bug | Detection Rate | Median TTD (Virtual) | Median TTD (Wall) | Triggering Oracle | First Failing Seed |\n");
    out.push_str("| :--- | :--- | :--- | :--- | :--- | :--- |\n");
    for row in rows {
        let rate_pct = if row.total_seeds == 0 {
            0.0
        } else {
            (row.detected as f64 / row.total_seeds as f64) * 100.0
        };
        let rate = format!("{}/{} ({:.1}%)", row.detected, row.total_seeds, rate_pct);
        let virt = format_opt_ms(row.median_ttd_virtual_ms);
        let wall = format_opt_ms(row.median_ttd_wall_ms);
        let seed = row
            .first_seed
            .map_or_else(|| "—".to_string(), |s| format!("`{s}`"));
        out.push_str(&format!(
            "| `{}` | {} | {} | {} | {} | {} |\n",
            row.bug_name, rate, virt, wall, row.triggering_oracle, seed
        ));
    }
    out
}

fn format_opt_ms(val: Option<f64>) -> String {
    val.map_or_else(|| "N/A".to_string(), |ms| format!("{ms:.1} ms"))
}

fn percentile_ns(sorted: &[u64], p: f64) -> Option<u64> {
    if sorted.is_empty() {
        return None;
    }
    let clamped = p.clamp(0.0, 1.0);
    let idx = ((sorted.len() - 1) as f64 * clamped).round() as usize;
    sorted.get(idx).copied()
}

fn median_f64(values: &mut [f64]) -> Option<f64> {
    if values.is_empty() {
        return None;
    }
    values.sort_by(f64::total_cmp);
    let mid = values.len() / 2;
    if values.len() % 2 == 1 {
        Some(values[mid])
    } else {
        Some((values[mid - 1] + values[mid]) / 2.0)
    }
}

fn parse_duration_ns(input: &str) -> Result<u64, String> {
    let s = input.trim();
    if s.is_empty() {
        return Err("Duration cannot be empty".to_string());
    }
    let (num_str, multiplier): (&str, u64) = if let Some(v) = s.strip_suffix("ns") {
        (v, 1)
    } else if let Some(v) = s.strip_suffix("us") {
        (v, 1_000)
    } else if let Some(v) = s.strip_suffix("ms") {
        (v, 1_000_000)
    } else if let Some(v) = s.strip_suffix('s') {
        (v, 1_000_000_000)
    } else if let Some(v) = s.strip_suffix('m') {
        (v, 60 * 1_000_000_000)
    } else if let Some(v) = s.strip_suffix('h') {
        (v, 3_600 * 1_000_000_000)
    } else {
        return Err(format!(
            "Invalid duration '{input}': expected integer followed by ns, us, ms, s, m, or h"
        ));
    };

    let value: u64 = num_str
        .trim()
        .parse()
        .map_err(|_| format!("Invalid duration number in '{input}'"))?;
    if value == 0 {
        return Err(format!("Duration must be greater than zero: '{input}'"));
    }
    value
        .checked_mul(multiplier)
        .ok_or_else(|| format!("Duration overflows u64 nanoseconds: '{input}'"))
}

fn build_rayon_pool(workers: usize) -> Result<rayon::ThreadPool, String> {
    let mut builder = rayon::ThreadPoolBuilder::new();
    if workers > 0 {
        builder = builder.num_threads(workers);
    }
    builder
        .build()
        .map_err(|e| format!("Failed to build rayon thread pool: {e}"))
}

fn write_json_creating_parents(path: &Path, json: &str, label: &str) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent).map_err(|e| {
                format!(
                    "Failed to create parent directory '{}': {e}",
                    parent.display()
                )
            })?;
        }
    }
    fs::write(path, json)
        .map_err(|e| format!("Failed to write {label} '{}': {e}", path.display()))
}

fn write_trace_json(path: &Path, trace: &TraceFile) -> Result<(), String> {
    let json = TraceRecorder::to_json_pretty(trace)
        .map_err(|e| format!("Failed to serialize trace JSON: {e}"))?;
    write_json_creating_parents(path, &json, "trace file")
}

fn write_verdict_export_json(path: &Path, export: &TraceVerdictExportV1) -> Result<(), String> {
    let json = export
        .to_json_pretty()
        .map_err(|e| format!("Failed to serialize verdict export JSON: {e}"))?;
    write_json_creating_parents(path, &json, "verdict export file")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_duration_ns_handles_units_and_rejects_invalid() {
        assert_eq!(parse_duration_ns("42ns").unwrap(), 42);
        assert_eq!(parse_duration_ns("10us").unwrap(), 10_000);
        assert_eq!(parse_duration_ns("500ms").unwrap(), 500_000_000);
        assert_eq!(parse_duration_ns("30s").unwrap(), 30_000_000_000);
        assert_eq!(parse_duration_ns("2m").unwrap(), 120_000_000_000);
        assert_eq!(parse_duration_ns("1h").unwrap(), 3_600_000_000_000);
        assert!(parse_duration_ns("").is_err());
        assert!(parse_duration_ns("0s").is_err());
        assert!(parse_duration_ns("30").is_err());
        assert!(parse_duration_ns("abcms").is_err());
    }

    #[test]
    fn percentile_and_median_calculations() {
        assert_eq!(percentile_ns(&[], 0.50), None);
        let samples = vec![10, 20, 30, 40, 50];
        assert_eq!(percentile_ns(&samples, 0.0), Some(10));
        assert_eq!(percentile_ns(&samples, 0.50), Some(30));
        assert_eq!(percentile_ns(&samples, 0.99), Some(50));

        let mut odd = vec![30.0, 10.0, 20.0];
        assert_eq!(median_f64(&mut odd), Some(20.0));
        let mut even = vec![40.0, 10.0, 30.0, 20.0];
        assert_eq!(median_f64(&mut even), Some(25.0));
        let mut empty: Vec<f64> = Vec::new();
        assert_eq!(median_f64(&mut empty), None);
    }

    #[test]
    fn metrics_observer_records_leader_failover_gap() {
        let mut obs = MetricsObserver::new(0);
        let ids = vec![0, 1, 2];
        let mut nodes: Vec<RaftNode> = ids
            .iter()
            .map(|&id| {
                let disk = raft_core::PersistentState {
                    current_term: 0,
                    voted_for: None,
                    log: Vec::new(),
                };
                RaftNode::new(id, ids.clone(), disk, BugConfig::default(), 7)
            })
            .collect();
        let crashed = BTreeSet::new();

        // Initial leaderless startup must NOT count as a failover.
        obs.record_leader_state(0, &nodes, &crashed);
        assert!(obs.failover_times_ns.is_empty());

        nodes[0].role = Role::Leader;
        obs.record_leader_state(100_000_000, &nodes, &crashed);
        assert!(obs.failover_times_ns.is_empty());

        // Leader steps down / crashes -> gap starts at 200ms and ends at 450ms.
        nodes[0].role = Role::Follower;
        obs.record_leader_state(200_000_000, &nodes, &crashed);
        obs.record_leader_state(300_000_000, &nodes, &crashed);
        nodes[1].role = Role::Leader;
        obs.record_leader_state(450_000_000, &nodes, &crashed);
        assert_eq!(obs.failover_times_ns, vec![250_000_000]);
    }

    #[test]
    fn fuzz_selects_lowest_failing_seed_and_classifies_oracles() {
        let safety = ViolationReport {
            timestamp_ns: 1_000_000,
            oracle: "StateMachineSafety".into(),
            message: "diverged".into(),
        };
        let lin = ViolationReport {
            timestamp_ns: 2_000_000,
            oracle: "Linearizability".into(),
            message: "stale read".into(),
        };
        let results = vec![
            SeedRunResult {
                seed: 5,
                duration_ns: 10_000_000_000,
                events_processed: 100,
                completed_ops: 20,
                total_ops: 22,
                write_latencies_ns: vec![5_000_000, 15_000_000],
                failover_times_ns: vec![200_000_000],
                oracle_outcome: SeedOracleOutcome::Linearizability {
                    report: lin,
                    coverage: CheckCoverage::Partial,
                    inconclusive_keys: vec!["k1".into()],
                    checks: Vec::new(),
                },
                liveness_error: None,
                wall_ms: 12.0,
            },
            SeedRunResult {
                seed: 2,
                duration_ns: 10_000_000_000,
                events_processed: 120,
                completed_ops: 10,
                total_ops: 12,
                write_latencies_ns: vec![10_000_000],
                failover_times_ns: vec![400_000_000],
                oracle_outcome: SeedOracleOutcome::Safety(safety),
                liveness_error: None,
                wall_ms: 8.0,
            },
            SeedRunResult {
                seed: 0,
                duration_ns: 10_000_000_000,
                events_processed: 90,
                completed_ops: 15,
                total_ops: 15,
                write_latencies_ns: vec![],
                failover_times_ns: vec![],
                oracle_outcome: SeedOracleOutcome::Pass,
                liveness_error: Some("no leader".into()),
                wall_ms: 5.0,
            },
            SeedRunResult {
                seed: 7,
                duration_ns: 10_000_000_000,
                events_processed: 50,
                completed_ops: 5,
                total_ops: 6,
                write_latencies_ns: vec![],
                failover_times_ns: vec![],
                oracle_outcome: SeedOracleOutcome::InvalidHistory(InvalidHistoryError {
                    key: "k0".into(),
                    op_id: 9,
                    message: "reversed".into(),
                }),
                liveness_error: None,
                wall_ms: 3.0,
            },
            SeedRunResult {
                seed: 8,
                duration_ns: 10_000_000_000,
                events_processed: 50,
                completed_ops: 5,
                total_ops: 6,
                write_latencies_ns: vec![],
                failover_times_ns: vec![],
                oracle_outcome: SeedOracleOutcome::Inconclusive(InconclusiveSearch {
                    key: "k2".into(),
                    timestamp_ns: 100,
                    message: "budget exhausted".into(),
                    coverage: CheckCoverage::Unknown,
                    inconclusive_keys: vec!["k2".into()],
                    checks: Vec::new(),
                }),
                liveness_error: None,
                wall_ms: 4.0,
            },
        ];

        let summary = aggregate_fuzz_results(&results, 2.0);
        assert_eq!(summary.safety_violations, 1);
        assert_eq!(summary.linearizability_violations, 1);
        assert_eq!(summary.invalid_histories, 1);
        assert_eq!(summary.inconclusive_seeds, 1);
        assert_eq!(summary.partial_coverage_seeds, 1);
        assert_eq!(summary.liveness_violations, 1);
        assert_eq!(summary.first_violation.as_ref().unwrap().0, 2);
        assert_eq!(
            summary
                .first_violation
                .as_ref()
                .unwrap()
                .1
                .violation_report()
                .unwrap()
                .oracle,
            "StateMachineSafety"
        );
        assert_eq!(summary.first_invalid.as_ref().unwrap().0, 7);
        assert_eq!(summary.first_inconclusive.as_ref().unwrap().0, 8);
        assert_eq!(summary.first_liveness.as_ref().unwrap().0, 0);
        assert_eq!(summary.mean_failover_ms, Some(300.0));
        assert_eq!(summary.p50_commit_ms, Some(10.0));

        // Mutation kills must ONLY count conclusive Safety/Linearizability violations (never invalid/inconclusive).
        let row = summarize_bug_row("stale-leader-read", results.len() as u64, &results);
        assert_eq!(row.detected, 2);
        assert_eq!(row.invalid_seeds, 1);
        assert_eq!(row.inconclusive_seeds, 1);
        assert_eq!(row.partial_coverage_seeds, 1);
        assert_eq!(row.first_seed, Some(2));
    }

    #[test]
    fn replay_dual_hash_and_trace_export_roundtrip() {
        let cfg = SimConfig {
            duration_ns: 12_000_000_000,
            ..SimConfig::new(7, ChaosProfile::Clean, BugConfig::default())
        };
        let (out_a, rec_a, oracle_a) = run_with_oracles(&cfg, true);
        let (_out_b, rec_b, oracle_b) = run_with_oracles(&cfg, false);
        assert_eq!(oracle_a, RunOracleOutcome::Pass);
        assert_eq!(oracle_b, RunOracleOutcome::Pass);
        assert_eq!(rec_a.blake3_hash(), rec_b.blake3_hash());

        let trace = rec_a.build_trace_file(
            cfg.seed,
            cfg.profile.as_str(),
            &bug_label(&cfg.bugs),
            cfg.node_count as usize,
            out_a.duration_ns,
            false,
            oracle_a.violation_report().cloned(),
        );
        let json = TraceRecorder::to_json_pretty(&trace).unwrap();
        let decoded: TraceFile = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded.metadata.blake3_hash, rec_b.blake3_hash());
        assert_eq!(decoded.metadata.seed, 7);
        assert_eq!(decoded.metadata.profile, "clean");
        assert!(decoded.violation.is_none());
        assert!(!decoded.events.is_empty());
    }

    #[test]
    fn mutation_table_formats_clean_markdown() {
        let rows = vec![
            BugBenchmarkRow {
                bug_name: "figure8".into(),
                detected: 18,
                total_seeds: 20,
                invalid_seeds: 0,
                inconclusive_seeds: 0,
                partial_coverage_seeds: 0,
                median_ttd_virtual_ms: Some(4125.5),
                median_ttd_wall_ms: Some(32.1),
                triggering_oracle: "StateMachineSafety".into(),
                first_seed: Some(0),
            },
            BugBenchmarkRow {
                bug_name: "missing-fsync-vote".into(),
                detected: 0,
                total_seeds: 20,
                invalid_seeds: 0,
                inconclusive_seeds: 0,
                partial_coverage_seeds: 0,
                median_ttd_virtual_ms: None,
                median_ttd_wall_ms: None,
                triggering_oracle: "—".into(),
                first_seed: None,
            },
        ];
        let table = format_mutation_table(&rows);
        assert!(table.contains("| `figure8` | 18/20 (90.0%) | 4125.5 ms | 32.1 ms | StateMachineSafety | `0` |"));
        assert!(table.contains("| `missing-fsync-vote` | 0/20 (0.0%) | N/A | N/A | — | — |"));
    }

    #[test]
    fn replay_cli_parses_export_verdict_and_preserves_partial_export() {
        let parsed = Cli::try_parse_from([
            "chaos-cli",
            "replay",
            "--seed",
            "1",
            "--profile",
            "partition-storm",
            "--export-trace",
            "out_trace.json",
            "--export-verdict",
            "out_verdict.json",
        ])
        .unwrap();
        match parsed.command {
            Commands::Replay {
                export_trace,
                export_verdict,
                ..
            } => {
                assert_eq!(export_trace.as_deref(), Some(Path::new("out_trace.json")));
                assert_eq!(
                    export_verdict.as_deref(),
                    Some(Path::new("out_verdict.json"))
                );
            }
            other => panic!("expected Replay command, got {other:?}"),
        }

        let rec = TraceRecorder::new();
        let tf = rec.build_trace_file(1, "clean", "none", 5, 100, false, None);
        let outcome = RunOracleOutcome::Violation {
            report: ViolationReport {
                timestamp_ns: 50,
                oracle: "Linearizability".into(),
                message: "Key 'k0': stale read".into(),
            },
            coverage: CheckCoverage::Partial,
            inconclusive_keys: vec!["k1".into()],
            checks: vec![
                KeyCheckSummary {
                    key: "k0".into(),
                    outcome: oracle::linearizability::PartitionCheckOutcome::Violation {
                        message: "Key 'k0': stale read".into(),
                    },
                    coverage: CheckCoverage::Complete,
                },
                KeyCheckSummary {
                    key: "k1".into(),
                    outcome: oracle::linearizability::PartitionCheckOutcome::Inconclusive {
                        message: "budget exhausted".into(),
                    },
                    coverage: CheckCoverage::Unknown,
                },
            ],
        };
        let export = TraceVerdictExportV1 {
            verdict: outcome.to_verdict_v1(VerdictMode::Diagnostic),
            trace: Some(tf),
        };
        let json = export.to_json_pretty().unwrap();
        let decoded = TraceVerdictExportV1::from_json_str(&json).unwrap();
        assert_eq!(decoded.verdict.coverage, CheckCoverage::Partial);
        assert_eq!(decoded.verdict.inconclusive_keys, vec!["k1"]);
        assert_eq!(decoded.verdict.checks.len(), 2);
        assert_eq!(
            decoded.verdict.violation.as_ref().unwrap().oracle,
            "Linearizability"
        );

        // Reject identical --export-trace and --export-verdict paths before writing.
        let same = Path::new("same_out.json");
        assert!(run_replay(42, "clean", "12s", "none", false, Some(same), Some(same), false).is_err());

        // Exercise real run_replay end-to-end into a unique temp directory.
        let dir = std::env::temp_dir().join(format!("chaos_cli_q01_replay_{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        let trace_p = dir.join("clean_trace.json");
        let verdict_p = dir.join("clean_verdict.json");
        let code = run_replay(
            42,
            "clean",
            "12s",
            "none",
            false,
            Some(&trace_p),
            Some(&verdict_p),
            false,
        )
        .unwrap();
        assert_eq!(code, ExitCode::SUCCESS);
        let legacy: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&trace_p).unwrap()).unwrap();
        assert!(legacy.get("verdict_version").is_none());
        let env = TraceVerdictExportV1::from_json_str(&fs::read_to_string(&verdict_p).unwrap())
            .unwrap();
        assert_eq!(env.verdict.outcome, VerdictOutcome::Verified);
        assert_eq!(env.verdict.coverage, CheckCoverage::Complete);
        let _ = fs::remove_dir_all(&dir);
    }
}
