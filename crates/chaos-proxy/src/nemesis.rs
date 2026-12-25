use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use thiserror::Error;
use tokio::net::TcpStream;
use tokio::time::Instant;

use crate::config::{ChaosSpec, ConfigError, NodeSpec, ProxyConfig, RunMode, WorkloadSpec};
use crate::proxy::{ProxyError, ProxyMesh};

const NEMESIS_SEED_SALT: u64 = 0xD15E_A5E5_C4A0_5EED;
const STARTUP_PROBE_INTERVAL: Duration = Duration::from_millis(25);
const WORKLOAD_GRACE_TIMEOUT: Duration = Duration::from_secs(5);
const SESSION_OPS_LOG_NAME: &str = "ops.jsonl";

/// Environment variable passing the exact run-owned `ops.jsonl` path to the workload.
pub const OPS_LOG_ENV_VAR: &str = "CHAOS_OPS_LOG";

static RUN_DIR_COUNTER: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Error)]
pub enum NemesisError {
    #[error("invalid chaos config: {0}")]
    InvalidConfig(#[from] ConfigError),
    #[error("failed to create run directory {path}: {source}")]
    CreateRunDir {
        path: String,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to open log file {path}: {source}")]
    OpenLog {
        path: String,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to spawn {label} command {cmd:?}: {source}")]
    Spawn {
        label: String,
        cmd: String,
        #[source]
        source: std::io::Error,
    },
    #[error("invalid listen_addr for node {node_id} ({addr:?}): {reason}")]
    InvalidListenAddr {
        node_id: u32,
        addr: String,
        reason: String,
    },
    #[error("node {node_id} exited before becoming ready ({status}); logs in {}", run_dir.display())]
    NodeExitedDuringStartup {
        node_id: u32,
        status: String,
        run_dir: PathBuf,
    },
    #[error("timed out after {timeout:?} waiting for node(s) {pending_nodes:?} to accept TCP connections; logs in {}", run_dir.display())]
    StartupTimeout {
        pending_nodes: Vec<u32>,
        timeout: Duration,
        run_dir: PathBuf,
    },
    #[error("failed to poll node {node_id} status: {source}; logs in {}", run_dir.display())]
    WaitNode {
        node_id: u32,
        #[source]
        source: std::io::Error,
        run_dir: PathBuf,
    },
    #[error("workload exited with non-zero code {code} ({status}); logs in {}", run_dir.display())]
    WorkloadExitedNonZero {
        code: i32,
        status: String,
        run_dir: PathBuf,
    },
    #[error("workload terminated by signal {signal:?} ({status}); logs in {}", run_dir.display())]
    WorkloadSignaled {
        signal: Option<i32>,
        status: String,
        run_dir: PathBuf,
    },
    #[error("workload did not exit within {timeout:?} grace period and was terminated; logs in {}", run_dir.display())]
    WorkloadTimedOut { timeout: Duration, run_dir: PathBuf },
    #[error("failed to poll workload exit status: {source}; logs in {}", run_dir.display())]
    WorkloadWait {
        #[source]
        source: std::io::Error,
        run_dir: PathBuf,
    },
    #[error("workload terminal exit status was unavailable; logs in {}", run_dir.display())]
    WorkloadStatusUnavailable { run_dir: PathBuf },
    #[error("workload did not create fresh run-owned ops_log {}; logs in {}", path.display(), run_dir.display())]
    MissingOpsLog { path: PathBuf, run_dir: PathBuf },
    #[error("invalid run-owned ops_log {}: {reason}; logs in {}", path.display(), run_dir.display())]
    InvalidOpsLogArtifact {
        path: PathBuf,
        reason: String,
        run_dir: PathBuf,
    },
    #[error("failed to inspect ops_log {}: {source}; logs in {}", path.display(), run_dir.display())]
    ReadOpsLog {
        path: PathBuf,
        #[source]
        source: std::io::Error,
        run_dir: PathBuf,
    },
    #[error("unknown node id {0}")]
    UnknownNode(u32),
    #[error("proxy error: {0}")]
    Proxy(#[from] ProxyError),
    #[error("failed to build Tokio runtime: {0}")]
    Runtime(std::io::Error),
    #[error("interrupted by SIGINT; all child processes terminated and reaped")]
    Interrupted,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NemesisAction {
    KillNode { node_id: u32 },
    RestartNode { node_id: u32 },
    IsolateNode { node_id: u32 },
    HealNode { node_id: u32 },
    BlackholeStart,
    BlackholeEnd,
    BeginHeal,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduledNemesisEvent {
    pub at_ms: u64,
    pub action: NemesisAction,
}

impl NemesisAction {
    fn sort_rank(&self) -> u8 {
        match self {
            Self::KillNode { .. } => 0,
            Self::IsolateNode { .. } => 1,
            Self::BlackholeStart => 2,
            Self::RestartNode { .. } => 3,
            Self::HealNode { .. } => 4,
            Self::BlackholeEnd => 5,
            Self::BeginHeal => 6,
        }
    }
}

/// Summary returned after a proxy chaos session completes cleanly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionReport {
    pub run_dir: PathBuf,
    pub mode: RunMode,
    pub ops_log_path: Option<PathBuf>,
    pub node_count: usize,
    pub kills: u64,
    pub restarts: u64,
    pub isolations: u64,
    pub blackholes: u64,
    pub dropped_connections: u64,
    pub workload_exit_code: Option<i32>,
}

struct ManagedChild {
    child: Child,
    pid: u32,
    reaped: bool,
}

impl ManagedChild {
    fn new(child: Child) -> Self {
        let pid = child.id();
        Self {
            child,
            pid,
            reaped: false,
        }
    }

    fn try_wait(&mut self) -> std::io::Result<Option<ExitStatus>> {
        if self.reaped {
            return Ok(None);
        }
        let status = self.child.try_wait()?;
        if status.is_some() {
            self.reaped = true;
        }
        Ok(status)
    }

    fn kill_and_reap(&mut self) {
        if self.reaped {
            return;
        }
        // Only signal and wait while this `Child` handle still owns the unreaped PID,
        // preventing accidental signals against reused OS PIDs.
        if matches!(self.child.try_wait(), Ok(Some(_))) {
            self.reaped = true;
            return;
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
        self.reaped = true;
    }
}

/// Rewrites `{ops_log}` placeholders and exact `configured_ops_log` arguments
/// so the workload writes directly to the fresh run-owned `ops_log_path`.
pub fn resolve_workload_args(
    args: &[String],
    ops_log_path: &Path,
    configured_ops_log: &str,
) -> Vec<String> {
    let target = ops_log_path.to_string_lossy();
    args.iter()
        .map(|arg| {
            if arg == "{ops_log}" {
                target.to_string()
            } else if arg.contains("{ops_log}") {
                arg.replace("{ops_log}", target.as_ref())
            } else if !configured_ops_log.is_empty() && arg == configured_ops_log {
                target.to_string()
            } else if !configured_ops_log.is_empty() {
                if let Some(prefix) = arg.strip_suffix(configured_ops_log) {
                    if prefix.ends_with('=') {
                        return format!("{prefix}{target}");
                    }
                }
                arg.clone()
            } else {
                arg.clone()
            }
        })
        .collect()
}

/// RAII guard owning every spawned node and workload child process.
///
/// Guarantees that every still-live child process is `SIGKILL`ed and reaped on
/// normal exit, early error return, panic unwinding, or `SIGINT` cancellation.
pub struct ProcessGuard {
    run_dir: PathBuf,
    children: BTreeMap<u32, ManagedChild>,
    workload: Option<ManagedChild>,
    workload_exit_status: Option<ExitStatus>,
}

impl ProcessGuard {
    pub fn new(run_dir: PathBuf) -> Result<Self, NemesisError> {
        fs::create_dir_all(&run_dir).map_err(|source| NemesisError::CreateRunDir {
            path: run_dir.display().to_string(),
            source,
        })?;
        Ok(Self {
            run_dir,
            children: BTreeMap::new(),
            workload: None,
            workload_exit_status: None,
        })
    }

    pub fn run_dir(&self) -> &Path {
        &self.run_dir
    }

    pub fn spawn_node(&mut self, spec: &NodeSpec) -> Result<u32, NemesisError> {
        // Reap any previous instance of this node before spawning its replacement.
        self.kill_node(spec.id);
        let log_path = self.run_dir.join(format!("node-{}.log", spec.id));
        let label = format!("node {}", spec.id);
        let child = spawn_logged(&label, &spec.cmd, &spec.args, &[], &log_path)?;
        let managed = ManagedChild::new(child);
        let pid = managed.pid;
        self.children.insert(spec.id, managed);
        Ok(pid)
    }

    pub fn spawn_workload(&mut self, spec: &WorkloadSpec) -> Result<u32, NemesisError> {
        self.spawn_workload_inner(&spec.cmd, &spec.args, &[])
    }

    /// Spawns a workload with `CHAOS_OPS_LOG` set and matching args rewritten to
    /// the exact run-owned `ops_log_path`.
    pub fn spawn_workload_for_session(
        &mut self,
        spec: &WorkloadSpec,
        ops_log_path: &Path,
        configured_ops_log: &str,
    ) -> Result<u32, NemesisError> {
        let resolved_args = resolve_workload_args(&spec.args, ops_log_path, configured_ops_log);
        let env = [(OsStr::new(OPS_LOG_ENV_VAR), ops_log_path.as_os_str())];
        self.spawn_workload_inner(&spec.cmd, &resolved_args, &env)
    }

    fn spawn_workload_inner(
        &mut self,
        cmd: &str,
        args: &[String],
        env: &[(&OsStr, &OsStr)],
    ) -> Result<u32, NemesisError> {
        self.kill_workload();
        self.workload_exit_status = None;
        let log_path = self.run_dir.join("workload.log");
        let child = spawn_logged("workload", cmd, args, env, &log_path)?;
        let managed = ManagedChild::new(child);
        let pid = managed.pid;
        self.workload = Some(managed);
        Ok(pid)
    }

    pub fn kill_node(&mut self, node_id: u32) -> Option<u32> {
        let mut managed = self.children.remove(&node_id)?;
        let pid = managed.pid;
        managed.kill_and_reap();
        Some(pid)
    }

    pub fn kill_workload(&mut self) -> Option<u32> {
        let mut managed = self.workload.take()?;
        let pid = managed.pid;
        managed.kill_and_reap();
        Some(pid)
    }

    pub fn node_pid(&self, node_id: u32) -> Option<u32> {
        self.children
            .get(&node_id)
            .filter(|m| !m.reaped)
            .map(|m| m.pid)
    }

    pub fn check_node_exit(&mut self, node_id: u32) -> std::io::Result<Option<ExitStatus>> {
        let Some(managed) = self.children.get_mut(&node_id) else {
            return Ok(None);
        };
        match managed.try_wait() {
            Ok(None) => Ok(None),
            Ok(Some(status)) => {
                self.children.remove(&node_id);
                Ok(Some(status))
            }
            Err(err) => Err(err),
        }
    }

    pub fn is_node_alive(&mut self, node_id: u32) -> bool {
        matches!(self.check_node_exit(node_id), Ok(None)) && self.node_pid(node_id).is_some()
    }

    /// Polls the workload child at most until its first terminal `ExitStatus`,
    /// latching that status so repeated calls can never discard it.
    pub fn poll_workload(&mut self) -> std::io::Result<Option<ExitStatus>> {
        if let Some(status) = self.workload_exit_status {
            return Ok(Some(status));
        }
        let Some(managed) = self.workload.as_mut() else {
            return Ok(None);
        };
        let status = managed.try_wait()?;
        if let Some(status) = status {
            self.workload_exit_status = Some(status);
            self.workload = None;
        }
        Ok(status)
    }

    pub fn workload_exit_status(&self) -> Option<ExitStatus> {
        self.workload_exit_status
    }

    pub fn has_live_workload(&self) -> bool {
        self.workload.as_ref().is_some_and(|m| !m.reaped)
    }

    /// Idempotently kills and reaps the workload first, then all node processes.
    pub fn kill_all(&mut self) {
        self.kill_workload();
        let remaining = std::mem::take(&mut self.children);
        for (_, mut managed) in remaining {
            managed.kill_and_reap();
        }
    }
}

impl Drop for ProcessGuard {
    fn drop(&mut self) {
        self.kill_all();
    }
}

/// Manages child-process lifecycle (`spawn`, `SIGKILL`, restart) behind a `ProcessGuard`.
pub struct ProcessNemesis {
    specs: BTreeMap<u32, NodeSpec>,
    guard: ProcessGuard,
}

impl ProcessNemesis {
    pub fn new(nodes: Vec<NodeSpec>, run_dir: PathBuf) -> Result<Self, NemesisError> {
        let mut specs = BTreeMap::new();
        for node in nodes {
            specs.insert(node.id, node);
        }
        let guard = ProcessGuard::new(run_dir)?;
        Ok(Self { specs, guard })
    }

    pub fn run_dir(&self) -> &Path {
        self.guard.run_dir()
    }

    pub fn spawn_all(&mut self) -> Result<Vec<(u32, u32)>, NemesisError> {
        let specs: Vec<NodeSpec> = self.specs.values().cloned().collect();
        let mut spawned = Vec::with_capacity(specs.len());
        for spec in &specs {
            let pid = self.guard.spawn_node(spec)?;
            spawned.push((spec.id, pid));
        }
        Ok(spawned)
    }

    pub fn spawn_workload(&mut self, spec: &WorkloadSpec) -> Result<u32, NemesisError> {
        self.guard.spawn_workload(spec)
    }

    pub fn spawn_workload_for_session(
        &mut self,
        spec: &WorkloadSpec,
        ops_log_path: &Path,
        configured_ops_log: &str,
    ) -> Result<u32, NemesisError> {
        self.guard
            .spawn_workload_for_session(spec, ops_log_path, configured_ops_log)
    }

    pub fn kill_node(&mut self, node_id: u32) -> Option<u32> {
        self.guard.kill_node(node_id)
    }

    pub fn restart_node(&mut self, node_id: u32) -> Result<u32, NemesisError> {
        let spec = self
            .specs
            .get(&node_id)
            .cloned()
            .ok_or(NemesisError::UnknownNode(node_id))?;
        self.guard.spawn_node(&spec)
    }

    pub fn ensure_all_alive(&mut self) -> Result<u64, NemesisError> {
        let ids: Vec<u32> = self.specs.keys().copied().collect();
        let mut restarted = 0u64;
        for id in ids {
            if !self.guard.is_node_alive(id) {
                self.restart_node(id)?;
                restarted += 1;
            }
        }
        Ok(restarted)
    }

    pub fn check_node_exit(&mut self, node_id: u32) -> std::io::Result<Option<ExitStatus>> {
        self.guard.check_node_exit(node_id)
    }

    pub fn any_node_exited(&mut self) -> bool {
        let ids: Vec<u32> = self.specs.keys().copied().collect();
        ids.into_iter().any(|id| !self.guard.is_node_alive(id))
    }

    pub fn poll_workload(&mut self) -> std::io::Result<Option<ExitStatus>> {
        self.guard.poll_workload()
    }

    pub fn workload_exit_status(&self) -> Option<ExitStatus> {
        self.guard.workload_exit_status()
    }

    pub fn has_live_workload(&self) -> bool {
        self.guard.has_live_workload()
    }

    pub fn node_pid(&self, node_id: u32) -> Option<u32> {
        self.guard.node_pid(node_id)
    }

    pub fn kill_all(&mut self) {
        self.guard.kill_all();
    }
}

/// Deterministically builds the fault schedule within `[0, duration_secs - heal_window_secs)`.
pub fn generate_nemesis_schedule(
    node_ids: &[u32],
    duration_secs: u64,
    chaos: &ChaosSpec,
    seed: u64,
) -> Vec<ScheduledNemesisEvent> {
    let total_ms = duration_secs.saturating_mul(1000);
    let heal_ms = chaos.heal_window_secs.saturating_mul(1000).min(total_ms);
    let active_end_ms = total_ms.saturating_sub(heal_ms);

    let mut events = Vec::new();
    let mut rng = ChaCha8Rng::seed_from_u64(seed ^ NEMESIS_SEED_SALT);

    if !node_ids.is_empty() && active_end_ms > 0 {
        if chaos.crash_interval_secs > 0 {
            let interval_ms = chaos.crash_interval_secs.saturating_mul(1000);
            let mut t = interval_ms;
            while t < active_end_ms {
                let node_id = node_ids[rng.gen_range(0..node_ids.len())];
                let remaining = active_end_ms.saturating_sub(t);
                let restart_delay = rng.gen_range(1000..=2000).min(remaining.max(1));
                let restart_at = t.saturating_add(restart_delay).min(active_end_ms);
                events.push(ScheduledNemesisEvent {
                    at_ms: t,
                    action: NemesisAction::KillNode { node_id },
                });
                events.push(ScheduledNemesisEvent {
                    at_ms: restart_at,
                    action: NemesisAction::RestartNode { node_id },
                });
                t = t.saturating_add(interval_ms);
            }
        }

        if chaos.partition_interval_secs > 0 {
            let interval_ms = chaos.partition_interval_secs.saturating_mul(1000);
            let mut t = interval_ms / 2;
            if t == 0 {
                t = interval_ms;
            }
            while t < active_end_ms {
                let remaining = active_end_ms.saturating_sub(t);
                if rng.gen_bool(0.25) {
                    let duration = rng.gen_range(400..=900).min(remaining.max(1));
                    let end_at = t.saturating_add(duration).min(active_end_ms);
                    events.push(ScheduledNemesisEvent {
                        at_ms: t,
                        action: NemesisAction::BlackholeStart,
                    });
                    events.push(ScheduledNemesisEvent {
                        at_ms: end_at,
                        action: NemesisAction::BlackholeEnd,
                    });
                } else {
                    let node_id = node_ids[rng.gen_range(0..node_ids.len())];
                    let duration = rng.gen_range(1000..=2000).min(remaining.max(1));
                    let end_at = t.saturating_add(duration).min(active_end_ms);
                    events.push(ScheduledNemesisEvent {
                        at_ms: t,
                        action: NemesisAction::IsolateNode { node_id },
                    });
                    events.push(ScheduledNemesisEvent {
                        at_ms: end_at,
                        action: NemesisAction::HealNode { node_id },
                    });
                }
                t = t.saturating_add(interval_ms);
            }
        }
    }

    events.push(ScheduledNemesisEvent {
        at_ms: active_end_ms,
        action: NemesisAction::BeginHeal,
    });
    events.sort_by_key(|ev| (ev.at_ms, ev.action.sort_rank()));
    events
}

/// Runs a complete proxy + process nemesis + optional workload session synchronously.
pub fn run_session_blocking(cfg: &ProxyConfig) -> Result<SessionReport, NemesisError> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(NemesisError::Runtime)?;
    runtime.block_on(run_session(cfg))
}

/// Runs a complete proxy + process nemesis + optional workload session asynchronously.
///
/// Guarantees RAII cleanup of all spawned child processes and proxy tasks on normal
/// exit, error, panic unwinding, future cancellation, or `SIGINT`.
pub async fn run_session(cfg: &ProxyConfig) -> Result<SessionReport, NemesisError> {
    cfg.validate()?;

    let proxy = ProxyMesh::start(&cfg.nodes, &cfg.chaos, cfg.run.seed).await?;
    let run_dir = match create_unique_run_dir(cfg.run.seed) {
        Ok(dir) => dir,
        Err(err) => {
            proxy.stop().await;
            return Err(err);
        }
    };
    let session_ops_log = match cfg.run.mode {
        RunMode::Verify => Some(run_dir.join(SESSION_OPS_LOG_NAME)),
        RunMode::InfraOnly => None,
    };

    let mut nemesis = match ProcessNemesis::new(cfg.nodes.clone(), run_dir.clone()) {
        Ok(n) => n,
        Err(err) => {
            proxy.stop().await;
            return Err(err);
        }
    };

    let result = run_session_inner(
        cfg,
        &proxy,
        &mut nemesis,
        &run_dir,
        session_ops_log.as_deref(),
    )
    .await;

    let dropped_connections = proxy.dropped_connections();
    nemesis.kill_all();
    proxy.stop().await;

    let mut report = result?;
    report.dropped_connections = dropped_connections;

    if let Some(ops_path) = report.ops_log_path.as_deref() {
        validate_fresh_ops_log(ops_path, &run_dir)?;
    }

    Ok(report)
}

async fn run_session_inner(
    cfg: &ProxyConfig,
    proxy: &ProxyMesh,
    nemesis: &mut ProcessNemesis,
    run_dir: &Path,
    session_ops_log: Option<&Path>,
) -> Result<SessionReport, NemesisError> {
    nemesis.spawn_all()?;

    let startup_timeout = Duration::from_millis(cfg.run.startup_timeout_ms);
    wait_for_nodes_ready(&cfg.nodes, nemesis, startup_timeout, run_dir).await?;

    if let (Some(workload), Some(ops_path)) = (&cfg.workload, session_ops_log) {
        nemesis.spawn_workload_for_session(workload, ops_path, &cfg.run.ops_log)?;
    }

    let node_ids: Vec<u32> = cfg.nodes.iter().map(|n| n.id).collect();
    let schedule =
        generate_nemesis_schedule(&node_ids, cfg.run.duration_secs, &cfg.chaos, cfg.run.seed);
    let start = Instant::now();
    let total_deadline = start + Duration::from_secs(cfg.run.duration_secs);

    let mut kills = 0u64;
    let mut restarts = 0u64;
    let mut isolations = 0u64;
    let mut blackholes = 0u64;
    let mut workload_terminal_status: Option<ExitStatus> = None;

    for ev in schedule {
        let target = start + Duration::from_millis(ev.at_ms);
        if target > Instant::now() {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => return Err(NemesisError::Interrupted),
                _ = tokio::time::sleep_until(target) => {}
            }
        }
        if session_ops_log.is_some() && workload_terminal_status.is_none() {
            if let Some(status) = poll_workload_once(nemesis, run_dir)? {
                classify_workload_status(status, run_dir)?;
                workload_terminal_status = Some(status);
            }
        }
        match ev.action {
            NemesisAction::KillNode { node_id } => {
                if nemesis.kill_node(node_id).is_some() {
                    kills += 1;
                }
            }
            NemesisAction::RestartNode { node_id } => {
                nemesis.restart_node(node_id)?;
                restarts += 1;
            }
            NemesisAction::IsolateNode { node_id } => {
                proxy.isolate_node(node_id);
                isolations += 1;
            }
            NemesisAction::HealNode { node_id } => {
                proxy.unisolate_node(node_id);
            }
            NemesisAction::BlackholeStart => {
                proxy.set_blackhole(true);
                blackholes += 1;
            }
            NemesisAction::BlackholeEnd => {
                proxy.set_blackhole(false);
            }
            NemesisAction::BeginHeal => {
                proxy.heal_all();
                restarts += nemesis.ensure_all_alive()?;
            }
        }
    }

    // Hold the final heal window until `duration_secs` elapses (or Ctrl-C).
    if total_deadline > Instant::now() {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => return Err(NemesisError::Interrupted),
            _ = tokio::time::sleep_until(total_deadline) => {}
        }
    }

    let workload_exit_code = if session_ops_log.is_some() {
        if workload_terminal_status.is_none() {
            let grace_deadline = Instant::now() + WORKLOAD_GRACE_TIMEOUT;
            loop {
                if let Some(status) = poll_workload_once(nemesis, run_dir)? {
                    workload_terminal_status = Some(status);
                    break;
                }
                if Instant::now() >= grace_deadline {
                    return Err(NemesisError::WorkloadTimedOut {
                        timeout: WORKLOAD_GRACE_TIMEOUT,
                        run_dir: run_dir.to_path_buf(),
                    });
                }
                let sleep_until = (Instant::now() + Duration::from_millis(25)).min(grace_deadline);
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => return Err(NemesisError::Interrupted),
                    _ = tokio::time::sleep_until(sleep_until) => {}
                }
            }
        }
        let Some(status) = workload_terminal_status else {
            return Err(NemesisError::WorkloadStatusUnavailable {
                run_dir: run_dir.to_path_buf(),
            });
        };
        classify_workload_status(status, run_dir)?;
        status.code()
    } else {
        None
    };

    Ok(SessionReport {
        run_dir: run_dir.to_path_buf(),
        mode: cfg.run.mode,
        ops_log_path: session_ops_log.map(Path::to_path_buf),
        node_count: cfg.nodes.len(),
        kills,
        restarts,
        isolations,
        blackholes,
        dropped_connections: 0,
        workload_exit_code,
    })
}

fn create_unique_run_dir(seed: u64) -> Result<PathBuf, NemesisError> {
    let base = std::env::temp_dir();
    let pid = std::process::id();
    for _ in 0..1024 {
        let seq = RUN_DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
        let candidate = base.join(format!("chaos-proxy-{pid}-seed{seed}-{seq}"));
        match fs::create_dir(&candidate) {
            Ok(()) => {
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    let _ = fs::set_permissions(&candidate, fs::Permissions::from_mode(0o700));
                }
                return Ok(fs::canonicalize(&candidate).unwrap_or(candidate));
            }
            Err(err) if err.kind() == ErrorKind::AlreadyExists => continue,
            Err(source) => {
                return Err(NemesisError::CreateRunDir {
                    path: candidate.display().to_string(),
                    source,
                });
            }
        }
    }
    Err(NemesisError::CreateRunDir {
        path: base.display().to_string(),
        source: std::io::Error::new(
            ErrorKind::AlreadyExists,
            "exhausted attempts to create a unique run directory",
        ),
    })
}

fn poll_workload_once(
    nemesis: &mut ProcessNemesis,
    run_dir: &Path,
) -> Result<Option<ExitStatus>, NemesisError> {
    match nemesis.poll_workload() {
        Ok(Some(status)) => Ok(Some(status)),
        Ok(None) => {
            if !nemesis.has_live_workload() {
                return Err(NemesisError::WorkloadStatusUnavailable {
                    run_dir: run_dir.to_path_buf(),
                });
            }
            Ok(None)
        }
        Err(source) => Err(NemesisError::WorkloadWait {
            source,
            run_dir: run_dir.to_path_buf(),
        }),
    }
}

fn classify_workload_status(status: ExitStatus, run_dir: &Path) -> Result<(), NemesisError> {
    if status.success() {
        return Ok(());
    }
    if let Some(code) = status.code() {
        return Err(NemesisError::WorkloadExitedNonZero {
            code,
            status: status.to_string(),
            run_dir: run_dir.to_path_buf(),
        });
    }
    #[cfg(unix)]
    let signal = {
        use std::os::unix::process::ExitStatusExt;
        status.signal()
    };
    #[cfg(not(unix))]
    let signal = None;

    Err(NemesisError::WorkloadSignaled {
        signal,
        status: status.to_string(),
        run_dir: run_dir.to_path_buf(),
    })
}

fn validate_fresh_ops_log(path: &Path, run_dir: &Path) -> Result<(), NemesisError> {
    let meta = fs::symlink_metadata(path).map_err(|source| {
        if source.kind() == ErrorKind::NotFound {
            NemesisError::MissingOpsLog {
                path: path.to_path_buf(),
                run_dir: run_dir.to_path_buf(),
            }
        } else {
            NemesisError::ReadOpsLog {
                path: path.to_path_buf(),
                source,
                run_dir: run_dir.to_path_buf(),
            }
        }
    })?;
    if !meta.file_type().is_file() {
        return Err(NemesisError::InvalidOpsLogArtifact {
            path: path.to_path_buf(),
            reason: "expected a regular run-owned file (symlinks and special files are rejected)"
                .into(),
            run_dir: run_dir.to_path_buf(),
        });
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if meta.nlink() > 1 {
            return Err(NemesisError::InvalidOpsLogArtifact {
                path: path.to_path_buf(),
                reason: format!(
                    "expected a unique run-owned file, found {} hard links",
                    meta.nlink()
                ),
                run_dir: run_dir.to_path_buf(),
            });
        }
    }
    if meta.len() == 0 {
        return Err(NemesisError::InvalidOpsLogArtifact {
            path: path.to_path_buf(),
            reason: "file is empty (0 bytes)".into(),
            run_dir: run_dir.to_path_buf(),
        });
    }
    Ok(())
}

async fn wait_for_nodes_ready(
    nodes: &[NodeSpec],
    nemesis: &mut ProcessNemesis,
    timeout: Duration,
    run_dir: &Path,
) -> Result<(), NemesisError> {
    let mut targets = Vec::with_capacity(nodes.len());
    for node in nodes {
        let addr: SocketAddr =
            node.listen_addr
                .parse()
                .map_err(|err: std::net::AddrParseError| NemesisError::InvalidListenAddr {
                    node_id: node.id,
                    addr: node.listen_addr.clone(),
                    reason: err.to_string(),
                })?;
        targets.push((node.id, addr));
    }

    let deadline = Instant::now() + timeout;
    loop {
        check_startup_node_exits(&targets, nemesis, run_dir)?;

        let mut pending = Vec::new();
        for &(node_id, addr) in &targets {
            if Instant::now() >= deadline {
                pending.push(node_id);
                continue;
            }
            let connect = tokio::select! {
                _ = tokio::signal::ctrl_c() => return Err(NemesisError::Interrupted),
                res = tokio::time::timeout_at(deadline, TcpStream::connect(addr)) => res,
            };
            match connect {
                Ok(Ok(_stream)) => {}
                Ok(Err(_)) | Err(_) => pending.push(node_id),
            }
        }

        // Re-check node exits after probing so a node that bound and immediately exited
        // reports its exit status rather than appearing ready or timing out.
        check_startup_node_exits(&targets, nemesis, run_dir)?;

        if pending.is_empty() {
            return Ok(());
        }
        if Instant::now() >= deadline {
            return Err(NemesisError::StartupTimeout {
                pending_nodes: pending,
                timeout,
                run_dir: run_dir.to_path_buf(),
            });
        }
        let sleep_until = (Instant::now() + STARTUP_PROBE_INTERVAL).min(deadline);
        tokio::select! {
            _ = tokio::signal::ctrl_c() => return Err(NemesisError::Interrupted),
            _ = tokio::time::sleep_until(sleep_until) => {}
        }
    }
}

fn check_startup_node_exits(
    targets: &[(u32, SocketAddr)],
    nemesis: &mut ProcessNemesis,
    run_dir: &Path,
) -> Result<(), NemesisError> {
    for &(node_id, _) in targets {
        if let Some(status) = nemesis.check_node_exit(node_id).map_err(|source| {
            NemesisError::WaitNode {
                node_id,
                source,
                run_dir: run_dir.to_path_buf(),
            }
        })? {
            return Err(NemesisError::NodeExitedDuringStartup {
                node_id,
                status: status.to_string(),
                run_dir: run_dir.to_path_buf(),
            });
        }
        if nemesis.node_pid(node_id).is_none() {
            return Err(NemesisError::NodeExitedDuringStartup {
                node_id,
                status: "process missing".to_string(),
                run_dir: run_dir.to_path_buf(),
            });
        }
    }
    Ok(())
}

fn spawn_logged(
    label: &str,
    cmd: &str,
    args: &[String],
    env: &[(&OsStr, &OsStr)],
    log_path: &Path,
) -> Result<Child, NemesisError> {
    let mut log_file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(log_path)
        .map_err(|source| NemesisError::OpenLog {
            path: log_path.display().to_string(),
            source,
        })?;
    let _ = writeln!(log_file, "--- chaos-proxy spawn [{label}]: {cmd} {args:?} ---");
    let stderr_file = log_file.try_clone().map_err(|source| NemesisError::OpenLog {
        path: log_path.display().to_string(),
        source,
    })?;

    let mut command = Command::new(cmd);
    command
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::from(log_file))
        .stderr(Stdio::from(stderr_file));
    for (key, value) in env {
        command.env(key, value);
    }

    command.spawn().map_err(|source| NemesisError::Spawn {
        label: label.to_string(),
        cmd: cmd.to_string(),
        source,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::panic::{catch_unwind, AssertUnwindSafe};

    fn unique_test_dir(name: &str) -> PathBuf {
        let seq = RUN_DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "chaos_proxy_t17_{}_{}_{}",
            std::process::id(),
            seq,
            name
        ))
    }

    fn sleep_node(id: u32, port: u16) -> NodeSpec {
        NodeSpec {
            id,
            listen_addr: format!("127.0.0.1:{port}"),
            proxy_addr: "127.0.0.1:0".to_string(),
            cmd: "sleep".to_string(),
            args: vec!["60".to_string()],
        }
    }

    #[cfg(target_os = "linux")]
    fn is_pid_alive_or_zombie(pid: u32) -> bool {
        let stat_path = format!("/proc/{pid}/stat");
        // Any remaining `/proc/<pid>/stat` (including `Z` zombie) means not cleanly reaped.
        fs::read_to_string(stat_path).is_ok()
    }

    #[cfg(not(target_os = "linux"))]
    fn is_pid_alive_or_zombie(pid: u32) -> bool {
        Command::new("kill")
            .args(["-0", &pid.to_string()])
            .status()
            .is_ok_and(|s| s.success())
    }

    fn wait_until_gone(pid: u32) -> bool {
        for _ in 0..200 {
            if !is_pid_alive_or_zombie(pid) {
                return true;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        false
    }

    #[test]
    fn schedule_is_deterministic_and_respects_heal_window() {
        let chaos = ChaosSpec {
            drop_prob: 0.05,
            min_delay_ms: 5,
            max_delay_ms: 20,
            partition_interval_secs: 4,
            crash_interval_secs: 5,
            heal_window_secs: 4,
        };
        let nodes = [0, 1, 2];
        let s1 = generate_nemesis_schedule(&nodes, 16, &chaos, 42);
        let s2 = generate_nemesis_schedule(&nodes, 16, &chaos, 42);
        assert_eq!(s1, s2);
        assert!(s1
            .iter()
            .any(|e| matches!(e.action, NemesisAction::KillNode { .. })));
        assert!(s1
            .iter()
            .any(|e| matches!(e.action, NemesisAction::BeginHeal)));

        let active_end_ms = 12_000;
        let mut kills = 0usize;
        let mut restarts = 0usize;
        for ev in &s1 {
            assert!(ev.at_ms <= active_end_ms);
            match ev.action {
                NemesisAction::KillNode { .. } => {
                    assert!(ev.at_ms < active_end_ms);
                    kills += 1;
                }
                NemesisAction::RestartNode { .. } => restarts += 1,
                NemesisAction::IsolateNode { .. } | NemesisAction::BlackholeStart => {
                    assert!(ev.at_ms < active_end_ms);
                }
                _ => {}
            }
        }
        assert_eq!(kills, restarts);
        assert_eq!(s1.last().unwrap().action, NemesisAction::BeginHeal);
    }

    #[test]
    fn process_nemesis_spawns_kills_restarts_and_reaps_on_drop() {
        let dir = unique_test_dir("drop_reap");
        let pid0_old;
        let pid0_new;
        let pid1;
        let workload_pid;

        {
            let mut nemesis =
                ProcessNemesis::new(vec![sleep_node(0, 19200), sleep_node(1, 19201)], dir.clone())
                    .expect("create nemesis");
            let spawned = nemesis.spawn_all().expect("spawn nodes");
            pid0_old = spawned[0].1;
            pid1 = spawned[1].1;
            assert!(is_pid_alive_or_zombie(pid0_old));
            assert!(is_pid_alive_or_zombie(pid1));

            workload_pid = nemesis
                .spawn_workload(&WorkloadSpec {
                    cmd: "sleep".to_string(),
                    args: vec!["60".to_string()],
                })
                .expect("spawn workload");
            assert!(is_pid_alive_or_zombie(workload_pid));

            let killed = nemesis.kill_node(0);
            assert_eq!(killed, Some(pid0_old));
            assert!(wait_until_gone(pid0_old), "killed node 0 must be reaped");

            pid0_new = nemesis.restart_node(0).expect("restart node 0");
            assert_ne!(pid0_old, pid0_new);
            assert!(is_pid_alive_or_zombie(pid0_new));
            // Deliberately do NOT call `kill_all()` — rely purely on RAII `Drop`.
        }

        assert!(wait_until_gone(pid0_new), "node 0 leaked past Drop");
        assert!(wait_until_gone(pid1), "node 1 leaked past Drop");
        assert!(wait_until_gone(workload_pid), "workload leaked past Drop");
        assert!(dir.join("node-0.log").exists());
        assert!(dir.join("workload.log").exists());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn process_guard_cleans_up_children_on_panic_unwind() {
        let dir = unique_test_dir("panic_reap");
        let spawned_pid = std::sync::Arc::new(std::sync::Mutex::new(None));
        let pid_slot = std::sync::Arc::clone(&spawned_pid);
        let dir_clone = dir.clone();

        let result = catch_unwind(AssertUnwindSafe(move || {
            let mut guard = ProcessGuard::new(dir_clone).expect("create guard");
            let pid = guard
                .spawn_node(&sleep_node(0, 19202))
                .expect("spawn sleep");
            *pid_slot.lock().unwrap() = Some(pid);
            panic!("simulated panic to verify RAII Drop");
        }));
        assert!(result.is_err());

        let pid = spawned_pid.lock().unwrap().expect("pid recorded");
        assert!(wait_until_gone(pid), "child PID {pid} leaked across panic");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn resolve_workload_args_rewrites_placeholder_and_configured_path() {
        let target = Path::new("/tmp/run-1/ops.jsonl");
        let args = vec![
            "client.py".to_string(),
            "--out".to_string(),
            "proxy-ops.jsonl".to_string(),
            "--alt={ops_log}".to_string(),
            "--eq=proxy-ops.jsonl".to_string(),
            "{ops_log}".to_string(),
            "unchanged-arg".to_string(),
        ];
        assert_eq!(
            resolve_workload_args(&args, target, "proxy-ops.jsonl"),
            vec![
                "client.py",
                "--out",
                "/tmp/run-1/ops.jsonl",
                "--alt=/tmp/run-1/ops.jsonl",
                "--eq=/tmp/run-1/ops.jsonl",
                "/tmp/run-1/ops.jsonl",
                "unchanged-arg",
            ]
        );
    }

    #[test]
    fn process_guard_latches_single_terminal_workload_status() {
        let dir = unique_test_dir("single_status");
        let mut guard = ProcessGuard::new(dir.clone()).expect("create guard");
        guard
            .spawn_workload(&WorkloadSpec {
                cmd: "sh".to_string(),
                args: vec!["-c".to_string(), "exit 7".to_string()],
            })
            .expect("spawn workload");

        let mut observed = None;
        for _ in 0..200 {
            if let Some(status) = guard.poll_workload().expect("poll workload") {
                observed = Some(status);
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let status = observed.expect("workload exit status must be collected");
        assert_eq!(status.code(), Some(7));
        assert!(!guard.has_live_workload());
        assert_eq!(guard.workload_exit_status().and_then(|s| s.code()), Some(7));
        assert_eq!(
            guard
                .poll_workload()
                .expect("repeated poll returns latched status")
                .and_then(|s| s.code()),
            Some(7)
        );
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn validate_fresh_ops_log_rejects_missing_empty_symlink_and_hardlink() {
        let dir = unique_test_dir("artifact_validation");
        fs::create_dir_all(&dir).expect("create dir");
        let missing = dir.join("missing.jsonl");
        assert!(matches!(
            validate_fresh_ops_log(&missing, &dir),
            Err(NemesisError::MissingOpsLog { .. })
        ));

        let empty = dir.join("empty.jsonl");
        fs::write(&empty, "").expect("write empty");
        assert!(matches!(
            validate_fresh_ops_log(&empty, &dir),
            Err(NemesisError::InvalidOpsLogArtifact { .. })
        ));

        let stale = dir.join("stale.jsonl");
        fs::write(&stale, "{}\n").expect("write stale");
        assert!(validate_fresh_ops_log(&stale, &dir).is_ok());

        #[cfg(unix)]
        {
            let link = dir.join("symlink.jsonl");
            std::os::unix::fs::symlink(&stale, &link).expect("create symlink");
            assert!(matches!(
                validate_fresh_ops_log(&link, &dir),
                Err(NemesisError::InvalidOpsLogArtifact { .. })
            ));

            let hard = dir.join("hardlink.jsonl");
            fs::hard_link(&stale, &hard).expect("create hardlink");
            assert!(matches!(
                validate_fresh_ops_log(&hard, &dir),
                Err(NemesisError::InvalidOpsLogArtifact { .. })
            ));
        }
        let _ = fs::remove_dir_all(&dir);
    }
}
