//! Thin real-world Tokio TCP + real `File::sync_all()` wrapper around `raft-core`
//! for live localhost cluster execution and empirical DST vs. real-TCP benchmarks.

use clap::{Parser, Subcommand};
use raft_core::{
    BugConfig, Effect, Input, KvCommand, KvResult, NodeId, NodeSnapshot, PersistentState, RaftNode,
    RaftRpc, Role, TimerKind,
};
use rand::Rng;
use rand_chacha::ChaCha8Rng;
use rand_chacha::rand_core::SeedableRng;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot};
use tokio::task::AbortHandle;

/// Maximum serialized wire frame size (16 MiB) to guard against corrupt length prefixes.
const MAX_FRAME_BYTES: usize = 16 * 1024 * 1024;
/// Bounded outbound channel size per peer; Raft tolerates drops via periodic heartbeats.
const PEER_OUTBOX_CAPACITY: usize = 256;
/// Delay before retrying a failed outbound peer TCP connection.
const PEER_RECONNECT_DELAY: Duration = Duration::from_millis(25);
/// Timeout applied to outbound peer TCP connect and frame writes so dead peers never stall.
const PEER_IO_TIMEOUT: Duration = Duration::from_millis(500);
/// Default high-contention keyspace matching `sim-kernel`'s `DEFAULT_KEYS`.
const WORKLOAD_KEYS: [&str; 4] = ["k0", "k1", "k2", "k3"];
/// Client think time (40 ms) matching `sim-kernel::SimConfig::new`.
const CLIENT_THINK_NS: u64 = 40_000_000;
/// Client RPC timeout (1 s) matching `sim-kernel::SimConfig::new`.
const CLIENT_TIMEOUT: Duration = Duration::from_secs(1);
/// Backoff after `NotLeader` replies matching `sim-kernel`'s 50 ms retry delay.
const NOT_LEADER_BACKOFF: Duration = Duration::from_millis(50);

static TEMP_DIR_COUNTER: AtomicU64 = AtomicU64::new(1);

#[derive(Parser, Debug)]
#[command(name = "real-runtime")]
#[command(about = "Thin Tokio TCP + real fsync wrapper around Sans-IO raft-core")]
struct Cli {
    #[command(subcommand)]
    command: CommandKind,
}

#[derive(Subcommand, Debug)]
enum CommandKind {
    /// Run a single Raft node listening on localhost TCP with atomic `sync_all()` persistence.
    Node {
        #[arg(long)]
        id: NodeId,
        /// Comma-separated `id=host:port` entries (may include self to supply default `--listen`).
        #[arg(long)]
        peers: String,
        #[arg(long)]
        data_dir: PathBuf,
        /// Explicit Raft peer listen address (optional if `id=...` appears in `--peers`).
        #[arg(long)]
        listen: Option<SocketAddr>,
        /// Optional client TCP listen address for `KvCommand` requests and status snapshots.
        #[arg(long)]
        client_addr: Option<SocketAddr>,
        /// Deterministic seed passed into `RaftNode` for initial election-timeout spread.
        #[arg(long, default_value_t = 0xCAFE_BABE_1234_5678)]
        seed: u64,
    },
    /// Spawn 5 real OS processes on localhost, run KV + SIGKILL chaos, and compare against DST.
    BenchCluster {
        #[arg(long, default_value_t = 15)]
        duration_secs: u64,
        #[arg(long, default_value_t = 5)]
        node_count: u32,
        #[arg(long, default_value_t = 3)]
        client_count: u32,
        #[arg(long, default_value_t = 42)]
        seed: u64,
    },
}

/// Length-prefixed peer wire envelope wrapping `RaftRpc` with the sender's `NodeId`
/// (reply variants do not carry sender identity in `specs/contracts.md`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct PeerFrame {
    from: NodeId,
    rpc: RaftRpc,
}

/// Client-to-node TCP request frame.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum ClientRequestFrame {
    Request {
        req_id: u64,
        client_id: u64,
        cmd: KvCommand,
    },
    Status,
}

/// Node-to-client TCP response frame.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
enum ClientResponseFrame {
    Reply {
        req_id: u64,
        client_id: u64,
        result: KvResult,
    },
    Status {
        snapshot: NodeSnapshot,
    },
}

/// Events funneled into the single-threaded `RaftNode` driver task.
enum NodeEvent {
    PeerRpc {
        from: NodeId,
        rpc: RaftRpc,
    },
    TimerFired {
        timer_id: u64,
        kind: TimerKind,
    },
    ClientRequest {
        req_id: u64,
        client_id: u64,
        cmd: KvCommand,
        reply_tx: oneshot::Sender<ClientResponseFrame>,
    },
    Status {
        reply_tx: oneshot::Sender<ClientResponseFrame>,
    },
}

/// Parsed peer configuration for one node process.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ParsedPeers {
    listen_addr: SocketAddr,
    peers: BTreeMap<NodeId, SocketAddr>,
}

/// Parses `--peers id=addr,...`, extracting `self_id`'s address as fallback when `explicit_listen` is `None`.
fn parse_peers(
    self_id: NodeId,
    raw: &str,
    explicit_listen: Option<SocketAddr>,
) -> Result<ParsedPeers, String> {
    let mut self_addr = None;
    let mut peers = BTreeMap::new();

    for entry in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        let (id_str, addr_str) = entry
            .split_once('=')
            .ok_or_else(|| format!("Invalid peer entry '{entry}'; expected id=host:port"))?;
        let node_id: NodeId = id_str
            .trim()
            .parse()
            .map_err(|e| format!("Invalid peer node id '{id_str}': {e}"))?;
        let addr: SocketAddr = addr_str
            .trim()
            .parse()
            .map_err(|e| format!("Invalid peer socket address '{addr_str}': {e}"))?;

        if node_id == self_id {
            if self_addr.replace(addr).is_some() {
                return Err(format!("Duplicate entry for self node id {self_id}"));
            }
        } else if peers.insert(node_id, addr).is_some() {
            return Err(format!("Duplicate peer entry for node id {node_id}"));
        }
    }

    let listen_addr = explicit_listen.or(self_addr).ok_or_else(|| {
        format!(
            "No listen address provided for node {self_id}; pass --listen or include {self_id}=addr in --peers"
        )
    })?;

    Ok(ParsedPeers { listen_addr, peers })
}

/// Writes one `u32` big-endian length-prefixed JSON frame.
async fn write_frame<W, T>(writer: &mut W, msg: &T) -> io::Result<()>
where
    W: AsyncWrite + Unpin,
    T: Serialize,
{
    let payload = serde_json::to_vec(msg)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    if payload.len() > MAX_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("frame too large: {} bytes", payload.len()),
        ));
    }
    let len = u32::try_from(payload.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "frame length exceeds u32"))?;
    writer.write_all(&len.to_be_bytes()).await?;
    writer.write_all(&payload).await?;
    writer.flush().await?;
    Ok(())
}

/// Reads one `u32` big-endian length-prefixed JSON frame; returns `Ok(None)` on clean EOF.
async fn read_frame<R, T>(reader: &mut R) -> io::Result<Option<T>>
where
    R: AsyncRead + Unpin,
    T: DeserializeOwned,
{
    let mut len_buf = [0u8; 4];
    match reader.read_exact(&mut len_buf).await {
        Ok(_) => {}
        Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e),
    }

    let len = u32::from_be_bytes(len_buf) as usize;
    if len == 0 || len > MAX_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("invalid frame length: {len}"),
        ));
    }

    let mut payload = vec![0u8; len];
    reader.read_exact(&mut payload).await?;
    let decoded = serde_json::from_slice(&payload)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    Ok(Some(decoded))
}

/// Crash-atomic persistent store mapping `Effect::Persist` -> temp file write and
/// `Effect::Fsync` -> `File::sync_all()` + atomic `rename` + directory `sync_all()`.
struct FileStore {
    data_dir: PathBuf,
    state_path: PathBuf,
    tmp_path: PathBuf,
    pending_file: Option<File>,
}

impl FileStore {
    fn open(data_dir: &Path) -> io::Result<Self> {
        fs::create_dir_all(data_dir)?;
        Ok(Self {
            data_dir: data_dir.to_path_buf(),
            state_path: data_dir.join("state.json"),
            tmp_path: data_dir.join("state.json.tmp"),
            pending_file: None,
        })
    }

    fn load(&self) -> io::Result<PersistentState> {
        if !self.state_path.exists() {
            return Ok(PersistentState {
                current_term: 0,
                voted_for: None,
                log: Vec::new(),
            });
        }
        let bytes = fs::read(&self.state_path)?;
        serde_json::from_slice(&bytes)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))
    }

    /// Writes serialized state to `state.json.tmp` without promoting it until `fsync()`.
    fn persist(&mut self, state: &PersistentState) -> io::Result<()> {
        let bytes = serde_json::to_vec(state)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        let mut file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&self.tmp_path)?;
        file.write_all(&bytes)?;
        file.flush()?;
        self.pending_file = Some(file);
        Ok(())
    }

    /// Durably flushes the staged temp file, atomically renames it to `state.json`, and syncs the dir.
    fn fsync(&mut self) -> io::Result<()> {
        let Some(file) = self.pending_file.take() else {
            return Ok(());
        };
        file.sync_all()?;
        drop(file);
        fs::rename(&self.tmp_path, &self.state_path)?;
        sync_directory(&self.data_dir)?;
        Ok(())
    }
}

fn sync_directory(dir: &Path) -> io::Result<()> {
    let dir_file = File::open(dir)?;
    dir_file.sync_all()
}

/// Spawns one persistent outbound TCP writer task per peer.
fn spawn_peer_writers(
    self_id: NodeId,
    peers: &BTreeMap<NodeId, SocketAddr>,
) -> BTreeMap<NodeId, mpsc::Sender<PeerFrame>> {
    let mut senders = BTreeMap::new();
    for (&peer_id, &peer_addr) in peers {
        let (tx, rx) = mpsc::channel(PEER_OUTBOX_CAPACITY);
        tokio::spawn(peer_writer_loop(self_id, peer_id, peer_addr, rx));
        senders.insert(peer_id, tx);
    }
    senders
}

async fn peer_writer_loop(
    _self_id: NodeId,
    _peer_id: NodeId,
    peer_addr: SocketAddr,
    mut rx: mpsc::Receiver<PeerFrame>,
) {
    let mut stream: Option<TcpStream> = None;

    while let Some(frame) = rx.recv().await {
        if stream.is_none() {
            match tokio::time::timeout(PEER_IO_TIMEOUT, TcpStream::connect(peer_addr)).await {
                Ok(Ok(conn)) => {
                    let _ = conn.set_nodelay(true);
                    stream = Some(conn);
                }
                _ => {
                    tokio::time::sleep(PEER_RECONNECT_DELAY).await;
                    continue;
                }
            }
        }

        if let Some(conn) = stream.as_mut() {
            let res = tokio::time::timeout(PEER_IO_TIMEOUT, write_frame(conn, &frame)).await;
            if !matches!(res, Ok(Ok(()))) {
                stream = None;
            }
        }
    }
}

/// Accepts inbound peer TCP connections and forwards decoded `PeerFrame`s into `event_tx`.
async fn peer_accept_loop(listener: TcpListener, event_tx: mpsc::Sender<NodeEvent>) {
    loop {
        let Ok((socket, _)) = listener.accept().await else {
            tokio::time::sleep(Duration::from_millis(10)).await;
            continue;
        };
        let _ = socket.set_nodelay(true);
        let tx = event_tx.clone();
        tokio::spawn(async move {
            let mut reader = socket;
            while let Ok(Some(frame)) = read_frame::<_, PeerFrame>(&mut reader).await {
                if tx
                    .send(NodeEvent::PeerRpc {
                        from: frame.from,
                        rpc: frame.rpc,
                    })
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });
    }
}

/// Accepts client TCP connections, routing `Request` and `Status` frames serially per connection.
async fn client_accept_loop(listener: TcpListener, event_tx: mpsc::Sender<NodeEvent>) {
    loop {
        let Ok((socket, _)) = listener.accept().await else {
            tokio::time::sleep(Duration::from_millis(10)).await;
            continue;
        };
        let _ = socket.set_nodelay(true);
        let tx = event_tx.clone();
        tokio::spawn(async move {
            let (mut reader, mut writer) = tokio::io::split(socket);
            while let Ok(Some(req)) = read_frame::<_, ClientRequestFrame>(&mut reader).await {
                let (reply_tx, reply_rx) = oneshot::channel();
                let event = match req {
                    ClientRequestFrame::Request {
                        req_id,
                        client_id,
                        cmd,
                    } => NodeEvent::ClientRequest {
                        req_id,
                        client_id,
                        cmd,
                        reply_tx,
                    },
                    ClientRequestFrame::Status => NodeEvent::Status { reply_tx },
                };
                if tx.send(event).await.is_err() {
                    break;
                }
                match reply_rx.await {
                    Ok(resp) => {
                        if write_frame(&mut writer, &resp).await.is_err() {
                            break;
                        }
                    }
                    Err(_) => break,
                }
            }
        });
    }
}

/// Mutable I/O handles and active timers owned by one standalone `RaftNode` task.
struct NodeRuntime {
    id: NodeId,
    store: FileStore,
    peer_outboxes: BTreeMap<NodeId, mpsc::Sender<PeerFrame>>,
    pending_clients: BTreeMap<(u64, u64), oneshot::Sender<ClientResponseFrame>>,
    event_tx: mpsc::Sender<NodeEvent>,
    election_timer: Option<AbortHandle>,
    heartbeat_timer: Option<AbortHandle>,
}

impl NodeRuntime {
    /// Applies all effects emitted by one `RaftNode` call in strict order (persist/fsync before send/reply).
    fn apply_effects(&mut self, effects: Vec<Effect>) -> io::Result<()> {
        for effect in effects {
            match effect {
                Effect::Persist { state } => self.store.persist(&state)?,
                Effect::Fsync => self.store.fsync()?,
                Effect::Send { to, rpc } => {
                    if let Some(tx) = self.peer_outboxes.get(&to) {
                        let _ = tx.try_send(PeerFrame { from: self.id, rpc });
                    }
                }
                Effect::SetTimer {
                    timer_id,
                    kind,
                    delay_ns,
                } => {
                    let slot = match kind {
                        TimerKind::Election => &mut self.election_timer,
                        TimerKind::Heartbeat => &mut self.heartbeat_timer,
                    };
                    if let Some(prev) = slot.take() {
                        prev.abort();
                    }
                    let tx = self.event_tx.clone();
                    let handle = tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_nanos(delay_ns)).await;
                        let _ = tx.send(NodeEvent::TimerFired { timer_id, kind }).await;
                    });
                    *slot = Some(handle.abort_handle());
                }
                Effect::ClientReply {
                    req_id,
                    client_id,
                    result,
                } => {
                    if let Some(reply_tx) = self.pending_clients.remove(&(client_id, req_id)) {
                        let _ = reply_tx.send(ClientResponseFrame::Reply {
                            req_id,
                            client_id,
                            result,
                        });
                    }
                }
            }
        }
        Ok(())
    }
}

/// Runs one standalone Raft OS process.
async fn run_node(
    id: NodeId,
    peers_raw: &str,
    data_dir: &Path,
    explicit_listen: Option<SocketAddr>,
    client_addr: Option<SocketAddr>,
    seed: u64,
) -> Result<(), String> {
    let parsed = parse_peers(id, peers_raw, explicit_listen)?;
    let store = FileStore::open(data_dir).map_err(|e| format!("open data dir: {e}"))?;
    let persisted = store.load().map_err(|e| format!("load state.json: {e}"))?;
    let peer_ids: Vec<NodeId> = parsed.peers.keys().copied().collect();

    let peer_listener = TcpListener::bind(parsed.listen_addr)
        .await
        .map_err(|e| format!("bind peer listener {}: {e}", parsed.listen_addr))?;
    let client_listener = match client_addr {
        Some(addr) => Some(
            TcpListener::bind(addr)
                .await
                .map_err(|e| format!("bind client listener {addr}: {e}"))?,
        ),
        None => None,
    };

    let (event_tx, mut event_rx) = mpsc::channel(2048);
    let peer_outboxes = spawn_peer_writers(id, &parsed.peers);

    tokio::spawn(peer_accept_loop(peer_listener, event_tx.clone()));
    if let Some(listener) = client_listener {
        tokio::spawn(client_accept_loop(listener, event_tx.clone()));
    }

    let mut node = RaftNode::new(id, peer_ids, persisted, BugConfig::default(), seed);
    let mut rt = NodeRuntime {
        id,
        store,
        peer_outboxes,
        pending_clients: BTreeMap::new(),
        event_tx,
        election_timer: None,
        heartbeat_timer: None,
    };

    let boot_effects = node.start();
    rt.apply_effects(boot_effects)
        .map_err(|e| format!("boot effects: {e}"))?;

    while let Some(event) = event_rx.recv().await {
        match event {
            NodeEvent::PeerRpc { from, rpc } => {
                let effects = node.step(Input::Message { from, rpc });
                rt.apply_effects(effects)
                    .map_err(|e| format!("peer rpc effects: {e}"))?;
            }
            NodeEvent::TimerFired { timer_id, kind } => {
                let effects = node.step(Input::TimerFired { timer_id, kind });
                rt.apply_effects(effects)
                    .map_err(|e| format!("timer effects: {e}"))?;
            }
            NodeEvent::ClientRequest {
                req_id,
                client_id,
                cmd,
                reply_tx,
            } => {
                rt.pending_clients.insert((client_id, req_id), reply_tx);
                let effects = node.step(Input::ClientRequest {
                    req_id,
                    client_id,
                    cmd,
                });
                rt.apply_effects(effects)
                    .map_err(|e| format!("client req effects: {e}"))?;
            }
            NodeEvent::Status { reply_tx } => {
                let _ = reply_tx.send(ClientResponseFrame::Status {
                    snapshot: node.snapshot(),
                });
            }
        }
    }

    Ok(())
}

/// Manages child OS processes and temporary data directories with guaranteed cleanup on drop.
struct ClusterGuard {
    children: BTreeMap<NodeId, Child>,
    temp_root: PathBuf,
    exe_path: PathBuf,
    peers_arg: String,
    peer_addrs: BTreeMap<NodeId, SocketAddr>,
    client_addrs: BTreeMap<NodeId, SocketAddr>,
    node_dirs: BTreeMap<NodeId, PathBuf>,
    base_seed: u64,
}

impl ClusterGuard {
    fn new(node_count: u32, base_seed: u64) -> Result<Self, String> {
        let exe_path = std::env::current_exe().map_err(|e| format!("current_exe: {e}"))?;
        let unique = TEMP_DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
        let temp_root = std::env::temp_dir().join(format!(
            "chaos-sim-real-runtime-{}-{unique}",
            std::process::id()
        ));
        fs::create_dir_all(&temp_root).map_err(|e| format!("create temp root: {e}"))?;

        // Bind all 2 * node_count ephemeral listeners simultaneously so ports are guaranteed unique.
        let mut held_listeners = Vec::with_capacity((node_count as usize) * 2);
        let mut peer_addrs = BTreeMap::new();
        let mut client_addrs = BTreeMap::new();
        let mut node_dirs = BTreeMap::new();

        for id in 0..node_count {
            let p_listener = std::net::TcpListener::bind("127.0.0.1:0")
                .map_err(|e| format!("allocate peer port: {e}"))?;
            let p_addr = p_listener
                .local_addr()
                .map_err(|e| format!("peer local_addr: {e}"))?;
            let c_listener = std::net::TcpListener::bind("127.0.0.1:0")
                .map_err(|e| format!("allocate client port: {e}"))?;
            let c_addr = c_listener
                .local_addr()
                .map_err(|e| format!("client local_addr: {e}"))?;

            held_listeners.push(p_listener);
            held_listeners.push(c_listener);
            peer_addrs.insert(id, p_addr);
            client_addrs.insert(id, c_addr);
            node_dirs.insert(id, temp_root.join(format!("node-{id}")));
        }

        // Release reservations right before spawning child processes.
        drop(held_listeners);

        let peers_arg = peer_addrs
            .iter()
            .map(|(id, addr)| format!("{id}={addr}"))
            .collect::<Vec<_>>()
            .join(",");

        let mut guard = Self {
            children: BTreeMap::new(),
            temp_root,
            exe_path,
            peers_arg,
            peer_addrs,
            client_addrs,
            node_dirs,
            base_seed,
        };

        for id in 0..node_count {
            guard.spawn_node(id, 0)?;
        }

        Ok(guard)
    }

    fn spawn_node(&mut self, id: NodeId, restart_gen: u64) -> Result<(), String> {
        let listen = self.peer_addrs[&id];
        let client_addr = self.client_addrs[&id];
        let data_dir = &self.node_dirs[&id];
        let node_seed = self
            .base_seed
            .wrapping_add(u64::from(id))
            .wrapping_add(restart_gen.wrapping_mul(0x9E37_79B9_7F4A_7C15));

        let child = Command::new(&self.exe_path)
            .args(["node", "--id"])
            .arg(id.to_string())
            .args(["--peers", &self.peers_arg])
            .args(["--listen", &listen.to_string()])
            .args(["--client-addr", &client_addr.to_string()])
            .args(["--data-dir"])
            .arg(data_dir)
            .args(["--seed", &node_seed.to_string()])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| format!("spawn node {id}: {e}"))?;

        self.children.insert(id, child);
        Ok(())
    }

    /// Sends real `SIGKILL` (via `Child::kill`) and reaps the terminated process.
    fn sigkill_node(&mut self, id: NodeId) -> Result<(), String> {
        if let Some(mut child) = self.children.remove(&id) {
            let _ = child.kill();
            let _ = child.wait();
        }
        Ok(())
    }

    fn shutdown_all(&mut self) {
        let ids: Vec<NodeId> = self.children.keys().copied().collect();
        for id in ids {
            if let Some(mut child) = self.children.remove(&id) {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
        let _ = fs::remove_dir_all(&self.temp_root);
    }
}

impl Drop for ClusterGuard {
    fn drop(&mut self) {
        self.shutdown_all();
    }
}

async fn send_client_frame(
    addr: SocketAddr,
    frame: &ClientRequestFrame,
    timeout: Duration,
) -> Option<ClientResponseFrame> {
    let mut stream = tokio::time::timeout(timeout, TcpStream::connect(addr))
        .await
        .ok()?
        .ok()?;
    let _ = stream.set_nodelay(true);
    tokio::time::timeout(timeout, write_frame(&mut stream, frame))
        .await
        .ok()?
        .ok()?;
    tokio::time::timeout(timeout, read_frame::<_, ClientResponseFrame>(&mut stream))
        .await
        .ok()?
        .ok()?
}

async fn fetch_status(addr: SocketAddr) -> Option<NodeSnapshot> {
    match send_client_frame(addr, &ClientRequestFrame::Status, Duration::from_millis(250)).await {
        Some(ClientResponseFrame::Status { snapshot }) => Some(snapshot),
        _ => None,
    }
}

async fn find_leader(
    client_addrs: &BTreeMap<NodeId, SocketAddr>,
    exclude: Option<NodeId>,
    min_term: u64,
) -> Option<(NodeId, NodeSnapshot)> {
    let mut best: Option<(NodeId, NodeSnapshot)> = None;
    for (&id, &addr) in client_addrs {
        if exclude == Some(id) {
            continue;
        }
        if let Some(snap) = fetch_status(addr).await {
            if snap.role == Role::Leader && snap.current_term >= min_term {
                let replace = best
                    .as_ref()
                    .is_none_or(|(_, cur)| snap.current_term > cur.current_term);
                if replace {
                    best = Some((id, snap));
                }
            }
        }
    }
    best
}

#[derive(Default, Debug)]
struct ClientStats {
    completed_ops: u64,
    put_ops: u64,
    get_ops: u64,
    cas_ops: u64,
    indeterminate_ops: u64,
    not_leader_redirects: u64,
    latencies_us: Vec<u64>,
}

fn generate_workload_cmd(
    op_id: u64,
    rng: &mut ChaCha8Rng,
    last_known_values: &BTreeMap<String, String>,
) -> (String, KvCommand) {
    let key = WORKLOAD_KEYS[rng.gen_range(0..WORKLOAD_KEYS.len())].to_string();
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
            0 => last_known_values.get(&key).cloned(),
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

fn update_value_hints(
    last_known_values: &mut BTreeMap<String, String>,
    key: &str,
    cmd: &KvCommand,
    result: &KvResult,
) {
    match (cmd, result) {
        (KvCommand::Put { value, .. }, KvResult::Ok) => {
            last_known_values.insert(key.to_string(), value.clone());
        }
        (KvCommand::Get { .. }, KvResult::Value(Some(val))) => {
            last_known_values.insert(key.to_string(), val.clone());
        }
        (KvCommand::Get { .. }, KvResult::Value(None)) => {
            last_known_values.remove(key);
        }
        (KvCommand::Cas { .. }, KvResult::CasResult { current: Some(val), .. }) => {
            last_known_values.insert(key.to_string(), val.clone());
        }
        (KvCommand::Cas { .. }, KvResult::CasResult { current: None, .. }) => {
            last_known_values.remove(key);
        }
        _ => {}
    }
}

#[allow(clippy::disallowed_types)] // Real wall-clock benchmark loop requires std::time::Instant.
async fn run_real_client(
    client_id: u64,
    client_addrs: BTreeMap<NodeId, SocketAddr>,
    next_op_id: Arc<AtomicU64>,
    next_req_id: Arc<AtomicU64>,
    deadline: std::time::Instant,
    seed: u64,
) -> ClientStats {
    let mut rng = ChaCha8Rng::seed_from_u64(seed);
    let node_count = client_addrs.len() as NodeId;
    let mut leader_hint: Option<NodeId> = None;
    let mut last_known: BTreeMap<String, String> = BTreeMap::new();
    let mut stats = ClientStats::default();

    while std::time::Instant::now() < deadline {
        let op_id = next_op_id.fetch_add(1, Ordering::Relaxed);
        let (key, cmd) = generate_workload_cmd(op_id, &mut rng, &last_known);
        let op_start = std::time::Instant::now();
        let op_deadline = (op_start + CLIENT_TIMEOUT).min(deadline);
        let mut target = leader_hint.unwrap_or_else(|| rng.gen_range(0..node_count));
        let mut completed = false;

        while std::time::Instant::now() < op_deadline {
            let remaining = op_deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            let req_id = next_req_id.fetch_add(1, Ordering::Relaxed);
            let frame = ClientRequestFrame::Request {
                req_id,
                client_id,
                cmd: cmd.clone(),
            };
            match send_client_frame(client_addrs[&target], &frame, remaining.min(CLIENT_TIMEOUT)).await {
                Some(ClientResponseFrame::Reply {
                    result: KvResult::NotLeader { leader_hint: hint },
                    ..
                }) => {
                    stats.not_leader_redirects += 1;
                    target = hint
                        .filter(|&h| h < node_count && h != target)
                        .unwrap_or((target + 1) % node_count);
                    leader_hint = Some(target);
                    let wait = NOT_LEADER_BACKOFF.min(op_deadline.saturating_duration_since(std::time::Instant::now()));
                    if !wait.is_zero() {
                        tokio::time::sleep(wait).await;
                    }
                }
                Some(ClientResponseFrame::Reply { result, .. }) => {
                    leader_hint = Some(target);
                    update_value_hints(&mut last_known, &key, &cmd, &result);
                    stats.completed_ops += 1;
                    match cmd {
                        KvCommand::Put { .. } => stats.put_ops += 1,
                        KvCommand::Get { .. } => stats.get_ops += 1,
                        KvCommand::Cas { .. } => stats.cas_ops += 1,
                    }
                    stats
                        .latencies_us
                        .push(op_start.elapsed().as_micros() as u64);
                    completed = true;
                    break;
                }
                _ => {
                    // Connection refused, EOF during SIGKILL, or timeout: rotate target and retry.
                    if leader_hint == Some(target) {
                        leader_hint = None;
                    }
                    target = (target + 1) % node_count;
                    let wait = Duration::from_millis(25)
                        .min(op_deadline.saturating_duration_since(std::time::Instant::now()));
                    if !wait.is_zero() {
                        tokio::time::sleep(wait).await;
                    }
                }
            }
        }

        if !completed {
            stats.indeterminate_ops += 1;
        }

        let min_think_ms = CLIENT_THINK_NS / 2 / 1_000_000;
        let max_think_ms = (CLIENT_THINK_NS + CLIENT_THINK_NS / 2) / 1_000_000;
        let think_ms = rng.gen_range(min_think_ms..=max_think_ms);
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        if !remaining.is_zero() {
            tokio::time::sleep(Duration::from_millis(think_ms).min(remaining)).await;
        }
    }

    stats
}

async fn submit_probe_op(
    client_addrs: &BTreeMap<NodeId, SocketAddr>,
    client_id: u64,
    next_req_id: &AtomicU64,
    cmd: KvCommand,
    timeout: Duration,
) -> Result<(NodeId, KvResult), String> {
    #[allow(clippy::disallowed_types)] // Real TCP probe deadline uses wall-clock Instant.
    let deadline = std::time::Instant::now() + timeout;
    let node_count = client_addrs.len() as NodeId;
    let mut target: NodeId = 0;

    #[allow(clippy::disallowed_types)]
    while std::time::Instant::now() < deadline {
        let req_id = next_req_id.fetch_add(1, Ordering::Relaxed);
        let frame = ClientRequestFrame::Request {
            req_id,
            client_id,
            cmd: cmd.clone(),
        };
        if let Some(ClientResponseFrame::Reply { result, .. }) =
            send_client_frame(client_addrs[&target], &frame, Duration::from_millis(400)).await
        {
            match result {
                KvResult::NotLeader { leader_hint } => {
                    target = leader_hint
                        .filter(|&h| h < node_count && h != target)
                        .unwrap_or((target + 1) % node_count);
                    tokio::time::sleep(Duration::from_millis(40)).await;
                }
                other => return Ok((target, other)),
            }
        } else {
            target = (target + 1) % node_count;
            tokio::time::sleep(Duration::from_millis(40)).await;
        }
    }

    Err(format!("probe command timed out after {timeout:?}"))
}

fn percentile_ms(samples_us: &mut [u64], pct: f64) -> f64 {
    if samples_us.is_empty() {
        return 0.0;
    }
    samples_us.sort_unstable();
    let idx = ((samples_us.len() as f64 - 1.0) * pct).round() as usize;
    samples_us[idx.min(samples_us.len() - 1)] as f64 / 1000.0
}

#[derive(Debug, Clone)]
enum DstPayload {
    DeliverRpc {
        from: NodeId,
        to: NodeId,
        rpc: RaftRpc,
    },
    Timer {
        node: NodeId,
        timer_id: u64,
        kind: TimerKind,
    },
    ClientThink {
        client_id: u64,
    },
    ClientTimeout {
        client_id: u64,
        req_id: u64,
    },
}

struct DstEvent {
    ts_ns: u64,
    seq: u64,
    payload: DstPayload,
}

impl PartialEq for DstEvent {
    fn eq(&self, other: &Self) -> bool {
        (self.ts_ns, self.seq) == (other.ts_ns, other.seq)
    }
}

impl Eq for DstEvent {}

impl PartialOrd for DstEvent {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for DstEvent {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        (self.ts_ns, self.seq).cmp(&(other.ts_ns, other.seq))
    }
}

struct DstInFlight {
    req_id: u64,
    key: String,
    cmd: KvCommand,
    deadline_ns: u64,
}

#[derive(Debug, Clone)]
struct DstBaselineStats {
    completed_ops: u64,
    sim_secs: f64,
    wall_secs: f64,
    ops_per_sec: f64,
    sim_ratio: f64,
    final_kv: BTreeMap<String, String>,
}

struct DstSim {
    node_count: u32,
    rng: ChaCha8Rng,
    seq: u64,
    heap: BinaryHeap<Reverse<DstEvent>>,
    leader_hint: Option<NodeId>,
    last_known: BTreeMap<String, String>,
    in_flight: BTreeMap<u64, DstInFlight>,
    next_op_id: u64,
    next_req_id: u64,
    completed_ops: u64,
}

impl DstSim {
    fn new(node_count: u32, seed: u64) -> Self {
        Self {
            node_count,
            rng: ChaCha8Rng::seed_from_u64(seed),
            seq: 0,
            heap: BinaryHeap::new(),
            leader_hint: None,
            last_known: BTreeMap::new(),
            in_flight: BTreeMap::new(),
            next_op_id: 1,
            next_req_id: 1,
            completed_ops: 0,
        }
    }

    fn push(&mut self, ts_ns: u64, payload: DstPayload) {
        self.seq += 1;
        self.heap.push(Reverse(DstEvent {
            ts_ns,
            seq: self.seq,
            payload,
        }));
    }

    fn dispatch(&mut self, now_ns: u64, from: NodeId, effects: Vec<Effect>) {
        for eff in effects {
            match eff {
                Effect::Send { to, rpc } => {
                    let delay = self.rng.gen_range(1_000_000..=3_000_000);
                    self.push(
                        now_ns.saturating_add(delay),
                        DstPayload::DeliverRpc { from, to, rpc },
                    );
                }
                Effect::SetTimer {
                    timer_id,
                    kind,
                    delay_ns,
                } => {
                    self.push(
                        now_ns.saturating_add(delay_ns),
                        DstPayload::Timer {
                            node: from,
                            timer_id,
                            kind,
                        },
                    );
                }
                Effect::Persist { .. } | Effect::Fsync => {}
                Effect::ClientReply {
                    req_id,
                    client_id,
                    result,
                } => {
                    let Some(active) = self.in_flight.get(&client_id) else {
                        continue;
                    };
                    if active.req_id != req_id {
                        continue;
                    }
                    if let KvResult::NotLeader { leader_hint: hint } = result {
                        let target = hint
                            .filter(|&h| h < self.node_count && h != from)
                            .unwrap_or((from + 1) % self.node_count);
                        self.leader_hint = Some(target);
                        if now_ns < active.deadline_ns {
                            let new_req = self.next_req_id;
                            self.next_req_id += 1;
                            let cmd = active.cmd.clone();
                            let key = active.key.clone();
                            let deadline_ns = active.deadline_ns;
                            self.in_flight.insert(
                                client_id,
                                DstInFlight {
                                    req_id: new_req,
                                    key,
                                    cmd,
                                    deadline_ns,
                                },
                            );
                            self.push(
                                now_ns.saturating_add(50_000_000),
                                DstPayload::ClientTimeout {
                                    client_id,
                                    req_id: new_req,
                                },
                            );
                        }
                    } else {
                        self.leader_hint = Some(from);
                        if let Some(done) = self.in_flight.remove(&client_id) {
                            update_value_hints(&mut self.last_known, &done.key, &done.cmd, &result);
                            self.completed_ops += 1;
                        }
                        let think = self.rng.gen_range(
                            (CLIENT_THINK_NS / 2)..=(CLIENT_THINK_NS + CLIENT_THINK_NS / 2),
                        );
                        self.push(
                            now_ns.saturating_add(think),
                            DstPayload::ClientThink { client_id },
                        );
                    }
                }
            }
        }
    }
}

/// Runs a self-contained single-threaded deterministic `RaftNode` virtual-clock baseline
/// (no disk/TCP overhead, zero `sim-kernel` dependency) for honest DST-vs-TCP comparison.
#[allow(clippy::disallowed_types)] // Measures wall-clock duration of the virtual-time baseline.
fn run_dst_baseline(
    duration_secs: u64,
    node_count: u32,
    client_count: u32,
    seed: u64,
) -> DstBaselineStats {
    let wall_start = std::time::Instant::now();
    let end_ns = duration_secs.saturating_mul(1_000_000_000);
    let mut sim = DstSim::new(node_count, seed);

    let all_ids: Vec<NodeId> = (0..node_count).collect();
    let mut nodes: Vec<RaftNode> = (0..node_count)
        .map(|id| {
            let empty = PersistentState {
                current_term: 0,
                voted_for: None,
                log: Vec::new(),
            };
            RaftNode::new(id, all_ids.clone(), empty, BugConfig::default(), seed)
        })
        .collect();

    for id in 0..node_count {
        let eff = nodes[id as usize].start();
        sim.dispatch(0, id, eff);
    }
    for cid in 1..=u64::from(client_count) {
        let jitter = sim.rng.gen_range(200_000_000..=350_000_000);
        sim.push(jitter, DstPayload::ClientThink { client_id: cid });
    }

    while let Some(Reverse(ev)) = sim.heap.pop() {
        if ev.ts_ns > end_ns {
            break;
        }
        match ev.payload {
            DstPayload::DeliverRpc { from, to, rpc } => {
                let eff = nodes[to as usize].step(Input::Message { from, rpc });
                sim.dispatch(ev.ts_ns, to, eff);
            }
            DstPayload::Timer {
                node,
                timer_id,
                kind,
            } => {
                let eff = nodes[node as usize].step(Input::TimerFired { timer_id, kind });
                sim.dispatch(ev.ts_ns, node, eff);
            }
            DstPayload::ClientThink { client_id } => {
                if sim.in_flight.contains_key(&client_id) {
                    continue;
                }
                let op_id = sim.next_op_id;
                sim.next_op_id += 1;
                let req_id = sim.next_req_id;
                sim.next_req_id += 1;
                let (key, cmd) = generate_workload_cmd(op_id, &mut sim.rng, &sim.last_known);
                let target = sim
                    .leader_hint
                    .unwrap_or_else(|| sim.rng.gen_range(0..node_count));
                sim.in_flight.insert(
                    client_id,
                    DstInFlight {
                        req_id,
                        key,
                        cmd: cmd.clone(),
                        deadline_ns: ev.ts_ns.saturating_add(1_000_000_000),
                    },
                );
                sim.push(
                    ev.ts_ns.saturating_add(1_000_000_000),
                    DstPayload::ClientTimeout { client_id, req_id },
                );
                let eff = nodes[target as usize].step(Input::ClientRequest {
                    req_id,
                    client_id,
                    cmd,
                });
                sim.dispatch(ev.ts_ns, target, eff);
            }
            DstPayload::ClientTimeout { client_id, req_id } => {
                let (deadline_ns, cmd) = match sim.in_flight.get(&client_id) {
                    Some(active) if active.req_id == req_id => {
                        (active.deadline_ns, active.cmd.clone())
                    }
                    _ => continue,
                };
                if ev.ts_ns >= deadline_ns {
                    sim.in_flight.remove(&client_id);
                    sim.leader_hint = None;
                    sim.push(
                        ev.ts_ns.saturating_add(CLIENT_THINK_NS),
                        DstPayload::ClientThink { client_id },
                    );
                } else {
                    let target = sim
                        .leader_hint
                        .unwrap_or_else(|| sim.rng.gen_range(0..node_count));
                    let eff = nodes[target as usize].step(Input::ClientRequest {
                        req_id,
                        client_id,
                        cmd,
                    });
                    sim.dispatch(ev.ts_ns, target, eff);
                }
            }
        }
    }

    let wall_secs = wall_start.elapsed().as_secs_f64().max(1e-9);
    let sim_secs = duration_secs as f64;
    let final_kv = nodes
        .iter()
        .max_by_key(|n| n.commit_index)
        .map(|n| n.kv.clone())
        .unwrap_or_default();

    DstBaselineStats {
        completed_ops: sim.completed_ops,
        sim_secs,
        wall_secs,
        ops_per_sec: sim.completed_ops as f64 / wall_secs,
        sim_ratio: sim_secs / wall_secs,
        final_kv,
    }
}

/// Spawns `node_count` real child OS processes, runs KV traffic with real leader `SIGKILL`+restart,
/// checks recovery & durability reload, and compares measured throughput against DST baseline.
#[allow(clippy::disallowed_types)] // Real benchmark harness measures wall-clock latency and failover.
async fn run_bench_cluster(
    duration_secs: u64,
    node_count: u32,
    client_count: u32,
    seed: u64,
) -> Result<(), String> {
    if node_count < 3 {
        return Err("node_count must be >= 3 for Raft quorum".into());
    }
    if duration_secs < 4 {
        return Err("duration_secs must be >= 4 to run election, SIGKILL, and recovery".into());
    }

    let mut cluster = ClusterGuard::new(node_count, seed)?;
    let client_addrs = cluster.client_addrs.clone();

    // 1. Wait for initial leader election across real TCP processes.
    let boot_start = std::time::Instant::now();
    let (initial_leader, initial_snap) = {
        let mut found = None;
        while boot_start.elapsed() < Duration::from_secs(10) {
            if let Some(res) = find_leader(&client_addrs, None, 1).await {
                found = Some(res);
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        found.ok_or_else(|| "Timed out waiting for initial leader election".to_string())?
    };
    let election_ms = boot_start.elapsed().as_secs_f64() * 1000.0;

    // 2. Launch closed-loop async KV clients matching sim-kernel's 40/35/25 Put/Get/CAS mix.
    let next_op_id = Arc::new(AtomicU64::new(1));
    let next_req_id = Arc::new(AtomicU64::new(1));
    let bench_start = std::time::Instant::now();
    let deadline = bench_start + Duration::from_secs(duration_secs);

    let mut client_handles = Vec::new();
    for idx in 0..client_count {
        let cid = u64::from(idx) + 1;
        let addrs = client_addrs.clone();
        let op_counter = Arc::clone(&next_op_id);
        let req_counter = Arc::clone(&next_req_id);
        let client_seed = seed.wrapping_add(cid.wrapping_mul(0x517C_C1B7_2722_0A95));
        client_handles.push(tokio::spawn(run_real_client(
            cid,
            addrs,
            op_counter,
            req_counter,
            deadline,
            client_seed,
        )));
    }

    // 3. Inject periodic real SIGKILL + restart chaos targeting the live leader.
    let first_kill_after = Duration::from_secs((duration_secs / 3).max(2));
    let kill_interval = Duration::from_secs((duration_secs / 3).max(4));
    let restart_downtime = Duration::from_millis(500);
    let min_tail_for_recovery = Duration::from_secs(2);

    let mut next_kill_at = bench_start + first_kill_after;
    let mut sigkills = 0u64;
    let mut restarts = 0u64;
    let mut restart_gen = 1u64;
    let mut failover_times_ms = Vec::new();
    let mut verified_disk_reload = false;

    while std::time::Instant::now() + min_tail_for_recovery < deadline {
        let now = std::time::Instant::now();
        if now < next_kill_at {
            tokio::time::sleep((next_kill_at - now).min(Duration::from_millis(100))).await;
            continue;
        }

        if let Some((leader_id, leader_snap)) = find_leader(&client_addrs, None, 1).await {
            let killed_term = leader_snap.current_term;
            let kill_time = std::time::Instant::now();
            cluster.sigkill_node(leader_id)?;
            sigkills += 1;

            // Measure failover latency while the killed leader is still down.
            let mut new_leader = None;
            let failover_deadline = kill_time + Duration::from_secs(5);
            while std::time::Instant::now() < failover_deadline {
                if let Some(res) = find_leader(&client_addrs, Some(leader_id), killed_term).await {
                    new_leader = Some(res);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            if let Some((_, _)) = new_leader {
                failover_times_ms.push(kill_time.elapsed().as_secs_f64() * 1000.0);
            } else {
                return Err(format!(
                    "Cluster failed to elect a new leader after SIGKILL on node {leader_id}"
                ));
            }

            let elapsed_since_kill = kill_time.elapsed();
            if elapsed_since_kill < restart_downtime {
                tokio::time::sleep(restart_downtime - elapsed_since_kill).await;
            }

            // Restart using the exact same --data-dir to prove File::sync_all() recovery.
            cluster.spawn_node(leader_id, restart_gen)?;
            restart_gen += 1;
            restarts += 1;

            let reload_deadline = std::time::Instant::now() + Duration::from_secs(3);
            let mut reloaded = None;
            while std::time::Instant::now() < reload_deadline {
                if let Some(snap) = fetch_status(client_addrs[&leader_id]).await {
                    reloaded = Some(snap);
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            let snap = reloaded.ok_or_else(|| {
                format!("Restarted node {leader_id} did not come back on client port")
            })?;
            if snap.current_term < killed_term || snap.log_len < 1 {
                return Err(format!(
                    "Durability check failed on restarted node {leader_id}: term={} (expected >= {killed_term}), log_len={}",
                    snap.current_term, snap.log_len
                ));
            }
            verified_disk_reload = true;
        }

        next_kill_at = std::time::Instant::now() + kill_interval;
    }

    // 4. Wait for all closed-loop clients to finish.
    let mut total = ClientStats::default();
    for handle in client_handles {
        let stats = handle
            .await
            .map_err(|e| format!("client task join error: {e}"))?;
        total.completed_ops += stats.completed_ops;
        total.put_ops += stats.put_ops;
        total.get_ops += stats.get_ops;
        total.cas_ops += stats.cas_ops;
        total.indeterminate_ops += stats.indeterminate_ops;
        total.not_leader_redirects += stats.not_leader_redirects;
        total.latencies_us.extend(stats.latencies_us);
    }
    let elapsed_secs = bench_start.elapsed().as_secs_f64();

    // 5. Final Put -> Get liveness & convergence check across all live processes.
    let probe_cid = u64::MAX;
    submit_probe_op(
        &client_addrs,
        probe_cid,
        &next_req_id,
        KvCommand::Put {
            key: "__bench_probe".into(),
            value: "converged".into(),
        },
        Duration::from_secs(5),
    )
    .await?;
    let (_, get_res) = submit_probe_op(
        &client_addrs,
        probe_cid,
        &next_req_id,
        KvCommand::Get {
            key: "__bench_probe".into(),
        },
        Duration::from_secs(5),
    )
    .await?;
    if get_res != KvResult::Value(Some("converged".into())) {
        return Err(format!("Final probe Get mismatch: {get_res:?}"));
    }

    let converge_deadline = std::time::Instant::now() + Duration::from_secs(5);
    let mut converged = false;
    while std::time::Instant::now() < converge_deadline {
        let mut ok_count = 0u32;
        for &addr in client_addrs.values() {
            if let Some(snap) = fetch_status(addr).await {
                if snap.kv.get("__bench_probe").map(String::as_str) == Some("converged") {
                    ok_count += 1;
                }
            }
        }
        if ok_count == node_count {
            converged = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    if !converged {
        return Err("Not all restarted nodes converged on final __bench_probe value".into());
    }

    // Explicitly shut down and reap all child OS processes before printing results.
    cluster.shutdown_all();

    if sigkills == 0 {
        return Err("Expected at least 1 leader SIGKILL during benchmark".into());
    }
    if total.put_ops == 0 || total.get_ops == 0 || total.cas_ops == 0 {
        return Err(format!(
            "Incomplete workload coverage: put={}, get={}, cas={}",
            total.put_ops, total.get_ops, total.cas_ops
        ));
    }

    // 6. Run empirical in-process virtual-clock DST baseline for the exact same duration.
    let dst = run_dst_baseline(duration_secs, node_count, client_count, seed);
    let real_ops_per_sec = total.completed_ops as f64 / elapsed_secs;
    let avg_latency_ms = if total.latencies_us.is_empty() {
        0.0
    } else {
        total.latencies_us.iter().sum::<u64>() as f64 / total.latencies_us.len() as f64 / 1000.0
    };
    let mut lats = total.latencies_us;
    let p50_ms = percentile_ms(&mut lats, 0.50);
    let p95_ms = percentile_ms(&mut lats, 0.95);
    let p99_ms = percentile_ms(&mut lats, 0.99);
    let avg_failover_ms =
        failover_times_ms.iter().sum::<f64>() / failover_times_ms.len().max(1) as f64;
    let max_failover_ms = failover_times_ms.iter().copied().fold(0.0f64, f64::max);
    let throughput_ratio = dst.ops_per_sec / real_ops_per_sec.max(1e-9);

    println!("==========================================================");
    println!("  chaos-sim real-runtime Benchmark (TCP + File::sync_all)");
    println!("==========================================================");
    println!(
        "Cluster:         {} OS processes on 127.0.0.1 | {} closed-loop clients",
        node_count, client_count
    );
    println!(
        "Initial Leader:  node {} (term {}, elected in {:.1} ms)",
        initial_leader, initial_snap.current_term, election_ms
    );
    println!(
        "Real Duration:   {:.2} s (1.00x simulated-equivalent wall clock)",
        elapsed_secs
    );
    println!(
        "Completed Ops:   {} (Put={}, Get={}, CAS={}, indeterminate={}, redirects={})",
        total.completed_ops,
        total.put_ops,
        total.get_ops,
        total.cas_ops,
        total.indeterminate_ops,
        total.not_leader_redirects
    );
    println!("Real Throughput: {:.1} ops/sec", real_ops_per_sec);
    println!(
        "Client Latency:  avg={:.2} ms | p50={:.2} ms | p95={:.2} ms | p99={:.2} ms",
        avg_latency_ms, p50_ms, p95_ms, p99_ms
    );
    println!(
        "Chaos / Failover: {} SIGKILLs, {} restarts | avg failover={:.1} ms (max={:.1} ms) | disk reload verified={} | all nodes converged={}",
        sigkills, restarts, avg_failover_ms, max_failover_ms, verified_disk_reload, converged
    );
    println!("----------------------------------------------------------");
    println!("  DST vs Real-TCP Comparison (in-process RaftNode baseline)");
    println!("----------------------------------------------------------");
    println!(
        "DST Baseline:    {} ops ({} keys) in {:.4} s wall time for {:.1} s virtual time (seed={})",
        dst.completed_ops,
        dst.final_kv.len(),
        dst.wall_secs,
        dst.sim_secs,
        seed
    );
    println!(
        "DST Throughput:  {:.0} ops/sec ({:.1}x real-TCP throughput)",
        dst.ops_per_sec, throughput_ratio
    );
    println!(
        "Sim-Time Ratio:  DST {:.1}x real-time vs Real-TCP 1.00x real-time",
        dst.sim_ratio
    );
    println!(
        "Note:            In-process DST baseline omits virtual disk/chaos/oracle overhead; use `chaos-cli` for full sim-kernel ratios."
    );
    println!(
        "Reproducibility: NOT bit-reproducible (OS scheduling, TCP jitter, real File::sync_all(), and SIGKILL timing vary per run). Use sim-kernel for single-seed deterministic replay."
    );
    println!("==========================================================");

    Ok(())
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    let result = match cli.command {
        CommandKind::Node {
            id,
            peers,
            data_dir,
            listen,
            client_addr,
            seed,
        } => run_node(id, &peers, &data_dir, listen, client_addr, seed).await,
        CommandKind::BenchCluster {
            duration_secs,
            node_count,
            client_count,
            seed,
        } => run_bench_cluster(duration_secs, node_count, client_count, seed).await,
    };

    if let Err(err) = result {
        eprintln!("real-runtime error: {err}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use raft_core::LogEntry;

    #[test]
    fn parse_peers_extracts_self_and_rejects_bad_entries() {
        let parsed = parse_peers(
            1,
            "0=127.0.0.1:9000, 1=127.0.0.1:9001, 2=127.0.0.1:9002",
            None,
        )
        .unwrap();
        assert_eq!(parsed.listen_addr, "127.0.0.1:9001".parse().unwrap());
        assert_eq!(parsed.peers.len(), 2);
        assert!(parsed.peers.contains_key(&0));
        assert!(parsed.peers.contains_key(&2));
        assert!(!parsed.peers.contains_key(&1));

        let explicit = "127.0.0.1:9999".parse().unwrap();
        let overridden = parse_peers(1, "0=127.0.0.1:9000", Some(explicit)).unwrap();
        assert_eq!(overridden.listen_addr, explicit);

        assert!(parse_peers(1, "0=127.0.0.1:9000", None).is_err());
        assert!(parse_peers(1, "0=badaddr", Some(explicit)).is_err());
        assert!(parse_peers(1, "0=127.0.0.1:9000,0=127.0.0.1:9001", Some(explicit)).is_err());
    }

    #[tokio::test]
    async fn wire_frame_roundtrip_and_oversized_guard() {
        let original = PeerFrame {
            from: 2,
            rpc: RaftRpc::RequestVoteReply {
                term: 7,
                vote_granted: true,
            },
        };
        let mut buf = Vec::new();
        write_frame(&mut buf, &original).await.unwrap();
        let mut cursor = io::Cursor::new(buf);
        let decoded: PeerFrame = read_frame(&mut cursor).await.unwrap().unwrap();
        assert_eq!(decoded, original);

        // Clean EOF returns None.
        let eof: Option<PeerFrame> = read_frame(&mut cursor).await.unwrap();
        assert!(eof.is_none());

        // Oversized length prefix is rejected without allocating 16 MiB+.
        let oversized = ((MAX_FRAME_BYTES as u32) + 1).to_be_bytes();
        let mut bad_cursor = io::Cursor::new(oversized);
        assert!(read_frame::<_, PeerFrame>(&mut bad_cursor).await.is_err());
    }

    #[test]
    fn file_store_atomic_persist_and_fsync_recovery() {
        let unique = TEMP_DIR_COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "chaos-sim-filestore-test-{}-{unique}",
            std::process::id()
        ));
        let mut store = FileStore::open(&dir).unwrap();

        let initial = PersistentState {
            current_term: 1,
            voted_for: Some(0),
            log: vec![LogEntry {
                index: 1,
                term: 1,
                req_id: 10,
                client_id: 1,
                cmd: KvCommand::Put {
                    key: "k0".into(),
                    value: "v1".into(),
                },
            }],
        };
        store.persist(&initial).unwrap();
        // Before fsync, simulated crash reload still sees empty durable state.
        assert_eq!(store.load().unwrap().current_term, 0);

        store.fsync().unwrap();
        assert_eq!(store.load().unwrap(), initial);

        // Second persist without fsync leaves previous durable state intact.
        let pending = PersistentState {
            current_term: 2,
            voted_for: Some(1),
            log: initial.log.clone(),
        };
        store.persist(&pending).unwrap();
        assert_eq!(store.load().unwrap(), initial);

        // Fsync promotes new state atomically.
        store.fsync().unwrap();
        assert_eq!(store.load().unwrap(), pending);

        // Spurious fsync with nothing pending preserves durable state.
        store.fsync().unwrap();
        assert_eq!(store.load().unwrap(), pending);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn dst_baseline_is_deterministic() {
        let run1 = run_dst_baseline(2, 5, 3, 123);
        let run2 = run_dst_baseline(2, 5, 3, 123);
        assert!(run1.completed_ops > 0);
        assert_eq!(run1.completed_ops, run2.completed_ops);
        assert_eq!(run1.final_kv, run2.final_kv);
    }
}
