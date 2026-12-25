use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::config::{ChaosSpec, NodeSpec};

const READ_BUF_BYTES: usize = 64 * 1024;

#[derive(Debug, Error)]
pub enum ProxyError {
    #[error("invalid address for node {node_id} ({field}): {addr}: {source}")]
    InvalidAddr {
        node_id: u32,
        field: &'static str,
        addr: String,
        #[source]
        source: std::net::AddrParseError,
    },
    #[error("failed to bind proxy listener for node {node_id} on {addr}: {source}")]
    Bind {
        node_id: u32,
        addr: SocketAddr,
        #[source]
        source: std::io::Error,
    },
}

/// Live fault policy shared across all proxy listeners and active TCP relays.
#[derive(Debug, Clone, PartialEq)]
pub struct FaultState {
    pub blocked_nodes: BTreeSet<u32>,
    pub blocked_links: BTreeSet<(u32, u32)>,
    pub blackhole: bool,
    pub drop_prob: f64,
    pub min_delay_ms: u64,
    pub max_delay_ms: u64,
}

impl FaultState {
    pub fn from_chaos_spec(spec: &ChaosSpec) -> Self {
        let min_delay_ms = spec.min_delay_ms.min(spec.max_delay_ms);
        let max_delay_ms = spec.max_delay_ms.max(min_delay_ms);
        let drop_prob = if spec.drop_prob.is_finite() {
            spec.drop_prob.clamp(0.0, 1.0)
        } else {
            0.0
        };
        Self {
            blocked_nodes: BTreeSet::new(),
            blocked_links: BTreeSet::new(),
            blackhole: false,
            drop_prob,
            min_delay_ms,
            max_delay_ms,
        }
    }

    pub fn is_node_blocked(&self, node_id: u32) -> bool {
        self.blackhole || self.blocked_nodes.contains(&node_id)
    }

    pub fn is_direction_blocked(&self, from: u32, to: u32) -> bool {
        self.blackhole
            || self.blocked_nodes.contains(&from)
            || self.blocked_nodes.contains(&to)
            || self.blocked_links.contains(&(from, to))
    }

    pub fn is_connection_blocked(&self, node_id: u32, peer_id: Option<u32>) -> bool {
        if self.is_node_blocked(node_id) {
            return true;
        }
        if let Some(peer) = peer_id {
            return self.is_direction_blocked(peer, node_id)
                || self.is_direction_blocked(node_id, peer);
        }
        false
    }
}

struct SharedState {
    faults: Arc<RwLock<FaultState>>,
    peer_addrs: Arc<RwLock<BTreeMap<SocketAddr, u32>>>,
    policy_tx: watch::Sender<u64>,
    shutdown_tx: watch::Sender<bool>,
    dropped_connections: AtomicU64,
    next_conn_id: AtomicU64,
    seed: u64,
}

impl SharedState {
    fn bump_policy_epoch(&self) {
        self.policy_tx.send_modify(|epoch| *epoch = epoch.wrapping_add(1));
    }

    fn read_faults(&self) -> FaultState {
        self.faults
            .read()
            .unwrap_or_else(|poison| poison.into_inner())
            .clone()
    }

    fn resolve_peer(&self, addr: SocketAddr) -> Option<u32> {
        self.peer_addrs
            .read()
            .unwrap_or_else(|poison| poison.into_inner())
            .get(&addr)
            .copied()
    }

    fn record_drop(&self) {
        self.dropped_connections.fetch_add(1, Ordering::Relaxed);
    }

    fn conn_rng(&self) -> ChaCha8Rng {
        let conn_id = self.next_conn_id.fetch_add(1, Ordering::Relaxed);
        let mixed = self.seed ^ conn_id.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        ChaCha8Rng::seed_from_u64(mixed)
    }
}

/// Protocol-agnostic localhost TCP chaos proxy mesh.
///
/// Each configured node gets a listener on `proxy_addr` forwarding bidirectional
/// TCP streams to `listen_addr`. Calling any partition/fault mutator bumps a
/// `watch` epoch so both idle and delayed active connections tear down immediately.
pub struct ProxyMesh {
    shared: Arc<SharedState>,
    local_addrs: BTreeMap<u32, SocketAddr>,
    listener_tasks: Mutex<Vec<JoinHandle<()>>>,
}

impl ProxyMesh {
    pub async fn start(
        nodes: &[NodeSpec],
        chaos: &ChaosSpec,
        seed: u64,
    ) -> Result<Self, ProxyError> {
        let (policy_tx, _) = watch::channel(0u64);
        let (shutdown_tx, _) = watch::channel(false);
        let shared = Arc::new(SharedState {
            faults: Arc::new(RwLock::new(FaultState::from_chaos_spec(chaos))),
            peer_addrs: Arc::new(RwLock::new(BTreeMap::new())),
            policy_tx,
            shutdown_tx,
            dropped_connections: AtomicU64::new(0),
            next_conn_id: AtomicU64::new(1),
            seed,
        });

        let mut local_addrs = BTreeMap::new();
        let mut listener_tasks = Vec::with_capacity(nodes.len());

        for node in nodes {
            let proxy_addr: SocketAddr =
                node.proxy_addr.parse().map_err(|source| ProxyError::InvalidAddr {
                    node_id: node.id,
                    field: "proxy_addr",
                    addr: node.proxy_addr.clone(),
                    source,
                })?;
            let upstream_addr: SocketAddr =
                node.listen_addr.parse().map_err(|source| ProxyError::InvalidAddr {
                    node_id: node.id,
                    field: "listen_addr",
                    addr: node.listen_addr.clone(),
                    source,
                })?;
            let listener = TcpListener::bind(proxy_addr).await.map_err(|source| {
                ProxyError::Bind {
                    node_id: node.id,
                    addr: proxy_addr,
                    source,
                }
            })?;
            let bound = listener.local_addr().map_err(|source| ProxyError::Bind {
                node_id: node.id,
                addr: proxy_addr,
                source,
            })?;
            local_addrs.insert(node.id, bound);

            let task_shared = Arc::clone(&shared);
            let node_id = node.id;
            listener_tasks.push(tokio::spawn(run_listener(
                listener,
                node_id,
                upstream_addr,
                task_shared,
            )));
        }

        Ok(Self {
            shared,
            local_addrs,
            listener_tasks: Mutex::new(listener_tasks),
        })
    }

    pub fn local_addrs(&self) -> &BTreeMap<u32, SocketAddr> {
        &self.local_addrs
    }

    pub fn fault_state(&self) -> FaultState {
        self.shared.read_faults()
    }

    pub fn dropped_connections(&self) -> u64 {
        self.shared.dropped_connections.load(Ordering::Relaxed)
    }

    /// Associates a peer source address with a logical node ID so directed
    /// `block_link(from, to)` rules can match incoming connections accurately.
    pub fn register_peer_addr(&self, addr: SocketAddr, node_id: u32) {
        self.shared
            .peer_addrs
            .write()
            .unwrap_or_else(|poison| poison.into_inner())
            .insert(addr, node_id);
    }

    pub fn unregister_peer_addr(&self, addr: SocketAddr) {
        self.shared
            .peer_addrs
            .write()
            .unwrap_or_else(|poison| poison.into_inner())
            .remove(&addr);
    }

    pub fn isolate_node(&self, id: u32) {
        {
            let mut state = self
                .shared
                .faults
                .write()
                .unwrap_or_else(|poison| poison.into_inner());
            state.blocked_nodes.insert(id);
        }
        self.shared.bump_policy_epoch();
    }

    pub fn unisolate_node(&self, id: u32) {
        {
            let mut state = self
                .shared
                .faults
                .write()
                .unwrap_or_else(|poison| poison.into_inner());
            state.blocked_nodes.remove(&id);
        }
        self.shared.bump_policy_epoch();
    }

    pub fn block_link(&self, from: u32, to: u32) {
        {
            let mut state = self
                .shared
                .faults
                .write()
                .unwrap_or_else(|poison| poison.into_inner());
            state.blocked_links.insert((from, to));
        }
        self.shared.bump_policy_epoch();
    }

    pub fn unblock_link(&self, from: u32, to: u32) {
        {
            let mut state = self
                .shared
                .faults
                .write()
                .unwrap_or_else(|poison| poison.into_inner());
            state.blocked_links.remove(&(from, to));
        }
        self.shared.bump_policy_epoch();
    }

    pub fn set_blackhole(&self, enabled: bool) {
        {
            let mut state = self
                .shared
                .faults
                .write()
                .unwrap_or_else(|poison| poison.into_inner());
            state.blackhole = enabled;
        }
        self.shared.bump_policy_epoch();
    }

    pub fn heal_all(&self) {
        {
            let mut state = self
                .shared
                .faults
                .write()
                .unwrap_or_else(|poison| poison.into_inner());
            state.blocked_nodes.clear();
            state.blocked_links.clear();
            state.blackhole = false;
        }
        self.shared.bump_policy_epoch();
    }

    pub fn shutdown(&self) {
        let _ = self.shared.shutdown_tx.send(true);
        let handles = self
            .listener_tasks
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        for handle in handles.iter() {
            handle.abort();
        }
    }

    pub async fn stop(self) {
        let _ = self.shared.shutdown_tx.send(true);
        let handles = {
            let mut guard = self
                .listener_tasks
                .lock()
                .unwrap_or_else(|poison| poison.into_inner());
            std::mem::take(&mut *guard)
        };
        for handle in handles {
            let _ = handle.await;
        }
    }
}

impl Drop for ProxyMesh {
    fn drop(&mut self) {
        self.shutdown();
    }
}

async fn run_listener(
    listener: TcpListener,
    node_id: u32,
    upstream_addr: SocketAddr,
    shared: Arc<SharedState>,
) {
    let mut shutdown_rx = shared.shutdown_tx.subscribe();
    let mut conns = tokio::task::JoinSet::new();

    loop {
        tokio::select! {
            _ = shutdown_rx.changed() => {
                break;
            }
            Some(_) = conns.join_next(), if !conns.is_empty() => {}
            accepted = listener.accept() => {
                let Ok((client, peer_addr)) = accepted else {
                    break;
                };
                let _ = client.set_nodelay(true);
                let peer_id = shared.resolve_peer(peer_addr);
                if shared.read_faults().is_connection_blocked(node_id, peer_id) {
                    shared.record_drop();
                    reset_stream(client);
                    continue;
                }
                let conn_shared = Arc::clone(&shared);
                conns.spawn(async move {
                    relay_connection(client, node_id, peer_id, upstream_addr, conn_shared).await;
                });
            }
        }
    }

    conns.abort_all();
    while conns.join_next().await.is_some() {}
}

struct PendingChunk {
    deliver_at: Instant,
    bytes: Vec<u8>,
}

async fn relay_connection(
    mut client: TcpStream,
    node_id: u32,
    peer_id: Option<u32>,
    upstream_addr: SocketAddr,
    shared: Arc<SharedState>,
) {
    let mut shutdown_rx = shared.shutdown_tx.subscribe();
    let mut policy_rx = shared.policy_tx.subscribe();

    let upstream_connect = tokio::select! {
        _ = shutdown_rx.changed() => return,
        _ = policy_rx.changed() => {
            if shared.read_faults().is_connection_blocked(node_id, peer_id) {
                shared.record_drop();
                reset_stream(client);
            }
            return;
        }
        res = TcpStream::connect(upstream_addr) => res,
    };

    let Ok(mut upstream) = upstream_connect else {
        shared.record_drop();
        reset_stream(client);
        return;
    };
    let _ = upstream.set_nodelay(true);

    let mut rng = shared.conn_rng();
    let mut c2u_buf = vec![0u8; READ_BUF_BYTES];
    let mut u2c_buf = vec![0u8; READ_BUF_BYTES];
    let mut c2u_pending: Option<PendingChunk> = None;
    let mut u2c_pending: Option<PendingChunk> = None;
    let mut c2u_eof = false;
    let mut u2c_eof = false;
    let mut c2u_shut = false;
    let mut u2c_shut = false;

    loop {
        if c2u_shut && u2c_shut {
            break;
        }

        // Flush any EOF once its buffered delayed chunk has been sent.
        if c2u_eof && c2u_pending.is_none() && !c2u_shut {
            let _ = upstream.shutdown().await;
            c2u_shut = true;
            continue;
        }
        if u2c_eof && u2c_pending.is_none() && !u2c_shut {
            let _ = client.shutdown().await;
            u2c_shut = true;
            continue;
        }

        let c2u_deadline = c2u_pending.as_ref().map(|p| p.deliver_at);
        let u2c_deadline = u2c_pending.as_ref().map(|p| p.deliver_at);

        tokio::select! {
            _ = shutdown_rx.changed() => {
                break;
            }
            changed = policy_rx.changed() => {
                if changed.is_err() || shared.read_faults().is_connection_blocked(node_id, peer_id) {
                    shared.record_drop();
                    reset_stream(client);
                    reset_stream(upstream);
                    return;
                }
            }
            _ = sleep_opt(c2u_deadline), if c2u_deadline.is_some() => {
                if let Some(chunk) = c2u_pending.take() {
                    if shared.read_faults().is_connection_blocked(node_id, peer_id) {
                        shared.record_drop();
                        reset_stream(client);
                        reset_stream(upstream);
                        return;
                    }
                    if upstream.write_all(&chunk.bytes).await.is_err() {
                        break;
                    }
                }
            }
            _ = sleep_opt(u2c_deadline), if u2c_deadline.is_some() => {
                if let Some(chunk) = u2c_pending.take() {
                    if shared.read_faults().is_connection_blocked(node_id, peer_id) {
                        shared.record_drop();
                        reset_stream(client);
                        reset_stream(upstream);
                        return;
                    }
                    if client.write_all(&chunk.bytes).await.is_err() {
                        break;
                    }
                }
            }
            read_res = client.read(&mut c2u_buf), if !c2u_eof && c2u_pending.is_none() => {
                match read_res {
                    Ok(0) => c2u_eof = true,
                    Ok(n) => {
                        match evaluate_chunk(&shared, node_id, peer_id, &mut rng) {
                            ChunkAction::DropReset => {
                                shared.record_drop();
                                reset_stream(client);
                                reset_stream(upstream);
                                return;
                            }
                            ChunkAction::ForwardNow => {
                                if upstream.write_all(&c2u_buf[..n]).await.is_err() {
                                    break;
                                }
                            }
                            ChunkAction::Delay(delay) => {
                                c2u_pending = Some(PendingChunk {
                                    deliver_at: Instant::now() + delay,
                                    bytes: c2u_buf[..n].to_vec(),
                                });
                            }
                        }
                    }
                    Err(_) => break,
                }
            }
            read_res = upstream.read(&mut u2c_buf), if !u2c_eof && u2c_pending.is_none() => {
                match read_res {
                    Ok(0) => u2c_eof = true,
                    Ok(n) => {
                        match evaluate_chunk(&shared, node_id, peer_id, &mut rng) {
                            ChunkAction::DropReset => {
                                shared.record_drop();
                                reset_stream(client);
                                reset_stream(upstream);
                                return;
                            }
                            ChunkAction::ForwardNow => {
                                if client.write_all(&u2c_buf[..n]).await.is_err() {
                                    break;
                                }
                            }
                            ChunkAction::Delay(delay) => {
                                u2c_pending = Some(PendingChunk {
                                    deliver_at: Instant::now() + delay,
                                    bytes: u2c_buf[..n].to_vec(),
                                });
                            }
                        }
                    }
                    Err(_) => break,
                }
            }
        }
    }
}

enum ChunkAction {
    DropReset,
    ForwardNow,
    Delay(Duration),
}

fn evaluate_chunk(
    shared: &SharedState,
    node_id: u32,
    peer_id: Option<u32>,
    rng: &mut ChaCha8Rng,
) -> ChunkAction {
    let policy = shared.read_faults();
    if policy.is_connection_blocked(node_id, peer_id) {
        return ChunkAction::DropReset;
    }
    let drop_prob = policy.drop_prob.clamp(0.0, 1.0);
    if drop_prob > 0.0 && rng.gen::<f64>() < drop_prob {
        return ChunkAction::DropReset;
    }
    let delay_ms = if policy.max_delay_ms == 0 {
        0
    } else if policy.min_delay_ms >= policy.max_delay_ms {
        policy.min_delay_ms
    } else {
        rng.gen_range(policy.min_delay_ms..=policy.max_delay_ms)
    };
    if delay_ms == 0 {
        ChunkAction::ForwardNow
    } else {
        ChunkAction::Delay(Duration::from_millis(delay_ms))
    }
}

async fn sleep_opt(deadline: Option<Instant>) {
    if let Some(at) = deadline {
        tokio::time::sleep_until(at).await;
    } else {
        std::future::pending::<()>().await;
    }
}

#[allow(deprecated)]
fn reset_stream(stream: TcpStream) {
    // Setting zero linger forces an immediate TCP RST on drop so blocked peers
    // fail promptly instead of waiting on a graceful FIN drain. Tokio deprecated
    // `set_linger` for non-zero timeouts that block on drop; `Duration::ZERO`
    // aborts immediately without blocking, and std's `tcp_linger` is unstable.
    let _ = stream.set_linger(Some(Duration::ZERO));
    drop(stream);
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpSocket;

    async fn spawn_echo_server() -> (SocketAddr, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind echo");
        let addr = listener.local_addr().expect("echo addr");
        let task = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    loop {
                        match sock.read(&mut buf).await {
                            Ok(0) | Err(_) => break,
                            Ok(n) => {
                                if sock.write_all(&buf[..n]).await.is_err() {
                                    break;
                                }
                            }
                        }
                    }
                });
            }
        });
        (addr, task)
    }

    async fn echo_roundtrip(stream: &mut TcpStream, msg: &[u8]) -> std::io::Result<Vec<u8>> {
        stream.write_all(msg).await?;
        let mut buf = vec![0u8; msg.len()];
        stream.read_exact(&mut buf).await?;
        Ok(buf)
    }

    fn node_spec(id: u32, listen_addr: SocketAddr) -> NodeSpec {
        NodeSpec {
            id,
            listen_addr: listen_addr.to_string(),
            proxy_addr: "127.0.0.1:0".to_string(),
            cmd: "true".to_string(),
            args: Vec::new(),
        }
    }

    #[tokio::test]
    async fn isolate_node_breaks_active_and_new_streams_then_heals() {
        let (echo0, srv0) = spawn_echo_server().await;
        let (echo1, srv1) = spawn_echo_server().await;
        let nodes = vec![node_spec(0, echo0), node_spec(1, echo1)];
        let mesh = ProxyMesh::start(&nodes, &ChaosSpec::default(), 42)
            .await
            .expect("start proxy mesh");
        let proxy0 = mesh.local_addrs()[&0];
        let proxy1 = mesh.local_addrs()[&1];

        let mut conn0 = TcpStream::connect(proxy0).await.expect("connect proxy0");
        let mut conn1 = TcpStream::connect(proxy1).await.expect("connect proxy1");
        assert_eq!(
            echo_roundtrip(&mut conn0, b"hello-0").await.unwrap(),
            b"hello-0"
        );
        assert_eq!(
            echo_roundtrip(&mut conn1, b"hello-1").await.unwrap(),
            b"hello-1"
        );

        mesh.isolate_node(0);

        // Existing long-lived connection to node 0 must fail immediately.
        let active_err = tokio::time::timeout(
            Duration::from_secs(1),
            echo_roundtrip(&mut conn0, b"blocked"),
        )
        .await
        .expect("isolated active stream must not hang");
        assert!(active_err.is_err());

        // New connections to node 0 must also fail while node 1 stays healthy.
        let mut new_conn0 = TcpStream::connect(proxy0).await.expect("tcp accept");
        let new_err = tokio::time::timeout(
            Duration::from_secs(1),
            echo_roundtrip(&mut new_conn0, b"blocked-new"),
        )
        .await
        .expect("isolated new stream must not hang");
        assert!(new_err.is_err());
        assert_eq!(
            echo_roundtrip(&mut conn1, b"still-alive").await.unwrap(),
            b"still-alive"
        );
        assert!(mesh.dropped_connections() >= 2);

        mesh.heal_all();
        let mut healed0 = TcpStream::connect(proxy0).await.expect("reconnect proxy0");
        assert_eq!(
            echo_roundtrip(&mut healed0, b"healed-0").await.unwrap(),
            b"healed-0"
        );

        mesh.stop().await;
        srv0.abort();
        srv1.abort();
    }

    #[tokio::test]
    async fn asymmetric_link_and_blackhole_rules_enforce_isolation() {
        let (echo0, srv0) = spawn_echo_server().await;
        let (echo1, srv1) = spawn_echo_server().await;
        let nodes = vec![node_spec(0, echo0), node_spec(1, echo1)];
        let mesh = ProxyMesh::start(&nodes, &ChaosSpec::default(), 7)
            .await
            .expect("start proxy mesh");
        let proxy0 = mesh.local_addrs()[&0];
        let proxy1 = mesh.local_addrs()[&1];

        let sock_from_0 = TcpSocket::new_v4().unwrap();
        sock_from_0.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let src_addr_0 = sock_from_0.local_addr().unwrap();
        mesh.register_peer_addr(src_addr_0, 0);

        mesh.block_link(0, 1);

        // Registered peer 0 -> node 1 is blocked.
        let mut blocked = sock_from_0.connect(proxy1).await.unwrap();
        let res = tokio::time::timeout(
            Duration::from_secs(1),
            echo_roundtrip(&mut blocked, b"0-to-1"),
        )
        .await
        .expect("blocked link must not hang");
        assert!(res.is_err());

        // Reverse direction (unregistered peer -> node 0) continues cleanly.
        let mut reverse = TcpStream::connect(proxy0).await.unwrap();
        assert_eq!(
            echo_roundtrip(&mut reverse, b"1-to-0").await.unwrap(),
            b"1-to-0"
        );

        // Blackhole cuts even healthy links immediately.
        mesh.set_blackhole(true);
        let bh_res = tokio::time::timeout(
            Duration::from_secs(1),
            echo_roundtrip(&mut reverse, b"blackholed"),
        )
        .await
        .expect("blackhole must break active stream");
        assert!(bh_res.is_err());

        mesh.heal_all();
        let mut after = TcpStream::connect(proxy1).await.unwrap();
        assert_eq!(
            echo_roundtrip(&mut after, b"ok-again").await.unwrap(),
            b"ok-again"
        );

        mesh.stop().await;
        srv0.abort();
        srv1.abort();
    }

    #[tokio::test]
    async fn drop_probability_and_artificial_delay_take_effect() {
        let (echo0, srv0) = spawn_echo_server().await;
        let nodes = vec![node_spec(0, echo0)];

        let drop_chaos = ChaosSpec {
            drop_prob: 1.0,
            ..ChaosSpec::default()
        };
        let drop_mesh = ProxyMesh::start(&nodes, &drop_chaos, 99)
            .await
            .expect("start drop mesh");
        let mut dropped_conn = TcpStream::connect(drop_mesh.local_addrs()[&0])
            .await
            .unwrap();
        assert!(
            tokio::time::timeout(
                Duration::from_secs(1),
                echo_roundtrip(&mut dropped_conn, b"drop-me"),
            )
            .await
            .unwrap()
            .is_err()
        );
        drop_mesh.stop().await;

        let delay_chaos = ChaosSpec {
            min_delay_ms: 25,
            max_delay_ms: 35,
            ..ChaosSpec::default()
        };
        let delay_mesh = ProxyMesh::start(&nodes, &delay_chaos, 99)
            .await
            .expect("start delay mesh");
        let mut delayed_conn = TcpStream::connect(delay_mesh.local_addrs()[&0])
            .await
            .unwrap();
        let start = Instant::now();
        assert_eq!(
            echo_roundtrip(&mut delayed_conn, b"slow").await.unwrap(),
            b"slow"
        );
        // Round-trip traverses client->upstream AND upstream->client delays (>= 50 ms nominal).
        assert!(start.elapsed() >= Duration::from_millis(40));

        delay_mesh.stop().await;
        srv0.abort();
    }
}
