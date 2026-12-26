//! Queue growth, allocation, RSS, and deterministic memory-accounting measurements and regressions.
//!
//! Keeps all allocation counting, wall-clock timing, and `/proc/self/status` RSS adapters strictly
//! outside deterministic production code (`crates/oracle/src/`).

use oracle::{
    check_generic_linearizability_with_limits, check_linearizability_with_limits, GenericOp,
    GenericResult, GenericLinearizabilityResult, HistoryOp, LinearizabilityOutcome, ModelKind,
    SearchLimits, DEFAULT_MAX_MEMORY_BYTES, DEFAULT_MAX_NODES,
};
use raft_core::{KvCommand, KvResult, OpRecord};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::env;
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::Mutex;

// ---------------------------------------------------------------------------
// Test-only allocation counter (wraps System allocator; zero heap allocations)
// ---------------------------------------------------------------------------

struct CountingAlloc;

thread_local! {
    // `const`-initialized ELF TLS flag so only the single thread inside `measure_allocs`
    // updates counters (zero allocation on first access, immune to sibling/`libtest` threads).
    static IN_MEASURE: Cell<bool> = const { Cell::new(false) };
}

static MEASURING: AtomicBool = AtomicBool::new(false);
static ALLOC_CALLS: AtomicU64 = AtomicU64::new(0);
static REALLOC_CALLS: AtomicU64 = AtomicU64::new(0);
static DEALLOC_CALLS: AtomicU64 = AtomicU64::new(0);
static ALLOC_BYTES: AtomicU64 = AtomicU64::new(0);
static REALLOC_NEW_BYTES: AtomicU64 = AtomicU64::new(0);
static REALLOC_OLD_BYTES: AtomicU64 = AtomicU64::new(0);
static LIVE_BYTES: AtomicI64 = AtomicI64::new(0);
static PEAK_LIVE_BYTES: AtomicI64 = AtomicI64::new(0);
static MEASURE_LOCK: Mutex<()> = Mutex::new(());

#[inline]
fn is_measuring() -> bool {
    MEASURING.load(Ordering::Relaxed) && IN_MEASURE.try_with(Cell::get).unwrap_or(false)
}

#[global_allocator]
static GLOBAL: CountingAlloc = CountingAlloc;

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() && is_measuring() {
            let size = layout.size() as u64;
            ALLOC_CALLS.fetch_add(1, Ordering::Relaxed);
            ALLOC_BYTES.fetch_add(size, Ordering::Relaxed);
            let live = LIVE_BYTES.fetch_add(size as i64, Ordering::Relaxed) + size as i64;
            PEAK_LIVE_BYTES.fetch_max(live, Ordering::Relaxed);
        }
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() && is_measuring() {
            let size = layout.size() as u64;
            ALLOC_CALLS.fetch_add(1, Ordering::Relaxed);
            ALLOC_BYTES.fetch_add(size, Ordering::Relaxed);
            let live = LIVE_BYTES.fetch_add(size as i64, Ordering::Relaxed) + size as i64;
            PEAK_LIVE_BYTES.fetch_max(live, Ordering::Relaxed);
        }
        ptr
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let new_ptr = unsafe { System.realloc(ptr, layout, new_size) };
        if !new_ptr.is_null() && is_measuring() {
            let old = layout.size() as u64;
            let new = new_size as u64;
            REALLOC_CALLS.fetch_add(1, Ordering::Relaxed);
            REALLOC_OLD_BYTES.fetch_add(old, Ordering::Relaxed);
            REALLOC_NEW_BYTES.fetch_add(new, Ordering::Relaxed);
            let delta = new as i64 - old as i64;
            let live = LIVE_BYTES.fetch_add(delta, Ordering::Relaxed) + delta;
            PEAK_LIVE_BYTES.fetch_max(live, Ordering::Relaxed);
        }
        new_ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        if is_measuring() {
            let size = layout.size() as u64;
            DEALLOC_CALLS.fetch_add(1, Ordering::Relaxed);
            LIVE_BYTES.fetch_sub(size as i64, Ordering::Relaxed);
        }
        unsafe { System.dealloc(ptr, layout) };
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct AllocSnapshot {
    alloc_calls: u64,
    realloc_calls: u64,
    dealloc_calls: u64,
    alloc_bytes: u64,
    realloc_new_bytes: u64,
    realloc_old_bytes: u64,
    peak_live_bytes: i64,
    end_live_bytes: i64,
}

impl AllocSnapshot {
    fn total_requested_bytes(self) -> u64 {
        self.alloc_bytes.saturating_add(self.realloc_new_bytes)
    }
}

fn measure_allocs<T, F: FnOnce() -> T>(f: F) -> (T, AllocSnapshot) {
    let _guard = MEASURE_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    ALLOC_CALLS.store(0, Ordering::SeqCst);
    REALLOC_CALLS.store(0, Ordering::SeqCst);
    DEALLOC_CALLS.store(0, Ordering::SeqCst);
    ALLOC_BYTES.store(0, Ordering::SeqCst);
    REALLOC_NEW_BYTES.store(0, Ordering::SeqCst);
    REALLOC_OLD_BYTES.store(0, Ordering::SeqCst);
    LIVE_BYTES.store(0, Ordering::SeqCst);
    PEAK_LIVE_BYTES.store(0, Ordering::SeqCst);
    IN_MEASURE.with(|f| f.set(true));
    MEASURING.store(true, Ordering::SeqCst);
    let out = f();
    MEASURING.store(false, Ordering::SeqCst);
    IN_MEASURE.with(|f| f.set(false));
    let snap = AllocSnapshot {
        alloc_calls: ALLOC_CALLS.load(Ordering::SeqCst),
        realloc_calls: REALLOC_CALLS.load(Ordering::SeqCst),
        dealloc_calls: DEALLOC_CALLS.load(Ordering::SeqCst),
        alloc_bytes: ALLOC_BYTES.load(Ordering::SeqCst),
        realloc_new_bytes: REALLOC_NEW_BYTES.load(Ordering::SeqCst),
        realloc_old_bytes: REALLOC_OLD_BYTES.load(Ordering::SeqCst),
        peak_live_bytes: PEAK_LIVE_BYTES.load(Ordering::SeqCst),
        end_live_bytes: LIVE_BYTES.load(Ordering::SeqCst),
    };
    (out, snap)
}

// Test-only wall-clock timer (never used in deterministic production code).
#[allow(clippy::disallowed_types)]
struct WallTimer(std::time::Instant);

impl WallTimer {
    #[allow(clippy::disallowed_types)]
    fn start() -> Self {
        Self(std::time::Instant::now())
    }

    fn elapsed_us(&self) -> u128 {
        self.0.elapsed().as_micros()
    }
}

#[cfg(target_os = "linux")]
fn read_proc_rss_kib() -> (Option<u64>, Option<u64>) {
    let Ok(status) = std::fs::read_to_string("/proc/self/status") else {
        return (None, None);
    };
    let mut vm_rss = None;
    let mut vm_hwm = None;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            vm_rss = rest.split_whitespace().next().and_then(|v| v.parse().ok());
        } else if let Some(rest) = line.strip_prefix("VmHWM:") {
            vm_hwm = rest.split_whitespace().next().and_then(|v| v.parse().ok());
        }
    }
    (vm_rss, vm_hwm)
}

#[cfg(not(target_os = "linux"))]
fn read_proc_rss_kib() -> (Option<u64>, Option<u64>) {
    (None, None)
}

// ---------------------------------------------------------------------------
// Deterministic workload builders
// ---------------------------------------------------------------------------

fn mk_v2(
    op_id: u64,
    key: &str,
    invoke_ns: u64,
    complete_ns: Option<u64>,
    op: GenericOp,
    result: Option<GenericResult>,
) -> HistoryOp {
    HistoryOp {
        op_id,
        client_id: 1,
        key: key.to_string(),
        invoke_ns,
        complete_ns,
        op,
        result,
    }
}

fn mk_v1(
    op_id: u64,
    key: &str,
    invoke_ns: u64,
    complete_ns: Option<u64>,
    cmd: KvCommand,
    result: Option<KvResult>,
) -> OpRecord {
    OpRecord {
        op_id,
        client_id: 1,
        key: key.to_string(),
        invoke_ns,
        complete_ns,
        cmd,
        result,
    }
}

/// Pure sequential growing FIFO: `depth` enqueues followed by `depth` dequeues (`2 * depth` ops).
fn build_fifo_sequential(depth: usize) -> Vec<HistoryOp> {
    let mut ops = Vec::with_capacity(depth * 2);
    let mut id = 1u64;
    for i in 0..depth {
        let t = (i as u64) * 2;
        ops.push(mk_v2(
            id,
            "q0",
            t,
            Some(t + 1),
            GenericOp::Enqueue {
                item: format!("item-{i:04}"),
            },
            Some(GenericResult::Ok),
        ));
        id += 1;
    }
    for i in 0..depth {
        let t = ((depth + i) as u64) * 2;
        ops.push(mk_v2(
            id,
            "q0",
            t,
            Some(t + 1),
            GenericOp::Dequeue,
            Some(GenericResult::Item {
                item: Some(format!("item-{i:04}")),
            }),
        ));
        id += 1;
    }
    ops
}

/// Growing FIFO with a 2-op overlap at peak `depth` (`2 * depth + 4` ops), forcing Phase 2 frame,
/// `visited`, `model_state_bytes`, and rollback cloning on the full-depth `VecDeque<String>`.
fn build_fifo_peak_overlap(depth: usize) -> Vec<HistoryOp> {
    let mut ops = Vec::with_capacity(depth * 2 + 4);
    let mut id = 1u64;
    for i in 0..depth {
        let t = (i as u64) * 2;
        ops.push(mk_v2(
            id,
            "q0",
            t,
            Some(t + 1),
            GenericOp::Enqueue {
                item: format!("item-{i:04}"),
            },
            Some(GenericResult::Ok),
        ));
        id += 1;
    }
    let base = (depth as u64) * 2;
    // `overlap-a` finishes after `overlap-b`, so Phase 2 tries `overlap-b` first, fails when
    // dequeuing `overlap-a`, restores `parent.state` (depth elements), then tries `overlap-a`.
    ops.push(mk_v2(
        id,
        "q0",
        base,
        Some(base + 4),
        GenericOp::Enqueue {
            item: "overlap-a".to_string(),
        },
        Some(GenericResult::Ok),
    ));
    id += 1;
    ops.push(mk_v2(
        id,
        "q0",
        base + 1,
        Some(base + 3),
        GenericOp::Enqueue {
            item: "overlap-b".to_string(),
        },
        Some(GenericResult::Ok),
    ));
    id += 1;
    let deq_base = base + 10;
    for i in 0..depth {
        let t = deq_base + (i as u64) * 2;
        ops.push(mk_v2(
            id,
            "q0",
            t,
            Some(t + 1),
            GenericOp::Dequeue,
            Some(GenericResult::Item {
                item: Some(format!("item-{i:04}")),
            }),
        ));
        id += 1;
    }
    for (offset, item) in ["overlap-a", "overlap-b"].iter().enumerate() {
        let t = deq_base + ((depth + offset) as u64) * 2;
        ops.push(mk_v2(
            id,
            "q0",
            t,
            Some(t + 1),
            GenericOp::Dequeue,
            Some(GenericResult::Item {
                item: Some((*item).to_string()),
            }),
        ));
        id += 1;
    }
    ops
}

/// Triggers a deep forced prefix inside Phase 2 (`tail` enqueues + `depth` dequeues pushed onto
/// `undo_bits`) before failing at `Dequeue("overlap-a")`, exercising rollback and state growth
/// between branch points.
fn build_fifo_deep_undo(depth: usize, tail: usize) -> Vec<HistoryOp> {
    let mut ops = Vec::with_capacity((depth + tail + 2) * 2);
    let mut id = 1u64;
    let mut t = 0u64;
    for i in 0..depth {
        ops.push(mk_v2(
            id,
            "q0",
            t,
            Some(t + 1),
            GenericOp::Enqueue {
                item: format!("item-{i:04}"),
            },
            Some(GenericResult::Ok),
        ));
        id += 1;
        t += 2;
    }
    ops.push(mk_v2(
        id,
        "q0",
        t,
        Some(t + 4),
        GenericOp::Enqueue {
            item: "overlap-a".to_string(),
        },
        Some(GenericResult::Ok),
    ));
    id += 1;
    ops.push(mk_v2(
        id,
        "q0",
        t + 1,
        Some(t + 3),
        GenericOp::Enqueue {
            item: "overlap-b".to_string(),
        },
        Some(GenericResult::Ok),
    ));
    id += 1;
    t += 10;
    for i in 0..tail {
        ops.push(mk_v2(
            id,
            "q0",
            t,
            Some(t + 1),
            GenericOp::Enqueue {
                item: format!("tail-{i:04}"),
            },
            Some(GenericResult::Ok),
        ));
        id += 1;
        t += 2;
    }
    for i in 0..depth {
        ops.push(mk_v2(
            id,
            "q0",
            t,
            Some(t + 1),
            GenericOp::Dequeue,
            Some(GenericResult::Item {
                item: Some(format!("item-{i:04}")),
            }),
        ));
        id += 1;
        t += 2;
    }
    for item in ["overlap-a", "overlap-b"] {
        ops.push(mk_v2(
            id,
            "q0",
            t,
            Some(t + 1),
            GenericOp::Dequeue,
            Some(GenericResult::Item {
                item: Some(item.to_string()),
            }),
        ));
        id += 1;
        t += 2;
    }
    for i in 0..tail {
        ops.push(mk_v2(
            id,
            "q0",
            t,
            Some(t + 1),
            GenericOp::Dequeue,
            Some(GenericResult::Item {
                item: Some(format!("tail-{i:04}")),
            }),
        ));
        id += 1;
        t += 2;
    }
    ops
}

fn build_seq_reads_v2_kv(count: usize) -> Vec<HistoryOp> {
    (0..count)
        .map(|i| {
            let t = (i as u64) * 2;
            mk_v2(
                i as u64 + 1,
                "k0",
                t,
                Some(t + 1),
                GenericOp::Get,
                Some(GenericResult::Value { value: None }),
            )
        })
        .collect()
}

fn build_seq_reads_v2_queue_empty(count: usize) -> Vec<HistoryOp> {
    (0..count)
        .map(|i| {
            let t = (i as u64) * 2;
            mk_v2(
                i as u64 + 1,
                "q0",
                t,
                Some(t + 1),
                GenericOp::Dequeue,
                Some(GenericResult::Item { item: None }),
            )
        })
        .collect()
}

fn build_seq_reads_v1_kv(count: usize) -> Vec<OpRecord> {
    (0..count)
        .map(|i| {
            let t = (i as u64) * 2;
            mk_v1(
                i as u64 + 1,
                "k0",
                t,
                Some(t + 1),
                KvCommand::Get {
                    key: "k0".to_string(),
                },
                Some(KvResult::Value(None)),
            )
        })
        .collect()
}

fn build_hostile_v2_queue(writers: usize) -> Vec<HistoryOp> {
    let mut ops = Vec::with_capacity(writers + 1);
    let end = (writers as u64).max(100) * 2;
    for i in 0..writers {
        ops.push(mk_v2(
            i as u64 + 1,
            "q0",
            0,
            Some(end),
            GenericOp::Enqueue {
                item: format!("item-{i:04}"),
            },
            Some(GenericResult::Ok),
        ));
    }
    ops.push(mk_v2(
        writers as u64 + 1,
        "q0",
        0,
        Some(end),
        GenericOp::Dequeue,
        Some(GenericResult::Item {
            item: Some("ghost".to_string()),
        }),
    ));
    ops
}

fn build_hostile_v1_kv(writers: usize) -> Vec<OpRecord> {
    let mut ops = Vec::with_capacity(writers + 1);
    let end = (writers as u64).max(100) * 2;
    for i in 0..writers {
        ops.push(mk_v1(
            i as u64 + 1,
            "k0",
            0,
            Some(end),
            KvCommand::Put {
                key: "k0".to_string(),
                value: format!("v{i:04}"),
            },
            Some(KvResult::Ok),
        ));
    }
    ops.push(mk_v1(
        writers as u64 + 1,
        "k0",
        0,
        Some(end),
        KvCommand::Get {
            key: "k0".to_string(),
        },
        Some(KvResult::Value(Some("ghost".to_string()))),
    ));
    ops
}

// ---------------------------------------------------------------------------
// Workload dispatch and exact charged-byte binary search via public SearchLimits
// ---------------------------------------------------------------------------

enum Workload {
    V2 {
        model: ModelKind,
        ops: Vec<HistoryOp>,
    },
    V1 {
        ops: Vec<OpRecord>,
    },
}

#[derive(Debug, Clone)]
enum RunVerdict {
    Valid,
    Violation,
    Inconclusive(String),
    Invalid(String),
}

impl RunVerdict {
    fn is_memory_budget(&self) -> bool {
        matches!(self, RunVerdict::Inconclusive(msg) if msg.contains("search memory budget"))
    }

    fn label(&self) -> String {
        match self {
            RunVerdict::Valid => "Valid".to_string(),
            RunVerdict::Violation => "Violation".to_string(),
            RunVerdict::Inconclusive(msg) => format!("Inconclusive({msg})"),
            RunVerdict::Invalid(msg) => format!("Invalid({msg})"),
        }
    }
}

fn run_workload(workload: &Workload, limits: &SearchLimits) -> RunVerdict {
    match workload {
        Workload::V2 { model, ops } => match check_generic_linearizability_with_limits(ops, *model, limits) {
            GenericLinearizabilityResult::Valid => RunVerdict::Valid,
            GenericLinearizabilityResult::Violation { message, .. } => {
                let _ = message;
                RunVerdict::Violation
            }
            GenericLinearizabilityResult::Inconclusive { message, .. } => {
                RunVerdict::Inconclusive(message)
            }
            GenericLinearizabilityResult::Invalid { message, .. } => RunVerdict::Invalid(message),
        },
        Workload::V1 { ops } => match check_linearizability_with_limits(ops, limits) {
            LinearizabilityOutcome::Valid => RunVerdict::Valid,
            LinearizabilityOutcome::Violation { .. } => RunVerdict::Violation,
            LinearizabilityOutcome::Inconclusive(inc) => RunVerdict::Inconclusive(inc.message),
            LinearizabilityOutcome::Invalid(err) => RunVerdict::Invalid(err.message),
        },
    }
}

/// Finds the smallest `max_memory_bytes` in `[0, base_limits.max_memory_bytes]` that does not hit
/// the deterministic memory budget, using only the public `SearchLimits` API.
fn find_min_passing_memory_budget(workload: &Workload, base_limits: &SearchLimits) -> Option<usize> {
    let probe = |budget: usize| -> bool {
        let limits = SearchLimits {
            max_nodes: base_limits.max_nodes,
            max_memory_bytes: budget,
        };
        !run_workload(workload, &limits).is_memory_budget()
    };
    if probe(0) {
        return Some(0);
    }
    if !probe(base_limits.max_memory_bytes) {
        return None;
    }
    let mut lo = 0usize;
    let mut hi = base_limits.max_memory_bytes;
    while lo + 1 < hi {
        let mid = lo + (hi - lo) / 2;
        if probe(mid) {
            hi = mid;
        } else {
            lo = mid;
        }
    }
    Some(hi)
}

fn build_case(name: &str) -> (Workload, SearchLimits, &'static str) {
    let default = SearchLimits::default();
    let mem0 = SearchLimits {
        max_nodes: DEFAULT_MAX_NODES,
        max_memory_bytes: 0,
    };
    let mem64 = SearchLimits {
        max_nodes: DEFAULT_MAX_NODES,
        max_memory_bytes: 64,
    };
    let mem16k = SearchLimits {
        max_nodes: DEFAULT_MAX_NODES,
        max_memory_bytes: 16 * 1024,
    };
    let mem8m = SearchLimits {
        max_nodes: DEFAULT_MAX_NODES,
        max_memory_bytes: 8 * 1024 * 1024,
    };

    match name {
        "fifo_seq_1000" => (
            Workload::V2 {
                model: ModelKind::Queue,
                ops: build_fifo_sequential(500),
            },
            default,
            "500 Enq + 500 Deq (seq)",
        ),
        "fifo_seq_2000" => (
            Workload::V2 {
                model: ModelKind::Queue,
                ops: build_fifo_sequential(1000),
            },
            default,
            "1000 Enq + 1000 Deq (seq)",
        ),
        "fifo_seq_4000" => (
            Workload::V2 {
                model: ModelKind::Queue,
                ops: build_fifo_sequential(2000),
            },
            default,
            "2000 Enq + 2000 Deq (seq)",
        ),
        "fifo_seq_1000_mem0" => (
            Workload::V2 {
                model: ModelKind::Queue,
                ops: build_fifo_sequential(500),
            },
            mem0,
            "500 Enq + 500 Deq (seq, max_mem=0)",
        ),
        "fifo_peak_overlap_1000" => (
            Workload::V2 {
                model: ModelKind::Queue,
                ops: build_fifo_peak_overlap(500),
            },
            default,
            "500 Enq + 2 overlap + 502 Deq",
        ),
        "fifo_peak_overlap_2000" => (
            Workload::V2 {
                model: ModelKind::Queue,
                ops: build_fifo_peak_overlap(1000),
            },
            default,
            "1000 Enq + 2 overlap + 1002 Deq",
        ),
        "fifo_peak_overlap_4000" => (
            Workload::V2 {
                model: ModelKind::Queue,
                ops: build_fifo_peak_overlap(2000),
            },
            default,
            "2000 Enq + 2 overlap + 2002 Deq",
        ),
        "fifo_peak_overlap_1000_mem0" => (
            Workload::V2 {
                model: ModelKind::Queue,
                ops: build_fifo_peak_overlap(500),
            },
            mem0,
            "500 Enq + 2 overlap + 502 Deq (max_mem=0)",
        ),
        "fifo_peak_overlap_1000_mem64" => (
            Workload::V2 {
                model: ModelKind::Queue,
                ops: build_fifo_peak_overlap(500),
            },
            mem64,
            "500 Enq + 2 overlap + 502 Deq (max_mem=64)",
        ),
        "fifo_deep_undo_500" => (
            Workload::V2 {
                model: ModelKind::Queue,
                ops: build_fifo_deep_undo(500, 500),
            },
            default,
            "500 Enq + 2 overlap + 500 tail Enq + 1002 Deq",
        ),
        "seq_reads_v2_kv_1000" => (
            Workload::V2 {
                model: ModelKind::Kv,
                ops: build_seq_reads_v2_kv(1000),
            },
            default,
            "1000 V2 Kv Get (seq)",
        ),
        "seq_reads_v2_kv_2000" => (
            Workload::V2 {
                model: ModelKind::Kv,
                ops: build_seq_reads_v2_kv(2000),
            },
            default,
            "2000 V2 Kv Get (seq)",
        ),
        "seq_reads_v2_kv_4000" => (
            Workload::V2 {
                model: ModelKind::Kv,
                ops: build_seq_reads_v2_kv(4000),
            },
            default,
            "4000 V2 Kv Get (seq)",
        ),
        "seq_reads_v2_queue_1000" => (
            Workload::V2 {
                model: ModelKind::Queue,
                ops: build_seq_reads_v2_queue_empty(1000),
            },
            default,
            "1000 V2 Queue empty Deq (seq)",
        ),
        "seq_reads_v2_queue_2000" => (
            Workload::V2 {
                model: ModelKind::Queue,
                ops: build_seq_reads_v2_queue_empty(2000),
            },
            default,
            "2000 V2 Queue empty Deq (seq)",
        ),
        "seq_reads_v2_queue_4000" => (
            Workload::V2 {
                model: ModelKind::Queue,
                ops: build_seq_reads_v2_queue_empty(4000),
            },
            default,
            "4000 V2 Queue empty Deq (seq)",
        ),
        "seq_reads_v1_kv_1000" => (
            Workload::V1 {
                ops: build_seq_reads_v1_kv(1000),
            },
            default,
            "1000 V1 Kv Get (seq)",
        ),
        "seq_reads_v1_kv_2000" => (
            Workload::V1 {
                ops: build_seq_reads_v1_kv(2000),
            },
            default,
            "2000 V1 Kv Get (seq)",
        ),
        "seq_reads_v1_kv_4000" => (
            Workload::V1 {
                ops: build_seq_reads_v1_kv(4000),
            },
            default,
            "4000 V1 Kv Get (seq)",
        ),
        "hostile_v2_queue_24" => (
            Workload::V2 {
                model: ModelKind::Queue,
                ops: build_hostile_v2_queue(24),
            },
            default,
            "24 overlap Enq + ghost Deq",
        ),
        "hostile_v2_queue_24_mem0" => (
            Workload::V2 {
                model: ModelKind::Queue,
                ops: build_hostile_v2_queue(24),
            },
            mem0,
            "24 overlap Enq + ghost Deq (max_mem=0)",
        ),
        "hostile_v2_queue_24_mem16k" => (
            Workload::V2 {
                model: ModelKind::Queue,
                ops: build_hostile_v2_queue(24),
            },
            mem16k,
            "24 overlap Enq + ghost Deq (max_mem=16KiB)",
        ),
        "hostile_v2_queue_5000" => (
            Workload::V2 {
                model: ModelKind::Queue,
                ops: build_hostile_v2_queue(5000),
            },
            default,
            "5000 overlap Enq + ghost Deq",
        ),
        "hostile_v2_queue_5000_mem8m" => (
            Workload::V2 {
                model: ModelKind::Queue,
                ops: build_hostile_v2_queue(5000),
            },
            mem8m,
            "5000 overlap Enq + ghost Deq (max_mem=8MiB)",
        ),
        "hostile_v1_kv_24" => (
            Workload::V1 {
                ops: build_hostile_v1_kv(24),
            },
            default,
            "24 overlap Put + ghost Get",
        ),
        "hostile_v1_kv_5000" => (
            Workload::V1 {
                ops: build_hostile_v1_kv(5000),
            },
            default,
            "5000 overlap Put + ghost Get",
        ),
        other => panic!("unknown Q05_CASE={other}"),
    }
}

const BENCH_CASES: &[&str] = &[
    "fifo_seq_1000",
    "fifo_seq_2000",
    "fifo_seq_4000",
    "fifo_seq_1000_mem0",
    "fifo_peak_overlap_1000",
    "fifo_peak_overlap_2000",
    "fifo_peak_overlap_4000",
    "fifo_peak_overlap_1000_mem0",
    "fifo_peak_overlap_1000_mem64",
    "fifo_deep_undo_500",
    "seq_reads_v2_kv_1000",
    "seq_reads_v2_kv_2000",
    "seq_reads_v2_kv_4000",
    "seq_reads_v2_queue_1000",
    "seq_reads_v2_queue_2000",
    "seq_reads_v2_queue_4000",
    "seq_reads_v1_kv_1000",
    "seq_reads_v1_kv_2000",
    "seq_reads_v1_kv_4000",
    "hostile_v2_queue_24",
    "hostile_v2_queue_24_mem0",
    "hostile_v2_queue_24_mem16k",
    "hostile_v2_queue_5000",
    "hostile_v2_queue_5000_mem8m",
    "hostile_v1_kv_24",
    "hostile_v1_kv_5000",
];

// ---------------------------------------------------------------------------
// Subprocess benchmark matrix (run with `--release -- --ignored --nocapture`)
// ---------------------------------------------------------------------------

#[test]
#[ignore = "subprocess release benchmark matrix; run explicitly with --release -- --ignored --nocapture"]
fn measure_single_case_subprocess() {
    let case = env::var("Q05_CASE").expect("Q05_CASE env var required");
    let mode = env::var("Q05_MODE").unwrap_or_else(|_| "perf".to_string());
    let (workload, limits, desc) = build_case(&case);
    let op_count = match &workload {
        Workload::V2 { ops, .. } => ops.len(),
        Workload::V1 { ops } => ops.len(),
    };

    if mode == "perf" {
        let (pre_rss, pre_hwm) = read_proc_rss_kib();
        let timer = WallTimer::start();
        let verdict = run_workload(&workload, &limits);
        let elapsed_us = timer.elapsed_us();
        let (post_rss, post_hwm) = read_proc_rss_kib();
        println!(
            "PERF case={case} ops={op_count} max_nodes={} max_mem={} elapsed_us={elapsed_us} pre_rss_kib={pre_rss:?} pre_hwm_kib={pre_hwm:?} post_rss_kib={post_rss:?} post_hwm_kib={post_hwm:?} verdict={:?} desc={desc:?}",
            limits.max_nodes,
            limits.max_memory_bytes,
            verdict.label()
        );
    } else if mode == "alloc" {
        let (verdict, snap) = measure_allocs(|| run_workload(&workload, &limits));
        // Binary-search exact peak charged bytes only when not already terminated by memory budget.
        let min_passing = if verdict.is_memory_budget() {
            None
        } else {
            find_min_passing_memory_budget(&workload, &limits)
        };
        println!(
            "ALLOC case={case} ops={op_count} max_nodes={} max_mem={} alloc_calls={} realloc_calls={} dealloc_calls={} alloc_bytes={} realloc_new_bytes={} realloc_old_bytes={} total_req_bytes={} peak_live_bytes={} end_live_bytes={} min_passing_charged={min_passing:?} verdict={:?}",
            limits.max_nodes,
            limits.max_memory_bytes,
            snap.alloc_calls,
            snap.realloc_calls,
            snap.dealloc_calls,
            snap.alloc_bytes,
            snap.realloc_new_bytes,
            snap.realloc_old_bytes,
            snap.total_requested_bytes(),
            snap.peak_live_bytes,
            snap.end_live_bytes,
            verdict.label()
        );
    } else {
        panic!("unknown Q05_MODE={mode}");
    }
}

#[test]
#[ignore = "full release matrix spawning isolated subprocesses per case"]
fn run_q05_release_matrix() {
    let exe = env::current_exe().expect("current_exe");
    for case in BENCH_CASES {
        for mode in ["perf", "alloc"] {
            let output = Command::new(&exe)
                .args([
                    "--exact",
                    "measure_single_case_subprocess",
                    "--ignored",
                    "--test-threads=1",
                    "--nocapture",
                ])
                .env("Q05_CASE", case)
                .env("Q05_MODE", mode)
                .output()
                .expect("spawn subprocess");
            assert!(
                output.status.success(),
                "subprocess failed for case={case} mode={mode}: status={} stderr={}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            );
            let stdout = String::from_utf8_lossy(&output.stdout);
            for line in stdout.lines() {
                if let Some(idx) = line.find("PERF ").or_else(|| line.find("ALLOC ")) {
                    println!("{}", &line[idx..]);
                }
            }
        }
    }
}

#[test]
#[ignore = "prints exact type sizes and standalone preparation vs queue-clone allocation breakdowns"]
fn run_q05_phase_breakdown() {
    use std::collections::{BTreeMap, BTreeSet, VecDeque};
    use std::mem::size_of;

    println!(
        "SIZES HistoryOp={} OpRecord={} GenericOp={} GenericResult={} String={} VecU64={} VecDequeString={} BTreeSetEntry={} usize={}",
        size_of::<HistoryOp>(),
        size_of::<OpRecord>(),
        size_of::<GenericOp>(),
        size_of::<GenericResult>(),
        size_of::<String>(),
        size_of::<Vec<u64>>(),
        size_of::<VecDeque<String>>(),
        size_of::<BTreeSet<(Vec<u64>, VecDeque<String>)>>(),
        size_of::<usize>(),
    );

    for depth in [500usize, 1000, 2000] {
        let ops = build_fifo_sequential(depth);
        let (_, prep_snap) = measure_allocs(|| {
            // Mirrors `check_partitions_validated` + `check_key_status_validated` + `referenced_values`
            let mut by_key: BTreeMap<String, Vec<HistoryOp>> = BTreeMap::new();
            for op in &ops {
                by_key.entry(op.key.clone()).or_default().push(op.clone());
            }
            let (_k, raw_ops) = by_key.into_iter().next().expect("one key");
            let mut relevant: Vec<HistoryOp> = raw_ops.to_vec();
            relevant.sort_by_key(|op| {
                (
                    op.complete_ns.is_none(),
                    op.complete_ns.unwrap_or(0),
                    op.invoke_ns,
                    op.op_id,
                )
            });
            let mut ref_items = BTreeSet::new();
            for op in &relevant {
                if op.complete_ns.is_some() {
                    if let Some(GenericResult::Item { item: Some(it) }) = &op.result {
                        ref_items.insert(it.clone());
                    }
                }
            }
            let prepared: Vec<(&HistoryOp, bool)> = relevant
                .iter()
                .map(|op| (op, op.complete_ns.is_some()))
                .collect();
            (prepared.len(), ref_items.len())
        });

        let mut max_q_cap = 0usize;
        let mut total_cloned_items = 0u64;
        let mut total_spare_slots = 0u64;
        let (_, clone_snap) = measure_allocs(|| {
            // Mirrors `apply_model(ModelKind::Queue, ...)` in `generic_models.rs`.
            let mut q: VecDeque<String> = VecDeque::new();
            for op in &ops {
                match &op.op {
                    GenericOp::Enqueue { item } => {
                        total_cloned_items += q.len() as u64;
                        total_spare_slots += (q.capacity().saturating_sub(q.len())) as u64;
                        let mut next = q.clone();
                        next.push_back(item.clone());
                        max_q_cap = max_q_cap.max(next.capacity());
                        q = next;
                    }
                    GenericOp::Dequeue => {
                        total_cloned_items += q.len() as u64;
                        total_spare_slots += (q.capacity().saturating_sub(q.len())) as u64;
                        let mut next = q.clone();
                        let _ = next.pop_front();
                        max_q_cap = max_q_cap.max(next.capacity());
                        q = next;
                    }
                    _ => unreachable!(),
                }
            }
            q.len()
        });

        // Deterministic `model_state_bytes` formula at peak `depth` (9-byte `"item-XXXX"` items).
        let peak_model_state_bytes = 32 + depth * (32 + 9);
        // Actual `VecDeque` buffer bytes at power-of-two `max_q_cap` + `depth` live 9-byte Strings.
        let peak_vecdeque_live_bytes = max_q_cap * size_of::<String>() + depth * 9;
        println!(
            "BREAKDOWN ops={} depth={} prep_alloc_calls={} prep_req_bytes={} prep_peak_live={} clone_alloc_calls={} clone_realloc_calls={} clone_req_bytes={} clone_peak_live={} cloned_items={} spare_slots={} max_q_cap={} peak_model_state_bytes={} peak_vecdeque_live_bytes={}",
            ops.len(),
            depth,
            prep_snap.alloc_calls,
            prep_snap.total_requested_bytes(),
            prep_snap.peak_live_bytes,
            clone_snap.alloc_calls,
            clone_snap.realloc_calls,
            clone_snap.total_requested_bytes(),
            clone_snap.peak_live_bytes,
            total_cloned_items,
            total_spare_slots,
            max_q_cap,
            peak_model_state_bytes,
            peak_vecdeque_live_bytes,
        );
    }

    // Check `undo_bits` retained capacity across Branch 1 (1,001 pushes) and Branch 2 (1,503 pushes)
    // in `fifo_deep_undo_500`.
    for (label, peak_len) in [("branch1", 1001usize), ("branch2", 1503usize)] {
        let mut undo: Vec<usize> = Vec::new();
        for i in 0..peak_len {
            undo.push(i);
        }
        let peak_cap = undo.capacity();
        undo.drain(0..);
        println!(
            "UNDO_CAP branch={label} peak_len={peak_len} peak_cap={peak_cap} retained_cap_after_drain={} retained_bytes_after_drain={} charged_bytes_after_drain=0",
            undo.capacity(),
            undo.capacity() * size_of::<usize>(),
        );
    }
}

// ---------------------------------------------------------------------------
// Always-on regression tests (FIFO ordering, tiny budgets, scaling sanity)
// ---------------------------------------------------------------------------

#[test]
fn fifo_ordering_accepts_exact_order_and_rejects_lifo_and_mutations() {
    let valid = build_fifo_sequential(64);
    assert_eq!(
        check_generic_linearizability_with_limits(&valid, ModelKind::Queue, &SearchLimits::default()),
        GenericLinearizabilityResult::Valid
    );

    // LIFO reversal must be rejected.
    let mut lifo = build_fifo_sequential(8);
    lifo[8].result = Some(GenericResult::Item {
        item: Some("item-0007".to_string()),
    });
    assert!(matches!(
        check_generic_linearizability_with_limits(&lifo, ModelKind::Queue, &SearchLimits::default()),
        GenericLinearizabilityResult::Violation { .. }
    ));

    // Skipping head item must be rejected.
    let mut skipped = build_fifo_sequential(8);
    skipped[8].result = Some(GenericResult::Item {
        item: Some("item-0001".to_string()),
    });
    assert!(matches!(
        check_generic_linearizability_with_limits(
            &skipped,
            ModelKind::Queue,
            &SearchLimits::default()
        ),
        GenericLinearizabilityResult::Violation { .. }
    ));

    // Duplicate dequeue of the same item must be rejected.
    let mut dup = build_fifo_sequential(8);
    dup[9].result = Some(GenericResult::Item {
        item: Some("item-0000".to_string()),
    });
    assert!(matches!(
        check_generic_linearizability_with_limits(&dup, ModelKind::Queue, &SearchLimits::default()),
        GenericLinearizabilityResult::Violation { .. }
    ));

    // Premature empty dequeue while items remain queued must be rejected.
    let mut premature_empty = build_fifo_sequential(8);
    premature_empty[8].result = Some(GenericResult::Item { item: None });
    assert!(matches!(
        check_generic_linearizability_with_limits(
            &premature_empty,
            ModelKind::Queue,
            &SearchLimits::default()
        ),
        GenericLinearizabilityResult::Violation { .. }
    ));

    // Peak-depth overlap and deep-undo FIFO histories both linearize cleanly.
    let overlap = build_fifo_peak_overlap(64);
    assert_eq!(
        check_generic_linearizability_with_limits(
            &overlap,
            ModelKind::Queue,
            &SearchLimits::default()
        ),
        GenericLinearizabilityResult::Valid
    );
    let deep_undo = build_fifo_deep_undo(64, 64);
    assert_eq!(
        check_generic_linearizability_with_limits(
            &deep_undo,
            ModelKind::Queue,
            &SearchLimits::default()
        ),
        GenericLinearizabilityResult::Valid
    );

    // Indeterminate enqueue consumed by a later dequeue is valid; unobserved enqueue is valid.
    let indet_consumed = vec![
        mk_v2(
            1,
            "q0",
            0,
            None,
            GenericOp::Enqueue {
                item: "x".to_string(),
            },
            None,
        ),
        mk_v2(
            2,
            "q0",
            5,
            Some(6),
            GenericOp::Dequeue,
            Some(GenericResult::Item {
                item: Some("x".to_string()),
            }),
        ),
    ];
    assert_eq!(
        check_generic_linearizability_with_limits(
            &indet_consumed,
            ModelKind::Queue,
            &SearchLimits::default()
        ),
        GenericLinearizabilityResult::Valid
    );
    let indet_dropped = vec![
        mk_v2(
            1,
            "q0",
            0,
            None,
            GenericOp::Enqueue {
                item: "ghost-enq".to_string(),
            },
            None,
        ),
        mk_v2(
            2,
            "q0",
            5,
            Some(6),
            GenericOp::Dequeue,
            Some(GenericResult::Item { item: None }),
        ),
    ];
    assert_eq!(
        check_generic_linearizability_with_limits(
            &indet_dropped,
            ModelKind::Queue,
            &SearchLimits::default()
        ),
        GenericLinearizabilityResult::Valid
    );
}

#[test]
fn tiny_budgets_behave_deterministically_and_never_flip_verdicts() {
    let seq = build_fifo_sequential(100);
    let overlap = build_fifo_peak_overlap(100);
    let hostile = build_hostile_v2_queue(24);

    // Phase 1 honors `max_nodes` strictly even on sequential FIFO.
    for max_nodes in [0, 1, 2, 50] {
        let limits = SearchLimits {
            max_nodes,
            max_memory_bytes: DEFAULT_MAX_MEMORY_BYTES,
        };
        assert!(matches!(
            check_generic_linearizability_with_limits(&seq, ModelKind::Queue, &limits),
            GenericLinearizabilityResult::Inconclusive { .. }
        ));
    }

    // Current Phase 1 design does not charge `max_memory_bytes`, so sequential FIFO completes even
    // at `max_memory_bytes = 0` (documented as uncharged Phase 1 state growth in queue_memory.md).
    let mem0 = SearchLimits {
        max_nodes: DEFAULT_MAX_NODES,
        max_memory_bytes: 0,
    };
    assert_eq!(
        check_generic_linearizability_with_limits(&seq, ModelKind::Queue, &mem0),
        GenericLinearizabilityResult::Valid
    );

    // Overlapping FIFO and hostile Queue workloads immediately hit memory budget at tiny caps.
    for budget in [0usize, 64, 256, 1024] {
        let limits = SearchLimits {
            max_nodes: DEFAULT_MAX_NODES,
            max_memory_bytes: budget,
        };
        let overlap_res =
            check_generic_linearizability_with_limits(&overlap, ModelKind::Queue, &limits);
        assert!(
            matches!(&overlap_res, GenericLinearizabilityResult::Inconclusive { message, .. } if message.contains("search memory budget")),
            "expected memory budget inconclusive for overlap at budget={budget}, got {overlap_res:?}"
        );
        let hostile_res =
            check_generic_linearizability_with_limits(&hostile, ModelKind::Queue, &limits);
        assert!(
            matches!(&hostile_res, GenericLinearizabilityResult::Inconclusive { message, .. } if message.contains("search memory budget")),
            "expected memory budget inconclusive for hostile at budget={budget}, got {hostile_res:?}"
        );
    }

    // Exact charged-byte threshold matches cleanly: `min_passing` succeeds, `min_passing - 1` fails.
    let overlap_wl = Workload::V2 {
        model: ModelKind::Queue,
        ops: overlap,
    };
    let min_passing = find_min_passing_memory_budget(&overlap_wl, &SearchLimits::default())
        .expect("overlap fits in default 64 MiB budget");
    assert!(min_passing > 0);
    let below = SearchLimits {
        max_nodes: DEFAULT_MAX_NODES,
        max_memory_bytes: min_passing - 1,
    };
    assert!(run_workload(&overlap_wl, &below).is_memory_budget());
    let at_threshold = SearchLimits {
        max_nodes: DEFAULT_MAX_NODES,
        max_memory_bytes: min_passing,
    };
    assert!(matches!(
        run_workload(&overlap_wl, &at_threshold),
        RunVerdict::Valid
    ));
}

#[test]
fn charged_bytes_scale_with_queue_depth_and_allocations_are_measurable() {
    let shallow = Workload::V2 {
        model: ModelKind::Queue,
        ops: build_fifo_peak_overlap(50),
    };
    let deeper = Workload::V2 {
        model: ModelKind::Queue,
        ops: build_fifo_peak_overlap(150),
    };
    let default = SearchLimits::default();
    let shallow_charged =
        find_min_passing_memory_budget(&shallow, &default).expect("shallow fits in default budget");
    let deeper_charged =
        find_min_passing_memory_budget(&deeper, &default).expect("deeper fits in default budget");
    assert!(
        deeper_charged > shallow_charged,
        "expected deeper queue ({deeper_charged}) to charge more bytes than shallow ({shallow_charged})"
    );

    let (res_s, snap_s) = measure_allocs(|| run_workload(&shallow, &default));
    let (res_d, snap_d) = measure_allocs(|| run_workload(&deeper, &default));
    assert!(matches!(res_s, RunVerdict::Valid));
    assert!(matches!(res_d, RunVerdict::Valid));
    assert!(snap_d.total_requested_bytes() > snap_s.total_requested_bytes());
    assert_eq!(snap_s.end_live_bytes, 0);
    assert_eq!(snap_d.end_live_bytes, 0);
}
