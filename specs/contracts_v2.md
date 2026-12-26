# Locked V2 Tool Expansion Contracts (`specs/contracts_v2.md`)

> **Rule:** Never break V1 contracts in `specs/contracts.md`. All V2 additions are strictly additive so `T00`–`T13` tests stay 100% green.

---

## 1. Option 2 — Language-Agnostic NDJSON History Schema (`ops.jsonl`)

Each line of an `.jsonl` file is one JSON object (`HistoryOp`) logged by *any* client in *any* language (Python, Go, Java, TS, Rust):

```json
{"op_id":1,"client_id":10,"key":"lock:orders","invoke_ns":1000,"complete_ns":2500,"op":{"type":"Acquire","owner":"worker-A"},"result":{"type":"Bool","ok":true}}
{"op_id":2,"client_id":11,"key":"lock:orders","invoke_ns":1200,"complete_ns":null,"op":{"type":"Acquire","owner":"worker-B"},"result":null}
```

### Rust Representation (`crates/oracle/src/generic_models.rs`)
```rust
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ModelKind {
    Kv,
    Register,
    Lock,
    Counter,
    Queue,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum GenericOp {
    // KV / Register
    Put { value: String },
    Get,
    Delete,
    Cas { expected: Option<String>, new_value: String },
    // Distributed Lock
    Acquire { owner: String },
    Release { owner: String },
    CurrentOwner,
    // Monotonic / General Counter
    Inc { delta: i64 },
    ReadCounter,
    // FIFO Queue
    Enqueue { item: String },
    Dequeue,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum GenericResult {
    Ok,
    Value { value: Option<String> },
    CasResult { swapped: bool, current: Option<String> },
    Bool { ok: bool },
    Owner { owner: Option<String> },
    Int { value: i64 },
    Item { item: Option<String> },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoryOp {
    pub op_id: u64,
    pub client_id: u64,
    pub key: String,
    pub invoke_ns: u64,
    /// `None` (JSON `null`) = indeterminate / timed-out operation.
    pub complete_ns: Option<u64>,
    pub op: GenericOp,
    pub result: Option<GenericResult>,
}
```

### CLI Contract (`chaos-cli verify`)
```bash
chaos-cli verify <path/to/ops.jsonl> \
  --model <kv|register|lock|counter|queue> \
  [--shrink] \
  [--html report.html] \
  [--json-out shrunk_history.json]
```
- **Exit code `0`:** Linearizable across all keys.
- **Exit code `1`:** Linearizability violation found (prints failing key, shrunk counterexample timeline on stdout, and writes HTML/JSON if requested).
- **Exit code `2`:** Invalid input file or schema parse error.

---

## 2. Option 3 — Generic Localhost Chaos Proxy Config (`chaos.toml`)

```toml
[run]
duration_secs = 15
seed = 42
model = "kv"
shrink = true
html_report = "chaos-report.html"
ops_log = "proxy-ops.jsonl"

[[nodes]]
id = 0
listen_addr = "127.0.0.1:19100"   # real node binds here
proxy_addr  = "127.0.0.1:19000"   # peers/clients connect here through proxy
cmd = "target/release/real-runtime"
args = ["node", "--id", "0", "--listen", "127.0.0.1:19100"]

[chaos]
drop_prob = 0.05
min_delay_ms = 5
max_delay_ms = 40
partition_interval_secs = 4
crash_interval_secs = 6
heal_window_secs = 4

[workload]
cmd = "python3"
args = ["scripts/my_client.py", "--out", "proxy-ops.jsonl"]
```

### Proxy Crate Boundary (`crates/chaos-proxy`)
- `ProxyMesh`: manages TCP listeners (`proxy_addr -> listen_addr`) with runtime-togglable directed link rules (`BTreeSet<(u32, u32)>`), packet/chunk drop probability, artificial delay, and TCP connection resets (`RST` / drop).
- `ProcessNemesis`: spawns `[[nodes]]` child processes, tracks PIDs, executes deterministic `SIGKILL` + restart windows, and guarantees cleanup of ALL child processes via `Drop` + `SIGINT` handler.

---

## 3. Option 4 — Browser WASM Engine Contract (`crates/chaos-wasm`)

Exports via `#[wasm_bindgen]` for `viewer/index.html`:

```rust
#[wasm_bindgen]
pub struct WasmChaosLab { /* owns SimKernel + RaftNodes + WhiteBoxOracle + TraceRecorder */ }

#[wasm_bindgen]
impl WasmChaosLab {
    #[wasm_bindgen(constructor)]
    pub fn new(seed: u64, profile: &str, injected_bug: &str) -> Result<WasmChaosLab, JsValue>;
    pub fn run_duration_ms(&mut self, duration_ms: u64) -> String; // returns TraceFile JSON
    pub fn step_ms(&mut self, delta_ms: u64) -> String;            // advances sim & returns TraceFile JSON
    pub fn isolate_leader(&mut self);
    pub fn kill_node(&mut self, node_id: u32);
    pub fn restart_node(&mut self, node_id: u32);
    pub fn heal_all(&mut self);
    pub fn shrink_and_export(&self, duration_ms: u64) -> String;   // returns shrunk TraceFile JSON
}
```

## 4. Backend versions

[Versioned backend boundaries](backend_versions.md) define additive verdict,
session and evidence contracts. The historical exit meanings above apply
to the legacy CLI. A command adopting the versioned CI verdict documents
its exit changes. The legacy NDJSON records keep pre-swap KV CAS semantics.
Existing proxy config and WASM methods remain available, with versioned
artifacts exposed through separate outputs or entry points.

Additive `WasmChaosLab` exports for `verdict_version: 1` (`Q01`) return
`TraceVerdictExportV1` JSON (`{ "verdict": VerdictV1, "trace": TraceFile | null }`)
while leaving all legacy methods in section 3 unchanged:
- `run_duration_ms_verdict_v1(duration_ms: u64) -> String`
- `run_duration_ms_verdict_v1_with_max_nodes(duration_ms: u64, max_nodes: u32) -> String`
- `step_ms_verdict_v1(delta_ms: u64) -> String`
- `step_ms_verdict_v1_with_max_nodes(delta_ms: u64, max_nodes: u32) -> String`
- `shrink_and_export_verdict_v1(duration_ms: u64) -> String`
- Free export `evaluate_history_verdict_v1(history_json: &str, max_nodes: u32) -> String` (returns `VerdictV1` JSON for a JSON array of V1 `OpRecord`s).
