//! Language-agnostic sequential reference models, NDJSON history parser, and per-key
//! Wing & Gong linearizability verifier (`specs/contracts_v2.md` Section 1).
//!
//! Uses strictly deterministic `BTreeMap`/`BTreeSet` containers (`ADR-001`) and handles
//! indeterminate (`complete_ns: None`, `result: None`) mutating operations per `GOTCHA-002`.
//!
//! Note on `Kv` / `CasResult::current`: matches `examples/sample_valid_kv.jsonl` and standard
//! `compareAndExchange` semantics by returning the **pre-swap** state on `swapped: true`
//! (contrasting with V1 `raft-core`/`SingleKeyModel`, which remains unchanged per `ADR-013`).

use crate::linearizability::{
    CheckCoverage, KeyCheckSummary, LinearizabilityConfig, PartitionCheckOutcome, SearchLimits,
    DEFAULT_MAX_MEMORY_BYTES,
};
use crate::search::{format_budget_message, run_search, PreparedOp, SearchModel, SearchOutcome};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

/// Supported sequential reference models for generic NDJSON histories.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ModelKind {
    Kv,
    Register,
    Lock,
    Counter,
    Queue,
}

impl ModelKind {
    /// Returns the kebab-case CLI name matching `specs/contracts_v2.md`.
    pub fn as_str(self) -> &'static str {
        match self {
            ModelKind::Kv => "kv",
            ModelKind::Register => "register",
            ModelKind::Lock => "lock",
            ModelKind::Counter => "counter",
            ModelKind::Queue => "queue",
        }
    }

    /// Parses a kebab-case model name from CLI flags or config files.
    pub fn from_cli_name(name: &str) -> Result<Self, String> {
        match name {
            "kv" => Ok(ModelKind::Kv),
            "register" => Ok(ModelKind::Register),
            "lock" => Ok(ModelKind::Lock),
            "counter" => Ok(ModelKind::Counter),
            "queue" => Ok(ModelKind::Queue),
            other => Err(format!(
                "Unknown model '{other}' (expected one of: kv, register, lock, counter, queue)"
            )),
        }
    }
}

/// Language-agnostic operation variants (`specs/contracts_v2.md` Section 1).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum GenericOp {
    // KV / Register
    Put {
        value: String,
    },
    Get,
    Delete,
    Cas {
        expected: Option<String>,
        new_value: String,
    },
    // Distributed Lock
    Acquire {
        owner: String,
    },
    Release {
        owner: String,
    },
    CurrentOwner,
    // Monotonic / General Counter
    Inc {
        delta: i64,
    },
    ReadCounter,
    // FIFO Queue
    Enqueue {
        item: String,
    },
    Dequeue,
}

/// Language-agnostic operation outcomes (`specs/contracts_v2.md` Section 1).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum GenericResult {
    Ok,
    Value {
        value: Option<String>,
    },
    CasResult {
        swapped: bool,
        current: Option<String>,
    },
    Bool {
        ok: bool,
    },
    Owner {
        owner: Option<String>,
    },
    Int {
        value: i64,
    },
    Item {
        item: Option<String>,
    },
}

/// One invocation/completion record from an `.jsonl` history file.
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

/// Malformed generic history record rejected before linearizability search.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InvalidGenericHistory {
    pub key: String,
    pub op_id: Option<u64>,
    pub line: Option<usize>,
    pub message: String,
}

/// Result of verifying a generic NDJSON history against a [`ModelKind`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum GenericLinearizabilityResult {
    Valid,
    Violation {
        key: String,
        message: String,
        involved_ops: Vec<HistoryOp>,
        coverage: CheckCoverage,
        inconclusive_keys: Vec<String>,
        checks: Vec<KeyCheckSummary>,
    },
    Invalid {
        key: String,
        op_id: Option<u64>,
        line: Option<usize>,
        message: String,
    },
    Inconclusive {
        key: String,
        message: String,
        coverage: CheckCoverage,
        inconclusive_keys: Vec<String>,
        checks: Vec<KeyCheckSummary>,
    },
}

impl GenericLinearizabilityResult {
    /// Returns the aggregate coverage across all key partitions.
    pub fn coverage(&self) -> CheckCoverage {
        match self {
            Self::Valid => CheckCoverage::Complete,
            Self::Violation { coverage, .. } | Self::Inconclusive { coverage, .. } => *coverage,
            Self::Invalid { .. } => CheckCoverage::Unknown,
        }
    }

    /// Returns per-key check summaries recorded when search ran and did not return `Valid`.
    pub fn checks(&self) -> &[KeyCheckSummary] {
        match self {
            Self::Violation { checks, .. } | Self::Inconclusive { checks, .. } => checks,
            Self::Valid | Self::Invalid { .. } => &[],
        }
    }
}

/// Error returned when parsing and admitting a generic NDJSON history snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GenericHistoryError {
    Parse(String),
    Invalid(InvalidGenericHistory),
}

/// An immutable, admission-checked generic history snapshot for a single [`ModelKind`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedGenericHistory {
    model: ModelKind,
    ops: Vec<HistoryOp>,
    completed_ops: usize,
    key_count: usize,
}

impl ValidatedGenericHistory {
    /// Parses NDJSON lines once and validates the full history against `model`.
    pub fn from_jsonl(input: &str, model: ModelKind) -> Result<Self, GenericHistoryError> {
        let indexed = parse_jsonl_history_with_lines(input).map_err(GenericHistoryError::Parse)?;
        Self::from_indexed_ops(indexed, model).map_err(GenericHistoryError::Invalid)
    }

    /// Validates `(1-based line, op)` pairs once against `model`, preserving line numbers on error.
    pub fn from_indexed_ops(
        indexed_ops: Vec<(usize, HistoryOp)>,
        model: ModelKind,
    ) -> Result<Self, InvalidGenericHistory> {
        let summary = validate_generic_history_iter(
            indexed_ops.iter().map(|(line, op)| (Some(*line), op)),
            model,
        )?;
        let ops = indexed_ops.into_iter().map(|(_, op)| op).collect();
        Ok(Self {
            model,
            ops,
            completed_ops: summary.completed_ops,
            key_count: summary.key_count,
        })
    }

    /// Validates raw operations once against `model` and wraps them in an immutable snapshot.
    pub fn from_ops(ops: Vec<HistoryOp>, model: ModelKind) -> Result<Self, InvalidGenericHistory> {
        let summary = validate_generic_history_iter(ops.iter().map(|op| (None, op)), model)?;
        Ok(Self {
            model,
            ops,
            completed_ops: summary.completed_ops,
            key_count: summary.key_count,
        })
    }

    /// Returns the model this snapshot was validated against.
    pub fn model(&self) -> ModelKind {
        self.model
    }

    /// Returns the immutable slice of admitted operations.
    pub fn ops(&self) -> &[HistoryOp] {
        &self.ops
    }

    /// Returns the total number of admitted operations.
    pub fn len(&self) -> usize {
        self.ops.len()
    }

    /// Returns `true` when the snapshot contains zero operations.
    pub fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }

    /// Returns the number of completed operations (`complete_ns.is_some() && result.is_some()`).
    pub fn completed_ops(&self) -> usize {
        self.completed_ops
    }

    /// Returns the number of distinct keys present in the snapshot.
    pub fn key_count(&self) -> usize {
        self.key_count
    }
}

struct AdmissionSummary {
    completed_ops: usize,
    key_count: usize,
}

#[cfg(test)]
thread_local! {
    static TEST_PARSE_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_ADMISSION_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static TEST_VALIDATE_OP_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Validates every `(1-based line, op)` pair in `history` against `model` before any per-key
/// search begins, preserving source line numbers on failure.
pub fn validate_generic_history_with_lines(
    history: &[(usize, HistoryOp)],
    model: ModelKind,
) -> Result<(), InvalidGenericHistory> {
    validate_generic_history_iter(history.iter().map(|(line, op)| (Some(*line), op)), model)
        .map(|_| ())
}

/// Validates every operation in `history` against `model` before any per-key search begins.
///
/// An empty slice is accepted as vacuously valid at the library boundary so session wrappers
/// (e.g. `proxy-test`) can apply their own empty-session lifecycle rules; `chaos-cli verify`
/// rejects empty files explicitly.
pub fn validate_generic_history(
    history: &[HistoryOp],
    model: ModelKind,
) -> Result<(), InvalidGenericHistory> {
    validate_generic_history_iter(history.iter().map(|op| (None, op)), model).map(|_| ())
}

fn validate_generic_history_iter<'a>(
    history: impl IntoIterator<Item = (Option<usize>, &'a HistoryOp)>,
    model: ModelKind,
) -> Result<AdmissionSummary, InvalidGenericHistory> {
    #[cfg(test)]
    TEST_ADMISSION_CALLS.with(|c| c.set(c.get() + 1));
    let mut seen_op_ids: BTreeMap<u64, Option<usize>> = BTreeMap::new();
    let mut keys: BTreeSet<&'a str> = BTreeSet::new();
    let mut completed_ops = 0usize;
    for (line, op) in history {
        validate_op(op, model, line)?;
        if let Some(prev_line) = seen_op_ids.insert(op.op_id, line) {
            let prev_desc = match prev_line {
                Some(ln) => format!(" (already seen at line {ln})"),
                None => String::new(),
            };
            return Err(InvalidGenericHistory {
                key: op.key.clone(),
                op_id: Some(op.op_id),
                line,
                message: format!(
                    "Key '{}': duplicate op_id {} ({}){prev_desc}",
                    op.key,
                    op.op_id,
                    format_history_op(op)
                ),
            });
        }
        if op.complete_ns.is_some() && op.result.is_some() {
            completed_ops += 1;
        }
        keys.insert(op.key.as_str());
    }
    Ok(AdmissionSummary {
        completed_ops,
        key_count: keys.len(),
    })
}

fn validate_op(
    op: &HistoryOp,
    model: ModelKind,
    line: Option<usize>,
) -> Result<(), InvalidGenericHistory> {
    #[cfg(test)]
    TEST_VALIDATE_OP_CALLS.with(|c| c.set(c.get() + 1));
    if !is_op_supported(model, &op.op) {
        return Err(InvalidGenericHistory {
            key: op.key.clone(),
            op_id: Some(op.op_id),
            line,
            message: format!(
                "Key '{}': operation {} is not supported by model '{}'",
                op.key,
                format_history_op(op),
                model.as_str()
            ),
        });
    }
    if let Some(end) = op.complete_ns {
        if end < op.invoke_ns {
            return Err(InvalidGenericHistory {
                key: op.key.clone(),
                op_id: Some(op.op_id),
                line,
                message: format!(
                    "Key '{}': operation {} has complete_ns < invoke_ns",
                    op.key,
                    format_history_op(op)
                ),
            });
        }
    }
    match (op.complete_ns, &op.result) {
        (Some(_), Some(res)) => {
            if !is_result_valid_for_op(model, &op.op, res) {
                return Err(InvalidGenericHistory {
                    key: op.key.clone(),
                    op_id: Some(op.op_id),
                    line,
                    message: format!(
                        "Key '{}': operation {} has mismatched result variant for model '{}'",
                        op.key,
                        format_history_op(op),
                        model.as_str()
                    ),
                });
            }
        }
        (Some(_), None) => {
            return Err(InvalidGenericHistory {
                key: op.key.clone(),
                op_id: Some(op.op_id),
                line,
                message: format!(
                    "Key '{}': completed op {} has missing result",
                    op.key,
                    format_history_op(op)
                ),
            });
        }
        (None, Some(_)) => {
            return Err(InvalidGenericHistory {
                key: op.key.clone(),
                op_id: Some(op.op_id),
                line,
                message: format!(
                    "Key '{}': indeterminate op {} has complete_ns=None with present result",
                    op.key,
                    format_history_op(op)
                ),
            });
        }
        (None, None) => {}
    }
    Ok(())
}

/// Parses an NDJSON history string into `(1-based line number, HistoryOp)` pairs, skipping blank
/// lines and reporting 1-based line numbers on JSON parse errors.
pub fn parse_jsonl_history_with_lines(input: &str) -> Result<Vec<(usize, HistoryOp)>, String> {
    #[cfg(test)]
    TEST_PARSE_CALLS.with(|c| c.set(c.get() + 1));
    let mut ops = Vec::new();
    for (idx, line) in input.lines().enumerate() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let op: HistoryOp = serde_json::from_str(trimmed)
            .map_err(|err| format!("Line {}: failed to parse HistoryOp JSON: {err}", idx + 1))?;
        ops.push((idx + 1, op));
    }
    Ok(ops)
}

/// Parses an NDJSON history string, skipping blank lines and reporting 1-based line numbers on error.
pub fn parse_jsonl_history(input: &str) -> Result<Vec<HistoryOp>, String> {
    parse_jsonl_history_with_lines(input).map(|pairs| pairs.into_iter().map(|(_, op)| op).collect())
}

/// Verifies `history` against `model` using [`LinearizabilityConfig::default`].
pub fn check_generic_linearizability(
    history: &[HistoryOp],
    model: ModelKind,
) -> GenericLinearizabilityResult {
    check_generic_linearizability_with_limits(history, model, &SearchLimits::default())
}

/// Validates the entire `history`, then partitions by `key` via `BTreeMap` and checks every key
/// independently without discarding a proven witness when another partition is inconclusive.
pub fn check_generic_linearizability_with_config(
    history: &[HistoryOp],
    model: ModelKind,
    config: &LinearizabilityConfig,
) -> GenericLinearizabilityResult {
    check_generic_linearizability_with_limits(history, model, &SearchLimits::from_config(config))
}

/// Checks an already-validated [`ValidatedGenericHistory`] using [`LinearizabilityConfig::default`].
pub fn check_validated_generic_history(
    history: &ValidatedGenericHistory,
) -> GenericLinearizabilityResult {
    check_validated_generic_history_with_limits(history, &SearchLimits::default())
}

/// Checks an already-validated [`ValidatedGenericHistory`] without repeating admission checks.
pub fn check_validated_generic_history_with_config(
    history: &ValidatedGenericHistory,
    config: &LinearizabilityConfig,
) -> GenericLinearizabilityResult {
    check_validated_generic_history_with_limits(history, &SearchLimits::from_config(config))
}

/// Checks an already-validated [`ValidatedGenericHistory`] with explicit search limits and
/// without repeating admission checks.
pub fn check_validated_generic_history_with_limits(
    history: &ValidatedGenericHistory,
    limits: &SearchLimits,
) -> GenericLinearizabilityResult {
    check_partitions_validated(&history.ops, history.model, limits)
}

/// Validates the entire `history`, then checks every key partition independently via iterative
/// Wing & Gong search with explicit deterministic state and memory limits.
pub fn check_generic_linearizability_with_limits(
    history: &[HistoryOp],
    model: ModelKind,
    limits: &SearchLimits,
) -> GenericLinearizabilityResult {
    if let Err(err) = validate_generic_history(history, model) {
        return GenericLinearizabilityResult::Invalid {
            key: err.key,
            op_id: err.op_id,
            line: err.line,
            message: err.message,
        };
    }

    check_partitions_validated(history, model, limits)
}

fn check_partitions_validated(
    history: &[HistoryOp],
    model: ModelKind,
    limits: &SearchLimits,
) -> GenericLinearizabilityResult {
    let mut by_key: BTreeMap<String, Vec<HistoryOp>> = BTreeMap::new();
    for op in history {
        by_key.entry(op.key.clone()).or_default().push(op.clone());
    }

    let mut checks = Vec::with_capacity(by_key.len());
    let mut inconclusive_keys = Vec::new();
    let mut has_conclusive = false;
    let mut first_violation: Option<(String, String, Vec<HistoryOp>)> = None;
    let mut first_inconclusive: Option<(String, String)> = None;

    for (key, ops) in by_key {
        match check_key_status_validated(&key, &ops, model, limits) {
            KeyCheckStatus::Valid => {
                has_conclusive = true;
                checks.push(KeyCheckSummary {
                    key,
                    outcome: PartitionCheckOutcome::Verified,
                    coverage: CheckCoverage::Complete,
                });
            }
            KeyCheckStatus::Malformed(err) => {
                return GenericLinearizabilityResult::Invalid {
                    key: err.key,
                    op_id: err.op_id,
                    line: err.line,
                    message: err.message,
                };
            }
            KeyCheckStatus::NotLinearizable(message) => {
                has_conclusive = true;
                checks.push(KeyCheckSummary {
                    key: key.clone(),
                    outcome: PartitionCheckOutcome::Violation {
                        message: message.clone(),
                    },
                    coverage: CheckCoverage::Complete,
                });
                if first_violation.is_none() {
                    first_violation = Some((key, message, ops));
                }
            }
            KeyCheckStatus::BudgetExceeded(message) => {
                checks.push(KeyCheckSummary {
                    key: key.clone(),
                    outcome: PartitionCheckOutcome::Inconclusive {
                        message: message.clone(),
                    },
                    coverage: CheckCoverage::Unknown,
                });
                inconclusive_keys.push(key.clone());
                if first_inconclusive.is_none() {
                    first_inconclusive = Some((key, message));
                }
            }
        }
    }

    let coverage = if inconclusive_keys.is_empty() {
        CheckCoverage::Complete
    } else if has_conclusive {
        CheckCoverage::Partial
    } else {
        CheckCoverage::Unknown
    };

    if let Some((key, message, involved_ops)) = first_violation {
        return GenericLinearizabilityResult::Violation {
            key,
            message,
            involved_ops,
            coverage,
            inconclusive_keys,
            checks,
        };
    }

    if let Some((key, message)) = first_inconclusive {
        return GenericLinearizabilityResult::Inconclusive {
            key,
            message,
            coverage,
            inconclusive_keys,
            checks,
        };
    }

    GenericLinearizabilityResult::Valid
}

/// Formats a single [`HistoryOp`] concisely for violation diagnostics and timelines.
pub fn format_history_op(op: &HistoryOp) -> String {
    let op_str = match &op.op {
        GenericOp::Put { value } => format!("Put({value})"),
        GenericOp::Get => "Get".to_string(),
        GenericOp::Delete => "Delete".to_string(),
        GenericOp::Cas {
            expected,
            new_value,
        } => {
            let exp = expected.as_deref().unwrap_or("None");
            format!("Cas({exp}->{new_value})")
        }
        GenericOp::Acquire { owner } => format!("Acquire({owner})"),
        GenericOp::Release { owner } => format!("Release({owner})"),
        GenericOp::CurrentOwner => "CurrentOwner".to_string(),
        GenericOp::Inc { delta } => format!("Inc({delta:+})"),
        GenericOp::ReadCounter => "ReadCounter".to_string(),
        GenericOp::Enqueue { item } => format!("Enqueue({item})"),
        GenericOp::Dequeue => "Dequeue".to_string(),
    };
    let end = match op.complete_ns {
        Some(t) => t.to_string(),
        None => "?".to_string(),
    };
    let res_str = match &op.result {
        Some(GenericResult::Ok) => "Ok".to_string(),
        Some(GenericResult::Value { value }) => format!("Value({value:?})"),
        Some(GenericResult::CasResult { swapped, current }) => {
            format!("CasResult(swapped={swapped}, current={current:?})")
        }
        Some(GenericResult::Bool { ok }) => format!("Bool({ok})"),
        Some(GenericResult::Owner { owner }) => format!("Owner({owner:?})"),
        Some(GenericResult::Int { value }) => format!("Int({value})"),
        Some(GenericResult::Item { item }) => format!("Item({item:?})"),
        None => "Indeterminate".to_string(),
    };
    format!(
        "op={} c={} [{}..={}] {} => {}",
        op.op_id, op.client_id, op.invoke_ns, end, op_str, res_str
    )
}

pub(crate) enum KeyCheckStatus {
    Valid,
    Malformed(InvalidGenericHistory),
    NotLinearizable(String),
    BudgetExceeded(String),
}

impl KeyCheckStatus {
    pub(crate) fn is_linearizability_violation(&self) -> bool {
        matches!(self, KeyCheckStatus::NotLinearizable(_))
    }

    pub(crate) fn violation_message(&self) -> Option<&str> {
        match self {
            KeyCheckStatus::NotLinearizable(msg) => Some(msg.as_str()),
            KeyCheckStatus::Valid
            | KeyCheckStatus::Malformed(_)
            | KeyCheckStatus::BudgetExceeded(_) => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum ModelState {
    OptString(Option<String>),
    Counter(i64),
    Queue(VecDeque<String>),
}

impl ModelState {
    fn initial(model: ModelKind) -> Self {
        match model {
            ModelKind::Kv | ModelKind::Register | ModelKind::Lock => ModelState::OptString(None),
            ModelKind::Counter => ModelState::Counter(0),
            ModelKind::Queue => ModelState::Queue(VecDeque::new()),
        }
    }
}

/// Applies `op` to `state` under `model`, returning `Some((next_state, result))` if valid.
///
/// Returns `None` when `op` is unsupported by `model` or overflows `i64` in [`ModelKind::Counter`].
fn apply_model(
    model: ModelKind,
    state: &ModelState,
    op: &GenericOp,
) -> Option<(ModelState, GenericResult)> {
    match (model, state, op) {
        (ModelKind::Kv, ModelState::OptString(_), GenericOp::Put { value }) => {
            Some((ModelState::OptString(Some(value.clone())), GenericResult::Ok))
        }
        (ModelKind::Kv, ModelState::OptString(cur), GenericOp::Get) => Some((
            ModelState::OptString(cur.clone()),
            GenericResult::Value { value: cur.clone() },
        )),
        (ModelKind::Kv, ModelState::OptString(_), GenericOp::Delete) => {
            Some((ModelState::OptString(None), GenericResult::Ok))
        }
        (
            ModelKind::Kv,
            ModelState::OptString(cur),
            GenericOp::Cas {
                expected,
                new_value,
            },
        ) => {
            // Standard pre-swap `compareAndExchange`: `current` reports the state observed before swap.
            if cur == expected {
                Some((
                    ModelState::OptString(Some(new_value.clone())),
                    GenericResult::CasResult {
                        swapped: true,
                        current: cur.clone(),
                    },
                ))
            } else {
                Some((
                    ModelState::OptString(cur.clone()),
                    GenericResult::CasResult {
                        swapped: false,
                        current: cur.clone(),
                    },
                ))
            }
        }
        (ModelKind::Register, ModelState::OptString(_), GenericOp::Put { value }) => {
            Some((ModelState::OptString(Some(value.clone())), GenericResult::Ok))
        }
        (ModelKind::Register, ModelState::OptString(cur), GenericOp::Get) => Some((
            ModelState::OptString(cur.clone()),
            GenericResult::Value { value: cur.clone() },
        )),
        (ModelKind::Lock, ModelState::OptString(cur), GenericOp::Acquire { owner }) => {
            // Re-entrant lock: succeeds when unlocked or already held by the same owner.
            if cur.is_none() || cur.as_deref() == Some(owner.as_str()) {
                Some((
                    ModelState::OptString(Some(owner.clone())),
                    GenericResult::Bool { ok: true },
                ))
            } else {
                Some((
                    ModelState::OptString(cur.clone()),
                    GenericResult::Bool { ok: false },
                ))
            }
        }
        (ModelKind::Lock, ModelState::OptString(cur), GenericOp::Release { owner }) => {
            if cur.as_deref() == Some(owner.as_str()) {
                Some((
                    ModelState::OptString(None),
                    GenericResult::Bool { ok: true },
                ))
            } else {
                Some((
                    ModelState::OptString(cur.clone()),
                    GenericResult::Bool { ok: false },
                ))
            }
        }
        (ModelKind::Lock, ModelState::OptString(cur), GenericOp::CurrentOwner) => Some((
            ModelState::OptString(cur.clone()),
            GenericResult::Owner { owner: cur.clone() },
        )),
        (ModelKind::Counter, ModelState::Counter(cur), GenericOp::Inc { delta }) => {
            let next = cur.checked_add(*delta)?;
            Some((ModelState::Counter(next), GenericResult::Int { value: next }))
        }
        (ModelKind::Counter, ModelState::Counter(cur), GenericOp::ReadCounter) => {
            Some((ModelState::Counter(*cur), GenericResult::Int { value: *cur }))
        }
        (ModelKind::Queue, ModelState::Queue(q), GenericOp::Enqueue { item }) => {
            let mut next = q.clone();
            next.push_back(item.clone());
            Some((ModelState::Queue(next), GenericResult::Ok))
        }
        (ModelKind::Queue, ModelState::Queue(q), GenericOp::Dequeue) => {
            let mut next = q.clone();
            let item = next.pop_front();
            Some((ModelState::Queue(next), GenericResult::Item { item }))
        }
        _ => None,
    }
}

fn is_op_supported(model: ModelKind, op: &GenericOp) -> bool {
    matches!(
        (model, op),
        (
            ModelKind::Kv,
            GenericOp::Put { .. } | GenericOp::Get | GenericOp::Delete | GenericOp::Cas { .. }
        ) | (ModelKind::Register, GenericOp::Put { .. } | GenericOp::Get)
            | (
                ModelKind::Lock,
                GenericOp::Acquire { .. } | GenericOp::Release { .. } | GenericOp::CurrentOwner
            )
            | (
                ModelKind::Counter,
                GenericOp::Inc { .. } | GenericOp::ReadCounter
            )
            | (
                ModelKind::Queue,
                GenericOp::Enqueue { .. } | GenericOp::Dequeue
            )
    )
}

fn is_result_valid_for_op(model: ModelKind, op: &GenericOp, result: &GenericResult) -> bool {
    matches!(
        (model, op, result),
        (ModelKind::Kv, GenericOp::Put { .. }, GenericResult::Ok)
            | (ModelKind::Kv, GenericOp::Get, GenericResult::Value { .. })
            | (ModelKind::Kv, GenericOp::Delete, GenericResult::Ok)
            | (
                ModelKind::Kv,
                GenericOp::Cas { .. },
                GenericResult::CasResult { .. }
            )
            | (ModelKind::Register, GenericOp::Put { .. }, GenericResult::Ok)
            | (
                ModelKind::Register,
                GenericOp::Get,
                GenericResult::Value { .. }
            )
            | (
                ModelKind::Lock,
                GenericOp::Acquire { .. },
                GenericResult::Bool { .. }
            )
            | (
                ModelKind::Lock,
                GenericOp::Release { .. },
                GenericResult::Bool { .. }
            )
            | (
                ModelKind::Lock,
                GenericOp::CurrentOwner,
                GenericResult::Owner { .. }
            )
            | (
                ModelKind::Counter,
                GenericOp::Inc { .. },
                GenericResult::Int { .. }
            )
            | (
                ModelKind::Counter,
                GenericOp::ReadCounter,
                GenericResult::Int { .. }
            )
            | (
                ModelKind::Queue,
                GenericOp::Enqueue { .. },
                GenericResult::Ok
            )
            | (
                ModelKind::Queue,
                GenericOp::Dequeue,
                GenericResult::Item { .. }
            )
    )
}

fn is_mutating_op(op: &GenericOp) -> bool {
    !matches!(
        op,
        GenericOp::Get | GenericOp::CurrentOwner | GenericOp::ReadCounter
    )
}

struct V2SearchModel(ModelKind);

impl SearchModel for V2SearchModel {
    type Op = HistoryOp;
    type State = ModelState;

    fn initial_state(&self) -> Self::State {
        ModelState::initial(self.0)
    }

    fn invoke_ns(&self, op: &Self::Op) -> u64 {
        op.invoke_ns
    }

    fn complete_ns(&self, op: &Self::Op) -> Option<u64> {
        op.complete_ns
    }

    fn apply_checked(
        &self,
        state: &Self::State,
        op: &PreparedOp<'_, Self::Op>,
    ) -> Option<Self::State> {
        let (next_state, model_result) = apply_model(self.0, state, &op.record.op)?;
        if op.is_complete {
            if op.record.result.as_ref() != Some(&model_result) {
                return None;
            }
        } else if &next_state == state {
            // An indeterminate op that leaves state unchanged is identical to omitting it.
            return None;
        }
        Some(next_state)
    }

    fn state_bytes(&self, state: &Self::State) -> usize {
        model_state_bytes(state)
    }
}

fn model_state_bytes(state: &ModelState) -> usize {
    match state {
        ModelState::OptString(None) => 16,
        ModelState::OptString(Some(s)) => 32usize.saturating_add(s.len()),
        ModelState::Counter(_) => 16,
        ModelState::Queue(q) => q.iter().fold(32usize, |acc, item| {
            acc.saturating_add(32).saturating_add(item.len())
        }),
    }
}

pub(crate) fn check_key_status(
    key: &str,
    raw_ops: &[HistoryOp],
    model: ModelKind,
    max_nodes: usize,
) -> KeyCheckStatus {
    for op in raw_ops {
        if let Err(err) = validate_op(op, model, None) {
            return KeyCheckStatus::Malformed(err);
        }
    }
    check_key_status_validated(
        key,
        raw_ops,
        model,
        &SearchLimits {
            max_nodes,
            max_memory_bytes: DEFAULT_MAX_MEMORY_BYTES,
        },
    )
}

fn check_key_status_validated(
    key: &str,
    raw_ops: &[HistoryOp],
    model: ModelKind,
    limits: &SearchLimits,
) -> KeyCheckStatus {
    let mut relevant: Vec<HistoryOp> = raw_ops
        .iter()
        .filter(|op| should_include_op(op))
        .cloned()
        .collect();
    relevant.sort_by_key(|op| {
        (
            op.complete_ns.is_none(),
            op.complete_ns.unwrap_or(0),
            op.invoke_ns,
            op.op_id,
        )
    });

    match verify_prepared_ops(&relevant, model, limits) {
        SearchOutcome::Linearizable => KeyCheckStatus::Valid,
        SearchOutcome::BudgetExceeded(reason) => {
            KeyCheckStatus::BudgetExceeded(format_budget_message(key, limits, relevant.len(), reason))
        }
        SearchOutcome::NotLinearizable => {
            let details: Vec<String> = relevant.iter().map(format_history_op).collect();
            KeyCheckStatus::NotLinearizable(format!(
                "Key '{key}': no valid '{}' linearization for {} ops: [{}]",
                model.as_str(),
                relevant.len(),
                details.join("; ")
            ))
        }
    }
}

fn should_include_op(op: &HistoryOp) -> bool {
    match (&op.complete_ns, &op.result) {
        (Some(_), Some(_)) => true,
        // Indeterminate mutating ops (`GOTCHA-002`) may commit or be dropped; incomplete reads have no effect.
        (None, None) => is_mutating_op(&op.op),
        (None, Some(_)) | (Some(_), None) => false,
    }
}

/// Computes values observed by completed operations (plus backwards-chained indeterminate `Cas`
/// inputs) so unobservable indeterminate `Put`/`Cas`/`Enqueue` ops can be soundly pruned.
fn referenced_values(ops: &[HistoryOp], model: ModelKind) -> Option<BTreeSet<String>> {
    match model {
        ModelKind::Kv | ModelKind::Register => {
            let mut values = BTreeSet::new();
            for op in ops {
                if op.complete_ns.is_none() {
                    continue;
                }
                match &op.result {
                    Some(GenericResult::Value { value: Some(v) }) => {
                        values.insert(v.clone());
                    }
                    Some(GenericResult::CasResult {
                        swapped,
                        current: Some(v),
                    }) => {
                        values.insert(v.clone());
                        if *swapped {
                            if let GenericOp::Cas {
                                expected: Some(exp),
                                ..
                            } = &op.op
                            {
                                values.insert(exp.clone());
                            }
                        }
                    }
                    _ => {}
                }
            }
            if model == ModelKind::Kv {
                loop {
                    let mut changed = false;
                    for op in ops {
                        if op.complete_ns.is_some() {
                            continue;
                        }
                        if let GenericOp::Cas {
                            expected: Some(exp),
                            new_value,
                        } = &op.op
                        {
                            if values.contains(new_value) && values.insert(exp.clone()) {
                                changed = true;
                            }
                        }
                    }
                    if !changed {
                        break;
                    }
                }
            }
            Some(values)
        }
        ModelKind::Queue => {
            let mut items = BTreeSet::new();
            for op in ops {
                if op.complete_ns.is_some() {
                    if let Some(GenericResult::Item { item: Some(it) }) = &op.result {
                        items.insert(it.clone());
                    }
                }
            }
            Some(items)
        }
        // Lock owner strings can block subsequent acquires even if never echoed, and Counter has no value tags.
        ModelKind::Lock | ModelKind::Counter => None,
    }
}

fn verify_prepared_ops(ops: &[HistoryOp], model: ModelKind, limits: &SearchLimits) -> SearchOutcome {
    let ref_vals = referenced_values(ops, model);
    let mut prepared = Vec::with_capacity(ops.len());
    let mut complete_count = 0usize;

    for op in ops {
        let is_complete = op.complete_ns.is_some();
        if !is_complete {
            if let Some(ref refs) = ref_vals {
                let prunable_value = match &op.op {
                    GenericOp::Put { value } => Some(value.as_str()),
                    GenericOp::Cas { new_value, .. } => Some(new_value.as_str()),
                    GenericOp::Enqueue { item } => Some(item.as_str()),
                    // Never prune indeterminate `Delete` or `Dequeue`, as they alter state without introducing a value.
                    _ => None,
                };
                if let Some(v) = prunable_value {
                    if !refs.contains(v) {
                        continue;
                    }
                }
            }
        } else {
            debug_assert_eq!(
                prepared.len(),
                complete_count,
                "completed ops must precede indeterminate ops"
            );
            complete_count += 1;
        }
        prepared.push(PreparedOp {
            record: op,
            is_complete,
        });
    }

    run_search(&V2SearchModel(model), &prepared, complete_count, limits)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_op(
        op_id: u64,
        client_id: u64,
        key: &str,
        invoke_ns: u64,
        complete_ns: Option<u64>,
        op: GenericOp,
        result: Option<GenericResult>,
    ) -> HistoryOp {
        HistoryOp {
            op_id,
            client_id,
            key: key.to_string(),
            invoke_ns,
            complete_ns,
            op,
            result,
        }
    }

    #[test]
    fn parse_jsonl_skips_blanks_and_reports_line_numbers() {
        let valid = r#"
{"op_id":1,"client_id":10,"key":"k0","invoke_ns":100,"complete_ns":200,"op":{"type":"Put","value":"a"},"result":{"type":"Ok"}}

{"op_id":2,"client_id":11,"key":"k0","invoke_ns":210,"complete_ns":null,"op":{"type":"Delete"},"result":null}
"#;
        let ops = parse_jsonl_history(valid).expect("valid jsonl should parse");
        assert_eq!(ops.len(), 2);
        assert_eq!(ops[0].op_id, 1);
        assert_eq!(ops[1].complete_ns, None);

        let bad = "   \n{\"op_id\":1,\"client_id\":1,\"key\":\"k\",\"invoke_ns\":0,\"complete_ns\":1,\"op\":{\"type\":\"Get\"},\"result\":{\"type\":\"Value\",\"value\":null}}\n{not json}";
        let err = parse_jsonl_history(bad).expect_err("bad line 3 must fail");
        assert!(err.contains("Line 3"), "unexpected error: {err}");
    }

    #[test]
    fn model_kind_cli_names_round_trip() {
        for kind in [
            ModelKind::Kv,
            ModelKind::Register,
            ModelKind::Lock,
            ModelKind::Counter,
            ModelKind::Queue,
        ] {
            assert_eq!(ModelKind::from_cli_name(kind.as_str()), Ok(kind));
        }
        assert!(ModelKind::from_cli_name("set").is_err());
    }

    #[test]
    fn kv_valid_violation_delete_and_indeterminate_cases() {
        // Valid concurrent Put/Get/Cas/Delete with pre-swap CasResult::current.
        let valid = vec![
            mk_op(
                1,
                1,
                "k0",
                0,
                Some(50),
                GenericOp::Put {
                    value: "v1".into(),
                },
                Some(GenericResult::Ok),
            ),
            mk_op(
                2,
                2,
                "k0",
                20,
                Some(60),
                GenericOp::Get,
                Some(GenericResult::Value {
                    value: Some("v1".into()),
                }),
            ),
            mk_op(
                3,
                3,
                "k0",
                70,
                None,
                GenericOp::Put {
                    value: "v2".into(),
                },
                None,
            ),
            mk_op(
                4,
                4,
                "k0",
                80,
                Some(120),
                GenericOp::Cas {
                    expected: Some("v2".into()),
                    new_value: "v3".into(),
                },
                Some(GenericResult::CasResult {
                    swapped: true,
                    current: Some("v2".into()),
                }),
            ),
            mk_op(
                5,
                5,
                "k0",
                130,
                Some(150),
                GenericOp::Delete,
                Some(GenericResult::Ok),
            ),
            mk_op(
                6,
                6,
                "k0",
                160,
                Some(190),
                GenericOp::Get,
                Some(GenericResult::Value { value: None }),
            ),
        ];
        assert_eq!(
            check_generic_linearizability(&valid, ModelKind::Kv),
            GenericLinearizabilityResult::Valid
        );

        // Chained indeterminate CAS + 20 unobserved timeouts scale cleanly without blowup.
        let mut chain = vec![mk_op(
            1,
            1,
            "k0",
            0,
            Some(10),
            GenericOp::Put {
                value: "init".into(),
            },
            Some(GenericResult::Ok),
        )];
        for i in 0..20u64 {
            chain.push(mk_op(
                10 + i,
                1,
                "k0",
                15 + i,
                None,
                GenericOp::Put {
                    value: format!("dead{i}"),
                },
                None,
            ));
        }
        chain.push(mk_op(
            40,
            2,
            "k0",
            40,
            None,
            GenericOp::Cas {
                expected: Some("init".into()),
                new_value: "mid".into(),
            },
            None,
        ));
        chain.push(mk_op(
            41,
            3,
            "k0",
            45,
            None,
            GenericOp::Cas {
                expected: Some("mid".into()),
                new_value: "end".into(),
            },
            None,
        ));
        chain.push(mk_op(
            42,
            4,
            "k0",
            80,
            Some(90),
            GenericOp::Get,
            Some(GenericResult::Value {
                value: Some("end".into()),
            }),
        ));
        assert_eq!(
            check_generic_linearizability(&chain, ModelKind::Kv),
            GenericLinearizabilityResult::Valid
        );

        // Indeterminate Delete explains subsequent None read.
        let indet_delete = vec![
            mk_op(
                1,
                1,
                "k0",
                0,
                Some(10),
                GenericOp::Put {
                    value: "a".into(),
                },
                Some(GenericResult::Ok),
            ),
            mk_op(2, 2, "k0", 20, None, GenericOp::Delete, None),
            mk_op(
                3,
                3,
                "k0",
                50,
                Some(60),
                GenericOp::Get,
                Some(GenericResult::Value { value: None }),
            ),
        ];
        assert_eq!(
            check_generic_linearizability(&indet_delete, ModelKind::Kv),
            GenericLinearizabilityResult::Valid
        );

        // Reading a deleted value without a new write violates linearizability.
        let stale_after_delete = vec![
            mk_op(
                1,
                1,
                "k0",
                0,
                Some(10),
                GenericOp::Put {
                    value: "a".into(),
                },
                Some(GenericResult::Ok),
            ),
            mk_op(
                2,
                2,
                "k0",
                20,
                Some(30),
                GenericOp::Delete,
                Some(GenericResult::Ok),
            ),
            mk_op(
                3,
                3,
                "k0",
                40,
                Some(50),
                GenericOp::Get,
                Some(GenericResult::Value {
                    value: Some("a".into()),
                }),
            ),
        ];
        assert!(matches!(
            check_generic_linearizability(&stale_after_delete, ModelKind::Kv),
            GenericLinearizabilityResult::Violation { key, .. } if key == "k0"
        ));

        // Indeterminate Put invoked strictly after a read cannot justify the read.
        let future_put = vec![
            mk_op(
                1,
                1,
                "k0",
                10,
                Some(20),
                GenericOp::Get,
                Some(GenericResult::Value {
                    value: Some("x".into()),
                }),
            ),
            mk_op(
                2,
                2,
                "k0",
                50,
                None,
                GenericOp::Put {
                    value: "x".into(),
                },
                None,
            ),
        ];
        assert!(matches!(
            check_generic_linearizability(&future_put, ModelKind::Kv),
            GenericLinearizabilityResult::Violation { .. }
        ));
    }

    #[test]
    fn register_concurrent_violation_timeout_and_unsupported_op() {
        let valid = vec![
            mk_op(
                1,
                1,
                "r",
                0,
                Some(40),
                GenericOp::Put {
                    value: "a".into(),
                },
                Some(GenericResult::Ok),
            ),
            mk_op(
                2,
                2,
                "r",
                10,
                None,
                GenericOp::Put {
                    value: "b".into(),
                },
                None,
            ),
            mk_op(
                3,
                3,
                "r",
                50,
                Some(60),
                GenericOp::Get,
                Some(GenericResult::Value {
                    value: Some("b".into()),
                }),
            ),
        ];
        assert_eq!(
            check_generic_linearizability(&valid, ModelKind::Register),
            GenericLinearizabilityResult::Valid
        );

        let stale = vec![
            mk_op(
                1,
                1,
                "r",
                0,
                Some(10),
                GenericOp::Put {
                    value: "a".into(),
                },
                Some(GenericResult::Ok),
            ),
            mk_op(
                2,
                2,
                "r",
                20,
                Some(30),
                GenericOp::Put {
                    value: "b".into(),
                },
                Some(GenericResult::Ok),
            ),
            mk_op(
                3,
                3,
                "r",
                40,
                Some(50),
                GenericOp::Get,
                Some(GenericResult::Value {
                    value: Some("a".into()),
                }),
            ),
        ];
        assert!(matches!(
            check_generic_linearizability(&stale, ModelKind::Register),
            GenericLinearizabilityResult::Violation { .. }
        ));

        let unsupported = vec![mk_op(
            1,
            1,
            "r",
            0,
            Some(10),
            GenericOp::Delete,
            Some(GenericResult::Ok),
        )];
        assert!(matches!(
            check_generic_linearizability(&unsupported, ModelKind::Register),
            GenericLinearizabilityResult::Invalid { key, op_id, message, .. }
                if key == "r" && op_id == Some(1) && message.contains("not supported")
        ));
    }

    #[test]
    fn lock_reentrancy_timeout_and_mutual_exclusion_violation() {
        let valid = vec![
            mk_op(
                1,
                1,
                "l",
                0,
                Some(20),
                GenericOp::Acquire {
                    owner: "A".into(),
                },
                Some(GenericResult::Bool { ok: true }),
            ),
            // Re-entrant acquire by same owner succeeds.
            mk_op(
                2,
                1,
                "l",
                25,
                Some(35),
                GenericOp::Acquire {
                    owner: "A".into(),
                },
                Some(GenericResult::Bool { ok: true }),
            ),
            mk_op(
                3,
                2,
                "l",
                40,
                Some(50),
                GenericOp::Acquire {
                    owner: "B".into(),
                },
                Some(GenericResult::Bool { ok: false }),
            ),
            mk_op(
                4,
                3,
                "l",
                55,
                Some(65),
                GenericOp::CurrentOwner,
                Some(GenericResult::Owner {
                    owner: Some("A".into()),
                }),
            ),
            // Timed-out release explains B's subsequent acquire.
            mk_op(
                5,
                1,
                "l",
                70,
                None,
                GenericOp::Release {
                    owner: "A".into(),
                },
                None,
            ),
            mk_op(
                6,
                2,
                "l",
                80,
                Some(100),
                GenericOp::Acquire {
                    owner: "B".into(),
                },
                Some(GenericResult::Bool { ok: true }),
            ),
        ];
        assert_eq!(
            check_generic_linearizability(&valid, ModelKind::Lock),
            GenericLinearizabilityResult::Valid
        );

        // Timed-out ghost Acquire can legitimately cause B's Acquire to fail.
        let ghost_acquire = vec![
            mk_op(
                1,
                9,
                "l",
                0,
                None,
                GenericOp::Acquire {
                    owner: "ghost".into(),
                },
                None,
            ),
            mk_op(
                2,
                2,
                "l",
                20,
                Some(40),
                GenericOp::Acquire {
                    owner: "B".into(),
                },
                Some(GenericResult::Bool { ok: false }),
            ),
        ];
        assert_eq!(
            check_generic_linearizability(&ghost_acquire, ModelKind::Lock),
            GenericLinearizabilityResult::Valid
        );

        let double_acquire = vec![
            mk_op(
                1,
                1,
                "l",
                0,
                Some(20),
                GenericOp::Acquire {
                    owner: "A".into(),
                },
                Some(GenericResult::Bool { ok: true }),
            ),
            mk_op(
                2,
                2,
                "l",
                30,
                Some(50),
                GenericOp::Acquire {
                    owner: "B".into(),
                },
                Some(GenericResult::Bool { ok: true }),
            ),
        ];
        assert!(matches!(
            check_generic_linearizability(&double_acquire, ModelKind::Lock),
            GenericLinearizabilityResult::Violation { .. }
        ));
    }

    #[test]
    fn counter_concurrent_timeout_and_violation() {
        let valid = vec![
            mk_op(
                1,
                1,
                "cnt",
                0,
                Some(50),
                GenericOp::Inc { delta: 5 },
                Some(GenericResult::Int { value: 5 }),
            ),
            mk_op(
                2,
                2,
                "cnt",
                10,
                Some(60),
                GenericOp::Inc { delta: -2 },
                Some(GenericResult::Int { value: 3 }),
            ),
            // Indeterminate Inc(+10) observed by ReadCounter(13).
            mk_op(
                3,
                3,
                "cnt",
                65,
                None,
                GenericOp::Inc { delta: 10 },
                None,
            ),
            mk_op(
                4,
                4,
                "cnt",
                70,
                Some(90),
                GenericOp::ReadCounter,
                Some(GenericResult::Int { value: 13 }),
            ),
        ];
        assert_eq!(
            check_generic_linearizability(&valid, ModelKind::Counter),
            GenericLinearizabilityResult::Valid
        );

        // Lost update: two concurrent +1 ops both return 1.
        let lost_update = vec![
            mk_op(
                1,
                1,
                "cnt",
                0,
                Some(50),
                GenericOp::Inc { delta: 1 },
                Some(GenericResult::Int { value: 1 }),
            ),
            mk_op(
                2,
                2,
                "cnt",
                10,
                Some(60),
                GenericOp::Inc { delta: 1 },
                Some(GenericResult::Int { value: 1 }),
            ),
        ];
        assert!(matches!(
            check_generic_linearizability(&lost_update, ModelKind::Counter),
            GenericLinearizabilityResult::Violation { .. }
        ));
    }

    #[test]
    fn queue_fifo_timeout_and_ordering_violation() {
        let valid = vec![
            mk_op(
                1,
                1,
                "q",
                0,
                Some(30),
                GenericOp::Enqueue { item: "a".into() },
                Some(GenericResult::Ok),
            ),
            mk_op(
                2,
                2,
                "q",
                10,
                Some(40),
                GenericOp::Enqueue { item: "b".into() },
                Some(GenericResult::Ok),
            ),
            mk_op(
                3,
                3,
                "q",
                45,
                None,
                GenericOp::Enqueue { item: "c".into() },
                None,
            ),
            // Indeterminate dequeue consumes "a", leaving "b" for op 5.
            mk_op(4, 4, "q", 50, None, GenericOp::Dequeue, None),
            mk_op(
                5,
                5,
                "q",
                60,
                Some(70),
                GenericOp::Dequeue,
                Some(GenericResult::Item {
                    item: Some("b".into()),
                }),
            ),
            mk_op(
                6,
                6,
                "q",
                80,
                Some(90),
                GenericOp::Dequeue,
                Some(GenericResult::Item {
                    item: Some("c".into()),
                }),
            ),
            mk_op(
                7,
                7,
                "q",
                95,
                Some(100),
                GenericOp::Dequeue,
                Some(GenericResult::Item { item: None }),
            ),
        ];
        assert_eq!(
            check_generic_linearizability(&valid, ModelKind::Queue),
            GenericLinearizabilityResult::Valid
        );

        // Strictly ordered Enqueue("a") then Enqueue("b") cannot dequeue "b" first.
        let fifo_break = vec![
            mk_op(
                1,
                1,
                "q",
                0,
                Some(10),
                GenericOp::Enqueue { item: "a".into() },
                Some(GenericResult::Ok),
            ),
            mk_op(
                2,
                1,
                "q",
                20,
                Some(30),
                GenericOp::Enqueue { item: "b".into() },
                Some(GenericResult::Ok),
            ),
            mk_op(
                3,
                2,
                "q",
                40,
                Some(50),
                GenericOp::Dequeue,
                Some(GenericResult::Item {
                    item: Some("b".into()),
                }),
            ),
        ];
        assert!(matches!(
            check_generic_linearizability(&fifo_break, ModelKind::Queue),
            GenericLinearizabilityResult::Violation { .. }
        ));
    }

    #[test]
    fn malformed_records_and_reversed_timestamps_are_flagged() {
        let missing_res = vec![mk_op(1, 1, "k", 0, Some(10), GenericOp::Get, None)];
        assert!(matches!(
            check_generic_linearizability(&missing_res, ModelKind::Kv),
            GenericLinearizabilityResult::Invalid { key, op_id, message, .. }
                if key == "k" && op_id == Some(1) && message.contains("missing result")
        ));

        let backwards = vec![mk_op(
            1,
            1,
            "k",
            50,
            Some(10),
            GenericOp::Get,
            Some(GenericResult::Value { value: None }),
        )];
        assert!(matches!(
            check_generic_linearizability(&backwards, ModelKind::Kv),
            GenericLinearizabilityResult::Invalid { key, op_id, message, .. }
                if key == "k" && op_id == Some(1) && message.contains("complete_ns < invoke_ns")
        ));
    }

    #[test]
    fn separates_inconclusive_invalid_and_partial_witness_outcomes() {
        // 1. Valid KV with 1-state budget is Inconclusive (not Violation).
        let valid_kv = vec![
            mk_op(
                1,
                1,
                "k0",
                0,
                Some(10),
                GenericOp::Put { value: "v1".into() },
                Some(GenericResult::Ok),
            ),
            mk_op(
                2,
                2,
                "k0",
                20,
                Some(30),
                GenericOp::Get,
                Some(GenericResult::Value {
                    value: Some("v1".into()),
                }),
            ),
        ];
        match check_generic_linearizability_with_config(
            &valid_kv,
            ModelKind::Kv,
            &LinearizabilityConfig { max_nodes: 1 },
        ) {
            GenericLinearizabilityResult::Inconclusive {
                key,
                coverage,
                inconclusive_keys,
                ..
            } => {
                assert_eq!(key, "k0");
                assert_eq!(coverage, CheckCoverage::Unknown);
                assert_eq!(inconclusive_keys, vec!["k0"]);
            }
            other => panic!("expected Inconclusive, got {other:?}"),
        }
        assert!(matches!(
            check_generic_linearizability_with_config(
                &valid_kv,
                ModelKind::Kv,
                &LinearizabilityConfig { max_nodes: 0 },
            ),
            GenericLinearizabilityResult::Inconclusive { .. }
        ));

        // 2. Whole-input validation rejects key 'b' reversed interval even if key 'a' violates.
        let viol_plus_reversed = vec![
            mk_op(
                1,
                1,
                "a",
                10,
                Some(20),
                GenericOp::Get,
                Some(GenericResult::Value {
                    value: Some("ghost".into()),
                }),
            ),
            mk_op(
                2,
                2,
                "b",
                50,
                Some(10),
                GenericOp::Get,
                Some(GenericResult::Value { value: None }),
            ),
        ];
        assert!(matches!(
            check_generic_linearizability(&viol_plus_reversed, ModelKind::Kv),
            GenericLinearizabilityResult::Invalid { key, op_id, .. }
                if key == "b" && op_id == Some(2)
        ));

        // 3. Definite violation witness is preserved when another partition is inconclusive,
        //    regardless of key order, with partial coverage recorded.
        let inconclusive_then_viol = vec![
            mk_op(
                1,
                1,
                "a_big",
                0,
                Some(10),
                GenericOp::Put { value: "1".into() },
                Some(GenericResult::Ok),
            ),
            mk_op(
                2,
                1,
                "a_big",
                11,
                Some(20),
                GenericOp::Put { value: "2".into() },
                Some(GenericResult::Ok),
            ),
            mk_op(
                3,
                1,
                "a_big",
                21,
                Some(30),
                GenericOp::Put { value: "3".into() },
                Some(GenericResult::Ok),
            ),
            mk_op(
                4,
                2,
                "a_big",
                31,
                Some(40),
                GenericOp::Get,
                Some(GenericResult::Value {
                    value: Some("3".into()),
                }),
            ),
            mk_op(
                5,
                2,
                "b_viol",
                10,
                Some(20),
                GenericOp::Get,
                Some(GenericResult::Value {
                    value: Some("ghost".into()),
                }),
            ),
        ];
        match check_generic_linearizability_with_config(
            &inconclusive_then_viol,
            ModelKind::Kv,
            &LinearizabilityConfig { max_nodes: 2 },
        ) {
            GenericLinearizabilityResult::Violation {
                key,
                coverage,
                inconclusive_keys,
                checks,
                ..
            } => {
                assert_eq!(key, "b_viol");
                assert_eq!(coverage, CheckCoverage::Partial);
                assert_eq!(inconclusive_keys, vec!["a_big"]);
                assert_eq!(checks.len(), 2);
                assert!(matches!(
                    checks[0].outcome,
                    PartitionCheckOutcome::Inconclusive { .. }
                ));
                assert!(matches!(
                    checks[1].outcome,
                    PartitionCheckOutcome::Violation { .. }
                ));
            }
            other => panic!("expected Violation with Partial coverage, got {other:?}"),
        }
    }

    #[test]
    fn sample_valid_kv_and_sample_buggy_lock_files() {
        let valid_raw = include_str!("../../../examples/sample_valid_kv.jsonl");
        let valid_ops = parse_jsonl_history(valid_raw).expect("sample_valid_kv.jsonl must parse");
        assert_eq!(
            check_generic_linearizability(&valid_ops, ModelKind::Kv),
            GenericLinearizabilityResult::Valid
        );

        let buggy_raw = include_str!("../../../examples/sample_buggy_lock.jsonl");
        let buggy_ops =
            parse_jsonl_history(buggy_raw).expect("sample_buggy_lock.jsonl must parse");
        match check_generic_linearizability(&buggy_ops, ModelKind::Lock) {
            GenericLinearizabilityResult::Violation {
                key,
                involved_ops,
                coverage,
                inconclusive_keys,
                ..
            } => {
                assert_eq!(key, "lock:orders");
                assert_eq!(involved_ops.len(), 5);
                assert_eq!(coverage, CheckCoverage::Complete);
                assert!(inconclusive_keys.is_empty());
            }
            other => {
                panic!("sample_buggy_lock.jsonl must fail Lock linearizability, got {other:?}");
            }
        }
    }

    #[test]
    fn impossible_reads_fail_at_both_2_and_u64_max() {
        for done in [2u64, u64::MAX] {
            let history = vec![mk_op(
                1,
                1,
                "k0",
                0,
                Some(done),
                GenericOp::Get,
                Some(GenericResult::Value {
                    value: Some("ghost".into()),
                }),
            )];
            assert!(
                matches!(
                    check_generic_linearizability(&history, ModelKind::Kv),
                    GenericLinearizabilityResult::Violation { key, .. } if key == "k0"
                ),
                "expected Violation at complete_ns={done}"
            );
        }

        let zero_at_max = vec![mk_op(
            1,
            1,
            "k0",
            u64::MAX,
            Some(u64::MAX),
            GenericOp::Get,
            Some(GenericResult::Value {
                value: Some("ghost".into()),
            }),
        )];
        assert!(matches!(
            check_generic_linearizability(&zero_at_max, ModelKind::Kv),
            GenericLinearizabilityResult::Violation { key, .. } if key == "k0"
        ));

        let counter_at_max = vec![mk_op(
            1,
            1,
            "cnt",
            0,
            Some(u64::MAX),
            GenericOp::ReadCounter,
            Some(GenericResult::Int { value: 99 }),
        )];
        assert!(matches!(
            check_generic_linearizability(&counter_at_max, ModelKind::Counter),
            GenericLinearizabilityResult::Violation { key, .. } if key == "cnt"
        ));

        // Legal indeterminate mutation invoked at u64::MAX justifies read at [u64::MAX..=u64::MAX].
        let indet_at_max = vec![
            mk_op(
                1,
                1,
                "k0",
                u64::MAX,
                None,
                GenericOp::Put { value: "v".into() },
                None,
            ),
            mk_op(
                2,
                2,
                "k0",
                u64::MAX,
                Some(u64::MAX),
                GenericOp::Get,
                Some(GenericResult::Value {
                    value: Some("v".into()),
                }),
            ),
        ];
        assert_eq!(
            check_generic_linearizability(&indet_at_max, ModelKind::Kv),
            GenericLinearizabilityResult::Valid
        );
    }

    #[test]
    fn validates_absent_pairs_result_variants_identity_and_line_numbers() {
        // Null completion with present result is invalid.
        let null_with_res = vec![mk_op(
            1,
            1,
            "k0",
            0,
            None,
            GenericOp::Get,
            Some(GenericResult::Value { value: None }),
        )];
        assert!(matches!(
            check_generic_linearizability(&null_with_res, ModelKind::Kv),
            GenericLinearizabilityResult::Invalid { op_id: Some(1), message, .. }
                if message.contains("complete_ns=None")
        ));

        // Mismatched result variants rejected across all 5 models.
        let wrong_variants: Vec<(ModelKind, GenericOp, GenericResult)> = vec![
            (
                ModelKind::Kv,
                GenericOp::Put { value: "v".into() },
                GenericResult::Value { value: None },
            ),
            (ModelKind::Kv, GenericOp::Get, GenericResult::Ok),
            (
                ModelKind::Kv,
                GenericOp::Delete,
                GenericResult::Bool { ok: true },
            ),
            (
                ModelKind::Kv,
                GenericOp::Cas {
                    expected: None,
                    new_value: "v".into(),
                },
                GenericResult::Value { value: None },
            ),
            (
                ModelKind::Register,
                GenericOp::Put { value: "v".into() },
                GenericResult::Value { value: None },
            ),
            (ModelKind::Register, GenericOp::Get, GenericResult::Ok),
            (
                ModelKind::Lock,
                GenericOp::Acquire { owner: "a".into() },
                GenericResult::Owner { owner: None },
            ),
            (
                ModelKind::Lock,
                GenericOp::Release { owner: "a".into() },
                GenericResult::Ok,
            ),
            (
                ModelKind::Lock,
                GenericOp::CurrentOwner,
                GenericResult::Bool { ok: false },
            ),
            (
                ModelKind::Counter,
                GenericOp::Inc { delta: 1 },
                GenericResult::Ok,
            ),
            (
                ModelKind::Counter,
                GenericOp::ReadCounter,
                GenericResult::Value { value: None },
            ),
            (
                ModelKind::Queue,
                GenericOp::Enqueue { item: "x".into() },
                GenericResult::Item { item: None },
            ),
            (ModelKind::Queue, GenericOp::Dequeue, GenericResult::Ok),
        ];
        for (idx, (model, op, res)) in wrong_variants.into_iter().enumerate() {
            let history = vec![mk_op(
                (idx + 1) as u64,
                1,
                "k",
                0,
                Some(10),
                op,
                Some(res),
            )];
            assert!(
                matches!(
                    check_generic_linearizability(&history, model),
                    GenericLinearizabilityResult::Invalid { message, .. }
                        if message.contains("mismatched result variant")
                ),
                "expected Invalid for model={} idx={idx}",
                model.as_str()
            );
        }

        // Line numbers survive blank lines for reversed intervals, absent pairs, and duplicates.
        let reversed_jsonl = "\n{\"op_id\":1,\"client_id\":1,\"key\":\"k0\",\"invoke_ns\":0,\"complete_ns\":10,\"op\":{\"type\":\"Put\",\"value\":\"a\"},\"result\":{\"type\":\"Ok\"}}\n\n{\"op_id\":2,\"client_id\":2,\"key\":\"k0\",\"invoke_ns\":50,\"complete_ns\":10,\"op\":{\"type\":\"Get\"},\"result\":{\"type\":\"Value\",\"value\":null}}\n";
        let pairs = parse_jsonl_history_with_lines(reversed_jsonl).expect("must parse");
        let err = validate_generic_history_with_lines(&pairs, ModelKind::Kv)
            .expect_err("line 4 reversed interval must fail");
        assert_eq!(err.line, Some(4));
        assert_eq!(err.op_id, Some(2));
        assert!(err.message.contains("complete_ns < invoke_ns"));

        let dup_jsonl = "\n{\"op_id\":7,\"client_id\":1,\"key\":\"a\",\"invoke_ns\":0,\"complete_ns\":10,\"op\":{\"type\":\"Put\",\"value\":\"x\"},\"result\":{\"type\":\"Ok\"}}\n\n\n{\"op_id\":7,\"client_id\":2,\"key\":\"b\",\"invoke_ns\":0,\"complete_ns\":10,\"op\":{\"type\":\"Put\",\"value\":\"y\"},\"result\":{\"type\":\"Ok\"}}\n";
        let dup_pairs = parse_jsonl_history_with_lines(dup_jsonl).expect("must parse");
        let dup_err = validate_generic_history_with_lines(&dup_pairs, ModelKind::Kv)
            .expect_err("duplicate op_id across keys must fail");
        assert_eq!(dup_err.key, "b");
        assert_eq!(dup_err.op_id, Some(7));
        assert_eq!(dup_err.line, Some(5));
        assert!(dup_err.message.contains("already seen at line 2"));

        let empty_ok: Vec<HistoryOp> = Vec::new();
        assert_eq!(
            check_generic_linearizability(&empty_ok, ModelKind::Kv),
            GenericLinearizabilityResult::Valid
        );
    }

    #[test]
    fn handles_zero_length_and_touching_intervals() {
        let zero_len = vec![
            mk_op(
                1,
                1,
                "k",
                0,
                Some(0),
                GenericOp::Put { value: "a".into() },
                Some(GenericResult::Ok),
            ),
            mk_op(
                2,
                2,
                "k",
                10,
                Some(10),
                GenericOp::Get,
                Some(GenericResult::Value {
                    value: Some("a".into()),
                }),
            ),
        ];
        assert_eq!(
            check_generic_linearizability(&zero_len, ModelKind::Kv),
            GenericLinearizabilityResult::Valid
        );

        let touching_before = vec![
            mk_op(
                1,
                1,
                "k",
                0,
                Some(10),
                GenericOp::Put { value: "a".into() },
                Some(GenericResult::Ok),
            ),
            mk_op(
                2,
                2,
                "k",
                10,
                Some(20),
                GenericOp::Get,
                Some(GenericResult::Value { value: None }),
            ),
        ];
        assert_eq!(
            check_generic_linearizability(&touching_before, ModelKind::Kv),
            GenericLinearizabilityResult::Valid
        );

        let touching_after = vec![
            mk_op(
                1,
                1,
                "k",
                0,
                Some(10),
                GenericOp::Put { value: "a".into() },
                Some(GenericResult::Ok),
            ),
            mk_op(
                2,
                2,
                "k",
                10,
                Some(10),
                GenericOp::Get,
                Some(GenericResult::Value {
                    value: Some("a".into()),
                }),
            ),
        ];
        assert_eq!(
            check_generic_linearizability(&touching_after, ModelKind::Kv),
            GenericLinearizabilityResult::Valid
        );

        let disjoint = vec![
            mk_op(
                1,
                1,
                "k",
                0,
                Some(10),
                GenericOp::Put { value: "a".into() },
                Some(GenericResult::Ok),
            ),
            mk_op(
                2,
                2,
                "k",
                11,
                Some(20),
                GenericOp::Get,
                Some(GenericResult::Value { value: None }),
            ),
        ];
        assert!(matches!(
            check_generic_linearizability(&disjoint, ModelKind::Kv),
            GenericLinearizabilityResult::Violation { .. }
        ));
    }

    #[test]
    fn contracts_v2_lock_example_and_readme_kv_example_validate() {
        let contracts_v2 = include_str!("../../../specs/contracts_v2.md");
        let start = contracts_v2
            .find("```json\n")
            .expect("contracts_v2.md must contain a json example block")
            + "```json\n".len();
        let rest = &contracts_v2[start..];
        let end = rest.find("```").expect("json fence must close");
        let lock_block = &rest[..end];
        let lock_pairs = parse_jsonl_history_with_lines(lock_block)
            .expect("contracts_v2.md lock example must parse");
        assert_eq!(lock_pairs.len(), 2);
        validate_generic_history_with_lines(&lock_pairs, ModelKind::Lock)
            .expect("contracts_v2.md lock example must pass validation");
        let lock_ops: Vec<HistoryOp> = lock_pairs.into_iter().map(|(_, op)| op).collect();
        assert_eq!(
            check_generic_linearizability(&lock_ops, ModelKind::Lock),
            GenericLinearizabilityResult::Valid
        );

        let readme = include_str!("../../../README.md");
        let kv_lines: String = readme
            .lines()
            .filter(|l| l.starts_with("{\"op_id\":"))
            .collect::<Vec<_>>()
            .join("\n");
        let kv_pairs =
            parse_jsonl_history_with_lines(&kv_lines).expect("README KV example must parse");
        assert!(!kv_pairs.is_empty());
        validate_generic_history_with_lines(&kv_pairs, ModelKind::Kv)
            .expect("README KV example must pass validation");
        let kv_ops: Vec<HistoryOp> = kv_pairs.into_iter().map(|(_, op)| op).collect();
        assert_eq!(
            check_generic_linearizability(&kv_ops, ModelKind::Kv),
            GenericLinearizabilityResult::Valid
        );
    }

    #[test]
    fn sequential_20k_and_100k_reads_complete_without_abort() {
        for n in [20_000u64, 100_000u64] {
            let mut history = Vec::with_capacity(n as usize);
            for i in 0..n {
                history.push(mk_op(
                    i + 1,
                    1,
                    "k0",
                    i * 10,
                    Some(i * 10 + 5),
                    GenericOp::Get,
                    Some(GenericResult::Value { value: None }),
                ));
            }
            assert_eq!(
                check_generic_linearizability(&history, ModelKind::Kv),
                GenericLinearizabilityResult::Valid,
                "n={n} sequential reads must pass without stack overflow"
            );
        }

        // Prefix + small concurrent block + suffix exercises root compaction and mask trimming.
        let mut sandwiched = Vec::with_capacity(20_005);
        for i in 0..10_000u64 {
            sandwiched.push(mk_op(
                i + 1,
                1,
                "k0",
                i * 10,
                Some(i * 10 + 5),
                GenericOp::Get,
                Some(GenericResult::Value { value: None }),
            ));
        }
        let base = 100_000u64;
        sandwiched.push(mk_op(
            10_001,
            1,
            "k0",
            base,
            Some(base + 50),
            GenericOp::Put { value: "a".into() },
            Some(GenericResult::Ok),
        ));
        sandwiched.push(mk_op(
            10_002,
            2,
            "k0",
            base + 5,
            Some(base + 55),
            GenericOp::Put { value: "b".into() },
            Some(GenericResult::Ok),
        ));
        sandwiched.push(mk_op(
            10_003,
            3,
            "k0",
            base + 60,
            Some(base + 65),
            GenericOp::Get,
            Some(GenericResult::Value {
                value: Some("a".into()),
            }),
        ));
        for i in 0..10_000u64 {
            let t = base + 70 + i * 10;
            sandwiched.push(mk_op(
                10_004 + i,
                1,
                "k0",
                t,
                Some(t + 5),
                GenericOp::Get,
                Some(GenericResult::Value {
                    value: Some("a".into()),
                }),
            ));
        }
        assert_eq!(
            check_generic_linearizability(&sandwiched, ModelKind::Kv),
            GenericLinearizabilityResult::Valid
        );
    }

    #[test]
    fn word_boundaries_63_64_65_and_129_ops_preserve_full_mask() {
        for n in [63usize, 64, 65, 129] {
            let mut valid = Vec::with_capacity(n);
            valid.push(mk_op(
                1,
                1,
                "k0",
                0,
                None,
                GenericOp::Put {
                    value: "late".into(),
                },
                None,
            ));
            for i in 0..(n - 2) {
                let t = 10 + (i as u64) * 10;
                valid.push(mk_op(
                    (i + 2) as u64,
                    2,
                    "k0",
                    t,
                    Some(t + 5),
                    GenericOp::Get,
                    Some(GenericResult::Value { value: None }),
                ));
            }
            let last_t = 10 + ((n - 2) as u64) * 10;
            valid.push(mk_op(
                n as u64,
                3,
                "k0",
                last_t,
                Some(last_t + 5),
                GenericOp::Get,
                Some(GenericResult::Value {
                    value: Some("late".into()),
                }),
            ));
            assert_eq!(
                check_generic_linearizability(&valid, ModelKind::Kv),
                GenericLinearizabilityResult::Valid,
                "valid n={n} word-boundary history failed"
            );

            let mut invalid = Vec::with_capacity(n);
            invalid.push(mk_op(
                1,
                1,
                "k0",
                0,
                None,
                GenericOp::Put {
                    value: "late".into(),
                },
                None,
            ));
            for i in 0..(n - 3) {
                let t = 10 + (i as u64) * 10;
                invalid.push(mk_op(
                    (i + 2) as u64,
                    2,
                    "k0",
                    t,
                    Some(t + 5),
                    GenericOp::Get,
                    Some(GenericResult::Value { value: None }),
                ));
            }
            let t_obs = 10 + ((n - 3) as u64) * 10;
            invalid.push(mk_op(
                (n - 1) as u64,
                3,
                "k0",
                t_obs,
                Some(t_obs + 5),
                GenericOp::Get,
                Some(GenericResult::Value {
                    value: Some("late".into()),
                }),
            ));
            let t_stale = t_obs + 10;
            invalid.push(mk_op(
                n as u64,
                2,
                "k0",
                t_stale,
                Some(t_stale + 5),
                GenericOp::Get,
                Some(GenericResult::Value { value: None }),
            ));
            assert!(
                matches!(
                    check_generic_linearizability(&invalid, ModelKind::Kv),
                    GenericLinearizabilityResult::Violation { .. }
                ),
                "invalid n={n} word-boundary history must violate"
            );
        }
    }

    #[test]
    fn branch_rollback_restores_mask_state_and_forced_peels() {
        let history = vec![
            mk_op(
                1,
                1,
                "k0",
                0,
                Some(50),
                GenericOp::Put { value: "a".into() },
                Some(GenericResult::Ok),
            ),
            mk_op(
                2,
                2,
                "k0",
                0,
                Some(50),
                GenericOp::Put { value: "b".into() },
                Some(GenericResult::Ok),
            ),
            mk_op(
                3,
                3,
                "k0",
                60,
                Some(70),
                GenericOp::Get,
                Some(GenericResult::Value {
                    value: Some("a".into()),
                }),
            ),
            mk_op(
                4,
                3,
                "k0",
                80,
                Some(90),
                GenericOp::Get,
                Some(GenericResult::Value {
                    value: Some("a".into()),
                }),
            ),
            mk_op(
                5,
                4,
                "k0",
                100,
                Some(110),
                GenericOp::Put { value: "x".into() },
                Some(GenericResult::Ok),
            ),
            mk_op(
                6,
                3,
                "k0",
                120,
                Some(130),
                GenericOp::Get,
                Some(GenericResult::Value {
                    value: Some("x".into()),
                }),
            ),
        ];
        assert_eq!(
            check_generic_linearizability(&history, ModelKind::Kv),
            GenericLinearizabilityResult::Valid
        );

        // Branch 1 peels 3 forced ops (Put("x"), Get("x"), Get("x")), fails at Get("y"),
        // rolls back all 3 `undo_bits`, and Branch 2 repeats before returning Violation.
        let multi_peel_rollback_viol = vec![
            mk_op(
                1,
                1,
                "k0",
                0,
                Some(50),
                GenericOp::Put { value: "a".into() },
                Some(GenericResult::Ok),
            ),
            mk_op(
                2,
                2,
                "k0",
                0,
                Some(50),
                GenericOp::Put { value: "b".into() },
                Some(GenericResult::Ok),
            ),
            mk_op(
                3,
                3,
                "k0",
                60,
                Some(70),
                GenericOp::Put { value: "x".into() },
                Some(GenericResult::Ok),
            ),
            mk_op(
                4,
                3,
                "k0",
                80,
                Some(90),
                GenericOp::Get,
                Some(GenericResult::Value {
                    value: Some("x".into()),
                }),
            ),
            mk_op(
                5,
                3,
                "k0",
                100,
                Some(110),
                GenericOp::Get,
                Some(GenericResult::Value {
                    value: Some("x".into()),
                }),
            ),
            mk_op(
                6,
                3,
                "k0",
                120,
                Some(130),
                GenericOp::Get,
                Some(GenericResult::Value {
                    value: Some("y".into()),
                }),
            ),
        ];
        assert!(matches!(
            check_generic_linearizability(&multi_peel_rollback_viol, ModelKind::Kv),
            GenericLinearizabilityResult::Violation { .. }
        ));

        // Ensure multi-step rollback works cleanly for Queue as well (non-trivial heap state).
        let queue_rollback = vec![
            mk_op(
                1,
                1,
                "q",
                0,
                Some(50),
                GenericOp::Enqueue { item: "a".into() },
                Some(GenericResult::Ok),
            ),
            mk_op(
                2,
                2,
                "q",
                0,
                Some(50),
                GenericOp::Enqueue { item: "b".into() },
                Some(GenericResult::Ok),
            ),
            mk_op(
                3,
                3,
                "q",
                60,
                Some(70),
                GenericOp::Dequeue,
                Some(GenericResult::Item {
                    item: Some("b".into()),
                }),
            ),
            mk_op(
                4,
                3,
                "q",
                80,
                Some(90),
                GenericOp::Dequeue,
                Some(GenericResult::Item {
                    item: Some("a".into()),
                }),
            ),
        ];
        assert_eq!(
            check_generic_linearizability(&queue_rollback, ModelKind::Queue),
            GenericLinearizabilityResult::Valid
        );
    }

    #[test]
    fn unresolved_writes_crossing_split_are_preserved() {
        let valid_put = vec![
            mk_op(
                1,
                1,
                "k0",
                0,
                Some(10),
                GenericOp::Put {
                    value: "init".into(),
                },
                Some(GenericResult::Ok),
            ),
            mk_op(
                2,
                2,
                "k0",
                20,
                Some(30),
                GenericOp::Get,
                Some(GenericResult::Value {
                    value: Some("init".into()),
                }),
            ),
            mk_op(
                3,
                3,
                "k0",
                25,
                None,
                GenericOp::Put {
                    value: "late".into(),
                },
                None,
            ),
            mk_op(
                4,
                2,
                "k0",
                40,
                Some(50),
                GenericOp::Get,
                Some(GenericResult::Value {
                    value: Some("init".into()),
                }),
            ),
            mk_op(
                5,
                2,
                "k0",
                60,
                Some(70),
                GenericOp::Get,
                Some(GenericResult::Value {
                    value: Some("late".into()),
                }),
            ),
        ];
        assert_eq!(
            check_generic_linearizability(&valid_put, ModelKind::Kv),
            GenericLinearizabilityResult::Valid
        );

        let invalid_put = vec![
            mk_op(
                1,
                1,
                "k0",
                0,
                Some(10),
                GenericOp::Put {
                    value: "init".into(),
                },
                Some(GenericResult::Ok),
            ),
            mk_op(
                2,
                3,
                "k0",
                25,
                None,
                GenericOp::Put {
                    value: "late".into(),
                },
                None,
            ),
            mk_op(
                3,
                2,
                "k0",
                40,
                Some(50),
                GenericOp::Get,
                Some(GenericResult::Value {
                    value: Some("late".into()),
                }),
            ),
            mk_op(
                4,
                2,
                "k0",
                60,
                Some(70),
                GenericOp::Get,
                Some(GenericResult::Value {
                    value: Some("init".into()),
                }),
            ),
        ];
        assert!(matches!(
            check_generic_linearizability(&invalid_put, ModelKind::Kv),
            GenericLinearizabilityResult::Violation { .. }
        ));

        // Unresolved Delete crossing a split must remain eligible to erase "init" later.
        let valid_delete = vec![
            mk_op(
                1,
                1,
                "k0",
                0,
                Some(10),
                GenericOp::Put {
                    value: "init".into(),
                },
                Some(GenericResult::Ok),
            ),
            mk_op(
                2,
                2,
                "k0",
                20,
                Some(30),
                GenericOp::Get,
                Some(GenericResult::Value {
                    value: Some("init".into()),
                }),
            ),
            mk_op(3, 3, "k0", 25, None, GenericOp::Delete, None),
            mk_op(
                4,
                2,
                "k0",
                40,
                Some(50),
                GenericOp::Get,
                Some(GenericResult::Value {
                    value: Some("init".into()),
                }),
            ),
            mk_op(
                5,
                2,
                "k0",
                60,
                Some(70),
                GenericOp::Get,
                Some(GenericResult::Value { value: None }),
            ),
        ];
        assert_eq!(
            check_generic_linearizability(&valid_delete, ModelKind::Kv),
            GenericLinearizabilityResult::Valid
        );
    }

    #[test]
    fn hostile_overlap_returns_inconclusive_under_state_and_memory_bounds() {
        let mut hostile = Vec::with_capacity(25);
        for i in 0..24u64 {
            hostile.push(mk_op(
                i + 1,
                i + 1,
                "k0",
                0,
                Some(100),
                GenericOp::Put {
                    value: format!("v{i}"),
                },
                Some(GenericResult::Ok),
            ));
        }
        hostile.push(mk_op(
            25,
            25,
            "k0",
            0,
            Some(100),
            GenericOp::Get,
            Some(GenericResult::Value {
                value: Some("ghost".into()),
            }),
        ));

        match check_generic_linearizability(&hostile, ModelKind::Kv) {
            GenericLinearizabilityResult::Inconclusive {
                key,
                message,
                coverage,
                ..
            } => {
                assert_eq!(key, "k0");
                assert_eq!(coverage, CheckCoverage::Unknown);
                assert!(message.contains("search budget"), "unexpected msg: {message}");
            }
            other => panic!("expected Inconclusive (state budget), got {other:?}"),
        }

        let mem_limits = SearchLimits {
            max_nodes: 1_000_000,
            max_memory_bytes: 16 * 1024,
        };
        match check_generic_linearizability_with_limits(&hostile, ModelKind::Kv, &mem_limits) {
            GenericLinearizabilityResult::Inconclusive { key, message, .. } => {
                assert_eq!(key, "k0");
                assert!(
                    message.contains("search memory budget"),
                    "unexpected msg: {message}"
                );
            }
            other => panic!("expected Inconclusive (memory budget), got {other:?}"),
        }

        let mut deep = Vec::with_capacity(5_001);
        for i in 0..5_000u64 {
            deep.push(mk_op(
                i + 1,
                i + 1,
                "k0",
                0,
                Some(10_000),
                GenericOp::Put {
                    value: format!("d{i}"),
                },
                Some(GenericResult::Ok),
            ));
        }
        deep.push(mk_op(
            5_001,
            5_001,
            "k0",
            0,
            Some(10_000),
            GenericOp::Get,
            Some(GenericResult::Value {
                value: Some("ghost".into()),
            }),
        ));
        let deep_limits = SearchLimits {
            max_nodes: 200_000,
            max_memory_bytes: 8 * 1024 * 1024,
        };
        assert!(matches!(
            check_generic_linearizability_with_limits(&deep, ModelKind::Kv, &deep_limits),
            GenericLinearizabilityResult::Inconclusive { message, .. }
                if message.contains("search memory budget")
        ));

        let zero_mem = SearchLimits {
            max_nodes: 100,
            max_memory_bytes: 0,
        };
        let two_concurrent = vec![
            mk_op(
                1,
                1,
                "k0",
                0,
                Some(10),
                GenericOp::Put { value: "a".into() },
                Some(GenericResult::Ok),
            ),
            mk_op(
                2,
                2,
                "k0",
                0,
                Some(10),
                GenericOp::Get,
                Some(GenericResult::Value {
                    value: Some("a".into()),
                }),
            ),
        ];
        assert!(matches!(
            check_generic_linearizability_with_limits(&two_concurrent, ModelKind::Kv, &zero_mem),
            GenericLinearizabilityResult::Inconclusive { message, .. }
                if message.contains("search memory budget")
        ));
    }

    #[test]
    fn validated_snapshot_parses_and_admits_once_and_raw_api_still_validates() {
        let raw = concat!(
            "\n",
            "{\"op_id\":1,\"client_id\":1,\"key\":\"k0\",\"invoke_ns\":0,\"complete_ns\":10,\"op\":{\"type\":\"Put\",\"value\":\"a\"},\"result\":{\"type\":\"Ok\"}}\n",
            "{\"op_id\":2,\"client_id\":2,\"key\":\"k0\",\"invoke_ns\":15,\"complete_ns\":null,\"op\":{\"type\":\"Put\",\"value\":\"b\"},\"result\":null}\n",
            "{\"op_id\":3,\"client_id\":3,\"key\":\"k1\",\"invoke_ns\":20,\"complete_ns\":30,\"op\":{\"type\":\"Get\"},\"result\":{\"type\":\"Value\",\"value\":null}}\n",
        );

        let reset = || {
            TEST_PARSE_CALLS.with(|c| c.set(0));
            TEST_ADMISSION_CALLS.with(|c| c.set(0));
            TEST_VALIDATE_OP_CALLS.with(|c| c.set(0));
        };
        let counts = || {
            (
                TEST_PARSE_CALLS.with(std::cell::Cell::get),
                TEST_ADMISSION_CALLS.with(std::cell::Cell::get),
                TEST_VALIDATE_OP_CALLS.with(std::cell::Cell::get),
            )
        };

        reset();
        let snapshot = ValidatedGenericHistory::from_jsonl(raw, ModelKind::Kv)
            .expect("valid snapshot must pass admission");
        assert_eq!(counts(), (1, 1, 3));
        assert_eq!(snapshot.model(), ModelKind::Kv);
        assert_eq!(snapshot.len(), 3);
        assert!(!snapshot.is_empty());
        assert_eq!(snapshot.completed_ops(), 2);
        assert_eq!(snapshot.key_count(), 2);
        assert_eq!(snapshot.ops().len(), 3);

        // Checking the validated snapshot performs zero extra parses or admission passes.
        reset();
        assert_eq!(
            check_validated_generic_history(&snapshot),
            GenericLinearizabilityResult::Valid
        );
        assert_eq!(counts(), (0, 0, 0));

        // Raw public checker still validates once across all ops (never twice per op).
        reset();
        assert_eq!(
            check_generic_linearizability(snapshot.ops(), ModelKind::Kv),
            GenericLinearizabilityResult::Valid
        );
        assert_eq!(counts(), (0, 1, 3));

        // Snapshot admission preserves 1-based line numbers on duplicate op_id and malformed ops.
        let dup = concat!(
            "\n",
            "{\"op_id\":7,\"client_id\":1,\"key\":\"k0\",\"invoke_ns\":0,\"complete_ns\":10,\"op\":{\"type\":\"Put\",\"value\":\"a\"},\"result\":{\"type\":\"Ok\"}}\n",
            "\n",
            "{\"op_id\":7,\"client_id\":2,\"key\":\"k0\",\"invoke_ns\":15,\"complete_ns\":25,\"op\":{\"type\":\"Get\"},\"result\":{\"type\":\"Value\",\"value\":\"a\"}}\n",
        );
        let err = ValidatedGenericHistory::from_jsonl(dup, ModelKind::Kv)
            .expect_err("duplicate op_id must fail admission");
        match err {
            GenericHistoryError::Invalid(inv) => {
                assert_eq!(inv.line, Some(4));
                assert_eq!(inv.op_id, Some(7));
                assert!(inv.message.contains("already seen at line 2"), "{inv:?}");
            }
            other => panic!("expected Invalid, got {other:?}"),
        }

        // Empty snapshot is accepted at the library boundary with zero counts.
        reset();
        let empty = ValidatedGenericHistory::from_jsonl("  \n\t\n", ModelKind::Kv)
            .expect("library accepts empty history");
        assert_eq!(counts(), (1, 1, 0));
        assert!(empty.is_empty());
        assert_eq!(empty.completed_ops(), 0);
        assert_eq!(empty.key_count(), 0);
        assert_eq!(
            check_validated_generic_history(&empty),
            GenericLinearizabilityResult::Valid
        );

        // `validate_op` still reports `complete_ns < invoke_ns` before missing result after lifting the check.
        let reversed_missing = mk_op(9, 1, "k0", 50, Some(10), GenericOp::Get, None);
        let err = ValidatedGenericHistory::from_indexed_ops(
            vec![(3, reversed_missing)],
            ModelKind::Kv,
        )
        .expect_err("reversed timestamp without result must fail");
        assert_eq!(err.line, Some(3));
        assert!(err.message.contains("complete_ns < invoke_ns"), "{err:?}");

        // Valid `from_ops` rejects unvalidated input and keeps valid snapshots immutable.
        let raw_bad = vec![mk_op(
            1,
            1,
            "k0",
            20,
            Some(10),
            GenericOp::Get,
            Some(GenericResult::Value { value: None }),
        )];
        assert!(ValidatedGenericHistory::from_ops(raw_bad, ModelKind::Kv).is_err());

        // `parse` error returns `GenericHistoryError::Parse` with 1-based line number.
        let bad_json = "\n\n{bad}\n";
        assert!(matches!(
            ValidatedGenericHistory::from_jsonl(bad_json, ModelKind::Kv),
            Err(GenericHistoryError::Parse(msg)) if msg.contains("Line 3")
        ));
    }
}
