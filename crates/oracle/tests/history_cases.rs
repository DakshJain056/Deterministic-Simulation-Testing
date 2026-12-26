//! Deterministic corpus generators and checked-in fixture loaders for oracle differential tests.
//!
//! Kept strictly free of production search, pruning, and transition logic: valid histories are
//! constructed by picking an explicit execution timeline with independent sequential step rules,
//! and perturbed/random histories mix in edge cases such as equal timestamps, zero-length intervals,
//! `u64::MAX` completions, multi-key partitions, indeterminate writes, CAS chains, lock transitions,
//! counter bounds, and FIFO queue removals.

use oracle::{GenericOp, GenericResult, HistoryOp, ModelKind};
use raft_core::{KvCommand, KvResult, OpRecord};
use std::collections::BTreeMap;

/// Checked-in valid KV NDJSON example (`examples/sample_valid_kv.jsonl`).
pub const SAMPLE_VALID_KV_JSONL: &str = include_str!("../../../examples/sample_valid_kv.jsonl");
/// Checked-in buggy Lock NDJSON example (`examples/sample_buggy_lock.jsonl`).
pub const SAMPLE_BUGGY_LOCK_JSONL: &str = include_str!("../../../examples/sample_buggy_lock.jsonl");

/// A named test case pairing an identifier with V1 `OpRecord` entries.
#[derive(Debug, Clone)]
pub struct V1Case {
    pub name: String,
    pub ops: Vec<OpRecord>,
}

/// A named test case pairing an identifier and model with V2 `HistoryOp` entries.
#[derive(Debug, Clone)]
pub struct V2Case {
    pub name: String,
    pub model: ModelKind,
    pub ops: Vec<HistoryOp>,
}

/// Minimal deterministic PRNG (SplitMix64) so test generation has zero external RNG deps.
#[derive(Debug, Clone)]
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn range(&mut self, upper: usize) -> usize {
        debug_assert!(upper > 0);
        (self.next_u64() % (upper as u64)) as usize
    }

    fn chance(&mut self, num: u64, den: u64) -> bool {
        (self.next_u64() % den) < num
    }

    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.range(items.len())]
    }
}

/// Parses an NDJSON fixture directly with `serde_json` (independent of `oracle::parse_jsonl_history`).
pub fn parse_fixture_jsonl(raw: &str) -> Vec<HistoryOp> {
    raw.lines()
        .enumerate()
        .filter_map(|(idx, line)| {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                None
            } else {
                let op: HistoryOp = serde_json::from_str(trimmed)
                    .unwrap_or_else(|e| panic!("fixture line {} invalid JSON: {e}", idx + 1));
                Some(op)
            }
        })
        .collect()
}

pub fn load_sample_valid_kv() -> V2Case {
    V2Case {
        name: "fixture:sample_valid_kv".into(),
        model: ModelKind::Kv,
        ops: parse_fixture_jsonl(SAMPLE_VALID_KV_JSONL),
    }
}

pub fn load_sample_buggy_lock() -> V2Case {
    V2Case {
        name: "fixture:sample_buggy_lock".into(),
        model: ModelKind::Lock,
        ops: parse_fixture_jsonl(SAMPLE_BUGGY_LOCK_JSONL),
    }
}

fn gen_interval(rng: &mut Rng, lin_ns: u64, max_t: u64, equal_time_mode: bool) -> (u64, u64) {
    if equal_time_mode {
        let inv = if rng.chance(2, 3) {
            lin_ns
        } else {
            lin_ns.saturating_sub(rng.range(2) as u64)
        };
        let end = if rng.chance(2, 3) {
            lin_ns
        } else {
            lin_ns.saturating_add(rng.range(2) as u64).min(max_t)
        };
        return (inv, end.max(inv));
    }
    let back = rng.range(5) as u64;
    let fwd = rng.range(5) as u64;
    let inv = lin_ns.saturating_sub(back);
    let end = lin_ns.saturating_add(fwd).min(max_t);
    (inv, end.max(inv))
}

fn sample_key_names(rng: &mut Rng) -> Vec<&'static str> {
    let all = ["k0", "k1", "k2"];
    let count = match rng.range(10) {
        0..=5 => 1,
        6..=8 => 2,
        _ => 3,
    };
    all[..count].to_vec()
}

fn gen_v1_cmd(rng: &mut Rng, key: &str) -> KvCommand {
    let vals = ["v1", "v2", "v3"];
    match rng.range(3) {
        0 => KvCommand::Put {
            key: key.to_string(),
            value: (*rng.pick(&vals)).to_string(),
        },
        1 => KvCommand::Get {
            key: key.to_string(),
        },
        _ => {
            let expected = if rng.chance(1, 3) {
                None
            } else {
                Some((*rng.pick(&vals)).to_string())
            };
            KvCommand::Cas {
                key: key.to_string(),
                expected,
                new_value: (*rng.pick(&vals)).to_string(),
            }
        }
    }
}

/// Independent V1 transition used solely to construct synthetic execution timelines.
fn timeline_v1_step(state: &Option<String>, cmd: &KvCommand) -> (Option<String>, KvResult) {
    match cmd {
        KvCommand::Put { value, .. } => (Some(value.clone()), KvResult::Ok),
        KvCommand::Get { .. } => (state.clone(), KvResult::Value(state.clone())),
        KvCommand::Cas {
            expected,
            new_value,
            ..
        } => {
            if state == expected {
                (
                    Some(new_value.clone()),
                    KvResult::CasResult {
                        swapped: true,
                        current: Some(new_value.clone()),
                    },
                )
            } else {
                (
                    state.clone(),
                    KvResult::CasResult {
                        swapped: false,
                        current: state.clone(),
                    },
                )
            }
        }
    }
}

fn perturb_v1_result(rng: &mut Rng, cmd: &KvCommand, actual: &KvResult) -> KvResult {
    let vals = [None, Some("v1"), Some("v2"), Some("v3"), Some("ghost")];
    match (cmd, actual) {
        (KvCommand::Get { .. }, KvResult::Value(cur)) => {
            let pick = (*rng.pick(&vals)).map(str::to_string);
            if &pick == cur {
                KvResult::Value(Some("stale".into()))
            } else {
                KvResult::Value(pick)
            }
        }
        (
            KvCommand::Cas {
                expected,
                new_value,
                ..
            },
            KvResult::CasResult { swapped, current },
        ) => match rng.range(4) {
            0 => KvResult::CasResult {
                swapped: !swapped,
                current: current.clone(),
            },
            // Inject V2 pre-swap convention to ensure V1 catches pre- vs post-swap mismatch.
            1 if *swapped => KvResult::CasResult {
                swapped: true,
                current: expected.clone(),
            },
            2 => KvResult::CasResult {
                swapped: *swapped,
                current: (*rng.pick(&vals)).map(str::to_string),
            },
            _ => KvResult::CasResult {
                swapped: false,
                current: Some(new_value.clone()),
            },
        },
        _ => actual.clone(),
    }
}

fn random_v1_result(rng: &mut Rng, cmd: &KvCommand) -> KvResult {
    let vals = [None, Some("v1"), Some("v2"), Some("v3")];
    match cmd {
        KvCommand::Put { .. } => {
            if rng.chance(1, 10) {
                KvResult::NotLeader {
                    leader_hint: Some(rng.range(5) as u32),
                }
            } else {
                KvResult::Ok
            }
        }
        KvCommand::Get { .. } => match rng.range(10) {
            0 => KvResult::Error("timeout".into()),
            _ => KvResult::Value((*rng.pick(&vals)).map(str::to_string)),
        },
        KvCommand::Cas { .. } => KvResult::CasResult {
            swapped: rng.chance(1, 2),
            current: (*rng.pick(&vals)).map(str::to_string),
        },
    }
}

fn gen_v1_case_from_timeline(
    rng: &mut Rng,
    idx: usize,
    perturb: bool,
    equal_time: bool,
) -> (V1Case, V1Case) {
    let keys = sample_key_names(rng);
    let mut ops_valid = Vec::new();
    let mut ops_perturbed = Vec::new();
    let mut next_id = 1u64;
    let mut states: BTreeMap<String, Option<String>> = BTreeMap::new();
    let mut max_indet = 0usize;

    for key in keys {
        let len = 1 + rng.range(5); // 1..=5 ops per key keeps brute-force reference fast.
        let mut st = states.remove(key).unwrap_or(None);
        let mut key_ops = Vec::with_capacity(len);
        let max_t = if equal_time { 4u64 } else { 14u64 };

        for step in 0..len {
            let lin_ns = if equal_time {
                rng.range(3) as u64
            } else {
                (step as u64) * 2 + rng.range(3) as u64
            };
            let cmd = gen_v1_cmd(rng, key);
            let (inv, mut end) = gen_interval(rng, lin_ns, max_t, equal_time);
            if rng.chance(1, 20) && end == max_t {
                end = u64::MAX;
            }
            let can_indet = max_indet < 2 && rng.chance(1, 5);
            let (next_st, res) = timeline_v1_step(&st, &cmd);
            let is_non_linearized = rng.chance(1, 12);

            let (complete_ns, result) = if is_non_linearized {
                let err_res = if rng.chance(1, 2) {
                    KvResult::NotLeader {
                        leader_hint: if rng.chance(1, 2) { Some(1) } else { None },
                    }
                } else {
                    KvResult::Error("transient".into())
                };
                (Some(end), Some(err_res))
            } else if can_indet && !matches!(cmd, KvCommand::Get { .. }) {
                max_indet += 1;
                if rng.chance(1, 2) {
                    st = next_st; // Delayed/committed indeterminate write.
                }
                (None, None)
            } else {
                st = next_st;
                (Some(end), Some(res))
            };

            let op = OpRecord {
                op_id: next_id,
                client_id: 1 + rng.range(4) as u64,
                key: key.to_string(),
                invoke_ns: inv,
                complete_ns,
                cmd,
                result,
            };
            next_id += 1;
            key_ops.push(op);
        }
        states.insert(key.to_string(), st);
        ops_valid.extend(key_ops.clone());
        ops_perturbed.extend(key_ops);
    }

    if perturb && !ops_perturbed.is_empty() {
        let candidates: Vec<usize> = ops_perturbed
            .iter()
            .enumerate()
            .filter_map(|(i, op)| match (&op.complete_ns, &op.result) {
                (Some(_), Some(KvResult::Value(_) | KvResult::CasResult { .. })) => Some(i),
                _ => None,
            })
            .collect();
        if !candidates.is_empty() {
            let target = *rng.pick(&candidates);
            if let Some(actual) = ops_perturbed[target].result.clone() {
                let cmd = ops_perturbed[target].cmd.clone();
                ops_perturbed[target].result = Some(perturb_v1_result(rng, &cmd, &actual));
            }
        }
    }

    (
        V1Case {
            name: format!("v1_valid_{idx}"),
            ops: ops_valid,
        },
        V1Case {
            name: format!("v1_pair_{idx}"),
            ops: ops_perturbed,
        },
    )
}

fn gen_v1_random_case(rng: &mut Rng, idx: usize) -> V1Case {
    let keys = sample_key_names(rng);
    let mut ops = Vec::new();
    let mut next_id = 1u64;
    for key in keys {
        let len = 1 + rng.range(5);
        let mut indet = 0usize;
        for _ in 0..len {
            let inv = rng.range(6) as u64;
            let end = inv + rng.range(5) as u64;
            let cmd = gen_v1_cmd(rng, key);
            let (complete_ns, result) = if indet < 2 && rng.chance(1, 5) {
                indet += 1;
                (None, None)
            } else {
                (Some(end), Some(random_v1_result(rng, &cmd)))
            };
            ops.push(OpRecord {
                op_id: next_id,
                client_id: 1 + rng.range(3) as u64,
                key: key.to_string(),
                invoke_ns: inv,
                complete_ns,
                cmd,
                result,
            });
            next_id += 1;
        }
    }
    V1Case {
        name: format!("v1_rand_{idx}"),
        ops,
    }
}

/// Generates deterministic V1 cases (`>= 2,400`, including valid/perturbed pairs and random histories).
pub fn generate_v1_cases() -> Vec<V1Case> {
    let mut rng = Rng::new(0xC0A5_0001_2026_0028);
    let mut cases = build_targeted_v1_cases();
    for i in 0..900 {
        let (valid, pair) = gen_v1_case_from_timeline(&mut rng, i, true, i % 4 == 0);
        cases.push(valid);
        cases.push(pair);
    }
    for i in 0..600 {
        cases.push(gen_v1_random_case(&mut rng, i));
    }
    cases
}

/// Targeted V1 edge cases including post-swap CAS chains, `u64::MAX`, equal times, and `NotLeader`.
pub fn build_targeted_v1_cases() -> Vec<V1Case> {
    let mk = |op_id, key: &str, invoke_ns, complete_ns, cmd, result| OpRecord {
        op_id,
        client_id: 1 + (op_id % 3),
        key: key.to_string(),
        invoke_ns,
        complete_ns,
        cmd,
        result,
    };
    let put = |k: &str, v: &str| KvCommand::Put {
        key: k.into(),
        value: v.into(),
    };
    let get = |k: &str| KvCommand::Get { key: k.into() };
    let cas = |k: &str, exp: Option<&str>, new_v: &str| KvCommand::Cas {
        key: k.into(),
        expected: exp.map(str::to_string),
        new_value: new_v.into(),
    };

    vec![
        // V1 post-swap CAS succeeds (paired with pre-swap failure below).
        V1Case {
            name: "v1_target_cas_post_swap_valid".into(),
            ops: vec![
                mk(1, "k0", 1, Some(2), put("k0", "v1"), Some(KvResult::Ok)),
                mk(
                    2,
                    "k0",
                    3,
                    Some(5),
                    cas("k0", Some("v1"), "v2"),
                    Some(KvResult::CasResult {
                        swapped: true,
                        current: Some("v2".into()),
                    }),
                ),
                mk(
                    3,
                    "k0",
                    6,
                    Some(7),
                    get("k0"),
                    Some(KvResult::Value(Some("v2".into()))),
                ),
            ],
        },
        V1Case {
            name: "v1_target_cas_pre_swap_rejected".into(),
            ops: vec![
                mk(1, "k0", 1, Some(2), put("k0", "v1"), Some(KvResult::Ok)),
                mk(
                    2,
                    "k0",
                    3,
                    Some(5),
                    cas("k0", Some("v1"), "v2"),
                    Some(KvResult::CasResult {
                        swapped: true,
                        current: Some("v1".into()),
                    }),
                ),
            ],
        },
        // Indeterminate Put observed solely via swapping CAS's `expected` field (GOTCHA-008).
        V1Case {
            name: "v1_target_indet_put_seen_by_cas_chain".into(),
            ops: vec![
                mk(1, "k0", 1, None, put("k0", "v1"), None),
                mk(
                    2,
                    "k0",
                    2,
                    Some(4),
                    cas("k0", Some("v1"), "v2"),
                    Some(KvResult::CasResult {
                        swapped: true,
                        current: Some("v2".into()),
                    }),
                ),
                mk(
                    3,
                    "k0",
                    3,
                    Some(6),
                    cas("k0", Some("v2"), "v3"),
                    Some(KvResult::CasResult {
                        swapped: true,
                        current: Some("v3".into()),
                    }),
                ),
                mk(
                    4,
                    "k0",
                    7,
                    Some(8),
                    get("k0"),
                    Some(KvResult::Value(Some("v3".into()))),
                ),
            ],
        },
        // Indeterminate read is ignored even when overlapping writes.
        V1Case {
            name: "v1_target_indet_get_and_not_leader".into(),
            ops: vec![
                mk(1, "k0", 0, None, get("k0"), None),
                mk(
                    2,
                    "k0",
                    0,
                    Some(5),
                    put("k0", "a"),
                    Some(KvResult::NotLeader { leader_hint: Some(2) }),
                ),
                mk(
                    3,
                    "k0",
                    1,
                    Some(3),
                    get("k0"),
                    Some(KvResult::Error("down".into())),
                ),
                mk(4, "k0", 4, Some(4), get("k0"), Some(KvResult::Value(None))),
            ],
        },
        // Zero-length touching intervals and u64::MAX impossible read.
        V1Case {
            name: "v1_target_zero_len_touching_valid".into(),
            ops: vec![
                mk(1, "k0", 5, Some(5), put("k0", "a"), Some(KvResult::Ok)),
                mk(2, "k0", 5, Some(5), get("k0"), Some(KvResult::Value(Some("a".into())))),
                mk(3, "k0", 5, Some(5), get("k0"), Some(KvResult::Value(None))),
            ],
        },
        V1Case {
            name: "v1_target_u64_max_impossible_read".into(),
            ops: vec![mk(
                1,
                "k0",
                0,
                Some(u64::MAX),
                get("k0"),
                Some(KvResult::Value(Some("ghost".into()))),
            )],
        },
        // Multi-key where k0 is valid and k1 violates.
        V1Case {
            name: "v1_target_multi_key_second_fails".into(),
            ops: vec![
                mk(1, "k0", 1, Some(2), put("k0", "x"), Some(KvResult::Ok)),
                mk(2, "k0", 3, Some(4), get("k0"), Some(KvResult::Value(Some("x".into())))),
                mk(3, "k1", 1, Some(2), put("k1", "y"), Some(KvResult::Ok)),
                mk(4, "k1", 3, Some(4), get("k1"), Some(KvResult::Value(None))),
            ],
        },
        // Delayed indeterminate write can either commit or be omitted (ABA CAS chain).
        V1Case {
            name: "v1_target_aba_indet_cas_valid".into(),
            ops: vec![
                mk(1, "k0", 0, None, put("k0", "a"), None),
                mk(2, "k0", 1, None, cas("k0", Some("a"), "b"), None),
                mk(
                    3,
                    "k0",
                    2,
                    Some(4),
                    cas("k0", Some("b"), "a"),
                    Some(KvResult::CasResult {
                        swapped: true,
                        current: Some("a".into()),
                    }),
                ),
                mk(4, "k0", 5, Some(6), get("k0"), Some(KvResult::Value(Some("a".into())))),
            ],
        },
    ]
}

#[derive(Debug, Clone)]
enum GenState {
    Opt(Option<String>),
    Cnt(i64),
    Que(Vec<String>),
}

impl GenState {
    fn initial(model: ModelKind) -> Self {
        match model {
            ModelKind::Kv | ModelKind::Register | ModelKind::Lock => Self::Opt(None),
            ModelKind::Counter => Self::Cnt(0),
            ModelKind::Queue => Self::Que(Vec::new()),
        }
    }
}

fn gen_v2_op(rng: &mut Rng, model: ModelKind) -> GenericOp {
    let vals = ["a", "b", "c"];
    let owners = ["w1", "w2"];
    let items = ["x", "y", "z"];
    match model {
        ModelKind::Kv => match rng.range(4) {
            0 => GenericOp::Put {
                value: (*rng.pick(&vals)).to_string(),
            },
            1 => GenericOp::Get,
            2 => GenericOp::Delete,
            _ => GenericOp::Cas {
                expected: if rng.chance(1, 3) {
                    None
                } else {
                    Some((*rng.pick(&vals)).to_string())
                },
                new_value: (*rng.pick(&vals)).to_string(),
            },
        },
        ModelKind::Register => match rng.range(2) {
            0 => GenericOp::Put {
                value: (*rng.pick(&vals)).to_string(),
            },
            _ => GenericOp::Get,
        },
        ModelKind::Lock => match rng.range(3) {
            0 => GenericOp::Acquire {
                owner: (*rng.pick(&owners)).to_string(),
            },
            1 => GenericOp::Release {
                owner: (*rng.pick(&owners)).to_string(),
            },
            _ => GenericOp::CurrentOwner,
        },
        ModelKind::Counter => match rng.range(3) {
            0 | 1 => {
                let deltas = [-2i64, -1, 0, 1, 2, 5];
                GenericOp::Inc {
                    delta: *rng.pick(&deltas),
                }
            }
            _ => GenericOp::ReadCounter,
        },
        ModelKind::Queue => match rng.range(2) {
            0 => GenericOp::Enqueue {
                item: (*rng.pick(&items)).to_string(),
            },
            _ => GenericOp::Dequeue,
        },
    }
}

fn gen_v2_is_mutating(op: &GenericOp) -> bool {
    !matches!(
        op,
        GenericOp::Get | GenericOp::CurrentOwner | GenericOp::ReadCounter
    )
}

/// Independent V2 transition used solely to construct synthetic execution timelines.
fn timeline_v2_step(model: ModelKind, state: &GenState, op: &GenericOp) -> Option<(GenState, GenericResult)> {
    match (model, state, op) {
        (ModelKind::Kv, GenState::Opt(_), GenericOp::Put { value })
        | (ModelKind::Register, GenState::Opt(_), GenericOp::Put { value }) => {
            Some((GenState::Opt(Some(value.clone())), GenericResult::Ok))
        }
        (ModelKind::Kv, GenState::Opt(cur), GenericOp::Get)
        | (ModelKind::Register, GenState::Opt(cur), GenericOp::Get) => {
            Some((GenState::Opt(cur.clone()), GenericResult::Value { value: cur.clone() }))
        }
        (ModelKind::Kv, GenState::Opt(_), GenericOp::Delete) => {
            Some((GenState::Opt(None), GenericResult::Ok))
        }
        (
            ModelKind::Kv,
            GenState::Opt(cur),
            GenericOp::Cas {
                expected,
                new_value,
            },
        ) => {
            // V2 pre-swap `compareAndExchange`.
            if cur == expected {
                Some((
                    GenState::Opt(Some(new_value.clone())),
                    GenericResult::CasResult {
                        swapped: true,
                        current: cur.clone(),
                    },
                ))
            } else {
                Some((
                    GenState::Opt(cur.clone()),
                    GenericResult::CasResult {
                        swapped: false,
                        current: cur.clone(),
                    },
                ))
            }
        }
        (ModelKind::Lock, GenState::Opt(cur), GenericOp::Acquire { owner }) => {
            if cur.is_none() || cur.as_deref() == Some(owner.as_str()) {
                Some((
                    GenState::Opt(Some(owner.clone())),
                    GenericResult::Bool { ok: true },
                ))
            } else {
                Some((GenState::Opt(cur.clone()), GenericResult::Bool { ok: false }))
            }
        }
        (ModelKind::Lock, GenState::Opt(cur), GenericOp::Release { owner }) => {
            if cur.as_deref() == Some(owner.as_str()) {
                Some((GenState::Opt(None), GenericResult::Bool { ok: true }))
            } else {
                Some((GenState::Opt(cur.clone()), GenericResult::Bool { ok: false }))
            }
        }
        (ModelKind::Lock, GenState::Opt(cur), GenericOp::CurrentOwner) => {
            Some((GenState::Opt(cur.clone()), GenericResult::Owner { owner: cur.clone() }))
        }
        (ModelKind::Counter, GenState::Cnt(cur), GenericOp::Inc { delta }) => {
            let next = cur.checked_add(*delta)?;
            Some((GenState::Cnt(next), GenericResult::Int { value: next }))
        }
        (ModelKind::Counter, GenState::Cnt(cur), GenericOp::ReadCounter) => {
            Some((GenState::Cnt(*cur), GenericResult::Int { value: *cur }))
        }
        (ModelKind::Queue, GenState::Que(q), GenericOp::Enqueue { item }) => {
            let mut next = q.clone();
            next.push(item.clone());
            Some((GenState::Que(next), GenericResult::Ok))
        }
        (ModelKind::Queue, GenState::Que(q), GenericOp::Dequeue) => {
            let mut next = q.clone();
            let item = if next.is_empty() {
                None
            } else {
                Some(next.remove(0))
            };
            Some((GenState::Que(next), GenericResult::Item { item }))
        }
        _ => None,
    }
}

fn perturb_v2_result(rng: &mut Rng, op: &GenericOp, actual: &GenericResult) -> GenericResult {
    let vals = [None, Some("a"), Some("b"), Some("c"), Some("ghost")];
    let owners = [None, Some("w1"), Some("w2"), Some("w3")];
    let items = [None, Some("x"), Some("y"), Some("z"), Some("phantom")];
    match (op, actual) {
        (GenericOp::Get, GenericResult::Value { value }) => {
            let alt = (*rng.pick(&vals)).map(str::to_string);
            GenericResult::Value {
                value: if &alt == value {
                    Some("stale".into())
                } else {
                    alt
                },
            }
        }
        (GenericOp::Cas { new_value, .. }, GenericResult::CasResult { swapped, current }) => {
            match rng.range(3) {
                0 => GenericResult::CasResult {
                    swapped: !swapped,
                    current: current.clone(),
                },
                // Inject V1 post-swap convention to ensure V2 catches post- vs pre-swap mismatch.
                1 if *swapped => GenericResult::CasResult {
                    swapped: true,
                    current: Some(new_value.clone()),
                },
                _ => GenericResult::CasResult {
                    swapped: *swapped,
                    current: (*rng.pick(&vals)).map(str::to_string),
                },
            }
        }
        (GenericOp::Acquire { .. } | GenericOp::Release { .. }, GenericResult::Bool { ok }) => {
            GenericResult::Bool { ok: !ok }
        }
        (GenericOp::CurrentOwner, GenericResult::Owner { owner }) => {
            let alt = (*rng.pick(&owners)).map(str::to_string);
            GenericResult::Owner {
                owner: if &alt == owner {
                    Some("w9".into())
                } else {
                    alt
                },
            }
        }
        (GenericOp::Inc { .. } | GenericOp::ReadCounter, GenericResult::Int { value }) => {
            let shift = if rng.chance(1, 2) { 1 } else { -1 };
            GenericResult::Int {
                value: value.saturating_add(shift),
            }
        }
        (GenericOp::Dequeue, GenericResult::Item { item }) => {
            let alt = (*rng.pick(&items)).map(str::to_string);
            GenericResult::Item {
                item: if &alt == item {
                    Some("wrong".into())
                } else {
                    alt
                },
            }
        }
        _ => actual.clone(),
    }
}

fn random_v2_result(rng: &mut Rng, op: &GenericOp) -> GenericResult {
    let vals = [None, Some("a"), Some("b"), Some("c")];
    let owners = [None, Some("w1"), Some("w2")];
    let items = [None, Some("x"), Some("y"), Some("z")];
    let ints = [-3i64, -1, 0, 1, 2, 3, 5];
    match op {
        GenericOp::Put { .. } | GenericOp::Delete | GenericOp::Enqueue { .. } => GenericResult::Ok,
        GenericOp::Get => GenericResult::Value {
            value: (*rng.pick(&vals)).map(str::to_string),
        },
        GenericOp::Cas { .. } => GenericResult::CasResult {
            swapped: rng.chance(1, 2),
            current: (*rng.pick(&vals)).map(str::to_string),
        },
        GenericOp::Acquire { .. } | GenericOp::Release { .. } => GenericResult::Bool {
            ok: rng.chance(1, 2),
        },
        GenericOp::CurrentOwner => GenericResult::Owner {
            owner: (*rng.pick(&owners)).map(str::to_string),
        },
        GenericOp::Inc { .. } | GenericOp::ReadCounter => GenericResult::Int {
            value: *rng.pick(&ints),
        },
        GenericOp::Dequeue => GenericResult::Item {
            item: (*rng.pick(&items)).map(str::to_string),
        },
    }
}

fn gen_v2_pair(rng: &mut Rng, model: ModelKind, idx: usize, equal_time: bool) -> (V2Case, V2Case) {
    let keys = sample_key_names(rng);
    let mut ops_valid = Vec::new();
    let mut ops_perturbed = Vec::new();
    let mut next_id = 1u64;

    for key in keys {
        let len = 1 + rng.range(5); // 1..=5 ops per key.
        let mut st = GenState::initial(model);
        let mut indet = 0usize;
        let max_t = if equal_time { 4u64 } else { 14u64 };

        for step in 0..len {
            let lin_ns = if equal_time {
                rng.range(3) as u64
            } else {
                (step as u64) * 2 + rng.range(3) as u64
            };
            let op_kind = gen_v2_op(rng, model);
            let Some((next_st, res)) = timeline_v2_step(model, &st, &op_kind) else {
                continue;
            };
            let (inv, mut end) = gen_interval(rng, lin_ns, max_t, equal_time);
            if rng.chance(1, 25) && end == max_t {
                end = u64::MAX;
            }
            let (complete_ns, result) = if indet < 2 && rng.chance(1, 4) {
                indet += 1;
                if gen_v2_is_mutating(&op_kind) && rng.chance(1, 2) {
                    st = next_st;
                }
                (None, None)
            } else {
                st = next_st;
                (Some(end), Some(res))
            };
            let rec = HistoryOp {
                op_id: next_id,
                client_id: 1 + rng.range(4) as u64,
                key: key.to_string(),
                invoke_ns: inv,
                complete_ns,
                op: op_kind,
                result,
            };
            next_id += 1;
            ops_valid.push(rec.clone());
            ops_perturbed.push(rec);
        }
    }

    let perturb_candidates: Vec<usize> = ops_perturbed
        .iter()
        .enumerate()
        .filter_map(|(i, op)| match (&op.complete_ns, &op.result) {
            (
                Some(_),
                Some(
                    GenericResult::Value { .. }
                    | GenericResult::CasResult { .. }
                    | GenericResult::Bool { .. }
                    | GenericResult::Owner { .. }
                    | GenericResult::Int { .. }
                    | GenericResult::Item { .. },
                ),
            ) => Some(i),
            _ => None,
        })
        .collect();
    if !perturb_candidates.is_empty() {
        let target = *rng.pick(&perturb_candidates);
        let op_kind = ops_perturbed[target].op.clone();
        if let Some(actual) = ops_perturbed[target].result.clone() {
            ops_perturbed[target].result = Some(perturb_v2_result(rng, &op_kind, &actual));
        }
    }

    (
        V2Case {
            name: format!("{}_valid_{idx}", model.as_str()),
            model,
            ops: ops_valid,
        },
        V2Case {
            name: format!("{}_pair_{idx}", model.as_str()),
            model,
            ops: ops_perturbed,
        },
    )
}

fn gen_v2_random(rng: &mut Rng, model: ModelKind, idx: usize) -> V2Case {
    let keys = sample_key_names(rng);
    let mut ops = Vec::new();
    let mut next_id = 1u64;
    for key in keys {
        let len = 1 + rng.range(5);
        let mut indet = 0usize;
        for _ in 0..len {
            let inv = rng.range(6) as u64;
            let end = inv + rng.range(5) as u64;
            let op_kind = gen_v2_op(rng, model);
            let (complete_ns, result) = if indet < 2 && rng.chance(1, 5) {
                indet += 1;
                (None, None)
            } else {
                (Some(end), Some(random_v2_result(rng, &op_kind)))
            };
            ops.push(HistoryOp {
                op_id: next_id,
                client_id: 1 + rng.range(3) as u64,
                key: key.to_string(),
                invoke_ns: inv,
                complete_ns,
                op: op_kind,
                result,
            });
            next_id += 1;
        }
    }
    V2Case {
        name: format!("{}_rand_{idx}", model.as_str()),
        model,
        ops,
    }
}

/// Generates `>= 2,000` deterministic small histories for a single V2 model.
pub fn generate_v2_cases_for_model(model: ModelKind) -> Vec<V2Case> {
    let salt: u64 = match model {
        ModelKind::Kv => 1,
        ModelKind::Register => 2,
        ModelKind::Lock => 3,
        ModelKind::Counter => 4,
        ModelKind::Queue => 5,
    };
    let mut rng = Rng::new(0xD280_0000_0000_0000 ^ salt.wrapping_mul(0x9E37_79B9_7F4A_7C15));
    let mut cases = Vec::with_capacity(2_100);
    for i in 0..750 {
        let (valid, pair) = gen_v2_pair(&mut rng, model, i, i % 4 == 0);
        cases.push(valid);
        cases.push(pair);
    }
    for i in 0..600 {
        cases.push(gen_v2_random(&mut rng, model, i));
    }
    cases
}

/// Generates deterministic V2 cases across all 5 models plus targeted cases and repo fixtures.
pub fn generate_all_v2_cases() -> Vec<V2Case> {
    let mut all = build_targeted_v2_cases();
    all.push(load_sample_valid_kv());
    all.push(load_sample_buggy_lock());
    for model in [
        ModelKind::Kv,
        ModelKind::Register,
        ModelKind::Lock,
        ModelKind::Counter,
        ModelKind::Queue,
    ] {
        all.extend(generate_v2_cases_for_model(model));
    }
    all
}

/// Targeted V2 edge cases covering pre-swap CAS, deletes, lock re-entrancy, counter overflow, and FIFO queues.
pub fn build_targeted_v2_cases() -> Vec<V2Case> {
    let mk = |op_id, key: &str, invoke_ns, complete_ns, op, result| HistoryOp {
        op_id,
        client_id: 1 + (op_id % 3),
        key: key.to_string(),
        invoke_ns,
        complete_ns,
        op,
        result,
    };
    let put = |v: &str| GenericOp::Put { value: v.into() };
    let cas = |exp: Option<&str>, new_v: &str| GenericOp::Cas {
        expected: exp.map(str::to_string),
        new_value: new_v.into(),
    };

    vec![
        // V2 pre-swap CAS accepts pre-swap current and rejects V1 post-swap current.
        V2Case {
            name: "v2_target_kv_cas_pre_swap_valid".into(),
            model: ModelKind::Kv,
            ops: vec![
                mk(1, "k0", 1, Some(2), put("v1"), Some(GenericResult::Ok)),
                mk(
                    2,
                    "k0",
                    3,
                    Some(5),
                    cas(Some("v1"), "v2"),
                    Some(GenericResult::CasResult {
                        swapped: true,
                        current: Some("v1".into()),
                    }),
                ),
                mk(
                    3,
                    "k0",
                    6,
                    Some(7),
                    GenericOp::Get,
                    Some(GenericResult::Value {
                        value: Some("v2".into()),
                    }),
                ),
            ],
        },
        V2Case {
            name: "v2_target_kv_cas_post_swap_rejected".into(),
            model: ModelKind::Kv,
            ops: vec![
                mk(1, "k0", 1, Some(2), put("v1"), Some(GenericResult::Ok)),
                mk(
                    2,
                    "k0",
                    3,
                    Some(5),
                    cas(Some("v1"), "v2"),
                    Some(GenericResult::CasResult {
                        swapped: true,
                        current: Some("v2".into()),
                    }),
                ),
            ],
        },
        // Indeterminate Delete followed by Get(None) must be accepted.
        V2Case {
            name: "v2_target_kv_indet_delete_valid".into(),
            model: ModelKind::Kv,
            ops: vec![
                mk(1, "k0", 0, Some(1), put("v1"), Some(GenericResult::Ok)),
                mk(2, "k0", 2, None, GenericOp::Delete, None),
                mk(
                    3,
                    "k0",
                    3,
                    Some(4),
                    GenericOp::Get,
                    Some(GenericResult::Value { value: None }),
                ),
            ],
        },
        // Re-entrant lock acquire/release semantics.
        V2Case {
            name: "v2_target_lock_reentrant_valid".into(),
            model: ModelKind::Lock,
            ops: vec![
                mk(
                    1,
                    "lk",
                    1,
                    Some(2),
                    GenericOp::Acquire { owner: "A".into() },
                    Some(GenericResult::Bool { ok: true }),
                ),
                mk(
                    2,
                    "lk",
                    3,
                    Some(4),
                    GenericOp::Acquire { owner: "A".into() },
                    Some(GenericResult::Bool { ok: true }),
                ),
                mk(
                    3,
                    "lk",
                    5,
                    Some(6),
                    GenericOp::Release { owner: "B".into() },
                    Some(GenericResult::Bool { ok: false }),
                ),
                mk(
                    4,
                    "lk",
                    7,
                    Some(8),
                    GenericOp::CurrentOwner,
                    Some(GenericResult::Owner {
                        owner: Some("A".into()),
                    }),
                ),
                mk(
                    5,
                    "lk",
                    9,
                    Some(10),
                    GenericOp::Release { owner: "A".into() },
                    Some(GenericResult::Bool { ok: true }),
                ),
            ],
        },
        // Counter overflow guard: indeterminate +1 past i64::MAX can be skipped; completed wrap fails.
        V2Case {
            name: "v2_target_counter_indet_overflow_skippable".into(),
            model: ModelKind::Counter,
            ops: vec![
                mk(
                    1,
                    "c0",
                    0,
                    Some(1),
                    GenericOp::Inc { delta: i64::MAX },
                    Some(GenericResult::Int { value: i64::MAX }),
                ),
                mk(2, "c0", 2, None, GenericOp::Inc { delta: 1 }, None),
                mk(
                    3,
                    "c0",
                    3,
                    Some(4),
                    GenericOp::ReadCounter,
                    Some(GenericResult::Int { value: i64::MAX }),
                ),
            ],
        },
        V2Case {
            name: "v2_target_counter_completed_overflow_rejected".into(),
            model: ModelKind::Counter,
            ops: vec![
                mk(
                    1,
                    "c0",
                    0,
                    Some(1),
                    GenericOp::Inc { delta: i64::MAX },
                    Some(GenericResult::Int { value: i64::MAX }),
                ),
                mk(
                    2,
                    "c0",
                    2,
                    Some(3),
                    GenericOp::Inc { delta: 1 },
                    Some(GenericResult::Int { value: i64::MIN }),
                ),
            ],
        },
        // FIFO queue ordering vs LIFO violation and indeterminate enqueue removal.
        V2Case {
            name: "v2_target_queue_fifo_valid".into(),
            model: ModelKind::Queue,
            ops: vec![
                mk(
                    1,
                    "q0",
                    0,
                    Some(1),
                    GenericOp::Enqueue { item: "x".into() },
                    Some(GenericResult::Ok),
                ),
                mk(
                    2,
                    "q0",
                    2,
                    Some(3),
                    GenericOp::Enqueue { item: "y".into() },
                    Some(GenericResult::Ok),
                ),
                mk(
                    3,
                    "q0",
                    4,
                    Some(5),
                    GenericOp::Dequeue,
                    Some(GenericResult::Item {
                        item: Some("x".into()),
                    }),
                ),
                mk(
                    4,
                    "q0",
                    6,
                    Some(7),
                    GenericOp::Dequeue,
                    Some(GenericResult::Item {
                        item: Some("y".into()),
                    }),
                ),
                mk(
                    5,
                    "q0",
                    8,
                    Some(9),
                    GenericOp::Dequeue,
                    Some(GenericResult::Item { item: None }),
                ),
            ],
        },
        V2Case {
            name: "v2_target_queue_lifo_rejected".into(),
            model: ModelKind::Queue,
            ops: vec![
                mk(
                    1,
                    "q0",
                    0,
                    Some(1),
                    GenericOp::Enqueue { item: "x".into() },
                    Some(GenericResult::Ok),
                ),
                mk(
                    2,
                    "q0",
                    2,
                    Some(3),
                    GenericOp::Enqueue { item: "y".into() },
                    Some(GenericResult::Ok),
                ),
                mk(
                    3,
                    "q0",
                    4,
                    Some(5),
                    GenericOp::Dequeue,
                    Some(GenericResult::Item {
                        item: Some("y".into()),
                    }),
                ),
            ],
        },
        V2Case {
            name: "v2_target_queue_indet_enqueue_consumed".into(),
            model: ModelKind::Queue,
            ops: vec![
                mk(
                    1,
                    "q0",
                    0,
                    None,
                    GenericOp::Enqueue { item: "delayed".into() },
                    None,
                ),
                mk(
                    2,
                    "q0",
                    1,
                    Some(2),
                    GenericOp::Dequeue,
                    Some(GenericResult::Item {
                        item: Some("delayed".into()),
                    }),
                ),
                mk(
                    3,
                    "q0",
                    3,
                    Some(4),
                    GenericOp::Dequeue,
                    Some(GenericResult::Item { item: None }),
                ),
            ],
        },
        // Indeterminate Register read is ignored; equal-time u64::MAX read checked strictly.
        V2Case {
            name: "v2_target_register_u64_max_rejected".into(),
            model: ModelKind::Register,
            ops: vec![
                mk(1, "r0", 0, None, GenericOp::Get, None),
                mk(
                    2,
                    "r0",
                    0,
                    Some(u64::MAX),
                    GenericOp::Get,
                    Some(GenericResult::Value {
                        value: Some("ghost".into()),
                    }),
                ),
            ],
        },
    ]
}

#[test]
fn generators_are_deterministic_and_meet_minimum_counts() {
    let v1_a = generate_v1_cases();
    let v1_b = generate_v1_cases();
    assert!(v1_a.len() >= 2_400, "got {} V1 cases", v1_a.len());
    assert_eq!(v1_a.len(), v1_b.len());
    assert_eq!(v1_a[0].ops, v1_b[0].ops);
    assert_eq!(v1_a[v1_a.len() - 1].ops, v1_b[v1_b.len() - 1].ops);

    for model in [
        ModelKind::Kv,
        ModelKind::Register,
        ModelKind::Lock,
        ModelKind::Counter,
        ModelKind::Queue,
    ] {
        let a = generate_v2_cases_for_model(model);
        let b = generate_v2_cases_for_model(model);
        assert!(a.len() >= 2_000, "{model:?} got {} cases", a.len());
        assert_eq!(a.len(), b.len());
        assert_eq!(a[0].ops, b[0].ops);
        assert_eq!(a[a.len() - 1].ops, b[b.len() - 1].ops);
    }

    assert_eq!(load_sample_valid_kv().ops.len(), 5);
    assert_eq!(load_sample_buggy_lock().ops.len(), 9);
    assert!(!build_targeted_v1_cases().is_empty());
    assert!(!build_targeted_v2_cases().is_empty());
    assert!(generate_all_v2_cases().len() >= 10_000);
}
