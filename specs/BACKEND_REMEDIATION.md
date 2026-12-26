# Backend remediation plan for chaos-sim

**Planning only · 26 December 2026 · audited revision `56fd038` · T21–T68 proposed**

Start with **T21** to preserve the evidence, then **T22** to specify compatibility. The first behavioral fixes are **T23–T26**. Until those gates pass, a passing proxy run or a failing oracle alone is insufficient release evidence. Cross-target replay and the remaining P0 tickets also block new public correctness claims.

This document consolidates two reviews. It does not activate tickets, change public contracts, alter existing DONE records or authorize releases. The UI, HTML layout, canvas, browser interaction, hosting and sample presentation are deferred. Trace data, machine-readable verdicts and execution of the actual WASM engine are backend responsibilities.

## How to use the queue

- Work one ticket at a time. Follow [board order](STATUS.md#backend-queue), including the [quality interlude](BACKEND_ROADMAP.md#quality-interlude) after T27. The board and cards supersede the original sequence. The prerequisite list identifies hard dependencies, so an eligible P0 can move earlier. T63 is conditional on shipping log compaction. All other tickets are planned. A pass closes only when its required tickets meet their individual gates.
- The scopes below are repository-relative proposed file lists, including proposed new files. Before execution, copy the selected scope, applicable gate and regression into its own `specs/tickets/TNN.md`. Include that ticket, `specs/STATUS.md` and the three required memory documents in its administrative scope. Resolve the current AGENTS ticket range in T21. Keep changes outside the active scope out of the patch.
- Read `docs/memory/WORKAROUNDS_AND_GOTCHAS.md`, the last two handovers, `docs/memory/DECISIONS.md`, `specs/contracts.md` and applicable V2 contracts before implementation. Document required contract changes, ADR and compatibility strategy before the producer changes. If a ticket uncovers a new public change, extend the contract decision first. Avoid silent migrations.
- Every ticket owns one observable outcome. First reproduce the old behavior, retain the smallest input and turn it into a regression in that same ticket. For source-only risks, establish a failing scenario before changing behavior. If the behavior is sound, retain the regression and record why. No ticket closes on intentionally broken tests. If the same failure repeats twice without progress, use the repository’s debug-stuck protocol.
- Keep Raft pure and deterministic. No I/O, wall clock, scheduling threads or async runtime in the core. Use ordered collections, explicit virtual time and deterministic seeded streams. Budget by logical work inside deterministic code. Keep timeouts for real processes and test harnesses outside.
- All gates are **future acceptance criteria**. No checks in this plan imply a new passing implementation. The proposed limits and run counts below are planning choices. Record deviations with their rationale before execution.

### Proposed verdict contract

| Exit | Meaning | Required behavior |
|---|---|---|
| 0 | Verified success | Required work ran, coverage was sufficient, all required checks concluded and cleanup succeeded. An explicit expected-failure test can pass only if the expected witness was observed. |
| 1 | Proven violation or unmet test expectation | Preserve distinct machine-readable reasons. Count only an actual conclusive witness as a mutation kill. |
| 2 | Invalid input or configuration | Include key, operation and line when known. Validate all records before searching. |
| 3 | Inconclusive | Report state or memory exhaustion, cancellation or insufficient coverage separately from a proof. |
| 4 | Infrastructure failure | Startup, session ownership, failed workload, artifact I/O, unexpected child exit or cleanup error. |
| 130 | User interrupt | Reap managed children and retain interruption evidence. |

Keep per-check results even if the overall exit is unsuccessful. A failed session cannot be certified by a valid partial history. In a well-formed complete session a proven violating partition remains a violation even if another partition is inconclusive. The overall coverage still shows the incomplete check. A diagnostic-only mode must identify itself separately from a CI verdict.

## Audit evidence to preserve

These measurements come from the two prior reviews of the same revision. They are regression anchors, not results of the proposed work.

| Evidence | Historical observation |
|---|---|
| Native baseline | 88 workspace tests. Seed 42 apocalypse 30s produced 8,404 recorded events, trace digest `00160bd3cd3e36e04a985c4ca6bbddb8379178160b17c0d420bf3a05c08a3fe9` and kernel digest `2dbf49fbdb6f83331a6e4d86210985621bc3961f7dfcd32cfa438831eedda666`. |
| Executed WASM | Same input produced 9,432 recorded events and digest `e1aa6875a6fe0a83903b6212d7abbd99639ec9c38d06e8d9c47813888a6c6104`. First command differed. Two of five published Apocalypse mutation failures and the separate Partition Storm example disappeared. Target-width sampling is a suspected cause. Prove the first divergent draw. |
| Clean simulation | 320 profile runs with 246,729 completions from 250,751 operations, plus 60 varying cluster sizes. No reported violations under the old oracles. |
| Reference search | 10,000 generated short histories, 6,903 valid and 3,097 invalid by independent enumeration, zero disagreements. Original probes were temporary. Preserve the new generator and corpus instead of assuming identical counts from a different generator. |
| Mutation and shrink | Native published examples 5/5 with clean controls. Figure 8 reduced 24→18 in 88.43s with a changed witness. Stale read reduced 3→2 in 2.57s. These are neither performance thresholds nor global minimality proofs. |
| Real runtime | Five children, 993 completed operations in 15s, two kills and restarts, 66.2 ops/s and 281.5 ms mean observed failover. Verify disk recovery and full history independently before drawing reliability conclusions. |
| Trace cross-check | Eight Apocalypse traces contained 1,386 scheduled deliveries during receiver downtime and five beyond termination. Preserve send intent separately from observed dispatch. |
| Unmeasured | No comprehensive branch percentage, exhaustive Raft proof, full rerun of the historical 10,000 profile pairs or physical power-loss qualification. |

## Passes and exit decisions

| Pass | Tickets | Exit decision |
|---|---|---|
| 0 · Trust the verdict | T21–T26 | Invalid data, failed workloads, exhausted searches and direct Log Matching violations are classified correctly. |
| 1 · Check the protocol and histories | T27–T37 | Search is stack-safe, witnesses survive reduction, actual applies are checked, retries preserve identity and lagging peers can progress. |
| 2 · Reproduce the same execution | T38–T47 | Native and WASM agree. Client faults, recovery, event dispositions and frozen evidence are trustworthy. |
| 3 · Reproduce the same failure | T48–T52 | Shrinking preserves its declared predicate, mutant causes are isolated and campaign exits and metrics are interpretable. |
| 4 · Trust the real harness | T53–T60 | Process and transport failures fail closed. A real workload produces verified evidence through the proxy. |
| 5 · Bound growth and protect regressions | T61–T65 | Persistence and dedup costs are measured and bounded under their stated contracts. CI executes the relevant targets. |
| 6 · Requalify and publish | T66–T68 | Independent aggregation reproduces all public claims on one frozen candidate. |

## Coverage index

A denotes the first review and B the second. A0.1 means the first review’s P0.1. Named entries collect the unnumbered P2 findings and benchmark observations. The ticket scopes below contain the source locations. The audit observations are historical, and the ticket gates define what must be shown next.

| Finding | Owner tickets |
|---|---|
| A.ADR · duplicate ADR-015 | T21 |
| A.cache · unbounded retry table | T62 |
| A.CAS · pre/post-swap contracts | T29 |
| A.copy · full log cloning | T61 |
| A.example · starter configuration | T60, T68 |
| A.format · JSON round trip | T29 |
| A.gate · dependency and stub gates | T64 |
| A.metrics · README, claims and measurement provenance | T66, T67, T68 |
| A.schema · input error classification | T24, T25 |
| A0.1 | T26 |
| A0.2 | T24, T51 |
| A0.3 | T27, T28 |
| A0.4 | T25 |
| A0.5 | T23 |
| A0.6 | T33, T43, T59 |
| A0.7 | T30 |
| A1.1 | T36, T37, T61 |
| A1.2 | T22, T41, T50 |
| A1.3 | T34, T35, T46 |
| A1.4 | T38, T39, T40, T45 |
| A1.5 | T42, T52 |
| A1.6 | T48, T49 |
| A1.7 | T55 |
| A1.8 | T57, T58, T59 |
| A1.9 | T22, T46, T47 |
| A1.10 | T51, T52, T65 |
| B.example · invalid lock example | T25 |
| B.fault · blackholes and skew | T45 |
| B.kill · kill accounting | T54, T57 |
| B.lock · lock release semantics | T29 |
| B.metrics · coverage and campaign qualification | T66, T67, T68 |
| B.outbox · outbox drops | T37 |
| B.redirect · unrecorded retries | T45 |
| B.reference · independent model comparison | T28 |
| B.signal · early interruption | T57 |
| B.time · reversed timestamps | T25 |
| B0.8 | T22, T38 |
| B0.9 | T39, T65 |
| B0.10 | T48 |
| B0.11 | T31 |
| B0.12 | T23 |
| B1.11 | T45 |
| B1.12 | T44 |
| B1.13 | T41 |
| B1.14 | T42, T45 |
| B1.15 | T46, T47 |
| B1.16 | T42 |
| B1.17 | T37, T63 |
| B1.18 | T32 |
| B1.19 | T33 |
| B1.20 | T59 |
| B1.21 | T43, T52 |
| B1.22 | T53 |
| B1.23 | T53 |
| B1.24 | T54 |
| B1.25 | T54 |
| B1.26 | T56 |
| B1.27 | T25 |
| B1.28 | T60, T65 |
| B1.29 | T51 |

## Ticket specifications

The listed prerequisites are ticket IDs. Every gate below is additional to the common runbook. Proposed paths include new test and evidence files. The T67 results directory is restricted to the candidate manifest and generated evidence.

### Pass 0 · Trust the verdict

#### T21 · Establish the baseline and ticket rules

**P0** · Requires no earlier ticket · A.ADR

Capture 56fd038, lockfile, toolchains, machine, audit inputs, old seed outputs and known failures as historical observations. Reconcile the T00–T13 instruction with shipped T14–T20 and the proposed queue. Disambiguate both ADR-015 entries with stable aliases without rewriting history.

**Gate** — Verify the old checkout separately. Record actual test totals and hashes, preserve failing fixtures as data, check both ADR links, and obtain an explicit active-ticket scope before implementation. No expected-failure test may count as a fix.

**Scope** — `AGENTS.md`, `specs/STATUS.md`, `docs/backend/baseline.md`

#### T22 · Specify versioned backend boundaries

**P0** · Requires T21 · A1.2 A1.9 B0.8

Define additive verdict, session, execution, fault and evidence versions, migration examples, and a policy for legacy traces with unknown fields. Keep old artifacts readable. State how the root seed derives independent streams including election randomness. Document any necessary contract change before its owner ticket.

**Gate** — Review a compatibility matrix covering native, wasm32, V1, V2, CLI and real runtime. Specify missing evidence as unknown. Fixture tests in subsequent tickets must reject unsupported versions and preserve old readers or expose a separate versioned API.

**Scope** — `specs/contracts.md`, `specs/contracts_v2.md`, `specs/architecture.md`, `specs/backend_versions.md`

#### T23 · Fail closed on unsuccessful proxy sessions

**P0** · Requires T22 · A0.5 B0.12

Require successful readiness and workload exit, one terminal status collection, fresh run-owned output, and nonempty completed work. Pass the exact path to the workload. Distinguish an explicit infrastructure-only run from a verification pass.

**Gate** — Three failing nodes, startup timeout, stale valid file, empty file, signaled or hung workload, and a fresh valid prefix followed by exit 7 all fail with infrastructure status. A fresh valid run succeeds and a fresh proven violation exits 1. Reap all direct children in every case.

**Scope** — `crates/chaos-proxy/src/nemesis.rs`, `crates/chaos-proxy/src/config.rs`, `crates/chaos-cli/src/proxy_cmd.rs`

#### T24 · Separate proof, input failure and exhausted search

**P0** · Requires T22 · A0.2 A.schema

Propagate typed outcomes through both checkers and all consumers. Separate malformed data, incomplete search, conclusive failure and success. Preserve an actual witness if another partition is inconclusive and report partial coverage. Validate the whole input before adjudication.

**Gate** — Valid KV with a one-state budget is inconclusive. Reversed intervals are invalid. A definite stale read is a violation. Check API, CLI, WASM and aggregate counts. Neither invalid nor exhausted cases may shrink as a bug or increment mutation kills.

**Scope** — `crates/oracle/src/linearizability.rs`, `crates/oracle/src/generic_models.rs`, `crates/oracle/src/lib.rs`, `crates/oracle/src/shrinker.rs`, `crates/oracle/src/history_shrinker.rs`, `crates/chaos-cli/src/main.rs`, `crates/chaos-cli/src/verify_cmd.rs`, `crates/chaos-wasm/src/lib.rs`, `crates/chaos-cli/src/proxy_cmd.rs`

#### T25 · Harden history admission and timestamp bounds

**P0** · Requires T24 · A0.4 B1.27 B.example B.time A.schema

Use an optional earliest completion. Validate key versus command, result variant, model support, operation identity, time order, absent result pairs and empty histories. Preserve legal indeterminate mutations. Fix the lock example with owner and Bool.

**Gate** — An impossible read fails at both 2 and u64::MAX. Null completion with result, completed op without result, V1 A/B mismatch and reversed intervals produce input errors. Test zero-length and touching intervals, line numbers, empty input and both documented examples.

**Scope** — `crates/oracle/src/linearizability.rs`, `crates/oracle/src/generic_models.rs`, `crates/chaos-cli/src/verify_cmd.rs`, `specs/contracts_v2.md`

#### T26 · Repair Log Matching at the first mismatch

**P0** · Requires T21 · A0.1

Check the mismatch position itself for equal terms. Compare complete entries and preserve legitimate uncommitted forks. Exercise both synthetic views and version-cached live checks.

**Gate** — Two one-entry logs with index 1, term 1 and different commands must immediately fail LogMatching before apply. Repeat at the tail, after an earlier fork and after restart. Legitimate different-term suffixes pass.

**Scope** — `crates/oracle/src/raft_invariants.rs`

### Pass 1 · Check the protocol and histories

#### T27 · Make both search engines stack-safe

**P0** · Requires T25 · A0.3

Use explicit search frames and iterative forced-prefix handling. Preserve full mask plus exact model state, real-time precedence and optional writes. Bound states and memory deterministically. Keep wall-clock cancellation outside the deterministic crates.

**Gate** — Release builds complete 20k and 100k sequential reads on one key without abort. Test 63, 64, 65 and 129 operations, branch rollback, unresolved writes crossing a split and a hostile overlap case that returns inconclusive. Record peak memory and elapsed time.

**Scope** — `crates/oracle/src/linearizability.rs`, `crates/oracle/src/generic_models.rs`, `crates/oracle/src/lib.rs`

#### T28 · Preserve the independent reference checker

**P1** · Requires T27, Q00 · A0.3 B.reference

Create a test-only, independently implemented ordering and optional-subset enumerator for V1 and V2. Generate valid and inconsistent responses, multiple keys, equal timestamps, delayed writes, CAS chains, queue removals and lock transitions.

**Gate** — At least 2,000 deterministic small histories per V2 model plus V1 pairs. Zero disagreements on conclusive cases. Count inconclusives separately and require none on this bounded corpus. Deliberately perturb one expected response to prove the harness detects disagreement.

**Scope** — `crates/oracle/tests/reference_models.rs`, `crates/oracle/tests/history_cases.rs`

#### T29 · Make history formats and semantics explicit

**P1** · Requires T25, Q07 · A.CAS A.format B.lock

Read exported JSON arrays as well as NDJSON and support a documented stdin path. Name V1 post-swap and V2 pre-swap CAS semantics. Document same-owner idempotent acquire and single release, counter overflow policy and FIFO initial state.

**Gate** — Export then reverify the same witness. Round-trip u64 IDs and times without precision loss. Test first CAS from null, successful and failed swaps, double acquire followed by release, negative counter deltas and overflow. Reject ambiguous conversions.

**Scope** — `crates/oracle/src/generic_models.rs`, `crates/chaos-cli/src/verify_cmd.rs`, `specs/contracts_v2.md`

#### T30 · Preserve causal witnesses during history reduction

**P0** · Requires T28, T29 · A0.7

Anchor the offending observation and required predecessor operations. Keep legal initial state, causal writers, real-time edges and relevant indeterminate operations. Label a merely failing subset separately from an explanatory witness.

**Gate** — Put A, Get A, Put B, Get A retains evidence for A and the acknowledged overwrite B plus the final stale read. Lock fixture retains successful acquisitions 7 and 8. Reverify each result and prove no allowed single deletion preserves its declared predicate.

**Scope** — `crates/oracle/src/linearizability.rs`, `crates/oracle/src/history_shrinker.rs`, `crates/oracle/src/generic_models.rs`, `crates/chaos-cli/src/verify_cmd.rs`

#### T31 · Enforce the client identity contract

**P0** · Requires T22 · B0.11

Define an explicit internal no-op identity. Reject reserved client IDs at public boundaries or support zero with ordinary deduplication. Reject conflicting payload reuse for a retained logical ID. Keep reapplication during restart deterministic.

**Gate** — Issue requests 1=A, 2=B, retry 1=A for IDs 0, 1 and reserved probe identity. Each is either rejected before mutation or ends at B. Repeat after failover and restart. Same-ID different command cannot silently return success.

**Scope** — `crates/raft-core/src/node.rs`, `crates/raft-core/src/rpc.rs`, `crates/real-runtime/src/main.rs`, `crates/chaos-wasm/src/lib.rs`

#### T32 · Coalesce overlapping TCP retries

**P1** · Requires T31 · B1.18

Keep a bounded set of live waiters per logical operation, submit once and fan out the result. Remove disconnected waiters and expire abandoned requests without canceling committed work.

**Gate** — Two overlapping equivalent requests receive the same result. Dropping either socket leaves the other functional. Isolate the leader, expire waiters and check task and pending counts return to baseline after recovery.

**Scope** — `crates/real-runtime/src/main.rs`

#### T33 · Preserve TCP request identity and one deadline

**P0** · Requires T32 · A0.6 B1.19

Allocate one request ID per logical operation. Carry it across redirects, transport failure and lost replies. Apply one absolute deadline across connect, write, read and backoff. Classify late and ambiguous results separately.

**Gate** — Lose the first reply after a successful CAS, redirect and retry. Observe one mutation and the original response. Delayed RPC phases cannot reset the budget. A timed-out write remains indeterminate in the captured history.

**Scope** — `crates/real-runtime/src/main.rs`

#### T34 · Check actual state-machine applications

**P1** · Requires T26, T31 · A1.3

Observe every apply path including mutants through a pure observation boundary. Record node, epoch, index, term, client, request, command and result. Verify contiguous application, applied ≤ committed ≤ log length and agreement with an independent KV and dedup replay. Check transitions before same-step dirty crashes hide them.

**Gate** — Feed skipped, duplicate, reordered, transient and same-command/different-identity applications. Detect disagreement at its first step, identify both witnesses and allow legitimate restart reconstruction. Recheck the original four invariants with caching enabled and disabled.

**Scope** — `crates/raft-core/src/node.rs`, `crates/raft-core/src/rpc.rs`, `crates/sim-kernel/src/runner.rs`, `crates/oracle/src/raft_invariants.rs`, `crates/oracle/src/trace.rs`, `crates/chaos-wasm/src/lib.rs`, `crates/real-runtime/src/main.rs`, `crates/sim-kernel/tests/phase2_cluster.rs`, `crates/raft-core/src/lib.rs`

#### T35 · Check Leader Completeness directly

**P1** · Requires T34 · A1.3

Remember proven committed prefixes across epochs. Check every newly elected higher-term leader contains them. Keep uncommitted suffixes outside the requirement.

**Gate** — A later leader missing a certified entry fails before applying another command. A legal uncommitted fork and a recovering follower pass. Preserve the earliest proof source.

**Scope** — `crates/oracle/src/raft_invariants.rs`, `crates/oracle/src/trace.rs`

#### T36 · Exercise the ReadIndex barrier adversarially

**P1** · Requires T34 · A1.1

Test the term-contact interpretation of rejected replies before changing it. Verify quorum membership, unique peers, current-term no-op application, read watermark, and step-down cancellation under delayed and overlapping acknowledgements.

**Gate** — No read completes on an isolated leader, duplicate or stale-term replies, or before the new-term barrier applies. Test two concurrent rounds, a valid same-term rejection, interleaved write and restart. Compare completed reads with a sequential witness.

**Scope** — `crates/raft-core/src/node.rs`, `crates/sim-kernel/tests/read_index.rs`

#### T37 · Bound replication by wire size

**P1** · Requires T31 · B1.17 A1.1 B.outbox

Send contiguous bounded suffix batches and cap admission using serialized envelope size. Advance only on confirmed progress. Expose oversized or saturated sends. Maintain first and last term indices if profiling shows repeated scans dominate.

**Gate** — A follower more than 16 MiB behind catches up through multiple frames without leadership change. Test near-limit and oversized commands, divergent terms, duplicate and reordered replies, outbox pressure and the existing three-round small-log case. Record bytes, RPC rounds and lookup work.

**Scope** — `crates/raft-core/src/node.rs`, `crates/raft-core/src/state.rs`, `crates/real-runtime/src/main.rs`, `crates/chaos-wasm/src/lib.rs`, `crates/sim-kernel/tests/phase2_cluster.rs`, `crates/sim-kernel/src/runner.rs`

### Pass 2 · Reproduce the same execution

#### T38 · Pin portable random sampling

**P0** · Requires T22 · B0.8 A1.4

Use fixed-width draws for key selection, crash candidates and Fisher–Yates. Audit inferred integer widths, overflow, time scaling and seed mixing. Specify stream derivations and execution version. Prefer preserving the audited native sequence where possible.

**Gate** — Compare the first 100 workload choices in a sufficiently long fixture and full fault schedules across 32-bit WASM and 64-bit native for clean and all fault profiles. Seed 42 must agree from operation 1. Preserve historical expectations keyed by version.

**Scope** — `crates/sim-kernel/src/client.rs`, `crates/sim-kernel/src/chaos.rs`, `crates/sim-kernel/src/kernel.rs`, `crates/raft-core/src/state.rs`, `specs/architecture.md`, `crates/chaos-wasm/src/lib.rs`, `scripts/check_wasm_parity.mjs`, `crates/chaos-cli/src/main.rs`

#### T39 · Execute native and WASM golden replays

**P0** · Requires T38, T24 · B0.9 A1.4

Run the shipped wasm32 release library under Node with matching bindings. Compare structured first differences and complete replay outputs with native. Fail on missing runtime, unexecuted cases or missing oracle results.

**Gate** — Repeat seed 42 clean 15s and apocalypse 30s twice per target. Compare Figure 8 seed 423, stale read 1, missing fsync 25, missing guard 0 and unordered 0 at apocalypse 60s plus stale read 1 at partition-storm 30s. Check clean controls. Version-changed scenarios require reviewed replacement witnesses, never silently drop the old comparisons.

**Scope** — `crates/chaos-wasm/src/lib.rs`, `scripts/check_wasm_parity.mjs`, `scripts/check_determinism.sh`, `.github/workflows/ci.yml`

#### T40 · Hash complete execution evidence

**P1** · Requires T38, T34 · A1.4

Define canonical fixed-width, length-delimited encodings. Cover dispatched payloads, client IDs, concrete fault actions, snapshots including log tails, final durable state, applied KV, dedup and histories. Use separate versioned digests for kernel, recorded trace, full outcome and truncated export.

**Gate** — Changing any formerly omitted field changes the appropriate digest. Same-length log replacement triggers capture. Compare two independently exported byte streams and all semantic digests in debug and release, one and four workers. Report first divergent event and verify capture limits do not change kernel behavior.

**Scope** — `crates/sim-kernel/src/runner.rs`, `crates/sim-kernel/src/kernel.rs`, `crates/oracle/src/trace.rs`, `crates/raft-core/src/trace_schema.rs`, `crates/chaos-cli/src/main.rs`, `scripts/check_determinism.sh`, `crates/chaos-wasm/src/lib.rs`

#### T41 · Fence automatic recoveries by crash generation

**P1** · Requires T38 · B1.13 A1.2

Bind delayed dirty reboots and scheduled recovery ownership to the originating outage. Reconcile scheduled, manual and dirty crashes. Enforce the configured simultaneous-crash policy and keep timer epoch checks.

**Gate** — Replay wasm32 seed 0 missing-fsync-vote. Reboot and rekill N2 at 210 ms after the first crash. The old 307.153407 ms event must not revive it. Also test deterministic synthetic overlaps, timer ID reuse and manual heal in batch and stepped mode.

**Scope** — `crates/sim-kernel/src/runner.rs`, `crates/sim-kernel/src/chaos.rs`, `crates/chaos-wasm/src/lib.rs`

#### T42 · Split active workload from quiet recovery

**P1** · Requires T38, T41, T34 · A1.5 B1.14 B1.16

Define active, drain and heal budgets with requested and actual durations. Stop new work, restart nodes and restore all links, latency and clocks. Probe a reserved key with the actual responding node and one bounded retry chain. Check pre-probe state at matched prefixes and final full logs, KV, commit, applied and independent replay.

**Gate** — Reject or classify 500 ms and 5s runs without useful workload. A deadlock, stale k0, lagging applied index, no leader or failed probe fails recovery. Seed 42 probe completion names the real responder. A healthy run must commit new work after healing.

**Scope** — `crates/sim-kernel/src/runner.rs`, `crates/sim-kernel/src/chaos.rs`, `crates/sim-kernel/src/client.rs`, `crates/chaos-cli/src/main.rs`, `crates/chaos-wasm/src/lib.rs`, `crates/oracle/src/trace.rs`

#### T43 · Share logical workload transitions

**P1** · Requires T33, T38 · B1.21 A0.6

Use one pure workload driver for simulation, embedded baseline and TCP clients. Separate attempt ID, logical ID and absolute deadline. Choose and disclose a consistent per-client hint policy. Keep I/O in adapters.

**Gate** — Feed the same scripted redirects, timeouts and responses through all adapters. A redirected unanswered retry still expires exactly once. Compare commands, request IDs, hint state, terminal records and completed counts. No client stalls.

**Scope** — `crates/sim-kernel/src/client.rs`, `crates/sim-kernel/src/lib.rs`, `crates/real-runtime/src/main.rs`, `crates/real-runtime/Cargo.toml`, `Cargo.lock`, `crates/chaos-wasm/src/lib.rs`

#### T44 · Route client requests and replies through virtual transport

**P1** · Requires T43, T41 · B1.12

Provide independent client and peer policies. Model request loss, response loss, delay, duplicate attempts and asymmetric connectivity using versioned deterministic streams. Keep the old direct mode selectable for historical fixtures.

**Gate** — Drop a committed CAS reply and retry through a new leader. Duplicate and delay both directions, including replies after timeout. One logical history record survives with correct invocation and completion or indeterminate status. Reproduce by seed.

**Scope** — `crates/sim-kernel/src/network.rs`, `crates/sim-kernel/src/runner.rs`, `crates/sim-kernel/src/client.rs`, `crates/sim-kernel/src/chaos.rs`, `crates/chaos-wasm/src/lib.rs`

#### T45 · Record accurate RPC, retry and fault lifecycles

**P1** · Requires T40, T42, T44 · B1.11 B1.14 B.redirect B.fault A1.4

Correlate send, scheduled arrival, delivery, discard while down, network loss and pending-at-stop. Record redirects, retry targets, timeouts, clock skew, blackholes, partition changes, crash epochs and actual client responders. Keep deterministic order within timestamp ties.

**Gate** — Replay seeds 42 and 1–7 at apocalypse 30s. Every scheduled copy has one disposition, no successful delivery while down or past termination, and no phantom reply. Explain every invocation without completion. Test an RPC crossing crash, restart and simulation end.

**Scope** — `crates/raft-core/src/trace_schema.rs`, `crates/sim-kernel/src/runner.rs`, `crates/sim-kernel/src/client.rs`, `crates/oracle/src/trace.rs`, `crates/chaos-wasm/src/lib.rs`

#### T46 · Export structured failure and recovery evidence

**P1** · Requires T45, T35, T24 · A1.3 A1.9 B1.15

Carry decisive event IDs, conflicting applies, operation dependencies, exact witness snapshots, fault mask, version, requested versus actual duration and separate safety, search and recovery statuses. Include 64-bit-safe interchange. Record snapshot age when exact state is unavailable.

**Gate** — For historical fixtures recover index 184 on N1/N2 and stale operations 80/87 where supported, otherwise label evidence unknown. A new tied-time fixture selects the decisive event. A 500 ms failed probe is visible in both batch APIs. Legacy artifacts remain readable without inferring a pass.

**Scope** — `crates/raft-core/src/trace_schema.rs`, `crates/oracle/src/trace.rs`, `crates/oracle/src/linearizability.rs`, `crates/oracle/src/shrinker.rs`, `crates/chaos-cli/src/main.rs`, `crates/chaos-wasm/src/lib.rs`, `crates/oracle/src/generic_models.rs`

#### T47 · Unify batch and resumable simulation

**P1** · Requires T46, T39, T44 · A1.9 B1.15

Extract a single stateful session with explicit horizon, deterministic pause semantics, command log, step, finish and reset. Route native batch and WASM through it. Freeze evidence and reject mutations on a latched failure. Distinguish completed and resumable sessions.

**Gate** — Run then step never rewinds. A completed run rejects stepping until reset. Compare 1×1,000 ms with 2×500 ms including boundary events. Heal, kill and isolate after failure leave bytes, hash and time unchanged. Repeat parity matrix with identical action logs.

**Scope** — `crates/sim-kernel/src/runner.rs`, `crates/sim-kernel/src/lib.rs`, `crates/chaos-wasm/src/lib.rs`, `crates/sim-kernel/src/kernel.rs`

### Pass 3 · Reproduce the same failure

#### T48 · Preserve the supplied shrink baseline

**P0** · Requires T47, T30 · B0.10 A1.6

Verify the exact input configuration before reduction. Keep caller-disabled faults disabled in every trial. Include manual actions and dynamic dirty crashes with stable identities and explicit dependencies. Preserve the original untruncated horizon.

**Gate** — Seed 1 partition-storm stale read with all actions disabled must refuse reduction when clean. Test a partially masked failing case. Every trial mask is a superset of the original disabled set. Replaying a manual failure preserves its causal action.

**Scope** — `crates/oracle/src/shrinker.rs`, `crates/sim-kernel/src/chaos.rs`, `crates/sim-kernel/src/runner.rs`, `crates/chaos-wasm/src/lib.rs`, `crates/chaos-cli/src/main.rs`

#### T49 · Define and verify the shrink predicate

**P1** · Requires T48 · A1.6

Separate same-oracle from same-witness mode with documented identities. Pin exogenous choices or report their drift. Recheck the final configuration, export the replay recipe and retain separate full and truncated digests. Provide bounded trial count, progress and cancellation outside the pure core.

**Gate** — Original Figure 8 index 105 versus reduced index 184 must be labeled as changed evidence under the historical fixture. Validate retained actions one deletion at a time. Report local minimality or incomplete search honestly. Reproduce stale read and Figure 8 from exported masks. No fixed 2–5 promise.

**Scope** — `crates/oracle/src/shrinker.rs`, `crates/oracle/src/trace.rs`, `crates/chaos-cli/src/main.rs`, `crates/chaos-wasm/src/lib.rs`, `crates/sim-kernel/src/runner.rs`

#### T50 · Separate atomic defects from historical scenarios

**P1** · Requires T35, T36, T41, T47 · A1.2

Name and isolate guard removal, local read, vote durability omission, stale AppendEntries acceptance and out-of-order application. Preserve compound versions separately. Label omitted no-op, stale reply term, unchecked commit jumps and dirty-disk targeting as independent conditions.

**Gate** — One targeted fixture per defect and a paired clean control. Assert the first violated property and mechanism. Exercise Figure 8 with and without no-op, self-vote versus granted vote, normal versus dirty power loss, stale rejection versus reply corruption and application before prefix validation. Report masked survivors.

**Scope** — `crates/raft-core/src/bugs.rs`, `crates/raft-core/src/node.rs`, `crates/sim-kernel/src/runner.rs`, `crates/sim-kernel/src/chaos.rs`, `crates/oracle/src/shrinker.rs`, `specs/architecture.md`, `crates/chaos-wasm/src/lib.rs`

#### T51 · Make campaign and replay exit statuses enforce expectations

**P1** · Requires T24, T42, T49, T50 · A1.10 B1.29 A0.2

Require positive seed counts, workload evidence and profile-appropriate fault coverage. Add explicit expect-clean, expect-specific-failure and require-all-detected modes. Separate error, exhaustion, liveness, unexpected oracle and actual mutation kills. Keep diagnostic-only replay explicitly documented.

**Gate** — Zero seeds, one-seed 5s zero kills, zero operations, wrong oracle, probe failure and exhausted search cannot pass a strict campaign. Clean control plus expected mutant passes. Confirm scripts propagate failures with nonzero status.

**Scope** — `crates/chaos-cli/src/main.rs`, `scripts/run_mutations.sh`

#### T52 · Measure comparable work and recovery

**P1** · Requires T51, T43 · A1.5 A1.10 B1.21

Report client-visible outage through next successful committed operation separately from role gaps and election latency. Split invocation-to-response, replication, witness timestamp, checker time and whole-run wall time. Record attempted, completed, indeterminate and uncovered operations, worker count, active time and heal time.

**Gate** — A partition with a self-declared isolated leader still produces an availability gap. Hand-check percentiles, median and rates from a tiny saved run including simultaneous safety and recovery status. Never present total post-run search time as online detection latency.

**Scope** — `crates/chaos-cli/src/main.rs`, `crates/real-runtime/src/main.rs`

### Pass 4 · Trust the real harness

#### T53 · Make proxy startup and shutdown transactional

**P1** · Requires T23 · B1.22 B1.23

Validate and bind all endpoints before task launch. Keep cancellation state observable even before first poll. Own and join every listener and connection on startup failure, cancellation and normal stop.

**Gate** — On current-thread and multithreaded Tokio, immediately start and stop 100 times within a bounded deadline. Fail the second bind and immediately reclaim the first port. Repeat with active connections and canceled initialization.

**Scope** — `crates/chaos-proxy/src/proxy.rs`

#### T54 · Give faults explicit ownership and full healing

**P1** · Requires T53 · B1.24 B1.25 B.kill

Track isolation tokens, process generations and confirmed kill outcomes. Prevent stale restarts from killing replacements. Separate clearing partitions from restoring a healthy transport. Journal planned versus applied times and reasons.

**Gate** — At one-second intervals and seed 42 the 2,500/3,500 ms overlapping isolations survive the first heal. A stale restart cannot replace a live generation. Already-dead children do not count as kills. Starting at 100% drops and 30–40 ms delays, the final window transfers real traffic with no injected delay or loss.

**Scope** — `crates/chaos-proxy/src/nemesis.rs`, `crates/chaos-proxy/src/proxy.rs`, `crates/chaos-proxy/src/config.rs`

#### T55 · Implement directed transport policies

**P1** · Requires T53 · A1.7

Expose reliable source/destination identity through explicit routes or endpoint mappings. Distinguish per-direction delay, silent blackhole, whole-connection reset and chunk-triggered reset. Reject ambiguous directed tests. Avoid claims of TCP packet loss.

**Gate** — Two known sources on ephemeral sockets exercise both directions concurrently. A→B disruption leaves B→A independently usable where promised. Test active and new connections, unknown source rejection and recovery. Assert exact bytes and fault counters.

**Scope** — `crates/chaos-proxy/src/config.rs`, `crates/chaos-proxy/src/proxy.rs`, `crates/chaos-proxy/src/nemesis.rs`, `crates/chaos-cli/src/proxy_cmd.rs`, `specs/contracts_v2.md`

#### T56 · Keep relay writes interruptible

**P1** · Requires T55 · B1.26

Drive both directions with cancellable, bounded pending writes and explicit offsets. A policy update or shutdown must interrupt blocked sends without duplicating data.

**Gate** — Fill a non-reading upstream until backpressure is observed. Trigger isolation, reset and shutdown under a bounded deadline. With no fault, drain both directions and compare byte streams. Verify no busy loop or orphan task.

**Scope** — `crates/chaos-proxy/src/proxy.rs`

#### T57 · Cover cancellation and reaping throughout the session

**P1** · Requires T23, T53 · B.kill B.signal A1.8

Install cancellation before spawning. Propagate kill, wait and log errors and preserve primary plus teardown failures. Define the direct-child boundary. Align proxy and runtime cleanup evidence.

**Gate** — Exercise normal exit, early node death, panic unwinding, timeout, failed spawn, SIGINT during readiness and SIGINT under load. Check every recorded direct child exited and was reaped and ports are reusable. Document hard parent termination limits.

**Scope** — `crates/chaos-proxy/src/nemesis.rs`, `crates/chaos-cli/src/proxy_cmd.rs`, `crates/real-runtime/src/main.rs`

#### T58 · Prove disk recovery before peer catch-up

**P1** · Requires T33, T37, T57 · A1.8

Expose read-only boot evidence before peer traffic. Record term, vote, log length and durable prefix digest. Compare with the last known synced state, permit a legally newer suffix, and verify full applied state after catch-up. Inject interruption around staging, file sync, rename and directory sync.

**Gate** — An empty restart cannot pass by subsequently replicating. Require recovery of every acknowledged prefix and vote, no torn accepted state and all replicas converged. Distinguish process death from physical power loss. Exercise matching virtual disk boundaries.

**Scope** — `crates/real-runtime/src/main.rs`, `crates/sim-kernel/src/disk.rs`

#### T59 · Check real client histories and benchmark feasibility

**P1** · Requires T43, T58, T29 · B1.20 A1.8 A0.6

Validate cluster, clients and schedule before spawn. Capture real invocation/completion intervals on one monotonic origin including indeterminate requests. Verify the actual history using compatible CAS semantics. Report full state and confirmed recovery evidence.

**Gate** — A 4s duration is rejected up front or runs a valid fault. A 15s five-process run has verified operations of every kind, at least one confirmed kill/restart and no remaining children. Inject a known invalid observation into a test copy and require rejection.

**Scope** — `crates/real-runtime/src/main.rs`, `crates/real-runtime/Cargo.toml`, `Cargo.lock`

#### T60 · Provide a functional proxy integration example

**P1** · Requires T54, T56, T57, T59 · A.example B1.28

Supply runnable peers, isolated data directories, listen and client addresses, source-aware routing and session output. Generate each record from a real response. Retain the synthetic echo test explicitly as plumbing coverage.

**Gate** — From a clean temporary directory start three real nodes. Observe traffic through the proxy, a verified fault, failed or delayed work and successful recovery. Compare request IDs to responses, verify the history, then test failed workload and inconsistent-response paths. No hardcoded results.

**Scope** — `examples/chaos.toml`, `examples/workload.py`, `crates/chaos-cli/src/proxy_cmd.rs`, `crates/real-runtime/src/main.rs`

### Pass 5 · Bound growth and protect regressions

#### T61 · Bound log copying and persistence cost

**P2** · Requires T37, T58 · A.copy A1.1

Measure cloning, suffix scans, persisted bytes and sync counts. Introduce versioned append/truncate persistence deltas with a generation and recoverable durable base. Retain an equivalence reference. Keep this change separate from client retention.

**Gate** — Compare full-state versus incremental recovery after each cut point. For 1k and 10k fixed-size sequential appends show linear growth in cumulative incremental payload, matched final state, no missing fsync and equivalent protocol decisions. Report raw timings separately.

**Scope** — `crates/raft-core/src/state.rs`, `crates/raft-core/src/node.rs`, `crates/raft-core/src/rpc.rs`, `crates/sim-kernel/src/disk.rs`, `crates/real-runtime/src/main.rs`, `crates/chaos-wasm/src/lib.rs`, `crates/sim-kernel/tests/phase2_cluster.rs`, `crates/sim-kernel/src/runner.rs`

#### T62 · Bound deduplication with a retry contract

**P2** · Requires T61, T31 · A.cache

Specify acknowledgment watermarks and session epochs before eviction. Persist retained results or rebuild them consistently. Reject expired IDs deterministically. Never evict an unacknowledged retry by age alone.

**Gate** — Retry before and after watermark advancement, crash and leadership change. Verify no duplicate mutation and bounded retained state for an acknowledging client. Document the limit for a client that never acknowledges.

**Scope** — `crates/raft-core/src/node.rs`, `crates/raft-core/src/rpc.rs`, `crates/raft-core/src/state.rs`, `crates/sim-kernel/src/client.rs`, `crates/real-runtime/src/main.rs`, `crates/chaos-wasm/src/lib.rs`, `crates/sim-kernel/tests/phase2_cluster.rs`, `crates/sim-kernel/src/runner.rs`, `crates/oracle/src/raft_invariants.rs`

#### T63 · Recover followers from compacted prefixes

**P2** · Requires T61, T62 · B1.17

If log compaction is enabled, support bounded snapshot transfer, installation and resume with index, term, KV and dedup state. Preserve the logical prefix proof across compaction. This is a capacity extension beyond the immediate T37 repair.

**Gate** — Catch up from below the compacted boundary, interrupt installation and restart. Old or duplicate chunks cannot regress committed state. Compare restored state and outstanding retries with the uncompacted reference. Without implementation keep compaction disabled and explicitly disclose growth.

**Scope** — `crates/raft-core/src/rpc.rs`, `crates/raft-core/src/state.rs`, `crates/raft-core/src/node.rs`, `crates/sim-kernel/src/disk.rs`, `crates/real-runtime/src/main.rs`, `crates/oracle/src/raft_invariants.rs`, `crates/chaos-wasm/src/lib.rs`, `crates/sim-kernel/tests/phase2_cluster.rs`, `crates/sim-kernel/src/runner.rs`

#### T64 · Strengthen mechanical checks

**P2** · Requires T21 · A.gate

Make unfinished production stubs fatal. Inspect resolved dependency paths for forbidden runtime dependencies, enforce core restrictions and audit every lint exception. Pin the tested toolchain and lockfile policy. Keep exceptions scoped to measurement adapters.

**Gate** — Isolated negative fixtures for a renamed forbidden dependency, forbidden API, unfinished stub and broad suppression each fail. Existing narrow allowances remain justified. Run the full gate from a clean checkout.

**Scope** — `scripts/gate_ticket.sh`, `clippy.toml`, `.github/workflows/ci.yml`

#### T65 · Install repeatable backend regression gates

**P1** · Requires T28, T39, T46, T51, T60, T64, T52, T62 · B0.9 A1.10 B1.28

Run separate native, wasm32, differential, real-process, proxy and profile checks. Measure per-crate line and available branch coverage with pinned tooling. Publish uncovered critical paths, counts and exclusions. Establish a measured baseline before introducing a ratchet.

**Gate** — A deliberate target divergence, wrong verdict, missing fixture or skipped process test fails its job. Preserve the 88-test inventory or explain replacements. Run the 320+60 matrix and controlled concurrent failover. Coverage unavailable is visible, never interpreted as 100%.

**Scope** — `.github/workflows/ci.yml`, `scripts/check_determinism.sh`, `scripts/check_wasm_parity.mjs`, `scripts/backend_matrix.sh`, `docs/backend/coverage.md`, `crates/sim-kernel/tests/concurrent_failover.rs`

### Pass 6 · Requalify and publish

#### T66 · Produce reproducible campaign artifacts

**P1** · Requires T52, T65 · A.metrics B.metrics

Emit per-run machine-readable records and an independent summary calculator. Capture provenance, seed/profile pairs, actual time, workload, fault coverage, verdict, hashes, trial counts and hardware. Include uncertainty and failed attempts.

**Gate** — Recompute every table from raw records without copying console text. Drop, duplicate or corrupt one record and require reconciliation to fail. Distinguish aggregate virtual-time acceleration from like-for-like TCP throughput.

**Scope** — `crates/chaos-cli/src/main.rs`, `crates/real-runtime/src/main.rs`, `scripts/run_mutations.sh`, `scripts/backend_matrix.sh`, `docs/backend/evidence.md`, `scripts/summarize_backend.py`

#### T67 · Requalify the release candidate

**P1** · Requires T66 · A.metrics B.metrics

Freeze one candidate after all selected capacity work. Run the release matrix below. Save commands, outputs, machine-readable manifests and backend-only replay bundles. Preserve historical T13/T20 evidence separately.

**Gate** — Every required cell has a conclusive result, paired controls and matching provenance. Reproduce each failure from its saved recipe on native and wasm32. Any corrected code or execution policy invalidates affected results and triggers reruns.

**Scope** — `docs/backend/evidence.md`, `docs/backend/results/`

#### T68 · Align public claims and backend quickstarts

**P2** · Requires T67 · A.metrics B.metrics A.example

Publish only audited measurements. Separate 10,000 seed/profile runs from distinct seeds, atomic from compound mutants, virtual speed from throughput and role gap from successful service. Scope reproducibility, TCP fault semantics, CAS, lock, retained-state limits and tool comparisons. Remove the unsupported vast-majority claim.

**Gate** — Run every backend quickstart from a clean checkout and verify exit codes, file round trips and evidence links. Independently match every number to T67. Preserve old numbers as dated history. No UI artifact or deployment changes.

**Scope** — `README.md`, `specs/architecture.md`, `specs/README_TEMPLATE.md`, `docs/backend/evidence.md`, `specs/contracts_v2.md`

## Verification runbook

### Every ticket

1. Capture the pre-fix result and expected post-fix behavior. Record the seed, configuration, exact command, exit status, and a small failure artifact or assertion. For a previously unconfirmed risk, record whether the probe demonstrated it.
2. Run focused tests for each touched crate with `cargo test --locked -p <crate>`. Use `cargo test --locked --release -p oracle` for stack and search limits. Run real-process tests serially with ephemeral ports and a fresh directory. Verify task, process, listener and artifact cleanup on failure too.
3. Run `./scripts/gate_ticket.sh` and require exit 0. Also run `cargo test --locked --workspace` after dependency or feature changes. For any kernel, core, oracle or recorder change run `./scripts/check_determinism.sh 42 apocalypse 30s`. Until T40 this covers only the CLI trace digest. After T39 run actual WASM parity on every execution-affecting ticket. No compile-only substitute.
4. Verify the diff is confined to the active file list. Paste the real gate summary and focused results into the handover, update the decision and gotcha ledgers, note any unverified behavior, then update status. If any required gate fails or did not run, leave the ticket open.

### Candidate matrix

All ranges below are inclusive. Explicitly label active workload time, quiet recovery time and actual elapsed virtual time. Keep historical-duration compatibility runs and new active-duration benchmarks in separate series. These are planned jobs, not commands to run during planning.

| Job | Minimum inputs | Pass condition |
|---|---|---|
| Fast profile regression | Seeds 0–63 × clean, flaky-wan, partition-storm, crash-recovery, apocalypse. Five nodes, three clients, four workers, historical 30s horizon. | 320 accounted-for runs. Zero conclusive violations, exhausted searches, skipped runs or liveness failures. Require nonzero completed work per run and observed fault coverage per chaos profile across its campaign. |
| Quorum regression | Seeds 0–9 × 1, 2, 3, 4, 5, 7 nodes. Apocalypse, historical 16s horizon. | 60 outcomes with appropriate quorum, timer and recovery checks. Explicitly exempt impossible peer faults for a singleton. |
| Concurrency | Retain the sequential 10k-operation test and add a separate 10k logical-operation workload with overlapping clients, partitions, leader replacement and lost client replies. | Validate actual overlap, recorded fault effects, terminal outcomes, exact-once retry effects, histories and recovery. Report coverage by failure type. |
| Search | T28 independent 10k corpus plus V1, malformed cases, extreme timestamps, high overlap and 100k sequential operations. | Zero mismatches on bounded fixtures. Resource-limited stress yields a typed inconclusive, never a crash or invented proof. |
| Cross-target | T39 matrix and manual-action freeze/replay tests. Include clean controls, same-seed repeats, debug/release and worker-count comparisons where applicable. | Same execution versions produce the same canonical evidence. Archive first differing event and both inputs on mismatch. |
| Clean release | Seeds 0–2499 × four fault profiles, five nodes, three clients, 30s declared horizon, eight workers. Include clean-profile regression separately. | Exactly 10,000 unique seed/profile pairs and 2,500 distinct seed values. No violations, inconclusives, missing coverage or recovery failures. Keep timeouts visible. |
| Mutation release | Seeds 0–499, Apocalypse 60s, eight workers. Run 500 clean controls and 500 per variant for each of five historical scenarios. Run the atomic suite separately under ordinary and directed scheduling with the same denominator and matched controls per policy. | Historical demonstrations require 5/5 conclusive expected witnesses. Every atomic defect needs a targeted failing fixture and passing control. Publish ordinary survivors, unexpected oracles and directed rates separately. Never count exhaustion or a changed predicate as success. |
| TCP and proxy | At least five independent 15s five-process runs with three clients, plus the three-node proxy example, interrupted startup, backpressure and oversized catch-up tests. | Preserve all attempts, successful and unsuccessful. Require verified boot state, actual faults, post-heal work, complete histories and reaping. Publish per-run results, median and range. |
| Evidence audit | Recompute all aggregates from recorded rows. Re-run each published recipe and both reduction modes. | Exact reconciliation of counts and digest versions. Every witness, throughput ratio and measured duration has a source. No silent filtering or headline from a failed campaign. |

**Campaign manifest.** Include commit, dirty status, lockfile hash, host and CPU, OS, Rust version, target, build flags, worker count, execution and schema versions, seeds, profile, workload policy, configured and realized faults, active and heal durations, operations by outcome, budgets, each oracle result, actual witness identity, full and exported hashes, reduction mask and trial count, child exit evidence, wall times, raw artifact paths and aggregation version. Preserve a run ID for retries. Do not overwrite failed attempts.

**Measurement rules.** Compute aggregate virtual speed as summed actual virtual seconds divided by campaign wall seconds. Compute throughput from completed logical operations divided by wall seconds. Report wall time for search separately from the virtual timestamp of a witness. Count client-visible recovery through a fresh successful commit, with leader-role gaps reported separately. Publish hardware and workload differences alongside ratios. A process kill does not establish physical power-loss durability.

## Deferred boundary

No ticket changes viewer layout, interaction, HTML rendering, time-axis formatting, report styling, WASM worker UX, asset staging or deployment. Backend evidence prerequisites remain in T29, T39–T49 and T66–T67. Large integer values must survive backend interchange even while browser-side precision fixes wait. Keep the archived UI findings for a separate pass. No task here promises exhaustive state-space exploration, multi-host Jepsen equivalence or correctness on untested architectures.
