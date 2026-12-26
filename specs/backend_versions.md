# Versioned backend boundaries

T22 defines the contracts for subsequent backend tickets. The matrix separates baseline observations from implementation requirements. The V1 and V2 names refer to the existing [Raft](contracts.md) and [tool expansion](contracts_v2.md) contracts. Each new boundary starts at its own version 1.

## Negotiation and compatibility

Use explicit `verdict_version`, `session_version`, `execution_version`, `fault_version` and `evidence_version` integers on their respective objects. Readers check the discriminator and the versions they consume before interpreting payloads. An unsupported or malformed explicit version is an input error, with the field and value reported. Version absence selects legacy only at an established legacy entry point with an unambiguous format. An absent required version in a versioned object is invalid. No upgraded reader may silently downgrade an explicitly versioned object.

Keep the existing TraceFile, JSON array and NDJSON histories, process config, and WASM method signatures available through their legacy interfaces. Emit new evidence or verdicts through a separate file, API or explicit output mode. Commands that adopt the standardized exit codes must document their transition from the legacy exit map. Additive optional metadata must have an unknown default and cannot change the interpretation of an existing field, event tag or operation. A semantic change requires a new version of the affected boundary.

| Boundary | Version 1 | Producer and adoption gates |
|---|---|---|
| Verdict | Mode, outcome, stable reason, coverage and independent check results. Exit codes below apply to CI mode. | T23 session failures, T24 checker outcomes, T51 campaign and replay adoption |
| Session | Tagged `proxy` or `simulation` session with identity, lifecycle, termination and cleanup status. Simulation also carries its horizon and action log. | T23 fail-closed proxy, T53–T57 process lifecycle, T47 resumable simulation |
| Execution | Portable fixed-width sampling of the historical stream topology. The execution version binds sampling and ordering, independently of artifact format. | T38 sampler and goldens, T39 actual native/WASM parity |
| Fault | Catalog revision and stable schedule identity, directed target, trigger, disposition and recovery generation where applicable. | T41 generation fencing, T45 lifecycle recording, T46 export, T50 isolated mutants |
| Evidence | Versioned manifest of inputs, check outcomes, coverage, time bounds, provenance and structured witnesses. | T40 execution digest, T45 lifecycle records, T46 export, T47 session freeze |

### Verdict version 1

The JSON object carries `verdict_version` (integer `1`), `mode` (`ci` or `diagnostic`), `outcome`, `reason`, `coverage`, `inconclusive_keys`, nullable `violation` / `invalid_input` fields, and a `checks` array. Each check identifies its `scope` (including the partition or key when applicable), `key`, `outcome`, `reason`, `coverage`, and `witness_refs`. Coverage distinguishes complete, partial and unknown. Preserve per-check results independently of the overall outcome. `oracle::VerdictV1` and `oracle::TraceVerdictExportV1` implement this schema for `chaos-cli replay --export-verdict` (diagnostic mode; legacy `--export-trace` and `replay` exit codes remain unchanged pending `T51`) and `chaos-wasm`'s additive `*_verdict_v1` exports (`Q01`). `VerdictV1::from_json_str` and `TraceVerdictExportV1::from_json_str` reject missing, malformed, or unsupported `verdict_version` values without downgrading.

| Exit | Outcome | Meaning |
|---|---|---|
| 0 | `verified` | Required work and checks completed with sufficient coverage and successful cleanup. An explicit expected-failure test passes only after observing its expected conclusive witness. |
| 1 | `violation` or `expectation_unmet` | A proven violation or a conclusive failure of the declared test expectation. Only a conclusive witness matching the mutation predicate counts as a kill. |
| 2 | `invalid_input` | Malformed data, unsupported version or invalid configuration. Include key, operation and line when known. Validate all records before search. |
| 3 | `inconclusive` | Exhausted search or memory budget, cancellation unrelated to user interrupt, or insufficient coverage. Record the cause. |
| 4 | `infrastructure_failure` | Startup, session ownership, workload, unexpected child exit, artifact I/O or cleanup failed. |
| 130 | `interrupted` | User interrupt. Reap managed children and retain interruption and cleanup evidence. |

On aggregation, user interrupt and infrastructure failure take precedence over a history verdict. Invalid input prevents certification. In a well-formed, completed session, a proven violating partition still yields exit 1 when another partition is inconclusive, with partial coverage recorded. A missing expected witness yields exit 1 only when the required checks concluded. Otherwise insufficient evidence yields exit 3. Diagnostic mode reports observations separately and cannot act as a CI verdict.

### Session version 1

A session records `kind`, `session_id`, `status` (`running`, `completed`, `failed` or `interrupted`), its termination reason when stopped, and evidence links. A proxy session owns its children and history artifact. Check completion of the workload and integrity and provenance of the history, then verify cleanup of the processes and listeners owned by the session. Record cleanup as `pending`, `succeeded`, `failed`, `unknown` or `not_applicable`. A valid partial history remains diagnostic if startup, workload, collection or teardown failed.

A simulation session records its normalized config, explicit requested horizon and actual virtual time, and the ordered actions accepted with their virtual timestamps. Distinguish resumable sessions from terminated ones, including a latched failure. Step continues from the current cursor. Finish or a latched failure freezes evidence and rejects further mutations until reset. Equal-time actions and the inclusion of boundary events must have deterministic semantics specified and tested by T47. Reset opens a fresh session. Virtual actions do not imply process lifecycle evidence.

### Execution versions and root seed

Execution identity includes engine family, execution version, root seed, normalized configuration, fault version and mask, and ordered actions. Historical parity comparisons also need the build revision and target. A historical trace with insufficient execution identity remains inspectable.

- **Legacy execution** preserves the audited behavior in its original engine and build. Native and interactive WASM derive the queue's ChaCha8 seed from the root and the pre-generated schedule's seed from `root XOR 0xC4A05EEDCAFEBABE`. The queue shares draws among workload, network and dirty reboot. Election timers use per-node SplitMix64. At boot its seed is `root XOR wrapping_u64(node_id * 0x9E3779B97F4A7C15)`. At restart, substitute `wrapping_u64(root + 0x51A7E7E1D00D1234 * restart_count)` for the root before mixing the node ID. These rules do not establish parity for target-width sampling or for the separate runners.
- **Execution version 1** retains those derivations and stream ownership. T38 pins fixed-width sampling, scaling, overflow and draw order in the architecture before publishing new goldens. T39 checks both targets. Historical goldens stay tied to their original engine and build.
- **Execution version 2** is reserved for isolated streams in the shared simulation session. Seed each ChaCha8 derivation with the same root using the locked `ChaCha8Rng::seed_from_u64` mapping. Set the 64-bit stream ID to 0 for workload, 1 for transport, 2 for scheduled faults and 3 for reactive faults. Start each at word position 0 and give each consumer its own generator. For election randomness, use stream ID `2^32 + u64(node_id)` and seek to 32-bit word position `2 * u128(generation)`, where generation 0 is boot and each accepted restart increments it. Read one `next_u64` and pass it as the election seed to the node constructor, which applies the existing node-ID mix before SplitMix64. Check counter exhaustion rather than recycling a generation. This isolates draw consumption. It does not isolate consequences such as a packet loss changing which workload events happen. T47 owns adoption when both adapters use the shared session, with a fresh parity run before claiming equivalence.

Pin the seed expansion and generator outputs with fixture vectors. Record a new execution version for changes to sampling, stream ownership, action order or draw-consumption rules that invalidate existing goldens. Never substitute host pointer width, wall time, entropy or process IDs into simulated draws. A real-runtime seed identifies configured random inputs. Socket scheduling, process timing and disk behavior require independently collected evidence.

### Fault version 1

Name the catalog and stable fault kind within it. Distinguish a scheduled fault instance, identified by its schedule and fault ID, from a reactive or user action and from a mutation flag. A scheduled mask applies to a specific versioned schedule. Generate identities before masking and preserve their order and IDs when masking. A legacy numeric ID has meaning only with the original schedule inputs. Never apply an old mask to a new schedule by matching integers.

Record the source, target (ordered source/destination for a link), planned or triggering time, observed application or disposition, and the associated crash generation for automatic recovery. Apply recovery only to its owning generation. A scheduled reboot without observation remains intent. Record nested or overlapping fault lifecycles separately so healing one action does not imply healing all.

### Evidence version 1

Record provenance and execution identity, requested and actual durations, truncation and reduction state, coverage and check outcomes for safety, search and recovery. Use decimal strings for 64-bit identifiers, times and seed values in the new JSON format, with exact range validation by readers. Identify digest algorithm and byte scope, including the execution and evidence versions. The legacy recorder digest and a complete execution digest are separate attestations.

When available, reference decisive event IDs, conflicting apply identities, operation dependencies and exact witness snapshots. If only an earlier snapshot is available, label its capture time and age, and mark the exact snapshot unknown. Use `null` for unavailable values within a defined field and an explicit `unknown` check status. Unknown evidence does not prove success, failure, delivery, cleanup or recovery.

For legacy traces, retain original bytes and digest. An inspection reader may ignore unknown object members while rendering known fields. If an event tag is unknown, preserve the raw event and mark its position as an inspection gap. Code that verifies or replays must report unsupported event semantics when an unknown tag affects the required check. Ignoring unknown fields is permitted only where the supported schema defines them as non-semantic. Structural validation still applies to known fields. Do not erase unknown data during migration or use a projected trace to claim a complete replay. A null legacy `violation` field means no violation was recorded. It does not attest coverage or recovery. Legacy `delivered_ns` may be a scheduled delivery and cannot attest dispatch.

## Migration examples

- **Legacy V1 trace:** `viewer/samples/figure8.json` stays a TraceFile. A companion evidence object can reference the original trace and its reported `StateMachineSafety` message while declaring `decisive_event_id: null` until the exact event is verified. Never replace the legacy digest with a hash of that companion.
- **Legacy histories:** A successful V1 CAS records the post-swap value in `current`. V2 `HistoryOp` KV records the pre-swap value. For a swap from `v2` to `v3`, V1 reports `v3` and V2 reports `v2`. Wrapping either format in a manifest must declare the original format and semantics. A conversion requires an explicit adapter and verification.
- **Remaining unknown:** A legacy replay that exits 0 and prints a violation supplies an observed violation report. Migrate the report as historical evidence. A versioned CI verdict needs enough evidence for its requested check and exit mapping.
- **Failed workload:** A proxy session with a nonzero workload exit and valid partial NDJSON records `status: failed`. In CI mode its verdict is `infrastructure_failure` (4). A checker may report on the partial history in diagnostic mode.
- **Future version:** A versioned reader that supports evidence version 1 reports `evidence_version: 2` as unsupported input. A legacy TraceFile API still takes the original TraceFile shape.

## Compatibility matrix

| Surface | Current or historical input | Versioned compatibility requirement | Evidence at T22 |
|---|---|---|---|
| V1 | Raft messages/state, V1 `OpRecord`, TraceFile with numeric time and IDs | Preserve existing wire and disk representations, post-swap CAS and the TraceFile reader. Export structured evidence separately. | Two checked-in traces inspected. Exact decisive event and full replay identity may be unknown. |
| V2 | External NDJSON/JSON history, proxy config, WASM methods | Preserve pre-swap KV CAS, established input shapes and legacy method signatures. Explicit version selection for new artifacts. | Two shipped NDJSON files inspected. Legacy CLI verified the five-op KV fixture. |
| Native simulator | Seed/config-based batch run with legacy recorder digest | Pin execution and fault identities. Keep legacy goldens and compare version-specific results. | T21 reproduced native baseline. T22 reproduced the historical stale-read report and exit 0. |
| wasm32 | Historical interactive runner and legacy TraceFile output | Keep existing exports callable. Expose versioned results separately. Prove parity with executed WASM under identical config and actions. | Historical audit reported a divergence. The original WASM artifacts and current parity are unknown. |
| CLI | Existing `verify`, `proxy-test`, replay and campaign modes | Preserve readers and document command-specific exit changes when adopting verdict version 1. Reject unsupported versions at version-aware entry points. | Legacy exit behavior observed. Versioned producers and fixture tests are pending. |
| Real runtime and proxy | TCP nodes, persistent state, configured workload and proxy faults | Validate session ownership and cleanup before certifying live history. Preserve existing durable state. Treat observed schedule and outcomes as evidence. | Original live history and process logs from the audit are unavailable. Versioned session and new recovery evidence are unknown. |

Producer tickets must test supported legacy fixtures and explicit unsupported versions. Where an existing reader cannot consume the new representation, test the old entry point with its original shape and the separately versioned entry point with both supported and rejected versions. Test missing required versions and unknown evidence without asserting successful verification.
