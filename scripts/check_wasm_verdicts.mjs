#!/usr/bin/env node
// Verifies Q01 versioned VerdictV1 exports against an actual compiled chaos_wasm.wasm
// binary (no wasm-pack/wasm-bindgen CLI required) and native chaos-cli replay outputs.
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

function parseArgs(argv) {
  const opts = {
    wasm: process.env.CHAOS_WASM_PATH || "target/wasm32-unknown-unknown/debug/chaos_wasm.wasm",
    cli: process.env.CHAOS_CLI_PATH || "target/debug/chaos-cli",
    tmp: process.env.TMPDIR || os.tmpdir(),
    nativeVerdicts: null,
  };
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === "--wasm" && argv[i + 1]) opts.wasm = argv[++i];
    else if (arg === "--cli" && argv[i + 1]) opts.cli = argv[++i];
    else if (arg === "--tmp" && argv[i + 1]) opts.tmp = argv[++i];
    else if (arg === "--native-verdicts" && argv[i + 1]) opts.nativeVerdicts = argv[++i];
    else throw new Error(`Unknown or incomplete argument: ${arg}`);
  }
  return opts;
}

function instantiateWasm(wasmPath) {
  const bytes = fs.readFileSync(wasmPath);
  const mod = new WebAssembly.Module(bytes);
  let memory;
  const placeholder = new Proxy(
    {
      __wbindgen_describe: () => {},
      __wbindgen_describe_generic_import: () => {},
      __wbindgen_object_drop_ref: () => {},
    },
    {
      get(target, prop) {
        if (prop in target) return target[prop];
        if (typeof prop === "string" && prop.startsWith("__wbg___wbindgen_throw_")) {
          return (ptr, len) => {
            const msg = new TextDecoder().decode(new Uint8Array(memory.buffer, ptr, len));
            throw new Error(`wasm throw: ${msg}`);
          };
        }
        return () => 0;
      },
    },
  );
  const imports = {
    __wbindgen_placeholder__: placeholder,
    __wbindgen_externref_xform__: {
      __wbindgen_externref_statics_end: () => 0,
      __wbindgen_externref_table_grow: () => 0,
      __wbindgen_externref_table_set_null: () => {},
    },
  };
  const inst = new WebAssembly.Instance(mod, imports);
  const ex = inst.exports;
  memory = ex.memory;
  const enc = new TextEncoder();
  const dec = new TextDecoder();
  const findExport = (re) => {
    const hit = Object.entries(ex).find(([name]) => re.test(name));
    assert.ok(hit, `missing wasm export matching ${re}`);
    return hit[1];
  };
  const retptr = ex.__wbindgen_malloc(16, 4) >>> 0;
  const fns = {
    newLab: findExport(/^wasmchaoslab_new_[0-9a-f]+$/),
    freeLab: findExport(/^__wbg_wasmchaoslab_free_[0-9a-f]+$/),
    runLegacy: findExport(/^wasmchaoslab_run_duration_ms_[0-9a-f]+$/),
    runVerdict: findExport(/^wasmchaoslab_run_duration_ms_verdict_v1_[0-9a-f]+$/),
    runVerdictMax: findExport(/^wasmchaoslab_run_duration_ms_verdict_v1_with_max_nodes_[0-9a-f]+$/),
    stepLegacy: findExport(/^wasmchaoslab_step_ms_[0-9a-f]+$/),
    stepVerdict: findExport(/^wasmchaoslab_step_ms_verdict_v1_[0-9a-f]+$/),
    stepVerdictMax: findExport(/^wasmchaoslab_step_ms_verdict_v1_with_max_nodes_[0-9a-f]+$/),
    shrinkLegacy: findExport(/^wasmchaoslab_shrink_and_export_[0-9a-f]+$/),
    shrinkVerdict: findExport(/^wasmchaoslab_shrink_and_export_verdict_v1_[0-9a-f]+$/),
    evalHistory: findExport(/^evaluate_history_verdict_v1_[0-9a-f]+$/),
  };

  function passStr(str) {
    const buf = enc.encode(str);
    const ptr = ex.__wbindgen_malloc(buf.length, 1) >>> 0;
    new Uint8Array(ex.memory.buffer).set(buf, ptr);
    return [ptr, buf.length];
  }

  function takeRetJson() {
    const dv = new DataView(ex.memory.buffer);
    const ptr = dv.getUint32(retptr, true);
    const len = dv.getUint32(retptr + 4, true);
    const text = dec.decode(new Uint8Array(ex.memory.buffer, ptr, len));
    ex.__wbindgen_free(ptr, len, 1);
    return JSON.parse(text);
  }

  function withLab(seed, profile, bug, body) {
    const [p1, l1] = passStr(profile);
    const [p2, l2] = passStr(bug);
    fns.newLab(retptr, BigInt(seed), p1, l1, p2, l2);
    const dv = new DataView(ex.memory.buffer);
    const labPtr = dv.getUint32(retptr, true);
    assert.equal(dv.getUint32(retptr + 8, true), 0, `WasmChaosLab::new failed for ${profile}/${bug}`);
    try {
      return body({
        runLegacy: (ms) => (fns.runLegacy(retptr, labPtr, BigInt(ms)), takeRetJson()),
        runVerdict: (ms) => (fns.runVerdict(retptr, labPtr, BigInt(ms)), takeRetJson()),
        runVerdictMax: (ms, max) => (fns.runVerdictMax(retptr, labPtr, BigInt(ms), max), takeRetJson()),
        stepLegacy: (ms) => (fns.stepLegacy(retptr, labPtr, BigInt(ms)), takeRetJson()),
        stepVerdict: (ms) => (fns.stepVerdict(retptr, labPtr, BigInt(ms)), takeRetJson()),
        stepVerdictMax: (ms, max) => (fns.stepVerdictMax(retptr, labPtr, BigInt(ms), max), takeRetJson()),
        shrinkLegacy: (ms) => (fns.shrinkLegacy(retptr, labPtr, BigInt(ms)), takeRetJson()),
        shrinkVerdict: (ms) => (fns.shrinkVerdict(retptr, labPtr, BigInt(ms)), takeRetJson()),
      });
    } finally {
      fns.freeLab(labPtr, 0);
    }
  }

  function evalHistory(rawJson, maxNodes) {
    const [p, l] = passStr(rawJson);
    fns.evalHistory(retptr, p, l, maxNodes);
    return takeRetJson();
  }

  return { withLab, evalHistory, close: () => ex.__wbindgen_free(retptr, 16, 4) };
}

function assertLegacyTraceShape(obj, label) {
  assert.ok(!("verdict_version" in obj), `${label}: legacy TraceFile must omit verdict_version`);
  assert.deepEqual(Object.keys(obj).sort(), ["events", "metadata", "violation"], label);
  assert.equal(typeof obj.metadata.blake3_hash, "string", label);
  assert.equal(obj.metadata.blake3_hash.length, 64, label);
}

function assertVerdictV1(v, label) {
  assert.equal(v.verdict_version, 1, `${label}: verdict_version`);
  assert.equal(v.mode, "diagnostic", `${label}: mode`);
  assert.equal(typeof v.reason, "string", `${label}: reason`);
  assert.ok("violation" in v, `${label}: missing nullable violation field`);
  assert.ok("invalid_input" in v, `${label}: missing nullable invalid_input field`);
  assert.ok(Array.isArray(v.inconclusive_keys), `${label}: inconclusive_keys`);
  assert.ok(Array.isArray(v.checks), `${label}: checks`);
  for (const check of v.checks) {
    assert.ok("key" in check, `${label}: check missing nullable key field`);
    assert.ok(Array.isArray(check.witness_refs), `${label}: check missing witness_refs`);
  }
}

function assertPartialOrder(verdict, violKey, expectInc, violBeforeInc, label) {
  assertVerdictV1(verdict, label);
  assert.equal(verdict.outcome, "violation", `${label}: outcome`);
  assert.equal(verdict.coverage, "partial", `${label}: coverage`);
  assert.deepEqual(verdict.inconclusive_keys, expectInc, `${label}: inconclusive_keys`);
  assert.equal(verdict.violation.oracle, "Linearizability", `${label}: oracle`);
  assert.ok(verdict.violation.message.includes(`Key '${violKey}':`), `${label}: witness key`);
  const violIdx = verdict.checks.findIndex((c) => c.key === violKey);
  const incIdx = verdict.checks.findIndex((c) => c.key === expectInc[0]);
  assert.ok(violIdx >= 0 && incIdx >= 0, `${label}: missing expected checks`);
  if (violBeforeInc) {
    assert.ok(violIdx < incIdx, `${label}: expected viol before inc`);
  } else {
    assert.ok(incIdx < violIdx, `${label}: expected inc before viol`);
  }
  assert.equal(verdict.checks[violIdx].outcome, "violation", `${label}: viol check outcome`);
  assert.equal(verdict.checks[violIdx].coverage, "complete", `${label}: viol check coverage`);
  assert.equal(verdict.checks[violIdx].witness_refs.length, 1, `${label}: witness ref`);
  for (const incKey of expectInc) {
    const ic = verdict.checks.find((c) => c.key === incKey);
    assert.ok(ic, `${label}: missing inc check ${incKey}`);
    assert.equal(ic.outcome, "inconclusive", `${label}: inc check outcome`);
    assert.equal(ic.coverage, "unknown", `${label}: inc check coverage`);
    assert.deepEqual(ic.witness_refs, [], `${label}: inc check witness_refs`);
  }
}

function buildPartialOps(violKey, incKey) {
  const ops = [
    {
      op_id: 1,
      client_id: 1,
      key: violKey,
      invoke_ns: 10,
      complete_ns: 20,
      cmd: { Get: { key: violKey } },
      result: { Value: "ghost" },
    },
  ];
  for (let i = 0; i < 6; i += 1) {
    ops.push({
      op_id: 10 + i,
      client_id: i,
      key: incKey,
      invoke_ns: 100 + i,
      complete_ns: 200 + i,
      cmd: { Put: { key: incKey, value: `v${i}` } },
      result: "Ok",
    });
  }
  return ops;
}

function main() {
  const opts = parseArgs(process.argv.slice(2));
  assert.ok(fs.existsSync(opts.wasm), `missing wasm binary: ${opts.wasm}`);
  assert.ok(fs.existsSync(opts.cli), `missing chaos-cli binary: ${opts.cli}`);
  assert.ok(
    opts.nativeVerdicts && fs.existsSync(opts.nativeVerdicts),
    "missing --native-verdicts JSON file (generate via CHAOS_DUMP_NATIVE_VERDICTS=<path> cargo test --locked -p chaos-wasm verdict_v1_batch_step_shrink_and_history_preserve_partial_and_controls)",
  );
  const wasm = instantiateWasm(opts.wasm);
  const workDir = fs.mkdtempSync(path.join(opts.tmp, "q01-wasm-verdicts-"));
  const nativeMap = JSON.parse(fs.readFileSync(opts.nativeVerdicts, "utf8"));

  try {
    // 1. Direct history verdict checks (both partial key orders + controls + optional native parity).
    const historyCases = [
      ["partial_a_viol_b_inc", JSON.stringify(buildPartialOps("a", "b")), 2, "violation", "partial", ["b"], "Key 'a'"],
      ["partial_a_inc_b_viol", JSON.stringify(buildPartialOps("b", "a")), 2, "violation", "partial", ["a"], "Key 'b'"],
      [
        "complete",
        JSON.stringify([{ op_id: 1, client_id: 1, key: "k0", invoke_ns: 10, complete_ns: 20, cmd: { Get: { key: "k0" } }, result: { Value: null } }]),
        2,
        "verified",
        "complete",
        [],
        null,
      ],
      [
        "invalid",
        JSON.stringify([{ op_id: 2, client_id: 1, key: "k0", invoke_ns: 30, complete_ns: 20, cmd: { Get: { key: "k0" } }, result: { Value: null } }]),
        2,
        "invalid_input",
        "unknown",
        [],
        null,
      ],
      [
        "all_inconclusive",
        JSON.stringify(buildPartialOps("k0", "k0").slice(1)),
        2,
        "inconclusive",
        "unknown",
        ["k0"],
        null,
      ],
      ["malformed_json", "{bad", 2, "invalid_input", "unknown", [], null],
    ];
    for (const [name, raw, maxNodes, outcome, coverage, incKeys, msgPart] of historyCases) {
      const v = wasm.evalHistory(raw, maxNodes);
      assertVerdictV1(v, name);
      assert.equal(v.outcome, outcome, `${name}: outcome`);
      assert.equal(v.coverage, coverage, `${name}: coverage`);
      assert.deepEqual(v.inconclusive_keys, incKeys, `${name}: inconclusive_keys`);
      if (name === "complete") {
        assert.equal(v.checks.length, 1, "complete history must emit only linearizability check");
        assert.equal(v.checks[0].scope, "linearizability");
      }
      if (msgPart) {
        const violKey = incKeys[0] === "a" ? "b" : "a";
        assertPartialOrder(v, violKey, incKeys, violKey < incKeys[0], name);
      }
      assert.ok(name in nativeMap, `native-verdicts missing required case: ${name}`);
      assert.deepEqual(v, nativeMap[name], `${name}: native vs wasm verdict mismatch`);
    }

    // 2. Actual WASM batch + step partial verdicts in both key orders + controls + latching.
    wasm.withLab(42, "clean", "none", (lab) => {
      const legacy = lab.runLegacy(12000);
      assertLegacyTraceShape(legacy, "wasm batch clean legacy");
      const ver = lab.runVerdict(12000);
      assertVerdictV1(ver.verdict, "wasm batch clean");
      assert.equal(ver.verdict.outcome, "verified");
      assert.equal(ver.verdict.coverage, "complete");
      assert.equal(ver.trace.metadata.blake3_hash, legacy.metadata.blake3_hash);
      const inc = lab.runVerdictMax(12000, 1);
      assertVerdictV1(inc.verdict, "wasm batch inconclusive");
      assert.equal(inc.verdict.outcome, "inconclusive");
      assert.ok(inc.verdict.inconclusive_keys.length > 0);
      assert.equal(inc.trace.violation, null);
      const cleanShrink = lab.shrinkVerdict(2000);
      assertVerdictV1(cleanShrink.verdict, "wasm shrink clean");
      assert.equal(cleanShrink.verdict.outcome, "expectation_unmet");
      assert.equal(cleanShrink.trace, null);
      const cleanShrinkLegacy = lab.shrinkLegacy(2000);
      assert.equal(cleanShrinkLegacy.outcome, "no_violation");
    });

    for (const [seed, durMs, maxNodes, violKey, expectInc, violBeforeInc] of [
      [2, 30000, 150, "k1", ["k3"], true],
      [5, 30000, 40, "k2", ["k0", "k1", "k3"], false],
    ]) {
      const batch = wasm.withLab(seed, "partition-storm", "stale-leader-read", (lab) =>
        lab.runVerdictMax(durMs, maxNodes),
      );
      assertPartialOrder(
        batch.verdict,
        violKey,
        expectInc,
        violBeforeInc,
        `wasm batch partial seed=${seed}`,
      );
      assert.deepEqual(batch.trace.violation, batch.verdict.violation);
    }

    for (const [seed, durMs, maxNodes, violKey, expectInc, violBeforeInc] of [
      [2, 20000, 130, "k0", ["k1", "k2", "k3"], true],
      [3, 20000, 150, "k3", ["k0", "k1", "k2"], false],
    ]) {
      const [step1, step2] = wasm.withLab(seed, "partition-storm", "stale-leader-read", (lab) => [
        lab.stepVerdictMax(durMs, maxNodes),
        lab.stepVerdict(0),
      ]);
      assertPartialOrder(
        step1.verdict,
        violKey,
        expectInc,
        violBeforeInc,
        `wasm step partial seed=${seed}`,
      );
      assert.deepEqual(step1.trace.violation, step1.verdict.violation);
      assert.deepEqual(step2, step1, `wasm step partial latch seed=${seed}`);
    }

    // Step inconclusive-with-partial-verified control (no violation, k1 verified, others inconclusive).
    wasm.withLab(2, "partition-storm", "stale-leader-read", (lab) => {
      const partialInc = lab.stepVerdictMax(15000, 110);
      assertVerdictV1(partialInc.verdict, "wasm step inconclusive partial");
      assert.equal(partialInc.verdict.outcome, "inconclusive");
      assert.equal(partialInc.verdict.coverage, "partial");
      assert.deepEqual(partialInc.verdict.inconclusive_keys, ["k0", "k2", "k3"]);
      assert.equal(partialInc.verdict.violation, null);
    });

    // Legacy step + failing shrink controls.
    wasm.withLab(42, "clean", "none", (lab) => {
      assertLegacyTraceShape(lab.stepLegacy(500), "wasm step clean legacy");
    });
    wasm.withLab(42, "clean", "none", (lab) => {
      const s1 = lab.stepVerdictMax(2000, 1);
      const s2 = lab.stepVerdict(0);
      assertVerdictV1(s1.verdict, "wasm step inconclusive");
      assert.equal(s1.verdict.outcome, "inconclusive");
      assert.deepEqual(s2, s1, "wasm step inconclusive latch");
    });
    wasm.withLab(2, "partition-storm", "stale-leader-read", (lab) => {
      const legacy = lab.shrinkLegacy(30000);
      assertLegacyTraceShape(legacy, "wasm shrink failing legacy");
      assert.equal(legacy.metadata.shrunk, true);
      const ver = lab.shrinkVerdict(30000);
      assertVerdictV1(ver.verdict, "wasm shrink failing");
      assert.equal(ver.verdict.outcome, "violation");
      assert.equal(ver.verdict.coverage, "complete");
      assert.deepEqual(ver.trace.violation, ver.verdict.violation);
      assert.equal(ver.trace.metadata.blake3_hash, legacy.metadata.blake3_hash);
    });

    // 3. Native CLI legacy TraceFile + versioned VerdictV1 companion exports (required).
    const cliCases = [
      ["clean", ["--seed", "42", "--profile", "clean", "--sim-duration", "12s"], "verified", "complete", false],
      ["stale", ["--seed", "1", "--profile", "partition-storm", "--sim-duration", "30s", "--inject-bug", "stale-leader-read"], "violation", "complete", false],
      ["stale-shrunk", ["--seed", "1", "--profile", "partition-storm", "--sim-duration", "30s", "--inject-bug", "stale-leader-read", "--shrink"], "violation", "complete", true],
    ];
    for (const [label, args, outcome, coverage, shrunk] of cliCases) {
      const tracePath = path.join(workDir, `${label}-trace.json`);
      const verdictPath = path.join(workDir, `${label}-verdict.json`);
      const stdout = execFileSync(
        opts.cli,
        ["replay", ...args, "--export-trace", tracePath, "--export-verdict", verdictPath],
        { encoding: "utf8" },
      );
      const traceObj = JSON.parse(fs.readFileSync(tracePath, "utf8"));
      const exportObj = JSON.parse(fs.readFileSync(verdictPath, "utf8"));
      assertLegacyTraceShape(traceObj, `cli ${label} legacy trace`);
      assertVerdictV1(exportObj.verdict, `cli ${label} verdict`);
      assert.equal(exportObj.verdict.outcome, outcome, `cli ${label} outcome`);
      assert.equal(exportObj.verdict.coverage, coverage, `cli ${label} coverage`);
      assert.deepEqual(exportObj.verdict.violation, traceObj.violation, `cli ${label} verdict violation`);
      assert.equal(exportObj.trace.metadata.blake3_hash, traceObj.metadata.blake3_hash);
      assert.deepEqual(exportObj.trace.violation, traceObj.violation);
      assert.equal(exportObj.trace.metadata.shrunk, shrunk);
      if (outcome === "violation") {
        assert.ok(stdout.includes("coverage="), `cli ${label} stdout missing coverage=`);
      }
    }

    console.log("PASS: check_wasm_verdicts.mjs verified native-vs-WASM history verdict parity, WASM batch/step/shrink partial verdicts, controls, CLI exports, and legacy decoding.");
  } finally {
    wasm.close();
    fs.rmSync(workDir, { recursive: true, force: true });
  }
}

main();
