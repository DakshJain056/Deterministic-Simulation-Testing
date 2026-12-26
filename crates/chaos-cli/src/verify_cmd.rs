//! `chaos-cli verify` subcommand: language-agnostic NDJSON linearizability CI gate,
//! ASCII interval timeline renderer, and standalone zero-server HTML counterexample report.

use crate::WallTimer;
use oracle::generic_models::parse_jsonl_history_with_lines;
use oracle::{
    check_validated_generic_history_with_config, shrink_history_with_config, CheckCoverage,
    GenericLinearizabilityResult, GenericOp, GenericResult, HistoryOp, InvalidGenericHistory,
    LinearizabilityConfig, ModelKind, ValidatedGenericHistory,
};
use std::fs;
use std::path::Path;
use std::process::ExitCode;

/// Width in monospace columns of the rendered interval bar in ASCII timelines.
const TIMELINE_BAR_WIDTH: usize = 40;

/// Failure returned by [`load_history_snapshot_with_hooks`].
#[derive(Debug)]
pub(crate) enum HistoryLoadError {
    Io(std::io::Error),
    Parse(String),
    Invalid(InvalidGenericHistory),
}

type ParseHistoryFn<'a> = dyn FnMut(&str) -> Result<Vec<(usize, HistoryOp)>, String> + 'a;

/// Injectable ingestion stages so tests can assert one read, parse, and admission pass.
pub(crate) struct HistoryIngestHooks<'a> {
    pub(crate) read: &'a mut dyn FnMut(&Path) -> std::io::Result<String>,
    pub(crate) parse: &'a mut ParseHistoryFn<'a>,
    pub(crate) admit: &'a mut dyn FnMut(
        Vec<(usize, HistoryOp)>,
        ModelKind,
    ) -> Result<ValidatedGenericHistory, InvalidGenericHistory>,
}

pub(crate) fn with_default_ingest_hooks<R>(f: impl FnOnce(&mut HistoryIngestHooks<'_>) -> R) -> R {
    let mut read = |path: &Path| fs::read_to_string(path);
    let mut parse = |raw: &str| parse_jsonl_history_with_lines(raw);
    let mut admit =
        |indexed: Vec<(usize, HistoryOp)>, model: ModelKind| {
            ValidatedGenericHistory::from_indexed_ops(indexed, model)
        };
    let mut hooks = HistoryIngestHooks {
        read: &mut read,
        parse: &mut parse,
        admit: &mut admit,
    };
    f(&mut hooks)
}

pub(crate) fn load_history_snapshot_with_hooks(
    input_path: &Path,
    model: ModelKind,
    hooks: &mut HistoryIngestHooks<'_>,
) -> Result<ValidatedGenericHistory, HistoryLoadError> {
    let raw = (hooks.read)(input_path).map_err(HistoryLoadError::Io)?;
    let indexed_ops = (hooks.parse)(&raw).map_err(HistoryLoadError::Parse)?;
    (hooks.admit)(indexed_ops, model).map_err(HistoryLoadError::Invalid)
}

pub(crate) fn format_parse_error(path: &Path, err: &str) -> String {
    format!("error: invalid NDJSON history '{}': {err}", path.display())
}

pub(crate) fn format_invalid_history(path: Option<&Path>, err: &InvalidGenericHistory) -> String {
    let path_part = path.map_or_else(String::new, |p| format!(" '{}'", p.display()));
    let op_part = err
        .op_id
        .map_or_else(String::new, |id| format!(", op={id}"));
    let line_part = err.line.map_or_else(String::new, |ln| format!(", line={ln}"));
    format!(
        "error: invalid history{path_part} (key='{}'{op_part}{line_part}): {}",
        err.key, err.message
    )
}

/// Executes `chaos-cli verify` and returns the documented exit code (`0`, `1`, `2`, or `3`).
pub(crate) fn run_verify(
    input_path: &Path,
    model_str: &str,
    do_shrink: bool,
    html_path: Option<&Path>,
    json_out_path: Option<&Path>,
) -> ExitCode {
    ExitCode::from(execute_verify(
        input_path,
        model_str,
        do_shrink,
        html_path,
        json_out_path,
    ))
}

pub(crate) fn execute_verify(
    input_path: &Path,
    model_str: &str,
    do_shrink: bool,
    html_path: Option<&Path>,
    json_out_path: Option<&Path>,
) -> u8 {
    execute_verify_with_config(
        input_path,
        model_str,
        do_shrink,
        html_path,
        json_out_path,
        &LinearizabilityConfig::default(),
    )
}

pub(crate) fn execute_verify_with_config(
    input_path: &Path,
    model_str: &str,
    do_shrink: bool,
    html_path: Option<&Path>,
    json_out_path: Option<&Path>,
    config: &LinearizabilityConfig,
) -> u8 {
    with_default_ingest_hooks(|hooks| {
        execute_verify_with_hooks(
            input_path,
            model_str,
            do_shrink,
            html_path,
            json_out_path,
            config,
            hooks,
        )
    })
}

pub(crate) fn execute_verify_with_hooks(
    input_path: &Path,
    model_str: &str,
    do_shrink: bool,
    html_path: Option<&Path>,
    json_out_path: Option<&Path>,
    config: &LinearizabilityConfig,
    hooks: &mut HistoryIngestHooks<'_>,
) -> u8 {
    let model = match ModelKind::from_cli_name(model_str) {
        Ok(m) => m,
        Err(err) => {
            eprintln!("error: {err}");
            return 2;
        }
    };

    let snapshot = match load_history_snapshot_with_hooks(input_path, model, hooks) {
        Ok(s) => s,
        Err(HistoryLoadError::Io(err)) => {
            eprintln!("error: failed to read '{}': {err}", input_path.display());
            return 2;
        }
        Err(HistoryLoadError::Parse(err)) => {
            eprintln!("{}", format_parse_error(input_path, &err));
            return 2;
        }
        Err(HistoryLoadError::Invalid(err)) => {
            eprintln!("{}", format_invalid_history(None, &err));
            return 2;
        }
    };

    if snapshot.is_empty() {
        eprintln!(
            "error: invalid history '{}': history contains no operations",
            input_path.display()
        );
        return 2;
    }

    verify_snapshot(
        input_path,
        &snapshot,
        do_shrink,
        html_path,
        json_out_path,
        config,
    )
}

/// Adjudicates an already-validated immutable snapshot without touching the filesystem or
/// repeating parse/admission checks.
pub(crate) fn verify_snapshot(
    source_path: &Path,
    snapshot: &ValidatedGenericHistory,
    do_shrink: bool,
    html_path: Option<&Path>,
    json_out_path: Option<&Path>,
    config: &LinearizabilityConfig,
) -> u8 {
    let model = snapshot.model();
    let total_ops = snapshot.len();
    let key_count = snapshot.key_count();

    let timer = WallTimer::start();
    let result = check_validated_generic_history_with_config(snapshot, config);
    let elapsed_ms = timer.elapsed_ms_f64();

    match result {
        GenericLinearizabilityResult::Valid => {
            println!(
                "PASS: verified {total_ops} ops across {key_count} keys in {:.2} ms (coverage=complete)",
                elapsed_ms
            );
            0
        }
        GenericLinearizabilityResult::Invalid {
            key,
            op_id,
            line,
            message,
        } => {
            let err = InvalidGenericHistory {
                key,
                op_id,
                line,
                message,
            };
            eprintln!("{}", format_invalid_history(None, &err));
            2
        }
        GenericLinearizabilityResult::Inconclusive {
            key,
            message,
            coverage,
            inconclusive_keys,
            ..
        } => {
            println!(
                "INCONCLUSIVE: linearizability search incomplete on key '{key}' (model={}, coverage={})",
                model.as_str(),
                coverage.as_str()
            );
            println!("Inconclusive key(s): {}", inconclusive_keys.join(", "));
            println!("Reason: {message}");
            3
        }
        GenericLinearizabilityResult::Violation {
            key,
            message,
            involved_ops,
            coverage,
            inconclusive_keys,
            ..
        } => {
            let original_key_ops = involved_ops.len();
            let (display_ops, display_message, shrunk_from) = if do_shrink {
                if let Some(shrunk) = shrink_history_with_config(&involved_ops, model, config) {
                    (
                        shrunk.minimal_ops,
                        shrunk.message,
                        Some((shrunk.original_op_count, shrunk.minimal_op_count)),
                    )
                } else {
                    (involved_ops, message, None)
                }
            } else {
                (involved_ops, message, None)
            };

            println!(
                "FAIL: linearizability violation on key '{key}' (model={}, coverage={})",
                model.as_str(),
                coverage.as_str()
            );
            if coverage == CheckCoverage::Partial && !inconclusive_keys.is_empty() {
                println!(
                    "Note: partial coverage; inconclusive key(s): {}",
                    inconclusive_keys.join(", ")
                );
            }
            if let Some((orig, min)) = shrunk_from {
                println!("Shrunk failing history: {orig} ops -> {min} ops");
            } else if do_shrink {
                println!(
                    "Shrunk failing history: skipped (non-shrinkable failure, {original_key_ops} ops retained)"
                );
            }
            println!("Reason: {display_message}");
            println!();
            let ascii_timeline = render_ascii_timeline(&key, &display_ops);
            print!("{ascii_timeline}");

            if let Some(path) = json_out_path {
                let json = match serde_json::to_string_pretty(&display_ops) {
                    Ok(s) => s,
                    Err(err) => {
                        eprintln!("error: failed to serialize shrunk JSON: {err}");
                        return 2;
                    }
                };
                if let Err(err) = write_file_creating_parents(path, &json) {
                    eprintln!("error: {err}");
                    return 2;
                }
                println!(
                    "Wrote {} ops JSON counterexample to {}",
                    display_ops.len(),
                    path.display()
                );
            }

            if let Some(path) = html_path {
                let html = render_html_report(
                    &source_path.display().to_string(),
                    model,
                    &key,
                    &display_message,
                    &display_ops,
                    &ascii_timeline,
                    total_ops,
                    key_count,
                    original_key_ops,
                    shrunk_from,
                    coverage,
                    &inconclusive_keys,
                    elapsed_ms,
                );
                if let Err(err) = write_file_creating_parents(path, &html) {
                    eprintln!("error: {err}");
                    return 2;
                }
                println!("Wrote standalone HTML report to {}", path.display());
            }

            1
        }
    }
}

/// Renders an aligned monospace `[invoke..complete]` interval timeline for conflicting ops.
pub(crate) fn render_ascii_timeline(key: &str, ops: &[HistoryOp]) -> String {
    if ops.is_empty() {
        return format!("Timeline for '{key}': (no operations)\n");
    }

    let mut sorted: Vec<&HistoryOp> = ops.iter().collect();
    sorted.sort_by_key(|op| {
        (
            op.invoke_ns,
            op.complete_ns.is_none(),
            op.complete_ns.unwrap_or(0),
            op.op_id,
        )
    });

    let min_t = sorted.iter().map(|op| op.invoke_ns).min().unwrap_or(0);
    let max_t = sorted
        .iter()
        .map(|op| op.complete_ns.unwrap_or(op.invoke_ns))
        .max()
        .unwrap_or(min_t);
    let span = max_t.saturating_sub(min_t);

    let mut out = String::new();
    out.push_str(&format!(
        "Timeline for key '{key}' ({} ops, t={min_t}..={max_t} ns):\n",
        sorted.len()
    ));

    let header_pad = 16usize;
    out.push_str(&format!(
        "{:<header_pad$}|{:<width$}|\n",
        "",
        format!("{min_t} ns"),
        width = TIMELINE_BAR_WIDTH
    ));

    for op in sorted {
        let start_col = map_time_to_col(op.invoke_ns, min_t, span);
        let (end_col, indeterminate) = match op.complete_ns {
            Some(done) => (map_time_to_col(done.max(op.invoke_ns), min_t, span), false),
            None => (TIMELINE_BAR_WIDTH - 1, true),
        };

        let mut bar = vec![' '; TIMELINE_BAR_WIDTH];
        if indeterminate {
            for cell in &mut bar[start_col..=end_col] {
                *cell = '>';
            }
            if start_col < TIMELINE_BAR_WIDTH {
                bar[start_col] = '[';
            }
            if let Some(last) = bar.last_mut() {
                *last = '?';
            }
        } else if start_col == end_col {
            bar[start_col] = '*';
        } else {
            for cell in &mut bar[start_col..=end_col] {
                *cell = '=';
            }
            bar[start_col] = '[';
            bar[end_col] = ']';
        }

        let bar_str: String = bar.into_iter().collect();
        let end_label = match op.complete_ns {
            Some(t) => t.to_string(),
            None => "?".to_string(),
        };
        let label = format!("op={} c={}", op.op_id, op.client_id);
        out.push_str(&format!(
            "{label:<header_pad$}|{bar_str}| [{}..={end_label}] {} => {}\n",
            op.invoke_ns,
            short_op_label(&op.op),
            short_result_label(op.result.as_ref()),
        ));
    }

    out.push_str(&format!(
        "{:<header_pad$}|{:>width$}|\n",
        "",
        format!("{max_t} ns"),
        width = TIMELINE_BAR_WIDTH
    ));
    out
}

fn map_time_to_col(t: u64, min_t: u64, span: u64) -> usize {
    if span == 0 {
        return 0;
    }
    let rel = u128::from(t.saturating_sub(min_t));
    let max_col = (TIMELINE_BAR_WIDTH - 1) as u128;
    ((rel * max_col) / u128::from(span)).min(max_col) as usize
}

fn short_op_label(op: &GenericOp) -> String {
    match op {
        GenericOp::Put { value } => format!("Put({value})"),
        GenericOp::Get => "Get".to_string(),
        GenericOp::Delete => "Delete".to_string(),
        GenericOp::Cas {
            expected,
            new_value,
        } => format!(
            "Cas({}->{new_value})",
            expected.as_deref().unwrap_or("None")
        ),
        GenericOp::Acquire { owner } => format!("Acquire({owner})"),
        GenericOp::Release { owner } => format!("Release({owner})"),
        GenericOp::CurrentOwner => "CurrentOwner".to_string(),
        GenericOp::Inc { delta } => format!("Inc({delta:+})"),
        GenericOp::ReadCounter => "ReadCounter".to_string(),
        GenericOp::Enqueue { item } => format!("Enqueue({item})"),
        GenericOp::Dequeue => "Dequeue".to_string(),
    }
}

fn short_result_label(result: Option<&GenericResult>) -> String {
    match result {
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
    }
}

/// Renders a single self-contained HTML artifact with zero external assets or `innerHTML`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn render_html_report(
    source_path: &str,
    model: ModelKind,
    key: &str,
    message: &str,
    ops: &[HistoryOp],
    ascii_timeline: &str,
    total_ops: usize,
    total_keys: usize,
    original_key_ops: usize,
    shrunk_from: Option<(usize, usize)>,
    coverage: CheckCoverage,
    inconclusive_keys: &[String],
    elapsed_ms: f64,
) -> String {
    let raw_json = serde_json::to_string_pretty(ops).unwrap_or_else(|_| "[]".to_string());
    let safe_script_json = escape_json_for_script_tag(&raw_json);
    let shrink_badge = match shrunk_from {
        Some((orig, min)) => format!("{orig} ops -> {min} ops (shrunk)"),
        None => format!("{original_key_ops} ops (unshrunk)"),
    };
    let coverage_badge = if inconclusive_keys.is_empty() {
        coverage.as_str().to_string()
    } else {
        format!(
            "{} (inconclusive: {})",
            coverage.as_str(),
            inconclusive_keys.join(", ")
        )
    };

    let mut html = String::new();
    html.push_str("<!DOCTYPE html>\n<html lang=\"en\">\n<head>\n");
    html.push_str("<meta charset=\"utf-8\">\n");
    html.push_str("<meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\n");
    html.push_str(&format!(
        "<title>chaos-sim Linearizability Violation — {}</title>\n",
        escape_html(key)
    ));
    html.push_str(
        r#"<style>
  :root {
    --bg: #f6f1e6;
    --panel: #fffcf5;
    --border: #d5cbb8;
    --ink: #27221c;
    --muted: #6c6256;
    --crimson: #b42318;
    --crimson-soft: #fdecea;
    --teal: #0f766e;
    --amber: #b45309;
    --mono: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
    --sans: system-ui, -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif;
  }
  * { box-sizing: border-box; }
  body {
    margin: 0;
    padding: 24px;
    background: var(--bg);
    color: var(--ink);
    font-family: var(--sans);
    line-height: 1.45;
  }
  .wrap { max-width: 1080px; margin: 0 auto; display: grid; gap: 16px; }
  .card {
    background: var(--panel);
    border: 1px solid var(--border);
    border-radius: 10px;
    padding: 16px 20px;
    box-shadow: 0 1px 2px rgba(39, 34, 28, 0.05);
  }
  .header { display: flex; flex-wrap: wrap; align-items: baseline; justify-content: space-between; gap: 12px; }
  .badge {
    display: inline-block;
    padding: 3px 10px;
    border-radius: 999px;
    font-size: 12px;
    font-weight: 700;
    letter-spacing: 0.04em;
    background: var(--crimson-soft);
    color: var(--crimson);
    border: 1px solid #f5c2be;
  }
  h1 { margin: 0; font-size: 20px; }
  h2 { margin: 0 0 10px; font-size: 15px; color: var(--ink); }
  .meta { display: flex; flex-wrap: wrap; gap: 10px 22px; font-size: 13px; color: var(--muted); margin-top: 8px; }
  .meta strong { color: var(--ink); }
  .alert {
    border-left: 4px solid var(--crimson);
    background: var(--crimson-soft);
    color: #7a1710;
  }
  .alert code { font-family: var(--mono); font-size: 12.5px; word-break: break-word; }
  .timeline-rows { display: grid; gap: 8px; margin-top: 10px; }
  .t-row {
    display: grid;
    grid-template-columns: 190px 1fr 270px;
    align-items: center;
    gap: 12px;
    font-size: 12.5px;
  }
  .t-label { font-family: var(--mono); color: var(--ink); }
  .t-track {
    position: relative;
    height: 22px;
    background: #efe8d8;
    border: 1px solid #dfd6c3;
    border-radius: 4px;
    overflow: hidden;
  }
  .t-bar {
    position: absolute;
    top: 3px;
    bottom: 3px;
    min-width: 6px;
    border-radius: 3px;
    background: var(--teal);
  }
  .t-bar.indet {
    background: repeating-linear-gradient(
      -45deg,
      var(--amber),
      var(--amber) 5px,
      #d97706 5px,
      #d97706 10px
    );
  }
  .t-axis {
    display: flex;
    justify-content: space-between;
    font-family: var(--mono);
    font-size: 11px;
    color: var(--muted);
    margin: 4px 282px 0 202px;
  }
  .t-detail { font-family: var(--mono); font-size: 12px; color: var(--ink); word-break: break-word; }
  pre {
    margin: 0;
    padding: 12px;
    background: #f2ecde;
    border: 1px solid #dfd6c3;
    border-radius: 6px;
    overflow-x: auto;
    font-family: var(--mono);
    font-size: 12px;
    line-height: 1.45;
  }
  @media (max-width: 820px) {
    .t-row { grid-template-columns: 1fr; gap: 4px; }
    .t-axis { margin: 4px 0 0; }
  }
</style>
</head>
<body>
<div class="wrap">
"#,
    );

    html.push_str(&format!(
        r#"  <section class="card">
    <div class="header">
      <h1>chaos-sim Universal Linearizability Report</h1>
      <span class="badge">VIOLATION</span>
    </div>
    <div class="meta">
      <span>Source: <strong>{}</strong></span>
      <span>Model: <strong>{}</strong></span>
      <span>Failing key: <strong>{}</strong></span>
      <span>History: <strong>{} ops / {} keys</strong></span>
      <span>Counterexample: <strong>{}</strong></span>
      <span>Coverage: <strong>{}</strong></span>
      <span>Check time: <strong>{:.2} ms</strong></span>
    </div>
  </section>
  <section class="card alert">
    <h2>Violation Summary</h2>
    <code>{}</code>
  </section>
  <section class="card">
    <h2>Client Interval Timeline</h2>
    <div id="timeline-mount" class="timeline-rows"></div>
    <div id="timeline-axis" class="t-axis"></div>
  </section>
  <section class="card">
    <h2>ASCII Timeline</h2>
    <pre>{}</pre>
  </section>
  <section class="card">
    <h2>Counterexample Operations (JSON)</h2>
    <pre id="json-mount">{}</pre>
  </section>
</div>
<script id="history-data" type="application/json">{}</script>
<script>
(function () {{
  "use strict";
  function el(tag, attrs, children) {{
    const node = document.createElement(tag);
    if (attrs) {{
      for (const [k, v] of Object.entries(attrs)) {{
        if (k === "style") node.setAttribute("style", v);
        else node.setAttribute(k, v);
      }}
    }}
    if (children) {{
      for (const child of children.flat(Infinity)) {{
        if (child === null || child === undefined) continue;
        node.appendChild(typeof child === "string" ? document.createTextNode(child) : child);
      }}
    }}
    return node;
  }}
  function formatOp(op) {{
    if (!op) return "";
    switch (op.type) {{
      case "Put": return "Put(" + op.value + ")";
      case "Cas": return "Cas(" + (op.expected ?? "None") + "->" + op.new_value + ")";
      case "Acquire": return "Acquire(" + op.owner + ")";
      case "Release": return "Release(" + op.owner + ")";
      case "Inc": return "Inc(" + (op.delta >= 0 ? "+" : "") + op.delta + ")";
      case "Enqueue": return "Enqueue(" + op.item + ")";
      default: return op.type;
    }}
  }}
  function formatRes(res) {{
    if (!res) return "Indeterminate";
    return res.type + " " + JSON.stringify(res);
  }}
  const rawNode = document.getElementById("history-data");
  const ops = JSON.parse(rawNode.textContent || "[]");
  ops.sort((a, b) => {{
    if (a.invoke_ns !== b.invoke_ns) return a.invoke_ns - b.invoke_ns;
    const aIndet = a.complete_ns === null || a.complete_ns === undefined;
    const bIndet = b.complete_ns === null || b.complete_ns === undefined;
    if (aIndet !== bIndet) return aIndet ? 1 : -1;
    if (!aIndet && a.complete_ns !== b.complete_ns) return a.complete_ns - b.complete_ns;
    return a.op_id - b.op_id;
  }});
  const minT = ops.length ? Math.min(...ops.map((o) => o.invoke_ns)) : 0;
  const maxT = ops.length ? Math.max(...ops.map((o) => o.complete_ns ?? o.invoke_ns)) : 0;
  const span = Math.max(1, maxT - minT);
  const mount = document.getElementById("timeline-mount");
  for (const op of ops) {{
    const leftPct = ((op.invoke_ns - minT) / span) * 100;
    const isIndet = op.complete_ns === null || op.complete_ns === undefined;
    const endT = isIndet ? maxT : Math.max(op.invoke_ns, op.complete_ns);
    const widthPct = Math.max(1.5, ((endT - op.invoke_ns) / span) * 100);
    const title = "op=" + op.op_id + " c=" + op.client_id + " [" + op.invoke_ns + "..=" + (isIndet ? "?" : op.complete_ns) + "] " + formatOp(op.op) + " => " + formatRes(op.result);
    const bar = el("div", {{
      class: isIndet ? "t-bar indet" : "t-bar",
      style: "left:" + leftPct.toFixed(2) + "%;width:" + Math.min(100 - leftPct, widthPct).toFixed(2) + "%",
      title
    }});
    const row = el("div", {{ class: "t-row" }}, [
      el("div", {{ class: "t-label" }}, ["op=" + op.op_id + " c=" + op.client_id + " [" + op.invoke_ns + "..=" + (isIndet ? "?" : op.complete_ns) + "]"]),
      el("div", {{ class: "t-track" }}, [bar]),
      el("div", {{ class: "t-detail" }}, [formatOp(op.op) + " => " + formatRes(op.result)])
    ]);
    mount.appendChild(row);
  }}
  const axis = document.getElementById("timeline-axis");
  axis.appendChild(el("span", null, [minT + " ns"]));
  axis.appendChild(el("span", null, [maxT + " ns"]));
}})();
</script>
</body>
</html>
"#,
        escape_html(source_path),
        escape_html(model.as_str()),
        escape_html(key),
        total_ops,
        total_keys,
        escape_html(&shrink_badge),
        escape_html(&coverage_badge),
        elapsed_ms,
        escape_html(message),
        escape_html(ascii_timeline),
        escape_html(&raw_json),
        safe_script_json,
    ));

    html
}

fn escape_html(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            _ => out.push(ch),
        }
    }
    out
}

fn escape_json_for_script_tag(json: &str) -> String {
    json.replace("</", "<\\/").replace("<!--", "\\u003c!--")
}

fn write_file_creating_parents(path: &Path, contents: &str) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent).map_err(|e| {
                format!(
                    "failed to create parent directory '{}': {e}",
                    parent.display()
                )
            })?;
        }
    }
    fs::write(path, contents).map_err(|e| format!("failed to write '{}': {e}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Cli, Commands};
    use clap::Parser;

    fn unique_tmp_path(name: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!("chaos_cli_t15_{}_{}", std::process::id(), name))
    }

    #[test]
    fn ascii_timeline_handles_normal_indeterminate_and_zero_span() {
        let ops = vec![
            HistoryOp {
                op_id: 1,
                client_id: 10,
                key: "k".into(),
                invoke_ns: 100,
                complete_ns: Some(100),
                op: GenericOp::Put { value: "a".into() },
                result: Some(GenericResult::Ok),
            },
            HistoryOp {
                op_id: 2,
                client_id: 11,
                key: "k".into(),
                invoke_ns: 100,
                complete_ns: None,
                op: GenericOp::Get,
                result: None,
            },
        ];
        let rendered = render_ascii_timeline("k", &ops);
        assert!(rendered.contains("op=1 c=10"), "got:\n{rendered}");
        assert!(rendered.contains("[100..=100] Put(a) => Ok"));
        assert!(rendered.contains("[100..=?] Get => Indeterminate"));
    }

    #[test]
    fn html_report_escapes_untrusted_strings_and_stays_offline() {
        let ops = vec![HistoryOp {
            op_id: 1,
            client_id: 1,
            key: "k</script><img src=x>".into(),
            invoke_ns: 0,
            complete_ns: Some(10),
            op: GenericOp::Put {
                value: "<b>v</b></script>".into(),
            },
            result: Some(GenericResult::Ok),
        }];
        let html = render_html_report(
            "in.jsonl",
            ModelKind::Kv,
            "k</script><img src=x>",
            "bad <msg>",
            &ops,
            "line <1>",
            1,
            1,
            1,
            Some((1, 1)),
            CheckCoverage::Partial,
            &["other<key>".to_string()],
            0.25,
        );
        assert!(html.contains("&lt;/script&gt;"));
        assert!(html.contains("<\\/script>"));
        assert!(html.contains("partial (inconclusive: other&lt;key&gt;)"));
        assert!(!html.contains("innerHTML"));
        assert!(!html.contains("http://"));
        assert!(!html.contains("https://"));
    }

    #[test]
    fn cli_verify_valid_buggy_and_invalid_exit_codes() {
        let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
        let valid_file = manifest_dir.join("../../examples/sample_valid_kv.jsonl");
        let buggy_file = manifest_dir.join("../../examples/sample_buggy_lock.jsonl");

        // Confirm clap flag wiring matches specs/contracts_v2.md Section 1.
        let html_path = unique_tmp_path("lock_report.html");
        let json_path = unique_tmp_path("lock_shrunk.json");
        let parsed = Cli::try_parse_from([
            "chaos-cli",
            "verify",
            buggy_file.to_str().unwrap(),
            "--model",
            "lock",
            "--shrink",
            "--html",
            html_path.to_str().unwrap(),
            "--json-out",
            json_path.to_str().unwrap(),
        ])
        .expect("clap must parse verify flags");
        assert!(matches!(
            parsed.command,
            Commands::Verify {
                shrink: true,
                html: Some(_),
                json_out: Some(_),
                ..
            }
        ));

        // Valid KV -> exit 0
        assert_eq!(execute_verify(&valid_file, "kv", false, None, None), 0);

        // Buggy Lock with --shrink, --html, --json-out -> exit 1
        assert_eq!(
            execute_verify(
                &buggy_file,
                "lock",
                true,
                Some(&html_path),
                Some(&json_path)
            ),
            1
        );

        let html = fs::read_to_string(&html_path).expect("HTML report must exist");
        assert!(!html.is_empty());
        assert!(html.contains("<!DOCTYPE html>"));
        assert!(html.contains("lock:orders"));
        assert!(html.contains("5 ops -&gt; 2 ops (shrunk)"));
        assert!(html.contains("VIOLATION"));

        let shrunk_json = fs::read_to_string(&json_path).expect("JSON output must exist");
        let shrunk_ops: Vec<HistoryOp> =
            serde_json::from_str(&shrunk_json).expect("JSON output must decode");
        assert_eq!(shrunk_ops.len(), 2);

        let _ = fs::remove_file(&html_path);
        let _ = fs::remove_file(&json_path);

        // Missing file -> exit 2
        assert_eq!(
            execute_verify(
                &unique_tmp_path("does_not_exist.jsonl"),
                "kv",
                false,
                None,
                None
            ),
            2
        );

        // Invalid JSON -> exit 2
        let bad_file = unique_tmp_path("bad.jsonl");
        fs::write(&bad_file, "{bad json}\n").unwrap();
        assert_eq!(execute_verify(&bad_file, "kv", false, None, None), 2);
        let _ = fs::remove_file(&bad_file);

        // Unknown model -> exit 2
        assert_eq!(execute_verify(&valid_file, "bogus", false, None, None), 2);
    }

    #[test]
    fn cli_verify_separates_invalid_inconclusive_and_partial_witness_exit_codes() {
        let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
        let valid_file = manifest_dir.join("../../examples/sample_valid_kv.jsonl");

        // 1. Valid KV with a 1-state budget -> exit 3 (inconclusive), no HTML/JSON written.
        let inc_html = unique_tmp_path("inc_report.html");
        let inc_json = unique_tmp_path("inc_shrunk.json");
        let _ = fs::remove_file(&inc_html);
        let _ = fs::remove_file(&inc_json);
        assert_eq!(
            execute_verify_with_config(
                &valid_file,
                "kv",
                true,
                Some(&inc_html),
                Some(&inc_json),
                &LinearizabilityConfig { max_nodes: 1 },
            ),
            3
        );
        assert!(!inc_html.exists());
        assert!(!inc_json.exists());

        // 2. Reversed interval (with --shrink) -> exit 2 (invalid_input), no HTML/JSON written.
        let reversed_file = unique_tmp_path("reversed.jsonl");
        fs::write(
            &reversed_file,
            "{\"op_id\":1,\"client_id\":1,\"key\":\"k0\",\"invoke_ns\":50,\"complete_ns\":10,\"op\":{\"type\":\"Get\"},\"result\":{\"type\":\"Value\",\"value\":null}}\n",
        )
        .unwrap();
        let inv_html = unique_tmp_path("inv_report.html");
        let inv_json = unique_tmp_path("inv_shrunk.json");
        let _ = fs::remove_file(&inv_html);
        let _ = fs::remove_file(&inv_json);
        assert_eq!(
            execute_verify(
                &reversed_file,
                "kv",
                true,
                Some(&inv_html),
                Some(&inv_json),
            ),
            2
        );
        assert!(!inv_html.exists());
        assert!(!inv_json.exists());
        let _ = fs::remove_file(&reversed_file);

        // 3. Definite violation on key 'a' + reversed interval on key 'b' -> exit 2 (whole-input).
        let viol_plus_inv = unique_tmp_path("viol_plus_inv.jsonl");
        fs::write(
            &viol_plus_inv,
            concat!(
                "{\"op_id\":1,\"client_id\":1,\"key\":\"a\",\"invoke_ns\":10,\"complete_ns\":20,\"op\":{\"type\":\"Get\"},\"result\":{\"type\":\"Value\",\"value\":\"ghost\"}}\n",
                "{\"op_id\":2,\"client_id\":2,\"key\":\"b\",\"invoke_ns\":50,\"complete_ns\":10,\"op\":{\"type\":\"Get\"},\"result\":{\"type\":\"Value\",\"value\":null}}\n",
            ),
        )
        .unwrap();
        assert_eq!(execute_verify(&viol_plus_inv, "kv", false, None, None), 2);
        let _ = fs::remove_file(&viol_plus_inv);

        // 4. Inconclusive key 'a_big' + violating key 'b_viol' -> exit 1 (partial witness preserved).
        let partial_file = unique_tmp_path("partial_witness.jsonl");
        fs::write(
            &partial_file,
            concat!(
                "{\"op_id\":1,\"client_id\":1,\"key\":\"a_big\",\"invoke_ns\":0,\"complete_ns\":10,\"op\":{\"type\":\"Put\",\"value\":\"1\"},\"result\":{\"type\":\"Ok\"}}\n",
                "{\"op_id\":2,\"client_id\":1,\"key\":\"a_big\",\"invoke_ns\":11,\"complete_ns\":20,\"op\":{\"type\":\"Put\",\"value\":\"2\"},\"result\":{\"type\":\"Ok\"}}\n",
                "{\"op_id\":3,\"client_id\":1,\"key\":\"a_big\",\"invoke_ns\":21,\"complete_ns\":30,\"op\":{\"type\":\"Put\",\"value\":\"3\"},\"result\":{\"type\":\"Ok\"}}\n",
                "{\"op_id\":4,\"client_id\":2,\"key\":\"a_big\",\"invoke_ns\":31,\"complete_ns\":40,\"op\":{\"type\":\"Get\"},\"result\":{\"type\":\"Value\",\"value\":\"3\"}}\n",
                "{\"op_id\":5,\"client_id\":2,\"key\":\"b_viol\",\"invoke_ns\":10,\"complete_ns\":20,\"op\":{\"type\":\"Get\"},\"result\":{\"type\":\"Value\",\"value\":\"ghost\"}}\n",
            ),
        )
        .unwrap();
        let partial_html = unique_tmp_path("partial_report.html");
        let _ = fs::remove_file(&partial_html);
        assert_eq!(
            execute_verify_with_config(
                &partial_file,
                "kv",
                false,
                Some(&partial_html),
                None,
                &LinearizabilityConfig { max_nodes: 2 },
            ),
            1
        );
        let html = fs::read_to_string(&partial_html).expect("partial report HTML written");
        assert!(html.contains("b_viol"));
        assert!(html.contains("partial (inconclusive: a_big)"));
        let _ = fs::remove_file(&partial_file);
        let _ = fs::remove_file(&partial_html);
    }

    #[test]
    fn cli_verify_rejects_empty_and_admits_bounds_and_documented_examples() {
        // 1. Empty and whitespace-only inputs fail with exit 2 (never PASS 0 ops).
        let empty_file = unique_tmp_path("empty.jsonl");
        fs::write(&empty_file, "").unwrap();
        assert_eq!(execute_verify(&empty_file, "kv", false, None, None), 2);
        fs::write(&empty_file, "  \n\t\n").unwrap();
        assert_eq!(execute_verify(&empty_file, "kv", false, None, None), 2);
        let _ = fs::remove_file(&empty_file);

        // 2. Legal indeterminate-only mutation passes (exit 0).
        let indet_file = unique_tmp_path("indet_only.jsonl");
        fs::write(
            &indet_file,
            "{\"op_id\":1,\"client_id\":1,\"key\":\"k0\",\"invoke_ns\":10,\"complete_ns\":null,\"op\":{\"type\":\"Put\",\"value\":\"v\"},\"result\":null}\n",
        )
        .unwrap();
        assert_eq!(execute_verify(&indet_file, "kv", false, None, None), 0);
        let _ = fs::remove_file(&indet_file);

        // 3. Impossible reads fail with exit 1 at both t=2 and t=u64::MAX.
        let max_file = unique_tmp_path("impossible_max.jsonl");
        fs::write(
            &max_file,
            "{\"op_id\":1,\"client_id\":1,\"key\":\"k0\",\"invoke_ns\":0,\"complete_ns\":2,\"op\":{\"type\":\"Get\"},\"result\":{\"type\":\"Value\",\"value\":\"ghost\"}}\n",
        )
        .unwrap();
        assert_eq!(execute_verify(&max_file, "kv", false, None, None), 1);
        fs::write(
            &max_file,
            "{\"op_id\":1,\"client_id\":1,\"key\":\"k0\",\"invoke_ns\":0,\"complete_ns\":18446744073709551615,\"op\":{\"type\":\"Get\"},\"result\":{\"type\":\"Value\",\"value\":\"ghost\"}}\n",
        )
        .unwrap();
        assert_eq!(execute_verify(&max_file, "kv", false, None, None), 1);
        let _ = fs::remove_file(&max_file);

        // 4. Null completion with result, wrong result variant, and duplicate op_id return exit 2.
        let bad_cases = [
            "{\"op_id\":1,\"client_id\":1,\"key\":\"k0\",\"invoke_ns\":0,\"complete_ns\":null,\"op\":{\"type\":\"Get\"},\"result\":{\"type\":\"Value\",\"value\":\"ghost\"}}\n",
            "{\"op_id\":1,\"client_id\":1,\"key\":\"k0\",\"invoke_ns\":0,\"complete_ns\":10,\"op\":{\"type\":\"Get\"},\"result\":{\"type\":\"Ok\"}}\n",
            "{\"op_id\":1,\"client_id\":1,\"key\":\"k0\",\"invoke_ns\":0,\"complete_ns\":10,\"op\":{\"type\":\"Put\",\"value\":\"a\"},\"result\":{\"type\":\"Ok\"}}\n{\"op_id\":1,\"client_id\":2,\"key\":\"k0\",\"invoke_ns\":20,\"complete_ns\":30,\"op\":{\"type\":\"Get\"},\"result\":{\"type\":\"Value\",\"value\":\"a\"}}\n",
        ];
        let bad_file = unique_tmp_path("admission_bad.jsonl");
        for content in bad_cases {
            fs::write(&bad_file, content).unwrap();
            assert_eq!(execute_verify(&bad_file, "kv", false, None, None), 2);
        }
        let _ = fs::remove_file(&bad_file);

        // 5. Documented contracts_v2.md lock example verifies with exit 0.
        let contracts_v2 = include_str!("../../../specs/contracts_v2.md");
        let start = contracts_v2.find("```json\n").unwrap() + "```json\n".len();
        let end = contracts_v2[start..].find("```").unwrap();
        let doc_lock = unique_tmp_path("doc_lock.jsonl");
        fs::write(&doc_lock, &contracts_v2[start..start + end]).unwrap();
        assert_eq!(execute_verify(&doc_lock, "lock", false, None, None), 0);
        let _ = fs::remove_file(&doc_lock);

        // 6. ASCII timeline sorts completed u64::MAX op strictly before indeterminate None.
        let ops = vec![
            HistoryOp {
                op_id: 2,
                client_id: 2,
                key: "k".into(),
                invoke_ns: 0,
                complete_ns: None,
                op: GenericOp::Put { value: "b".into() },
                result: None,
            },
            HistoryOp {
                op_id: 1,
                client_id: 1,
                key: "k".into(),
                invoke_ns: 0,
                complete_ns: Some(u64::MAX),
                op: GenericOp::Get,
                result: Some(GenericResult::Value {
                    value: Some("ghost".into()),
                }),
            },
        ];
        let rendered = render_ascii_timeline("k", &ops);
        let pos_done = rendered.find("op=1 c=1").expect("u64::MAX op present");
        let pos_indet = rendered.find("op=2 c=2").expect("indeterminate op present");
        assert!(pos_done < pos_indet, "timeline:\n{rendered}");
    }

    #[test]
    fn verify_ingests_once_and_uses_original_snapshot_after_backing_file_changes() {
        let valid_kv = concat!(
            "{\"op_id\":1,\"client_id\":1,\"key\":\"k0\",\"invoke_ns\":0,\"complete_ns\":10,\"op\":{\"type\":\"Put\",\"value\":\"v1\"},\"result\":{\"type\":\"Ok\"}}\n",
            "{\"op_id\":2,\"client_id\":2,\"key\":\"k0\",\"invoke_ns\":15,\"complete_ns\":25,\"op\":{\"type\":\"Get\"},\"result\":{\"type\":\"Value\",\"value\":\"v1\"}}\n",
        );
        let buggy_lock = include_str!("../../../examples/sample_buggy_lock.jsonl");
        let partial_kv = concat!(
            "{\"op_id\":1,\"client_id\":1,\"key\":\"a_big\",\"invoke_ns\":0,\"complete_ns\":10,\"op\":{\"type\":\"Put\",\"value\":\"1\"},\"result\":{\"type\":\"Ok\"}}\n",
            "{\"op_id\":2,\"client_id\":1,\"key\":\"a_big\",\"invoke_ns\":11,\"complete_ns\":20,\"op\":{\"type\":\"Put\",\"value\":\"2\"},\"result\":{\"type\":\"Ok\"}}\n",
            "{\"op_id\":3,\"client_id\":1,\"key\":\"a_big\",\"invoke_ns\":21,\"complete_ns\":30,\"op\":{\"type\":\"Put\",\"value\":\"3\"},\"result\":{\"type\":\"Ok\"}}\n",
            "{\"op_id\":4,\"client_id\":2,\"key\":\"a_big\",\"invoke_ns\":31,\"complete_ns\":40,\"op\":{\"type\":\"Get\"},\"result\":{\"type\":\"Value\",\"value\":\"3\"}}\n",
            "{\"op_id\":5,\"client_id\":2,\"key\":\"b_viol\",\"invoke_ns\":10,\"complete_ns\":20,\"op\":{\"type\":\"Get\"},\"result\":{\"type\":\"Value\",\"value\":\"ghost\"}}\n",
        );

        let run_mutating_case = |name: &str,
                                 initial: &str,
                                 replacement: &str,
                                 model: &str,
                                 do_shrink: bool,
                                 html_out: Option<&Path>,
                                 json_out: Option<&Path>,
                                 config: &LinearizabilityConfig|
         -> (u8, usize, usize, usize) {
            let path = unique_tmp_path(name);
            fs::write(&path, initial).unwrap();
            let mut reads = 0usize;
            let mut parses = 0usize;
            let mut admissions = 0usize;
            let exit = {
                let mut read = |p: &Path| {
                    reads += 1;
                    let content = fs::read_to_string(p)?;
                    fs::write(p, replacement)?;
                    Ok(content)
                };
                let mut parse = |raw: &str| {
                    parses += 1;
                    parse_jsonl_history_with_lines(raw)
                };
                let mut admit = |indexed: Vec<(usize, HistoryOp)>, m: ModelKind| {
                    admissions += 1;
                    let snap = ValidatedGenericHistory::from_indexed_ops(indexed, m)?;
                    fs::write(&path, "{corrupted after admission}\n").unwrap();
                    Ok(snap)
                };
                let mut hooks = HistoryIngestHooks {
                    read: &mut read,
                    parse: &mut parse,
                    admit: &mut admit,
                };
                execute_verify_with_hooks(
                    &path, model, do_shrink, html_out, json_out, config, &mut hooks,
                )
            };
            let _ = fs::remove_file(&path);
            (exit, reads, parses, admissions)
        };

        // 1. Valid snapshot mutated to violating/corrupt bytes still exits 0.
        assert_eq!(
            run_mutating_case(
                "q03_valid_mutated.jsonl",
                valid_kv,
                buggy_lock,
                "kv",
                false,
                None,
                None,
                &LinearizabilityConfig::default(),
            ),
            (0, 1, 1, 1)
        );

        // 2. Failing lock snapshot (with shrink/html/json) mutated to valid KV still exits 1.
        let html_path = unique_tmp_path("q03_mutated_lock.html");
        let json_path = unique_tmp_path("q03_mutated_lock.json");
        assert_eq!(
            run_mutating_case(
                "q03_buggy_mutated.jsonl",
                buggy_lock,
                valid_kv,
                "lock",
                true,
                Some(&html_path),
                Some(&json_path),
                &LinearizabilityConfig::default(),
            ),
            (1, 1, 1, 1)
        );
        let html = fs::read_to_string(&html_path).unwrap();
        assert!(html.contains("lock:orders"));
        assert!(html.contains("5 ops -&gt; 2 ops (shrunk)"));
        let shrunk_ops: Vec<HistoryOp> =
            serde_json::from_str(&fs::read_to_string(&json_path).unwrap()).unwrap();
        assert_eq!(shrunk_ops.len(), 2);
        let _ = fs::remove_file(&html_path);
        let _ = fs::remove_file(&json_path);

        // 3. Partial witness snapshot mutated to valid KV still exits 1 with partial coverage.
        let partial_html = unique_tmp_path("q03_mutated_partial.html");
        assert_eq!(
            run_mutating_case(
                "q03_partial_mutated.jsonl",
                partial_kv,
                valid_kv,
                "kv",
                false,
                Some(&partial_html),
                None,
                &LinearizabilityConfig { max_nodes: 2 },
            ),
            (1, 1, 1, 1)
        );
        let phtml = fs::read_to_string(&partial_html).unwrap();
        assert!(phtml.contains("b_viol"));
        assert!(phtml.contains("partial (inconclusive: a_big)"));
        let _ = fs::remove_file(&partial_html);

        // 4. Malformed line number and duplicate op_id preserve exact line numbers.
        let bad_json_path = unique_tmp_path("q03_bad_json_ln.jsonl");
        fs::write(&bad_json_path, "\n\n{not json}\n").unwrap();
        with_default_ingest_hooks(|hooks| {
            let err = load_history_snapshot_with_hooks(&bad_json_path, ModelKind::Kv, hooks)
                .expect_err("malformed JSON must fail");
            match err {
                HistoryLoadError::Parse(msg) => {
                    let formatted = format_parse_error(&bad_json_path, &msg);
                    assert!(formatted.contains("Line 3"), "got: {formatted}");
                }
                _ => panic!("expected parse error"),
            }
        });
        assert_eq!(execute_verify(&bad_json_path, "kv", false, None, None), 2);
        let _ = fs::remove_file(&bad_json_path);

        let dup_path = unique_tmp_path("q03_dup_ln.jsonl");
        fs::write(
            &dup_path,
            concat!(
                "\n",
                "{\"op_id\":10,\"client_id\":1,\"key\":\"k0\",\"invoke_ns\":0,\"complete_ns\":10,\"op\":{\"type\":\"Put\",\"value\":\"a\"},\"result\":{\"type\":\"Ok\"}}\n",
                "\n",
                "{\"op_id\":10,\"client_id\":2,\"key\":\"k0\",\"invoke_ns\":20,\"complete_ns\":30,\"op\":{\"type\":\"Get\"},\"result\":{\"type\":\"Value\",\"value\":\"a\"}}\n",
            ),
        )
        .unwrap();
        with_default_ingest_hooks(|hooks| {
            let err = load_history_snapshot_with_hooks(&dup_path, ModelKind::Kv, hooks)
                .expect_err("duplicate op_id must fail");
            match err {
                HistoryLoadError::Invalid(inv) => {
                    let formatted = format_invalid_history(None, &inv);
                    assert!(formatted.contains("op=10, line=4"), "got: {formatted}");
                    assert!(formatted.contains("already seen at line 2"), "got: {formatted}");
                }
                _ => panic!("expected invalid error"),
            }
        });
        assert_eq!(execute_verify(&dup_path, "kv", false, None, None), 2);
        let _ = fs::remove_file(&dup_path);
    }
}
