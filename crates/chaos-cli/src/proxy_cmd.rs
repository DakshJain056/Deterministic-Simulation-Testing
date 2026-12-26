//! `chaos-cli proxy-test` subcommand: orchestrates `ProxyMesh`, `ProcessNemesis`,
//! external `[workload]`, and automatic Option 2 linearizability verification.

use std::path::Path;
use std::process::ExitCode;

use chaos_proxy::{config::RunMode, run_session_blocking, NemesisError, ProxyConfig};
use oracle::{LinearizabilityConfig, ModelKind};

use crate::verify_cmd;

/// Executes `chaos-cli proxy-test --config <chaos.toml>`.
pub(crate) fn run_proxy_test(config_path: &Path) -> ExitCode {
    ExitCode::from(execute_proxy_test(config_path))
}

pub(crate) fn execute_proxy_test(config_path: &Path) -> u8 {
    verify_cmd::with_default_ingest_hooks(|hooks| {
        execute_proxy_test_with_io(config_path, &LinearizabilityConfig::default(), hooks)
    })
}

pub(crate) fn execute_proxy_test_with_io(
    config_path: &Path,
    verify_config: &LinearizabilityConfig,
    hooks: &mut verify_cmd::HistoryIngestHooks<'_>,
) -> u8 {
    let cfg = match ProxyConfig::from_file(config_path) {
        Ok(c) => c,
        Err(err) => {
            eprintln!("error: {err}");
            return 2;
        }
    };

    // Validate model name up front before spawning any child processes.
    let verify_model = if cfg.run.mode == RunMode::Verify {
        match ModelKind::from_cli_name(&cfg.run.model) {
            Ok(model) => Some(model),
            Err(err) => {
                eprintln!("error: {err}");
                return 2;
            }
        }
    } else {
        None
    };

    let report = match run_session_blocking(&cfg) {
        Ok(r) => r,
        Err(NemesisError::Interrupted) => {
            eprintln!("interrupted: SIGINT received; all child processes terminated and reaped.");
            return 130;
        }
        Err(NemesisError::InvalidConfig(err)) => {
            eprintln!("error: {err}");
            return 2;
        }
        Err(err) => {
            eprintln!("error: infrastructure failure: {err}");
            return 4;
        }
    };

    println!("=== chaos-cli proxy-test summary ===");
    println!(
        "Config: {} | Mode: {} | Nodes: {} | Duration: {}s | Seed: {} | Model: {}",
        config_path.display(),
        match report.mode {
            RunMode::Verify => "verify",
            RunMode::InfraOnly => "infra-only",
        },
        report.node_count,
        cfg.run.duration_secs,
        cfg.run.seed,
        cfg.run.model
    );
    println!(
        "Faults: kills={} | restarts={} | isolations={} | blackholes={} | dropped_conns={}",
        report.kills,
        report.restarts,
        report.isolations,
        report.blackholes,
        report.dropped_connections
    );
    if let Some(code) = report.workload_exit_code {
        println!("Workload exit code: {code}");
    }
    println!("Node logs: {}", report.run_dir.display());

    if report.mode == RunMode::InfraOnly {
        println!(
            "INFRASTRUCTURE-ONLY: {} node(s) reached readiness and tore down cleanly; no workload or linearizability verification executed.",
            report.node_count
        );
        return 0;
    }

    let Some(model) = verify_model else {
        eprintln!("error: infrastructure failure: verify session missing parsed model");
        return 4;
    };

    let Some(ops_path) = report.ops_log_path.as_deref() else {
        eprintln!(
            "error: infrastructure failure: verify session did not produce a run-owned ops_log path"
        );
        return 4;
    };
    println!("Session ops log: {}", ops_path.display());

    let snapshot = match verify_cmd::load_history_snapshot_with_hooks(ops_path, model, hooks) {
        Ok(parsed) => parsed,
        Err(verify_cmd::HistoryLoadError::Io(err)) => {
            eprintln!(
                "error: infrastructure failure: failed to read session ops_log '{}': {err}",
                ops_path.display()
            );
            return 4;
        }
        Err(verify_cmd::HistoryLoadError::Parse(err)) => {
            eprintln!("{}", verify_cmd::format_parse_error(ops_path, &err));
            return 2;
        }
        Err(verify_cmd::HistoryLoadError::Invalid(err)) => {
            eprintln!(
                "{}",
                verify_cmd::format_invalid_history(Some(ops_path), &err)
            );
            return 2;
        }
    };
    if snapshot.is_empty() {
        eprintln!(
            "error: infrastructure failure: session ops_log '{}' contains no operations",
            ops_path.display()
        );
        return 4;
    }
    if snapshot.completed_ops() == 0 {
        eprintln!(
            "error: infrastructure failure: session ops_log '{}' contains {} operation(s) but 0 completed operations",
            ops_path.display(),
            snapshot.len()
        );
        return 4;
    }

    let html_path = cfg.run.html_report.as_deref().map(Path::new);
    verify_cmd::verify_snapshot(
        ops_path,
        &snapshot,
        cfg.run.shrink,
        html_path,
        None,
        verify_config,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Cli, Commands};
    use clap::Parser;
    use std::fs;
    use std::net::TcpListener;
    use std::path::PathBuf;
    use std::time::Duration;

    fn pick_free_port() -> u16 {
        TcpListener::bind("127.0.0.1:0")
            .expect("bind ephemeral port")
            .local_addr()
            .unwrap()
            .port()
    }

    fn unique_dir(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!("chaos_cli_t23_{}_{}", std::process::id(), name))
    }

    #[cfg(target_os = "linux")]
    fn is_pid_present(pid: u32) -> bool {
        fs::read_to_string(format!("/proc/{pid}/stat")).is_ok()
    }

    #[cfg(not(target_os = "linux"))]
    fn is_pid_present(_pid: u32) -> bool {
        false
    }

    fn assert_pid_reaped(pid_file: &Path) {
        let pid: u32 = fs::read_to_string(pid_file)
            .unwrap_or_else(|e| panic!("failed to read pid file {}: {e}", pid_file.display()))
            .trim()
            .parse()
            .expect("pid integer");
        for _ in 0..200 {
            if !is_pid_present(pid) {
                return;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        panic!(
            "direct child PID {pid} from {} lingered after exit",
            pid_file.display()
        );
    }

    const MOCK_ECHO_PY: &str = r#"
import os, socket, sys
port = int(sys.argv[1])
pidfile = sys.argv[2]
with open(pidfile, "w") as f:
    f.write(str(os.getpid()))
srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
srv.bind(("127.0.0.1", port))
srv.listen(16)
while True:
    conn, _ = srv.accept()
    with conn:
        while True:
            data = conn.recv(4096)
            if not data:
                break
            conn.sendall(data)
"#;

    const MOCK_CLIENT_PY: &str = r#"
import json, os, socket, sys
proxy_port = int(sys.argv[1])
out_path = sys.argv[2]
mode = sys.argv[3]
assert os.environ.get("CHAOS_OPS_LOG") == out_path, (os.environ.get("CHAOS_OPS_LOG"), out_path)
with socket.create_connection(("127.0.0.1", proxy_port), timeout=2.0) as s:
    s.sendall(b"ping")
    resp = s.recv(4)
    assert resp == b"ping", resp
if mode == "valid":
    ops = [
        {"op_id": 1, "client_id": 1, "key": "k0", "invoke_ns": 100, "complete_ns": 200, "op": {"type": "Put", "value": "v1"}, "result": {"type": "Ok"}},
        {"op_id": 2, "client_id": 2, "key": "k0", "invoke_ns": 300, "complete_ns": 400, "op": {"type": "Get"}, "result": {"type": "Value", "value": "v1"}},
    ]
else:
    ops = [
        {"op_id": 1, "client_id": 1, "key": "lock:a", "invoke_ns": 100, "complete_ns": 500, "op": {"type": "Acquire", "owner": "A"}, "result": {"type": "Bool", "ok": True}},
        {"op_id": 2, "client_id": 2, "key": "lock:a", "invoke_ns": 200, "complete_ns": 600, "op": {"type": "Acquire", "owner": "B"}, "result": {"type": "Bool", "ok": True}},
    ]
with open(out_path, "w") as f:
    for op in ops:
        f.write(json.dumps(op) + "\n")
"#;

    const MOCK_FAULTY_WORKLOAD_PY: &str = r#"
import json, os, signal, sys, time
mode = sys.argv[1]
extra = sys.argv[2] if len(sys.argv) > 2 else ""
ops_path = os.environ["CHAOS_OPS_LOG"]
valid_lines = [
    json.dumps({"op_id": 1, "client_id": 1, "key": "k0", "invoke_ns": 100, "complete_ns": 200, "op": {"type": "Put", "value": "v1"}, "result": {"type": "Ok"}}),
    json.dumps({"op_id": 2, "client_id": 2, "key": "k0", "invoke_ns": 300, "complete_ns": 400, "op": {"type": "Get"}, "result": {"type": "Value", "value": "v1"}}),
]
if mode == "sentinel":
    with open(extra, "w") as f:
        f.write("ran\n")
elif mode == "noop":
    pass
elif mode == "write_wrong_path":
    with open(extra, "w") as f:
        f.write("\n".join(valid_lines) + "\n")
elif mode == "empty":
    open(ops_path, "w").close()
elif mode == "whitespace":
    with open(ops_path, "w") as f:
        f.write("   \n\n")
elif mode == "indeterminate_only":
    with open(ops_path, "w") as f:
        f.write(json.dumps({"op_id": 1, "client_id": 1, "key": "k0", "invoke_ns": 100, "complete_ns": None, "op": {"type": "Put", "value": "v1"}, "result": None}) + "\n")
elif mode == "reversed":
    with open(ops_path, "w") as f:
        f.write(json.dumps({"op_id": 1, "client_id": 1, "key": "k0", "invoke_ns": 500, "complete_ns": 100, "op": {"type": "Get"}, "result": {"type": "Value", "value": None}}) + "\n")
elif mode == "missing_result":
    with open(ops_path, "w") as f:
        f.write(json.dumps({"op_id": 1, "client_id": 1, "key": "k0", "invoke_ns": 100, "complete_ns": 200, "op": {"type": "Get"}, "result": None}) + "\n")
elif mode == "symlink":
    os.symlink(extra, ops_path)
elif mode == "exit7":
    with open(ops_path, "w") as f:
        f.write("\n".join(valid_lines) + "\n")
        f.flush()
    raise SystemExit(7)
elif mode == "sigterm":
    with open(ops_path, "w") as f:
        f.write("\n".join(valid_lines) + "\n")
        f.flush()
    os.kill(os.getpid(), signal.SIGTERM)
elif mode == "hang":
    with open(extra, "w") as f:
        f.write(str(os.getpid()))
        f.flush()
    with open(ops_path, "w") as f:
        f.write("\n".join(valid_lines) + "\n")
        f.flush()
    time.sleep(60)
else:
    raise SystemExit(f"unknown mode {mode}")
"#;

    const MOCK_FAIL_NODE_PY: &str = r#"
import os, sys
pidfile = sys.argv[1]
with open(pidfile, "w") as f:
    f.write(str(os.getpid()))
raise SystemExit(1)
"#;

    const MOCK_SLEEP_NODE_PY: &str = r#"
import os, sys, time
pidfile = sys.argv[1]
with open(pidfile, "w") as f:
    f.write(str(os.getpid()))
time.sleep(60)
"#;

    const ZERO_CHAOS_TOML: &str = "\n[chaos]\n\
drop_prob = 0.0\n\
min_delay_ms = 0\n\
max_delay_ms = 0\n\
partition_interval_secs = 0\n\
crash_interval_secs = 0\n\
heal_window_secs = 1\n";

    const VALID_KV_JSONL: &str = concat!(
        "{\"op_id\":1,\"client_id\":1,\"key\":\"k0\",\"invoke_ns\":100,\"complete_ns\":200,\"op\":{\"type\":\"Put\",\"value\":\"v1\"},\"result\":{\"type\":\"Ok\"}}\n",
        "{\"op_id\":2,\"client_id\":2,\"key\":\"k0\",\"invoke_ns\":300,\"complete_ns\":400,\"op\":{\"type\":\"Get\"},\"result\":{\"type\":\"Value\",\"value\":\"v1\"}}\n",
    );

    const BUGGY_LOCK_JSONL: &str = concat!(
        "{\"op_id\":1,\"client_id\":1,\"key\":\"lock:a\",\"invoke_ns\":100,\"complete_ns\":500,\"op\":{\"type\":\"Acquire\",\"owner\":\"A\"},\"result\":{\"type\":\"Bool\",\"ok\":true}}\n",
        "{\"op_id\":2,\"client_id\":2,\"key\":\"lock:a\",\"invoke_ns\":200,\"complete_ns\":600,\"op\":{\"type\":\"Acquire\",\"owner\":\"B\"},\"result\":{\"type\":\"Bool\",\"ok\":true}}\n",
    );

    struct ProxyTomlSpec<'a> {
        duration_secs: u64,
        seed: u64,
        model: &'a str,
        run_extra: &'a str,
        chaos_toml: &'a str,
    }

    impl<'a> ProxyTomlSpec<'a> {
        fn new(seed: u64, model: &'a str) -> Self {
            Self {
                duration_secs: 1,
                seed,
                model,
                run_extra: "",
                chaos_toml: "",
            }
        }
    }

    fn format_args_toml(args: &[String]) -> String {
        args.iter()
            .map(|a| format!("\"{a}\""))
            .collect::<Vec<_>>()
            .join(", ")
    }

    fn node_toml(
        id: u32,
        listen_port: u16,
        proxy_port: u16,
        script: &Path,
        extra_args: &[String],
    ) -> String {
        let mut args = Vec::with_capacity(extra_args.len() + 1);
        args.push(script.display().to_string());
        args.extend(extra_args.iter().cloned());
        format!(
            "\n[[nodes]]\nid = {id}\nlisten_addr = \"127.0.0.1:{listen_port}\"\nproxy_addr = \"127.0.0.1:{proxy_port}\"\ncmd = \"python3\"\nargs = [{}]\n",
            format_args_toml(&args),
        )
    }

    fn echo_node_toml(
        id: u32,
        listen_port: u16,
        proxy_port: u16,
        echo_py: &Path,
        pid_file: &Path,
    ) -> String {
        node_toml(
            id,
            listen_port,
            proxy_port,
            echo_py,
            &[listen_port.to_string(), pid_file.display().to_string()],
        )
    }

    fn failing_nodes_toml(fail_node_py: &Path, pid_files: &[PathBuf]) -> String {
        let mut out = String::new();
        for (id, pid_path) in pid_files.iter().enumerate() {
            out.push_str(&node_toml(
                id as u32,
                pick_free_port(),
                pick_free_port(),
                fail_node_py,
                &[pid_path.display().to_string()],
            ));
        }
        out
    }

    fn workload_toml(script: &Path, extra_args: &[String]) -> String {
        let mut args = Vec::with_capacity(extra_args.len() + 1);
        args.push(script.display().to_string());
        args.extend(extra_args.iter().cloned());
        format!(
            "\n[workload]\ncmd = \"python3\"\nargs = [{}]\n",
            format_args_toml(&args),
        )
    }

    fn write_proxy_toml(
        path: &Path,
        spec: &ProxyTomlSpec<'_>,
        nodes_toml: &str,
        workload_section: &str,
    ) {
        fs::write(
            path,
            format!(
                "[run]\nduration_secs = {}\nseed = {}\nmodel = \"{}\"\n{}{}{}{}",
                spec.duration_secs,
                spec.seed,
                spec.model,
                spec.run_extra,
                nodes_toml,
                spec.chaos_toml,
                workload_section,
            ),
        )
        .unwrap();
    }

    fn write_single_node_config(
        dir: &Path,
        label: &str,
        spec: &ProxyTomlSpec<'_>,
        node_toml_fn: impl FnOnce(u16, u16, &Path) -> String,
        workload: Option<(&Path, Vec<String>)>,
    ) -> (PathBuf, PathBuf) {
        let listen_port = pick_free_port();
        let proxy_port = pick_free_port();
        let pid_file = dir.join(format!("{label}.pid"));
        let cfg_file = dir.join(format!("{label}.toml"));
        let nodes = node_toml_fn(listen_port, proxy_port, &pid_file);
        let wl = workload
            .map(|(script, args)| workload_toml(script, &args))
            .unwrap_or_default();
        write_proxy_toml(&cfg_file, spec, &nodes, &wl);
        (cfg_file, pid_file)
    }

    #[test]
    fn cli_proxy_test_valid_and_buggy_e2e_with_clean_teardown() {
        let dir = unique_dir("e2e");
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let node_py = dir.join("mock_echo.py");
        let client_py = dir.join("mock_client.py");
        fs::write(&node_py, MOCK_ECHO_PY).unwrap();
        fs::write(&client_py, MOCK_CLIENT_PY).unwrap();

        // 1. Valid KV run using `{ops_log}` placeholder -> exit 0, exact path verified.
        let listen_port = pick_free_port();
        let proxy_port = pick_free_port();
        let pid_file = dir.join("node0.pid");
        let ops_file = dir.join("valid_ops.jsonl");
        let toml_valid = dir.join("valid.toml");
        write_proxy_toml(
            &toml_valid,
            &ProxyTomlSpec {
                duration_secs: 2,
                seed: 42,
                model: "kv",
                run_extra: &format!("shrink = true\nops_log = \"{}\"\n", ops_file.display()),
                chaos_toml: ZERO_CHAOS_TOML,
            },
            &echo_node_toml(0, listen_port, proxy_port, &node_py, &pid_file),
            &workload_toml(
                &client_py,
                &[proxy_port.to_string(), "{ops_log}".into(), "valid".into()],
            ),
        );

        let parsed = Cli::try_parse_from([
            "chaos-cli",
            "proxy-test",
            "--config",
            toml_valid.to_str().unwrap(),
        ])
        .expect("clap must parse proxy-test");
        assert!(matches!(parsed.command, Commands::ProxyTest { .. }));

        assert_eq!(execute_proxy_test(&toml_valid), 0);
        assert!(
            !ops_file.exists(),
            "run-owned session output must not rely on or overwrite configured ops_log"
        );
        assert_pid_reaped(&pid_file);

        // 2. Valid KV run using contracts_v2.md pattern (arg matches run.ops_log) -> exit 0.
        let listen_port_rw = pick_free_port();
        let proxy_port_rw = pick_free_port();
        let pid_file_rw = dir.join("node0_rw.pid");
        let stale_marker = "sentinel-untouched\n";
        let ops_file_rw = dir.join("rewritten_ops.jsonl");
        fs::write(&ops_file_rw, stale_marker).unwrap();
        let toml_rw = dir.join("valid_rewrite.toml");
        write_proxy_toml(
            &toml_rw,
            &ProxyTomlSpec {
                duration_secs: 1,
                seed: 43,
                model: "kv",
                run_extra: &format!("ops_log = \"{}\"\n", ops_file_rw.display()),
                chaos_toml: "",
            },
            &echo_node_toml(0, listen_port_rw, proxy_port_rw, &node_py, &pid_file_rw),
            &workload_toml(
                &client_py,
                &[
                    proxy_port_rw.to_string(),
                    ops_file_rw.display().to_string(),
                    "valid".into(),
                ],
            ),
        );
        assert_eq!(execute_proxy_test(&toml_rw), 0);
        assert_eq!(fs::read_to_string(&ops_file_rw).unwrap(), stale_marker);
        assert_pid_reaped(&pid_file_rw);

        // 3. Buggy Lock end-to-end run -> exit 1, HTML report emitted, zero lingering PIDs.
        let listen_port2 = pick_free_port();
        let proxy_port2 = pick_free_port();
        let pid_file2 = dir.join("node0_bug.pid");
        let ops_file2 = dir.join("buggy_lock.jsonl");
        let html_file2 = dir.join("lock_report.html");
        let toml_bug = dir.join("buggy.toml");
        write_proxy_toml(
            &toml_bug,
            &ProxyTomlSpec {
                duration_secs: 2,
                seed: 7,
                model: "lock",
                run_extra: &format!(
                    "shrink = true\nhtml_report = \"{}\"\nops_log = \"{}\"\n",
                    html_file2.display(),
                    ops_file2.display(),
                ),
                chaos_toml: ZERO_CHAOS_TOML,
            },
            &echo_node_toml(0, listen_port2, proxy_port2, &node_py, &pid_file2),
            &workload_toml(
                &client_py,
                &[
                    proxy_port2.to_string(),
                    ops_file2.display().to_string(),
                    "buggy_lock".into(),
                ],
            ),
        );

        assert_eq!(execute_proxy_test(&toml_bug), 1);
        let html = fs::read_to_string(&html_file2).expect("HTML report written");
        assert!(html.contains("lock:a"));
        assert!(html.contains("VIOLATION"));
        assert_pid_reaped(&pid_file2);

        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn cli_proxy_test_fails_closed_on_unsuccessful_sessions_and_reaps_children() {
        let dir = unique_dir("fail_closed");
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let echo_py = dir.join("mock_echo.py");
        let fail_node_py = dir.join("mock_fail_node.py");
        let sleep_node_py = dir.join("mock_sleep_node.py");
        let workload_py = dir.join("mock_faulty_workload.py");
        fs::write(&echo_py, MOCK_ECHO_PY).unwrap();
        fs::write(&fail_node_py, MOCK_FAIL_NODE_PY).unwrap();
        fs::write(&sleep_node_py, MOCK_SLEEP_NODE_PY).unwrap();
        fs::write(&workload_py, MOCK_FAULTY_WORKLOAD_PY).unwrap();

        let stale_ops = dir.join("stale_valid.jsonl");
        fs::write(&stale_ops, VALID_KV_JSONL).unwrap();
        let ops_extra = format!("ops_log = \"{}\"\n", stale_ops.display());

        // 1. Default verify mode without [workload] rejects config (even with stale valid file).
        let (toml_missing_wl, _) = write_single_node_config(
            &dir,
            "missing_wl",
            &ProxyTomlSpec {
                run_extra: &ops_extra,
                ..ProxyTomlSpec::new(1, "kv")
            },
            |lp, pp, pid| echo_node_toml(0, lp, pp, &echo_py, pid),
            None,
        );
        assert_eq!(execute_proxy_test(&toml_missing_wl), 2);

        // 2. Explicit infra-only run succeeds when node is ready, without touching stale ops_log.
        let infra_extra = format!("mode = \"infra-only\"\n{ops_extra}");
        let (toml_infra_ok, pid_infra) = write_single_node_config(
            &dir,
            "infra_ok",
            &ProxyTomlSpec {
                run_extra: &infra_extra,
                ..ProxyTomlSpec::new(2, "kv")
            },
            |lp, pp, pid| echo_node_toml(0, lp, pp, &echo_py, pid),
            None,
        );
        assert_eq!(execute_proxy_test(&toml_infra_ok), 0);
        assert_pid_reaped(&pid_infra);

        // 3. Three failing nodes in infra-only mode -> exit 4, all node PIDs reaped.
        let fail_pids_infra = [
            dir.join("fail_i0.pid"),
            dir.join("fail_i1.pid"),
            dir.join("fail_i2.pid"),
        ];
        let toml_three_fail_infra = dir.join("three_fail_infra.toml");
        write_proxy_toml(
            &toml_three_fail_infra,
            &ProxyTomlSpec {
                run_extra: "mode = \"infra-only\"\n",
                ..ProxyTomlSpec::new(3, "kv")
            },
            &failing_nodes_toml(&fail_node_py, &fail_pids_infra),
            "",
        );
        assert_eq!(execute_proxy_test(&toml_three_fail_infra), 4);
        for pid_path in &fail_pids_infra {
            assert_pid_reaped(pid_path);
        }

        // 4. Three failing nodes in verify mode -> exit 4, workload never spawned, all reaped.
        let fail_pids_verify = [
            dir.join("fail_v0.pid"),
            dir.join("fail_v1.pid"),
            dir.join("fail_v2.pid"),
        ];
        let sentinel_three = dir.join("three_fail_workload.ran");
        let toml_three_fail_verify = dir.join("three_fail_verify.toml");
        write_proxy_toml(
            &toml_three_fail_verify,
            &ProxyTomlSpec::new(4, "kv"),
            &failing_nodes_toml(&fail_node_py, &fail_pids_verify),
            &workload_toml(
                &workload_py,
                &["sentinel".into(), sentinel_three.display().to_string()],
            ),
        );
        assert_eq!(execute_proxy_test(&toml_three_fail_verify), 4);
        assert!(!sentinel_three.exists(), "workload must not start when nodes fail");
        for pid_path in &fail_pids_verify {
            assert_pid_reaped(pid_path);
        }

        // 5. Startup timeout -> exit 4, workload never spawned, node PID reaped.
        let sentinel_timeout = dir.join("timeout_workload.ran");
        let (toml_timeout, pid_timeout) = write_single_node_config(
            &dir,
            "timeout_node",
            &ProxyTomlSpec {
                run_extra: "startup_timeout_ms = 250\n",
                ..ProxyTomlSpec::new(5, "kv")
            },
            |lp, pp, pid| node_toml(0, lp, pp, &sleep_node_py, &[pid.display().to_string()]),
            Some((
                &workload_py,
                vec!["sentinel".into(), sentinel_timeout.display().to_string()],
            )),
        );
        assert_eq!(execute_proxy_test(&toml_timeout), 4);
        assert!(
            !sentinel_timeout.exists(),
            "workload must not start after startup timeout"
        );
        assert_pid_reaped(&pid_timeout);

        // 6. Verify-mode workload/artifact failures must all exit 4 and reap all children.
        let wrong_path = dir.join("wrong_hardcoded_ops.jsonl");
        let symlink_target = dir.join("symlink_target.jsonl");
        fs::write(&symlink_target, VALID_KV_JSONL).unwrap();
        let cases: &[(&str, &str, Option<&Path>)] = &[
            ("stale_noop", "noop", None),
            ("stale_wrong_path", "write_wrong_path", Some(&wrong_path)),
            ("empty_file", "empty", None),
            ("whitespace_file", "whitespace", None),
            ("indeterminate_only", "indeterminate_only", None),
            ("symlink_to_stale", "symlink", Some(&symlink_target)),
            ("valid_prefix_exit7", "exit7", None),
            ("signaled_workload", "sigterm", None),
        ];
        for (idx, (label, mode, extra)) in cases.iter().enumerate() {
            let mut args = vec![(*mode).to_string()];
            if let Some(p) = extra {
                args.push(p.display().to_string());
            }
            let (cfg_file, pid_file) = write_single_node_config(
                &dir,
                label,
                &ProxyTomlSpec {
                    run_extra: &ops_extra,
                    ..ProxyTomlSpec::new(10 + idx as u64, "kv")
                },
                |lp, pp, pid| echo_node_toml(0, lp, pp, &echo_py, pid),
                Some((&workload_py, args)),
            );
            assert_eq!(
                execute_proxy_test(&cfg_file),
                4,
                "case {label} must fail with infrastructure_failure (4)"
            );
            assert_pid_reaped(&pid_file);
        }

        // 6b. Malformed session ops_log (reversed interval or missing result) -> exit 2 (invalid_input).
        for (idx, label) in ["reversed", "missing_result"].iter().enumerate() {
            let (cfg_file, pid_file) = write_single_node_config(
                &dir,
                label,
                &ProxyTomlSpec {
                    run_extra: &ops_extra,
                    ..ProxyTomlSpec::new(50 + idx as u64, "kv")
                },
                |lp, pp, pid| echo_node_toml(0, lp, pp, &echo_py, pid),
                Some((&workload_py, vec![(*label).to_string()])),
            );
            assert_eq!(
                execute_proxy_test(&cfg_file),
                2,
                "case {label} must fail with invalid_input (2)"
            );
            assert_pid_reaped(&pid_file);
        }

        // 7. Hung workload -> killed after grace timeout, exit 4, both PIDs reaped.
        let pid_hang_wl = dir.join("hang_wl.pid");
        let (toml_hang, pid_hang_node) = write_single_node_config(
            &dir,
            "hang_node",
            &ProxyTomlSpec {
                run_extra: &ops_extra,
                ..ProxyTomlSpec::new(99, "kv")
            },
            |lp, pp, pid| echo_node_toml(0, lp, pp, &echo_py, pid),
            Some((
                &workload_py,
                vec!["hang".into(), pid_hang_wl.display().to_string()],
            )),
        );
        assert_eq!(execute_proxy_test(&toml_hang), 4);
        assert_pid_reaped(&pid_hang_wl);
        assert_pid_reaped(&pid_hang_node);

        assert_eq!(fs::read_to_string(&stale_ops).unwrap(), VALID_KV_JSONL);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn cli_proxy_test_ingests_one_snapshot_and_preserves_exit_codes_and_line_numbers() {
        use oracle::generic_models::parse_jsonl_history_with_lines;
        use oracle::{HistoryOp, ValidatedGenericHistory};

        let dir = unique_dir("q03_snapshot");
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let echo_py = dir.join("mock_echo.py");
        let writer_py = dir.join("mock_writer.py");
        fs::write(&echo_py, MOCK_ECHO_PY).unwrap();
        fs::write(
            &writer_py,
            r#"
import os, sys
src = sys.argv[1]
ops_path = os.environ["CHAOS_OPS_LOG"]
with open(src, "r") as r, open(ops_path, "w") as w:
    w.write(r.read())
"#,
        )
        .unwrap();

        let partial_kv = concat!(
            "{\"op_id\":1,\"client_id\":1,\"key\":\"a_big\",\"invoke_ns\":0,\"complete_ns\":10,\"op\":{\"type\":\"Put\",\"value\":\"1\"},\"result\":{\"type\":\"Ok\"}}\n",
            "{\"op_id\":2,\"client_id\":1,\"key\":\"a_big\",\"invoke_ns\":11,\"complete_ns\":20,\"op\":{\"type\":\"Put\",\"value\":\"2\"},\"result\":{\"type\":\"Ok\"}}\n",
            "{\"op_id\":3,\"client_id\":1,\"key\":\"a_big\",\"invoke_ns\":21,\"complete_ns\":30,\"op\":{\"type\":\"Put\",\"value\":\"3\"},\"result\":{\"type\":\"Ok\"}}\n",
            "{\"op_id\":4,\"client_id\":2,\"key\":\"a_big\",\"invoke_ns\":31,\"complete_ns\":40,\"op\":{\"type\":\"Get\"},\"result\":{\"type\":\"Value\",\"value\":\"3\"}}\n",
            "{\"op_id\":5,\"client_id\":2,\"key\":\"b_viol\",\"invoke_ns\":10,\"complete_ns\":20,\"op\":{\"type\":\"Get\"},\"result\":{\"type\":\"Value\",\"value\":\"ghost\"}}\n",
        );
        let bad_json_ln3 = "\n\n{not json}\n";
        let dup_id_ln4 = concat!(
            "\n",
            "{\"op_id\":10,\"client_id\":1,\"key\":\"k0\",\"invoke_ns\":0,\"complete_ns\":10,\"op\":{\"type\":\"Put\",\"value\":\"a\"},\"result\":{\"type\":\"Ok\"}}\n",
            "\n",
            "{\"op_id\":10,\"client_id\":2,\"key\":\"k0\",\"invoke_ns\":20,\"complete_ns\":30,\"op\":{\"type\":\"Get\"},\"result\":{\"type\":\"Value\",\"value\":\"a\"}}\n",
        );
        let reversed_ln3 = concat!(
            "\n",
            "{\"op_id\":1,\"client_id\":1,\"key\":\"k0\",\"invoke_ns\":0,\"complete_ns\":null,\"op\":{\"type\":\"Put\",\"value\":\"a\"},\"result\":null}\n",
            "{\"op_id\":2,\"client_id\":2,\"key\":\"k0\",\"invoke_ns\":50,\"complete_ns\":10,\"op\":{\"type\":\"Get\"},\"result\":{\"type\":\"Value\",\"value\":null}}\n",
        );
        let indet_only = "{\"op_id\":1,\"client_id\":1,\"key\":\"k0\",\"invoke_ns\":10,\"complete_ns\":null,\"op\":{\"type\":\"Put\",\"value\":\"a\"},\"result\":null}\n";

        let run_case = |label: &str,
                        model: &str,
                        shrink: bool,
                        html_out: Option<&Path>,
                        src_content: &str,
                        overwrite_after_ingest: Option<&str>,
                        verify_cfg: &LinearizabilityConfig,
                        seed: u64|
         -> (u8, usize, usize, usize, Option<String>) {
            let src_file = dir.join(format!("{label}_src.jsonl"));
            fs::write(&src_file, src_content).unwrap();
            let html_line = html_out
                .map(|p| format!("html_report = \"{}\"\n", p.display()))
                .unwrap_or_default();
            let run_extra = format!("shrink = {shrink}\n{html_line}");
            let (cfg_file, pid_file) = write_single_node_config(
                &dir,
                label,
                &ProxyTomlSpec {
                    run_extra: &run_extra,
                    ..ProxyTomlSpec::new(seed, model)
                },
                |lp, pp, pid| echo_node_toml(0, lp, pp, &echo_py, pid),
                Some((&writer_py, vec![src_file.display().to_string()])),
            );

            let mut reads = 0usize;
            let mut parses = 0usize;
            let mut admissions = 0usize;
            let ingested_path: std::cell::RefCell<Option<PathBuf>> = std::cell::RefCell::new(None);
            let captured_err: std::cell::RefCell<Option<String>> = std::cell::RefCell::new(None);
            let exit = {
                let mut read = |p: &Path| {
                    reads += 1;
                    *ingested_path.borrow_mut() = Some(p.to_path_buf());
                    let content = fs::read_to_string(p)?;
                    if let Some(next) = overwrite_after_ingest {
                        fs::write(p, next)?;
                    }
                    Ok(content)
                };
                let mut parse = |raw: &str| {
                    parses += 1;
                    let res = parse_jsonl_history_with_lines(raw);
                    if let Err(ref msg) = res {
                        *captured_err.borrow_mut() =
                            Some(verify_cmd::format_parse_error(Path::new("ops.jsonl"), msg));
                    }
                    res
                };
                let mut admit = |indexed: Vec<(usize, HistoryOp)>, m: ModelKind| {
                    admissions += 1;
                    let res = ValidatedGenericHistory::from_indexed_ops(indexed, m);
                    if res.is_ok() && overwrite_after_ingest.is_some() {
                        if let Some(ref p) = *ingested_path.borrow() {
                            fs::write(p, "{corrupted after admission}\n").unwrap();
                        }
                    }
                    if let Err(ref inv) = res {
                        *captured_err.borrow_mut() = Some(verify_cmd::format_invalid_history(
                            Some(Path::new("ops.jsonl")),
                            inv,
                        ));
                    }
                    res
                };
                let mut hooks = verify_cmd::HistoryIngestHooks {
                    read: &mut read,
                    parse: &mut parse,
                    admit: &mut admit,
                };
                execute_proxy_test_with_io(&cfg_file, verify_cfg, &mut hooks)
            };
            assert_pid_reaped(&pid_file);
            (exit, reads, parses, admissions, captured_err.into_inner())
        };

        let default_cfg = LinearizabilityConfig::default();

        // 1. Valid session overwritten with violating JSON after read -> still exits 0, 1 pass each.
        let (exit, r, p, a, _) = run_case(
            "valid_mut",
            "kv",
            false,
            None,
            VALID_KV_JSONL,
            Some(BUGGY_LOCK_JSONL),
            &default_cfg,
            100,
        );
        assert_eq!((exit, r, p, a), (0, 1, 1, 1));

        // 2. Failing lock session overwritten with valid KV after read -> still exits 1 with HTML report.
        let lock_html = dir.join("q03_lock.html");
        let (exit, r, p, a, _) = run_case(
            "buggy_mut",
            "lock",
            true,
            Some(&lock_html),
            BUGGY_LOCK_JSONL,
            Some(VALID_KV_JSONL),
            &default_cfg,
            101,
        );
        assert_eq!((exit, r, p, a), (1, 1, 1, 1));
        let html = fs::read_to_string(&lock_html).unwrap();
        assert!(html.contains("lock:a") && html.contains("VIOLATION"));

        // 3. Partial witness overwritten with valid KV -> still exits 1 with partial coverage.
        let partial_html = dir.join("q03_partial.html");
        let (exit, r, p, a, _) = run_case(
            "partial_mut",
            "kv",
            false,
            Some(&partial_html),
            partial_kv,
            Some(VALID_KV_JSONL),
            &LinearizabilityConfig { max_nodes: 2 },
            102,
        );
        assert_eq!((exit, r, p, a), (1, 1, 1, 1));
        let phtml = fs::read_to_string(&partial_html).unwrap();
        assert!(phtml.contains("b_viol") && phtml.contains("partial (inconclusive: a_big)"));

        // 4. Inconclusive only -> exit 3, 1 pass each.
        let (exit, r, p, a, _) = run_case(
            "inconclusive",
            "kv",
            false,
            None,
            VALID_KV_JSONL,
            None,
            &LinearizabilityConfig { max_nodes: 1 },
            103,
        );
        assert_eq!((exit, r, p, a), (3, 1, 1, 1));

        // 5. Malformed JSON line number -> exit 2, Line 3 preserved, admission not called.
        let (exit, r, p, a, err) =
            run_case("bad_json", "kv", false, None, bad_json_ln3, None, &default_cfg, 104);
        assert_eq!((exit, r, p, a), (2, 1, 1, 0));
        assert!(err.unwrap().contains("Line 3"));

        // 6. Duplicate op_id -> exit 2, exact line=4 and prior line 2 preserved.
        let (exit, r, p, a, err) =
            run_case("dup_id", "kv", false, None, dup_id_ln4, None, &default_cfg, 105);
        assert_eq!((exit, r, p, a), (2, 1, 1, 1));
        let msg = err.unwrap();
        assert!(msg.contains("op=10, line=4") && msg.contains("already seen at line 2"), "{msg}");

        // 7. Indeterminate op followed by malformed op on line 3 -> exit 2 (not exit 4), line=3.
        let (exit, r, p, a, err) =
            run_case("indet_plus_bad", "kv", false, None, reversed_ln3, None, &default_cfg, 106);
        assert_eq!((exit, r, p, a), (2, 1, 1, 1));
        assert!(err.unwrap().contains("line=3"));

        // 8. Valid indeterminate-only (zero completions) -> exit 4, 1 pass each.
        let (exit, r, p, a, _) =
            run_case("zero_comp", "kv", false, None, indet_only, None, &default_cfg, 107);
        assert_eq!((exit, r, p, a), (4, 1, 1, 1));

        // 9. Whitespace-only (empty) session -> exit 4, 1 pass each (distinct from verify exit 2).
        let (exit, r, p, a, _) =
            run_case("empty_ws", "kv", false, None, "  \n\t\n", None, &default_cfg, 108);
        assert_eq!((exit, r, p, a), (4, 1, 1, 1));

        let _ = fs::remove_dir_all(&dir);
    }
}
