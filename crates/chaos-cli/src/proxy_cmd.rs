//! `chaos-cli proxy-test` subcommand: orchestrates `ProxyMesh`, `ProcessNemesis`,
//! external `[workload]`, and automatic Option 2 linearizability verification.

use std::path::Path;
use std::process::ExitCode;

use chaos_proxy::{run_session_blocking, NemesisError, ProxyConfig};
use oracle::ModelKind;

use crate::verify_cmd;

/// Executes `chaos-cli proxy-test --config <chaos.toml>`.
pub(crate) fn run_proxy_test(config_path: &Path) -> ExitCode {
    ExitCode::from(execute_proxy_test(config_path))
}

pub(crate) fn execute_proxy_test(config_path: &Path) -> u8 {
    let cfg = match ProxyConfig::from_file(config_path) {
        Ok(c) => c,
        Err(err) => {
            eprintln!("error: {err}");
            return 2;
        }
    };

    // Validate model name up front before spawning any child processes.
    if let Err(err) = ModelKind::from_cli_name(&cfg.run.model) {
        eprintln!("error: {err}");
        return 2;
    }

    let report = match run_session_blocking(&cfg) {
        Ok(r) => r,
        Err(NemesisError::Interrupted) => {
            eprintln!("interrupted: SIGINT received; all child processes terminated and reaped.");
            return 130;
        }
        Err(err) => {
            eprintln!("error: proxy session failed: {err}");
            return 2;
        }
    };

    println!("=== chaos-cli proxy-test summary ===");
    println!(
        "Config: {} | Nodes: {} | Duration: {}s | Seed: {} | Model: {}",
        config_path.display(),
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

    let ops_path = Path::new(&cfg.run.ops_log);
    if !ops_path.exists() {
        if cfg.workload.is_some() {
            eprintln!(
                "error: workload did not produce ops_log '{}'",
                ops_path.display()
            );
            return 2;
        }
        println!(
            "Note: no [workload] configured and '{}' does not exist; skipping linearizability check.",
            ops_path.display()
        );
        return 0;
    }

    let html_path = cfg.run.html_report.as_deref().map(Path::new);
    verify_cmd::execute_verify(ops_path, &cfg.run.model, cfg.run.shrink, html_path, None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Cli, Commands};
    use clap::Parser;
    use std::fs;
    use std::net::TcpListener;
    use std::path::PathBuf;

    fn pick_free_port() -> u16 {
        TcpListener::bind("127.0.0.1:0")
            .expect("bind ephemeral port")
            .local_addr()
            .unwrap()
            .port()
    }

    fn unique_dir(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!("chaos_cli_t17_{}_{}", std::process::id(), name))
    }

    #[cfg(target_os = "linux")]
    fn is_pid_present(pid: u32) -> bool {
        fs::read_to_string(format!("/proc/{pid}/stat")).is_ok()
    }

    #[cfg(not(target_os = "linux"))]
    fn is_pid_present(_pid: u32) -> bool {
        false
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
import json, socket, sys
proxy_port = int(sys.argv[1])
out_path = sys.argv[2]
mode = sys.argv[3]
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

    #[test]
    fn cli_proxy_test_valid_and_buggy_e2e_with_clean_teardown() {
        let dir = unique_dir("e2e");
        fs::create_dir_all(&dir).unwrap();
        let node_py = dir.join("mock_echo.py");
        let client_py = dir.join("mock_client.py");
        fs::write(&node_py, MOCK_ECHO_PY).unwrap();
        fs::write(&client_py, MOCK_CLIENT_PY).unwrap();

        // 1. Valid KV end-to-end run -> exit 0 and zero lingering node PIDs.
        let listen_port = pick_free_port();
        let proxy_port = pick_free_port();
        let pid_file = dir.join("node0.pid");
        let ops_file = dir.join("valid_ops.jsonl");
        let toml_valid = dir.join("valid.toml");
        fs::write(
            &toml_valid,
            format!(
                r#"
[run]
duration_secs = 2
seed = 42
model = "kv"
shrink = true
ops_log = "{ops}"

[[nodes]]
id = 0
listen_addr = "127.0.0.1:{listen_port}"
proxy_addr = "127.0.0.1:{proxy_port}"
cmd = "python3"
args = ["{node_py}", "{listen_port}", "{pid_file}"]

[chaos]
drop_prob = 0.0
min_delay_ms = 0
max_delay_ms = 0
partition_interval_secs = 0
crash_interval_secs = 0
heal_window_secs = 1

[workload]
cmd = "python3"
args = ["{client_py}", "{proxy_port}", "{ops}", "valid"]
"#,
                ops = ops_file.display(),
                node_py = node_py.display(),
                pid_file = pid_file.display(),
                client_py = client_py.display(),
            ),
        )
        .unwrap();

        let parsed = Cli::try_parse_from([
            "chaos-cli",
            "proxy-test",
            "--config",
            toml_valid.to_str().unwrap(),
        ])
        .expect("clap must parse proxy-test");
        assert!(matches!(parsed.command, Commands::ProxyTest { .. }));

        assert_eq!(execute_proxy_test(&toml_valid), 0);
        let pid0: u32 = fs::read_to_string(&pid_file).unwrap().trim().parse().unwrap();
        assert!(!is_pid_present(pid0), "node PID {pid0} lingered after exit");

        // 2. Buggy Lock end-to-end run -> exit 1, HTML report emitted, zero lingering PIDs.
        let listen_port2 = pick_free_port();
        let proxy_port2 = pick_free_port();
        let pid_file2 = dir.join("node0_bug.pid");
        let ops_file2 = dir.join("buggy_lock.jsonl");
        let html_file2 = dir.join("lock_report.html");
        let toml_bug = dir.join("buggy.toml");
        fs::write(
            &toml_bug,
            format!(
                r#"
[run]
duration_secs = 2
seed = 7
model = "lock"
shrink = true
html_report = "{html}"
ops_log = "{ops}"

[[nodes]]
id = 0
listen_addr = "127.0.0.1:{listen_port2}"
proxy_addr = "127.0.0.1:{proxy_port2}"
cmd = "python3"
args = ["{node_py}", "{listen_port2}", "{pid_file2}"]

[chaos]
drop_prob = 0.0
min_delay_ms = 0
max_delay_ms = 0
partition_interval_secs = 0
crash_interval_secs = 0
heal_window_secs = 1

[workload]
cmd = "python3"
args = ["{client_py}", "{proxy_port2}", "{ops}", "buggy_lock"]
"#,
                html = html_file2.display(),
                ops = ops_file2.display(),
                node_py = node_py.display(),
                pid_file2 = pid_file2.display(),
                client_py = client_py.display(),
            ),
        )
        .unwrap();

        assert_eq!(execute_proxy_test(&toml_bug), 1);
        let html = fs::read_to_string(&html_file2).expect("HTML report written");
        assert!(html.contains("lock:a"));
        assert!(html.contains("VIOLATION"));
        let pid2: u32 = fs::read_to_string(&pid_file2)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert!(!is_pid_present(pid2), "node PID {pid2} lingered after exit");

        let _ = fs::remove_dir_all(&dir);
    }
}
