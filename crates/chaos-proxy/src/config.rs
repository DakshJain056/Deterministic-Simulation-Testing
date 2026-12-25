use std::collections::BTreeSet;
use std::fs;
use std::net::SocketAddr;
use std::path::Path;

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Default timeout for waiting until every configured node accepts TCP connections.
pub const DEFAULT_STARTUP_TIMEOUT_MS: u64 = 1500;

fn default_ops_log() -> String {
    "proxy-ops.jsonl".to_string()
}

fn default_startup_timeout_ms() -> u64 {
    DEFAULT_STARTUP_TIMEOUT_MS
}

/// Execution mode for a proxy chaos session.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RunMode {
    /// Full verification session: requires `[workload]` and verifies fresh run-owned output.
    #[default]
    Verify,
    /// Explicit infrastructure-only session: forbids `[workload]` and skips verification.
    InfraOnly,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProxyConfig {
    pub run: RunConfig,
    pub nodes: Vec<NodeSpec>,
    #[serde(default)]
    pub chaos: ChaosSpec,
    pub workload: Option<WorkloadSpec>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunConfig {
    pub duration_secs: u64,
    pub seed: u64,
    pub model: String,
    #[serde(default)]
    pub shrink: bool,
    pub html_report: Option<String>,
    #[serde(default = "default_ops_log")]
    pub ops_log: String,
    #[serde(default)]
    pub mode: RunMode,
    #[serde(default = "default_startup_timeout_ms")]
    pub startup_timeout_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeSpec {
    pub id: u32,
    pub listen_addr: String,
    pub proxy_addr: String,
    pub cmd: String,
    #[serde(default)]
    pub args: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChaosSpec {
    #[serde(default)]
    pub drop_prob: f64,
    #[serde(default)]
    pub min_delay_ms: u64,
    #[serde(default)]
    pub max_delay_ms: u64,
    #[serde(default)]
    pub partition_interval_secs: u64,
    #[serde(default)]
    pub crash_interval_secs: u64,
    #[serde(default)]
    pub heal_window_secs: u64,
}

impl Default for ChaosSpec {
    fn default() -> Self {
        Self {
            drop_prob: 0.0,
            min_delay_ms: 0,
            max_delay_ms: 0,
            partition_interval_secs: 0,
            crash_interval_secs: 0,
            heal_window_secs: 0,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkloadSpec {
    pub cmd: String,
    #[serde(default)]
    pub args: Vec<String>,
}

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("failed to read config file {path}: {source}")]
    Io {
        path: String,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to parse TOML config: {0}")]
    Toml(#[from] toml::de::Error),
    #[error("invalid chaos config: {0}")]
    Validation(String),
}

impl ProxyConfig {
    pub fn from_file(path: impl AsRef<Path>) -> Result<Self, ConfigError> {
        let path_ref = path.as_ref();
        let contents = fs::read_to_string(path_ref).map_err(|source| ConfigError::Io {
            path: path_ref.display().to_string(),
            source,
        })?;
        Self::from_toml_str(&contents)
    }

    pub fn from_toml_str(input: &str) -> Result<Self, ConfigError> {
        let cfg: Self = toml::from_str(input)?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.run.duration_secs == 0 {
            return Err(ConfigError::Validation(
                "run.duration_secs must be > 0".into(),
            ));
        }
        if self.run.model.trim().is_empty() {
            return Err(ConfigError::Validation("run.model must be non-empty".into()));
        }
        if self.run.ops_log.trim().is_empty()
            || self.run.ops_log.ends_with('/')
            || self.run.ops_log.ends_with('\\')
            || Path::new(&self.run.ops_log).file_name().is_none()
        {
            return Err(ConfigError::Validation(
                "run.ops_log must be a non-empty file path".into(),
            ));
        }
        if self.run.startup_timeout_ms == 0 {
            return Err(ConfigError::Validation(
                "run.startup_timeout_ms must be > 0".into(),
            ));
        }
        match (self.run.mode, &self.workload) {
            (RunMode::Verify, None) => {
                return Err(ConfigError::Validation(
                    "run.mode = \"verify\" requires a [workload] section (or set run.mode = \"infra-only\" for an explicit infrastructure-only run)".into(),
                ));
            }
            (RunMode::InfraOnly, Some(_)) => {
                return Err(ConfigError::Validation(
                    "run.mode = \"infra-only\" cannot be combined with a [workload] section".into(),
                ));
            }
            (RunMode::Verify, Some(_)) | (RunMode::InfraOnly, None) => {}
        }
        if self.nodes.is_empty() {
            return Err(ConfigError::Validation(
                "at least one [[nodes]] entry is required".into(),
            ));
        }

        let mut seen_ids = BTreeSet::new();
        let mut seen_proxy_addrs = BTreeSet::new();
        for node in &self.nodes {
            if !seen_ids.insert(node.id) {
                return Err(ConfigError::Validation(format!(
                    "duplicate node id {}",
                    node.id
                )));
            }
            let listen: SocketAddr = node.listen_addr.parse().map_err(|err| {
                ConfigError::Validation(format!(
                    "node {} listen_addr {:?} is invalid: {err}",
                    node.id, node.listen_addr
                ))
            })?;
            let proxy: SocketAddr = node.proxy_addr.parse().map_err(|err| {
                ConfigError::Validation(format!(
                    "node {} proxy_addr {:?} is invalid: {err}",
                    node.id, node.proxy_addr
                ))
            })?;
            if listen.port() != 0 && listen == proxy {
                return Err(ConfigError::Validation(format!(
                    "node {} listen_addr and proxy_addr cannot be identical ({listen})",
                    node.id
                )));
            }
            // Allow multiple `:0` ephemeral specs in tests while rejecting fixed collisions.
            if proxy.port() != 0 && !seen_proxy_addrs.insert(proxy) {
                return Err(ConfigError::Validation(format!(
                    "duplicate proxy_addr {proxy}"
                )));
            }
            if node.cmd.trim().is_empty() {
                return Err(ConfigError::Validation(format!(
                    "node {} cmd must be non-empty",
                    node.id
                )));
            }
        }

        if !self.chaos.drop_prob.is_finite() || !(0.0..=1.0).contains(&self.chaos.drop_prob) {
            return Err(ConfigError::Validation(format!(
                "chaos.drop_prob must be in [0.0, 1.0], got {}",
                self.chaos.drop_prob
            )));
        }
        if self.chaos.min_delay_ms > self.chaos.max_delay_ms {
            return Err(ConfigError::Validation(format!(
                "chaos.min_delay_ms ({}) must be <= max_delay_ms ({})",
                self.chaos.min_delay_ms, self.chaos.max_delay_ms
            )));
        }

        if let Some(workload) = &self.workload {
            if workload.cmd.trim().is_empty() {
                return Err(ConfigError::Validation(
                    "workload.cmd must be non-empty".into(),
                ));
            }
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CONTRACTS_V2_SAMPLE: &str = r#"
[run]
duration_secs = 15
seed = 42
model = "kv"
shrink = true
html_report = "chaos-report.html"
ops_log = "proxy-ops.jsonl"

[[nodes]]
id = 0
listen_addr = "127.0.0.1:19100"
proxy_addr  = "127.0.0.1:19000"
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
"#;

    #[test]
    fn parses_contracts_v2_toml_verbatim() {
        let cfg = ProxyConfig::from_toml_str(CONTRACTS_V2_SAMPLE).expect("valid config");
        assert_eq!(cfg.run.duration_secs, 15);
        assert_eq!(cfg.run.seed, 42);
        assert_eq!(cfg.run.model, "kv");
        assert!(cfg.run.shrink);
        assert_eq!(cfg.run.html_report.as_deref(), Some("chaos-report.html"));
        assert_eq!(cfg.run.ops_log, "proxy-ops.jsonl");
        assert_eq!(cfg.run.mode, RunMode::Verify);
        assert_eq!(cfg.run.startup_timeout_ms, DEFAULT_STARTUP_TIMEOUT_MS);
        assert_eq!(cfg.nodes.len(), 1);
        assert_eq!(cfg.nodes[0].id, 0);
        assert_eq!(cfg.nodes[0].listen_addr, "127.0.0.1:19100");
        assert_eq!(cfg.nodes[0].proxy_addr, "127.0.0.1:19000");
        assert_eq!(cfg.chaos.drop_prob, 0.05);
        assert_eq!(cfg.chaos.min_delay_ms, 5);
        assert_eq!(cfg.chaos.max_delay_ms, 40);
        assert_eq!(cfg.chaos.partition_interval_secs, 4);
        assert_eq!(cfg.chaos.crash_interval_secs, 6);
        assert_eq!(cfg.chaos.heal_window_secs, 4);
        assert_eq!(
            cfg.workload.as_ref().map(|w| w.cmd.as_str()),
            Some("python3")
        );
    }

    #[test]
    fn rejects_invalid_drop_prob_and_delay_bounds() {
        let bad_drop = CONTRACTS_V2_SAMPLE.replace("drop_prob = 0.05", "drop_prob = 1.5");
        assert!(ProxyConfig::from_toml_str(&bad_drop).is_err());

        let bad_delay = CONTRACTS_V2_SAMPLE.replace("min_delay_ms = 5", "min_delay_ms = 50");
        assert!(ProxyConfig::from_toml_str(&bad_delay).is_err());
    }

    #[test]
    fn rejects_duplicate_node_ids_and_fixed_proxy_ports() {
        let dup_id = format!(
            "{CONTRACTS_V2_SAMPLE}\n[[nodes]]\nid = 0\nlisten_addr = \"127.0.0.1:19101\"\nproxy_addr = \"127.0.0.1:19001\"\ncmd = \"true\"\n"
        );
        assert!(ProxyConfig::from_toml_str(&dup_id).is_err());

        let dup_proxy = format!(
            "{CONTRACTS_V2_SAMPLE}\n[[nodes]]\nid = 1\nlisten_addr = \"127.0.0.1:19101\"\nproxy_addr = \"127.0.0.1:19000\"\ncmd = \"true\"\n"
        );
        assert!(ProxyConfig::from_toml_str(&dup_proxy).is_err());
    }

    #[test]
    fn distinguishes_verify_and_infra_only_modes_and_validates_startup_timeout() {
        let without_workload = CONTRACTS_V2_SAMPLE
            .split("[workload]")
            .next()
            .expect("workload section");
        assert!(
            ProxyConfig::from_toml_str(without_workload).is_err(),
            "default verify mode must require [workload]"
        );

        let infra_only = without_workload.replace(
            "ops_log = \"proxy-ops.jsonl\"",
            "ops_log = \"proxy-ops.jsonl\"\nmode = \"infra-only\"\nstartup_timeout_ms = 250",
        );
        let parsed = ProxyConfig::from_toml_str(&infra_only).expect("valid infra-only config");
        assert_eq!(parsed.run.mode, RunMode::InfraOnly);
        assert_eq!(parsed.run.startup_timeout_ms, 250);
        assert!(parsed.workload.is_none());

        let infra_with_workload = CONTRACTS_V2_SAMPLE.replace(
            "ops_log = \"proxy-ops.jsonl\"",
            "ops_log = \"proxy-ops.jsonl\"\nmode = \"infra-only\"",
        );
        assert!(
            ProxyConfig::from_toml_str(&infra_with_workload).is_err(),
            "infra-only mode must reject [workload]"
        );

        let bad_mode = CONTRACTS_V2_SAMPLE.replace(
            "ops_log = \"proxy-ops.jsonl\"",
            "ops_log = \"proxy-ops.jsonl\"\nmode = \"skip\"",
        );
        assert!(ProxyConfig::from_toml_str(&bad_mode).is_err());

        let zero_timeout = CONTRACTS_V2_SAMPLE.replace(
            "ops_log = \"proxy-ops.jsonl\"",
            "ops_log = \"proxy-ops.jsonl\"\nstartup_timeout_ms = 0",
        );
        assert!(ProxyConfig::from_toml_str(&zero_timeout).is_err());

        for bad_ops_log in ["/", ".", "..", "dir/"] {
            let bad = CONTRACTS_V2_SAMPLE.replace(
                "ops_log = \"proxy-ops.jsonl\"",
                &format!("ops_log = \"{bad_ops_log}\""),
            );
            assert!(
                ProxyConfig::from_toml_str(&bad).is_err(),
                "expected invalid ops_log {bad_ops_log:?} to be rejected"
            );
        }
    }
}
