//! Pure Sans-IO Raft consensus state machine & replicated KV store.
//! Zero I/O, zero threads, zero wall-clock time.

pub mod bugs;
pub mod node;
pub mod rpc;
pub mod state;
pub mod trace_schema;

pub use bugs::BugConfig;
pub use node::RaftNode;
pub use rpc::{
    Effect, Input, KvCommand, KvResult, LogEntry, LogIndex, NodeId, NodeSnapshot, OpRecord,
    PersistentState, RaftRpc, Role, Term, TimerKind,
};
pub use state::{
    RaftLog, SplitMix64, ELECTION_TIMEOUT_MAX_NS, ELECTION_TIMEOUT_MIN_NS, HEARTBEAT_INTERVAL_NS,
    SNAPSHOT_LOG_TAIL_LEN,
};
pub use trace_schema::{TraceEvent, TraceEventKind, TraceFile, TraceMetadata, ViolationReport};

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn roundtrip_kv_commands_and_results() {
        let commands = vec![
            KvCommand::Put {
                key: "k0".into(),
                value: "v1".into(),
            },
            KvCommand::Get { key: "k0".into() },
            KvCommand::Cas {
                key: "k0".into(),
                expected: None,
                new_value: "v2".into(),
            },
            KvCommand::Cas {
                key: "k0".into(),
                expected: Some("v2".into()),
                new_value: "v3".into(),
            },
        ];
        for cmd in commands {
            let json = serde_json::to_string(&cmd).unwrap();
            let decoded: KvCommand = serde_json::from_str(&json).unwrap();
            assert_eq!(decoded, cmd);
        }

        let results = vec![
            KvResult::Ok,
            KvResult::Value(None),
            KvResult::Value(Some("v1".into())),
            KvResult::CasResult {
                swapped: true,
                current: Some("v2".into()),
            },
            KvResult::NotLeader {
                leader_hint: Some(2),
            },
            KvResult::NotLeader { leader_hint: None },
            KvResult::Error("timeout".into()),
        ];
        for res in results {
            let json = serde_json::to_string(&res).unwrap();
            let decoded: KvResult = serde_json::from_str(&json).unwrap();
            assert_eq!(decoded, res);
        }
    }

    #[test]
    fn roundtrip_raft_rpcs_and_io_types() {
        let entry = LogEntry {
            index: 1,
            term: 2,
            req_id: 99,
            client_id: 7,
            cmd: KvCommand::Put {
                key: "k1".into(),
                value: "val".into(),
            },
        };
        let rpcs = vec![
            RaftRpc::RequestVote {
                term: 3,
                candidate_id: 1,
                last_log_index: 5,
                last_log_term: 2,
            },
            RaftRpc::RequestVoteReply {
                term: 3,
                vote_granted: true,
            },
            RaftRpc::AppendEntries {
                term: 3,
                leader_id: 1,
                prev_log_index: 4,
                prev_log_term: 2,
                entries: vec![entry.clone()],
                leader_commit: 4,
                read_round: 12,
            },
            RaftRpc::AppendEntriesReply {
                term: 3,
                success: false,
                match_index: 0,
                conflict_term: Some(2),
                conflict_index: 3,
                read_round: 12,
            },
        ];
        for rpc in rpcs {
            let json = serde_json::to_string(&rpc).unwrap();
            let decoded: RaftRpc = serde_json::from_str(&json).unwrap();
            assert_eq!(decoded, rpc);
        }

        let state = PersistentState {
            current_term: 3,
            voted_for: Some(1),
            log: vec![entry],
        };
        let inputs = vec![
            Input::Message {
                from: 0,
                rpc: RaftRpc::RequestVoteReply {
                    term: 3,
                    vote_granted: false,
                },
            },
            Input::TimerFired {
                timer_id: 42,
                kind: TimerKind::Election,
            },
            Input::TimerFired {
                timer_id: 43,
                kind: TimerKind::Heartbeat,
            },
            Input::ClientRequest {
                req_id: 10,
                client_id: 100,
                cmd: KvCommand::Get { key: "k1".into() },
            },
        ];
        for input in inputs {
            let json = serde_json::to_string(&input).unwrap();
            let decoded: Input = serde_json::from_str(&json).unwrap();
            assert_eq!(decoded, input);
        }

        let effects = vec![
            Effect::Send {
                to: 2,
                rpc: RaftRpc::RequestVoteReply {
                    term: 3,
                    vote_granted: true,
                },
            },
            Effect::SetTimer {
                timer_id: 44,
                kind: TimerKind::Heartbeat,
                delay_ns: 50_000_000,
            },
            Effect::Persist { state },
            Effect::Fsync,
            Effect::ClientReply {
                req_id: 10,
                client_id: 100,
                result: KvResult::Value(Some("val".into())),
            },
        ];
        for effect in effects {
            let json = serde_json::to_string(&effect).unwrap();
            let decoded: Effect = serde_json::from_str(&json).unwrap();
            assert_eq!(decoded, effect);
        }

        for role in [Role::Follower, Role::Candidate, Role::Leader] {
            let json = serde_json::to_string(&role).unwrap();
            let decoded: Role = serde_json::from_str(&json).unwrap();
            assert_eq!(decoded, role);
        }

        let op = OpRecord {
            op_id: 1,
            client_id: 100,
            key: "k0".into(),
            invoke_ns: 1_000,
            complete_ns: None,
            cmd: KvCommand::Put {
                key: "k0".into(),
                value: "v0".into(),
            },
            result: None,
        };
        let op_json = serde_json::to_string(&op).unwrap();
        assert_eq!(serde_json::from_str::<OpRecord>(&op_json).unwrap(), op);
    }

    #[test]
    fn roundtrip_bug_config_and_cli_names() {
        assert_eq!(BugConfig::from_cli_name("none").unwrap(), BugConfig::default());
        assert_eq!(BugConfig::all_bug_names().len(), 5);

        for name in BugConfig::all_bug_names() {
            let cfg = BugConfig::from_cli_name(name).unwrap();
            assert_ne!(cfg, BugConfig::default(), "bug {name} should set a flag");
            let json = serde_json::to_string(&cfg).unwrap();
            let decoded: BugConfig = serde_json::from_str(&json).unwrap();
            assert_eq!(decoded, cfg);
        }

        let err = BugConfig::from_cli_name("does-not-exist").unwrap_err();
        assert!(err.contains("Unknown bug flag"));
    }

    #[test]
    fn roundtrip_trace_file_matches_contract_tags() {
        let mut kv = BTreeMap::new();
        kv.insert("k0".into(), "v2".into());

        let trace = TraceFile {
            metadata: TraceMetadata {
                seed: 42,
                profile: "apocalypse".into(),
                injected_bug: "figure8".into(),
                node_count: 5,
                duration_ns: 14_200_000_000,
                blake3_hash: "a1b2c3".into(),
                shrunk: true,
            },
            violation: Some(ViolationReport {
                timestamp_ns: 14_200_000_000,
                oracle: "StateMachineSafety".into(),
                message: "Node 1 applied Put(k0=v2) at index 7 while Node 3 applied Put(k0=v1) at index 7".into(),
            }),
            events: vec![
                TraceEvent {
                    seq_id: 102,
                    timestamp_ns: 150_000_000,
                    kind: TraceEventKind::RpcSent {
                        from: 0,
                        to: 1,
                        rpc_name: "RequestVote".into(),
                        term: 2,
                        delivered_ns: Some(162_000_000),
                        dropped: false,
                        summary: "term=2 last_idx=4".into(),
                    },
                },
                TraceEvent {
                    seq_id: 103,
                    timestamp_ns: 160_000_000,
                    kind: TraceEventKind::RpcSent {
                        from: 0,
                        to: 2,
                        rpc_name: "AppendEntries".into(),
                        term: 2,
                        delivered_ns: None,
                        dropped: true,
                        summary: "dropped".into(),
                    },
                },
                TraceEvent {
                    seq_id: 105,
                    timestamp_ns: 200_000_000,
                    kind: TraceEventKind::NodeCrash {
                        node: 0,
                        crashed: true,
                    },
                },
                TraceEvent {
                    seq_id: 106,
                    timestamp_ns: 250_000_000,
                    kind: TraceEventKind::PartitionChange {
                        blocked_links: vec![(0, 1), (1, 0), (0, 2)],
                    },
                },
                TraceEvent {
                    seq_id: 107,
                    timestamp_ns: 260_000_000,
                    kind: TraceEventKind::ClientOp {
                        op_id: 12,
                        client_id: 100,
                        phase: "Invoke".into(),
                        target_node: 1,
                        summary: "Put(k0=v2)".into(),
                    },
                },
                TraceEvent {
                    seq_id: 108,
                    timestamp_ns: 260_000_000,
                    kind: TraceEventKind::NodeStateSnapshot {
                        snapshot: NodeSnapshot {
                            id: 1,
                            role: Role::Leader,
                            current_term: 2,
                            voted_for: Some(1),
                            commit_index: 5,
                            last_applied: 5,
                            log_len: 6,
                            log_tail: vec![],
                            kv,
                        },
                    },
                },
            ],
        };

        let value = serde_json::to_value(&trace).unwrap();
        assert_eq!(value["events"][0]["kind"]["type"], "RpcSent");
        assert_eq!(value["events"][2]["kind"]["type"], "NodeCrash");
        assert_eq!(value["events"][3]["kind"]["type"], "PartitionChange");
        assert_eq!(value["events"][3]["kind"]["blocked_links"][0], serde_json::json!([0, 1]));
        assert_eq!(value["events"][4]["kind"]["type"], "ClientOp");
        assert_eq!(value["events"][5]["kind"]["type"], "NodeStateSnapshot");

        let json = serde_json::to_string(&trace).unwrap();
        let decoded: TraceFile = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded, trace);
    }
}
