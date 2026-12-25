//! Toggleable Raft bug flags used by the 5-bug mutation benchmark suite.
//! Locked against `specs/contracts.md` Section 2.

use serde::{Deserialize, Serialize};

/// Canonical CLI names for the 5 injectable Raft bugs.
const ALL_BUG_NAMES: &[&str] = &[
    "figure8",
    "stale-leader-read",
    "missing-fsync-vote",
    "missing-term-guard",
    "unordered-commit",
];

/// Feature flags that deliberately inject classic consensus bugs for mutation testing.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BugConfig {
    /// Bug 1: Leader commits log entry from a previous term purely by majority count.
    pub figure8: bool,
    /// Bug 2: Leader serves `Get(k)` locally without ReadIndex quorum confirmation.
    pub stale_leader_read: bool,
    /// Bug 3: Node skips `Effect::Fsync` after persisting `voted_for` on `RequestVote`.
    pub missing_fsync_vote: bool,
    /// Bug 4: Node accepts `AppendEntries` from a stale term without rejecting.
    pub missing_term_guard: bool,
    /// Bug 5: Node applies incoming entries before verifying log prefix match.
    pub unordered_commit: bool,
}

impl BugConfig {
    /// Parses a CLI bug flag name (`"none"` or one of [`Self::all_bug_names`]).
    pub fn from_cli_name(name: &str) -> Result<Self, String> {
        let mut cfg = Self::default();
        match name {
            "none" => {}
            "figure8" => cfg.figure8 = true,
            "stale-leader-read" => cfg.stale_leader_read = true,
            "missing-fsync-vote" => cfg.missing_fsync_vote = true,
            "missing-term-guard" => cfg.missing_term_guard = true,
            "unordered-commit" => cfg.unordered_commit = true,
            other => return Err(format!("Unknown bug flag: {other}")),
        }
        Ok(cfg)
    }

    /// Returns the canonical CLI names of all 5 injectable bugs (excluding `"none"`).
    pub fn all_bug_names() -> &'static [&'static str] {
        ALL_BUG_NAMES
    }
}
