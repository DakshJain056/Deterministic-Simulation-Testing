//! 1-based Raft log wrapper, timing constants, and deterministic zero-dependency PRNG.

use crate::rpc::{LogEntry, LogIndex, Term};

/// Minimum randomized election timeout in virtual nanoseconds (150 ms).
pub const ELECTION_TIMEOUT_MIN_NS: u64 = 150_000_000;
/// Maximum randomized election timeout in virtual nanoseconds (300 ms).
pub const ELECTION_TIMEOUT_MAX_NS: u64 = 300_000_000;
/// Leader heartbeat broadcast interval in virtual nanoseconds (50 ms).
pub const HEARTBEAT_INTERVAL_NS: u64 = 50_000_000;
/// Maximum number of log entries included in `NodeSnapshot::log_tail`.
pub const SNAPSHOT_LOG_TAIL_LEN: usize = 16;

/// 1-based Raft log where index `0` is a virtual sentinel with term `0` (`ADR-002`).
///
/// Real entries are stored contiguously in `entries` starting at `entries[0].index == 1`.
#[derive(Debug, Clone, Default)]
pub struct RaftLog {
    entries: Vec<LogEntry>,
    /// Monotonic counter bumped on every structural mutation so white-box oracles can skip unchanged logs.
    version: u64,
}

impl PartialEq for RaftLog {
    fn eq(&self, other: &Self) -> bool {
        self.entries == other.entries
    }
}

impl Eq for RaftLog {}

impl RaftLog {
    /// Creates a log from persisted 1-based entries.
    pub fn new(entries: Vec<LogEntry>) -> Self {
        #[cfg(debug_assertions)]
        for (pos, entry) in entries.iter().enumerate() {
            debug_assert_eq!(
                entry.index,
                (pos as u64) + 1,
                "RaftLog entries must be contiguous and 1-based"
            );
        }
        Self {
            entries,
            version: 0,
        }
    }

    /// Returns a monotonic mutation counter for this log instance.
    pub fn version(&self) -> u64 {
        self.version
    }

    /// Returns the index of the last entry, or `0` if the log is empty.
    pub fn last_log_index(&self) -> LogIndex {
        self.entries.len() as LogIndex
    }

    /// Returns the term of the last entry, or `0` if the log is empty.
    pub fn last_log_term(&self) -> Term {
        self.entries.last().map_or(0, |e| e.term)
    }

    /// Returns the term at `index`, with sentinel `term_at(0) == Some(0)`.
    pub fn term_at(&self, index: LogIndex) -> Option<Term> {
        if index == 0 {
            Some(0)
        } else {
            self.entry_at(index).map(|e| e.term)
        }
    }

    /// Returns a reference to the entry at 1-based `index`, or `None` for `0` / out of bounds.
    pub fn entry_at(&self, index: LogIndex) -> Option<&LogEntry> {
        if index == 0 {
            return None;
        }
        let pos = usize::try_from(index - 1).ok()?;
        self.entries.get(pos)
    }

    /// Removes the entry at `index` and every subsequent entry.
    ///
    /// Calling `truncate_from(0)` or `truncate_from(1)` clears all real entries while
    /// preserving the virtual sentinel at index `0`.
    pub fn truncate_from(&mut self, index: LogIndex) {
        if index <= 1 {
            if !self.entries.is_empty() {
                self.entries.clear();
                self.version = self.version.wrapping_add(1);
            }
            return;
        }
        let keep = usize::try_from(index - 1).unwrap_or(self.entries.len());
        if keep < self.entries.len() {
            self.entries.truncate(keep);
            self.version = self.version.wrapping_add(1);
        }
    }

    /// Appends one entry at `last_log_index() + 1`.
    pub fn push(&mut self, entry: LogEntry) {
        debug_assert_eq!(entry.index, self.last_log_index() + 1);
        self.entries.push(entry);
        self.version = self.version.wrapping_add(1);
    }

    /// Clones entries starting from 1-based `start_index` through the end of the log.
    pub fn slice_from(&self, start_index: LogIndex) -> Vec<LogEntry> {
        let clamped = start_index.max(1);
        let Some(pos) = usize::try_from(clamped - 1).ok() else {
            return Vec::new();
        };
        if pos >= self.entries.len() {
            return Vec::new();
        }
        self.entries[pos..].to_vec()
    }

    /// Raft paper §5.4.1 election restriction: returns `true` iff the candidate's log
    /// `(cand_last_term, cand_last_idx)` is at least as up-to-date as this node's log.
    pub fn is_log_up_to_date(&self, cand_last_idx: LogIndex, cand_last_term: Term) -> bool {
        (cand_last_term, cand_last_idx) >= (self.last_log_term(), self.last_log_index())
    }

    /// Returns the number of real entries (excluding sentinel index `0`).
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns `true` when there are no real log entries.
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Returns a read-only slice of all real entries (starting at index `1`).
    pub fn as_slice(&self) -> &[LogEntry] {
        &self.entries
    }

    /// Clones all real entries into a `Vec<LogEntry>` suitable for [`crate::PersistentState`].
    pub fn to_vec(&self) -> Vec<LogEntry> {
        self.entries.clone()
    }

    /// Clones up to the last `max_entries` entries for compact snapshots.
    pub fn tail(&self, max_entries: usize) -> Vec<LogEntry> {
        let start = self.entries.len().saturating_sub(max_entries);
        self.entries[start..].to_vec()
    }
}

/// Deterministic zero-dependency SplitMix64 PRNG for per-node election timeout jitter.
///
/// Kept inside `raft-core` so the consensus crate avoids external RNG dependencies (`ADR-007`).
#[derive(Debug, Clone)]
pub struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    /// Seeds a new generator.
    pub fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    /// Advances state and returns the next pseudo-random `u64`.
    pub fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Returns a deterministic pseudo-random integer in `[min_inclusive, max_inclusive]`.
    pub fn gen_range_u64(&mut self, min_inclusive: u64, max_inclusive: u64) -> u64 {
        if max_inclusive <= min_inclusive {
            return min_inclusive;
        }
        let span = u128::from(max_inclusive - min_inclusive) + 1;
        min_inclusive + (u128::from(self.next_u64()) % span) as u64
    }
}
