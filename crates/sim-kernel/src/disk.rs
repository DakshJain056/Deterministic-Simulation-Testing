//! Virtual durable vs. volatile disk model for crash/fsync fault injection.

use raft_core::PersistentState;

/// Models an OS page cache (`pending`) backed by durable storage (`durable`).
///
/// Writes via [`Self::persist`] sit in `pending` until [`Self::fsync`] promotes them
/// to `durable`. A simulated [`Self::crash`] discards `pending` while preserving `durable`,
/// allowing the simulation to catch missing-`fsync` consensus bugs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VirtualDisk {
    pub durable: Option<PersistentState>,
    pub pending: Option<PersistentState>,
}

impl VirtualDisk {
    /// Creates an empty virtual disk with no persisted state.
    pub fn new() -> Self {
        Self::default()
    }

    /// Buffers `state` in volatile memory without making it crash-durable.
    pub fn persist(&mut self, state: PersistentState) {
        self.pending = Some(state);
    }

    /// Promotes any buffered volatile write into durable storage.
    pub fn fsync(&mut self) {
        if let Some(state) = self.pending.take() {
            self.durable = Some(state);
        }
    }

    /// Returns `true` if there is un-`fsync`'d state in the volatile buffer.
    pub fn has_pending(&self) -> bool {
        self.pending.is_some()
    }

    /// Simulates sudden power loss by discarding un-`fsync`'d buffered state.
    pub fn crash(&mut self) {
        self.pending = None;
    }

    /// Recovers the last durable state, or empty initial Raft state (`term = 0`, `voted_for = None`, `log = []`).
    pub fn recover(&self) -> PersistentState {
        self.durable.clone().unwrap_or(PersistentState {
            current_term: 0,
            voted_for: None,
            log: Vec::new(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use raft_core::{KvCommand, LogEntry};

    fn sample_state(term: u64, voted_for: Option<u32>, log_len: u64) -> PersistentState {
        let log = (1..=log_len)
            .map(|index| LogEntry {
                index,
                term,
                req_id: index,
                client_id: 1,
                cmd: KvCommand::Put {
                    key: "k0".into(),
                    value: format!("v{index}"),
                },
            })
            .collect();
        PersistentState {
            current_term: term,
            voted_for,
            log,
        }
    }

    #[test]
    fn empty_disk_recovers_default_raft_state() {
        let disk = VirtualDisk::new();
        assert_eq!(
            disk.recover(),
            PersistentState {
                current_term: 0,
                voted_for: None,
                log: Vec::new(),
            }
        );
        assert!(!disk.has_pending());
    }

    #[test]
    fn persist_without_fsync_is_lost_on_crash() {
        let mut disk = VirtualDisk::new();
        disk.persist(sample_state(2, Some(1), 1));
        assert!(disk.has_pending());

        disk.crash();
        assert!(!disk.has_pending());
        assert_eq!(
            disk.recover(),
            PersistentState {
                current_term: 0,
                voted_for: None,
                log: Vec::new(),
            }
        );
    }

    #[test]
    fn persist_with_fsync_survives_crash_and_discards_newer_unflushed_write() {
        let mut disk = VirtualDisk::new();
        let durable_state = sample_state(3, Some(2), 2);
        disk.persist(durable_state.clone());
        disk.fsync();
        assert!(!disk.has_pending());

        // Subsequent spurious fsync must not wipe durable state.
        disk.fsync();
        assert_eq!(disk.recover(), durable_state);

        // Newer un-fsync'd write is lost on crash while durable_state survives.
        disk.persist(sample_state(4, Some(3), 3));
        assert!(disk.has_pending());
        disk.crash();
        assert!(!disk.has_pending());
        assert_eq!(disk.recover(), durable_state);
    }
}
