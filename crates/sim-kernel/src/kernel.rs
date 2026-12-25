//! Discrete-event priority queue, virtual monotonic clock, seeded RNG, and rolling Blake3 hasher.

use rand::SeedableRng;
use rand_chacha::ChaCha8Rng;
use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;

/// Timestamped simulation event ordered strictly by `(timestamp_ns, seq_id)`.
#[derive(Debug, Clone)]
pub struct SimEvent<P> {
    pub timestamp_ns: u64,
    pub seq_id: u64,
    pub payload: P,
}

impl<P> PartialEq for SimEvent<P> {
    fn eq(&self, other: &Self) -> bool {
        self.timestamp_ns == other.timestamp_ns && self.seq_id == other.seq_id
    }
}

impl<P> Eq for SimEvent<P> {}

impl<P> PartialOrd for SimEvent<P> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl<P> Ord for SimEvent<P> {
    fn cmp(&self, other: &Self) -> Ordering {
        (self.timestamp_ns, self.seq_id).cmp(&(other.timestamp_ns, other.seq_id))
    }
}

/// Single-threaded deterministic discrete-event simulation kernel.
pub struct EventQueue<P> {
    now_ns: u64,
    next_seq_id: u64,
    heap: BinaryHeap<Reverse<SimEvent<P>>>,
    rng: ChaCha8Rng,
    hasher: blake3::Hasher,
}

impl<P> EventQueue<P> {
    /// Creates a new empty event queue seeded from `seed`.
    pub fn new(seed: u64) -> Self {
        Self {
            now_ns: 0,
            next_seq_id: 0,
            heap: BinaryHeap::new(),
            rng: ChaCha8Rng::seed_from_u64(seed),
            hasher: blake3::Hasher::new(),
        }
    }

    /// Current virtual timestamp in nanoseconds (starts at 0 and never decreases).
    pub fn now_ns(&self) -> u64 {
        self.now_ns
    }

    /// Number of queued future events.
    pub fn len(&self) -> usize {
        self.heap.len()
    }

    /// Returns `true` when no events remain queued.
    pub fn is_empty(&self) -> bool {
        self.heap.is_empty()
    }

    /// Schedules `payload` to fire at `now_ns + delay_ns` (saturating) and returns its monotonic `seq_id`.
    pub fn schedule(&mut self, delay_ns: u64, payload: P) -> u64 {
        let seq_id = self.next_seq_id;
        self.next_seq_id += 1;
        let timestamp_ns = self.now_ns.saturating_add(delay_ns);
        self.heap.push(Reverse(SimEvent {
            timestamp_ns,
            seq_id,
            payload,
        }));
        seq_id
    }

    /// Pops the earliest event in `(timestamp_ns, seq_id)` order and advances the virtual clock.
    pub fn pop_next(&mut self) -> Option<SimEvent<P>> {
        let Reverse(event) = self.heap.pop()?;
        debug_assert!(
            event.timestamp_ns >= self.now_ns,
            "virtual clock moved backwards: {} < {}",
            event.timestamp_ns,
            self.now_ns
        );
        self.now_ns = event.timestamp_ns;
        Some(event)
    }

    /// Returns mutable access to the simulation's single seeded `ChaCha8Rng`.
    pub fn rng(&mut self) -> &mut ChaCha8Rng {
        &mut self.rng
    }

    /// Feeds canonical bytes into the rolling Blake3 determinism hasher.
    pub fn record_hash_bytes(&mut self, bytes: &[u8]) {
        self.hasher.update(bytes);
    }

    /// Returns the lowercase hexadecimal Blake3 digest of all recorded bytes so far.
    pub fn finish_hash(&self) -> String {
        self.hasher.finalize().to_hex().to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rand::Rng;

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    struct Ping {
        from: u32,
        to: u32,
        hop: u64,
    }

    fn run_ping_pong(seed: u64, target_events: usize) -> (usize, String) {
        const NODES: u32 = 5;
        let mut q: EventQueue<Ping> = EventQueue::new(seed);

        // Kick off initial pings from every node to its deterministic random peer.
        for from in 0..NODES {
            let offset = q.rng().gen_range(1..NODES);
            let to = (from + offset) % NODES;
            let delay = q.rng().gen_range(1_000..10_000);
            q.schedule(delay, Ping { from, to, hop: 0 });
        }

        let mut processed = 0usize;
        while let Some(ev) = q.pop_next() {
            q.record_hash_bytes(&ev.timestamp_ns.to_le_bytes());
            q.record_hash_bytes(&ev.seq_id.to_le_bytes());
            q.record_hash_bytes(&ev.payload.from.to_le_bytes());
            q.record_hash_bytes(&ev.payload.to.to_le_bytes());
            q.record_hash_bytes(&ev.payload.hop.to_le_bytes());

            processed += 1;
            if processed == target_events {
                break;
            }

            let from = ev.payload.to;
            let offset = q.rng().gen_range(1..NODES);
            let to = (from + offset) % NODES;
            let delay = q.rng().gen_range(1_000..25_000);
            q.schedule(
                delay,
                Ping {
                    from,
                    to,
                    hop: ev.payload.hop + 1,
                },
            );
        }

        (processed, q.finish_hash())
    }

    #[test]
    fn event_queue_orders_by_timestamp_then_seq_id_and_never_rewinds() {
        let mut q = EventQueue::new(7);
        assert_eq!(q.now_ns(), 0);
        assert!(q.is_empty());

        let s0 = q.schedule(50, "t50-first");
        let s1 = q.schedule(10, "t10-first");
        let s2 = q.schedule(10, "t10-second");
        let s3 = q.schedule(0, "t0-immediate");
        let s4 = q.schedule(u64::MAX, "tMAX-saturating");
        assert_eq!((s0, s1, s2, s3, s4), (0, 1, 2, 3, 4));
        assert_eq!(q.len(), 5);

        let e0 = q.pop_next().unwrap();
        assert_eq!((e0.timestamp_ns, e0.seq_id, e0.payload), (0, 3, "t0-immediate"));
        let e1 = q.pop_next().unwrap();
        assert_eq!((e1.timestamp_ns, e1.seq_id, e1.payload), (10, 1, "t10-first"));
        let e2 = q.pop_next().unwrap();
        assert_eq!((e2.timestamp_ns, e2.seq_id, e2.payload), (10, 2, "t10-second"));
        let e3 = q.pop_next().unwrap();
        assert_eq!((e3.timestamp_ns, e3.seq_id, e3.payload), (50, 0, "t50-first"));
        let e4 = q.pop_next().unwrap();
        assert_eq!(
            (e4.timestamp_ns, e4.seq_id, e4.payload),
            (u64::MAX, 4, "tMAX-saturating")
        );
        assert_eq!(q.now_ns(), u64::MAX);
        assert!(q.pop_next().is_none());
    }

    #[test]
    fn ping_pong_50k_events_dual_run_determinism_and_seed_sensitivity() {
        let (count_a, hash_a) = run_ping_pong(42, 50_000);
        let (count_b, hash_b) = run_ping_pong(42, 50_000);
        let (count_c, hash_c) = run_ping_pong(43, 50_000);

        assert_eq!(count_a, 50_000);
        assert_eq!(count_b, 50_000);
        assert_eq!(count_c, 50_000);
        assert_eq!(hash_a.len(), 64);
        assert_eq!(hash_a, hash_b, "identical seed must yield identical Blake3 hash");
        assert_ne!(hash_a, hash_c, "different seeds must yield different Blake3 hashes");
    }
}
