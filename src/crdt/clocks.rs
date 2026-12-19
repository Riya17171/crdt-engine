//! Hybrid Logical Clocks and version vectors.
//!
//! An HLC timestamp is `(wall_ms, logical, peer_id)`. Each peer's clock is
//! strictly increasing, and it is advanced past every remote timestamp the peer
//! receives (`observe`). That gives the property the rest of the engine leans
//! on: **if a peer had seen operation A when it created operation B, then
//! `hlc(A) < hlc(B)`**, even when the peers' wall clocks disagree.
//!
//! A [`VersionVector`] maps each peer to the largest timestamp seen from it.
//! Every operation carries the version vector of its writer (its *causal
//! context*), which says exactly which earlier operations the writer had seen.
//! This works because sync always transfers whole per-peer prefixes: if a peer
//! has P's operation at time `t`, it has every earlier operation from P too.

use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

/// A Hybrid Logical Clock timestamp, totally ordered by
/// `(wall_ms, logical, peer_id)`. Unique per operation.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct HlcTimestamp {
    /// Wall-clock milliseconds since the Unix epoch (possibly pushed forward
    /// by remote timestamps).
    pub wall_ms: u64,
    /// Counter that orders events within the same `wall_ms`.
    pub logical: u32,
    /// The peer that created the timestamp.
    pub peer_id: String,
}

impl HlcTimestamp {
    pub fn new(wall_ms: u64, logical: u32, peer_id: impl Into<String>) -> Self {
        Self {
            wall_ms,
            logical,
            peer_id: peer_id.into(),
        }
    }

    fn time(&self) -> (u64, u32) {
        (self.wall_ms, self.logical)
    }
}

impl PartialOrd for HlcTimestamp {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for HlcTimestamp {
    fn cmp(&self, other: &Self) -> Ordering {
        self.wall_ms
            .cmp(&other.wall_ms)
            .then(self.logical.cmp(&other.logical))
            .then(self.peer_id.cmp(&other.peer_id))
    }
}

impl std::fmt::Display for HlcTimestamp {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}@{}", self.wall_ms, self.logical, self.peer_id)
    }
}

/// A per-peer HLC.
///
/// `skew_ms` shifts this peer's physical clock. Tests use it to simulate
/// machines whose clocks disagree; it is 0 in normal use.
#[derive(Debug)]
pub struct HlcClock {
    peer_id: String,
    skew_ms: i64,
    /// Last issued or observed `(wall_ms, logical)`.
    last: Mutex<(u64, u32)>,
}

impl HlcClock {
    pub fn new(peer_id: impl Into<String>) -> Arc<Self> {
        Self::with_skew(peer_id, 0)
    }

    pub fn with_skew(peer_id: impl Into<String>, skew_ms: i64) -> Arc<Self> {
        Arc::new(Self {
            peer_id: peer_id.into(),
            skew_ms,
            last: Mutex::new((0, 0)),
        })
    }

    fn physical_ms(&self) -> u64 {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock is before 1970")
            .as_millis() as i64;
        (now + self.skew_ms).max(0) as u64
    }

    /// Timestamp for a new local event: greater than every timestamp this
    /// clock has issued or observed.
    pub fn tick(&self) -> HlcTimestamp {
        let physical = self.physical_ms();
        let mut last = self.last.lock();
        *last = if physical > last.0 {
            (physical, 0)
        } else {
            (last.0, last.1 + 1)
        };
        HlcTimestamp::new(last.0, last.1, &self.peer_id)
    }

    /// Advance past a remote timestamp so that later local events are ordered
    /// after it. Must be called for every operation received from another peer.
    pub fn observe(&self, remote: &HlcTimestamp) {
        let mut last = self.last.lock();
        if remote.time() > *last {
            *last = remote.time();
        }
    }

    pub fn peer_id(&self) -> &str {
        &self.peer_id
    }
}

/// Maps each peer to the largest `(wall_ms, logical)` seen from it.
///
/// Used as the causal context of an operation and as a sync frontier.
/// `merge` is a component-wise max, so it is commutative, associative and
/// idempotent.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, Default)]
pub struct VersionVector {
    pub entries: BTreeMap<String, (u64, u32)>,
}

impl VersionVector {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record that `ts` has been seen.
    pub fn observe(&mut self, ts: &HlcTimestamp) {
        let entry = self.entries.entry(ts.peer_id.clone()).or_insert((0, 0));
        if ts.time() > *entry {
            *entry = ts.time();
        }
    }

    /// True if the event with timestamp `ts` is covered by this vector, i.e.
    /// whoever holds this vector had seen it.
    pub fn dominates_ts(&self, ts: &HlcTimestamp) -> bool {
        self.entries
            .get(&ts.peer_id)
            .is_some_and(|&seen| seen >= ts.time())
    }

    /// Component-wise max.
    pub fn merge(&mut self, other: &VersionVector) {
        for (peer, &time) in &other.entries {
            let entry = self.entries.entry(peer.clone()).or_insert((0, 0));
            if time > *entry {
                *entry = time;
            }
        }
    }

    /// True if every component of `self` is <= the same component of `other`.
    pub fn dominated_by(&self, other: &VersionVector) -> bool {
        self.entries.iter().all(|(peer, &time)| {
            other
                .entries
                .get(peer)
                .is_some_and(|&other_time| other_time >= time)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tick_is_strictly_increasing() {
        let clock = HlcClock::new("A");
        let mut prev = clock.tick();
        for _ in 0..1000 {
            let next = clock.tick();
            assert!(next > prev, "HLC must be strictly increasing");
            prev = next;
        }
    }

    #[test]
    fn total_order_breaks_ties_by_peer() {
        let t1 = HlcTimestamp::new(100, 0, "A");
        let t2 = HlcTimestamp::new(100, 0, "B");
        let t3 = HlcTimestamp::new(101, 0, "A");
        assert!(t1 < t2, "same wall and logical: peer id breaks the tie");
        assert!(t1 < t3, "higher wall wins");
    }

    #[test]
    fn observe_moves_clock_past_remote() {
        let clock = HlcClock::new("A");
        let remote = HlcTimestamp::new(u64::MAX / 2, 42, "B");
        clock.observe(&remote);
        assert!(
            clock.tick() > remote,
            "next tick must be after the observed remote timestamp"
        );
    }

    #[test]
    fn slow_clock_still_orders_after_what_it_saw() {
        // B's wall clock is a minute behind A's. After B observes A's event,
        // B's next event must still be ordered after it.
        let a = HlcClock::with_skew("A", 0);
        let b = HlcClock::with_skew("B", -60_000);
        let from_a = a.tick();
        b.observe(&from_a);
        assert!(b.tick() > from_a);
    }

    #[test]
    fn version_vector_merge_is_idempotent() {
        let mut vv1 = VersionVector::new();
        vv1.observe(&HlcTimestamp::new(10, 0, "A"));
        let vv2 = vv1.clone();
        vv1.merge(&vv2);
        assert_eq!(vv1, vv2);
    }

    #[test]
    fn version_vector_dominance() {
        let mut vv = VersionVector::new();
        vv.observe(&HlcTimestamp::new(100, 5, "A"));
        assert!(vv.dominates_ts(&HlcTimestamp::new(100, 5, "A")));
        assert!(vv.dominates_ts(&HlcTimestamp::new(100, 4, "A")));
        assert!(!vv.dominates_ts(&HlcTimestamp::new(100, 6, "A")));
        assert!(!vv.dominates_ts(&HlcTimestamp::new(1, 0, "B")));
    }
}
