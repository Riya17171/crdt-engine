//! Multi-value register with causal contexts.
//!
//! Each write carries the writer's version vector (`ctx`). A write overwrites
//! exactly the values its writer had seen: an entry is removed once some
//! write's context covers it. Writes the writer had not seen are concurrent and
//! stay, so after a merge the register holds every concurrent value and the
//! application can see the conflict.
//!
//! The register keeps the merge of every context it has absorbed, so the
//! result does not depend on the order writes arrive in, and `merge` is a
//! join: commutative, associative and idempotent.
//!
//! Reads return one canonical value, the concurrent entry with the largest
//! HLC, so every peer reads the same value.

use crate::crdt::clocks::{HlcTimestamp, VersionVector};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MvEntry {
    pub hlc: HlcTimestamp,
    pub value: Option<Vec<u8>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct MvRegister {
    /// Live (not yet overwritten) entries, ordered by HLC.
    entries: BTreeMap<HlcTimestamp, MvEntry>,
    /// Union of the contexts of every write absorbed so far. Any entry it
    /// covers has been overwritten.
    ctx: VersionVector,
}

impl MvRegister {
    pub fn new() -> Self {
        Self::default()
    }

    /// Apply a write made by a writer whose causal context was `ctx`.
    pub fn write(&mut self, hlc: HlcTimestamp, value: Option<Vec<u8>>, ctx: &VersionVector) {
        self.ctx.merge(ctx);
        if !self.ctx.dominates_ts(&hlc) {
            self.entries.insert(hlc.clone(), MvEntry { hlc, value });
        }
        self.prune();
    }

    /// Context of a local writer that has seen every entry in this register.
    pub fn local_context(&self) -> VersionVector {
        let mut ctx = self.ctx.clone();
        for hlc in self.entries.keys() {
            ctx.observe(hlc);
        }
        ctx
    }

    /// State-based merge.
    pub fn merge(&mut self, other: &MvRegister) {
        self.ctx.merge(&other.ctx);
        for (hlc, entry) in &other.entries {
            self.entries
                .entry(hlc.clone())
                .or_insert_with(|| entry.clone());
        }
        self.prune();
    }

    fn prune(&mut self) {
        let ctx = &self.ctx;
        self.entries.retain(|hlc, _| !ctx.dominates_ts(hlc));
    }

    /// All concurrent values.
    pub fn values(&self) -> impl Iterator<Item = &MvEntry> {
        self.entries.values()
    }

    /// The value every peer reads: the concurrent entry with the largest HLC.
    pub fn canonical_value(&self) -> Option<&MvEntry> {
        self.entries.values().next_back()
    }

    pub fn read(&self) -> Option<&[u8]> {
        self.canonical_value().and_then(|e| e.value.as_deref())
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Number of concurrent values. More than 1 means a write conflict.
    pub fn concurrent_count(&self) -> usize {
        self.entries.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crdt::merge::CrdtMerge;

    fn ts(wall: u64, peer: &str) -> HlcTimestamp {
        HlcTimestamp::new(wall, 0, peer)
    }
    fn bytes(s: &str) -> Option<Vec<u8>> {
        Some(s.as_bytes().to_vec())
    }
    fn ctx(seen: &[&HlcTimestamp]) -> VersionVector {
        let mut vv = VersionVector::new();
        for t in seen {
            vv.observe(t);
        }
        vv
    }

    #[test]
    fn later_write_by_same_peer_overwrites() {
        let mut reg = MvRegister::new();
        let t1 = ts(100, "A");
        reg.write(t1.clone(), bytes("Alice"), &VersionVector::new());
        reg.write(ts(200, "A"), bytes("Alice Cooper"), &ctx(&[&t1]));
        assert_eq!(reg.concurrent_count(), 1);
        assert_eq!(reg.read(), Some(b"Alice Cooper".as_ref()));
    }

    #[test]
    fn write_by_another_peer_that_saw_the_value_overwrites_it() {
        // B saw A's write before overwriting it: not a conflict.
        let mut reg = MvRegister::new();
        let t1 = ts(100, "A");
        reg.write(t1.clone(), bytes("v1"), &VersionVector::new());
        reg.write(ts(200, "B"), bytes("v2"), &ctx(&[&t1]));
        assert_eq!(reg.concurrent_count(), 1);
        assert_eq!(reg.read(), Some(b"v2".as_ref()));
    }

    #[test]
    fn concurrent_writes_both_survive() {
        let mut a = MvRegister::new();
        let mut b = MvRegister::new();
        a.write(ts(100, "A"), bytes("from A"), &VersionVector::new());
        b.write(ts(100, "B"), bytes("from B"), &VersionVector::new());
        a.merge(&b);
        assert_eq!(a.concurrent_count(), 2);
        assert_eq!(
            a.read(),
            Some(b"from B".as_ref()),
            "largest HLC is canonical"
        );
    }

    #[test]
    fn overwrite_arriving_before_the_value_it_overwrote() {
        let t1 = ts(100, "A");
        let mut in_order = MvRegister::new();
        in_order.write(t1.clone(), bytes("v1"), &VersionVector::new());
        in_order.write(ts(200, "B"), bytes("v2"), &ctx(&[&t1]));

        let mut reversed = MvRegister::new();
        reversed.write(ts(200, "B"), bytes("v2"), &ctx(&[&t1]));
        reversed.write(t1, bytes("v1"), &VersionVector::new());

        assert_eq!(in_order, reversed);
        assert_eq!(reversed.concurrent_count(), 1);
    }

    #[test]
    fn merge_is_commutative_associative_idempotent() {
        let t1 = ts(100, "A");
        let mut a = MvRegister::new();
        a.write(t1.clone(), bytes("va"), &VersionVector::new());
        let mut b = MvRegister::new();
        b.write(ts(101, "B"), bytes("vb"), &ctx(&[&t1]));
        let mut c = MvRegister::new();
        c.write(ts(102, "C"), bytes("vc"), &VersionVector::new());

        assert_eq!(a.clone().merged(&b), b.clone().merged(&a));
        assert_eq!(
            a.clone().merged(&b).merged(&c),
            a.clone().merged(&b.clone().merged(&c))
        );
        assert_eq!(a.clone().merged(&a), a);
    }
}
