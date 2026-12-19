//! Observed-remove map (OR-Map) for row membership, with add-wins semantics.
//!
//! Each insert of a row adds a token (the insert's HLC). A delete carries its
//! writer's causal context and removes exactly the tokens that context
//! covers, i.e. the inserts the deleter had seen. An insert the deleter had
//! not seen is concurrent with the delete, keeps its token, and the row stays
//! (add-wins).
//!
//! Each entry keeps the union of every delete context it has absorbed, so the
//! result does not depend on arrival order and `merge` is a join.

use crate::crdt::clocks::{HlcTimestamp, VersionVector};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct OrMapEntry {
    /// Tokens of every insert seen for this row.
    pub tokens: BTreeSet<HlcTimestamp>,
    /// Union of the contexts of every delete of this row.
    pub removed: VersionVector,
    /// Some delete asked to keep the row as an FK tombstone.
    pub fk_tombstone: bool,
}

impl OrMapEntry {
    /// Tokens not removed by any delete.
    pub fn live_tokens(&self) -> impl Iterator<Item = &HlcTimestamp> {
        self.tokens.iter().filter(|t| !self.removed.dominates_ts(t))
    }

    /// The row exists: at least one insert has not been deleted.
    pub fn is_live(&self) -> bool {
        self.live_tokens().next().is_some()
    }

    /// Deleted, but kept so foreign keys can still reference it.
    pub fn is_tombstoned(&self) -> bool {
        self.fk_tombstone && !self.is_live()
    }

    /// Context of a local deleter that has seen every insert of this row.
    pub fn local_context(&self) -> VersionVector {
        let mut ctx = self.removed.clone();
        for t in &self.tokens {
            ctx.observe(t);
        }
        ctx
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct OrMap {
    pub rows: BTreeMap<String, OrMapEntry>,
}

impl OrMap {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&mut self, row_id: &str, hlc: &HlcTimestamp) {
        self.rows
            .entry(row_id.to_string())
            .or_default()
            .tokens
            .insert(hlc.clone());
    }

    /// Delete the inserts covered by `ctx`. Creates the entry if needed, so a
    /// delete that arrives before its insert still takes effect.
    pub fn delete(&mut self, row_id: &str, ctx: &VersionVector, fk_tombstone: bool) {
        let entry = self.rows.entry(row_id.to_string()).or_default();
        entry.removed.merge(ctx);
        entry.fk_tombstone |= fk_tombstone;
    }

    /// State-based merge.
    pub fn merge(&mut self, other: &OrMap) {
        for (row_id, other_entry) in &other.rows {
            let entry = self.rows.entry(row_id.clone()).or_default();
            entry.tokens.extend(other_entry.tokens.iter().cloned());
            entry.removed.merge(&other_entry.removed);
            entry.fk_tombstone |= other_entry.fk_tombstone;
        }
    }

    pub fn is_live(&self, row_id: &str) -> bool {
        self.rows.get(row_id).is_some_and(|e| e.is_live())
    }

    /// The row exists, or is a tombstone, so a foreign key may point at it.
    pub fn exists_for_fk(&self, row_id: &str) -> bool {
        self.rows
            .get(row_id)
            .is_some_and(|e| e.is_live() || e.is_tombstoned())
    }

    /// Ids of live rows, sorted.
    pub fn live_rows(&self) -> impl Iterator<Item = &str> {
        self.rows
            .iter()
            .filter(|(_, e)| e.is_live())
            .map(|(id, _)| id.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crdt::merge::CrdtMerge;

    fn ts(wall: u64, peer: &str) -> HlcTimestamp {
        HlcTimestamp::new(wall, 0, peer)
    }
    fn ctx(seen: &[&HlcTimestamp]) -> VersionVector {
        let mut vv = VersionVector::new();
        for t in seen {
            vv.observe(t);
        }
        vv
    }

    #[test]
    fn delete_removes_what_the_deleter_saw() {
        let mut m = OrMap::new();
        let t1 = ts(100, "A");
        m.insert("r1", &t1);
        m.delete("r1", &ctx(&[&t1]), false);
        assert!(!m.is_live("r1"));
        assert!(!m.exists_for_fk("r1"));
    }

    #[test]
    fn tombstone_is_dead_but_fk_valid() {
        let mut m = OrMap::new();
        let t1 = ts(100, "A");
        m.insert("r1", &t1);
        m.delete("r1", &ctx(&[&t1]), true);
        assert!(!m.is_live("r1"));
        assert!(m.exists_for_fk("r1"));
    }

    #[test]
    fn concurrent_insert_wins_over_delete() {
        // Both peers have r1@100. A deletes it. B, not having seen the delete,
        // re-inserts r1 with a new token. The re-insert survives the merge even
        // though B's wall clock is behind A's.
        let t1 = ts(100, "A");
        let mut a = OrMap::new();
        a.insert("r1", &t1);
        let mut b = a.clone();

        a.delete("r1", &ctx(&[&t1]), true);
        b.insert("r1", &ts(50, "B"));

        let merged = a.merged(&b);
        assert!(
            merged.is_live("r1"),
            "add-wins: a concurrent insert survives"
        );
        assert_eq!(merged, b.merged(&a));
    }

    #[test]
    fn resurrection_after_delete() {
        let t1 = ts(100, "A");
        let mut m = OrMap::new();
        m.insert("r1", &t1);
        m.delete("r1", &ctx(&[&t1]), true);
        m.insert("r1", &ts(300, "A"));
        assert!(m.is_live("r1"));
        assert!(!m.rows["r1"].is_tombstoned());
    }

    #[test]
    fn delete_arriving_before_its_insert() {
        let t1 = ts(100, "A");
        let mut m = OrMap::new();
        m.delete("r1", &ctx(&[&t1]), false);
        m.insert("r1", &t1);
        assert!(!m.is_live("r1"));
    }

    #[test]
    fn merge_is_commutative_and_idempotent() {
        let t1 = ts(100, "A");
        let mut a = OrMap::new();
        a.insert("r1", &t1);
        let mut b = OrMap::new();
        b.delete("r1", &ctx(&[&t1]), false);
        b.insert("r2", &ts(5, "B"));

        assert_eq!(a.merged(&b), b.merged(&a));
        assert_eq!(a.merged(&a), a);
    }
}
