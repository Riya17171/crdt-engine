//! Append-only operation log: the source of truth.
//!
//! The row store is a materialized view of this log, and the log is what
//! peers exchange. Operations are identified by their HLC, so appending one
//! that is already present is a no-op.
//!
//! `frontier` is the version vector of everything in the log. Because peers
//! always exchange whole per-peer prefixes (see `crate::sync`), an
//! operation from peer P with timestamp t is in the log if and only if
//! `frontier[P] >= t`. That is what makes the frontier usable both as a sync
//! cursor and as the causal context of new local operations.

use crate::crdt::clocks::{HlcTimestamp, VersionVector};
use crate::crdt::merge::CrdtOp;
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogEntry {
    /// Position in this peer's log. Local only: peers order the same
    /// operations differently.
    pub seq: u64,
    pub op: CrdtOp,
    /// BLAKE3 hash of the previous entry, chaining the local log.
    pub prev_hash: [u8; 32],
}

impl LogEntry {
    pub fn hash(&self) -> [u8; 32] {
        let encoded = bincode::serialize(self).expect("log entries always serialize");
        *blake3::hash(&encoded).as_bytes()
    }
}

#[derive(Debug, Default)]
pub struct OpLog {
    entries: Vec<LogEntry>,
    ids: HashSet<HlcTimestamp>,
    frontier: VersionVector,
}

impl OpLog {
    pub fn new() -> Self {
        Self::default()
    }

    /// Append an operation unless it is already present. Returns whether it
    /// was new.
    pub fn append(&mut self, op: CrdtOp) -> bool {
        if !self.ids.insert(op.hlc().clone()) {
            return false;
        }
        self.frontier.observe(op.hlc());
        let prev_hash = self.entries.last().map(|e| e.hash()).unwrap_or([0u8; 32]);
        self.entries.push(LogEntry {
            seq: self.entries.len() as u64,
            op,
            prev_hash,
        });
        true
    }

    pub fn contains(&self, id: &HlcTimestamp) -> bool {
        self.ids.contains(id)
    }

    /// Version vector of every operation in the log.
    pub fn frontier(&self) -> &VersionVector {
        &self.frontier
    }

    /// Operations a peer whose frontier is `remote` does not have, sorted by
    /// HLC. Sorting keeps every per-peer prefix intact even if the receiver
    /// only manages to store part of the batch.
    pub fn missing_from(&self, remote: &VersionVector) -> Vec<CrdtOp> {
        let mut ops: Vec<CrdtOp> = self
            .entries
            .iter()
            .filter(|e| !remote.dominates_ts(e.op.hlc()))
            .map(|e| e.op.clone())
            .collect();
        ops.sort_by(|a, b| a.hlc().cmp(b.hlc()));
        ops
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn iter(&self) -> impl Iterator<Item = &LogEntry> {
        self.entries.iter()
    }

    /// Check the hash chain. Returns the seq of the first broken link.
    pub fn verify_chain(&self) -> Result<(), u64> {
        let mut prev = [0u8; 32];
        for e in &self.entries {
            if e.prev_hash != prev {
                return Err(e.seq);
            }
            prev = e.hash();
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn insert_op(row_id: &str, wall: u64, peer: &str) -> CrdtOp {
        CrdtOp::InsertRow {
            table: "t".to_string(),
            row_id: row_id.to_string(),
            hlc: HlcTimestamp::new(wall, 0, peer),
            ctx: VersionVector::new(),
            cells: vec![],
        }
    }

    #[test]
    fn append_is_idempotent() {
        let mut log = OpLog::new();
        assert!(log.append(insert_op("r1", 100, "A")));
        assert!(!log.append(insert_op("r1", 100, "A")));
        assert_eq!(log.len(), 1);
    }

    #[test]
    fn missing_from_uses_the_frontier() {
        let mut log = OpLog::new();
        log.append(insert_op("r1", 100, "A"));
        log.append(insert_op("r2", 101, "A"));
        log.append(insert_op("r3", 50, "B"));

        let mut remote = VersionVector::new();
        remote.observe(&HlcTimestamp::new(100, 0, "A"));
        let missing: Vec<_> = log
            .missing_from(&remote)
            .iter()
            .map(|o| o.hlc().clone())
            .collect();
        assert_eq!(
            missing,
            vec![
                HlcTimestamp::new(50, 0, "B"),
                HlcTimestamp::new(101, 0, "A")
            ],
            "everything not covered, sorted by HLC"
        );
        assert_eq!(
            log.missing_from(&VersionVector::new()).len(),
            3,
            "a fresh peer gets everything"
        );
    }

    #[test]
    fn hash_chain_links_entries() {
        let mut log = OpLog::new();
        log.append(insert_op("r1", 100, "A"));
        log.append(insert_op("r2", 101, "A"));
        assert_eq!(log.verify_chain(), Ok(()));
        log.entries[0].op = insert_op("tampered", 100, "A");
        assert_eq!(log.verify_chain(), Err(1));
    }
}
