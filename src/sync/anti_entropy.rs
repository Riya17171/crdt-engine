//! Anti-entropy: how two peers bring each other up to date.
//!
//! 1. Each side sends its frontier (the version vector of its log).
//! 2. Each side answers with the operations the other's frontier does not
//!    cover, sorted by HLC.
//! 3. Each side appends what it receives and applies it.
//!
//! A peer sends every operation it has, not only its own, so updates also
//! travel through intermediate peers (A → B → C) with no central server.
//!
//! Why this is safe on a bad network:
//! - **Duplicates**: operations are identified by HLC, and appending one twice
//!   is a no-op.
//! - **Reordering**: the CRDTs give the same state for any arrival order.
//! - **Lost or cut-off messages**: a batch is sorted by HLC, so any prefix of
//!   it still leaves every per-peer prefix intact, and the frontier stays an
//!   exact description of what the log holds. The next round resends the rest.
//! - **Partitions**: peers keep working alone and catch up when they reconnect.
//!
//! Cost: frontiers are O(number of peers). Choosing the operations to send is
//! a scan of the sender's log, which is fine at this project's scale. A real
//! deployment would index the log by (peer, HLC).

use crate::crdt::clocks::VersionVector;
use crate::crdt::merge::CrdtOp;
use crate::storage::op_log::OpLog;
use serde::{Deserialize, Serialize};

/// Body of a pull request: "here is what I have".
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PullRequest {
    pub frontier: VersionVector,
}

/// Answer to a pull, and body of a push: operations the other side lacks.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OpBatch {
    pub ops: Vec<CrdtOp>,
}

/// Compute both directions of an exchange between two logs:
/// `(ops a is missing, ops b is missing)`.
pub fn exchange(a: &OpLog, b: &OpLog) -> (Vec<CrdtOp>, Vec<CrdtOp>) {
    (b.missing_from(a.frontier()), a.missing_from(b.frontier()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crdt::clocks::HlcTimestamp;

    fn insert_op(row_id: &str, wall: u64, peer: &str) -> CrdtOp {
        CrdtOp::InsertRow {
            table: "t".to_string(),
            row_id: row_id.to_string(),
            hlc: HlcTimestamp::new(wall, 0, peer),
            ctx: VersionVector::new(),
            cells: vec![],
        }
    }

    fn apply(log: &mut OpLog, ops: Vec<CrdtOp>) {
        for op in ops {
            log.append(op);
        }
    }

    #[test]
    fn exchange_converges_and_is_idempotent() {
        let mut a = OpLog::new();
        let mut b = OpLog::new();
        a.append(insert_op("r1", 100, "A"));
        a.append(insert_op("r2", 101, "A"));
        b.append(insert_op("r3", 102, "B"));

        let (for_a, for_b) = exchange(&a, &b);
        assert_eq!((for_a.len(), for_b.len()), (1, 2));
        apply(&mut a, for_a);
        apply(&mut b, for_b);
        assert_eq!(a.frontier(), b.frontier());

        let (for_a, for_b) = exchange(&a, &b);
        assert!(for_a.is_empty() && for_b.is_empty(), "nothing left to send");
    }

    #[test]
    fn ops_are_relayed_through_an_intermediate_peer() {
        let mut a = OpLog::new();
        let mut b = OpLog::new();
        let mut c = OpLog::new();
        a.append(insert_op("r1", 100, "A"));

        let (_, for_b) = exchange(&a, &b);
        apply(&mut b, for_b);
        let (_, for_c) = exchange(&b, &c);
        apply(&mut c, for_c);

        assert!(
            c.contains(&HlcTimestamp::new(100, 0, "A")),
            "A's op reached C via B"
        );
    }
}
