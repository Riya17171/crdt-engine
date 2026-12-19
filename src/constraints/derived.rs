//! Constraints enforced on the converged state.
//!
//! A CRDT cannot stop two offline peers from inserting the same UNIQUE value,
//! or from adding a child row while another peer deletes its parent. Both
//! operations are kept, and this pass decides what SELECT shows.
//!
//! The pass reads only the CRDT state and writes only `TableState::hidden`.
//! It clears `hidden` and recomputes it from scratch every time, so it is a
//! pure function of the state: every peer that has the same set of operations
//! hides the same rows, whatever order the operations arrived in. Nothing is
//! deleted, and nothing extra needs to be replicated.
//!
//! - **CASCADE** (only under `FkPolicy::Cascade`): a row whose foreign key
//!   points at a deleted parent, or at a parent hidden by a cascade, is hidden.
//! - **UNIQUE**: among visible rows that share a value for a UNIQUE
//!   constraint, the row that has held the value longest wins: the one whose
//!   current value was written with the smallest HLC, ties broken by row id.
//!   The others are hidden as conflict losers. They keep all their data,
//!   show up in `Engine::conflicts()`, and become visible again on their own
//!   if the winner gives the value up. NULLs never conflict, as in SQL.

use crate::constraints::fk_resolution::FkPolicy;
use crate::crdt::clocks::HlcTimestamp;
use crate::storage::row_store::{Hidden, RowStore, TableState};
use std::collections::{BTreeMap, BTreeSet};

/// Recompute which rows are hidden in every table.
pub fn apply_constraints(store: &mut RowStore, policy: FkPolicy) {
    for table in store.tables.values_mut() {
        table.hidden.clear();
    }
    if policy == FkPolicy::Cascade {
        apply_cascade(store);
    }
    for table in store.tables.values_mut() {
        apply_unique(table);
    }
}

/// Hide rows whose parent is gone, repeating until nothing changes so that
/// chains (grandchild → child → parent) are handled.
fn apply_cascade(store: &mut RowStore) {
    // (child table, child FK column, parent table)
    let fks: Vec<(String, String, String)> = store
        .tables
        .iter()
        .flat_map(|(child, state)| {
            state
                .schema
                .foreign_keys
                .iter()
                .map(move |fk| (child.clone(), fk.column.clone(), fk.ref_table.clone()))
        })
        .collect();

    loop {
        let mut to_hide: Vec<(String, String, Hidden)> = Vec::new();
        for (child_table, fk_col, parent_table) in &fks {
            let (Some(parent), Some(child)) = (
                store.tables.get(parent_table),
                store.tables.get(child_table),
            ) else {
                continue;
            };
            let parent_gone = |id: &str| {
                parent.membership.rows.get(id).is_some_and(|e| !e.is_live())
                    || matches!(parent.hidden.get(id), Some(Hidden::Cascade { .. }))
            };
            for (child_id, row) in child.visible_rows() {
                let Some(fk_value) = row.read_cell(fk_col) else {
                    continue;
                };
                let parent_id = String::from_utf8_lossy(fk_value);
                if parent_gone(&parent_id) {
                    to_hide.push((
                        child_table.clone(),
                        child_id.to_string(),
                        Hidden::Cascade {
                            parent_table: parent_table.clone(),
                            parent_id: parent_id.into_owned(),
                        },
                    ));
                }
            }
        }
        if to_hide.is_empty() {
            return;
        }
        for (table, row_id, reason) in to_hide {
            if let Some(t) = store.tables.get_mut(&table) {
                t.hidden.entry(row_id).or_insert(reason);
            }
        }
    }
}

/// Resolve UNIQUE conflicts among visible rows, one constraint at a time in
/// schema order.
fn apply_unique(table: &mut TableState) {
    for columns in table.schema.unique_constraints() {
        // value → [(claim HLC, row id)]
        let mut holders: BTreeMap<Vec<Vec<u8>>, Vec<(HlcTimestamp, String)>> = BTreeMap::new();
        for (row_id, row) in table.visible_rows() {
            let mut key = Vec::with_capacity(columns.len());
            let mut claim: Option<&HlcTimestamp> = None;
            for col in &columns {
                let (Some(value), Some(hlc)) = (row.read_cell(col), row.cell_hlc(col)) else {
                    break; // NULL: does not take part in the constraint
                };
                key.push(value.to_vec());
                claim = claim.max(Some(hlc));
            }
            if key.len() == columns.len() {
                let claim = claim.expect("constraint has at least one column").clone();
                holders
                    .entry(key)
                    .or_default()
                    .push((claim, row_id.to_string()));
            }
        }

        let mut losers: BTreeSet<(String, String)> = BTreeSet::new();
        for (_, mut rows) in holders {
            if rows.len() < 2 {
                continue;
            }
            rows.sort();
            let winner = rows[0].1.clone();
            for (_, loser) in rows.into_iter().skip(1) {
                losers.insert((loser, winner.clone()));
            }
        }
        for (loser, winner) in losers {
            table.hidden.insert(
                loser,
                Hidden::UniqueConflict {
                    columns: columns.clone(),
                    winner,
                },
            );
        }
    }
}
