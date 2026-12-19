//! Shared checks for convergence tests.

use crate::constraints::fk_resolution::FkPolicy;
use crate::Engine;
use std::collections::BTreeSet;

/// Sync every pair of engines until no op is left to send.
pub fn full_sync(engines: &mut [Engine]) {
    loop {
        let mut moved = 0;
        for i in 0..engines.len() {
            for j in (i + 1)..engines.len() {
                let (left, right) = engines.split_at_mut(j);
                let (a, b) = (&mut left[i], &mut right[0]);
                moved += a.receive(b.ops_missing_from(a.frontier()));
                moved += b.receive(a.ops_missing_from(b.frontier()));
            }
        }
        if moved == 0 {
            return;
        }
    }
}

/// After `full_sync`, check that the engines converged and that the visible
/// state of each one satisfies the schema's constraints.
pub fn check_converged(engines: &mut [Engine]) -> Result<(), String> {
    for e in engines.iter_mut() {
        let incremental = e.store.clone();
        e.rebuild_store();
        if e.store != incremental {
            return Err(format!(
                "{}: incremental state differs from a replay of its log",
                e.peer_id
            ));
        }
    }
    let first = &engines[0];
    for e in &engines[1..] {
        if e.store != first.store {
            return Err(format!(
                "{} and {} have different states",
                first.peer_id, e.peer_id
            ));
        }
        if e.snapshot_hash() != first.snapshot_hash() {
            return Err(format!(
                "{} and {} have different hashes",
                first.peer_id, e.peer_id
            ));
        }
    }
    for e in engines.iter() {
        check_constraints(e)?;
    }
    Ok(())
}

/// UNIQUE, NOT NULL and foreign keys hold for every visible row.
pub fn check_constraints(e: &Engine) -> Result<(), String> {
    for (name, table) in &e.store.tables {
        let visible = table.visible_rows();
        for cols in table.schema.unique_constraints() {
            let mut seen = BTreeSet::new();
            for (id, row) in &visible {
                let key: Option<Vec<&[u8]>> = cols.iter().map(|c| row.read_cell(c)).collect();
                if let Some(key) = key {
                    if !seen.insert(key) {
                        return Err(format!(
                            "{}: UNIQUE({}) violated in {name} at row {id}",
                            e.peer_id,
                            cols.join(",")
                        ));
                    }
                }
            }
        }
        for (id, row) in &visible {
            for col in table.schema.columns.iter().filter(|c| c.not_null) {
                if row.read_cell(&col.name).is_none() {
                    return Err(format!(
                        "{}: NOT NULL violated: {name}.{} at row {id}",
                        e.peer_id, col.name
                    ));
                }
            }
            for fk in &table.schema.foreign_keys {
                let Some(value) = row.read_cell(&fk.column) else {
                    continue;
                };
                let parent_id = String::from_utf8_lossy(value);
                let Some(parent) = e.store.get_table(&fk.ref_table) else {
                    continue;
                };
                let ok = match e.fk_policy {
                    FkPolicy::Tombstone => parent.exists_for_fk(&parent_id),
                    FkPolicy::Cascade => parent.membership.is_live(&parent_id),
                    FkPolicy::Orphan => true,
                };
                if !ok {
                    return Err(format!(
                        "{}: {name}.{id} references missing {}.{parent_id} under {:?}",
                        e.peer_id, fk.ref_table, e.fk_policy
                    ));
                }
            }
        }
    }
    Ok(())
}
