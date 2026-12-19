//! Deterministic snapshot hash of what a peer shows.
//!
//! Two peers with the same set of operations have identical stores, and so
//! identical hashes; comparing hashes is the cheap way to check convergence.
//! (The tests also compare the full stores, which is stricter.)
//!
//! The hash covers, in a fixed order:
//! - tables by name, then every row id the table knows of, sorted;
//! - each row's state: `L` live, `H` live but hidden by a constraint,
//!   `T` deleted but kept as an FK tombstone, `D` deleted;
//! - each schema column's canonical value: `EMPTY` if never written, `0x00`
//!   for NULL, or `0x01` + 8-byte little-endian length + the bytes.
//!
//! Only canonical values are hashed, not every concurrent value with its HLC,
//! so the hash describes what queries return.

use crate::storage::row_store::RowStore;
use std::collections::BTreeSet;

pub fn compute_snapshot_hash(store: &RowStore) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    for (table_name, table) in &store.tables {
        hasher.update(b"T:");
        hasher.update(table_name.as_bytes());
        hasher.update(b"|");

        let row_ids: BTreeSet<&String> = table
            .rows
            .keys()
            .chain(table.membership.rows.keys())
            .collect();
        for row_id in row_ids {
            let entry = table.membership.rows.get(row_id);
            let state: &[u8] = match entry {
                Some(e) if e.is_live() && table.hidden.contains_key(row_id) => b"H",
                Some(e) if e.is_live() => b"L",
                Some(e) if e.is_tombstoned() => b"T",
                _ => b"D",
            };
            hasher.update(b"R:");
            hasher.update(row_id.as_bytes());
            hasher.update(state);
            hasher.update(b"|");

            let row = table.rows.get(row_id);
            for col in &table.schema.columns {
                hasher.update(b"C:");
                hasher.update(col.name.as_bytes());
                hasher.update(b":");
                match row.and_then(|r| r.cells.get(&col.name)) {
                    None => {
                        hasher.update(b"EMPTY");
                    }
                    Some(reg) => match reg.read() {
                        None => {
                            hasher.update(b"\x00");
                        }
                        Some(v) => {
                            hasher.update(b"\x01");
                            hasher.update(&(v.len() as u64).to_le_bytes());
                            hasher.update(v);
                        }
                    },
                }
                hasher.update(b"|");
            }
        }
    }
    *hasher.finalize().as_bytes()
}

/// A snapshot record for transmission/comparison.
#[derive(Debug, Clone)]
pub struct Snapshot {
    pub hash: [u8; 32],
    pub hex: String,
}

impl Snapshot {
    pub fn compute(store: &RowStore) -> Self {
        let hash = compute_snapshot_hash(store);
        let hex = hex::encode(hash);
        Self { hash, hex }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crdt::{
        clocks::HlcTimestamp,
        merge::{ColumnDef, ColumnType, TableSchema},
    };
    use crate::storage::row_store::RowStore;

    fn make_schema() -> TableSchema {
        TableSchema {
            name: "users".into(),
            columns: vec![
                ColumnDef {
                    name: "id".into(),
                    col_type: ColumnType::Text,
                    not_null: true,
                    default_value: None,
                    primary_key: true,
                    unique: false,
                },
                ColumnDef {
                    name: "name".into(),
                    col_type: ColumnType::Text,
                    not_null: false,
                    default_value: None,
                    primary_key: false,
                    unique: false,
                },
            ],
            foreign_keys: vec![],
            indexes: vec![],
            composite_unique_constraints: vec![],
        }
    }

    fn ts(wall: u64, peer: &str) -> HlcTimestamp {
        HlcTimestamp::new(wall, 0, peer)
    }
    fn cell(col: &str, val: &str) -> (String, Option<Vec<u8>>) {
        (col.to_string(), Some(val.as_bytes().to_vec()))
    }

    #[test]
    fn hash_stable_after_idempotent_merge() {
        let mut store = RowStore::new();
        store.create_table(make_schema());
        let t = store.tables.get_mut("users").unwrap();
        t.insert_row("u1", &ts(100, "A"), vec![cell("name", "Alice")]);

        let h1 = compute_snapshot_hash(&store);

        // Merging with self should not change hash
        let copy = store.clone();
        store.merge(&copy);

        let h2 = compute_snapshot_hash(&store);
        assert_eq!(h1, h2, "Idempotent merge must not change snapshot hash");
    }

    #[test]
    fn hash_commutative_merge() {
        let mut a = RowStore::new();
        let mut b = RowStore::new();
        a.create_table(make_schema());
        b.create_table(make_schema());

        a.tables.get_mut("users").unwrap().insert_row(
            "u1",
            &ts(100, "A"),
            vec![cell("name", "Alice")],
        );
        b.tables.get_mut("users").unwrap().insert_row(
            "u2",
            &ts(101, "B"),
            vec![cell("name", "Bob")],
        );

        let mut ab = a.clone();
        ab.merge(&b);
        let mut ba = b.clone();
        ba.merge(&a);

        assert_eq!(
            compute_snapshot_hash(&ab),
            compute_snapshot_hash(&ba),
            "Commutative merge must yield identical snapshot hash"
        );
    }
}
