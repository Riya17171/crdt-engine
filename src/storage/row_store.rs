//! Row store: the materialized state of every table.
//!
//! Each table has an OR-Map for row membership and one multi-value register
//! per cell. Both are order-independent CRDTs, so applying the same set of
//! operations in any order gives the same state.
//!
//! On top of that CRDT state each table keeps `hidden`: rows that exist but
//! are not shown to SELECT because a constraint hides them (a cascaded
//! delete, or losing a UNIQUE conflict). `hidden` is derived: it is cleared
//! and recomputed from the CRDT state by [`crate::constraints::derived`] after
//! every change, so it never needs to be replicated.
//!
//! Delete vs concurrent update: the delete removes the row, and the update is
//! still applied to its cells, so the data is kept and shows again if the row
//! is re-inserted.

use crate::crdt::{
    clocks::{HlcTimestamp, VersionVector},
    merge::{Cell, CrdtOp, TableSchema},
    mv_register::MvRegister,
    orset::OrMap,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// One row: column name to register.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct CrdtRow {
    pub cells: BTreeMap<String, MvRegister>,
}

impl CrdtRow {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn write_cell(
        &mut self,
        column: &str,
        hlc: HlcTimestamp,
        value: Option<Vec<u8>>,
        ctx: &VersionVector,
    ) {
        self.cells
            .entry(column.to_string())
            .or_default()
            .write(hlc, value, ctx);
    }

    /// Canonical value of a cell.
    pub fn read_cell(&self, column: &str) -> Option<&[u8]> {
        self.cells.get(column)?.read()
    }

    /// HLC of the write that produced the cell's canonical value.
    pub fn cell_hlc(&self, column: &str) -> Option<&HlcTimestamp> {
        Some(&self.cells.get(column)?.canonical_value()?.hlc)
    }

    pub fn merge(&mut self, other: &CrdtRow) {
        for (col, other_reg) in &other.cells {
            self.cells.entry(col.clone()).or_default().merge(other_reg);
        }
    }
}

/// Why an existing row is not visible to SELECT.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Hidden {
    /// Under the CASCADE policy, a parent this row references was deleted.
    Cascade {
        parent_table: String,
        parent_id: String,
    },
    /// Another row holds the same value for a UNIQUE constraint and won.
    UniqueConflict {
        columns: Vec<String>,
        winner: String,
    },
}

/// A table's state: membership, cells and derived visibility.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableState {
    pub schema: TableSchema,
    pub membership: OrMap,
    pub rows: BTreeMap<String, CrdtRow>,
    /// Derived, see the module docs.
    pub hidden: BTreeMap<String, Hidden>,
}

impl TableState {
    pub fn new(schema: TableSchema) -> Self {
        Self {
            schema,
            membership: OrMap::new(),
            rows: BTreeMap::new(),
            hidden: BTreeMap::new(),
        }
    }

    // ── Operations with an explicit causal context (replication path) ──────

    pub fn apply_insert(
        &mut self,
        row_id: &str,
        hlc: &HlcTimestamp,
        ctx: &VersionVector,
        cells: &[Cell],
    ) {
        self.membership.insert(row_id, hlc);
        self.apply_update(row_id, hlc, ctx, cells);
    }

    pub fn apply_update(
        &mut self,
        row_id: &str,
        hlc: &HlcTimestamp,
        ctx: &VersionVector,
        cells: &[Cell],
    ) {
        let row = self.rows.entry(row_id.to_string()).or_default();
        for (col, val) in cells {
            row.write_cell(col, hlc.clone(), val.clone(), ctx);
        }
    }

    pub fn apply_delete(&mut self, row_id: &str, ctx: &VersionVector, fk_tombstone: bool) {
        self.membership.delete(row_id, ctx, fk_tombstone);
    }

    // ── Local convenience: the writer has seen everything in the row ────────

    /// Causal context of a local writer that has seen every insert and every
    /// cell value of this row.
    pub fn row_context(&self, row_id: &str) -> VersionVector {
        let mut ctx = self
            .membership
            .rows
            .get(row_id)
            .map(|e| e.local_context())
            .unwrap_or_default();
        if let Some(row) = self.rows.get(row_id) {
            for reg in row.cells.values() {
                ctx.merge(&reg.local_context());
            }
        }
        ctx
    }

    pub fn insert_row(&mut self, row_id: &str, hlc: &HlcTimestamp, cells: Vec<Cell>) {
        let ctx = self.row_context(row_id);
        self.apply_insert(row_id, hlc, &ctx, &cells);
    }

    pub fn update_row(&mut self, row_id: &str, hlc: &HlcTimestamp, cells: Vec<Cell>) {
        let ctx = self.row_context(row_id);
        self.apply_update(row_id, hlc, &ctx, &cells);
    }

    pub fn delete_row(&mut self, row_id: &str, _hlc: &HlcTimestamp, fk_tombstone: bool) {
        let ctx = self.row_context(row_id);
        self.apply_delete(row_id, &ctx, fk_tombstone);
    }

    // ── Reads ───────────────────────────────────────────────────────────────

    /// State-based merge of the CRDT parts. Clears `hidden`: re-run the
    /// constraint pass afterwards.
    pub fn merge(&mut self, other: &TableState) {
        self.membership.merge(&other.membership);
        for (row_id, other_row) in &other.rows {
            self.rows
                .entry(row_id.clone())
                .or_default()
                .merge(other_row);
        }
        self.hidden.clear();
    }

    /// Rows that exist (live in the OR-Map), including hidden ones.
    pub fn live_rows(&self) -> Vec<(&str, &CrdtRow)> {
        self.membership
            .live_rows()
            .filter_map(|id| self.rows.get(id).map(|row| (id, row)))
            .collect()
    }

    /// Rows visible to SELECT: live and not hidden. Sorted by row id.
    pub fn visible_rows(&self) -> Vec<(&str, &CrdtRow)> {
        self.live_rows()
            .into_iter()
            .filter(|(id, _)| !self.hidden.contains_key(*id))
            .collect()
    }

    pub fn is_visible(&self, row_id: &str) -> bool {
        self.membership.is_live(row_id) && !self.hidden.contains_key(row_id)
    }

    pub fn exists_for_fk(&self, row_id: &str) -> bool {
        self.membership.exists_for_fk(row_id)
    }
}

/// Every table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct RowStore {
    pub tables: BTreeMap<String, TableState>,
}

impl RowStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// Create a table unless one with that name exists.
    pub fn create_table(&mut self, schema: TableSchema) {
        self.tables
            .entry(schema.name.clone())
            .or_insert_with(|| TableState::new(schema));
    }

    /// Apply one operation. Row operations on a table that does not exist are
    /// ignored (replay applies every CreateTable first).
    pub fn apply_op(&mut self, op: &CrdtOp) {
        match op {
            CrdtOp::CreateTable { schema, .. } => self.create_table(schema.clone()),
            CrdtOp::InsertRow {
                table,
                row_id,
                hlc,
                ctx,
                cells,
            } => {
                if let Some(t) = self.tables.get_mut(table) {
                    t.apply_insert(row_id, hlc, ctx, cells);
                }
            }
            CrdtOp::UpdateCells {
                table,
                row_id,
                hlc,
                ctx,
                cells,
            } => {
                if let Some(t) = self.tables.get_mut(table) {
                    t.apply_update(row_id, hlc, ctx, cells);
                }
            }
            CrdtOp::DeleteRow {
                table,
                row_id,
                ctx,
                fk_tombstone,
                ..
            } => {
                if let Some(t) = self.tables.get_mut(table) {
                    t.apply_delete(row_id, ctx, *fk_tombstone);
                }
            }
        }
    }

    /// State-based merge. Clears derived visibility.
    pub fn merge(&mut self, other: &RowStore) {
        for (name, other_table) in &other.tables {
            self.tables
                .entry(name.clone())
                .or_insert_with(|| TableState::new(other_table.schema.clone()))
                .merge(other_table);
        }
    }

    pub fn get_table(&self, name: &str) -> Option<&TableState> {
        self.tables.get(name)
    }

    pub fn get_table_mut(&mut self, name: &str) -> Option<&mut TableState> {
        self.tables.get_mut(name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crdt::merge::{ColumnDef, ColumnType};

    fn make_schema(name: &str) -> TableSchema {
        TableSchema {
            name: name.to_string(),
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
                ColumnDef {
                    name: "email".into(),
                    col_type: ColumnType::Text,
                    not_null: false,
                    default_value: None,
                    primary_key: false,
                    unique: true,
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
    fn insert_visible() {
        let mut t = TableState::new(make_schema("users"));
        t.insert_row(
            "u1",
            &ts(100, "A"),
            vec![cell("name", "Alice"), cell("email", "alice@x.com")],
        );
        let rows = t.visible_rows();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0, "u1");
    }

    #[test]
    fn delete_tombstone_invisible_but_fk_valid() {
        let mut t = TableState::new(make_schema("users"));
        t.insert_row("u1", &ts(100, "A"), vec![cell("name", "Alice")]);
        t.delete_row("u1", &ts(200, "A"), true);
        assert_eq!(t.visible_rows().len(), 0, "Tombstoned row not in SELECT");
        assert!(t.exists_for_fk("u1"), "Tombstoned row valid for FK");
    }

    #[test]
    fn option_b_update_survives_delete() {
        // Peer A deletes u1, Peer B updates u1's name concurrently
        let mut store_a = TableState::new(make_schema("users"));
        let mut store_b = TableState::new(make_schema("users"));

        // Both start with u1
        store_a.insert_row("u1", &ts(100, "A"), vec![cell("name", "Alice")]);
        store_b.insert_row("u1", &ts(100, "A"), vec![cell("name", "Alice")]);

        // A deletes u1
        store_a.delete_row("u1", &ts(200, "A"), true);

        // B updates u1's name concurrently
        store_b.update_row("u1", &ts(200, "B"), vec![cell("name", "Alice Cooper")]);

        // Merge both directions
        store_a.merge(&store_b);
        store_b.merge(&store_a);

        // After merge: row is tombstoned but update is preserved
        let row_a = store_a.rows.get("u1").unwrap();
        let row_b = store_b.rows.get("u1").unwrap();
        assert_eq!(
            row_a.read_cell("name"),
            Some(b"Alice Cooper".as_ref()),
            "OPTION B: update must survive delete"
        );
        assert_eq!(row_a, row_b, "States must converge");
    }

    #[test]
    fn cell_level_concurrent_update() {
        // Peer A updates name, Peer B updates email on the same row
        let mut a = TableState::new(make_schema("users"));
        let mut b = TableState::new(make_schema("users"));

        a.insert_row(
            "u1",
            &ts(100, "A"),
            vec![cell("name", "Alice"), cell("email", "a@x.com")],
        );
        b.insert_row(
            "u1",
            &ts(100, "A"),
            vec![cell("name", "Alice"), cell("email", "a@x.com")],
        );

        a.update_row("u1", &ts(200, "A"), vec![cell("name", "Alice Cooper")]);
        b.update_row("u1", &ts(200, "B"), vec![cell("email", "alice@ex.org")]);

        a.merge(&b);
        b.merge(&a);

        let row_a = a.rows.get("u1").unwrap();
        let row_b = b.rows.get("u1").unwrap();

        assert_eq!(
            row_a.read_cell("name"),
            Some(b"Alice Cooper".as_ref()),
            "name must be updated"
        );
        assert_eq!(
            row_a.read_cell("email"),
            Some(b"alice@ex.org".as_ref()),
            "email must be updated"
        );
        assert_eq!(row_a, row_b, "Both peers must converge");
    }
}
