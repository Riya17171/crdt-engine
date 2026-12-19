//! Operation format and table schema types.

use crate::crdt::{
    clocks::{HlcTimestamp, VersionVector},
    mv_register::MvRegister,
    orset::OrMap,
};
use serde::{Deserialize, Serialize};

/// A state-based CRDT: `merge_from` must be commutative, associative and
/// idempotent.
pub trait CrdtMerge: Clone {
    fn merge_from(&mut self, other: &Self);

    fn merged(&self, other: &Self) -> Self {
        let mut result = self.clone();
        result.merge_from(other);
        result
    }
}

impl CrdtMerge for MvRegister {
    fn merge_from(&mut self, other: &Self) {
        self.merge(other);
    }
}

impl CrdtMerge for OrMap {
    fn merge_from(&mut self, other: &Self) {
        self.merge(other);
    }
}

/// One cell value in an insert or update: `(column, value)`, `None` is SQL NULL.
pub type Cell = (String, Option<Vec<u8>>);

/// An operation as stored in the op-log and sent between peers.
///
/// Every operation has a unique HLC timestamp, which is its identity.
/// Row operations also carry `ctx`, the writer's version vector when it
/// created the operation: it says which earlier operations the writer had
/// seen, and so exactly which values an update overwrites and which inserts a
/// delete removes. Anything outside `ctx` was concurrent and survives.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum CrdtOp {
    /// Insert a row (or re-insert a deleted one).
    InsertRow {
        table: String,
        row_id: String,
        hlc: HlcTimestamp,
        ctx: VersionVector,
        cells: Vec<Cell>,
    },
    /// Update one or more cells of a row.
    UpdateCells {
        table: String,
        row_id: String,
        hlc: HlcTimestamp,
        ctx: VersionVector,
        cells: Vec<Cell>,
    },
    /// Delete a row. Removes only the inserts covered by `ctx`, so an insert
    /// the deleter had not seen survives (add-wins).
    DeleteRow {
        table: String,
        row_id: String,
        hlc: HlcTimestamp,
        ctx: VersionVector,
        /// Keep the row as a tombstone that foreign keys may still reference.
        fk_tombstone: bool,
    },
    /// Create a table. If peers create the same table name with different
    /// schemas, the one with the smallest HLC wins.
    CreateTable {
        table: String,
        schema: TableSchema,
        hlc: HlcTimestamp,
    },
}

impl CrdtOp {
    /// The operation's timestamp, which is also its unique id.
    pub fn hlc(&self) -> &HlcTimestamp {
        match self {
            CrdtOp::InsertRow { hlc, .. }
            | CrdtOp::UpdateCells { hlc, .. }
            | CrdtOp::DeleteRow { hlc, .. }
            | CrdtOp::CreateTable { hlc, .. } => hlc,
        }
    }

    pub fn table(&self) -> &str {
        match self {
            CrdtOp::InsertRow { table, .. }
            | CrdtOp::UpdateCells { table, .. }
            | CrdtOp::DeleteRow { table, .. }
            | CrdtOp::CreateTable { table, .. } => table,
        }
    }

    /// Set the causal context of a row operation (no-op for CreateTable).
    pub fn set_ctx(&mut self, new_ctx: VersionVector) {
        match self {
            CrdtOp::InsertRow { ctx, .. }
            | CrdtOp::UpdateCells { ctx, .. }
            | CrdtOp::DeleteRow { ctx, .. } => *ctx = new_ctx,
            CrdtOp::CreateTable { .. } => {}
        }
    }

    pub fn row_id(&self) -> Option<&str> {
        match self {
            CrdtOp::InsertRow { row_id, .. }
            | CrdtOp::UpdateCells { row_id, .. }
            | CrdtOp::DeleteRow { row_id, .. } => Some(row_id),
            CrdtOp::CreateTable { .. } => None,
        }
    }
}

/// Column data type for schema.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ColumnType {
    Text,
    Integer,
    Real,
    Blob,
    Boolean,
}

/// Column definition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnDef {
    pub name: String,
    pub col_type: ColumnType,
    pub not_null: bool,
    pub default_value: Option<Vec<u8>>,
    pub primary_key: bool,
    pub unique: bool,
}

/// Foreign key reference.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForeignKeyDef {
    pub column: String,
    pub ref_table: String,
    pub ref_column: String,
}

/// Index definition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexDef {
    pub name: String,
    pub columns: Vec<String>,
}

/// Table schema definition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableSchema {
    pub name: String,
    pub columns: Vec<ColumnDef>,
    pub foreign_keys: Vec<ForeignKeyDef>,
    pub indexes: Vec<IndexDef>,
    /// Table-level composite UNIQUE constraints, e.g. UNIQUE(user_id, team_id)
    /// Each entry is an ordered list of column names forming a composite key.
    #[serde(default)]
    pub composite_unique_constraints: Vec<Vec<String>>,
}

impl TableSchema {
    pub fn primary_key_col(&self) -> Option<&str> {
        self.columns
            .iter()
            .find(|c| c.primary_key)
            .map(|c| c.name.as_str())
    }

    pub fn unique_columns(&self) -> Vec<&str> {
        self.columns
            .iter()
            .filter(|c| c.unique && !c.primary_key)
            .map(|c| c.name.as_str())
            .collect()
    }

    pub fn column_index(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|c| c.name == name)
    }

    /// Every UNIQUE constraint as a list of columns: single-column UNIQUE
    /// columns in schema order, then composite constraints.
    pub fn unique_constraints(&self) -> Vec<Vec<String>> {
        self.unique_columns()
            .into_iter()
            .map(|c| vec![c.to_string()])
            .chain(self.composite_unique_constraints.iter().cloned())
            .collect()
    }
}
