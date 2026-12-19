//! SQL planner: turns parsed statements into CRDT operations.
//!
//! Constraints are checked here against the local state, like any SQL
//! database would: a local write that breaks UNIQUE, NOT NULL, the primary
//! key or a foreign key is rejected. Conflicts can therefore only come from
//! concurrent writes on different peers, and those are resolved on the
//! converged state by `crate::constraints::derived`.
//!
//! Operations come back with an empty causal context; the engine fills it in
//! (`CrdtOp::set_ctx`) right before applying each one.

use crate::constraints::fk_resolution::{FkPolicy, FkResolver};
use crate::crdt::{
    clocks::{HlcClock, VersionVector},
    merge::{Cell, CrdtOp, TableSchema},
};
use crate::sql::parser::{ParsedStatement, SqlExpr, SqlValue};
use crate::storage::row_store::{RowStore, TableState};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use thiserror::Error;

/// Column name to value, for one row.
type RowValues = BTreeMap<String, Option<Vec<u8>>>;

#[derive(Debug, Error)]
pub enum PlanError {
    #[error("table '{0}' not found")]
    TableNotFound(String),
    #[error("table '{0}' already exists")]
    TableExists(String),
    #[error("column '{0}' not found in table '{1}'")]
    ColumnNotFound(String, String),
    #[error("FK violation: {0}")]
    FkViolation(String),
    #[error("no primary key column defined for table '{0}'")]
    NoPrimaryKey(String),
    #[error("NOT NULL constraint failed: {0}")]
    NullConstraint(String),
    #[error("UNIQUE constraint failed: {0}")]
    UniqueViolation(String),
    #[error("cannot update primary key column '{0}'")]
    PrimaryKeyUpdate(String),
    #[error("{0}")]
    Invalid(String),
}

pub struct Planner {
    pub clock: Arc<HlcClock>,
    pub fk_resolver: FkResolver,
}

impl Planner {
    pub fn new(clock: Arc<HlcClock>, fk_policy: FkPolicy) -> Self {
        Self {
            clock,
            fk_resolver: FkResolver::new(fk_policy),
        }
    }

    pub fn plan(
        &self,
        stmt: ParsedStatement,
        store: &RowStore,
        params: &[SqlValue],
    ) -> Result<Vec<CrdtOp>, PlanError> {
        match stmt {
            ParsedStatement::CreateTable { schema } => {
                if store.get_table(&schema.name).is_some() {
                    return Err(PlanError::TableExists(schema.name));
                }
                // Foreign keys are checked against the parent's primary key.
                for fk in &schema.foreign_keys {
                    let parent = if fk.ref_table == schema.name {
                        &schema
                    } else {
                        &table(store, &fk.ref_table)?.schema
                    };
                    if parent.primary_key_col() != Some(fk.ref_column.as_str()) {
                        return Err(PlanError::Invalid(format!(
                            "foreign key {}.{} must reference the primary key of '{}'",
                            schema.name, fk.column, fk.ref_table
                        )));
                    }
                }
                Ok(vec![CrdtOp::CreateTable {
                    table: schema.name.clone(),
                    schema,
                    hlc: self.clock.tick(),
                }])
            }
            // Indexes are derived from row state and are not replicated.
            ParsedStatement::CreateIndex { .. } => Ok(vec![]),
            ParsedStatement::Insert {
                table,
                columns,
                values,
            } => self.plan_insert(&table, columns, values, store, params),
            ParsedStatement::Update {
                table,
                assignments,
                filter,
            } => self.plan_update(&table, assignments, filter, store, params),
            ParsedStatement::Delete { table, filter } => {
                self.plan_delete(&table, filter, store, params)
            }
            ParsedStatement::Select { .. } => Ok(vec![]),
        }
    }

    fn plan_insert(
        &self,
        table_name: &str,
        columns: Vec<String>,
        values: Vec<Vec<SqlValue>>,
        store: &RowStore,
        params: &[SqlValue],
    ) -> Result<Vec<CrdtOp>, PlanError> {
        let table = table(store, table_name)?;
        let schema = &table.schema;
        let pk_col = schema
            .primary_key_col()
            .ok_or_else(|| PlanError::NoPrimaryKey(table_name.to_string()))?;

        let mut new_rows: Vec<(String, RowValues)> = Vec::new();
        for row_vals in values {
            let names: Vec<String> = if columns.is_empty() {
                schema.columns.iter().map(|c| c.name.clone()).collect()
            } else {
                columns.clone()
            };
            if row_vals.len() != names.len() {
                return Err(PlanError::Invalid(format!(
                    "{} values for {} columns",
                    row_vals.len(),
                    names.len()
                )));
            }

            let mut cells: RowValues = BTreeMap::new();
            for (name, val) in names.iter().zip(&row_vals) {
                check_column(schema, name)?;
                cells.insert(name.clone(), val.to_bytes_with_params(params));
            }
            for col in &schema.columns {
                if !cells.contains_key(&col.name) {
                    cells.insert(col.name.clone(), col.default_value.clone());
                }
                if (col.not_null || col.primary_key) && cells[&col.name].is_none() {
                    return Err(PlanError::NullConstraint(format!(
                        "{}.{}",
                        table_name, col.name
                    )));
                }
            }

            let pk =
                String::from_utf8_lossy(cells[pk_col].as_deref().unwrap_or_default()).into_owned();
            if table.membership.is_live(&pk) || new_rows.iter().any(|(id, _)| *id == pk) {
                return Err(PlanError::UniqueViolation(format!(
                    "{}.{}",
                    table_name, pk_col
                )));
            }
            self.check_foreign_keys(store, schema, &cells)?;
            new_rows.push((pk, cells));
        }

        check_unique(table, &new_rows)?;

        Ok(new_rows
            .into_iter()
            .map(|(row_id, cells)| CrdtOp::InsertRow {
                table: table_name.to_string(),
                row_id,
                hlc: self.clock.tick(),
                ctx: VersionVector::new(),
                cells: cells.into_iter().collect(),
            })
            .collect())
    }

    fn plan_update(
        &self,
        table_name: &str,
        assignments: Vec<(String, SqlValue)>,
        filter: Option<SqlExpr>,
        store: &RowStore,
        params: &[SqlValue],
    ) -> Result<Vec<CrdtOp>, PlanError> {
        let table = table(store, table_name)?;
        let schema = &table.schema;

        let mut cells: Vec<Cell> = Vec::new();
        for (col, val) in &assignments {
            let def = check_column(schema, col)?;
            if def.primary_key {
                return Err(PlanError::PrimaryKeyUpdate(col.clone()));
            }
            let bytes = val.to_bytes_with_params(params);
            if def.not_null && bytes.is_none() {
                return Err(PlanError::NullConstraint(format!("{}.{}", table_name, col)));
            }
            cells.push((col.clone(), bytes));
        }
        let assigned: RowValues = cells.iter().cloned().collect();
        self.check_foreign_keys(store, schema, &assigned)?;

        let matching = matching_rows(table, filter.as_ref(), params);
        let updated_rows: Vec<(String, RowValues)> = matching
            .iter()
            .map(|id| {
                let mut row = current_values(table, id);
                row.extend(assigned.clone());
                (id.clone(), row)
            })
            .collect();
        check_unique(table, &updated_rows)?;

        Ok(matching
            .into_iter()
            .map(|row_id| CrdtOp::UpdateCells {
                table: table_name.to_string(),
                row_id,
                hlc: self.clock.tick(),
                ctx: VersionVector::new(),
                cells: cells.clone(),
            })
            .collect())
    }

    fn plan_delete(
        &self,
        table_name: &str,
        filter: Option<SqlExpr>,
        store: &RowStore,
        params: &[SqlValue],
    ) -> Result<Vec<CrdtOp>, PlanError> {
        let table = table(store, table_name)?;
        let fk_tombstone = self.fk_resolver.policy == FkPolicy::Tombstone;
        Ok(matching_rows(table, filter.as_ref(), params)
            .into_iter()
            .map(|row_id| CrdtOp::DeleteRow {
                table: table_name.to_string(),
                row_id,
                hlc: self.clock.tick(),
                ctx: VersionVector::new(),
                fk_tombstone,
            })
            .collect())
    }

    fn check_foreign_keys(
        &self,
        store: &RowStore,
        schema: &TableSchema,
        cells: &RowValues,
    ) -> Result<(), PlanError> {
        for fk in &schema.foreign_keys {
            if let Some(Some(value)) = cells.get(&fk.column) {
                self.fk_resolver
                    .validate_insert(store, &String::from_utf8_lossy(value), &fk.ref_table)
                    .map_err(PlanError::FkViolation)?;
            }
        }
        Ok(())
    }
}

fn table<'a>(store: &'a RowStore, name: &str) -> Result<&'a TableState, PlanError> {
    store
        .get_table(name)
        .ok_or_else(|| PlanError::TableNotFound(name.to_string()))
}

fn check_column<'a>(
    schema: &'a TableSchema,
    name: &str,
) -> Result<&'a crate::crdt::merge::ColumnDef, PlanError> {
    schema
        .columns
        .iter()
        .find(|c| c.name == name)
        .ok_or_else(|| PlanError::ColumnNotFound(name.to_string(), schema.name.clone()))
}

/// Visible rows matching the WHERE clause, sorted by row id.
fn matching_rows(table: &TableState, filter: Option<&SqlExpr>, params: &[SqlValue]) -> Vec<String> {
    table
        .visible_rows()
        .into_iter()
        .filter(|(_, row)| {
            filter.is_none_or(|f| {
                f.evaluate(&|col: &str| row.read_cell(col).map(|b| b.to_vec()), params)
            })
        })
        .map(|(id, _)| id.to_string())
        .collect()
}

fn current_values(table: &TableState, row_id: &str) -> RowValues {
    let row = table.rows.get(row_id);
    table
        .schema
        .columns
        .iter()
        .map(|c| {
            (
                c.name.clone(),
                row.and_then(|r| r.read_cell(&c.name)).map(|b| b.to_vec()),
            )
        })
        .collect()
}

/// Would the table still satisfy every UNIQUE constraint if `changed` rows
/// took these values (the rest keeping theirs)?
fn check_unique(table: &TableState, changed: &[(String, RowValues)]) -> Result<(), PlanError> {
    let constraints = table.schema.unique_constraints();
    if constraints.is_empty() {
        return Ok(());
    }
    let changed_ids: BTreeSet<&str> = changed.iter().map(|(id, _)| id.as_str()).collect();
    let mut rows: Vec<RowValues> = table
        .visible_rows()
        .into_iter()
        .filter(|(id, _)| !changed_ids.contains(id))
        .map(|(id, _)| current_values(table, id))
        .collect();
    rows.extend(changed.iter().map(|(_, v)| v.clone()));

    for cols in constraints {
        let mut seen: BTreeSet<Vec<&[u8]>> = BTreeSet::new();
        for row in &rows {
            let key: Option<Vec<&[u8]>> = cols
                .iter()
                .map(|c| row.get(c).and_then(|v| v.as_deref()))
                .collect();
            if let Some(key) = key {
                if !seen.insert(key) {
                    return Err(PlanError::UniqueViolation(format!(
                        "{}.{}",
                        table.schema.name,
                        cols.join(",")
                    )));
                }
            }
        }
    }
    Ok(())
}
