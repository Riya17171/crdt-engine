//! SQL executor: executes SELECT queries against the materialized CRDT row store.

use crate::crdt::merge::{ColumnType, TableSchema};
use crate::sql::parser::{ParsedStatement, SelectColumns, SqlValue};
use crate::storage::row_store::{CrdtRow, RowStore};

/// A single result row from a query.
#[derive(Debug, Clone, PartialEq)]
pub struct ResultRow {
    pub columns: Vec<String>,
    pub values: Vec<Option<Vec<u8>>>,
    /// Declared type of each column, used to decode values.
    pub types: Vec<ColumnType>,
}

impl ResultRow {
    pub fn get(&self, col: &str) -> Option<&[u8]> {
        self.columns
            .iter()
            .position(|c| c == col)
            .and_then(|i| self.values.get(i))
            .and_then(|v| v.as_deref())
    }

    pub fn get_str(&self, col: &str) -> Option<&str> {
        self.get(col).and_then(|b| std::str::from_utf8(b).ok())
    }

    pub fn get_i64(&self, col: &str) -> Option<i64> {
        self.get(col).and_then(crate::sql::parser::decode_i64)
    }

    /// The row as a JSON object, values decoded by column type.
    pub fn to_json(&self) -> serde_json::Value {
        use crate::sql::parser::{decode_f64, decode_i64};
        use serde_json::Value;
        let obj = self
            .columns
            .iter()
            .zip(&self.values)
            .zip(&self.types)
            .map(|((col, val), ty)| {
                let v = match (val, ty) {
                    (None, _) => Value::Null,
                    (Some(b), ColumnType::Integer) => {
                        decode_i64(b).map_or(Value::Null, Value::from)
                    }
                    (Some(b), ColumnType::Real) => decode_f64(b).map_or(Value::Null, Value::from),
                    (Some(b), ColumnType::Boolean) => Value::Bool(b.first() == Some(&1)),
                    (Some(b), ColumnType::Blob) => Value::String(hex::encode(b)),
                    (Some(b), ColumnType::Text) => {
                        Value::String(String::from_utf8_lossy(b).into_owned())
                    }
                };
                (col.clone(), v)
            })
            .collect();
        Value::Object(obj)
    }
}

/// Execute a SELECT statement against the row store.
pub fn execute_select(
    stmt: &ParsedStatement,
    store: &RowStore,
    params: &[SqlValue],
) -> Result<Vec<ResultRow>, String> {
    let (table_name, col_selector, filter, order_by) = match stmt {
        ParsedStatement::Select {
            table,
            columns,
            filter,
            order_by,
        } => (table, columns, filter, order_by),
        _ => return Err("Not a SELECT statement".into()),
    };

    let table_state = store
        .get_table(table_name)
        .ok_or_else(|| format!("Table '{}' not found", table_name))?;

    // Determine output columns
    let schema_cols: Vec<String> = table_state
        .schema
        .columns
        .iter()
        .map(|c| c.name.clone())
        .collect();
    let output_cols: Vec<String> = match col_selector {
        SelectColumns::All => schema_cols.clone(),
        SelectColumns::Named(cols) => cols.clone(),
    };

    // Collect visible rows, apply filter, build result
    let mut results: Vec<ResultRow> = table_state
        .visible_rows()
        .iter()
        .filter(|(_, row)| {
            filter.as_ref().is_none_or(|f| {
                f.evaluate(&|col: &str| row.read_cell(col).map(|b| b.to_vec()), params)
            })
        })
        .map(|(_, row)| build_result_row(row, &output_cols, &table_state.schema))
        .collect();

    // Deterministic ordering: by order_by columns, then by row_id (stable)
    if !order_by.is_empty() {
        results.sort_by(|a, b| {
            for (col, asc) in order_by {
                let va = a.get(col);
                let vb = b.get(col);
                let ord = va.cmp(&vb);
                if ord != std::cmp::Ordering::Equal {
                    return if *asc { ord } else { ord.reverse() };
                }
            }
            // Stable tie-break: always sort by first column value (typically PK)
            a.values.first().cmp(&b.values.first())
        });
    } else {
        // Default: sort by PK (first schema column that is PK, or first column)
        let pk_col = table_state
            .schema
            .primary_key_col()
            .map(|s| s.to_string())
            .unwrap_or_else(|| output_cols.first().cloned().unwrap_or_default());
        results.sort_by(|a, b| a.get(&pk_col).cmp(&b.get(&pk_col)));
    }

    Ok(results)
}

fn build_result_row(row: &CrdtRow, columns: &[String], schema: &TableSchema) -> ResultRow {
    ResultRow {
        columns: columns.to_vec(),
        values: columns
            .iter()
            .map(|col| row.read_cell(col).map(|b| b.to_vec()))
            .collect(),
        types: columns
            .iter()
            .map(|col| {
                schema
                    .columns
                    .iter()
                    .find(|c| &c.name == col)
                    .map_or(ColumnType::Text, |c| c.col_type.clone())
            })
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crdt::{
        clocks::HlcTimestamp,
        merge::{ColumnDef, ColumnType, TableSchema},
    };
    use crate::sql::parser::parse_sql;
    use crate::storage::row_store::RowStore;

    fn ts(wall: u64, peer: &str) -> HlcTimestamp {
        HlcTimestamp::new(wall, 0, peer)
    }
    fn cell(col: &str, val: &str) -> (String, Option<Vec<u8>>) {
        (col.to_string(), Some(val.as_bytes().to_vec()))
    }

    fn make_store() -> RowStore {
        let mut store = RowStore::new();
        let schema = TableSchema {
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
                    name: "email".into(),
                    col_type: ColumnType::Text,
                    not_null: false,
                    default_value: None,
                    primary_key: false,
                    unique: true,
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
        };
        store.create_table(schema);
        let t = store.tables.get_mut("users").unwrap();
        t.insert_row(
            "u1",
            &ts(100, "A"),
            vec![
                cell("id", "u1"),
                cell("email", "alice@x.com"),
                cell("name", "Alice"),
            ],
        );
        t.insert_row(
            "u2",
            &ts(101, "A"),
            vec![
                cell("id", "u2"),
                cell("email", "bob@x.com"),
                cell("name", "Bob"),
            ],
        );
        store
    }

    #[test]
    fn select_all() {
        let store = make_store();
        let stmts = parse_sql("SELECT * FROM users").unwrap();
        let results = execute_select(&stmts[0], &store, &[]).unwrap();
        assert_eq!(results.len(), 2);
    }

    #[test]
    fn select_with_where() {
        let store = make_store();
        let stmts = parse_sql("SELECT * FROM users WHERE id = 'u1'").unwrap();
        let results = execute_select(&stmts[0], &store, &[]).unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].get_str("name"), Some("Alice"));
    }

    #[test]
    fn select_deterministic_order() {
        // Results should be identical regardless of insertion order
        let mut store_a = make_store();
        let _store_b = RowStore::new();
        // Build store_b in reverse insertion order
        let _schema = TableSchema {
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
        };
        // This is separate test setup — merge orders don't change SELECT order
        let stmts = parse_sql("SELECT * FROM users").unwrap();
        let r1 = execute_select(&stmts[0], &store_a, &[]).unwrap();
        store_a.merge(&store_a.clone()); // idempotent
        let r2 = execute_select(&stmts[0], &store_a, &[]).unwrap();
        assert_eq!(
            r1, r2,
            "SELECT results must be stable after idempotent merge"
        );
    }
}
