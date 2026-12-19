//! SQL parser integration using the `sqlparser` crate (v0.44).

use crate::crdt::merge::{ColumnDef, ColumnType, ForeignKeyDef, TableSchema};
use sqlparser::ast::*;
use sqlparser::dialect::GenericDialect;
use sqlparser::parser::Parser;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum ParseError {
    #[error("SQL parse error: {0}")]
    SqlParser(#[from] sqlparser::parser::ParserError),
    #[error("Unsupported statement: {0}")]
    Unsupported(String),
    #[error("Invalid SQL: {0}")]
    Invalid(String),
}

#[derive(Debug, Clone)]
pub enum ParsedStatement {
    CreateTable {
        schema: TableSchema,
    },
    CreateIndex {
        index_name: String,
        table_name: String,
        columns: Vec<String>,
    },
    Insert {
        table: String,
        columns: Vec<String>,
        values: Vec<Vec<SqlValue>>,
    },
    Update {
        table: String,
        assignments: Vec<(String, SqlValue)>,
        filter: Option<SqlExpr>,
    },
    Delete {
        table: String,
        filter: Option<SqlExpr>,
    },
    Select {
        table: String,
        columns: SelectColumns,
        filter: Option<SqlExpr>,
        order_by: Vec<(String, bool)>,
    },
}

#[derive(Debug, Clone)]
pub enum SelectColumns {
    All,
    Named(Vec<String>),
}

#[derive(Debug, Clone, PartialEq)]
pub enum SqlValue {
    Text(String),
    Integer(i64),
    Float(f64),
    Boolean(bool),
    Null,
    Placeholder(usize),
}

impl SqlValue {
    pub fn to_bytes(&self) -> Option<Vec<u8>> {
        match self {
            SqlValue::Null => None,
            SqlValue::Text(s) => Some(s.as_bytes().to_vec()),
            SqlValue::Integer(i) => Some(encode_i64(*i).to_vec()),
            SqlValue::Float(f) => Some(encode_f64(*f).to_vec()),
            SqlValue::Boolean(b) => Some(vec![if *b { 1 } else { 0 }]),
            SqlValue::Placeholder(_) => None,
        }
    }

    pub fn to_bytes_with_params(&self, params: &[SqlValue]) -> Option<Vec<u8>> {
        if let SqlValue::Placeholder(i) = self {
            params.get(*i).and_then(|v| v.to_bytes())
        } else {
            self.to_bytes()
        }
    }
}

/// Order-preserving encoding of an integer: big-endian with the sign bit
/// flipped, so comparing the bytes compares the numbers (negatives included).
/// `<`, `>` and ORDER BY all compare raw bytes.
pub fn encode_i64(i: i64) -> [u8; 8] {
    ((i as u64) ^ (1 << 63)).to_be_bytes()
}

pub fn decode_i64(bytes: &[u8]) -> Option<i64> {
    let arr: [u8; 8] = bytes.try_into().ok()?;
    Some((u64::from_be_bytes(arr) ^ (1 << 63)) as i64)
}

/// Order-preserving encoding of a float (NaN is canonicalized first).
pub fn encode_f64(f: f64) -> [u8; 8] {
    let bits = if f.is_nan() {
        f64::NAN.to_bits()
    } else {
        f.to_bits()
    };
    let ordered = if bits >> 63 == 1 {
        !bits
    } else {
        bits ^ (1 << 63)
    };
    ordered.to_be_bytes()
}

pub fn decode_f64(bytes: &[u8]) -> Option<f64> {
    let ordered = u64::from_be_bytes(bytes.try_into().ok()?);
    let bits = if ordered >> 63 == 1 {
        ordered ^ (1 << 63)
    } else {
        !ordered
    };
    Some(f64::from_bits(bits))
}

#[derive(Debug, Clone)]
pub enum SqlExpr {
    Eq { column: String, value: SqlValue },
    Neq { column: String, value: SqlValue },
    Lt { column: String, value: SqlValue },
    Gt { column: String, value: SqlValue },
    LtEq { column: String, value: SqlValue },
    GtEq { column: String, value: SqlValue },
    And(Box<SqlExpr>, Box<SqlExpr>),
    Or(Box<SqlExpr>, Box<SqlExpr>),
    IsNull { column: String },
    IsNotNull { column: String },
}

impl SqlExpr {
    /// Evaluate against a row. `?` placeholders take their value from `params`.
    /// Comparisons with NULL are false, as in SQL.
    pub fn evaluate<F>(&self, read_cell: &F, params: &[SqlValue]) -> bool
    where
        F: Fn(&str) -> Option<Vec<u8>>,
    {
        use std::cmp::Ordering::*;
        let compare =
            |column: &str, value: &SqlValue, ok: &dyn Fn(std::cmp::Ordering) -> bool| match (
                read_cell(column),
                value.to_bytes_with_params(params),
            ) {
                (Some(cell), Some(v)) => ok(cell.as_slice().cmp(v.as_slice())),
                _ => false,
            };
        match self {
            SqlExpr::Eq { column, value } => compare(column, value, &|o| o == Equal),
            SqlExpr::Neq { column, value } => compare(column, value, &|o| o != Equal),
            SqlExpr::Lt { column, value } => compare(column, value, &|o| o == Less),
            SqlExpr::Gt { column, value } => compare(column, value, &|o| o == Greater),
            SqlExpr::LtEq { column, value } => compare(column, value, &|o| o != Greater),
            SqlExpr::GtEq { column, value } => compare(column, value, &|o| o != Less),
            SqlExpr::IsNull { column } => read_cell(column).is_none(),
            SqlExpr::IsNotNull { column } => read_cell(column).is_some(),
            SqlExpr::And(l, r) => l.evaluate(read_cell, params) && r.evaluate(read_cell, params),
            SqlExpr::Or(l, r) => l.evaluate(read_cell, params) || r.evaluate(read_cell, params),
        }
    }
}

thread_local! {
    /// Index of the next bare `?` placeholder in the statement being converted.
    static NEXT_PLACEHOLDER: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub fn parse_sql(sql: &str) -> Result<Vec<ParsedStatement>, ParseError> {
    let dialect = GenericDialect {};
    let stmts = Parser::parse_sql(&dialect, sql)?;
    stmts
        .into_iter()
        .map(|stmt| {
            NEXT_PLACEHOLDER.with(|next| next.set(0));
            convert_statement(stmt)
        })
        .collect()
}

fn convert_statement(stmt: Statement) -> Result<ParsedStatement, ParseError> {
    match stmt {
        // sqlparser 0.44: CreateTable is a struct-style variant
        Statement::CreateTable {
            name,
            columns,
            constraints,
            ..
        } => {
            let table_name = name.to_string();
            let mut col_defs = Vec::new();
            let mut foreign_keys = Vec::new();

            for col_def in &columns {
                let col_name = col_def.name.value.clone();
                let col_type = map_data_type(&col_def.data_type);
                let mut not_null = false;
                let mut primary_key = false;
                let mut unique = false;
                let mut default_value: Option<Vec<u8>> = None;

                for opt in &col_def.options {
                    match &opt.option {
                        ColumnOption::NotNull => not_null = true,
                        ColumnOption::Unique { is_primary, .. } => {
                            if *is_primary {
                                primary_key = true;
                                not_null = true;
                            } else {
                                unique = true;
                            }
                        }
                        ColumnOption::Default(expr) => {
                            default_value = convert_expr(expr)?.to_bytes();
                        }
                        ColumnOption::ForeignKey {
                            foreign_table,
                            referred_columns,
                            ..
                        } => {
                            let ref_col = referred_columns
                                .first()
                                .map(|c| c.value.clone())
                                .unwrap_or_else(|| "id".to_string());
                            foreign_keys.push(ForeignKeyDef {
                                column: col_name.clone(),
                                ref_table: foreign_table.to_string(),
                                ref_column: ref_col,
                            });
                        }
                        _ => {}
                    }
                }
                col_defs.push(ColumnDef {
                    name: col_name,
                    col_type,
                    not_null,
                    default_value,
                    primary_key,
                    unique,
                });
            }

            // Table-level FK and UNIQUE constraints
            let mut composite_unique_constraints: Vec<Vec<String>> = Vec::new();
            for constraint in &constraints {
                match constraint {
                    TableConstraint::ForeignKey {
                        columns: fk_cols,
                        foreign_table,
                        referred_columns,
                        ..
                    } => {
                        let col = fk_cols.first().map(|c| c.value.clone()).unwrap_or_default();
                        let ref_col = referred_columns
                            .first()
                            .map(|c| c.value.clone())
                            .unwrap_or_else(|| "id".into());
                        foreign_keys.push(ForeignKeyDef {
                            column: col,
                            ref_table: foreign_table.to_string(),
                            ref_column: ref_col,
                        });
                    }
                    TableConstraint::Unique { columns, .. } => {
                        let cols: Vec<String> = columns.iter().map(|c| c.value.clone()).collect();
                        if cols.len() == 1 {
                            // Single-column table-level UNIQUE — mark the column def as unique
                            if let Some(col_def) = col_defs.iter_mut().find(|c| c.name == cols[0]) {
                                col_def.unique = true;
                            }
                        } else if cols.len() > 1 {
                            // Composite UNIQUE constraint
                            composite_unique_constraints.push(cols);
                        }
                    }
                    _ => {}
                }
            }

            Ok(ParsedStatement::CreateTable {
                schema: TableSchema {
                    name: table_name,
                    columns: col_defs,
                    foreign_keys,
                    indexes: vec![],
                    composite_unique_constraints,
                },
            })
        }

        // sqlparser 0.44: CreateIndex is a struct-style variant
        Statement::CreateIndex {
            name,
            table_name,
            columns,
            ..
        } => {
            let index_name = name.map(|n| n.to_string()).unwrap_or_default();
            let tname = table_name.to_string();
            let cols = columns
                .iter()
                .map(|c| match &c.expr {
                    Expr::Identifier(ident) => ident.value.clone(),
                    other => format!("{}", other),
                })
                .collect();
            Ok(ParsedStatement::CreateIndex {
                index_name,
                table_name: tname,
                columns: cols,
            })
        }

        // sqlparser 0.44: Insert is a struct-style variant
        Statement::Insert {
            table_name,
            columns,
            source,
            ..
        } => {
            let table = table_name.to_string();
            let cols = columns.iter().map(|c| c.value.clone()).collect();
            let mut value_rows = Vec::new();
            if let Some(source) = source {
                if let SetExpr::Values(vals) = *source.body {
                    for row in vals.rows {
                        let converted: Vec<SqlValue> =
                            row.iter().map(convert_expr).collect::<Result<_, _>>()?;
                        value_rows.push(converted);
                    }
                }
            }
            Ok(ParsedStatement::Insert {
                table,
                columns: cols,
                values: value_rows,
            })
        }

        Statement::Update {
            table,
            assignments,
            selection,
            ..
        } => {
            let table_name = match table.relation {
                TableFactor::Table { name, .. } => name.to_string(),
                other => {
                    return Err(ParseError::Unsupported(format!(
                        "table factor: {:?}",
                        other
                    )))
                }
            };
            // sqlparser 0.44: Assignment has `id: Vec<Ident>` and `value: Expr`
            let assigns: Vec<(String, SqlValue)> = assignments
                .iter()
                .map(|a| {
                    let col =
                        a.id.iter()
                            .map(|i| i.value.clone())
                            .collect::<Vec<_>>()
                            .join(".");
                    Ok((col, convert_expr(&a.value)?))
                })
                .collect::<Result<_, ParseError>>()?;
            let filter = selection
                .map(|e| convert_expr_to_sql_expr(&e))
                .transpose()?;
            Ok(ParsedStatement::Update {
                table: table_name,
                assignments: assigns,
                filter,
            })
        }

        // sqlparser 0.44: Delete is a struct-style variant
        Statement::Delete {
            from, selection, ..
        } => {
            // In sqlparser 0.44, `from` is a `FromTable` enum
            let tables_ref: &[TableWithJoins] = match &from {
                FromTable::WithFromKeyword(v) | FromTable::WithoutKeyword(v) => v,
            };
            let table = tables_ref
                .first()
                .and_then(|f| {
                    if let TableFactor::Table { name, .. } = &f.relation {
                        Some(name.to_string())
                    } else {
                        None
                    }
                })
                .ok_or_else(|| ParseError::Invalid("DELETE missing table".into()))?;
            let filter = selection
                .map(|e| convert_expr_to_sql_expr(&e))
                .transpose()?;
            Ok(ParsedStatement::Delete { table, filter })
        }

        Statement::Query(query) => {
            if let SetExpr::Select(select) = *query.body {
                let table = select
                    .from
                    .first()
                    .and_then(|f| {
                        if let TableFactor::Table { name, .. } = &f.relation {
                            Some(name.to_string())
                        } else {
                            None
                        }
                    })
                    .ok_or_else(|| ParseError::Invalid("SELECT missing FROM".into()))?;

                let columns = if select
                    .projection
                    .iter()
                    .any(|p| matches!(p, SelectItem::Wildcard(_)))
                {
                    SelectColumns::All
                } else {
                    let cols = select
                        .projection
                        .iter()
                        .map(|p| match p {
                            SelectItem::UnnamedExpr(Expr::Identifier(id)) => id.value.clone(),
                            SelectItem::ExprWithAlias {
                                expr: Expr::Identifier(id),
                                ..
                            } => id.value.clone(),
                            other => format!("{}", other),
                        })
                        .collect();
                    SelectColumns::Named(cols)
                };

                let filter = select
                    .selection
                    .map(|e| convert_expr_to_sql_expr(&e))
                    .transpose()?;
                let order_by = query
                    .order_by
                    .iter()
                    .filter_map(|o| {
                        if let Expr::Identifier(id) = &o.expr {
                            Some((id.value.clone(), o.asc.unwrap_or(true)))
                        } else {
                            None
                        }
                    })
                    .collect();

                Ok(ParsedStatement::Select {
                    table,
                    columns,
                    filter,
                    order_by,
                })
            } else {
                Err(ParseError::Unsupported("Non-SELECT query".into()))
            }
        }

        other => Err(ParseError::Unsupported(format!("{}", other))),
    }
}

fn map_data_type(dt: &DataType) -> ColumnType {
    match dt {
        DataType::Text | DataType::Varchar(_) | DataType::Char(_) | DataType::CharVarying(_) => {
            ColumnType::Text
        }
        DataType::Int(_) | DataType::Integer(_) | DataType::BigInt(_) | DataType::SmallInt(_) => {
            ColumnType::Integer
        }
        DataType::Float(_) | DataType::Double | DataType::Real => ColumnType::Real,
        DataType::Boolean => ColumnType::Boolean,
        DataType::Blob(_) | DataType::Bytea => ColumnType::Blob,
        _ => ColumnType::Text,
    }
}

fn convert_value(val: &Value) -> SqlValue {
    match val {
        Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) => SqlValue::Text(s.clone()),
        Value::Number(n, _) => {
            if let Ok(i) = n.parse::<i64>() {
                SqlValue::Integer(i)
            } else if let Ok(f) = n.parse::<f64>() {
                SqlValue::Float(f)
            } else {
                SqlValue::Text(n.clone())
            }
        }
        Value::Boolean(b) => SqlValue::Boolean(*b),
        Value::Null => SqlValue::Null,
        Value::Placeholder(p) => {
            // `?1` / `$1` are explicit; a bare `?` takes the next index,
            // counting left to right within the statement (as in SQLite).
            let explicit = p
                .trim_start_matches('?')
                .trim_start_matches('$')
                .parse::<usize>()
                .ok();
            let idx = NEXT_PLACEHOLDER.with(|next| match explicit {
                Some(n) => n.saturating_sub(1),
                None => {
                    let i = next.get();
                    next.set(i + 1);
                    i
                }
            });
            SqlValue::Placeholder(idx)
        }
        other => SqlValue::Text(format!("{}", other)),
    }
}

/// A literal value: a constant, a negated number, or a placeholder.
fn convert_expr(expr: &Expr) -> Result<SqlValue, ParseError> {
    match expr {
        Expr::Value(v) => Ok(convert_value(v)),
        Expr::Nested(inner) => convert_expr(inner),
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr: inner,
        } => match convert_expr(inner)? {
            SqlValue::Integer(i) => Ok(SqlValue::Integer(-i)),
            SqlValue::Float(f) => Ok(SqlValue::Float(-f)),
            _ => Err(ParseError::Unsupported(format!("cannot negate {inner}"))),
        },
        Expr::UnaryOp {
            op: UnaryOperator::Plus,
            expr: inner,
        } => convert_expr(inner),
        other => Err(ParseError::Unsupported(format!(
            "expected a literal value, got {other}"
        ))),
    }
}

/// A WHERE clause. Supports `column <op> literal` (=, <>, <, >, <=, >=, either
/// way round), IS [NOT] NULL, AND, OR and parentheses. Anything else is an
/// error, never a filter that silently matches nothing.
fn convert_expr_to_sql_expr(expr: &Expr) -> Result<SqlExpr, ParseError> {
    let column = |e: &Expr| match e {
        Expr::Identifier(id) => Some(id.value.clone()),
        Expr::CompoundIdentifier(parts) => parts.last().map(|p| p.value.clone()),
        _ => None,
    };
    match expr {
        Expr::Nested(inner) => convert_expr_to_sql_expr(inner),
        Expr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } => Ok(SqlExpr::And(
            Box::new(convert_expr_to_sql_expr(left)?),
            Box::new(convert_expr_to_sql_expr(right)?),
        )),
        Expr::BinaryOp {
            left,
            op: BinaryOperator::Or,
            right,
        } => Ok(SqlExpr::Or(
            Box::new(convert_expr_to_sql_expr(left)?),
            Box::new(convert_expr_to_sql_expr(right)?),
        )),
        Expr::BinaryOp { left, op, right } => {
            // Normalize to `column <op> value`, flipping `value <op> column`.
            let (col, value, op) = match (column(left), column(right)) {
                (Some(c), None) => (c, convert_expr(right)?, op.clone()),
                (None, Some(c)) => {
                    let flipped = match op {
                        BinaryOperator::Lt => BinaryOperator::Gt,
                        BinaryOperator::Gt => BinaryOperator::Lt,
                        BinaryOperator::LtEq => BinaryOperator::GtEq,
                        BinaryOperator::GtEq => BinaryOperator::LtEq,
                        other => other.clone(),
                    };
                    (c, convert_expr(left)?, flipped)
                }
                _ => return Err(ParseError::Unsupported(format!("WHERE {expr}"))),
            };
            let column = col;
            Ok(match op {
                BinaryOperator::Eq => SqlExpr::Eq { column, value },
                BinaryOperator::NotEq => SqlExpr::Neq { column, value },
                BinaryOperator::Lt => SqlExpr::Lt { column, value },
                BinaryOperator::Gt => SqlExpr::Gt { column, value },
                BinaryOperator::LtEq => SqlExpr::LtEq { column, value },
                BinaryOperator::GtEq => SqlExpr::GtEq { column, value },
                _ => return Err(ParseError::Unsupported(format!("WHERE {expr}"))),
            })
        }
        Expr::IsNull(inner) => column(inner)
            .map(|column| SqlExpr::IsNull { column })
            .ok_or_else(|| ParseError::Unsupported(format!("WHERE {expr}"))),
        Expr::IsNotNull(inner) => column(inner)
            .map(|column| SqlExpr::IsNotNull { column })
            .ok_or_else(|| ParseError::Unsupported(format!("WHERE {expr}"))),
        _ => Err(ParseError::Unsupported(format!("WHERE {expr}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_create_table() {
        let sql = "CREATE TABLE users (id TEXT PRIMARY KEY, email TEXT NOT NULL, name TEXT)";
        let stmts = parse_sql(sql).unwrap();
        assert_eq!(stmts.len(), 1);
        if let ParsedStatement::CreateTable { schema } = &stmts[0] {
            assert_eq!(schema.name, "users");
            assert_eq!(schema.columns.len(), 3);
            assert!(schema.columns[0].primary_key);
        } else {
            panic!("Expected CreateTable");
        }
    }

    #[test]
    fn parse_insert() {
        let sql = "INSERT INTO users VALUES ('u1', 'alice@x.com', 'Alice')";
        let stmts = parse_sql(sql).unwrap();
        if let ParsedStatement::Insert { table, values, .. } = &stmts[0] {
            assert_eq!(table, "users");
            assert_eq!(values.len(), 1);
        }
    }

    #[test]
    fn parse_select_with_where() {
        let sql = "SELECT * FROM users WHERE id = 'u1'";
        let stmts = parse_sql(sql).unwrap();
        if let ParsedStatement::Select { table, filter, .. } = &stmts[0] {
            assert_eq!(table, "users");
            assert!(filter.is_some());
        }
    }

    #[test]
    fn parse_update() {
        let sql = "UPDATE users SET name = 'Alice Cooper' WHERE id = 'u1'";
        let stmts = parse_sql(sql).unwrap();
        assert!(matches!(&stmts[0], ParsedStatement::Update { .. }));
    }

    #[test]
    fn parse_delete() {
        let sql = "DELETE FROM users WHERE id = 'u1'";
        let stmts = parse_sql(sql).unwrap();
        assert!(matches!(&stmts[0], ParsedStatement::Delete { .. }));
    }
}
