//! The embedded database engine: a SQL interface over CRDT replication.
//!
//! ```rust
//! use crdtdb::Engine;
//! let mut a = Engine::new("A");
//! let mut b = Engine::new("B");
//! for db in [&mut a, &mut b] {
//!     db.execute("CREATE TABLE users (id TEXT PRIMARY KEY, email TEXT UNIQUE NOT NULL)").unwrap();
//! }
//! a.execute("INSERT INTO users VALUES ('u1', 'alice@x.com')").unwrap();
//! b.execute("INSERT INTO users VALUES ('u2', 'bob@x.com')").unwrap();
//! a.sync_with(&mut b);
//! assert_eq!(a.snapshot_hash(), b.snapshot_hash());
//! assert_eq!(a.query("SELECT * FROM users").unwrap().len(), 2);
//! ```
//!
//! How a write flows:
//! 1. The planner checks the statement against local state and emits ops,
//!    each with a fresh HLC.
//! 2. Each op is stamped with the causal context of the writer (the log's
//!    frontier), persisted (if the engine is durable), appended to the log
//!    and applied to the row store.
//! 3. The derived constraint pass recomputes which rows are hidden.
//!
//! Sync sends the ops the other side's frontier does not cover. Received ops
//! go through the same steps, and the clock observes each one so that later
//! local ops are ordered after everything this peer has seen.
//!
//! Peer ids must be unique, and a peer that loses its data directory must
//! come back with a new id: an op's id is its HLC, which includes the peer id.

use crate::{
    constraints::{derived::apply_constraints, fk_resolution::FkPolicy},
    crdt::{
        clocks::{HlcClock, VersionVector},
        merge::CrdtOp,
    },
    index::secondary_index::{SecondaryIndex, TableIndexManager},
    sql::{
        executor::{execute_select, ResultRow},
        parser::{parse_sql, ParsedStatement, SqlValue},
        planner::Planner,
    },
    storage::{
        durable::DurableLog,
        op_log::OpLog,
        row_store::{Hidden, RowStore},
        snapshots::Snapshot,
    },
    sync::anti_entropy::exchange,
};
use std::{
    collections::{BTreeMap, HashSet},
    io,
    path::Path,
    sync::Arc,
};

/// A row that exists but is hidden from SELECT, and why.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HiddenRow {
    pub table: String,
    pub row_id: String,
    pub reason: Hidden,
}

/// A visible cell that holds more than one concurrent value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CellConflict {
    pub table: String,
    pub row_id: String,
    pub column: String,
    /// Every concurrent value, smallest HLC first. The last one is what
    /// SELECT returns.
    pub values: Vec<Option<Vec<u8>>>,
}

pub struct Engine {
    pub peer_id: String,
    pub clock: Arc<HlcClock>,
    pub log: OpLog,
    pub store: RowStore,
    pub fk_policy: FkPolicy,
    pub index_managers: BTreeMap<String, TableIndexManager>,
    durable: Option<DurableLog>,
    planner: Planner,
}

impl Engine {
    /// In-memory engine with the default (tombstone) FK policy.
    pub fn new(peer_id: &str) -> Self {
        Self::with_policy(peer_id, FkPolicy::Tombstone)
    }

    /// In-memory engine.
    pub fn with_policy(peer_id: &str, fk_policy: FkPolicy) -> Self {
        Self::build(peer_id, fk_policy, HlcClock::new(peer_id), None)
    }

    /// In-memory engine whose wall clock is off by `skew_ms`, for simulating
    /// peers whose clocks disagree.
    pub fn with_clock_skew(peer_id: &str, fk_policy: FkPolicy, skew_ms: i64) -> Self {
        Self::build(
            peer_id,
            fk_policy,
            HlcClock::with_skew(peer_id, skew_ms),
            None,
        )
    }

    /// Durable engine: the op-log lives in `dir/<peer_id>.oplog` and is
    /// replayed on open.
    pub fn open(dir: impl AsRef<Path>, peer_id: &str, fk_policy: FkPolicy) -> io::Result<Self> {
        std::fs::create_dir_all(dir.as_ref())?;
        let path = dir.as_ref().join(format!("{peer_id}.oplog"));
        let (durable, ops) = DurableLog::open(&path)?;
        let mut engine = Self::build(peer_id, fk_policy, HlcClock::new(peer_id), Some(durable));
        for op in ops {
            engine.clock.observe(op.hlc());
            engine.log.append(op);
        }
        engine.rebuild_store();
        Ok(engine)
    }

    fn build(
        peer_id: &str,
        fk_policy: FkPolicy,
        clock: Arc<HlcClock>,
        durable: Option<DurableLog>,
    ) -> Self {
        Self {
            peer_id: peer_id.to_string(),
            planner: Planner::new(clock.clone(), fk_policy),
            clock,
            log: OpLog::new(),
            store: RowStore::new(),
            fk_policy,
            index_managers: BTreeMap::new(),
            durable,
        }
    }

    // ── Writes ──────────────────────────────────────────────────────────────

    /// Execute one or more non-SELECT statements.
    pub fn execute(&mut self, sql: &str) -> Result<(), String> {
        self.execute_with_params(sql, &[])
    }

    pub fn execute_with_params(&mut self, sql: &str, params: &[SqlValue]) -> Result<(), String> {
        for stmt in parse_sql(sql).map_err(|e| e.to_string())? {
            match stmt {
                ParsedStatement::Select { .. } => {
                    return Err("use query() for SELECT statements".into())
                }
                ParsedStatement::CreateIndex {
                    index_name,
                    table_name,
                    columns,
                } => {
                    if self.store.get_table(&table_name).is_none() {
                        return Err(format!("table '{table_name}' not found"));
                    }
                    self.create_index(&table_name, &index_name, columns);
                }
                stmt => {
                    let mut ops = self
                        .planner
                        .plan(stmt, &self.store, params)
                        .map_err(|e| e.to_string())?;
                    // Each op's context is everything this peer had when it
                    // was created, including earlier ops of the statement.
                    let mut ctx = self.log.frontier().clone();
                    for op in &mut ops {
                        op.set_ctx(ctx.clone());
                        ctx.observe(op.hlc());
                    }
                    self.persist(&ops);
                    for op in ops {
                        self.store.apply_op(&op);
                        self.log.append(op);
                    }
                    self.refresh_derived();
                }
            }
        }
        Ok(())
    }

    /// Apply operations received from another peer. Already-known ops are
    /// skipped. Returns how many were new.
    pub fn receive(&mut self, ops: Vec<CrdtOp>) -> usize {
        let mut seen = HashSet::new();
        let mut new_ops: Vec<CrdtOp> = ops
            .into_iter()
            .filter(|op| !self.log.contains(op.hlc()) && seen.insert(op.hlc().clone()))
            .collect();
        if new_ops.is_empty() {
            return 0;
        }
        new_ops.sort_by(|a, b| a.hlc().cmp(b.hlc()));
        self.persist(&new_ops);

        let mut needs_rebuild = false;
        for op in &new_ops {
            self.clock.observe(op.hlc());
            if let CrdtOp::CreateTable { table, schema, .. } = op {
                // Same-name tables with different schemas: the earliest HLC
                // wins, which only a full replay can decide.
                needs_rebuild |= self
                    .store
                    .get_table(table)
                    .is_some_and(|t| t.schema != *schema);
            }
        }
        let count = new_ops.len();
        for op in new_ops {
            self.store.apply_op(&op);
            self.log.append(op);
        }
        if needs_rebuild {
            self.rebuild_store();
        } else {
            self.refresh_derived();
        }
        count
    }

    /// Write ops to disk before they are applied. A failed fsync leaves the
    /// file in an unknown state, so the process stops instead of continuing
    /// (fail-stop); on restart the log is reread and any torn tail dropped.
    fn persist(&mut self, ops: &[CrdtOp]) {
        if let Some(durable) = &mut self.durable {
            if let Err(e) = durable.append(ops) {
                eprintln!("fatal: cannot persist to {}: {e}", durable.path().display());
                std::process::abort();
            }
        }
    }

    // ── Sync ────────────────────────────────────────────────────────────────

    /// The version vector of every op this peer has.
    pub fn frontier(&self) -> &VersionVector {
        self.log.frontier()
    }

    /// Ops a peer with frontier `remote` is missing.
    pub fn ops_missing_from(&self, remote: &VersionVector) -> Vec<CrdtOp> {
        self.log.missing_from(remote)
    }

    /// Two-way sync with another in-process engine.
    pub fn sync_with(&mut self, other: &mut Engine) {
        let (for_self, for_other) = exchange(&self.log, &other.log);
        self.receive(for_self);
        other.receive(for_other);
    }

    /// One-way sync: pull what `source` has.
    pub fn sync_from(&mut self, source: &Engine) {
        self.receive(source.ops_missing_from(self.frontier()));
    }

    // ── Materialization ─────────────────────────────────────────────────────

    /// Rebuild the row store by replaying the whole log. Gives the same state
    /// as incremental application; used on open and as a test oracle.
    pub fn rebuild_store(&mut self) {
        let mut ops: Vec<&CrdtOp> = self.log.iter().map(|e| &e.op).collect();
        // Tables first (earliest CreateTable wins a name clash). Row ops
        // commute, so their order does not matter; HLC order is used anyway.
        ops.sort_by_key(|op| (!matches!(op, CrdtOp::CreateTable { .. }), op.hlc().clone()));
        let mut store = RowStore::new();
        for op in ops {
            store.apply_op(op);
        }
        self.store = store;
        self.refresh_derived();
    }

    fn refresh_derived(&mut self) {
        apply_constraints(&mut self.store, self.fk_policy);
        for (table, idx) in &mut self.index_managers {
            if let Some(state) = self.store.get_table(table) {
                idx.rebuild_all(state);
            }
        }
    }

    // ── Reads ───────────────────────────────────────────────────────────────

    pub fn query(&self, sql: &str) -> Result<Vec<ResultRow>, String> {
        self.query_with_params(sql, &[])
    }

    pub fn query_with_params(
        &self,
        sql: &str,
        params: &[SqlValue],
    ) -> Result<Vec<ResultRow>, String> {
        let mut results = Vec::new();
        for stmt in &parse_sql(sql).map_err(|e| e.to_string())? {
            if matches!(stmt, ParsedStatement::Select { .. }) {
                results.extend(execute_select(stmt, &self.store, params)?);
            }
        }
        Ok(results)
    }

    /// Deterministic hash of the visible state (see `storage::snapshots`).
    pub fn snapshot_hash(&self) -> String {
        Snapshot::compute(&self.store).hex
    }

    /// Rows that exist but are hidden: UNIQUE conflict losers and, under the
    /// cascade policy, children of deleted parents.
    pub fn hidden_rows(&self) -> Vec<HiddenRow> {
        self.store
            .tables
            .iter()
            .flat_map(|(table, state)| {
                state.hidden.iter().map(move |(row_id, reason)| HiddenRow {
                    table: table.clone(),
                    row_id: row_id.clone(),
                    reason: reason.clone(),
                })
            })
            .collect()
    }

    /// Visible cells written concurrently by different peers.
    pub fn cell_conflicts(&self) -> Vec<CellConflict> {
        let mut out = Vec::new();
        for (table, state) in &self.store.tables {
            for (row_id, row) in state.visible_rows() {
                for (column, reg) in &row.cells {
                    if reg.concurrent_count() > 1 {
                        out.push(CellConflict {
                            table: table.clone(),
                            row_id: row_id.to_string(),
                            column: column.clone(),
                            values: reg.values().map(|e| e.value.clone()).collect(),
                        });
                    }
                }
            }
        }
        out
    }

    /// Register a secondary index on a table (local, derived from row state).
    pub fn create_index(&mut self, table: &str, index_name: &str, columns: Vec<String>) {
        let mut idx = SecondaryIndex::new(index_name, columns);
        if let Some(state) = self.store.get_table(table) {
            idx.rebuild_from(state);
        }
        self.index_managers
            .entry(table.to_string())
            .or_default()
            .add_index(idx);
    }

    /// Visible rows of a table as (column, value) pairs.
    pub fn table_rows(&self, table: &str) -> Vec<Vec<(String, Option<Vec<u8>>)>> {
        let Some(state) = self.store.get_table(table) else {
            return vec![];
        };
        state
            .visible_rows()
            .iter()
            .map(|(_, row)| {
                state
                    .schema
                    .columns
                    .iter()
                    .map(|c| (c.name.clone(), row.read_cell(&c.name).map(|b| b.to_vec())))
                    .collect()
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn basic_insert_and_query() {
        let mut db = Engine::new("A");
        db.execute("CREATE TABLE users (id TEXT PRIMARY KEY, name TEXT)")
            .unwrap();
        db.execute("INSERT INTO users VALUES ('u1', 'Alice')")
            .unwrap();
        let rows = db.query("SELECT * FROM users").unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get_str("name"), Some("Alice"));
    }

    #[test]
    fn basic_sync_convergence() {
        let mut a = Engine::new("A");
        let mut b = Engine::new("B");
        a.execute("CREATE TABLE users (id TEXT PRIMARY KEY, name TEXT)")
            .unwrap();
        b.execute("CREATE TABLE users (id TEXT PRIMARY KEY, name TEXT)")
            .unwrap();
        a.execute("INSERT INTO users VALUES ('u1', 'Alice')")
            .unwrap();
        b.execute("INSERT INTO users VALUES ('u2', 'Bob')").unwrap();

        a.sync_with(&mut b);

        assert_eq!(a.snapshot_hash(), b.snapshot_hash());
        assert_eq!(a.store, b.store);
        assert_eq!(a.query("SELECT * FROM users").unwrap().len(), 2);
    }

    #[test]
    fn update_and_delete() {
        let mut db = Engine::new("A");
        db.execute("CREATE TABLE users (id TEXT PRIMARY KEY, name TEXT)")
            .unwrap();
        db.execute("INSERT INTO users VALUES ('u1', 'Alice')")
            .unwrap();
        db.execute("UPDATE users SET name = 'Alice Cooper' WHERE id = 'u1'")
            .unwrap();
        let rows = db.query("SELECT * FROM users WHERE id = 'u1'").unwrap();
        assert_eq!(rows[0].get_str("name"), Some("Alice Cooper"));
        db.execute("DELETE FROM users WHERE id = 'u1'").unwrap();
        assert!(db.query("SELECT * FROM users").unwrap().is_empty());
    }

    #[test]
    fn local_constraints_are_enforced() {
        let mut db = Engine::new("A");
        db.execute("CREATE TABLE users (id TEXT PRIMARY KEY, email TEXT UNIQUE NOT NULL, tier TEXT NOT NULL DEFAULT 'free')").unwrap();
        db.execute("INSERT INTO users (id, email) VALUES ('u1', 'a@x.com')")
            .unwrap();
        assert_eq!(
            db.query("SELECT * FROM users").unwrap()[0].get_str("tier"),
            Some("free")
        );

        let err = |r: Result<(), String>| r.unwrap_err();
        assert!(
            err(db.execute("INSERT INTO users (id, email) VALUES ('u1', 'b@x.com')"))
                .contains("UNIQUE")
        );
        assert!(
            err(db.execute("INSERT INTO users (id, email) VALUES ('u2', 'a@x.com')"))
                .contains("UNIQUE")
        );
        assert!(
            err(db.execute("INSERT INTO users (id, tier) VALUES ('u3', 'pro')"))
                .contains("NOT NULL")
        );
        db.execute("INSERT INTO users (id, email) VALUES ('u2', 'b@x.com')")
            .unwrap();
        assert!(
            err(db.execute("UPDATE users SET email = 'a@x.com' WHERE id = 'u2'"))
                .contains("UNIQUE")
        );
        assert!(
            err(db.execute("UPDATE users SET email = NULL WHERE id = 'u2'")).contains("NOT NULL")
        );
        assert!(
            err(db.execute("UPDATE users SET id = 'u9' WHERE id = 'u2'")).contains("primary key")
        );
        assert!(err(db.execute("CREATE TABLE users (id TEXT PRIMARY KEY)")).contains("exists"));
    }

    #[test]
    fn clock_moves_past_received_ops() {
        // B's wall clock is a minute behind A's. After receiving A's ops, B's
        // next op must still be timestamped after them (the HLC property).
        let mut a = Engine::with_clock_skew("A", FkPolicy::Tombstone, 60_000);
        let mut b = Engine::new("B");
        a.execute("CREATE TABLE t (id TEXT PRIMARY KEY)").unwrap();
        a.execute("INSERT INTO t VALUES ('r1')").unwrap();
        b.sync_from(&a);
        b.execute("INSERT INTO t VALUES ('r2')").unwrap();
        let newest_from_a = a.log.iter().map(|e| e.op.hlc().clone()).max().unwrap();
        let b_op = b
            .log
            .iter()
            .map(|e| e.op.hlc())
            .find(|h| h.peer_id == "B")
            .unwrap();
        assert!(*b_op > newest_from_a);
    }

    #[test]
    fn cascade_hides_whole_chains_and_concurrent_children() {
        let schema = "
            CREATE TABLE users (id TEXT PRIMARY KEY);
            CREATE TABLE orders (id TEXT PRIMARY KEY, user_id TEXT REFERENCES users(id));
            CREATE TABLE items (id TEXT PRIMARY KEY, order_id TEXT REFERENCES orders(id));
        ";
        let mut a = Engine::with_policy("A", FkPolicy::Cascade);
        let mut b = Engine::with_policy("B", FkPolicy::Cascade);
        a.execute(schema).unwrap();
        a.execute("INSERT INTO users VALUES ('u1')").unwrap();
        a.execute("INSERT INTO orders VALUES ('o1', 'u1')").unwrap();
        b.sync_from(&a);

        // A deletes the user; B, concurrently, adds an item to the order.
        a.execute("DELETE FROM users WHERE id = 'u1'").unwrap();
        b.execute("INSERT INTO items VALUES ('i1', 'o1')").unwrap();
        a.sync_with(&mut b);

        for db in [&a, &b] {
            for table in ["users", "orders", "items"] {
                assert!(
                    db.query(&format!("SELECT * FROM {table}"))
                        .unwrap()
                        .is_empty(),
                    "{table}"
                );
            }
            assert_eq!(
                db.hidden_rows().len(),
                2,
                "o1 and i1 are hidden, not deleted"
            );
        }
        assert_eq!(a.store, b.store);
    }

    #[test]
    fn durable_engine_survives_restart() {
        let dir = std::env::temp_dir().join(format!("crdtdb-engine-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let hash = {
            let mut db = Engine::open(&dir, "A", FkPolicy::Tombstone).unwrap();
            db.execute("CREATE TABLE t (id TEXT PRIMARY KEY, v INTEGER)")
                .unwrap();
            db.execute("INSERT INTO t VALUES ('r1', 1), ('r2', 2)")
                .unwrap();
            db.execute("DELETE FROM t WHERE id = 'r1'").unwrap();
            db.snapshot_hash()
        };
        let mut db = Engine::open(&dir, "A", FkPolicy::Tombstone).unwrap();
        assert_eq!(db.snapshot_hash(), hash);
        assert_eq!(db.query("SELECT * FROM t").unwrap().len(), 1);
        // New ops after a restart get later timestamps than the replayed ones.
        let before = db.log.frontier().clone();
        db.execute("INSERT INTO t VALUES ('r3', 3)").unwrap();
        assert!(before.dominated_by(db.log.frontier()) && &before != db.log.frontier());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
