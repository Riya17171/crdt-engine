//! Regression tests for bugs found in the first version of this engine.
//!
//! Each test is the smallest scenario that showed the bug. All of them were
//! reproduced against the original code before being fixed.

#[cfg(test)]
mod tests {
    use crate::testing::invariants::check_constraints;
    use crate::{Engine, FkPolicy};

    fn users(peer: &str) -> Engine {
        users_skewed(peer, 0)
    }

    fn users_skewed(peer: &str, skew_ms: i64) -> Engine {
        let mut e = Engine::with_clock_skew(peer, FkPolicy::Tombstone, skew_ms);
        e.execute(
            "CREATE TABLE users (id TEXT PRIMARY KEY, email TEXT UNIQUE NOT NULL, name TEXT)",
        )
        .unwrap();
        e
    }

    fn emails(e: &Engine) -> Vec<String> {
        e.query("SELECT * FROM users")
            .unwrap()
            .iter()
            .map(|r| r.get_str("email").unwrap().to_string())
            .collect()
    }

    /// Bug 1: UNIQUE violated after convergence. Uniqueness lived in a
    /// separate reservation log keyed by (row, peer). When u1 took back an
    /// email it had held before, the new reservation was dropped as a
    /// duplicate, so u1 kept its old timestamp, and the loser's "null the
    /// email" write was stamped just after that old timestamp, so u1's newer
    /// email write beat it. Both rows ended up visible with x@x.
    /// Fix: UNIQUE is evaluated on the converged rows themselves
    /// (`constraints::derived`); there is no second source of truth to drift.
    #[test]
    fn unique_holds_when_a_row_takes_back_an_old_value() {
        let mut a = users("A");
        let mut b = users("B");
        a.execute("INSERT INTO users VALUES ('u1', 'x@x', 'n')")
            .unwrap();
        a.execute("UPDATE users SET email = 'y@x' WHERE id = 'u1'")
            .unwrap();
        b.execute("INSERT INTO users VALUES ('u2', 'x@x', 'n')")
            .unwrap();
        a.execute("UPDATE users SET email = 'x@x' WHERE id = 'u1'")
            .unwrap();
        a.sync_with(&mut b);

        assert_eq!(emails(&a), ["x@x"]);
        assert_eq!(a.store, b.store);
        check_constraints(&a).unwrap();
    }

    /// Bug 2: a delete undone by clock skew. Sync never advanced the
    /// receiving peer's clock, so a peer with a slower clock stamped its
    /// delete *before* the insert it had just received; replay in timestamp
    /// order applied the delete first and the row came back.
    /// Fix: the clock observes every received op, and a delete removes
    /// exactly the inserts in its causal context, whatever the timestamps.
    #[test]
    fn delete_from_a_peer_with_a_slow_clock_sticks() {
        let mut a = users_skewed("A", 60_000);
        let mut b = users("B");
        a.execute("INSERT INTO users VALUES ('u1', 'x@x', 'n')")
            .unwrap();
        a.sync_with(&mut b);
        b.execute("DELETE FROM users WHERE id = 'u1'").unwrap();
        a.sync_with(&mut b);

        assert!(b.query("SELECT * FROM users").unwrap().is_empty());
        assert!(a.query("SELECT * FROM users").unwrap().is_empty());
    }

    /// Bug 3: false write conflicts. The register only let a write replace
    /// earlier values *from the same peer*, so any cell ever written by two
    /// peers reported a conflict forever, even when the second writer had seen
    /// the first value. Fix: a write replaces the values in its causal context.
    #[test]
    fn sequential_overwrite_by_another_peer_is_not_a_conflict() {
        let mut a = users("A");
        let mut b = users("B");
        a.execute("INSERT INTO users VALUES ('u1', 'x@x', 'old')")
            .unwrap();
        a.sync_with(&mut b);
        b.execute("UPDATE users SET name = 'new' WHERE id = 'u1'")
            .unwrap();
        a.sync_with(&mut b);

        assert!(a.cell_conflicts().is_empty());
        assert_eq!(
            a.store.tables["users"].rows["u1"].cells["name"].concurrent_count(),
            1
        );
    }

    /// Bug 4: inserts did not win over concurrent deletes, although the docs
    /// promised add-wins. A delete removed every insert that sorted before it
    /// by timestamp, including ones its writer had never seen.
    /// Fix: deletes carry a causal context and remove only what it covers.
    #[test]
    fn concurrent_insert_wins_over_delete() {
        let mut a = users_skewed("A", 60_000);
        let mut b = users("B");
        a.execute("INSERT INTO users VALUES ('u1', 'x@x', 'n')")
            .unwrap();
        a.sync_with(&mut b);
        b.execute("DELETE FROM users WHERE id = 'u1'").unwrap();

        // C has never seen u1 and inserts it, concurrently with B's delete.
        let mut c = users("C");
        c.execute("INSERT INTO users VALUES ('u1', 'x@x', 'again')")
            .unwrap();
        a.sync_with(&mut b);
        a.sync_with(&mut c);
        b.sync_with(&mut c);

        for db in [&a, &b, &c] {
            let rows = db.query("SELECT * FROM users").unwrap();
            assert_eq!(rows.len(), 1, "C's insert survives B's delete");
        }
        assert_eq!(a.store, c.store);
    }

    /// Bug 5: NOT NULL broken by conflict resolution. The UNIQUE loser was
    /// "resolved" by setting its email to NULL and leaving it visible, in a
    /// NOT NULL column. Fix: the loser is hidden, with its data intact.
    #[test]
    fn unique_loser_is_hidden_not_nulled() {
        let mut a = users("A");
        let mut b = users("B");
        a.execute("INSERT INTO users VALUES ('u1', 'x@x', 'n')")
            .unwrap();
        b.execute("INSERT INTO users VALUES ('u2', 'x@x', 'n')")
            .unwrap();
        a.sync_with(&mut b);

        assert_eq!(emails(&a), ["x@x"]);
        check_constraints(&a).unwrap();
        let hidden = a.hidden_rows();
        assert_eq!(hidden.len(), 1);
        let loser = &a.store.tables["users"].rows[&hidden[0].row_id];
        assert_eq!(loser.read_cell("email"), Some(b"x@x".as_ref()), "data kept");

        // If the winner gives the value up, the loser comes back by itself.
        a.execute("UPDATE users SET email = 'z@x' WHERE id = 'u1'")
            .unwrap();
        assert_eq!(a.query("SELECT * FROM users").unwrap().len(), 2);
    }

    /// Bug 6: numeric comparisons compared little-endian bytes, so
    /// `WHERE n > 100` missed 256 and negative numbers sorted above positive.
    /// Fix: order-preserving encoding (big-endian, sign bit flipped).
    #[test]
    fn integer_comparisons_and_ordering() {
        let mut db = Engine::new("A");
        db.execute("CREATE TABLE t (id TEXT PRIMARY KEY, n INTEGER)")
            .unwrap();
        db.execute("INSERT INTO t VALUES ('a', 1), ('b', 256), ('c', -5)")
            .unwrap();
        let ids = |sql: &str| -> Vec<String> {
            db.query(sql)
                .unwrap()
                .iter()
                .map(|r| r.get_str("id").unwrap().to_string())
                .collect()
        };
        assert_eq!(ids("SELECT * FROM t WHERE n > 100"), ["b"]);
        assert_eq!(ids("SELECT * FROM t WHERE n < 0"), ["c"]);
        assert_eq!(ids("SELECT * FROM t ORDER BY n"), ["c", "a", "b"]);
        assert_eq!(
            db.query("SELECT * FROM t WHERE id = 'c'").unwrap()[0].get_i64("n"),
            Some(-5)
        );
    }

    /// Bug 7: DEFAULT values were parsed but never written, so a NOT NULL
    /// column with a default read back as NULL.
    #[test]
    fn default_values_are_written() {
        let mut db = Engine::new("A");
        db.execute("CREATE TABLE t (id TEXT PRIMARY KEY, tier TEXT NOT NULL DEFAULT 'free')")
            .unwrap();
        db.execute("INSERT INTO t (id) VALUES ('a')").unwrap();
        assert_eq!(
            db.query("SELECT * FROM t").unwrap()[0].get_str("tier"),
            Some("free")
        );
    }

    /// Bug 8: unsupported WHERE clauses (`>=`, `<=`, a negative number, a
    /// parameter) were turned into a filter on a column named "1", which
    /// matches nothing, so `DELETE ... WHERE n >= 5` reported success and
    /// deleted nothing. Negative literals were stored as NULL, and bare `?`
    /// placeholders all bound to the first parameter.
    #[test]
    fn where_clauses_and_parameters() {
        use crate::sql::parser::SqlValue;
        let mut db = Engine::new("A");
        db.execute("CREATE TABLE t (id TEXT PRIMARY KEY, n INTEGER, s TEXT)")
            .unwrap();
        db.execute_with_params(
            "INSERT INTO t VALUES (?, ?, ?)",
            &[
                SqlValue::Text("a".into()),
                SqlValue::Integer(-10),
                SqlValue::Text("x".into()),
            ],
        )
        .unwrap();
        db.execute("INSERT INTO t VALUES ('b', 5, 'y'), ('c', 7, NULL)")
            .unwrap();
        let ids = |db: &Engine, sql: &str, params: &[SqlValue]| -> Vec<String> {
            db.query_with_params(sql, params)
                .unwrap()
                .iter()
                .map(|r| r.get_str("id").unwrap().to_string())
                .collect()
        };
        assert_eq!(ids(&db, "SELECT * FROM t WHERE n >= 5", &[]), ["b", "c"]);
        assert_eq!(ids(&db, "SELECT * FROM t WHERE n <= -10", &[]), ["a"]);
        assert_eq!(ids(&db, "SELECT * FROM t WHERE 6 < n", &[]), ["c"]);
        assert_eq!(
            ids(
                &db,
                "SELECT * FROM t WHERE (n > 0 AND s IS NULL) OR id = 'a'",
                &[]
            ),
            ["a", "c"]
        );
        assert_eq!(
            ids(&db, "SELECT * FROM t WHERE n = ?", &[SqlValue::Integer(5)]),
            ["b"]
        );
        assert!(
            db.query("SELECT * FROM t WHERE n + 1 > 5").is_err(),
            "unsupported: an error, not an empty result"
        );

        db.execute_with_params("DELETE FROM t WHERE n >= ?", &[SqlValue::Integer(5)])
            .unwrap();
        assert_eq!(ids(&db, "SELECT * FROM t", &[]), ["a"]);
    }

    /// Composite UNIQUE keys used to be joined with a 0 byte, so
    /// ('a\0', 'b') and ('a', '\0b') collided, and NULL parts became empty
    /// strings that collided with each other. Keys are now compared as tuples
    /// and NULLs never conflict.
    #[test]
    fn composite_unique_compares_tuples() {
        let mut db = Engine::new("A");
        db.execute(
            "CREATE TABLE m (id TEXT PRIMARY KEY, team TEXT, user TEXT, UNIQUE (team, user))",
        )
        .unwrap();
        db.execute_with_params(
            "INSERT INTO m VALUES ('1', ?, ?)",
            &[
                crate::sql::parser::SqlValue::Text("a\0".into()),
                crate::sql::parser::SqlValue::Text("b".into()),
            ],
        )
        .unwrap();
        db.execute_with_params(
            "INSERT INTO m VALUES ('2', ?, ?)",
            &[
                crate::sql::parser::SqlValue::Text("a".into()),
                crate::sql::parser::SqlValue::Text("\0b".into()),
            ],
        )
        .unwrap();
        db.execute("INSERT INTO m VALUES ('3', 'x', NULL)").unwrap();
        db.execute("INSERT INTO m VALUES ('4', 'x', NULL)").unwrap();
        assert_eq!(db.query("SELECT * FROM m").unwrap().len(), 4);
    }
}
