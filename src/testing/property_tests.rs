//! Property-based tests (proptest).
//!
//! 1. **CRDT laws** for the row-membership map and the cell register: random
//!    histories on three replicas (local writes plus merges in random
//!    directions), then check that merge is commutative, associative and
//!    idempotent and that all replicas converge.
//! 2. **Engine convergence**: random SQL writes and partial syncs on three
//!    peers with skewed clocks. After a full sync every peer must have the
//!    same full state (not just the same hash), incremental application must
//!    equal a replay of the log, and UNIQUE / NOT NULL must hold.
//!
//! On failure proptest shrinks the history to a minimal counterexample.

#[cfg(test)]
mod crdt_laws {
    use crate::crdt::clocks::HlcTimestamp;
    use crate::crdt::merge::CrdtMerge;
    use crate::crdt::mv_register::MvRegister;
    use crate::crdt::orset::OrMap;
    use proptest::prelude::*;

    /// One replica of a single row: membership + one cell.
    #[derive(Clone, Debug, PartialEq)]
    struct Replica {
        rows: OrMap,
        cell: MvRegister,
        /// Lamport-style counter: advanced past everything merged in, so a
        /// write is always ordered after what its replica has seen.
        clock: u64,
    }

    #[derive(Clone, Debug)]
    enum Action {
        Insert(usize),
        Delete(usize),
        Write(usize, Option<u8>),
        Merge { from: usize, to: usize },
    }

    fn action() -> impl Strategy<Value = Action> {
        prop_oneof![
            (0..3usize).prop_map(Action::Insert),
            (0..3usize).prop_map(Action::Delete),
            (0..3usize, proptest::option::of(0..4u8)).prop_map(|(r, v)| Action::Write(r, v)),
            (0..3usize, 0..3usize).prop_map(|(from, to)| Action::Merge { from, to }),
        ]
    }

    fn run(actions: &[Action]) -> Vec<Replica> {
        let mut reps = vec![
            Replica {
                rows: OrMap::new(),
                cell: MvRegister::new(),
                clock: 0
            };
            3
        ];
        for a in actions {
            match *a {
                Action::Insert(r) => {
                    reps[r].clock += 1;
                    let t = HlcTimestamp::new(reps[r].clock, 0, format!("R{r}"));
                    reps[r].rows.insert("row", &t);
                }
                Action::Delete(r) => {
                    let ctx = reps[r]
                        .rows
                        .rows
                        .get("row")
                        .map(|e| e.local_context())
                        .unwrap_or_default();
                    reps[r].rows.delete("row", &ctx, false);
                }
                Action::Write(r, v) => {
                    reps[r].clock += 1;
                    let t = HlcTimestamp::new(reps[r].clock, 0, format!("R{r}"));
                    let ctx = reps[r].cell.local_context();
                    reps[r].cell.write(t, v.map(|b| vec![b]), &ctx);
                }
                Action::Merge { from, to } => {
                    let src = reps[from].clone();
                    let dst = &mut reps[to];
                    dst.rows.merge(&src.rows);
                    dst.cell.merge(&src.cell);
                    dst.clock = dst.clock.max(src.clock);
                }
            }
        }
        reps
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(500))]

        #[test]
        fn merge_is_a_join(actions in prop::collection::vec(action(), 0..40)) {
            let r = run(&actions);
            for (x, y, z) in [(&r[0], &r[1], &r[2]), (&r[2], &r[0], &r[1])] {
                prop_assert_eq!(x.rows.merged(&y.rows), y.rows.merged(&x.rows));
                prop_assert_eq!(x.cell.merged(&y.cell), y.cell.merged(&x.cell));
                prop_assert_eq!(x.rows.merged(&y.rows).merged(&z.rows), x.rows.merged(&y.rows.merged(&z.rows)));
                prop_assert_eq!(x.cell.merged(&y.cell).merged(&z.cell), x.cell.merged(&y.cell.merged(&z.cell)));
                prop_assert_eq!(&x.rows.merged(&x.rows), &x.rows);
                prop_assert_eq!(&x.cell.merged(&x.cell), &x.cell);
            }
        }

        #[test]
        fn replicas_converge(actions in prop::collection::vec(action(), 0..40)) {
            let r = run(&actions);
            let all_rows = r[0].rows.merged(&r[1].rows).merged(&r[2].rows);
            let all_cell = r[0].cell.merged(&r[1].cell).merged(&r[2].cell);
            for rep in &r {
                prop_assert_eq!(&rep.rows.merged(&all_rows), &all_rows);
                prop_assert_eq!(&rep.cell.merged(&all_cell), &all_cell);
            }
        }

        #[test]
        fn a_write_that_saw_everything_leaves_one_value(actions in prop::collection::vec(action(), 0..40)) {
            let mut r = run(&actions);
            let all = r[0].cell.merged(&r[1].cell).merged(&r[2].cell);
            r[0].cell = all;
            let t = HlcTimestamp::new(u64::MAX, 0, "R0");
            let ctx = r[0].cell.local_context();
            r[0].cell.write(t, Some(vec![9]), &ctx);
            prop_assert_eq!(r[0].cell.concurrent_count(), 1);
        }
    }
}

#[cfg(test)]
mod engine_convergence {
    use crate::testing::invariants::{check_converged, full_sync};
    use crate::{Engine, FkPolicy};
    use proptest::prelude::*;

    const SCHEMA: &str = "
        CREATE TABLE users (id TEXT PRIMARY KEY, email TEXT UNIQUE NOT NULL, name TEXT);
        CREATE TABLE orders (id TEXT PRIMARY KEY, user_id TEXT NOT NULL REFERENCES users(id), status TEXT NOT NULL);
    ";

    #[derive(Clone, Debug)]
    enum Action {
        InsertUser { peer: usize, id: u8, email: u8 },
        SetEmail { peer: usize, id: u8, email: u8 },
        SetName { peer: usize, id: u8, name: u8 },
        DeleteUser { peer: usize, id: u8 },
        InsertOrder { peer: usize, id: u8, user: u8 },
        Sync { a: usize, b: usize },
        Pull { to: usize, from: usize },
    }

    fn action() -> impl Strategy<Value = Action> {
        let p = 0..3usize;
        let id = 0..4u8;
        prop_oneof![
            3 => (p.clone(), id.clone(), 0..3u8).prop_map(|(peer, id, email)| Action::InsertUser { peer, id, email }),
            2 => (p.clone(), id.clone(), 0..3u8).prop_map(|(peer, id, email)| Action::SetEmail { peer, id, email }),
            2 => (p.clone(), id.clone(), 0..3u8).prop_map(|(peer, id, name)| Action::SetName { peer, id, name }),
            2 => (p.clone(), id.clone()).prop_map(|(peer, id)| Action::DeleteUser { peer, id }),
            1 => (p.clone(), 0..3u8, id).prop_map(|(peer, id, user)| Action::InsertOrder { peer, id, user }),
            2 => (p.clone(), p.clone()).prop_map(|(a, b)| Action::Sync { a, b }),
            1 => (p.clone(), p).prop_map(|(to, from)| Action::Pull { to, from }),
        ]
    }

    fn pair(engines: &mut [Engine], a: usize, b: usize) -> Option<(&mut Engine, &mut Engine)> {
        if a == b {
            return None;
        }
        let (lo, hi) = (a.min(b), a.max(b));
        let (left, right) = engines.split_at_mut(hi);
        Some((&mut left[lo], &mut right[0]))
    }

    fn run(policy: FkPolicy, skews: [i64; 3], actions: &[Action]) -> Vec<Engine> {
        let mut engines: Vec<Engine> = (0..3)
            .map(|i| Engine::with_clock_skew(&format!("P{i}"), policy, skews[i]))
            .collect();
        engines[0].execute(SCHEMA).unwrap();
        for i in 1..3 {
            let (src, dst) = pair(&mut engines, 0, i).unwrap();
            dst.sync_from(src);
        }
        for a in actions {
            // Local constraint violations are expected and ignored.
            let _ = match *a {
                Action::InsertUser { peer, id, email } => engines[peer].execute(&format!(
                    "INSERT INTO users VALUES ('u{id}', 'e{email}@x', 'n')"
                )),
                Action::SetEmail { peer, id, email } => engines[peer].execute(&format!(
                    "UPDATE users SET email = 'e{email}@x' WHERE id = 'u{id}'"
                )),
                Action::SetName { peer, id, name } => engines[peer].execute(&format!(
                    "UPDATE users SET name = 'n{name}' WHERE id = 'u{id}'"
                )),
                Action::DeleteUser { peer, id } => {
                    engines[peer].execute(&format!("DELETE FROM users WHERE id = 'u{id}'"))
                }
                Action::InsertOrder { peer, id, user } => engines[peer].execute(&format!(
                    "INSERT INTO orders VALUES ('o{id}', 'u{user}', 'new')"
                )),
                Action::Sync { a, b } => {
                    if let Some((x, y)) = pair(&mut engines, a, b) {
                        x.sync_with(y);
                    }
                    Ok(())
                }
                Action::Pull { to, from } => {
                    if let Some((x, y)) = pair(&mut engines, to, from) {
                        if to < from {
                            x.sync_from(y)
                        } else {
                            y.sync_from(x)
                        }
                    }
                    Ok(())
                }
            };
        }
        full_sync(&mut engines);
        engines
    }

    fn skews() -> impl Strategy<Value = [i64; 3]> {
        proptest::array::uniform3(-5_000..5_000i64)
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(300))]

        #[test]
        fn tombstone_policy_converges(skews in skews(), actions in prop::collection::vec(action(), 0..50)) {
            let mut engines = run(FkPolicy::Tombstone, skews, &actions);
            if let Err(e) = check_converged(&mut engines) { prop_assert!(false, "{}", e); }
        }

        #[test]
        fn cascade_policy_converges(skews in skews(), actions in prop::collection::vec(action(), 0..50)) {
            let mut engines = run(FkPolicy::Cascade, skews, &actions);
            if let Err(e) = check_converged(&mut engines) { prop_assert!(false, "{}", e); }
        }
    }
}

#[cfg(test)]
mod engine_scenarios {
    use crate::testing::scenario::{assert_convergence, run_reference_scenario};
    use crate::{Engine, FkPolicy};

    fn make_engine(peer: &str) -> Engine {
        let mut e = Engine::with_policy(peer, FkPolicy::Tombstone);
        e.execute(
            "CREATE TABLE users (id TEXT PRIMARY KEY, email TEXT UNIQUE NOT NULL, name TEXT)",
        )
        .unwrap();
        e
    }

    #[test]
    fn repeated_sync_changes_nothing() {
        let mut a = make_engine("A");
        let mut b = make_engine("B");
        a.execute("INSERT INTO users VALUES ('u1', 'alice@x.com', 'Alice')")
            .unwrap();
        b.execute("INSERT INTO users VALUES ('u2', 'bob@x.com', 'Bob')")
            .unwrap();
        a.sync_with(&mut b);
        let before = a.store.clone();
        a.sync_with(&mut b);
        assert_eq!(a.store, before);
        assert_eq!(a.store, b.store);
    }

    #[test]
    fn concurrent_updates_to_different_columns_both_apply() {
        let mut a = make_engine("A");
        let mut b = make_engine("B");
        a.execute("INSERT INTO users VALUES ('u1', 'alice@x.com', 'Alice')")
            .unwrap();
        a.sync_with(&mut b);

        a.execute("UPDATE users SET name = 'Alice Cooper' WHERE id = 'u1'")
            .unwrap();
        b.execute("UPDATE users SET email = 'alice@ex.org' WHERE id = 'u1'")
            .unwrap();
        a.sync_with(&mut b);

        let rows = a.query("SELECT * FROM users WHERE id = 'u1'").unwrap();
        assert_eq!(
            rows,
            b.query("SELECT * FROM users WHERE id = 'u1'").unwrap()
        );
        assert_eq!(rows[0].get_str("name"), Some("Alice Cooper"));
        assert_eq!(rows[0].get_str("email"), Some("alice@ex.org"));
        assert!(
            a.cell_conflicts().is_empty(),
            "different columns are not a conflict"
        );
    }

    #[test]
    fn concurrent_updates_to_the_same_cell_are_reported() {
        let mut a = make_engine("A");
        let mut b = make_engine("B");
        a.execute("INSERT INTO users VALUES ('u1', 'alice@x.com', 'Alice')")
            .unwrap();
        a.sync_with(&mut b);

        a.execute("UPDATE users SET name = 'From A' WHERE id = 'u1'")
            .unwrap();
        b.execute("UPDATE users SET name = 'From B' WHERE id = 'u1'")
            .unwrap();
        a.sync_with(&mut b);

        let conflicts = a.cell_conflicts();
        assert_eq!(conflicts.len(), 1);
        assert_eq!(conflicts[0].values.len(), 2);
        assert_eq!(conflicts, b.cell_conflicts());

        // A later write that has seen both values resolves the conflict.
        a.execute("UPDATE users SET name = 'Resolved' WHERE id = 'u1'")
            .unwrap();
        a.sync_with(&mut b);
        assert!(b.cell_conflicts().is_empty());
        assert_eq!(
            b.query("SELECT * FROM users").unwrap()[0].get_str("name"),
            Some("Resolved")
        );
    }

    #[test]
    fn unique_conflict_has_one_winner_everywhere() {
        let mut a = make_engine("A");
        let mut b = make_engine("B");
        a.execute("INSERT INTO users VALUES ('u1', 'alice@x.com', 'Alice')")
            .unwrap();
        b.execute("INSERT INTO users VALUES ('u2', 'alice@x.com', 'Alice Prime')")
            .unwrap();
        a.sync_with(&mut b);

        for db in [&a, &b] {
            let rows = db.query("SELECT * FROM users").unwrap();
            assert_eq!(rows.len(), 1, "exactly one row keeps alice@x.com");
            assert_eq!(rows[0].get_str("id"), Some("u1"), "the first writer wins");
            assert_eq!(db.hidden_rows().len(), 1, "the loser is kept, hidden");
        }
        assert_eq!(a.store, b.store);
    }

    #[test]
    fn delete_vs_concurrent_update_keeps_the_update_data() {
        let mut a = make_engine("A");
        let mut b = make_engine("B");
        a.execute("INSERT INTO users VALUES ('u1', 'alice@x.com', 'Alice')")
            .unwrap();
        a.sync_with(&mut b);

        a.execute("DELETE FROM users WHERE id = 'u1'").unwrap();
        b.execute("UPDATE users SET name = 'Alice Cooper' WHERE id = 'u1'")
            .unwrap();
        a.sync_with(&mut b);

        assert!(
            a.query("SELECT * FROM users").unwrap().is_empty(),
            "the delete wins visibility"
        );
        let row = &a.store.get_table("users").unwrap().rows["u1"];
        assert_eq!(
            row.read_cell("name"),
            Some(b"Alice Cooper".as_ref()),
            "the update is kept"
        );
        assert_eq!(a.store, b.store);
    }

    #[test]
    fn any_delivery_order_gives_the_same_state() {
        let mut a = make_engine("A");
        let mut b = make_engine("B");
        a.execute("INSERT INTO users VALUES ('u1', 'a@x.com', 'Alice')")
            .unwrap();
        a.sync_with(&mut b);
        a.execute("UPDATE users SET name = 'A2' WHERE id = 'u1'")
            .unwrap();
        b.execute("DELETE FROM users WHERE id = 'u1'").unwrap();
        b.execute("INSERT INTO users VALUES ('u2', 'b@x.com', 'Bob')")
            .unwrap();
        a.sync_with(&mut b);

        let ops: Vec<_> = a.log.iter().map(|e| e.op.clone()).collect();
        let (tables, rows): (Vec<_>, Vec<_>) = ops
            .into_iter()
            .partition(|op| matches!(op, crate::crdt::merge::CrdtOp::CreateTable { .. }));
        let mut forward = crate::storage::row_store::RowStore::new();
        let mut backward = crate::storage::row_store::RowStore::new();
        for op in tables.iter().chain(&rows) {
            forward.apply_op(op);
        }
        for op in tables.iter().chain(rows.iter().rev()) {
            backward.apply_op(op);
        }
        assert_eq!(forward, backward);
    }

    #[test]
    fn reference_scenario() {
        let (a, b, c) = run_reference_scenario();
        assert_convergence(&a, &b, &c);
    }
}
