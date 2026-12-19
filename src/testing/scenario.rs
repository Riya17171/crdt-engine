//! Reference scenario: three peers, every hard case at once.
//!
//! 1. A inserts u1 (alice@x.com) and u2.
//! 2. B, offline, inserts u3 with the same email: a UNIQUE conflict.
//! 3. C pulls from A. B pulls from A, sees the conflict: u1 held the email
//!    first, so u3 is hidden on B.
//! 4. C deletes u1.
//! 5. A, not having seen the delete, inserts order o1 referencing u1.
//! 6. A updates u1's name, concurrently with the delete.
//! 7. B updates u1's email, concurrently with both. That releases
//!    alice@x.com, so u3 is no longer in conflict.
//! 8. Everyone syncs until nothing changes.
//!
//! Expected result on every peer:
//! - visible users: u2 and u3 (u3 keeps alice@x.com, now uncontested);
//! - u1 is deleted, kept as a tombstone, with both concurrent updates stored
//!   in its cells (name 'Alice Cooper', email 'alice@ex.org');
//! - o1 is visible and references the tombstoned u1 (tombstone FK policy).

use crate::api::engine::Engine;
use crate::constraints::fk_resolution::FkPolicy;
use crate::testing::invariants::check_constraints;

const SCHEMA_SQL: &str = "
CREATE TABLE users (
    id    TEXT PRIMARY KEY,
    email TEXT UNIQUE NOT NULL,
    name  TEXT
);
CREATE TABLE orders (
    id          TEXT PRIMARY KEY,
    user_id     TEXT NOT NULL REFERENCES users(id),
    status      TEXT NOT NULL,
    total_cents INTEGER NOT NULL
);
";

pub fn run_reference_scenario() -> (Engine, Engine, Engine) {
    let mut a = Engine::with_policy("A", FkPolicy::Tombstone);
    let mut b = Engine::with_policy("B", FkPolicy::Tombstone);
    let mut c = Engine::with_policy("C", FkPolicy::Tombstone);
    for peer in [&mut a, &mut b, &mut c] {
        peer.execute(SCHEMA_SQL).unwrap();
    }

    // 1
    a.execute("INSERT INTO users VALUES ('u1', 'alice@x.com', 'Alice')")
        .unwrap();
    a.execute("INSERT INTO users VALUES ('u2', 'bob@x.com', 'Bob')")
        .unwrap();
    // 2
    b.execute("INSERT INTO users VALUES ('u3', 'alice@x.com', 'Alice Prime')")
        .unwrap();
    // 3
    c.sync_from(&a);
    assert_eq!(c.query("SELECT * FROM users").unwrap().len(), 2);
    b.sync_from(&a);
    let on_b: Vec<_> = b.query("SELECT * FROM users").unwrap();
    assert_eq!(
        on_b.len(),
        2,
        "u3 is hidden on B while u1 holds alice@x.com"
    );
    assert_eq!(b.hidden_rows()[0].row_id, "u3");
    // 4
    c.execute("DELETE FROM users WHERE id = 'u1'").unwrap();
    // 5
    a.execute("INSERT INTO orders VALUES ('o1', 'u1', 'pending', 1200)")
        .unwrap();
    // 6
    a.execute("UPDATE users SET name = 'Alice Cooper' WHERE id = 'u1'")
        .unwrap();
    // 7
    b.execute("UPDATE users SET email = 'alice@ex.org' WHERE id = 'u1'")
        .unwrap();
    // 8
    sync_until_quiescent(&mut a, &mut b, &mut c);

    (a, b, c)
}

/// Sync all three pairs in rounds until no op moves.
pub fn sync_until_quiescent(a: &mut Engine, b: &mut Engine, c: &mut Engine) {
    loop {
        let before = (a.log.len(), b.log.len(), c.log.len());
        a.sync_with(b);
        b.sync_with(c);
        c.sync_with(a);
        if (a.log.len(), b.log.len(), c.log.len()) == before {
            return;
        }
    }
}

pub fn assert_convergence(a: &Engine, b: &Engine, c: &Engine) {
    assert_eq!(a.store, b.store, "A and B must have identical state");
    assert_eq!(b.store, c.store, "B and C must have identical state");
    assert_eq!(a.snapshot_hash(), c.snapshot_hash());
    for peer in [a, b, c] {
        check_constraints(peer).unwrap();
    }

    let ids = |sql: &str| -> Vec<String> {
        a.query(sql)
            .unwrap()
            .iter()
            .map(|r| r.get_str("id").unwrap().to_string())
            .collect()
    };
    assert_eq!(ids("SELECT * FROM users"), ["u2", "u3"]);
    assert_eq!(ids("SELECT * FROM orders"), ["o1"]);
    assert!(
        a.hidden_rows().is_empty(),
        "u3 is uncontested once u1 gave up the email"
    );

    let users = a.store.get_table("users").unwrap();
    assert!(users.membership.rows["u1"].is_tombstoned());
    let u1 = &users.rows["u1"];
    assert_eq!(u1.read_cell("name"), Some(b"Alice Cooper".as_ref()));
    assert_eq!(u1.read_cell("email"), Some(b"alice@ex.org".as_ref()));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reference_scenario_converges_to_the_expected_state() {
        let (a, b, c) = run_reference_scenario();
        assert_convergence(&a, &b, &c);
    }

    #[test]
    fn re_sync_changes_nothing() {
        let (mut a, mut b, mut c) = run_reference_scenario();
        let before = a.store.clone();
        sync_until_quiescent(&mut a, &mut b, &mut c);
        assert_eq!(a.store, before);
    }
}
