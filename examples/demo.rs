//! Narrated walk through the reference scenario: three offline peers, a UNIQUE
//! conflict, a delete racing an update and a child insert, then convergence.
//!
//!     cargo run --example demo

use crdtdb::testing::invariants::check_constraints;
use crdtdb::{Engine, FkPolicy};

const SCHEMA: &str = "
    CREATE TABLE users (id TEXT PRIMARY KEY, email TEXT UNIQUE NOT NULL, name TEXT);
    CREATE TABLE orders (id TEXT PRIMARY KEY, user_id TEXT NOT NULL REFERENCES users(id),
                         status TEXT NOT NULL, total_cents INTEGER NOT NULL);
";

fn step(title: &str) {
    println!("\n── {title}");
}

fn run(peer: &mut Engine, sql: &str) {
    println!("  {}> {sql}", peer.peer_id);
    peer.execute(sql).unwrap();
}

fn show(peer: &Engine) {
    for table in ["users", "orders"] {
        for row in peer.query(&format!("SELECT * FROM {table}")).unwrap() {
            println!("  {}.{table}: {}", peer.peer_id, row.to_json());
        }
    }
    for h in peer.hidden_rows() {
        println!(
            "  {} hidden: {}.{} ({:?})",
            peer.peer_id, h.table, h.row_id, h.reason
        );
    }
}

fn main() {
    let mut a = Engine::with_policy("A", FkPolicy::Tombstone);
    let mut b = Engine::with_policy("B", FkPolicy::Tombstone);
    let mut c = Engine::with_policy("C", FkPolicy::Tombstone);
    a.execute(SCHEMA).unwrap();
    b.sync_from(&a);
    c.sync_from(&a);

    step("1. A inserts two users");
    run(
        &mut a,
        "INSERT INTO users VALUES ('u1', 'alice@x.com', 'Alice')",
    );
    run(
        &mut a,
        "INSERT INTO users VALUES ('u2', 'bob@x.com', 'Bob')",
    );

    step("2. B, offline, inserts another user with Alice's email");
    run(
        &mut b,
        "INSERT INTO users VALUES ('u3', 'alice@x.com', 'Alice Prime')",
    );

    step("3. B and C pull from A. On B, u1 held the email first, so u3 is hidden");
    b.sync_from(&a);
    c.sync_from(&a);
    show(&b);

    step("4-7. Concurrent: C deletes u1, A orders for u1 and renames her, B changes her email");
    run(&mut c, "DELETE FROM users WHERE id = 'u1'");
    run(
        &mut a,
        "INSERT INTO orders VALUES ('o1', 'u1', 'pending', 1200)",
    );
    run(
        &mut a,
        "UPDATE users SET name = 'Alice Cooper' WHERE id = 'u1'",
    );
    run(
        &mut b,
        "UPDATE users SET email = 'alice@ex.org' WHERE id = 'u1'",
    );

    step("8. Everyone syncs");
    a.sync_with(&mut b);
    b.sync_with(&mut c);
    c.sync_with(&mut a);
    show(&a);

    let u1 = &a.store.tables["users"].rows["u1"];
    println!(
        "  u1 is deleted (tombstone kept for o1), with both concurrent updates stored: name={:?}, email={:?}",
        String::from_utf8_lossy(u1.read_cell("name").unwrap()),
        String::from_utf8_lossy(u1.read_cell("email").unwrap()),
    );

    step("Result");
    for peer in [&a, &b, &c] {
        check_constraints(peer).unwrap();
        println!("  {} snapshot {}", peer.peer_id, peer.snapshot_hash());
    }
    assert!(a.store == b.store && b.store == c.store);
    println!("  identical state on all three peers; UNIQUE, NOT NULL and foreign keys hold");
}
