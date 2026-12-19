//! Randomized chaos runs, driven by a seed.
//!
//! Each seed picks 2-4 peers, a clock skew of up to ±5 s per peer, and 20-60
//! random actions: inserts, updates (including to UNIQUE values), deletes,
//! orders referencing users, and pairwise syncs between random peers, which
//! act as partitions and reconnections. Then everyone syncs fully and
//! `invariants::check_converged` must pass: identical full state on every
//! peer, incremental state equal to a replay of the log, and UNIQUE, NOT NULL
//! and foreign keys holding.
//!
//! A failing seed is printed, so it can be rerun alone with `run_chaos_seed`.

use crate::api::engine::Engine;
use crate::constraints::fk_resolution::FkPolicy;
use crate::testing::invariants::{check_converged, full_sync};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

const SCHEMA: &str = "
CREATE TABLE users (id TEXT PRIMARY KEY, email TEXT UNIQUE NOT NULL, name TEXT);
CREATE TABLE orders (id TEXT PRIMARY KEY, user_id TEXT NOT NULL REFERENCES users(id), status TEXT NOT NULL, total_cents INTEGER NOT NULL);
";

#[derive(Debug, Clone)]
#[allow(dead_code)]
enum TestOp {
    Insert {
        table: String,
        id: String,
        email: Option<String>,
        name: Option<String>,
    },
    Update {
        table: String,
        id: String,
        field: String,
        value: String,
    },
    Delete {
        table: String,
        id: String,
    },
    InsertOrder {
        id: String,
        user_id: String,
        status: String,
    },
    Sync {
        from_peer: usize,
        to_peer: usize,
    },
}

fn generate_ops(rng: &mut StdRng, num_peers: usize, num_ops: usize) -> Vec<(usize, TestOp)> {
    let mut ops = Vec::new();
    let emails = ["a@x.com", "b@x.com", "c@x.com", "d@x.com"];
    let names = ["Alice", "Bob", "Carol", "Dave"];
    let statuses = ["pending", "shipped", "cancelled"];

    for _ in 0..num_ops {
        let peer = rng.gen_range(0..num_peers);
        let op_type = rng.gen_range(0..6u32);

        let op = match op_type {
            0 => {
                let id = format!("u{}", rng.gen_range(1..=5));
                let email = emails[rng.gen_range(0..emails.len())];
                let name = names[rng.gen_range(0..names.len())];
                TestOp::Insert {
                    table: "users".into(),
                    id,
                    email: Some(email.to_string()),
                    name: Some(name.to_string()),
                }
            }
            1 => {
                let id = format!("u{}", rng.gen_range(1..=5));
                let field = if rng.gen_bool(0.5) { "name" } else { "email" };
                let value = if field == "name" {
                    names[rng.gen_range(0..names.len())].to_string()
                } else {
                    emails[rng.gen_range(0..emails.len())].to_string()
                };
                TestOp::Update {
                    table: "users".into(),
                    id,
                    field: field.to_string(),
                    value,
                }
            }
            2 => {
                let id = format!("u{}", rng.gen_range(1..=5));
                TestOp::Delete {
                    table: "users".into(),
                    id,
                }
            }
            3 => {
                let order_id = format!("o{}", rng.gen_range(1..=10));
                let user_id = format!("u{}", rng.gen_range(1..=5));
                let status = statuses[rng.gen_range(0..statuses.len())];
                TestOp::InsertOrder {
                    id: order_id,
                    user_id,
                    status: status.to_string(),
                }
            }
            4 | 5 => {
                let from = rng.gen_range(0..num_peers);
                let to = (from + 1 + rng.gen_range(0..num_peers - 1)) % num_peers;
                TestOp::Sync {
                    from_peer: from,
                    to_peer: to,
                }
            }
            _ => unreachable!(),
        };

        ops.push((peer, op));
    }
    ops
}

/// Run one seed. Returns an error describing the first broken invariant.
pub fn run_chaos_seed(seed: u64) -> Result<(), String> {
    run_chaos_seed_with_policy(seed, FkPolicy::Tombstone)
}

pub fn run_chaos_seed_with_policy(seed: u64, policy: FkPolicy) -> Result<(), String> {
    let mut rng = StdRng::seed_from_u64(seed);
    let num_peers = rng.gen_range(2..=4usize);
    let num_ops = rng.gen_range(20..=60usize);

    let mut engines: Vec<Engine> = (0..num_peers)
        .map(|i| Engine::with_clock_skew(&format!("P{i}"), policy, rng.gen_range(-5_000..=5_000)))
        .collect();
    // One peer creates the schema; the others receive it.
    engines[0]
        .execute(SCHEMA)
        .map_err(|e| format!("schema: {e}"))?;
    full_sync(&mut engines);

    for (peer, op) in generate_ops(&mut rng, num_peers, num_ops) {
        // Local constraint violations are expected and ignored.
        let _ = match op {
            TestOp::Insert {
                id, email, name, ..
            } => engines[peer].execute(&format!(
                "INSERT INTO users VALUES ('{}', '{}', '{}')",
                id,
                email.as_deref().unwrap_or("nomail@x.com"),
                name.as_deref().unwrap_or("Unknown")
            )),
            TestOp::Update {
                id, field, value, ..
            } => engines[peer].execute(&format!(
                "UPDATE users SET {field} = '{value}' WHERE id = '{id}'"
            )),
            TestOp::Delete { id, .. } => {
                engines[peer].execute(&format!("DELETE FROM users WHERE id = '{id}'"))
            }
            TestOp::InsertOrder {
                id,
                user_id,
                status,
            } => engines[peer].execute(&format!(
                "INSERT INTO orders VALUES ('{id}', '{user_id}', '{status}', 0)"
            )),
            TestOp::Sync { from_peer, to_peer } => {
                let (lo, hi) = (from_peer.min(to_peer), from_peer.max(to_peer));
                let (left, right) = engines.split_at_mut(hi);
                left[lo].sync_with(&mut right[0]);
                Ok(())
            }
        };
    }

    full_sync(&mut engines);
    check_converged(&mut engines).map_err(|e| format!("seed {seed}: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run_seeds(seeds: impl Iterator<Item = u64>, policy: FkPolicy) {
        let failures: Vec<String> = seeds
            .filter_map(|seed| run_chaos_seed_with_policy(seed, policy).err())
            .collect();
        assert!(
            failures.is_empty(),
            "{} seeds failed:\n{}",
            failures.len(),
            failures.join("\n")
        );
    }

    #[test]
    fn chaos_500_seeds_tombstone() {
        run_seeds(0..500, FkPolicy::Tombstone);
    }

    #[test]
    fn chaos_500_seeds_cascade() {
        run_seeds(1_000..1_500, FkPolicy::Cascade);
    }

    #[test]
    fn chaos_extreme_seeds() {
        run_seeds(
            [42, 137, 271, 314, 999, u64::MAX, u64::MAX / 2].into_iter(),
            FkPolicy::Tombstone,
        );
    }
}
