# CRDTdb

[![CI](https://github.com/Riya17171/crdt-engine/actions/workflows/ci.yml/badge.svg)](https://github.com/Riya17171/crdt-engine/actions/workflows/ci.yml)

An embedded SQL database in Rust that replicates between peers using CRDTs.
Every peer accepts reads and writes while offline. When peers reconnect they
exchange the operations the other is missing, and any two peers holding the
same set of operations end up with identical state, whatever order the
operations arrived in. Relational constraints (UNIQUE, NOT NULL, foreign keys)
still hold on the converged state.

```rust
use crdtdb::Engine;

let mut a = Engine::new("A");
let mut b = Engine::new("B");
a.execute("CREATE TABLE users (id TEXT PRIMARY KEY, email TEXT UNIQUE NOT NULL)")?;
b.sync_from(&a);

// Both peers are offline and claim the same email.
a.execute("INSERT INTO users VALUES ('u1', 'alice@x.com')")?;
b.execute("INSERT INTO users VALUES ('u2', 'alice@x.com')")?;

a.sync_with(&mut b);
assert_eq!(a.snapshot_hash(), b.snapshot_hash());
assert_eq!(a.query("SELECT * FROM users")?.len(), 1);   // u1 claimed it first
assert_eq!(a.hidden_rows()[0].row_id, "u2");            // u2 is kept, hidden
```

## Run it

```bash
cargo test                      # 119 tests, including property and chaos tests
cargo run --example demo        # narrated 3-peer scenario
scripts/cluster.sh              # 3 daemons over HTTP: partition, conflict, heal, restart
docker compose up --build       # the same 3 peers in containers, ports 8080-8082
```

## How it works

**Op-log and clocks.** Every write becomes an operation with a unique
[Hybrid Logical Clock](https://cse.buffalo.edu/tech-reports/2014-04.pdf)
timestamp. Each operation also carries its writer's **causal context**: a
version vector saying which operations the writer had already seen. Sync always
transfers whole per-peer prefixes of the log, so that vector is exact.

**Rows: add-wins observed-remove map.** An insert adds a token to the row. A
delete removes exactly the tokens in its causal context. An insert the deleter
had not seen survives, so a row re-inserted on one peer while another peer
deletes it stays.

**Cells: multi-value registers.** A write replaces exactly the values in its
causal context. Writes made without seeing each other are all kept. Reads return
the one with the largest HLC, so every peer reads the same value, and
`Engine::cell_conflicts()` lists cells that hold more than one.

Both structures are join-semilattices: merging is commutative, associative and
idempotent, and applying operations in any order gives the same state.

**Constraints on the converged state.** A CRDT cannot stop two offline peers
from claiming the same UNIQUE value. Both writes are kept, and a deterministic
pass over the converged rows decides what SELECT shows:

- **UNIQUE**: the row that has held the value longest (smallest HLC of the
  write that set it, ties broken by row id) wins. The others are hidden but keep
  their data, appear in `Engine::hidden_rows()`, and reappear by themselves if
  the winner gives the value up. NULLs never conflict.
- **Foreign keys**: with the default `Tombstone` policy a deleted parent is kept
  as a tombstone, so a child inserted concurrently never dangles. With
  `Cascade`, children of a deleted parent are hidden, including children added
  concurrently and whole chains.

The pass reads only CRDT state, so every peer with the same operations hides
the same rows, and nothing extra needs replicating. Local writes are checked
like in any SQL database: a statement that would break a constraint on this
peer is rejected.

**Sync.** Peers exchange frontiers (version vectors) and send each other the
operations not covered, sorted by HLC. Duplicates, reordering, cut-off batches
and multi-hop relays (A → B → C) are all safe.

**Durability.** `Engine::open(dir, ..)` keeps an append-only log file per
peer: length-prefixed, BLAKE3-checksummed records, fsynced once per statement or
sync batch. On open, a torn or corrupted tail is truncated and the log is
replayed. If an fsync fails the process stops rather than continue in an
unknown state.

| Concurrent writes | Result on every peer |
|---|---|
| Two peers update different columns of a row | both updates apply |
| Two peers update the same cell | both values kept; reads return the larger HLC; reported as a conflict |
| Delete vs update of the same row | row is deleted; the update's data is kept in the tombstone |
| Delete vs insert of the same row | row exists (add-wins) |
| Two rows claim the same UNIQUE value | the first claimant wins; the other is hidden, not lost |
| Parent deleted while a child is inserted | Tombstone: child stays. Cascade: child hidden |

## Testing

| Suite | What it checks |
|---|---|
| Property tests (`proptest`) | 1,500 random histories of the row and cell CRDTs on 3 replicas: merge laws and convergence. 600 random SQL histories on 3 engines with clocks skewed by up to ±5 s, under both FK policies |
| Chaos runs | 1,000 seeded runs: 2-4 peers, ±5 s clock skew, random writes and partial syncs |
| Convergence checks used by both | identical full state on every peer (not just the hash), incremental state equal to a replay of the log, UNIQUE / NOT NULL / foreign keys hold |
| Scenario and adversarial tests | 10-peer UNIQUE storm, delete/update/re-insert races, multi-hop sync, restart from disk, torn and corrupted log files |
| `scripts/cluster.sh` (in CI) | 3 daemon processes over HTTP: partition, conflicting writes, heal, restart |

To check the tests catch real bugs, I re-introduced bugs one at a time. Six of
seven made tests fail. The seventh (the causal context of a second op on the
same row within one statement) cannot change any result, because the planner
never emits two ops for one row in a statement.

### Bugs fixed

The first version of this project failed 4 of its own tests. These were the
bugs, each reproduced on the original code and now covered by a test in
[`src/testing/regressions.rs`](src/testing/regressions.rs):

1. **UNIQUE violated after convergence.** Uniqueness lived in a separate
   reservation log that drifted from the rows; a row taking back an old email
   ended up sharing it with another row. Fixed by evaluating UNIQUE on the rows
   themselves.
2. **Deletes undone by clock skew.** Sync never advanced the receiver's clock,
   so a peer with a slow clock stamped its delete before the insert it deleted,
   and the row came back. Fixed by causal contexts (and the clock now observes
   received ops).
3. **False conflicts.** A value overwritten by another peer that had seen it
   was still reported as a concurrent value.
4. **Lost inserts.** A delete removed inserts its writer had never seen, despite
   the documented add-wins semantics.
5. **NOT NULL broken.** UNIQUE losers were resolved by setting their column to
   NULL, in a NOT NULL column.
6. **Wrong numeric comparisons.** Integers were compared as little-endian bytes,
   so `WHERE n > 100` missed 256. Now encoded order-preserving.
7. **DEFAULT ignored**, and **negative literals stored as NULL**.
8. **WHERE clauses silently matching nothing.** `>=`, `<=` and parameters fell
   back to a filter that matched no rows, so `DELETE ... WHERE n >= 5` did
   nothing. Unsupported expressions are now errors, and bare `?` parameters bind
   in order.

## Performance

Criterion benchmarks (`cargo bench`), one laptop, before → after the fixes:

| Benchmark | Original | Now |
|---|---|---|
| 10,000 sequential INSERT statements | 372 ms | 74.5 ms |
| 1,000 inserts on each of 2 peers, then sync | 46.3 ms | 18.8 ms |

The original checked every append against the whole log (quadratic) and replayed
the entire log on every sync. Operations are now identified by their HLC, and
sync applies only the new ones.

## HTTP daemon

`cargo run --bin crdtdb-daemon` with `PEER_ID` (unique per node), `BIND_ADDR`,
`DB_PATH`, `PEERS` (comma-separated URLs), `SYNC_INTERVAL_MS`, `FK_POLICY`.

| Endpoint | |
|---|---|
| `POST /sql` `{"stmt": "...", "params": [...]}` | run a statement; SELECT returns typed JSON rows |
| `GET /status` | peer id, snapshot hash, op count, frontier, conflict counts |
| `GET /conflicts` | hidden rows and cells with concurrent values |
| `POST /sync/pull` `{"frontier": ...}` | the ops the caller is missing |
| `POST /sync/now` | pull from every peer now |
| `POST /admin/offline`, `/admin/online` | simulate a partition |

## Limitations

- **The log is never compacted.** Garbage-collecting it needs causal stability
  (knowing every peer has seen an op), which is not implemented.
- **Sync scans the sender's log** to find missing ops: fine at this scale, not at
  millions of ops. Every peer holds the full dataset.
- **SQL subset**: single-table SELECT with WHERE (comparisons, AND, OR, IS NULL)
  and ORDER BY. No joins, aggregates, ALTER TABLE or multi-statement transactions.
  Foreign keys must reference the parent's primary key.
- **Hidden UNIQUE losers can't be edited through SQL**; they are listed by
  `hidden_rows()` and come back if the winner's value changes.
- **Clock skew decides concurrent conflicts**: a peer with a fast clock wins
  more same-cell conflicts and loses more UNIQUE claims. Correctness does not
  depend on clocks.
- **The daemon has no authentication or TLS.** Peer ids must be unique and never
  reused after losing a data directory.
- Durability is tested with truncated and corrupted files, not with power loss.
  Networking has been tested with local processes, not across machines.

## Layout

```
src/crdt/        clocks (HLC, version vectors), OR-map, MV-register, op format
src/storage/     op-log, durable log file, row store, snapshot hash
src/constraints/ derived UNIQUE / cascade pass, FK policies
src/sql/         parser (sqlparser), planner, executor
src/sync/        anti-entropy protocol
src/api/         the Engine
src/bin/         HTTP daemon
src/testing/     property, chaos, adversarial, scenario and regression tests
```

MIT licensed.
