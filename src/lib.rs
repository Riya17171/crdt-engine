//! CRDTdb: an embedded SQL database that replicates between peers with CRDTs.
//!
//! Every peer accepts reads and writes while offline. Peers exchange the
//! operations the other is missing, and any two peers that have the same set
//! of operations end up with identical state, whatever order the operations
//! arrived in.
//!
//! ## Design
//!
//! - **Op-log** (`storage::op_log`): the source of truth. Each operation has
//!   a unique Hybrid Logical Clock timestamp and carries its writer's
//!   **causal context**, a version vector of every operation the writer had
//!   seen (`crdt::clocks`).
//! - **Rows** (`crdt::orset`): an add-wins observed-remove map. A delete
//!   removes only the inserts in its causal context, so an insert the deleter
//!   had not seen survives.
//! - **Cells** (`crdt::mv_register`): multi-value registers. A write replaces
//!   only the values in its causal context; concurrent writes are all kept
//!   (`Engine::cell_conflicts`) and reads return the one with the largest HLC.
//! - **Constraints** (`constraints::derived`): UNIQUE and CASCADE cannot be
//!   enforced across offline peers, so they are evaluated on the converged
//!   state, as a pure function of it. A UNIQUE conflict keeps the row that has
//!   held the value longest and hides the others without deleting them
//!   (`Engine::hidden_rows`).
//! - **Sync** (`sync::anti_entropy`): peers swap frontiers (version vectors)
//!   and send what the other lacks. Duplicate, reordered and partial
//!   deliveries are all safe.
//! - **Durability** (`storage::durable`): an append-only, checksummed log file
//!   per peer, fsynced per statement and replayed on open.
//! - **Snapshot hash** (`storage::snapshots`): a deterministic BLAKE3 hash of
//!   the visible state, for checking convergence.

pub mod api;
pub mod constraints;
pub mod crdt;
pub mod index;
pub mod sql;
pub mod storage;
pub mod sync;
pub mod testing;

pub use api::engine::{CellConflict, Engine, HiddenRow};
pub use constraints::fk_resolution::FkPolicy;
