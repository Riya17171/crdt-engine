//! Foreign key policies.
//!
//! The policy is set per engine. A local INSERT whose foreign key points at a
//! parent that does not exist is rejected. What happens when a parent is
//! deleted, possibly while another peer is adding children to it offline,
//! depends on the policy:
//!
//! - `Tombstone` (default): the deleted parent is kept as a tombstone. It is
//!   hidden from SELECT, but children may still reference it, so no child is
//!   ever left dangling.
//! - `Cascade`: children of a deleted parent are hidden, including children
//!   another peer added concurrently. This is computed on the converged state
//!   by [`crate::constraints::derived`], so every peer agrees.
//! - `Orphan`: nothing happens; children may point at missing parents.

use crate::storage::row_store::RowStore;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FkPolicy {
    #[default]
    Tombstone,
    Cascade,
    Orphan,
}

pub struct FkResolver {
    pub policy: FkPolicy,
}

impl FkResolver {
    pub fn new(policy: FkPolicy) -> Self {
        Self { policy }
    }

    /// Check a local insert's foreign key value against the parent table.
    pub fn validate_insert(
        &self,
        store: &RowStore,
        child_fk_value: &str,
        parent_table: &str,
    ) -> Result<(), String> {
        let parent = store
            .get_table(parent_table)
            .ok_or_else(|| format!("referenced table '{}' does not exist", parent_table))?;
        let ok = match self.policy {
            FkPolicy::Tombstone => parent.exists_for_fk(child_fk_value),
            FkPolicy::Cascade => parent.is_visible(child_fk_value),
            FkPolicy::Orphan => true,
        };
        if ok {
            Ok(())
        } else {
            Err(format!(
                "parent '{}' not found in '{}'",
                child_fk_value, parent_table
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crdt::{
        clocks::HlcTimestamp,
        merge::{ColumnDef, ColumnType, TableSchema},
    };
    use crate::storage::row_store::RowStore;

    fn ts(wall: u64, peer: &str) -> HlcTimestamp {
        HlcTimestamp::new(wall, 0, peer)
    }
    fn cell(col: &str, val: &str) -> (String, Option<Vec<u8>>) {
        (col.to_string(), Some(val.as_bytes().to_vec()))
    }

    fn users_schema() -> TableSchema {
        TableSchema {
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
        }
    }

    #[test]
    fn tombstone_parent_still_fk_valid() {
        let resolver = FkResolver::new(FkPolicy::Tombstone);
        let mut store = RowStore::new();
        store.create_table(users_schema());
        store.tables.get_mut("users").unwrap().insert_row(
            "u1",
            &ts(100, "A"),
            vec![cell("name", "Alice")],
        );
        store
            .tables
            .get_mut("users")
            .unwrap()
            .delete_row("u1", &ts(200, "A"), true); // tombstoned

        // FK validation: u1 is tombstoned but still FK-valid
        let result = resolver.validate_insert(&store, "u1", "users");
        assert!(result.is_ok(), "Tombstoned parent is still FK-valid");
    }

    #[test]
    fn orphan_policy_allows_missing_parent() {
        let resolver = FkResolver::new(FkPolicy::Orphan);
        let mut store = RowStore::new();
        store.create_table(users_schema());

        let result = resolver.validate_insert(&store, "u999", "users");
        assert!(result.is_ok(), "Orphan policy allows missing parents");
    }

    #[test]
    fn cascade_rejects_insert_under_deleted_parent() {
        let resolver = FkResolver::new(FkPolicy::Cascade);
        let mut store = RowStore::new();
        store.create_table(users_schema());
        let users = store.tables.get_mut("users").unwrap();
        users.insert_row("u1", &ts(100, "A"), vec![cell("name", "Alice")]);
        users.delete_row("u1", &ts(200, "A"), false);
        assert!(resolver.validate_insert(&store, "u1", "users").is_err());
    }
}
