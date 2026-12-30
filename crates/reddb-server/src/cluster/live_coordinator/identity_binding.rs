//! Durable per-node cluster identity binding (`cluster-identity.json`, ADR 0089).
//!
//! Binds a data node's `primary_replica_root` on first boot to its immutable
//! `(cluster_id, node_id, ClusterMemberKind::Data, entity_id_node_tag)` record
//! and verifies it fail-closed on every subsequent restart. Preserving the
//! persisted `entity_id_node_tag` prevents `EntityId` prefix shifts when the
//! cluster peer list changes across restarts.

use std::path::Path;
use std::sync::atomic::Ordering;

use reddb_file::{
    bind_or_verify_cluster_identity, primary_replica_root, ClusterMemberKind,
    ClusterNodeIdentityRecord,
};

use super::LiveClusterCoordinator;

impl LiveClusterCoordinator {
    /// Bind or verify this node's durable `cluster-identity.json` under
    /// `primary_replica_root(data_path)` and pin the returned
    /// `entity_id_node_tag` for the lifetime of this coordinator.
    pub fn bind_durable_identity(
        &self,
        data_path: &Path,
    ) -> Result<ClusterNodeIdentityRecord, String> {
        let root = primary_replica_root(data_path);
        let initial_tag = self.config.entity_id_node_tag();
        let failure_domains = self.failure_domains.read().labels_for(&self.config.node_id);
        let candidate = ClusterNodeIdentityRecord::new(
            self.cluster_id.as_str(),
            &self.config.node_id,
            initial_tag,
            ClusterMemberKind::Data,
            failure_domains,
        );
        let bound = bind_or_verify_cluster_identity(&root, &candidate).map_err(|err| {
            format!(
                "cluster identity binding failed at {}: {err}",
                root.display()
            )
        })?;
        assert!(
            bound.entity_id_node_tag >= 1,
            "invariant: bound entity_id_node_tag must be non-zero"
        );
        self.pinned_entity_id_node_tag
            .store(bound.entity_id_node_tag, Ordering::Release);
        let _ = self.bound_identity.set(bound.clone());
        Ok(bound)
    }

    /// Return the pinned durable `entity_id_node_tag` when bound on disk, or
    /// fall back to the deterministic `ClusterConfig::entity_id_node_tag()` for
    /// ephemeral in-memory runtimes.
    pub fn effective_entity_id_node_tag(&self) -> u16 {
        let pinned = self.pinned_entity_id_node_tag.load(Ordering::Acquire);
        if pinned != 0 {
            pinned
        } else {
            self.config.entity_id_node_tag()
        }
    }

    /// Return the bound durable identity record if this coordinator has bound
    /// a persistent data directory.
    pub fn bound_identity(&self) -> Option<&ClusterNodeIdentityRecord> {
        self.bound_identity.get()
    }
}
