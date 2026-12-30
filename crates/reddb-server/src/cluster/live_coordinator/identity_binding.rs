use std::path::Path;
use std::sync::atomic::Ordering;

use reddb_file::{
    bind_or_verify_cluster_identity, primary_replica_root, ClusterMemberKind,
    ClusterNodeIdentityRecord,
};

use super::LiveClusterCoordinator;

impl LiveClusterCoordinator {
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

    pub fn effective_entity_id_node_tag(&self) -> u16 {
        let pinned = self.pinned_entity_id_node_tag.load(Ordering::Acquire);
        if pinned != 0 {
            pinned
        } else {
            self.config.entity_id_node_tag()
        }
    }

    pub fn bound_identity(&self) -> Option<&ClusterNodeIdentityRecord> {
        self.bound_identity.get()
    }
}
