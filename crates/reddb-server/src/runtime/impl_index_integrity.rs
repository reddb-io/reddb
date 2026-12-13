use super::*;

/// A derived checkpoint index which does not match its authoritative source.
#[derive(Debug)]
pub struct IndexIntegrityFinding {
    pub index: String,
    pub reason: String,
}

impl RedDBRuntime {
    /// Verify HASH/BTREE checkpoint postings against persisted source rows.
    ///
    /// This explicit, potentially expensive pass does not modify data or repair
    /// indexes. It checks the checkpoint generation, not uncheckpointed WAL or
    /// resident index overlays, and does not replace the offline physical scrub.
    /// Other index methods are rejected rather than reported as verified.
    pub fn verify_persisted_indexes(
        &self,
        collection: &str,
    ) -> RedDBResult<Vec<IndexIntegrityFinding>> {
        use super::index_store::IndexMethodKind;
        let topology = self.index_store_ref().collection_topology_lock(collection);
        let _topology = topology.read();
        let indexes = self.index_store_ref().list_indices(collection);
        let store = self.db().store();
        let manager = store
            .get_collection(collection)
            .ok_or_else(|| RedDBError::NotFound(collection.into()))?;
        reject_if!(
            !store.is_paged()
                || store.config().resident_memory_bytes_max.is_none()
                || indexes.iter().any(|index| {
                    !matches!(index.method, IndexMethodKind::Hash | IndexMethodKind::BTree)
                }),
            InvalidOperation,
            "persisted index verification requires disk-resident paged HASH/BTREE indexes"
        );
        let (_scratch, limit_bytes) = self.reserve_index_scan(&manager)?;
        let mut findings = Vec::new();
        for index in indexes {
            let mut names = vec![index.name.clone()];
            if index.method == IndexMethodKind::BTree && (index.columns.len() == 1 || index.unique)
            {
                names.push(super::paged_btree_index::equality_storage_name(&index.name));
            }
            for name in names {
                if let Some(reason) =
                    store.verify_persisted_secondary_index(collection, &name, limit_bytes)?
                {
                    findings.push(IndexIntegrityFinding {
                        index: index.name.clone(),
                        reason: format!("{name:?}: {reason}"),
                    });
                }
            }
        }
        Ok(findings)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn logically_missing_posting_is_detected_even_with_valid_generation_proofs() {
        use crate::storage::unified::store::secondary_index::checkpoint_secondary_indices_without_entity;
        for method in ["HASH", "BTREE"] {
            let dir = tempfile::tempdir().expect("fixture");
            let path = dir.path().join("source.rdb");
            let open = || {
                RedDBRuntime::with_options(
                    crate::api::RedDBOptions::persistent(&path)
                        .with_memory_budget(64 * 1024 * 1024)
                        .with_bounded_disk_residency(true),
                )
                .expect("open fixture")
            };
            let create = format!("CREATE INDEX by_org ON records (org_id) USING {method}");
            {
                let rt = open();
                rt.execute_query("CREATE TABLE records (org_id TEXT)")
                    .expect("create table");
                rt.execute_query(&create).expect("create index");
                let page = rt
                    .execute_query("INSERT INTO records (org_id) VALUES ('a'), ('b') RETURNING rid")
                    .expect("insert rows");
                let Some(Value::UnsignedInteger(id)) = page.result.records[0].get("rid") else {
                    panic!("missing physical row ID")
                };
                rt.checkpoint().expect("publish seed");
                rt.db()
                    .store()
                    .rebuild_secondary_indices_on_next_checkpoint("records", &["by_org"]);
                let _skip = checkpoint_secondary_indices_without_entity("records", *id);
                rt.checkpoint().expect("publish incomplete index");
                rt.graceful_shutdown(false).expect("close fixture");
            }
            let physical = crate::storage::compact::scrub_paged(&path).expect("physical scrub");
            assert!(physical.trees.findings.is_empty() && physical.assets_verified);
            let rt = open();
            let findings = rt
                .verify_persisted_indexes("records")
                .expect("logical scrub");
            assert_eq!(findings.len(), 1, "{method}: {findings:?}");
            assert_eq!(findings[0].index, "by_org");
            assert!(
                findings[0].reason.contains("missing or invalid posting"),
                "{findings:?}"
            );
            rt.execute_query("DROP INDEX by_org ON records")
                .expect("discard index");
            rt.execute_query(&create).expect("rebuild");
            rt.checkpoint().expect("publish repair");
            assert!(rt
                .verify_persisted_indexes("records")
                .expect("verify repair")
                .is_empty());
            rt.graceful_shutdown(false)
                .expect("close repaired database");
            drop(rt);
            assert!(open()
                .verify_persisted_indexes("records")
                .expect("verify after reopen")
                .is_empty());
        }
    }

    #[test]
    fn resident_serverless_indexes_reject_physical_projection_verification() {
        let directory = tempfile::tempdir().expect("serverless index fixture");
        let options = crate::api::RedDBOptions::persistent(directory.path().join("index.rdb"))
            .with_memory_budget(64 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::Serverless.selection(),
            )
            .expect("serverless profile");
        let runtime = RedDBRuntime::with_options(options).expect("serverless runtime");
        runtime
            .execute_query("CREATE TABLE records (id INTEGER)")
            .expect("create table");
        runtime
            .execute_query("CREATE INDEX records_id ON records (id) USING HASH")
            .expect("create index");

        let error = runtime
            .verify_persisted_indexes("records")
            .expect_err("resident index has no physical projection to verify");
        assert!(error.to_string().contains(
            "persisted index verification requires disk-resident paged HASH/BTREE indexes"
        ));
    }
}
