use super::*;

pub(super) struct Catalog {
    pub header: f::NativePagedMetadataHeader,
    pub roots: Vec<f::NativePagedCollectionRoot>,
    references: Vec<f::NativePagedCrossRef>,
    epoch: Option<u64>,
    retired_roots: Vec<u32>,
    deferred_pages: Vec<u32>,
    pub resume: Option<f::native_resume::CatalogResume>,
    proofs: Option<Arc<f::page_proof::CatalogProofs>>,
}
impl Catalog {
    pub fn has_cross_references(&self) -> bool {
        !self.references.is_empty()
    }
    pub fn read(source: &Source) -> Result<Self> {
        let reference = source.manifest_reference;
        let root = if reference.page_id == 0 {
            1
        } else {
            reference.page_id
        };
        if root >= FIRST_ALLOCATABLE_PAGE {
            source.claim(root)?;
        }
        let page = source.raw_page(root, true)?;
        let mut digest = f::page_proof::CatalogDigest::default();
        digest.add_page(page.as_bytes());
        ensure(
            page.page_type()? == PageType::Header,
            "invalid catalog page",
        )?;
        let mut data = page.content().to_vec();
        if let Some(header) = f::decode_native_metadata_overflow_header(&data)? {
            let total = header.total_payload_bytes as usize;
            ensure(
                total > 0 && total <= 64 * 1024 * 1024,
                "catalog exceeds compaction memory budget",
            )?;
            let first = total.min(data.len() - 16);
            let mut payload = data[16..16 + first].to_vec();
            let mut next = header.next_overflow_page_id;
            while next != 0 {
                source.claim(next)?;
                let page = source.raw_page(next, true)?;
                digest.add_page(page.as_bytes());
                ensure(
                    page.page_type()? == PageType::Overflow,
                    "invalid catalog continuation",
                )?;
                let continuation =
                    f::decode_native_metadata_overflow_continuation_header(page.content())?;
                let length = continuation.chunk_bytes as usize;
                ensure(
                    length > 0
                        && length <= PAGE_SIZE - HEADER_SIZE - 8
                        && payload.len() + length <= total,
                    "invalid catalog continuation length",
                )?;
                payload.extend_from_slice(&page.content()[8..8 + length]);
                next = continuation.next_overflow_page_id;
            }
            ensure(payload.len() == total, "incomplete catalog")?;
            data = payload;
        }
        ensure(
            reference.page_id == 0 || digest.finish() == reference.digest,
            "catalog generation proof does not match the superblock",
        )?;
        let header = f::decode_native_paged_metadata_header(&data)?
            .ok_or("source is not a native paged catalog")?;
        ensure(
            (f::STORE_VERSION_V11..=f::STORE_VERSION_CURRENT).contains(&header.format_version),
            "unsupported native record format",
        )?;
        let mut position = f::METADATA_HEADER_BYTES;
        ensure(
            header.collection_count as usize <= data.len() / 8,
            "invalid catalog count",
        )?;
        let mut roots = Vec::new();
        let mut names = std::collections::BTreeSet::new();
        for _ in 0..header.collection_count {
            let root = f::decode_native_paged_collection_root(&data, &mut position)?;
            ensure(
                names.insert(root.collection.clone()),
                "duplicate collection",
            )?;
            roots.push(root);
        }
        let count = number(&data, position)?;
        position += 4;
        ensure(
            count as usize <= data.len().saturating_sub(position) / 21,
            "invalid reference count",
        )?;
        let mut references = Vec::new();
        for _ in 0..count {
            references.push(f::decode_native_paged_cross_ref(&data, &mut position)?);
        }
        // Offline ownership has no reader pins. Retired generations and deferred
        // frees are physical garbage, not MVCC versions in the current trees.
        let retired_roots = f::decode_native_paged_retired_trees(&data, &mut position)?;
        let deferred_pages = f::decode_native_paged_deferred_pages(&data, &mut position)?;
        let epoch = f::native_store::decode_native_paged_ownership_epoch(&data, &mut position)?;
        let proofs = f::page_proof::decode_catalog(&data, &mut position)?.map(Arc::new);
        ensure(
            proofs.is_none()
                || (source.header.required_capabilities
                    & f::file_format::FILE_CAPABILITY_TREE_PROOFS
                    != 0
                    && reference.page_id != 0),
            "tree proofs require independent catalog authority",
        )?;
        let resume = f::native_resume::decode_catalog_resume(&data)?;
        if let Some(resume) = &resume {
            let mut canonical = Vec::new();
            f::native_resume::encode_catalog_resume(&mut canonical, resume)?;
            ensure(
                data.get(position..position + canonical.len()) == Some(canonical.as_slice()),
                "unsupported/noncanonical resume trailer",
            )?;
            position += canonical.len();
        }
        ensure(
            data[position..].iter().all(|byte| *byte == 0),
            "unknown catalog extension",
        )?;
        if let Some(proofs) = &proofs {
            let live = roots
                .iter()
                .map(|root| root.root_page)
                .chain(
                    resume
                        .iter()
                        .flat_map(|resume| resume.collections.values())
                        .flat_map(|state| {
                            state.key_index_root.into_iter().chain(
                                state
                                    .secondary_indices
                                    .values()
                                    .map(|index| index.root_page),
                            )
                        }),
                )
                .filter(|root| *root != 0)
                .collect::<std::collections::BTreeSet<_>>();
            ensure(
                live.iter()
                    .chain(retired_roots.iter())
                    .all(|root| proofs.contains_key(root)),
                "published tree has no generation proof",
            )?;
            ensure(
                proofs.iter().all(|(root, proof)| {
                    (live.contains(root) || retired_roots.contains(root))
                        && *root < source.header.page_count
                        && proof.reference.page_id < source.header.page_count
                }),
                "unowned catalog tree proof",
            )?;
        }
        source.install_tree_proofs(proofs.clone())?;
        Ok(Self {
            header,
            roots,
            references,
            epoch,
            retired_roots,
            deferred_pages,
            resume,
            proofs,
        })
    }

    /// Offline readers have no pins, but retired pages still need an explicit
    /// ownership proof. Never treat arbitrary unclassified pages as garbage.
    pub fn claim_retired(&self, source: &Arc<Source>) -> Result<()> {
        for root in &self.retired_roots {
            let tree = source.tree(*root)?;
            for page in tree.retired_pages()? {
                source.claim(page)?;
            }
        }
        for page in &self.deferred_pages {
            source.claim_deferred(*page)?;
        }
        Ok(())
    }

    pub(super) fn verify_alias_has_no_references(&self, legacy: &str) -> Result<()> {
        ensure(
            self.references
                .iter()
                .all(|r| r.target_collection != legacy),
            "legacy runtime metadata has incoming references",
        )
    }

    pub fn encode(&self, roots: &BTreeMap<u32, u32>) -> Result<Vec<u8>> {
        self.encode_with_proofs(roots, self.proofs.as_deref())
    }

    pub fn encode_with_proofs(
        &self,
        roots: &BTreeMap<u32, u32>,
        proofs: Option<&f::page_proof::CatalogProofs>,
    ) -> Result<Vec<u8>> {
        let remap = |root: u32| -> Result<u32> {
            if root == 0 {
                Ok(0)
            } else {
                roots
                    .get(&root)
                    .copied()
                    .ok_or_else(|| "missing rewritten tree".into())
            }
        };
        let mut data = Vec::new();
        f::encode_native_paged_metadata_header(&mut data, self.header);
        for root in &self.roots {
            f::encode_native_paged_collection_root(
                &mut data,
                &root.collection,
                remap(root.root_page)?,
            );
        }
        data.extend_from_slice(&u32::try_from(self.references.len())?.to_le_bytes());
        for reference in &self.references {
            f::encode_native_paged_cross_ref(
                &mut data,
                reference.source_id,
                reference.target_id,
                reference.ref_type,
                &reference.target_collection,
            );
        }
        f::encode_native_paged_retired_trees(&mut data, &[])?;
        f::encode_native_paged_deferred_pages(&mut data, &[])?;
        if let Some(epoch) = self.epoch {
            f::native_store::encode_native_paged_ownership_epoch(&mut data, epoch)?;
        }
        if let Some(proofs) = proofs {
            f::page_proof::encode_catalog(&mut data, proofs)?;
        }
        if let Some(mut resume) = self.resume.clone() {
            for state in resume.collections.values_mut() {
                state.root_page = remap(state.root_page)?;
                state.key_index_root = state.key_index_root.map(remap).transpose()?;
                for index in state.secondary_indices.values_mut() {
                    index.root_page = remap(index.root_page)?;
                }
            }
            f::native_resume::encode_catalog_resume(&mut data, &resume)?;
        }
        Ok(data)
    }
}

pub(super) fn write_catalog(target: &Pager, data: &[u8]) -> Result<()> {
    crate::storage::unified::UnifiedStore::publish_native_catalog(target, data)?;
    Ok(())
}

#[cfg(test)]
mod b99_tests {
    use super::*;
    use crate::{RedDBOptions, RedDBRuntime};
    use reddb_types::Value;

    #[test]
    fn b99_scrub_and_compact_accept_v14_and_preserve_timeseries_fields() {
        let dir = tempfile::tempdir().expect("tempdir");
        let src_path = dir.path().join("b99_src.rdb");
        let options = RedDBOptions::persistent(&src_path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true);

        {
            let rt = RedDBRuntime::with_options(options.clone()).expect("open fresh V14 db");
            assert_eq!(rt.db().store().format_version(), f::STORE_VERSION_CURRENT);

            rt.execute_query("CREATE TABLE items (id INT PRIMARY KEY, label TEXT, amount INT)")
                .expect("create table");
            rt.execute_query(
                "INSERT INTO items (id, label, amount) VALUES (1, 'alpha', 42), (2, 'beta', 84)",
            )
            .expect("insert items");

            rt.execute_query("CREATE TIMESERIES ticks")
                .expect("create timeseries");
            rt.execute_query(
                "INSERT INTO ticks (metric, value, timestamp, id, region, units) \
                 VALUES ('cpu', 1.5, 1700000000000000000, 900001, 'us-east', 40)",
            )
            .expect("insert ts 1");
            rt.execute_query(
                "INSERT INTO ticks (metric, value, timestamp, id, region, units) \
                 VALUES ('cpu', 2.5, 1700000000000000001, 900002, 'eu-west', 41)",
            )
            .expect("insert ts 2");

            rt.checkpoint().expect("checkpoint v14 db");
            rt.graceful_shutdown(true).expect("shutdown v14 db");
        }

        // 1. Offline scrub must accept STORE_VERSION_CURRENT (V14) cleanly.
        let scrub = scrub_paged(&src_path).expect("scrub fresh V14 db");
        assert!(
            scrub.trees.findings.is_empty(),
            "scrub findings: {:?}",
            scrub.trees.findings
        );
        assert!(scrub.assets_verified);
        assert_eq!(scrub.unclassified_pages, 0);

        // 2. Offline compact must succeed and produce a clean V14 output.
        let compact_dir = dir.path().join("compacted");
        let report = compact_paged(&src_path, &compact_dir).expect("compact fresh V14 db");
        assert!(report.records > 0);
        assert!(report.trees > 0);

        let compacted_path = compact_dir.join("b99_src.rdb");
        let scrub_out = scrub_paged(&compacted_path).expect("scrub compacted V14 db");
        assert!(
            scrub_out.trees.findings.is_empty(),
            "compacted scrub findings: {:?}",
            scrub_out.trees.findings
        );
        assert!(scrub_out.assets_verified);
        assert_eq!(scrub_out.unclassified_pages, 0);

        // 3. Reopen compacted DB and verify table rows + timeseries custom fields + V14 format.
        let reopened_opts = RedDBOptions::persistent(&compacted_path)
            .with_memory_budget(64 * 1024 * 1024)
            .with_bounded_disk_residency(true);
        let reopened = RedDBRuntime::with_options(reopened_opts).expect("reopen compacted V14 db");
        assert_eq!(
            reopened.db().store().format_version(),
            f::STORE_VERSION_CURRENT
        );

        let item_sum = reopened
            .execute_query("SELECT COUNT(*) AS c, SUM(amount) AS s FROM items")
            .expect("query compacted items");
        assert_eq!(
            item_sum.result.records[0].get("c"),
            Some(&Value::Integer(2))
        );
        assert_eq!(
            item_sum.result.records[0].get("s"),
            Some(&Value::Integer(126))
        );

        let ts_rows = reopened
            .execute_query("SELECT id, region, units, value FROM ticks ORDER BY id")
            .expect("query compacted timeseries custom fields");
        assert_eq!(ts_rows.result.records.len(), 2);
        assert_eq!(
            ts_rows.result.records[0].get("id"),
            Some(&Value::Integer(900001))
        );
        assert_eq!(
            ts_rows.result.records[0].get("region"),
            Some(&Value::text("us-east"))
        );
        assert_eq!(
            ts_rows.result.records[0].get("units"),
            Some(&Value::Integer(40))
        );
        assert_eq!(
            ts_rows.result.records[1].get("id"),
            Some(&Value::Integer(900002))
        );
        assert_eq!(
            ts_rows.result.records[1].get("region"),
            Some(&Value::text("eu-west"))
        );
        assert_eq!(
            ts_rows.result.records[1].get("units"),
            Some(&Value::Integer(41))
        );
        reopened.graceful_shutdown(true).expect("shutdown reopened");
    }

    #[test]
    fn b99_catalog_rejects_unsupported_future_and_legacy_format_versions() {
        for bad_version in [f::STORE_VERSION_V11 - 1, f::STORE_VERSION_CURRENT + 1] {
            let dir = tempfile::tempdir().expect("tempdir");
            let path = dir.path().join(format!("b99_bad_v{bad_version}.rdb"));
            let options = RedDBOptions::persistent(&path)
                .with_memory_budget(64 * 1024 * 1024)
                .with_bounded_disk_residency(true);
            {
                let rt = RedDBRuntime::with_options(options).expect("open db");
                rt.execute_query("CREATE TABLE t (id INT PRIMARY KEY)")
                    .expect("create table");
                rt.execute_query("INSERT INTO t (id) VALUES (1)")
                    .expect("insert row");
                rt.checkpoint().expect("checkpoint");
                rt.graceful_shutdown(true).expect("shutdown");
            }

            // Re-encode the catalog with an unsupported format_version while
            // preserving a valid catalog digest proof so rejection MUST come
            // from the format_version check itself.
            let mut catalog = {
                let source = Source::open(&path).expect("open source");
                Catalog::read(&source).expect("read valid v14 catalog")
            };
            let identity_roots: BTreeMap<u32, u32> = catalog
                .roots
                .iter()
                .map(|r| (r.root_page, r.root_page))
                .chain(
                    catalog
                        .resume
                        .iter()
                        .flat_map(|res| res.collections.values())
                        .flat_map(|c| {
                            std::iter::once((c.root_page, c.root_page))
                                .chain(c.key_index_root.map(|p| (p, p)))
                                .chain(
                                    c.secondary_indices
                                        .values()
                                        .map(|i| (i.root_page, i.root_page)),
                                )
                        }),
                )
                .filter(|(k, _)| *k != 0)
                .collect();
            catalog.header.format_version = bad_version;
            let patched = catalog
                .encode(&identity_roots)
                .expect("encode patched catalog");
            {
                let pager = Pager::open(
                    &path,
                    PagerConfig {
                        disk_residency: true,
                        ..PagerConfig::default()
                    },
                )
                .expect("open pager");
                write_catalog(&pager, &patched).expect("publish patched catalog");
                pager.sync().expect("sync pager");
            }

            let err = scrub_paged(&path)
                .expect_err("scrub_paged must reject unsupported format_version")
                .to_string();
            assert!(
                err.contains("unsupported native record format"),
                "bad_version={bad_version}: expected unsupported native record format, got: {err}"
            );
        }
    }
}
