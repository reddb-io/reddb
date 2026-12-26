//! The index entries of the catalog, without a walk over any collection.

use super::*;

#[derive(Default)]
pub(crate) struct IndexView {
    pub(crate) declared: Vec<PhysicalIndexState>,
    pub(crate) operational: Vec<PhysicalIndexState>,
    pub(crate) statuses: Vec<CatalogIndexStatus>,
}

impl IndexView {
    fn new(declared: Vec<PhysicalIndexState>, operational: Vec<PhysicalIndexState>) -> Self {
        let statuses = crate::catalog::index_statuses(&declared, &operational);
        Self {
            declared,
            operational,
            statuses,
        }
    }
}

/// The view follows from the stored document and the pages that the file header
/// names with their checksums. So it holds until one of the two changes, and
/// nobody has to say when it is out of date.
struct KeptView {
    document: Arc<str>,
    header: Option<PhysicalFileHeader>,
    view: Arc<IndexView>,
}

#[derive(Default)]
pub(super) struct IndexViewCache(parking_lot::Mutex<Option<KeptView>>);

impl IndexViewCache {
    fn get(
        &self,
        document: &Arc<str>,
        header: Option<PhysicalFileHeader>,
    ) -> Option<Arc<IndexView>> {
        let kept = self.0.lock();
        let kept = kept.as_ref()?;
        let same = kept.header == header
            && (Arc::ptr_eq(&kept.document, document) || kept.document == *document);
        same.then(|| Arc::clone(&kept.view))
    }
}

impl RedDB {
    /// What the planner asks for each statement. It parses the stored document
    /// only after a change.
    pub(crate) fn index_view(&self) -> Arc<IndexView> {
        if self.options.mode != StorageMode::Persistent || self.path().is_none() {
            return Arc::default();
        }
        if let Some(view) = self.kept_index_view() {
            return view;
        }
        let Some(metadata) = self.physical_metadata() else {
            return Arc::default();
        };
        let operational = self.physical_indexes_from_declarations(metadata.indexes.clone());
        Arc::new(IndexView::new(metadata.indexes, operational))
    }

    fn kept_index_view(&self) -> Option<Arc<IndexView>> {
        // Document and header must be of the same moment.
        let _publication = self.store.vault_publication_lock.lock();
        let document = self.internal_metadata_document().ok()??;
        let header = self.store.physical_file_header();
        if let Some(view) = self.index_view_cache.get(&document, header) {
            return Some(view);
        }
        let view = Arc::new(self.lasting_index_view(&document, header)?);
        *self.index_view_cache.0.lock() = Some(KeptView {
            document,
            header,
            view: Arc::clone(&view),
        });
        Some(view)
    }

    /// `None` if the view also depends on the rows, or on a page that could not
    /// be read this time.
    fn lasting_index_view(
        &self,
        document: &str,
        header: Option<PhysicalFileHeader>,
    ) -> Option<IndexView> {
        let metadata = Self::parse_internal_metadata(document).ok()?;
        if metadata.indexes.is_empty() || Self::native_header_is_ahead(header, &metadata) {
            return None;
        }
        let native = self.native_physical_state();
        let all_read = header.is_none_or(|header| {
            native.as_ref().is_some_and(|native| {
                native.header == header
                    && (header.registry_page == 0 || native.registry.is_some())
                    && (header.vector_artifact_page == 0 || native.vector_artifact_pages.is_some())
            })
        });
        all_read.then(|| {
            let operational =
                Self::reconcile_index_states(metadata.indexes.clone(), native.as_ref());
            IndexView::new(metadata.indexes, operational)
        })
    }

    /// The model of one collection: the declared one, otherwise the one its
    /// entities show. `None` if there is no collection of exactly this name.
    pub(crate) fn collection_model(&self, name: &str) -> Option<CollectionModel> {
        let manager = self
            .store
            .get_collection(name)
            .filter(|manager| manager.collection() == name)?;
        Some(match self.collection_contract_arc(name) {
            Some(contract) => contract.declared_model,
            None => crate::catalog::observed_model(&manager),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::take_observed_entities_for_test;

    fn run(runtime: &crate::RedDBRuntime, statements: &[&str]) {
        for sql in statements {
            runtime.execute_query(sql).expect(sql);
        }
    }

    fn assert_as_in_the_catalog(db: &RedDB, step: &str) {
        let view = db.index_view();
        let catalog = db.catalog_model_snapshot();
        assert_eq!(
            format!("{:?}", view.statuses),
            format!("{:?}", catalog.index_statuses),
            "statuses after {step}"
        );
        assert_eq!(
            format!("{:?}", view.declared),
            format!("{:?}", catalog.declared_indexes),
            "declared after {step}"
        );
        assert_eq!(
            format!("{:?}", view.operational),
            format!("{:?}", catalog.operational_indexes),
            "operational after {step}"
        );
        let counted = db.catalog_snapshot().stats_by_collection;
        for collection in &catalog.collections {
            let manager = db.store().get_collection(&collection.name).expect("one");
            let mut links = 0;
            manager.for_each_entity(|entity| {
                links += entity.cross_refs().len();
                true
            });
            assert_eq!(counted[&collection.name].cross_refs, links, "after {step}");
            assert_eq!(
                db.collection_model(&collection.name),
                Some(collection.declared_model.unwrap_or(collection.model)),
                "{} after {step}",
                collection.name
            );
        }
        assert_eq!(db.collection_model("absent"), None);
    }

    #[test]
    fn the_index_view_follows_every_change_and_a_restart() {
        let directory = tempfile::tempdir().expect("directory");
        let path = directory.path().join("data.rdb");
        let open = || {
            crate::RedDBRuntime::with_options(crate::RedDBOptions::persistent(&path))
                .expect("open runtime")
        };
        let runtime = open();
        assert_as_in_the_catalog(&runtime.db(), "the start");
        for sql in [
            "CREATE TABLE one (id INTEGER, name TEXT)",
            "INSERT INTO one (id, name) VALUES (1, 'a')",
            "CREATE INDEX one_name ON one (name) USING HASH",
            "CREATE DOCUMENT docs",
            r#"INSERT INTO docs DOCUMENT VALUES ({"name":"a"})"#,
            "CREATE QUEUE jobs",
            "CREATE TABLE two (id INTEGER)",
        ] {
            run(&runtime, &[sql]);
            assert_as_in_the_catalog(&runtime.db(), sql);
        }
        runtime.checkpoint().expect("checkpoint");
        assert_as_in_the_catalog(&runtime.db(), "a checkpoint");

        let view = runtime.db().index_view();
        assert!(!view.declared.is_empty(), "the fixture declares indexes");
        run(&runtime, &["INSERT INTO one (id, name) VALUES (2, 'b')"]);
        assert!(
            Arc::ptr_eq(&view, &runtime.db().index_view()),
            "a new row must not make the view again"
        );

        let name = view.declared[0].name.clone();
        for enabled in [false, true] {
            runtime
                .db()
                .set_index_enabled(&name, enabled)
                .expect("switch the index");
            assert_as_in_the_catalog(&runtime.db(), "switching an index");
            let status = runtime.db().index_status(&name).expect("status");
            assert_eq!(status.enabled, enabled);
        }
        for sql in ["DROP INDEX one_name ON one", "DROP TABLE one"] {
            run(&runtime, &[sql]);
            assert_as_in_the_catalog(&runtime.db(), sql);
        }
        runtime.checkpoint().expect("checkpoint");
        drop(runtime);
        assert_as_in_the_catalog(&open().db(), "a restart");
    }

    #[test]
    fn planning_a_statement_reads_no_rows() {
        let runtime = crate::RedDBRuntime::with_options(crate::RedDBOptions::in_memory())
            .expect("in-memory runtime");
        run(
            &runtime,
            &[
                "CREATE TABLE small (id INTEGER, name TEXT)",
                "INSERT INTO small (id, name) VALUES (1, 'a')",
                "CREATE TABLE large (id INTEGER)",
                "CREATE CONFIG settings",
            ],
        );
        for id in 0..64 {
            run(
                &runtime,
                &[&format!("INSERT INTO large (id) VALUES ({id})")],
            );
        }
        // The first one may still fill the caches of a new database.
        run(&runtime, &["SELECT * FROM small WHERE name LIKE 'b%'"]);
        for sql in [
            "SELECT * FROM small WHERE name LIKE 'a%'",
            "SELECT s.name FROM small s JOIN large l ON s.id = l.id WHERE s.name = 'a'",
            "SELECT s.name, l.id FROM small s LEFT JOIN large l ON s.id = l.id ORDER BY s.name",
            "EXPLAIN SELECT * FROM small WHERE id = 1",
            "PUT CONFIG settings mode = 'fast'",
        ] {
            take_observed_entities_for_test();
            run(&runtime, &[sql]);
            assert_eq!(take_observed_entities_for_test(), 0, "{sql}");
        }
        take_observed_entities_for_test();
        runtime.checkpoint().expect("checkpoint");
        assert_eq!(take_observed_entities_for_test(), 0, "a checkpoint");
    }
}
