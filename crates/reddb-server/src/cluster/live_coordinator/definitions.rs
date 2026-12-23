//! What each table looks like, kept in the cluster log next to its placement.
//!
//! A server that was away for a `CREATE`, or that starts with an empty disk,
//! finds the statements there and makes the table before it takes rows for it.
//! Without them the first row would make a table that has no rules (B-609).
//! Tables that were never created by a statement have no entry here.
use super::*;
use crate::physical::ContractOrigin;
use reddb_file::control_store::{load_definition_installs, persist_definition_installs};
use reddb_rql::ast::{DropCollectionQuery, QueueCommand};

#[derive(Default)]
pub(super) struct Definitions {
    /// The `CREATE` of a table and its later changes, in log order.
    statements: RwLock<BTreeMap<String, Vec<String>>>,
    /// Tables whose last entry in the log is a `DROP`.
    dropped: Mutex<HashSet<String>>,
    /// Changes that are already in `statements`.
    changes: Mutex<HashSet<u64>>,
    /// Tables that this server has not looked for since their last log entry, or
    /// can't use, with the last error.
    unchecked: Mutex<BTreeMap<String, String>>,
    /// `unchecked` is not empty. Every statement asks this first.
    any_unchecked: AtomicBool,
    /// Tables that are being made. On disk too: after a kill in the middle such
    /// a table can lack its later changes, so it is made again.
    installing: Mutex<BTreeSet<String>>,
}

/// What a statement does to the definition of its table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum DefinitionChange {
    Add,
    Remove,
}

pub(super) fn definition_change(statement: &QueryExpr) -> Option<DefinitionChange> {
    match statement {
        QueryExpr::AlterTable(_)
        | QueryExpr::AlterQueue(_)
        | QueryExpr::CreateIndex(_)
        | QueryExpr::DropIndex(_)
        | QueryExpr::QueueCommand(QueueCommand::GroupCreate { .. }) => Some(DefinitionChange::Add),
        QueryExpr::DropTable(_)
        | QueryExpr::DropTimeSeries(_)
        | QueryExpr::DropGraph(_)
        | QueryExpr::DropVector(_)
        | QueryExpr::DropDocument(_)
        | QueryExpr::DropKv(_)
        | QueryExpr::DropQueue(_)
        | QueryExpr::DropCollection(_) => Some(DefinitionChange::Remove),
        _ => None,
    }
}

impl Definitions {
    pub(super) fn load(&self, path: &Path) -> Result<(), String> {
        *self.installing.lock() = load_definition_installs(path).map_err(|e| e.to_string())?;
        Ok(())
    }

    /// Take over the `CREATE` or the `DROP` of a log entry. The log can be
    /// locked at this moment, so this only notes what to do.
    pub(super) fn replace(&self, collection: &str, definition: Option<String>) {
        let mut statements = self.statements.write();
        let mut unchecked = self.unchecked.lock();
        match definition {
            Some(sql) => {
                self.dropped.lock().remove(collection);
                statements.insert(collection.to_string(), vec![sql]);
                unchecked.insert(collection.to_string(), String::new());
            }
            None => {
                self.dropped.lock().insert(collection.to_string());
                statements.remove(collection);
                unchecked.remove(collection);
            }
        }
        self.any_unchecked
            .store(!unchecked.is_empty(), Ordering::Release);
    }

    pub(super) fn extend(&self, collection: &str, statement: String, id: u64) {
        // Without its `CREATE` the table comes from an older version, and one
        // change alone is no definition.
        if let Some(known) = self.statements.write().get_mut(collection) {
            if self.changes.lock().insert(id) {
                known.push(statement);
            }
        }
    }

    pub(super) fn is_dropped(&self, collection: &str) -> bool {
        self.dropped.lock().contains(collection)
    }

    pub(super) fn get(&self, collection: &str) -> Option<Vec<String>> {
        self.statements.read().get(collection).cloned()
    }

    /// Wait until no table is being made from the log.
    pub(super) fn installing(&self) -> parking_lot::MutexGuard<'_, BTreeSet<String>> {
        self.installing.lock()
    }

    /// Whether this error is new for the table.
    fn failed(&self, collection: &str, error: &str) -> bool {
        match self.unchecked.lock().get_mut(collection) {
            Some(last) if last != error => {
                *last = error.to_string();
                true
            }
            _ => false,
        }
    }

    fn checked(&self, collection: &str) {
        let mut unchecked = self.unchecked.lock();
        unchecked.remove(collection);
        self.any_unchecked
            .store(!unchecked.is_empty(), Ordering::Release);
    }
}

/// A `CREATE INDEX IF NOT EXISTS` at every start of an application must not make
/// the log longer each time.
fn repeats(known: &[String], statement: &str) -> bool {
    let is_index = |sql: &String| {
        let mut words = sql.split_whitespace().map(str::to_ascii_uppercase);
        words.next().as_deref() == Some("CREATE")
            && words
                .take_while(|word| word != "ON")
                .any(|word| word == "INDEX")
    };
    known
        .iter()
        .rev()
        .take_while(|sql| is_index(sql))
        .any(|sql| sql == statement)
}

impl LiveClusterCoordinator {
    /// Make the tables that the log names and this server lacks: only
    /// `collection`, or all of them. Call it before a table is read or written,
    /// and without any lock. An error means that the table can't be used here.
    pub(super) fn ensure_defined(&self, collection: Option<&str>) -> RedDBResult<()> {
        if !self.definitions.any_unchecked.load(Ordering::Acquire) {
            return Ok(());
        }
        let wanted = |unchecked: &BTreeMap<String, String>| -> Vec<String> {
            let all = unchecked
                .keys()
                .filter(|name| collection.is_none_or(|collection| collection == name.as_str()));
            all.cloned().collect()
        };
        if wanted(&self.definitions.unchecked.lock()).is_empty() {
            return Ok(());
        }
        let runtime = self.runtime_ref()?;
        let mut installing = self.definitions.installing.lock();
        // Another request can have made it in the meantime.
        let names = wanted(&self.definitions.unchecked.lock());
        for name in names {
            let Some(statements) = self.definitions.get(&name) else {
                self.definitions.checked(&name);
                continue;
            };
            match self.install_definition(runtime, &name, &statements, &mut installing) {
                // An entry can have come in between: look at it again.
                Ok(()) if self.definitions.get(&name).as_ref() == Some(&statements) => {
                    self.definitions.checked(&name);
                }
                Ok(()) => {}
                Err(error) => {
                    let error = error.to_string();
                    if self.definitions.failed(&name, &error) {
                        tracing::error!(target: "reddb::cluster", collection = %name, %error,
                            "this server lacks the definition of a table and refuses to use it");
                    }
                    if collection.is_some() {
                        return Err(RedDBError::Query(format!(
                            "{LOCAL_INSTALL_PENDING}: this server lacks the definition of '{name}': {error}"
                        )));
                    }
                }
            }
        }
        Ok(())
    }

    /// The same for every table that a statement reads, also in a subquery.
    pub(super) fn ensure_tables_defined(&self, statement: &QueryExpr) -> RedDBResult<()> {
        if !self.definitions.any_unchecked.load(Ordering::Acquire) {
            return Ok(());
        }
        let mut tables = crate::runtime::impl_core::collect_table_refs(statement);
        crate::runtime::authz::privilege::collect_nested_reads(statement, &mut tables);
        if crate::runtime::impl_core::reads_universal_source(statement) {
            tables.extend(self.definitions.unchecked.lock().keys().cloned());
        }
        tables
            .iter()
            .try_for_each(|table| self.ensure_defined(Some(table)))
    }

    /// Rows for a table that this server has never heard of would make it
    /// without its rules. Its entry in the log can only be late.
    pub(super) fn require_known_table(&self, collection: &str) -> RedDBResult<()> {
        let placed = CollectionId::new(collection)
            .is_ok_and(|id| self.catalog.read().ranges_for(&id).next().is_some());
        let store = self.runtime_ref()?.db().store();
        if placed || store.get_collection(collection).is_some() {
            return Ok(());
        }
        Err(RedDBError::Query(format!(
            "{LOCAL_INSTALL_PENDING}: this server does not know '{collection}' yet"
        )))
    }

    fn install_definition(
        &self,
        runtime: &RedDBRuntime,
        name: &str,
        statements: &[String],
        installing: &mut BTreeSet<String>,
    ) -> RedDBResult<()> {
        let exists = runtime.db().store().get_collection(name).is_some();
        if exists && !installing.contains(name) {
            let from_a_statement = runtime
                .db()
                .collection_contract(name)
                .is_some_and(|contract| contract.origin != ContractOrigin::Implicit);
            if !from_a_statement {
                return Err(RedDBError::Query(
                    "its first rows made the table here, without the rules of its CREATE; \
                     start this server with an empty data folder to copy it again"
                        .into(),
                ));
            }
            return Ok(());
        }
        let data_path = runtime.db().options().data_path.clone();
        let save = |installing: &BTreeSet<String>| match data_path.as_deref() {
            Some(path) => persist_definition_installs(path, installing)
                .map_err(|e| RedDBError::Internal(format!("note an unfinished table: {e}"))),
            None => Ok(()),
        };
        if installing.insert(name.to_string()) {
            save(installing)?;
        }
        run_as_server(|| {
            if exists {
                drop_unfinished(runtime, name)?;
            }
            for statement in statements {
                runtime.execute_query(statement)?;
            }
            Ok(())
        })?;
        // After an error the note stays: the next attempt starts all over.
        installing.remove(name);
        save(installing)?;
        tracing::info!(target: "reddb::cluster", collection = %name,
            "created the table from the cluster log");
        Ok(())
    }

    /// Undo a `CREATE` that the cluster refused, so that it can be repeated.
    /// If the refused entry is committed later after all, every server makes
    /// the table from the log.
    pub(super) fn undo_create(&self, name: &str) {
        let undo = || {
            let runtime = self.runtime_ref()?;
            let _alone = self.definitions.installing();
            let has_rows = runtime
                .db()
                .store()
                .get_collection(name)
                .is_some_and(|table| table.count() != 0);
            if has_rows {
                return Err(RedDBError::Query("it already has rows".into()));
            }
            run_as_server(|| drop_unfinished(runtime, name))
        };
        if let Err(error) = undo() {
            tracing::error!(target: "reddb::cluster", collection = %name, %error,
                "the cluster refused this CREATE, but the table stays on this server: \
                 drop it here before you create it again");
        }
    }

    /// Write a later change of a table to the cluster log.
    pub(super) async fn log_change(
        self: &Arc<Self>,
        collection: &str,
        change: DefinitionChange,
        sql: &str,
    ) -> RedDBResult<()> {
        let event = match change {
            DefinitionChange::Remove if self.definitions.is_dropped(collection) => return Ok(()),
            DefinitionChange::Remove => ClusterCatalogEvent::DefineCollection {
                collection: collection.to_string(),
                shard_column: String::new(),
                definition: None,
            },
            DefinitionChange::Add => {
                // A table of an older version, or one that rows made, has no
                // definition here that could change.
                match self.definitions.get(collection) {
                    Some(known) if !repeats(&known, sql) => {}
                    _ => return Ok(()),
                }
                let mut id = [0u8; 8];
                crate::crypto::os_random::fill_bytes(&mut id)
                    .map_err(|e| RedDBError::Internal(format!("number a change: {e}")))?;
                ClusterCatalogEvent::ChangeDefinition {
                    collection: collection.to_string(),
                    statement: sql.to_string(),
                    id: u64::from_le_bytes(id),
                }
            }
        };
        self.log_definition(event).await
    }

    pub(super) async fn log_definition(
        self: &Arc<Self>,
        event: ClusterCatalogEvent,
    ) -> RedDBResult<()> {
        let payload = serde_json::to_vec(&event)
            .map_err(|err| RedDBError::Internal(format!("serialize catalog event: {err}")))?;
        // An entry that was committed twice changes nothing.
        let Some(reply) = self.propose_until_leader(&payload, || false).await? else {
            return Ok(());
        };
        if !reply.committed {
            return Err(RedDBError::Internal(format!(
                "definition not committed by supervisor quorum: {}",
                reply.error
            )));
        }
        let deadline = Instant::now() + Duration::from_millis(CATALOG_SYNC_WAIT_MS);
        loop {
            self.sync_from_supervisor_log();
            if self.applied_cp_index.load(Ordering::Acquire) >= reply.index
                || Instant::now() >= deadline
            {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    }
}

/// The request that comes first may belong to a user without the right to create
/// tables, or be inside a transaction. A thread of its own has neither.
fn run_as_server(work: impl FnOnce() -> RedDBResult<()> + Send) -> RedDBResult<()> {
    std::thread::scope(|scope| {
        std::thread::Builder::new()
            .name("cluster-definition".into())
            .stack_size(8 * 1024 * 1024)
            .spawn_scoped(scope, || {
                let _local = LocalExecGuard::enter();
                work()
            })
            .map_err(|e| RedDBError::Internal(format!("start a thread: {e}")))?
            .join()
            .map_err(|_| RedDBError::Internal("creating the table panicked".into()))?
    })
}

fn drop_unfinished(runtime: &RedDBRuntime, name: &str) -> RedDBResult<()> {
    let query = DropCollectionQuery {
        name: name.to_string(),
        if_exists: true,
        model: None,
    };
    runtime
        .execute_drop_collection("DROP COLLECTION", &query)
        .map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn list(statements: &[&str]) -> Vec<String> {
        statements.iter().map(|sql| (*sql).to_string()).collect()
    }

    #[test]
    fn the_last_definition_counts() {
        let definitions = Definitions::default();
        let add = || "ALTER TABLE t ADD COLUMN a TEXT".to_string();
        definitions.extend("t", add(), 1);
        assert_eq!(definitions.get("t"), None, "a change without its CREATE");

        definitions.replace("t", Some("CREATE TABLE t (id INTEGER)".into()));
        definitions.extend("t", add(), 2);
        definitions.extend("t", add(), 2);
        assert_eq!(
            definitions.get("t"),
            Some(list(&["CREATE TABLE t (id INTEGER)", &add()])),
            "an entry that was committed twice counts once"
        );
        assert!(definitions.any_unchecked.load(Ordering::Acquire));

        definitions.replace("t", None);
        assert_eq!(definitions.get("t"), None);
        assert!(!definitions.any_unchecked.load(Ordering::Acquire));

        let other = "CREATE TABLE t (other TEXT)";
        definitions.replace("t", Some(other.into()));
        assert_eq!(definitions.get("t"), Some(list(&[other])));
    }

    #[test]
    fn only_a_repeated_index_is_left_out() {
        let create = "CREATE TABLE t (id INTEGER)";
        let one = "CREATE INDEX IF NOT EXISTS one ON t (id)";
        let two = "CREATE UNIQUE INDEX two ON t (id)";
        assert!(repeats(&list(&[create, one, two]), one));
        assert!(!repeats(&list(&[create, two]), one));
        assert!(!repeats(&list(&[create, one, "DROP INDEX one ON t"]), one));
        let add = "ALTER TABLE t ADD COLUMN a TEXT";
        assert!(!repeats(
            &list(&[create, add, "ALTER TABLE t DROP COLUMN a"]),
            add
        ));
        // A table whose name or column says "index" is not one.
        let odd = "CREATE TABLE index_t (id INTEGER)";
        assert!(!repeats(&list(&[odd]), odd));
    }
}
