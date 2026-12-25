//! How long writers stand still for a delta: in slices, and when its pages are
//! built beside them and only exchanged. Run by hand, in a release build.
use super::super::checkpoint_cold_append::{key_posting, posting};
use super::*;
use crate::storage::engine::btree::BTree;
use crate::{RedDBOptions, RedDBRuntime};
use reddb_engine::storage::btree::staged::StagedTree;
use reddb_engine::storage::collection_read::EncodedRecord;
use reddb_engine::storage::scan_metrics;

const PAGES_OF_A_PIECE: usize = 500;

fn setting(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |value| value.parse().expect("a number"))
}

fn mix(value: u64) -> u64 {
    let mut value = value.wrapping_add(0x9E37_79B9_7F4A_7C15);
    value = (value ^ (value >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    value ^ (value >> 31)
}

/// The value of an indexed column after a round.
fn indexed(id: u64, column: u64, round: u64) -> u64 {
    mix(id * 64 + column * 8 + round) >> 2
}

#[derive(Default)]
struct Work {
    rows: usize,
    changed: usize,
    added: usize,
    build: Duration,
    held: Vec<(Duration, usize)>,
}

impl Work {
    fn total(&self) -> Duration {
        self.held.iter().map(|(held, _)| *held).sum()
    }

    fn print(&self, what: &str) {
        let total = self.total().as_secs_f64();
        let longest = self.held.iter().max().copied().unwrap_or_default();
        println!(
            "M   {what:<22} pieces {:>4} changed pages {:>6} ({:.2} per row) new {:>5} build {:>6.0} ms \
             stops {:>7.1} ms = {:.2} us per page, longest {:.2} ms for {} pages",
            self.held.len(),
            self.changed,
            self.changed as f64 / self.rows.max(1) as f64,
            self.added,
            self.build.as_secs_f64() * 1e3,
            total * 1e3,
            total * 1e6 / (self.changed + self.added).max(1) as f64,
            longest.0.as_secs_f64() * 1e3,
            longest.1,
        );
    }
}

struct Entries {
    name: String,
    tree: Arc<BTree>,
    removed: Vec<Vec<u8>>,
    added: Vec<(Vec<u8>, Vec<u8>)>,
}

struct Measure<'a> {
    store: &'a UnifiedStore,
    pager: &'a Pager,
    commit: &'a StoreCommitCoordinator,
    name: &'a str,
    manager: Arc<SegmentManager>,
}

impl Measure<'_> {
    fn open_epoch(&self) {
        let _publication = self.store.lock_publication_for_pages();
        let _ownership = self.pager.lock_ownership_mutations();
        assert_eq!(self.store.ownership_active_epoch.load(Ordering::Acquire), 0);
        let epoch = self.commit.next_page_ownership_epoch(self.store).unwrap();
        self.commit
            .begin_page_ownership_epoch(self.store, epoch)
            .unwrap();
        assert!(self.store.volume_deltas.begin_prewrite_streaming(epoch));
        self.store
            .volume_deltas
            .finish_prewrite_streaming(epoch, Vec::new());
    }

    fn exchange(
        &self,
        tree: &Arc<BTree>,
        staged: StagedTree<Pager>,
        building: Instant,
        rows: Option<&[EntityId]>,
        work: &mut Work,
    ) {
        let change = staged.finish().unwrap();
        // The old images are in the file of the log before anybody waits.
        self.commit.sync_pending().unwrap();
        work.build += building.elapsed();
        let (changed, added) = (change.changed_pages(), change.added_pages());
        let _publication = self.store.lock_publication_for_pages();
        let started = Instant::now();
        let _ownership = self.pager.lock_ownership_mutations();
        let exchanged = match rows {
            None => tree.exchange(change).unwrap(),
            Some(rows) => {
                let root = tree.root_page_id();
                let count = self.manager.backing_count_at_root(root).unwrap();
                self.manager
                    .try_with_unshared_backing_slice_within(
                        root,
                        crate::storage::unified::segment::CHECKPOINT_MUTATIONS_MAX,
                        READER_WAIT,
                        rows,
                        |_, _| {
                            let exchanged = tree.exchange(change).unwrap();
                            (exchanged, Some((tree.root_page_id(), count)))
                        },
                    )
                    .expect("no reader")
            }
        };
        assert!(exchanged);
        work.held.push((started.elapsed(), changed + added));
        work.changed += changed;
        work.added += added;
    }

    /// The rows of the list, and the index entries they change.
    fn data(&self, rows: &[EntityId], work: &mut Work) -> Vec<Entries> {
        let store = self.store;
        let tree = Arc::clone(&store.btree_indices.read()[self.name]);
        let keys = store.key_indices.read()[self.name].clone();
        let specs = store.secondary_index_specs.read()[self.name].clone();
        let mut entries: Vec<Entries> = Vec::new();
        if keys.indexed {
            entries.push(Entries {
                name: "key".into(),
                tree: Arc::clone(&keys.tree),
                removed: Vec::new(),
                added: Vec::new(),
            });
        }
        let first = entries.len();
        entries.extend(keys.secondary.iter().map(|(name, index)| Entries {
            name: name.clone(),
            tree: Arc::clone(&index.tree),
            removed: Vec::new(),
            added: Vec::new(),
        }));
        let dense = store.dense_checkpoint_rows(self.name);
        let format = store.format_version();
        let mut next = 0;
        while next < rows.len() {
            let from = next;
            let building = Instant::now();
            let staged = tree.stage().unwrap();
            while next < rows.len() && staged.changed_pages() < PAGES_OF_A_PIECE {
                let chunk = &rows[next..rows.len().min(next + 64)];
                let mut upserts = Vec::with_capacity(chunk.len());
                let mut published = tree.sorted_probe();
                for &id in chunk {
                    let old = published
                        .get(&id.raw().to_be_bytes(), usize::MAX)
                        .unwrap()
                        .map(|bytes| {
                            EncodedRecord { id, bytes }
                                .decode_with_budget(format, usize::MAX)
                                .unwrap()
                                .0
                        });
                    let metadata = self.manager.get_metadata(id);
                    let (new, bytes) = self
                        .manager
                        .get_with(id, |entity| {
                            let bytes = serialize_paged_entity_record_with_compression(
                                entity,
                                metadata.as_ref(),
                                format,
                                dense.as_ref().and_then(|select| select(entity)),
                            );
                            (entity.clone(), bytes)
                        })
                        .expect("only updates");
                    let mut change =
                        |at: usize, before: Option<Vec<u8>>, after: Option<Vec<u8>>| {
                            if before != after {
                                entries[at].removed.extend(before);
                                entries[at].added.extend(after.map(|key| (key, Vec::new())));
                            }
                        };
                    if keys.indexed {
                        change(0, old.as_ref().and_then(key_posting), key_posting(&new));
                    }
                    for (at, name) in keys.secondary.keys().enumerate() {
                        let project = specs[name].projector.as_ref();
                        change(
                            first + at,
                            old.as_ref().and_then(|row| posting(project, row).unwrap()),
                            posting(project, &new).unwrap(),
                        );
                    }
                    upserts.push((id.raw().to_be_bytes().to_vec(), bytes));
                }
                drop(published);
                staged.upsert_batch_sorted(&upserts).unwrap();
                next += chunk.len();
            }
            self.exchange(&tree, staged, building, Some(&rows[from..next]), work);
        }
        work.rows = rows.len();
        entries
    }

    /// The entries of one index, in the order of its keys.
    fn index(&self, mut entries: Entries, work: &mut Work) {
        let sorting = Instant::now();
        entries.removed.sort_unstable();
        entries.added.sort_unstable();
        work.build += sorting.elapsed();
        work.rows = entries.removed.len().max(entries.added.len());
        let removed: Vec<&[u8]> = entries.removed.iter().map(Vec::as_slice).collect();
        let (mut gone, mut new) = (0, 0);
        while gone < removed.len() || new < entries.added.len() {
            let building = Instant::now();
            let staged = entries.tree.stage().unwrap();
            while (gone < removed.len() || new < entries.added.len())
                && staged.changed_pages() < PAGES_OF_A_PIECE
            {
                let (from_gone, from_new) = (gone, new);
                for _ in 0..128 {
                    match (removed.get(gone), entries.added.get(new)) {
                        (Some(old), Some((key, _))) if key.as_slice() < *old => new += 1,
                        (Some(_), _) => gone += 1,
                        (None, Some(_)) => new += 1,
                        (None, None) => break,
                    }
                }
                assert!(staged
                    .change_sorted(&removed[from_gone..gone], &entries.added[from_new..new])
                    .unwrap());
            }
            self.exchange(&entries.tree, staged, building, None, work);
        }
    }

    fn proofs(&self, tree: &BTree) -> (Duration, u64) {
        let _publication = self.store.lock_publication_for_pages();
        let started = Instant::now();
        let (sealed, reads) = scan_metrics::capture(|| tree.seal_page_proofs());
        sealed.unwrap();
        (started.elapsed(), reads.logical_page_reads)
    }

    /// Answers with the time the writers stand still.
    fn run(&self) -> (Duration, usize) {
        let whole = Instant::now();
        let delta = self
            .store
            .list_delta(self.name, &self.manager)
            .expect("a delta");
        let listing = whole.elapsed();
        self.commit.sync_pending().unwrap();
        self.commit.force_sync().unwrap();
        self.open_epoch();
        let mut data = Work::default();
        let entries = self.data(&delta.rows, &mut data);
        data.print("data");
        let mut held = data.total();
        let mut longest = data.held.iter().max().copied().unwrap_or_default().0;
        let data_done = whole.elapsed();
        let mut trees = vec![Arc::clone(&self.store.btree_indices.read()[self.name])];
        for entries in entries {
            let (name, tree) = (entries.name.clone(), Arc::clone(&entries.tree));
            let mut work = Work::default();
            self.index(entries, &mut work);
            work.print(&name);
            held += work.total();
            longest = longest.max(work.held.iter().max().copied().unwrap_or_default().0);
            trees.push(tree);
        }
        let indexes_open = whole.elapsed() - data_done;
        let ending = Instant::now();
        assert!(self
            .store
            .record_sliced_delta(self.name, &self.manager, &delta, Vec::new()));
        let mut changed = ChangedSince {
            rows: HashSet::new(),
            revisions: delta.revisions.clone(),
        };
        self.store.forget_written_references(
            self.name,
            &self.manager,
            &delta.rows,
            &HashSet::new(),
            &mut changed,
        );
        self.store.volume_deltas.end_slices(self.name);
        let ending = ending.elapsed();
        println!(
            "M   the list {:.2} ms, the end {:.2} ms (both longer than their stops)",
            listing.as_secs_f64() * 1e3,
            ending.as_secs_f64() * 1e3
        );
        held += listing + ending;
        let took = whole.elapsed();
        for tree in &trees {
            let (sealing, reads) = self.proofs(tree);
            println!(
                "M   proofs of a tree: {:.2} ms, {reads} page reads (part of the checkpoint)",
                sealing.as_secs_f64() * 1e3
            );
        }
        println!(
            "M   exchange: {} rows, all stops {:.1} ms = {:.2} us per row, longest {:.2} ms, whole {:.0} ms, \
             between data and the last index {:.0} ms",
            delta.rows.len(),
            held.as_secs_f64() * 1e3,
            held.as_secs_f64() * 1e6 / delta.rows.len() as f64,
            longest.as_secs_f64() * 1e3,
            took.as_secs_f64() * 1e3,
            indexes_open.as_secs_f64() * 1e3,
        );
        (held, delta.rows.len())
    }
}

#[test]
#[ignore = "a measurement: takes minutes and needs a release build"]
fn stops_for_a_delta_in_slices_and_in_exchanges() {
    let rows = setting("M_ROWS", 1_000_000);
    let changes = setting("M_CHANGES", 50_000);
    let indexes = setting("M_INDEXES", 1);
    let rounds = setting("M_ROUNDS", 4);
    let plain_only = setting("M_PLAIN_ONLY", 0) == 1;
    let directory = tempfile::tempdir_in(".").unwrap();
    let mut runtime = RedDBRuntime::with_options(
        RedDBOptions::persistent(directory.path().join("measure.rdb"))
            .with_memory_budget(setting("M_MIB", 4096) * 1024 * 1024)
            .with_bounded_disk_residency(true)
            .with_durability_mode(crate::api::DurabilityMode::WalDurableGrouped)
            .with_auto_checkpoint(0),
    )
    .unwrap();
    runtime.stop_background_tasks_for_test();
    let sql = |sql: &str| {
        runtime
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{}: {error}", &sql[..sql.len().min(200)]))
    };
    sql("CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, c INTEGER, d INTEGER, plain INTEGER, payload TEXT)");
    for column in &["a", "b", "c", "d"][..indexes as usize] {
        sql(&format!("CREATE INDEX t_{column} ON t ({column})"));
    }
    let mut round_of = vec![0_u64; rows as usize];
    for from in (0..rows).step_by(5_000) {
        let values: Vec<String> = (from..rows.min(from + 5_000))
            .map(|id| {
                format!(
                    "({id}, {}, {}, {}, {}, 0, '{:0100}')",
                    indexed(id, 0, 0),
                    indexed(id, 1, 0),
                    indexed(id, 2, 0),
                    indexed(id, 3, 0),
                    mix(id)
                )
            })
            .collect();
        sql(&format!(
            "INSERT INTO t (id, a, b, c, d, plain, payload) VALUES {}",
            values.join(",")
        ));
        if from % 100_000 == 0 && from > 0 {
            runtime.checkpoint().unwrap();
        }
    }
    runtime.checkpoint().unwrap();
    let store = runtime.db().store();
    println!("M {rows} rows, {changes} changed in random order, {indexes} indexes");
    let mut sums = [(Duration::ZERO, 0_usize); 2];
    for round in 1..=rounds {
        let mut changed = HashSet::new();
        let mut random = round << 32;
        while (changed.len() as u64) < changes {
            random += 1;
            changed.insert(mix(random) % rows);
        }
        for &id in &changed {
            if plain_only {
                sql(&format!("UPDATE t SET plain = {round} WHERE id = {id}"));
                continue;
            }
            sql(&format!(
                "UPDATE t SET a = {}, b = {}, c = {}, d = {}, plain = {round} WHERE id = {id}",
                indexed(id, 0, round),
                indexed(id, 1, round),
                indexed(id, 2, round),
                indexed(id, 3, round),
            ));
            round_of[id as usize] = round;
        }
        let exchanges = round % 2 == 0;
        println!(
            "M  round {round}: {}",
            if exchanges { "exchanges" } else { "slices" }
        );
        if exchanges {
            let measure = Measure {
                store: &store,
                pager: store.pager.as_ref().unwrap(),
                commit: store.commit.as_ref().unwrap(),
                name: "t",
                manager: store.get_collection("t").unwrap(),
            };
            let (held, listed) = measure.run();
            sums[1].0 += held;
            sums[1].1 += listed;
        } else {
            HELD.with(|held| held.borrow_mut().clear());
            LISTED.with(|listed| listed.set(0));
            let started = Instant::now();
            store.publish_deltas_in_slices().unwrap();
            let took = started.elapsed();
            let held = HELD.with(|held| held.take());
            let total: Duration = held.iter().sum();
            let listed = LISTED.with(|listed| listed.get());
            println!(
                "M   slices: {listed} rows, {} stops, all {:.1} ms = {:.2} us per row, longest {:.2} ms, whole {:.0} ms",
                held.len(),
                total.as_secs_f64() * 1e3,
                total.as_secs_f64() * 1e6 / listed.max(1) as f64,
                held.iter().max().map_or(0.0, |held| held.as_secs_f64() * 1e3),
                took.as_secs_f64() * 1e3,
            );
            sums[0].0 += total;
            sums[0].1 += listed;
        }
        let started = Instant::now();
        runtime.checkpoint().unwrap();
        println!(
            "M   the checkpoint after it: {:.0} ms",
            started.elapsed().as_secs_f64() * 1e3
        );
        for step in 0..1_000 {
            let id = mix(round * 1_000_003 + step) % rows;
            let a = indexed(id, 0, round_of[id as usize]);
            // Without an index this reads the whole table: a few rows are enough.
            if indexes > 0 || step < 20 {
                let found = sql(&format!("SELECT id, plain FROM t WHERE a = {a}"))
                    .result
                    .records;
                assert_eq!(found.len(), 1, "round {round}: row {id} by its index");
            }
            let plain = sql(&format!("SELECT a FROM t WHERE id = {id}"))
                .result
                .records;
            assert_eq!(plain.len(), 1, "round {round}: row {id}");
            assert_eq!(
                format!("{:?}", plain[0].get("a")).contains(&a.to_string()),
                true,
                "round {round}: row {id}: {:?}",
                plain[0].get("a")
            );
        }
    }
    let per_row = sums.map(|(held, listed)| held.as_secs_f64() * 1e6 / listed.max(1) as f64);
    println!(
        "M SUM {rows} rows, {indexes} indexes, plain only {plain_only}: slices {} rows {:.2} us per row, exchanges {} rows {:.2} us per row, {:.2} times shorter",
        sums[0].1,
        per_row[0],
        sums[1].1,
        per_row[1],
        per_row[0] / per_row[1]
    );
}
