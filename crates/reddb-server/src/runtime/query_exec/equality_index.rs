//! Which index answers the equalities of a `WHERE`.
//!
//! `a = 1 AND b = 2 AND c = 3` can have an index on `b`, one on `(a, b)` and
//! none on the others. Every index whose columns all have an equality fits.
//! The one that names the fewest rows is read, and the complete condition is
//! tested on those rows. The order of the conditions in the text says nothing
//! about their rows.

use super::*;
use crate::runtime::index_store::{IndexStore, RegisteredIndex};
use crate::storage::unified::hash_index::HashCandidates;
use reddb_engine::catalog::CollectionContract;

/// So few rows cost less than finding out whether another index has fewer.
const FEW_ROWS: usize = 64;

/// An index and its keys for one equality, or for one of each of its columns.
pub(crate) struct EqualityIndex {
    /// More than one when the rows can hold equal values of different types.
    pub(crate) keys: Vec<Vec<u8>>,
    pub(crate) index: RegisteredIndex,
}

impl EqualityIndex {
    pub(crate) fn rows(&self, table: &str, store: &IndexStore) -> RedDBResult<HashCandidates> {
        let name = self.index.hash_lookup_name();
        let rows_of = |key: &Vec<u8>| {
            store
                .hash_lookup(table, &name, key)
                .map_err(RedDBError::Internal)
        };
        if let [key] = self.keys.as_slice() {
            return rows_of(key);
        }
        let mut ids = Vec::new();
        for key in &self.keys {
            ids.extend_from_slice(&rows_of(key)?);
        }
        // A row whose key changed can be listed under both keys.
        ids.sort_unstable();
        ids.dedup();
        Ok(ids.into())
    }
}

/// `column = literal`, as an index sees it.
struct Equality<'a> {
    column: &'a str,
    keys: Vec<Vec<u8>>,
    /// A row under none of the keys is not equal to the literal.
    keys_are_all: bool,
    literal: &'a Value,
    holds: ColumnHolds,
}

impl<'a> Equality<'a> {
    fn new(
        contract: Option<&CollectionContract>,
        column: &'a str,
        literal: &'a Value,
    ) -> Option<Self> {
        let holds = ColumnHolds::beside(contract, column, literal);
        let keys = EqualKeys::of(holds, literal)?;
        Some(Self {
            column,
            keys: keys.into_iter().map(|key| key.as_ref().to_vec()).collect(),
            keys_are_all: holds != ColumnHolds::Anything,
            literal,
            holds,
        })
    }

    /// The keys to read in `index`, which is on this column alone.
    fn keys_in(&self, index: &RegisteredIndex, table: &str, store: &IndexStore) -> Vec<Vec<u8>> {
        let name = index.hash_lookup_name();
        EqualKeys::of(self.holds, self.literal)
            .into_iter()
            .flat_map(|keys| keys.without_text(|text| store.hash.excludes_text(table, &name, text)))
            .map(|key| key.as_ref().to_vec())
            .collect()
    }
}

fn collect_equalities<'a>(filter: &'a Filter, out: &mut Vec<(&'a str, &'a Value)>) {
    match filter {
        Filter::Compare {
            field: FieldRef::TableColumn { column, .. },
            op: CompareOp::Eq,
            value,
        } => out.push((column, value)),
        Filter::And(left, right) => {
            collect_equalities(left, out);
            collect_equalities(right, out);
        }
        _ => {}
    }
}

/// The index that names the fewest rows for the equalities of `filter`.
///
/// The first equality may take part although a row can equal its literal under
/// a key that is not known here: the callers know what such a lookup can miss.
/// With `exact_only` it may not.
pub(crate) fn find_equality_index(
    db: &RedDB,
    filter: &Filter,
    table: &str,
    store: &IndexStore,
    exact_only: bool,
) -> Option<EqualityIndex> {
    let mut equalities = Vec::new();
    collect_equalities(filter, &mut equalities);
    if equalities.is_empty() {
        return None;
    }
    let contract = db.collection_contract_arc(table);
    let mut equalities: Vec<_> = equalities
        .into_iter()
        .filter_map(|(column, literal)| Equality::new(contract.as_deref(), column, literal))
        .collect();
    let first = equalities.first()?;
    if equalities.len() > 1 || exact_only {
        let exact: Vec<_> = equalities
            .iter()
            .filter(|equality| equality.keys_are_all)
            .map(|equality| (equality.column, equality.keys.as_slice()))
            .collect();
        let mut fitting = store.equality_indexes(table, &exact);
        for found in &mut fitting {
            if let ([column], true) = (found.index.columns.as_slice(), found.keys.len() > 1) {
                let exact = |one: &&Equality| one.keys_are_all && one.column == column;
                if let Some(equality) = equalities.iter().find(exact) {
                    found.keys = equality.keys_in(&found.index, table, store);
                }
            }
        }
        if !fitting.is_empty() {
            return with_fewest_rows(fitting, table, store);
        }
        if exact_only {
            return None;
        }
    }
    let index = store.find_hash_index_for_column(table, first.column)?;
    let mut keys = equalities.swap_remove(0);
    if keys.keys.len() > 1 {
        keys.keys = keys.keys_in(&index, table, store);
    }
    Some(EqualityIndex {
        keys: keys.keys,
        index,
    })
}

/// Counts entries of the index without reading a row, and never many more
/// than the shortest list has.
fn with_fewest_rows(
    mut fitting: Vec<EqualityIndex>,
    table: &str,
    store: &IndexStore,
) -> Option<EqualityIndex> {
    if fitting.len() == 1 {
        return fitting.pop();
    }
    if let Some(unique) = fitting.iter().position(|found| found.index.unique) {
        return Some(fitting.swap_remove(unique));
    }
    // The registry has no order. Of equal lists the same index is taken always.
    fitting.sort_by(|a, b| {
        (b.index.columns.len(), &a.index.name).cmp(&(a.index.columns.len(), &b.index.name))
    });
    for entries_max in [FEW_ROWS, 4_096, 262_144] {
        let fewest = fitting
            .iter()
            .enumerate()
            .filter_map(|(at, found)| {
                let entries = entries_at_most(found, table, store, entries_max)?;
                (entries < entries_max).then_some((entries, at))
            })
            .min();
        if let Some((_, at)) = fewest {
            return Some(fitting.swap_remove(at));
        }
    }
    Some(fitting.swap_remove(0))
}

fn entries_at_most(
    found: &EqualityIndex,
    table: &str,
    store: &IndexStore,
    entries_max: usize,
) -> Option<usize> {
    let name = found.index.hash_lookup_name();
    found.keys.iter().try_fold(0, |entries, key| {
        let more = store.hash.entries_at_most(table, &name, key, entries_max)?;
        Some(entries_max.min(entries + more))
    })
}

/// The index of an equality that is read before the BTREE indexes on disk,
/// although one of them may fit a part of `filter` too.
///
/// It names a few rows, or the BTREE has nothing but another equality and so
/// took part in the choice. `None` leaves the BTREE indexes the first word:
/// also without an `AND`, and when no row has the key.
pub(crate) fn equality_before_btree(
    db: &RedDB,
    filter: &Filter,
    table: &str,
    store: &IndexStore,
) -> Option<EqualityIndex> {
    if !matches!(filter, Filter::And(..)) || !store.has_paged_btree_on(table) {
        return None;
    }
    let found = find_equality_index(db, filter, table, store, false)?;
    let entries = entries_at_most(&found, table, store, FEW_ROWS + 1)?;
    let few = (1..=FEW_ROWS).contains(&entries);
    let other_equality = || {
        let Some((columns, false)) = store.paged_btree_first_choice(table, filter) else {
            return false;
        };
        let mut equalities = Vec::new();
        collect_equalities(filter, &mut equalities);
        let contract = db.collection_contract_arc(table);
        columns.len() == 1
            && equalities.iter().any(|(column, literal)| {
                *column == columns[0]
                    && Equality::new(contract.as_deref(), column, literal)
                        .is_some_and(|equality| equality.keys_are_all)
            })
    };
    (few || (entries > 0 && other_equality())).then_some(found)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::RedDBOptions;
    use crate::RedDBRuntime;

    const ROWS: usize = 3_000;

    fn exec(runtime: &RedDBRuntime, sql: &str) -> u64 {
        runtime
            .execute_query(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"))
            .affected_rows
    }

    /// `on_disk`: saved rows and their indexes leave the memory, as in a server.
    fn open(directory: &tempfile::TempDir, on_disk: bool) -> RedDBRuntime {
        let options = RedDBOptions::persistent(directory.path().join("choice.rdb"))
            .with_memory_budget(256 * 1024 * 1024)
            .with_storage_profile(
                crate::storage::profile::StorageDeployPreset::PrimaryReplicaDev.selection(),
            )
            .expect("profile");
        eprintln!("on disk: {on_disk}");
        let open = || RedDBRuntime::with_options(options);
        if on_disk {
            crate::storage::RedDB::with_disk_residency_for_qualification(open)
        } else {
            open()
        }
        .expect("open")
    }

    /// `grp` has 10 values, `kind` 300 with 10 rows each, `name` and `code`
    /// one for each row, and some rows have no name.
    fn fill(runtime: &RedDBRuntime, table: &str) {
        exec(
            runtime,
            &format!(
                "CREATE TABLE {table} \
                 (id INTEGER, grp INTEGER, kind INTEGER, name TEXT, code BIGINT, note TEXT)"
            ),
        );
        for start in (0..ROWS).step_by(500) {
            let row = |i: usize| {
                let name = if i.is_multiple_of(97) {
                    "NULL".to_string()
                } else {
                    format!("'n{i}'")
                };
                let (grp, kind, code, note) = (i % 10, i % 300, i * 7, i % 3);
                format!("({i}, {grp}, {kind}, {name}, {code}, 'x{note}')")
            };
            let rows: Vec<_> = (start..start + 500).map(row).collect();
            exec(
                runtime,
                &format!(
                    "INSERT INTO {table} (id, grp, kind, name, code, note) VALUES {}",
                    rows.join(",")
                ),
            );
        }
    }

    fn chosen(runtime: &RedDBRuntime, table: &str, condition: &str) -> Option<String> {
        let sql = format!("SELECT id FROM {table} WHERE {condition}");
        let reddb_rql::ast::QueryExpr::Table(query) =
            reddb_rql::modes::parse_multi(&sql).expect("parse")
        else {
            panic!("{sql}: no table query");
        };
        let db = runtime.db();
        let filter = super::super::bound_table_filter(&db, &query).expect("filter");
        find_equality_index(&db, &filter, table, runtime.index_store_ref(), false)
            .map(|found| found.index.name)
    }

    #[test]
    fn the_index_with_the_fewest_rows_is_read_in_every_order() {
        [false, true]
            .into_iter()
            .for_each(the_index_with_the_fewest_rows_is_read_in_every_order_in);
    }

    fn the_index_with_the_fewest_rows_is_read_in_every_order_in(on_disk: bool) {
        let directory = tempfile::tempdir().expect("directory");
        let mut runtime = open(&directory, on_disk);
        fill(&runtime, "t");
        fill(&runtime, "pair");
        for sql in [
            "CREATE INDEX by_grp ON t (grp) USING HASH",
            "CREATE INDEX by_kind ON t (kind) USING BTREE",
            "CREATE INDEX by_name ON t (name) USING HASH",
            "CREATE INDEX by_pair ON pair (grp, name) USING HASH",
        ] {
            exec(&runtime, sql);
        }
        for state in ["new", "saved", "opened again"] {
            match state {
                "saved" => runtime.checkpoint().expect("checkpoint"),
                "opened again" => {
                    drop(runtime);
                    runtime = open(&directory, on_disk);
                }
                _ => {}
            }
            for (table, condition, expected) in [
                ("t", "grp = 5 AND name = 'n5'", Some("by_name")),
                ("t", "name = 'n5' AND grp = 5", Some("by_name")),
                ("t", "grp = 5 AND kind = 5", Some("by_kind")),
                ("t", "grp = 5 AND note = 'x2'", Some("by_grp")),
                ("t", "note = 'x2' AND grp = 5", Some("by_grp")),
                ("t", "code = 35 AND note = 'x2'", None),
                // No row at all is the shortest list.
                ("t", "grp = 5 AND name = 'nobody'", Some("by_name")),
                (
                    "pair",
                    "name = 'n5' AND note = 'x2' AND grp = 5",
                    Some("by_pair"),
                ),
                ("pair", "grp = 5", None),
                ("pair", "grp = 5 AND note = 'x2'", None),
            ] {
                assert_eq!(
                    chosen(&runtime, table, condition).as_deref(),
                    expected,
                    "{state}: {table}, {condition}"
                );
            }
            for sql in [
                "SELECT id FROM t WHERE grp = 5 AND name = 'n5'",
                "SELECT id FROM t WHERE grp = 5 AND name = 'n5' LIMIT 1",
                "SELECT id FROM t WHERE note = 'x2' AND kind = 5 AND code = 35 LIMIT 1",
                "SELECT id FROM t WHERE kind >= 0 AND name = 'n5'",
                "SELECT id FROM pair WHERE grp = 5 AND name = 'n5'",
            ] {
                let _ = super::super::take_last_segment_scan_stats();
                let found = runtime.execute_query(sql).expect(sql);
                assert_eq!(found.result.records.len(), 1, "{state}: {sql}");
                assert_eq!(
                    super::super::take_last_segment_scan_stats().segments_scanned,
                    0,
                    "{state}: {sql} walked the table"
                );
            }
        }
    }

    const SETS: [&[&str]; 6] = [
        &[],
        &["(grp) USING HASH", "(name) USING HASH"],
        &["(grp) USING BTREE", "(name) USING BTREE"],
        &["(grp, name) USING HASH", "(kind) USING HASH"],
        &["(grp, name) USING BTREE", "(kind) USING HASH"],
        &[
            "(code) USING BTREE",
            "(kind, grp) USING BTREE",
            "(name) USING HASH",
        ],
    ];

    const CONDITIONS: [&str; 22] = [
        "grp = 5 AND name = 'n5'",
        "name = 'n5' AND grp = 5",
        "grp = 4 AND name = 'n5'",
        "grp = 5 AND name = 'nobody'",
        "grp = 5 AND name = 'n5' AND note = 'x2'",
        "grp = 5 AND name = 'n5' AND note = 'x1'",
        "name = 'n5' AND name = 'n6'",
        "name = 'n5' AND name = 'n5'",
        "grp = 5 AND name = 5",
        "grp = '5' AND name = 'n5'",
        "grp = 5.0 AND name = 'n5'",
        "grp = 5 AND name IS NULL",
        "grp = 5 AND name = NULL",
        "grp = 5 AND kind = 15",
        "kind = 15 AND grp = 5",
        "kind = 15 AND grp = 6",
        "kind = 15 AND code > 700 AND code < 9000",
        "code >= 0 AND name = 'n5'",
        "grp IN (4, 5) AND kind = 15",
        "grp = 5 AND (name = 'n5' OR name = 'n15')",
        "NOT (grp = 5) AND kind = 14",
        "grp = 5 AND name = 'n5' AND code + 1 = 36",
    ];

    fn answer(runtime: &RedDBRuntime, sql: &str) -> Result<Vec<Vec<String>>, String> {
        let result = runtime
            .execute_query(sql)
            .map_err(|error| error.to_string())?
            .result;
        let row = |row: &UnifiedRecord| {
            let value = |name: &String| format!("{:?}", row.get(name));
            result.columns.iter().map(value).collect()
        };
        Ok(result.records.iter().map(row).collect())
    }

    /// Every table answers as the first one, which has no index.
    fn compare(runtime: &RedDBRuntime, state: &str) {
        for condition in CONDITIONS {
            for (select, tail) in [
                ("id, name", "ORDER BY id"),
                ("id", "ORDER BY id DESC LIMIT 3"),
                ("COUNT(*)", ""),
                ("SUM(code)", ""),
            ] {
                let ask = |number: usize| {
                    let sql = format!("SELECT {select} FROM t{number} WHERE {condition} {tail}");
                    answer(runtime, &sql)
                        .map_err(|error| error.replace(&format!("t{number}"), "the table"))
                };
                let expected = ask(0);
                for (number, indexes) in SETS.iter().enumerate().skip(1) {
                    assert_eq!(
                        ask(number),
                        expected,
                        "{state}, {indexes:?}: {select} WHERE {condition} {tail}"
                    );
                }
            }
        }
    }

    #[test]
    fn every_set_of_indexes_gives_the_answers_of_a_table_without_one() {
        [false, true]
            .into_iter()
            .for_each(every_set_of_indexes_gives_the_answers_of_a_table_without_one_in);
    }

    fn every_set_of_indexes_gives_the_answers_of_a_table_without_one_in(on_disk: bool) {
        let directory = tempfile::tempdir().expect("directory");
        let runtime = open(&directory, on_disk);
        for (number, indexes) in SETS.iter().enumerate() {
            fill(&runtime, &format!("t{number}"));
            for (at, index) in indexes.iter().enumerate() {
                exec(
                    &runtime,
                    &format!("CREATE INDEX t{number}_{at} ON t{number} {index}"),
                );
            }
        }
        compare(&runtime, "new");
        runtime.checkpoint().expect("checkpoint");
        compare(&runtime, "saved");
        exec(&runtime, "BEGIN");
        compare(&runtime, "in a transaction");
        exec(&runtime, "COMMIT");
        // The same rows change and go in every table, now beside the saved ones.
        for change in [
            "UPDATE {t} SET note = 'y' WHERE grp = 5 AND kind = 15",
            "UPDATE {t} SET name = 'n5' WHERE grp = 5 AND name = 'n25'",
            "UPDATE {t} SET grp = 6 WHERE kind = 15 AND note = 'y' AND grp = 5 AND id < 900",
            "DELETE FROM {t} WHERE name = 'n15' AND grp = 5",
            "DELETE FROM {t} WHERE grp = 4 AND name = 'n5'",
            "DELETE FROM {t} WHERE grp = 6 AND kind = 16",
        ] {
            let changed =
                |number: usize| exec(&runtime, &change.replace("{t}", &format!("t{number}")));
            let expected = changed(0);
            for (number, indexes) in SETS.iter().enumerate().skip(1) {
                assert_eq!(changed(number), expected, "{indexes:?}: {change}");
            }
        }
        compare(&runtime, "changed");
        runtime.checkpoint().expect("checkpoint");
        compare(&runtime, "saved again");
    }

    #[test]
    fn a_document_with_the_number_as_text_is_not_missed() {
        [false, true]
            .into_iter()
            .for_each(a_document_with_the_number_as_text_is_not_missed_in);
    }

    fn a_document_with_the_number_as_text_is_not_missed_in(on_disk: bool) {
        let directory = tempfile::tempdir().expect("directory");
        let runtime = open(&directory, on_disk);
        exec(&runtime, "CREATE DOCUMENT d");
        exec(
            &runtime,
            r#"INSERT INTO d DOCUMENT VALUES ({"grp":5,"name":"a"}), ({"grp":"5","name":"b"}), ({"grp":6,"name":"b"}), ({"grp":7,"name":"b"})"#,
        );
        exec(&runtime, "CREATE INDEX d_grp ON d (grp) USING HASH");
        for state in ["new", "saved"] {
            if state == "saved" {
                runtime.checkpoint().expect("checkpoint");
            }
            let sql = "UPDATE d SET seen = 1 WHERE grp = 5 AND name = 'b'";
            assert_eq!(exec(&runtime, sql), 1, "{state}: {sql}");
        }
        exec(&runtime, "CREATE INDEX d_name ON d (name) USING HASH");
        assert_eq!(
            chosen(&runtime, "d", "grp = 5 AND name = 'b'").as_deref(),
            Some("d_grp")
        );
        let sql = "SELECT name FROM d WHERE grp = 5 AND name = 'b'";
        let found = runtime.execute_query(sql).expect(sql);
        assert_eq!(found.result.records.len(), 1, "{sql}");
    }
}
