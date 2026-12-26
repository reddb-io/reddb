//! Saves of a replica by the number of its changes (B-1223).
//!
//! A save writes the changed rows of a table one by one only while there are not
//! too many of them. After that it writes the whole table again, which takes time
//! and room on the disk. On a primary each statement looks whether a save is due
//! before that. A replica runs no such statement, so it looks before it applies
//! what the primary sent.

use std::ops::Range;
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use super::RedDBRuntime;
use crate::replication::cdc::{ChangeOperation, ChangeRecord};

/// Rows that are applied between two looks. As many as fit after the point where
/// a replica waits for a save, also if each of them leaves an old version.
const ROWS_PER_WAVE: usize = 1_024;
/// A save that failed is not repeated before each wave.
const BETWEEN_TRIES: Duration = Duration::from_secs(30);

#[derive(Default)]
pub(super) struct SavesOfReplica {
    failed: Mutex<Option<Instant>>,
}

impl SavesOfReplica {
    /// The caller holds no lock. A save that is due begins in the background, and
    /// this waits for it only when there is no room for more changes.
    pub(super) fn before_changes(&self, runtime: &RedDBRuntime) {
        let mut failed = self.failed.lock();
        if failed.is_some_and(|failed| failed.elapsed() < BETWEEN_TRIES) {
            return;
        }
        *failed = None;
        if let Err(error) = runtime.checkpoint_before_statement() {
            // The changes are applied all the same. The next periodic save tries
            // again too.
            tracing::warn!(%error, "a save by the number of changes failed on this replica");
            *failed = Some(Instant::now());
        }
    }
}

/// Parts of `changes` with up to [`ROWS_PER_WAVE`] rows. A transaction is never
/// divided, so one with more rows is a part of its own.
pub(super) fn waves(changes: &[ChangeRecord]) -> Vec<Range<usize>> {
    let mut waves = Vec::new();
    let (mut start, mut rows) = (0, 0);
    for (at, change) in changes.iter().enumerate() {
        let more = rows_of(change);
        if at > start && rows + more > ROWS_PER_WAVE {
            waves.push(start..at);
            (start, rows) = (at, 0);
        }
        rows += more;
    }
    if start < changes.len() {
        waves.push(start..changes.len());
    }
    waves
}

fn rows_of(change: &ChangeRecord) -> usize {
    match (change.operation, &change.refresh_records) {
        (ChangeOperation::Transaction, Some(members)) => members.len(),
        _ => 1,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::RedDBOptions;
    use crate::auth::{AuthConfig, AuthStore};
    use crate::replication::ReplicationConfig;
    use crate::storage::profile::StorageDeployPreset;
    use crate::{GrpcServerOptions, RedDBGrpcServer};
    use std::path::Path;
    use std::sync::Arc;

    fn open(path: &Path, replication: ReplicationConfig) -> crate::api::RedDBResult<RedDBRuntime> {
        RedDBRuntime::with_options(
            RedDBOptions::persistent(path)
                .with_storage_profile(StorageDeployPreset::PrimaryReplicaProductionHa.selection())
                .expect("profile")
                .with_replication(replication)
                .with_replica_loop_enabled(false),
        )
    }

    #[test]
    fn a_wave_ends_before_it_has_too_many_rows() {
        let change = |rows: usize| {
            let mut change = ChangeRecord::for_refresh(1, 1, "t", vec![Vec::new(); rows]);
            change.operation = ChangeOperation::Transaction;
            change
        };
        let of = |rows: &[usize]| {
            let changes: Vec<_> = rows.iter().map(|&rows| change(rows)).collect();
            let waves = waves(&changes).into_iter();
            waves.map(|wave| (wave.start, wave.end)).collect::<Vec<_>>()
        };
        assert_eq!(of(&[]), []);
        assert_eq!(of(&[1; 1_024]), [(0, 1_024)]);
        assert_eq!(of(&[1; 1_025]), [(0, 1_024), (1_024, 1_025)]);
        assert_eq!(of(&[1_000, 24, 1]), [(0, 2), (2, 3)]);
        assert_eq!(of(&[5_000, 5_000]), [(0, 1), (1, 2)]);
        assert_eq!(of(&[1, 5_000, 1]), [(0, 1), (1, 2), (2, 3)]);
    }

    /// The replica gets more changes than a save writes one by one, faster than
    /// it applies them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_replica_saves_before_a_table_has_to_be_copied() {
        const ROWS: i64 = 40_000;
        const GONE: i64 = 30_000;
        const TABLES: [&str; 2] = ["one", "many"];
        fn payload(table: &str, id: i64) -> i64 {
            3 * id + if table == "one" { 1 } else { 2 }
        }
        fn check(runtime: &RedDBRuntime, table: &str, first: i64, phase: &str) {
            use reddb_types::Value::Integer;
            let answer = runtime
                .execute_query(&format!("SELECT id, n FROM {table} ORDER BY id"))
                .unwrap_or_else(|e| panic!("{phase} {table}: {e}"));
            let records = answer.result.records;
            assert_eq!(records.len() as i64, ROWS - first, "{phase} {table}");
            // The length and the first key alone miss a duplicate replacing
            // an interior key. Compare every occurrence and its own value.
            for (id, row) in (first..ROWS).zip(&records) {
                assert_eq!(
                    row.get("id"),
                    Some(&Integer(id)),
                    "{phase} {table} key {id}"
                );
                assert_eq!(
                    row.get("n"),
                    Some(&Integer(payload(table, id))),
                    "{phase} {table} value for {id}"
                );
            }
        }
        let folder = tempfile::tempdir().expect("folder");
        let primary = open(
            &folder.path().join("primary.rdb"),
            ReplicationConfig::primary(),
        )
        .expect("primary");
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        let address = listener.local_addr().expect("address");
        let server = RedDBGrpcServer::with_options(
            primary.clone(),
            GrpcServerOptions {
                bind_addr: address.to_string(),
                tls: None,
            },
            Arc::new(AuthStore::new(AuthConfig {
                enabled: false,
                require_auth: false,
                ..AuthConfig::default()
            })),
        );
        let task = tokio::spawn(async move {
            let _ = server.serve_on(listener).await;
        });
        let endpoint = format!("http://{address}");
        let mut config = ReplicationConfig::replica(endpoint.clone());
        config.poll_interval_ms = 20;
        let path = folder.path().join("replica.rdb");
        let replica = open(&path, config.clone()).expect("replica");
        replica.start_replica_loop(endpoint);

        let (writer, reader) = (primary.clone(), replica.clone());
        tokio::task::spawn_blocking(move || {
            let run = |sql: &str| match writer.execute_query(sql) {
                Ok(answer) => answer.affected_rows,
                Err(crate::api::RedDBError::CommitUncertain { lsn, detail }) => {
                    panic!("uncertain at {lsn}, no retry: {detail}")
                }
                Err(error) => panic!("{}: {error}", &sql[..sql.len().min(60)]),
            };
            let arrived = || {
                reader
                    .wait_for_lsn(writer.primary_logical_head_lsn(), Duration::from_secs(120))
                    .expect("wait")
                    .expect("all changes arrive");
            };
            for table in TABLES {
                run(&format!("CREATE TABLE {table} (id INTEGER, n INTEGER)"));
                for from in (0..ROWS).step_by(1_000) {
                    let ids: Vec<_> = (from..from + 1_000)
                        .map(|id| format!("({id}, {})", payload(table, id)))
                        .collect();
                    let ids = ids.join(", ");
                    assert_eq!(
                        run(&format!("INSERT INTO {table} (id, n) VALUES {ids}")),
                        1_000,
                        "{table} from {from}"
                    );
                }
            }
            arrived();
            reader.checkpoint().expect("saved");
            let store = reader.db().store();
            for table in TABLES {
                assert_eq!(store.why_next_save_copies(table), None, "{table}");
                check(&writer, table, 0, "primary before deletes");
                check(&reader, table, 0, "replica before deletes");
            }

            for from in (0..GONE).step_by(500) {
                let gone = format!("WHERE id >= {from} AND id < {}", from + 500);
                assert_eq!(run(&format!("DELETE FROM one {gone}")), 500, "one {gone}");
                run("BEGIN");
                assert_eq!(run(&format!("DELETE FROM many {gone}")), 500, "many {gone}");
                run("COMMIT");
            }
            arrived();
            for table in TABLES {
                assert_eq!(store.why_next_save_copies(table), None, "{table}");
                check(&writer, table, GONE, "primary after deletes");
                check(&reader, table, GONE, "replica after deletes");
            }
            reader.checkpoint().expect("saved");
        })
        .await
        .expect("statements");

        replica.stop_replica_loop();
        task.abort();
        drop(replica);
        // A thread of the loop can hold the file for a moment longer.
        let until = Instant::now() + Duration::from_secs(60);
        let mut reopened = open(&path, config.clone());
        for _ in 0..3_000 {
            if !matches!(&reopened, Err(e) if e.to_string().contains("already open for writing")) {
                break;
            }
            assert!(
                Instant::now() < until,
                "replica file still in use after 60 seconds"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
            reopened = open(&path, config.clone());
        }
        let replica = reopened.expect("reopen replica");
        for table in TABLES {
            check(&replica, table, GONE, "reopened replica");
        }
    }
}
