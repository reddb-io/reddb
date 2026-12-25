//! Local files against the remote copy, at a start with a writer lease.
//!
//! The rules and the steps on disk are in `reddb_file::serverless`. This part
//! fetches and checks the copy, keeps other processes out and tells the
//! operator which copy is used.

use std::path::Path;
use std::time::{Duration, Instant};

use reddb_file::{
    arrange_serverless_incoming, choose_serverless_start, install_serverless_copy,
    serverless_incoming_dir, serverless_incoming_path, ServerlessIncoming, ServerlessLocalState,
    ServerlessSnapshotHead, ServerlessStart, ServerlessStreamPosition,
};

use crate::runtime::serverless_wal_archive::{
    generation_created_at_ms, last_archived_lsn, restore_generation, RestoredStream,
};
use crate::storage::backend::{AtomicRemoteBackend, RemoteBackend};

/// What the remote head names.
#[derive(Clone, Copy)]
pub(super) enum RemoteCopy<'a> {
    /// One database file.
    Snapshot(&'a dyn RemoteBackend),
    /// All files of a database, and the write log archived since.
    Generation(&'a dyn AtomicRemoteBackend),
}

/// Why the data folder can't be used for this start.
#[derive(Debug)]
pub(super) enum Refused {
    /// It can't be written, has no room, or doesn't support file locks. A
    /// server that keeps its files elsewhere can still start.
    Folder {
        why: String,
        /// The folder can hold confirmed rows that are not in the remote copy.
        newer_rows: bool,
    },
    /// Starting elsewhere would not help, or would hide confirmed rows.
    Start(String),
}

/// Make the data folder ready for a start with the remote head `head`: keep the
/// local files, or replace them with the copy that `head` names.
///
/// `needs_folder`: this kind of server can only run in its data folder. It then
/// opens the local files itself and reports what is wrong with them.
///
/// `newer_rows` of a refusal is set here only.
///
/// Returns where the archived write log of a generation continues. `None`: the
/// local files are newer than the archive, so they start a new generation.
pub(super) fn prepare_data_folder(
    copy: RemoteCopy<'_>,
    head: &ServerlessSnapshotHead,
    data_path: &Path,
    replays_log: bool,
    needs_folder: bool,
) -> Result<Option<RestoredStream>, Refused> {
    let state = load(data_path).map_err(folder)?;
    let has_newer_rows = data_path.exists()
        && !state
            .as_ref()
            .is_some_and(|state| state.has_nothing_of_its_own(data_path));
    prepare(copy, head, data_path, state, replays_log, needs_folder).map_err(
        |refused| match refused {
            Refused::Folder { why, .. } => Refused::Folder {
                why,
                newer_rows: has_newer_rows,
            },
            refused => refused,
        },
    )
}

fn folder(why: String) -> Refused {
    Refused::Folder {
        why,
        newer_rows: false,
    }
}

fn prepare(
    copy: RemoteCopy<'_>,
    head: &ServerlessSnapshotHead,
    data_path: &Path,
    state: Option<ServerlessLocalState>,
    replays_log: bool,
    needs_folder: bool,
) -> Result<Option<RestoredStream>, Refused> {
    let mut start = choose_serverless_start(data_path, state.as_ref(), head, replays_log);
    let mut end = None;
    let local = matches!(start, ServerlessStart::Local { .. });
    if let (true, RemoteCopy::Generation(backend), Some(state)) = (local, copy, &state) {
        let ours = head
            .claim_id
            .as_ref()
            .is_some_and(|claim| state.claims.contains(claim));
        // A claim that isn't in the head didn't succeed, so nothing was
        // written after it.
        end = state.stream.filter(|_| {
            state.copy_of.as_ref() == Some(head)
                && (!ours || state.has_nothing_of_its_own(data_path))
        });
        // The head stays the same while its writer archives more.
        let more_archived = match end {
            Some(end) => archived_after(backend, head, end.last_lsn).map_err(Refused::Start)?,
            None => !ours,
        };
        if more_archived {
            end = None;
            start = ServerlessStart::Remote {
                reason: "more was archived after the local files were loaded",
                set_aside: !state.has_nothing_of_its_own(data_path),
                replay_log: false,
            };
        }
    }
    let (reason, set_aside, replay_log) = match start {
        ServerlessStart::Local { reason } => {
            if !needs_folder {
                try_to_write(data_path).map_err(|err| {
                    folder(format!("{} can't be written: {err}", data_path.display()))
                })?;
            }
            let mut age = String::new();
            if let RemoteCopy::Generation(backend) = copy {
                if let Some(created) = generation_created_at_ms(backend, head) {
                    age = format!(". {}", age_of_copy(created));
                }
                if end.is_none() {
                    age.push_str(". The local data replaces it now");
                }
            }
            tell(&format!(
                "started with the local data in {}: {reason}{age}",
                data_path.display()
            ));
            return Ok(
                end.map(|end| RestoredStream::already_local(data_path.to_path_buf(), head, end))
            );
        }
        ServerlessStart::Remote {
            reason,
            set_aside,
            replay_log,
        } => (reason, set_aside, replay_log),
    };

    if let Some(parent) = data_path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|err| folder(format!("create {}: {err}", parent.display())))?;
    }
    let _lock = lock_local_files(data_path)?;
    let key = match (&copy, &head.generation) {
        (RemoteCopy::Generation(_), Some(generation)) => &generation.manifest_key,
        _ => &head.snapshot_key,
    };
    let fetched = match copy {
        RemoteCopy::Snapshot(backend) => fetch_file(backend, key, data_path),
        RemoteCopy::Generation(backend) => fetch_generation(backend, head, data_path),
    };
    let (incoming, restored) = fetched.map_err(|refused| {
        let unchanged = format!(
            "The local files in {} were not changed",
            data_path.display()
        );
        match refused {
            Refused::Folder { why: err, .. } => folder(format!(
                "the remote copy '{key}' could not be stored next to the local data, which needs \
                 room for both: {err}. {unchanged}"
            )),
            Refused::Start(err) => {
                Refused::Start(format!("the remote copy '{key}': {err}. {unchanged}"))
            }
        }
    })?;

    let name = format!(
        "{}.set-aside-{}-{}",
        reddb_file::layout::data_file_name(data_path),
        head.publication_sequence,
        crate::utils::now_unix_millis()
    );
    let kept = install_serverless_copy(
        data_path,
        &mut state.unwrap_or_default(),
        head,
        &incoming,
        set_aside.then_some(name),
        replay_log,
    )
    .map_err(|err| {
        folder(format!(
            "the local files in {} could not be set aside for the remote copy: {err}. Nothing \
             was deleted. The next start continues",
            data_path.display()
        ))
    })?;
    let former = match kept {
        Some(kept) => format!(
            "The former local files are in {} ({} bytes). RedDB never deletes that folder. To \
             read them, copy it and start a server without RED_LEASE_REQUIRED on the copy",
            kept.folder.display(),
            kept.bytes
        ),
        None => "No local changes were replaced".to_string(),
    };
    let mut notes = String::new();
    if let Some(restored) = &restored {
        notes = format!(
            ". {}. {} archived parts of the write log were added to it",
            age_of_copy(restored.generation_created_at_ms),
            restored.segments_replayed
        );
        let elsewhere = temporary_copies(data_path);
        if !elsewhere.is_empty() {
            // Up to v1.62.26 every restart with an archive ran in such a folder.
            notes.push_str(&format!(
                ". Earlier starts left temporary folders behind, which CAN HOLD NEWER CONFIRMED \
                 ROWS: {}",
                elsewhere.join(", ")
            ));
        }
    }
    tell(&format!(
        "started with the remote copy '{key}' in {}: {reason}. {former}{notes}",
        data_path.display()
    ));
    Ok(restored)
}

fn archived_after(
    backend: &dyn AtomicRemoteBackend,
    head: &ServerlessSnapshotHead,
    lsn: u64,
) -> Result<bool, String> {
    let writer = head
        .generation
        .as_ref()
        .and_then(|generation| generation.wal_epochs.last());
    match writer {
        Some(writer) => Ok(
            last_archived_lsn(backend, &head.database_key, writer.epoch)?
                .is_some_and(|last| last > lsn),
        ),
        None => Ok(false),
    }
}

fn age_of_copy(created_at_ms: u64) -> String {
    let seconds = crate::utils::now_unix_millis().saturating_sub(created_at_ms) / 1000;
    format!("The remote copy was made {seconds} s ago")
}

/// Folders of starts that did not use the data folder.
fn temporary_copies(data_path: &Path) -> Vec<String> {
    let name = reddb_file::layout::data_file_name(data_path);
    let mut folders: Vec<String> = std::fs::read_dir(reddb_file::host::temp_dir())
        .into_iter()
        .flatten()
        .flatten()
        .filter(|entry| {
            entry
                .file_name()
                .to_string_lossy()
                .starts_with("reddb-ephemeral-")
        })
        .map(|entry| entry.path())
        .filter(|folder| folder.join(&name).is_file())
        .map(|folder| folder.display().to_string())
        .collect();
    folders.sort();
    folders
}

/// A new process can start before the one it replaces has ended. That one may
/// still publish its last rows, so wait for it before the remote head is read.
/// `Err` when it is still there after `limit`.
pub(super) fn wait_for_folder(data_path: &Path, limit: Duration) -> Result<(), String> {
    let start = Instant::now();
    let mut told = false;
    while data_path.exists() {
        match lock_local_files(data_path) {
            Err(Refused::Start(why)) => {
                if start.elapsed() >= limit {
                    return Err(format!(
                        "{why}, still after {} s. Stop that process first",
                        limit.as_secs()
                    ));
                }
                if !told {
                    tell(&format!("{why}. Waiting for its end"));
                    told = true;
                }
                std::thread::sleep(Duration::from_millis(100));
            }
            // Other problems are handled once the remote head is known.
            _ => break,
        }
    }
    Ok(())
}

/// Without a remote head there is nothing to continue an interrupted start
/// with, and an empty database must not take the place of the local files.
pub(super) fn refuse_unfinished(data_path: &Path) -> Result<(), String> {
    let Some(replacing) = load(data_path)?.and_then(|state| state.replacing) else {
        return Ok(());
    };
    let folder = replacing.set_aside.map_or_else(
        || "none were kept: they had no changes of their own".to_string(),
        |name| {
            reddb_file::layout::sibling_path(data_path, &name)
                .display()
                .to_string()
        },
    );
    Err(format!(
        "an earlier start was interrupted while it replaced {} with the remote copy, and the \
         remote store has no HEAD.json now. Former local files: {folder}",
        data_path.display()
    ))
}

/// Some bytes more than a start writes before it takes the lease.
fn try_to_write(data_path: &Path) -> std::io::Result<()> {
    let probe = serverless_incoming_path(data_path);
    let _ = std::fs::remove_file(&probe);
    let result = std::fs::File::create(&probe).and_then(|mut file| {
        std::io::Write::write_all(&mut file, &[0u8; 64 * 1024])?;
        file.sync_all()
    });
    let _ = std::fs::remove_file(&probe);
    result
}

fn load(data_path: &Path) -> Result<Option<ServerlessLocalState>, String> {
    ServerlessLocalState::load(data_path).map_err(|err| {
        format!(
            "read {}: {err}",
            reddb_file::serverless_local_state_path(data_path).display()
        )
    })
}

/// Store the generation and its archived write log next to the local files.
fn fetch_generation(
    backend: &dyn AtomicRemoteBackend,
    head: &ServerlessSnapshotHead,
    data_path: &Path,
) -> Result<(ServerlessIncoming, Option<RestoredStream>), Refused> {
    let dir = serverless_incoming_dir(data_path);
    let _ = std::fs::remove_dir_all(&dir);
    let fetched = restore_generation(backend, head, &dir).and_then(|restored| {
        let incoming = arrange_serverless_incoming(&dir, &restored.data_path, data_path)
            .map_err(|err| err.to_string())?;
        Ok((incoming, restored))
    });
    match fetched {
        Ok((incoming, mut restored)) => {
            restored.data_path = data_path.to_path_buf();
            let stream = Some(ServerlessStreamPosition {
                last_lsn: restored.last_lsn,
                last_sha256: restored.last_sha256,
            });
            let incoming = ServerlessIncoming {
                data_path: incoming,
                stream,
            };
            Ok((incoming, Some(restored)))
        }
        Err(err) => {
            let _ = std::fs::remove_dir_all(&dir);
            Err(folder(err))
        }
    }
}

fn fetch_file(
    backend: &dyn RemoteBackend,
    key: &str,
    data_path: &Path,
) -> Result<(ServerlessIncoming, Option<RestoredStream>), Refused> {
    let incoming = serverless_incoming_path(data_path);
    let _ = std::fs::remove_file(&incoming);
    if let Err(refused) = fetch(backend, key, &incoming) {
        let _ = std::fs::remove_file(&incoming);
        return Err(refused);
    }
    let incoming = ServerlessIncoming {
        data_path: incoming,
        stream: None,
    };
    Ok((incoming, None))
}

/// Download the copy and make sure that it is a whole database file, before
/// any local file is touched.
fn fetch(backend: &dyn RemoteBackend, key: &str, to: &Path) -> Result<(), Refused> {
    let damaged = |err: String| Refused::Start(format!("it is damaged: {err}"));
    match backend.download(key, to) {
        Ok(true) => {}
        Ok(false) => return Err(Refused::Start("it does not exist".into())),
        // A backend doesn't tell a lost connection from a full disk.
        Err(err) => return Err(folder(err.to_string())),
    }
    std::fs::OpenOptions::new()
        .write(true)
        .open(to)
        .and_then(|file| file.sync_all())
        .map_err(|err| folder(err.to_string()))?;
    crate::storage::existing_store::probe_existing_store(to)
        .map_err(|_| damaged("it is not a RedDB database file".to_string()))?;
    let mut start = [0u8; 8];
    std::fs::File::open(to)
        .and_then(|mut file| std::io::Read::read_exact(&mut file, &mut start))
        .map_err(|err| damaged(err.to_string()))?;
    if &start == b"RDBSBLK1" {
        let report = reddb_file::scrub_embedded_store(to, 0, usize::MAX)
            .map_err(|err| damaged(err.to_string()))?;
        if let Some(finding) = report.findings.first() {
            return Err(damaged(format!(
                "{} {}",
                finding.zone_kind, finding.physical_identity
            )));
        }
    } else if !reddb_file::native_store_magic_matches(&start) {
        use crate::storage::engine::pager::{Pager, PagerConfig};
        Pager::open(
            to,
            PagerConfig {
                read_only: true,
                create: false,
                ..PagerConfig::default()
            },
        )
        .map_err(|err| damaged(err.to_string()))?;
    }
    Ok(())
}

/// Keep other processes out of the folder while files are moved. The lock file
/// is the one of an embedded writer. A paged writer holds the data file.
fn lock_local_files(data_path: &Path) -> Result<LocalFilesLock, Refused> {
    let lock = |file: &std::fs::File| {
        file.try_lock().map_err(|err| match err {
            // Not elsewhere either: that process can have confirmed rows that
            // are not published yet.
            std::fs::TryLockError::WouldBlock => Refused::Start(format!(
                "{} is already open for writing by another process",
                data_path.display()
            )),
            std::fs::TryLockError::Error(err) => {
                folder(format!("lock {}: {err}", data_path.display()))
            }
        })
    };
    let failed =
        |path: &Path, err: std::io::Error| folder(format!("open {}: {err}", path.display()));
    let path = reddb_file::layout::embedded_writer_lock_path(data_path);
    let file = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&path)
        .map_err(|err| failed(&path, err))?;
    lock(&file)?;
    let held = LocalFilesLock { path, _file: file };
    match std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(data_path)
    {
        Ok(data) => lock(&data)?,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(err) => return Err(failed(data_path, err)),
    }
    Ok(held)
}

struct LocalFilesLock {
    path: std::path::PathBuf,
    _file: std::fs::File,
}

impl Drop for LocalFilesLock {
    fn drop(&mut self) {
        // While the lock is still held, as the embedded writer does.
        let _ = std::fs::remove_file(&self.path);
    }
}

/// The server sets up its log after this point, so the log alone would lose
/// the message.
pub(super) fn tell(message: &str) {
    if tracing::dispatcher::has_been_set() {
        tracing::warn!(target: "reddb::serverless::lease", "{message}");
    } else {
        eprintln!("reddb: writer lease: {message}");
    }
}
