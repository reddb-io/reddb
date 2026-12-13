//! Synchronous group commit: all members wait for both WAL publication barriers.

use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, OnceLock, Weak};
use std::time::{Duration, Instant};

use super::{EmbeddedRdbArtifact, EmbeddedRdbOpen, RdbFileError, RdbFileResult};

#[derive(Clone, Copy)]
pub struct EmbeddedGroupCommitOptions {
    pub window: Duration,
    pub max_statements: usize,
    pub max_wal_bytes: u64,
}

type Completion = Arc<Mutex<Option<RdbFileResult<EmbeddedRdbOpen>>>>;

struct PendingAppend {
    payloads: Vec<Vec<u8>>,
    bytes: u64,
    completion: Completion,
    options: EmbeddedGroupCommitOptions,
    deadline: Instant,
}

#[derive(Default)]
struct GroupState {
    pending: VecDeque<PendingAppend>,
    pending_bytes: u64,
    flushing: bool,
    // Observed concurrent writers and when that observation expires.
    recent_writers: Option<(usize, Instant)>,
    failure: Option<RdbFileError>,
}

#[derive(Default)]
struct GroupCommit {
    state: Mutex<GroupState>,
    changed: Condvar,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn copy_error(error: &RdbFileError) -> RdbFileError {
    match error {
        RdbFileError::ReadLimitExceeded {
            required_bytes,
            limit_bytes,
        } => RdbFileError::ReadLimitExceeded {
            required_bytes: *required_bytes,
            limit_bytes: *limit_bytes,
        },
        RdbFileError::InvalidOperation(message) => RdbFileError::InvalidOperation(message.clone()),
        RdbFileError::ZoneUnrecoverable { zone, path } => RdbFileError::ZoneUnrecoverable {
            zone,
            path: path.clone(),
        },
        RdbFileError::Io(error) => RdbFileError::Io(match error.raw_os_error() {
            Some(code) => std::io::Error::from_raw_os_error(code),
            None => std::io::Error::new(error.kind(), error.to_string()),
        }),
    }
}

static GROUPS: OnceLock<Mutex<HashMap<PathBuf, Weak<GroupCommit>>>> = OnceLock::new();

fn coordinator(path: &Path) -> Arc<GroupCommit> {
    let key = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    let mut groups = lock(GROUPS.get_or_init(Mutex::default));
    if let Some(group) = groups.get(&key).and_then(Weak::upgrade) {
        return group;
    }
    // No worker thread or path entry survives the last active caller.
    groups.retain(|_, group| group.strong_count() != 0);
    let group = Arc::new(GroupCommit::default());
    groups.insert(key, Arc::downgrade(&group));
    group
}

struct FlushBatch<'a> {
    group: &'a GroupCommit,
    requests: Vec<PendingAppend>,
    completed: bool,
    started: Instant,
}

impl FlushBatch<'_> {
    fn complete(&mut self, mut result: RdbFileResult<EmbeddedRdbOpen>) {
        let mut state = lock(&self.group.state);
        if result.is_ok() {
            if let Some(error) = &state.failure {
                result = Err(copy_error(error));
            }
        }
        if let Err(error) = &result {
            if !matches!(error, RdbFileError::InvalidOperation(m) if m.contains("embedded wal region full"))
            {
                state.failure = Some(copy_error(error));
            }
        }
        for request in &self.requests {
            *lock(&request.completion) = Some(match &result {
                Ok(open) => Ok(open.clone()),
                Err(error) => Err(copy_error(error)),
            });
        }
        // Writers already queued behind this publication overlap its members.
        // Keep the estimate for one publication time so an idle session forgets it.
        let writers = self.requests.len().saturating_add(state.pending.len());
        let now = Instant::now();
        state.recent_writers = if result.is_ok() && writers > 1 {
            now.checked_add(now - self.started)
                .map(|until| (writers, until))
        } else {
            None
        };
        state.flushing = false;
        self.completed = true;
        self.group.changed.notify_all();
    }
}

impl Drop for FlushBatch<'_> {
    fn drop(&mut self) {
        if !self.completed {
            self.complete(Err(RdbFileError::Io(std::io::Error::other(
                "embedded group commit interrupted before durability confirmation",
            ))));
        }
    }
}

impl GroupCommit {
    fn wait_changed<'a>(&self, state: MutexGuard<'a, GroupState>) -> MutexGuard<'a, GroupState> {
        self.changed
            .wait(state)
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    #[cfg(test)]
    fn append(
        &self,
        payloads: &[Vec<u8>],
        options: EmbeddedGroupCommitOptions,
        after_enqueue: impl FnOnce(),
        write: impl FnMut(&[Vec<u8>]) -> RdbFileResult<EmbeddedRdbOpen>,
    ) -> RdbFileResult<EmbeddedRdbOpen> {
        let completion = self.enqueue(payloads, options)?;
        after_enqueue();
        self.wait(&completion, write)
    }

    fn enqueue(
        &self,
        payloads: &[Vec<u8>],
        options: EmbeddedGroupCommitOptions,
    ) -> RdbFileResult<Completion> {
        let deadline = Instant::now().checked_add(options.window).ok_or_else(|| {
            RdbFileError::InvalidOperation("embedded group commit window is too large".into())
        })?;
        let bytes = EmbeddedRdbArtifact::wal_payloads_encoded_len(payloads)?;
        let completion = Arc::new(Mutex::new(None));
        let mut state = lock(&self.state);
        if let Some(error) = &state.failure {
            return Err(copy_error(error));
        }
        // Bound queued work. One indivisible oversized operation is permitted
        // only on an empty queue; an operation is never split across commits.
        while !state.pending.is_empty()
            && (state.pending.len() >= options.max_statements.max(1)
                || state.pending_bytes.saturating_add(bytes) > options.max_wal_bytes.max(1))
        {
            state = self.wait_changed(state);
            if let Some(error) = &state.failure {
                return Err(copy_error(error));
            }
        }
        state.pending_bytes = state.pending_bytes.checked_add(bytes).ok_or_else(|| {
            RdbFileError::InvalidOperation("embedded group commit byte count overflow".into())
        })?;
        state.pending.push_back(PendingAppend {
            payloads: payloads.to_vec(),
            bytes,
            completion: Arc::clone(&completion),
            options,
            deadline,
        });
        self.changed.notify_all();
        Ok(completion)
    }

    fn wait(
        &self,
        completion: &Completion,
        mut write: impl FnMut(&[Vec<u8>]) -> RdbFileResult<EmbeddedRdbOpen>,
    ) -> RdbFileResult<EmbeddedRdbOpen> {
        loop {
            let mut state = lock(&self.state);
            if let Some(result) = lock(completion).as_ref() {
                return match result {
                    Ok(open) => Ok(open.clone()),
                    Err(error) => Err(copy_error(error)),
                };
            }
            if let Some(error) = state.failure.as_ref().map(copy_error) {
                for pending in state.pending.drain(..) {
                    *lock(&pending.completion) = Some(Err(copy_error(&error)));
                }
                state.pending_bytes = 0;
                self.changed.notify_all();
                continue;
            }
            if state.flushing {
                drop(self.wait_changed(state));
                continue;
            }
            state.flushing = true;
            let first = state
                .pending
                .front()
                .expect("unfinished caller must be queued");
            let options = first.options;
            let started = Instant::now();
            let target = state
                .recent_writers
                .filter(|(_, until)| started <= *until && !first.payloads.is_empty())
                .map_or(1, |(writers, _)| writers.min(options.max_statements.max(1)));
            let deadline = started
                .checked_add(options.window)
                .unwrap_or(first.deadline);
            let mut batch = FlushBatch {
                group: self,
                requests: Vec::new(),
                completed: false,
                started,
            };
            while state.pending.len() < target && state.pending_bytes < options.max_wal_bytes.max(1)
            {
                let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                    break;
                };
                #[cfg(windows)]
                if remaining <= Duration::from_millis(2) {
                    // Windows `Condvar::wait_timeout` rounds sub-ms waits up to
                    // the 15.625 ms system timer quantum. Yield briefly instead.
                    drop(state);
                    std::thread::yield_now();
                    state = lock(&self.state);
                    continue;
                }
                let (next, timeout) = self
                    .changed
                    .wait_timeout(state, remaining)
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                state = next;
                if timeout.timed_out() {
                    break;
                }
            }
            let mut batch_bytes = 0_u64;
            while let Some(front) = state.pending.front() {
                // An empty member fences earlier work; process it alone so it
                // never inherits a retryable full-region error from a data batch.
                if !batch.requests.is_empty()
                    && (front.payloads.is_empty()
                        || batch.requests[0].payloads.is_empty()
                        || batch.requests.len() >= options.max_statements.max(1)
                        || batch_bytes.saturating_add(front.bytes) > options.max_wal_bytes.max(1))
                {
                    break;
                }
                let request = state.pending.pop_front().expect("pending front exists");
                batch_bytes = batch_bytes.saturating_add(request.bytes);
                state.pending_bytes -= request.bytes;
                batch.requests.push(request);
            }
            self.changed.notify_all();
            drop(state);
            let payloads: Vec<Vec<u8>> = batch
                .requests
                .iter_mut()
                .flat_map(|request| std::mem::take(&mut request.payloads))
                .collect();
            batch.complete(write(&payloads));
        }
    }
}

/// A queued write is not an acknowledgement. Call wait() outside publication
/// locks; only its successful return confirms the WAL and superblock syncs.
pub struct PendingEmbeddedAppend {
    group: Arc<GroupCommit>,
    completion: Completion,
    path: PathBuf,
}

/// Keep a failed publication fenced until its owning database is closed.
/// A new store must reload the durable image before accepting more writes.
pub struct EmbeddedGroupCommitSession {
    group: Arc<GroupCommit>,
    path: PathBuf,
}

impl EmbeddedGroupCommitSession {
    pub fn fence_interrupted_write(&self) {
        let mut state = lock(&self.group.state);
        if state.failure.is_none() {
            state.failure = Some(RdbFileError::Io(std::io::Error::other(
                "logical write interrupted before durability confirmation",
            )));
        }
        self.group.changed.notify_all();
    }

    pub fn check(&self) -> RdbFileResult<()> {
        let failure = lock(&self.group.state).failure.as_ref().map(copy_error);
        if let Some(error) = failure {
            return Err(RdbFileError::Io(std::io::Error::other(format!(
                "a prior embedded WAL publication failed; close and reopen the database before writing: {error}"
            ))));
        }
        Ok(())
    }

    pub fn enqueue(
        &self,
        payloads: &[Vec<u8>],
        options: EmbeddedGroupCommitOptions,
    ) -> RdbFileResult<PendingEmbeddedAppend> {
        self.check()?;
        let completion = self.group.enqueue(payloads, options)?;
        Ok(PendingEmbeddedAppend {
            group: Arc::clone(&self.group),
            completion,
            path: self.path.clone(),
        })
    }

    pub fn append(
        &self,
        payloads: &[Vec<u8>],
        options: EmbeddedGroupCommitOptions,
    ) -> RdbFileResult<EmbeddedRdbOpen> {
        self.enqueue(payloads, options)?.wait()
    }
}

impl PendingEmbeddedAppend {
    pub fn wait(&self) -> RdbFileResult<EmbeddedRdbOpen> {
        self.group.wait(&self.completion, |batch| {
            EmbeddedRdbArtifact::append_wal_payloads(&self.path, batch)
        })
    }
}

pub(super) fn wait_for_pending_appends(path: &Path) -> RdbFileResult<()> {
    // An empty FIFO member is a publication fence, not a new WAL frame.
    let key = path.canonicalize().unwrap_or_else(|_| path.to_path_buf());
    let group = lock(GROUPS.get_or_init(Mutex::default))
        .get(&key)
        .and_then(Weak::upgrade);
    let Some(group) = group else {
        return Ok(());
    };
    {
        let state = lock(&group.state);
        if let Some(error) = &state.failure {
            return Err(copy_error(error));
        }
        if state.pending.is_empty() && !state.flushing {
            return Ok(());
        }
    }
    let completion = group.enqueue(
        &[],
        EmbeddedGroupCommitOptions {
            window: Duration::ZERO,
            max_statements: usize::MAX,
            max_wal_bytes: u64::MAX,
        },
    )?;
    group
        .wait(&completion, |batch| {
            EmbeddedRdbArtifact::append_wal_payloads(path, batch)
        })
        .map(|_| ())
}

impl EmbeddedRdbArtifact {
    pub fn group_commit_session(path: impl AsRef<Path>) -> EmbeddedGroupCommitSession {
        let path = path.as_ref();
        let path = path
            .canonicalize()
            .or_else(|_| std::path::absolute(path))
            .unwrap_or_else(|_| path.to_path_buf());
        EmbeddedGroupCommitSession {
            group: coordinator(&path),
            path,
        }
    }

    pub fn enqueue_wal_payloads_grouped(
        path: impl AsRef<Path>,
        payloads: &[Vec<u8>],
        options: EmbeddedGroupCommitOptions,
    ) -> RdbFileResult<PendingEmbeddedAppend> {
        let path = path.as_ref();
        let group = coordinator(path);
        let completion = group.enqueue(payloads, options)?;
        Ok(PendingEmbeddedAppend {
            group,
            completion,
            path: path.to_path_buf(),
        })
    }

    /// Concurrent requests share WAL + alternate-superblock publication. Every
    /// successful caller waits for the same two syncs as an ungrouped append.
    pub fn append_wal_payloads_grouped(
        path: impl AsRef<Path>,
        payloads: &[Vec<u8>],
        options: EmbeddedGroupCommitOptions,
    ) -> RdbFileResult<EmbeddedRdbOpen> {
        let path = path.as_ref();
        if payloads.is_empty() {
            return Self::open(path);
        }
        Self::enqueue_wal_payloads_grouped(path, payloads, options)?.wait()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{mpsc, Barrier};

    fn options() -> EmbeddedGroupCommitOptions {
        EmbeddedGroupCommitOptions {
            window: Duration::ZERO,
            max_statements: 32,
            max_wal_bytes: 1024 * 1024,
        }
    }

    fn temp_rdb(name: &str) -> (tempfile::TempDir, PathBuf, EmbeddedRdbOpen) {
        let dir = tempfile::tempdir().expect("directory");
        let path = dir.path().join(name);
        let open = EmbeddedRdbArtifact::create(&path).expect("artifact");
        (dir, path, open)
    }

    fn reopen_wal(path: &Path) -> Vec<Vec<u8>> {
        let open = EmbeddedRdbArtifact::open(path).expect("reopen");
        EmbeddedRdbArtifact::read_wal_payloads(&open).expect("replay")
    }

    #[test]
    fn grouped_crash_recovers_whole_publications() {
        const CHILD: &str = "REDDB_GROUP_CRASH_PATH";
        if let Some(path) = std::env::var_os(CHILD) {
            EmbeddedRdbArtifact::append_wal_payloads_grouped(
                Path::new(&path),
                &[b"replacement".to_vec(), b"delete previous".to_vec()],
                options(),
            )
            .expect("injected crash exits before returning");
            panic!("crash injection did not fire");
        }
        for point in [
            "wal_after_frame_write",
            "wal_after_frame_sync",
            "wal_after_superblock_write",
        ] {
            let (_dir, path, _) = temp_rdb("crash.rdb");
            EmbeddedRdbArtifact::append_wal_payloads(&path, &[b"original".to_vec()]).expect("seed");
            let status = std::process::Command::new(std::env::current_exe().expect("test binary"))
                .args([
                    "--exact",
                    "embedded::group_commit::tests::grouped_crash_recovers_whole_publications",
                    "--nocapture",
                ])
                .env(CHILD, &path)
                .env(super::super::CRASH_INJECT_ENV, point)
                .status()
                .expect("crash child");
            assert_eq!(status.code(), Some(173), "{point}");
            let payloads = reopen_wal(&path);
            assert!(
                payloads == vec![b"original".to_vec()]
                    || payloads
                        == vec![
                            b"original".to_vec(),
                            b"replacement".to_vec(),
                            b"delete previous".to_vec()
                        ],
                "partial publication at {point}: {payloads:?}"
            );
        }
    }

    #[test]
    fn solitary_writer_enters_publication_before_its_coalescing_deadline() {
        let (_dir, path, _) = temp_rdb("solo.rdb");
        let group = GroupCommit::default();
        // Even a previously busy but now idle session must flush immediately.
        lock(&group.state).recent_writers = Some((2, Instant::now() - Duration::from_millis(1)));
        let limits = EmbeddedGroupCommitOptions {
            window: Duration::from_secs(60),
            max_statements: 2,
            ..options()
        };
        let first = group.enqueue(&[vec![1]], limits).expect("enqueue");
        let (started, observed) = mpsc::channel();

        std::thread::scope(|scope| {
            scope.spawn(|| {
                group
                    .wait(&first, |payloads| {
                        started.send(payloads.len()).expect("observer");
                        EmbeddedRdbArtifact::append_wal_payloads(&path, payloads)
                    })
                    .expect("published");
            });
            let published = observed.recv_timeout(Duration::from_secs(5));
            if published.is_err() {
                group.enqueue(&[vec![2]], limits).expect("wake leader");
            }
            assert_eq!(published, Ok(1));
        });
        assert_eq!(reopen_wal(&path), [vec![1]]);
    }

    #[test]
    fn queued_writer_can_gather_previous_publisher_after_its_original_deadline() {
        let (_dir, path, _) = temp_rdb("handoff.rdb");
        let group = GroupCommit::default();
        let limits = EmbeddedGroupCommitOptions {
            window: Duration::from_secs(60),
            max_statements: 3,
            ..options()
        };
        let first = group.enqueue(&[vec![1]], limits).expect("first");
        let mut second = None;
        group
            .wait(&first, |payloads| {
                second = Some(group.enqueue(&[vec![2]], limits)?);
                EmbeddedRdbArtifact::append_wal_payloads(&path, payloads)
            })
            .expect("first publication");
        let second = second.expect("queued during publication");
        {
            let mut state = lock(&group.state);
            let (writers, until) = state.recent_writers.as_mut().expect("observed overlap");
            assert_eq!(*writers, 2);
            *until = Instant::now() + Duration::from_secs(10);
            state.pending.front_mut().unwrap().deadline = Instant::now();
        }
        let (published_tx, published_rx) = mpsc::channel();
        std::thread::scope(|scope| {
            let next = scope.spawn(|| {
                group
                    .wait(&second, |payloads| {
                        published_tx.send(payloads.len()).unwrap();
                        EmbeddedRdbArtifact::append_wal_payloads(&path, payloads)
                    })
                    .expect("second publication")
            });
            let limit = Instant::now() + Duration::from_secs(5);
            while !lock(&group.state).flushing && lock(&second).is_none() {
                assert!(Instant::now() < limit, "leader did not enter publication");
                std::thread::yield_now();
            }
            let third = group.enqueue(&[vec![3]], limits).expect("returning writer");
            let batch_size = published_rx.recv_timeout(Duration::from_secs(5));
            if batch_size.is_err() {
                group
                    .enqueue(&[vec![4]], limits)
                    .expect("wake a regressed leader");
            }
            assert_eq!(
                batch_size,
                Ok(2),
                "publish immediately at the observed width"
            );
            let published = next.join().expect("leader");
            let shared = group
                .wait(&third, |payloads| {
                    EmbeddedRdbArtifact::append_wal_payloads(&path, payloads)
                })
                .expect("returning writer publication");
            assert_eq!(
                published.selected_superblock.generation,
                shared.selected_superblock.generation
            );
        });
        assert_eq!(reopen_wal(&path), [vec![1], vec![2], vec![3]]);
    }

    #[test]
    fn concurrent_group_members_wait_for_one_durable_publication() {
        let (_dir, path, initial) = temp_rdb("group.rdb");
        let group = GroupCommit::default();
        let enqueued = Barrier::new(8);
        let writes = AtomicUsize::new(0);
        let generations: Vec<_> = std::thread::scope(|scope| {
            (0_u8..8)
                .map(|value| {
                    let (path, group, enqueued, writes) = (&path, &group, &enqueued, &writes);
                    scope.spawn(move || {
                        group
                            .append(
                                &[vec![value]],
                                options(),
                                || {
                                    enqueued.wait();
                                },
                                |payloads| {
                                    assert_eq!(payloads.len(), 8);
                                    writes.fetch_add(1, Ordering::Relaxed);
                                    EmbeddedRdbArtifact::append_wal_payloads(path, payloads)
                                },
                            )
                            .expect("durable append")
                            .selected_superblock
                            .generation
                    })
                })
                .collect::<Vec<_>>()
                .into_iter()
                .map(|h| h.join().expect("caller"))
                .collect()
        });
        assert_eq!(writes.load(Ordering::Relaxed), 1);
        assert!(generations
            .iter()
            .all(|g| *g == initial.selected_superblock.generation + 1));
        let mut payloads = reopen_wal(&path);
        payloads.sort();
        assert_eq!(payloads, (0_u8..8).map(|v| vec![v]).collect::<Vec<_>>());
    }

    #[test]
    fn failed_publication_rejects_every_group_member_and_poisoned_retries() {
        let group = GroupCommit::default();
        let enqueued = Barrier::new(8);
        std::thread::scope(|scope| {
            let handles: Vec<_> = (0_u8..8)
                .map(|value| {
                    let (group, enqueued) = (&group, &enqueued);
                    scope.spawn(move || {
                        group.append(
                            &[vec![value]],
                            options(),
                            || {
                                enqueued.wait();
                            },
                            |_| {
                                Err(RdbFileError::Io(std::io::Error::new(
                                    std::io::ErrorKind::PermissionDenied,
                                    "injected publication failure",
                                )))
                            },
                        )
                    })
                })
                .collect();
            for handle in handles {
                let err = handle
                    .join()
                    .expect("caller")
                    .expect_err("no durable acknowledgement");
                assert!(
                    matches!(err, RdbFileError::Io(e) if e.kind() == std::io::ErrorKind::PermissionDenied)
                );
            }
        });
        assert!(!lock(&group.state).flushing);
        let (_dir, path, _) = temp_rdb("retry.rdb");
        assert!(group.enqueue(&[b"retry".to_vec()], options()).is_err());
        GroupCommit::default()
            .append(
                &[b"retry".to_vec()],
                options(),
                || {},
                |p| EmbeddedRdbArtifact::append_wal_payloads(&path, p),
            )
            .expect("retry");
    }

    #[test]
    fn checkpoint_drains_queued_publications_before_replacing_wal() {
        let (_dir, path, _) = temp_rdb("checkpoint.rdb");
        let pending = EmbeddedRdbArtifact::enqueue_wal_payloads_grouped(
            &path,
            &[b"before snapshot".to_vec()],
            options(),
        )
        .expect("enqueue");
        let checkpoint = EmbeddedRdbArtifact::write_snapshot_with_wal_capacity(
            &path,
            b"RDST-snapshot includes pending write",
            1024,
        )
        .expect("checkpoint drains the queue itself");
        let committed = pending.wait().expect("durable publication");
        assert!(committed.selected_superblock.wal_live_bytes > 0);
        assert!(
            committed.selected_superblock.generation < checkpoint.selected_superblock.generation
        );
        assert!(EmbeddedRdbArtifact::read_wal_payloads(&checkpoint)
            .expect("wal")
            .is_empty());
    }

    #[test]
    fn checkpoint_fence_drains_retryable_full_requests_without_inheriting_their_error() {
        let (_dir, path, open) = temp_rdb("full-checkpoint.rdb");
        let header = EmbeddedRdbArtifact::wal_payloads_encoded_len(&[vec![]]).expect("header");
        EmbeddedRdbArtifact::append_wal_payloads(
            &path,
            &[vec![1; (open.manifest.wal_region_bytes - header) as usize]],
        )
        .expect("fill WAL");
        let session = EmbeddedRdbArtifact::group_commit_session(&path);
        let pending = session
            .enqueue(&[vec![2; 1024]], options())
            .expect("queued staged write");
        let checkpoint = EmbeddedRdbArtifact::write_snapshot_with_wal_capacity(
            &path,
            b"RDST-image includes the staged write",
            1024 * 1024,
        )
        .expect("fence drains full requests before checkpointing");
        assert!(matches!(
            pending.wait(),
            Err(RdbFileError::InvalidOperation(m)) if m.contains("embedded wal region full")
        ));
        session
            .check()
            .expect("capacity overflow must not poison the session");
        assert_eq!(checkpoint.manifest.wal_region_bytes, 1024 * 1024);
        assert!(EmbeddedRdbArtifact::read_wal_payloads(&checkpoint)
            .expect("reclaimed WAL")
            .is_empty());
        session
            .append(&[vec![3]], options())
            .expect("durable retry after checkpoint");
    }

    #[test]
    fn writer_panic_wakes_waiters_and_rejects_pending_work() {
        let group = GroupCommit::default();
        let first = group.enqueue(&[vec![1]], options()).expect("first");
        let second = group.enqueue(&[vec![2]], options()).expect("second");
        assert!(std::panic::catch_unwind(|| {
            let _ = group.wait(&first, |_| panic!("injected IO panic"));
        })
        .is_err());
        assert!(group
            .wait(&second, |_| panic!("failed group must not write"))
            .is_err());
        assert!(!lock(&group.state).flushing);
    }

    #[test]
    fn batch_limits_preserve_indivisible_operations() {
        let (_dir, path, _) = temp_rdb("bounds.rdb");
        let group = GroupCommit::default();
        let limits = EmbeddedGroupCommitOptions {
            max_statements: 2,
            ..options()
        };
        let first = group.enqueue(&[vec![1], vec![2]], limits).expect("first");
        let second = group.enqueue(&[vec![3]], options()).expect("second");
        let third = group.enqueue(&[vec![4]], options()).expect("third");
        group
            .wait(&first, |payloads| {
                assert_eq!(payloads, &[vec![1], vec![2], vec![3]]);
                EmbeddedRdbArtifact::append_wal_payloads(&path, payloads)
            })
            .expect("bounded first batch");
        group
            .wait(&second, |_| panic!("already completed"))
            .expect("second durable");
        group
            .wait(&third, |payloads| {
                assert_eq!(payloads, &[vec![4]]);
                EmbeddedRdbArtifact::append_wal_payloads(&path, payloads)
            })
            .expect("remaining batch");
    }

    #[test]
    fn byte_limit_allows_one_oversized_operation_without_splitting_it() {
        let (_dir, path, _) = temp_rdb("byte-bound.rdb");
        let group = GroupCommit::default();
        let limits = EmbeddedGroupCommitOptions {
            max_wal_bytes: 1,
            ..options()
        };
        let first = group
            .enqueue(&[vec![1; 100], vec![2; 100]], limits)
            .expect("indivisible oversized write");
        let second = group
            .enqueue(&[vec![3]], options())
            .expect("queued follower");
        group
            .wait(&first, |payloads| {
                assert_eq!(payloads, &[vec![1; 100], vec![2; 100]]);
                EmbeddedRdbArtifact::append_wal_payloads(&path, payloads)
            })
            .expect("first batch");
        group
            .wait(&second, |payloads| {
                assert_eq!(payloads, &[vec![3]]);
                EmbeddedRdbArtifact::append_wal_payloads(&path, payloads)
            })
            .expect("second batch");
    }

    #[test]
    fn uncertain_publication_fences_later_writes_and_checkpoints_until_session_closes() {
        let (_dir, path, _) = temp_rdb("uncertain.rdb");
        let session = EmbeddedRdbArtifact::group_commit_session(&path);
        let group = coordinator(&path);
        let completion = group
            .enqueue(&[b"possibly committed".to_vec()], options())
            .expect("enqueue");
        let result = group.wait(&completion, |payloads| {
            EmbeddedRdbArtifact::append_wal_payloads(&path, payloads)?;
            Err(RdbFileError::Io(std::io::Error::other(
                "injected uncertain result after publication",
            )))
        });
        assert!(result.is_err());
        drop(group);
        assert!(session.check().is_err());
        assert!(EmbeddedRdbArtifact::append_wal_payloads_grouped(
            &path,
            &[b"must not ACK".to_vec()],
            options()
        )
        .is_err());
        assert!(EmbeddedRdbArtifact::write_snapshot(&path, b"RDST-rolled back image").is_err());
        drop(session);
        assert_eq!(reopen_wal(&path), vec![b"possibly committed".to_vec()]);
        let session = EmbeddedRdbArtifact::group_commit_session(&path);
        session.check().expect("new session after reload");
        EmbeddedRdbArtifact::append_wal_payloads_grouped(
            &path,
            &[b"after reload".to_vec()],
            options(),
        )
        .expect("new durable write");
    }

    #[test]
    fn a_fenced_session_cannot_ack_a_concurrent_publication() {
        let (_dir, path, _) = temp_rdb("interrupted.rdb");
        let session = EmbeddedRdbArtifact::group_commit_session(&path);
        let group = coordinator(&path);
        let completion = group
            .enqueue(&[b"in flight".to_vec()], options())
            .expect("enqueue");
        let result = group.wait(&completion, |payloads| {
            let published = EmbeddedRdbArtifact::append_wal_payloads(&path, payloads)?;
            session.fence_interrupted_write();
            Ok(published)
        });
        assert!(
            result.is_err(),
            "a concurrent fence forbids a successful acknowledgment"
        );
        assert!(session.check().is_err());
    }
}
