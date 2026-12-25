//! Scheduled backups: which ones run, and which old ones are removed.
//!
//! `backup.enabled` turns them on. So does `RED_BACKUP_INTERVAL_SECS`, but only
//! together with the number of backups to keep: each one is a full copy, and
//! nobody should find a full disk because a server began to make them.

use super::*;
use crate::storage::backend::{BackendError, RemoteBackend};
use std::path::Path;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const ENABLED: &str = "backup.enabled";
const INTERVAL: &str = "backup.interval_secs";
const KEEP: &str = "backup.retention_count";
const INTERVAL_ENV: &str = "RED_BACKUP_INTERVAL_SECS";
const KEEP_ENV: &str = "RED_BACKUP_RETENTION_COUNT";
const DEFAULT_INTERVAL_SECS: u64 = 3600;

/// Older versions stored these two in every new database, and neither had an
/// effect. While the second is there, a stored 24 is not a wish of the user, and
/// nothing may be removed because of it. It goes when the user sets a number.
const OLD_DEFAULT_KEEP: u64 = 24;
const OLD_DEFAULT_MARK: &str = "backup.upload";

/// A whole number of at least 1, in every form that a setting can have.
fn count(value: &Value) -> Option<u64> {
    match value {
        Value::Integer(n) => u64::try_from(*n).ok(),
        Value::UnsignedInteger(n) => Some(*n),
        Value::Float(n) if n.fract() == 0.0 && *n < 9e15 => Some(*n as u64),
        Value::Text(text) => text.trim().parse().ok(),
        _ => None,
    }
    .filter(|n| *n > 0)
}

fn on_or_off(value: &Value) -> Option<bool> {
    match value {
        Value::Boolean(on) => Some(*on),
        Value::Text(text) if text.eq_ignore_ascii_case("true") => Some(true),
        Value::Text(text) if text.eq_ignore_ascii_case("false") => Some(false),
        _ => None,
    }
}

fn from_env(name: &str) -> Result<Option<u64>, String> {
    match std::env::var(name) {
        Ok(raw) if !raw.trim().is_empty() => {
            count(&Value::text(raw.as_str())).map(Some).ok_or_else(|| {
                format!("{name} is `{raw}`, but it must be a whole number of at least 1")
            })
        }
        _ => Ok(None),
    }
}

/// What `red.config` says.
#[derive(Debug, Default, Clone)]
struct Stored {
    enabled: bool,
    interval_secs: Option<u64>,
    /// An interval that `SET CONFIG` of an older version stored. It had no
    /// effect: only a signed integer had, the form of every other way to write.
    unused_interval_secs: Option<u64>,
    keep: Option<u64>,
}

#[derive(Debug, PartialEq)]
struct Plan {
    on: bool,
    /// The environment turns the backups on and says how often.
    by_env: bool,
    interval_secs: u64,
    /// How many scheduled backups stay. `None`: all of them.
    keep: Option<u64>,
    problems: Vec<String>,
}

fn plan(
    env_interval: Result<Option<u64>, String>,
    env_keep: Result<Option<u64>, String>,
    stored: Stored,
) -> Plan {
    let mut problems = Vec::new();
    // With a wrong number nothing is removed, whatever is stored.
    let keep = match env_keep {
        Ok(keep) => keep.or(stored.keep),
        Err(problem) => {
            problems.push(problem);
            None
        }
    };
    let env_interval = env_interval.unwrap_or_else(|problem| {
        problems.push(problem);
        None
    });
    let by_env = env_interval.is_some() && keep.is_some();
    if env_interval.is_some() && !by_env {
        problems.push(format!(
            "{INTERVAL_ENV} has no effect without the number of backups to keep. Every backup is \
             a full copy, so set {KEEP_ENV} too"
        ));
    }
    // An upgrade must not begin to make more copies than before if nothing
    // removes them.
    let unused = stored.unused_interval_secs;
    let begins = unused.filter(|secs| *secs >= DEFAULT_INTERVAL_SECS || keep.is_some());
    if let (Some(secs), None, true, false) = (unused, begins, stored.enabled, by_env) {
        problems.push(format!(
            "scheduled backups still run every {DEFAULT_INTERVAL_SECS} seconds and not every \
             {secs}, the value of `{INTERVAL}`: older versions ignored it, and all copies stay. \
             Set `{KEEP}`, or set `{INTERVAL}` again"
        ));
    }
    Plan {
        on: stored.enabled || by_env,
        by_env,
        interval_secs: env_interval
            .filter(|_| by_env)
            .or(stored.interval_secs)
            .or(begins)
            .unwrap_or(DEFAULT_INTERVAL_SECS),
        keep,
        problems,
    }
}

impl RedDBRuntime {
    fn stored_backup_settings(&self) -> Stored {
        let store = self.inner.db.snapshot().store();
        let get = |key| store.get_config(key);
        let keep = get(KEEP).as_ref().and_then(count);
        let untouched = keep == Some(OLD_DEFAULT_KEEP)
            && matches!(get(OLD_DEFAULT_MARK), Some(Value::Boolean(_)));
        let interval = get(INTERVAL);
        let used = matches!(interval, Some(Value::Integer(_)));
        let interval = interval.as_ref().and_then(count);
        Stored {
            enabled: get(ENABLED).as_ref().and_then(on_or_off) == Some(true),
            interval_secs: interval.filter(|_| used),
            unused_interval_secs: interval.filter(|_| !used),
            keep: keep.filter(|_| !untouched),
        }
    }

    fn backup_plan(&self) -> Plan {
        plan(
            from_env(INTERVAL_ENV),
            from_env(KEEP_ENV),
            self.stored_backup_settings(),
        )
    }

    /// Why this setup can't make an online backup.
    pub(super) fn online_backup_problem(&self) -> Option<String> {
        let db = self.inner.db.snapshot();
        if let Some(problem) = db
            .options()
            .metadata
            .get(crate::api::REMOTE_BACKEND_PROBLEM_META)
        {
            return Some(problem.clone());
        }
        db.remote_backend.as_ref()?;
        if db.path().is_none() {
            return Some("an in-memory database has no file to upload".into());
        }
        // This transport archives only the main file. Paged stores need
        // metadata sidecars even when opened with embedded options, and
        // operational stores also own manifest/collection/index files in
        // .ops. Reporting success here would publish an unrestorable snapshot.
        // A checkpoint-consistent physical bundle is required before this
        // online path can support operational-directory packaging.
        if !self.inner.embedded_single_file || db.is_paged() {
            return Some("online backup of paged or operational-directory stores requires a checkpoint-consistent physical bundle; use a fenced offline backup of the complete store layout".into());
        }
        None
    }

    /// Why the environment can't turn scheduled backups on here.
    fn scheduled_backup_problem(&self) -> Option<String> {
        let db = self.inner.db.snapshot();
        if db.options().read_only {
            return Some("this server is read-only".into());
        }
        self.online_backup_problem().or_else(|| {
            db.remote_backend
                .is_none()
                .then(|| "no remote store is configured (`RED_BACKEND`)".into())
        })
    }

    /// Start, change or stop the scheduled backups as the environment and
    /// `red.config` say now.
    pub(crate) fn apply_backup_schedule(&self) {
        let plan = self.backup_plan();
        let scheduler = &self.inner.backup_scheduler;
        let impossible = plan.by_env
            && !self.stored_backup_settings().enabled
            && self.scheduled_backup_problem().is_some();
        if !plan.on || impossible || !self.inner.db.snapshot().options().background_work {
            scheduler.stop();
            return;
        }
        scheduler.set_interval(plan.interval_secs);
        // The thread must not keep a closed database open.
        let (for_age, for_backup) = (Arc::downgrade(&self.inner), Arc::downgrade(&self.inner));
        let runtime = |inner: &std::sync::Weak<RuntimeInner>| {
            inner.upgrade().map(|inner| RedDBRuntime {
                background_tasks: None,
                inner,
            })
        };
        scheduler.start(
            move || runtime(&for_age).and_then(|runtime| runtime.newest_backup_age()),
            move || runtime(&for_backup).map(|runtime| runtime.run_scheduled_backup()),
        );
    }

    /// Say in the log which scheduled backups run. Not a part of
    /// [`Self::apply_backup_schedule`]: a server starts its log later.
    pub(crate) fn log_backup_schedule(&self) {
        let plan = self.backup_plan();
        for problem in &plan.problems {
            tracing::error!(target: "reddb::backup", "{problem}");
        }
        let status = self.backup_status();
        if status.running {
            let kept = match plan.keep {
                Some(keep) => format!("the newest {keep} of them are kept"),
                None => format!("all of them are kept, because `{KEEP}` is not set"),
            };
            tracing::info!(
                target: "reddb::backup",
                "scheduled backups are on: one every {} seconds, {kept}",
                status.interval_secs
            );
        } else if plan.by_env {
            if let Some(problem) = self.scheduled_backup_problem() {
                tracing::warn!(
                    target: "reddb::backup",
                    "{INTERVAL_ENV} is set, but this server makes no scheduled backups: {problem}"
                );
            }
        }
    }

    /// Refuse a value that can't work, or one that the environment overrides.
    pub(crate) fn check_backup_setting(&self, key: &str, value: &Value) -> RedDBResult<()> {
        let refuse = |why: String| Err(RedDBError::Query(format!("`{key}` {why}")));
        let env = match key {
            ENABLED => {
                if !value.is_null() && on_or_off(value).is_none() {
                    return refuse("must be true or false".into());
                }
                if on_or_off(value) != Some(true) && self.backup_plan().by_env {
                    return refuse(format!(
                        "can't turn scheduled backups off here: {INTERVAL_ENV} turns them on. \
                         Remove it and start the server again"
                    ));
                }
                return Ok(());
            }
            INTERVAL => INTERVAL_ENV,
            KEEP => KEEP_ENV,
            _ => return Ok(()),
        };
        if !value.is_null() && count(value).is_none() {
            return refuse("must be a whole number of at least 1".into());
        }
        // The interval of the environment counts only if it turns the backups on.
        let decides = key == KEEP || self.backup_plan().by_env;
        match from_env(env) {
            Ok(Some(set)) if decides && count(value) != Some(set) => refuse(format!(
                "has no effect here: {env} is {set}. Change that and start the server again"
            )),
            _ => Ok(()),
        }
    }

    /// After settings were written: apply them if one belongs to the schedule.
    /// Returns what the caller should know about them.
    pub(crate) fn backup_settings_written<'a>(
        &self,
        keys: impl Iterator<Item = &'a str>,
    ) -> Option<String> {
        let (mut schedule, mut interval, mut keep, mut mark) = (false, false, false, false);
        for key in keys {
            schedule |= matches!(key, ENABLED | INTERVAL | KEEP);
            interval |= key == INTERVAL;
            keep |= key == KEEP;
            mark |= key == OLD_DEFAULT_MARK;
        }
        if !schedule {
            return None;
        }
        // `SET CONFIG` stores a form that older versions ignored. The user is here
        // and sees the answer, so this one counts, also after the next start.
        let unused = self.stored_backup_settings().unused_interval_secs;
        if let Some(secs) = unused.filter(|_| interval) {
            let secs = crate::serde_json::Value::Integer(i64::try_from(secs).unwrap_or(i64::MAX));
            if let Err(error) = self.change_setting(INTERVAL, &secs) {
                tracing::warn!(
                    target: "reddb::backup",
                    "`{INTERVAL}` may have no effect: {error}"
                );
            }
        }
        // Both together come from an export of an old database.
        if keep && !mark {
            let marked = matches!(
                self.inner
                    .db
                    .snapshot()
                    .store()
                    .get_config(OLD_DEFAULT_MARK),
                Some(Value::Boolean(_))
            );
            if marked {
                if let Err(error) =
                    self.change_setting(OLD_DEFAULT_MARK, &crate::serde_json::Value::Null)
                {
                    tracing::warn!(
                        target: "reddb::backup",
                        "`{KEEP}` may have no effect: {error}"
                    );
                }
            }
        }
        self.apply_backup_schedule();
        self.log_backup_schedule();
        self.backup_plan()
            .keep
            .is_none()
            .then(|| format!("all copies of scheduled backups stay, because `{KEEP}` is not set"))
    }

    fn backup_prefixes(&self) -> (String, String) {
        let db = self.inner.db.snapshot();
        let options = db.options();
        (
            self.config_string("backup.snapshot_prefix", &options.default_snapshot_prefix()),
            self.wal_archive_prefix(),
        )
    }

    /// Where backups store the log. Older versions wrote `wal/` into every new
    /// database, so their log went to the folder where the server was started, or
    /// to the top of the bucket, and no restore found it. It counts as not set.
    pub(super) fn wal_archive_prefix(&self) -> String {
        let db = self.inner.db.snapshot();
        let default = db.options().default_wal_archive_prefix();
        let prefix = self.config_string("wal.archive.prefix", &default);
        if prefix == reddb_file::backup_wal_prefix("") {
            default
        } else {
            prefix
        }
    }

    /// How old the newest backup in the store is, whoever made it.
    fn newest_backup_age(&self) -> Option<Duration> {
        // Without a store, or if it doesn't answer, wait a whole interval.
        let unknown = Some(Duration::ZERO);
        let db = self.inner.db.snapshot();
        let Some(backend) = &db.remote_backend else {
            return unknown;
        };
        let keys = match backend.list(&self.backup_prefixes().0) {
            Ok(keys) => keys,
            Err(error) => {
                tracing::warn!(
                    target: "reddb::backup",
                    "the newest backup is not known, so the next one is made after a whole \
                     interval: {error}"
                );
                return unknown;
            }
        };
        let newest = keys
            .iter()
            .filter_map(|key| reddb_file::parse_archived_snapshot_key(key))
            .map(|(_, time)| time)
            .max()?;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        Some(now.saturating_sub(Duration::from_millis(newest)))
    }

    fn run_scheduled_backup(&self) -> crate::replication::scheduler::ScheduledBackup {
        let backup = self.run_backup(true).map_err(|error| error.to_string())?;
        let mut problem = None;
        let db = self.inner.db.snapshot();
        if let (Some(keep), Some(backend), Some(data), true) = (
            self.backup_plan().keep,
            &db.remote_backend,
            db.path(),
            backup.uploaded,
        ) {
            let (snapshots, wal) = self.backup_prefixes();
            match remove_old_backups(
                backend.as_ref(),
                (&snapshots, &wal),
                (backup.snapshot_id, backup.timestamp),
                usize::try_from(keep).unwrap_or(usize::MAX),
                data,
            ) {
                Ok(0) => {}
                Ok(removed) => tracing::info!(
                    target: "reddb::backup",
                    "removed {removed} old scheduled backup(s), the newest {keep} stay"
                ),
                Err(error) => {
                    problem = Some(format!(
                        "old scheduled backups could not be removed, so they need more and more \
                         space: {error}"
                    ));
                }
            }
        }
        Ok((backup, problem))
    }
}

/// Remove the oldest scheduled backups, so that `keep` of them stay. All others
/// stay too: those made by hand, those of another timeline, and those that
/// archived WAL segments build on, because restore points need them.
///
/// `new` is the ID and time of the backup that was just made. Nothing is removed
/// unless it can be read back whole.
fn remove_old_backups(
    backend: &dyn RemoteBackend,
    (snapshot_prefix, wal_prefix): (&str, &str),
    new: (u64, u64),
    keep: usize,
    data_path: &Path,
) -> Result<usize, BackendError> {
    use crate::storage::wal::{
        archiver::sha256_file_hex, load_scheduled_snapshot_manifest,
        publish_unified_manifest_for_prefix,
    };
    let mut backups = Vec::new();
    for key in backend.list(snapshot_prefix)? {
        if !reddb_file::is_archived_snapshot_key(&key) {
            continue;
        }
        if let Some(manifest) = load_scheduled_snapshot_manifest(backend, &key)? {
            backups.push((key, manifest));
        }
    }
    let Some((new_key, new_manifest)) = backups
        .iter()
        .find(|(_, manifest)| (manifest.snapshot_id, manifest.snapshot_time) == new)
        .cloned()
    else {
        // The new one has the file of a backup that was made by hand.
        return Ok(0);
    };
    backups.retain(|(_, manifest)| manifest.timeline_id == new_manifest.timeline_id);
    backups.sort_by_key(|(_, manifest)| std::cmp::Reverse(manifest.snapshot_time));
    let mut old = backups.split_off(keep.min(backups.len()));
    old.retain(|(key, _)| *key != new_key);
    if old.is_empty() {
        return Ok(0);
    }
    let last_archived = backend
        .list(wal_prefix)?
        .iter()
        .filter_map(|key| reddb_file::parse_archived_wal_segment_key(key))
        .map(|(_, end)| end)
        .max();
    old.retain(|(_, manifest)| last_archived.is_none_or(|end| end <= manifest.base_lsn));
    if old.is_empty() {
        return Ok(0);
    }

    let hash = match backend.local_path(&new_key) {
        Some(path) => sha256_file_hex(&path)?,
        None => {
            // Next to the database, because the system's temporary folder can be small.
            let folder = data_path
                .parent()
                .filter(|folder| !folder.as_os_str().is_empty())
                .unwrap_or(Path::new("."));
            let copy = tempfile::NamedTempFile::new_in(folder)
                .map_err(|error| BackendError::Internal(format!("no file for a check: {error}")))?;
            backend.download(&new_key, copy.path())?;
            sha256_file_hex(copy.path())?
        }
    };
    if new_manifest.snapshot_sha256.as_ref() != Some(&hash) {
        return Err(BackendError::Internal(format!(
            "the new backup `{new_key}` differs from what was uploaded"
        )));
    }
    for (key, _) in &old {
        // The manifest first: a snapshot that is left without one is still a
        // restore point, and is never removed.
        backend.delete(&reddb_file::snapshot_manifest_key(key))?;
        backend.delete(key)?;
    }
    publish_unified_manifest_for_prefix(backend, snapshot_prefix)?;
    Ok(old.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::backend::LocalBackend;
    use crate::storage::wal::{publish_scheduled_snapshot_manifest, publish_snapshot_manifest};

    fn stored(enabled: bool, keep: Option<u64>) -> Stored {
        Stored {
            enabled,
            interval_secs: Some(900),
            unused_interval_secs: None,
            keep,
        }
    }

    #[test]
    fn an_interval_that_had_no_effect_begins_only_with_a_number_to_keep() {
        let old = |secs, keep| Stored {
            interval_secs: None,
            unused_interval_secs: Some(secs),
            ..stored(true, keep)
        };
        let shorter = plan(Ok(None), Ok(None), old(300, None));
        assert_eq!(shorter.interval_secs, 3600);
        assert_eq!(shorter.problems.len(), 1);
        for number in ["3600", "300", KEEP] {
            assert!(shorter.problems[0].contains(number), "{shorter:?}");
        }
        let longer = plan(Ok(None), Ok(None), old(86400, None));
        assert_eq!((longer.interval_secs, longer.problems.len()), (86400, 0));
        let with_number = plan(Ok(None), Ok(None), old(300, Some(7)));
        assert_eq!(
            (with_number.interval_secs, with_number.problems.len()),
            (300, 0)
        );
        let from_env = plan(Ok(None), Ok(Some(7)), old(300, None));
        assert_eq!(from_env.interval_secs, 300);
    }

    #[test]
    fn a_new_interval_counts_and_the_answer_says_that_all_copies_stay() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let store = runtime.db().store();
        // What `SET CONFIG` of an older version stored.
        store.set_config_tree(INTERVAL, &crate::serde_json::Value::Number(300.0));
        let settings = runtime.stored_backup_settings();
        assert_eq!(settings.unused_interval_secs, Some(300), "{settings:?}");
        store.set_config_tree(INTERVAL, &crate::serde_json::Value::Integer(900));
        let settings = runtime.stored_backup_settings();
        assert_eq!(settings.interval_secs, Some(900), "{settings:?}");

        for (statement, all_stay) in [
            ("SET CONFIG backup.interval_secs = 300", true),
            ("SET CONFIG backup.retention_count = 5", false),
            ("SET CONFIG backup.interval_secs = 600", false),
        ] {
            let answer = runtime.execute_query(statement).expect(statement);
            assert_eq!(
                format!("{answer:?}").contains("copies"),
                all_stay,
                "{answer:?}"
            );
        }
        let settings = runtime.stored_backup_settings();
        assert_eq!(settings.interval_secs, Some(600), "{settings:?}");
        assert_eq!(settings.unused_interval_secs, None, "{settings:?}");
    }

    #[test]
    fn the_environment_needs_an_interval_and_a_number_to_keep() {
        let both = plan(Ok(Some(300)), Ok(Some(5)), stored(false, None));
        assert!(both.on && both.by_env && both.problems.is_empty());
        assert_eq!((both.interval_secs, both.keep), (300, Some(5)));
        let stored_keep = plan(Ok(Some(300)), Ok(None), stored(false, Some(7)));
        assert!(stored_keep.on && stored_keep.by_env);
        assert_eq!(stored_keep.keep, Some(7));

        let interval_only = plan(Ok(Some(300)), Ok(None), stored(false, None));
        assert!(!interval_only.on);
        assert_eq!(interval_only.problems.len(), 1, "{interval_only:?}");
        assert!(interval_only.problems[0].contains(KEEP_ENV));
        let keep_only = plan(Ok(None), Ok(Some(5)), stored(false, None));
        assert!(!keep_only.on && keep_only.problems.is_empty());
    }

    #[test]
    fn a_wrong_value_starts_and_removes_nothing() {
        let wrong = || Err("wrong".to_string());
        let interval = plan(wrong(), Ok(Some(5)), stored(false, None));
        assert!(!interval.on && interval.problems.len() == 1);
        let keep = plan(Ok(Some(300)), wrong(), stored(false, Some(7)));
        assert!(!keep.on);
        assert_eq!(keep.keep, None);
        // Backups that ran before go on, with the interval of before.
        let enabled = plan(wrong(), wrong(), stored(true, Some(7)));
        assert!(enabled.on && !enabled.by_env);
        assert_eq!((enabled.interval_secs, enabled.keep), (900, None));
    }

    #[test]
    fn enabled_backups_without_a_number_are_all_kept() {
        for interval in [None, Some(300)] {
            let plan = plan(Ok(interval), Ok(None), stored(true, None));
            assert!(plan.on && !plan.by_env);
            assert_eq!((plan.interval_secs, plan.keep), (900, None));
        }
    }

    #[test]
    fn a_number_counts_in_every_form() {
        for value in [
            Value::Integer(300),
            Value::UnsignedInteger(300),
            Value::Float(300.0),
            Value::text(" 300 "),
        ] {
            assert_eq!(count(&value), Some(300), "{value:?}");
        }
        for value in [
            Value::Integer(0),
            Value::Integer(-1),
            Value::Float(1.5),
            Value::text("5m"),
            Value::text(""),
            Value::Boolean(true),
            Value::Null,
        ] {
            assert_eq!(count(&value), None, "{value:?}");
        }
    }

    #[test]
    fn the_number_that_old_versions_stored_is_not_a_wish_of_the_user() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        let store = runtime.db().store();
        assert_eq!(runtime.stored_backup_settings().keep, None, "a new one");
        store.set_config_tree(
            "backup",
            &crate::json!({ "retention_count": 24, "upload": false }),
        );
        assert_eq!(runtime.stored_backup_settings().keep, None, "an old one");
        runtime
            .execute_query("SET CONFIG backup.retention_count = 24")
            .expect("set the same number");
        assert_eq!(runtime.stored_backup_settings().keep, Some(24));
    }

    #[test]
    fn settings_work_at_once_or_are_refused() {
        let runtime = RedDBRuntime::in_memory().expect("runtime");
        for wrong in [
            "backup.interval_secs = 0",
            "backup.interval_secs = '5m'",
            "backup.retention_count = 0",
            "backup.enabled = 'yes'",
        ] {
            let error = runtime
                .execute_query(&format!("SET CONFIG {wrong}"))
                .expect_err(wrong);
            assert!(error.to_string().contains("must be"), "{error}");
        }
        assert!(!runtime.backup_status().running);
        for right in ["backup.interval_secs = 7200", "backup.enabled = true"] {
            runtime
                .execute_query(&format!("SET CONFIG {right}"))
                .expect(right);
        }
        let status = runtime.backup_status();
        assert_eq!(
            (status.running, status.interval_secs),
            (runtime.db().options().background_work, 7200)
        );
        runtime
            .execute_query("SET CONFIG backup.enabled = false")
            .expect("turn off");
        assert!(!runtime.backup_status().running);
    }

    /// Backups at the times 1, 2, …; `true` for one that the schedule made.
    fn backups(folder: &Path, scheduled: &[bool]) -> (String, String) {
        let prefix = |name: &str| format!("{}/", folder.join(name).display());
        let snapshots = prefix("snapshots");
        std::fs::create_dir_all(folder.join("snapshots")).expect("folder");
        std::fs::create_dir_all(folder.join("wal")).expect("folder");
        for (time, scheduled) in (1u64..).zip(scheduled) {
            let key = reddb_file::archived_snapshot_key(&snapshots, time, time);
            std::fs::write(&key, format!("backup {time}")).expect("snapshot");
            let manifest = reddb_file::SnapshotManifest {
                timeline_id: "main".into(),
                snapshot_key: key.clone(),
                snapshot_id: time,
                snapshot_time: time,
                base_lsn: time * 10,
                schema_version: 1,
                format_version: 1,
                snapshot_sha256: reddb_file::sha256_file_hex(Path::new(&key)).ok(),
            };
            if *scheduled {
                publish_scheduled_snapshot_manifest(&LocalBackend, &manifest).expect("manifest");
            } else {
                publish_snapshot_manifest(&LocalBackend, &manifest).expect("manifest");
            }
        }
        (snapshots, prefix("wal"))
    }

    fn left(snapshots: &str) -> Vec<u64> {
        let mut times: Vec<u64> = LocalBackend
            .list(snapshots)
            .expect("list")
            .iter()
            .filter_map(|key| reddb_file::parse_archived_snapshot_key(key))
            .map(|(_, time)| time)
            .collect();
        times.sort_unstable();
        times
    }

    fn remove(prefixes: &(String, String), new: u64, keep: usize) -> Result<usize, BackendError> {
        remove_old_backups(
            &LocalBackend,
            (&prefixes.0, &prefixes.1),
            (new, new),
            keep,
            Path::new("data.rdb"),
        )
    }

    #[test]
    fn only_old_scheduled_backups_are_removed() {
        let folder = tempfile::tempdir().expect("folder");
        let prefixes = backups(folder.path(), &[false, true, true, false, true, true]);
        assert_eq!(remove(&prefixes, 6, 2).expect("remove"), 2);
        assert_eq!(left(&prefixes.0), [1, 4, 5, 6]);
        assert_eq!(remove(&prefixes, 6, 2).expect("again"), 0);
    }

    #[test]
    fn nothing_is_removed_if_the_new_backup_cannot_be_read() {
        let folder = tempfile::tempdir().expect("folder");
        let prefixes = backups(folder.path(), &[true, true, true]);
        let new = reddb_file::archived_snapshot_key(&prefixes.0, 3, 3);
        std::fs::write(&new, "backup").expect("cut the new backup");
        remove(&prefixes, 3, 1).expect_err("the new backup is damaged");
        assert_eq!(left(&prefixes.0), [1, 2, 3]);
    }

    #[test]
    fn a_backup_that_archived_wal_builds_on_stays() {
        let folder = tempfile::tempdir().expect("folder");
        let prefixes = backups(folder.path(), &[true, true, true]);
        let segment = reddb_file::archived_wal_segment_key(&prefixes.1, 11, 20);
        std::fs::write(segment, "[]").expect("segment");
        assert_eq!(remove(&prefixes, 3, 1).expect("remove"), 1);
        assert_eq!(left(&prefixes.0), [1, 3], "1 has the base LSN 10");
    }
}
