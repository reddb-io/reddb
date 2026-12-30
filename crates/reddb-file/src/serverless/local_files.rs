use std::fs::{self, File};
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

use serde_json::{json, Value as JsonValue};

use super::snapshot_head::{
    decode_serverless_snapshot_head_json, encode_serverless_snapshot_head_json,
    ServerlessSnapshotHead,
};
use super::wal_archive::{parse_serverless_sha256_hex, serverless_sha256_hex};
use crate::embedded::{RdbFileError, RdbFileResult};
use crate::layout;

pub const SERVERLESS_LOCAL_CRASH_ENV: &str = "REDDB_FILE_SERVERLESS_LOCAL_CRASH_INJECT";
pub const SERVERLESS_LOCAL_CRASH_POINTS: [&str; 12] = [
    "downloaded",
    "replacement_noted",
    "sidecar_set_aside",
    "data_set_aside",
    "set_aside_noted",
    "sidecars_removed",
    "sidecar_installed",
    "installed",
    "done",
    "generation_partly_uploaded",
    "claim_noted",
    "claimed",
];

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ServerlessLocalState {
    pub database_key: String,
    pub claims: Vec<String>,
    pub copy_of: Option<ServerlessSnapshotHead>,
    pub stamp: Option<String>,
    pub stream: Option<ServerlessStreamPosition>,
    pub replacing: Option<ServerlessReplacement>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerlessStreamPosition {
    pub last_lsn: u64,
    pub last_sha256: Option<[u8; 32]>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerlessIncoming {
    pub data_path: PathBuf,
    pub stream: Option<ServerlessStreamPosition>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerlessReplacement {
    pub set_aside: Option<String>,
    pub replay_log: bool,
    pub complete: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServerlessStart {
    Local {
        reason: &'static str,
    },
    Remote {
        reason: &'static str,
        set_aside: bool,
        replay_log: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerlessSetAside {
    pub folder: PathBuf,
    pub bytes: u64,
}

pub fn serverless_local_state_path(data_path: &Path) -> PathBuf {
    named_sibling(data_path, ".lease.json")
}

pub fn serverless_incoming_path(data_path: &Path) -> PathBuf {
    named_sibling(data_path, ".lease-incoming")
}

pub fn serverless_incoming_dir(data_path: &Path) -> PathBuf {
    named_sibling(data_path, ".lease-incoming-files")
}

pub fn arrange_serverless_incoming(
    dir: &Path,
    copied_data: &Path,
    data_path: &Path,
) -> RdbFileResult<PathBuf> {
    let from = layout::data_file_name(copied_data);
    let to = layout::data_file_name(data_path);
    if from != to {
        rename_files(dir, &from, &to)?;
    }
    sync_tree(dir)?;
    Ok(dir.join(to))
}

fn rename_files(dir: &Path, from: &str, to: &str) -> RdbFileResult<()> {
    let stem = |name: &str| name.strip_suffix(".rdb").unwrap_or(name).to_string();
    let (from_stem, to_stem) = (format!("{}.", stem(from)), format!("{}.", stem(to)));
    let entries: Vec<_> = fs::read_dir(dir)?.collect::<Result<_, _>>()?;
    for entry in entries {
        let mut path = entry.path();
        let name = entry.file_name().to_string_lossy().into_owned();
        let renamed = match name.strip_prefix(from) {
            Some(rest) => Some(format!("{to}{rest}")),
            None => name
                .strip_prefix(&from_stem)
                .map(|rest| format!("{to_stem}{rest}")),
        };
        if let Some(renamed) = renamed {
            let target = dir.join(renamed);
            fs::rename(&path, &target)?;
            path = target;
        }
        if path.is_dir() {
            rename_files(&path, from, to)?;
        }
    }
    Ok(())
}

fn sync_tree(path: &Path) -> RdbFileResult<()> {
    if !path.is_dir() {
        return sync_file(path);
    }
    for entry in fs::read_dir(path)? {
        sync_tree(&entry?.path())?;
    }
    sync_dir(path);
    Ok(())
}

fn named_sibling(data_path: &Path, suffix: &str) -> PathBuf {
    let name = layout::data_file_name(data_path);
    layout::sibling_path(data_path, &format!("{name}{suffix}"))
}

impl ServerlessLocalState {
    pub fn load(data_path: &Path) -> RdbFileResult<Option<Self>> {
        match fs::read(serverless_local_state_path(data_path)) {
            Ok(bytes) => Ok(Self::decode(&bytes)),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(err) => Err(err.into()),
        }
    }

    pub fn store(&self, data_path: &Path) -> RdbFileResult<()> {
        let path = serverless_local_state_path(data_path);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let temp = named_sibling(data_path, ".lease.tmp");
        let result = (|| -> RdbFileResult<()> {
            fs::write(&temp, self.encode()?)?;
            sync_file(&temp)?;
            fs::rename(&temp, &path)?;
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(&temp);
        }
        result?;
        sync_dir_of(&path);
        Ok(())
    }

    fn encode(&self) -> RdbFileResult<Vec<u8>> {
        let copy_of = match &self.copy_of {
            Some(head) => serde_json::from_slice(&encode_serverless_snapshot_head_json(head)?)
                .map_err(invalid)?,
            None => JsonValue::Null,
        };
        let replacing = self.replacing.as_ref().map(|replacing| {
            json!({
                "set_aside": replacing.set_aside,
                "replay_log": replacing.replay_log,
                "complete": replacing.complete,
            })
        });
        let stream = self.stream.map(|stream| {
            json!({
                "last_lsn": stream.last_lsn,
                "last_sha256": stream.last_sha256.map(|sha| serverless_sha256_hex(&sha)),
            })
        });
        serde_json::to_vec(&json!({
            "database_key": self.database_key,
            "claims": self.claims,
            "copy_of": copy_of,
            "stamp": self.stamp,
            "stream": stream,
            "replacing": replacing,
        }))
        .map_err(invalid)
    }

    fn decode(bytes: &[u8]) -> Option<Self> {
        let value: JsonValue = serde_json::from_slice(bytes).ok()?;
        let text = |value: &JsonValue| value.as_str().map(str::to_string);
        let copy_of = match value.get("copy_of")? {
            JsonValue::Null => None,
            head => {
                Some(decode_serverless_snapshot_head_json(&serde_json::to_vec(head).ok()?).ok()?)
            }
        };
        let replacing = match value.get("replacing")? {
            JsonValue::Null => None,
            replacing => Some(ServerlessReplacement {
                set_aside: replacing.get("set_aside").and_then(text),
                replay_log: replacing.get("replay_log")?.as_bool()?,
                complete: replacing.get("complete")?.as_bool()?,
            }),
        };
        let stream = value.get("stream").and_then(|stream| {
            Some(ServerlessStreamPosition {
                last_lsn: stream.get("last_lsn")?.as_u64()?,
                last_sha256: match stream.get("last_sha256")? {
                    JsonValue::Null => None,
                    sha => Some(parse_serverless_sha256_hex(sha.as_str()?).ok()?),
                },
            })
        });
        Some(Self {
            database_key: text(value.get("database_key")?)?,
            claims: value
                .get("claims")?
                .as_array()?
                .iter()
                .map(text)
                .collect::<Option<_>>()?,
            copy_of,
            stamp: value.get("stamp").and_then(text),
            stream,
            replacing,
        })
    }

    pub fn has_nothing_of_its_own(&self, data_path: &Path) -> bool {
        self.copy_of.is_some()
            && (self.claims.is_empty()
                || (self.stamp.is_some() && self.stamp == serverless_local_stamp(data_path)))
    }
}

pub fn choose_serverless_start(
    data_path: &Path,
    state: Option<&ServerlessLocalState>,
    head: &ServerlessSnapshotHead,
    replays_log: bool,
) -> ServerlessStart {
    let remote = |reason, set_aside, replay_log| ServerlessStart::Remote {
        reason,
        set_aside,
        replay_log,
    };
    if let Some(replacing) = state.and_then(|state| state.replacing.as_ref()) {
        return remote(
            "an earlier start was interrupted while it loaded the remote copy",
            replacing.set_aside.is_some(),
            replacing.replay_log && replays_log && head.claim_id.is_none(),
        );
    }
    if !data_path.exists() {
        return remote(
            "there is no local data file",
            sidecars(data_path).iter().any(|path| holds_files(path)),
            false,
        );
    }
    let state = state.filter(|state| state.database_key == head.database_key);
    if let (Some(state), Some(claim)) = (state, head.claim_id.as_ref()) {
        if state.claims.contains(claim) {
            return ServerlessStart::Local {
                reason: "no other server has claimed the remote store since this one",
            };
        }
    }
    if state.is_some_and(|state| state.copy_of.as_ref() == Some(head)) {
        return ServerlessStart::Local {
            reason: "the local files already hold this remote copy",
        };
    }
    if head.claim_id.is_none() {
        let copied = state.is_some_and(|state| {
            state.claims.is_empty() && state.copy_of.is_some() && state.replacing.is_none()
        });
        return remote(
            "the remote copy was written by an older version, so its writer is unknown",
            !copied,
            replays_log && !copied,
        );
    }
    let reason = match state {
        Some(_) => "another server has claimed the remote store since",
        None => "nothing next to the local files tells whether they are newer",
    };
    remote(
        reason,
        !state.is_some_and(|state| state.has_nothing_of_its_own(data_path)),
        false,
    )
}

pub fn install_serverless_copy(
    data_path: &Path,
    state: &mut ServerlessLocalState,
    head: &ServerlessSnapshotHead,
    incoming: &ServerlessIncoming,
    set_aside: Option<String>,
    replay_log: bool,
) -> RdbFileResult<Option<ServerlessSetAside>> {
    serverless_local_crash_point("downloaded");
    let replacing = state.replacing.get_or_insert(ServerlessReplacement {
        complete: set_aside.is_none(),
        set_aside,
        replay_log,
    });
    replacing.replay_log &= replay_log;
    let replacing = replacing.clone();
    state.store(data_path)?;
    serverless_local_crash_point("replacement_noted");

    let folder = replacing
        .set_aside
        .as_ref()
        .map(|name| layout::sibling_path(data_path, name));
    if let (Some(folder), false) = (&folder, replacing.complete) {
        fs::create_dir_all(folder)?;
        for path in sidecars(data_path) {
            if holds_files(&path) {
                set_file_aside(data_path, &path, folder, replacing.replay_log)?;
                serverless_local_crash_point("sidecar_set_aside");
            }
        }
        if data_path.exists() {
            set_file_aside(data_path, data_path, folder, false)?;
        }
        sync_dir_of(data_path);
        serverless_local_crash_point("data_set_aside");
        if let Some(replacing) = state.replacing.as_mut() {
            replacing.complete = true;
        }
        state.store(data_path)?;
    }
    serverless_local_crash_point("set_aside_noted");

    if !replacing.replay_log {
        for path in sidecars(data_path) {
            empty_path(&path)?;
        }
    }
    serverless_local_crash_point("sidecars_removed");
    let several_files = incoming.data_path != serverless_incoming_path(data_path);
    if several_files {
        let from = incoming.data_path.parent().unwrap_or(Path::new(""));
        let to = data_path.parent().unwrap_or(Path::new(""));
        for path in sidecars(&incoming.data_path) {
            if holds_files(&path) {
                let target = to.join(path.strip_prefix(from).map_err(invalid)?);
                if let Some(parent) = target.parent() {
                    fs::create_dir_all(parent)?;
                }
                remove_path(&target)?;
                fs::rename(&path, &target)?;
                sync_dir_of(&target);
            }
        }
        serverless_local_crash_point("sidecar_installed");
    }
    fs::rename(&incoming.data_path, data_path)?;
    sync_dir_of(data_path);
    if several_files {
        remove_path(&serverless_incoming_dir(data_path))?;
    }
    serverless_local_crash_point("installed");

    state.database_key.clone_from(&head.database_key);
    state.claims.clear();
    state.copy_of = Some(head.clone());
    state.stamp = None;
    state.stream = incoming.stream;
    state.replacing = None;
    state.store(data_path)?;
    serverless_local_crash_point("done");
    Ok(folder.map(|folder| ServerlessSetAside {
        bytes: size_of(&folder),
        folder,
    }))
}

pub fn serverless_local_stamp(data_path: &Path) -> Option<String> {
    let part = |path: &Path| -> Option<String> {
        let metadata = match fs::metadata(path) {
            Ok(metadata) => metadata,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Some("-".into()),
            Err(_) => return None,
        };
        let changed = metadata.modified().ok()?.duration_since(UNIX_EPOCH).ok()?;
        Some(format!("{}:{}", metadata.len(), changed.as_nanos()))
    };
    let mut parts = vec![part(data_path)?];
    for path in write_logs(data_path) {
        parts.push(part(&path)?);
    }
    Some(parts.join(" "))
}

fn write_logs(data_path: &Path) -> Vec<PathBuf> {
    let beside = layout::unified_wal_path(data_path);
    let dedicated = layout::unified_wal_path_in(&layout::support_dir_for(data_path), data_path);
    [beside, dedicated]
        .iter()
        .flat_map(|log| {
            (0..layout::MAX_WAL_LANES).map(|lane| layout::unified_wal_lane_path(log, lane))
        })
        .collect()
}

fn sidecars(data_path: &Path) -> Vec<PathBuf> {
    let beside = layout::unified_wal_path(data_path);
    let mut paths: Vec<PathBuf> = (0..layout::MAX_WAL_LANES)
        .map(|lane| layout::unified_wal_lane_path(&beside, lane))
        .collect();
    paths.extend([
        layout::logical_wal_path(data_path),
        layout::engine_wal_path(data_path),
        layout::pager_dwb_path(data_path),
        layout::pager_dwb_shadow_path(data_path),
        layout::shm_path(data_path),
        layout::physical_metadata_json_path(data_path),
        layout::physical_metadata_binary_path(data_path),
        layout::result_cache_l2_path(data_path),
        named_sibling(data_path, ".warmup"),
    ]);
    let journal = layout::physical_metadata_journal_prefix(data_path);
    let parent = match data_path.parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => Path::new("."),
    };
    let mut entries: Vec<PathBuf> = fs::read_dir(parent)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|entry| entry.file_name().to_string_lossy().starts_with(&journal))
        .map(|entry| layout::sibling_path(data_path, &entry.file_name().to_string_lossy()))
        .collect();
    entries.sort();
    paths.extend(entries);
    paths.push(named_sibling(data_path, ".ops"));
    let support = layout::support_dir_for(data_path);
    let kept = ["logs", crate::host::SCRATCH_DIR_NAME, "credentials.v1"];
    let mut entries: Vec<PathBuf> = fs::read_dir(&support)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|entry| {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            !kept.contains(&name.as_ref()) && !name.ends_with(".lock")
        })
        .map(|entry| support.join(entry.file_name()))
        .collect();
    entries.sort();
    paths.extend(entries);
    paths
}

fn set_file_aside(data_path: &Path, from: &Path, folder: &Path, copy: bool) -> RdbFileResult<()> {
    let parent = data_path.parent().unwrap_or(Path::new(""));
    let to = folder.join(from.strip_prefix(parent).map_err(invalid)?);
    if let Some(parent) = to.parent() {
        fs::create_dir_all(parent)?;
    }
    remove_path(&to)?;
    if copy {
        copy_path(from, &to)?;
    } else {
        let is_dir = from.is_dir();
        fs::rename(from, &to)?;
        if is_dir {
            fs::create_dir_all(from)?;
        }
    }
    sync_dir_of(&to);
    Ok(())
}

fn copy_path(from: &Path, to: &Path) -> RdbFileResult<()> {
    if from.is_dir() {
        fs::create_dir_all(to)?;
        for entry in fs::read_dir(from)? {
            let entry = entry?;
            copy_path(&entry.path(), &to.join(entry.file_name()))?;
        }
        sync_dir(to);
        return Ok(());
    }
    fs::copy(from, to)?;
    sync_file(to)
}

fn remove_path(path: &Path) -> RdbFileResult<()> {
    let result = if path.is_dir() {
        fs::remove_dir_all(path)
    } else {
        fs::remove_file(path)
    };
    match result {
        Err(err) if err.kind() != std::io::ErrorKind::NotFound => Err(err.into()),
        _ => Ok(()),
    }
}

fn empty_path(path: &Path) -> RdbFileResult<()> {
    let is_dir = path.is_dir();
    remove_path(path)?;
    if is_dir {
        fs::create_dir_all(path)?;
    }
    Ok(())
}

fn holds_files(path: &Path) -> bool {
    if !path.is_dir() {
        return path.exists();
    }
    fs::read_dir(path)
        .into_iter()
        .flatten()
        .flatten()
        .any(|entry| holds_files(&entry.path()))
}

fn size_of(path: &Path) -> u64 {
    if !path.is_dir() {
        return fs::metadata(path).map_or(0, |metadata| metadata.len());
    }
    fs::read_dir(path)
        .into_iter()
        .flatten()
        .flatten()
        .map(|entry| size_of(&entry.path()))
        .sum()
}

fn sync_file(path: &Path) -> RdbFileResult<()> {
    fs::OpenOptions::new().write(true).open(path)?.sync_all()?;
    Ok(())
}

fn sync_dir_of(path: &Path) {
    if let Some(parent) = path.parent() {
        sync_dir(parent);
    }
}

fn sync_dir(path: &Path) {
    if cfg!(not(windows)) {
        let path = if path.as_os_str().is_empty() {
            Path::new(".")
        } else {
            path
        };
        let _ = File::open(path).and_then(|dir| dir.sync_all());
    }
}

fn invalid(err: impl std::fmt::Display) -> RdbFileError {
    RdbFileError::InvalidOperation(format!("serverless local files: {err}"))
}

#[doc(hidden)]
pub fn serverless_local_crash_point(point: &str) {
    if std::env::var(SERVERLESS_LOCAL_CRASH_ENV).ok().as_deref() == Some(point) {
        std::process::exit(173);
    }
}
