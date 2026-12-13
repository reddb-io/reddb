//! Local AI model cache file contracts.
//!
//! The server owns registry policy, HTTP handlers, fixture acquisition, and
//! process locks. This module owns the persisted cache layout and manifest
//! JSON shape.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use serde_json::{json, Value as JsonValue};

pub const AI_MODEL_CACHE_DIR_NAME: &str = "ai_models_cache";
pub const AI_MODEL_CACHE_STAGING_DIR_NAME: &str = ".staging";
pub const AI_MODEL_CACHE_PURGE_DIR_NAME: &str = ".purge";
pub const AI_MODEL_CACHE_MANIFEST_FILE: &str = "manifest.json";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AiModelCacheManifestFile {
    pub path: String,
    pub sha256_hex: String,
    pub size_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AiModelCacheManifest {
    pub name: String,
    pub source: String,
    pub revision: String,
    pub task: String,
    pub engine: String,
    pub dimensions: u32,
    pub installed_at_unix_ms: u64,
    pub total_size_bytes: u64,
    pub files: Vec<AiModelCacheManifestFile>,
}

pub fn ai_model_cache_root(base: &Path) -> PathBuf {
    base.join(AI_MODEL_CACHE_DIR_NAME)
}

pub fn ai_model_cache_staging_root(cache_root: &Path) -> PathBuf {
    cache_root.join(AI_MODEL_CACHE_STAGING_DIR_NAME)
}

pub fn ai_model_cache_purge_root(cache_root: &Path) -> PathBuf {
    cache_root.join(AI_MODEL_CACHE_PURGE_DIR_NAME)
}

pub fn ai_model_cache_staging_dir(cache_root: &Path, name: &str, unique: &str) -> PathBuf {
    ai_model_cache_staging_root(cache_root).join(format!("{name}-{unique}"))
}

pub fn ai_model_cache_purge_dir(cache_root: &Path, name: &str, unique: &str) -> PathBuf {
    ai_model_cache_purge_root(cache_root).join(format!("{name}-{unique}"))
}

pub fn ai_model_cache_manifest_path(model_dir: &Path) -> PathBuf {
    model_dir.join(AI_MODEL_CACHE_MANIFEST_FILE)
}

pub fn ai_model_cache_manifest_temp_path(dir: &Path) -> PathBuf {
    dir.join(format!("{AI_MODEL_CACHE_MANIFEST_FILE}.tmp"))
}

pub fn copy_ai_model_cache_artifact(source: &Path, destination: &Path) -> io::Result<u64> {
    if let Some(parent) = destination.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::copy(source, destination)
}

pub fn write_ai_model_cache_manifest(dir: &Path, bytes: &[u8]) -> io::Result<()> {
    let manifest_tmp = ai_model_cache_manifest_temp_path(dir);
    fs::write(&manifest_tmp, bytes)?;
    fs::rename(&manifest_tmp, ai_model_cache_manifest_path(dir))
}

pub fn promote_ai_model_cache_staging(
    cache_root: &Path,
    model_name: &str,
    unique: &str,
    staging_dir: &Path,
    model_dir: &Path,
) -> io::Result<()> {
    fs::create_dir_all(ai_model_cache_purge_root(cache_root))?;
    let purge_dir = ai_model_cache_purge_dir(cache_root, model_name, unique);
    if model_dir.exists() {
        fs::rename(model_dir, &purge_dir)?;
    }
    if let Err(err) = fs::rename(staging_dir, model_dir) {
        if purge_dir.exists() {
            let _ = fs::rename(&purge_dir, model_dir);
        }
        let _ = fs::remove_dir_all(staging_dir);
        return Err(err);
    }
    if purge_dir.exists() {
        let _ = fs::remove_dir_all(&purge_dir);
    }
    Ok(())
}

pub fn drop_ai_model_cache_dir(
    cache_root: &Path,
    model_dir: &Path,
    unique: &str,
) -> io::Result<bool> {
    if !model_dir.exists() {
        return Ok(false);
    }
    fs::create_dir_all(ai_model_cache_purge_root(cache_root))?;
    let model_name = model_dir
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("model");
    let purge_dir = ai_model_cache_purge_dir(cache_root, model_name, unique);
    fs::rename(model_dir, &purge_dir)?;
    let _ = fs::remove_dir_all(&purge_dir);
    Ok(true)
}

pub fn encode_ai_model_cache_manifest_json(manifest: &AiModelCacheManifest) -> io::Result<Vec<u8>> {
    let files: Vec<JsonValue> = manifest
        .files
        .iter()
        .map(|f| json!({ "path": f.path, "sha256": f.sha256_hex, "size_bytes": f.size_bytes }))
        .collect();
    let doc = json!({
        "name": manifest.name,
        "source": manifest.source,
        "revision": manifest.revision,
        "task": manifest.task,
        "engine": manifest.engine,
        "dimensions": manifest.dimensions,
        "installed_at_unix_ms": manifest.installed_at_unix_ms,
        "total_size_bytes": manifest.total_size_bytes,
        "files": files,
    });
    serde_json::to_vec(&doc)
        .map_err(|err| invalid(format!("encode AI model cache manifest: {err}")))
}

pub fn decode_ai_model_cache_manifest_json(bytes: &[u8]) -> io::Result<AiModelCacheManifest> {
    let value: JsonValue = serde_json::from_slice(bytes)
        .map_err(|err| invalid(format!("AI model cache manifest is not valid JSON: {err}")))?;
    let object = value
        .as_object()
        .ok_or_else(|| invalid("manifest is not an object"))?;
    let files_raw = object
        .get("files")
        .and_then(JsonValue::as_array)
        .ok_or_else(|| invalid("manifest field 'files' must be an array"))?;
    let mut files = Vec::with_capacity(files_raw.len());
    for (idx, raw) in files_raw.iter().enumerate() {
        let entry = raw
            .as_object()
            .ok_or_else(|| invalid(format!("manifest files[{idx}] is not an object")))?;
        files.push(AiModelCacheManifestFile {
            path: req_str(entry, "path", Some(idx))?,
            sha256_hex: req_str(entry, "sha256", Some(idx))?,
            size_bytes: req_u64(entry, "size_bytes", Some(idx))?,
        });
    }
    Ok(AiModelCacheManifest {
        name: req_str(object, "name", None)?,
        source: req_str(object, "source", None)?,
        revision: req_str(object, "revision", None)?,
        task: req_str(object, "task", None)?,
        engine: req_str(object, "engine", None)?,
        dimensions: req_u64(object, "dimensions", None)? as u32,
        installed_at_unix_ms: req_u64(object, "installed_at_unix_ms", None)?,
        total_size_bytes: req_u64(object, "total_size_bytes", None)?,
        files,
    })
}

fn req_str(
    object: &serde_json::Map<String, JsonValue>,
    key: &str,
    idx: Option<usize>,
) -> io::Result<String> {
    object
        .get(key)
        .and_then(JsonValue::as_str)
        .map(str::to_string)
        .ok_or_else(|| match idx {
            Some(i) => invalid(format!("manifest files[{i}].{key} missing")),
            None => invalid(format!("manifest field '{key}' missing or not a string")),
        })
}

fn req_u64(
    object: &serde_json::Map<String, JsonValue>,
    key: &str,
    idx: Option<usize>,
) -> io::Result<u64> {
    object
        .get(key)
        .and_then(JsonValue::as_u64)
        .ok_or_else(|| match idx {
            Some(i) => invalid(format!("manifest files[{i}].{key} missing")),
            None => invalid(format!("manifest field '{key}' missing or not a number")),
        })
}

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message.into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ai_model_cache_manifest_round_trips() {
        let manifest = AiModelCacheManifest {
            name: "mini".into(),
            source: "fixture".into(),
            revision: "abc".into(),
            task: "embedding".into(),
            engine: "candle".into(),
            dimensions: 384,
            installed_at_unix_ms: 42,
            total_size_bytes: 11,
            files: vec![AiModelCacheManifestFile {
                path: "model.bin".into(),
                sha256_hex: "00ff".into(),
                size_bytes: 11,
            }],
        };
        let bytes = encode_ai_model_cache_manifest_json(&manifest).expect("encode");
        assert_eq!(
            decode_ai_model_cache_manifest_json(&bytes).expect("decode"),
            manifest
        );
        assert!(String::from_utf8(bytes)
            .unwrap()
            .contains("\"sha256\":\"00ff\""));
    }

    #[test]
    fn ai_model_cache_paths_are_canonical() {
        let root = Path::new("/tmp/reddb");
        assert_eq!(ai_model_cache_root(root), root.join("ai_models_cache"));
        assert_eq!(
            ai_model_cache_staging_dir(root, "m", "u"),
            root.join(".staging").join("m-u")
        );
        assert_eq!(
            ai_model_cache_purge_dir(root, "m", "u"),
            root.join(".purge").join("m-u")
        );
        assert_eq!(
            ai_model_cache_manifest_temp_path(root),
            root.join("manifest.json.tmp")
        );
    }
}
