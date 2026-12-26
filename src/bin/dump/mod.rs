//! `red dump`: writes tables, documents and key-value collections as JSON
//! lines that `red restore` reads back.

mod definitions;
mod secrets;
mod vectors;

use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use reddb::auth::AuthStore;
use reddb::catalog::CollectionModel;
use reddb::cli::types::FlagValue;
use reddb::json::{Map, Value as JsonValue};
use reddb::physical::CollectionContract;
use reddb::runtime::query_request::ParamValue;
use reddb::runtime::RowExpiry;
use reddb::storage::{EntityData, UnifiedEntity};
use reddb::RedDBRuntime;
use reddb_engine::storage::system_collection_names::canonical_or_self;
use reddb_rql::ast::InsertEntityType;
use reddb_types::encoding::base64::Base64;
use reddb_types::Value;

use definitions::Definitions;
pub(super) use definitions::{Contents, KIND as DEFINITIONS_KIND};
pub(super) use secrets::{Found as FoundSecrets, Secrets};
pub(super) use vectors::OddVectors;

#[derive(Default)]
pub(super) struct Summary {
    pub(super) path: Option<String>,
    pub(super) rows: usize,
    pub(super) collections: usize,
    pub(super) secret_keys: usize,
    /// Passwords and secrets that aren't in the dump.
    pub(super) secrets: usize,
    pub(super) not_included: Vec<String>,
}

pub(super) fn run(flags: &HashMap<String, FlagValue>) -> Result<Summary, String> {
    // Opening a path that doesn't exist creates a database, and its dump
    // would be an empty one that looks fine.
    if let Some(path) = super::flag_string(flags, "path").filter(|path| !path.is_empty()) {
        if !Path::new(&path).exists() {
            return Err(format!("database '{path}' doesn't exist"));
        }
    }
    let rt = super::open_local_runtime(flags)?;
    let auth_store = super::attach_cli_vault(&rt, false)?;
    let requested = super::flag_string(flags, "collection").filter(|name| !name.is_empty());
    let targets = targets(&rt, requested.as_deref())?;
    // Say no before writing anything, not after hours of reading.
    let unsupported = unsupported(&rt, &targets)?;
    if !unsupported.is_empty() {
        return Err(unsupported_error(&unsupported));
    }
    let targets = definitions::parents_first(&rt, targets);
    let definitions = Definitions::of(&rt, &targets)?;

    let mut summary = Summary {
        path: super::flag_string(flags, "output").filter(|path| !path.is_empty()),
        collections: targets.len(),
        not_included: definitions.not_included.clone(),
        ..Summary::default()
    };
    match summary.path.clone() {
        Some(path) => write_file(Path::new(&path), |out| {
            export(
                &rt,
                auth_store.as_ref(),
                &targets,
                &definitions,
                out,
                &mut summary,
            )
        })?,
        None => {
            let mut out = BufWriter::new(io::stdout().lock());
            export(
                &rt,
                auth_store.as_ref(),
                &targets,
                &definitions,
                &mut out,
                &mut summary,
            )?;
            out.flush().map_err(write_error)?;
        }
    }
    Ok(summary)
}

fn targets(rt: &RedDBRuntime, requested: Option<&str>) -> Result<Vec<String>, String> {
    // Virtual system rows are rebuilt by the runtime, not writable imports.
    let exported = |name: &str| {
        name == "red.config"
            || name == "red.vault"
            || (name != "red" && !name.starts_with("red.") && !name.starts_with("__red_schema_"))
    };
    let store = rt.db().store();
    let mut names = match requested {
        Some(requested) => {
            let name = canonical_or_self(requested);
            if !exported(name) {
                return Err(format!("'{requested}' is internal and can't be exported"));
            }
            if store.get_collection(name).is_none() {
                return Err(format!("collection '{requested}' doesn't exist"));
            }
            let mut names = vec![name.to_string()];
            if store.get_collection("red.config").is_some() {
                names.push("red.config".to_string());
            }
            names
        }
        None => store.list_collections(),
    };
    names.retain(|name| exported(name));
    names.sort();
    names.dedup();
    Ok(names)
}

/// Collections with rows that this format can't hold. The first row is enough
/// to tell, except in a collection that mixes models: `export` catches those.
fn unsupported(rt: &RedDBRuntime, targets: &[String]) -> Result<Vec<String>, String> {
    let mut unsupported = Vec::new();
    for collection in targets {
        let contract = rt.db().collection_contract(collection);
        if declares(contract.as_ref(), CollectionModel::VAULT) {
            continue;
        }
        let mut supported = true;
        rt.for_each_dump_row(collection, |entity, _| {
            supported = is_supported(collection, contract.as_ref(), entity);
            false
        })
        .map_err(|error| format!("read '{collection}': {error}"))?;
        if !supported {
            unsupported.push(collection.clone());
        }
    }
    Ok(unsupported)
}

fn unsupported_error(collections: &[String]) -> String {
    format!(
        "`red dump` exports tables, documents and key-value collections. It can't export: {}. \
         Use --collection NAME to export one of the others, or copy the \
         whole database with a backup: https://docs.reddb.io/guide/server/#backup",
        collections.join(", ")
    )
}

fn declares(contract: Option<&CollectionContract>, model: CollectionModel) -> bool {
    contract.is_some_and(|contract| contract.declared_model == model)
}

fn is_supported(
    collection: &str,
    contract: Option<&CollectionContract>,
    entity: &UnifiedEntity,
) -> bool {
    // The versions of a CONFIG collection are ordinary rows, but importing
    // them as rows doesn't make a configuration that `GET CONFIG` can read.
    let user_config = collection != "red.config" && declares(contract, CollectionModel::CONFIG);
    matches!(entity.data, EntityData::Row(_)) && !user_config
}

/// Write beside the destination and rename at the end. A dump that fails or is
/// interrupted leaves an earlier file untouched, and no short file under the
/// requested name.
fn write_file(
    path: &Path,
    export: impl FnOnce(&mut dyn Write) -> Result<(), String>,
) -> Result<(), String> {
    let existing = fs::metadata(path).ok();
    if existing
        .as_ref()
        .is_some_and(|existing| !existing.is_file())
    {
        // A pipe or a device such as /dev/stdout must not be replaced.
        let file = OpenOptions::new().write(true).open(path);
        let mut out = BufWriter::new(file.map_err(write_error)?);
        export(&mut out)?;
        return out.flush().map_err(write_error);
    }
    // Replace the file that a symbolic link points to, not the link.
    let target = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let mut partial = target.clone().into_os_string();
    partial.push(".partial");
    let partial = PathBuf::from(partial);
    let result = (|| {
        match fs::remove_file(&partial) {
            Err(error) if error.kind() != io::ErrorKind::NotFound => {
                return Err(write_error(error))
            }
            _ => {}
        }
        let file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&partial)
            .map_err(write_error)?;
        if let Some(existing) = existing {
            file.set_permissions(existing.permissions())
                .map_err(write_error)?;
        }
        let mut out = BufWriter::new(file);
        export(&mut out)?;
        let file = out
            .into_inner()
            .map_err(|error| write_error(error.into_error()))?;
        file.sync_all().map_err(write_error)?;
        drop(file);
        fs::rename(&partial, &target).map_err(write_error)
    })();
    if result.is_err() {
        let _ = fs::remove_file(&partial);
    }
    result
}

fn write_error(error: io::Error) -> String {
    format!("write failed: {error}")
}

fn write_line(out: &mut dyn Write, line: &JsonValue) -> Result<(), String> {
    let mut text = String::new();
    line.write_compact_to(&mut text)
        .map_err(|_| "a value can't be written as JSON".to_string())?;
    writeln!(out, "{text}").map_err(write_error)
}

fn export(
    rt: &RedDBRuntime,
    auth_store: Option<&Arc<AuthStore>>,
    targets: &[String],
    definitions: &Definitions,
    out: &mut dyn Write,
    summary: &mut Summary,
) -> Result<(), String> {
    write_line(out, &definitions.to_line())?;
    if let Some(auth_store) = auth_store {
        let blob = auth_store
            .vault_kv_export_encrypted()
            .map_err(|error| error.to_string())?;
        if let Some(blob) = blob {
            let mut keys = auth_store.vault_kv_keys();
            keys.sort();
            summary.secret_keys = keys.len();
            write_line(
                out,
                &reddb::json!({
                    "kind": "reddb.vault_kv.v1",
                    "encrypted": true,
                    "keys": keys,
                    "blob": blob,
                }),
            )?;
        }
    }
    for collection in targets {
        let contract = rt.db().collection_contract(collection);
        if declares(contract.as_ref(), CollectionModel::VAULT) {
            export_vault(rt, collection, out, summary)?;
            continue;
        }
        let has_default_ttl = rt.db().collection_default_ttl_ms(collection).is_some();
        let config = collection == "red.config";
        let owners = if config {
            rt.dump_owners(&mut summary.not_included)
                .map_err(|err| format!("read collection owners: {err}"))?
        } else {
            Vec::new()
        };
        let mut written = Ok(());
        rt.for_each_dump_row(collection, |entity, expiry| {
            if config && is_owner_record(entity) {
                return true;
            }
            written = match &entity.data {
                EntityData::Row(row) if is_supported(collection, contract.as_ref(), entity) => {
                    let fields = row
                        .iter_fields()
                        .map(|(name, value)| {
                            let value = encode_value(value, enum_variants(contract.as_ref(), name));
                            summary.secrets += secrets::marks(&value);
                            (name.to_string(), value)
                        })
                        .collect::<Map<_, _>>();
                    summary.rows += 1;
                    if fields.is_empty() && !row.columns.is_empty() {
                        Err(format!("'{collection}' has a row without column names"))
                    } else {
                        let mut line = row_line(collection, contract.as_ref(), fields);
                        // `null`: the default time to live of the table
                        // doesn't apply to this row.
                        if has_default_ttl || expiry.expires_at_ms.is_some() {
                            line.insert(EXPIRES_AT.to_string(), number(expiry.expires_at_ms));
                        }
                        if expiry.ttl_ms.is_some() {
                            line.insert(TTL_MS.to_string(), number(expiry.ttl_ms));
                        }
                        write_line(out, &JsonValue::Object(line))
                    }
                }
                _ => Err(unsupported_error(std::slice::from_ref(collection))),
            };
            written.is_ok()
        })
        .map_err(|error| format!("read '{collection}': {error}"))?;
        written?;
        for (key, value) in owners {
            let fields = [("key", key), ("value", value)]
                .map(|(name, text)| (name.to_string(), encode_value(&Value::text(text), &[])));
            summary.rows += 1;
            let fields = fields.into_iter().collect();
            let line = row_line(collection, contract.as_ref(), fields);
            write_line(out, &JsonValue::Object(line))?;
        }
    }
    Ok(())
}

/// Whether `entity` is a row that [`RedDBRuntime::dump_owners`] replaces.
fn is_owner_record(entity: &UnifiedEntity) -> bool {
    let key = entity.data.as_row().and_then(|row| row.get_field("key"));
    matches!(key, Some(Value::Text(key)) if key.starts_with("collection_tenants.red.created."))
}

fn row_line(
    collection: &str,
    contract: Option<&CollectionContract>,
    fields: Map<String, JsonValue>,
) -> Map<String, JsonValue> {
    let mut line = Map::new();
    line.insert(
        "collection".to_string(),
        JsonValue::String(collection.to_string()),
    );
    let model = if declares(contract, CollectionModel::Document) {
        Some("document")
    } else if declares(contract, CollectionModel::KV) && collection != "red.config" {
        Some("kv")
    } else {
        None
    };
    if let Some(model) = model {
        line.insert("model".to_string(), JsonValue::String(model.to_string()));
    }
    line.insert("fields".to_string(), JsonValue::Object(fields));
    line
}

const EXPIRES_AT: &str = "expires_at_ms";
const TTL_MS: &str = "ttl_ms";

fn number(value: Option<u64>) -> JsonValue {
    value.map_or(JsonValue::Null, |value| match i64::try_from(value) {
        Ok(value) => JsonValue::Integer(value),
        Err(_) => JsonValue::Decimal(value.to_string()),
    })
}

/// When the row of `line` expires. `None`: the dump doesn't tell, because it is
/// from an earlier version or the row never expires.
pub(super) fn expiry(line: &Map<String, JsonValue>) -> Result<Option<RowExpiry>, String> {
    let read = |key: &str| match line.get(key) {
        None | Some(JsonValue::Null) => Ok(None),
        Some(value) => value
            .as_u64()
            .map(Some)
            .ok_or_else(|| format!("{key} {value} isn't a time in milliseconds")),
    };
    let expiry = RowExpiry {
        expires_at_ms: read(EXPIRES_AT)?,
        ttl_ms: read(TTL_MS)?,
    };
    Ok(line.contains_key(EXPIRES_AT).then_some(expiry))
}

fn export_vault(
    rt: &RedDBRuntime,
    collection: &str,
    out: &mut dyn Write,
    summary: &mut Summary,
) -> Result<(), String> {
    let records = rt
        .export_vault_collection_records(collection)
        .map_err(|error| error.to_string())?;
    // A newly opened database declares an empty red.vault even when no vault
    // pager exists. There is no secret to seal.
    if records.is_empty() {
        return Ok(());
    }
    summary.rows += records.len();
    let store = rt.db().store();
    let pager = store
        .pager()
        .ok_or("vault dump requires persistent storage")?;
    let vault = reddb::auth::vault::Vault::open(pager).map_err(|error| error.to_string())?;
    let state = reddb::auth::vault::VaultState {
        kv: HashMap::from([
            ("collection".into(), collection.to_string()),
            ("format_version".into(), store.format_version().to_string()),
            ("records".into(), reddb::json!(records).to_string_compact()),
        ]),
        ..Default::default()
    };
    let blob = vault
        .seal_logical_export(&state)
        .map_err(|error| error.to_string())?;
    write_line(
        out,
        &reddb::json!({
            "kind": "reddb.vault_entries.v1",
            "encrypted": true,
            "blob": blob,
        }),
    )
}

fn enum_variants<'a>(contract: Option<&'a CollectionContract>, column: &str) -> &'a [String] {
    contract
        .and_then(|contract| {
            contract
                .declared_columns
                .iter()
                .find(|declared| declared.name == column)
        })
        .map_or(&[], |column| column.enum_variants.as_slice())
}

/// `Value::to_json` is made for query answers. For some types a column of the
/// same type doesn't accept that JSON, or reads another value from it, so
/// those are written in a form that `red restore` can turn back.
fn encode_value(value: &Value, enum_variants: &[String]) -> JsonValue {
    let tagged = |tag: &str, value: JsonValue| {
        JsonValue::Object([(tag.to_string(), value)].into_iter().collect())
    };
    match value {
        Value::Password(_) | Value::Secret(_) => secrets::mark(),
        Value::Blob(bytes) => tagged("$bytes", JsonValue::String(Base64::Standard.encode(bytes))),
        // JSON has no such numbers, and one would replace the whole line by `null`.
        Value::Float(number) if !number.is_finite() => {
            let name = if number.is_nan() {
                "NaN"
            } else if *number > 0.0 {
                "Infinity"
            } else {
                "-Infinity"
            };
            tagged("$float", JsonValue::String(name.to_string()))
        }
        Value::Array(items) => tagged(
            "$array",
            JsonValue::Array(
                items
                    .iter()
                    .map(|item| encode_value(item, enum_variants))
                    .collect(),
            ),
        ),
        Value::EnumValue(index) => match enum_variants.get(usize::from(*index)) {
            Some(variant) => JsonValue::String(variant.clone()),
            None => value.to_json(),
        },
        Value::Date(_) | Value::Time(_) | Value::Money(_) | Value::Temperature(_) => {
            JsonValue::String(value.display_string())
        }
        Value::KeyRef(key) => JsonValue::String(format!("{}:{}", key.0, key.1)),
        Value::RowRef(collection, id) | Value::VectorRef(collection, id) => {
            JsonValue::String(format!("{collection}:{id}"))
        }
        Value::DocRef(collection, id) => JsonValue::String(format!("{collection}#{id}")),
        // The numbers in a document stay numbers. Those of a column are tagged:
        // `decode_value` turns only a whole value back.
        Value::Json(_) => value.to_stored_json(),
        _ => value.to_json(),
    }
}

/// The opposite of `encode_value`, for `red restore`. A secret is `NULL`.
pub(super) fn decode_value(value: &JsonValue) -> Result<Value, String> {
    if secrets::is_mark(value) {
        return Ok(Value::Null);
    }
    if let JsonValue::Object(map) = value {
        if let (1, Some(JsonValue::Array(items))) = (map.len(), map.get("$array")) {
            let items = items.iter().map(decode_value).collect::<Result<_, _>>()?;
            return Ok(Value::Array(items));
        }
    }
    ParamValue::decode_json(value).map(Into::into)
}

/// How `red restore` inserts a line. Dumps made before v1.62.24 don't name the
/// model, and neither do rows of a table.
pub(super) fn entity_type(line: &Map<String, JsonValue>) -> Result<InsertEntityType, String> {
    let Some(model) = line.get("model") else {
        return Ok(InsertEntityType::Row);
    };
    match model.as_str() {
        Some("document") => Ok(InsertEntityType::Document),
        Some("kv") => Ok(InsertEntityType::Kv),
        _ => Err(format!("unknown model {model}")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_that_json_would_change_come_back_the_same() {
        let values = [
            Value::Blob(vec![0, 1, 255]),
            Value::Float(f64::INFINITY),
            Value::Float(f64::NEG_INFINITY),
            Value::Array(vec![
                Value::Integer(16_777_217),
                Value::text("a"),
                Value::Array(vec![Value::Blob(vec![7])]),
            ]),
        ];
        for value in values {
            let line = encode_value(&value, &[]).to_string_compact();
            let json: JsonValue = reddb::json::from_str(&line).expect("valid JSON");
            assert_eq!(decode_value(&json), Ok(value), "{line}");
        }
        let nan = decode_value(&encode_value(&Value::Float(f64::NAN), &[]));
        assert!(matches!(nan, Ok(Value::Float(number)) if number.is_nan()));
    }

    #[test]
    fn the_numbers_of_a_document_stay_numbers() {
        let fields = [
            ("n", Value::DecimalText("18446744073709551615".to_string())),
            ("safe", Value::Integer(9_007_199_254_740_993)),
            ("small", Value::Integer(7)),
        ];
        let mut body = Vec::new();
        let named: Vec<_> = fields.iter().map(|(name, value)| (*name, value)).collect();
        reddb_types::document_body_codec::encode(&named, &mut body).expect("a document");

        let line = encode_value(&Value::Json(body), &[]).to_string_compact();
        let expected = r#"{"n":18446744073709551615,"safe":9007199254740993,"small":7}"#;
        assert_eq!(line, expected);
        let json: JsonValue = reddb::json::from_str(&line).expect("valid JSON");
        let restored = decode_value(&json).expect("a value");
        assert_eq!(restored, Value::Json(expected.as_bytes().to_vec()));
    }

    #[test]
    fn a_secret_is_only_marked_and_comes_back_empty() {
        let secret = || Value::Secret(b"hidden".to_vec());
        let password = Value::Password("hash".to_string());
        let value = Value::Array(vec![Value::text("***"), secret(), password]);
        let line = encode_value(&value, &[]);
        assert_eq!(secrets::marks(&line), 2);
        let line = line.to_string_compact();
        assert!(!line.contains("hidden") && !line.contains("hash"), "{line}");
        let json: JsonValue = reddb::json::from_str(&line).expect("valid JSON");
        let empty = Value::Array(vec![Value::text("***"), Value::Null, Value::Null]);
        assert_eq!(decode_value(&json), Ok(empty));
        assert_eq!(decode_value(&encode_value(&secret(), &[])), Ok(Value::Null));
    }

    #[test]
    fn a_failed_dump_leaves_the_earlier_file() {
        let directory = tempfile::tempdir().expect("fixture");
        let path = directory.path().join("dump.jsonl");
        let dump = |text: &str, result: Result<(), String>| {
            write_file(&path, |out| {
                out.write_all(text.as_bytes()).map_err(write_error)?;
                result
            })
        };
        assert!(dump("first", Err("disk".into())).is_err());
        assert_eq!(fs::read_dir(directory.path()).expect("list").count(), 0);
        dump("second", Ok(())).expect("write");
        assert!(dump("third", Err("disk".into())).is_err());
        dump("fourth", Ok(())).expect("write again");
        assert!(dump("fifth", Err("disk".into())).is_err());
        assert_eq!(fs::read_to_string(&path).expect("dump"), "fourth");
        assert_eq!(fs::read_dir(directory.path()).expect("list").count(), 1);
    }
}
