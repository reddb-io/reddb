//! Application cache calls from a database owner over the embedded transport.
use super::error_code;
use crate::json::Value;
use crate::presentation::cache::{
    cache_field, cache_hit_json, cache_miss_json, cache_policy, decode_blob, validate_cache_text,
    validate_tags, CachePutInput, KEY_BYTES_MAX, NAMESPACE_BYTES_MAX,
};
use crate::serde_json::JsonDecode;
use crate::storage::cache::blob::{BlobCache, BlobCachePut, CachePresence};

type RpcError = (&'static str, String);

fn invalid(message: impl Into<String>) -> RpcError {
    (error_code::INVALID_PARAMS, message.into())
}

fn text<'a>(
    params: &'a Value,
    name: &str,
    limit: usize,
    allow_empty: bool,
) -> Result<&'a str, RpcError> {
    let value = params
        .get(name)
        .and_then(Value::as_str)
        .ok_or_else(|| invalid(format!("expected cache {name}")))?;
    validate_cache_text(value, limit, allow_empty).map_err(invalid)?;
    Ok(value)
}

pub(super) fn dispatch(cache: &BlobCache, method: &str, params: &Value) -> Result<Value, RpcError> {
    let namespace = text(params, "namespace", NAMESPACE_BYTES_MAX, false)?;
    // Separate owner namespaces from query results and HTTP tenant namespaces.
    let namespace = format!("embedded-cache:{namespace}");
    let key = || text(params, "key", KEY_BYTES_MAX, false);
    Ok(match method {
        "cache.get" => {
            let key = key()?;
            match cache.get(&namespace, key) {
                Some(hit) => cache_hit_json(key, &hit),
                None => cache_miss_json(key),
            }
        }
        "cache.put" => {
            let key = key()?;
            let mut body = params.as_object().expect("validated cache fields").clone();
            body.remove("namespace");
            body.remove("key");
            let input = CachePutInput::from_json_value(Value::Object(body)).map_err(invalid)?;
            validate_tags(&input.tags).map_err(invalid)?;
            let bytes = decode_blob(&input.value).map_err(|(_, msg)| invalid(msg))?;
            let policy = cache_policy(input.ttl_ms, input.policy).map_err(invalid)?;
            cache
                .put(
                    namespace,
                    key,
                    BlobCachePut::new(bytes)
                        .with_tags(input.tags)
                        .with_policy(policy),
                )
                .map_err(|err| {
                    (
                        error_code::QUERY_ERROR,
                        format!("cache put failed: {err:?}"),
                    )
                })?;
            crate::json!({ "ok": true })
        }
        "cache.exists" => {
            let status = match cache.exists(&namespace, key()?) {
                CachePresence::Absent => "absent",
                CachePresence::Present => "present",
                CachePresence::MaybePresent => "maybe",
            };
            crate::json!({ "status": status })
        }
        "cache.invalidate" => crate::json!({ "removed": cache.invalidate_key(&namespace, key()?) }),
        "cache.invalidate_prefix" => {
            let prefix = text(params, "prefix", KEY_BYTES_MAX, true)?;
            crate::json!({ "removed": cache.invalidate_prefix(&namespace, prefix) })
        }
        "cache.invalidate_tags" => {
            let tags: Vec<String> = cache_field(params, "tags")
                .map_err(invalid)?
                .ok_or_else(|| invalid("cache tags are required"))?;
            validate_tags(&tags).map_err(invalid)?;
            let tags: Vec<_> = tags.iter().map(String::as_str).collect();
            crate::json!({ "removed": cache.invalidate_tags(&namespace, &tags) })
        }
        "cache.flush_namespace" => {
            cache.invalidate_namespace(&namespace);
            crate::json!({ "ok": true })
        }
        _ => {
            return Err((
                error_code::INVALID_REQUEST,
                format!("unknown cache method: {method}"),
            ))
        }
    })
}
