//! Shared JSON inputs, limits and result encoding for Blob Cache transports.
use crate::json::Value as JsonValue;
use crate::serde_json::JsonDecode;
use crate::storage::cache::blob::{BlobCachePolicy, L1Admission};
use crate::storage::cache::BlobCacheHit;
use base64::{engine::general_purpose::STANDARD, Engine};

pub(crate) const VALUE_BYTES_MAX: usize = 1024 * 1024;
pub(crate) const KEY_BYTES_MAX: usize = 4096;
pub(crate) const NAMESPACE_BYTES_MAX: usize = 256;
const TAG_COUNT_MAX: usize = 64;
#[derive(Default)]
pub(crate) struct CachePolicyInput {
    ttl_ms: Option<u64>,
    expires_at_unix_ms: Option<u64>,
    max_blob_bytes: Option<usize>,
    l1_admission: Option<String>,
    priority: Option<u8>,
    version: Option<u64>,
}

pub(crate) struct CachePutInput {
    pub(crate) value: String,
    pub(crate) ttl_ms: Option<u64>,
    pub(crate) tags: Vec<String>,
    pub(crate) policy: CachePolicyInput,
}

pub(crate) fn cache_fields(value: &JsonValue, allowed: &[&str]) -> Result<(), String> {
    let fields = value.as_object().ok_or("cache body must be an object")?;
    if fields.keys().any(|name| !allowed.contains(&name.as_str())) {
        return Err("unknown cache field".into());
    }
    Ok(())
}

pub(crate) fn cache_field<T: JsonDecode>(
    value: &JsonValue,
    name: &str,
) -> Result<Option<T>, String> {
    value.get(name).cloned().map(T::from_json_value).transpose()
}

pub(crate) fn cache_integer(value: &JsonValue, name: &str) -> Result<Option<u64>, String> {
    value
        .get(name)
        .map(|number| match number {
            JsonValue::Integer(number) => {
                u64::try_from(*number).map_err(|_| "negative cache integer".into())
            }
            JsonValue::Number(number)
                if number.is_finite()
                    && *number >= 0.0
                    && number.fract() == 0.0
                    && *number <= 9_007_199_254_740_991.0 =>
            {
                number
                    .to_string()
                    .parse::<u64>()
                    .map_err(|_| "invalid cache integer".into())
            }
            _ => Err("invalid cache integer".into()),
        })
        .transpose()
}

impl JsonDecode for CachePutInput {
    fn from_json_value(value: JsonValue) -> Result<Self, String> {
        cache_fields(&value, &["value", "ttl_ms", "tags", "policy"])?;
        Ok(Self {
            value: cache_field(&value, "value")?.ok_or("cache value is required")?,
            ttl_ms: cache_integer(&value, "ttl_ms")?,
            tags: cache_field(&value, "tags")?.unwrap_or_default(),
            policy: cache_field(&value, "policy")?.unwrap_or_default(),
        })
    }
}

impl JsonDecode for CachePolicyInput {
    fn from_json_value(value: JsonValue) -> Result<Self, String> {
        cache_fields(
            &value,
            &[
                "ttl_ms",
                "expires_at_unix_ms",
                "max_blob_bytes",
                "l1_admission",
                "priority",
                "version",
            ],
        )?;
        Ok(Self {
            ttl_ms: cache_integer(&value, "ttl_ms")?,
            expires_at_unix_ms: cache_integer(&value, "expires_at_unix_ms")?,
            max_blob_bytes: cache_integer(&value, "max_blob_bytes")?
                .map(usize::try_from)
                .transpose()
                .map_err(|_| "cache size is too large")?,
            l1_admission: cache_field(&value, "l1_admission")?,
            priority: cache_integer(&value, "priority")?
                .map(u8::try_from)
                .transpose()
                .map_err(|_| "cache priority is too large")?,
            version: cache_integer(&value, "version")?,
        })
    }
}

pub(crate) fn validate_cache_text(
    value: &str,
    limit: usize,
    allow_empty: bool,
) -> Result<(), &'static str> {
    if (!allow_empty && value.is_empty())
        || value.len() > limit
        || value.chars().any(char::is_control)
    {
        return Err("invalid cache key, namespace or tag");
    }
    Ok(())
}

pub(crate) fn validate_tags(tags: &[String]) -> Result<(), &'static str> {
    if tags.len() > TAG_COUNT_MAX {
        return Err("too many cache tags");
    }
    for tag in tags {
        validate_cache_text(tag, NAMESPACE_BYTES_MAX, false)?;
    }
    Ok(())
}

fn cache_hit_numbers(hit: &BlobCacheHit, now_ms: u64) -> [JsonValue; 3] {
    [
        hit.expires_at_unix_ms(),
        hit.remaining_ttl_ms_at(now_ms),
        hit.version(),
    ]
    .map(|value| {
        value
            .and_then(|v| i64::try_from(v).ok())
            .map(JsonValue::Integer)
            .unwrap_or(JsonValue::Null)
    })
}

pub(crate) fn cache_hit_json(key: &str, hit: &BlobCacheHit) -> JsonValue {
    cache_hit_json_at(key, hit, crate::utils::now_unix_millis())
}

fn cache_hit_json_at(key: &str, hit: &BlobCacheHit, now_ms: u64) -> JsonValue {
    let [expires_at, ttl_ms, version] = cache_hit_numbers(hit, now_ms);
    crate::json!({
        "key": key,
        "value": STANDARD.encode(hit.value()),
        "size_bytes": hit.value().len(),
        "expires_at_unix_ms": expires_at,
        "ttl_ms": ttl_ms,
        "version": version,
        "stale": hit.is_stale()
    })
}

/// Single HTTP GETs can encode directly into the final compact JSON buffer.
pub(crate) fn cache_hit_body(key: &str, hit: &BlobCacheHit, now_ms: u64) -> String {
    // Reserve space for the field names, punctuation and four decimal integers.
    let encoded_len = hit.value().len().div_ceil(3) * 4;
    let mut out = String::with_capacity(encoded_len + key.len() + 192);
    write_cache_hit(&mut out, key, hit, now_ms).expect("writing JSON to a String cannot fail");
    out
}

fn write_cache_hit(
    out: &mut String,
    key: &str,
    hit: &BlobCacheHit,
    now_ms: u64,
) -> std::fmt::Result {
    use reddb_types::serde_json::{write_quoted_string, write_u64};

    // Match the BTreeMap order used by the batch and RPC encoders.
    let [expires_at, ttl_ms, version] = cache_hit_numbers(hit, now_ms);
    out.push_str(r#"{"expires_at_unix_ms":"#);
    expires_at.write_compact_to(out)?;
    out.push_str(r#","key":"#);
    write_quoted_string(out, key)?;
    out.push_str(r#","size_bytes":"#);
    write_u64(out, hit.value().len() as u64)?;
    out.push_str(r#","stale":"#);
    out.push_str(if hit.is_stale() { "true" } else { "false" });
    out.push_str(r#","ttl_ms":"#);
    ttl_ms.write_compact_to(out)?;
    out.push_str(r#","value":""#);
    // The standard Base64 alphabet contains no JSON escape characters.
    STANDARD.encode_string(hit.value(), out);
    out.push_str(r#"","version":"#);
    version.write_compact_to(out)?;
    out.push('}');
    Ok(())
}

pub(crate) fn cache_miss_json(key: &str) -> JsonValue {
    crate::json!({
        "key": key,
        "value": JsonValue::Null,
        "size_bytes": JsonValue::Null,
        "expires_at_unix_ms": JsonValue::Null,
        "ttl_ms": JsonValue::Null,
        "version": JsonValue::Null,
        "stale": false
    })
}

pub(crate) fn cache_policy(
    ttl_ms: Option<u64>,
    input: CachePolicyInput,
) -> Result<BlobCachePolicy, &'static str> {
    if ttl_ms.is_some() && input.ttl_ms.is_some() && ttl_ms != input.ttl_ms {
        return Err("conflicting cache TTL values");
    }
    let mut policy = BlobCachePolicy::default().max_blob_bytes(VALUE_BYTES_MAX);
    if let Some(ttl) = ttl_ms.or(input.ttl_ms) {
        policy = policy.ttl_ms(ttl);
    }
    if let Some(expires) = input.expires_at_unix_ms {
        policy = policy.expires_at_unix_ms(expires);
    }
    if let Some(size) = input.max_blob_bytes {
        policy = policy.max_blob_bytes(size.min(VALUE_BYTES_MAX));
    }
    if let Some(priority) = input.priority {
        policy = policy.priority(priority);
    }
    if let Some(version) = input.version {
        policy = policy.version(version);
    }
    if let Some(admission) = input.l1_admission {
        policy = policy.l1_admission(match admission.as_str() {
            "auto" => L1Admission::Auto,
            "always" => L1Admission::Always,
            "never" => L1Admission::Never,
            _ => return Err("invalid cache L1 admission"),
        });
    }
    Ok(policy)
}

pub(crate) fn decode_blob(value: &str) -> Result<Vec<u8>, (u16, &'static str)> {
    if value.len() > VALUE_BYTES_MAX.div_ceil(3) * 4 {
        return Err((413, "cache value is too large"));
    }
    let bytes = STANDARD
        .decode(value)
        .map_err(|_| (400, "cache value must be standard base64"))?;
    if bytes.len() > VALUE_BYTES_MAX {
        return Err((413, "cache value is too large"));
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn http_hit_matches_compact_rpc_json_byte_for_byte() {
        let now = 1_000;
        for len in [0, 1, 2, 3, 4, 4096, VALUE_BYTES_MAX] {
            let bytes: Arc<[u8]> = (0..len).map(|i| i as u8).collect();
            for hit in [
                BlobCacheHit::new(bytes.clone(), None, None, None),
                BlobCacheHit::new(bytes.clone(), None, Some(7), Some(now + 123)),
                BlobCacheHit::new_stale(bytes.clone(), None, Some(0), Some(now - 1), 500),
                BlobCacheHit::new(bytes, None, Some(u64::MAX), Some(u64::MAX)),
            ] {
                let key = "a/\"ação\\\n東京";
                let expected = cache_hit_json_at(key, &hit, now).to_string_compact();
                let body = cache_hit_body(key, &hit, now);
                assert!(body == expected, "cache response differs at {len} bytes");
            }
        }
    }

    #[test]
    fn http_hit_allocates_only_the_response_buffer() {
        use crate::storage::no_malloc_hot_paths::measure_allocations;

        let hit = BlobCacheHit::new(Arc::from([7u8; 4096]), None, Some(1), Some(1234));
        let (body, count) = measure_allocations(|| cache_hit_body("key", &hit, 1000));
        assert_eq!(count.allocs, 1);
        assert_eq!(count.allocated_bytes, body.capacity());
    }
}
