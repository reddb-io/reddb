//! Shared JSON inputs, limits and result encoding for Blob Cache transports.
use crate::json::Value as JsonValue;
use crate::serde_json::JsonDecode;
use crate::storage::cache::blob::{BlobCachePolicy, L1Admission};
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

pub(crate) fn cache_hit_json(key: &str, hit: &crate::storage::cache::BlobCacheHit) -> JsonValue {
    let now_ms = crate::utils::now_unix_millis();
    let expires_at = hit
        .expires_at_unix_ms()
        .and_then(|value| i64::try_from(value).ok())
        .map(JsonValue::Integer)
        .unwrap_or(JsonValue::Null);
    let ttl_ms = hit
        .remaining_ttl_ms_at(now_ms)
        .and_then(|value| i64::try_from(value).ok())
        .map(JsonValue::Integer)
        .unwrap_or(JsonValue::Null);
    let version = hit
        .version()
        .and_then(|value| i64::try_from(value).ok())
        .map(JsonValue::Integer)
        .unwrap_or(JsonValue::Null);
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
