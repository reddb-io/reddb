use std::collections::BTreeSet;

use reddb_types::Value;

pub const MAX_INDEX_TOKENS: usize = 256;
pub const MAX_TOKEN_LEN: usize = 160;
pub const MAX_JSON_TOKEN_BUDGET: usize = 128;

pub(crate) trait TokenSink {
    fn scratch_buf(&mut self) -> &mut String;
    fn commit_scratch(&mut self);
    fn is_at_limit(&mut self) -> bool;
}

struct BTreeSetSink<'a> {
    tokens: &'a mut BTreeSet<String>,
    buf: String,
}

impl<'a> BTreeSetSink<'a> {
    fn new(tokens: &'a mut BTreeSet<String>) -> Self {
        Self {
            tokens,
            buf: String::with_capacity(64),
        }
    }
}

impl TokenSink for BTreeSetSink<'_> {
    #[inline]
    fn scratch_buf(&mut self) -> &mut String {
        &mut self.buf
    }

    #[inline]
    fn commit_scratch(&mut self) {
        if !self.buf.is_empty() && !self.tokens.contains(self.buf.as_str()) {
            self.tokens.insert(self.buf.as_str().to_owned());
        }
    }

    #[inline]
    fn is_at_limit(&mut self) -> bool {
        self.tokens.len() >= MAX_INDEX_TOKENS
    }
}

pub fn push_value_tokens(tokens: &mut BTreeSet<String>, value: &Value) {
    let mut sink = BTreeSetSink::new(tokens);
    push_value_tokens_into(&mut sink, value);
}

pub fn push_json_tokens(tokens: &mut BTreeSet<String>, bytes: &[u8]) {
    let mut sink = BTreeSetSink::new(tokens);
    push_json_tokens_into(&mut sink, bytes);
}

pub fn push_text_tokens(tokens: &mut BTreeSet<String>, text: &str, split_words: bool) {
    let mut sink = BTreeSetSink::new(tokens);
    push_text_tokens_into(&mut sink, text, split_words);
}

pub(crate) fn push_u64_id_tokens_into<S: TokenSink>(sink: &mut S, value: u64) {
    let mut buf = [0u8; 24];
    push_text_tokens_into(sink, format_prefixed_u64(&mut buf, None, value), false);
    push_text_tokens_into(
        sink,
        format_prefixed_u64(&mut buf, Some(b'e'), value),
        false,
    );
}

pub(crate) fn push_value_tokens_into<S: TokenSink>(sink: &mut S, value: &Value) {
    match value {
        Value::Null => {}
        Value::Integer(v) => {
            let mut buf = [0u8; 24];
            push_text_tokens_into(sink, format_i64(&mut buf, *v), false);
            if *v >= 0 {
                push_text_tokens_into(
                    sink,
                    format_prefixed_u64(&mut buf, Some(b'e'), v.unsigned_abs()),
                    false,
                );
            }
        }
        Value::UnsignedInteger(v) => push_u64_id_tokens_into(sink, *v),
        Value::Float(v) => {
            if v.is_finite() {
                push_text_tokens_into(sink, &v.to_string(), false);
            }
        }
        Value::Text(v) => push_text_tokens_into(sink, v, true),
        Value::Boolean(v) => push_text_tokens_into(sink, if *v { "true" } else { "false" }, false),
        Value::Timestamp(v)
        | Value::Duration(v)
        | Value::TimestampMs(v)
        | Value::BigInt(v)
        | Value::Decimal(v) => push_text_tokens_into(sink, &v.to_string(), false),
        Value::Phone(v) => push_text_tokens_into(sink, &v.to_string(), false),
        Value::Port(v) => push_text_tokens_into(sink, &v.to_string(), false),
        Value::NodeRef(v) | Value::EdgeRef(v) | Value::Email(v) | Value::Url(v) => {
            push_text_tokens_into(sink, v, true)
        }
        Value::RowRef(collection, id)
        | Value::VectorRef(collection, id)
        | Value::DocRef(collection, id) => {
            push_text_tokens_into(sink, collection, false);
            push_u64_id_tokens_into(sink, *id);
            push_text_tokens_into(sink, &format!("{collection}:{id}"), false);
        }
        Value::KeyRef(pair) => {
            push_text_tokens_into(sink, &pair.0, false);
            push_text_tokens_into(sink, &pair.1, true);
            push_text_tokens_into(sink, &format!("{}:{}", pair.0, pair.1), true);
        }
        Value::TableRef(table) => push_text_tokens_into(sink, table, false),
        Value::Json(bytes) => push_json_tokens_into(sink, bytes),
        Value::Array(values) => {
            for item in values {
                push_value_tokens_into(sink, item);
                if sink.is_at_limit() {
                    break;
                }
            }
        }
        _ => {
            push_text_tokens_into(sink, &value.to_string(), false);
        }
    }
}

pub(crate) fn push_json_tokens_into<S: TokenSink>(sink: &mut S, bytes: &[u8]) {
    fn collect<S: TokenSink>(value: &crate::serde_json::Value, sink: &mut S, budget: &mut usize) {
        if *budget == 0 || sink.is_at_limit() {
            return;
        }
        match value {
            crate::serde_json::Value::Null => {}
            crate::serde_json::Value::Bool(v) => {
                push_text_tokens_into(sink, if *v { "true" } else { "false" }, false);
                *budget = budget.saturating_sub(1);
            }
            crate::serde_json::Value::Integer(v) => {
                let mut buf = [0u8; 24];
                push_text_tokens_into(sink, format_i64(&mut buf, *v), false);
                *budget = budget.saturating_sub(1);
            }
            crate::serde_json::Value::Number(v) => {
                push_text_tokens_into(sink, &v.to_string(), false);
                *budget = budget.saturating_sub(1);
            }
            crate::serde_json::Value::Decimal(v) => {
                push_text_tokens_into(sink, v, false);
                *budget = budget.saturating_sub(1);
            }
            crate::serde_json::Value::String(v) => {
                push_text_tokens_into(sink, v, true);
                *budget = budget.saturating_sub(1);
            }
            crate::serde_json::Value::Array(values) => {
                for item in values {
                    collect(item, sink, budget);
                    if *budget == 0 || sink.is_at_limit() {
                        break;
                    }
                }
            }
            crate::serde_json::Value::Object(fields) => {
                for (key, item) in fields {
                    push_text_tokens_into(sink, key, false);
                    collect(item, sink, budget);
                    if *budget == 0 || sink.is_at_limit() {
                        break;
                    }
                }
            }
        }
    }
    if let Some(value) = reddb_types::document_body_codec::decode_container_to_json(bytes) {
        let mut budget = MAX_JSON_TOKEN_BUDGET;
        collect(&value, sink, &mut budget);
        return;
    }
    if let Ok(value) = crate::serde_json::from_slice::<crate::serde_json::Value>(bytes) {
        let mut budget = MAX_JSON_TOKEN_BUDGET;
        collect(&value, sink, &mut budget);
    }
}

pub(crate) fn push_text_tokens_into<S: TokenSink>(sink: &mut S, text: &str, split_words: bool) {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return;
    }
    push_token_variant(sink, trimmed);
    if let Some((_, rhs)) = trimmed.split_once(':') {
        let rhs = rhs.trim();
        if !rhs.is_empty() {
            push_token_variant(sink, rhs);
        }
    }
    if split_words {
        for word in trimmed
            .split(|ch: char| ch.is_ascii_whitespace() || [',', ';', '|'].contains(&ch))
            .map(str::trim)
            .filter(|word| !word.is_empty())
        {
            push_token_variant(sink, word);
        }
    }
}

fn push_token_variant<S: TokenSink>(sink: &mut S, token: &str) {
    let trimmed = token.trim();
    if trimmed.is_empty() {
        return;
    }
    let mut all_ascii_alnum = true;
    {
        let buf = sink.scratch_buf();
        buf.clear();
        for ch in trimmed.chars().take(MAX_TOKEN_LEN) {
            let mapped = match ch {
                '-' | ' ' => {
                    all_ascii_alnum = false;
                    '_'
                }
                _ => {
                    if !ch.is_ascii_alphanumeric() {
                        all_ascii_alnum = false;
                    }
                    ch.to_ascii_lowercase()
                }
            };
            buf.push(mapped);
        }
    }
    sink.commit_scratch();
    if !all_ascii_alnum {
        {
            let buf = sink.scratch_buf();
            buf.clear();
            for ch in trimmed
                .chars()
                .filter(|ch| ch.is_ascii_alphanumeric())
                .take(MAX_TOKEN_LEN)
            {
                buf.push(ch.to_ascii_lowercase());
            }
        }
        sink.commit_scratch();
    }
}

fn format_i64(buf: &mut [u8; 24], value: i64) -> &str {
    let prefix = (value < 0).then_some(b'-');
    format_prefixed_u64(buf, prefix, value.unsigned_abs())
}

fn format_prefixed_u64(buf: &mut [u8; 24], prefix: Option<u8>, mut value: u64) -> &str {
    let mut pos = buf.len();
    loop {
        pos -= 1;
        let digit = u8::try_from(value % 10).expect("invariant: decimal digit fits in u8");
        buf[pos] = b'0' + digit;
        value /= 10;
        if value == 0 {
            break;
        }
    }
    if let Some(byte) = prefix {
        pos -= 1;
        buf[pos] = byte;
    }
    std::str::from_utf8(&buf[pos..]).expect("invariant: ASCII digits are valid UTF-8")
}
