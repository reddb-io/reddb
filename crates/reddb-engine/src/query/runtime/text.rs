//! Canonical native Unicode text helpers for typed and legacy scalar paths.
//! Wide SQL bounds saturate on wasm32 to preserve native 64-bit results.
use reddb_types::Value;
use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::Arc;

/// Reuse the last pattern during a scan without keeping it after the query.
#[derive(Default)]
pub struct RegexCache {
    last: RefCell<Option<(Arc<str>, regex::Regex)>>,
}

impl RegexCache {
    pub fn is_match(&self, text: &str, pattern: &Arc<str>) -> Result<bool, regex::Error> {
        if let Some((cached, regex)) = self.last.borrow().as_ref() {
            if cached == pattern {
                return Ok(regex.is_match(text));
            }
        }
        let regex = compile_match_regex(pattern)?;
        let matched = regex.is_match(text);
        self.last.replace(Some((Arc::clone(pattern), regex)));
        Ok(matched)
    }
}

pub fn regex_is_match(text: &str, pattern: &str) -> Result<bool, regex::Error> {
    Ok(compile_match_regex(pattern)?.is_match(text))
}

/// `REGEXP_LIKE` on evaluated arguments. `None` means that the types don't fit.
pub fn regexp_like(arguments: &[Value]) -> Result<Option<Value>, regex::Error> {
    match arguments {
        [Value::Text(text), Value::Text(pattern)] => {
            regex_is_match(text, pattern).map(|matched| Some(Value::Boolean(matched)))
        }
        [Value::Null, Value::Null | Value::Text(_)] | [Value::Text(_), Value::Null] => {
            Ok(Some(Value::Null))
        }
        _ => Ok(None),
    }
}

fn compile_match_regex(pattern: &str) -> Result<regex::Regex, regex::Error> {
    // PostgreSQL's default mode lets a dot match a newline.
    regex_builder(pattern).dot_matches_new_line(true).build()
}

fn regex_builder(pattern: &str) -> regex::RegexBuilder {
    let mut builder = regex::RegexBuilder::new(pattern);
    builder.nest_limit(250);
    builder
}

pub fn substring_text(text: &str, start: i64, count: Option<i64>) -> Option<String> {
    if count.is_some_and(|count| count < 0) {
        return None;
    }

    let chars: Vec<char> = text.chars().collect();
    let start_idx = if start <= 1 {
        0
    } else {
        usize::try_from(start - 1).unwrap_or(usize::MAX)
    };

    if start_idx >= chars.len() {
        return Some(String::new());
    }

    let end_idx = match count {
        Some(count) => start_idx
            .saturating_add(usize::try_from(count).unwrap_or(usize::MAX))
            .min(chars.len()),
        None => chars.len(),
    };

    Some(chars[start_idx..end_idx].iter().collect())
}

pub fn substring_pattern_text(text: &str, pattern: &str) -> Option<String> {
    // Keep the existing regex parser's default cap explicit for untrusted input.
    let regex = regex_builder(pattern).build().ok()?;
    let captures = regex.captures(text)?;
    if captures.len() > 1 {
        return captures.get(1).map(|capture| capture.as_str().to_string());
    }
    captures.get(0).map(|capture| capture.as_str().to_string())
}

pub(crate) fn postgres_text_search(name: &str, arguments: &[Value]) -> Option<Value> {
    match arguments {
        [Value::Text(text), Value::Text(pattern)] => match name {
            "STRPOS" => Some(Value::Integer(position_text(pattern, text))),
            _ => None,
        },
        [Value::Null, Value::Text(_) | Value::Null] | [Value::Text(_), Value::Null] => {
            Some(Value::Null)
        }
        _ => None,
    }
}

pub fn postgres_text_function(
    name: &str,
    arguments: &[Value],
) -> Result<Option<Value>, &'static str> {
    use Value::{BigInt, Integer, Null, Text};

    let value = match (name, arguments) {
        ("ASCII", [Text(text)]) => {
            Integer(text.chars().next().map_or(0, |ch| i64::from(u32::from(ch))))
        }
        ("CHR", [Integer(code) | BigInt(code)]) => Value::text(postgres_chr(*code)?.to_string()),
        ("TRANSLATE", [Text(text), Text(from), Text(to)]) => {
            Value::text(translate_text(text, from, to))
        }
        ("SPLIT_PART", [Text(text), Text(delimiter), Integer(position) | BigInt(position)]) => {
            Value::text(split_part_text(text, delimiter, *position)?)
        }
        ("ASCII" | "CHR", [Null]) => Null,
        ("TRANSLATE" | "SPLIT_PART", [_, _, _]) if arguments.iter().any(Value::is_null) => Null,
        _ => return Ok(None),
    };
    Ok(Some(value))
}

fn postgres_chr(code: i64) -> Result<char, &'static str> {
    match code {
        ..0 => Err("character number must be positive"),
        0 => Err("null character not permitted"),
        0x110000.. => Err("requested character too large for encoding"),
        _ => u32::try_from(code)
            .ok()
            .and_then(char::from_u32)
            .ok_or("requested character not valid for encoding"),
    }
}

fn translate_text(text: &str, from: &str, to: &str) -> String {
    let mut replacements = HashMap::new();
    let mut targets = to.chars();
    for source in from.chars() {
        // The first mapping for a repeated source character wins.
        let target = targets.next();
        replacements.entry(source).or_insert(target);
    }
    text.chars()
        .filter_map(|ch| replacements.get(&ch).copied().unwrap_or(Some(ch)))
        .collect()
}

fn split_part_text<'a>(
    text: &'a str,
    delimiter: &str,
    position: i64,
) -> Result<&'a str, &'static str> {
    if position == 0 {
        return Err("field position must not be zero");
    }
    if delimiter.is_empty() {
        return Ok(if matches!(position, -1 | 1) { text } else { "" });
    }
    let mut fields = text.split(delimiter);
    let offset = usize::try_from(position.unsigned_abs()).unwrap_or(usize::MAX);
    let index = if position > 0 {
        Some(offset - 1)
    } else {
        // The delimiter matches from the left even for negative positions.
        fields.clone().count().checked_sub(offset)
    };
    Ok(index
        .and_then(|index| fields.nth(index))
        .unwrap_or_default())
}

pub fn position_text(needle: &str, haystack: &str) -> i64 {
    if needle.is_empty() {
        return 1;
    }
    haystack
        .find(needle)
        .map(|byte_idx| haystack[..byte_idx].chars().count() as i64 + 1)
        .unwrap_or(0)
}

pub fn slice_left_text(text: &str, count: i64) -> String {
    let chars: Vec<char> = text.chars().collect();
    let take = normalized_slice_len(chars.len(), count);
    chars.into_iter().take(take).collect()
}

pub fn slice_right_text(text: &str, count: i64) -> String {
    let chars: Vec<char> = text.chars().collect();
    let take = normalized_slice_len(chars.len(), count);
    let len = chars.len();
    chars.into_iter().skip(len.saturating_sub(take)).collect()
}

fn normalized_slice_len(len: usize, count: i64) -> usize {
    if count >= 0 {
        usize::try_from(count).unwrap_or(usize::MAX).min(len)
    } else {
        len.saturating_sub(usize::try_from(count.unsigned_abs()).unwrap_or(usize::MAX))
    }
}

pub fn quote_literal_text(text: &str) -> String {
    let escaped = text.replace('\'', "''");
    if text.contains('\\') {
        format!("E'{}'", escaped.replace('\\', "\\\\"))
    } else {
        format!("'{escaped}'")
    }
}

pub fn trim_text(text: &str, chars: Option<&str>, left: bool, right: bool) -> String {
    match chars {
        Some(chars) => {
            let predicate = |ch| chars.contains(ch);
            match (left, right) {
                (true, true) => text.trim_matches(predicate).to_string(),
                (true, false) => text.trim_start_matches(predicate).to_string(),
                (false, true) => text.trim_end_matches(predicate).to_string(),
                (false, false) => text.to_string(),
            }
        }
        None => match (left, right) {
            (true, true) => text.trim().to_string(),
            (true, false) => text.trim_start().to_string(),
            (false, true) => text.trim_end().to_string(),
            (false, false) => text.to_string(),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn translate_uses_first_mapping_and_removes_unpaired_characters() {
        assert_eq!(translate_text("abaç🙂", "aabç🙂", "xY🧡"), "x🧡x");
        assert_eq!(translate_text("ação", "", "x"), "ação");
    }

    #[test]
    fn split_part_keeps_forward_delimiter_matches() {
        assert_eq!(split_part_text("aaa", "aa", -1), Ok("a"));
        assert_eq!(split_part_text("a🙂b🙂", "🙂", -1), Ok(""));
        assert_eq!(split_part_text("a🙂b🙂", "🙂", 2), Ok("b"));
        assert_eq!(split_part_text("abc", "", -1), Ok("abc"));
        assert_eq!(split_part_text("abc", "/", i64::MIN), Ok(""));
        assert!(split_part_text("", "", 0).is_err());
    }

    #[test]
    fn chr_bounds_are_unicode_scalar_values_without_nul() {
        assert_eq!(postgres_chr(129505), Ok('🧡'));
        for code in [-1, 0, 0xd800, 0x110000] {
            assert!(postgres_chr(code).is_err(), "accepted {code}");
        }
    }
}
