use std::borrow::Cow;

use crate::application::ttl_payload::{
    parse_lifetime_ms, parse_top_level_ttl_metadata_entries, LIFETIME_NAMES,
};
use crate::json::Value as JsonValue;
use crate::storage::unified::MetadataValue;
use crate::{RedDBError, RedDBResult};

const PATCH_NAMES: [&str; 4] = ["fields", "metadata", "operations", "dry_run"];

const READ_NAMES: [&str; 14] = [
    "rid",
    "kind",
    "collection",
    "tenant",
    "created_at",
    "updated_at",
    "rkind",
    "rcollection",
    "rtenant",
    "rcreated_at",
    "rupdated_at",
    "entity",
    "data",
    "identity",
];

pub(crate) fn refuse_unknown_names(
    payload: &JsonValue,
    known: &[&str],
    where_to: &str,
) -> RedDBResult<()> {
    let Some(object) = payload.as_object() else {
        return Ok(());
    };
    let unknown: Vec<&str> = object
        .keys()
        .map(String::as_str)
        .filter(|name| !known.contains(name) && !LIFETIME_NAMES.contains(name))
        .collect();
    if unknown.is_empty() {
        return Ok(());
    }
    let names: Vec<String> = unknown.iter().map(|name| format!("'{name}'")).collect();
    let mut message = format!(
        "unknown name{} {}: {where_to}",
        if names.len() == 1 { "" } else { "s" },
        names.join(", ")
    );
    if unknown.iter().any(|name| READ_NAMES.contains(name)) {
        message.push_str(". Send only your own values, not the whole answer of a read");
    }
    Err(RedDBError::Query(message))
}

pub(crate) fn check_patch_of_a_row(payload: &JsonValue) -> RedDBResult<()> {
    let object = match payload {
        JsonValue::Null => return Ok(()),
        JsonValue::Object(object) => object,
        _ => {
            return Err(RedDBError::Query(
                "the changes must be a JSON object".to_string(),
            ))
        }
    };
    for name in ["fields", "metadata"] {
        if !matches!(
            object.get(name),
            None | Some(JsonValue::Null | JsonValue::Object(_))
        ) {
            return Err(RedDBError::Query(format!("'{name}' must be a JSON object")));
        }
    }
    refuse_unknown_names(
        payload,
        &PATCH_NAMES,
        "write the values to change under 'fields'",
    )
}

pub(crate) fn lifetime_orders(payload: &JsonValue, document: &JsonValue) -> Vec<&'static str> {
    let fields_or_orders = fields_or_orders(payload);
    LIFETIME_NAMES
        .into_iter()
        .filter(|name| payload.get(name).is_some())
        .filter(|name| !(fields_or_orders.contains(name) && document.get(name).is_some()))
        .collect()
}

pub(crate) fn fields_or_orders(payload: &JsonValue) -> Vec<&'static str> {
    let Some(object) = payload.as_object() else {
        return Vec::new();
    };
    let changes_fields = object.iter().any(|(name, value)| {
        let name = name.as_str();
        let holds_fields =
            matches!(name, "body" | "fields") && matches!(value, JsonValue::Object(_));
        !holds_fields && !PATCH_NAMES[1..].contains(&name) && !LIFETIME_NAMES.contains(&name)
    });
    LIFETIME_NAMES
        .into_iter()
        .filter(|name| changes_fields && object.contains_key(*name))
        .collect()
}

pub(crate) fn document_fields<'a>(payload: &'a JsonValue, orders: &[&str]) -> Cow<'a, JsonValue> {
    let JsonValue::Object(object) = payload else {
        return Cow::Borrowed(payload);
    };
    if object.len() == orders.len() + 1 {
        if let Some(body) = object.get("body") {
            return Cow::Borrowed(body);
        }
    }
    let has_fields = matches!(object.get("fields"), Some(JsonValue::Object(_)));
    if !has_fields && orders.is_empty() {
        return Cow::Borrowed(payload);
    }
    let mut rest = object.clone();
    rest.retain(|name, _| !(orders.contains(&name.as_str()) || has_fields && name == "fields"));
    Cow::Owned(JsonValue::Object(rest))
}

pub(crate) fn possible_document_fields(payload: &JsonValue) -> Vec<Cow<'_, JsonValue>> {
    let orders: Vec<&str> = LIFETIME_NAMES
        .into_iter()
        .filter(|name| payload.get(name).is_some())
        .collect();
    let mut patches = vec![document_fields(payload, &[])];
    if !orders.is_empty() {
        patches.push(document_fields(payload, &orders));
    }
    patches
}

pub(crate) fn no_lifetime(error: RedDBError) -> RedDBError {
    match error {
        RedDBError::Query(message) => RedDBError::Query(format!(
            "{message}. To store a field with this name, write it inside 'body'"
        )),
        other => other,
    }
}

pub(crate) fn new_document(
    payload: &JsonValue,
) -> RedDBResult<(JsonValue, Vec<(String, MetadataValue)>)> {
    let Some(body) = payload.get("body") else {
        return Ok((payload.clone(), Vec::new()));
    };
    refuse_unknown_names(
        payload,
        &["body", "metadata"],
        "write every field of the document inside 'body'",
    )?;
    Ok((body.clone(), parse_top_level_ttl_metadata_entries(payload)?))
}

pub(crate) fn lifetime_of_a_key(payload: &JsonValue, known: &[&str]) -> RedDBResult<Option<u64>> {
    refuse_unknown_names(payload, known, "write what the key holds in 'value'")?;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |now| now.as_millis() as u64);
    parse_lifetime_ms(payload, now)
}

pub(crate) fn check_patch_of_a_key(payload: &JsonValue) -> RedDBResult<()> {
    if let Some(name) = LIFETIME_NAMES
        .iter()
        .find(|name| payload.get(name).is_some())
    {
        return Err(RedDBError::Query(format!(
            "'{name}' can't be changed here: write the key with its value and its lifetime"
        )));
    }
    refuse_unknown_names(
        payload,
        &["operations", "dry_run"],
        "write the changes under 'operations'",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn json(text: &str) -> JsonValue {
        crate::json::from_str(text).expect(text)
    }

    #[test]
    fn a_name_for_the_lifetime_is_an_order_or_a_field() {
        let document = json(r#"{"id": 1, "ttl": 3, "_ttl": 3, "expires_at": 9}"#);
        for (payload, orders, fields) in [
            (
                r#"{"id": 1, "ttl": 3, "_ttl": 3, "expires_at": 9}"#,
                &[][..],
                r#"{"id": 1, "ttl": 3, "_ttl": 3, "expires_at": 9}"#,
            ),
            (r#"{"a": 1, "ttl": 4}"#, &[], r#"{"a": 1, "ttl": 4}"#),
            (r#"{"a": 1, "ttl": null}"#, &[], r#"{"a": 1, "ttl": null}"#),
            (r#"{"ttl": "30m"}"#, &["ttl"], "{}"),
            (
                r#"{"body": {"ttl": 4}, "ttl": "30m"}"#,
                &["ttl"],
                r#"{"ttl": 4}"#,
            ),
            (r#"{"fields": {"ttl": 4}, "ttl": "30m"}"#, &["ttl"], "{}"),
            (r#"{"a": 1, "ttl_ms": 5}"#, &["ttl_ms"], r#"{"a": 1}"#),
            (r#"{"body": {"a": 1}}"#, &[], r#"{"a": 1}"#),
            (
                r#"{"body": "text", "a": 1}"#,
                &[],
                r#"{"body": "text", "a": 1}"#,
            ),
        ] {
            let read = json(payload);
            assert_eq!(lifetime_orders(&read, &document), orders, "{payload}");
            assert_eq!(*document_fields(&read, orders), json(fields), "{payload}");
        }
    }

    #[test]
    fn every_unknown_name_is_in_the_message() {
        for known in [
            "null",
            "{}",
            r#"{"fields": {"a": 1}, "ttl": 3}"#,
            r#"{"operations": [], "dry_run": true, "metadata": {"a": 1}, "_expires_at": 1}"#,
        ] {
            check_patch_of_a_row(&json(known)).expect(known);
        }
        let refused = |text: &str| {
            check_patch_of_a_row(&json(text))
                .expect_err(text)
                .to_string()
        };
        let message = refused(r#"{"a": 1, "b": 2, "ttl": 3, "fields": {"c": 1}}"#);
        assert!(message.contains("names 'a', 'b': write"), "{message}");
        assert!(!message.contains("whole answer"), "{message}");
        let message = refused(r#"{"a": 1, "rid": 7}"#);
        assert!(message.contains("whole answer"), "{message}");
        assert!(refused(r#"{"fields": "x"}"#).contains("'fields' must be"));
        assert!(refused("[1]").contains("JSON object"));
    }
}
