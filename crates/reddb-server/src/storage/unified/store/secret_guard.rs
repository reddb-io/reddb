use super::*;

pub(crate) const PLAINTEXT_SENTINEL: &str = "@@plain@@";

const MIN_SECRET_BYTES: usize = 28;

pub(crate) fn has_plaintext_marker(value: &Value) -> bool {
    match value {
        Value::Password(text) => text.starts_with(PLAINTEXT_SENTINEL),
        Value::Secret(bytes) => bytes.starts_with(PLAINTEXT_SENTINEL.as_bytes()),
        Value::Array(items) => items.iter().any(has_plaintext_marker),
        _ => false,
    }
}

thread_local! {
    static ALLOW_PLAINTEXT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

pub(crate) fn with_plaintext_allowed<T>(write: impl FnOnce() -> T) -> T {
    ALLOW_PLAINTEXT.set(true);
    let result = write();
    ALLOW_PLAINTEXT.set(false);
    result
}

pub(crate) fn is_password_hash(text: &str) -> bool {
    if let Some(legacy) = text.strip_prefix("argon2id$") {
        return legacy.split_once('$').is_some_and(|(salt, hash)| {
            let hex =
                |part: &str| !part.is_empty() && part.bytes().all(|byte| byte.is_ascii_hexdigit());
            hex(salt) && hex(hash)
        });
    }
    text.starts_with("$argon2") && text.parse::<argon2::PasswordHash>().is_ok()
}

pub(crate) fn unprotected_value(value: &Value) -> Option<&Value> {
    match value {
        Value::Password(text) if !is_password_hash(text) => Some(value),
        Value::Secret(bytes)
            if bytes.len() < MIN_SECRET_BYTES
                || bytes.starts_with(PLAINTEXT_SENTINEL.as_bytes()) =>
        {
            Some(value)
        }
        Value::Array(items) => items.iter().find_map(unprotected_value),
        _ => None,
    }
}

type NamedValue<'a> = (Option<&'a str>, &'a Value);

fn named<'a>((name, value): (&'a String, &'a Value)) -> NamedValue<'a> {
    (Some(name), value)
}

fn entity_values(entity: &UnifiedEntity) -> Box<dyn Iterator<Item = NamedValue<'_>> + '_> {
    match &entity.data {
        EntityData::Row(row) => {
            let schema = row.schema.as_deref();
            let columns = row.columns.iter().enumerate().map(move |(index, value)| {
                let name = schema.and_then(|schema| schema.get(index));
                (name.map(String::as_str), value)
            });
            let fields = row.named.iter().flat_map(|fields| fields.iter());
            Box::new(fields.map(named).chain(columns))
        }
        EntityData::Node(node) => Box::new(node.properties.iter().map(named)),
        EntityData::Edge(edge) => Box::new(edge.properties.iter().map(named)),
        EntityData::TimeSeries(point) => Box::new(point.fields.iter().map(named)),
        EntityData::QueueMessage(message) => {
            Box::new(std::iter::once((Some("payload"), &message.payload)))
        }
        EntityData::Vector(_) => Box::new(std::iter::empty()),
    }
}

pub(crate) fn has_unprotected_value(entity: &UnifiedEntity) -> bool {
    fn any<'a>(mut values: impl Iterator<Item = &'a Value>) -> bool {
        values.any(|value| unprotected_value(value).is_some())
    }
    match &entity.data {
        EntityData::Row(row) => {
            any(row.columns.iter())
                || row
                    .named
                    .as_ref()
                    .is_some_and(|fields| any(fields.values()))
        }
        EntityData::Node(node) => any(node.properties.values()),
        EntityData::Edge(edge) => any(edge.properties.values()),
        EntityData::TimeSeries(point) => any(point.fields.values()),
        EntityData::QueueMessage(message) => unprotected_value(&message.payload).is_some(),
        EntityData::Vector(_) => false,
    }
}

fn refusal(collection: &str, column: Option<&str>, value: &Value) -> StoreError {
    let (kind, state) = match value {
        Value::Password(_) => ("password", "hashed"),
        _ => ("secret", "encrypted"),
    };
    let place = column
        .map(|column| format!("'{collection}.{column}'"))
        .unwrap_or_else(|| format!("'{collection}'"));
    StoreError::Io(std::io::Error::new(
        std::io::ErrorKind::InvalidInput,
        format!("refusing to store a {kind} that is not {state} in {place}"),
    ))
}

pub(crate) fn ensure_protected(collection: &str, entity: &UnifiedEntity) -> Result<(), StoreError> {
    if ALLOW_PLAINTEXT.get() {
        return Ok(());
    }
    if !has_unprotected_value(entity) {
        return Ok(());
    }
    match entity_values(entity)
        .find_map(|(column, value)| unprotected_value(value).map(|value| (column, value)))
    {
        Some((column, value)) => Err(refusal(collection, column, value)),
        None => Ok(()),
    }
}

pub(crate) fn ensure_update_protected(
    collection: &str,
    previous: &UnifiedEntity,
    replacement: &UnifiedEntity,
) -> Result<(), StoreError> {
    if !has_unprotected_value(replacement) {
        return Ok(());
    }
    for (column, value) in entity_values(replacement) {
        let Some(plain) = unprotected_value(value) else {
            continue;
        };
        if !entity_values(previous).any(|(_, old)| old == value) {
            return Err(refusal(collection, column, plain));
        }
    }
    Ok(())
}

impl UnifiedStore {
    pub(crate) fn ensure_stored_update_protected(
        &self,
        collection: &str,
        replacement: &UnifiedEntity,
    ) -> Result<(), StoreError> {
        if !has_unprotected_value(replacement) {
            return Ok(());
        }
        match self.try_get(collection, replacement.id, usize::MAX)? {
            Some(previous) => ensure_update_protected(collection, &previous, replacement),
            None => ensure_protected(collection, replacement),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn secret(bytes: &[u8]) -> Value {
        Value::Secret(bytes.to_vec())
    }

    #[test]
    fn only_hashes_and_ciphertext_are_protected() {
        let hash = crate::auth::store::hash_password("right");
        for value in [
            Value::Password(hash),
            Value::Password("argon2id$00ff$a1b2".into()),
            secret(&[7; 28]),
            Value::Null,
            Value::text("@@plain@@ is only text here"),
            Value::Array(vec![secret(&[7; 40]), Value::Integer(1)]),
        ] {
            assert!(unprotected_value(&value).is_none(), "{value:?}");
        }
        for value in [
            Value::Password("@@plain@@pw".into()),
            Value::Password("pw".into()),
            Value::Password("$argon2id$not a hash".into()),
            Value::Password("argon2id$$".into()),
            Value::Password("argon2id$salt$hash".into()),
            secret(b"@@plain@@a secret that is longer than a nonce and a tag"),
            secret(&[7; 27]),
            Value::Array(vec![Value::Integer(1), Value::Password("pw".into())]),
            Value::Array(vec![Value::Array(vec![secret(b"short")])]),
        ] {
            assert!(unprotected_value(&value).is_some(), "{value:?}");
        }
    }

    #[test]
    fn the_error_names_the_column_and_not_the_value() {
        let entity = UnifiedEntity::new(
            EntityId::new(1),
            EntityKind::TableRow {
                table: "users".into(),
                row_id: 1,
            },
            EntityData::Row(RowData::with_names(
                vec![Value::Password("@@plain@@hunter2".into())],
                vec!["pw".into()],
            )),
        );
        let error = ensure_protected("users", &entity).unwrap_err().to_string();
        assert!(error.contains("'users.pw'"), "{error}");
        assert!(!error.contains("hunter2"), "{error}");
    }
}
