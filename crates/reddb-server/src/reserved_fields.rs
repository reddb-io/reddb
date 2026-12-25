pub(crate) const RESERVED_PUBLIC_ITEM_FIELDS: &[&str] = &[
    "rid",
    "rcollection",
    "rkind",
    "rtenant",
    "rcreated_at",
    "rupdated_at",
    // Moderation visibility marker (#1274, ADR 0057). The moderation gate
    // and re-moderation lane set this to hide quarantine-pending and
    // rejected-tombstone rows from normal reads; users cannot declare or
    // set it as a top-level field.
    crate::runtime::ai::moderation::MODERATION_STATUS_FIELD,
];

const RESERVED_PUBLIC_ENVELOPE_FIELDS_MESSAGE: &str =
    "rid, rcollection, rkind, rtenant, rcreated_at, rupdated_at";

pub(crate) fn is_reserved_public_item_field(field: &str) -> bool {
    RESERVED_PUBLIC_ITEM_FIELDS
        .iter()
        .any(|reserved| field.eq_ignore_ascii_case(reserved))
}

/// Declared SQL timestamp columns live in row data, independently of the item envelope.
pub(crate) fn is_sql_timestamp_column(name: &str) -> bool {
    name.eq_ignore_ascii_case("created_at") || name.eq_ignore_ascii_case("updated_at")
}

pub(crate) fn reserved_field_error(field: &str, context: &str) -> crate::RedDBError {
    crate::RedDBError::Query(format!(
        "reserved system field '{field}' cannot be used as a top-level user field in {context}. \
         Reserved envelope fields are: {RESERVED_PUBLIC_ENVELOPE_FIELDS_MESSAGE}. \
         Rename the field in the payload before insert or patch."
    ))
}

pub(crate) fn ensure_no_reserved_public_item_fields<'a, I>(
    fields: I,
    context: &str,
) -> crate::RedDBResult<()>
where
    I: IntoIterator<Item = &'a str>,
{
    for field in fields {
        if is_reserved_public_item_field(field) {
            return Err(reserved_field_error(field, context));
        }
    }
    Ok(())
}

/// Refuse a change that names the moderation mark: only the server sets it.
pub(crate) fn ensure_not_moderation_mark<'a>(
    names: impl IntoIterator<Item = &'a str>,
    collection: &str,
) -> crate::RedDBResult<()> {
    match names.into_iter().find(|name| is_moderation_mark(name)) {
        Some(name) => Err(reserved_field_error(name, &format!("'{collection}'"))),
        None => Ok(()),
    }
}

/// The same for new rows. A row that passed its review keeps an empty mark, so
/// a copy of it can have one too.
pub(crate) fn ensure_no_moderation_mark_set<'a>(
    fields: impl IntoIterator<Item = (&'a str, &'a reddb_types::Value)>,
    collection: &str,
) -> crate::RedDBResult<()> {
    let set = fields.into_iter().find(|(name, value)| {
        is_moderation_mark(name)
            && !match value {
                reddb_types::Value::Null => true,
                reddb_types::Value::Text(text) => text.is_empty(),
                _ => false,
            }
    });
    match set {
        Some((name, _)) => Err(reserved_field_error(name, &format!("'{collection}'"))),
        None => Ok(()),
    }
}

pub(crate) fn is_moderation_mark(name: &str) -> bool {
    name.eq_ignore_ascii_case(crate::runtime::ai::moderation::MODERATION_STATUS_FIELD)
}

pub(crate) fn validate_physical_metadata_contracts(
    metadata: &crate::physical::PhysicalMetadataFile,
) -> crate::RedDBResult<()> {
    for contract in &metadata.collection_contracts {
        validate_collection_contract(contract)?;
    }
    Ok(())
}

fn validate_collection_contract(
    contract: &crate::physical::CollectionContract,
) -> crate::RedDBResult<()> {
    if contract.declared_model != crate::catalog::CollectionModel::TABLE {
        return Ok(());
    }

    let context = format!("table '{}'", contract.name);
    for column in &contract.declared_columns {
        if is_sql_timestamp_column(&column.name) {
            continue;
        }
        if is_reserved_public_item_field(&column.name) {
            return Err(reserved_field_error(&column.name, &context));
        }
    }

    if let Some(table_def) = &contract.table_def {
        for column in &table_def.columns {
            if is_sql_timestamp_column(&column.name) {
                continue;
            }
            if is_reserved_public_item_field(&column.name) {
                return Err(reserved_field_error(&column.name, &context));
            }
        }
    }

    Ok(())
}
