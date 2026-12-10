//! Static result descriptions and codecs for PostgreSQL extended queries.
use super::parameters::declared_type_oid;
use super::protocol::ColumnDescriptor;
use super::types::{value_to_pg_wire_bytes, PgOid};
use crate::runtime::RedDBRuntime;
use reddb_rql::ast::{
    Expr, InsertEntityType, OnConflictAction, QueryExpr, ReturningItem, SelectItem,
};
use reddb_types::Value;

pub(super) fn describe(runtime: &RedDBRuntime, shape: &QueryExpr) -> Option<Vec<ColumnDescriptor>> {
    let (table, items, check_select) = match shape {
        QueryExpr::Insert(query)
            if query.entity_type == InsertEntityType::Row
                && !query
                    .on_conflict
                    .as_ref()
                    .is_some_and(|c| matches!(c.action, OnConflictAction::DoSelect)) =>
        {
            (&query.table, query.returning.as_ref()?, false)
        }
        QueryExpr::Update(query) => (&query.table, query.returning.as_ref()?, true),
        QueryExpr::Delete(query) => (&query.table, query.returning.as_ref()?, true),
        _ => return None,
    };
    runtime.check_query_privilege(shape).ok()?;
    let contract = runtime.db().collection_contract_arc(table)?;
    let requested = if check_select && items.iter().any(|item| matches!(item, ReturningItem::All)) {
        contract
            .table_def
            .as_ref()?
            .columns
            .iter()
            .map(|column| column.name.clone())
            .collect()
    } else {
        items
            .iter()
            .map(|item| match item {
                ReturningItem::Column(name) => Some(name.clone()),
                ReturningItem::All => None,
            })
            .collect::<Option<Vec<_>>>()?
    };
    if check_select {
        runtime
            .check_insert_conflict_select_columns(table, requested.clone())
            .ok()?;
    }
    let mut columns = Vec::<ColumnDescriptor>::new();
    for name in &requested {
        if columns.iter().any(|c| &c.name == name) {
            continue;
        }
        let column = contract.declared_columns.iter().find(|c| &c.name == name)?;
        let oid = declared_type_oid(&column.data_type)?;
        columns.push(column_descriptor(name, oid));
    }
    Some(columns)
}

/// Describe direct columns of a declared relation even when no rows exist.
pub(super) fn describe_table_fields(
    runtime: &RedDBRuntime,
    shape: &QueryExpr,
) -> Option<Vec<ColumnDescriptor>> {
    use reddb_rql::ast::{FieldRef, Projection, TableSource};
    let QueryExpr::Table(query) = shape else {
        return None;
    };
    if !matches!(query.source, None | Some(TableSource::Name(_))) {
        return None;
    }
    runtime.check_query_privilege(shape).ok()?;
    let contract = runtime.db().collection_contract_arc(&query.table)?;
    let available = &contract.declared_columns;
    if available.is_empty() {
        return None;
    }
    let relation = query.alias.as_ref().unwrap_or(&query.table);
    let fields: Vec<_> = if matches!(
        reddb_rql::sql_lowering::effective_table_projections(query).as_slice(),
        [Projection::All]
    ) {
        available
            .iter()
            .map(|column| (column.name.as_str(), column.name.as_str()))
            .collect()
    } else {
        query
            .select_items
            .iter()
            .map(|item| match item {
                SelectItem::Expr {
                    expr:
                        Expr::Column {
                            field: FieldRef::TableColumn { table, column },
                            ..
                        },
                    alias,
                } if table.is_empty() || table == relation => {
                    Some((column.as_str(), alias.as_deref().unwrap_or(column)))
                }
                _ => None,
            })
            .collect::<Option<_>>()?
    };
    if fields.is_empty() {
        return None;
    }
    runtime
        .check_insert_conflict_select_columns(
            &query.table,
            fields.iter().map(|(name, _)| (*name).to_owned()).collect(),
        )
        .ok()?;
    fields
        .into_iter()
        .map(|(name, label)| {
            let column = available.iter().find(|column| column.name == name)?;
            let oid = declared_type_oid(&column.data_type).unwrap_or(PgOid::Text.as_u32());
            Some(column_descriptor(label, oid))
        })
        .collect()
}

/// The declared parameter type also describes a bare parameter projection.
pub(super) fn describe_parameter_projection(
    shape: &QueryExpr,
    param_oids: &[u32],
) -> Option<Vec<ColumnDescriptor>> {
    let QueryExpr::Table(query) = shape else {
        return None;
    };
    let [SelectItem::Expr {
        expr: Expr::Parameter { index, .. },
        alias,
    }] = query.select_items.as_slice()
    else {
        return None;
    };
    if !crate::runtime::query_exec::table_query_is_storage_free(query) {
        return None;
    }
    let oid = *param_oids.get(*index)?;
    match PgOid::from_u32(oid) {
        PgOid::Int2 | PgOid::Int4 | PgOid::Int8 | PgOid::Bool | PgOid::Text | PgOid::Varchar => {
            Some(vec![column_descriptor(
                alias.as_deref().unwrap_or("?column?"),
                oid,
            )])
        }
        _ => None,
    }
}

pub(super) fn column_descriptor(name: &str, oid: u32) -> ColumnDescriptor {
    let size = match PgOid::from_u32(oid) {
        PgOid::Bool => 1,
        PgOid::Int2 => 2,
        PgOid::Int4 | PgOid::Float4 | PgOid::Date => 4,
        PgOid::Int8 | PgOid::Float8 | PgOid::Timestamp | PgOid::TimestampTz => 8,
        PgOid::Uuid => 16,
        _ => -1,
    };
    ColumnDescriptor {
        name: name.to_owned(),
        table_oid: 0,
        column_attr: 0,
        type_oid: oid,
        type_size: size,
        type_mod: -1,
        format: 0,
    }
}

pub(super) fn bind_formats(
    cols: &mut [ColumnDescriptor],
    formats: &[i16],
) -> Result<(), (&'static str, &'static str)> {
    if formats.len() > 1 && formats.len() != cols.len() {
        return Err((
            "08P01",
            "Bind result format count differs from column count",
        ));
    }
    for (i, col) in cols.iter_mut().enumerate() {
        col.format = match formats {
            [] => 0,
            [one] => *one,
            many => many[i],
        };
        match col.format {
            0 => (),
            1 if matches!(
                PgOid::from_u32(col.type_oid),
                PgOid::Numeric | PgOid::Vector | PgOid::Unknown
            ) || super::arrays::pg_array_element_oid(col.type_oid).is_some() =>
            {
                return Err(("0A000", "unsupported binary result column type"))
            }
            1 => (),
            _ => return Err(("08P01", "invalid Bind result format code")),
        }
    }
    Ok(())
}

pub(super) fn encode(
    col: &ColumnDescriptor,
    value: Option<&Value>,
) -> Result<Option<Vec<u8>>, String> {
    let Some(value) = value else { return Ok(None) };
    if col.format == 0 || matches!(value, Value::Null) {
        return Ok(value_to_pg_wire_bytes(value));
    }
    let invalid = || {
        format!(
            "cannot encode result column {} as PostgreSQL type {}",
            col.name, col.type_oid
        )
    };
    let bytes = match (PgOid::from_u32(col.type_oid), value) {
        (oid @ (PgOid::Int2 | PgOid::Int4 | PgOid::Int8), value) => {
            let n = match value {
                Value::Integer(v) | Value::BigInt(v) => *v,
                Value::UnsignedInteger(v) => i64::try_from(*v).map_err(|_| invalid())?,
                _ => return Err(invalid()),
            };
            match oid {
                PgOid::Int2 => i16::try_from(n)
                    .map_err(|_| invalid())?
                    .to_be_bytes()
                    .to_vec(),
                PgOid::Int4 => i32::try_from(n)
                    .map_err(|_| invalid())?
                    .to_be_bytes()
                    .to_vec(),
                _ => n.to_be_bytes().to_vec(),
            }
        }
        (PgOid::Bool, Value::Boolean(v)) => vec![u8::from(*v)],
        (PgOid::Text | PgOid::Varchar, value) => return Ok(value_to_pg_wire_bytes(value)),
        (PgOid::Bytea, Value::Blob(v)) => v.clone(),
        (PgOid::Float4, Value::Float(v)) => (*v as f32).to_be_bytes().to_vec(),
        (PgOid::Float8, Value::Float(v)) => v.to_be_bytes().to_vec(),
        (PgOid::Uuid, Value::Uuid(v)) => v.to_vec(),
        (PgOid::Json, Value::Json(v)) => v.clone(),
        (PgOid::Jsonb, Value::Json(v)) => [b"\x01".as_slice(), v].concat(),
        (PgOid::Date, Value::Date(days)) => days
            .checked_sub(10_957)
            .ok_or_else(invalid)?
            .to_be_bytes()
            .to_vec(),
        (PgOid::Time, Value::Time(ms)) => (i64::from(*ms) * 1000).to_be_bytes().to_vec(),
        (PgOid::Timestamp | PgOid::TimestampTz, value) => {
            let ms = match value {
                Value::Timestamp(v) => v.checked_mul(1000).ok_or_else(invalid)?,
                Value::TimestampMs(v) => *v,
                _ => return Err(invalid()),
            };
            ms.checked_sub(946_684_800_000)
                .and_then(|n| n.checked_mul(1000))
                .ok_or_else(invalid)?
                .to_be_bytes()
                .to_vec()
        }
        _ => return Err(invalid()),
    };
    Ok(Some(bytes))
}
