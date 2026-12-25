//! Static result descriptions and codecs for PostgreSQL extended queries.
use super::parameters::declared_type_oid;
use super::protocol::ColumnDescriptor;
use super::types::{append_text, PgOid};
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

/// The labels of the result columns of `sql` that are declared columns of one
/// table. All values of such a column have one type.
pub(super) fn declared_labels(runtime: &RedDBRuntime, sql: &str) -> Vec<String> {
    use reddb_rql::ast::{FieldRef, Projection, TableSource};
    let Ok(QueryExpr::Table(query)) = reddb_rql::modes::parse_multi(sql) else {
        return Vec::new();
    };
    if !matches!(query.source, None | Some(TableSource::Name(_))) {
        return Vec::new();
    }
    let Some(contract) = runtime.db().collection_contract_arc(&query.table) else {
        return Vec::new();
    };
    if contract.declared_model != crate::catalog::CollectionModel::TABLE {
        return Vec::new();
    }
    let declared = |name: &str| contract.declared_columns.iter().any(|c| c.name == name);
    if matches!(
        reddb_rql::sql_lowering::effective_table_projections(&query).as_slice(),
        [Projection::All]
    ) {
        let columns = contract.declared_columns.iter();
        return columns.map(|column| column.name.clone()).collect();
    }
    let relation = query.alias.as_ref().unwrap_or(&query.table);
    let (mut labels, mut others) = (Vec::new(), Vec::new());
    for item in &query.select_items {
        let SelectItem::Expr { expr, alias } = item else {
            return Vec::new();
        };
        match expr {
            Expr::Column {
                field: FieldRef::TableColumn { table, column },
                ..
            } if (table.is_empty() || table == relation) && declared(column) => {
                labels.push(alias.as_ref().unwrap_or(column).clone());
            }
            _ => others.extend(alias.clone()),
        }
    }
    labels.retain(|label| !others.contains(label));
    labels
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

/// Build the entire DataRow before writing any part of it. A failed binary
/// conversion must not leave the client in the middle of a frame.
pub(super) fn encode_row<'a>(
    out: &mut Vec<u8>,
    fields: impl ExactSizeIterator<Item = (Option<&'a ColumnDescriptor>, Option<&'a Value>)>,
) -> Result<(), String> {
    out.clear();
    append_encoded_row(out, fields)
}

/// Append one complete PostgreSQL `DataRow` frame directly into `out` without
/// clearing prior batched rows. On error, `out` is truncated back to its
/// pre-row length so partial frames can never reach the socket.
pub(super) fn append_encoded_row<'a>(
    out: &mut Vec<u8>,
    fields: impl ExactSizeIterator<Item = (Option<&'a ColumnDescriptor>, Option<&'a Value>)>,
) -> Result<(), String> {
    let frame_start = out.len();
    let res = (|| -> Result<(), String> {
        let count =
            u16::try_from(fields.len()).map_err(|_| "too many PostgreSQL result columns")?;
        // Header plus a length and a typical four-byte value per column.
        out.reserve(7 + 8 * usize::from(count));
        out.extend_from_slice(&[b'D', 0, 0, 0, 0]);
        out.extend_from_slice(&count.to_be_bytes());
        for (column, value) in fields {
            let offset = out.len();
            out.extend_from_slice(&(-1i32).to_be_bytes());
            let Some(value) = value else { continue };
            if matches!(value, Value::Null) {
                continue;
            }
            let present = match column {
                Some(col) if col.format != 0 => append_binary(out, col, value)?,
                _ => append_text(out, value),
            };
            if present.is_some() {
                let len = i32::try_from(out.len() - offset - 4)
                    .map_err(|_| "PostgreSQL field too large")?;
                out[offset..offset + 4].copy_from_slice(&len.to_be_bytes());
            }
        }
        let len = i32::try_from(out.len() - frame_start - 1)
            .map_err(|_| "PostgreSQL DataRow too large")?;
        out[frame_start + 1..frame_start + 5].copy_from_slice(&len.to_be_bytes());
        Ok(())
    })();
    if res.is_err() {
        out.truncate(frame_start);
    }
    res
}

fn append_binary(
    out: &mut Vec<u8>,
    col: &ColumnDescriptor,
    value: &Value,
) -> Result<Option<()>, String> {
    let invalid = || {
        format!(
            "cannot encode result column {} as PostgreSQL type {}",
            col.name, col.type_oid
        )
    };
    match (PgOid::from_u32(col.type_oid), value) {
        (oid @ (PgOid::Int2 | PgOid::Int4 | PgOid::Int8), value) => {
            let n = match value {
                Value::Integer(v) | Value::BigInt(v) => *v,
                Value::UnsignedInteger(v) => i64::try_from(*v).map_err(|_| invalid())?,
                _ => return Err(invalid()),
            };
            match oid {
                PgOid::Int2 => {
                    out.extend_from_slice(&i16::try_from(n).map_err(|_| invalid())?.to_be_bytes())
                }
                PgOid::Int4 => {
                    out.extend_from_slice(&i32::try_from(n).map_err(|_| invalid())?.to_be_bytes())
                }
                _ => out.extend_from_slice(&n.to_be_bytes()),
            }
        }
        (PgOid::Bool, Value::Boolean(v)) => out.push(u8::from(*v)),
        (PgOid::Text | PgOid::Varchar, value) => return Ok(append_text(out, value)),
        (PgOid::Bytea, Value::Blob(v)) => out.extend_from_slice(v),
        (PgOid::Float4, Value::Float(v)) => out.extend_from_slice(&(*v as f32).to_be_bytes()),
        (PgOid::Float8, Value::Float(v)) => out.extend_from_slice(&v.to_be_bytes()),
        (PgOid::Uuid, Value::Uuid(v)) => out.extend_from_slice(v),
        (PgOid::Json, Value::Json(v)) => out.extend_from_slice(v),
        (PgOid::Jsonb, Value::Json(v)) => {
            out.push(1);
            out.extend_from_slice(v);
        }
        (PgOid::Date, Value::Date(days)) => {
            out.extend_from_slice(&days.checked_sub(10_957).ok_or_else(invalid)?.to_be_bytes())
        }
        (PgOid::Time, Value::Time(ms)) => {
            out.extend_from_slice(&(i64::from(*ms) * 1000).to_be_bytes())
        }
        (PgOid::Timestamp | PgOid::TimestampTz, value) => {
            let ms = match value {
                Value::Timestamp(v) => v.checked_mul(1000).ok_or_else(invalid)?,
                Value::TimestampMs(v) => *v,
                _ => return Err(invalid()),
            };
            let micros = ms
                .checked_sub(946_684_800_000)
                .and_then(|n| n.checked_mul(1000))
                .ok_or_else(invalid)?;
            out.extend_from_slice(&micros.to_be_bytes());
        }
        _ => return Err(invalid()),
    };
    Ok(Some(()))
}
