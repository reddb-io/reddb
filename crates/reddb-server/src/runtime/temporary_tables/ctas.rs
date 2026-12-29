use super::{declared_projection, relation_refs, unsupported, TemporaryTables};
use crate::runtime::{
    query_exec::table_query_is_implicit_scalar_select, RedDBRuntime, RuntimeQueryResult,
};
use crate::{RedDBError, RedDBResult};
use reddb_engine::catalog::DeclaredColumnContract;
use reddb_engine::query::runtime::is_universal_entity_source;
use reddb_rql::ast::{
    CreateColumnDef, CreateTableQuery, CreateTableSelect, DropTableQuery, Expr, FieldRef,
    InsertEntityType, InsertQuery, QueryExpr, SelectItem, TableSource,
};
use reddb_rql::expr_typing::type_expr;
use reddb_types::{DataType, SqlTypeName, Value};
use std::collections::HashSet;

impl TemporaryTables {
    pub(super) fn create_as(
        &mut self,
        primary: &RedDBRuntime,
        sql: &str,
        table: &mut CreateTableQuery,
        source: CreateTableSelect,
        parameters: &[Value],
    ) -> RedDBResult<RuntimeQueryResult> {
        if is_universal_entity_source(&table.name) {
            return Err(unsupported("CREATE TABLE AS with a reserved relation name"));
        }
        let engine = self.engine.as_ref().expect("temporary runtime initialized");
        let refs = relation_refs(&source.query);
        let temporary_source = refs.iter().any(|name| self.names.contains(name));
        if temporary_source && refs.iter().any(|name| !self.names.contains(name)) {
            return Err(unsupported(
                "queries combining temporary and persistent relations",
            ));
        }
        let (reader, expr) = if temporary_source {
            (engine, *source.query)
        } else if refs.is_empty() {
            (primary, *source.query)
        } else {
            // Use the primary catalog's identifier rules and run its authorization checks.
            let parsed = reddb_rql::parser::parse(&source.sql)
                .map_err(|err| RedDBError::Query(err.to_string()))?;
            (primary, parsed.query)
        };
        let mut expr = reddb_engine::query::parameters::bind(&expr, parameters)
            .map_err(|err| RedDBError::Query(err.to_string()))?;
        let QueryExpr::Table(select) = &mut expr else {
            return Err(unsupported("CREATE TABLE AS with a non-table SELECT"));
        };
        if !matches!(select.source, None | Some(TableSource::Name(_))) {
            return Err(unsupported("CREATE TABLE AS with a derived source"));
        }
        let ddl_epoch = reader.ddl_epoch();
        let contract = if table_query_is_implicit_scalar_select(select) {
            None
        } else {
            if is_universal_entity_source(&select.table) {
                return Err(unsupported("CREATE TABLE AS with a universal RQL source"));
            }
            Some(
                reader
                    .db()
                    .collection_contract_arc(&select.table)
                    .ok_or_else(|| RedDBError::NotFound(select.table.clone()))?,
            )
        };
        let declared = contract
            .as_ref()
            .map_or(&[][..], |c| c.declared_columns.as_slice());
        if matches!(select.select_items.as_slice(), [SelectItem::Wildcard]) && !declared.is_empty()
        {
            select.select_items = declared_projection(declared);
            select.columns.clear();
        }
        let columns = select
            .select_items
            .iter_mut()
            .map(|item| ctas_column(item, declared))
            .collect::<RedDBResult<Vec<_>>>();
        if self.names.contains(&table.name) {
            // PostgreSQL analyzes the source before checking the destination name.
            columns?;
            if table.if_not_exists {
                return Ok(RuntimeQueryResult::ok_message(
                    sql.to_string(),
                    "temporary relation already exists",
                    "create table as",
                ));
            }
            return Err(RedDBError::Query(format!(
                "Table '{}' already exists",
                table.name
            )));
        }
        let selected = reader.execute_prepared_query(&source.sql, expr)?.result;
        if contract.is_some() && ddl_epoch != reader.ddl_epoch() {
            return Err(RedDBError::Query(
                "source schema changed during CREATE TABLE AS".into(),
            ));
        }
        table.columns = columns?;
        let names: Vec<_> = table
            .columns
            .iter()
            .map(|column| column.name.clone())
            .collect();
        if names.iter().collect::<HashSet<_>>().len() != names.len() {
            return Err(RedDBError::Query(
                "duplicate column in CREATE TABLE AS".into(),
            ));
        }
        if !selected.records.is_empty() && names != selected.columns {
            return Err(RedDBError::Query(
                "unexpected projection in CREATE TABLE AS".into(),
            ));
        }
        let values: Vec<_> = selected
            .records
            .into_iter()
            .map(|record| {
                names
                    .iter()
                    .map(|name| record.get(name).cloned().unwrap_or(Value::Null))
                    .collect()
            })
            .collect();

        table.temporary = false;
        let mut result = engine.execute_create_table(sql, table)?;
        if !values.is_empty() {
            let insert = InsertQuery {
                source: None,
                table: table.name.clone(),
                entity_type: InsertEntityType::Row,
                columns: names,
                value_exprs: Vec::new(),
                values,
                on_conflict: None,
                returning: None,
                keyword_names: Vec::new(),
                ttl_ms: None,
                expires_at_ms: None,
                with_metadata: Vec::new(),
                auto_embed: None,
                suppress_events: false,
            };
            match engine.execute_insert(sql, &insert) {
                Ok(inserted) => result.affected_rows = inserted.affected_rows,
                Err(err) => {
                    engine.execute_drop_table(
                        sql,
                        &DropTableQuery {
                            name: table.name.clone(),
                            if_exists: true,
                        },
                    )?;
                    return Err(err);
                }
            }
        }
        self.names.insert(table.name.clone());
        result.statement_type = "create table as populated";
        Ok(result)
    }
}

fn ctas_column(
    item: &mut SelectItem,
    declared: &[DeclaredColumnContract],
) -> RedDBResult<CreateColumnDef> {
    let SelectItem::Expr { expr, alias } = item else {
        return Err(unsupported("this CREATE TABLE AS projection"));
    };
    let lookup = |column: &str| declared.iter().find(|candidate| candidate.name == column);
    let scope = |_: &str, column: &str| {
        let column = lookup(column)?;
        column
            .sql_type
            .as_ref()
            .and_then(DataType::from_sql_type_name)
            .or_else(|| DataType::from_sql_name(&column.data_type))
    };
    let original = match expr {
        Expr::Column {
            field: FieldRef::TableColumn { column, .. },
            ..
        } => lookup(column),
        _ => None,
    };
    let ty = type_expr(expr, &scope)
        .map_err(|err| RedDBError::Query(err.to_string()))?
        .ty;
    let ty = match ty {
        DataType::Nullable => DataType::Text,
        DataType::Unknown => return Err(unsupported("an untyped CREATE TABLE AS column")),
        ty => ty,
    };
    let (data_type, sql_type) = if let Some(column) = original {
        let data_type = column.data_type.clone();
        let sql_type = column
            .sql_type
            .clone()
            .unwrap_or_else(|| SqlTypeName::parse_declared(&data_type));
        (data_type, sql_type)
    } else {
        let data_type = ty.to_string();
        let sql_type = SqlTypeName::parse_declared(&data_type);
        (data_type, sql_type)
    };
    let name = alias.get_or_insert_with(|| projection_name(expr)).clone();
    Ok(CreateColumnDef {
        name,
        description: None,
        data_type,
        sql_type,
        not_null: false,
        default: None,
        default_current_timestamp: false,
        identity: None,
        generated: None,
        check: None,
        masking: None,
        compress: None,
        unique: false,
        primary_key: false,
        enum_variants: original.map_or_else(Vec::new, |column| column.enum_variants.clone()),
        array_element: original.and_then(|column| column.array_element.clone()),
        decimal_precision: original.and_then(|column| column.decimal_precision),
    })
}

fn projection_name(expr: &Expr) -> String {
    match expr {
        Expr::Column {
            field: FieldRef::TableColumn { column, .. },
            ..
        } => column.clone(),
        Expr::Cast { inner, .. } => projection_name(inner),
        Expr::FunctionCall { name, .. } => name.to_ascii_lowercase(),
        _ => "?column?".to_string(),
    }
}
