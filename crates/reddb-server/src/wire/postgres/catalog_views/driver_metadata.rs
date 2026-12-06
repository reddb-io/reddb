//! Bound PostgreSQL catalog projections used by the Postgres GORM migrator.
use super::*;
use crate::runtime::query_request::ParamValue;

#[derive(Debug, Clone, Copy)]
pub(in crate::wire::postgres) enum MetadataQuery {
    CurrentDatabase,
    Tables,
    HasColumn,
    HasConstraint,
    HasIndex,
    Comment,
    Columns,
    UniqueNames,
    Constraints,
    Types,
}

impl MetadataQuery {
    pub(in crate::wire::postgres) fn parse(sql: &str) -> Option<Self> {
        if !sql
            .trim_start()
            .get(..6)
            .is_some_and(|s| s.eq_ignore_ascii_case("select"))
        {
            return None;
        }
        let normalized = sql
            .trim_end_matches(';')
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        if normalized == "SELECT CURRENT_DATABASE()" {
            return Some(Self::CurrentDatabase);
        }
        if normalized == "SELECT count(*) FROM information_schema.tables WHERE table_schema = CURRENT_SCHEMA() \
            AND table_name = $1 AND table_type = $2" {
            return Some(Self::Tables);
        }
        if normalized.eq_ignore_ascii_case("SELECT count(*) FROM information_schema.table_constraints WHERE table_schema = CURRENT_SCHEMA() \
            AND table_name = $1 AND constraint_name = $2") {
            return Some(Self::HasConstraint);
        }
        if normalized.eq_ignore_ascii_case(
            "SELECT count(*) FROM pg_indexes WHERE tablename = $1 \
            AND indexname = $2 AND schemaname = CURRENT_SCHEMA()",
        ) {
            return Some(Self::HasIndex);
        }
        if normalized == "SELECT c.column_name, c.is_nullable = 'YES', c.udt_name, c.character_maximum_length, \
            c.numeric_precision, c.numeric_precision_radix, c.numeric_scale, c.datetime_precision, \
            8 * typlen, c.column_default, pd.description, c.identity_increment FROM \
            information_schema.columns AS c JOIN pg_type AS pgt ON c.udt_name = pgt.typname LEFT \
            JOIN pg_catalog.pg_description as pd ON pd.objsubid = c.ordinal_position AND pd.objoid \
            = (SELECT oid FROM pg_catalog.pg_class WHERE relname = c.table_name AND relnamespace = \
            (SELECT oid FROM pg_catalog.pg_namespace WHERE nspname = c.table_schema)) where \
            table_catalog = $1 AND table_schema = CURRENT_SCHEMA() AND table_name = $2" {
            return Some(Self::Columns);
        }
        if normalized
            == "SELECT constraint_name FROM information_schema.table_constraints tc JOIN \
            information_schema.constraint_column_usage AS ccu USING (constraint_schema, \
            constraint_catalog, table_name, constraint_name) JOIN information_schema.columns AS c \
            ON c.table_schema = tc.constraint_schema AND tc.table_name = c.table_name AND \
            ccu.column_name = c.column_name WHERE constraint_type IN ('PRIMARY KEY', 'UNIQUE') AND \
            c.table_catalog = $1 AND c.table_schema = CURRENT_SCHEMA() AND c.table_name = $2 AND \
            constraint_type = $3"
        {
            return Some(Self::UniqueNames);
        }
        if normalized
            == "SELECT c.column_name, constraint_name, constraint_type FROM \
            information_schema.table_constraints tc JOIN \
            information_schema.constraint_column_usage AS ccu USING (constraint_schema, \
            constraint_catalog, table_name, constraint_name) JOIN information_schema.columns AS c \
            ON c.table_schema = tc.constraint_schema AND tc.table_name = c.table_name AND \
            ccu.column_name = c.column_name WHERE constraint_type IN ('PRIMARY KEY', 'UNIQUE') AND \
            c.table_catalog = $1 AND c.table_schema = CURRENT_SCHEMA() AND c.table_name = $2"
        {
            return Some(Self::Constraints);
        }
        if normalized
            == "SELECT a.attname as column_name, format_type(a.atttypid, a.atttypmod) AS data_type \
            FROM pg_attribute a JOIN pg_class b ON a.attrelid = b.oid AND relnamespace = (SELECT \
            oid FROM pg_catalog.pg_namespace WHERE nspname = CURRENT_SCHEMA()) WHERE a.attnum > 0 \
            -- hide internal columns AND NOT a.attisdropped -- hide deleted columns AND b.relname \
            = $1"
        {
            return Some(Self::Types);
        }

        if normalized
            == "SELECT description FROM pg_catalog.pg_description WHERE objsubid = (SELECT \
            ordinal_position FROM information_schema.columns WHERE table_schema = CURRENT_SCHEMA() \
            AND table_name = $1 AND column_name = $2) AND objoid = (SELECT oid FROM \
            pg_catalog.pg_class WHERE relname = $3 AND relnamespace = (SELECT oid FROM \
            pg_catalog.pg_namespace WHERE nspname = CURRENT_SCHEMA()))"
        {
            return Some(Self::Comment);
        }
        if normalized == "SELECT count(*) FROM INFORMATION_SCHEMA.columns WHERE table_schema = CURRENT_SCHEMA() \
            AND table_name = $1 AND column_name = $2" {
            return Some(Self::HasColumn);
        }
        None
    }

    pub(in crate::wire::postgres) fn arity(self) -> usize {
        match self {
            Self::CurrentDatabase => 0,
            Self::Types => 1,
            Self::UniqueNames | Self::Comment => 3,
            _ => 2,
        }
    }

    pub(in crate::wire::postgres) fn read(
        self,
        runtime: &RedDBRuntime,
        params: &[ParamValue],
    ) -> RedDBResult<UnifiedResult> {
        let text = |i| match params.get(i) {
            Some(ParamValue::Text(s)) => Some(s.as_str()),
            _ => None,
        };
        if matches!(self, Self::CurrentDatabase) {
            return Ok(result(
                ["current_database"],
                vec![record(&["current_database"], vec![Value::text("reddb")])],
            ));
        }
        if matches!(self, Self::Tables | Self::HasConstraint) {
            let rows = runtime
                .execute_query("SELECT * FROM red.collections")?
                .result
                .records;
            let table = text(0).filter(|name| {
                rows.iter().any(|row| {
                    !bool_value(row, "internal")
                        && text_value_opt(row, "name").as_deref() == Some(*name)
                })
            });
            let exists = match self {
                Self::Tables => table.is_some() && text(1) == Some("BASE TABLE"),
                _ => table
                    .and_then(|name| runtime.db().collection_contract_arc(name))
                    .is_some_and(|contract| {
                        contract.table_def.as_ref().is_some_and(|def| {
                            def.constraints
                                .iter()
                                .any(|c| Some(c.name.as_str()) == text(1))
                        })
                    }),
            };
            return Ok(count_result(usize::from(exists)));
        }
        if matches!(self, Self::HasIndex) {
            let rows = runtime
                .execute_query("SELECT * FROM red.indices")?
                .result
                .records;
            return Ok(count_result(
                rows.iter()
                    .filter(|row| {
                        (bool_value(row, "declared") || bool_value(row, "queryable"))
                            && text_value_opt(row, "collection").as_deref() == text(0)
                            && text_value_opt(row, "name").as_deref() == text(1)
                    })
                    .count(),
            ));
        }
        if matches!(self, Self::HasColumn | Self::Comment) {
            let columns = runtime
                .execute_query("SELECT * FROM red.columns")?
                .result
                .records;
            let column = columns.iter().find(|row| {
                text_value_opt(row, "collection").as_deref() == text(0)
                    && text_value_opt(row, "name").as_deref() == text(1)
            });
            if matches!(self, Self::HasColumn) {
                return Ok(count_result(usize::from(column.is_some())));
            }
            let values = column
                .filter(|_| text(0) == text(2))
                .and_then(|row| text_value_opt(row, "description"))
                .map(|comment| record(&["description"], vec![Value::text(comment)]));
            return Ok(result(["description"], values.into_iter().collect()));
        }
        let fields: &[&str] = match self {
            Self::Columns => &[
                "column_name",
                "nullable",
                "udt_name",
                "character_maximum_length",
                "numeric_precision",
                "numeric_precision_radix",
                "numeric_scale",
                "datetime_precision",
                "type_bits",
                "column_default",
                "description",
                "identity_increment",
            ],
            Self::Constraints => &["column_name", "constraint_name", "constraint_type"],
            Self::UniqueNames => &["constraint_name"],
            Self::Types => &["column_name", "data_type"],
            _ => unreachable!(),
        };
        let mut output =
            UnifiedResult::with_columns(fields.iter().map(|s| s.to_string()).collect());
        let table = if matches!(self, Self::Types) {
            text(0)
        } else {
            if text(0) != Some("reddb") {
                return Ok(output);
            }
            text(1)
        };
        let Some(table) = table else {
            return Ok(output);
        };
        let contract = runtime.db().collection_contract_arc(table);
        let def = contract.as_ref().and_then(|c| c.table_def.as_ref());
        for row in runtime
            .execute_query("SELECT * FROM red.columns")?
            .result
            .records
        {
            if text_value_opt(&row, "collection").as_deref() != Some(table) {
                continue;
            }
            let name = text_value(&row, "name");
            if matches!(self, Self::Constraints | Self::UniqueNames) {
                // The information_schema join emits one row per participating
                // column, including when a column belongs to several constraints.
                let mut emit = |key: &str, kind: &str| {
                    if matches!(self, Self::Constraints) {
                        output.push(record(
                            &["column_name", "constraint_name", "constraint_type"],
                            vec![
                                Value::text(name.clone()),
                                Value::text(key),
                                Value::text(kind),
                            ],
                        ));
                    } else if text(2) == Some(kind) {
                        output.push(record(&["constraint_name"], vec![Value::text(key)]));
                    }
                };
                if let Some(def) = def {
                    for key in &def.constraints {
                        if key.columns.contains(&name) {
                            match key.constraint_type {
                                reddb_types::ConstraintType::PrimaryKey => {
                                    emit(&key.name, "PRIMARY KEY")
                                }
                                reddb_types::ConstraintType::Unique => emit(&key.name, "UNIQUE"),
                                _ => {}
                            }
                        }
                    }
                } else if bool_value(&row, "is_primary_key") {
                    emit(&format!("{table}_pkey"), "PRIMARY KEY");
                } else if bool_value(&row, "is_unique") {
                    emit(&format!("{table}_{name}_key"), "UNIQUE");
                }
                continue;
            }
            let declared = reddb_types::SqlTypeName::parse_declared(&text_value(&row, "type"));
            let base = declared.base_name();
            let number = |index| match declared.modifiers.get(index) {
                Some(reddb_types::TypeModifier::Number(n)) => Value::Integer(i64::from(*n)),
                _ => Value::Null,
            };
            let mut length = Value::Null;
            let mut precision = Value::Null;
            let mut radix = Value::Null;
            let mut scale = Value::Null;
            let ty = match base.as_str() {
                "VARCHAR" => {
                    length = number(0);
                    declared
                        .to_string()
                        .to_lowercase()
                        .replacen("varchar", "character varying", 1)
                }
                "DECIMAL" | "NUMERIC" => {
                    precision = number(0);
                    radix = Value::Integer(10);
                    if !declared.modifiers.is_empty() {
                        scale = if declared.modifiers.len() == 1 {
                            Value::Integer(0)
                        } else {
                            number(1)
                        };
                    }
                    declared
                        .to_string()
                        .to_lowercase()
                        .replacen("decimal", "numeric", 1)
                }
                "JSON" => "json".to_owned(),
                "BIGSERIAL" => "bigint".to_owned(),
                _ => pg_data_type(&base),
            };
            let udt = match base.as_str() {
                "VARCHAR" => "varchar",
                "DECIMAL" | "NUMERIC" => "numeric",
                _ => match ty.as_str() {
                    "integer" => "int4",
                    "bigint" => "int8",
                    "boolean" => "bool",
                    "double precision" => "float8",
                    "timestamp with time zone" => "timestamptz",
                    other => other,
                },
            };
            let values = match self {
                Self::Columns => vec![
                    Value::text(name),
                    value_or_null(&row, "nullable"),
                    Value::text(udt),
                    length,
                    precision,
                    radix,
                    scale,
                    Value::Null,
                    Value::Null,
                    value_or_null(&row, "default_value"),
                    value_or_null(&row, "description"),
                    Value::Null,
                ],
                Self::Types => vec![Value::text(name), Value::text(ty)],
                _ => continue,
            };
            let mut record = UnifiedRecord::new();
            for (name, value) in fields.iter().zip(values) {
                record.set(*name, value);
            }
            output.push(record);
        }
        Ok(output)
    }
}
