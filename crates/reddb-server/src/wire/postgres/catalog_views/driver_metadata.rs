//! Bound PostgreSQL catalog projections used by the Postgres GORM migrator.
use super::*;
use crate::runtime::query_request::ParamValue;

#[derive(Debug, Clone, Copy)]
pub(in crate::wire::postgres) enum MetadataQuery {
    CurrentDatabase,
    Tables,
    HasColumn,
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
        if matches!(self, Self::Tables) {
            let rows = runtime
                .execute_query("SELECT * FROM red.collections")?
                .result
                .records;
            return Ok(count_result(
                rows.iter()
                    .filter(|r| {
                        !bool_value(r, "internal")
                            && text(1) == Some("BASE TABLE")
                            && text_value_opt(r, "name").as_deref() == text(0)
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
            let ty = pg_data_type(&text_value(&row, "type"));
            let udt = match ty.as_str() {
                "integer" => "int4",
                "bigint" => "int8",
                "boolean" => "bool",
                "double precision" => "float8",
                "timestamp with time zone" => "timestamptz",
                other => other,
            };
            let primary = def.is_some_and(|def| def.primary_key.contains(&name))
                || bool_value(&row, "is_primary_key");
            let unique = bool_value(&row, "is_unique") && !primary;
            let constraint = if primary {
                format!("{table}_pkey")
            } else {
                format!("{table}_{name}_key")
            };
            let values = match self {
                Self::Columns => vec![
                    Value::text(name),
                    value_or_null(&row, "nullable"),
                    Value::text(udt),
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    value_or_null(&row, "default_value"),
                    value_or_null(&row, "description"),
                    Value::Null,
                ],
                Self::Types => vec![Value::text(name), Value::text(ty)],
                Self::Constraints if primary || unique => vec![
                    Value::text(name),
                    Value::text(constraint),
                    Value::text(if primary { "PRIMARY KEY" } else { "UNIQUE" }),
                ],
                Self::UniqueNames if unique && text(2) == Some("UNIQUE") => {
                    vec![Value::text(constraint)]
                }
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
