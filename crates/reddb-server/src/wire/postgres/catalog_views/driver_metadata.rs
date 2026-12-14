//! Bound PostgreSQL catalog projections used by drivers and migrators.
use super::*;
use crate::runtime::query_request::ParamValue;
use reddb_rql::{Lexer, Token};

use super::super::{protocol::ColumnDescriptor, returning::column_descriptor, types::PgOid};

const COLUMN_SUMMARY: [&str; 5] = [
    "column_name",
    "is_nullable",
    "udt_name",
    "character_maximum_length",
    "ordinal_position",
];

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
    ColumnSummary,
    PrimaryKeyColumn,
    RegclassProbe,
}

impl MetadataQuery {
    pub(in crate::wire::postgres) fn parse(sql: &str) -> Option<Self> {
        // Every driver probe below calls a function (count, current_schema,
        // to_regclass, etc.). Ordinary point lookups need no normalization.
        if !sql.contains('(') {
            return None;
        }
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
        let lower = normalized.to_ascii_lowercase();
        for (marker, pattern, query) in [
            ("information_schema.columns",
                "SELECT column_name, is_nullable, udt_name, character_maximum_length, ordinal_position
                 FROM information_schema.columns WHERE table_schema = CURRENT_SCHEMA() AND table_name = $1
                 ORDER BY ordinal_position", Self::ColumnSummary),
            ("information_schema.key_column_usage",
                "SELECT count(*) FROM information_schema.key_column_usage kcu
                 JOIN information_schema.table_constraints tc
                   ON tc.constraint_name = kcu.constraint_name AND tc.table_schema = kcu.table_schema
                 WHERE tc.constraint_type = 'PRIMARY KEY' AND kcu.table_name = $1 AND kcu.column_name = $2",
                Self::PrimaryKeyColumn),
            ("format_type",
                "SELECT a.attname AS column_name, format_type(a.atttypid, a.atttypmod) AS data_type
                 FROM pg_attribute a JOIN pg_class b ON a.attrelid = b.oid AND b.relnamespace = (
                     SELECT oid FROM pg_catalog.pg_namespace WHERE nspname = CURRENT_SCHEMA()
                 )
                 WHERE a.attnum > 0 AND NOT a.attisdropped AND b.relname = $1 ORDER BY a.attnum", Self::Types),
            ("to_regclass",
                "SELECT to_regclass($1)::text, to_regclass($2) IS NULL", Self::RegclassProbe),
        ] {
            if lower.contains(marker)
                && metadata_tokens(sql).zip(metadata_tokens(pattern)).is_some_and(
                    |(actual, expected)| actual == expected,
                )
            {
                return Some(query);
            }
        }
        None
    }

    pub(in crate::wire::postgres) fn describe(self) -> Option<Vec<ColumnDescriptor>> {
        let columns: &[(&str, PgOid)] = match self {
            Self::ColumnSummary => &[
                (COLUMN_SUMMARY[0], PgOid::Text),
                (COLUMN_SUMMARY[1], PgOid::Text),
                (COLUMN_SUMMARY[2], PgOid::Text),
                (COLUMN_SUMMARY[3], PgOid::Int4),
                (COLUMN_SUMMARY[4], PgOid::Int4),
            ],
            Self::PrimaryKeyColumn => &[("count", PgOid::Int8)],
            Self::Types => &[("column_name", PgOid::Text), ("data_type", PgOid::Text)],
            Self::RegclassProbe => &[("to_regclass", PgOid::Text), ("?column?", PgOid::Bool)],
            _ => return None,
        };
        Some(
            columns
                .iter()
                .map(|(name, oid)| column_descriptor(name, oid.as_u32()))
                .collect(),
        )
    }

    pub(in crate::wire::postgres) fn arity(self) -> usize {
        match self {
            Self::CurrentDatabase => 0,
            Self::Types | Self::ColumnSummary => 1,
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
        if matches!(self, Self::RegclassProbe) {
            let rows = RedCatalogRows::load(runtime)?;
            let collections = pg_class(&rows);
            let lookup = |argument: Option<&str>| {
                let name = regclass_name(argument?)?;
                collections
                    .records
                    .iter()
                    .any(|row| text_value_opt(row, "relname").as_deref() == Some(name.as_str()))
                    .then(|| regclass_display(&name))
            };
            let columns = ["to_regclass", "?column?"];
            return Ok(result(
                columns,
                vec![record(
                    &columns,
                    vec![
                        lookup(text(0)).map(Value::text).unwrap_or(Value::Null),
                        Value::Boolean(lookup(text(1)).is_none()),
                    ],
                )],
            ));
        }
        if matches!(
            self,
            Self::HasColumn | Self::Comment | Self::PrimaryKeyColumn
        ) {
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
            if matches!(self, Self::PrimaryKeyColumn) {
                let matches = column.is_some_and(|column| {
                    bool_value(column, "is_primary_key")
                        || text(0)
                            .and_then(|table| runtime.db().collection_contract_arc(table))
                            .is_some_and(|contract| {
                                contract.table_def.as_ref().is_some_and(|table| {
                                    table
                                        .primary_key
                                        .iter()
                                        .any(|key| Some(key.as_str()) == text(1))
                                })
                            })
                });
                return Ok(count_result(usize::from(matches)));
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
            Self::ColumnSummary => &COLUMN_SUMMARY,
            _ => unreachable!(),
        };
        let mut output =
            UnifiedResult::with_columns(fields.iter().map(|s| s.to_string()).collect());
        let table = if matches!(self, Self::Types | Self::ColumnSummary) {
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
                "VARCHAR" | "CHARACTER VARYING" => {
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
                "BIGSERIAL" | "SERIAL8" => "bigint".to_owned(),
                "SERIAL" | "SERIAL4" => "integer".to_owned(),
                "SMALLSERIAL" | "SERIAL2" => "smallint".to_owned(),
                _ => pg_data_type(&base),
            };
            let udt = match base.as_str() {
                "VARCHAR" | "CHARACTER VARYING" => "varchar",
                "CHAR" | "CHARACTER" | "BPCHAR" => "bpchar",
                "DECIMAL" | "NUMERIC" => "numeric",
                _ => match ty.as_str() {
                    "smallint" => "int2",
                    "integer" => "int4",
                    "bigint" => "int8",
                    "boolean" => "bool",
                    "real" => "float4",
                    "double precision" => "float8",
                    "timestamp without time zone" => "timestamp",
                    "timestamp with time zone" => "timestamptz",
                    "time without time zone" => "time",
                    "time with time zone" => "timetz",
                    other => other,
                },
            };
            let values = match self {
                Self::ColumnSummary => {
                    let Some(table) = def else {
                        continue;
                    };
                    let Some(ordinal) = table.columns.iter().position(|column| column.name == name)
                    else {
                        continue;
                    };
                    let nullable =
                        bool_value(&row, "nullable") && !table.primary_key.contains(&name);
                    vec![
                        Value::text(name),
                        Value::text(if nullable { "YES" } else { "NO" }),
                        Value::text(udt),
                        length,
                        Value::Integer((ordinal + 1) as i64),
                    ]
                }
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

// Match catalog query shapes independently of whitespace, comments and the
// case of unquoted identifiers. Preserve quoted identifiers and string values.
fn metadata_tokens(sql: &str) -> Option<Vec<Token>> {
    let mut tokens = Lexer::new(sql).tokenize().ok()?;
    while tokens
        .last()
        .is_some_and(|token| matches!(token.token, Token::Eof | Token::Semi))
    {
        tokens.pop();
    }
    Some(
        tokens
            .into_iter()
            .map(|token| match token.token {
                Token::Ident(name) => Token::Ident(name.to_ascii_lowercase()),
                token => token,
            })
            .collect(),
    )
}

fn regclass_name(name: &str) -> Option<String> {
    let identifier = |token: &Token| match token {
        Token::Ident(name) | Token::QuotedIdent(name) => Some(name.clone()),
        _ => None,
    };
    let tokens = metadata_tokens(name)?;
    match tokens.as_slice() {
        [name] => identifier(name),
        [schema, Token::Dot, name]
            if identifier(schema)
                .is_some_and(|schema| matches!(schema.as_str(), "public" | "red")) =>
        {
            identifier(name)
        }
        _ => None,
    }
}

fn regclass_display(name: &str) -> String {
    match metadata_tokens(name).as_deref() {
        Some([Token::Ident(canonical)]) if canonical == name => name.to_owned(),
        _ => format!("\"{}\"", name.replace('"', "\"\"")),
    }
}
