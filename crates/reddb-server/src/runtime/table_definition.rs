//! The SQL that creates a table again, for `SHOW CREATE TABLE` and `red dump`.

use super::index_store::{IndexMethodKind, RegisteredIndex};
use super::*;
use crate::catalog::{CollectionModel, SchemaMode};
use crate::physical::{CollectionContract, DeclaredColumnContract};
use reddb_rql::renderer::render_identifier;
use reddb_types::{ConstraintType, DataType, SqlTypeName, TypeModifier};

/// Statements in the order in which they have to run, without a final `;`.
/// A table that no one declared has no statement that creates it.
#[derive(Debug, Default)]
pub struct TableDefinition {
    pub statements: Vec<String>,
    /// Settings of this table that no statement above creates.
    pub left_out: Vec<String>,
}

impl RedDBRuntime {
    /// Without `protections`, masks, tenancy and row policies are missing, and
    /// so is every hint that the table has some.
    pub(crate) fn table_definition(
        &self,
        contract: &CollectionContract,
        protections: bool,
    ) -> RedDBResult<TableDefinition> {
        let table = contract.name.as_str();
        let name = render_identifier(table);
        let store = self.db().store();
        let setting = |key: &str| -> RedDBResult<Option<String>> {
            Ok(match store.try_get_config(&format!("{key}.{table}"))? {
                Some(Value::Text(value)) => Some(value.to_string()),
                _ => None,
            })
        };
        let partition = |key: &str| -> RedDBResult<Option<String>> {
            Ok(
                match store.try_get_config(&format!("partition.{table}.{key}"))? {
                    Some(Value::Text(value)) => Some(value.to_string()),
                    _ => None,
                },
            )
        };
        let partitioned = partition("by")?.zip(partition("column")?);
        let tenant_column = self.tenant_column(table).filter(|_| protections);
        let durability = setting("durability.collection")?;

        let hypertable = self
            .db()
            .hypertables()
            .get(table)
            .filter(|_| contract.declared_model == CollectionModel::TABLE);

        // Documents, key-value collections and hypertables get their columns
        // with ALTER TABLE.
        let is_table = hypertable.is_none()
            && !matches!(
                contract.declared_model,
                CollectionModel::Document | CollectionModel::KV
            );
        let declared = is_table && !contract.declared_columns.is_empty();
        let mut definition = TableDefinition::default();
        let statements = &mut definition.statements;
        if declared {
            let mut create = format!(
                "CREATE TABLE {name} ({})",
                table_elements(contract, protections).join(", ")
            );
            let options = table_options(contract, durability.as_deref(), tenant_column.as_deref());
            if !options.is_empty() {
                create.push_str(&format!(" WITH ({})", options.join(", ")));
            }
            if let Some((kind, column)) = &partitioned {
                create.push_str(&format!(
                    " PARTITION BY {} ({})",
                    kind.to_ascii_uppercase(),
                    render_identifier(column)
                ));
            }
            if contract.schema_mode == SchemaMode::Strict {
                create.push_str(" STRICT");
            }
            statements.push(create);
        } else {
            match contract.declared_model {
                CollectionModel::Document => statements.push(format!("CREATE DOCUMENT {name}")),
                CollectionModel::KV => statements.push(format!("CREATE KV {name}")),
                CollectionModel::Stream => {
                    let cfg = contract.effective_stream_config();
                    let mut create = format!("CREATE STREAM {name} PARTITIONS {}", cfg.partitions);
                    if let Some(max_events) = cfg.max_events {
                        create.push_str(&format!(" MAX_EVENTS {max_events}"));
                    }
                    if let Some(max_bytes) = cfg.max_bytes {
                        create.push_str(&format!(" MAX_BYTES {max_bytes}"));
                    }
                    if cfg.cleanup_policy != crate::catalog::StreamCleanupPolicy::Delete {
                        create.push_str(&format!(
                            " CLEANUP {}",
                            cfg.cleanup_policy.as_str().to_ascii_uppercase()
                        ));
                    }
                    if let Some(dedup_ms) = cfg.dedup_window_ms {
                        create.push_str(&format!(" DEDUP_WINDOW {dedup_ms} ms"));
                    }
                    statements.push(create);
                }
                _ => {
                    if let Some(spec) = &hypertable {
                        statements.push(create_hypertable(&name, spec, contract));
                    }
                    if contract.schema_mode == SchemaMode::Strict {
                        statements.push(format!("ALTER TABLE {name} SET STRICT = true"));
                    }
                }
            }
            if !is_table {
                statements.extend(
                    table_elements(contract, protections)
                        .iter()
                        .map(|column| format!("ALTER TABLE {name} ADD COLUMN {column}")),
                );
            }
            // Hypertables and streams are append-only from creation.
            if contract.append_only
                != (hypertable.is_some() || contract.declared_model == CollectionModel::Stream)
            {
                statements.push(format!(
                    "ALTER TABLE {name} SET APPEND_ONLY = {}",
                    contract.append_only
                ));
            }
            if let Some(column) = &tenant_column {
                let path: Vec<_> = column.split('.').map(render_identifier).collect();
                statements.push(format!(
                    "ALTER TABLE {name} ENABLE TENANCY ON ({})",
                    path.join(".")
                ));
            }
        }

        if self.vcs_is_versioned(table)? {
            statements.push(format!("ALTER TABLE {name} SET VERSIONED = true"));
        }
        if let Some(duration_ms) = contract.retention_duration_ms {
            let column = contract
                .retention_column
                .as_ref()
                .map(|column| format!(" ON {}", render_identifier(column)))
                .unwrap_or_default();
            statements.push(format!(
                "ALTER TABLE {name} SET RETENTION {duration_ms} ms{column}"
            ));
        }

        let mut indexes = self.index_store_ref().list_indices(table);
        // The table creates these itself, `idx_id` with its first row.
        indexes.retain(|index| {
            index.name != format!("__pk_idx_{table}")
                && index.name != format!("__tenant_idx_{table}")
                && !(index.name == "idx_id"
                    && index.columns == ["id"]
                    && matches!(index.method, IndexMethodKind::Hash)
                    && !index.unique)
        });
        indexes.sort_by(|left, right| left.name.cmp(&right.name));
        statements.extend(indexes.iter().map(|index| create_index(&name, index)));

        let left_out = &mut definition.left_out;
        if !declared
            && ((contract.default_ttl_ms.is_some() && hypertable.is_none())
                || contract.context_index_enabled
                || contract.description.is_some())
        {
            left_out.push("description, default time to live and context index".to_string());
        }
        if !protections {
            left_out.push(
                "masks, tenancy, row policies and other settings that only an administrator \
                 of the server may see"
                    .to_string(),
            );
            return Ok(definition);
        }

        // Tenancy turns row level security on by itself. This marker is what a
        // person or a policy adds to it.
        if self.is_rls_enabled(table) && self.inner.rls_requires_policy.read().contains(table) {
            statements.push(format!("ALTER TABLE {name} ENABLE ROW LEVEL SECURITY"));
        }
        let mut policies: Vec<_> = self
            .inner
            .rls_policies
            .read()
            .iter()
            .filter(|((collection, policy), _)| collection == table && policy != "__tenant_iso")
            .map(|(_, policy)| Arc::clone(policy))
            .collect();
        policies.sort_by(|left, right| left.name.cmp(&right.name));
        for policy in policies {
            match &policy.source_sql {
                Some(sql) => statements.push(sql.trim().to_string()),
                None => left_out.push(format!("row policy {}", render_identifier(&policy.name))),
            }
        }

        if let Some(owner) = setting("collection_tenants")? {
            left_out.push(format!("its owner, tenant {}", quote(&owner)));
        }
        if partitioned.is_some() {
            left_out.push("attached partitions".to_string());
        }
        if !contract.subscriptions.is_empty() {
            left_out.push("event subscriptions".to_string());
        }
        if contract
            .ai_policy
            .as_ref()
            .is_some_and(|policy| !policy.is_empty())
        {
            left_out.push("AI policy".to_string());
        }
        if !contract.pg_publications.is_empty() {
            left_out.push("publications".to_string());
        }
        if signed_writes_kind::try_is_signed(&store, table)? {
            left_out.push("signers".to_string());
        }
        Ok(definition)
    }
}

impl TableDefinition {
    /// One script. What it leaves out stands in a comment at the start.
    pub(crate) fn to_script(&self) -> String {
        let mut script = String::new();
        if !self.left_out.is_empty() {
            // A line break or a semicolon in a name would end the comment, or
            // split it for a client that runs one statement at a time.
            let left_out = self.left_out.join(", ").replace(['\n', '\r', ';'], " ");
            script.push_str(&format!("-- Not included: {left_out}\n"));
        }
        script.push_str(&self.statements.join(";\n"));
        script.push(';');
        script
    }
}

/// `TTL` is the lifetime of a block of rows, `RETENTION` that of one row.
fn create_hypertable(
    name: &str,
    spec: &crate::storage::timeseries::HypertableSpec,
    contract: &CollectionContract,
) -> String {
    // No unit of a duration is shorter than a millisecond.
    let ms = |ns: u64| ns / 1_000_000;
    let mut create = format!(
        "CREATE HYPERTABLE {name} TIME_COLUMN {} CHUNK_INTERVAL '{}ms'",
        render_identifier(&spec.time_column),
        ms(spec.chunk_interval_ns)
    );
    if contract.analytical_storage.is_none() {
        create.push_str(" NO COLUMNAR");
    }
    if let Some(ttl_ns) = spec.default_ttl_ns {
        create.push_str(&format!(" TTL '{}ms'", ms(ttl_ns)));
    }
    // 0 would let every restored row expire at once.
    if let Some(retention_ms) = contract.default_ttl_ms.filter(|ms| *ms > 0) {
        create.push_str(&format!(" RETENTION {retention_ms} ms"));
    }
    create
}

/// A string literal. The lexer reads a backslash as an escape.
fn quote(text: &str) -> String {
    format!("'{}'", text.replace('\\', "\\\\").replace('\'', "''"))
}

fn names(columns: &[String]) -> String {
    columns
        .iter()
        .map(|column| render_identifier(column))
        .collect::<Vec<_>>()
        .join(", ")
}

fn table_elements(contract: &CollectionContract, protections: bool) -> Vec<String> {
    let mut elements: Vec<String> = contract
        .declared_columns
        .iter()
        // `timestamps = true` adds these two.
        .filter(|column| {
            !contract.timestamps_enabled
                || !matches!(column.name.as_str(), "created_at" | "updated_at")
        })
        .map(|column| {
            let metadata = |key: &str| {
                contract
                    .table_def
                    .as_ref()
                    .and_then(|table| table.get_column(&column.name))
                    .and_then(|definition| definition.metadata.get(key))
                    .map(String::as_str)
            };
            table_column(
                column,
                metadata("default_expression"),
                metadata("identity_generation"),
                protections,
            )
        })
        .collect();
    let Some(table) = &contract.table_def else {
        return elements;
    };
    for constraint in &table.constraints {
        let definition = match constraint.constraint_type {
            ConstraintType::ForeignKey | ConstraintType::ForeignKeyOnDeleteCascade => {
                let (Some(parent), Some(remote)) = (&constraint.ref_table, &constraint.ref_columns)
                else {
                    continue;
                };
                format!(
                    "FOREIGN KEY ({}) REFERENCES {} ({}){}",
                    names(&constraint.columns),
                    render_identifier(parent),
                    names(remote),
                    if constraint.constraint_type == ConstraintType::ForeignKeyOnDeleteCascade {
                        " ON DELETE CASCADE"
                    } else {
                        ""
                    }
                )
            }
            ConstraintType::PrimaryKey
                if !contract.declared_columns.iter().any(|c| c.primary_key) =>
            {
                format!("PRIMARY KEY ({})", names(&constraint.columns))
            }
            ConstraintType::Unique => {
                let inline = constraint.columns.len() == 1
                    && contract.declared_columns.iter().any(|column| {
                        column.unique
                            && constraint.columns[0] == column.name
                            && constraint.name == format!("uniq_{}", column.name)
                    });
                if inline {
                    continue;
                }
                format!("UNIQUE ({})", names(&constraint.columns))
            }
            _ => continue,
        };
        elements.push(format!(
            "CONSTRAINT {} {definition}",
            render_identifier(&constraint.name)
        ));
    }
    elements
}

fn table_column(
    column: &DeclaredColumnContract,
    default_expression: Option<&str>,
    identity: Option<&str>,
    protections: bool,
) -> String {
    let base = column
        .sql_type
        .as_ref()
        .map_or_else(|| column.data_type.to_ascii_uppercase(), |t| t.base_name());
    let mut parts = vec![
        render_identifier(&column.name),
        column
            .sql_type
            .as_ref()
            .map_or_else(|| column.data_type.clone(), sql_type),
    ];
    if column.not_null && !column.primary_key {
        parts.push("NOT NULL".to_string());
    }
    if let Some(generation) = identity {
        if generation == "ALWAYS" || !base.contains("SERIAL") {
            parts.push(format!("GENERATED {generation} AS IDENTITY"));
        }
    }
    if let Some(default) = column.default.as_deref() {
        parts.push(format!(
            "DEFAULT = {}",
            column_default(column, default, default_expression)
        ));
    }
    if let Some(compress) = column.compress {
        parts.push(format!("COMPRESS:{compress}"));
    }
    if let Some(expression) = &column.generated {
        parts.push(format!(
            "GENERATED ALWAYS AS ({}) {}",
            expression.source(),
            if expression.is_virtual() {
                "VIRTUAL"
            } else {
                "STORED"
            }
        ));
    }
    if let Some(expression) = &column.check {
        parts.push(format!("CHECK ({})", expression.source()));
    }
    if column.unique {
        parts.push("UNIQUE".to_string());
    }
    if column.primary_key {
        parts.push("PRIMARY KEY".to_string());
    }
    if let Some(masking) = column.masking.as_ref().filter(|_| protections) {
        parts.push(format!(
            "MASKED WITH (FUNCTION = {})",
            quote(&masking.to_spec())
        ));
    }
    if let Some(description) = &column.description {
        parts.push(format!("DESCRIPTION {}", quote(description)));
    }
    parts.join(" ")
}

fn sql_type(sql_type: &SqlTypeName) -> String {
    if sql_type.modifiers.is_empty() {
        return sql_type.to_string();
    }
    let modifiers = sql_type
        .modifiers
        .iter()
        .map(|modifier| match modifier {
            TypeModifier::StringLiteral(text) => quote(text),
            other => other.to_string(),
        })
        .collect::<Vec<_>>();
    format!("{}({})", sql_type.base_name(), modifiers.join(","))
}

/// The catalog keeps a default as text. A literal without quotes is only right
/// where the parser makes the same text of it again.
fn column_default(
    column: &DeclaredColumnContract,
    default: &str,
    expression: Option<&str>,
) -> String {
    if expression.is_some() {
        return default.to_string();
    }
    if default.eq_ignore_ascii_case("null") {
        return "NULL".to_string();
    }
    let unquoted_type = matches!(
        reddb_rql::analyzer::resolve_declared_data_type(&column.data_type),
        Ok(DataType::Integer
            | DataType::UnsignedInteger
            | DataType::BigInt
            | DataType::Float
            | DataType::Decimal
            | DataType::Boolean)
    );
    let same = matches!(default, "true" | "false")
        || default
            .parse::<i64>()
            .is_ok_and(|number| number.to_string() == default)
        || (default.contains('.')
            && default.len() < 16
            && default
                .parse::<f64>()
                .is_ok_and(|number| number.is_finite() && number.to_string() == default));
    if unquoted_type && same {
        default.to_string()
    } else {
        quote(default)
    }
}

fn table_options(
    contract: &CollectionContract,
    durability: Option<&str>,
    tenant_column: Option<&str>,
) -> Vec<String> {
    let mut options = Vec::new();
    if let Some(description) = &contract.description {
        options.push(format!("DESCRIPTION = {}", quote(description)));
    }
    if contract.schema_mode == SchemaMode::Dynamic {
        options.push("SCHEMA_MODE = 'dynamic'".to_string());
    }
    if let Some(ttl_ms) = contract.default_ttl_ms {
        options.push(format!("TTL {ttl_ms} ms"));
    }
    if contract.timestamps_enabled {
        options.push("timestamps = true".to_string());
    }
    if contract.append_only {
        options.push("append_only = true".to_string());
    }
    if !contract.context_index_fields.is_empty() {
        options.push(format!(
            "CONTEXT INDEX ON ({})",
            names(&contract.context_index_fields)
        ));
    } else if contract.context_index_enabled {
        options.push("context_index = true".to_string());
    }
    if let Some(durability) = durability {
        options.push(format!("durability = {}", quote(durability)));
    }
    if let Some(column) = tenant_column {
        // This form keeps a path as it is, whatever its parts are called.
        options.push(format!("tenant_by = {}", quote(column)));
    }
    options
}

fn create_index(table: &str, index: &RegisteredIndex) -> String {
    let method = match index.method {
        IndexMethodKind::H3 { resolution } => format!("H3 ({resolution})"),
        method => index_method_name(method).to_string(),
    };
    format!(
        "CREATE {}INDEX {} ON {table} ({}) USING {method}",
        if index.unique { "UNIQUE " } else { "" },
        render_identifier(&index.name),
        names(&index.columns),
    )
}

pub(super) fn index_method_name(method: IndexMethodKind) -> &'static str {
    match method {
        IndexMethodKind::Hash => "HASH",
        IndexMethodKind::BTree => "BTREE",
        IndexMethodKind::Bitmap => "BITMAP",
        IndexMethodKind::Cron => "CRON",
        IndexMethodKind::H3 { .. } => "H3",
    }
}
