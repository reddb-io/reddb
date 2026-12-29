use reddb_rql::ast::{FieldRef, Projection};
use reddb_rql::projection_literal::{literal_label, literal_text};

pub fn projection_name(projection: &Projection) -> String {
    match projection {
        Projection::All => "*".to_string(),
        Projection::Column(column) => match literal_text(column) {
            Some(text) => format!("LIT:{text}"),
            None => column.clone(),
        },
        Projection::Alias(_, alias) => alias.clone(),
        Projection::Function(name, args) => {
            if let Some((_, alias)) = name.split_once(':') {
                alias.to_string()
            } else if let Some(text) = literal_label(projection) {
                format!("LIT:{text}")
            } else if let Some((expression, _)) = (name == "ARRAY_AGG")
                .then(|| reddb_rql::sql_lowering::projection_to_expr(projection))
                .flatten()
            {
                reddb_rql::sql_lowering::render_expr_label(&expression)
            } else {
                render_projection_label(name, args)
            }
        }
        Projection::Expression(_, alias) => alias.clone().unwrap_or_else(|| "expr".to_string()),
        Projection::Field(field, alias) => alias.clone().unwrap_or_else(|| field_ref_name(field)),
        Projection::Window { name, alias, .. } => alias.clone().unwrap_or_else(|| name.clone()),
    }
}

fn projection_operator_symbol(name: &str) -> Option<&'static str> {
    match name {
        "ADD" => Some("+"),
        "SUB" => Some("-"),
        "MUL" => Some("*"),
        "DIV" => Some("/"),
        "MOD" => Some("%"),
        "CONCAT" | "||" => Some("||"),
        _ => None,
    }
}

fn literal_arg_label(text: &str) -> String {
    let bare = text.is_empty()
        || text.parse::<f64>().is_ok()
        || text.eq_ignore_ascii_case("true")
        || text.eq_ignore_ascii_case("false")
        || text.eq_ignore_ascii_case("null");
    if bare {
        text.to_string()
    } else {
        format!("'{text}'")
    }
}

fn projection_arg_label(projection: &Projection) -> String {
    if let Some(input) = reddb_rql::sql_lowering::sum_distinct_input(projection)
        .or_else(|| reddb_rql::sql_lowering::postgres_text_argument(projection))
    {
        return reddb_rql::sql_lowering::render_expr_label(input);
    }
    if let Some(text) = literal_label(projection) {
        return literal_arg_label(&text);
    }
    match projection {
        Projection::Column(column) => match literal_text(column) {
            Some(text) => literal_arg_label(text),
            None => column.clone(),
        },
        Projection::Function(name, args) => {
            let base = name.split_once(':').map(|(b, _)| b).unwrap_or(name);
            render_projection_label(base, args)
        }
        Projection::Field(field, _) => field_ref_name(field),
        Projection::Alias(_, alias) => alias.clone(),
        other => projection_name(other),
    }
}

fn render_projection_label(name: &str, args: &[Projection]) -> String {
    if let Some((inputs, predicate)) = reddb_rql::sql_lowering::aggregate_filter_projection(args) {
        let invocation = render_projection_label(name, inputs);
        return format!(
            "{invocation} FILTER (WHERE {})",
            reddb_rql::sql_lowering::render_expr_label(predicate)
        );
    }
    if name == "SUM_DISTINCT" {
        let input = args
            .iter()
            .map(projection_arg_label)
            .collect::<Vec<_>>()
            .join(", ");
        format!("SUM(DISTINCT {input})")
    } else if let Some(symbol) = projection_operator_symbol(name) {
        args.iter()
            .map(projection_arg_label)
            .collect::<Vec<_>>()
            .join(&format!(" {symbol} "))
    } else {
        format!(
            "{}({})",
            name,
            args.iter()
                .map(projection_arg_label)
                .collect::<Vec<_>>()
                .join(", ")
        )
    }
}

pub fn field_ref_name(field: &FieldRef) -> String {
    match field {
        FieldRef::TableColumn { table, column } => {
            if table.is_empty() {
                column.clone()
            } else {
                format!("{table}.{column}")
            }
        }
        FieldRef::NodeProperty { alias, property } => format!("{alias}.{property}"),
        FieldRef::EdgeProperty { alias, property } => format!("{alias}.{property}"),
        FieldRef::NodeId { alias } => format!("{alias}.id"),
    }
}
