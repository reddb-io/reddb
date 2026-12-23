//! Native scalar argument resolution over an admitted record.
use super::field_resolution::resolve_runtime_field;
use crate::query::unified::UnifiedRecord;
use reddb_rql::ast::{Expr, Filter, Projection};
pub use reddb_rql::projection_literal::decode_projection_literal;
use reddb_types::Value;

/// Unlike top-level projection, optional scalar arguments retain legacy fallback
/// on *any* typed evaluation error. Hosts retain effects and secret input policy;
/// the native adapter evaluates without database/table/alias context.
pub trait ProjectionValueHost {
    fn try_expression(&self, expression: &Expr, source: &UnifiedRecord) -> Option<Value>;
    fn fallback_function(
        &self,
        name: &str,
        arguments: &[Projection],
        source: &UnifiedRecord,
    ) -> Option<Value>;
    fn fallback_filter(&self, filter: &Filter, source: &UnifiedRecord) -> bool;
    fn secret_query_input(&self, value: Value) -> Option<Value>;
}

pub fn eval_projection_value_with_host<H: ProjectionValueHost>(
    host: &H,
    projection: &Projection,
    source: &UnifiedRecord,
) -> Option<Value> {
    let value = match projection {
        Projection::Column(column) => {
            // Literal input returns before secret admission, as in the native
            // dispatcher. Aliased literals still pass through the outer check.
            if column.starts_with("LIT:") {
                return decode_projection_literal(column);
            }
            source.get(column.as_str()).cloned()
        }
        Projection::Alias(column, _) => {
            eval_projection_value_with_host(host, &Projection::Column(column.clone()), source)
        }
        Projection::Field(field, _) => resolve_runtime_field(source, field, None, None),
        Projection::Function(name, arguments) => {
            reddb_rql::sql_lowering::projection_to_expr(projection)
                .and_then(|(expression, _)| host.try_expression(&expression, source))
                .or_else(|| host.fallback_function(name, arguments, source))
        }
        Projection::Expression(filter, _) => {
            reddb_rql::sql_lowering::projection_to_expr(projection)
                .and_then(|(expression, _)| host.try_expression(&expression, source))
                .or_else(|| Some(Value::Boolean(host.fallback_filter(filter, source))))
        }
        Projection::All => None,
        Projection::Window { name, alias, .. } => {
            let label = alias.as_ref().unwrap_or(name);
            source.get(label.as_str()).cloned()
        }
    };
    value.and_then(|value| host.secret_query_input(value))
}
