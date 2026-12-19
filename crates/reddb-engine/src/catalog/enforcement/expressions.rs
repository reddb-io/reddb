//! Final-record expressions, before uniqueness, indexes and publication.
use super::*;
use crate::catalog::schema::generated_order;
use reddb_rql::ast::FieldRef;
use reddb_rql::schema_expression::SchemaExpression;
use std::collections::BTreeMap;

fn expression_error(column: &str, error: impl std::fmt::Display) -> ContractError {
    ContractError::Query(format!("column '{column}' expression: {error}"))
}

pub(super) fn apply_contract_expressions(
    contract: &CollectionContract,
    columns: &[ResolvedColumnRule],
    fields: &mut Vec<(String, Value)>,
) -> ContractResult<()> {
    if !has_contract_expressions(contract) {
        return Ok(());
    }
    let mut values: BTreeMap<String, Value> = columns
        .iter()
        .map(|column| (column.name.clone(), Value::Null))
        .collect();
    values.extend(fields.iter().cloned());
    let evaluate = |expression: &SchemaExpression, values: &BTreeMap<String, Value>| {
        crate::query::evaluator::evaluate(
            expression.expression(),
            &|field: &FieldRef| match field {
                FieldRef::TableColumn { table, column } if table.is_empty() => {
                    values.get(column).cloned()
                }
                _ => None,
            },
        )
    };
    for column in generated_order(contract)? {
        let expression = column
            .generated
            .as_ref()
            .expect("ordered generated field has expression");
        let value =
            evaluate(expression, &values).map_err(|error| expression_error(&column.name, error))?;
        let rule = columns
            .iter()
            .find(|rule| rule.name == column.name)
            .ok_or_else(|| expression_error(&column.name, "missing column type"))?;
        let value = normalize_contract_value(&contract.name, rule, value)?;
        values.insert(column.name.clone(), value.clone());
        // VIRTUAL generated columns occupy zero bytes in row storage / WAL;
        // they stay in `values` only so CHECK constraints and downstream STORED
        // columns can reference them at write time.
        if !expression.is_virtual() {
            fields.push((column.name.clone(), value));
        }
    }
    for column in &contract.declared_columns {
        let Some(expression) = &column.check else {
            continue;
        };
        match evaluate(expression, &values)
            .map_err(|error| expression_error(&column.name, error))?
        {
            Value::Boolean(true) | Value::Null => {}
            Value::Boolean(false) => {
                return Err(expression_error(&column.name, "CHECK constraint violated"))
            }
            _ => return Err(expression_error(&column.name, "CHECK must produce BOOLEAN")),
        }
    }
    Ok(())
}

/// Evaluate all `VIRTUAL` generated columns on a contract against a row's
/// stored fields (in topological dependency order). Used by `RETURNING` and
/// record-level readers that do not go through SQL `TableQuery` AST expansion.
pub fn evaluate_virtual_generated_columns(
    contract: &CollectionContract,
    base_fields: &[(String, Value)],
) -> ContractResult<Vec<(String, Value)>> {
    let has_virtual = contract.declared_columns.iter().any(|column| {
        column
            .generated
            .as_ref()
            .is_some_and(|expression| expression.is_virtual())
    });
    if !has_virtual {
        return Ok(Vec::new());
    }
    let columns = resolved_contract_columns(contract)?;
    let mut values: BTreeMap<String, Value> = columns
        .iter()
        .map(|column| (column.name.clone(), Value::Null))
        .collect();
    values.extend(base_fields.iter().cloned());
    let mut virtual_fields = Vec::new();
    for column in generated_order(contract)? {
        let expression = column
            .generated
            .as_ref()
            .expect("ordered generated field has expression");
        if !expression.is_virtual() {
            continue;
        }
        let value =
            crate::query::evaluator::evaluate(expression.expression(), &|field: &FieldRef| {
                match field {
                    FieldRef::TableColumn { table, column } if table.is_empty() => {
                        values.get(column).cloned()
                    }
                    _ => None,
                }
            })
            .map_err(|error| expression_error(&column.name, error))?;
        let rule = columns
            .iter()
            .find(|rule| rule.name == column.name)
            .ok_or_else(|| expression_error(&column.name, "missing column type"))?;
        let value = normalize_contract_value(&contract.name, rule, value)?;
        values.insert(column.name.clone(), value.clone());
        virtual_fields.push((column.name.clone(), value));
    }
    Ok(virtual_fields)
}
