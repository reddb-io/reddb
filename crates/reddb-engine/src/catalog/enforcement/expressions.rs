//! Final-record expressions, before uniqueness, indexes and publication.
use super::*;
use crate::catalog::schema::generated_order;
use crate::query::evaluator::{EvalError, Row};
use reddb_rql::ast::FieldRef;
use reddb_rql::schema_expression::SchemaExpression;
use std::collections::BTreeMap;

fn expression_error(column: &str, error: impl std::fmt::Display) -> ContractError {
    ContractError::Query(format!("column '{column}' expression: {error}"))
}

/// The error of an expression names the column and what failed, not a value.
fn evaluation_error(column: &str, error: EvalError) -> ContractError {
    expression_error(column, error.without_value())
}

/// `value` was computed from stored ones. See [`evaluation_error`].
fn normalize_computed(
    collection: &str,
    column: &ResolvedColumnRule,
    value: Value,
) -> ContractResult<Value> {
    let is_null = matches!(value, Value::Null);
    normalize_contract_value(collection, column, value).map_err(|error| {
        if is_null {
            return error;
        }
        ContractError::Query(format!(
            "column '{}' in collection '{collection}' requires type '{}' but its expression gives \
             a value that cannot be coerced",
            column.name, column.data_type_name
        ))
    })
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
            evaluate(expression, &values).map_err(|error| evaluation_error(&column.name, error))?;
        let rule = columns
            .iter()
            .find(|rule| rule.name == column.name)
            .ok_or_else(|| expression_error(&column.name, "missing column type"))?;
        let value = normalize_computed(&contract.name, rule, value)?;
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
            .map_err(|error| evaluation_error(&column.name, error))?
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

/// The `VIRTUAL` generated columns of a contract. Prepare them once to read
/// many rows. As in `SELECT`, only an expression that is asked for runs, so a
/// row that another one cannot compute stays readable.
pub struct VirtualColumns<'a> {
    contract: &'a CollectionContract,
    rules: Vec<ResolvedColumnRule>,
    columns: Vec<(&'a str, &'a SchemaExpression)>,
}

type StoredValue<'r> = dyn Fn(&str) -> Option<Value> + 'r;

impl<'a> VirtualColumns<'a> {
    /// `None` if the contract has none.
    pub fn of(contract: &'a CollectionContract) -> ContractResult<Option<Self>> {
        let columns: Vec<_> = contract
            .declared_columns
            .iter()
            .filter_map(|column| Some((column.name.as_str(), column.generated.as_ref()?)))
            .filter(|(_, expression)| expression.is_virtual())
            .collect();
        if columns.is_empty() {
            return Ok(None);
        }
        Ok(Some(Self {
            contract,
            rules: resolved_contract_columns(contract)?,
            columns,
        }))
    }

    pub fn names(&self) -> impl Iterator<Item = &'a str> + '_ {
        self.columns.iter().map(|(name, _)| *name)
    }

    /// The value of the column `name` in the row whose fields `stored` finds.
    pub fn value(&self, name: &str, stored: &StoredValue<'_>) -> ContractResult<Value> {
        let row = VirtualRow {
            columns: self,
            stored,
        };
        let field = FieldRef::column("", name);
        let value = row
            .try_get(&field)
            .map_err(|error| evaluation_error(name, error))?
            .ok_or_else(|| expression_error(name, "missing column"))?;
        let rule = self
            .rule(name)
            .ok_or_else(|| expression_error(name, "missing column type"))?;
        normalize_computed(&self.contract.name, rule, value)
    }

    fn rule(&self, name: &str) -> Option<&ResolvedColumnRule> {
        self.rules.iter().find(|rule| rule.name == name)
    }
}

/// A row that computes the virtual columns that an expression names.
struct VirtualRow<'r, 'a> {
    columns: &'r VirtualColumns<'a>,
    stored: &'r StoredValue<'r>,
}

impl Row for VirtualRow<'_, '_> {
    fn get(&self, field: &FieldRef) -> Option<Value> {
        self.try_get(field).ok().flatten()
    }

    fn try_get(&self, field: &FieldRef) -> Result<Option<Value>, EvalError> {
        let FieldRef::TableColumn { table, column } = field else {
            return Ok(None);
        };
        if !table.is_empty() {
            return Ok(None);
        }
        let mut columns = self.columns.columns.iter();
        if let Some((_, expression)) = columns.find(|(name, _)| name == column) {
            return crate::query::evaluator::evaluate(expression.expression(), self).map(Some);
        }
        let declared = || self.columns.rule(column).map(|_| Value::Null);
        Ok((self.stored)(column).or_else(declared))
    }
}
