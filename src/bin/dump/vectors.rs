use std::collections::{BTreeMap, HashMap};

use reddb::RedDBRuntime;
use reddb_types::Value;

type Column = (String, String, usize);

#[derive(Default)]
pub(crate) struct OddVectors {
    declared: HashMap<String, Vec<(String, usize)>>,
    rows: BTreeMap<Column, usize>,
}

impl OddVectors {
    pub(crate) fn find(
        &mut self,
        rt: &RedDBRuntime,
        table: &str,
        names: &[String],
        values: &[Value],
    ) -> Vec<Column> {
        if !self.declared.contains_key(table) {
            self.declared
                .insert(table.to_string(), rt.vector_lengths(table));
        }
        self.declared[table]
            .iter()
            .filter(|(column, length)| {
                names.iter().zip(values).any(|(name, value)| {
                    name == column
                        && matches!(value, Value::Vector(vector) if vector.len() != *length)
                })
            })
            .map(|(column, length)| (table.to_string(), column.clone(), *length))
            .collect()
    }

    pub(crate) fn restored(&mut self, columns: Vec<Column>) {
        for column in columns {
            *self.rows.entry(column).or_default() += 1;
        }
    }

    pub(crate) fn warnings(&self) -> impl Iterator<Item = String> + '_ {
        self.rows.iter().map(|((table, column, length), rows)| {
            format!(
                "{rows} row(s) of '{table}' have a vector in '{column}' that doesn't have the \
                 length of VECTOR({length}). They were restored as they were"
            )
        })
    }
}
