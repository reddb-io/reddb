use reddb_types::types::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ColumnIndex(pub u16);

impl ColumnIndex {
    pub fn new(idx: u16) -> Self {
        Self(idx)
    }
    pub fn as_usize(self) -> usize {
        self.0 as usize
    }
}

#[derive(Debug, Clone)]
pub struct RowSlot {
    pub values: Vec<Value>,
    pub column_names: Vec<String>,
}

impl RowSlot {
    pub fn new(column_count: usize) -> Self {
        Self {
            values: vec![Value::Null; column_count],
            column_names: Vec::new(),
        }
    }

    pub fn from_columns(values: Vec<Value>, column_names: Vec<String>) -> Self {
        debug_assert_eq!(values.len(), column_names.len());
        Self {
            values,
            column_names,
        }
    }

    pub fn get(&self, idx: ColumnIndex) -> Option<&Value> {
        self.values.get(idx.as_usize())
    }

    pub fn get_by_name(&self, name: &str) -> Option<&Value> {
        let idx = self.column_names.iter().position(|c| c == name)?;
        self.values.get(idx)
    }

    pub fn set(&mut self, idx: ColumnIndex, value: Value) {
        if let Some(slot) = self.values.get_mut(idx.as_usize()) {
            *slot = value;
        }
    }

    pub fn len(&self) -> usize {
        self.values.len()
    }

    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }
}

pub fn resolve_columns(
    schema_columns: &[String],
    requested: &[String],
) -> Option<Vec<ColumnIndex>> {
    requested
        .iter()
        .map(|name| {
            schema_columns
                .iter()
                .position(|c| c == name)
                .map(|i| ColumnIndex(i as u16))
        })
        .collect()
}
