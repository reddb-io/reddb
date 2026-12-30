use reddb_types::Value;

#[derive(Debug, Clone)]
pub struct ScanRow {
    pub group_key: Value,
    pub agg_inputs: Vec<Value>,
}

#[derive(Debug, Clone)]
pub struct AggregateRow {
    pub group_key: Value,
    pub aggregate_values: Vec<Value>,
}

pub trait ScanIterator {
    fn next_row(&mut self) -> Option<ScanRow>;
}

#[derive(Debug, Clone)]
pub struct AggregateRowStream {
    rows: Vec<AggregateRow>,
}

impl AggregateRowStream {
    pub(super) fn from_rows(rows: Vec<AggregateRow>) -> Self {
        Self { rows }
    }

    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    pub fn into_vec(self) -> Vec<AggregateRow> {
        self.rows
    }

    pub fn iter(&self) -> std::slice::Iter<'_, AggregateRow> {
        self.rows.iter()
    }
}

impl IntoIterator for AggregateRowStream {
    type Item = AggregateRow;
    type IntoIter = std::vec::IntoIter<AggregateRow>;

    fn into_iter(self) -> Self::IntoIter {
        self.rows.into_iter()
    }
}
