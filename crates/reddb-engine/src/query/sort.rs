use super::value_compare::total_compare_values;
use reddb_types::Value;
use std::cmp::Ordering;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Direction {
    #[default]
    Asc,
    Desc,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum NullsOrder {
    First,
    #[default]
    Last,
}

#[derive(Debug, Clone)]
pub struct SortKey {
    pub column: String,
    pub direction: Direction,
    pub nulls: NullsOrder,
}

impl SortKey {
    pub fn asc(column: impl Into<String>) -> Self {
        Self {
            column: column.into(),
            direction: Direction::Asc,
            nulls: NullsOrder::Last,
        }
    }

    pub fn desc(column: impl Into<String>) -> Self {
        Self {
            column: column.into(),
            direction: Direction::Desc,
            nulls: NullsOrder::Last,
        }
    }

    pub fn nulls_first(mut self) -> Self {
        self.nulls = NullsOrder::First;
        self
    }

    pub fn nulls_last(mut self) -> Self {
        self.nulls = NullsOrder::Last;
        self
    }

    pub fn compare(&self, a: &Value, b: &Value) -> Ordering {
        match (a, b) {
            (Value::Null, Value::Null) => Ordering::Equal,
            (Value::Null, _) => match self.nulls {
                NullsOrder::First => Ordering::Less,
                NullsOrder::Last => Ordering::Greater,
            },
            (_, Value::Null) => match self.nulls {
                NullsOrder::First => Ordering::Greater,
                NullsOrder::Last => Ordering::Less,
            },
            _ => {
                let base_order = total_compare_values(a, b);
                match self.direction {
                    Direction::Asc => base_order,
                    Direction::Desc => base_order.reverse(),
                }
            }
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct OrderBy {
    keys: Vec<SortKey>,
}

impl OrderBy {
    pub fn new() -> Self {
        Self { keys: Vec::new() }
    }

    pub fn asc(mut self, column: impl Into<String>) -> Self {
        self.keys.push(SortKey::asc(column));
        self
    }

    pub fn desc(mut self, column: impl Into<String>) -> Self {
        self.keys.push(SortKey::desc(column));
        self
    }

    pub fn then(mut self, key: SortKey) -> Self {
        self.keys.push(key);
        self
    }

    pub fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    pub fn keys(&self) -> &[SortKey] {
        &self.keys
    }

    pub fn compare<R>(&self, a: &R, b: &R, get_value: impl Fn(&R, &str) -> Value) -> Ordering {
        for key in &self.keys {
            let val_a = get_value(a, &key.column);
            let val_b = get_value(b, &key.column);
            let ord = key.compare(&val_a, &val_b);
            if ord != Ordering::Equal {
                return ord;
            }
        }
        Ordering::Equal
    }

    pub fn sort_rows<R>(&self, rows: &mut [R], get_value: impl Fn(&R, &str) -> Value) {
        if self.is_empty() {
            return;
        }
        rows.sort_by(|a, b| self.compare(a, b, &get_value));
    }

    pub fn dispatch_sort<R>(
        &self,
        rows: Vec<R>,
        prefix_keys: usize,
        limit: Option<usize>,
        get_value: impl Fn(&R, &str) -> Value,
    ) -> Vec<R> {
        if self.is_empty() {
            return rows;
        }
        match (prefix_keys, limit) {
            (0, None) => {
                let mut all = rows;
                self.sort_rows(&mut all, &get_value);
                all
            }
            (0, Some(k)) => {
                let mut all = rows;
                self.sort_rows(&mut all, &get_value);
                all.truncate(k);
                all
            }
            (_, Some(k)) => self.incremental_sort_top_k(rows, prefix_keys, k, get_value),
            (_, None) => self.incremental_sort_top_k(rows, prefix_keys, usize::MAX, get_value),
        }
    }

    pub fn incremental_sort_top_k<R>(
        &self,
        rows: Vec<R>,
        prefix_keys: usize,
        k: usize,
        get_value: impl Fn(&R, &str) -> Value,
    ) -> Vec<R> {
        if k == 0 || rows.is_empty() {
            return Vec::new();
        }
        if prefix_keys == 0 {
            let mut all = rows;
            self.sort_rows(&mut all, &get_value);
            all.truncate(k);
            return all;
        }
        if prefix_keys >= self.keys.len() {
            let mut out = rows;
            out.truncate(k);
            return out;
        }

        let suffix_keys = &self.keys[prefix_keys..];
        let prefix_slice = &self.keys[..prefix_keys];
        let mut out: Vec<R> = Vec::with_capacity(k);
        let mut group: Vec<R> = Vec::new();

        let flush =
            |group: &mut Vec<R>, out: &mut Vec<R>, get_value: &dyn Fn(&R, &str) -> Value| -> bool {
                if group.is_empty() {
                    return false;
                }
                group.sort_by(|a, b| {
                    for key in suffix_keys {
                        let ord =
                            key.compare(&get_value(a, &key.column), &get_value(b, &key.column));
                        if ord != Ordering::Equal {
                            return ord;
                        }
                    }
                    Ordering::Equal
                });
                let remaining = k - out.len();
                if group.len() <= remaining {
                    out.append(group);
                } else {
                    out.extend(group.drain(..remaining));
                    group.clear();
                }
                out.len() >= k
            };

        let prefix_eq = |a: &R, b: &R| -> bool {
            for key in prefix_slice {
                if key.compare(&get_value(a, &key.column), &get_value(b, &key.column))
                    != Ordering::Equal
                {
                    return false;
                }
            }
            true
        };

        let get_value_dyn: &dyn Fn(&R, &str) -> Value = &get_value;

        for row in rows {
            if let Some(first) = group.first() {
                if !prefix_eq(first, &row) && flush(&mut group, &mut out, get_value_dyn) {
                    return out;
                }
            }
            group.push(row);
        }
        flush(&mut group, &mut out, get_value_dyn);
        out
    }

    pub fn referenced_columns(&self) -> Vec<&str> {
        self.keys.iter().map(|k| k.column.as_str()).collect()
    }
}

#[derive(Debug, Clone, Default)]
pub struct QueryLimits {
    pub limit: Option<usize>,
    pub offset: usize,
}

impl QueryLimits {
    pub fn none() -> Self {
        Self {
            limit: None,
            offset: 0,
        }
    }

    pub fn limit(mut self, n: usize) -> Self {
        self.limit = Some(n);
        self
    }

    pub fn offset(mut self, n: usize) -> Self {
        self.offset = n;
        self
    }

    pub fn apply<T>(&self, mut items: Vec<T>) -> Vec<T> {
        if self.offset >= items.len() {
            return Vec::new();
        }

        let start = self.offset;
        let end = match self.limit {
            Some(limit) => (start + limit).min(items.len()),
            None => items.len(),
        };

        items.drain(start..end).collect()
    }

    pub fn apply_iter<T: 'static, I: Iterator<Item = T> + 'static>(
        &self,
        iter: I,
    ) -> Box<dyn Iterator<Item = T>> {
        let iter = iter.skip(self.offset);
        match self.limit {
            Some(limit) => Box::new(iter.take(limit)),
            None => Box::new(iter),
        }
    }

    pub fn range(&self, total: usize) -> std::ops::Range<usize> {
        let start = self.offset.min(total);
        let end = match self.limit {
            Some(limit) => (start + limit).min(total),
            None => total,
        };
        start..end
    }
}

pub struct TopK<T> {
    k: usize,
    items: Vec<T>,
    compare: Box<dyn Fn(&T, &T) -> Ordering>,
}

impl<T> TopK<T> {
    pub fn new<F>(k: usize, compare: F) -> Self
    where
        F: Fn(&T, &T) -> Ordering + 'static,
    {
        Self {
            k,
            items: Vec::with_capacity(k + 1),
            compare: Box::new(compare),
        }
    }

    pub fn push(&mut self, item: T) {
        self.items.push(item);
        self.items.sort_by(&self.compare);
        if self.items.len() > self.k {
            self.items.pop();
        }
    }

    pub fn items(&self) -> &[T] {
        &self.items
    }

    pub fn into_items(self) -> Vec<T> {
        self.items
    }

    pub fn len(&self) -> usize {
        self.items.len()
    }

    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sort_key_asc() {
        let key = SortKey::asc("age");

        assert_eq!(
            key.compare(&Value::Integer(25), &Value::Integer(30)),
            Ordering::Less
        );
        assert_eq!(
            key.compare(&Value::Integer(30), &Value::Integer(25)),
            Ordering::Greater
        );
        assert_eq!(
            key.compare(&Value::Integer(25), &Value::Integer(25)),
            Ordering::Equal
        );
    }

    #[test]
    fn test_sort_key_desc() {
        let key = SortKey::desc("age");

        assert_eq!(
            key.compare(&Value::Integer(25), &Value::Integer(30)),
            Ordering::Greater
        );
        assert_eq!(
            key.compare(&Value::Integer(30), &Value::Integer(25)),
            Ordering::Less
        );
    }

    #[test]
    fn test_sort_key_nulls_first() {
        let key = SortKey::asc("age").nulls_first();

        assert_eq!(
            key.compare(&Value::Null, &Value::Integer(30)),
            Ordering::Less
        );
        assert_eq!(
            key.compare(&Value::Integer(30), &Value::Null),
            Ordering::Greater
        );
    }

    #[test]
    fn test_sort_key_nulls_last() {
        let key = SortKey::asc("age").nulls_last();

        assert_eq!(
            key.compare(&Value::Null, &Value::Integer(30)),
            Ordering::Greater
        );
        assert_eq!(
            key.compare(&Value::Integer(30), &Value::Null),
            Ordering::Less
        );
    }

    #[test]
    fn test_order_by_single() {
        let order = OrderBy::new().asc("age");

        type Row = (String, i64);
        let get_value = |row: &Row, col: &str| -> Value {
            match col {
                "name" => Value::text(row.0.clone()),
                "age" => Value::Integer(row.1),
                _ => Value::Null,
            }
        };

        let mut rows = vec![
            ("Charlie".to_string(), 30),
            ("Alice".to_string(), 25),
            ("Bob".to_string(), 35),
        ];

        order.sort_rows(&mut rows, get_value);

        assert_eq!(rows[0].0, "Alice");
        assert_eq!(rows[1].0, "Charlie");
        assert_eq!(rows[2].0, "Bob");
    }

    #[test]
    fn test_order_by_multiple() {
        let order = OrderBy::new().asc("department").desc("salary");

        type Row = (String, String, i64);
        let get_value = |row: &Row, col: &str| -> Value {
            match col {
                "name" => Value::text(row.0.clone()),
                "department" => Value::text(row.1.clone()),
                "salary" => Value::Integer(row.2),
                _ => Value::Null,
            }
        };

        let mut rows = vec![
            ("Alice".to_string(), "Engineering".to_string(), 100000),
            ("Bob".to_string(), "Engineering".to_string(), 120000),
            ("Charlie".to_string(), "Sales".to_string(), 90000),
            ("Diana".to_string(), "Engineering".to_string(), 110000),
        ];

        order.sort_rows(&mut rows, get_value);

        assert_eq!(rows[0].0, "Bob");
        assert_eq!(rows[1].0, "Diana");
        assert_eq!(rows[2].0, "Alice");
        assert_eq!(rows[3].0, "Charlie");
    }

    #[test]
    fn test_query_limits_apply() {
        let items: Vec<i32> = (0..10).collect();

        let limited = QueryLimits::none().limit(3).apply(items.clone());
        assert_eq!(limited, vec![0, 1, 2]);

        let offset = QueryLimits::none().offset(3).apply(items.clone());
        assert_eq!(offset, vec![3, 4, 5, 6, 7, 8, 9]);

        let both = QueryLimits::none().offset(2).limit(3).apply(items.clone());
        assert_eq!(both, vec![2, 3, 4]);

        let empty = QueryLimits::none().offset(20).apply(items.clone());
        assert!(empty.is_empty());
    }

    #[test]
    fn test_query_limits_range() {
        let limits = QueryLimits::none().offset(5).limit(10);

        assert_eq!(limits.range(100), 5..15);
        assert_eq!(limits.range(8), 5..8);
        assert_eq!(limits.range(3), 3..3);
    }

    #[test]
    fn test_top_k() {
        let mut topk = TopK::new(3, |a: &i32, b: &i32| a.cmp(b));

        topk.push(5);
        topk.push(2);
        topk.push(8);
        topk.push(1);
        topk.push(9);

        let items = topk.into_items();
        assert_eq!(items, vec![1, 2, 5]);
    }

    #[test]
    fn test_top_k_desc() {
        let mut topk = TopK::new(3, |a: &i32, b: &i32| b.cmp(a));

        topk.push(5);
        topk.push(2);
        topk.push(8);
        topk.push(1);
        topk.push(9);

        let items = topk.into_items();
        assert_eq!(items, vec![9, 8, 5]);
    }

    #[test]
    fn test_compare_cross_type() {
        assert_eq!(
            total_compare_values(&Value::Integer(10), &Value::Float(10.0)),
            Ordering::Equal
        );
        assert_eq!(
            total_compare_values(&Value::Integer(9), &Value::Float(10.0)),
            Ordering::Less
        );
    }

    #[test]
    fn test_order_by_empty() {
        let order = OrderBy::new();
        assert!(order.is_empty());

        let mut rows = vec![3, 1, 2];
        order.sort_rows(&mut rows, |r, _| Value::Integer(*r));
        assert_eq!(rows, vec![3, 1, 2]);
    }

    #[test]
    fn test_sort_key_text() {
        let key = SortKey::asc("name");

        assert_eq!(
            key.compare(
                &Value::text("Alice".to_string()),
                &Value::text("Bob".to_string())
            ),
            Ordering::Less
        );
    }

    #[test]
    fn test_sort_key_timestamp() {
        let key = SortKey::desc("created_at");

        assert_eq!(
            key.compare(&Value::Timestamp(1000), &Value::Timestamp(500)),
            Ordering::Less
        );
    }
}
