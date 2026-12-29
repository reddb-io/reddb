use std::collections::{HashMap, HashSet};

use super::super::unified::{ExecutionError, UnifiedRecord, UnifiedResult};
use reddb_rql::ast::{
    CteDefinition, Expr, FieldRef, Filter, Projection, QueryExpr, QueryWithCte, SelectItem,
    TableSource,
};
use reddb_rql::sql_lowering::{
    attach_projection_alias, render_expr_label, select_item_to_projection,
};
use reddb_types::Value;

pub(crate) const MAX_RECURSION_DEPTH: usize = 1000;

pub(crate) const MAX_RECURSIVE_ROWS: usize = 100_000;

#[derive(Debug, Clone, Default)]
pub struct CteContext {
    tables: HashMap<String, UnifiedResult>,
    evaluating: HashSet<String>,
    stats: CteStats,
}

impl CteContext {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self, name: &str) -> Option<&UnifiedResult> {
        self.tables.get(name)
    }

    pub fn store(&mut self, name: String, result: UnifiedResult) {
        self.tables.insert(name, result);
    }

    pub fn is_evaluating(&self, name: &str) -> bool {
        self.evaluating.contains(name)
    }

    pub fn start_evaluating(&mut self, name: &str) {
        self.evaluating.insert(name.to_string());
    }

    pub fn done_evaluating(&mut self, name: &str) {
        self.evaluating.remove(name);
    }

    pub fn stats(&self) -> &CteStats {
        &self.stats
    }
}

#[derive(Debug, Clone, Default)]
pub struct CteStats {
    pub ctes_executed: usize,
    pub recursive_iterations: usize,
    pub rows_produced: usize,
    pub exec_time_us: u64,
}

pub struct CteExecutor<F>
where
    F: Fn(&QueryExpr, &CteContext) -> Result<UnifiedResult, ExecutionError>,
{
    execute_fn: F,
}

impl<F> CteExecutor<F>
where
    F: Fn(&QueryExpr, &CteContext) -> Result<UnifiedResult, ExecutionError>,
{
    pub fn new(execute_fn: F) -> Self {
        Self { execute_fn }
    }

    pub fn execute(&self, query: &QueryWithCte) -> Result<UnifiedResult, ExecutionError> {
        let start = std::time::Instant::now();
        let mut ctx = CteContext::new();

        if let Some(ref with_clause) = query.with_clause {
            for cte in &with_clause.ctes {
                self.materialize_cte(cte, &mut ctx)?;
            }
        }

        let result = (self.execute_fn)(&query.query, &ctx)?;

        ctx.stats.exec_time_us = start.elapsed().as_micros() as u64;
        Ok(result)
    }

    fn materialize_cte(
        &self,
        cte: &CteDefinition,
        ctx: &mut CteContext,
    ) -> Result<(), ExecutionError> {
        if ctx.is_evaluating(&cte.name) {
            return Err(ExecutionError::new(format!(
                "Circular CTE reference: {}",
                cte.name
            )));
        }

        if ctx.get(&cte.name).is_some() {
            return Ok(());
        }

        ctx.start_evaluating(&cte.name);

        let result = if cte.recursive {
            self.execute_recursive_cte(cte, ctx)?
        } else {
            let result = (self.execute_fn)(&cte.query, ctx)?;
            self.project_columns(&result, &cte.columns)
        };

        ctx.stats.ctes_executed += 1;
        ctx.stats.rows_produced += result.len();
        ctx.store(cte.name.clone(), result);
        ctx.done_evaluating(&cte.name);

        Ok(())
    }

    fn execute_recursive_cte(
        &self,
        cte: &CteDefinition,
        ctx: &mut CteContext,
    ) -> Result<UnifiedResult, ExecutionError> {
        let mut all_results = UnifiedResult::with_columns(cte.columns.clone());
        let mut working_table = UnifiedResult::with_columns(cte.columns.clone());
        let mut seen_rows: HashSet<u64> = HashSet::new();
        let mut iteration = 0;

        let initial = (self.execute_fn)(&cte.query, ctx)?;
        let initial = self.project_columns(&initial, &cte.columns);

        for record in &initial.records {
            let hash = self.hash_record(record);
            if seen_rows.insert(hash) {
                working_table.push(record.clone());
                all_results.push(record.clone());
            }
        }

        ctx.store(cte.name.clone(), working_table.clone());

        while !working_table.is_empty() && iteration < MAX_RECURSION_DEPTH {
            iteration += 1;
            ctx.stats.recursive_iterations += 1;

            if all_results.len() > MAX_RECURSIVE_ROWS {
                return Err(ExecutionError::new(format!(
                    "Recursive CTE '{}' exceeded maximum rows ({})",
                    cte.name, MAX_RECURSIVE_ROWS
                )));
            }

            let new_results = (self.execute_fn)(&cte.query, ctx)?;
            let new_results = self.project_columns(&new_results, &cte.columns);

            let mut new_working_table = UnifiedResult::with_columns(cte.columns.clone());
            for record in &new_results.records {
                let hash = self.hash_record(record);
                if seen_rows.insert(hash) {
                    new_working_table.push(record.clone());
                    all_results.push(record.clone());
                }
            }

            working_table = new_working_table;

            ctx.store(cte.name.clone(), all_results.clone());
        }

        if iteration >= MAX_RECURSION_DEPTH && !working_table.is_empty() {
            return Err(ExecutionError::new(format!(
                "Recursive CTE '{}' exceeded maximum recursion depth ({})",
                cte.name, MAX_RECURSION_DEPTH
            )));
        }

        Ok(all_results)
    }

    fn project_columns(&self, result: &UnifiedResult, columns: &[String]) -> UnifiedResult {
        if columns.is_empty() {
            return result.clone();
        }

        let mut projected = UnifiedResult::with_columns(columns.to_vec());

        for record in &result.records {
            let mut new_record = UnifiedRecord::new();

            for (i, col) in columns.iter().enumerate() {
                let value = result
                    .columns
                    .get(i)
                    .and_then(|orig_col| record.get(orig_col))
                    .cloned()
                    .or_else(|| record.get(col).cloned())
                    .unwrap_or(Value::Null);

                new_record.set(col, value);
            }

            projected.push(new_record);
        }

        projected
    }

    fn hash_record(&self, record: &UnifiedRecord) -> u64 {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        let mut hasher = DefaultHasher::new();

        let mut keys = record.column_names();
        keys.sort();

        for key in &keys {
            (**key).hash(&mut hasher);
            if let Some(value) = record.get(key) {
                Self::hash_value(value, &mut hasher);
            }
        }

        hasher.finish()
    }

    fn hash_value(value: &Value, hasher: &mut impl std::hash::Hasher) {
        use std::hash::Hash;

        match value {
            Value::Null => 0u8.hash(hasher),
            Value::Cron(value) => {
                reddb_types::DataType::Cron.to_byte().hash(hasher);
                value.hash(hasher);
            }
            Value::Temperature(temperature) => {
                56u8.hash(hasher);
                temperature.hash(hasher);
            }
            Value::Boolean(b) => {
                1u8.hash(hasher);
                b.hash(hasher);
            }
            Value::Integer(i) => {
                2u8.hash(hasher);
                i.hash(hasher);
            }
            Value::UnsignedInteger(u) => {
                3u8.hash(hasher);
                u.hash(hasher);
            }
            Value::Float(f) => {
                4u8.hash(hasher);
                f.to_bits().hash(hasher);
            }
            Value::Text(s) => {
                5u8.hash(hasher);
                s.hash(hasher);
            }
            Value::Blob(b) => {
                6u8.hash(hasher);
                b.hash(hasher);
            }
            Value::Timestamp(t) => {
                7u8.hash(hasher);
                t.hash(hasher);
            }
            Value::Duration(d) => {
                8u8.hash(hasher);
                d.hash(hasher);
            }
            Value::IpAddr(addr) => {
                9u8.hash(hasher);
                match addr {
                    std::net::IpAddr::V4(v4) => v4.octets().hash(hasher),
                    std::net::IpAddr::V6(v6) => v6.octets().hash(hasher),
                }
            }
            Value::MacAddr(mac) => {
                10u8.hash(hasher);
                mac.hash(hasher);
            }
            Value::Vector(v) => {
                11u8.hash(hasher);
                v.len().hash(hasher);
                for f in v {
                    f.to_bits().hash(hasher);
                }
            }
            Value::Json(j) => {
                12u8.hash(hasher);
                j.hash(hasher);
            }
            Value::Uuid(u) => {
                13u8.hash(hasher);
                u.hash(hasher);
            }
            Value::NodeRef(n) => {
                14u8.hash(hasher);
                n.hash(hasher);
            }
            Value::EdgeRef(e) => {
                15u8.hash(hasher);
                e.hash(hasher);
            }
            Value::VectorRef(coll, id) => {
                16u8.hash(hasher);
                coll.hash(hasher);
                id.hash(hasher);
            }
            Value::RowRef(table, id) => {
                17u8.hash(hasher);
                table.hash(hasher);
                id.hash(hasher);
            }
            Value::Color(rgb) => {
                18u8.hash(hasher);
                rgb.hash(hasher);
            }
            Value::Email(s) => {
                19u8.hash(hasher);
                s.hash(hasher);
            }
            Value::Url(s) => {
                20u8.hash(hasher);
                s.hash(hasher);
            }
            Value::Phone(n) => {
                21u8.hash(hasher);
                n.hash(hasher);
            }
            Value::Semver(v) => {
                22u8.hash(hasher);
                v.hash(hasher);
            }
            Value::Cidr(ip, prefix) => {
                23u8.hash(hasher);
                ip.hash(hasher);
                prefix.hash(hasher);
            }
            Value::Date(d) => {
                24u8.hash(hasher);
                d.hash(hasher);
            }
            Value::Time(t) => {
                25u8.hash(hasher);
                t.hash(hasher);
            }
            Value::Decimal(v) => {
                26u8.hash(hasher);
                v.hash(hasher);
            }
            Value::DecimalText(v) => {
                52u8.hash(hasher);
                v.hash(hasher);
            }
            Value::EnumValue(i) => {
                27u8.hash(hasher);
                i.hash(hasher);
            }
            Value::Array(elems) => {
                28u8.hash(hasher);
                elems.len().hash(hasher);
                for elem in elems {
                    Self::hash_value(elem, hasher);
                }
            }
            Value::TimestampMs(v) => {
                29u8.hash(hasher);
                v.hash(hasher);
            }
            Value::Ipv4(v) => {
                30u8.hash(hasher);
                v.hash(hasher);
            }
            Value::Ipv6(bytes) => {
                31u8.hash(hasher);
                bytes.hash(hasher);
            }
            Value::Subnet(ip, mask) => {
                32u8.hash(hasher);
                ip.hash(hasher);
                mask.hash(hasher);
            }
            Value::Port(v) => {
                33u8.hash(hasher);
                v.hash(hasher);
            }
            Value::Latitude(v) => {
                34u8.hash(hasher);
                v.hash(hasher);
            }
            Value::Longitude(v) => {
                35u8.hash(hasher);
                v.hash(hasher);
            }
            Value::GeoPoint(lat, lon) => {
                36u8.hash(hasher);
                lat.hash(hasher);
                lon.hash(hasher);
            }
            Value::Country2(c) => {
                37u8.hash(hasher);
                c.hash(hasher);
            }
            Value::Country3(c) => {
                38u8.hash(hasher);
                c.hash(hasher);
            }
            Value::Lang2(c) => {
                39u8.hash(hasher);
                c.hash(hasher);
            }
            Value::Lang5(c) => {
                40u8.hash(hasher);
                c.hash(hasher);
            }
            Value::Currency(c) => {
                41u8.hash(hasher);
                c.hash(hasher);
            }
            Value::AssetCode(code) => {
                50u8.hash(hasher);
                code.hash(hasher);
            }
            Value::Money(money) => {
                51u8.hash(hasher);
                money.asset_code.hash(hasher);
                money.minor_units.hash(hasher);
                money.scale.hash(hasher);
            }
            Value::ColorAlpha(rgba) => {
                42u8.hash(hasher);
                rgba.hash(hasher);
            }
            Value::BigInt(v) => {
                43u8.hash(hasher);
                v.hash(hasher);
            }
            Value::KeyRef(pair) => {
                44u8.hash(hasher);
                pair.0.hash(hasher);
                pair.1.hash(hasher);
            }
            Value::DocRef(col, id) => {
                45u8.hash(hasher);
                col.hash(hasher);
                id.hash(hasher);
            }
            Value::TableRef(name) => {
                46u8.hash(hasher);
                name.hash(hasher);
            }
            Value::PageRef(page_id) => {
                47u8.hash(hasher);
                page_id.hash(hasher);
            }
            Value::Secret(bytes) => {
                48u8.hash(hasher);
                bytes.hash(hasher);
            }
            Value::Password(hash) => {
                49u8.hash(hasher);
                hash.hash(hasher);
            }
        }
    }
}

pub fn split_union_parts(query: &QueryExpr) -> Option<(QueryExpr, QueryExpr)> {
    let _ = query;
    None
}

pub fn inline_ctes(query: QueryWithCte) -> Result<QueryExpr, ExecutionError> {
    crate::storage::query::nesting::check_with_parts(&query).map_err(ExecutionError::new)?;
    let Some(with_clause) = query.with_clause else {
        return Ok(query.query);
    };
    let mut resolved: HashMap<String, QueryExpr> = HashMap::new();
    for cte in &with_clause.ctes {
        let mut body = (*cte.query).clone();
        if !matches!(body, QueryExpr::Table(_) | QueryExpr::Join(_)) {
            return Err(ExecutionError::new("CTE body must be a SELECT"));
        }
        rewrite(&mut body, &resolved);
        if let Some(term) = &cte.recursive_term {
            let mut term = (**term).clone();
            let mut preceding = resolved.clone();
            preceding.remove(&cte.name);
            rewrite(&mut term, &preceding);
            let mut table = reddb_rql::ast::TableQuery::new("__subq_recursive");
            table.source = Some(TableSource::Recursive {
                name: cte.name.clone(),
                columns: cte.columns.clone(),
                anchor: Box::new(body),
                term: Box::new(term),
            });
            body = QueryExpr::Table(table);
        } else if !cte.columns.is_empty() && values_or_recursive_source(&body).is_none() {
            body = renamed_columns(&cte.name, body, &cte.columns)?;
        }
        resolved.insert(cte.name.clone(), body);
    }

    let mut outer = query.query;
    rewrite(&mut outer, &resolved);
    Ok(outer)
}

fn values_or_recursive_source(body: &QueryExpr) -> Option<&TableSource> {
    match body {
        QueryExpr::Table(table) => table.source.as_ref().filter(|source| {
            matches!(
                source,
                TableSource::Values { .. } | TableSource::Recursive { .. }
            )
        }),
        _ => None,
    }
}

const RENAMED: &str = "__subq_columns";

fn renamed_columns(
    name: &str,
    mut body: QueryExpr,
    columns: &[String],
) -> Result<QueryExpr, ExecutionError> {
    let given = name_outputs(&mut body).ok_or_else(|| {
        ExecutionError::new(format!(
            "WITH {name} (…) needs a SELECT that names its columns instead of *"
        ))
    })?;
    if columns.len() > given.len() {
        return Err(ExecutionError::new(format!(
            "WITH {name} names {} columns, but its SELECT has {}",
            columns.len(),
            given.len()
        )));
    }
    let mut table = reddb_rql::ast::TableQuery::new(RENAMED);
    table.select_items = given
        .into_iter()
        .enumerate()
        .map(|(index, (output, label))| SelectItem::Expr {
            expr: Expr::col(FieldRef::TableColumn {
                table: String::new(),
                column: output,
            }),
            alias: Some(columns.get(index).cloned().unwrap_or(label)),
        })
        .collect();
    table.columns = table
        .select_items
        .iter()
        .filter_map(select_item_to_projection)
        .collect();
    table.source = Some(TableSource::Subquery(Box::new(body)));
    Ok(QueryExpr::Table(table))
}

fn name_outputs(query: &mut QueryExpr) -> Option<Vec<(String, String)>> {
    let (items, projections) = match query {
        QueryExpr::Table(table) => match &mut table.source {
            Some(TableSource::SetOperation { left, .. }) if table.select_items.is_empty() => {
                return name_outputs(left);
            }
            _ => (&mut table.select_items, &mut table.columns),
        },
        QueryExpr::Join(join) => (&mut join.return_items, &mut join.return_),
        _ => return None,
    };
    if items.is_empty() {
        return None;
    }
    let same_length = items.len() == projections.len();
    let mut names = Vec::with_capacity(items.len());
    for (index, item) in items.iter_mut().enumerate() {
        let SelectItem::Expr { expr, alias } = item else {
            return None;
        };
        let label = render_expr_label(expr);
        let output = match (&*alias, &*expr) {
            (Some(alias), _) => alias.clone(),
            (
                None,
                Expr::Column {
                    field: FieldRef::TableColumn { table, column },
                    ..
                },
            ) if table.is_empty() => column.clone(),
            _ => {
                let output = format!("__cte_column_{index}");
                *alias = Some(output.clone());
                if same_length {
                    let projection = std::mem::replace(&mut projections[index], Projection::All);
                    projections[index] = attach_projection_alias(projection, alias.clone());
                }
                output
            }
        };
        let label = if output.starts_with("__cte_column_") {
            label
        } else {
            output.clone()
        };
        names.push((output, label));
    }
    Some(names)
}

pub(crate) fn rewrite(expr: &mut QueryExpr, ctes: &HashMap<String, QueryExpr>) {
    match expr {
        QueryExpr::Table(tq) => {
            let lookup_name = match &tq.source {
                Some(
                    TableSource::Subquery(_)
                    | TableSource::SetOperation { .. }
                    | TableSource::Values { .. }
                    | TableSource::Unnest { .. }
                    | TableSource::Recursive { .. },
                ) => None,
                Some(TableSource::Name(n)) => Some(n.clone()),
                Some(TableSource::Function { .. } | TableSource::InlineGraphFunction { .. }) => {
                    None
                }
                None => Some(tq.table.clone()),
            };

            if let Some(name) = lookup_name {
                if let Some(body) = ctes.get(&name) {
                    let source = match body {
                        QueryExpr::Table(renamed) if renamed.table == RENAMED => {
                            Some(TableSource::Subquery(Box::new(body.clone())))
                        }
                        _ => values_or_recursive_source(body).cloned(),
                    };
                    if let Some(source) = source {
                        tq.alias.get_or_insert_with(|| name.clone());
                        tq.table = format!("__subq_{name}");
                        tq.source = Some(source);
                        rewrite_table_query_parts(tq, ctes);
                        return;
                    }
                    let outer_has_constraints = tq.filter.is_some()
                        || tq.where_expr.is_some()
                        || tq.limit.is_some()
                        || tq.offset.is_some()
                        || !tq.columns.is_empty()
                        || !tq.select_items.is_empty()
                        || !tq.group_by.is_empty()
                        || !tq.order_by.is_empty();

                    if outer_has_constraints {
                        tq.source = Some(TableSource::Subquery(Box::new(body.clone())));
                        tq.table = format!("__subq_{name}");
                        tq.alias.get_or_insert(name);
                    } else {
                        *expr = body.clone();
                    }
                    return;
                }
            }

            match tq.source.as_mut() {
                Some(TableSource::Subquery(body)) => rewrite(body, ctes),
                Some(TableSource::SetOperation { left, right, .. }) => {
                    rewrite(left, ctes);
                    rewrite(right, ctes);
                }
                Some(TableSource::InlineGraphFunction { nodes, edges, .. }) => {
                    rewrite(nodes, ctes);
                    rewrite(edges, ctes);
                }
                _ => {}
            }
            rewrite_table_query_parts(tq, ctes);
        }
        QueryExpr::Insert(iq) => {
            if let Some(source) = &mut iq.source {
                rewrite(source, ctes);
            }
        }
        QueryExpr::Join(jq) => {
            rewrite(&mut jq.left, ctes);
            rewrite(&mut jq.right, ctes);
            if let Some(filter) = jq.filter.as_mut() {
                rewrite_filter(filter, ctes);
            }
            for item in &mut jq.order_by {
                if let Some(expr) = item.expr.as_mut() {
                    rewrite_expr(expr, ctes);
                }
            }
            for item in &mut jq.return_items {
                rewrite_select_item(item, ctes);
            }
            for projection in &mut jq.return_ {
                rewrite_projection(projection, ctes);
            }
        }
        QueryExpr::Graph(gq) => {
            if let Some(filter) = gq.filter.as_mut() {
                rewrite_filter(filter, ctes);
            }
            for projection in &mut gq.return_ {
                rewrite_projection(projection, ctes);
            }
        }
        _ => {}
    }
}

fn rewrite_table_query_parts(
    tq: &mut reddb_rql::ast::TableQuery,
    ctes: &HashMap<String, QueryExpr>,
) {
    for item in &mut tq.select_items {
        rewrite_select_item(item, ctes);
    }
    for projection in &mut tq.columns {
        rewrite_projection(projection, ctes);
    }
    if let Some(expr) = tq.where_expr.as_mut() {
        rewrite_expr(expr, ctes);
    }
    if let Some(filter) = tq.filter.as_mut() {
        rewrite_filter(filter, ctes);
    }
    for expr in &mut tq.group_by_exprs {
        rewrite_expr(expr, ctes);
    }
    if let Some(expr) = tq.having_expr.as_mut() {
        rewrite_expr(expr, ctes);
    }
    if let Some(filter) = tq.having.as_mut() {
        rewrite_filter(filter, ctes);
    }
    for item in &mut tq.order_by {
        if let Some(expr) = item.expr.as_mut() {
            rewrite_expr(expr, ctes);
        }
    }
}

fn rewrite_select_item(item: &mut SelectItem, ctes: &HashMap<String, QueryExpr>) {
    if let SelectItem::Expr { expr, .. } = item {
        rewrite_expr(expr, ctes);
    }
}

fn rewrite_projection(projection: &mut Projection, ctes: &HashMap<String, QueryExpr>) {
    match projection {
        Projection::Function(_, args) => {
            for arg in args {
                rewrite_projection(arg, ctes);
            }
        }
        Projection::Expression(filter, _) => rewrite_filter(filter, ctes),
        Projection::Window { args, window, .. } => {
            for arg in args {
                rewrite_projection(arg, ctes);
            }
            for expr in &mut window.partition_by {
                rewrite_expr(expr, ctes);
            }
            for item in &mut window.order_by {
                rewrite_expr(&mut item.expr, ctes);
            }
        }
        Projection::All
        | Projection::Column(_)
        | Projection::Alias(_, _)
        | Projection::Field(_, _) => {}
    }
}

fn rewrite_filter(filter: &mut Filter, ctes: &HashMap<String, QueryExpr>) {
    match filter {
        Filter::CompareExpr { lhs, rhs, .. } => {
            rewrite_expr(lhs, ctes);
            rewrite_expr(rhs, ctes);
        }
        Filter::And(left, right) | Filter::Or(left, right) => {
            rewrite_filter(left, ctes);
            rewrite_filter(right, ctes);
        }
        Filter::Not(inner) => rewrite_filter(inner, ctes),
        Filter::Compare { .. }
        | Filter::CompareFields { .. }
        | Filter::IsNull(_)
        | Filter::IsNotNull(_)
        | Filter::In { .. }
        | Filter::Between { .. }
        | Filter::Like { .. }
        | Filter::StartsWith { .. }
        | Filter::EndsWith { .. }
        | Filter::Contains { .. } => {}
    }
}

fn rewrite_expr(expr: &mut Expr, ctes: &HashMap<String, QueryExpr>) {
    match expr {
        Expr::BinaryOp { lhs, rhs, .. } => {
            rewrite_expr(lhs, ctes);
            rewrite_expr(rhs, ctes);
        }
        Expr::UnaryOp { operand, .. } => rewrite_expr(operand, ctes),
        Expr::Cast { inner, .. } => rewrite_expr(inner, ctes),
        Expr::FunctionCall { args, .. } => {
            for arg in args {
                rewrite_expr(arg, ctes);
            }
        }
        Expr::Case {
            branches, else_, ..
        } => {
            for (condition, value) in branches {
                rewrite_expr(condition, ctes);
                rewrite_expr(value, ctes);
            }
            if let Some(value) = else_ {
                rewrite_expr(value, ctes);
            }
        }
        Expr::IsNull { operand, .. } => rewrite_expr(operand, ctes),
        Expr::InList { target, values, .. } => {
            rewrite_expr(target, ctes);
            for value in values {
                rewrite_expr(value, ctes);
            }
        }
        Expr::Between {
            target, low, high, ..
        } => {
            rewrite_expr(target, ctes);
            rewrite_expr(low, ctes);
            rewrite_expr(high, ctes);
        }
        Expr::Subquery { query, .. } => rewrite(&mut query.query, ctes),
        Expr::WindowFunctionCall { args, window, .. } => {
            for arg in args {
                rewrite_expr(arg, ctes);
            }
            for expr in &mut window.partition_by {
                rewrite_expr(expr, ctes);
            }
            for item in &mut window.order_by {
                rewrite_expr(&mut item.expr, ctes);
            }
        }
        Expr::Literal { .. } | Expr::Column { .. } | Expr::Parameter { .. } => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reddb_rql::ast::CteQueryBuilder;
    use reddb_rql::ast::WithClause;

    fn mock_execute(
        _query: &QueryExpr,
        _ctx: &CteContext,
    ) -> Result<UnifiedResult, ExecutionError> {
        Ok(UnifiedResult::empty())
    }

    #[test]
    fn test_cte_context() {
        let mut ctx = CteContext::new();

        assert!(ctx.get("test").is_none());
        assert!(!ctx.is_evaluating("test"));

        let result = UnifiedResult::with_columns(vec!["col1".to_string()]);
        ctx.store("test".to_string(), result);
        assert!(ctx.get("test").is_some());

        ctx.start_evaluating("other");
        assert!(ctx.is_evaluating("other"));
        ctx.done_evaluating("other");
        assert!(!ctx.is_evaluating("other"));
    }

    #[test]
    fn test_simple_cte_execution() {
        let executor = CteExecutor::new(|_query, _ctx| {
            let mut result = UnifiedResult::with_columns(vec!["id".to_string()]);
            let mut record = UnifiedRecord::new();
            record.set("id", Value::Integer(1));
            result.push(record);
            Ok(result)
        });

        let cte = CteDefinition {
            name: "test_cte".to_string(),
            columns: vec!["id".to_string()],
            query: Box::new(QueryExpr::table("dummy").build()),
            recursive: false,
            recursive_term: None,
        };

        let with_clause = WithClause::new().add(cte);
        let query = QueryWithCte::with_ctes(with_clause, QueryExpr::table("test_cte").build());

        let result = executor.execute(&query);
        assert!(result.is_ok());
    }

    #[test]
    fn test_cte_builder() {
        let query = CteQueryBuilder::new()
            .cte_with_columns(
                "nums",
                vec!["n".to_string()],
                QueryExpr::table("numbers").build(),
            )
            .build(QueryExpr::table("nums").build());

        assert!(query.with_clause.is_some());
        let with_clause = query.with_clause.unwrap();
        assert_eq!(with_clause.ctes.len(), 1);
        assert_eq!(with_clause.ctes[0].name, "nums");
    }

    #[test]
    fn test_recursive_cte_builder() {
        let query = CteQueryBuilder::new()
            .recursive_cte("paths", QueryExpr::table("connections").build())
            .build(QueryExpr::table("paths").build());

        assert!(query.with_clause.is_some());
        let with_clause = query.with_clause.unwrap();
        assert!(with_clause.has_recursive);
        assert!(with_clause.ctes[0].recursive);
    }

    #[test]
    fn test_circular_reference_detection() {
        let mut ctx = CteContext::new();
        ctx.start_evaluating("cte_a");

        assert!(ctx.is_evaluating("cte_a"));
    }

    #[test]
    fn test_cte_stats() {
        let ctx = CteContext::new();
        let stats = ctx.stats();

        assert_eq!(stats.ctes_executed, 0);
        assert_eq!(stats.recursive_iterations, 0);
        assert_eq!(stats.rows_produced, 0);
    }

    #[test]
    fn test_hash_record() {
        let executor = CteExecutor::new(mock_execute);

        let mut record1 = UnifiedRecord::new();
        record1.set("id", Value::Integer(1));
        record1.set("name", Value::text("test".to_string()));

        let mut record2 = UnifiedRecord::new();
        record2.set("id", Value::Integer(1));
        record2.set("name", Value::text("test".to_string()));

        let mut record3 = UnifiedRecord::new();
        record3.set("id", Value::Integer(2));
        record3.set("name", Value::text("test".to_string()));

        assert_eq!(
            executor.hash_record(&record1),
            executor.hash_record(&record2)
        );

        assert_ne!(
            executor.hash_record(&record1),
            executor.hash_record(&record3)
        );
    }

    #[test]
    fn test_hash_various_value_types() {
        let executor = CteExecutor::new(mock_execute);

        let mut record = UnifiedRecord::new();
        record.set("null_val", Value::Null);
        record.set("bool_val", Value::Boolean(true));
        record.set("int_val", Value::Integer(42));
        record.set("float_val", Value::Float(2.5));
        record.set("text_val", Value::text("hello".to_string()));
        record.set("blob_val", Value::Blob(vec![1, 2, 3]));
        record.set("timestamp_val", Value::Timestamp(1234567890));
        record.set("duration_val", Value::Duration(5000));

        let hash = executor.hash_record(&record);
        assert!(hash > 0);
    }

    #[test]
    fn test_project_columns() {
        let executor = CteExecutor::new(mock_execute);

        let mut original =
            UnifiedResult::with_columns(vec!["a".to_string(), "b".to_string(), "c".to_string()]);

        let mut record = UnifiedRecord::new();
        record.set("a", Value::Integer(1));
        record.set("b", Value::Integer(2));
        record.set("c", Value::Integer(3));
        original.push(record);

        let projected = executor.project_columns(&original, &["x".to_string(), "y".to_string()]);

        assert_eq!(projected.columns, vec!["x", "y"]);
        assert_eq!(projected.len(), 1);
    }

    #[test]
    fn test_empty_columns_projection() {
        let executor = CteExecutor::new(mock_execute);

        let original = UnifiedResult::with_columns(vec!["a".to_string()]);

        let projected = executor.project_columns(&original, &[]);
        assert_eq!(projected.columns, original.columns);
    }

    #[test]
    fn test_cte_with_multiple_definitions() {
        let executor = CteExecutor::new(|query, ctx| match query {
            QueryExpr::Table(t) if t.table == "base" => {
                let mut result = UnifiedResult::with_columns(vec!["id".to_string()]);
                let mut record = UnifiedRecord::new();
                record.set("id", Value::Integer(1));
                result.push(record);
                Ok(result)
            }
            QueryExpr::Table(t) if t.table == "cte1" => {
                if ctx.get("cte1").is_some() {
                    Ok(ctx.get("cte1").unwrap().clone())
                } else {
                    Ok(UnifiedResult::empty())
                }
            }
            _ => Ok(UnifiedResult::empty()),
        });

        let cte1 = CteDefinition {
            name: "cte1".to_string(),
            columns: vec!["id".to_string()],
            query: Box::new(QueryExpr::table("base").build()),
            recursive: false,
            recursive_term: None,
        };

        let cte2 = CteDefinition {
            name: "cte2".to_string(),
            columns: vec!["id".to_string()],
            query: Box::new(QueryExpr::table("cte1").build()),
            recursive: false,
            recursive_term: None,
        };

        let with_clause = WithClause::new().add(cte1).add(cte2);
        let query = QueryWithCte::with_ctes(with_clause, QueryExpr::table("cte2").build());

        let result = executor.execute(&query);
        assert!(result.is_ok());
    }
}
