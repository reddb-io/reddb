use super::impl_dml_support::*;
use super::*;

impl RedDBRuntime {
    pub(super) fn maybe_inject_tenant_column(
        &self,
        query: &InsertQuery,
    ) -> RedDBResult<Option<InsertQuery>> {
        let Some(tenant_col) = self.tenant_column(&query.table) else {
            return Ok(None);
        };
        if self.importing_dump(&query.table) {
            return Ok(None);
        }
        if let Some(index) = query
            .columns
            .iter()
            .position(|c| c.eq_ignore_ascii_case(&tenant_col))
        {
            if let Some(active_tenant) = crate::runtime::impl_core::current_tenant() {
                for row in &query.values {
                    match row.get(index) {
                        Some(Value::Text(value)) if value.as_ref() == active_tenant.as_str() => {}
                        _ => {
                            return Err(RedDBError::Query(format!(
                                "INSERT tenant discriminator '{}' must match active tenant '{}'",
                                tenant_col, active_tenant
                            )))
                        }
                    }
                }
            }
            return Ok(None);
        }

        if let Some(dot_pos) = tenant_col.find('.') {
            let (root, tail) = tenant_col.split_at(dot_pos);
            let tail = &tail[1..];
            return self.inject_dotted_tenant(query, root, tail);
        }

        let Some(tenant_id) = crate::runtime::impl_core::current_tenant() else {
            return Err(RedDBError::Query(format!(
                "INSERT into tenant-scoped table '{}' requires an active tenant — \
                 run SET TENANT '<id>' first or name column '{}' explicitly",
                query.table, tenant_col
            )));
        };

        let mut augmented = query.clone();
        augmented.columns.push(tenant_col);
        let lit = Value::text(tenant_id.clone());
        for row in augmented.values.iter_mut() {
            row.push(lit.clone());
        }
        for row in augmented.value_exprs.iter_mut() {
            row.push(reddb_rql::ast::Expr::Literal {
                value: lit.clone(),
                span: reddb_rql::ast::Span::synthetic(),
            });
        }
        Ok(Some(augmented))
    }

    fn inject_dotted_tenant(
        &self,
        query: &InsertQuery,
        root: &str,
        tail: &str,
    ) -> RedDBResult<Option<InsertQuery>> {
        let active_tenant = crate::runtime::impl_core::current_tenant();
        let mut augmented = query.clone();
        let root_idx = augmented
            .columns
            .iter()
            .position(|c| c.eq_ignore_ascii_case(root));

        if let Some(idx) = root_idx {
            for row in augmented.values.iter_mut() {
                let Some(slot) = row.get_mut(idx) else {
                    continue;
                };
                if dotted_tail_already_set(slot, tail) {
                    if let Some(active_tenant) = active_tenant.as_deref() {
                        let explicit = dotted_tenant_text(slot, tail)?;
                        if explicit.as_deref() != Some(active_tenant) {
                            return Err(RedDBError::Query(format!(
                                "INSERT tenant discriminator '{}.{}' must match active tenant '{}'",
                                root, tail, active_tenant
                            )));
                        }
                    }
                    continue;
                }
                let Some(tenant_id) = &active_tenant else {
                    return Err(RedDBError::Query(format!(
                        "INSERT into tenant-scoped table '{}' requires an active tenant — \
                         run SET TENANT '<id>' first or set '{}.{}' explicitly in each row",
                        query.table, root, tail
                    )));
                };
                *slot = merge_dotted_tenant(slot.clone(), tail, tenant_id)?;
            }
            for (row_idx, row) in augmented.value_exprs.iter_mut().enumerate() {
                if let Some(slot) = row.get_mut(idx) {
                    let new_value = augmented
                        .values
                        .get(row_idx)
                        .and_then(|v| v.get(idx))
                        .cloned()
                        .unwrap_or(Value::Null);
                    *slot = reddb_rql::ast::Expr::Literal {
                        value: new_value,
                        span: reddb_rql::ast::Span::synthetic(),
                    };
                }
            }
        } else {
            let Some(tenant_id) = &active_tenant else {
                return Err(RedDBError::Query(format!(
                    "INSERT into tenant-scoped table '{}' requires an active tenant — \
                     run SET TENANT '<id>' first or name path '{}.{}' explicitly",
                    query.table, root, tail
                )));
            };
            augmented.columns.push(root.to_string());
            let fresh = merge_dotted_tenant(Value::Null, tail, tenant_id)?;
            for row in augmented.values.iter_mut() {
                row.push(fresh.clone());
            }
            for row in augmented.value_exprs.iter_mut() {
                row.push(reddb_rql::ast::Expr::Literal {
                    value: fresh.clone(),
                    span: reddb_rql::ast::Span::synthetic(),
                });
            }
        }

        Ok(Some(augmented))
    }
}
