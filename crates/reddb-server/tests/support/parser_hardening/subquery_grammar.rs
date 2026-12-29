use proptest::prelude::*;

use super::sql_grammar;

pub fn ident() -> impl Strategy<Value = String> {
    sql_grammar::ident()
}

pub fn literal() -> impl Strategy<Value = String> {
    sql_grammar::literal()
}

pub fn inner_select() -> impl Strategy<Value = String> {
    (ident(), ident(), proptest::option::of((ident(), literal()))).prop_map(|(col, table, wh)| {
        let mut s = format!("SELECT {} FROM {}", col, table);
        if let Some((wcol, wval)) = wh {
            s.push_str(&format!(" WHERE {} = {}", wcol, wval));
        }
        s
    })
}

pub fn where_in_subquery_stmt() -> impl Strategy<Value = String> {
    (ident(), ident(), any::<bool>(), inner_select()).prop_map(|(outer, col, negated, inner)| {
        let kw = if negated { "NOT IN" } else { "IN" };
        format!("SELECT * FROM {} WHERE {} {} ({})", outer, col, kw, inner)
    })
}

pub fn where_exists_subquery_stmt() -> impl Strategy<Value = String> {
    (ident(), any::<bool>(), inner_select()).prop_map(|(outer, negated, inner)| {
        let kw = if negated { "NOT EXISTS" } else { "EXISTS" };
        format!("SELECT * FROM {} WHERE {} ({})", outer, kw, inner)
    })
}

pub fn scalar_subquery_stmt() -> impl Strategy<Value = String> {
    let op = prop_oneof![
        Just("="),
        Just("!="),
        Just("<"),
        Just(">"),
        Just("<="),
        Just(">="),
    ];
    (ident(), ident(), op, inner_select()).prop_map(|(outer, col, o, inner)| {
        format!("SELECT * FROM {} WHERE {} {} ({})", outer, col, o, inner)
    })
}

pub fn from_aliased_subquery_stmt() -> impl Strategy<Value = String> {
    (inner_select(), ident()).prop_map(|(inner, alias)| format!("FROM ({}) AS {}", inner, alias))
}

pub fn correlated_subquery_stmt() -> impl Strategy<Value = String> {
    (ident(), ident(), ident(), ident()).prop_map(|(outer, inner, col, jcol)| {
        format!(
            "SELECT * FROM {outer} o WHERE o.{col} = \
             (SELECT {col} FROM {inner} i WHERE i.{jcol} = o.{jcol})",
            outer = outer,
            inner = inner,
            col = col,
            jcol = jcol,
        )
    })
}

pub fn any_subquery_stmt() -> impl Strategy<Value = String> {
    prop_oneof![
        where_in_subquery_stmt(),
        where_exists_subquery_stmt(),
        scalar_subquery_stmt(),
        from_aliased_subquery_stmt(),
        correlated_subquery_stmt(),
    ]
}

pub fn nested_scalar_subquery(depth: usize) -> String {
    let mut s = String::new();
    for _ in 0..depth {
        s.push_str("SELECT x FROM t WHERE x = (");
    }
    s.push_str("SELECT x FROM t");
    for _ in 0..depth {
        s.push(')');
    }
    format!("SELECT * FROM outer_t WHERE x = ({})", s)
}

pub fn nested_in_subquery(depth: usize) -> String {
    let mut s = String::new();
    for _ in 0..depth {
        s.push_str("SELECT x FROM t WHERE x IN (");
    }
    s.push_str("SELECT x FROM t");
    for _ in 0..depth {
        s.push(')');
    }
    s
}
