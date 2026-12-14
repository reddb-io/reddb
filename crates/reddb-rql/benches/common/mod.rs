use std::hint::black_box;

use reddb_rql::{
    ast::QueryExpr,
    modes::{detect_mode, parse_multi, QueryMode},
    parse, parse_frontend, FrontendStatement, InsertRowBuffers, Lexer, Token, TokenRef,
};

pub fn lex(sql: &str) {
    let mut lexer = Lexer::new(sql);
    loop {
        let token = lexer.next_token().expect("valid SQL token");
        if matches!(token.token, Token::Eof) {
            break;
        }
        black_box(token);
    }
}

pub fn lex_borrowed(sql: &str) {
    let mut lexer = Lexer::new(sql);
    loop {
        let token = lexer.next_token_ref().expect("valid SQL token");
        if matches!(token.token, TokenRef::Owned(Token::Eof)) {
            break;
        }
        black_box(token);
    }
}

type Measure = fn(&str, &str, &str, &mut dyn FnMut(&str));

pub fn for_each(measure: Measure) {
    // The Windows main stack is too small for the debug INSERT parser.
    if cfg!(all(windows, debug_assertions)) {
        std::thread::Builder::new()
            .stack_size(8 * 1024 * 1024)
            .spawn(move || run_cases(measure))
            .expect("start RQL checks")
            .join()
            .expect("RQL checks");
    } else {
        run_cases(measure);
    }
}

fn run_cases(measure: Measure) {
    let columns = (0..32)
        .map(|i| format!("order_field_{i}"))
        .collect::<Vec<_>>()
        .join(", ");
    let wide = format!("SELECT {columns} FROM orders WHERE customer_id = $1");
    let rows = (0..100)
        .map(|i| format!("({i}, 'item{i}', 22.5)"))
        .collect::<Vec<_>>()
        .join(", ");
    let batch = format!("INSERT INTO products (id, title, price) VALUES {rows}");

    for (name, sql) in [
        ("literal", "SELECT 1"),
        ("lookup", "SELECT name FROM users WHERE id = $1"),
        (
            "filter",
            "SELECT id, name, email FROM users WHERE active = true \
                    AND score >= 10 ORDER BY score DESC LIMIT 20",
        ),
        (
            "join",
            "SELECT u.id, o.total FROM users u JOIN orders o ON u.id = o.user_id \
                  WHERE o.total > 100",
        ),
        (
            "utf8",
            "SELECT \"preço\" FROM produtos WHERE nome = 'São Paulo'",
        ),
        ("comment", "-- report\n/* query */ SELECT id FROM users"),
        ("tab", "INSERT\tINTO users (id) VALUES (1)"),
        ("cte", "WITH t AS (SELECT id FROM users) SELECT id FROM t"),
        ("wide32", wide.as_str()),
        ("insert100", batch.as_str()),
    ] {
        // Validate the route and AST before measuring either binary.
        assert_eq!(detect_mode(sql), QueryMode::Sql, "{name}");
        let parsed = parse(sql).expect(name);
        assert_eq!(parsed.with_clause.is_some(), name == "cte", "{name}");
        for query in [parsed.query, parse_multi(sql).expect(name)] {
            let valid = match name {
                "join" => matches!(query, QueryExpr::Join(_)),
                "tab" => matches!(query, QueryExpr::Insert(q) if q.values.len() == 1),
                "insert100" => matches!(query, QueryExpr::Insert(q) if q.values.len() == 100),
                "wide32" => matches!(query, QueryExpr::Table(q) if q.select_items.len() == 32),
                _ => matches!(query, QueryExpr::Table(_)),
            };
            assert!(valid, "unexpected query shape for {name}");
        }

        measure(name, sql, "detect_mode", &mut |s| {
            black_box(detect_mode(s));
        });
        measure(name, sql, "lexer", &mut lex);
        measure(name, sql, "lexer_borrowed", &mut lex_borrowed);
        measure(name, sql, "parse", &mut |s| {
            black_box(parse(s).expect("parse"));
        });
        measure(name, sql, "parse_multi", &mut |s| {
            black_box(parse_multi(s).expect("parse_multi"));
        });
        // WITH is handled by parse. parse_frontend has no CTE prelude.
        if name != "cte" {
            assert!(
                matches!(parse_frontend(sql), Ok(FrontendStatement::Sql(_))),
                "{name}"
            );
            measure(name, sql, "parse_frontend", &mut |s| {
                black_box(parse_frontend(s).expect("parse_frontend"));
            });
        }
        if name == "insert100" {
            let mut buffers = InsertRowBuffers::default();
            measure(name, sql, "parse_reuse", &mut |s| {
                let parsed = black_box(buffers.parse(s).expect("parse_reuse"));
                let QueryExpr::Insert(insert) = parsed.query else {
                    panic!("expected an INSERT");
                };
                buffers.recycle(insert);
            });
        }
    }
}
