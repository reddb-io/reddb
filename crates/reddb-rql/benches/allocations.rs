mod common;

use std::alloc::{GlobalAlloc, Layout, System};
use std::hint::black_box;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

use reddb_rql::modes::{detect_mode, QueryMode};
use serde_json::json;

struct CountingAllocator;

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;
static ALLOCS: AtomicUsize = AtomicUsize::new(0);
static REALLOCS: AtomicUsize = AtomicUsize::new(0);
static REQUESTED: AtomicUsize = AtomicUsize::new(0);

// SAFETY: Forward the exact pointers, layouts and sizes to System. The counters
// allocate nothing and are only sampled by this single-threaded binary.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCS.fetch_add(1, Relaxed);
        REQUESTED.fetch_add(layout.size(), Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        ALLOCS.fetch_add(1, Relaxed);
        REQUESTED.fetch_add(layout.size(), Relaxed);
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        REALLOCS.fetch_add(1, Relaxed);
        REQUESTED.fetch_add(size, Relaxed);
        unsafe { System.realloc(ptr, layout, size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

fn measure(sql: &str, run: &mut dyn FnMut(&str)) -> [usize; 3] {
    ALLOCS.store(0, Relaxed);
    REALLOCS.store(0, Relaxed);
    REQUESTED.store(0, Relaxed);
    run(black_box(sql));
    [
        ALLOCS.load(Relaxed),
        REALLOCS.load(Relaxed),
        REQUESTED.load(Relaxed),
    ]
}

fn main() {
    // Scan through EOF, including range dots and parameters, without building a token Vec.
    let numbers = "SELECT 0, 9223372036854775807, 12.5, 1e+2, 3.25E-5, $1, 1..5";
    assert_eq!(measure(numbers, &mut common::lex), [0; 3], "numeric tokens");
    for input in [
        "'São Paulo e região'",
        "\"nome da coleção\"",
        "identifier_longer_than_the_keyword_stack_buffer_123456789",
        "identificador_com_acentuação",
    ] {
        let [allocs, reallocs, bytes] = measure(input, &mut common::lex);
        assert!(
            allocs <= 1 && reallocs == 0 && bytes <= input.len(),
            "{input}"
        );
    }

    // Exercise the non-SQL routes too, without adding them to the SQL timings.
    for (input, expected) in [
        ("/* ?s */ ShOw/* note */CoLLeCtIoNs", QueryMode::Sql),
        ("G.V().out('São Paulo')", QueryMode::Gremlin),
        ("MaTcH(n:City) RETURN n", QueryMode::Cypher),
        ("SELECT * WhErE{ :x :y :z }", QueryMode::Sparql),
        ("PATHS FROM a TO b", QueryMode::Path),
        ("Usuários WITH ACCESS TO reports", QueryMode::Natural),
        (
            "SELECT_identifier_that_is_not_a_keyword",
            QueryMode::Unknown,
        ),
    ] {
        assert_eq!(detect_mode(input), expected, "{input}");
        let counts = measure(input, &mut |s| {
            black_box(detect_mode(s));
        });
        assert_eq!(counts, [0; 3], "detect_mode allocated for {input}");
    }
    common::for_each(|case, sql, stage, run| {
        run(sql);
        let counts = measure(sql, run);
        if matches!(stage, "detect_mode" | "lexer_borrowed") {
            // The benchmark corpus has no escapes that need decoding.
            assert_eq!(counts, [0; 3], "{stage} allocated for {case}");
        }
        for _ in 0..4 {
            assert_eq!(
                counts,
                measure(sql, run),
                "unstable counts for {case}/{stage}"
            );
        }
        let [allocs, reallocs, requested_bytes] = counts;
        if stage == "parse" {
            // Bound temporary copies in SELECT without using timing thresholds.
            // Allow a short-text cache miss for the UTF-8 predicate.
            let budget = match case {
                "literal" => Some((4, 0)),
                "lookup" => Some((9, 0)),
                "utf8" => Some((12, 0)),
                "filter" | "join" => Some((25, 0)),
                "wide32" => Some((71, 6)),
                _ => None,
            };
            if let Some((max_allocs, max_reallocs)) = budget {
                assert!(
                    allocs <= max_allocs && reallocs <= max_reallocs,
                    "{case}: {counts:?}"
                );
            }
        }
        if stage == "parse_reuse" {
            // Four AST names, column list and at most one shared text per row.
            assert!(allocs <= 4 + 1 + 100 && reallocs == 0, "{counts:?}");
            // No text cache hits needed to prove all 200 row buffers are reused.
            let numbers = format!(
                "INSERT INTO products VALUES (1, 2, 3){}",
                ",(1, 2, 3)".repeat(99)
            );
            run(&numbers);
            let [allocs, reallocs, _] = measure(&numbers, run);
            assert!(
                allocs <= 1 && reallocs == 0,
                "only the table name may allocate"
            );
        }
        if case == "insert100" && matches!(stage, "parse" | "parse_multi" | "parse_frontend") {
            // Four AST names, 3 outer Vecs and, per row, 2 Vecs and at
            // most one Arc<str>. Allow every short-text cache lookup to miss.
            assert!(
                allocs <= 4 + 3 + 100 * 3,
                "{stage} allocated {allocs} times"
            );
            // Warm a single short string. Only four AST names, three outer
            // Vecs and two Vecs per row should allocate, even with placeholders.
            let template =
                "INSERT INTO products (id, title, price) VALUES ($1, 'item', $2), ($3, 'item', $4)";
            run(template);
            let [template_allocs, _, _] = measure(template, run);
            assert!(
                template_allocs <= 4 + 3 + 2 * 2,
                "{stage} allocated {template_allocs} times for parameterized INSERT"
            );
        }
        println!(
            "{}",
            json!({
                "case": case, "stage": stage, "bytes": sql.len(),
                "allocs": allocs, "reallocs": reallocs, "requested_bytes": requested_bytes
            })
        );
    });
}
