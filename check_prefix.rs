#[test]
fn visit_count_for_email_prefix() {
    let tmp = tempfile::tempdir().unwrap();
    let db = RedDBRuntime::with_options(RedDBOptions::persistent(tmp.path().join("orders.rdb"))).unwrap();
    for sql in [
        "CREATE TABLE orders (id INT PRIMARY KEY, customer INT, created INT, status TEXT, city INT, email TEXT, note TEXT)",
        "CREATE TABLE customers (id INT PRIMARY KEY, name TEXT)",
        "CREATE INDEX orders_customer ON orders (customer)",
        "CREATE INDEX orders_created ON orders (created)",
        "CREATE INDEX orders_status ON orders (status)",
        "CREATE INDEX orders_city ON orders (city)",
        "CREATE INDEX orders_email ON orders (email)",
    ] { run(&db, sql); }
    insert(&db, "customers (id,name)", (0..5000).map(|i| format!("({i}, 'customer {i}')")));
    let status = ["paid","open","sent","done","late","held","void"];
    insert(&db, "orders (id,customer,created,status,city,email,note)", (1..=100000u64).map(|i| format!("({i},{},{},'{}',{},'user{i}@example.com','note {i} {}')", i * 31 % 5000, i * 7919 % 100000, status[(i * 13 % 7) as usize], i * 17 % 100, "x".repeat(40))));
    db.checkpoint().expect("checkpoint");
    use crate::runtime::query_exec::table::{take_last_segment_scan_stats, PREFIX_OFF, PREFIX_VISITS};
    use std::sync::atomic::Ordering::Relaxed;
    let query = "SELECT id, email FROM orders WHERE email LIKE 'user1038%'";
    let want: Vec<_> = (1..=100000u64).filter(|i|i.to_string().starts_with("1038")).map(|i|(i,format!("user{i}@example.com"))).collect();
    assert_eq!(want.len(),11);
    for disabled in [true,false,false,true] {
        PREFIX_OFF.store(disabled,Relaxed);
        db.invalidate_result_cache();
        take_last_segment_scan_stats();
        PREFIX_VISITS.store(0,Relaxed);
        let start = std::time::Instant::now();
        let raw = db.execute_query(query).expect("prefix");
        let elapsed = start.elapsed();
        let visits=PREFIX_VISITS.load(Relaxed);
        let segments=take_last_segment_scan_stats();
        let mut actual:Vec<_>=raw.result.records.iter().map(|row| (row.get("id").unwrap().plain_text().parse::<u64>().unwrap(),row.get("email").unwrap().plain_text().to_string())).collect();
        actual.sort();
        println!("PREFIX disabled={disabled} visits={visits} scanned={} pruned={} result={} us={}",segments.segments_scanned,segments.segments_pruned,actual.len(),elapsed.as_micros());
        assert_eq!(actual,want);
        if !disabled { assert_eq!(segments.segments_scanned,0); assert_eq!(visits,11); } else { assert_eq!(visits,100000); }
    }
    PREFIX_OFF.store(false, Relaxed);
}