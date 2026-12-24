#[test]
fn check_customer_match_plan() {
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
    for query in ["SELECT o.id, c.name FROM orders o JOIN customers c ON o.customer = c.id WHERE c.id = 41","SELECT id, email FROM orders WHERE email LIKE 'user1038%'"] {
        let (plan, _) = answer(&db, &format!("EXPLAIN {query}"), false);
        println!("PLAN {query} {plan:?}");
        let (result, lookups) = answer(&db, query, false);
        let (_, rows) = result.expect(query);
        println!("MATCH {query} indexed_join={lookups} rows={} sample={:?}",rows.len(),rows.first());
        let mut actual: Vec<_> = rows.into_iter().map(|row| row.join(",")).collect();
        actual.sort();
        let want: Vec<u64> = (1..=100000u64).filter(|&i| if query.contains("JOIN") {i*31%5000==41} else {i.to_string().starts_with("1038")}).collect();
        assert_eq!(actual.len(),want.len());
        let raw = db.execute_query(query).expect("matching query");
        let mut pairs: Vec<_> = raw.result.records.iter().map(|row| {
            let field = |key:&str| row.iter_fields().find(|(name,_)| name.rsplit('.').next()==Some(key)).expect(key).1.plain_text().to_string();
            (field("id").parse::<u64>().expect("id"), field(if query.contains("JOIN") {"name"} else {"email"}))
        }).collect();
        pairs.sort();
        assert_eq!(pairs, want.iter().map(|&i| (i,if query.contains("JOIN") {"customer 41".to_owned()} else {format!("user{i}@example.com")})).collect::<Vec<_>>());
        let (plain, _) = answer(&db,query,true);
        let mut reference: Vec<_> = plain.unwrap().1.into_iter().map(|row| row.join(",")).collect();
        reference.sort();
        assert_eq!(actual,reference);
    }
}