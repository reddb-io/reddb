#[test]
fn check_remaining_join_work() {
    let tmp = tempfile::tempdir().unwrap();
    let db = RedDBRuntime::with_options(RedDBOptions::persistent(tmp.path().join("orders.rdb"))).unwrap();
    for sql in [
        "CREATE TABLE orders (id INT PRIMARY KEY, email TEXT, status TEXT, created INT, customer INT, owner INT, note TEXT)",
        "CREATE TABLE customers (id INT PRIMARY KEY, name TEXT, region INT)",
        "CREATE TABLE regions (id INT PRIMARY KEY, title TEXT)",
        "CREATE INDEX i3 ON orders (customer)",
        "CREATE INDEX i4 ON orders (owner)",
    ] { run(&db, sql); }
    insert(&db,"customers (id,name,region)",(0..5000).map(|i| format!("({i},'customer {i}',{})",i%9)));
    insert(&db,"regions (id,title)",(0..9).map(|i| format!("({i},'region {i}')")));
    let n=100000u64;
    let status=["paid","open","sent","done","late","held","void"];
    insert(&db,"orders (id,email,status,created,customer,owner,note)",(0..n).map(|i| format!("({i},'user{i}@example.com','{}',{},{},{},'note {i} {}')",status[(i%7) as usize],i*7919%n,i%5000,if i%10<6 {1} else {i%5000},"x".repeat(40))));
    db.checkpoint().expect("checkpoint");
    let mut ids:Vec<_>=(0..n).collect();
    ids.sort_unstable_by_key(|&i|std::cmp::Reverse(i*7919%n));
    let customer:Vec<_>=(41..n).step_by(5000).collect();
    let range=ids.iter().copied().filter(|i|(41..=60).contains(&(i%5000))).take(10).collect::<Vec<_>>();
    for (query, want) in [
        ("SELECT o.id, c.name FROM orders o JOIN customers c ON o.customer = c.id WHERE c.id = 41",customer.clone()),
        ("SELECT o.id, c.name FROM orders o JOIN customers c ON o.customer = c.id WHERE c.id BETWEEN 41 AND 60 ORDER BY o.created DESC LIMIT 10",range),
        ("SELECT o.id, c.name FROM orders o JOIN customers c ON o.customer = c.id ORDER BY o.created DESC LIMIT 10",ids[..10].to_vec()),
        ("SELECT o.id, c.name, r.title FROM orders o JOIN customers c ON o.customer = c.id JOIN regions r ON r.id = c.region WHERE c.id = 41",customer)
    ] {
        let mut values = Vec::new();
        for off in [false,true] {
            db.invalidate_result_cache();
            OFF.set(off);
            READS.set(0);
            let start=std::time::Instant::now();
            let rows=db.execute_query(query).expect(query).result.records;
            OFF.set(false);
            println!("CHECK {query} disabled={off} indexed_join={} rows={} ms={}",READS.get(),rows.len(),start.elapsed().as_millis());
            let mut pairs=Vec::new();
            for row in &rows {
                let field=|key:&str|row.iter_fields().find(|(name,_)| name.rsplit('.').next()==Some(key)).unwrap_or_else(||panic!("{key} missing {row:?}")).1.plain_text().to_string();
                let id=field("id").parse::<u64>().unwrap();
                let name=field("name");
                assert_eq!(name,format!("customer {}",id%5000));
                if query.contains("regions") { assert_eq!(field("title"),format!("region {}",(id%5000)%9)); }
                pairs.push(id);
            }
            if !query.contains("ORDER BY") {pairs.sort_unstable();}
            values.push(pairs);
        }
        assert_eq!(values[0],values[1],"{query}");
        assert_eq!(values[0],want,"{query}");
    }
}