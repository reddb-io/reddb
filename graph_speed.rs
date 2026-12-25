/// One UPDATE of a node that nobody else changes, in memory, with 1 and 8 clients.
#[test]
#[ignore = "a measurement, started by hand"]
fn speed_in_memory() {
    let runtime =
        Arc::new(RedDBRuntime::with_options(crate::RedDBOptions::in_memory()).expect("runtime"));
    on(&runtime, 1, "CREATE GRAPH g").expect("graph");
    for client in 0..8 {
        let sql = format!("INSERT INTO g NODE (label, a, b) VALUES ('node{client}', 0, 0)");
        on(&runtime, 1, &sql).expect("node");
    }
    for clients in [1u64, 8] {
        let run = |rounds: u32| {
            let start = Barrier::new(clients as usize + 1);
            std::thread::scope(|scope| {
                for client in 0..clients {
                    let (runtime, start) = (&runtime, &start);
                    scope.spawn(move || {
                        start.wait();
                        for round in 0..rounds {
                            let sql = format!(
                                "UPDATE g NODES SET a = {round} WHERE label = 'node{client}'"
                            );
                            assert_eq!(on(runtime, 100 + client, &sql), Ok(1));
                        }
                    });
                }
                start.wait();
                Instant::now()
            })
            .elapsed()
        };
        run(1000);
        let each = run(8000).as_secs_f64() * 1e6 / 8000.0;
        println!("SPEED {clients} {each:.2}");
    }
}
