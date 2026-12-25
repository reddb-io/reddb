p = "crates/reddb-server/src/runtime/mvcc_maintenance.rs"
s = open(p, encoding="utf-8").read()
mark = 'println!("{left} of {} old versions left the memory", closed.len());\n'
assert s.count(mark) == 1
s = s.replace(mark, mark + """
        println!("PROBE has_backing {}, rows {}", manager.has_backing(), manager.count());
        for more in 1..=3 {
            runtime.checkpoint().unwrap();
            let gone = closed
                .iter()
                .filter(|version| manager.get_with(version.id, |_| ()).is_none())
                .count();
            println!("PROBE {more} more checkpoints, transaction open: {gone} left");
        }
        on(61, "ROLLBACK");
        set_current_connection_id(63);
        for more in 1..=2 {
            runtime.checkpoint().unwrap();
            let gone = closed
                .iter()
                .filter(|version| manager.get_with(version.id, |_| ()).is_none())
                .count();
            println!("PROBE {more} more checkpoints, transaction ended: {gone} left");
        }
""")
open(p, "w", encoding="utf-8").write(s)
