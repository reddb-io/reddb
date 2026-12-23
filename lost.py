import sys
p=sys.argv[1]; s=open(p,encoding="utf-8",newline="").read().replace("\r\n","\n")
a=s.index("fn b106_multi_collection_writes_with_concurrent_checkpoints_and_reopen"); i=s.index('        let report = crate::storage::compact::scrub_paged(&db_path).expect("scrub_paged");',a)
j=s.index('\n    }\n',i)
new='''        let round = crate::storage::compact::scrub_paged(&db_path);
        println!("ROUND {}", if round.is_ok() { "clean" } else { "pending" });
        if round.is_err() {
            for lane in 0..4usize {
                let main = reddb_file::unified_wal_path(&db_path);
                let path = if lane == 0 { main } else { reddb_file::unified_wal_lane_path(&main, lane) };
                let Ok(reader) = crate::storage::wal::WalReader::open(&path) else { continue };
                for record in reader.iter() {
                    match record.expect("record").1 {
                        crate::storage::wal::WalRecord::TxCommitBatch { actions, .. } => {
                            for x in actions {
                                println!("PENDING lane {lane} tag {} len {} {:?}", x[0], x.len(), String::from_utf8_lossy(&x[..x.len().min(60)]));
                            }
                        }
                        other => println!("PENDING lane {lane} {}", format!("{other:?}").chars().take(60).collect::<String>()),
                    }
                }
            }
        }
        let expected = |id: i64| -> i64 {
            if id > SEED_ROWS { id - SEED_ROWS } else { (1..=UPDATES_PER_TABLE).filter(|s| (s - 1) % SEED_ROWS + 1 == id).max().unwrap() * 10 }
        };
        for turn in 0..2 {
            let mut reopened = crate::RedDBRuntime::with_options(opts.clone()).expect("reopen runtime");
            let mut wrong = 0;
            for tbl in &tables {
                let all = reopened.execute_query(&format!("SELECT id, val FROM {tbl} ORDER BY id")).expect("all");
                let got: Vec<_> = all.result.records.iter().map(|r| (r.get("id").cloned(), r.get("val").cloned())).collect();
                let want: Vec<_> = (1..=SEED_ROWS + INSERTS_PER_TABLE).map(|id| (Some(Value::Integer(id)), Some(Value::Integer(expected(id))))).collect();
                if got != want { wrong += 1; println!("WRONG {tbl} scan {got:?}"); }
                for id in 1..=SEED_ROWS + INSERTS_PER_TABLE {
                    let one = reopened.execute_query(&format!("SELECT val FROM {tbl} WHERE id = {id}")).expect("one");
                    if one.result.records.len() != 1 || one.result.records[0].get("val") != Some(&Value::Integer(expected(id))) {
                        wrong += 1; println!("WRONG {tbl} id {id} {:?}", one.result.records.iter().map(|r| r.get("val").cloned()).collect::<Vec<_>>());
                    }
                }
            }
            println!("REOPENED turn {turn} wrong {wrong}");
            reopened.stop_background_tasks_for_test();
            reopened.flush().expect("checkpoint");
            drop(reopened);
            let report = crate::storage::compact::scrub_paged(&db_path).expect("scrub after reopen");
            println!("SCRUB findings {} unclassified {}", report.trees.findings.len(), report.unclassified_pages);
            assert!(wrong == 0 && report.trees.findings.is_empty() && report.unclassified_pages == 0);
        }'''
s=s[:i]+new+s[j:]
open(p,"w",encoding="utf-8",newline="\n").write(s)
