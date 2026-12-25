import sys,re
p=sys.argv[1]
s=open(p,newline="").read().replace("\r\n","\n")
# a line for each step after the recovery
old="""    let mut next = rows;
    while store.wal_bytes() < cap {
        fill_side(&runtime, next, 256);
        next += 256;
    }
"""
assert s.count(old)==1
new="""    let mut next = rows;
    let say = |what: &str, next: u64| {
        let accounting = runtime.memory_accounting();
        eprintln!(
            "LOG {what}: rows {next} log {} cap {cap} segments {} arena {} limit {:?} quarters {} deferral {:?} volume {:?}",
            store.wal_bytes(),
            store.segment_memory_bytes(),
            accounting.used_bytes(crate::storage::memory_pools::MemoryPool::SegmentArena),
            store.config().resident_memory_bytes_max,
            accounting.working_set_quarters(),
            store.checkpoint_deferral_stats(),
            store.volume_delta_telemetry(),
        );
    };
    say("recovered", next);
    while store.wal_bytes() < cap {
        let before = store.wal_bytes();
        fill_side(&runtime, next, 256);
        next += 256;
        if store.wal_bytes() < before {
            say("CUT while filling", next);
        }
    }
    say("filled", next);
"""
s=s.replace(old,new)
old2="""        .expect("change ratings");
    let scan = HeldScan::start(&runtime, None);
    let release = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(1_500));
"""
assert s.count(old2)==1
s=s.replace(old2,old2.replace("""    let scan""","""    say("after the UPDATE", next);
    let scan""",1))
old3="""    release.join().expect("release");
    assert!(deferred.is_empty(), "deferred past the bound: {deferred:?}");"""
assert s.count(old3)==1
s=s.replace(old3,"""    say("after the checkpoint", next);
"""+old3)
s=s.replace("""        std::fs::write(directory.join("rows"), rows.to_string()).expect("rows");
        kill_now();""","""        std::fs::write(directory.join("rows"), rows.to_string()).expect("rows");
        eprintln!("LOG child: rows {rows} log {} segments {}", store.wal_bytes(), store.segment_memory_bytes());
        kill_now();""")
s=s.replace("""    let rows: u64 = std::fs::read_to_string(directory.path().join("rows"))
        .expect("rows")""","""    for line in String::from_utf8_lossy(&output.stderr).lines() {
        if line.starts_with("LOG") || line.starts_with("resident") {
            eprintln!("{line}");
        }
    }
    let rows: u64 = std::fs::read_to_string(directory.path().join("rows"))
        .expect("rows")""")
open(p,"w",newline="").write(s)
