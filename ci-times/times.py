p='crates/reddb-server/tests/lease_start_local_files.rs'
t=open(p,encoding='utf-8').read()
def r(a,b):
    global t
    assert t.count(a)==1,(t.count(a),a); t=t.replace(a,b)
r('        let done = command.output().expect("run a server");\n','''        let began = Instant::now();
        let done = command.output().expect("run a server");
        note(&format!("process kind={:?} server={server} steps={} total_ms={} code={:?}", self.kind, steps.len(), began.elapsed().as_millis(), done.status.code()));
''')
r('fn copy_tree(from','''fn note(line: &str) {
    use std::io::Write;
    if let Some(path) = std::env::var_os("TIMES_FILE") {
        let mut file = fs::OpenOptions::new().create(true).append(true).open(path).expect("times");
        writeln!(file, "{line}").expect("times");
    }
}

fn copy_tree(from''')
r('''        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            match boot(kind, &data) {
                Ok(runtime) => break runtime,
''','''        let deadline = Instant::now() + Duration::from_secs(60);
        let began = Instant::now();
        loop {
            let this = Instant::now();
            let result = boot(kind, &data);
            let took = this.elapsed().as_millis();
            match &result {
                Ok(_) => note(&format!("start kind={kind:?} waited_ms={} start_ms={took}", (this - began).as_millis())),
                Err(err) => note(&format!("refused kind={kind:?} after_ms={took} why={}", err.replace(' ', "_"))),
            }
            match result {
                Ok(runtime) => break runtime,
''')
open(p,'w',encoding='utf-8',newline='').write(t)
