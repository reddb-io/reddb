"""Only for a look, in no commit: names every write that no change of the primary would wait for."""
p = 'crates/reddb-server/src/runtime/transactional_replication.rs'
t = open(p, encoding='utf-8').read()
a = '''    pub(super) fn stage_or_publish_logical_record(&self, record: ChangeRecord) -> RedDBResult<()> {
'''
assert t.count(a) == 1
t = t.replace(a, a + '''        self.look_for_a_turn();
''')
b = '''        mut records: Vec<ChangeRecord>,
    ) -> RedDBResult<()> {
        if records.is_empty() {
            return Ok(());
        }
        if records.len() == 1 {'''
assert t.count(b) == 1
t = t.replace(b, b.replace('        if records.len() == 1 {', '        self.look_for_a_turn();\n        if records.len() == 1 {'))
t = t.replace(a, '''    fn look_for_a_turn(&self) {
        let running = self.inner.write_gate.running();
        if self.primary_replication().is_none() || running.held_here() || running.count() > 0 {
            return;
        }
        let trace = std::backtrace::Backtrace::force_capture().to_string();
        let names: Vec<&str> = trace
            .lines()
            .filter_map(|line| line.split_once(": ").map(|parts| parts.1.trim()))
            .filter(|name| name.contains("reddb_server"))
            .filter(|name| !name.contains("look_for_a_turn") && !name.contains("stage_or_publish"))
            .take(9)
            .collect();
        eprintln!("NO TURN {}", names.join(" < ").replace("reddb_server::", ""));
    }

''' + a, 1)
open(p, 'w', encoding='utf-8').write(t)
p = 'crates/reddb-server/src/runtime/write_turns.rs'
t = open(p, encoding='utf-8').read()
a = '    /// How many statements run on other threads.\n'
assert t.count(a) == 1
t = t.replace(a, '''    pub(crate) fn held_here(&self) -> bool {
        let (server, turns) = HELD.with(Cell::get);
        server == self.name() && turns > 0
    }

''' + a)
open(p, 'w', encoding='utf-8').write(t)
