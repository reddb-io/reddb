p = 'crates/reddb-server/src/application/ports_impls_entity.rs'
s = open(p).read()
a = '        if let Some(mut wal_pending) = pending.wal_pending.take() {\n            if let Err(error) =\n                store.complete_grouped_actions(&mut wal_pending, &pending.wal_actions)'
assert s.count(a) == 1
hook = '        #[cfg(test)]\n        if let Some(pause) = crate::runtime::FAST_UPDATE_LOGGED.take() {\n            pause();\n        }\n'
open(p, 'w').write(s.replace(a, hook + a))
p = 'crates/reddb-server/src/runtime.rs'
s = open(p).read()
a = 'mod impl_dml;\n'
assert s.count(a) == 1
open(p, 'w').write(s.replace(a, a + '#[cfg(test)]\nmod late_insert_probe;\n'))
