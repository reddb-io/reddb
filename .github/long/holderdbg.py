p='crates/reddb-server/src/runtime/unique_index_admission.rs'; s=open(p).read()
a="            if let Some(entity) = store.try_get(&index.collection, id, read_bytes_max)? {\n                if snapshots.row_reserves"
assert s.count(a)==1
s=s.replace(a,a.replace("\n","\n                eprintln!(\"HOLDER {:?} id {id:?} xmin {} xmax {} active {}\", std::thread::current().id(), entity.xmin, entity.xmax, snapshots.is_active(entity.xmax));\n",1))
a="        let mut stale = Vec::new();\n        for id in candidates {"
assert s.count(a)==1
s=s.replace(a,"        eprintln!(\"HOLDERS {:?} key {key:?} {candidates:?}\", std::thread::current().id());\n"+a)
open(p,'w').write(s)
