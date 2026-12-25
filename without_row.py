p = "crates/reddb-server/src/runtime/mvcc_lifecycle.rs"
s = open(p, encoding="utf-8").read()
a = """                            .row
                            .or_else(|| manager.get_with(version.id"""
assert s.count(a) == 1
s = s.replace(a, """                            .row
                            .filter(|_| false)
                            .or_else(|| manager.get_with(version.id""")
open(p, "w", encoding="utf-8").write(s)
