path = "crates/reddb-engine/src/transaction/snapshot.rs"
text = open(path, encoding="utf8").read()
before = """            .active
            .iter()
            .chain(state.snapshot_horizons"""
assert text.count(before) == 2
text = text.replace(before, before.replace(".iter()", ".first()\n            .into_iter()"))
open(path, "w", encoding="utf8").write(text)
