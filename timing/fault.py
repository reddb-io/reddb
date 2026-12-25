"""Takes a part of the repair of B-715 out: `list` or `order`."""
import pathlib, sys
p = pathlib.Path("crates/reddb-server/src/runtime/closed_rows.rs")
t = p.read_text()
if sys.argv[1] == "list":
    a = "    ids.extend(closed.into_iter().map(|version| version.id));\n"
    assert t.count(a) == 1
    t = t.replace(a, "    let _ = closed;\n")
else:
    i = t.index("    let found = {\n        let _reads_list")
    h = t.index("    #[cfg(test)]\n    if let Some(pause) = INDEX_READ")
    l = t.index("    // Each of these costs a separate read of its row.\n")
    e = t.index("    if indexes.unlisted_mutation_generation(table) != Some(generation)")
    t = t[:i] + t[l:e] + t[h:l] + t[i:h] + t[e:]
p.write_text(t)
