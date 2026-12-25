"""Puts the new tests, and nothing else of the change, into an older checkout."""
import pathlib, sys

name = "crates/reddb-server/src/storage/unified/store/checkpoint_delta.rs"
new = pathlib.Path(name).read_text(encoding="utf-8")
anchor = "    #[test]\n    fn b129_vector_metadata_paces_at_distinct_row_limit() {\n"
start = new.index("    /// Updates a table without a checkpoint of its own")
old = pathlib.Path(sys.argv[1]) / name
text = old.read_text(encoding="utf-8")
assert text.count(anchor) == 1
old.write_text(text.replace(anchor, new[start : new.index(anchor)] + anchor), encoding="utf-8")
