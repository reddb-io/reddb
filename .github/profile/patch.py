"""Marks the functions of interest in a checkout and adds the counters."""
import pathlib, re, shutil, sys

here, tree, limit = pathlib.Path(__file__).parent, pathlib.Path(sys.argv[1]), sys.argv[2]
engine = tree / "crates/reddb-engine/src/storage"
server = tree / "crates/reddb-server/src"
COUNT = "reddb_engine::storage::profile_counts"
NEVER = "#[inline(never)]"


def mark(path, name, count=None, required=True):
    text = path.read_text(encoding="utf-8")
    match = re.search(rf"^([ \t]*)(?:pub(?:\([a-z]+\))? )?fn {name}\b", text, re.M)
    if not match:
        assert not required, f"{path}: no {name}"
        return print("absent", name)
    # The body starts at the first line that ends with an open brace.
    body = re.compile(r"\{[ \t]*\n").search(text, match.end()).end()
    prefix = "crate::storage::profile_counts" if engine in path.parents else COUNT
    call = f"{match[1]}    {count.replace('COUNT', prefix)}\n" if count else ""
    text = text[:body] + call + text[body:]
    text = text[: match.start()] + f"{match[1]}{NEVER}\n" + text[match.start() :]
    path.write_text(text, encoding="utf-8")
    print("marked", name)


tree_rs, impl_rs = engine / "btree.rs", engine / "btree/impl.rs"
for name, count in [
    ("read_leaf_entries", "COUNT::add(1, 1);"),
    ("write_leaf_entries", "COUNT::add(2, 1);"),
    ("place_in_leaf", None),
    ("insert_into_leaf", None),
    ("delete_from_leaf", None),
    ("leaf_used_bytes", None),
]:
    mark(tree_rs, name, count, required=name != "place_in_leaf")
for name, count in [
    ("upsert_batch_sorted", "COUNT::add(0, items.len());"),
    ("bulk_insert_sorted", "COUNT::add(0, items.len());"),
    ("try_upsert_inline_without_splits", None),
    ("split_leaf", "COUNT::add(3, 1);"),
    ("find_leaf", "COUNT::add(6, 1);"),
    ("find_leaf_for_write", "COUNT::add(6, 1);"),
    ("upsert", "COUNT::add(7, 1);"),
    ("delete", None),
    ("insert_encoded", None),
    ("write_batch_leaf", None),
    ("upsert_in_leaf", None),
]:
    mark(impl_rs, name, count, required=False)
mark(engine / "pager.rs", "write_page_inner", "COUNT::add(4, 1);")
mark(engine / "pager.rs", "capture_page_before_write")
mark(engine / "btree/value_layout.rs", "encode")
mark(engine / "btree/reference_dictionary.rs", "pack_existing")
store = server / "storage/unified/store"
mark(store / "commit.rs", "capture_page_image", "COUNT::add(5, 1);")
mark(store / "checkpoint_wal.rs", "checkpoint_row_matches", "COUNT::add(8, 1);")
mark(store / "checkpoint_delta.rs", "apply_sparse_checkpoint_tree_with", "let _row_phase = COUNT::row_phase();")
mark(store / "checkpoint_cold_append.rs", "prepare_sparse_cold_delta")
mark(store / "impl_pages.rs", "serialize_entity_record")
mark(server / "runtime/impl_catalog_accessors.rs", "checkpoint_local_with_options")

wal = store / "checkpoint_wal.rs"
text = wal.read_text(encoding="utf-8")
seek = "open.file.seek(SeekFrom::Start(reference.offset))?;"
assert seek in text
text = text.replace(seek, f"{COUNT}::add(9, 1);\n                    {seek}", 1)
wal.write_text(text, encoding="utf-8")

shutil.copy(here / "profile_counts.rs", engine / "profile_counts.rs")
with (engine / "mod.rs").open("a", encoding="utf-8") as out:
    out.write("\n#[doc(hidden)]\npub mod profile_counts;\n")
shutil.copy(here / "checkpoint_profile_test.rs", server / "runtime/checkpoint_profile_test.rs")
runtime = server / "runtime.rs"
text = runtime.read_text(encoding="utf-8")
module = "#[cfg(test)]\nmod cold_keyed_models;"
assert text.count(module) == 1
runtime.write_text(text.replace(module, "#[cfg(test)]\nmod checkpoint_profile_test;\n" + module), encoding="utf-8")

if limit != "same":
    segment = engine / "segment.rs"
    text = segment.read_text(encoding="utf-8")
    old = "pub const CHECKPOINT_MUTATIONS_MAX: usize = 16_384;"
    assert text.count(old) == 1
    segment.write_text(text.replace(old, old.replace("16_384", limit)), encoding="utf-8")
