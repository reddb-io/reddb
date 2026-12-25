"""Marks the functions of interest in a checkout and adds the counters."""
import pathlib, re, shutil, sys

here, tree, limit = pathlib.Path(__file__).parent, pathlib.Path(sys.argv[1]), sys.argv[2]
cheap = "cheap" in sys.argv[3:]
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
mark(engine / "pager.rs", "write_page_inner", "COUNT::page(page_id);")
mark(engine / "pager.rs", "capture_page_before_write")
mark(engine / "btree/value_layout.rs", "encode")
mark(engine / "btree/reference_dictionary.rs", "pack_existing")
store = server / "storage/unified/store"
mark(store / "commit.rs", "capture_page_image", "COUNT::image();")
mark(store / "checkpoint_wal.rs", "checkpoint_row_matches", "COUNT::add(8, 1);")
mark(store / "checkpoint_delta.rs", "apply_sparse_checkpoint_tree_with", "let _row_phase = COUNT::row_phase();")
mark(store / "checkpoint_cold_append.rs", "prepare_sparse_cold_delta")
mark(store / "impl_pages.rs", "serialize_entity_record")
mark(server / "runtime/impl_catalog_accessors.rs", "checkpoint_local_with_options")

# Which tree each page belongs to.
cold = store / "checkpoint_cold_append.rs"
text = cold.read_text(encoding="utf-8")


def swap(old, new):
    global text
    assert text.count(old) == 1, (old, text.count(old))
    text = text.replace(old, new)


swap("for mut bucket in self.buckets {", f"for mut bucket in self.buckets {{\n            let _tree = {COUNT}::tree(Arc::as_ptr(bucket.tree) as usize);")
swap("timing.inserted += bucket.added.len();", f"{COUNT}::entries(&bucket.added, &bucket.removed);\n            timing.inserted += bucket.added.len();")
swap("if applied.is_some() {", f'if applied.is_some() {{\n                            let old_versions = {COUNT}::label("rows, old versions");')
swap(
    "let updating_indexes = std::time::Instant::now();",
    f"""drop(old_versions);
                            {COUNT}::name_tree(Arc::as_ptr(&keys.tree) as usize, "row key");
                            for (name, index) in keys.secondary.iter() {{
                                {COUNT}::name_tree(Arc::as_ptr(&index.tree) as usize, name);
                            }}
                            let updating_indexes = std::time::Instant::now();""",
)
if limit != "same":
    # Every fixed limit grows with the list, or it would start the checkpoint
    # earlier or make it copy the whole table.
    scale = int(limit.replace("_", "")) // 16_384
    text, n = re.subn(r"16 \* 1024 \* 1024", f"{scale} * 16 * 1024 * 1024", text)
    many = "struct PostingLimits" in (store / "checkpoint_delta.rs").read_text(encoding="utf-8")
    assert n == (1 if many else 2), n
cold.write_text(text, encoding="utf-8")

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

    def change(path, pairs):
        text = path.read_text(encoding="utf-8")
        for old, new in pairs:
            assert text.count(old) == 1, (path, old, text.count(old))
            text = text.replace(old, new)
        path.write_text(text, encoding="utf-8")

    change(
        store / "checkpoint_delta.rs",
        [
            (".clamp(16 * MIB, 64 * MIB) as usize;", f".clamp(16 * MIB, 64 * MIB) as usize * {scale};")
            if many
            else ("const POSTING_CHANGES_MAX: usize = 131_072;", f"const POSTING_CHANGES_MAX: usize = {scale} * 131_072;"),
            ("const DELTA_CHECKPOINT_ROWS: usize = 12_288;", f"const DELTA_CHECKPOINT_ROWS: usize = {scale} * 12_288;"),
            ("const OFF_LOCK_DELTA_TRIGGER_BYTES: usize = 32 * 1024 * 1024;", f"const OFF_LOCK_DELTA_TRIGGER_BYTES: usize = {scale} * 32 * 1024 * 1024;"),
            ("if projected_bytes > 8 * 1024 * 1024 {", f"if projected_bytes > {scale} * 8 * 1024 * 1024 {{"),
            # A test's constant, which would fall below zero.
            ("const BASE: usize = 80_000 - ", "const BASE: usize = 80_000_000 - "),
            ("const READER_DEFERRAL_WAL_BYTES_MAX: u64 = 256 * 1024 * 1024;", "const READER_DEFERRAL_WAL_BYTES_MAX: u64 = 4096 * 1024 * 1024;"),
        ],
    )
    change(
        server / "runtime/impl_catalog_accessors.rs",
        [("resolved_bytes / 16).min(32 * 1024 * 1024)", f"resolved_bytes / 4).min({scale} * 32 * 1024 * 1024)")],
    )
    if cheap:
        # Start as soon as the list is long enough: no pause of 30 seconds
        # after a checkpoint with many index entries, and no copy of the list
        # every 5 ms to count it.
        change(
            store / "checkpoint_delta.rs",
            [
                ("const HEAVY_SORTED_DELTA_POSTINGS_MS: u64 = 200;", "const HEAVY_SORTED_DELTA_POSTINGS_MS: u64 = 3_600_000;"),
                (".checkpoint_pending_rows(&name, &manager)", ".checkpoint_row_bound(&name, &manager)"),
            ],
        )
