"""Shares of the row phase of a checkpoint, from `perf script` on stdin."""
import collections, re, sys

PHASE = "apply_sparse_checkpoint_tree_with"
INTEREST = """checkpoint_row_matches serialize_entity_record serialize_paged_entity_record get_with get_metadata
sorted_probe upsert_batch_sorted bulk_insert_sorted try_upsert_inline_without_splits place_in_leaf read_leaf_entries
write_leaf_entries leaf_used_bytes insert_into_leaf delete_from_leaf upsert_in_leaf split_leaf find_leaf_for_write
find_leaf insert_encoded write_batch_leaf write_page_inner capture_page_before_write capture_page_image
image_digest update_checksum encode pack_existing""".split()
short = lambda s: re.sub(r"::h[0-9a-f]{16}$", "", s)
last = lambda s: re.sub(r"<[^<>]*>", "", re.sub(r"<[^<>]*>", "", short(s))).split("::")[-1]

total = inside = checkpoint = 0
inclusive, own, callers = (collections.Counter() for _ in range(3))


def finish(stack):
    global total, inside, checkpoint
    if not stack:
        return
    total += 1
    if any("checkpoint_local_with_options" in f for f in stack):
        checkpoint += 1
    at = next((i for i, f in enumerate(stack) if PHASE in f), None)
    if at is None:
        return
    inside += 1
    below = stack[:at]
    names = {last(f) for f in below}
    for name in INTEREST:
        if name in names:
            inclusive[name] += 1
    own[short(stack[0])[:110]] += 1
    marked = next((last(f) for f in below if last(f) in INTEREST), "the loop itself")
    callers[marked] += 1


stack = []
for line in sys.stdin:
    line = line.rstrip("\n")
    if not line.strip():
        finish(stack)
        stack = []
    elif line[0] in " \t":
        match = re.match(r"\s+[0-9a-f]+ (.*?)(?:\+0x[0-9a-f]+)? \([^()]*\)$", line)
        if match:
            stack.append(match[1])
finish(stack)
print(f"SAMPLES all={total} checkpoint={checkpoint} row_phase={inside}")
for title, table, size in [("INCLUSIVE", inclusive, 40), ("NEAREST", callers, 30), ("OWN", own, 30)]:
    for name, n in table.most_common(size):
        print(f"{title} {100 * n / max(inside, 1):5.1f}% {name}")
