"""classify.py: every sample of every case into exactly one part."""
import collections, glob, gzip, json, re
args = []
import sys
sys.argv = [sys.argv[0]]
exec(open("look.py").read())

ALLOC = re.compile(r"(^|::)(_?mi_|__rust_(alloc|dealloc|realloc)|alloc_impl|malloc|cfree)|^exc_page_fault|^asm_exc_page_fault")
def rules(*pairs):
    return [(name, re.compile(what)) for name, what in pairs]

CHECKPOINT = rules(
    ("checkpoint: page images into the log", r"capture_page_before_write"),
    ("checkpoint: reads its own log again", r"finish_page_ownership_epoch"),
    ("checkpoint: pages to the files", r"flush_returning_synced|write_cached_pages"),
    ("checkpoint: list of freed pages", r"record_retirement_intent|retire_pages"),
    ("checkpoint: index trees", r"PostingPlan"),
    ("checkpoint: row tree and the rest", r"."))
RUN = rules(                                     # inside a statement
    ("flush: write and sync", r"write_and_sync_wave|wait_on_lane|complete_grouped_actions|complete_published"),
    ("asks whether a checkpoint is due", r"checkpoint_when_due|checkpoint_before_statement"),
    ("memory: allocation", ALLOC.pattern),
    ("memory: budget check on each write", r"refresh_memory_accounting|admit_non_evictable|admit_growth|try_reserve_memory"),
    ("log record", r"commit::.*enqueue|enqueue_paged_actions|enqueue_commit|StoreWalAction|WalRowReferences|DurableRows"),
    ("rights", r"privilege|check_auto|refuse_write|text_comparison|auth_store|AuthStore"),
    ("reading: parameters, statement copy", r"parameters::bind|parameterized_query_ast|QueryRequestExecutor.*::bind$|parse_multi|::parser::|::lexer::|query_expr_name|query_has_volatile|StatementExecutionFrame.*build"),
    ("finding the row", r"lookup_with_limit|lookup_index|hash_eq_lookup|lookup_owned|indexed_point_update_target|try_resolve_logical_id|recheck_index_candidates"),
    ("planning", r"compile_update_plan|resolve_fast_param|prepare_dispatch|validate_model_operations|config_bool|resolve_table|build_row_update_contract"),
    ("index entries", r"index_entity|refresh_update_secondary|IndexStore|OverlayHash|insert_for_update"),
    ("building and storing the version", r"install_versioned|persist_ap|persist_update|apply_columnar|insert_auto|normalize|materialize|apply_loaded|update_replacing|create_sin|SegmentManager|GrowingSegment|try_get|UnifiedStore|serialize_entity"),
    ("trace span of the statement", r"query_span|tracing"),
    ("rest of the statement", r"."))
NET = rules(
    ("answering: send", r"flush_buffer_only|__send"),
    ("reading: receive", r"poll_read|recv |TcpStream"),
    ("wake-ups between threads", r"spawn_blocking"),
    ("reading: frame and session", r"handle_session|with_connection_peer"),
    ("wake-ups between threads", r"."))

def part(stack):
    thread, _, rest = stack.partition(";")
    frames = [short(f) for f in rest.split(";")]
    def first(rules):
        for name, what in rules:
            if any(what.search(f) for f in frames):
                return name
    if thread.startswith("reddb-first"):
        return first(CHECKPOINT)
    if thread.startswith("reddb-mainten"):
        return "background clean-up"
    if thread.startswith("iou-"):
        return "flush: kernel thread for the write"
    if "run_query_with_params_response" in rest or "execute_with_redwire" in rest:
        return first(RUN)
    if thread.startswith("tokio"):
        return first(NET)
    return "other threads"

cases = [f"{k}-{n}{l}" for l in ("", "-login") for k in ("insert", "update") for n in (1, 16)]
table, totals, rest = {}, {}, {}
for case in cases:
    counts, cpu = load(case)
    total, found, left = sum(counts.values()), collections.Counter(), collections.Counter()
    for stack, n in counts.items():
        p = part(stack)
        found[p] += n
        if p in ("rest of the statement", "other threads"):
            fs = [short(f) for f in stack.split(";")]
            left[" > ".join("::".join(f.split("::")[-2:])[-60:] for f in fs[-4:])] += n
    assert sum(found.values()) == total
    table[case] = {p: n / total * cpu for p, n in found.items()}
    totals[case], rest[case] = cpu, [(n / total * cpu, s) for s, n in left.most_common(14)]
names = sorted({p for t in table.values() for p in t})
print("PARTS " + "|".join(["us per write"] + cases))
for p in names:
    print("PARTS " + "|".join([p] + [f"{table[c].get(p, 0):.1f}" for c in cases]))
print("PARTS " + "|".join(["sum"] + [f"{sum(table[c].values()):.1f}" for c in cases]))
print("PARTS " + "|".join(["measured"] + [f"{totals[c]:.1f}" for c in cases]))
for c in ("insert-1", "update-1", "update-16-login"):
    print("REST", c); [print(f"REST {us:6.2f} {s}") for us, s in rest[c]]
for line in open("result.txt") if glob.glob("result.txt") else []:
    print("RESULT", line.rstrip())
