"""tree.py LEAST CASE...: who calls whom, without the frames that only pass on."""
import collections, re, sys
sys.argv, args = [sys.argv[0]], sys.argv[1:]
exec(open("look.py").read())

DULL = re.compile(r"^(\{?closure|\{async|catch_unwind|do_call|call_once|call<|with<|with_mut|poll<|poll_inner|poll_future|try_with|set<|set_scheduler|enter_runtime"
                  r"|scope_inner|budget|with_budget|core::|std::|<std|<&std|<>::|\[unknown\]|entry_SYSCALL|do_syscall|x64_sys|__x64|ksys|run<|run$|and_then|map|branch|ip_|__ip|__netif"
                  r"|asm_|do_user_addr|poll_write|do_io|deref|index|as_ref|clone$|<alloc|alloc::|unwrap|ok_or|from_|into|next<|next$|\{closure#\d+\}|\{impl|select$|with_definitions|execute$|poll$|write$"
                  r"|try_to_wake|ret_from|io_wq|io_worker|io_issue|__io_issue|do_futex|__do_|__sys|vfs_|_\$LT\$tokio)")

def nice(name):
    name = short(name)
    name = re.sub(r"_\$LT\$impl\$u20\$[^$]*\$GT\$::|_\$u7b\$.*?\$u7d\$|\$[A-Za-z0-9]+\$", "~", name)
    return "::".join(name.split("::")[-2:])[:90]

for case in args[1:]:
    counts, cpu = load(case)
    total, least = sum(counts.values()), float(args[0])
    print(f"\n=== {case}: {cpu:.1f} us per write, {total} samples")
    tree = lambda: [0, 0, collections.defaultdict(tree)]
    root = tree()
    for stack, n in counts.items():
        thread, *frames = stack.split(";")
        path = [thread]
        for f in frames:
            s = short(f)
            if not DULL.match(s) or f is frames[-1]:
                name = nice(f)
                if name != path[-1]:
                    path.append(name)
        node = root
        for name in path:
            node = node[2][name]
            node[0] += n
        node[1] += n
    def show(node, depth):
        rest = 0
        for name, child in sorted(node[2].items(), key=lambda x: -x[1][0]):
            us = child[0] / total * cpu
            if us < least:
                rest += us
                continue
            print(f"{us:7.2f} {'. ' * depth}{name}")
            show(child, depth + 1)
        if rest >= least:
            print(f"{rest:7.2f} {'. ' * depth}(smaller ones)")
    show(root, 0)
