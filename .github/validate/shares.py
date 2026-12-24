# shares.py STACKS.gz [N] [thread]   Shares of the CPU samples: functions (not inlined) with what they call; allocation, copying, hashing apart. Use shares: perf can drop samples on a virtual machine.
import collections, gzip, re, sys
top = int(sys.argv[2]) if len(sys.argv) > 2 else 45; only = sys.argv[3] if len(sys.argv) > 3 else ""
KINDS = [("allocating", r"^_?mi_|mimalloc|__rust_alloc|_mi_|\bmmap|munmap|madvise|page_fault|clear_page"), ("copying", r"^(memcpy|memmove|copy_nonoverlapping|copy \(inl|clone)"), ("hashing/compare text", r"^(memcmp|binary_search|write \(inl|finish \(inl|probe_seq|rotate_left|wrapping_add|likely|_mm_movemask|eq_ignore|is_ascii)"),
  ("kernel", r"^(finish_task_switch|_raw_spin|syscall|do_syscall|entry_SYSCALL|tcp_|sock|skb|futex|ep_|__|schedule|native_|x64_|ksys|vfs|ext4|jbd2|blk|nvme|sch)")]
def short(s): return re.sub(r"::h[0-9a-f]{16}$", "", re.sub(r"\+0x[0-9a-f]+$", "", s.strip()))
incl, kinds, own = collections.Counter(), collections.Counter(), collections.Counter(); total = 0; st = []; comm = ""
def add():
    global total
    if not st or (only and not comm.startswith(only)): return
    total += 1; own[st[0]] += 1
    for f in {f for f in st if "(inlined)" not in f}: incl[f] += 1
    for f in st:
        if "(inlined)" not in f or f is st[0]:
            k = next((n for n, p in KINDS if re.search(p, f)), None)
            if k: kinds[k] += 1; return
            if "(inlined)" not in f: break
    kinds["other code"] += 1
for l in gzip.open(sys.argv[1], "rt", errors="replace"):
    if not l.strip(): add(); st = []; continue
    m = re.match(r"\s*(.+?)\s+(\d+)\s+([\d.]+):\s+(\d+)", l)
    if m and not st: comm = m[1]; continue
    p = l.split(None, 1); st.append(short(p[1]) if len(p) > 1 else "?")
add(); pc = lambda n: f"{n * 100 / max(total, 1):5.1f}%"
print(total, "samples"); print(" ".join(f"{k} {pc(v)}" for k, v in kinds.most_common())); print("\n".join(f"{pc(v)} {k[:150]}" for k, v in incl.most_common(top)))
