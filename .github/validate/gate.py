# usage: python gate.py <red executable to test> [older red, for the upgrade] [output folder] [part,part]
#
# The gate for a release (B-402, B-404, B-410, B-418, B-428): runs every check in this folder and
# compares each failure with v1.62.23 (folder v1.62.23). No timed measurements.
#   accepted     has a ticket or a documented rule in accepted() below
#   NEW          not accepted, and v1.62.23 doesn't have it or was less wrong there. Only this gives FAIL.
#   NO TICKET    not accepted, but v1.62.23 has the same failure: needs a ticket, doesn't stop the release
#   CHANGED      accepted, but it wasn't a failure on v1.62.23: read them once
# Exit code 0 for PASS, 1 for FAIL.
# GATE_REUSE=1 runs nothing and compares an output folder that already exists, e.g. one from GitHub.
import collections, json, os, re, subprocess, sys, tempfile, time
HERE = os.path.dirname(os.path.abspath(__file__))
WRITES = ('UPDATE', 'DELETE', 'ON CONFLICT', 'MERGE')
NOTS = ('<>', 'NOT (<)', 'NOT (=)', 'NOT IN', 'NOT IN, one', 'NOT BETWEEN')
NUMBERS = ('int', 'bigint', 'float')


def accepted(r):
    """The ticket or the rule that covers this failure, or None."""
    write, op, v, e = r['statement'].startswith(WRITES), r['op'], r['verdict'], r['error'] or ''
    changed, rows = bool(r['missing'] or r['extra']), r['nulls']
    only_nulls = not r['missing'] and set(r['extra']) <= rows
    if r['value'] == 'NULL':
        if r['statement'] == 'COUNT' and op == '=':
            return 'B-383: c = NULL finds the row with NULL'
        if op == 'IN' and not e and only_nulls:
            return IN_NULL
        if op == 'OR' and not e and not write and only_nulls:
            return 'B-383: c = NULL finds the row with NULL'
        if e:
            return 'B-382: a write next to NULL is refused' if write else None
        if write:
            return 'B-383: a row with NULL' if only_nulls else None
        if op in ('<>', 'NOT (<)', 'NOT (=)') and not r['missing']:
            return 'B-382: a SELECT with <> NULL finds rows'
        return 'B-383: a row with NULL' if only_nulls else None
    if v == 'null':
        return 'B-383: a row with NULL' if only_nulls and op in NOTS else None
    if r['statement'] == 'MAX' and r['type'] == 'float':
        return 'B-420: MAX of a very large FLOAT'
    if v == 'invalid':
        if r['type'].lower() == 'time':
            return 'B-445: TIME next to text that is no time'
        # Documented: no value equals such text. ENUM gives an error.
        enum = r['type'].lower().startswith('enum')
        return 'documented: <> with a value of another type finds every row in a SELECT' if op in ('<>', 'NOT (=)', 'NOT IN', 'NOT IN, one') and not write and not enum else None
    if e and not changed_rows(r):
        if 'not defined for' in e:
            return 'B-423: an error instead of an answer'
        if r['type'] == 'enum' and r['statement'] == 'HAVING' and 'an ENUM column can be compared with text only' in e:
            return 'documented: ENUM in HAVING gives an error'
        if 'Invalid integer: 100000000000000000000' in e:
            return 'B-423: an error instead of an answer'
        if r['statement'] == 'ON CONFLICT (c)' and 'failed to coerce column' in e:
            return 'INSERT refuses the value itself'
        return None
    values = [r['value'] or '']
    if op in ('IN', 'NOT IN', 'OR'):  # the second value counts too
        values += re.findall(r"(?<![\w.])'?-?[0-9]+'?(?![\w.])", r['sql'].split('WHERE', 1)[-1])
    small = any(re.fullmatch("'?-?[0-9]{1,10}'?", v) for v in values)
    if r['type'] in ('timestamptz', 'timestamp_ms') and small and r['form'] in ('number', 'number as text'):
        return 'documented: a number below 10,000,000,000 is seconds'
    return None


# The only accepted write that may change more rows than on v1.62.23. There, a list with NULL found the
# row with NULL too, except in a list with a negative number and in rows that a BTREE index missed (B-404).
IN_NULL = 'B-383: IN (NULL, x) finds the row with NULL'


def changed_rows(r):
    return bool(r['extra'])


def harm(r):
    """0: an error and nothing changed. 1: rows are missing. 2: wrong rows, and in a write 3 plus how many."""
    if r['extra']:
        return 3 + len(set(r['extra'])) if r['statement'].startswith(WRITES) else 2
    return 1 if r['missing'] or not r['error'] else 0


def disagree(rows):
    """B-428: writes that also change the row with NULL (accepted above), when the same SELECT doesn't
    list it. Every other difference is a failure of its own in one of the statements."""
    same = lambda r: tuple(r[k] for k in ('type', 'storage', 'setup', 'op', 'form', 'value', 'how'))
    shown = {same(r): r for r in rows if r['statement'] == 'SELECT'}
    out = {}
    for r in rows:
        if r['statement'] in ('UPDATE', 'DELETE') and r['storage'] != 'after a restart' and set(r['extra']) & r['nulls'] and accepted(r):
            select = shown.get(same(r), dict(missing=[], extra=[], error=None))
            if not set(r['extra']) & r['nulls'] <= set(select['extra']):
                out[same(r) + (r['statement'],)] = '%s | SELECT %s | %s extra %s' % (r['sql'][:110], select['error'] or 'extra %s' % select['extra'][:6], r['statement'], r['extra'][:6])
    return out


KINDS = ('a write changes too many rows', 'a write misses rows', 'a wrong answer', 'an error')


def kind(r):
    write = r['statement'].startswith(WRITES)
    if r['extra']:
        return KINDS[0] if write else KINDS[2]
    return KINDS[3] if r['error'] and not r['missing'] else KINDS[1] if write else KINDS[2]


def tickets_of(rows):
    """(ticket, kind) -> how many of the failures that no rule accepts. For compare_types.py and the like."""
    where = {}
    group = lambda r: tuple(r[k] for k in ('type', 'storage', 'statement', 'op', 'form', 'value', 'how'))
    rest = [r for r in rows if not accepted(r)]
    for r in rest:
        where.setdefault(group(r), set()).add(r['setup'].split()[0])
    out = collections.Counter()
    for r in rest:
        # Only with BTREE or UNIQUE, never without an index or with HASH: the index misses rows (B-404).
        index_only = r['setup'].split()[0] in ('BTREE', 'UNIQUE') and not where[group(r)] & {'none', 'HASH'}
        out['B-404' if index_only else 'B-402', kind(r)] += 1
    return out


def tickets_of_lines(name, lines):
    out = collections.Counter()
    for x in lines:
        if name == 'binary-frame':
            t = 'B-410' if ' LIMIT, ' in x or ' | HTTP the same | ' not in x else 'B-402'
        elif name == 'select-vs-write':
            t = 'B-237' if '(SELECT ' in x else 'B-404' if 'MORE' not in x else 'B-428'
        elif name == 'nested':
            t = 'B-425' if 'exists' in x else 'B-350' if '| view join |' in x or '| join view |' in x else 'B-237' if ' UPDATE ' in x else 'B-413'
        else:
            t = {'not-in': 'B-402', 'limits': 'B-410', 'limit-after-delete': 'B-410', 'delete-by-id': 'B-404', 'join-subquery': 'B-413', 'like': 'B-418'}[name]
        many = 'TOO MANY' in x or 'MORE than' in x
        write = many or name in ('not-in', 'select-vs-write') or ' DELETE ' in x or ' UPDATE ' in x or 'INSERT SELECT' in x
        got = re.search(r'right (\[.*?\]) got (\[.*?\])', x)
        if got:
            many = write and not set(json.loads(got[2])) <= set(json.loads(got[1]))
        out[t, KINDS[0] if many else KINDS[1] if write else KINDS[2]] += 1
    return out


# like_probe.py: conditions that find the row with NULL also in a SELECT (B-383). A closed list, so another one is NEW.
LIKE_NULL = {"t.email NOT LIKE 'boss%'": 4, "NOT (t.email LIKE 'boss%')": 4, 't.email NOT LIKE $1': 4, 't.num NOT BETWEEN 5 AND 7': 3, 't.num NOT IN (5, 9)': 3, 't.num <> 7': 3, 'NOT t.num = 7': 3}


def like_null(lines):
    """The lines that are B-383: only the row with NULL differs. A DELETE counts only when SELECT finds that row too, otherwise it's B-428."""
    out = {}
    for x in lines:
        m = re.match(r'WRONG +(.+?) +(WHERE|EXISTS|NOT EXISTS|IN SELECT|CASE SELECT|JOIN|CASE ORDER|DELETE|HAVING|CASE UPDATE|CHECK) +got (\[.*?\]) want (\[.*?\])', x)
        null = LIKE_NULL.get(m[1]) if m else None
        if null is None:
            continue
        got, want = set(json.loads(m[3])), set(json.loads(m[4]))
        more, less = got - want, want - got
        if m[2] in ('DELETE', 'NOT EXISTS'):  # what stays is listed, not what the condition finds
            more, less = less, more
        # CASE ORDER has a LIMIT, so the row with NULL pushes one other row out.
        if more == {null} and len(less) == (m[2] == 'CASE ORDER'):
            out[x] = m[1], m[2]
    return {x for x, (cond, place) in out.items() if place != 'DELETE' or (cond, 'WHERE') in out.values()}


def key(r):
    return tuple(r[k] for k in ('type', 'storage', 'statement', 'setup', 'op', 'form', 'value', 'how'))


def load(path):
    out = []
    with open(path, encoding='utf-8') as f:
        for line in f:
            r = json.loads(line)
            r['nulls'] = NULL_ROW.get(r['type'], set())
            if r['op'] in ('IN', 'OR'):  # the other value of the list may match
                bad, by_text = SECOND.get(r['type'], ((), {}))
                other = re.search(r'(?:, | OR c = )(.+)[)]$', r['sql'])
                if r['value'] in bad and other:
                    r['extra'] = [x for x in r['extra'] if x not in by_text.get(other[1], ())]
                if r['verdict'] in ('null', 'invalid') and not (r['extra'] or r['missing'] or r['error']):
                    continue
            out.append(r)
    return out


NULL_ROW, SECOND = {}, {}


def null_rows():
    """The id of the row with NULL in every table of compare_types.py."""
    code = ("import sys; sys.argv = ['x', 'x', 'x']; import compare_types as C, json; bad = (C.INVALID, C.NULL); "
            "print(json.dumps({t.name: [str(len(t.rows) + 1), [p[1] for p in t.probes if p[3] in bad], "
            "{p[1]: [str(i) for i, k in C.pairs(t) if k == p[3]] for p in t.probes if p[3] not in bad}] for t in C.TYPES}))")
    got = subprocess.run([sys.executable, '-c', code], cwd=HERE, capture_output=True, text=True, check=True)
    for name, (null, bad, ids) in json.loads(got.stdout).items():
        NULL_ROW[name], SECOND[name] = {null}, (bad, ids)


def run(name, args, out, env=None):
    began = time.time()
    if os.environ.get('GATE_REUSE'):
        path = os.path.join(out, name + '.txt')
        return 0, open(path, encoding='utf-8').read() if os.path.exists(path) else '', 0
    with open(os.path.join(out, name + '.txt'), 'w', encoding='utf-8') as f:
        code = subprocess.run([sys.executable, '-u'] + args, cwd=HERE, stdout=f, stderr=subprocess.STDOUT, env=dict(os.environ, **(env or {}))).returncode
    text = open(os.path.join(out, name + '.txt'), encoding='utf-8').read()
    return code, text, time.time() - began


def not_in_lines(text):
    """not_in.py lists its findings under headings."""
    out, heading = [], ''
    for x in text.splitlines():
        if x.startswith(('== ', 'Totals', 'RESULT')):
            heading = x[3:] if x.startswith('== ') else ''
        elif x.strip() and heading in ('DELETES TOO MANY', 'misses rows'):
            out.append(heading + ': ' + x)
    return out


def main():
    new = os.path.abspath(sys.argv[1])
    old = os.path.abspath(sys.argv[2]) if len(sys.argv) > 2 and sys.argv[2] != '-' else None
    out = os.path.abspath(sys.argv[3]) if len(sys.argv) > 3 else tempfile.mkdtemp(prefix='gate-')
    only = set(sys.argv[4].split(',')) if len(sys.argv) > 4 else None
    os.makedirs(out, exist_ok=True)
    null_rows()
    failed, before = [], {}
    now_left, was_left, upgraded = collections.Counter(), collections.Counter(), collections.Counter()
    base = os.path.join(HERE, 'v1.62.23')

    def records(name, args, folder, baseline, env=None):
        if only and name not in only:
            return
        code, text, took = run(name, args + [os.path.join(out, folder)], out, env)
        path = os.path.join(out, folder, 'results.jsonl')
        stopped = [x for x in text.splitlines() if x.startswith(('STOPPED', 'Traceback', 'NOT CHECKED'))]
        if not os.path.exists(path) or 'Traceback' in text:
            failed.append(name)
            print('FAIL  %-22s did not finish: %s' % (name, text.strip().splitlines()[-1:]))
            return
        rows = load(path)
        known = os.path.join(base, baseline, 'results.jsonl')
        if known not in before:
            old_rows = load(known) if os.path.exists(known) else []
            before[known] = {key(r): harm(r) for r in old_rows}, disagree(old_rows), tickets_of(old_rows)
        was, was_apart, was_tickets = before[known]
        if not name.startswith('upgrade'):
            was_left.update(was_tickets)
        counts, new_ones, old_ones, changed = collections.Counter(), [], [], []
        for r in rows:
            why = accepted(r)
            worse = harm(r) > was.get(key(r), -1)
            # A write that changes more rows than before is never only "accepted".
            if why and worse and r['extra'] and r['statement'].startswith(WRITES) and why != IN_NULL:
                why = None
            if why:
                counts[why] += 1
                if worse:
                    changed.append(r)
            else:
                (new_ones if worse else old_ones).append(r)
        now_apart = disagree(rows)
        apart = {k: v for k, v in now_apart.items() if k not in was_apart}
        total = re.findall(r'(\d+) checks', text)
        ok = not new_ones and not stopped and not apart
        if not ok:
            failed.append(name)
        (upgraded if name.startswith('upgrade') else now_left).update(tickets_of(rows))
        print('%s  %-22s %s checks: %d NEW, %d NO TICKET, %d accepted (%d CHANGED), fixed since v1.62.23: %d, %d s' % (
            'PASS' if ok else 'FAIL', name, total[0] if total else '?', len(new_ones), len(old_ones), sum(counts.values()), len(changed), len(set(was) - {key(r) for r in rows}), took))
        print('        UPDATE or DELETE changes the row with NULL and SELECT does not list it: %d, %d of them not on v1.62.23 (there: %d)' % (len(now_apart), len(apart), len(was_apart)))
        for k, v in list(apart.items())[:40]:
            print('        NEW difference: %s: %s' % (' '.join(map(str, k[:3])), v))
        for why, n in counts.most_common():
            print('        accepted %6d  %s' % (n, why))
        for x in stopped:
            print('        ' + x[:200])
        for title, part in (('NEW', new_ones), ('NO TICKET', old_ones), ('CHANGED', changed)):
            groups = collections.OrderedDict()
            for r in part:
                groups.setdefault((r['type'], r['statement'], r['op'], r['form'], r['verdict']), []).append(r)
            for (t, st, op, form, v), rs in list(groups.items())[:60]:
                e = rs[0]
                print('        %s: %s | %s | %s | %s | %s, %d times, e.g. %s [%s, %s] -> %s' % (
                    title, t, st, op, form, v, len(rs), e['sql'][:110], e['setup'], e['storage'], (e['error'] or 'missing %s extra %s' % (e['missing'][:6], e['extra'][:6]))[:120]))
            if len(groups) > 60:
                print('        %s: %d more groups, see %s' % (title, len(groups) - 60, path))

    def script(name, args, bad_line):
        """A script with its own PASS or FAIL. `bad_line` finds the lines that count."""
        if only and name not in only:
            return
        code, text, took = run(name, args, out)
        bad = bad_line(text) if callable(bad_line) else [x for x in text.splitlines() if re.search(bad_line, x)]
        named = like_null(bad) if name == 'like' else set()
        bad = [x for x in bad if x not in named]
        result = [x for x in text.splitlines() if x.startswith(('RESULT', 'Totals')) or re.match('[0-9]+ checks, [0-9]+ wrong', x)]
        # The nested part has no numbers that change from run to run, so the rows must be the same ones.
        shape = lambda x: x.strip() if name == 'nested' else re.sub(r'[0-9]+', '#', x)
        known = os.path.join(base, 'gate', name + '.txt')
        old_text = open(known, encoding='utf-8').read() if os.path.exists(known) else ''
        was = {shape(x) for x in (bad_line(old_text) if callable(bad_line) else old_text.splitlines())}
        old_bad = bad_line(old_text) if callable(bad_line) else [x for x in old_text.splitlines() if re.search(bad_line, x)]
        old_bad = [x for x in old_bad if name != 'like' or x not in like_null(old_bad)]
        new_ones = [x for x in bad if shape(x) not in was]
        old_ones = [x for x in bad if shape(x) in was]
        ok = bool(result) and not new_ones and 'Traceback' not in text
        if not ok:
            failed.append(name)
        now_left.update(tickets_of_lines(name, bad))
        was_left.update(tickets_of_lines(name, old_bad))
        print('%s  %-22s %d lines NEW, %d NO TICKET, %d s. It says: %s' % ('PASS' if ok else 'FAIL', name, len(new_ones), len(old_ones), took, '; '.join(result) or text.strip()[-200:]))
        if named:
            print('        accepted %6d  B-383: only the row with NULL (%d of these lines are not on v1.62.23)' % (len(named), sum(shape(x) not in was for x in named)))
        for title, part in (('NEW', new_ones), ('NO TICKET', old_ones)):
            for x in part[:40]:
                print('        %s: %s' % (title, x[:220]))
            if len(part) > 40:
                print('        %s: %d more, see %s' % (title, len(part) - 40, os.path.join(out, name + '.txt')))

    records('types', ['compare_types.py', new], 'compare', 'compare')
    if old:
        for stop in ('checkpoint', 'kill'):
            records('upgrade-' + stop, ['compare_types.py', new], 'upgrade-' + stop, 'compare', {'B402_OLD_EXE': old, 'B402_OLD_STOP': stop})
    records('other-types', ['other_types.py', new], 'other', 'other')
    records('wires', ['wire_params.py', new], 'wire', 'wire')
    script('binary-frame', ['binary_frame.py', new], '^WRONG')
    script('not-in', ['not_in.py', new], not_in_lines)
    script('limits', ['limits.py', new], ' wrong +[1-9]|^WRONG')
    script('limit-after-delete', ['limit_after_delete.py', new], '^WRONG')
    script('select-vs-write', ['select_vs_write.py', new, os.path.join(out, 'select-vs-write')], '^WRONG')
    script('delete-by-id', ['delete_by_id.py', new], '^WRONG')
    script('join-subquery', ['join_subquery.py', new], '^WRONG')
    script('like', ['like_probe.py', new], '^WRONG')
    script('nested', ['nested_subquery.py', new], '^WRONG')
    print('\nFailures that no rule accepts, by the ticket that has to fix them')
    print('%-8s %-32s %10s %10s %10s' % ('ticket', 'kind', 'v1.62.23', 'now', 'upgraded'))
    for k in sorted(set(was_left) | set(now_left) | set(upgraded), key=lambda k: (k[0], KINDS.index(k[1]))):
        print('%-8s %-32s %10d %10d %10d' % (k + (was_left[k], now_left[k], upgraded[k])))
    print('\nRESULT: %s   %s' % ('FAIL: ' + ', '.join(failed) if failed else 'PASS', out))
    return 1 if failed else 0


if __name__ == '__main__':
    sys.exit(main())
