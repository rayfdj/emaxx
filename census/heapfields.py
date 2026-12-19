#!/usr/bin/env python3
"""heapfields.py [READINGS]: the census of struct fields, enum payloads and closure captures that hold
Lisp values in heap storage live across a call that can run Lisp or collect.

A field or payload holds Lisp values in heap storage when its type is a heap container (Vec, SmallVec,
VecDeque, a map or set, Box, Rc, Arc) of a type holding Lisp values (lispgraph's holds_lisp: Value, the
object handles, LispError, and the types made of them) and is not a RootedVec.  Such a field is live
across Lisp in a function of the call graph's Lisp set that reads or writes it -- `self.FIELD' in a
method of its type, or `x.FIELD' of a parameter or local declared with the type -- and makes a counted
call between the field's first and last mention; an enum payload is live across Lisp where a function
of the Lisp set matches the variant (`Type::Variant') and calls Lisp after.  A stored closure
(`Box::new (move |..|', `Rc::new (move |..|') whose body runs Lisp holds what it captures for as long as
it is stored: each is listed with the enclosing function's locals it names.  One line a site:

  file:line  KIND  Type.field  where@line  READING  note

READING is ROOTED, NOTHING BETWEEN, NO LISP VALUE, FIXED or HELD (with the reason), from READINGS
(tab-separated `KIND  Type.field  FUNCTION  READING  note'); a site not read is UNREAD.  What it cannot
see: a field reached through a path the source does not name with its type (a field of a field, an
element of a vector of the type), types built by macros, and closures stored by other means.
"""
import os
import re
import sys
import collections

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import lispgraph as G  # noqa: E402

READINGS = sys.argv[1] if len(sys.argv) > 1 else None
HEAP_C = re.compile(r'\b(?:Vec|SmallVec|smallvec::SmallVec|VecDeque|HashMap|HashSet|IndexMap|IndexSet|BTreeMap|'
                    r'BTreeSet|Box|Rc|Arc|BinaryHeap|LinkedHashMap)\s*<')


def heap_lisp(ty):
    ty = ' '.join(ty.split())
    if not ty or re.search(r'\bRootedVec\b', ty) or ty.startswith(('&', '*', 'fn(', 'Cell<*', 'PhantomData')):
        return False
    m = HEAP_C.search(ty)
    if not m:
        return False
    inner = ty[m.end():]
    return G.holds_lisp(inner)


def split_top(s, sep=','):
    out, depth, cur = [], 0, ''
    for c in s:
        if c in '<([{':
            depth += 1
        elif c in '>)]}':
            depth -= 1
        if c == sep and depth == 0:
            out.append(cur)
            cur = ''
        else:
            cur += c
    if cur.strip():
        out.append(cur)
    return out


# struct fields and enum payloads
FIELDS = []   # (file, line, kind, type, field/variant, fieldtype)
for rel, text in G.SOURCES.items():
    for m in re.finditer(r'\b(struct|enum)\s+([A-Z]\w*)\s*(<[^{;(]*?>)?\s*(where[^{;(]*)?([{(;])', text):
        if m.group(5) == ';':
            continue
        kind, name = m.group(1), m.group(2)
        open_c = m.group(5)
        close_c = '}' if open_c == '{' else ')'
        e = G.match_close(text, m.end() - 1, open_c, close_c)
        body = text[m.end():e]
        base = m.end()
        if kind == 'struct':
            if open_c == '(':
                for i, part in enumerate(split_top(body)):
                    ty = re.sub(r'^\s*pub(\([^)]*\))?\s+', '', part.strip())
                    if heap_lisp(ty):
                        FIELDS.append((rel, G.line_of(rel, base), 'field', name, str(i), ty))
            else:
                for fm in re.finditer(r'(?:^|,)\s*(?:#\[[^\]]*\]\s*)*(?:pub(?:\([^)]*\))?\s+)?([a-z_]\w*)\s*:', body):
                    fs = fm.end()
                    # the field's type: to the next top-level comma
                    depth, j = 0, fs
                    while j < len(body):
                        c = body[j]
                        if c in '<([{':
                            depth += 1
                        elif c in '>)]}':
                            if depth == 0:
                                break
                            depth -= 1
                        elif c == ',' and depth == 0:
                            break
                        j += 1
                    ty = body[fs:j]
                    if heap_lisp(ty):
                        FIELDS.append((rel, G.line_of(rel, base + fm.start(1)), 'field', name, fm.group(1), ty.strip()))
        else:
            for vm in re.finditer(r'(?:^|,)\s*(?:#\[[^\]]*\]\s*)*([A-Z]\w*)\s*([({])', body):
                vo = vm.start(2)
                ve = G.match_close(body, vo, vm.group(2), ')' if vm.group(2) == '(' else '}')
                payload = body[vo + 1:ve]
                if vm.group(2) == '{':
                    tys = [p.split(':', 1)[1] for p in split_top(payload) if ':' in p]
                else:
                    tys = split_top(payload)
                for ty in tys:
                    if heap_lisp(ty):
                        FIELDS.append((rel, G.line_of(rel, base + vm.start(1)), 'payload', name, vm.group(1), ty.strip()))
                        break

sites = []
by_type = collections.defaultdict(list)
for fd in FIELDS:
    by_type[fd[3]].append(fd)

for f in G.FNS:
    if id(f) not in G.LISP:
        continue
    text = G.SOURCES[f.file]
    lo, hi = f.body_start, f.end
    nested = [g for g in G.BY_FILE[f.file] if g is not f and lo < g.start < hi]

    def in_nested(pos):
        return any(g.start <= pos <= g.end for g in nested)
    lisp_calls = [c for c in G.FN_CALLS[id(f)] if not in_nested(c[0]) and G.counted(f, c, G.LISP)]
    if not lisp_calls:
        continue
    body = text[lo:hi]
    # names declared with a type of interest: self in a method, parameters, annotated locals
    holders = collections.defaultdict(set)   # type -> names
    if f.owner in by_type and re.search(r'\bself\b', f.params):
        holders[f.owner].add('self')
    for pname, pty in G.param_types(f.params).items() if hasattr(G, 'param_types') else []:
        for t in by_type:
            if re.search(r'\b%s\b' % t, pty):
                holders[t].add(pname)
    for lm in re.finditer(r'\blet\s+(?:mut\s+)?([a-z_]\w*)\s*(?::\s*([^=;]+?))?\s*=\s*([A-Z]\w*)?', body):
        t = (lm.group(2) or '').strip()
        cand = re.findall(r'\b([A-Z]\w*)\b', t) or ([lm.group(3)] if lm.group(3) else [])
        for c in cand:
            if c in by_type:
                holders[c].add(lm.group(1))
    for t, names in holders.items():
        for fd in by_type[t]:
            if fd[2] == 'field':
                pat = re.compile(r'\b(?:%s)\s*\.\s*%s\b' % ('|'.join(map(re.escape, names)), re.escape(fd[4])))
                ms = [lo + m.start() for m in pat.finditer(body) if not in_nested(lo + m.start())]
                if not ms:
                    continue
                first, last = ms[0], ms[-1]
                between = [c for c in lisp_calls if first < c[0] < last]
                if not between and len(ms) == 1:
                    # one mention: live across a call after it only when it is a borrow kept
                    continue
                if not between:
                    continue
                c = between[0]
                sites.append(('field', '%s.%s' % (t, fd[4]), fd[0], fd[1], f, c, len(between) - 1))
    for t in by_type:
        for fd in by_type[t]:
            if fd[2] != 'payload':
                continue
            pat = re.compile(r'\b%s\s*::\s*%s\b' % (re.escape(t), re.escape(fd[4])))
            ms = [lo + m.start() for m in pat.finditer(body) if not in_nested(lo + m.start())]
            if not ms:
                continue
            between = [c for c in lisp_calls if c[0] > ms[0]]
            if not between:
                continue
            c = between[0]
            sites.append(('payload', '%s::%s' % (t, fd[4]), fd[0], fd[1], f, c, len(between) - 1))

# stored closures that run Lisp
for f in G.FNS:
    text = G.SOURCES[f.file]
    lo, hi = f.body_start, f.end
    nested = [g for g in G.BY_FILE[f.file] if g is not f and lo < g.start < hi]
    body = text[lo:hi]
    n = 0
    for m in re.finditer(r'\b(Box|Rc|std::rc::Rc|Arc)\s*::\s*new\s*\(\s*(?:\{[^{}]*?)?move\s*\|', body):
        pos = lo + m.start()
        if any(g.start <= pos <= g.end for g in nested):
            continue
        close = G.match_close(text, lo + m.end() - len(m.group(0)) + m.group(0).index('('), '(', ')')
        cbody = text[pos:close]
        calls = [c for c in G.FN_CALLS[id(f)] if pos < c[0] < close]
        lisp = [c for c in calls if G.counted(f, c, G.LISP)]
        if not lisp:
            continue
        n += 1
        decl = set(re.findall(r'\blet\s+(?:mut\s+)?([a-z_]\w*)', text[lo:pos]))
        caps = sorted(x for x in decl if re.search(r'(?<![\w.])%s\b' % re.escape(x), cbody))
        sites.append(('closure', '%s#%d[%s]' % (f.name, n, ','.join(caps)), f.file, G.line_of(f.file, pos), f,
                      lisp[0], len(lisp) - 1))

readings = {}
if READINGS and os.path.exists(READINGS):
    for line in open(READINGS):
        line = line.rstrip('\n')
        if not line.strip() or line.startswith('#'):
            continue
        p = line.split('\t')
        if len(p) >= 4:
            readings[(p[0], p[1], p[2])] = (p[3], p[4] if len(p) > 4 else '')

counts = collections.Counter()
used = set()
seen = set()
out = []
for kind, what, file, line, f, c, more in sorted(sites, key=lambda s: (s[2], s[3], s[1], s[4].name)):
    key = (kind, what if kind != 'closure' else re.sub(r'\[.*', '', what), f.name)
    if (key, file) in seen:
        continue
    seen.add((key, file))
    r = readings.get(key) or readings.get((kind, what, '*'))
    if r:
        used.add(key if key in readings else (kind, what, '*'))
    reading, note = r if r else ('UNREAD', '')
    counts[reading] += 1
    out.append('%s:%d  %s  %s  in %s (%s:%d) across %s@%d(+%d)  %s  %s' % (
        file, line, kind, what, f.name, f.file, G.line_of(f.file, f.start), c[1], G.line_of(f.file, c[0]),
        more, reading, note))
for o in out:
    print(o)
print()
print('# fields and payloads holding Lisp values in heap storage: %d' % len(FIELDS))
print('# counts: %d sites; %s' % (len(out), ', '.join('%s %d' % kv for kv in sorted(counts.items()))))
stale = [k for k in readings if k not in used]
print('# readings matching no site: %d' % len(stale))
for k in stale:
    print('#   %s' % '\t'.join(k))
