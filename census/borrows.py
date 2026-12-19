#!/usr/bin/env python3
"""borrows.py [READINGS]: the census of RefCell borrow guards held across a call that can run Lisp.

A guard is
  - a local bound to a borrow (`let g = x.borrow_mut();', `let Ok(g) = x.try_borrow_mut() else',
    `if let Ok(g) = x.try_borrow()', or to a call of a function whose return type is a Ref or RefMut,
    such as get_buffer_by_id_mut): it lives to its `drop (g)' or to the end of its block (a guard is
    dropped at the end of its scope, not at its last use, and shadowing does not drop it);
  - a temporary borrow inside a statement (`x.borrow_mut().push (f (interp))'): it lives to the end of
    the statement, through the whole `match' of a scrutinee, the `then' block of an `if let', the body
    of a `for' or `while let', and only to the end of the condition of a plain `if' or `while';
  - the borrow of a thread-local's `with_borrow' or `with_borrow_mut', held for its closure's body.
A site is a guard live across a call that can run Lisp or collect, by the call graph of lispgraph.py
(heapvals.py's).  One line a site:

  file:line  KIND NAME  receiver  call@line(+more) in FUNCTION  READING  note

READING is HELD BY DESIGN, FIXED, NOTHING BETWEEN (the call found runs no Lisp where the guard is
live: the graph merges methods by name, or the call is on a path the guard does not reach) or NO LISP
(the call cannot run Lisp at all), from READINGS (lines `FILE FUNCTION KEY READING note', KEY the
site's NAME, or its receiver for a temporary, with `#N' for the Nth such site of the function); a site
not read is UNREAD.  What it cannot see: guards moved into a struct or returned to the caller (the
caller's local is listed when it is a guard by its callee's return type), guards behind closures
stored and run later, and borrows through macros.
"""
import os
import re
import sys
import collections

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import lispgraph as G  # noqa: E402

READINGS = sys.argv[1] if len(sys.argv) > 1 else None

BORROW = r'\.\s*(?:try_borrow_mut|try_borrow|borrow_mut|borrow)\s*\(\s*\)'
BORROW_RE = re.compile(BORROW)
WITH_RE = re.compile(r'\.\s*(with_borrow_mut|with_borrow)\s*\(')
GUARD_FNS = set(f.name for f in G.FNS if re.search(r'\b(?:Ref|RefMut)\s*<', f.ret))


def flatten_parens(t):
    """T with the contents of balanced parentheses removed."""
    out, depth = [], 0
    for c in t:
        if c == '(':
            if depth == 0:
                out.append('(')
            depth += 1
        elif c == ')':
            depth -= 1
            if depth == 0:
                out.append(')')
        elif depth == 0:
            out.append(c)
    return ''.join(out)


def guard_suffix(rest):
    """Whether REST, after a borrow, keeps the guard itself: `?', `.ok()', `.unwrap()', `.expect(..)',
    `.map_err(..)', in any chain, then nothing or an `else' block."""
    if rest.lstrip().startswith((')', ']', ',')):
        return False
    rest = flatten_parens(rest)
    rest = re.split(r'\belse\b', rest)[0]
    return re.fullmatch(r'\s*((\?|\.\s*(ok|unwrap|expect|map_err)\s*\(\))\s*)*', rest) is not None


def receiver(text, pos):
    """The expression a borrow at POS is called on, shortened."""
    j = pos
    depth = 0
    while j > 0:
        c = text[j - 1]
        if c in ')]':
            depth += 1
        elif c in '([':
            if depth == 0:
                break
            depth -= 1
        elif depth == 0 and not (c.isalnum() or c in '_.:&*' or c == '!'):
            break
        j -= 1
    return ' '.join(text[j:pos].split())[-60:] or '?'


def stmt_start(text, pos, lo):
    """The start of the statement holding POS: after the last `;', `{' or `}' at its depth."""
    depth = 0
    i = pos - 1
    while i > lo:
        c = text[i]
        if c in ')]':
            depth += 1
        elif c in '([':
            if depth == 0:
                return i + 1
            depth -= 1
        elif c == '}':
            if depth == 0:
                return i + 1
            # a block inside the statement: skip it
            k = i
            d = 0
            while k > lo:
                if text[k] == '}':
                    d += 1
                elif text[k] == '{':
                    d -= 1
                    if d == 0:
                        break
                k -= 1
            i = k
        elif c == '{' and depth == 0:
            return i + 1
        elif c == ';' and depth == 0:
            return i + 1
        i -= 1
    return lo + 1


def block_after(text, pos, hi):
    """The index of the `{' that opens the block of a statement head starting at POS, and its close."""
    depth = 0
    i = pos
    while i < hi:
        c = text[i]
        if c in '([':
            depth += 1
        elif c in ')]':
            depth -= 1
        elif c == '{' and depth == 0:
            return i, G.match_close(text, i, '{', '}')
        elif c == ';' and depth == 0:
            return None
        i += 1
    return None


def operand_bounds(text, a, b):
    """The operands of the lazy boolean chain between A and B, split at `&&' and `||' at depth 0."""
    out = []
    depth = 0
    start = a
    i = a
    while i < b:
        c = text[i]
        if c in '([{':
            depth += 1
        elif c in ')]}':
            depth -= 1
        elif depth == 0 and text[i:i + 2] in ('&&', '||'):
            out.append((start, i))
            start = i + 2
            i += 1
        i += 1
    out.append((start, b))
    return out


def temp_scope_end(text, bpos, lo, hi):
    s = stmt_start(text, bpos, lo)
    head = text[s:bpos].lstrip()
    hs = s + (len(text[s:bpos]) - len(head))
    m = re.match(r'(else\s+)?(if\s+let|while\s+let|if|while|match|for)\b', head)
    if m:
        kind = m.group(2)
        blk = block_after(text, hs, hi)
        if blk:
            open_b, close_b = blk
            if bpos < open_b:
                if kind in ('if', 'while', 'if let', 'while let'):
                    # each operand of `&&' or `||' is a temporary scope of its
                    # own, unless it is a `let' (its scrutinee lasts through
                    # the body)
                    ops = operand_bounds(text, hs + len(m.group(0)), open_b)
                    for a, b in ops:
                        if a <= bpos < b:
                            if re.match(r'\s*let\b', text[a:b]):
                                return close_b
                            if len(ops) > 1 or kind in ('if', 'while'):
                                return b
                    if kind in ('if', 'while'):
                        return open_b
                return close_b
    # an ordinary statement, or a tail expression: to the `;' or the block's end
    return G.stmt_end(text, bpos, hi)


def guard_scope_end(text, pos, name, hi):
    end = G.enclosing_block_end(text, pos, pos, hi)
    m = re.search(r'\bdrop\s*\(\s*' + re.escape(name) + r'\s*\)', text[pos:end])
    if m:
        return pos + m.start()
    return end


sites = []
for f in G.FNS:
    text = G.SOURCES[f.file]
    lo, hi = f.body_start, f.end
    nested = [g for g in G.BY_FILE[f.file] if g is not f and lo < g.start < hi]

    def in_nested(pos):
        return any(g.start <= pos <= g.end for g in nested)
    calls = [c for c in G.FN_CALLS[id(f)] if not in_nested(c[0])]
    lisp_calls = [c for c in calls if G.counted(f, c, G.LISP)]
    if not lisp_calls:
        continue
    body = text[lo:hi]
    guard_inits = set()
    found = []
    # locals bound to a guard
    for m in re.finditer(r'\b(?:if\s+|while\s+)?let\s+(?:(?:Ok|Some)\s*\(\s*)?(?:mut\s+)?([a-z_]\w*)\s*\)?\s*(?::[^=;]+)?=(?!=)', body):
        pos = lo + m.start()
        if in_nested(pos):
            continue
        name = m.group(1)
        init_end = G.stmt_end(text, lo + m.end(), hi)
        init = text[lo + m.end():init_end]
        brace = init.find('{')
        if m.group(0).startswith(('if', 'while')) and brace >= 0:
            init = init[:brace]
        init_s = init.strip()
        bm = None
        for mm in BORROW_RE.finditer(init):
            bm = mm
        is_guard = False
        if bm and guard_suffix(init[bm.end():]):
            is_guard = True
            bpos = lo + m.end() + bm.start()
            guard_inits.add(bpos)
            recv = receiver(text, bpos)
        else:
            cm = re.match(r'\s*(?:[\w:]+\s*\.\s*)*([a-z_]\w*)\s*\(', init)
            if cm and cm.group(1) in GUARD_FNS and not BORROW_RE.search(init):
                ce = G.match_close(init, cm.end() - 1, '(', ')')
                rest = init[ce + 1:]
                if re.fullmatch(r'\s*(\?|\.unwrap\(\)|\.expect\([^()]*\))?\s*(else\b.*)?', rest, re.S):
                    is_guard = True
                    recv = cm.group(1) + '()'
        if not is_guard:
            continue
        if m.group(0).startswith(('if', 'while')):
            blk = block_after(text, pos, hi)
            if not blk:
                continue
            start, end = blk[0], blk[1]
        else:
            start, end = init_end, guard_scope_end(text, init_end, name, hi)
        found.append(('local', name, recv, pos, start, end))
    # temporaries
    for mm in BORROW_RE.finditer(body):
        bpos = lo + mm.start()
        if in_nested(bpos) or bpos in guard_inits:
            continue
        end = temp_scope_end(text, bpos, lo, hi)
        found.append(('temp', '-', receiver(text, bpos) + text[bpos:lo + mm.end()].replace(' ', ''), bpos, lo + mm.end(), end))
    # with_borrow closures
    for mm in WITH_RE.finditer(body):
        bpos = lo + mm.start()
        if in_nested(bpos):
            continue
        close = G.match_close(text, lo + mm.end() - 1, '(', ')')
        found.append(('with', '-', receiver(text, bpos) + '.' + mm.group(1), bpos, lo + mm.end(), close))
    ordinal = collections.Counter()
    for kind, name, recv, pos, start, end in sorted(found, key=lambda x: x[3]):
        key = name if kind == 'local' else recv
        ordinal[key] += 1
        between = [c for c in lisp_calls if start <= c[0] < end]
        if not between:
            continue
        c = between[0]
        k = key if ordinal[key] == 1 else '%s#%d' % (key, ordinal[key])
        sites.append((f.file, G.line_of(f.file, pos), kind, name, recv, c[1], G.line_of(f.file, c[0]),
                      len(between) - 1, f.name, k))

readings = {}
if READINGS and os.path.exists(READINGS):
    for line in open(READINGS):
        line = line.rstrip('\n')
        if not line.strip() or line.startswith('#'):
            continue
        parts = line.split('\t')
        if len(parts) >= 4:
            readings[(parts[0], parts[1], parts[2])] = (parts[3], parts[4] if len(parts) > 4 else '')

counts = collections.Counter()
used = set()
for s in sorted(sites):
    r = readings.get((s[0], s[8], s[9]))
    if r:
        used.add((s[0], s[8], s[9]))
    reading, note = r if r else ('UNREAD', '')
    counts[reading] += 1
    print('%s:%d  %s %s  %s  %s@%d(+%d) in %s  [%s]  %s  %s' % (s[0], s[1], s[2], s[3], s[4], s[5], s[6], s[7],
                                                         s[8], s[9], reading, note))
print()
stale = [k for k in readings if k not in used]
print('# counts: %d sites; %s' % (len(sites), ', '.join('%s %d' % kv for kv in sorted(counts.items()))))
print('# readings matching no site (stale or fixed away): %d' % len(stale))
for k in sorted(stale):
    print('#   %s %s %s  %s  %s' % (k + readings[k]))
print('# the call graph: %d functions, %d of them can run Lisp or collect; %d functions return a Ref or RefMut'
      % (len(G.FNS), len(G.LISP), len(GUARD_FNS)))
