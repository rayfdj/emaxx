#!/usr/bin/env python3
"""lispgraph.py: the source tables and the call graph of heapvals.py (round E2's census tool), shared by
borrows.py and heapfields.py: the functions of src/ (tests left out), the types holding Lisp values, and
the set LISP of functions that can run Lisp or collect, built by name to a fixpoint from heapvals.py's
seeds (see heapvals.py's docstring for what it counts and what it cannot see).  Copied from heapvals.py of
19 Dec (its lines from ROOT to RET), so the three tools read one graph.  CENSUS_ROOT names the tree."""
import os
import re
import sys
import collections
ROOT = os.environ.get('CENSUS_ROOT', '/home/user/emaxx-e3')
READINGS = None
SRC = os.path.join(ROOT, 'src')


def strip(text):
    """Comments, strings and char literals blanked, lines kept."""
    out = []
    i, n = 0, len(text)
    while i < n:
        c = text[i]
        if c == '/' and i + 1 < n and text[i + 1] == '/':
            j = text.find('\n', i)
            j = n if j < 0 else j
            out.append(' ' * (j - i))
            i = j
        elif c == '/' and i + 1 < n and text[i + 1] == '*':
            depth, j = 1, i + 2
            while j < n and depth:
                if text.startswith('/*', j):
                    depth += 1
                    j += 2
                elif text.startswith('*/', j):
                    depth -= 1
                    j += 2
                else:
                    j += 1
            out.append(re.sub(r'[^\n]', ' ', text[i:j]))
            i = j
        elif c == 'r' and re.match(r'r#*"', text[i:i + 10]) and (i == 0 or not (text[i - 1].isalnum() or text[i - 1] == '_')):
            m = re.match(r'r(#*)"', text[i:])
            hashes = m.group(1)
            end = text.find('"' + hashes, i + len(m.group(0)))
            end = n if end < 0 else end + 1 + len(hashes)
            out.append('""' + re.sub(r'[^\n]', ' ', text[i + 2:end]))
            i = end
        elif c == '"':
            j = i + 1
            while j < n and text[j] != '"':
                j += 2 if text[j] == '\\' else 1
            out.append('"' + re.sub(r'[^\n]', ' ', text[i + 1:j]) + '"')
            i = j + 1
        elif c == "'":
            m = re.match(r"'(\\(x[0-9a-fA-F]{2}|u\{[0-9a-fA-F]+\}|.)|[^\\'])'", text[i:i + 14])
            if m:
                out.append("' '" + ' ' * (len(m.group(0)) - 3))
                i += len(m.group(0))
            else:
                out.append(c)
                i += 1
        else:
            out.append(c)
            i += 1
    return ''.join(out)


def match_close(text, i, open_c, close_c):
    depth = 0
    n = len(text)
    while i < n:
        c = text[i]
        if c == open_c:
            depth += 1
        elif c == close_c:
            depth -= 1
            if depth == 0:
                return i
        i += 1
    return n - 1


def blank_cfg_test(text):
    for m in reversed(list(re.finditer(r'#\[cfg\(test\)\]', text))):
        j = m.end()
        k = text.find('{', j)
        semi = text.find(';', j)
        if k < 0 or (0 <= semi < k):
            continue
        e = match_close(text, k, '{', '}')
        text = text[:m.start()] + re.sub(r'[^\n]', ' ', text[m.start():e + 1]) + text[e + 1:]
    return text


TEST_MODS = set()
for d, _, fs in os.walk(SRC):
    for f in fs:
        if f.endswith('.rs'):
            t = open(os.path.join(d, f), encoding='utf-8', errors='replace').read()
            base = d if f in ('mod.rs', 'lib.rs', 'main.rs') else os.path.join(d, f[:-3])
            for m in re.finditer(r'#\[cfg\(test\)\]\s*(?:pub(?:\([^)]*\))?\s+)?mod\s+(\w+)\s*;', t):
                TEST_MODS.add(os.path.join(base, m.group(1) + '.rs'))
                TEST_MODS.add(os.path.join(base, m.group(1)) + '/')


def files():
    for d, _, fs in os.walk(SRC):
        for f in fs:
            p = os.path.join(d, f)
            rel = os.path.relpath(p, ROOT)
            if not f.endswith('.rs') or p in TEST_MODS or any(p.startswith(t) for t in TEST_MODS if t.endswith('/')):
                continue
            if '/tests/' in rel or rel == 'src/anti_cheat.rs' or f in ('tests.rs', 'test_support.rs') or f.endswith('_tests.rs') \
                    or 'compat_runtime_tests' in rel or 'aarch64_apple_darwin' in f or rel.startswith('src/bin/'):
                continue
            yield rel, p


Fn = collections.namedtuple('Fn', 'file name start end params ret body_start sig owner')

IMPL_RE = re.compile(r'\bimpl\b\s*(<[^{]*?>)?\s*([^{;]*?)\s*(where[^{]*)?\{')


def impl_blocks(text):
    out = []
    for m in IMPL_RE.finditer(text):
        head = m.group(2)
        if ' for ' in ' ' + head + ' ':
            head = re.split(r'\bfor\b', head)[-1]
        head = re.sub(r'<.*', '', head.strip())
        name = head.split('::')[-1].strip().lstrip('&').strip()
        e = match_close(text, m.end() - 1, '{', '}')
        out.append((m.start(), e, name))
    return out

LINE_STARTS = {}


def line_of(rel, pos):
    import bisect
    return bisect.bisect_right(LINE_STARTS[rel], pos)


SOURCES = {}
FNS = []
for rel, p in files():
    raw = open(p, encoding='utf-8', errors='replace').read()
    text = blank_cfg_test(strip(raw))
    SOURCES[rel] = text
    LINE_STARTS[rel] = [0] + [m.end() for m in re.finditer('\n', text)]
    impls = impl_blocks(text)
    for m in re.finditer(r'\bfn\s+([A-Za-z_]\w*)', text):
        name = m.group(1)
        j = m.end()
        # generics
        if j < len(text) and text[j] == '<':
            depth = 0
            while j < len(text):
                if text[j] == '<':
                    depth += 1
                elif text[j] == '>' and text[j - 1] != '-':
                    depth -= 1
                    if depth == 0:
                        j += 1
                        break
                j += 1
        k = text.find('(', j)
        if k < 0:
            continue
        pe = match_close(text, k, '(', ')')
        params = text[k + 1:pe]
        q = pe + 1
        while q < len(text) and text[q] not in '{;':
            q += 1
        if q >= len(text) or text[q] == ';':
            continue
        sig = text[pe + 1:q]
        ret = ''
        if '->' in sig:
            ret = sig.split('->', 1)[1].split(' where ')[0].strip()
        e = match_close(text, q, '{', '}')
        owner = None
        for a, b, t in impls:
            if a < m.start() < b:
                owner = t
        FNS.append(Fn(rel, name, m.start(), e, params, ret, q, sig, owner))

BY_FILE = collections.defaultdict(list)
for f in FNS:
    BY_FILE[f.file].append(f)
FN_NAMES = collections.defaultdict(list)
for f in FNS:
    FN_NAMES[f.name].append(f)

# ---- types holding Lisp values -------------------------------------------
TYPEDEFS = {}
for rel, text in SOURCES.items():
    for m in re.finditer(r'\b(struct|enum|union)\s+([A-Z]\w*)\s*(<[^{;(]*?>)?\s*(where[^{;(]*)?([{(;])', text):
        if m.group(5) == ';':
            continue
        open_c = m.group(5)
        e = match_close(text, m.end() - 1, open_c, '}' if open_c == '{' else ')')
        TYPEDEFS.setdefault(m.group(2), []).append(text[m.end():e])
    for m in re.finditer(r'\btype\s+([A-Z]\w*)\s*(<[^=;]*>)?\s*=\s*([^;]*);', text):
        TYPEDEFS.setdefault(m.group(1), []).append(m.group(3))

SEED_HOLDS = {'Value', 'SymbolName', 'SharedCons', 'ConsRef', 'SymbolRef', 'StringObjectRef', 'VectorRef',
              'VectorlikeRef', 'ClosureRef', 'FloatRef', 'BufferRef', 'MarkerRef', 'FrameRef', 'TerminalRef',
              'ObarrayRef', 'FinalizerRef', 'LispError', 'EnvFrame'}
HOLDS = set(SEED_HOLDS)
changed = True
while changed:
    changed = False
    for t, bodies in TYPEDEFS.items():
        if t in HOLDS:
            continue
        if any(set(re.findall(r'\b[A-Z]\w*', b)) & HOLDS for b in bodies):
            HOLDS.add(t)
            changed = True

CONTAINERS = r'(?:Vec|SmallVec|smallvec::SmallVec|Box|VecDeque|HashMap|HashSet|IndexMap|IndexSet|BTreeMap|BTreeSet|Rc|Arc|LinkedHashMap|BinaryHeap)'
ROOTED_TYPES = {'RootedVec', 'Env'}


def holds_lisp(ty):
    return bool(set(re.findall(r'\b[A-Z]\w*', ty)) & HOLDS)


# heap holders: types whose definition keeps Lisp values in heap storage
HEAP = {'LispError'}


def heap_type(ty):
    """Whether TY keeps Lisp values in heap storage (not counting rooted)."""
    ty = ty.strip()
    if not ty:
        return False
    for m in re.finditer(CONTAINERS + r'\s*<', ty):
        start = m.end() - 1
        e = match_close(ty, start, '<', '>')
        if holds_lisp(ty[start:e + 1]):
            return True
    if set(re.findall(r'\b[A-Z]\w*', ty)) & HEAP:
        return True
    return False


changed = True
while changed:
    changed = False
    for t, bodies in TYPEDEFS.items():
        if t in HEAP or t in ROOTED_TYPES or t.endswith('Ref') or t in SEED_HOLDS or t in ('Interpreter', 'InterpreterState', 'Kind'):
            continue
        if any(heap_type(b) for b in bodies):
            HEAP.add(t)
            changed = True

# ---- the call graph --------------------------------------------------------
SEEDS = {
    'eval', 'eval_sub', 'eval_nested', 'eval_inner', 'eval_form', 'eval_cons', 'eval_call', 'eval_sub_general',
    'progn_list', 'funcall', 'funcall_value', 'call_function', 'call_function_value', 'call_function_value_named',
    'call_function_value_inner', 'call_function_vector', 'call_function_inline', 'call_lisp', 'call_lisp_one',
    'call_lisp_function', 'apply', 'apply_lambda', 'run_hook', 'run_hooks', 'run_hook_with_args',
    'run_hooks_dispatch', 'run_hooks_bound', 'signal_or_quit', 'maybe_gc', 'maybe_quit', 'garbage_collect_now',
    'garbage_collect_now_impl', 'garbage_collect_now_below_top', 'collect_garbage',
    'notify_variable_watchers', 'notify_variable_watchers_symbol', 'unbind_to', 'unbind_to_carrying',
    'unbind_to_with_error', 'execute_bytecode_funcall_body', 'exec_byte_code', 'call0', 'call1', 'call2', 'call3',
    'plain_native_funcall', 'invoke_native_funcall', 'call_word_target', 'funcall_with_delayed_message',
}
INTERP = {'self', 'interp', 'interpreter', 'editor', 'state', 'active', 'runtime', 'it', 'ctx', 'cx', 'context',
          'outer', 'inner', 'this', 'machine', 'vm'}
STD_METHODS = {
    'push', 'pop', 'get', 'get_mut', 'set', 'insert', 'remove', 'len', 'is_empty', 'iter', 'iter_mut', 'clone',
    'take', 'replace', 'map', 'and_then', 'unwrap', 'expect', 'extend', 'contains', 'contains_key', 'borrow',
    'borrow_mut', 'with', 'first', 'last', 'truncate', 'clear', 'drain', 'retain', 'entry', 'or_insert', 'swap',
    'sort', 'sort_by', 'find', 'filter', 'any', 'all', 'collect', 'into_iter', 'next', 'cmp', 'eq', 'ne',
    'as_ref', 'as_mut', 'to_vec', 'split', 'join', 'write', 'read', 'flush', 'call', 'apply', 'run', 'from',
    'into', 'new', 'default', 'fmt', 'hash', 'drop', 'deref', 'index', 'try_from', 'parse', 'lock', 'send',
    'recv', 'wait', 'notify', 'update', 'step', 'resize', 'copy_from_slice', 'fill', 'mark', 'visit', 'walk',
}
CALL_RE = re.compile(r'(?:(\b[A-Za-z_]\w*|\))\s*(\.|::)\s*)?\b([a-z_][A-Za-z0-9_]*)\s*(?:::\s*<[^()]*?>\s*)?\(')
KEYWORDS = {'if', 'while', 'for', 'match', 'return', 'loop', 'fn', 'let', 'in', 'as', 'move', 'Some', 'Ok', 'Err',
            'unsafe', 'where', 'impl', 'mut', 'ref', 'else', 'break', 'continue', 'pub', 'crate', 'super', 'use',
            'mod', 'dyn', 'box', 'await', 'async', 'const', 'static', 'struct', 'enum', 'type', 'trait'}


def calls_in(text, base):
    """(pos, name, kind, receiver, args) for each call in TEXT."""
    for m in CALL_RE.finditer(text):
        name = m.group(3)
        if name in KEYWORDS:
            continue
        # skip macros (name!) and definitions (fn name)
        if text[max(0, m.start(3) - 3):m.start(3)].endswith('fn '):
            continue
        sep = m.group(2)
        recv = m.group(1)
        kind = 'method' if sep == '.' else ('path' if sep == '::' else 'free')
        po = m.end() - 1
        pe = match_close(text, po, '(', ')')
        yield base + m.start(3), name, kind, recv, text[po + 1:pe], base + pe


INTERP_ARG = re.compile(r'(?<![\w.])(?:&mut\s+\*?|&\s*|\*)?(' + '|'.join(sorted(INTERP | {'env'})) + r')\b(?!\s*\.)')


FN_BY_OWNER = collections.defaultdict(list)
FREE_BY_NAME = collections.defaultdict(list)
METHODS_BY_NAME = collections.defaultdict(list)
for f in FNS:
    if f.owner:
        FN_BY_OWNER[(f.owner, f.name)].append(f)
        METHODS_BY_NAME[f.name].append(f)
    else:
        FREE_BY_NAME[f.name].append(f)
INTERP_TYPES = ('Interpreter', 'InterpreterState')
CLOSURE_ARG = re.compile(r'(?<![\w.])(?:&mut\s+\*?|&\s*|\*)?(self|interp|interpreter|editor|env|active)\b(?!\s*\.)')
INTERP_RECV = {'self', 'interp', 'interpreter', 'editor'}


def resolve(f, name, kind, recv):
    if kind == 'path':
        if recv == 'Self':
            return FN_BY_OWNER.get((f.owner, name), []) if f.owner else []
        if recv and recv[0].isupper():
            return FN_BY_OWNER.get((recv, name), [])
        if recv in ('crate', 'super', 'self') or recv is None or recv == ')':
            return FREE_BY_NAME[name]
        return [g for g in FREE_BY_NAME[name] if '/%s.rs' % recv in g.file or '/%s/' % recv in g.file]
    if kind == 'free':
        same = [g for g in FREE_BY_NAME[name] if g.file == f.file]
        return same or FREE_BY_NAME[name]
    if recv == 'self' and f.owner:
        c = FN_BY_OWNER.get((f.owner, name))
        if c:
            return c
    if recv in INTERP_RECV:
        c = [g for t in INTERP_TYPES for g in FN_BY_OWNER.get((t, name), [])]
        if c:
            return c
    return METHODS_BY_NAME[name]


def counted(f, call, lisp):
    _, name, kind, recv, args, _ = call
    cands = resolve(f, name, kind, recv)
    if cands:
        if not any(id(g) in lisp for g in cands):
            return False
        if kind == 'method' and recv not in INTERP_RECV:
            if name in STD_METHODS:
                return False
            return recv in INTERP or bool(INTERP_ARG.search(args))
        return True
    if kind == 'free' and name not in FN_NAMES and CLOSURE_ARG.search(args):
        return True  # a closure or function pointer called with the interpreter
    return False


LISP = set(id(f) for f in FNS if f.name in SEEDS and (f.owner in INTERP_TYPES or f.owner is None))
FN_CALLS = {}
for f in FNS:
    text = SOURCES[f.file][f.body_start:f.end + 1]
    FN_CALLS[id(f)] = list(calls_in(text, f.body_start))
changed = True
while changed:
    changed = False
    for f in FNS:
        if id(f) in LISP:
            continue
        for call in FN_CALLS[id(f)]:
            if counted(f, call, LISP):
                LISP.add(id(f))
                changed = True
                break
LISP_NAMES = set(f.name for f in FNS if id(f) in LISP)

# rooting calls: those that root an argument across the Lisp they run
# (the root registry's entry and the unbinding that carries its result)
ROOTING = {'with_lisp_stack_roots', 'unbind_to_carrying', 'unbind_to_with_error'}
ROOTING |= set(f.name for f in FNS if f.name.endswith('_carrying') and any(c[1] in ROOTING for c in FN_CALLS[id(f)]))

# return types by name
RET = collections.defaultdict(set)
for f in FNS:
    if f.ret:
        RET[f.name].add(f.ret)



def enclosing_block_end(text, pos, lo, hi):
    depth = 0
    i = pos
    while i < hi:
        c = text[i]
        if c == '{':
            depth += 1
        elif c == '}':
            if depth == 0:
                return i
            depth -= 1
        i += 1
    return hi


def stmt_end(text, pos, hi):
    depth = 0
    i = pos
    while i < hi:
        c = text[i]
        if c in '([{':
            depth += 1
        elif c in ')]}':
            depth -= 1
            if depth < 0:
                return i
        elif c == ';' and depth == 0:
            return i
        i += 1
    return hi


def param_types(params):
    out = {}
    depth = 0
    cur = ''
    parts = []
    for c in params:
        if c in '<([':
            depth += 1
        elif c in '>)]':
            depth -= 1
        if c == ',' and depth == 0:
            parts.append(cur)
            cur = ''
        else:
            cur += c
    parts.append(cur)
    for p in parts:
        m = re.match(r'\s*(?:mut\s+)?([a-z_]\w*)\s*:\s*(.*)$', p, re.S)
        if m:
            out[m.group(1)] = ' '.join(m.group(2).split())
    return out
