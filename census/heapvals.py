#!/usr/bin/env python3
"""heapvals.py ROOT [READINGS]: the census of values held in heap storage across Lisp.

Lists every local (a `let' binding, a by-value parameter, an `Err(e)' binding)
of a heap type whose elements hold Lisp values -- Vec, SmallVec, Box,
VecDeque, HashMap/IndexMap/BTreeMap, Rc, LispError (a Box), and structs,
enums or tuples holding these -- that is live across a call that can run
Lisp or collect.  Then the statics and thread-locals of types holding Lisp
values.  One line a site:

  file:line  local  type  call@line  READING  note

READING is taken from READINGS (a file of `file:line local READING note'
lines written by hand) when it has the site, else the rule's own reading
(ROOTED for a RootedVec, or a local handed to a rooting call around every
call found), else `UNREAD'.

The call graph is built from the source by name:
  - the seeds are the evaluator, funcall/apply/call*, the hooks, signal and
    the error machinery, the watchers, unbinding and the collector;
  - a function whose body makes a counted call to a function of the set
    joins it, to a fixpoint;
  - a call is counted when its name is in the set and it is a path or free
    call, or a method call on the interpreter (self, interp, ...) or with
    the interpreter or `env' among its arguments; a call of a name that is
    no function anywhere (a closure or a function pointer) with the
    interpreter or `env' among its arguments is counted too.
What it cannot see: functions are merged by name (methods of one name are
one node); calls made in a Drop; Lisp run by an object a callee stores and
another caller runs; types the source does not write (a local's type is
read from its annotation, its initializer, the return type of the function
by name that makes it, or, for an empty vector, the values pushed into it);
macros' bodies; shadowing beyond a later `let' of the same name; values held
behind raw pointers (the stack's scan reads those) and locals moved into a
struct that is itself a local (the struct is listed when its type is).
"""
import os
import re
import sys
import collections

ROOT = sys.argv[1] if len(sys.argv) > 1 else '/home/user/emaxx-e2'
READINGS = sys.argv[2] if len(sys.argv) > 2 else None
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

VALUE_HINT = re.compile(r'\bValue\b|\bLispError\b|\.car\b|\.cdr\b|\bcons\b|\beval\b|\bfuncall|\bsymbol\b|'
                        r'\bSymbolName\b|\bvalue\b|\bval\b|\bform\b|\barg\b|\bobject\b|\belement\b')


def strip_wrappers(ty):
    ty = ty.strip()
    ty = re.sub(r'^impl\s+', '', ty)
    return ty


AMBIGUOUS = []


def result_ok(ty):
    m = re.match(r'\s*(?:std::result::)?Result\s*<', ty)
    if not m:
        return ty
    inner = ty[m.end():]
    depth = 0
    for i, c in enumerate(inner):
        if c in '<([':
            depth += 1
        elif c in '>)]':
            if depth == 0:
                return inner[:i].strip()
            depth -= 1
        elif c == ',' and depth == 0:
            return inner[:i].strip()
    return ty


def infer_type(init, fn_text, local, local_types, after, f=None):
    init = init.strip()
    m = re.match(r'(?:std::)?(?:vec::)?vec!\s*\[', init)
    if m or re.match(r'(?:std::vec::)?Vec(?:::<[^>]*>)?::(new|with_capacity)\b', init):
        el = elem_of_pushes(fn_text, local, local_types, after, init)
        return 'Vec<%s>' % el
    for c in ('SmallVec', 'VecDeque', 'HashMap', 'IndexMap', 'BTreeMap', 'HashSet', 'IndexSet', 'LinkedHashMap'):
        if re.match(r'(?:[\w:]*::)?' + c + r'\b', init) or (c == 'SmallVec' and init.startswith('smallvec!')):
            g = re.match(r'(?:[\w:]*::)?' + c + r'\s*::\s*<(.*?)>\s*::', init)
            if g:
                return '%s<%s>' % (c, g.group(1))
            el = elem_of_pushes(fn_text, local, local_types, after, init)
            return '%s<%s>' % (c, el)
    if re.match(r'(crate::lisp::alloc::)?RootedVec\b|(crate::lisp::alloc::)?RootedVec::', init):
        return 'RootedVec<?>'
    m = re.search(r'\.collect\s*::\s*<(.*)>\s*\(\s*\)\s*\??\s*$', init)
    if m:
        ty = m.group(1)
        if '_' in re.findall(r'[\w_]+', ty):
            el = elem_of_pushes(fn_text, local, local_types, after, init)
            ty = ty.replace('_', el)
        return ty
    m = re.match(r'Box::new\s*\((.*)\)\s*$', init, re.S)
    if m:
        inner = m.group(1).strip()
        return 'Box<%s>' % ('Value' if VALUE_HINT.search(inner) else '?')
    m = re.match(r'([A-Z]\w*)\s*\{', init)
    if m:
        return m.group(1)
    m = re.match(r'(?:Self|([A-Z]\w*))\s*::\s*(new|from\w*|with\w*)\b', init)
    if m and m.group(1):
        return m.group(1)
    # the call that makes the value: its callee resolved, its return type
    name = None
    for c in CALL_RE.finditer(init):
        pe = match_close(init, c.end() - 1, '(', ')')
        rest = init[pe + 1:].strip()
        if rest in ('', '?') or re.fullmatch(r'\?*(\.\s*(unwrap|expect|clone|to_owned)\s*\([^()]*\))*\??', rest):
            name = c.group(3)
            sep = c.group(2)
            kind = 'method' if sep == '.' else ('path' if sep == '::' else 'free')
            cands = resolve(f, name, kind, c.group(1)) if f else FN_NAMES.get(name, [])
            break
    if name:
        rets = set(re.sub(r'\bSelf\b', g.owner or 'Self', g.ret) for g in cands if g.ret)
        if rets:
            heap = [r for r in rets if heap_type(r)]
            q = bool(re.search(r'\?\s*$', init))
            if q:
                rets = set(result_ok(r) for r in rets)
            heap = [r for r in rets if heap_type(r)]
            if heap and len(heap) == len(rets):
                return heap[0]
            if heap:
                # a callee of several functions, some of a heap type: the
                # local is listed with the first of those types (sorted,
                # so every run lists the same) that is not a reference, to
                # be read
                heap = sorted(heap)
                owned = [r for r in heap if not re.match(r'(&|\*|impl\b|(std::cell::)?(Ref|RefMut|Cell)\s*<\s*[\'*&]|(Vec|Option)<\s*&)', r) and not r.startswith('Self')]
                pick = owned[0] if owned else heap[0]
                AMBIGUOUS.append((local, pick, len(heap), len(rets)))
                return pick
    if re.match(r'[a-z_]\w*\s*$', init) and init in local_types:
        return local_types[init]
    return ''


def elem_of_pushes(fn_text, local, local_types, after, init):
    hints = []
    for m in re.finditer(r'\b' + re.escape(local) + r'\s*\.\s*(push|push_back|push_front|insert|extend|extend_from_slice|resize)\s*\(', fn_text[after:]):
        po = after + m.end() - 1
        pe = match_close(fn_text, po, '(', ')')
        hints.append(fn_text[po + 1:pe])
    m = re.match(r'(?:std::)?(?:vec::)?vec!\s*\[', init)
    if m:
        hints.append(init)
    for h in hints:
        for name in re.findall(r'\b[a-z_]\w*\b', h):
            if name in local_types and holds_lisp(local_types[name]):
                return local_types[name]
        if VALUE_HINT.search(h):
            return 'Value?'
    return '?'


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


sites = []
for f in FNS:
    text = SOURCES[f.file]
    lo, hi = f.body_start, f.end
    # innermost: skip lets that fall in a nested fn
    nested = [g for g in BY_FILE[f.file] if g is not f and lo < g.start < hi]
    def in_nested(pos):
        return any(g.start <= pos <= g.end for g in nested)
    ptypes = param_types(f.params)
    local_types = dict(ptypes)
    calls = [c for c in FN_CALLS[id(f)] if not in_nested(c[0])]
    lisp_calls = [c for c in calls if counted(f, c, LISP)]
    if not lisp_calls:
        continue
    candidates = []
    for pname, pty in ptypes.items():
        if not pty.startswith('&') and heap_type(pty):
            candidates.append((pname, pty, lo + 1, lo + 1, hi))
    for m in re.finditer(r'\blet\s+(?:mut\s+)?([a-z_]\w*)\s*(:\s*([^=;]+?))?\s*(=|;|else)', text[lo:hi]):
        pos = lo + m.start()
        if in_nested(pos):
            continue
        name = m.group(1)
        se = stmt_end(text, lo + m.end(), hi)
        init = text[lo + m.end():se] if m.group(4) == '=' else ''
        ty = ' '.join(m.group(3).split()) if m.group(3) else ''
        if not ty:
            ty = infer_type(init, text, name, local_types, se, f)
        if ty:
            local_types[name] = ty
        scope_end = enclosing_block_end(text, pos, pos, hi)
        candidates.append((name, ty, pos, se, scope_end))
    if 'LispError' in f.ret:
        for m in re.finditer(r'\bErr\s*\(\s*([a-z_]\w*)\s*\)\s*(=>|=(?!=))', text[lo:hi]):
            pos = lo + m.start()
            if in_nested(pos):
                continue
            name = m.group(1)
            if m.group(2) == '=>':
                # the arm's body: up to the next arm or the match's end
                se = lo + m.end()
                scope_end = stmt_end(text, se, hi)
                j = se
                while j < hi and text[j] in ' \n\t':
                    j += 1
                if j < hi and text[j] == '{':
                    scope_end = match_close(text, j, '{', '}')
                else:
                    k = j
                    depth = 0
                    while k < hi:
                        c = text[k]
                        if c in '([{':
                            depth += 1
                        elif c in ')]}':
                            if depth == 0:
                                break
                            depth -= 1
                        elif c == ',' and depth == 0:
                            break
                        k += 1
                    scope_end = k
            else:
                se = stmt_end(text, lo + m.end(), hi)
                j = se
                while j < hi and text[j] in ' \n\t;':
                    j += 1
                scope_end = match_close(text, j, '{', '}') if j < hi and text[j] == '{' else enclosing_block_end(text, pos, pos, hi)
            candidates.append((name, 'LispError (Err)', pos, se, scope_end))
    for name, ty, pos, se, scope_end in candidates:
        if not ty or not (heap_type(ty) or re.search(r'\bRootedVec\b', ty) or '?' in ty):
            continue
        if re.match(r'(&|\*|impl\b|(std::cell::)?(Ref|RefMut|Cell)\s*<\s*[\'*&]|(Vec|Option)<\s*&)', ty) or ty.startswith('Self'):
            continue
        if '?' in ty and not heap_type(ty.replace('?', 'Value')) and 'RootedVec' not in ty:
            continue
        # last use in scope, stopping at a later `let NAME'
        body = text[se:scope_end]
        stop = re.search(r'\blet\s+(?:mut\s+)?' + re.escape(name) + r'\b', body)
        if stop:
            # the shadowing `let''s own initializer is a use of this
            # binding (`let x = x?;')
            k, depth = stop.end(), 0
            while k < len(body):
                ch = body[k]
                if ch in '([{':
                    depth += 1
                elif ch in ')]}':
                    depth -= 1
                elif ch == ';' and depth <= 0:
                    break
                k += 1
            body = body[:k]
        uses = [mm.start() for mm in re.finditer(r'(?<![\w.])' + re.escape(name) + r'\b(?!\s*:(?!:))', body)]
        if not uses:
            continue
        last = se + uses[-1]
        # a call whose arguments take the local by value (its last use) is
        # handed it, not held across: its parameter is that call's site
        moved = re.compile(r'(?<![&\w.*])' + re.escape(name) + r'\b(?!\s*[.\[(])')
        between = [c for c in lisp_calls if se < c[0] < last
                   and not (c[0] <= last <= c[5] and moved.search(text[last - 1:last + len(name) + 3]))]
        if not between:
            continue
        reading = ''
        note = ''
        if re.search(r'\bRootedVec\b', ty) or ty in ROOTED_TYPES:
            reading = 'ROOTED'
            note = 'RootedVec'
        else:
            # rooting calls mentioning the local
            rooted_spans = []
            for c in calls:
                # a `*_carrying' call roots only an error: a local whose Ok
                # value is of a heap type is not rooted by it
                if c[1].endswith('_carrying') and heap_type(result_ok(ty)):
                    continue
                if c[1] in ROOTING and se < c[0] < last + 1 and re.search(r'\b' + re.escape(name) + r'\b', c[4]):
                    rooted_spans.append((c[0], c[5]))
            uncovered = [c for c in between if not any(a <= c[0] <= b for a, b in rooted_spans)]
            if rooted_spans and not uncovered:
                reading = 'ROOTED'
                note = 'rooting call'
            elif uncovered:
                between = uncovered
        c = between[0]
        sites.append([f.file, line_of(f.file, pos), name, ty, c[1], line_of(f.file, c[0]), f.name,
                      reading, note, len(between)])

# statics and thread-locals
statics = []
for rel, text in SOURCES.items():
    for m in re.finditer(r'\bstatic\s+(?:mut\s+)?([A-Z_][A-Z0-9_]*)\s*:\s*([^=;]+?)\s*=', text):
        ty = ' '.join(m.group(2).split())
        if holds_lisp(ty) or heap_type(ty):
            tl = 'thread_local' if 'thread_local' in text[max(0, m.start() - 400):m.start()] else 'static'
            statics.append((rel, line_of(rel, m.start()), m.group(1), ty, tl))

readings = {}
if READINGS and os.path.exists(READINGS):
    for line in open(READINGS):
        line = line.rstrip('\n')
        if not line.strip() or line.startswith('#'):
            continue
        parts = line.split(None, 3)
        if len(parts) >= 3:
            readings[(parts[0], parts[1])] = (parts[2], parts[3] if len(parts) > 3 else '')

counts = collections.Counter()
sites.sort(key=lambda s: (s[0], s[1], s[2]))
seen = set()
out = []
for s in sites:
    key = '%s:%d' % (s[0], s[1])
    if (key, s[2]) in seen:
        continue
    seen.add((key, s[2]))
    r = readings.get((key, s[2]))
    reading, note = (r if r else (s[7] or 'UNREAD', s[8]))
    counts[reading] += 1
    out.append('%s  %s  %s  %s@%d(+%d) in %s  %s  %s' % (key, s[2], s[3], s[4], s[5], s[9] - 1, s[6], reading, note))
for line in out:
    print(line)
print()
print('# statics and thread-locals holding Lisp values')
for st in sorted(statics):
    key = '%s:%d' % (st[0], st[1])
    r = readings.get((key, st[2]))
    print('%s  %s  %s  %s  %s' % (key, st[2], st[3], st[4], ('%s  %s' % r) if r else 'UNREAD'))
print()
print('# counts: %d sites; %s' % (len(out), ', '.join('%s %d' % kv for kv in sorted(counts.items()))))
print('# listed through a callee of several functions, not all of a heap type: %d locals' % len(AMBIGUOUS))
print('# the call graph: %d functions, %d of them (%d names) can run Lisp or collect' % (len(FNS), len(LISP), len(LISP_NAMES)))

if os.environ.get('WHY'):
    # the chain by which a function joined the set
    REASON = {}
    order = set(id(f) for f in FNS if f.name in SEEDS and (f.owner in INTERP_TYPES or f.owner is None))
    known = set(order)
    changed = True
    while changed:
        changed = False
        for f in FNS:
            if id(f) in known:
                continue
            for call in FN_CALLS[id(f)]:
                if counted(f, call, known):
                    cands = [g for g in resolve(f, call[1], call[2], call[3]) if id(g) in known]
                    REASON[id(f)] = (call, cands[0] if cands else None)
                    known.add(id(f))
                    changed = True
                    break
    for target in os.environ['WHY'].split(','):
        for f in FNS:
            if f.name != target.split('.')[-1] or ('.' in target and f.owner != target.split('.')[0]):
                continue
            g, depth = f, 0
            print('WHY', target)
            while g is not None and id(g) in REASON and depth < 30:
                call, nxt = REASON[id(g)]
                print('   %s.%s (%s:%d) calls %s %s via %s' % (g.owner, g.name, g.file, line_of(g.file, g.start), call[2], call[1], call[3]))
                g, depth = nxt, depth + 1
            if g is not None:
                print('   seed %s.%s' % (g.owner, g.name))
            break
