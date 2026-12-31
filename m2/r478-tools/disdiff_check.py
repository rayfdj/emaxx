#!/usr/bin/env python3
"""Re-derive disdiff2's classes from the two kept disassemblies with
disdiff.py's normalisation, the constructors' renames taken out by name."""
import re, sys, collections, hashlib
HASH = re.compile(r'::h[0-9a-f]{16}')
REN = [
    (re.compile(r'<emaxx::lisp::alloc::strings::StringObjectRef as core::convert::From<&str>>::from'), '<emaxx::lisp::alloc::strings::StringObjectRef>::from_host_str'),
    (re.compile(r'<(emaxx::lisp::alloc::RootedVec<.*>) as core::iter::traits::collect::FromIterator<.*>>::from_iter::<(.*)>'), r'<\1>::from_iterator::<\2>'),
]
def ren(s):
    for p, r in REN: s = p.sub(r, s)
    return s
def load(path):
    funcs = collections.OrderedDict(); name = None
    for line in open(path, errors='replace'):
        m = re.match(r'^[0-9a-f]+ <(.*)>:$', line)
        if m:
            name = ren(HASH.sub('', m.group(1)))
            k = name; n = 1
            while k in funcs:
                n += 1; k = '%s #%d' % (name, n)
            name = k; funcs[name] = []
            continue
        m = re.match(r'^\s+[0-9a-f]+:\t(.*)$', line)
        if m and name is not None:
            ins = re.sub(r'\s+', ' ', HASH.sub('', m.group(1).strip()))
            t = re.search(r'<(.*)>', ins)
            if ins.startswith(('call', 'jmp')) and t and '+0x' not in t.group(1):
                ins = ins.split(' ')[0] + ' <' + ren(t.group(1)) + '>'
            else:
                ins = re.sub(r' *<[^<>]*(<[^<>]*>[^<>]*)*\+0x[0-9a-f]+>', '', ins)
                ins = re.sub(r' *# .*$', '', ins)
                ins = re.sub(r'\b[0-9a-f]{5,}\b', 'ADDR', ins)
                ins = re.sub(r'0x[0-9a-f]{5,}', 'ADDR', ins)
                ins = re.sub(r'^(j[a-z]+|call|jmp) [0-9a-f]+$', r'\1 LOCAL', ins)
            ins = re.sub(r'^((cs|ds|es|ss|data16) )+', '', ins)
            if ins.startswith('nop') or ins in ('xchg %ax,%ax', 'int3'):
                continue
            funcs[name].append(sys.intern(ins))
    return funcs
a = load(sys.argv[1]); b = load(sys.argv[2])
print('functions', len(a), len(b))
onlya = [n for n in a if n not in b]; onlyb = [n for n in b if n not in a]
print('only base', onlya); print('only head', onlyb)
same = [n for n in a if n in b and a[n] == b[n]]
diff = [n for n in a if n in b and a[n] != b[n]]
print('same', len(same), 'different', len(diff))
INT = ('intern_initial_with', 'find_interned', 'intern_str')
def interns(body): return any(x.startswith(('call', 'jmp')) and any(k in x for k in INT) for x in body)
k = collections.Counter(); rest = []
for n in diff:
    ia, ib = interns(a[n]), interns(b[n])
    cs = collections.Counter(x for x in a[n] if x.startswith('call')) == collections.Counter(x for x in b[n] if x.startswith('call'))
    k[(('intern base' if ia else 'no intern base'), ('intern head' if ib else 'no intern head'), 'same calls' if cs else 'calls differ')] += 1
    if not ia or not ib: rest.append((n, len(a[n]), len(b[n]), ia, ib, cs))
for key, v in sorted(k.items()): print(v, key)
for r in rest: print('  ', r)
