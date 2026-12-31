#!/usr/bin/env python3
"""disdiff.py BASE.dis HEAD.dis: per function (objdump -d -C), the
instructions with addresses taken out, compared; the totals of calls by
target; the changed functions classed by what their difference is."""
import re, sys, collections, difflib
HASH = re.compile(r'::h[0-9a-f]{16}')
def load(path):
    funcs = collections.OrderedDict()
    name = None
    for line in open(path, errors='replace'):
        m = re.match(r'^[0-9a-f]+ <(.*)>:$', line)
        if m:
            name = HASH.sub('', m.group(1))
            # several instances of one demangled name: keep each
            k = name; n = 1
            while k in funcs:
                n += 1; k = '%s #%d' % (name, n)
            name = k
            funcs[name] = []
            continue
        m = re.match(r'^\s+[0-9a-f]+:\t(.*)$', line)
        if m and name is not None:
            ins = m.group(1).strip()
            ins = HASH.sub('', ins)
            ins = re.sub(r'\s+', ' ', ins)
            t = re.search(r'<(.*)>', ins)
            if ins.startswith(('call', 'jmp')) and t and '+0x' not in t.group(1):
                ins = ins.split(' ')[0] + ' <' + t.group(1) + '>'
            else:
                ins = re.sub(r' *<[^<>]*(<[^<>]*>[^<>]*)*\+0x[0-9a-f]+>', '', ins)
                ins = re.sub(r' *# .*$', '', ins)
                ins = re.sub(r'\b[0-9a-f]{5,}\b', 'ADDR', ins)
                ins = re.sub(r'0x[0-9a-f]{5,}', 'ADDR', ins)
                ins = re.sub(r'^(j[a-z]+|call|jmp) [0-9a-f]+$', r'\1 LOCAL', ins)
            # padding: prefixes and no-ops are layout
            ins = re.sub(r'^((cs|ds|es|ss|data16) )+', '', ins)
            if ins.startswith('nop') or ins in ('xchg %ax,%ax', 'int3'):
                continue
            funcs[name].append(ins)
    return funcs
a = load(sys.argv[1]); b = load(sys.argv[2])
print('functions', len(a), len(b), 'instructions', sum(map(len, a.values())), sum(map(len, b.values())))
def calls(f):
    c = collections.Counter()
    for body in f.values():
        for ins in body:
            if ins.startswith('call <'):
                c[ins[6:-1]] += 1
    return c
ca, cb = calls(a), calls(b)
delta = [(cb[k] - ca[k], ca[k], cb[k], k) for k in set(ca) | set(cb) if ca[k] != cb[k]]
print('call targets whose number of call sites differs:', len(delta))
for d in sorted(delta, key=lambda x: -abs(x[0]))[:int(sys.argv[3]) if len(sys.argv) > 3 else 25]:
    print('  %+d (%d -> %d) %s' % (d[0], d[1], d[2], d[3][:150]))
same = [n for n in a if n in b and a[n] == b[n]]
diff = [n for n in a if n in b and a[n] != b[n]]
print('same instructions', len(same), 'different', len(diff), 'only base', len([n for n in a if n not in b]), 'only head', len([n for n in b if n not in a]))
kinds = collections.Counter(); rest = []
ENV = re.compile(r'^(movq \$(ADDR|0x[0-9a-f]+),0x[0-9a-f]+\(%rsp\)|lea 0x[0-9a-f]+\(%rsp\),%r[a-z0-9]+|mov \$(ADDR|0x[0-9a-f]+),%e[a-z]+|mov %r[a-z0-9]+,0x[0-9a-f]+\(%rsp\)|mov 0x[0-9a-f]+\(%rsp\),%r[a-z0-9]+|mov %r[a-z0-9]+,%r[a-z0-9]+|mov %e[a-z0-9]+,%e[a-z0-9]+|mov \$(ADDR|0x[0-9a-f]+),%r[a-z0-9]+)$')
for n in diff:
    sm = difflib.SequenceMatcher(None, a[n], b[n], autojunk=False)
    removed = []; added = []
    for tag, i1, i2, j1, j2 in sm.get_opcodes():
        if tag != 'equal':
            removed += a[n][i1:i2]; added += b[n][j1:j2]
    callsame = collections.Counter(x for x in a[n] if x.startswith('call')) == collections.Counter(x for x in b[n] if x.startswith('call'))
    calls_a = any('intern_initial_with' in x for x in a[n])
    if all(ENV.match(x) for x in removed + added) and calls_a:
        kinds['calls intern_initial_with; only moves of its arguments differ'] += 1
    elif callsame and calls_a:
        kinds['calls intern_initial_with; same calls, other instructions differ'] += 1
    elif callsame:
        kinds['same calls, no intern_initial_with'] += 1; rest.append((len(b[n]) - len(a[n]), n))
    else:
        kinds['calls differ'] += 1; rest.append((len(b[n]) - len(a[n]), n))
for k, v in kinds.most_common(): print('  %5d %s' % (v, k))
print('largest of the rest:')
for d, n in sorted(rest, key=lambda x: -abs(x[0]))[:int(sys.argv[4]) if len(sys.argv) > 4 else 15]:
    print('  %+d %s' % (d, n[:130]))
