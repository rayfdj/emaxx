#!/usr/bin/env python3
import json, sys, collections
d = json.load(open(sys.argv[1]))
idx, paths = d['index'], d['paths']
def ids_in(t, out):
    if isinstance(t, dict):
        if 'id' in t and isinstance(t.get('id'), int) and ('path' in t or 'name' in t or 'args' in t):
            out.add(t['id'])
        for v in t.values():
            ids_in(v, out)
    elif isinstance(t, list):
        for v in t:
            ids_in(v, out)
def pname(i):
    p = paths.get(str(i))
    if p: return '::'.join(p['path'])
    it = idx.get(str(i))
    return ((it or {}).get('name') or '?') + '#%s' % i
# owner map: field/variant -> struct/enum
owner = {}
for i, it in idx.items():
    kind, inner = next(iter(it['inner'].items()))
    if kind == 'struct':
        k = inner['kind']
        fl = []
        if 'plain' in k: fl = k['plain']['fields']
        elif 'tuple' in k: fl = [x for x in k['tuple'] if x is not None]
        for f in fl: owner[f] = int(i)
    elif kind == 'enum':
        for v in inner['variants']: owner[v] = int(i)
    elif kind == 'variant':
        k = inner['kind']
        fl = []
        if isinstance(k, dict):
            if 'struct' in k: fl = k['struct']['fields']
            elif 'tuple' in k: fl = [x for x in k['tuple'] if x is not None]
        for f in fl: owner[f] = int(i)
def top(i):
    seen = []
    while i in owner:
        i = owner[i]; seen.append(i)
    return i
want = [w for w in sys.argv[2:]]
for i, it in idx.items():
    kind, inner = next(iter(it['inner'].items()))
    if kind != 'struct_field': continue
    s = set(); ids_in(inner, s)
    names = {pname(x) for x in s}
    hit = [n for n in names if any(w in n for w in want)]
    if hit:
        t = top(int(i))
        print('field', it['name'], 'of', pname(t), '| vis', it.get('visibility'), '| names', sorted(hit), '| owner in index:', str(t) in idx, 'owner vis:', (idx.get(str(t)) or {}).get('visibility'))
