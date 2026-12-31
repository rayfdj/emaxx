#!/usr/bin/env python3
import json, sys, collections
d = json.load(open(sys.argv[1]))
idx, paths = d['index'], d['paths']
def ids_in(t, out):
    if isinstance(t, dict):
        if 'id' in t and isinstance(t.get('id'), int):
            out.add(t['id'])
        for k, v in t.items():
            if k in ('impls', 'implementations'): continue
            ids_in(v, out)
    elif isinstance(t, list):
        for v in t:
            ids_in(v, out)
def pname(i):
    p = paths.get(str(i))
    if p: return '::'.join(p['path'])
    it = idx.get(str(i))
    return ((it or {}).get('name') or '?') + '#%s' % i
byname = collections.defaultdict(list)
for i, p in paths.items():
    byname['::'.join(p['path'])].append(int(i))
for w in sys.argv[2:]:
    targets = [i for n, l in byname.items() if n.endswith(w) for i in l]
    print('=====', w, [(pname(t), str(t) in idx) for t in targets])
    for i, it in idx.items():
        kind, inner = next(iter(it['inner'].items()))
        if kind in ('struct_field', 'variant'): continue
        s = set(); ids_in(inner, s)
        if s & set(targets) and int(i) not in targets:
            desc = it.get('name')
            if kind == 'impl':
                tr = inner.get('trait'); 
                desc = 'impl %s for %s' % ((tr or {}).get('path'), json.dumps(inner.get('for'))[:90])
            if kind == 'function':
                desc = '%s sig=%s' % (it.get('name'), json.dumps(inner['sig'])[:200])
            if kind == 'use':
                desc = 'use %s as %s' % (inner.get('source'), inner.get('name'))
            print('  ', kind, i, it.get('visibility'), desc)
