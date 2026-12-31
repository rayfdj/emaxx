#!/usr/bin/env python3
"""Independent scan of rustdoc JSON: which public items mention heap types."""
import json, sys, collections
d = json.load(open(sys.argv[1]))
idx, paths = d['index'], d['paths']
print('format', d.get('format_version'), 'items', len(idx), 'includes_private', d.get('includes_private'))
kinds = collections.Counter(next(iter(i['inner'])) for i in idx.values())
print(dict(kinds))
def ids_in(t, out):
    if isinstance(t, dict):
        if 'resolved_path' in t and len(t) == 1:
            out.add(t['resolved_path']['id'])
        if 'id' in t and isinstance(t.get('id'), int) and ('path' in t or 'name' in t):
            out.add(t['id'])
        for v in t.values():
            ids_in(v, out)
    elif isinstance(t, list):
        for v in t:
            ids_in(v, out)
def pname(i):
    p = paths.get(str(i))
    if p: return '::'.join(p['path']) + ' [' + p['kind'] + ']'
    it = idx.get(str(i))
    return (it or {}).get('name') or '?%s' % i
# heap-ish ids: any path under emaxx::lisp::types / alloc / buffer / overlay
heap = {}
for i, p in paths.items():
    pp = p['path']
    if p['crate_id'] == 0 and len(pp) >= 3 and pp[0] == 'emaxx' and (pp[1] in ('lisp','buffer','overlay','intervals')):
        heap[int(i)] = '::'.join(pp)
print('heap-ish path count', len(heap))
used = collections.defaultdict(list)
for i, it in idx.items():
    kind, inner = next(iter(it['inner'].items()))
    s = set(); ids_in(inner, s)
    for h in s & set(heap):
        used[h].append((kind, it.get('name'), i))
for h, lst in sorted(used.items(), key=lambda x: heap[x[0]]):
    print('==', heap[h], paths[str(h)]['kind'], len(lst))
    c = collections.Counter(k for k, _, _ in lst)
    print('   ', dict(c))
