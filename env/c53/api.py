#!/usr/bin/env python3
"""List the library's public functions from rustdoc's JSON (format 61,
private items not included): every free function and every method of a
type or trait reachable from the crate root through public modules and
re-exports.  One line a function: kind, path, unsafe, the argument and
return types."""
import json, sys, collections

d = json.load(open(sys.argv[1]))
idx = d['index']
paths = d['paths']

def ty(t):
    if t is None:
        return '()'
    (k, v), = t.items() if isinstance(t, dict) and len(t) == 1 else ((None, t),)
    if k == 'resolved_path':
        args = v.get('args')
        s = v.get('path') or v.get('name')
        if args and 'angle_bracketed' in args:
            inner = []
            for a in args['angle_bracketed']['args']:
                if isinstance(a, dict) and 'type' in a:
                    inner.append(ty(a['type']))
                elif isinstance(a, dict) and 'lifetime' in a:
                    inner.append(a['lifetime'])
                else:
                    inner.append(str(a))
            if inner:
                s += '<' + ', '.join(inner) + '>'
        return s
    if k == 'borrowed_ref':
        return '&' + ('mut ' if v.get('is_mutable') else '') + ty(v['type'])
    if k == 'generic':
        return v
    if k == 'primitive':
        return v
    if k == 'tuple':
        return '(' + ', '.join(ty(x) for x in v) + ')'
    if k == 'slice':
        return '[' + ty(v) + ']'
    if k == 'array':
        return '[' + ty(v['type']) + '; ' + str(v['len']) + ']'
    if k == 'raw_pointer':
        return '*' + ('mut ' if v.get('is_mutable') else 'const ') + ty(v['type'])
    if k == 'impl_trait':
        return 'impl ' + ' + '.join(bound(b) for b in v)
    if k == 'dyn_trait':
        return 'dyn ' + ' + '.join(ty({'resolved_path': t['trait']}) for t in v['traits'])
    if k == 'qualified_path':
        return '<' + ty(v['self_type']) + '>::' + v['name']
    if k == 'function_pointer':
        return 'fn(...)'
    return json.dumps(t)[:60]

def bound(b):
    if 'trait_bound' in b:
        t = b['trait_bound']['trait']
        s = t.get('path') or t.get('name')
        args = t.get('args')
        if args and 'parenthesized' in args:
            p = args['parenthesized']
            s += '(' + ', '.join(ty(x) for x in p['inputs']) + ')'
            if p.get('output'):
                s += ' -> ' + ty(p['output'])
        return s
    return 'outlives'

def ids_in(t, out):
    """Every item id a type names."""
    if isinstance(t, dict):
        if 'resolved_path' in t and len(t) == 1:
            out.add(t['resolved_path']['id'])
        for v in t.values():
            ids_in(v, out)
    elif isinstance(t, list):
        for v in t:
            ids_in(v, out)

rows = []          # (kind, path, unsafe, sig, item id, owner id)
types = {}         # id -> path of each reachable struct/enum/union/trait/alias
seen = set()

def walk_module(mid, prefix):
    for cid in idx[str(mid)]['inner']['module']['items']:
        visit(cid, prefix, None)

def visit(cid, prefix, rename):
    it = idx.get(str(cid))
    if it is None:
        return
    kind, inner = next(iter(it['inner'].items()))
    name = rename or it['name']
    if kind == 'use':
        target = inner.get('id')
        if inner.get('is_glob'):
            t = idx.get(str(target))
            if t and 'module' in t['inner']:
                walk_module(target, prefix)
            return
        if target is None or str(target) not in idx:
            rows.append(('reexport-external', prefix + inner['name'], False, inner.get('source', ''), cid, None))
            return
        visit(target, prefix, inner['name'])
        return
    path = prefix + (name or '?')
    if kind == 'module':
        if (cid, prefix) in seen:
            return
        seen.add((cid, prefix))
        walk_module(cid, path + '::')
    elif kind == 'function':
        add_fn('fn', path, it, None)
    elif kind in ('struct', 'enum', 'union'):
        if cid in types:
            return
        types[cid] = path
        for iid in inner.get('impls', []):
            imp = idx.get(str(iid))
            if imp is None:
                continue
            body = imp['inner']['impl']
            if body.get('is_synthetic') or body.get('blanket_impl'):
                continue
            tr = body.get('trait')
            trname = (tr.get('path') or tr.get('name')) if tr else None
            for fid in body['items']:
                f = idx.get(str(fid))
                if f is None or 'function' not in f['inner']:
                    continue
                if tr is None:
                    add_fn('method', path + '::' + f['name'], f, cid)
                else:
                    add_fn('trait-method', path + ' as ' + trname + '::' + f['name'], f, cid)
    elif kind == 'trait':
        types[cid] = path
        for fid in inner['items']:
            f = idx.get(str(fid))
            if f and 'function' in f['inner']:
                add_fn('trait-item', path + '::' + f['name'], f, cid)
    elif kind in ('type_alias',):
        types[cid] = path
        rows.append((kind, path, False, '= ' + ty(inner['type']), cid, None))
        target = set(); ids_in(inner['type'], target)
        for t in target:
            if str(t) in idx:
                visit(t, prefix, name)
    elif kind in ('constant', 'static', 'macro'):
        rows.append((kind, path, False, '', cid, None))

def add_fn(kind, path, it, owner):
    f = it['inner']['function']
    sig = f['sig']
    ins = ', '.join(n + ': ' + ty(t) for n, t in sig['inputs'])
    out = ty(sig['output']) if sig.get('output') else '()'
    rows.append((kind, path, f['header']['is_unsafe'], '(' + ins + ') -> ' + out, int(it['id']), owner))

walk_module(d['root'], 'emaxx::')
# Public items the index holds that no public path names: types of
# private modules that a public signature mentions.  Their methods can
# be called on a value a public function hands out.
for cid, it in list(idx.items()):
    kind = next(iter(it['inner']))
    if kind in ('struct', 'enum', 'union', 'trait') and int(cid) not in types:
        p = paths.get(cid, {}).get('path')
        visit(int(cid), '(no public path) ' + ('::'.join(p[:-1]) + '::' if p else ''), None)
listed = {r[4] for r in rows}
for cid, it in idx.items():
    if 'function' in it['inner'] and int(cid) not in listed:
        rows.append(('UNPLACED', it['name'], it['inner']['function']['header']['is_unsafe'], '', int(cid), None))
for r in sorted(set(rows), key=lambda r: (r[1], r[0])):
    print('%-12s %s%s %s' % (r[0], 'unsafe ' if r[2] else '', r[1], r[3]))
c = collections.Counter(r[0] for r in set(rows))
print('#', dict(c), 'types', len(types), file=sys.stderr)
