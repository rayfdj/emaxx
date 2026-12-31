#!/usr/bin/env python3
"""rewrite_collect.py CHECK.json FILE:LINE=PREFIX ... : each `RECV.collect()'
whose error is at FILE:LINE becomes `PREFIX::from_iterator(RECV)'; a
`let NAME: ...RootedVec<_> = ' before it loses its annotation."""
import json, sys, re, importlib.util
spec = importlib.util.spec_from_file_location('ri', '/home/user/emaxx-work/scratch/r478b/tools/rewrite_into_lib.py')
ri = importlib.util.module_from_spec(spec); spec.loader.exec_module(ri)
want = dict(a.split('=', 1) for a in sys.argv[2:])
sites = {}
for line in open(sys.argv[1]):
    try: m = json.loads(line)
    except ValueError: continue
    if m.get('reason') != 'compiler-message': continue
    d = m['message']
    if d['level'] != 'error' or 'cannot be built from an iterator' not in d['message']: continue
    for s in d['spans']:
        if s['is_primary']:
            sites.setdefault(s['file_name'], []).append((s['byte_start'], s['byte_end'], s['line_start']))
for fname, lst in sites.items():
    src = open(fname, encoding='latin-1').read()
    for cs, ce, line in sorted(set(lst), reverse=True):
        key = '%s:%d' % (fname, line)
        if key not in want:
            continue
        prefix = want.pop(key)
        assert src[cs:ce] == 'collect' and src[ce:ce + 2] == '()', key
        end = cs - 1
        assert src[end] == '.'
        while src[end - 1] in ri.WS: end -= 1
        start = ri.chain_start(src, end)
        recv = src[start:end]
        head = src[:start]
        m = re.search(r'(let (?:mut )?\w+): [\w:]*RootedVec<_> =\s*$', head)
        if m:
            head = head[:m.start()] + m.group(1) + ' = '
        src = head + '%s::from_iterator(%s)' % (prefix, recv) + src[ce + 2:]
        print('done', key)
    open(fname, 'w', encoding='latin-1').write(src)
print('left', want)
