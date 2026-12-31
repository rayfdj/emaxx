#!/usr/bin/env python3
"""Every new `SharedText::new(X)' whose X converts (.to_owned(), .to_string(),
String::from(, format!() and every `from_host_str(&..)': was `X.into()' (the
same X) in the old file?"""
import importlib.util, sys, re, collections
spec = importlib.util.spec_from_file_location('sites2', 'sites2.py')
src = open('sites2.py').read().replace('\nmain()\n', '\n')
ns = {}
exec(compile(src, 'sites2', 'exec'), ns)
git, lex, close_of, marker_at = ns['git'], ns['lex'], ns['close_of'], ns['marker_at']
files = git('diff', '--name-only', '91d0901c..5db6e4d6', '--', 'src/', 'tests/').split()
tot = collections.Counter(); bad = []
for path in files:
    old = [t for t, _ in ns['drop_trailing_commas'](lex(git('show', f'91d0901c:{path}')))]
    newl = ns['drop_trailing_commas'](lex(git('show', f'5db6e4d6:{path}')))
    new = [t for t, _ in newl]
    oldj = '\x00'.join(old)
    i = 0
    while i < len(new):
        mk = marker_at(new, i, len(new))
        if mk and mk[0] in ('SharedText', 'StringObjectRef') and mk[1] in ('new', 'from_host_str'):
            ty, name, m, c, prefix = mk
            inner = new[m+1:c]
            txt = ' '.join(inner)
            conv = bool(re.search(r'to_owned|to_string|String : : from|format !|into_owned|\. clone \( \)$|to_string_lossy', txt))
            amp = inner[:1] == ['&']
            if (name == 'new' and conv) or (name == 'from_host_str' and (amp or conv)):
                tot[(name, 'conv' if conv else 'amp')] += 1
                # was `inner . into ( )' or `( inner ) . into ( )' in the old file, or the same call?
                cands = [inner + ['.', 'into', '(', ')'], ['('] + inner + [')', '.', 'into', '(', ')'], new[i:c+1]]
                if not any('\x00'.join(x) in oldj for x in cands):
                    bad.append((path, newl[i][1], name, txt[:150]))
            i = m + 1
        else:
            i += 1
print(dict(tot))
print('not found as the same receiver of .into() in the old file:', len(bad))
for b in bad: print('  ', b)
