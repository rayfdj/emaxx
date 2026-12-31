#!/usr/bin/env python3
"""rewrite_into.py CHECK.json [--apply]

Reads cargo's JSON diagnostics and rewrites each `RECV.into()' whose
error is an unsatisfied `StringObjectRef: From<String>' / `From<&str>' /
`From<&String>' into `SharedText::new(RECV)' / `SharedText::from_host_str(RECV)'.
Sites it cannot read are listed and left alone."""
import json, sys, collections, re

IDENT = set('abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_')
WS = set(' \t\n')

class Unhandled(Exception):
    pass

def string_start(src, i):
    """Start of the string literal whose closing quote is at I - 1."""
    j = i - 2
    while j >= 0:
        if src[j] == '"':
            if src[j - 1] == 'r' and src[j - 2] not in IDENT:
                return j - 1
            if src[j - 1] in IDENT or src[j - 1] == '#':
                raise Unhandled('prefixed literal')
            k = j - 1
            n = 0
            while k >= 0 and src[k] == '\\':
                n += 1
                k -= 1
            if n % 2 == 0:
                return j
        j -= 1
    raise Unhandled('string literal')

def match_open(src, close):
    pairs = {')': '(', ']': '[', '}': '{'}
    want = pairs[src[close]]
    depth = 0
    i = close
    while i >= 0:
        c = src[i]
        if c == '"' or c == "'":
            # a literal inside: refuse unless it is simple (no escapes)
            j = src.rfind(c, 0, i)
            if j < 0:
                raise Unhandled('literal')
            if c == '"':
                i = string_start(src, i + 1) - 1
                continue
            else:
                # a char literal or a lifetime; chars 'x' / '\n'
                if i - j in (2, 3) :
                    i = j - 1
                    continue
                raise Unhandled('quote')
        if c in ')]}':
            depth += 1
        elif c in '([{':
            depth -= 1
            if depth == 0:
                if c != want:
                    raise Unhandled('mismatch')
                return i
        i -= 1
    raise Unhandled('no opener')

def path_start(src, i):
    """Start of the identifier path that ends (exclusive) at I."""
    k = i
    while True:
        j = k
        while j > 0 and src[j - 1] in IDENT:
            j -= 1
        if j == k:
            raise Unhandled('no identifier at %d' % k)
        k = j
        if k >= 2 and src[k - 2:k] == '::':
            if k >= 3 and src[k - 3] == '>':
                raise Unhandled('qualified path')
            k -= 2
            continue
        return k

def chain_start(src, i):
    while True:
        c = src[i - 1]
        if c == '?':
            i -= 1
            continue
        if c in ')]':
            j = match_open(src, i - 1)
            before = src[j - 1]
            if before == '!':
                return path_start(src, j - 1)
            if before in IDENT:
                i = path_start(src, j)
            elif before == '>':
                raise Unhandled('turbofish')
            else:
                i = j
                if c == ']' and before in ')]':
                    # indexing of a call's result
                    continue
        elif c == '"':
            return string_start(src, i)
        elif c in IDENT:
            i = path_start(src, i)
        else:
            raise Unhandled('receiver ends in %r' % c)
        p = i
        while p > 0 and src[p - 1] in WS:
            p -= 1
        if p > 1 and src[p - 1] == '.' and src[p - 2] != '.':
            i = p - 1
            while i > 0 and src[i - 1] in WS:
                i -= 1
            continue
        return i

def strip_parens(recv):
    if recv.startswith('(') and recv.endswith(')'):
        try:
            if match_open(recv, len(recv) - 1) == 0:
                return recv[1:-1]
        except Unhandled:
            pass
    return recv

def main():
    path = sys.argv[1]
    apply = '--apply' in sys.argv
    prefix = 'SharedText'
    sites = collections.defaultdict(list)
    for line in open(path):
        try:
            m = json.loads(line)
        except ValueError:
            continue
        if m.get('reason') != 'compiler-message':
            continue
        d = m['message']
        if d['level'] != 'error':
            continue
        mm = re.search(r'StringObjectRef: From<(.*)>` is not satisfied', d['message'])
        if not mm:
            continue
        kind = mm.group(1)
        fn = {'std::string::String': 'new', '&str': 'from_host_str',
              '&std::string::String': 'from_host_str'}.get(kind)
        for s in d['spans']:
            if s['is_primary']:
                sites[s['file_name']].append((s['byte_start'], s['byte_end'], fn, kind))
    done = 0
    skipped = []
    for fname, lst in sorted(sites.items()):
        data = open(fname, 'rb').read()
        src = data.decode('utf-8')
        # byte offsets -> char offsets
        if len(data) != len(src):
            b2c = {}
            pos = 0
            for ci, ch in enumerate(src):
                b2c[pos] = ci
                pos += len(ch.encode('utf-8'))
            b2c[pos] = len(src)
            conv = lambda b: b2c[b]
        else:
            conv = lambda b: b
        edits = []
        for bs, be, fn, kind in sorted(set(lst)):
            cs, ce = conv(bs), conv(be)
            text = src[cs:ce]
            try:
                if fn is None:
                    raise Unhandled('kind ' + kind)
                if text == 'into':
                    if src[ce:ce + 2] != '()':
                        raise Unhandled('into without ()')
                    dot = cs - 1
                    if src[dot] != '.':
                        raise Unhandled('no dot')
                    end = dot
                    while src[end - 1] in WS:
                        end -= 1
                    start = chain_start(src, end)
                    tail = ce + 2
                else:
                    # the span is the receiver itself
                    start, end = cs, ce
                    q = end
                    while src[q] in WS:
                        q += 1
                    if src[q:q + 7] != '.into()':
                        raise Unhandled('span not followed by .into()')
                    tail = q + 7
                recv = strip_parens(src[start:end])
                edits.append((start, tail, '%s::%s(%s)' % (prefix, fn, recv)))
            except Unhandled as e:
                line = src.count('\n', 0, cs) + 1
                skipped.append((fname, line, str(e), src.split('\n')[line - 1].strip()[:100]))
        # drop overlapping edits (the outer one waits for the next round)
        edits.sort()
        kept = []
        for e in edits:
            if kept and e[0] < kept[-1][1]:
                line = src.count('\n', 0, e[0]) + 1
                skipped.append((fname, line, 'overlap', ''))
                continue
            kept.append(e)
        for start, tail, new in reversed(kept):
            if not apply:
                line = src.count('\n', 0, start) + 1
                print('%s:%d: %s  =>  %s' % (fname, line, src[start:tail].replace('\n', ' '), new.replace('\n', ' ')))
            src = src[:start] + new + src[tail:]
            done += 1
        if apply:
            open(fname, 'w').write(src)
    print('rewritten', done, 'skipped', len(skipped), file=sys.stderr)
    for s in skipped:
        print('SKIP', *s, file=sys.stderr)

main()
