#!/usr/bin/env python3
"""Pair the old and new text of every hunk of BASE..HEAD under src/ and
tests/, token by token, undoing the round's rewrite forms; print every hunk
the forms do not explain.  Read-only: uses `git show' and `git diff -U0'."""
import subprocess, sys, re, collections, json

REPO = '/home/user/emaxx-r478'
BASE, HEAD = '91d0901c', '5db6e4d6'

def git(*args):
    return subprocess.run(['git', '-C', REPO] + list(args), check=True,
                          capture_output=True).stdout.decode('utf-8', 'replace')

def lex(text):
    """-> list of (token, line).  Whitespace dropped; comments one token."""
    toks = []
    i, n, line = 0, len(text), 1
    while i < n:
        c = text[i]
        if c == '\n':
            line += 1; i += 1; continue
        if c in ' \t\r':
            i += 1; continue
        if text.startswith('//', i):
            j = text.find('\n', i)
            if j < 0: j = n
            toks.append((' '.join(text[i:j].split()), line)); i = j; continue
        if text.startswith('/*', i):
            depth, j = 1, i + 2
            while j < n and depth:
                if text.startswith('/*', j): depth += 1; j += 2
                elif text.startswith('*/', j): depth -= 1; j += 2
                else: j += 1
            toks.append((text[i:j], line)); line += text.count('\n', i, j); i = j; continue
        # raw strings
        m = re.compile(r'(?:b|c)?r(#*)"').match(text, i)
        if m:
            close = '"' + m.group(1)
            j = text.find(close, m.end())
            j = n if j < 0 else j + len(close)
            toks.append((text[i:j], line)); line += text.count('\n', i, j); i = j; continue
        m = re.compile(r'(?:b|c)?"').match(text, i)
        if m:
            j = m.end()
            while j < n and text[j] != '"':
                j += 2 if text[j] == '\\' else 1
            j = min(j + 1, n)
            toks.append((text[i:j], line)); line += text.count('\n', i, j); i = j; continue
        if c == "'" or (c == 'b' and text.startswith("b'", i)):
            k = i + (2 if c == 'b' else 1)
            m = re.compile(r"(?:\\(?:u\{[0-9a-fA-F_]+\}|x[0-9a-fA-F]{2}|.)|[^\\'\n])'").match(text, k)
            if m:
                toks.append((text[i:m.end()], line)); i = m.end(); continue
            if c == "'":
                m = re.compile(r"'[A-Za-z_][A-Za-z0-9_]*").match(text, i)
                if m:
                    toks.append((text[i:m.end()], line)); i = m.end(); continue
        m = re.compile(r'[A-Za-z0-9_]+').match(text, i)
        if m:
            toks.append((text[i:m.end()], line)); i = m.end(); continue
        toks.append((c, line)); i += 1
    return toks

def unblock_arms(toks):
    """`=> { X }' with no top-level `;' in X becomes `=> X ,'."""
    out = list(toks)
    k = 0
    while k + 2 < len(out):
        if out[k][0] == '=' and out[k+1][0] == '>' and out[k+2][0] == '{':
            depth, c = 0, None
            semi = False
            for q in range(k + 2, len(out)):
                t = out[q][0]
                if t in ('(', '[', '{'): depth += 1
                elif t in (')', ']', '}'):
                    depth -= 1
                    if depth == 0: c = q; break
                elif t == ';' and depth == 1: semi = True
            if c is not None and not semi and c > k + 3:
                inner = out[k+3:c]
                tail = [] if (c + 1 < len(out) and out[c+1][0] == ',') else [(',', out[c][1])]
                out[k+2:c+1] = inner + tail
                continue
        k += 1
    return out

def drop_trailing_commas(toks):
    out = []
    for k, (t, l) in enumerate(toks):
        if t == ',' and k + 1 < len(toks) and toks[k + 1][0] in (')', ']', '}'):
            continue
        out.append((t, l))
    return out

OPEN = {'(': ')', '[': ']', '{': '}'}
def close_of(toks, i):
    """index of the bracket closing toks[i]."""
    depth = 0
    for k in range(i, len(toks)):
        t = toks[k]
        if t in OPEN: depth += 1
        elif t in (')', ']', '}'):
            depth -= 1
            if depth == 0: return k
    return None

STATS = collections.Counter()
SITES = []   # (file, line, form, inner text)

def marker_at(new, i, hi):
    """A rewrite's constructor call starting at new[i] (path prefix
    included): (type, name, index of '(', index of ')', prefix tokens)."""
    k = i
    prefix = []
    while k + 2 < hi and re.fullmatch(r'[a-z_][a-z0-9_]*', new[k]) and new[k+1] == ':' and new[k+2] == ':':
        prefix += new[k:k+3]; k += 3
    if k + 4 < hi and new[k] in ('SharedText', 'RootedVec', 'StringObjectRef') and new[k+1] == ':' and new[k+2] == ':':
        ty = new[k]; q = k + 3
        # optional turbofish RootedVec::<T>::f
        if new[q] == '<':
            return None
        name = new[q]
        if q + 1 < hi and new[q+1] == '(':
            c = close_of(new, q + 1)
            if c is not None and c < hi:
                return (ty, name, q + 1, c, prefix)
    return None

def match_range(old, new, lo, hi, J, ctx):
    pending = collections.defaultdict(set)
    states = set(J)
    i = lo
    while i < hi:
        states |= pending.pop(i, set())
        if not states and not pending:
            return set()
        mk = marker_at(new, i, hi) if states else None
        if mk:
            ty, name, m, c, prefix = mk
            forms = []
            if ty in ('SharedText', 'StringObjectRef') and name in ('new', 'from_host_str'):
                forms = [('into', ['.', 'into', '(', ')']), ('from', None)]
            elif ty == 'RootedVec' and name == 'from_iterator':
                forms = [('collect', ['.', 'collect', '(', ')']), ('collect-turbofish', None)]
            elif ty == 'RootedVec' and name == 'from_vec':
                forms = [('into', ['.', 'into', '(', ')']), ('from', None)]
            for form, tail in forms:
                for j in states:
                    ends = set()
                    if form == 'from':
                        head = prefix + [ty if ty != 'StringObjectRef' else 'StringObjectRef', ':', ':', 'from', '(']
                        alts = [head]
                        if ty == 'SharedText':
                            alts.append(prefix + ['SharedText', ':', ':', 'from', '('])
                        for h in alts:
                            if old[j:j+len(h)] == h:
                                for e in match_range(old, new, m + 1, c, {j + len(h)}, ctx):
                                    if e < len(old) and old[e] == ')':
                                        ends.add(e + 1)
                    elif form == 'collect-turbofish':
                        for wrap in (False, True):
                            j0 = j
                            if wrap:
                                if j0 < len(old) and old[j0] == '(': j0 += 1
                                else: continue
                            for e in match_range(old, new, m + 1, c, {j0}, ctx):
                                if wrap:
                                    if e < len(old) and old[e] == ')': e += 1
                                    else: continue
                                if old[e:e+5] == ['.', 'collect', ':', ':', '<']:
                                    # skip the balanced <...>
                                    depth, q = 0, e + 4
                                    while q < len(old):
                                        if old[q] == '<': depth += 1
                                        elif old[q] == '>':
                                            depth -= 1
                                            if depth == 0: break
                                        q += 1
                                    if old[q+1:q+3] == ['(', ')']:
                                        ends.add(q + 3)
                    else:
                        for wrap in (False, True):
                            j0 = j
                            if wrap:
                                if j0 < len(old) and old[j0] == '(': j0 += 1
                                else: continue
                            for e in match_range(old, new, m + 1, c, {j0}, ctx):
                                if wrap:
                                    if e < len(old) and old[e] == ')': e += 1
                                    else: continue
                                if old[e:e+len(tail)] == tail:
                                    ends.add(e + len(tail))
                    if ends:
                        pending[c + 1] |= ends
                        ctx.append((ty + '::' + name, form, i, m, c))
        t = new[i]
        states = {j + 1 for j in states if j < len(old) and old[j] == t}
        i += 1
    states |= pending.pop(hi, set())
    return states

def hunks(path):
    out = []
    for line in git('diff', '-U8', f'{BASE}..{HEAD}', '--', path).splitlines():
        m = re.match(r'@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@', line)
        if m:
            a, an, b, bn = int(m.group(1)), m.group(2), int(m.group(3)), m.group(4)
            an = 1 if an is None else int(an); bn = 1 if bn is None else int(bn)
            out.append((a, an, b, bn))
    return out

def main():
    files = git('diff', '--name-only', f'{BASE}..{HEAD}', '--', 'src/', 'tests/').split()
    total_h = expl = 0
    unexplained = []
    for path in files:
        try:
            old_text = git('show', f'{BASE}:{path}')
        except subprocess.CalledProcessError:
            old_text = ''
        new_text = git('show', f'{HEAD}:{path}')
        old_toks = drop_trailing_commas(unblock_arms(lex(old_text)))
        new_toks = drop_trailing_commas(unblock_arms(lex(new_text)))
        for (a, an, b, bn) in hunks(path):
            total_h += 1
            o = [(t, l) for t, l in old_toks if a <= l < a + an] if an else []
            w = [(t, l) for t, l in new_toks if b <= l < b + bn] if bn else []
            old = [t for t, _ in o]; new = [t for t, _ in w]
            ctx = []
            ends = match_range(old, new, 0, len(new), {0}, ctx)
            if len(old) in ends:
                expl += 1
                # record the sites of this hunk (those on a successful path are a superset; fine)
                seen = set()
                for kind, form, i, m, c in ctx:
                    if (i, kind, form) in seen: continue
                    seen.add((i, kind, form))
                    STATS[(kind, form)] += 1
                    SITES.append((path, w[i][1], kind, form, ' '.join(new[m+1:c])))
            else:
                unexplained.append((path, a, an, b, bn))
    print(f'files {len(files)} hunks {total_h} explained {expl} unexplained {len(unexplained)}')
    for k, v in sorted(STATS.items()):
        print('  ', k, v)
    json.dump(SITES, open('/home/user/emaxx-work/scratch/r478rev/sites.json', 'w'))
    with open('/home/user/emaxx-work/scratch/r478rev/unexplained.txt', 'w') as f:
        for path, a, an, b, bn in unexplained:
            f.write(f'{path} -{a},{an} +{b},{bn}\n')
    byfile = collections.Counter(u[0] for u in unexplained)
    for p, c in byfile.most_common():
        print(f'  {c:4d} {p}')

main()
