# fn.py PROBE.el N1 N2 WORKDIR PAD BIN0 BIN1: per-function self cost a unit for each binary (callgrind_annotate,
# object paths stripped), under env -i as unit.py (PAD "min" for none), and the differences by function.
import os, re, subprocess, sys, collections
probe, n1, n2, work, pad = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), sys.argv[4], sys.argv[5]
bins = sys.argv[6:8]; os.makedirs(work, exist_ok=True)
src = open(probe).read()
env = {'HOME': '/root', 'PATH': '/usr/bin:/bin', 'LANG': 'C.UTF-8'}
if pad != 'min': env['PAD'] = 'x' * int(pad)
def fns(out):
    r = subprocess.run(['callgrind_annotate', '--inclusive=no', '--threshold=100', out], capture_output=True, text=True).stdout
    d = collections.Counter()
    for line in r.splitlines():
        m = re.match(r'\s*([\d,]+)\s+\([^)]*\)\s+(.*)$', line) or re.match(r'\s*([\d,]+)\s+(\S.*)$', line)
        if m and ':' in m.group(2) and 'PROGRAM TOTALS' not in line:
            d[re.sub(r'\s*\[[^]]*\]$', '', m.group(2).strip())] += int(m.group(1).replace(',', ''))
    return d
res = []
for i, b in enumerate(bins):
    runs = []
    for n in (n1, n2):
        el = os.path.join(work, 'f-%d.el' % n); open(el, 'w').write(src.replace('@N@', str(n)))
        out = os.path.join(work, 'f-%d-%d.cg' % (i, n))
        subprocess.run(['valgrind', '--tool=callgrind', '--callgrind-out-file=' + out, b, '-Q', '--batch', '-l', el], capture_output=True, env=env, cwd=work)
        runs.append(fns(out)); os.remove(out); os.remove(el)
    a, c = runs
    res.append({k: (c.get(k, 0) - a.get(k, 0)) / (n2 - n1) for k in set(a) | set(c)})
r0, r1 = res; keys = set(r0) | set(r1)
print('env %s total %.1f -> %.1f (%+.1f)' % (pad, sum(r0.values()), sum(r1.values()), sum(r1.values()) - sum(r0.values())))
rows = sorted(((r1.get(k, 0) - r0.get(k, 0), r0.get(k, 0), r1.get(k, 0), k) for k in keys), key=lambda x: -abs(x[0]))
for d, x0, x1, k in rows:
    if abs(d) < 0.25: break
    print('%+9.1f %10.1f %10.1f  %s' % (d, x0, x1, k))
