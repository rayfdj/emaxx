# unit60.py BIN PROBE.el N1 N2 WORKDIR: env/unit.py with each valgrind run under `timeout 60' (GNU's rule),
# the same command otherwise: callgrind's total Ir at N2 runs less that at N1 runs, over N2-N1, under
# env -i HOME=/root PATH=/usr/bin:/bin LANG=C.UTF-8.  Prints "unit X total1 total2".
import os, re, subprocess, sys
b, probe, n1, n2, work = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4]), sys.argv[5]
os.makedirs(work, exist_ok=True)
env = {'HOME': '/root', 'PATH': '/usr/bin:/bin', 'LANG': 'C.UTF-8'}
src = open(probe).read(); tot = []
for n in (n1, n2):
    el = os.path.join(work, 'u-%d.el' % n); open(el, 'w').write(src.replace('@N@', str(n)))
    out = os.path.join(work, 'u-%d.cg' % n)
    r = subprocess.run(['timeout', '60', 'valgrind', '--tool=callgrind', '--callgrind-out-file=' + out, b,
                        '-Q', '--batch', '-l', el], capture_output=True, text=True, env=env, cwd=work)
    m = re.search(r'Collected : (\d+)', r.stderr)
    if not m: sys.exit('no total: ' + r.stderr[-800:])
    tot.append(int(m.group(1))); os.remove(out); os.remove(el)
print('unit %.2f %d %d' % ((tot[1] - tot[0]) / (n2 - n1), tot[0], tot[1]))
