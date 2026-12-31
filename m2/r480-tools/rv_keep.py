# rv_keep.py BIN PROBE.el N1 N2 OUTDIR [keep] [PAD]: instructions a unit as env/unit.py measures them
# (callgrind's total Ir at N2 runs less that at N1 runs, over N2-N1; env -i HOME=/root PATH=/usr/bin:/bin
# LANG=C.UTF-8, plus PAD=x*PAD when given), each valgrind run under `timeout 60' with --dump-instr=yes.
# With `keep' the callgrind files stay as OUTDIR/N.cg.  The caller sets `ulimit -v 3000000' for GNU's binary.
# Prints "unit X total1 total2".
import os, re, subprocess, sys
b, probe, n1, n2, out = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4]), sys.argv[5]
keep = len(sys.argv) > 6 and sys.argv[6] == 'keep'
pad = int(sys.argv[7]) if len(sys.argv) > 7 else 0
os.makedirs(out, exist_ok=True)
env = {'HOME': '/root', 'PATH': '/usr/bin:/bin', 'LANG': 'C.UTF-8'}
if pad: env['PAD'] = 'x' * pad
src = open(probe).read(); tot = []
for n in (n1, n2):
    el = os.path.join(out, 'u-%d.el' % n); open(el, 'w').write(src.replace('@N@', str(n)))
    cg = os.path.join(out, '%d.cg' % n)
    r = subprocess.run(['timeout', '60', 'valgrind', '--tool=callgrind', '--dump-instr=yes',
                        '--callgrind-out-file=' + cg, b, '-Q', '--batch', '-l', el],
                       capture_output=True, text=True, env=env, cwd=out)
    m = re.search(r'Collected : (\d+)', r.stderr)
    if not m: sys.exit('no total: ' + r.stderr[-800:])
    tot.append(int(m.group(1))); os.remove(el)
    if not keep: os.remove(cg)
print('unit %.2f %d %d' % ((tot[1] - tot[0]) / (n2 - n1), tot[0], tot[1]))
