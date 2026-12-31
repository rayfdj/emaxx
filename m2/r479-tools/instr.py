# instr.py BIN PROBE.el N1 N2 WORKDIR ADDR...: how many times an iteration each instruction address of
# BIN is executed (callgrind --dump-instr=yes --compress-pos=no, the count at N2 runs less that at N1
# runs, over N2-N1), under env -i as unit.py, each run under timeout 60.
import os, re, subprocess, sys, collections
b, probe, n1, n2, work = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4]), sys.argv[5]
addrs = [int(a, 16) for a in sys.argv[6:]]
os.makedirs(work, exist_ok=True)
env = {'HOME': '/root', 'PATH': '/usr/bin:/bin', 'LANG': 'C.UTF-8'}
src = open(probe).read(); res = []
for n in (n1, n2):
    el = os.path.join(work, 'i-%d.el' % n); open(el, 'w').write(src.replace('@N@', str(n)))
    out = os.path.join(work, 'i-%d.cg' % n)
    subprocess.run(['timeout', '60', 'valgrind', '--tool=callgrind', '--dump-instr=yes', '--compress-pos=no',
                    '--callgrind-out-file=' + out, b, '-Q', '--batch', '-l', el], capture_output=True, env=env, cwd=work)
    c = collections.Counter(); calls = False
    for line in open(out):
        if line.startswith('calls='): calls = True; continue
        m = re.match(r'0x([0-9a-f]+) \d+ (\d+)', line)
        if m:
            if not calls: c[int(m.group(1), 16)] += int(m.group(2))
            calls = False
    res.append(c); os.remove(out); os.remove(el)
for a in addrs:
    print('%x %.2f' % (a, (res[1][a] - res[0][a]) / (n2 - n1)))
