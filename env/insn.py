# insn.py PROBE.el|startup N1 N2 WORKDIR BIN0 DIS0 BIN1 DIS1: instructions a unit for each binary, split into
# padding (the nop forms the assembler writes to align a target) and the rest, in all and by function, and the
# differences.  Callgrind counts each executed address (--dump-instr=yes); DISn is `objdump -d -C
# --no-show-raw-insn' of BINn, read for which addresses hold padding.  "startup" for the probe measures one
# `-Q --batch --eval nil' (N1 and N2 are not used).  Environment as unit.py.
import bisect, collections, os, re, subprocess, sys
probe, n1, n2, work = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), sys.argv[4]
pairs = [(sys.argv[5], sys.argv[6]), (sys.argv[7], sys.argv[8])]
os.makedirs(work, exist_ok=True)
env = {'HOME': '/root', 'PATH': '/usr/bin:/bin', 'LANG': 'C.UTF-8'}
PAD = re.compile(r'^(?:(?:data16|cs|ds|es|ss|fs|gs)\s+)*(?:nop[wl]?\b|xchg\s+%ax,%ax)')
def padding(dis):
    pads = set(); line_re = re.compile(r'^\s*([0-9a-f]+):\t(.*)$')
    with open(dis, errors='replace') as f:
        for line in f:
            if 'nop' not in line and 'xchg' not in line: continue
            m = line_re.match(line.rstrip('\n'))
            if m and PAD.match(m.group(2).strip()): pads.add(int(m.group(1), 16))
    return pads
def functions(b):
    r = subprocess.run(['nm', '-S', '-C', '--defined-only', b], capture_output=True, text=True).stdout
    rows = []
    for line in r.splitlines():
        m = re.match(r'^([0-9a-f]+) ([0-9a-f]+) [tTwW] (.*)$', line)
        if m: rows.append((int(m.group(1), 16), int(m.group(2), 16), re.sub(r'::h[0-9a-f]{16}$', '', m.group(3))))
    rows.sort(); return rows
def counts(b, args, out):
    r = subprocess.run(['valgrind', '--tool=callgrind', '--dump-instr=yes', '--dump-line=no', '--compress-pos=no',
                        '--callgrind-out-file=' + out, b] + args, capture_output=True, text=True, env=env, cwd=work)
    if not re.search(r'Collected : (\d+)', r.stderr): sys.exit('no total: ' + r.stderr[-800:])
    d = collections.Counter(); skip = False
    with open(out) as f:
        for line in f:
            if line.startswith('calls='): skip = True; continue
            if line.startswith('0x'):
                if skip: skip = False; continue
                a, c = line.split()[:2]; d[int(a, 16)] += int(c)
    os.remove(out); return d
res = []
for i, (b, dis) in enumerate(pairs):
    if probe == 'startup':
        unit = counts(b, ['-Q', '--batch', '--eval', 'nil'], os.path.join(work, 'i-%d.cg' % i)); per = 1
    else:
        src = open(probe).read(); runs = []
        for n in (n1, n2):
            el = os.path.join(work, 'i-%d.el' % n); open(el, 'w').write(src.replace('@N@', str(n)))
            runs.append(counts(b, ['-Q', '--batch', '-l', el], os.path.join(work, 'i-%d-%d.cg' % (i, n)))); os.remove(el)
        a, c = runs; per = n2 - n1; unit = {k: c.get(k, 0) - a.get(k, 0) for k in set(a) | set(c)}
    pads = padding(dis); fns = functions(b); starts = [f[0] for f in fns]
    by = collections.defaultdict(lambda: [0.0, 0.0])
    for addr, c in unit.items():
        if not c: continue
        j = bisect.bisect_right(starts, addr) - 1
        name = fns[j][2] if j >= 0 and addr < fns[j][0] + max(fns[j][1], 1) else '(outside the binary)'
        by[name][1 if addr in pads else 0] += c / per
    res.append(by)
def tot(by, k): return sum(v[k] for v in by.values())
r0, r1 = res
print('%s: rest %.1f -> %.1f (%+.1f); padding %.1f -> %.1f (%+.1f); all %.1f -> %.1f (%+.1f)' % (
    os.path.basename(probe), tot(r0, 0), tot(r1, 0), tot(r1, 0) - tot(r0, 0), tot(r0, 1), tot(r1, 1), tot(r1, 1) - tot(r0, 1),
    tot(r0, 0) + tot(r0, 1), tot(r1, 0) + tot(r1, 1), tot(r1, 0) + tot(r1, 1) - tot(r0, 0) - tot(r0, 1)))
print('  rest diff   padding diff  function')
rows = []
for k in set(r0) | set(r1):
    a, b = r0.get(k, [0, 0]), r1.get(k, [0, 0]); rows.append((b[0] - a[0], b[1] - a[1], k))
lim = 0.25 if probe != 'startup' else 200
for d0, d1, k in sorted(rows, key=lambda x: -(abs(x[0]) + abs(x[1]))):
    if abs(d0) < lim and abs(d1) < lim: continue
    print('%+11.1f %+13.1f  %s' % (d0, d1, k))
