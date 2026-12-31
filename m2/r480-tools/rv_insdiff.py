# rv_insdiff.py BINA CGA1 CGA2 BINB CGB1 CGB2 N1 N2 FNREGEX [context]: one function's executed instructions
# a unit in two binaries, aligned by their text with addresses and jump targets left out (difflib), and
# only the hunks that differ printed, each side's count a unit beside its instruction; then each side's
# executed total, its span in bytes (nm) and the number of instructions in the span.  Uses rv_cgi.py's
# reader.  The function is the one whose name matches FNREGEX with the largest cost.
import collections, difflib, os, re, subprocess, sys
sys.argv, args = [sys.argv[0]], sys.argv[1:]
exec(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'rv_cgi.py')).read().replace('\nmain()\n', '\n'))
ba, a1, a2, bb, b1, b2 = args[0:6]; n1, n2 = int(args[6]), int(args[7]); rx = re.compile(args[8])
ctx = int(args[9]) if len(args) > 9 else 2
def side(binp, c1, c2):
    s1, _, _ = parse(c1); s2, _, _ = parse(c2); d = float(n2 - n1)
    per = collections.defaultdict(dict)
    for k in set(s1) | set(s2):
        ob, fn, ad = k
        if ob == binp and fn and rx.search(fn):
            v = (s2.get(k, 0) - s1.get(k, 0)) / d
            if abs(v) >= 0.0005: per[fn][ad] = v
    fn = max(per, key=lambda f: sum(per[f].values()))
    rows = per[fn]
    dis = [(ad, t) for ad, t in disasm(binp, min(rows), max(rows) + 16) if ad in rows]
    norm = lambda t: re.sub(r'\s+', ' ', re.sub(r'<.*', '', re.sub(r'\b[0-9a-f]{5,}\b(?! *\()', 'ADDR', t))).strip()
    base = re.sub(r"'\d+$", '', fn)
    size = 0
    for line in subprocess.run(['nm', '-C', '-S', binp], capture_output=True, text=True).stdout.splitlines():
        f = line.split(None, 3)
        if len(f) == 4 and f[3] == base: size = int(f[1], 16)
    return fn, [(ad, norm(t), rows[ad]) for ad, t in dis], sum(rows.values()), size
fa, la, ta, sa = side(ba, a1, a2); fb, lb, tb, sb = side(bb, b1, b2)
print('A %s: %.2f a unit, %d instructions executed, %d bytes' % (fa[-60:], ta, len(la), sa))
print('B %s: %.2f a unit, %d instructions executed, %d bytes' % (fb[-60:], tb, len(lb), sb))
sm = difflib.SequenceMatcher(None, [x[1] for x in la], [x[1] for x in lb], autojunk=False)
same = 0.0; da = db = 0.0
for tag, i1, i2, j1, j2 in sm.get_opcodes():
    if tag == 'equal':
        dd = sum(lb[j1 + k][2] - la[i1 + k][2] for k in range(i2 - i1))
        if abs(dd) > 0.0005:
            print('-- same text, counts differ by %+.2f (%x.. / %x..)' % (dd, la[i1][0], lb[j1][0]))
            for k in range(i2 - i1):
                if abs(lb[j1 + k][2] - la[i1 + k][2]) > 0.0005:
                    print('     %8.2f %8.2f  %x %x  %s' % (la[i1 + k][2], lb[j1 + k][2], la[i1 + k][0], lb[j1 + k][0], la[i1 + k][1]))
        continue
    xa = sum(x[2] for x in la[i1:i2]); xb = sum(x[2] for x in lb[j1:j2]); da += xa; db += xb
    print('-- %s: A %.2f a unit, B %.2f (%+.2f)' % (tag, xa, xb, xb - xa))
    for x in la[max(i1 - ctx, 0):i1]: print('       %8.2f  %x: %s' % (x[2], x[0], x[1]))
    for x in la[i1:i2]: print('   A   %8.2f  %x: %s' % (x[2], x[0], x[1]))
    for x in lb[j1:j2]: print('   B   %8.2f  %x: %s' % (x[2], x[0], x[1]))
print('differing hunks: A %.2f, B %.2f (%+.2f); totals %+.2f' % (da, db, db - da, tb - ta))
