# rv_tagscan.py BIN CG1 CG2 N1 N2: the executed tag tests of a vectorlike word in the compare's form on a
# probe's path: for every function of BIN with executed instructions, each place where an executed
# `and $0x7,R' is followed by an executed `cmp $0x5,R' (the form of `x & TAG_MASK == TAG_VECTORLIKE'),
# (executed pads between them skipped), with the instruction before it, those after it and their counts an iteration; and each executed
# `lea -0x5(R),R2' followed by `test $0x7' (TAGGEDP's form), counted.  Uses rv_cgi.py's reader.
import collections, os, re, subprocess, sys
sys.argv, args = [sys.argv[0]], sys.argv[1:]
src = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), 'rv_cgi.py')).read().replace('\nmain()\n', '\n')
exec(src)
binp, a, b, n1, n2 = args[0], args[1], args[2], int(args[3]), int(args[4])
s1, _, _ = parse(a); s2, _, _ = parse(b); d = float(n2 - n1)
per = collections.defaultdict(dict)
for k in set(s1) | set(s2):
    ob, fn, ad = k
    if ob != binp: continue
    v = (s2.get(k, 0) - s1.get(k, 0)) / d
    if abs(v) >= 0.005: per[fn][ad] = v
cmpf = subf = 0
for fn, rows in sorted(per.items(), key=lambda x: -sum(x[1].values())):
    dis = [(ad, t) for ad, t in disasm(binp, min(rows), max(rows) + 16) if ad in rows]
    nop = re.compile(r'(nop|xchg\s+%ax,%ax|cs nop|data16)')
    for i in range(len(dis) - 1):
        m = re.match(r'and\s+\$0x7,(%\w+)$', dis[i][1])
        j = i + 1
        while j < len(dis) - 1 and nop.match(dis[j][1]): j += 1
        wide = lambda r: '%' + {'e': 'r'}.get(r[1], r[1]) + r[2:] if len(r) == 4 and r[1] == 'e' else r
        mc = re.match(r'cmp\s+\$0x5,(%\w+)$', dis[j][1])
        if m and mc and wide(mc.group(1)) == wide(m.group(1)):
            cmpf += 1
            print('compare form in %s (%.2f an iteration):' % (fn.split('::')[-1], rows[dis[i][0]]))
            for k in range(max(0, i - 1), min(len(dis), j + 6)):
                print('   %6.2f  %x: %s' % (rows[dis[k][0]], dis[k][0], re.sub(r'<.*', '', dis[k][1])))
        if re.match(r'lea\s+-0x5\(%\w+\),%\w+$', dis[i][1]) and re.match(r'(test|and)\s+\$0x7,', dis[i + 1][1]):
            subf += 1
            print('subtraction form in %s (%.2f): %x: %s; %s' % (fn.split('::')[-1], rows[dis[i][0]], dis[i][0], dis[i][1], re.sub(r'<.*', '', dis[i + 1][1])))
print('%d compare forms, %d subtraction forms executed' % (cmpf, subf))
