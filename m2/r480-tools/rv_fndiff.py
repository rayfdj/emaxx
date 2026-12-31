# rv_fndiff.py CGA1 CGA2 CGB1 CGB2 N1 N2 [min]: the self cost a unit by function for two binaries (A: the
# files CGA1, CGA2 at N1 and N2 runs; B likewise) and B less A, the largest differences first (rows of at
# least `min', default 0.3), then the totals.  Functions are matched by name; the object is left out.
import collections, re, sys
sys.argv_saved = sys.argv
def parse(path):
    name = {}; fn = None; cost = collections.Counter(); calls = collections.Counter(); pend = None; cfn = None
    spec = re.compile(r'^(c?)fn=\((\d+)\)(?: (.*))?$')
    for line in open(path):
        c0 = line[0]
        if c0 in '0123456789+-*':
            p = line.split()
            if pend is not None:
                calls[cfn] += pend; pend = None
            else:
                cost[fn] += int(p[2]) if len(p) > 2 else 0
            continue
        m = spec.match(line.rstrip('\n'))
        if m:
            c, ident, nm = m.groups()
            if nm: name[ident] = nm
            if c: cfn = name.get(ident, '?' + ident)
            else: fn = name.get(ident, '?' + ident)
            continue
        if line.startswith('calls='): pend = int(line[6:].split()[0])
    return cost, calls
def unit(c1, c2, d):
    return {k: (c2.get(k, 0) - c1.get(k, 0)) / d for k in set(c1) | set(c2)}
a1, a2, b1, b2 = sys.argv[1:5]; n1, n2 = int(sys.argv[5]), int(sys.argv[6])
least = float(sys.argv[7]) if len(sys.argv) > 7 else 0.3
d = float(n2 - n1)
(ca1, ka1), (ca2, ka2), (cb1, kb1), (cb2, kb2) = parse(a1), parse(a2), parse(b1), parse(b2)
ua, ub = unit(ca1, ca2, d), unit(cb1, cb2, d); ka, kb = unit(ka1, ka2, d), unit(kb1, kb2, d)
rows = sorted(((ub.get(k, 0) - ua.get(k, 0), k) for k in set(ua) | set(ub)), key=lambda x: -abs(x[0]))
print('%10s %12s %12s %10s %10s  function' % ('B-A', 'A', 'B', 'calls A', 'calls B'))
for dv, k in rows:
    if abs(dv) < least: break
    print('%+10.2f %12.2f %12.2f %10.3f %10.3f  %s' % (dv, ua.get(k, 0), ub.get(k, 0), ka.get(k, 0), kb.get(k, 0), (k or '?')[:100]))
print('total A %.2f, B %.2f, B-A %+.2f' % (sum(ua.values()), sum(ub.values()), sum(ub.values()) - sum(ua.values())))
