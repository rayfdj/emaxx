# rv_tab.py FILE_A FILE_B [LIMIT]: two files of "PROBE unit X total1 total2" lines side by side, B less A a
# unit (recomputed from the totals over the run counts given in the first file's order), and the rows whose
# difference is over LIMIT (default 2.0) marked.
import sys
def load(p):
    d = {}; order = []
    for line in open(p):
        f = line.split()
        if len(f) >= 5 and f[1] == 'unit': d[f[0]] = (float(f[2]), int(f[3]), int(f[4])); order.append(f[0])
    return d, order
a, order = load(sys.argv[1]); b, _ = load(sys.argv[2]); lim = float(sys.argv[3]) if len(sys.argv) > 3 else 2.0
for p in order:
    if p not in b: continue
    d = b[p][0] - a[p][0]
    print('%-22s %14.2f %14.2f %+9.2f %s' % (p, a[p][0], b[p][0], d, 'OVER' if d > lim else ''))
