# rv_closing.py HEAD.txt GNU.txt [BASE.txt]: the closing table from the reviewer's own files of
# "PROBE unit X total1 total2" lines: head, GNU, the excess as the plan's 5.1 measures it
# ((head - head's loop) - (GNU - GNU's loop)), 5.7's bound as 5.10 states it, and the margin; only the
# probes present in both files.
import sys
def load(p):
    d = {}
    for line in open(p):
        f = line.split()
        if len(f) >= 5 and f[1] == 'unit': d[f[0].replace('native-', '')] = (int(f[4]) - int(f[3])) / 200000.0
    return d
h, g = load(sys.argv[1]), load(sys.argv[2]); b = load(sys.argv[3]) if len(sys.argv) > 3 else {}
bound = {'window': 9.5, 'window-nil': 9.5, 'funcall': 18.5, 'apply': 18.5, 'point': 8.5, 'purecopy': 13.5, 'base': 0.5}
lh, lg = h['base'], g['base']
rows = []
for p in h:
    if p in g:
        ex = (h[p] - lh) - (g[p] - lg); bd = bound.get(p, 3.5); rows.append((ex - bd, p, h[p], g[p], ex, bd))
print('loops: head %.2f, GNU %.2f%s' % (lh, lg, (', control %.2f' % b['base']) if b else ''))
for over, p, hv, gv, ex, bd in sorted(rows, key=lambda r: -r[0]):
    print('%-18s head %8.2f GNU %8.2f excess %+8.2f bound %5.1f %-12s%s' % (p, hv, gv, ex, bd,
          ('OVER %+.2f' % over) if over > 0 else 'within', (' control %8.2f' % b[p]) if p in b else ''))
print('%d probes: %d over, %d within' % (len(rows), sum(1 for r in rows if r[0] > 0), sum(1 for r in rows if r[0] <= 0)))
