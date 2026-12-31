# rv_cgi.py CG1 CG2 N1 N2 [REGEX [min]]: from two callgrind files of one program at N1 and N2 iterations
# (--dump-instr=yes), the self cost an iteration ((CG2 - CG1) / (N2 - N1)) by function; with REGEX, for
# each function whose "object:function" matches, every instruction of its span with its count an iteration
# (objdump's text beside it) and the calls it makes an iteration.  `min' (default 0.05) is the least count a
# function needs to be listed.  The reviewer's own reader of the format: a position is "instr line", each
# either absolute, `+N', `-N' or `*' against the cost line before; the line after `calls=' is the call's
# inclusive cost at the calling instruction and is no self cost.
import collections, os, re, subprocess, sys

def parse(path):
    name = {'ob': {}, 'fn': {}}
    cur = {'ob': None, 'fn': None, 'cob': None, 'cfn': None}
    selfc = collections.Counter(); calls = collections.Counter(); incl = collections.Counter()
    addr = 0; pend = None
    spec = re.compile(r'^(c?)(ob|fn)=\((\d+)\)(?: (.*))?$')
    with open(path) as f:
        for line in f:
            c0 = line[0]
            if c0 in '0123456789+-*':
                p = line.split()
                a = p[0]
                if a[0] == '+': addr += int(a[1:])
                elif a[0] == '-': addr -= int(a[1:])
                elif a != '*': addr = int(a, 16)
                cost = int(p[2]) if len(p) > 2 else 0
                if pend is not None:
                    k = (cur['ob'], cur['fn'], addr, cur['cob'] or cur['ob'], cur['cfn'])
                    calls[k] += pend; incl[k] += cost
                    pend = None; cur['cob'] = None; cur['cfn'] = None
                else:
                    selfc[(cur['ob'], cur['fn'], addr)] += cost
                continue
            m = spec.match(line.rstrip('\n'))
            if m:
                c, kind, ident, nm = m.groups()
                if nm: name[kind][ident] = nm
                v = name[kind].get(ident, '?' + ident)
                cur[('c' if c else '') + kind] = v
                continue
            if line.startswith('calls='):
                pend = int(line[6:].split()[0])
    return selfc, calls, incl

def disasm(ob, lo, hi):
    out = subprocess.run(['objdump', '-d', '--no-show-raw-insn', '-C', '--start-address=%#x' % lo,
                          '--stop-address=%#x' % hi, ob], capture_output=True, text=True).stdout
    res = []
    for line in out.splitlines():
        m = re.match(r'\s*([0-9a-f]+):\s+(.*)$', line)
        if m: res.append((int(m.group(1), 16), m.group(2).strip()))
    return res

def main():
    a, b, n1, n2 = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
    rx = re.compile(sys.argv[5]) if len(sys.argv) > 5 else None
    least = float(sys.argv[6]) if len(sys.argv) > 6 else 0.05
    s1, c1, _ = parse(a); s2, c2, _ = parse(b); d = float(n2 - n1)
    per = {k: (s2.get(k, 0) - s1.get(k, 0)) / d for k in set(s1) | set(s2)}
    cper = {k: (c2.get(k, 0) - c1.get(k, 0)) / d for k in set(c1) | set(c2)}
    byfn = collections.defaultdict(float)
    for (ob, fn, ad), v in per.items(): byfn[(ob, fn)] += v
    if rx is None:
        tot = 0.0
        for (ob, fn), v in sorted(byfn.items(), key=lambda x: -abs(x[1])):
            tot += v
            if abs(v) >= least: print('%10.2f  %s : %s' % (v, os.path.basename(ob or '?'), fn))
        print('%10.2f  TOTAL' % tot); return
    for (ob, fn), v in sorted(byfn.items(), key=lambda x: -abs(x[1])):
        if abs(v) < least or not rx.search('%s:%s' % (ob, fn)): continue
        rows = {ad: val for (o, f, ad), val in per.items() if o == ob and f == fn and abs(val) >= 0.005}
        print('== %.2f an iteration, %d instructions executed, %s : %s' % (v, len(rows), os.path.basename(ob), fn))
        if rows and os.path.exists(ob) and not ob.endswith('.eln'):
            for ad, text in disasm(ob, min(rows), max(rows) + 16):
                if ad in rows: print('   %6.2f  %x: %s' % (rows[ad], ad, text))
                elif os.environ.get('ALL'): print('           %x: %s' % (ad, text))
        else:
            for ad in sorted(rows): print('   %6.2f  %#x' % (rows[ad], ad))
        for (o, f, ad, co, cf), val in sorted(cper.items(), key=lambda x: x[0][2]):
            if o == ob and f == fn and abs(val) >= 0.005:
                print('   call at %x %6.2f an iteration -> %s' % (ad, val, cf))
main()
