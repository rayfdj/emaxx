# rv_textdiff.py A B: the .text sections of two ELF executables compared byte for byte: sizes, the number of
# differing bytes, and the functions of A (nm's symbols, sorted by address) that hold a differing byte, with
# the count in each.  Needs both sections at one address and of one size to map bytes to functions.
import subprocess, sys, bisect, collections
def text(p):
    for line in subprocess.run(['readelf', '-S', '-W', p], capture_output=True, text=True).stdout.splitlines():
        f = line.replace('[', ' ').replace(']', ' ').split()
        if len(f) > 5 and f[1] == '.text':
            addr, off, size = int(f[3], 16), int(f[4], 16), int(f[5], 16)
            with open(p, 'rb') as h:
                h.seek(off); return addr, h.read(size)
a, b = sys.argv[1], sys.argv[2]
(aa, ta), (ab, tb) = text(a), text(b)
print('.text %s at %#x size %d; %s at %#x size %d' % (a.split('/')[-2], aa, len(ta), b.split('/')[-2], ab, len(tb)))
if ta == tb and aa == ab:
    print('the same, byte for byte'); sys.exit(0)
if len(ta) != len(tb) or aa != ab:
    print('sizes or addresses differ: no map by function'); sys.exit(0)
syms = []
for line in subprocess.run(['nm', '-C', '--defined-only', a], capture_output=True, text=True).stdout.splitlines():
    f = line.split(None, 2)
    if len(f) == 3 and f[1] in 'tTwW':
        syms.append((int(f[0], 16), f[2]))
syms.sort(); keys = [s[0] for s in syms]
cnt = collections.Counter(); n = 0
for i in range(len(ta)):
    if ta[i] != tb[i]:
        n += 1
        j = bisect.bisect_right(keys, aa + i) - 1
        cnt[syms[j] if j >= 0 else (0, '?')] += 1
print('%d differing bytes in %d functions' % (n, len(cnt)))
for (ad, name), c in sorted(cnt.items(), key=lambda x: -x[1])[:40]:
    print('  %6d  %#x %s' % (c, ad, name[:110]))
