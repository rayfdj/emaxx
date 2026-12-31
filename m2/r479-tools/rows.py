# rows.py CARGO_TEST_OUTPUT: for each failed test of a cli_parity run, the rows of standard output on
# which Emaxx (left) and GNU (right) differ: their count of the rows GNU printed, and each differing
# row's first three words with both sides' texts cut to COLS characters (second argument, default 0:
# the counts alone).
import ast, re, sys
text = open(sys.argv[1]).read(); cols = int(sys.argv[2]) if len(sys.argv) > 2 else 0
print(re.search(r'test result: .*', text).group(0) if re.search(r'test result: .*', text) else 'no result line')
def first_string(s):
    # the first Rust debug string of a tuple's text: ("...", "...", Some(0))
    m = re.match(r'\s*\("((?:[^"\\]|\\.)*)", "((?:[^"\\]|\\.)*)", (\w+(?:\(-?\d+\))?)\)', s, re.S)
    if not m: return None
    un = lambda t: ast.literal_eval('"' + t.replace("\\'", "'") + '"')
    return un(m.group(1)), un(m.group(2)), m.group(3)
for block in re.split(r'\n---- ', text)[1:]:
    name = block.split()[0]
    l = re.search(r'\n\s+left: (.*)\n\s+right: (.*)', block)
    if not l: print(name, ': no left/right'); continue
    a, b = first_string(l.group(1)), first_string(l.group(2))
    if not a or not b: print(name, ': unparsed'); continue
    la, lb = a[0].splitlines(), b[0].splitlines()
    diff = [i for i in range(max(len(la), len(lb))) if (la[i] if i < len(la) else None) != (lb[i] if i < len(lb) else None)]
    print('%s: %d of %d rows differ (Emaxx printed %d rows); stderr %s; status Emaxx %s GNU %s' % (
        name, len(diff), len(lb), len(la), 'same' if a[1] == b[1] else 'differs', a[2], b[2]))
    ident = lambda r: ' '.join(r.split()[:4])[:60]
    same = [ident(lb[i]) for i in range(len(lb)) if i not in diff]
    print('   differ: ' + '; '.join(ident(lb[i]) if i < len(lb) else '<extra>' for i in diff))
    print('   same:   ' + '; '.join(same))
    if cols:
        for i in diff:
            print('   row %d Emaxx: %s' % (i + 1, (la[i] if i < len(la) else '<none>')[:cols]))
            print('   row %d GNU:   %s' % (i + 1, (lb[i] if i < len(lb) else '<none>')[:cols]))
    if a[1] != b[1] and cols: print('   Emaxx stderr:', a[1][:cols * 2])
