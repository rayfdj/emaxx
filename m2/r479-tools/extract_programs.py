# extract_programs.py CLI_PARITY.rs OUTDIR: write the Lisp program of each of the round's two tests
# (the raw string after corpus.write("NAME", ...)) to OUTDIR/NAME.
import re, sys, os
src = open(sys.argv[1]).read(); out = sys.argv[2]; os.makedirs(out, exist_ok=True)
for name in ('native-funcall-collection-due.el', 'native-funcall-collection-counter.el'):
    m = re.search(r'"%s",\s*r##"(.*?)"##' % re.escape(name), src, re.S)
    if not m: sys.exit('no program ' + name)
    open(os.path.join(out, name), 'w').write(m.group(1))
    print(name, len(m.group(1).splitlines()), 'lines')
