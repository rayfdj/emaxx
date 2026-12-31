# rv_extract_test.py CLI_PARITY.rs TEST_FN OUT.el: the Lisp program of one cli_parity test, the text of the
# first r##"..."## literal after `fn TEST_FN', written to OUT.el as the test's corpus.write would write it.
import sys
src = open(sys.argv[1]).read()
i = src.index('fn ' + sys.argv[2] + '(')
a = src.index('r##"', i) + 4
b = src.index('"##', a)
open(sys.argv[3], 'w').write(src[a:b])
print('%d bytes, %d lines' % (b - a, src[a:b].count('\n')))
