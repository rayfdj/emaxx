#!/usr/bin/env python3
"""ci_ratios.py ART: the frozen run's timings, Emaxx against GNU.

ART is the unpacked artifact of a frozen-run.yml run (its compat/frozen-*/
tree).  Prints setup, test bodies and the whole, each side's sum and the
ratio; process-tests' bodies; the bodies without process-tests, and
without it and the eglot file; the median of the per-file body ratios
over the files whose body took GNU more than a second; the five widest
other body gaps.
"""
import glob
import json
import os
import statistics
import sys

art = sys.argv[1]
files = {}
for d in glob.glob(os.path.join(art, 'compat', 'frozen-*', 'test', '**', '*.compat'), recursive=True):
    name = d.split('/test/', 1)[1][:-len('.compat')]
    side = {}
    for who in ('oracle', 'emaxx'):
        p = os.path.join(d, who + '.execution.json')
        if not os.path.exists(p):
            break
        proc = json.load(open(p))['process']

        def secs(k):
            v = proc.get(k)
            return v['secs'] + v['nanos'] / 1e9 if v else 0.0
        side[who] = (secs('setup_elapsed'), secs('test_elapsed'))
    if len(side) == 2:
        files[name] = side

def total(names, i):
    return (sum(files[n]['emaxx'][i] for n in names), sum(files[n]['oracle'][i] for n in names))

names = list(files)
se, sg = total(names, 0)
be, bg = total(names, 1)
print('files %d' % len(names))
print('setup %.1f / %.1f (%.3f)' % (se, sg, se / sg))
print('bodies %.1f / %.1f (%.3f)' % (be, bg, be / bg))
print('all %.1f / %.1f (%.3f); GNU suite %.0f s' % (se + be, sg + bg, (se + be) / (sg + bg), sg + bg))
pt = 'src/process-tests'
if pt in files:
    print('process-tests bodies %.2f / %.2f' % (files[pt]['emaxx'][1], files[pt]['oracle'][1]))
no_pt = [n for n in names if n != pt]
e, g = total(no_pt, 1)
print('bodies without process-tests %.3f' % (e / g))
no_pt_eg = [n for n in no_pt if n != 'lisp/progmodes/eglot-tests']
e, g = total(no_pt_eg, 1)
print('bodies without process-tests and eglot %.3f' % (e / g))
big = [n for n in names if files[n]['oracle'][1] > 1.0]
ratios = [files[n]['emaxx'][1] / files[n]['oracle'][1] for n in big]
print('median body ratio over %d files with GNU body > 1 s: %.3f' % (len(big), statistics.median(ratios)))
gaps = sorted(no_pt, key=lambda n: files[n]['emaxx'][1] - files[n]['oracle'][1], reverse=True)[:6]
for n in gaps:
    print('  %s %.2f / %.2f' % (n, files[n]['emaxx'][1], files[n]['oracle'][1]))
