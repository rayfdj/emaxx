#!/bin/bash
# measure.sh OUT LABELS -- PROBES...: unit60.py of each probe (100000/300000) on each label's binary, one
# valgrind at a time, appended to OUT as "LABEL PROBE unit X total1 total2".  Labels: b479a (base),
# h479a (head), gnu0a (GNU's binary, under ulimit -v 3000000).  Work directories of one length.
T=/home/user/emaxx-work/m2/r479-tools; W=/home/user/emaxx-work/scratch/r479/rvw/u
P=/home/user/emaxx-r479/tools/perf/probes
O=$1; shift; LABELS=(); while [ "$1" != "--" ]; do LABELS+=("$1"); shift; done; shift
for p in "$@"; do
  for L in "${LABELS[@]}"; do
    case $L in
      gnu0a) r=$( (ulimit -v 3000000; python3 $T/unit60.py /home/user/emacs/src/emacs $P/$p.el 100000 300000 $W/$L/$p) 2>&1 | tail -1);;
      *) r=$(python3 $T/unit60.py /home/user/emaxx-work/bin/$L/emaxx $P/$p.el 100000 300000 $W/$L/$p 2>&1 | tail -1);;
    esac
    echo "$L $p $r" >> $O
  done
done
echo DONE >> $O
