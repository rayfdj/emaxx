#!/bin/bash
# rv_native.sh BIN LABEL KEEPLIST PROBES...: rv_keep.py of each native probe (100000 and 300000), one at a
# time, a line a probe appended to scratch/r480/rvw/np-LABEL.txt; the callgrind files are kept under
# scratch/r480/rvw/np/LABEL/PROBE/ for the probes named in KEEPLIST (comma-separated; `-' for none).
# GNU's binary runs under `ulimit -v 3000000'.  Give labels of one length.
B=$1; L=$2; K=",$3,"; shift 3
T=/home/user/emaxx-work/m2/r480-tools; R=/home/user/emaxx-work/scratch/r480/rvw; P=/home/user/emaxx-r480/tools/perf/probes
O=$R/np-$L.txt
for p in "$@"; do
  k=""; case $K in *,$p,*) k=keep;; esac
  if [ "$B" = /home/user/emacs/src/emacs ]; then
    r=$( (ulimit -v 3000000; nice python3 $T/rv_keep.py $B $P/$p.el 100000 300000 $R/np/$L/$p $k) 2>&1 | tail -1)
  else
    r=$(nice python3 $T/rv_keep.py $B $P/$p.el 100000 300000 $R/np/$L/$p $k 2>&1 | tail -1)
  fi
  echo "$p $r" >> $O
done
echo DONE >> $O
