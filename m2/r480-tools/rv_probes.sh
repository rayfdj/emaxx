#!/bin/bash
# rv_probes.sh BIN LABEL [KEEPLIST]: env/probes.sh's probes and run counts, measured by rv_keep.py (the same
# environment and the same totals as env/unit.py), one at a time, into scratch/r480/rvw/probes-LABEL.txt;
# work directories scratch/r480/rvw/pw/LABEL/PROBE (give labels of one length); the callgrind files of the
# probes in KEEPLIST (comma-separated) are kept there.
B=$1; L=$2; K=",${3:--},"
T=/home/user/emaxx-work/m2/r480-tools; E=/home/user/emaxx-work/env; R=/home/user/emaxx-work/scratch/r480/rvw
O=$R/probes-$L.txt; : > $O
for spec in native-funcall:100000:300000 native-apply:100000:300000 native-mapcar:100000:300000 \
  native-mapcar-nat:100000:300000 native-maphash-nat:100000:300000 native-apply-nat:100000:300000 \
  mapcar-bc:200:600 interp-ignore:20000:60000 lex-rec:2000:6000 dyn-rec:2000:6000 apply-11:20000:60000 \
  callint:200:600 callint-p:2000:6000 string-match:20000:60000 killall:2000:6000 replace-match:2000:6000 \
  upcase-unibyte:20000:60000; do
  set -- $(echo $spec | tr ':' ' ')
  k=""; case $K in *,$1,*) k=keep;; esac
  r=$(nice python3 $T/rv_keep.py $B $E/probes/$1.el $2 $3 $R/pw/$L/$1 $k 2>&1 | tail -1)
  echo "$1 $r" >> $O
done
echo PROBES-DONE >> $O
