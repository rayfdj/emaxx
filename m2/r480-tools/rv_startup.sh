#!/bin/bash
# rv_startup.sh OUT RUNS LABEL1 LABEL2 ...: `-Q --batch --eval nil' under callgrind, RUNS rounds, the
# binaries bin/LABEL/emaxx alternating in the order given, one at a time; a line "LABEL total" a run into OUT.
# Work directories scratch/r480/rvw/st/LABEL (labels of one length); the first run's callgrind file is kept.
O=$1; N=$2; shift 2
R=/home/user/emaxx-work/scratch/r480/rvw; B=/home/user/emaxx-work/bin
for i in $(seq 1 $N); do
  for L in "$@"; do
    W=$R/st/$L; mkdir -p $W
    s=$(cd $W && env -i HOME=/root PATH=/usr/bin:/bin LANG=C.UTF-8 \
      valgrind --tool=callgrind --callgrind-out-file=$W/st-$i.cg $B/$L/emaxx -Q --batch --eval nil 2>&1 | grep -o 'Collected : [0-9]*')
    echo "$L run $i $s" >> $O
    [ $i -gt 1 ] && rm -f $W/st-$i.cg
  done
done
echo STARTUP-DONE >> $O
