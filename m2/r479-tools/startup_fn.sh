#!/bin/bash
# startup_fn.sh OUT RUNS FUNCTION-REGEX: the self cost of the functions matching the regex (callgrind_annotate,
# --inclusive=no) and the total in RUNS startup runs (`-Q --batch --eval nil') of the base and the head,
# alternating, work directories of one length, one valgrind at a time: what a function that runs once
# moves from a run to the next of one binary.
W=/home/user/emaxx-work/scratch/r479/rvw/sf; O=$1; N=$2; R=$3
for i in $(seq 1 $N); do
  for L in b479a h479a; do
    mkdir -p $W/$L
    t=$(cd $W/$L && env -i HOME=/root PATH=/usr/bin:/bin LANG=C.UTF-8 timeout 60 valgrind --tool=callgrind \
      --callgrind-out-file=$W/$L/s.cg /home/user/emaxx-work/bin/$L/emaxx -Q --batch --eval nil 2>&1 | grep -o 'Collected : [0-9]*')
    f=$(callgrind_annotate --inclusive=no --threshold=100 $W/$L/s.cg | grep -E "$R" | awk '{gsub(",","",$1); print $1}' | tr '\n' ' ')
    echo "$L $i $t fn $f" >> $O; rm -f $W/$L/s.cg
  done
done
echo DONE >> $O
