#!/bin/bash
# startup.sh OUT: callgrind's total of `-Q --batch --eval nil', four runs each of the base, the head and
# GNU's binary, alternating, in work directories of one length; one valgrind at a time.
W=/home/user/emaxx-work/scratch/r479/rvw/st; O=$1
for i in 1 2 3 4; do
  for L in b479a h479a gnu0a; do
    mkdir -p $W/$L
    case $L in gnu0a) B=/home/user/emacs/src/emacs;; *) B=/home/user/emaxx-work/bin/$L/emaxx;; esac
    s=$(cd $W/$L && (ulimit -v 3000000; env -i HOME=/root PATH=/usr/bin:/bin LANG=C.UTF-8 timeout 60 valgrind --tool=callgrind \
      --callgrind-out-file=$W/$L/st.cg $B -Q --batch --eval nil 2>&1 | grep -o 'Collected : [0-9]*'))
    echo "$L $i $s" >> $O; rm -f $W/$L/st.cg
  done
done
echo DONE >> $O
