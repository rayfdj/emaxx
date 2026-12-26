#!/bin/bash
# probes.sh BIN LABEL [PAD]: every probe's instructions a unit (unit.py) and startup's total, one at a time,
# into /home/user/emaxx-work/m2/probes/LABEL.txt.
B=$1; L=$2; PAD=${3:-0}; E=/home/user/emaxx-work/env; O=/home/user/emaxx-work/m2/probes; mkdir -p $O
W=/home/user/emaxx-work/scratch/probes-$L; mkdir -p $W; : > $O/$L.txt
for spec in native-funcall:100000:300000 native-apply:100000:300000 native-mapcar:100000:300000 \
  native-mapcar-nat:100000:300000 native-maphash-nat:100000:300000 native-apply-nat:100000:300000 \
  mapcar-bc:200:600 interp-ignore:20000:60000 lex-rec:2000:6000 dyn-rec:2000:6000 apply-11:20000:60000 \
  callint:200:600 callint-p:2000:6000 string-match:20000:60000 killall:2000:6000 replace-match:2000:6000 \
  upcase-unibyte:20000:60000; do
  set -- $(echo $spec | tr ':' ' ')
  r=$(nice python3 $E/unit.py $B $E/probes/$1.el $2 $3 $W/$1 $PAD 2>&1 | tail -1)
  echo "$1 $r" >> $O/$L.txt
done
s=$(cd $W && env -i HOME=/root PATH=/usr/bin:/bin LANG=C.UTF-8 ${PAD:+PAD=$(head -c $PAD /dev/zero | tr '\0' x)} \
  valgrind --tool=callgrind --callgrind-out-file=$W/st.cg $B -Q --batch --eval nil 2>&1 | grep -o 'Collected : [0-9]*')
echo "startup $s" >> $O/$L.txt; rm -rf $W; echo PROBES-DONE >> $O/$L.txt
