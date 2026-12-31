#!/bin/bash
# rv_chain_d.sh: the reviewer's second chain, one valgrind at a time; it waits for the first chain's
# native runs of the head to end.
T=/home/user/emaxx-work/m2/r480-tools; R=/home/user/emaxx-work/scratch/r480/rvw; B=/home/user/emaxx-work/bin
G=/home/user/emacs/src/emacs; E=/home/user/emaxx-work/env
while pgrep -f "rv_native.sh /home/user/emaxx-work/bin/v480a" > /dev/null; do sleep 5; done
# GNU: the three other probes over the bound and nine more.
$T/rv_native.sh $G gnu0a native-funcall native-quo native-point native-apply native-assoc native-purecopy \
  native-funcall-subr native-member native-mapcar native-maphash native-symbol-name native-current-buffer native-plist
echo D1-DONE > $R/chain-d1.done
# The words the collector asks `live_small_vector_holding' about in lex-rec, the control and the head.
cp -p $R/pw/k480a/lex-rec/2000.cg $R/lexrec-k480a-2000.cg; cp -p $R/pw/k480a/lex-rec/6000.cg $R/lexrec-k480a-6000.cg
cp -p $R/pw/v480a/lex-rec/2000.cg $R/lexrec-v480a-2000.cg; cp -p $R/pw/v480a/lex-rec/6000.cg $R/lexrec-v480a-6000.cg
cp -p $R/pw/k480a/mapcar-bc/200.cg $R/mapcarbc-k480a-200.cg; cp -p $R/pw/k480a/mapcar-bc/600.cg $R/mapcarbc-k480a-600.cg
cp -p $R/pw/v480a/mapcar-bc/200.cg $R/mapcarbc-v480a-200.cg; cp -p $R/pw/v480a/mapcar-bc/600.cg $R/mapcarbc-v480a-600.cg
$T/rv_vgdb_args.sh k480a 2000 >> $R/lexrec-args.log 2>&1
$T/rv_vgdb_args.sh v480a 2000 >> $R/lexrec-args.log 2>&1
echo D1B-DONE > $R/chain-d1b.done
# mapcar-bc and lex-rec twice more on each binary (the spread of one binary's runs), work directories as before.
for i in 2 3; do
  for L in k480a v480a; do
    for spec in mapcar-bc:200:600 lex-rec:2000:6000; do
      set -- $(echo $spec | tr ':' ' ')
      r=$(nice python3 $T/rv_keep.py $B/$L/emaxx $E/probes/$1.el $2 $3 $R/pw/$L/$1 2>&1 | tail -1)
      echo "$L run $i $1 $r" >> $R/spread.txt
    done
  done
done
echo D2-DONE > $R/chain-d2.done
# The form not landed (bin/h480a, every reader on the subtraction) against the control, callgrind files kept.
for L in k480a h480a; do
  for spec in string-match:20000:60000 apply-11:20000:60000 mapcar-bc:200:600; do
    set -- $(echo $spec | tr ':' ' ')
    r=$(nice python3 $T/rv_keep.py $B/$L/emaxx $E/probes/$1.el $2 $3 $R/pw4/$L/$1 keep 2>&1 | tail -1)
    echo "$L $1 $r" >> $R/q4-probes.txt
  done
done
echo D3-DONE > $R/chain-d3.done
