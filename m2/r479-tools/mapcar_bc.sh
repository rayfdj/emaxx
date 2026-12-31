#!/bin/bash
# mapcar_bc.sh OUT: env/fn.py of probes.sh's mapcar-bc (200/600) for the base against the head in the
# minimal environment (PAD min), the same work directory for both; then the unit of each binary three
# times, alternating (work directories of one length), to see what a run of itself moves.
E=/home/user/emaxx-work/env; W=/home/user/emaxx-work/scratch/r479/rvw; O=$1
B0=/home/user/emaxx-work/bin/b479a/emaxx; B1=/home/user/emaxx-work/bin/h479a/emaxx
python3 $E/fn.py $E/probes/mapcar-bc.el 200 600 $W/fn-min min $B0 $B1 > $O 2>&1
for i in 1 2 3; do
  for L in b479a h479a; do
    r=$(python3 $E/unit.py /home/user/emaxx-work/bin/$L/emaxx $E/probes/mapcar-bc.el 200 600 $W/mb/$L 2>&1 | tail -1)
    echo "$L $i $r" >> $O
  done
done
echo DONE >> $O
