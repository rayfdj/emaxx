#!/bin/bash
# rv_vgdb_args.sh LABEL N: the arguments of every call of `live_small_vector_holding' (the block and the
# address asked about) in the lex-rec probe's run of N units on bin/LABEL/emaxx, under callgrind with the
# same work directory, file name, arguments and environment as rv_keep.py's run, read through valgrind's
# gdbserver: a line "LSVH block address" a call into scratch/r480/rvw/lexrec-args-LABEL-N.txt, and
# valgrind's own output (its total, to compare with the measured run's) beside it.
L=$1; N=$2
R=/home/user/emaxx-work/scratch/r480/rvw; B=/home/user/emaxx-work/bin/$L/emaxx; W=$R/pw/$L/lex-rec
A=0x$(nm $B | grep 'live_small_vector_holding$' | cut -d' ' -f1)
mkdir -p $W; sed "s/@N@/$N/g" /home/user/emaxx-work/env/probes/lex-rec.el > $W/u-$N.el
( cd $W && exec env -i HOME=/root PATH=/usr/bin:/bin LANG=C.UTF-8 timeout 900 valgrind --tool=callgrind --dump-instr=yes \
    --callgrind-out-file=$W/$N.cg --vgdb=yes --vgdb-error=0 $B -Q --batch -l $W/u-$N.el ) > $R/lexrec-args-$L-$N.vg.log 2>&1 &
sleep 4
P=$(pgrep -f "valgrind.bin .*--vgdb-error=0 $B" | head -1)
cat > $R/lexrec-args-$L-$N.gdb <<G
set pagination off
set confirm off
target remote | env -i PATH=/usr/bin:/bin vgdb --pid=$P
break *$A
commands
silent
printf "LSVH %lx %lx\n", \$rdi, \$rsi
continue
end
continue
G
gdb -q -batch -x $R/lexrec-args-$L-$N.gdb $B > $R/lexrec-args-$L-$N.txt 2>&1
wait
rm -f $W/u-$N.el $W/$N.cg
echo "$L $N: $(grep -c '^LSVH' $R/lexrec-args-$L-$N.txt) calls, $(grep -o 'Collected : [0-9]*' $R/lexrec-args-$L-$N.vg.log)"
