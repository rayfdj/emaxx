#!/bin/bash
# rv_gdb_args.sh LABEL N: as rv_vgdb_args.sh, but the program run directly under gdb (no valgrind; gdb
# turns address-space randomization off), where the kernel starts the program break at a page boundary:
# the arguments of every call of `live_small_vector_holding' in lex-rec's run of N units, a line
# "LSVH block address" a call, into scratch/r480/rvw/lexrec-native-LABEL-N.txt, and the break's start
# (sbrk's first answer) on a line "BRK".
L=$1; N=$2
R=/home/user/emaxx-work/scratch/r480/rvw; B=/home/user/emaxx-work/bin/$L/emaxx; W=$R/pw/$L/lex-rec
A=0x$(nm $B | grep 'live_small_vector_holding$' | cut -d' ' -f1)
mkdir -p $W; sed "s/@N@/$N/g" /home/user/emaxx-work/env/probes/lex-rec.el > $W/u-$N.el
cat > $R/lexrec-native-$L-$N.gdb <<G
set pagination off
set confirm off
set startup-with-shell off
set environment HOME /root
set environment PATH /usr/bin:/bin
set environment LANG C.UTF-8
break *$A
commands
silent
printf "LSVH %lx %lx\n", \$rdi, \$rsi
continue
end
run -Q --batch -l $W/u-$N.el
G
( cd $W && env -i HOME=/root PATH=/usr/bin:/bin LANG=C.UTF-8 timeout 300 gdb -q -batch -x $R/lexrec-native-$L-$N.gdb $B ) > $R/lexrec-native-$L-$N.txt 2>&1
rm -f $W/u-$N.el
echo "$L $N native: $(grep -c '^LSVH' $R/lexrec-native-$L-$N.txt) calls"
