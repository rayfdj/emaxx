#!/bin/bash
# rv_guard.sh LABEL BINARY PROGRAM.el: one run of a cli_parity program as Corpus::run makes it (the corpus
# directory current and HOME, LC_ALL=C, no input), `--batch -Q -l PROGRAM', under `ulimit -v 3000000' and
# `timeout 60'; output, errors and the exit status to scratch/r480/rvw/guard/LABEL.{out,err,status}.
L=$1; B=$2; P=$3; G=/home/user/emaxx-work/scratch/r480/rvw/guard; D=$G/corpus-$L; mkdir -p $D
cp $P $D/program.el
( cd $D && ulimit -v 3000000 && HOME=$D LC_ALL=C timeout 60 $B --batch -Q -l $D/program.el < /dev/null > $G/$L.out 2> $G/$L.err; echo $? > $G/$L.status )
sed -i "s|$D|CORPUS|g; s|$B|EMACS|g" $G/$L.out $G/$L.err
echo "$L: status $(cat $G/$L.status), $(wc -l < $G/$L.out) lines out, $(wc -c < $G/$L.err) bytes err"
