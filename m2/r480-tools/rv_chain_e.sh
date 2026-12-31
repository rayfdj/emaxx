#!/bin/bash
# rv_chain_e.sh: the reviewer's third chain, one valgrind at a time, after the second.
T=/home/user/emaxx-work/m2/r480-tools; R=/home/user/emaxx-work/scratch/r480/rvw; B=/home/user/emaxx-work/bin
G=/home/user/emacs/src/emacs
while pgrep -f "rv_chain_d.sh" > /dev/null; do sleep 5; done
# GNU's `funcall' (left out of the second chain by a slip in its argument list).
$T/rv_native.sh $G gnu0a native-funcall native-funcall
echo E1-DONE > $R/chain-e1.done
# The form not landed (bin/h480a) on the native probes the log says it made cheaper, callgrind files kept.
P="native-funcall native-apply native-assoc native-symbol-name native-plist native-mapcar native-maphash native-funcall-subr native-funcall-native native-quo"
$T/rv_native.sh $B/h480a/emaxx h480a $(echo $P | tr ' ' ',') $P
# `quo' with every reader on the subtraction (bin/f480w) and on the control, for arith_driver.
$T/rv_native.sh $B/f480w/emaxx f480w native-quo native-quo
$T/rv_native.sh $B/k480a/emaxx k480a native-quo native-quo native-funcall native-apply native-assoc
echo E2-DONE > $R/chain-e2.done
