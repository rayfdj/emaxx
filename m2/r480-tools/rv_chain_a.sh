#!/bin/bash
# rv_chain_a.sh: the reviewer's measuring chain, one valgrind at a time.
T=/home/user/emaxx-work/m2/r480-tools; R=/home/user/emaxx-work/scratch/r480/rvw; B=/home/user/emaxx-work/bin
G=/home/user/emacs/src/emacs
FOUR="native-base native-delq native-window-nil native-window"
KEEP4=native-base,native-delq,native-window-nil,native-window
# A: the four probes of questions 5 and 6, the head, GNU and the control.
$T/rv_native.sh $B/v480a/emaxx v480a $KEEP4 $FOUR
$T/rv_native.sh $G gnu0a $KEEP4 $FOUR
$T/rv_native.sh $B/k480a/emaxx k480a $KEEP4 $FOUR
echo A-DONE > $R/chain-a.done
# B: probes.sh's probes, the control and the head, and startup, four runs each, alternating.
$T/rv_probes.sh $B/k480a/emaxx k480a lex-rec,mapcar-bc
$T/rv_probes.sh $B/v480a/emaxx v480a lex-rec,mapcar-bc
$T/rv_startup.sh $R/startup.txt 4 k480a v480a
echo B-DONE > $R/chain-b.done
# C: the other 39 native probes, the head, GNU, the control.
REST="native-apply native-assoc native-bare-symbol native-boundp native-char-table-p native-concat native-cons native-current-buffer native-default-boundp native-default-value native-eqlsign native-funcall-native native-funcall-subr native-funcall native-geq native-keywordp native-local-variable-p native-logand native-mapcar native-maphash native-max native-member native-min native-minus native-nth-var native-nth native-plist-pos native-plist native-plus native-point native-purecopy native-quo native-recordp native-set-default native-subr native-symbol-name-pos native-symbol-name native-symbol-with-pos-p native-vectorp"
KEEPV=native-apply,native-assoc,native-funcall-native,native-funcall-subr,native-funcall,native-mapcar,native-maphash,native-plist,native-symbol-name,native-plist-pos,native-symbol-name-pos,native-quo,native-point,native-member
$T/rv_native.sh $B/v480a/emaxx v480a $KEEPV $REST
$T/rv_native.sh $G gnu0a - $REST
$T/rv_native.sh $B/k480a/emaxx k480a - $REST
echo C-DONE > $R/chain-c.done
