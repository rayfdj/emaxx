#!/bin/bash
# mutants.sh MODE...: the `native_funcall_' filter of cli_parity on the instrumented scratch copy's gate
# build, once for each RV_MODE (instrument.py), one run at a time; the run's output in
# scratch/r479/rvw/rv-mode-MODE.txt and its summary by rows.py.
W=/home/user/emaxx-work/scratch/r479/rvw; T=/home/user/emaxx-work/m2/r479-tools
cd /home/user/emaxx-work/scratch/r479/rv || exit 1
export RUSTUP_TOOLCHAIN=1.100.0
for m in "$@"; do
  (RV_MODE=$m cargo test --profile gate -j2 --test cli_parity native_funcall_ 2>&1; echo "exit $?") > $W/rv-mode-$m.txt 2>&1
  echo "== RV_MODE=$m"; python3 $T/rows.py $W/rv-mode-$m.txt
done
