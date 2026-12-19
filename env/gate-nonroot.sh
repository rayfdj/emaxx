#!/bin/bash
# gate-nonroot.sh WORKTREE TAG: the complete publication gate (serial_grouped_gate.py --scope full, as CI's
# rust job runs it) of WORKTREE's committed HEAD, run as the non-root user `gate' in its own clone
# /home/gate/val.  Results: /home/gate/out/TAG (artifacts) and /home/user/emaxx-work/val/TAG/gate-nonroot.log,
# whose last line is GATE-NONROOT-DONE.
WT=$1; TAG=$2; V=/home/user/emaxx-work/val/$TAG; mkdir -p $V; L=$V/gate-nonroot.log
HEAD=$(git -C "$WT" rev-parse HEAD) || exit 1
{ echo "source $WT head $HEAD"
  if [ ! -d /home/gate/val/.git ]; then
    runuser -u gate -- git clone -q --no-checkout "$WT" /home/gate/val || exit 1
  fi
  runuser -u gate -- git -C /home/gate/val fetch -q "$WT" "$HEAD" || exit 1
  runuser -u gate -- git -C /home/gate/val checkout -q --detach "$HEAD" || exit 1
  echo "clone head $(runuser -u gate -- git -C /home/gate/val rev-parse HEAD) dirty $(runuser -u gate -- git -C /home/gate/val status --short | wc -l)"
  cd /home/gate/val || exit 1
  runuser -u gate -- env -i HOME=/home/gate PATH=/home/gate/toolchain/1.100.0/bin:/usr/bin:/bin \
    CARGO_HOME=/home/gate/.cargo LANG=C LC_ALL=C RUST_TEST_THREADS=1 CARGO_BUILD_JOBS=2 \
    nice python3 tools/serial_grouped_gate.py --scope full --artifact-root /home/gate/out/$TAG
  echo "gate exit $?"
  echo GATE-NONROOT-DONE
} > $L 2>&1
