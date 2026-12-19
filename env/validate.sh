#!/bin/bash
# validate.sh WORKTREE TAG: the landing validation of WORKTREE as it stands, into
# /home/user/emaxx-work/val/TAG/: the release build and image (relbuild.sh, bin/TAG), clippy as CI runs it,
# rustfmt, and the complete publication gate as CI's rust job runs it (serial_grouped_gate.py --scope full).
# VALIDATE-DONE is the last line of val/TAG/summary.txt.
WT=$1; TAG=$2; V=/home/user/emaxx-work/val/$TAG; mkdir -p $V
export RUSTUP_TOOLCHAIN=1.100.0
cd "$WT" || exit 1
{ echo "head $(git log -1 --format=%h) dirty $(git status --short | wc -l)"
  /home/user/emaxx-work/env/relbuild.sh "$WT" "$TAG"; echo "release: $(tail -1 /home/user/emaxx-work/bin/$TAG/build.log)"
  cargo fmt --check > $V/fmt.log 2>&1; echo "fmt exit $?"
  LANG=C LC_ALL=C nice cargo clippy --locked --all-targets --all-features -j2 -- -D warnings > $V/clippy.log 2>&1; echo "clippy exit $?"
  LANG=C LC_ALL=C RUST_TEST_THREADS=1 CARGO_BUILD_JOBS=2 nice python3 tools/serial_grouped_gate.py --scope full \
    --artifact-root $V/gate > $V/gate.log 2>&1; echo "gate exit $?"
  echo VALIDATE-DONE
} > $V/summary.txt 2>&1
