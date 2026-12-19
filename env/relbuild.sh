#!/bin/bash
# relbuild.sh WORKTREE TAG: release build of WORKTREE as it stands (Rust 1.100.0) and its image,
# copied to /home/user/emaxx-work/bin/TAG/emaxx (+ emaxx.pdmp).  Log in bin/TAG/build.log.
WT=$1; TAG=$2; OUT=/home/user/emaxx-work/bin/$TAG; mkdir -p $OUT
cd "$WT" || exit 1
export RUSTUP_TOOLCHAIN=1.100.0 LANG=C LC_ALL=C
R=$WT/target/release
{ git log -1 --format=%h; git status --short | wc -l
  nice cargo build --release --locked -j3 --bin emaxx --bin make-fingerprint; echo "build exit $?"
  rm -f $R/emacs-30.2.1* $R/emacs-30.2.11* $R/emacs.pdmp $R/emaxx.pdmp
  EMAXX_IMAGE_FORCE=1 nice sh tools/build-image.sh $R/emaxx; echo "image exit $?"
  cp -p $R/emaxx $OUT/emaxx && cp -p $R/emaxx.pdmp $OUT/emaxx.pdmp && echo RELBUILD-DONE
} > $OUT/build.log 2>&1
