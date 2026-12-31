#!/bin/bash
# relbuild.sh WORKTREE TAG: release build (Rust 1.100.0) of WORKTREE's tree as it stands, HEAD with its
# uncommitted and untracked files, and its image, copied to /home/user/emaxx-work/bin/TAG/emaxx
# (+ emaxx.pdmp).  Log in bin/TAG/build.log; its first two lines are the commit and the count of files
# that differ from it.
#
# The build is made in one fixed tree, /home/user/emaxx-rel, never in WORKTREE: the crate's hash is the
# build tree's path (releases of rounds 477 to 480 carry four different ones), the hash is in every
# symbol's name, and the names decide where functions stand, so two releases of one source built in two
# worktrees differ in placement (round 480: 14,657 instructions of startup, 290.9 a unit of callint).
# One build at a time (a lock); a deleted tracked file is refused.
WT=$(cd "$1" && pwd) || exit 1; TAG=$2; [ -n "$TAG" ] || exit 1
REL=/home/user/emaxx-rel; OUT=/home/user/emaxx-work/bin/$TAG; mkdir -p "$OUT"
exec 9> /home/user/emaxx-work/env/.relbuild.lock; flock 9
export RUSTUP_TOOLCHAIN=1.100.0 LANG=C LC_ALL=C
R=$REL/target/release
{ git -C "$WT" log -1 --format=%h
  H=$(git -C "$WT" rev-parse HEAD) || exit 1
  { git -C "$WT" diff --name-only HEAD; git -C "$WT" ls-files -o --exclude-standard; } | sort -u > "$OUT/overlay.txt"
  wc -l < "$OUT/overlay.txt"
  cd $REL || exit 1
  git checkout -q -f --detach "$H" && git clean -fdq || { echo "checkout failed"; exit 1; }
  while IFS= read -r f; do
    [ -f "$WT/$f" ] || { echo "refused: $f is deleted in the worktree"; exit 1; }
    cmp -s "$WT/$f" "$REL/$f" || { mkdir -p "$(dirname "$REL/$f")" && cp "$WT/$f" "$REL/$f"; } || exit 1
  done < "$OUT/overlay.txt"
  echo "tree $(git rev-parse --short HEAD) with $(git status --short | wc -l) changed"
  nice cargo build --release --locked -j3 --bin emaxx --bin make-fingerprint; echo "build exit $?"
  rm -f $R/emacs-30.2.1* $R/emacs-30.2.11* $R/emacs.pdmp $R/emaxx.pdmp
  EMAXX_IMAGE_FORCE=1 nice sh tools/build-image.sh $R/emaxx; echo "image exit $?"
  cp -p $R/emaxx "$OUT/emaxx" && cp -p $R/emaxx.pdmp "$OUT/emaxx.pdmp" && echo RELBUILD-DONE
} > "$OUT/build.log" 2>&1
