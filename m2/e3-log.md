# Round E3 (redo): design log

Worktree /home/user/emaxx-e3, branch wip/e3, from runtime-performance 5e3b449d (round 439).
Brief: /home/user/emaxx-work/briefs/e3.txt; rules common.txt; record m2/recovered-e2-e3.md, section E3.
Scratch: /home/user/emaxx-work/scratch/e3/.

## Setup

- No target directory at the start: the first clippy (all targets and features) builds everything.
- GNU's binary is still building (build-gnu.log not at GNU-BUILD-DONE); base439's release still building.
  Tests are written with GNU's answers read from GNU's C; cli_parity is run once GNU is built.

## Commits

