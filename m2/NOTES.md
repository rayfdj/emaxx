# M2 working notes (restarted 19 Dec after the container change)

State: runtime-performance 5e3b449d (round 439 and its CI note), main e3dc98ac (rounds 433-439 merged).
M2 is 10 of 30 (D23, D125, D9, D3, D14, D25, D13, D17, A3.3, D22).  The lost E2 and E3 are recorded in
recovered-e2-e3.md and are being redone on wip/e2 and wip/e3 (worktrees /home/user/emaxx-e2, -e3).

Setup of this container: Rust 1.100.0 (rustup), GNU Emacs at emacs-mirror 636f166c in /home/user/emacs
built with the recorded configuration (frozen-run.yml), the oracle for cli_parity (../emacs/src/emacs).

Waiting on the owner: C5.3 enforcement; the thread items' macOS run; stage 8's CI step; the exclusion of the
process-tests/multiple-threads-waiting abort; the perf runner's `> 0' check; decision stages (mirrors R18,
buffers S11, call-path stage 10); sign-off of the M2 closing tests; `doom install'; round 423's reaping
question; the A4 closure-token question; whether call-process's ISO-2022-JP decode miscount (15,002 against
GNU's 15,000) counts as data loss.

Later plan items: call-path stage 10 (owner); symbols S5e, S6-S8; mirrors R13, R16, R17a; buffers S6-S10;
D4 S5-S10; D2; the workloads run.  The plan files themselves were lost; HANDOVER.md's entries sum them up.

Round recipe: implementer, then one narrow review (callint, callint-p, string-match in every condition);
assemble on the landing branch as Ray (GIT_AUTHOR_*/GIT_COMMITTER_* = Ray, `commit -C c --reset-author');
diff of diffs 0; tools/round_audit.py --base <prev>; rustfmt; validation (release, clippy, gate, the
integration targets); probes; the handover entry; push; CI rust and frozen.

## 19 Dec: setup rebuilt
- GNU 636f166c built in /home/user/emacs ("30.2", native compilation available); Rust 1.100.0; base release of
  round 439 (5e3b449d) in bin/base439 (not pushed: bin/ is ignored); probes rewritten (env/probes/*.el,
  env/probes.sh) and checked on GNU and the base; base figures m2/probes/base439.txt.
- A personal environment "emaxx" (env_01YBFJfGy2YU6GWXUXNg27GS) holds a setup script that builds the same GNU
  and installs Rust 1.100.0 for future sessions; this session stayed on Default.
- main e3dc98ac: rounds 433-439 merged (owner allowed pushing to main as Ray, 19 Dec).
- E3 part 1: wip/e3 e1b6c781, the record's commits 1-14; part 2 running.  E2 running on wip/e2.
- E2 part 1: wip/e2 cd809cf5 (14 commits); probes: callint -8,085, string-match -13.9, killall -991 against
  base439; replace-match +3 (prepare_to_modify_buffer) open; a library test regressed (coding charset
  property); kill-all regression found at hand-back (m2/hookkill.el: GNU (nil nil (... (makunbound (e2-kept)
  t))), r439 (t (e2-kept) ...same log), head (t nil (... (makunbound nil t)))).  Part 2 running (briefs/e2b).
