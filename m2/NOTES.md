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

## 19 Dec: E2 part 2 accepted (wip/e2 06b3707b)
- Six commits, Ray/Ray, attribution grep 0.  m2/hookkill.el on e2p2a and e2p2b gives GNU's
  (nil nil ((makunbound nil t) (makunbound (e2-kept) t))).
- Part 1's failing library test was the locale: under LANG=C LC_ALL=C (the gate's) it passes
  (checked myself in the e2 worktree: 1 passed, 0 failed).
- Probes (e2p2a/e2p2b against base439): replace-match 31,960.2 -> 31,715.2, killall 36,985.9 ->
  35,042.9, callint 1,165,476 -> 1,155,159, string-match 2,591.6 -> 2,577.7; mapcar-bc +22.7 under
  probes.sh, by function layout (PAD min -8.8).
- Census 292: ROOTED 130, NOTHING BETWEEN 29, NO LISP VALUE 46, FIXED 8, LEFT 50, UNREAD 29;
  statics 39: ROOTED 14, NO LISP VALUE 17, LEFT 8 (tty closures, WALK_LAYOUTS: E3's).
- Part 3 dispatched (same agent): treesit.rs:191 pattern_expand, the 29 UNREAD, final checks and
  probes (e2final).
- Found, not this round's (for round 440's "Found after the scope lock"): kill-all's watcher that
  sets then kills the hook gets the value from before the watchers; a watcher that kills and
  re-makes the binding gets the new list in the new binding; GNU's later deletions into the dead
  cons not followed; the library tests need the gate's environment (three LANG=C, one non-root).

## 19 Dec: E3 part 2 accepted (wip/e3 ec65ed8a)
- 19 commits (record items 15-31 done), Ray/Ray, attribution grep 0.  Round's 13 cli_parity
  tests pass plain and under GC_VERIFY; audit at 5c191c44 HARD 0, R2 4.
- Probes against base439: upcase-unibyte 8,129.5 -> 7,992.6, callint 1,165,476 -> 1,164,896.8,
  replace-match -8.1, startup -37k; mapcar-bc +16.5 (by function +5.5 PAD min, +1.2 PAD 1000:
  hash seed and loader, layout).
- Item 15's trigger: the bell was timing; keys sent after the menu is up give GNU's menu.
- Point 2 (tty face spans): base439 read freed spans (2 ("brown" ...)); head sound but realizes all
  20 kept spans then escape-glyph (21) where GNU realizes in buffer order at each stop (2).  The
  renderer's design (display_face_jobs after layout); recorded as found after the scope lock.
- Found, not this round's: GNU 30.2 Fatal error 11 with x-popup-menu from pre-redisplay-function
  or menu-bar-update-hook on a tty; replace-match reads NEWTEXT's characters before the
  before-change hooks (GNU copies after: an aset in a hook changes what is inserted); the tty
  renderer's face order and liveness.
- Part 3 dispatched (same agent): borrows.py and heapfields.py, every site read; E2's LEFT sites
  (47 tty, window-config restore, mode_line row, tty closures and statics, WALK_LAYOUTS); final
  checks and probes (e3final).

## 19 Dec: round 440 (E2) reviewed and fixed
- E2 part 3 (wip/e2 535e3507): treesit pattern_expand in Fmapconcat's form (test), 5 census fixes
  (535e3507), census UNREAD 0.  Review (m2/r440-review.md): no cheat; one regression F1 (treesit
  named treesit-pattern-expand by its text: after unintern void-function where GNU and base expand);
  census misclasses backend.rs:721 (NO LISP VALUE) and vm.rs:5302 (NOTHING BETWEEN), corrected in
  census/.  Fixed by me: c12897ea (test, GNU ("(a b [c d])" "(a) b")) and 7788dcd8 (KEY_NAMES entry,
  cached_symbol!).  Both treesit tests pass plain and under GC_VERIFY; clippy clean.
- The container runs as root: two library tests (write-protected save; unwritable byte-compile
  target) cannot fail as root and the serial gate stops at the first failing group.  New:
  env/gate-user-setup.sh (user `gate', own toolchain copy and registry, /home/gate/emacs -> GNU) and
  env/gate-nonroot.sh WORKTREE TAG (the full gate as `gate' in /home/gate/val).
- Final probes (bin/r440fin, 7788dcd8) against base439: callint 1,152,894.0, killall 35,042.9,
  replace-match 31,715.6, string-match 2,577.6, callint-p 17,315.4, startup 121,141,449; lex-rec
  +2.8 (fn.py: +2.6 PAD min / -26.2 PAD 1000, all the conservative stack scan) and mapcar-bc +20.6
  (-1.2 / +0.9): layout.
- Entry drafts: scratch/r440-entry.md, scratch/r440-found.md (not pushed: scratch/ is ignored).

## Round 440 landed (19 Dec)
- runtime-performance 3652d483 (fast-forward 5e3b449d..7788dcd8, then the HANDOVER entry). 26 commits, Ray/Ray, grep 0.
- Non-root gate at 7788dcd8: GROUPED GATE PASSED, 3,887 passed, 0 failed, 2 ignored; cli 30, cli_parity 233, ert_runner 3, native_comp_identity 1, native_thread_continuations 18, package_lifecycle 5, runtime_ownership 7, runtime_forgotten_handle 1; doctests 9 + 18; harness 59.
- dump_emacs_portable_restores_context_and_reports_native_image_limit passes in the non-root LANG=C gate; the root run without LANG=C failed on the coding-system hash table (locale), so it is the container, not the round.
- CI dispatched on 3652d483: runs 50465783938 and 50465785595 (rust, frozen).

## Round 441 port plan (wip/e3 onto 3652d483)
- Trial merge at wip/e3 ab1d08aa: one conflict, src/lisp/eval/variables.rs, maybe_call_debugger. E2 (landed) roots the spilled SmallVec of names across error-message-string; E3 8041d5b4 passes skip_debugger the error-conditions list itself (a stack word, EQ walk while CONSP), GNU's form. Resolve to E3's hunk; keep E2's splice_buffer_alist_locals and handler-loop hunks.
- Everything else auto-merges (eval.rs, display.rs, treesit.rs, file_io.rs, interactive.rs, system.rs, cli_parity.rs). Re-check system.rs:2696 (both sides) and treesit after the merge.
- Dump test (dump_emacs_portable_restores_context_and_reports_native_image_limit): fails when run ALONE here, as root or as gate, LANG=C either way (scratch/e2-dump-langc.out, scratch/gate-dump.out); passes in its group as the gate runs it (val/r440, primitives 1066). Source and restored tables differ only in iso-2022-7bit's internal charset id list: source in id order (... 37 40 41 42 ... 50 52 53 54 ...), restored with 40 41 52 53 (latin-jisx0201, katakana-jisx0201, chinese-big5-1/2) moved after 64. No encode tried shows it (scratch/cs-enc.el: GNU and r440fin byte-identical). The HANDOVER sentence "fails on this container ... passes on CI" is to be corrected in round 440's CI note: it fails alone, passes in its group.

## Round 441 port (wip/r441 e1defb55, pushed)
- E3 part 3 hand-back ab1d08aa: 34 commits Ray/Ray, grep 0. Census borrows.py 10 (HELD BY DESIGN 1, NOTHING BETWEEN 2, NO LISP 7), heapfields.py 19 (ROOTED 8, NB 8, NO LISP 1, FIXED 2); E2's 58 LEFT all classed (readings-e3.txt).
- Port: cherry-pick 5e3b449d..ab1d08aa onto 3652d483 as Ray; one conflict (8041d5b4, maybe_call_debugger) resolved to E3's form; tree = merge-tree of 3652d483 and ab1d08aa except that resolution. fmt 0; round_audit --base 3652d483: HARD 0, R2 4 (as E3's), 1,558 lines, tests +13, assertions +20.
- heapvals.py on the port with readings + readings-e3 + readings-r441 (14 moved lines): 292 sites, FIXED 14, NO-LISP-VALUE 67, NOTHING-BETWEEN 52, ROOTED 159, UNREAD 0, LEFT 0 (census/heapvals-r441.txt). The handler loop's condition_list is rooted once (E2's; E3 does not touch it).
- bin/r441head built; reviewer started (brief briefs/r441.txt); non-root gate started (val/r441); probes r441head running.
- callint on e1defb55 against r440fin: +897.5 (probes.sh), +641 x3 (unit.py, own dirs), +1,458.7 (fn.py), +12.2 and +124.7 (same dir). Cause, by function with equal call counts: (1) cleanup_vector +4 a call (FrameValue's face-cache HashMap drop inlined pushed r12/r13; ~+100/unit); (2) find_interned/StandardBuckets::lookup/memcmp varying with layout: the AddressNames cache (4,096 direct-mapped slots keyed by text address) collides differently per binary and per environment (obarray identical in every run: scratch/r441/ob). Fix 40771f83 on wip/r441b (pushed): the frame's drop out of line (#[cold] #[inline(never)] drop_frame). r441b in the same dir: 1,152,903.9 against r440fin 1,153,389.7. Still above, equal call counts: clear_message +21 (echo spans RootedVec drop), read_command_event +6, specbind +5, signal_or_quit_entering +4, echo_truncate +3.
- Gate restarted on 40771f83 (val/r441b); the e1defb55 run stopped by pid. Reviewer told of 40771f83.
- Probes r440fin -> r441b (m2/probes/r441b.txt): native-funcall -0.1, native-apply 0, native-mapcar +0.4, mapcar-bc +3.8, interp-ignore +0.1, lex-rec +29.8, dyn-rec -0.2, apply-11 +0.1, callint +361.0, callint-p +5.2, string-match +0.2, killall +0.3, replace-match -9.9, upcase-unibyte -137.0, startup -51,373.
  By function, PAD min / 1000 (scratch/r441/fn/*-b-*.out): callint -324.5 / +205.0 (constant risers clear_message +21, read_command_event +6, specbind_symbol_record +5, signal_or_quit_entering +4, echo_truncate +3, all with equal call counts; the rest find_interned/lookup/memcmp, the AddressNames layout); lex-rec -27.6 / +99.8 (all the stack scan: mem_find, collect_below_stack_top); callint-p +10.5 / +0.5 (memcmp); mapcar-bc +6.2 / -1.9 (bigint rem, pdumper_load, the seeded HashMap). Layout but callint's +39.
- Round 440 frozen CI (run 50465785595): 7,928/7,928, first attempt, eglot rust test passed both; setup 70.5/61.9 (1.138), bodies 284.7/261.9 (1.087), all 1.097; process-tests 11.68 s vs 1.92 s, multiple-threads-waiting 9.67 s vs 4 ms (the known wait); w/o process 1.050, w/o process and eglot 1.059; median per-file body ratio over files with GNU body > 1 s 1.024 (439 alike 1.017). Draft note scratch/r440-ci.md.
- Review of round 441 (m2/r441-review.md): cheating PASS, boundary PASS, soundness PASS, census PASS (none misclassed), tests PASS; cost FAIL at e1defb55, PASS at r441b (account confirmed). F1 (the round's): frame-or-buffer-changed-p whose watchers outgrow the vector signalled args-out-of-range; GNU prints (t 35) then dies of the overflow (ASET checked only by eassert; 3/3 runs segfault). Fixed: a58f030e (test, first line compared, Emaxx exit 0) and c689bbb7 (record what fits, answer t). Not the round's: N1 skip_debugger reads the next debug-ignored-errors element before the message's Lisp (skip2.el GNU (e3-sig nil nil), Emaxx (e3-sig t nil)); N2 error-conditions re-read after handler-bind handlers (skip3.el GNU (e3-sig t), Emaxx (e3-sig nil)).
- Final head c689bbb7 (wip/r441b, pushed): clippy 0, fmt 0, audit HARD 0, R2 4 (as before), 1,617 lines, tests +14, assertions +22. Gate restarted on it (val/r441c). Release bin/r441c; probes running.
- Probes r440fin -> r441c (final head c689bbb7): as r441b within 2 but mapcar-bc 33,897.4 -> 33,890.6 (-6.8), startup -50,987, callint +359.0, lex-rec +30.3, callint-p +5.5, upcase -136.9, replace-match -9.8. A2.5 closing audit brief: briefs/a25-close.txt (LANDEDHEAD to fill).
- Round 441 landed: gate r441c (non-root, c689bbb7) passed: 3,887 library (eval_01 415, eval_02 305, eval_03 329, eval_04 257, eval_05 370, primitives 1066, compat_runtime 108, tty 82 + 2 ignored, batch 69, lightweight 886); cli 30, cli_parity 247, ert_runner 3, native_comp_identity 1, native_thread_continuations 18, package_lifecycle 5, runtime_forgotten_handle 1, runtime_ownership 7; doctests 9 + 18; harness 59. runtime-performance fast-forwarded to c689bbb7, entry fb96368f, round 440 CI note a3b89061 (overlong line reflowed); 39 commits Ray/Ray, attribution grep 0; pushed. CI dispatched: rust 50479666231, frozen 50479668187.
- A2.5 closing audit started (briefs/a25-close.txt at a3b89061); output m2/a25-close.md, scratch/a25/sweep.txt.
- A2.5 closing audit (m2/a25-close.md, sweep m2/a25-sweep.txt, programs m2/a25progs/): stages CLOSED, one helper CLOSED; sweep 158 lines with one hole, key_sequence.rs read_key_sequence_vs (the keys a heap Vec across unbind_to_carrying, which roots only an error; rks-many.el: GNU 12 events, Emaxx reused cells). heapvals.py took `*_carrying' as rooting and left 324 locals unlisted.
- Fix on wip/a25fix (34d3b47c test, 91453277 fix): the array made before the unbinding, in GNU's order (rejected menu's quit inside the bindings); KeySequenceFlags for clippy's argument limit. Test passes plain and EMAXX_GC_VERIFY=1; related lib/cli_parity tests pass; clippy 0.
- heapvals.py corrected (ambiguous callees listed, sorted pick; carrying no root for a heap Ok): 349 sites on a3b89061; readings-a25.txt (57: NO-HEAP 36 `Cell::get', ROOTED 6, NO-LISP-VALUE 8, NOTHING-BETWEEN 6, FIXED 1 the hole); 0 unread both trees (readings-a25fix.txt for moved lines). borrows 10, heapfields 19, none unread. dec-hook.el (decode/encode in place, collecting before-change hook): GNU's answers.
- call-process ISO-2022 block-boundary bug reproduced (m2/cp2022/README.md): the designation ending at 16 KB is lost, 語 becomes "8l"; put to the owner as data loss.
- Review of the A2.5 fix (m2/a25fix-review.md): fix PASS for the hole; a second hole, older: make-process copied COMMAND into a heap Vec across the arguments' encodings (pre-write-conversion Lisp), mkproc-uaf.el gave the child freed strings; GNU walks the live list. heapvals.py cut a local's uses at a shadowing let including its initializer. callint `k'/`K': Faref's args-out-of-range for an empty sequence, `K' describes before the unbinding.
- Fixed on wip/a25fix: ed2301fa test, e7c5131c make-process walks the list (program_args before the lookup, TEM consed, new_argv after); 19243f02 test, be216837 callint k/K. Tests plain and verified; lib make_process/interactive/call_interactively and cli_parity process/interactive/key_sequence pass; clippy 0.
- heapvals.py: a shadowing let's initializer counts as a use. Final tree be216837: 364 sites, none unread or left (readings-a25fix.txt rewritten for it: moved lines and 20 new). Found, recorded not fixed: read_menu_command (tty) returns its own cmd where GNU reads the global read_key_sequence_cmd after unbind_to; a cons event ((a)) makes GNU's read_key_sequence signal wrong-type-argument inside the binding, Emaxx's key-description `error' after.
- Round 442 landed (runtime-performance 8f1e4b8c: the six wip/a25fix commits, the entry df268365, round 441's CI note). Gate r442 (non-root): 3,887 passed, 2 ignored; cli_parity 250; doc 9 + 18; bins 59. A2.5 done, M2 11 of 30. CI rust and frozen dispatched. env/ci_ratios.py: the frozen run's ratios keyed by path under test/.
- Symbols S5e+S6 (wip/r442 8d11d1fd, ten commits, log m2/r442-log.md) handed back; lands as round 443 after its review (briefs/r443-review.txt). Merges onto round 442 with no conflict (merge-tree).
- Round 442's CI on 8f1e4b8c: frozen 50496329415 7,928/7,928, eglot passed both, bodies 1.066 (no process-tests 1.027, median 1.024; GNU suite 314 s, slower runner); rust 50496327365 passed (3,887 library, 315 integration, 63 binaries', doc 9+18). Note drafted (scratch), lands with round 443.
- Review of the symbols round (m2/r443-review.md): S5e FAIL (F1 regression: compares made keys while the stores stayed by text; transient-mark-mode `only' never ends after an unintern of identity, faces made after an unintern of unspecified; F2 hot spots missed), S6 PASS (F4 json datum), soundness PASS (no borrow of a name across Lisp), tests PASS, other PASS. Round 442 merged into wip/r442 (1f8ac00c).
- Fix (wip/r442 56dea4a7, eight commits, log "Round 443 fix"): census of the round's 85 names, 92 constructions by text, 91 keys (big5 stays: Vbig5_coding_system); hot spots EQ; json datum SYMBOL_NAME. 6 tests. Earlier stages' names: 177 constructions of 60 names, S8's (m2/r443-earlier-text.txt). My lex-rec check (unit.py a25fix2 vs r443cmp): -65.7 (min env), +45.9 (PAD 1000): layout. Gate r443b running (r443 was stopped at start, a 2 h foreground limit).
- Round 443 landed (runtime-performance 517bcabf: wip/r442 fast-forwarded to 56dea4a7, entry 107efeda, round 442's CI note 517bcabf). Gate r443b (non-root): 3,887 passed, 2 ignored; cli_parity 271; doc 9 + 18; bins 59. M2 stays 11 of 30 (A3.6 and A2.3 need S7). CI rust 50530783753, frozen 50530785361 dispatched.
- Round 443's CI on 517bcabf: rust 50530783753 passed (3,887; integration 336, cli_parity 271; bins 63; doc 9+18). Frozen 50530785361 red on both attempts: 7,928/7,928 matching, but eglot-test-rust-completion-exit-function timed out on GNU's side and Emaxx's alike (jsonrpc-error Timed out, 10.9 s, two connections: the recorded rust-analyzer race; same image 20261129.29.1 and rust-analyzer 1.75.0 as round 442's green run). Re-run once (round 421's precedent), not again. Ratios: a1 bodies 1.012 (all 1.027), a2 1.078 (process-tests' multiple-threads-waiting 9.76 s; without it 1.035). Note drafted scratch/r443-ci.md. Asked the owner whether the accepted pair should cover both sides timing out.
- Round 444 (S7) handed back: wip/r444 892ee170, eight commits; host_text 155 to 0, the cell 48 bytes in GNU's order, keys 1,130. mapcar-bc +396.9 (run_verified'2's frame +16 bytes, spills): fix agent on it, with the backtrace-eval test's cost (now by the callee subr, toward GNU) and an alias test. Narrow reviewer on 517bcabf..892ee170 in its own worktree. New probes make-symbol, intern-new, priv-intern.
- Review of round 444 (m2/r444-review.md): 1 cell and image PASS, 2 names PASS, 3 behaviour FAIL (two regressions of a8f03597: default-value and its siblings by SYMBOL_NAME without the C-slot guard, variables.rs:1577; buffer-local-value of a killed buffer by name, buffer_meta.rs:700; GNU void-variable, head nil/fundamental-mode), 4 tests PASS, 5 other PASS. Also the address cache's hit check compares bytes only (doc says bytes and characters), stale key-text comments in pdumper. All four sent to the fix agent.
- Round 444 landed (runtime-performance 7eb44d0c: wip/r444 fast-forwarded to 7b2b122c, the implementer's eight commits and the fix agent's six; entry 0fbd141f, round 443's CI note 7eb44d0c). The fix: Sbacktrace_eval by identity (mapcar-bc's padding gone), the two buffer-slot regressions guarded by is_native_buffer_slot with a test, the alias guard, the pdumper comments, the address cache's doc (a character check cost +512 on callint-p, reverted). Gate r444 (non-root): 3,892 passed, 2 ignored; cli_parity 275; doc 9 + 18; bins 59. round_audit HARD 0; fmt and clippy clean; the generator reproduces the x86_64 table. Probes r444f2 against r443: none dearer; startup about 647,000 lower, intern-new 4,353.9 to 3,768.8. Main 38485f4f (tree equal). M2 stays 11 of 30. CI rust 50562782846, frozen 50562784592 dispatched.
- Round 445 (mirrors R13, nil and t at lispsym) started: worktree emaxx-r444 moved to /home/user/emaxx-r445, branch wip/r445 at 7eb44d0c, pushed. Briefs common445.txt and r445.txt (adds the soundness question the plan leaves open: a process-wide LISPSYM under the runtime lock, and editors that follow one another in a test process). Base release bin/r444f2. Implementer running.
- Round 444's CI on 7eb44d0c: rust 50562782846 passed (3,892 library; integration 340, cli_parity 275; bins 63; doc 9+18). Frozen 50562784592 stopped at the anti-cheat oracle check before comparing: round 444 changed the generated subr table, the GNU cache key hashes it, CI rebuilt GNU (636f166c, same config) with the runner's newer GCC (13.3.0-6ubuntu2~24.04.2, was ~24.04.1); hash ae900e6f against the pin 5e172173. Same size; 254 bytes differ, none in .text (.comment, build id, debug sections, pdumper's fingerprint); config.h, Makefile, identity alike; both rebuilds hash alike (artifacts scratch/r444ci). The repin commit (compat/oracle.lock.linux.json and a note in compat/oracle_tests_all.md, uncommitted in emaxx-draft) was refused as an oversight action: waits on the owner. CI note drafted scratch/r444-ci.md.
- Round 445's implementer handed back at its context limit: wip/r445 25d2e006 (fbf29cf6 four guards, 42859f89 the editor-sequence test that fails on the base with void-function t, 25d2e006 the change: LISPSYM, offset words, copy relocations of nil and t in the image, two-probe conservative scan). Open: alloc::symbols' a_freed_symbol_s_function_is_the_dead_object fails after its neighbour in one process; full lib and cli_parity not run; the mechanical builtin_boolean commit; probes and the disassembly; nil's and t's plists accumulating across a test process's editors (the round's own consequence: to be fixed by installing the image's or template's cells at each editor's start). Base probes (r444f2/GNU): getnil 497.7/375.0, plistnil 332.7/336.0, get 210.7/328.0, symname-nil 96.7/177.0. Continuation agent started on briefs/r445-cont.txt.
- The owner approved the repin: runtime-performance 9630d4bf "Oracle: pin the Linux GNU build of the runner's updated GCC" (compat/oracle.lock.linux.json to ae900e6f, a note in compat/oracle_tests_all.md), Ray|Ray, pushed. Frozen run 50576589720 dispatched on it.
