# Round 470: D4 after S19, the six probes above 5.7's bound, measured, named and planned (M2, D4)

Brief: briefs/r470.txt and common470.txt.  No runtime code; the output is
the plan's section 5.8 (docs/plans/d4-native-subrs.md) in one commit on
wip/r470.  Base: bin/b470a (round 469's code, the release of f66e5014).
GNU: /home/user/emacs/src/emacs (636f166c), under `ulimit -v 3000000' and
`timeout 60' a run.

## 1. Measurement (one session, the minimal environment)

Runner: scratch/r470/run.sh and keep.py (round 468's, copied; keep.py
runs `env -i HOME=/root PATH=/usr/bin:/bin LANG=C.UTF-8', valgrind
callgrind `--dump-instr=yes', 100,000 and 300,000 iterations, a unit the
difference over 200,000; the callgrind files kept under
scratch/r470/np/cg/LABEL/PROBE).  m1.sh ran GNU first, then the base, one
valgrind at a time.  The probes are the repository's
tools/perf/probes/native-*.el, unchanged (each ran on both binaries).
The base is measured from bin/b470a; no head is built this round, so no
directory-length pairing is needed (no comparison of two Emaxx builds is
made but against round 468's b469a, section 1.2, a directory of the same
length).

    probe                 base     GNU    excess   bound   over
    native-base           51.1    50.0      --
    native-quo           175.1   158.0    +16.0     3.5   +12.5
    native-funcall       351.1   316.0    +34.0    18.5   +15.5
    native-funcall-subr  217.2   209.0     +7.1     3.5    +3.6
    native-delq          176.1   151.0    +24.0     3.5   +20.5
    native-member        167.2   160.0     +6.1     3.5    +2.6
    native-point          70.2    57.0    +12.1     6.5    +5.6

"excess" is 5.7's: (base - 51.1) - (GNU - 50.0); the bound is 3 a call
from native code into a subr plus 0.5, `funcall''s with A2.3's 15 and
`point''s with A3.6's 3.  Against round 468's table (brief): `funcall'
and `funcall-subr' are 1.0 and 1.1 dearer (round 469, section 1.2); the
others within 0.1.

By function a unit (cgi.py, scratch/r470/fnlevel.txt), the loop alike on
both sides (the probe's ELN function equal; `<''s entry 27 against Flss
26, which 5.7's 51.1 against 50.0 subtracts; collect_active 0.06):

    quo           entry native_subr_1277 19, quo 30, arith_driver 70 (119)
                  against Fquo 26, check_number_coerce_marker 2 x 11,
                  arith_driver 55 (103): +16
    funcall       direct_native_funcall 57, invoke_plain_bytecode_funcall
                  129, run_verified 108 (294) against Ffuncall 61,
                  funcall_general 47, funcall_lambda 40, exec_byte_code
                  112 (260): +34
    funcall-subr  direct_native_funcall 142, call_word_target 11,
                  native_subr_1314 (symbol-plist's entry) 7 (160) against
                  Ffuncall 61, funcall_general 47, funcall_subr 39,
                  Fsymbol_plist 6 (153): +7
    delq          direct_native_delq 122 against Fdelq 98: +24
    member        native_subr_1184 14, native_memq 99 (113) against
                  Fmember 22, Fmemq 85 (107): +6
    point         direct_native_point 18 against Fpoint 6: +12

Instruction listings: scratch/r470/acct/{gnu,b470a}-PROBE.txt (cgi.py
COMPACT), GNU's annotated with addr2line's inline chain and file:line
(ann.py, acct/gnu-PROBE-ann.txt; GNU's binary has its debug information,
and callgrind's addresses are its file addresses, no PIE offset).
`direct_native_delq' and `native_memq' with `member''s entry are round
467's h467n listings instruction for instruction (insdiff.py: no
instruction differs; one prefix byte), and GNU's Fdelq, Fmemq and Fmember
are round 467's; round 467's accounts (its log, sections 12 and 17d) are
checked against them below rather than redone from nothing.

### 1.2 Round 469's +1 on `funcall' and `funcall-subr'

bin/b469a (round 468's code, the base of round 469; a directory of the
same length) in this session: native-funcall 350.1, native-funcall-subr
216.1, native-quo 175.2, native-point 70.2 (np-b469a.txt).  insdiff.py
of the two builds' listings: run_verified executes one more alignment
`xchg %ax,%ax' (7ecede, before the Return path's `cmp 0xf0(%rsp)'), and
direct_native_funcall's subr arm one more (`xchg' and `nop' where b469a
had one `nopl'); every real instruction is the same, at other addresses.
Both +1 are executed padding (layout of f66e5014's binary).

## 2. Method of the accounts

Each probe's subr part (the probe's whole count less the loop: Emaxx's
ELN function and `<''s entry, GNU's ELN function and Flss; the loop's 1
being `<''s 27 against 26) was split into groups by GNU's source
operations, every executed instruction of both sides put in exactly one
group (address by address from the listings), and each group's counts
compared; the groups sum to each side's total (checked: quo 119/103,
funcall 294/260, funcall-subr 160/153, delq 122/98, member 113/107,
point 18/6).  A group's difference is named as Emaxx-only and GNU-only
runs; Emaxx's source by function and file:line (the release has no
debug information, so its lines are read from the code that LLVM's
listing shows), GNU's by addr2line (acct/gnu-*-ann.txt).

## 3. The accounts (the lists are the plan's 5.8; here the checks and decisions)

Each probe's groups were tallied from the listings, every executed
instruction placed once; both sides' totals reproduce (section 2) and
each probe's pieces sum to its excess: quo +16 (21 of the entry and the
two Emaxx-only tests, -18 of GNU's frames and out-of-line checks, the
rest LLVM's code of GNU's form and the switch's credit); funcall +34;
funcall-subr +7; delq +24; member +6; point +12.  Decisions on the way:

- 5.7's 3 is matched as the context floor was measured
  (`current-buffer': fs load against current_thread's; `test; je' and
  the two loads to the state, less `endbr64'): ACTIVE_CALL's three for a
  DEFUN that reads no thread state (Fquo, Fdelq, Fmemq), the interpreter's
  two loads beyond them (Q3; Fquo's 2 named a deviation, Fdelq's and
  Fmemq's counted in their setups, 1.3 item 1).
- The Edebug test (core.rs:2790, symbol_cells.rs:338) and the
  `backtrace-eval' exclusion exist for `capture_current_backtrace_context'
  (variables.rs:3197-3235): Emaxx's Env is not in the specpdl, so a
  frame's environment is captured for the debugger.  A mechanism GNU
  does not have: A2.3, not covered by 5.7.
- The owns-nothing test (variables.rs:3498) exists because a copied
  backtrace frame can own its arguments (3491-3494): A2.3.
- maybe_gc's 5 against 2 (active_collection_cannot_be_due, rt:1201):
  the trigger behind the activation's runtime and heap: A4.1.
- The byte-code arm's after-return test (vm.rs:4853, run_entered_then):
  its comment says GNU looks at neither length on return; for a lexical
  program funcall_lambda's tail call (eval.c 3251-3252) looks at nothing,
  a dynamic one unbinds (3355).  So (a) for the test; the saves stay
  because `run_unfinished' needs the lengths (measured, s470b).
- The subr arm tests the arity before the record (to decline with
  nothing changed) and again after it (to choose the convention): GNU's
  funcall_subr tests once after the record and signals from the frame:
  (a).  Its exit reads `.last()' and truncates with a compare, where
  the byte-code arm already uses `leave_innermost_funcall''s read at the
  saved depth: (a) for those and the `Result' (est., no build).
- The plain path's `Option' (decline) is S11's decided structure; GNU's
  Ffuncall has no second implementation to decline to, so it is (a) in
  principle (S23), proposed with a design round first and est. 4.
- `symbol-plist''s entry's unbound test: as `bare-symbol''s (round 468),
  (b) by name.
- member's quit check: runtime_maybe_quit (rt:7031) in line re-reads
  ACTIVE_CALL while native_memq holds `active'; delq_body's walk reads
  the interpreter it holds.  (a) (S20).
- point's range test: round 466 found the bound missing on Emaxx's
  growth paths; bounding them as make_gap_larger does is GNU's C, so the
  test is (a) (S25), not a standing deviation.  The frame (2) is the
  borrow test's panic call's once the range test goes: A3.6, not
  covered by 5.7's +6 as written (5.6 names the test's 3 instructions).

## 4. Scratch builds (not committed; the worktree restored after each)

sbuild.sh: relbuild.sh's recipe at -j2 into bin/TAG.

- s470a (bf6822fe + `#[inline(always)]' on `quo', numeric.rs:239, and
  `point' making its fixnum with no range test,
  `Value::from_word((pt << 2) | 2)'): native-quo 169.1 (175.1; the entry
  43 against 19 + 30: the call layer's frame, moves and call, and
  `quo''s no-argument test, folded under the entry's count test;
  arith_driver now called from the entry, its `Result' tested there),
  native-point 67.1 (70.2; 15 against 18: the four go, an executed `nop'
  before `ret' comes), native-funcall-subr 217.1 (untouched code).
- gabi.sh: the `quo' hint alone (point's change reverted) on the gate
  profile, `cargo test --profile gate -j2 --lib native_comp::abi': 8
  passed, 0 failed (271 s), each_subr_carries_the_constant_entry_of_its_name
  among them.  Round 465's refusal of the hint (that test failing for
  `zlib-available-p') does not hold at bf6822fe.
- s470b (bf6822fe + native_memq's quit check as the interpreter's
  maybe_quit on `active', rt:6356, and run_entered_then's return test
  made a constant true, vm.rs:4853, for the measurement only): native-member
  148.1 (167.2; native_memq 99 to 80: the quit check 15 to 8, and the
  walk's spills and padding with it, the record kept in %rdi);
  native-funcall 342.1 (351.1; the arm 129 to 120: the test's 8 and a
  `nopl'; the 5 saves stay, `run_unfinished' using them);
  native-funcall-subr 217.1 and native-delq 176.2 (untouched code).

## 5. The plan section (2714674d, pushed to wip/r470)

docs/plans/d4-native-subrs.md 5.8 (432 lines): the measured table; the
pieces of each probe with their class (quo Q1-Q15, funcall F1-F18 and
R, funcall-subr S1-S13, delq D1-D7, member M1-M6, point P1-P4); the (a)
pieces as S20 to S25, by what they remove (S20 Fmemq's maybe_quit on
the held record, 19 measured; S21 the subr arm in funcall_subr's form,
about 14 est.; S22 the byte-code arm's return without the test, 9
measured; S23 one Ffuncall path, about 8 est., design first; S24 `quo'
in line, 6 measured; S25 BUF_BYTES_MAX and make_fixnum for point, 4 real
instructions, 3 measured); seven new deviations by name; the (c) items;
the counts after the stages:

    quo 169.1 (over 6.5, all (b));  funcall 342.1, about 338 with S23
    (over 6.5 or about 2.5, less than its (b) and than its uncovered (c));
    funcall-subr about 203 (within);  delq 176.1 (over 20.5, (b) 22);
    member 148.1 (within, 11.9 under GNU);  point 67.1 (over 2.5: the
    frame 2, A3.6's, and a padding nop 1).

## 6. Checks

- `cargo fmt --check' clean; `cargo check -j2' clean (dev profile, 44 s)
  before the commit; clippy `--all-targets --all-features -- -D
  warnings' (scratch/r470/clippy.log, below).
- tools/round_audit.py --base bf6822fe: 0 hard findings, 0 changed
  lines of code, tests +0/-0, assertions +0/-0.
- The worktree's sources restored after each scratch build (`git status'
  clean but for the committed plan); no test, generated table,
  milestones.md or HANDOVER.md touched.

## 7. Found, not D4's

- `symbol-plist', `symbol-name' and `bare-symbol' of the unbound marker,
  which `backtrace--locals' hands Lisp: Emaxx's subrs signal
  wrong-type-argument (`Value::is_symbol' takes no marker) where GNU's
  BARE_SYMBOL_P takes Qunbound (round 468's log, section 2); the
  entries' unbound tests follow from it.
- abi.rs's each_subr_carries_the_constant_entry_of_its_name follows the
  gate profile's codegen units (rounds 465 and 466 saw it fail on
  unrelated subrs); it passes with S24's hint at bf6822fe, but S24's
  landing must run it again.

Clippy `--all-targets --all-features -- -D warnings' on 2714674d: clean.

## 8. Status at hand-back

Done: the measurement (section 1), the accounts (2, 3), three scratch
experiments (4: bin/s470a, bin/s470b, the gate-profile abi run), the
plan's 5.8 committed as 2714674d and pushed to wip/r470.  No probe file
was added (the six probes and the loop ran on both binaries as they
are).  Left for the landing side, in order: decide the stages S20 to
S25 (S23 needs a design round before code; S21's figures are estimates
by reading, no build); decide the seven proposed deviations and the
(c) pieces 5.7's exceptions do not cover (A2.3: the Edebug test and
`backtrace-eval''s exclusion, the owns-nothing test, the verified
program's count mask; A4.1: maybe_gc's trigger; A3.6: point's frame).
The scratch binaries bin/s470a and bin/s470b and the callgrind files
under scratch/r470/np/cg are kept.

## Fix pass (briefs/r470-fix.txt; m2/r470-review.md F1 to F10)

The container restarted during build C; the trial diffs are kept as
scratch/r470/fix/trialC.diff and trialD.diff, and the worktree was
restored to the committed state after each build.  Commit a6d6b955 "D4:
5.8 after the review" (docs/plans/d4-native-subrs.md only), pushed.

Builds (sbuild.sh, -j2):
- bin/s470c = 2714674d + (1) the byte-code arm through
  `funcall_closure_recorded' (D2), (2) `active_collection_cannot_be_due()'
  in the three plain arms (D3), (3) check_number_coerce_marker
  `#[inline(never)]' as data.c's (D1, Q10), (4) TailWalk's regrow as
  lisp.h 5911's chained form, `q = max; n = max >> 16' (D1, D6).
  native-funcall 341.1 (351.1; the arm 129 to 119: F15's `xor; jmp;
  test; jne' and F16's index test with its reloads gone, a `Result' tag
  `xor; test; je' back, the trigger's read 5 to 3, one `nopl' moved);
  native-funcall-subr 217.1 (the read 5 to 3, two executed `nopl' come
  onto the path; direct_native_funcall 142 either way); native-funcall-
  native 199.2; native-quo 192.1 (+17: the check 13 a call, 26 for two,
  and LLVM puts `quo' in the entry, 41, arith_driver 69); native-delq
  176.2, direct_native_delq instruction for instruction the base's.
  F18's two jumps, F9's two moves and F13's two argument moves stay.
- bin/s470d = 2714674d + arith_driver's ACCUM set to XFIXNUM_RAW (val)
  before the FIXNUMP test (data.c 3223-3226) (D1, Q11): native-quo
  176.1, arith_driver 71 (registers renamed, one executed `nop' more;
  the two rotated-loop jumps stay).

D1: Q7, S13's tag, D4's tag part and M5's consp form shown by the
review's check (lisp.h's subtract-and-mask is the same `and; cmp'); Q10
shown (s470c, dearer); Q11 shown (s470d, the jumps stay); D6 shown
(s470c, the same code); F9's moves, F13's moves and F18 shown (s470c);
unshown, one instruction each: Q8's two pads, Q9, Q15's `jmp', F8's pad,
F9's `lea' and `jmp', F13's re-tag, state and pad, S8, S9's pad, S10's
two pads, S11's two, S12's store and pad, D2's pad, D7's `jmp' and pad,
M5's `jmp' and two pads, point's pad; R4 (3) unshown, named as such.
D2: (a), S22, about 8 (10 with S25's 2 in s470c); its unchecked read
rests on F14's compare, which stays; deviation 4 ("the record's index
test") and F15's (b) withdrawn.
D3: (a), S25, 2 a plain arm (5 to 3); the 1 left A4.3.
D4: GNU's Breturn at the entry frame goes to `exit' (bytecode.c
882-915, 1773-1777) with no unbind; funcall_lambda's lexical call is a
tail call (eval.c 3251-3252); Ffuncall drops the specpdl's top entry
(3098), here the binding, unrestored, leaving the record.  fix/lb3.el
and lb4.el (`make-byte-code' 0, bytes 192 25 194 135, constants [2 zz-v
r], depth 10): GNU crashes ("free(): invalid pointer", abort); the base
prints `r 1' (the binding undone) from the interpreter and from native
code.  (A first try with 9, Bvarref1, bound nothing; depth 2 crashed
both.)  So the old S22 is withdrawn, F14 is a deviation by name, and
the new S22's tests carry the row; S21's exit keeps
truncate_backtrace_frames' tolerance (variables.rs:3485-3504) and reads
the mark at the saved depth, not leave_innermost_funcall's assertion.
D5: funcall-subr after S24 unchanged (about 201 with S21 and S25).
D6: S20's pieces as the review's insdiff: setup 6, cells 2, quit 7,
regrow 3, exit move 1 (19).
D7: delq meets 5.7 only if D7's `jmp' and the two pads are recorded
(shown (b) 19 against 20.5 over).
D8: R split into R1-R6 (credits -14 and -28; R3 +21: A2.3 14, 1.3 item
3 7; R4 +3 unshown; R5 +13: 1.3 item 2 3, 1.3 item 3 1, A2.3 7, unshown
2; R6 +1 unshown).  With A2.3's credit gone funcall is about 345, an
excess of about 28 against 3.5; 5.7's 15 does not cover it.
D9: citations corrected (eval.c 3183-3184, 3187-3193; variables.rs:3455;
F13 8; Q4's `ret'; funcall's F13 12 shown).
D10: S26 replaces round 466's "the position readers' fixnum range test".

Checks: cargo fmt --check clean, cargo check clean; the worktree clean
but the committed plan.

Status: done; a6d6b955 pushed to wip/r470.  Found, not D4's: a lexical
byte-code function that returns with a binding left crashes GNU and is
undone by Emaxx (malformed code only; GNU has no answer to match).

## Re-check fixes (r470-review.md "## Re-check", G1 to G5)

Commit 72d58db8 "D4: 5.8 after the re-check" (the plan only), pushed.
- G1: S22's removed pieces restated from s470c's insdiff: F13's saves
  3, F14's reloads 2, F16's 3, F3's reload after the call 2, less an
  environment spill and a pad: 8.  F3 is now the bound 3 and (a) S22 2;
  F13 (a) 3, (b) 2 saves, the Result, Left, the moves; F14 (a) 2, (b) 6;
  F15 (b) 1.3 item 3, shown by s470c (Ffuncall's form keeps the
  `xor; test; je'), its `jmp' unshown; deviation 1 gains F15's 3,
  deviation 2 and 3 lose F3's.
- G2: S22's row expects no value: it asserts that Emaxx neither aborts
  nor trips an assertion and returns; GNU crashes (bytecode.c 882-915,
  1773-1777; eval.c 3251-3252, 3098).
- G3: R5's 3 (vm.rs:2829-2840) joins deviation 4; the old deviation 7
  is gone and the LLVM list is 7.
- G4: the trigger's stage counts no saving on funcall-subr (about 203);
  it removes 2 (funcall only) and is renumbered S26, the point stage
  S25, in order of what they remove.
- G5: quo's shown sum 26 with Q11; the preamble names S21 and S25 as
  not behaviour-neutral; S20's heading names M4 and the exit's move.
Outcome: funcall-subr about 203 (was about 201, within either way);
quo's shown (b) 26; funcall's shown (b) 29 recomposed, its over about
1.5 unchanged; the others unchanged.  fmt and check clean.

## Landing

- Review: ten findings (F1-F10), fixed in a6d6b955 and passed on
  re-check; G1-G5 fixed in 72d58db8 and passed on the second re-check;
  G6 (funcall's shown sum without R3's 7) fixed by the landing side in
  29b61a34, which also adds the plan's 5.9, the decisions.
- Audit against bf6822fe: no hard finding, 0 changed code lines.
  rustfmt clean; the diff is the plan and HANDOVER.
- Landed: ad4e0d6f (handover entry).  Round 469's CI note waits for the
  rust run's re-run (51922506473, attempt 2): attempt 1 ended with the
  lightweight group's SIGSEGV in
  each_mapped_image_has_its_own_marks_in_sequence_and_at_once.
