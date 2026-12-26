# Review of round 470 (bf6822fe..2714674d): D4 after S19, the six probes above 5.7's bound

One narrow reviewer.  Read: briefs/r470-review.txt, r470.txt, common470.txt;
the worktree's AGENTS.md; the plan's 5.1 to 5.8; the log m2/r470-log.md;
round 465's and 467's logs where 5.8 cites their builds; HANDOVER.md's D4
entries.  Nothing in /home/user/emaxx-r470 was edited, built or checked out.
Scratch: scratch/r470rev/ (run.sh and m.sh, the runner; np-gnu.txt and
np-b470a.txt; cg/LABEL/PROBE/*.cg, the callgrind files; the listings
gnu-quo.txt, b-quo.txt, gnu-funcall-ann.txt, b-funcall.txt, gnu-delq-ann.txt,
b-delq.txt, b-fsubr.txt, b-member.txt, s470b-member.txt; tag/t.rs, a
ten-line rustc check, not an Emaxx build).  No Emaxx scratch build was made.
One would settle F2 below, but the brief forbids editing the worktree, and
a build needs a source edit.

Below, "piece F6", "piece Q7" and so on name 5.8's pieces.  "F1" and the
like name this review's findings.

## 1. Scope: PASS

`git diff --name-status bf6822fe..2714674d` gives `M docs/plans/d4-native-subrs.md`
(+432, 0 lines removed).  docs/milestones.md, HANDOVER.md, src, tests and
tools: no lines changed.  No probe file was added.  The log (section 8)
says the probes were used as they are, and every one ran on both
binaries.  The worktree is clean (`git status --porcelain` is empty) on
wip/r470.

## 2. The figures: PASS

All six probes and the loop were measured in one session, one valgrind at
a time: GNU under `ulimit -v 3000000` and keep.py's `timeout 60`, the base
bin/b470a, the minimal environment, 100,000 and 300,000 iterations.

| probe | base (mine / 5.8) | GNU (mine / 5.8) | excess (mine / 5.8) |
|---|---|---|---|
| loop | 51.2 / 51.1 | 50.0 / 50.0 | |
| quo | 175.2 / 175.1 | 158.0 / 158.0 | +16.1 / +16.0 |
| funcall | 351.1 / 351.1 | 316.0 / 316.0 | +34.0 / +34.0 |
| funcall-subr | 217.1 / 217.2 | 209.0 / 209.0 | +7.0 / +7.1 |
| delq | 176.1 / 176.1 | 151.0 / 151.0 | +24.0 / +24.0 |
| member | 167.1 / 167.2 | 160.0 / 160.0 | +6.0 / +6.1 |
| point | 70.1 / 70.2 | 57.0 / 57.0 | +12.0 / +12.1 |

Excess here is (base - 51.1) - (GNU - 50.0).  Every count agrees within
0.1 (np-gnu.txt, np-b470a.txt).  Agreement required within 1.

## 3. The lists (quo, funcall, delq): PASS, with citation errors (F9)

I listed one unit at instruction level on both sides (cgi.py COMPACT; ann.py
for GNU's file:line).  I partitioned every executed instruction myself and
then matched 5.8's pieces against that partition.

- **quo**: Emaxx has 119 (entry native_subr_1277 19, `quo` 30,
  arith_driver 70); GNU has 103 (Fquo 26, check_number_coerce_marker 2 x 11,
  arith_driver 55).  The entry splits Q1 2 / Q2 3 / Q3 2 / Q4 12 at
  bb8900-bb8937.  Q6 is quo's 6 against Fquo's endbr64, frame and saves
  (13), the two out-of-line checks' call/sub/mov/add/ret (10) and the copy
  at 1de35c (1): -18.  Q7's three FIXNUMP tests are at b4bedc, b4c33a and
  b4c460, against 1dd240 and 1dd681.  Q10 is the movzbl and spill
  (b4c340-344), the interpreter's spill (b4c352) and the constants
  (b4c357, b4c36b-372): 7 against GNU's `mov %edi,%r12d`.  Q11 is at
  b4c379 and b4c52a, Q12 at b4c4e9-4f3, Q13 at b4c4b7-4c0 against 1dd76f-78a,
  Q14 at b4c4a0-4a9 against 1dd6d0-6db, and Q15 at b4c5f8-5fa against
  1dddeb.  The MARKERP tests (4 each) pair with GCC's 3 and the check's
  second move.  The list sums to **+16 exactly**.
- **funcall**: Emaxx has 294 and GNU 260.  My groups match each piece: F1
  34/50, F3 9 loads/4, F4 9/14, F6 5/2, F7 18/19 (with the `lea`s at
  ba59a9-9b3), F8 21/27, F9 12/4, F10 7/17, F11 7/2, F12 15, F13 20/5, F14 8,
  F15 4, F16 6/4, F17 4, F18 2 and R 108/112.  The list sums to **+34
  exactly**.
- **delq**: Emaxx has 122 and GNU 98.  The frame is 15/16.  ACTIVE_CALL is
  4 with the nopw at bb5317.  The setup is 17/13 (the interpreter and the
  environment loaded and spilled, bb5368-374).  The cells are 16/12 x3.
  The tortoise steps are 5/5 x2.  The quit check is 9/8: the flag read
  through the slot (+2) against GCC's `sub; test; jg` (-1).  The regrow
  is 10/8 and the exit 5/3.  The list sums to **+24 exactly**.

No piece is missing or double-counted, and none is netted wrongly as to
the sum.  The citation errors are under F9.

## 4. The classes: FAIL (F1, F2, F3)

- The (c) pieces are the items' as 5.8 says, except piece F6/S7 (F3).
  A2.3 is docs/milestones.md:57-58 ("No unnecessary GNU-absent mechanisms
  ... shadow state").  It covers the Edebug test and `backtrace-eval`'s
  exclusion, which exist for capture_current_backtrace_context
  (variables.rs:3197-3235), and the owns-nothing test (frames owning
  copies, variables.rs:3491-3494).  It also covers the count mask: the
  verified program's `counts`, verify.rs:193-197, which 5.5 already gives
  to A2.3.  5.7's exception (plan:1012-1016) covers the 15 of piece F12
  only, as 5.8 says.  P2 is A3.6's (milestones.md:72-73) and is covered by
  5.7's +3.  P4 is not covered, and 5.8 says so.
- The recorded (b) pieces are recorded: Q1 (HANDOVER.md:27686), and D4 and
  D5 (round 467's landing; r467-log.md, section 17).
- The design-reason (b) pieces are argued from the plan's own decisions.
  1.3 item 1 covers Q3, D3, the Env in piece F3 and ACTIVE passed in F9.
  1.3 item 3 covers Q4', the `Ok` in Q15, and the Result and saves in F13
  (s470b shows the saves stay).  S-DERIVED (rt:775-790) covers F3's and
  S3's 1.  The unbound test in S13 follows bare-symbol's decision.
- **The (b) pieces blamed on LLVM have no forms shown.**  This is F1.
- **An untried existing form removes F15 and F16.**  This is F2.
- **Piece F6/S7 cites the wrong function, and the cited one is cheaper.**
  This is F3.
- Note on Q12: ".cargo/config.toml" already passes x86 backend options
  (rustflags `-x86-branches-within-32B-boundaries` and others), so "only a
  target flag, invention" needs a reason the plan does not give.  A flag
  would change every 64-bit division.

## 5. The stages: FAIL (F4, F5, F6)

| Stage | GNU's form cited | Invents anything | Behaviour-neutral | Expected count |
|---|---|---|---|---|
| S20 | yes (G/lisp.h:3942-3946, 5905-5914 checked) | no | yes; the risks (debugger, thread switch, the error's path, `inhibit-quit`) are named | 148.1 is measured, but the pieces given for it are wrong (F6) |
| S21 | yes, but two line ranges are wrong (F9) | no (a convention word goes) | no, by design: arity errors signalled inside the frame; the guard listed would catch it.  It also adopts the innermost-record assumption (F4) | about 203 is plausible: about 8 + 6 of S10's and S12's duplicated tests |
| S22 | yes (G/eval.c:3251-3252, 3355 checked) | no | not neutral, and its risks are incomplete (F4) | 342.1 is plausible: `takes()` already excludes dynamic programs (verify.rs:193-197), so the lexical path needs no new test |
| S23 | yes (G/eval.c:3067-3101) | no (a decline path goes) | large risk, design round first; stated | `funcall` 4 is plausible; `funcall-subr` 4 has no basis (F5) |
| S24 | yes (G/data.c:3346; Fquo through its freloc slot) | an attribute only, the one round 465's decision refused for abi.rs (briefs/r465-fix.txt:10); gabi-quo.log passed abi.rs at bf6822fe | yes | 169.1 measured (np-s470a.txt) |
| S25 | yes (G/buffer.h:199-200, G/insdel.c:452-469, fileio.c 4239/4265/4839, editfns.c 1493 checked) | no; a `make_fixnum` constructor at most | adds buffer_overflow's signal at BUF_BYTES_MAX, past any allocation; named | 67.1 measured |

S25 withdraws a recorded deviation without saying so (F10).

## 6. The outcome: FAIL (F7, F8)

On 5.8's own figures, quo and funcall meet 5.7 once the (b) pieces that
are shown are recorded.  quo is over by 6.5 against Q1 2 + Q3 2 + Q4' 6 +
Q10's 1 + Q12 4 = 15.  funcall is over by 6.5 against F2 2 + F3 2 + F13's
saves and Result 8 + F16 2 = 14.  funcall-subr and member come within
the bound.  point depends on the landing side's decision on P4, and 5.8
says so.

delq does not meet 5.7 without pieces that are not shown (F7).  R's
dearer sub-pieces are left in no class, and funcall's margin rests on a
credit that A2.3 would remove (F8).  So yes: D4 could close while an
excess where GNU does less remains that is neither staged, nor named, nor
another item's.

## 7. Anything else: FAIL (F9, F10)

5.8 makes claims the evidence does not support: S20's pieces (F6),
S23's funcall-subr saving (F5), and S22's "so would Emaxx" (F4).  Its
citations are wrong in places (F9), and it omits the deviation S25
withdraws (F10).  The §4.1 risks of note are the debug assertions and
SAFETY comments of F4, which the gate profile runs with debug assertions on.

## Findings

**F1 (Q4).  Pieces blamed on LLVM are classed (b) with no form tried,
which the brief does not allow.**
- *What is wrong.*  r470.txt step 3 says such a piece is "(b) only if no
  source form that is GNU's gives GNU's count", with the forms tried
  shown.  5.8 itself says "none tried" for the following pieces:
  - funcall: F8 pad 1, F9 4, F13's 6 and its pad, F15 4, F18 2 (plan:1427);
  - funcall-subr: S8 1, S11 2, S12's store 1, S13's tag 1;
  - quo: Q7 3, Q11 2, Q15's `jmp`;
  - delq: D7's `jmp`.

  Q10's 5 cites x465i/x465j.  Those builds moved quo's rare arms out of
  line to get `quo` in line (r465-log.md:629-652); they did not try
  arith_driver's spills or constants.  D6's 2 cites h467b-h467n.  Those
  builds tried delq in line and the cell order; round 467 names the
  regrow "register assignment" with no build (r467-log.md:799-813).
- *Evidence I added.*  For the tag-test pieces (Q7, S13's tag, the tag
  part of D4), the GNU form does not help.  lisp.h's subtract-and-mask
  form (lisp.h:385-388, 396-399) is folded by LLVM into Emaxx's
  `and; cmp`.  In tag/t.rs (rustc 1.100.0 -O),
  `(x as u32).wrapping_sub(2) & 3 == 0` compiles to the same function as
  `x & 3 == 2`: the assembler aliases them (`sub_mask = and_cmp`,
  `sub_mask64 = and_cmp5`).  `is_cons` gets `lea; test` in delq only
  because the subtraction is reused as XCAR's pointer (bb5329, bb53ca).
  Those pieces are (b) by that check.  The others remain unshown.
- *Correction.*  Cite the check above for the tag forms.  For the rest,
  either try a form in a scratch build, or class them "(b), unshown" and
  keep them out of the "(b) left" counts.

**F2 (Q4).  An existing form that removes pieces F15 (4) and F16 (2) was
not tried.**
- *Evidence.*  `funcall_closure_recorded` / `RecordedCall`
  (vm.rs:4555-4600, 4800-4825) is the path Rust's Ffuncall takes.  It ends
  the call inside run_entered_then's returned arm and calls
  leave_returned_funcall unchecked (vm.rs:4807-4815).  That is Ffuncall's
  form: it reads `specpdl_ref_to_ptr (count)` as soon as funcall_general
  returns (G/eval.c:3093-3098), with no Result join and no index test.
  The native arm instead joins the Results and then calls
  leave_innermost_funcall's checked read (rt:5076-5079; bbe118-bbe175).
  Proposed deviation 4 ("the record's index test") and F15's (b) both
  depend on not taking this form.  Its SAFETY comment rests on the
  compare that S22 removes, so the two choices interact.
- *Correction.*  Try this form, or say why not, before proposing
  deviation 4 and F15's (b).  State its interplay with S22.

**F3 (Q4/Q7).  Piece F6/S7 cites the wrong code, and 2 of its 3 are
removable with a function that already exists.**
- *What is executed.*  The arm runs `active.runtime.heap.collection_cannot_be_due()`
  (NativeHeap's method, rt:7320-7322): the runtime load, the heap load,
  LISP_ALLOCATED_BYTES, `cmp` and `jae`.  That is 5 instructions, at
  bbdf77-bbdf8a and ba5c15-ba5c28.
- *What the plan cites.*  It names `active_collection_cannot_be_due` at
  rt:1201.  rt:1201 is `collection_cannot_be_due(interpreter)`.
  `active_collection_cannot_be_due` is rt:873.  It reads the thread-local
  ACTIVE_GC_TRIGGER, which rt:836-839 says exists "for lisp.h:maybe_gc's
  one compare where the active call's runtime would be read through its
  record".  Rust's Ffuncall uses it (core.rs:2806).  It would be a load,
  an fs-relative `cmp` and a branch: 3 instructions (expected, not built).
- *Correction.*  Cite rt:7320.  Class 2 of the 3, for funcall and for
  funcall-subr, as (a): use rt:873's existing function, which adds
  nothing.  Leave the remaining 1 to A4.1 or A4.3.

**F4 (Q5/Q7).  S22's "behaviour-neutral" claim and its risk list are
incomplete; S21 shares one risk.**
- *What S22 removes.*  For lexical programs, S22 drops the specpdl and
  backtrace compare at vm.rs:4853.  Several readers rest on that compare:
  - leave_innermost_funcall and leave_returned_funcall debug-assert
    "the call's record is innermost" (variables.rs:3425-3429, 3445-3449);
  - SAFETY comments rely on it: vm.rs:4808 ("the backtrace was just seen
    RECORD + 1 long") and variables.rs:3457-3459.
- *Why "so would Emaxx" is wrong.*  With a record left above, Emaxx would
  not leave it, as the risk at plan:1302 says.  The gate profile aborts on
  the assertion, and a release build forgets the frames above through
  `set_len`.
- *Why it is not neutral.*  A malformed lexical program that leaves a
  specbind has it undone today (finish_returned).  After S22 the binding
  stays, as in GNU.
- *S21's shared risk.*  S21's exit "as leave_innermost_funcall" brings
  the same assertion to every subr's return.  Today's `.last()`/truncate
  exit tolerates frames left above, which its own comment says a
  signalling byte op's frame can be (variables.rs:3485-3504).
- *Correction.*  Name these readers in the risks of S22 and S21.  Add a
  leftover-record row to the guard, or show that the verifier and the VM
  exclude one.  Call S22 GNU's behaviour for malformed code, not neutral.

**F5 (Q5).  S23's "funcall-subr 4 fewer" (plan:1340) and the "about 199"
at plan:1454 have no basis.**
- *Evidence.*  In funcall-subr the subr arm is in line.  There is no
  `Option` and no function passed: `call call_word_target; jmp`,
  ba5cb1-ba5cc5, with no `test $1,%al`.  None of the pieces S1-S13 is
  one that S23 removes.
- *Correction.*  funcall-subr stays at about 203 after S23.

**F6 (Q5/Q7).  S20's pieces are misattributed (plan:1195, 1238-1247).**
- *Evidence.*  insdiff of native_memq, b470a against s470b (s470b-member.txt):
  - M5's `mov; and; cmp` consp tests stay (2 x 4 on both sides);
  - both executed nops stay;
  - the measured 19 come from the setup (6, against M3's 3), the cells'
    flag read (one load fewer a cell, 2), the quit check (7), the regrow
    (3) and the exit move (1).
- *Correction.*  Restate what S20 removes.  Give the consp form's 2 and
  the 2 nops a class.  The total is unchanged.

**F7 (Q6).  delq's "Meets 5.7 once (b) is recorded: yes" (plan:1455) is
not supported.**
- *Evidence.*  delq is over by 20.5.  The shown (b) pieces are D4 12 +
  D5 1 (recorded) + D3 4 (1.3 item 1) = 17.  The remainder needs D6 2
  (no form, F1), D7 2 and D2's nop 1.
- *Correction.*  Write "only if D6, D7 and the padding are recorded", or
  try forms for D6 and D7.

**F8 (Q6).  R's dearer sub-pieces are in no class, and funcall's margin
rests on A2.3's credit.**
- *Evidence.*  Inside R's -4 "credit" (plan:1132) 5.8 nets the frame
  record and the stack (+21), Return (+13), the dispatch (+3) and padding
  (+1): +38 of excess where GNU does less, never named instruction by
  instruction or classed.  R's -28 (the arguments) is A2.3's precomputed
  program, by piece F11's own note.  5.7 assumes A2.3 will remove that
  mechanism (its 15), and when it goes funcall's count can rise, not fall
  by 15.
- *Correction.*  List R's +21/+13/+3/+1 as pieces, each with a class.
  State funcall's expected count with A2.3's credit gone.

**F9 (Q3/Q5/Q7).  Citations and descriptions are wrong in places.**
- S21's "aMANY (3180-3181)" is G/eval.c:3183-3184, and its "(3186-3191)"
  is 3187-3193 (plan:1255-1257).
- Piece F17's "variables.rs:3498-3499, in leave_returned_funcall" is
  truncate_backtrace_frames.  The executed owns-nothing test is
  leave_returned_funcall's (variables.rs:3455).
- Piece F13's "(9)" is 8 instructions (bbe094-bbe0cf: six argument
  moves, the re-tag, the state).  Its +15 is right.
- Q4's description omits the entry's `ret` (bb8937).  Its 12 is right.
- The "(b) left" for funcall gives F13 as 15, though S22 removes its nop
  (14).

**F10 (Q7).  S25 withdraws a recorded deviation without saying so.**
- *Evidence.*  Round 466 recorded "the position readers' fixnum range
  test" (HANDOVER.md:27795-27803).  5.8's "Recorded already" (plan:1393)
  notes only the replacement of `quo`'s deviation.
- *Correction.*  One line: S25 replaces round 466's deviation.

## Re-check (a6d6b955, after briefs/r470-fix.txt)

Read: r470-fix.txt (D1 to D10); the log's "Fix pass"; scratch/r470/fix
(trialC.diff, trialD.diff, lb3.el, lb4.el); the diff 2714674d..a6d6b955,
which touches docs/plans/d4-native-subrs.md only (+231/-148).  Nothing
was edited or built in the worktree.

**Measured** (one session, one valgrind at a time, minimal environment,
100,000/300,000; scratch/r470rev/np-gnu2.txt, np-b470a2.txt,
np-s470c.txt):

| | GNU | base b470a | s470c |
|---|---|---|---|
| loop | 50.0 | 51.1 | 51.2 |
| funcall | 316.0 | 351.1 | **341.1** (claim 341.1) |
| funcall-subr | 209.0 | 217.2 | 217.1 (claim 217.1) |
| delq | | | 176.2 (claim 176.2) |
| quo | | | 192.2 (claim 192.1) |

Instruction-level checks:
- insdiff of s470c's `invoke_plain_bytecode_funcall` against b470a's
  (c-funcall.txt against b-funcall.txt): 44 instructions differ against
  34, so 129 becomes 119.
- `direct_native_funcall` in the funcall probe: renames only, 57 = 57.
- funcall-subr's `direct_native_funcall`: the read goes from 5 to 3, two
  executed `nopl` come onto the path, and it stays at 142.

### The findings

- **F1: PASS.**  The tag-test pieces cite the check (scratch/r470rev/tag).
  - Q10 is shown by s470c: GNU's out-of-line check takes quo to 192.2.
  - Q11 is shown by s470d (trialD.diff is data.c 3223's form).
  - F9's two moves, F13's two moves and F18's two jumps survive S22's
    form in s470c's listing.
  - Every unshown piece is out of the "(b) shown" sums and out of the
    deviations.
  - Weak spots: F9, F13 and F18 are "shown" by a build that targeted the
    code around them, not them.  D6's trial (trialC.diff, types.rs) is
    a reordering that SSA makes identical, so it could not have changed
    the code.  R4 (3) and R5's `jmp` and move (2) are unshown beyond
    D1's one-instruction allowance.  None of this changes a sum, since
    unshown pieces are excluded.
- **F2: PASS.**  S22 is now the `funcall_closure_recorded` /
  `RecordedCall` form.  trialC.diff adds nothing beyond that call and
  S25's three one-line changes.
  - funcall is 341.1 with S25, so S22 alone is 8.
  - Deviation 4 and F15's (b) are withdrawn.
  - The interplay is stated: RecordedCall's unchecked read (vm.rs:4808)
    rests on run_entered_then's compare.  run_entered_then is called
    with `(unwinds, record + 1)`, and F14 stays, so the read stays
    sound.
  - The pieces S22 removes are misattributed (G1).
- **F3: PASS.**  F6 now cites rt:7320.  In s470c the read is
  `mov LISP_ALLOCATED_BYTES; cmp %fs:..; jae` (3) in both arms, and the 1
  left goes to A4.3.  funcall-subr's total does not move (G4).
- **F4: PASS.**  GNU's behaviour is stated correctly and I reproduced
  it:
  - Breturn at the entry frame goes to `exit` (bytecode.c:882-915,
    1773-1777) with no unbind.
  - The lexical call is a tail call (eval.c:3251-3252).
  - Ffuncall's `specpdl_ptr--` (3098) drops the binding's entry and
    leaves the record.
  - lb3.el and lb4.el, run under ulimit and timeout: GNU dies with exit
    139 (SIGSEGV) and exit 134 (abort).  The base prints `funcall r 1`
    and `native r 1 3`.
  - The old S22 is withdrawn, F14 becomes deviation 4, and its readers
    are named.  S21 keeps truncate_backtrace_frames' tolerance, with a
    row for a caught signal inside a subr.
  - The guard row's expected value is a new problem (G2).
- **F5: PASS.**  S24 says the subr arm has nothing it removes.  The
  table's 201 counts S25's 2, which s470c did not show (G4).
- **F6: PASS.**  S20's 19 is restated from the insdiff (6, 2, 7, 3, 1).
  M5's consp form is "(b) shown" and its `jmp` and pads are "(b)
  unshown".
- **F7: PASS.**  "only if D7's `jmp` and the two pads are recorded":
  shown (b) 19 against an over of 20.5.
- **F8: PASS.**  I checked R1 to R6 against my run_verified listing,
  instruction by instruction:
  - R1 16 against 30, R2 9 against 37, R3 46 against 25, R4 13 against
    10, R5 22 against 9, R6 2 against 1.  Emaxx's side sums to 108.
  - Within R3: 3 + 7 + 15 + 1 + 6 + 14 = 46.
  - With A2.3's credit gone, funcall is about 345 (excess about 28),
    and 5.7's 15 does not cover it, as the plan now says.
  - R5's 3 has the wrong class (G3).
- **F9: PASS.**  S21 cites eval.c 3183-3184 and 3187-3193.  F17 cites
  variables.rs:3455.  F13's run is 8.  Q4 includes the `ret`.  F13 is
  given as 12 shown plus 3 unshown.
- **F10: PASS.**  S26 and "Recorded already" both say round 466's
  deviation is replaced.

### The new claims

1. **D2: PASS on its count, with G1.**  The SAFETY of RecordedCall rests
   on F14's compare, which stays.
2. **D4: PASS.**  The withdrawn S22 and F14 as "the byte-code arm tests
   what the activation left" follow from GNU's crash: GNU has no answer
   to match, and the readers at variables.rs:3425-3429, 3445-3449,
   3457-3459 and vm.rs:4808 need the compare.
3. **The outcome table: PASS on its conclusions.**
   - quo 169.1, member 148.1 and point 67.1 are the measured scratch
     figures.
   - funcall: about 337 = 351.1 - 8 - 2 - 4 (the 4 is S24's estimate),
     an over of about 1.5 against 29 shown.
   - delq: 176.1, with shown (b) 19 against an over of 20.5, and it says
     so.
   - funcall-subr is about 203, not 201 (G4).  It is within the bound
     either way.
   - After S22 the funcall bookkeeping moves (G1), but the over is
     unchanged.

### New findings

**G1.  S22's removed pieces do not match s470c's listing.**
- *What the listing shows.*  s470c keeps F15's join: `xor %r12d,%r12d;
  jmp; nopl; test %r12,%r12; je` at bbe4f9-bbe743.  Only one `jmp` goes,
  and a pad moves there.  The 8 come instead from:
  - F13's saves, 5 to 2: the backtrace length becomes `lea 0x1(%rbp)`,
    the specpdl index stays in %r12;
  - F14's reloads of the saved slots, 8 to 6;
  - F16's backtrace load and index test, 3;
  - F3's post-call reload of the pointer and the state, 2 (that is F3's
    "(b) S-DERIVED" piece);
  - less an environment spill (+1) and an `xchg` pad (+1).
- *Correction.*  Restate S22 from the insdiff.  Class F13's 3, F14's 2
  and F3's 2 as (a) S22.  Class F15's `xor; test; je` (the Result,
  tested again after RecordedCall) as (b) under 1.3 item 3.  The funcall
  outcome is unchanged: 341.1 is measured.

**G2.  S22's guard row expects an answer that is not GNU's.**
- *Evidence.*  The row expects `r` with the binding undone, where GNU
  crashes.  common470.txt forbids "expected values that are not GNU's".
- *Correction.*  Have the row check only that Emaxx neither aborts nor
  trips a debug assertion, or have the landing side allow it explicitly
  under deviation 4.

**G3.  Deviation 7 ("the handler list's Rust half at Return", R5's 3,
"1.3 item 2") gives the wrong reason.**
- *Evidence.*  The compare at 7eced3-7ecee8 is `bc_handlers.len() !=
  handlers_base` (vm.rs:2829-2840).  Its comment reads: "A handler the
  frame pushed and never popped must not outlive it (GNU's would keep a
  jmp_buf into the dead frame)".  That is a test of what the activation
  left, F14's kind, not native code's handler sync (1.3 item 2).
- *Correction.*  Fold R5's 3 into deviation 4, or argue it there.

**G4.  S25's saving for funcall-subr is counted but was not measured.**
- *Evidence.*  In s470c, funcall-subr's `direct_native_funcall` stays at
  142: the read goes 5 to 3 and two executed `nopl` arrive.  Yet the
  outcome table counts S25's 2 ("about 201"), and the stage list says
  "S25 (4 over the six probes, measured)".
- *Correction.*  Say 2 measured (funcall only) and funcall-subr about
  203.

**G5 (minor).**
- quo's "(b) shown (24)" leaves out Q11's 2, which the table marks shown.
- The stages' preamble still says "Each stage is behaviour-neutral",
  though S21 now says otherwise.
- S20's heading lists M3, M5 and M6 only, though S20 also takes M4's 2
  and the exit's move.

## Second re-check (72d58db8, the plan only, on top of a6d6b955)

Evidence: `git diff a6d6b955 72d58db8` (+81/-71) and the log's "Re-check
fixes".  The plan at 72d58db8 is in scratch/r470rev/plan-72d5.md.  No
new measurement was needed: every count cited is one I took on s470c
in the re-check (341.1, the arm 119, funcall-subr's entry 142).

- **G1: PASS.**  S22's removals are restated from the insdiff: F3's
  reload 2, F13's saves 3, F14's slot reloads 2 and F16's 3, less a
  spill and a pad, giving 8.
  - F3 is now the bound 3 plus (a) S22 2.
  - F13 splits as (a) 3, (b) 2 saves, Result 3, Left 2, shown moves 2,
    and unshown 3.
  - F14 splits as (a) 2 and (b) 6.
  - F15 is (b) 1.3 item 3, shown 3, with its `jmp` unshown.
  - F16 is 1 under GNU's after S22.
  - Simplification: the text nets the swap of F15's `jmp` and F13's pad
    for a pad and a second spill.  The 8 is right.
- **G2: PASS.**  The row expects no value.  It asserts only that Emaxx
  neither aborts nor trips an assertion and that the call returns.
- **G3: PASS.**  R5's 3 is cited at vm.rs:2829-2840 and joins
  deviation 4 with F14's 6.  The old deviation 7 is gone and the LLVM
  list is now 7.
- **G4: PASS.**  S7 and S26 count no saving for funcall-subr, which is
  now "about 203 (S21 14 est.; S26 none counted)".  S26 is listed as
  2, funcall only.
- **G5: PASS.**  quo's shown (b) is 26, with Q11.  The preamble names S21
  (the arity frame) and S25 (buffer_overflow at BUF_BYTES_MAX) as not
  behaviour-neutral.  S20's heading names M4 and the exit's move.

**The outcome table and the deviations follow from the classes.**
- quo: over 6.5 against shown 26.
- funcall: about 337 = 351.1 - 8 - 2 - 4, an excess of about 20.0 and
  an over of about 1.5.  Its shown 29 is F2 2 + F13 9 + F14 6 + F15 3 +
  F9's 3 + F18 2 + R5 4.
- funcall-subr: about 203, an excess of about -7.
- delq, member and point are unchanged.
- S25 is point's stage and S26 the trigger's, ordered 4 then 2.  Every
  F6, S7, P3, P4 and (c) reference is renumbered.
- Deviation 1's F13 7 and F15 3, and deviation 4's 6 + 3, agree with
  the rows.

**G6 (minor, no effect on any outcome).**  funcall's "(b) shown" (29)
leaves out R3's 7 (1.3 item 3), which R3's row classes (b) and
deviation 1 proposes.  Counted, the sum is 36.  Either add it, or say
why the row's "(b) shown" excludes it.
