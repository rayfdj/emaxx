# Review of round 479 (D4 stage S26), wip/r479, 2f0d2720..f2de64d2

One reviewer, adversarial, facts only.  Nothing in the worktree was
changed and no commit was made.  `rt` is
`src/lisp/native_comp/runtime.rs` at f2de64d2; `rvw` is
`/home/user/emaxx-work/scratch/r479/rvw` (this review's outputs);
`tools` is `/home/user/emaxx-work/m2/r479-tools`.

While the review ran the branch gained 7b477b50 ("The CI of round 478",
HANDOVER.md only: `git diff --stat f2de64d2 7b477b50` prints
`HANDOVER.md | 20 +`).  It is not the round's and was not reviewed.  The
round audit and the head's test runs below were made before it, on
f2de64d2.

## Verdicts

| | Question | Verdict |
|---|---|---|
| 1 | Equivalence | PASS: E1 to E5 hold by the code; no path found; a checking build found no disagreement |
| 2 | The tests | PASS, with finding 1 (one link of the equivalence has no guard) |
| 3 | Nothing new | PASS |
| 4 | Comments | PASS, with finding 4 (the SAFETY comment's place, as at the base) |
| 5 | The cost | PASS: the log's table holds; finding 5 on one sentence about mapcar-bc |
| 6 | The closing table | The table and its sums PASS.  5.9's "Closing" does NOT hold at this head (findings 2 and 3) |

## Findings

1. **MEDIUM (test gap; no wrong answer found).**  No test of the round
   guards the trigger word put back when an active call that has a
   record of its own ends under another (`ActiveCallGuard::drop`,
   rt:945-946, the log's E2).  A scratch build in which that drop puts
   back the word saved at the call's start, not the collector's as it
   stands, passes all 8 tests of `native_funcall_` (`rvw/rv-mode-256.txt`:
   "8 passed; 0 failed"), 40 of the 41 `native` tests of cli_parity (the
   41st fails the same way without the mutation, on the scratch copy's
   path to the oracle), the 224 library tests of `native_comp::` and the
   18 of native_thread_continuations.  The rows that pass through such a
   call (`zz-nvia', the seven-argument `zz-ngc7') only collect inside
   it, which raises the trigger: a stale word is then the lower one, the
   safe direction.  A row that fails on that build and prints GNU's
   answer on the base and the head: `tools/adv/adv1.el`, act `n7-lower`
   from a byte-code or interpreted callee (a native function of seven
   arguments sets `gc-cons-threshold' to 1000 and returns; the caller's
   next `funcall' collects): 10 of its 90 rows differ from GNU's on the
   mutant, 0 on b479a and h479a.
2. **For D4's closing, not for the commits.**  `delq' still executes
   5.8's D7 `jmp', classed "(b), unshown" (plan line 1183) and neither
   shown nor removed since: h479a bb1c35 `jmp bb1c4f`, 1.00 an iteration
   (`tools/instr.py`).  5.9's "no unshown piece is left on a probe's
   path" is not met.  The log says the same.
3. **For D4's closing, not for the commits.**  `window-nil' is 9.5 over
   5.7's bound (+18.95 measured here) and the plan does not mention the
   probe (`grep -c window-nil docs/plans/d4-native-subrs.md` prints 0),
   nor "the selected window's Option test" (`grep -n "Option test"`
   prints nothing): that name, 6 of the 9.5, is recorded only in
   HANDOVER.md's entry of round 463.  Of the rest, 2 are 5.9's
   jump-erratum padding, 2 are tag tests of the kind of 5.8's deviation
   7, which does not list them, and two `movabs` are netted against two
   instructions of GNU's with no class (below, question 6).
4. **LOW.**  `invoke_plain_builtin_funcall''s SAFETY comment (rt:5108-
   5109) stands after the `if' (rt:5105) whose `unsafe' it explains.  It
   stood so at the base (`git show 2f0d2720:src/lisp/native_comp/
   runtime.rs`: the `if' at 5099-5103, the comment at 5104-5105).  Its
   place is before the `if', as the other two arms have theirs
   (rt:5005-5006, rt:5224).  The diff rewrote that `if' and left the
   comment.
5. **LOW (the log's wording).**  The log's 7.2 says of mapcar-bc "no
   function of the binary's code rises in both"; its own rows have
   `pdumper_load' +1.4 and +2.7, and this review's rerun +2.0.  It is a
   function that runs once, and its count moves from run to run of one
   binary: six startup runs each give 3,422,785 to 3,423,816 on the base
   and 3,422,982 to 3,423,830 on the head, means 3,423,264 and 3,423,276
   (`rvw/startup-fn.txt`).  No function on the probe's path is in any
   listing.  The conclusion (run noise) holds; the sentence does not.
6. **LOW (the log's figures).**  The log's section 6 gives eeb86ab7 as
   "401 lines" and f2de64d2 as "12 insertions, 10 deletions"; `git log
   --stat` prints 403 insertions, and 10 insertions and 6 deletions.

## 1. Equivalence: PASS

The claim: whenever an arm runs with ACTIVE, `ACTIVE_GC_TRIGGER` is
`(*ACTIVE.runtime).heap.gc.trigger_allocated_bytes`.

By the code:

- E1.  The heap is in the shell's `shared' allocation (rt:1811-1818,
  `heap_pointer' rt:2053-2058).  `NativeHeap::new()' outside the tests
  (which start at rt:7816) is called at rt:2032 only, and
  `NativeGcState::default()' at rt:7461 only; a `grep' of rt for an
  assignment to `.heap' or `.gc' and for `mem::swap', `mem::replace' and
  `mem::take' finds one line, rt:21080, in the tests.  Holds.
- E2.  `grep -n ACTIVE_CALL` finds six writes: rt:945, 973, 2484, 2488,
  suspension.rs:201, 266.  `ACTIVE_GC' is written at rt:904 only
  (`ActiveGc::replace'), called from rt:975, from `restore' (rt:909, used
  at rt:946 and suspension.rs:202) and from suspension.rs:267.
  `invoke_registers'' nested case (rt:2476-2488) is taken only when
  `(*previous).runtime == self' (rt:1005-1018).  `invoke_nested'
  (rt:2586) writes no record and runs on `nested.runtime()'.  Holds.
- E3.  `trigger_allocated_bytes' is assigned at rt:7324 only
  (`publish_trigger').  Every assignment of `consing_until_gc' or
  `observed_allocated_bytes' (rt:7317, 7342-7343, 7350, 7361-7364, 7408,
  7424-7427, 7492) is followed in its function by `publish_trigger'
  (rt:7318, 7346, 7351 through `tally_consing', 7365, 7412, 7428, 7493).
  Holds.
- E4.  `.shared' is written at suspension.rs:259-262 and 281-282 and in
  tests (rt:13085, 13125).  Holds.
- E5.  `ActiveCall {' is constructed at rt:966 and rt:2478 only.  The
  arms' callers are rt:4447 (`direct_native_funcall'), rt:5455
  (Fapply's) and rt:5534 (`native_funcall_in_subr', from rt:5575, 5900,
  6380), each under `with_active' in an entry generated code called.
  Holds.

Exits.  `with_active_call' puts the pair back by a guard's drop
(rt:938-949), so on a panic's path too.  `with_thread_suspended' catches
a panic, puts both back and resumes it (suspension.rs:278-289).
`invoke_registers'' nested case sets `ACTIVE_CALL' back by a plain
statement (rt:2488), with no guard; it leaves `ACTIVE_GC' alone, and a
panic cannot cross generated code (rt:6696-6697; h479a's
`direct_native_delq' ends in `call core::panicking::
panic_cannot_unwind`).  A Lisp exit lands in the frame that made the
call (rt:6700-6702), so the statement after it runs.

A checking build.  `tools/instrument.py` makes a scratch copy of
f2de64d2 whose arms, with `RV_MODE=8', compare at every test the trigger
word with the heap's, the collector's address with `ACTIVE_GC', and both
answers, and abort on a difference.  Gate profile, `-j2', Rust 1.100.0:

| Run | Result |
|---|---|
| cli_parity `native_funcall_` (8 tests) | 8 passed, no abort (`rvw/rv-mode-8.txt`) |
| cli_parity `native` (41 tests) | 40 passed; `a_dumped_native_compilation_unit_...second_dump' fails on GNU's own error ("cannot open shared object file", the scratch copy's symlinked path to the oracle); no `RV-MISMATCH` (`rvw/rv-cli-native-8.txt`) |
| library `native_comp::` (224), with the trace | 224 passed; `RV-MISMATCH` 0, `RV-RECORD` 0; arms reached with a collection due: subr 45, byte code 2, native 0 (`rvw/rv-lib-56.txt`) |
| library `thread` (44) | 44 passed, no mismatch |
| native_thread_continuations (18) | 18 passed, no mismatch |
| `tools/adv/adv1.el`, `adv2.el` | no mismatch; ACTIVE was the record `ACTIVE_CALL' names at every arm test (`RV-RECORD` 0) |

The check does see a stale word: with `RV_MODE=72' (the word not
published, and the check) the first program aborts before its first
row, "RV-MISMATCH
arm 0 trigger 1710160 heap 2677640".

Two programs written to break it (`tools/adv/`), run on GNU's binary
(`ulimit -v 3000000`, `timeout 60`), b479a and h479a:

- `adv1.el`, 90 rows.  Native `funcall', `apply' and `mapcar' of a
  byte-code, a native and an interpreted callee that, between two calls
  of the caller: sets `gc-cons-threshold' lower or higher, sets
  `gc-cons-percentage', binds the threshold and unbinds it, collects;
  joins a thread that conses, lowers or raises the threshold, collects,
  runs native code of its own with a collection due, runs a native
  function that lowers the threshold, or dies of an error signalled in
  native code; calls a native function of seven arguments (a record of
  its own under the active call) that lowers the threshold and returns,
  throws or signals, and one of eleven through `&rest'; loads a file
  that lowers the threshold; runs a process filter and a timer that do;
  and a native `condition-case' and `catch' around a callee that lowers
  the threshold and signals or throws.
- `adv2.el`, 24 rows.  The main thread's native call waiting on a
  condition variable while another thread lowers the threshold or
  conses; a thread's own native body waiting while the main thread, in
  native code, lowers the threshold and joins it; post-gc-hook raising
  or lowering the threshold inside the collection an arm's call made;
  `garbage-collect-maybe'.

`diff` of each program's output on b479a and on h479a against GNU's:
empty, standard error included (`rvw/adv/adv1-gnu.txt`, `adv1-b479a.txt`,
`adv1-h479a.txt`, and `adv2-*`).  The head, the base and GNU answer
alike on all 114 rows.  Arms reached with a collection due in `adv1.el`:
native 65, subr 46, byte code 75.

What the brief lists and where it was met: a call nested under an active
call (every native caller of the tests and of these programs: startup's
`command-line-1' is native, `(native-comp-function-p (symbol-function
'command-line-1))' prints t on both binaries, so a call from byte code
nests in its record); a runtime lent (`n7-lower', `nr-lower'); a second
interpreter (the library tests only); a thread switch inside a native
call and a thread's own native call (`thread-*', `zz-nwait', `zz-nmain');
a collection inside the callee; the threshold and the percentage bound
or set between two calls; post-gc-hook, a timer, a process filter; an
error or a throw past an activation (`n7-throw', `n7-err', `zz-ncatch',
`thread-err'); the image's functions and functions loaded from an .eln
at run time (every run above).  Not met: a signal handler's deferred
Lisp (below).

## 2. The tests (eeb86ab7): PASS, with finding 1

- GNU's answers.  The two programs, taken from the test file by
  `tools/extract_programs.py` (identical to the log's `t1/g1.el` and
  `g2.el`), on GNU's binary: exit 0, 48 and 23 lines, standard error
  empty; identical to the log's `g1-gnu.txt` and `g2-gnu.txt`
  (`rvw/out/due-gnu.txt`, `counter-gnu.txt`).  `assert_same'
  (tests/cli_parity.rs:757) compares standard output, standard error
  and the status with GNU's run of the same file, so no expected value
  is written in the test.
- The head.  In the worktree at f2de64d2, `cargo test --profile gate -j2
  --test cli_parity native_funcall_`: "8 passed; 0 failed" plain and
  under `EMAXX_GC_VERIFY=1` (`rvw/cli-head-plain.txt`,
  `cli-head-verify.txt`); the build was fresh ("Finished ... in 0.26s").
- Each arm with a collection due.  With `RV_MODE=16' each arm that finds
  a collection due prints a line.  First program: native 22, subr 15,
  byte code 15 (6 each with the trigger 0, the `zz-nlet' rows).  Second:
  61, 37, 43.
- An arm that never declines (`rvw/mutants-summary.txt`, by
  `tools/rows.py`):

  | `RV_MODE` | Arm | Tests failed of 8 | First test's rows | Second's | Round 476's |
  |---|---|---|---|---|---|
  | 4 | byte code | 3 | 15 of 48 | 9 of 23 | 2 of 41 |
  | 1 | native | 3 | 15 of 48 | 9 of 23 | 2 of 41 |
  | 2 | subr | 3 | 15 of 48 | 8 of 23 | 1 of 41 |
  | 7 | all three | 3 | 45 of 48 | 23 of 23 | 5 of 41 |

  The byte-code arm alone: every row whose callee is byte code at a call
  with a collection due (`zz-bc', `zz-bcr', `zz-bc2', the function
  object, the wrong count; `zz-bid', the three `zz-nvia ... zz-bc', two
  `zz-nouter', `zz-nthread zz-bc').  `RV_MODE=7' is the log's control:
  45 of 48 and 23 of 23, the three rows left being the interpreted
  callee's two and `zz-nat' with three arguments, as the log says.
- A stale word (beyond the brief's control):

  | `RV_MODE` | Mutation | Result |
  |---|---|---|
  | 512 | `publish_trigger' never lowers the word | 2 tests fail: 22 of 48 (all 18 `zz-nlet' rows that reach an arm) and 8 of 23 |
  | 128 | a thread switch puts back the word it saved | 1 test fails: the 3 `zz-nthread' rows |
  | 256 | the end of an active call puts back the word saved at its start | 8 passed (finding 1) |

- An assertion that cannot fail: none.  The two tests assert one thing
  each, `assert_same'.  The third element of 20 of the second test's 23
  rows is always nil (`zz-log' is filled only by `zz-nouter''s hook); it
  is no assertion.

## 3. Nothing new: PASS

- `git diff --name-only 2f0d2720..f2de64d2`: `src/lisp/native_comp/
  runtime.rs`, `tests/cli_parity.rs`.  Nothing under .github/, not
  tools/round_audit.py.
- Added lines matching `static |thread_local|#\[allow\(|#\[expect\(|
  cfg_attr|OnceLock|OnceCell|HashMap|cache`: none.  Removed lines: the
  comment's one line and the three arms' tests, five lines; `^-.*assert`: none.
- `python3 tools/round_audit.py --base 2f0d2720` (at f2de64d2):
  "HARD findings: 0"; "summary: 1"; "419 changed lines; tests +2/-0;
  assertions +2/-0".
- `cargo fmt --check`: exit 0.

## 4. Comments: PASS, with finding 4

The diff writes one comment, six lines in `invoke_plain_native_
funcall''s (rt:4980-4986).  Each name exists and does what is said:

| Name | Where | What the comment says of it |
|---|---|---|
| `active_collection_cannot_be_due' | rt:918 | `lisp_allocated_bytes() < ACTIVE_GC_TRIGGER.get()`: maybe_gc's test on the active trigger.  True |
| `with_active_call' | rt:952 | sets `ACTIVE_CALL' (973) and `ActiveGc::replace(&(*heap).gc)' (975) of the same runtime.  True |
| `invoke_nested' | rt:2586 | the frame named in the active call's record, on `nested.runtime()'.  True |
| `invoke_registers' | rt:2466 | a nested record only of the same runtime (`is_nested_call'); otherwise `with_active_call'.  True |
| `with_thread_suspended' | suspension.rs:209 | saves and clears both, puts both back, the trigger read again.  True |
| `plain_bcall_entry' | core.rs:2784 | as before the diff |

GNU's lines in the two commit messages and the tests' comments were read
in /home/user/emacs/src: lisp.h 5924-5929 (maybe_gc), eval.c 3086 and
3088, 2718, 2722, 2765; alloc.c 6446, 6467, 6487, 6504-6508, 6119-6124,
6127-6134, 6714, 6724; fns.c 2732, 3351, 5980; thread.c 744; comp.c
4075-4085.  Each is what is cited.

The comment does not say that a call with a record of its own under an
active call puts the collector back with its trigger read again when it
ends (`ActiveCallGuard::drop'); the log's E2 does.  It is the link
finding 1 is about.

## 5. The cost: PASS

Re-measured in one session: `tools/unit60.py` (env/unit.py's command
with each valgrind run under `timeout 60`), 100,000 and 300,000, work
directories of one length, one valgrind at a time (`rvw/q5.txt`).

| Probe | Base b479a | Head h479a | | GNU | The log |
|---|---|---|---|---|---|
| `base' | 51.15 | 51.15 | 0.00 | 50.03 | 51.20, 51.13, 50.02 |
| `funcall' | 342.13 | 340.14 | -1.99 | 316.03 | 342.1, 340.1, 316.0 |
| `funcall-subr' | 191.11 | 189.12 | -1.99 | 209.03 | 191.1, 189.2, 209.0 |
| `funcall-native' | 188.17 | 187.11 | -1.06 | 207.04 | 188.1, 187.1, 207.0 |
| `apply' | 553.15 | 551.14 | -2.00 | 545.02 | 553.1, 551.1, 545.0 |
| `mapcar' | 4,657.74 | 4,634.69 | -23.05 | 5,777.66 | 4,657.7, 4,634.6, 5,777.7 |
| `maphash' | 3,076.15 | 3,066.15 | -10.00 | 3,188.03 | 3,076.1, 3,066.1, 3,188.0 |

The log's table holds, each figure within 0.1, and so do the figures of
f2de64d2's message (342.1 to 340.1, 191.1 to 189.1, 188.1 to 187.1,
553.1 to 551.1, 4,657.7 to 4,634.7, 3,076.1 to 3,066.1).  h479a is the
head's code: its `invoke_plain_bytecode_funcall' tests `mov LISP_ALLOCATED_
BYTES,%rdi; cmp %fs:0x...e578,%rdi; jae` (bba997-bba9a7), and
`sha256sum` of the worktree's `target/release/emaxx` is h479a's.

Startup, `-Q --batch --eval nil`, alternating (`rvw/startup.txt`,
`startup-6.txt`, `startup-fn.txt`): four runs, base 111,481,597 to
111,484,282, head 111,475,615 to 111,479,034, every head run under every
base run, the head's mean 5,303 lower; GNU 153,963,320 to 153,963,719.
Twelve more runs each: base 111,480,225 to 111,484,135, head 111,476,115
to 111,480,667 (one head run above one base run), the head's mean 4,670
lower.  Startup is not above the base.

The other probes were not run again.  From the log's files:
`np-h479a.txt` against `np-b479a.txt`, 43 probes, the largest rise
`cons' +0.07; `m2/probes/h479a.txt` against `b479a.txt`, one probe above
the base by more than 2, mapcar-bc +3.6.

mapcar-bc.  `env/fn.py` again, PAD min, base against head
(`rvw/mapcar-bc.txt`): total 33,498.0 to 33,500.0 (+2.0); rows of 0.25
or more: hashbrown's insert -3.9, `pdumper_load' +2.0, `mem_find' +1.0,
num_bigint's remainders +0.7 and +0.5, the host allocator +0.5 and +0.3,
`finish_grow' +0.3, `bigint_gcd' +0.3.  None is on the probe's path, and
the signs are not the log's (hashbrown's insert +1.0 there).  The unit
three times each, alternating: base 33,504.0, 33,490.2, 33,501.2; head
33,490.9, 33,488.5, 33,489.4.  The base's own runs span 13.8; the head
is under the base in each pair.  The +3.6 is inside what a run moves.
Finding 5 is on the log's sentence, not on this.

## 6. The closing table

Measured here, head and GNU (`rvw/q5.txt`, `q6.txt`); excess = (head -
51.15) - (GNU - 50.03).

| Probe | Head | GNU | Excess | Bound | The log |
|---|---|---|---|---|---|
| `delq' | 176.14 | 151.02 | +24.00 | 3.5 | +24.0 |
| `window-nil' | 141.09 | 121.02 | +18.95 | 9.5 | +19.0 |
| `funcall' | 340.14 | 316.03 | +23.00 | 18.5 | +23.0 |
| `quo' | 166.13 | 158.02 | +6.99 | 3.5 | +7.0 |
| `point' | 67.16 | 57.03 | +9.01 | 8.5 | +9.0 |
| `window' (spot check) | 148.12 | 144.03 | +2.97 | 9.5 | +3.0 |
| `symbol-name-pos' (spot check) | 75.13 | 71.03 | +2.97 | 3.5 | +3.0 |
| `bare-symbol' (spot check) | 64.10 | 60.04 | +2.94 | 3.5 | +3.0 |
| `current-buffer' | 60.10 | 56.02 | +2.96 | 3.5 | +3.0 |
| `plist-pos' | 75.15 | 71.04 | +2.99 | 3.5 | +3.0 |
| `purecopy' | 67.13 | 57.01 | +9.00 | 13.5 | +9.0 |

From the log's three files the table was computed again: 5 probes over
the bound, 38 within, as the log has them; its "At 1049dc3b" column is
5.1's, figure for figure.  The bounds are 5.7's and 5.9's (3 a call and
0.5; `window' and `window-nil' three calls; `funcall' and `apply' 15
more; `point' +8 by 5.9; `purecopy' +10).

The five over the bound:

- `funcall' +23.0, 4.5 over.  -83 + 3 + 15 + 4 + 47 + 3 + 34 = 23: the
  sum is right, and it is round 473's record (HANDOVER.md, "credits -83;
  the bound 3; A2.3 covered 15; (a) 6; (b) shown 47; the jump-erratum
  padding 3; (c) not covered 34 ... = 25") with S26's 2 gone and S24's 4
  recorded as "the native arms' decline kept" (the plan's F9 row and
  S24's result, round 476).  Names: "`funcall''s count test" 2; "the
  `Result' of a body called from its entry" (F13, F15, R3, R5's tag);
  "the byte-code arm tests what the activation left" (F14 6, R5's 3);
  "LLVM's code of GNU's form, shown" (F9's, F13's moves, F18); "the
  native arms' decline kept" 4; "the jump-erratum padding" 3.  They
  cover the 4.5.  F6 after S26 is 1: three instructions (h479a
  bba997-bba9a7) against GNU's two (`cmpq $0x0,consing_until_gc; js`,
  Ffuncall 1f68d4-1f68dc).  No unshown piece by round 473's record,
  which was not derived again here.
- `quo' +7.0, 3.5 over.  -25 + 3 + 16 + 11 + 2 = 7: right, and round
  474's record.  Names: "`/''s entry tests its count" 2; "the
  interpreter of a body whose DEFUN reads no thread state" 3; "the
  `Result' of a body called from its entry" 7; "the division's
  64-to-32-bit bypass" 4; "LLVM's code of GNU's form, shown" 11; "the
  jump-erratum padding" 2.  Covered.
- `point' +9.0, 0.5 over.  3 + 3 + 2 + 1 = 9: right, and round 477's
  record.  The 0.5 over is one executed pad, "the jump-erratum padding".
  Covered.
- `delq' +24.0, 20.5 over.  -1 + 3 + 12 + 1 + 4 + 2 + 2 + 1 = 24: right
  (D3's +1 and -1 cancel).  Names: "lisp_eq tests the tags before the
  flag" 12; "direct_native_delq keeps the interpreter in a stack slot"
  1; "the interpreter of a body whose DEFUN reads no thread state" 4
  (D3, 5.8's deviation 2); "LLVM's code of GNU's form, shown" 2 (D6);
  "the jump-erratum padding" 2.  They cover 21.  D7's `jmp' (1) is not
  covered: finding 2.
- `window-nil' +19.0, 9.5 over.  9 + 6 + 2 + 2 = 19: right.  Finding 3.

The two things the log calls unshown, in h479a's code
(`tools/instr.py`, each count 1.00 an iteration):

- `delq', D7.  bb1c30 `mov 0x8(%rsp),%rax`, bb1c35 `jmp bb1c4f` (the
  answer, over the error paths' blocks, to the epilogue); the pads
  bb1a57 `nopw' (D2's) and bb1a7b `nopl' (D7's).  The plan classes D7
  "(b), unshown (a `jmp' 1 and a pad 1)" (line 1183) and says `delq'
  meets 5.7 "only if D7's `jmp' and the two pads are recorded" (line
  2080).  5.9 then made the pads a deviation by name.  The `jmp' is an
  unshown piece on the probe's path.  With the names above the probe's
  number is within the bound (24 - 19 - 2 = 3.0); what fails is "no
  unshown piece".
- `window-nil', the two `movabs'.  b903a0 in `window-top-child''s entry
  (native_subr_0306) and b905c0 in `window-buffer''s (native_subr_0309),
  each the header constant loaded at the entry.  The plan does not class
  them: it does not mention the probe.  Against GNU's code (objdump of
  Fwindow_top_child, Fwindow_buffer, Fwindow_frame), the three entries
  on the nil path are 25, 23 and 12 instructions against 17, 17 and 7:
  +8, +6, +5 = +19, the measured excess.  By entry: ACTIVE_CALL's load,
  test and branch and the interpreter's two loads (5) against `endbr64'
  and the untagging `lea' (2), +3 (the bound) in each; the selected
  window's `test; je', +2 in each (the Option test, 6); the contents'
  tag test `mov; and; cmp; jne' against `lea; and; jne', +1 in two
  entries (2); in `window-top-child'
  the pads `nop' b9041f and `xchg' b903fe (2), its `movabs' +1 against
  its header test of four instructions for GNU's five (-1); in
  `window-buffer' its `movabs' +1 against GNU's `jmp' to the join (-1).
  The log's account is right: the two `movabs' are netted against two
  instructions GNU executes.  GNU loads the same constant by `movabs'
  inside each header test.

Whether an executed piece is left that 5.8 and 5.9 neither name nor
show: yes.  `delq''s `jmp' (classed unshown, never shown).  And
`window-nil''s whole account, which the plan does not carry: the Option
test 6 (named in HANDOVER.md, round 463, not in the plan), the two tag
tests 2 (the kind 5.8's deviation 7 shows by Q7's check, not listed
there for this probe), and the two `movabs' with GNU's two (no class).
`funcall-native''s one new executed instruction, the `nop' ba247f before
`jmp *0x28de80(,%rax,8)`, 1.00 an iteration, is jump-erratum padding.

**5.9's "Closing" does not hold at this head.**  S20 to S26 have landed
or been decided.  Missing:

1. `delq': D7's `jmp' shown (a form that is GNU's, built and measured)
   or removed.
2. `window-nil': its deviations recorded in the plan by name with their
   instructions against GNU's lines ("the selected window's Option test"
   6; the tag tests 2 under "LLVM's code of GNU's form, shown"; the
   padding 2), and the two `movabs' classed or stated as netted.  5.9's
   sentence names "every native probe of 5.1 and 5.8", and the probe is
   in neither table; 5.7 counts it ("each probe a stage of 5.4 adds").
3. The closing record itself.

## What was not checked

- The full gate, clippy, the whole library suite and the whole of
  cli_parity were not run.
- The instruction-by-instruction accounts of `funcall', `quo' and
  `point' (rounds 473, 474, 477) were checked for their sums and against
  the records, not listed again.  `delq' and `window-nil' were read in
  the head's disassembly.
- Of the 43 native probes, 17 were measured here; of probes.sh's 17,
  mapcar-bc only.  The rest are the log's files, recomputed.
- "No probe is dearer than at 1049dc3b": no binary of 1049dc3b was
  measured.  `nth' 58.17, `minus' 86.17 and `cons' 88.07 against 5.1's
  58.1, 86.1 and 88.0 are the log's figures; 5.1 prints one decimal.
- A signal handler's deferred Lisp (a special event, a sentinel) was not
  made to run under a native call; a process filter and a timer were.
- A second interpreter under an active call is reached only by the
  library tests, which the checking build ran; none of them calls the
  native arm with a collection due.
- Whether any test outside the subsets named in finding 1 guards the
  nested call's restore.
- macOS and aarch64.

## Added and removed

Scripts: `tools/` (`extract_programs.py`, `instrument.py`, `rows.py`,
`mutants.sh`, `unit60.py`, `measure.sh`, `startup.sh`, `startup_fn.sh`,
`mapcar_bc.sh`, `instr.py`, `adv/adv1.el`, `adv/adv2.el`).  Outputs kept:
`rvw` (text, under 1 MB).  Removed: the scratch worktree
`/home/user/emaxx-work/scratch/r479/rv` with its target directory (`git
worktree remove --force`, then `git worktree prune`), the symbolic link
`/home/user/emaxx-work/scratch/r479/emacs`, the work and HOME
directories under `rvw`, and the 38 temporary directories the two runs
of native_thread_continuations left.  The two runs of cli_parity in the
worktree left the harness's own two images in its target directory
(`target/gate/emacs-30.2.26.pdmp`, `emacs-30.2.27.pdmp`), as each run of
that test does; `git status --short` there prints nothing.
