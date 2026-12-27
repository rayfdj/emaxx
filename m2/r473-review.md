# Round 473 review: D4 stage S22, the byte-code arm ends the call as Rust's Ffuncall does

Reviewed: bd90a90d..92f5f4c6 on wip/r473 (e0284a38 the guard, 92f5f4c6 the
change), judged at 92f5f4c6.  Read-only on the worktree; no cargo build or
test; one valgrind at a time.  Binaries: base bin/b473a (25cbd70b, dirty 0),
head bin/h473b (build.log: 92f5f4c6, dirty 0, RELBUILD-DONE; byte-identical
to the implementer's h473a, md5 23f84068...), form B bin/s473a (92f5f4c6,
dirty 1), form C bin/s473b (92f5f4c6, dirty 3).  GNU: /home/user/emacs/src/emacs
under `ulimit -v 3000000' and `timeout 60'; Emaxx under `timeout 120'.
Scratch: /home/user/emaxx-work/scratch/r473rev/ (u.py and f.py are unit.py and
fn.py with the timeouts and the limit added; m.sh, m2.sh, m3.sh the runs;
units.txt, units2.txt, fn.txt, fn3.txt their output; acct/ the instruction
listings; beh/ the behaviour programs and outputs; norm-diff.txt the
whole-binary code comparison).

Verdicts: 1 PASS, 2 PASS, 3 PASS, 4 PASS, 5 PASS, 6 PASS (classes carried by
F1 and F2), 7 FAIL (F2, F3, F4), 8 FAIL (F1; 8a passes), 9 the head lands,
FAIL on the log's claim (F2), 10 FAIL (F3).

## 1. Scope: PASS

- Nothing new: the diff (vm.rs 6+/5-, core.rs 1/1, all comments; runtime.rs
  21+/25-; tests +281) adds no static, OnceLock, thread-local, cache, table,
  type, tag, fast path or dispatch.
- The arm (runtime.rs 5212-5249) now calls `funcall_closure_recorded'
  (5234-5240) with `depth', the index `enter_plain_native_funcall' answered
  (5226-5227), as Rust's `plain_funcall' does (core.rs 1651-1654).  Inside,
  `funcall_entry_recorded' (vm.rs 4573-4600) ends the fast return through
  `run_entered_then' with `RecordedCall { record }' (4586-4595; 4805-4826) and
  every other end (the program not taking the count, 4597; the activation's
  other ends, `finished', 4818-4825) by `leave_recorded_call' (4608-4622).
- Gone from the arm: the join `if let Ok(..) && leave_innermost_funcall(..)',
  `settle_call_result' and `leave_plain_funcall' (diff).  Stay: the entry
  tests (5220-5225), the record (5226), the error remembered and 0
  (5241-5247), `#[inline(never)]' (5212).  `run_entered_then''s compare
  (vm.rs 4854) is unchanged.
- Against eval.c: 3086 record_in_backtrace is `enter_plain_native_funcall';
  maybe_gc (3088) and debug_on_next_call (3090) are the entry tests' declines
  (`collection_cannot_be_due', `plain_bcall_entry''s gate), as at the base;
  3093 funcall_general -> funcall_lambda -> exec_byte_code (3044, 3251-3252)
  is `funcall_closure_recorded' -> `run_entered_then' -> run_verified; 3095
  `lisp_eval_depth--', 3096-3097 the exit debugger and 3098 `specpdl_ptr--'
  are `leave_returned_funcall' (mark test, length store, depth decrement) or,
  marked, `settle_call_result' + `leave_plain_funcall'.  No join of results
  and no index test remain on the fast return; the compare (F14, (b) by name)
  stays.
- Spread: of the binary's 10,886 functions, only
  `invoke_plain_bytecode_funcall' differs in code between b473a and h473b
  (objdump, addresses and address-like operands normalized:
  norm-diff.txt), 993 to 1,648 bytes (`RecordedCall''s and
  `leave_recorded_call''s ends now in line in it).  direct_native_funcall
  and run_verified execute the same instructions on `funcall' (insdiff: one
  jump-table address).

## 2. Soundness: PASS

- The unchecked read (`leave_returned_funcall', variables.rs 3444-3466,
  SAFETY at vm.rs 4809) rests on the compare `specpdl_index() == unwinds &&
  backtrace_frames_len() == record + 1' (vm.rs 4854, 4593).  For native
  code's record: `enter_plain_native_funcall' (variables.rs 3395-3405) takes
  `depth' as the backtrace's length and writes the frame there, so the
  length is depth + 1 at the call (the new `debug_assert_eq' at vm.rs 4581
  states it); `unwinds' is read in `funcall_entry_recorded' itself (4585),
  after the record (Emaxx's backtrace is not on the specpdl), not passed by
  the caller.  On equality the backtrace holds record + 1 frames, so
  `get_unchecked(record)' is in bounds whoever wrote the record; the native
  record's shape (argument words) only reaches `owns_nothing', whose two
  branches both pop correctly.
- References: the `&mut Interpreter' and `&mut Env' made at 5235/5238 live
  across the activation and serve its exit.  The base already held them
  across the activation (run_entered_inline's compare, finish_returned and
  run_unfinished used them after run_verified); every reference the callee
  makes derives from them (run_verified's frame takes them; a nested native
  call stores its own derived pointer in the record and restores the outer
  value, `invoke_nested', runtime.rs 2586-2630; a collection names them,
  `collect_naming'); a thread switch writes the shell through the derived
  reference; exits travel as `Err' through these frames, the only longjmp
  (`remember_helper_error''s `jump_nonlocal', 6714-6718) comes after
  `funcall_closure_recorded' has returned and its references are dead, over
  a frame holding nothing to drop.  This is plain_funcall's own pattern
  (core.rs 1651-1654).
- A signal: run_verified returns None -> run_unfinished ->
  `RecordedCall::finished' -> `leave_recorded_call' -> `settle_call_result'
  (`settle_frame_error', signal_or_quit with the record still on the
  backtrace) -> `leave_plain_funcall' -> the arm's `remember_helper_error'.
  A throw: the same with Err(Throw).  The base ran the same functions in the
  same order from the arm's join.  Same rows on base and head: identical
  (section 3).

## 3. Behaviour: PASS

By code each end runs what it ran at the base, in the same order; the only
differences are (a) on the fast return `leave_innermost_funcall''s bounds
test `record >= len' is skipped, which the compare makes unreachable,
(b) the backtrace length given to the compare is record + 1 instead of a
load of the same value, (c) a debug assertion (gate profile only).  None
can alter an answer, a signal or its data, a frame, a debugger entry or
debug-on-exit.

Run (beh/run.sh: cli_parity's Corpus conditions, HOME and cwd a fresh
directory, LC_ALL=C):
- The guard's program (beh/guard.el, extracted from the test): GNU, b473a
  and h473b status 0, 50 lines, empty stderr, identical (md5 31a3598a...);
  b473a and h473b again under EMAXX_GC_VERIFY=1: identical.
- The review's own program (beh/extra.el, 92 lines): byte-compiled callees
  of native `funcall', `apply' (spread and with a fixed argument) and
  `mapcar' from three native callers (none, its own `catch', a
  `condition-case' reading `backtrace-frames' in its handler): returns,
  signals (caught, under `debug-on-error', under `debug-on-signal'), throws,
  a marked frame whose exit debugger returns a replacement, throws and
  signals, a marked frame two calls down, &rest with a marked frame, a wrong
  count, a callee reading every frame up to the top; then a byte-compiled
  function recursing through native `funcall' into excessive-lisp-nesting
  and again within the depth: GNU, b473a, h473b identical (md5
  2a7c89f0...).
- The plan's row (bytes 192 25 194 135, constants `[2 zz-v r]'), base and
  head only: beh/left.el (the test's program) prints the six lines, status
  0, empty stderr on both; beh/left2.el prints the answers: every call
  answers `r' (`(r)' from mapcar), `zz-v' is `global' after it and `let'
  inside an outer let, and 300 rounds under max-lisp-eval-depth 100 leave
  `zz-v' `global'; identical on b473a and h473b, plain and under
  EMAXX_GC_VERIFY=1.  Neither aborts.  The release builds carry no debug
  assertions and no gate-profile binary of 92f5f4c6 exists to run (the
  worktree's target/gate binary dates from t2.sh, 00:17, form C's text); by
  code the two assertions on the path hold: `funcall_entry_recorded''s at
  entry, and `leave_innermost_funcall''s after `finish_returned' truncates
  the backtrace to record + 1.  The implementer's gate runs of the row
  passed (scratch/r473/guard-head-plain.txt, guard-head-verify.txt).

## 4. The guard: PASS

- Row 1 checks what its name and comment say (callers zz-n, zz-nh,
  zz-catch; the callee classes listed; frames, handler-bind, debugger, the
  frames left, the depth loop); its expected output is GNU's at run time
  (`assert_same').  Row 2 runs Emaxx only and asserts only the six "returned"
  lines, empty stderr and status 0 (a debug assertion's panic would print to
  stderr and fail it).  Comment citations checked (eval.c 3044, 3086,
  3093-3098, 3251-3252, 2719-2723; bytecode.c 523-536, 882-915, 1773-1779).
- Each moved piece runs in the guard (h473b under callgrind, acct/guard-arm.txt):
  the arm entered 7,567 times; run_verified called 5,259 times, fast returns
  4,222 (4,204 unmarked; 18 marked, `call_exit_debugger' at bbdfea:
  `RecordedCall''s marked path); `funcall_closure_otherwise' 2,306 times then
  `leave_recorded_call' (1,282 unmarked returns, 10 marked: exit debugger at
  bbdf70); `settle_frame_error' 1,020 times (the error path).  A wrong form
  fails a row: a missing pop or depth decrement on any end changes "frames
  left" and trips the 500-round loop under max-lisp-eval-depth 200; a missed
  exit debugger drops a `dbg (exit ...)' entry; popping before settling
  drops the callee's frame from zz-hb's and zz-dbg's frames; dropping the
  compare trips `leave_returned_funcall''s assertion on row 2 (gate).
- No test changed or removed: tests/ +281/-0, only two `#[test]' added, no
  test code in src/ touched.  No code path hands work to GNU; only row 1's
  oracle comparison runs GNU's binary, as every cli_parity row does.

## 5. Cost: PASS

a. `funcall' (tools/perf/probes/native-funcall.el, 100,000/300,000, my
   work directories cg/LABEL/PROBE of one length; units.txt):

| probe | GNU | b473a | h473b | log (base, head) |
|---|---|---|---|---|
| native-funcall | 316.0 | 352.1 | 344.1 | 352.1, 344.1 |
| native-base | 50.0 | 51.2 | 51.2 | 51.1, 51.2 |
| native-apply | | 563.2 | 555.1 | 563.1, 555.1 |
| native-mapcar-nat | | 3,049.1 | 3,049.1 | 3,048.5, 3,048.4 (probes.sh's directory) |
| native-maphash-nat | | 1,396.1 | 1,396.1 | 1,396.1, 1,396.1 |
| native-apply-nat | | 424.1 | 424.2 | 424.1, 424.1 |

   Agreement within 0.5 everywhere but the two absolute mapcar-nat counts
   (0.6, 0.7: another work directory; the difference, 0.0 against the log's
   -0.1, agrees).  `funcall''s excess: (344.1 - 51.2) - (316.0 - 50.0) =
   +26.9 (base +35.0), 5.7's bound 18.5 (3.5 + A2.3's 15): 8.4 over.  The
   arm is 129 to 121, the plan's 8 at this base.
   Startup, four runs each (units2.txt): base mean 111,450,178, head
   111,440,439 (-9,739).  callint by unit.py in my directories: 1,159,992.8
   to 1,160,170.5 (+177.7), above 50 here (the log's probes.sh: -60.3).
b. By fn.py (f.py; fn.txt, fn3.txt):
   - callint: PAD min +170.0 (obarray `StandardBuckets::lookup' +102.5,
     `find_interned_in_buckets' +85.0, `text_key' +37.0, memcmp +28.5,
     `marked_last' +13.7, `find_interned' -18.0, live_small_vector_holding
     -78.5; base against base +0.2); PAD 1000 -1.9 (base against base +6.9).
     Every rising function's code is unchanged (norm-diff.txt) and the arm
     executes 0 a unit in callint (instruction files kept: direct_native_funcall
     17,432 a unit through its other arms, run_verified 372 from Rust's
     Ffuncall, the arm under 0.05): placement, its sign changing (+170.0,
     -1.9, -60.3): it meets round 471's literal test.  Not in the log.
   - lex-rec (the log's placement): PAD min +1.5 (live_small_vector_holding
     +1.4; base against base +0.4), PAD 1000 +2.2 (lsvh +2.8; base against
     base -0.6), PAD 37 +1.7 (lsvh +2.9; base against base +1.0), PAD 200
     +1.8 (lsvh +1.4), PAD 3000 +0.2 (lsvh +0.3).  The rise is lsvh, the
     same function in every environment, code unchanged, nothing newly in
     line (only the arm changed), and the arm executes 0 a unit in lex-rec
     (kept files: 21,899 instructions in the whole run, equal at both counts).
     Placement by function confirmed; the literal test is question 10.

## 6. The leftover: PASS (classes: F1, F2)

From my instruction-level files of one unit (acct/h473b-*.txt,
acct/gnu-funcall.txt): head direct_native_funcall 58, the arm 121,
run_verified 108 (287); GNU Ffuncall 61, funcall_general 47, funcall_lambda
40, exec_byte_code 112 (260), GNU's four listings identical instruction for
instruction to round 470's annotated listing (scratch/r470/acct).  So +27 on
the path, `<''s entry 27 against Flss 26, loops 51.2 against 50.0: +26.9.
- The arm's changes against the base (insdiff, 39 to 31 differing, -8):
  F13's saves (index and backtrace length loaded and spilled) become the
  index kept in %r12 and `lea 0x1(%rbp)' after the call (-3); F14's two
  reloads go (-2); F15's `xor; jmp; test $0x1,%al' and the join become
  `xor %r12d; nopl; test %r12; je'; F3's pointer and state reloaded after the
  call go (-2); F16's backtrace load and index test go (-3); the environment
  spilled before the call (+1), `xchg' before the count mask's `test; je'
  (+1), the interpreter spilled after the call where the base had a `nopl'
  (0).  Every piece is where the log says (bbdcf4-bbe1c2).
- The log's table sums to +27 (credits -83, bound 3, A2.3 covered 15, (a) 6,
  (b) shown 36, the jump-erratum padding 4, (b) unshown 12, (c) 34): each
  piece checked against the listing; the four pads (ba5778, bbddbe, bbe19c,
  run_verified's 7e4e3b and 7ed7de against GNU's one) each sit before a
  fused compare-and-jump at a 32-byte boundary, the jump-erratum padding of
  5.9.  No piece is in no class.
- Classes: the second pass moves F13's two spills and its state load to
  "shown" (form B) and the re-tag to "shown, a trade" (form C).  The re-tag's
  class rests on a form that is not GNU's (F2); F9's three, R4 and R5's two
  stay unshown with no form (F1); R4 is described in the second pass as
  "A2.3's frame" yet classed (b) unshown (F1).

## 7. Anything else: FAIL (F2, F3, F4)

Comments checked against the code and eval.c: the arm's doc comment
(5191-5211) and in-body comment (5232-5233) are right (the compare, the
ends, S-DERIVED, remember_helper_error the one reference after the call);
`funcall_closure_recorded''s (4548-4555) names its two callers rightly;
`funcall_closure_in_place''s (4525-4529) names its one caller rightly;
`plain_funcall''s (core.rs 1627) right; `RecordedCall''s (4799-4800) still
true.  Stale: run_entered_inline's (F4).  Log claims not supported: form C as
GNU's form (F2), lex-rec's sign (F3).  Note, not a failure:
`funcall_closure_in_place' is now an always-inline body of its one caller
`funcall_closure', a split that served the arm.

## 8. The unshown pieces: FAIL (F1)

a. Builds are the forms named: s473a's build.log 92f5f4c6, dirty 1, and its
   code differs from h473b's in the arm alone (norm-diff.txt), as
   scratch/r473/runtime.rs.s473a (the references made once at entry) changes
   only the arm; s473b's dirty 3, eight functions differ, exactly those
   form-c.diff's three files reach (funcall_value, funcall_value_otherwise,
   the arm, direct_native_funcall, direct_native_plist_member and the subrs
   with the dispatch in line).  `funcall': s473a 344.1, s473b 341.1 (log
   344.1, 341.2).  Form B against the head (acct/s473a-arm.txt, 29 to 29
   differing): the cell's reload before the call, the environment's spill
   and the interpreter's spill go; the depth and RECORD + 1 are spilled
   (`mov %r9,0x8(%rsp)', `mov %rcx,0x10(%rsp)') and reloaded after the call,
   `lea 0x1(%rbp)' goes; the state load before the call stays (`mov
   (%r12),%rcx'); one pad for another: as the log says.  Form C against the
   head (32 to 29, -3): `or $0x5,%rdx', `mov %rdx,%rcx', `mov %r8,%r9' and the
   `xchg' go, RECORD + 1 is spilled and reloaded for the `lea': as the log
   says.
b. No earlier form applies to the pieces left: run_verified is unchanged
   since round 470 (instruction for instruction) and no form of rounds 470
   to 472 touched it (s470c's and s470d's diffs: runtime.rs's arms,
   numeric_time.rs, types.rs, numeric.rs); round 472's forms all kept
   direct_native_funcall's `Option' join.
   - F9's `lea 0x8(%rbp),%rcx' (the arguments recomputed for the arm's call
     where the dispatch already computed and spilled them, ba5789-ba578d)
     and its two `jmp's (ba5930, ba597b: the `Option''s join, the second
     round 472's): GNU's form is Ffuncall's single path, `funcall_general
     (args[0], nargs - 1, args + 1)' with no decline (eval.c 3093), which is
     S24's form; S24 removes the `Option' and so shows or removes them.
   - R4's 3 (run_verified's first dispatch reading the frame's words from
     stack slots: the hoisted constant, the stack top's `lea; add', the
     interpreter reloaded, 7e4e25-7e4e70): GNU's exec_byte_code dispatches
     from the bc_frame just written (bytecode.c 606, 1763); that is the
     verified machine's frame, A2.3's (R3 and R5's (c)), which 5.9's A2.3
     condition does not list.
   - R5's `jmp 7ed76f' and `mov %r14,%rdx': Breturn's exit to the shared
     epilogue and the `Option''s payload register; GNU's exit (1774-1779)
     returns TOP; no form tried.
   Every piece of `funcall''s path is in a class; 8 instructions stay
   unshown with no form built.

## 9. Form C: the head lands; FAIL on the log's claim (F2)

Measured (units.txt, units2.txt): native-mapcar-nat 3,049.1 / 3,049.1 /
3,059.2 (b473a / h473b / s473b), native-maphash-nat 1,396.1 / 1,396.1 /
1,426.1, native-apply-nat 424.1 / 424.2 / 427.1.  By fn.py, s473b against
b473a, PAD min and 1000 alike: invoke_native_mapcar +10.0, native_subr_1226
(maphash's entry) +30.0, native_subr_0908 (apply's entry) +3.0, nothing
else; base against base 0.0 to 0.1.  Each of the three functions is code
form C changed (norm-diff.txt), so the rise is code, not placement.  Where
(maphash's entry, acct/b473a-mha.txt against s473b-mha.txt, 327 to 357):
the callee's word now live into the closure arm's call takes a register in
the in-line dispatch, so on the native callee's path the header is spilled
(`lea -0x5(%rcx),%rdx; mov %rdx,(%rsp)') and reloaded three times and the
record's interpreter pointer spilled and reloaded: +3 an entry.

The head should land: it meets the condition, and form C fails it by code
(+10.1, +30.0, +3.0 against the base) for 3 fewer on `funcall'; by the
owner's rule form C is not strictly better.  But form C is not GNU's form:
it gives the arm the ClosureRef and the word both (six argument registers),
where funcall_general passes funcall_lambda `fun' alone (eval.c 3044) and
funcall_lambda gives it to exec_byte_code (3252).  GNU's form, the arm given
the callee's word alone and its ClosureRef taken from it in the arm (as
XCLOSURE untags), keeps one value live in the dispatch as the head does;
it may keep the re-tag's removal without the callees' rise.  It is untried
(F2).

## 10. lex-rec: FAIL (F3)

First half met: live_small_vector_holding's code is unchanged (every
function but the arm is), and lex-rec executes the arm 0 a unit.  Second
half not met: the function that rises never falls below the base in eight
environments (the log's min under 0.25, 1000 +2.8, 37 +2.6; mine min +1.4,
1000 +2.8, 37 +2.9, 200 +1.4, 3000 +0.3).  The total's one negative, the
log's -1.1 at PAD min, comes from functions each under 0.25 and is within
about twice the base's own spread (my base against base: +0.4, -0.6, +1.0).
As round 472 recorded for this probe, its placement rests on the unchanged
code, not on the literal test.

## Findings

F1. Unshown pieces left on S22's probe with no form (5.9: "A stage whose
probe still executes an unshown piece shows it ... or removes it"): F9's
`lea' and two `jmp's (3), R4 (3), R5's `jmp' and move (2), 8 instructions;
no earlier form applies (section 8b); R4 is described as A2.3's frame but
classed (b) unshown.  Smallest correction: build and measure a GNU form for
each, or have the landing side assign F9's three to S24 (whose form removes
the `Option' they join) and class R4 with A2.3's verified-machine frame in
5.9's A2.3 condition; R5's two need a form.

F2. The log calls form C GNU's form and the re-tag "shown: GNU's form
removes it ... only at a cost to the native callees, a trade".  Form C
passes the ClosureRef and the word both, an argument funcall_lambda does
not take (eval.c 3044, 3251-3252), and the callees' rise is that extra live
value (+3 an entry in maphash's entry, +1 an element in
invoke_native_mapcar, +3 in apply's entry); GNU's form (the word alone) is
untried, and under 5.8 a form that removes instructions does not make them
"shown".  Smallest correction: build the arm given the callee's word alone
(ClosureRef derived inside), measure `funcall' and the three native-callee
probes, and record a trade only if it too raises them; until then the
re-tag is unshown.

F3. The log's "The rise is the collector's conservative stack scan, its sign
changing with the environment" is not supported: live_small_vector_holding
never falls below the base (0.0 to +2.9 over eight environments) and the
total's -1.1 is within the base's own spread, so lex-rec does not meet round
471's literal test.  Smallest correction: state it as round 472 did, with
the evidence that holds: the arm the only function changed (normalized
objdump of all 10,886) and executed 0 a unit in lex-rec.

F4. Stale comment, vm.rs 4721-4723 (`run_entered_inline'): "The call is
inline in the caller's frame, Ffuncall's for `funcall_closure_in_place'".
After the change the native arm, the Ffuncall frame that made it true,
calls `funcall_closure_recorded'; `funcall_closure_in_place''s one caller is
`funcall_closure' (`#[inline(never)]', 4515-4523), whose frame is its own,
below Rust's Ffuncall as exec_byte_code is below GNU's.  Smallest
correction: name `funcall_closure''s frame (and `run_entered''s) there.

## Outside the round

- variables.rs 3439 names `run_entered_returned', which does not exist (the
  compare is `run_entered_then''s, vm.rs 4854).
- callint moves by about 170 a unit with the environment alone (PAD min
  against 1000), in obarray lookups, unchanged code (section 5b).
- scratch/r473/t2.sh appended form C's exit codes to the head's result files
  (guard-head-verify.txt, cli-related-*.txt, lib-head*.txt end in two
  "exit 0" lines); their test-result lines are the head's own.
- Already found: native `apply' of a one-element spread list shows `apply''s
  frame with the list unspread (round 472); the older test
  `byte_code_returning_to_c_with_a_binding_left_is_undone_where_gnu_is_undefined'
  asserts Emaxx's own values and runs GNU's binary, which crashes, on that
  program.

## Re-check

Head 36d4a11e: cb2320c0 (the fix pass, comments only) and 36d4a11e (form H,
the landing side's).  Release bin/h473d (build.log: 36d4a11e, dirty 0,
RELBUILD-DONE).  Read-only as before; one valgrind at a time.  New scratch:
scratch/r473rev/m4.sh, m5.sh (units4.txt, units5.txt), fn5.txt, fn6.txt,
beh/hleft.el, acct/s473c-*, s473f-rv.txt, hleft-rv.txt, rn-h473d.txt.

Verdicts: R1 (F1) PASS, R2 (F2) PASS, R3 (F3, F4) PASS, R4 (36d4a11e) PASS,
R5 (cost) PASS, with the landing side's trade on lex-rec as recorded.

### R1. F1: PASS

The forms named are the ones built (each build.log: cb2320c0 with dirty 1,
s473c 92f5f4c6 with dirty 3).  I measured them again (units4.txt) and they
agree with the log within 0.2:

| form | native-funcall | other figures |
|---|---|---|
| D s473c | 345.1 | mapcar-nat 3,059.1, maphash-nat 1,426.1, apply-nat 426.1 |
| E s473d | 345.1 | mapcar-nat 3,054.3 |
| F s473e | 342.1 | funcall-subr 196.1 (base 191.1), apply-nat 432.2 |
| G s473g | 346.1 | |
| G' s473h | 345.1 | |
| H s473f | 342.1 | mapcar 4,656.9, mapcar-bc 33,496.6 |

Head h473b and base: 344.1 and 352.1.

Are they GNU's?
- F gives GNU's `args + 1' at each arm's call, as at funcall_general's one
  call (eval.c 3093).
- G and G' carry the first op's constants, top and pc from the entry, as
  setup_frame's locals reach exec_byte_code's first dispatch.
- H is exec_byte_code's `exit:' itself (bytecode.c 1774-1779).
- E puts the arm's entry tests before its call in the in-line dispatch,
  where Ffuncall makes its tests before funcall_general, and the arm
  answers the word with no `Option'.  It keeps S11's decline, which GNU
  lacks (S24's to end), so it is the nearest GNU form short of S24.  It
  leaves the epilogue `jmp', so that `jmp' is shown by E.  The log's
  further appeal to round 472's 2a52ca2d is an analogy only: that form put
  the native arm apart in the subrs, not funcall_general out of line in
  direct_native_funcall.

Each piece is shown under 5.9's words, "a form that is GNU's built and
measured":
- D, E, G and G' are dearer on `funcall'.
- F takes 2 off `funcall' but costs +3.0, +5.0 and +8.1 on covered probes.
  That is a trade that fails the condition, and the log names it with its
  figures.
- H is landed.

No unshown piece is left.  The log's piece table and its excess (+27.0)
are cb2320c0's, before H.  On 36d4a11e, run_verified goes from 108 to 106
on `funcall' (acct/s473f-rv.txt; h473d's .text is s473f's):
- the early pop (2), the payload move and the `xchg' go;
- `mov %rbx,%rcx' (form H's own code) and the TOP read come;
- so R5 goes from +13 to +12 and R6 from +1 to 0.
- `funcall''s excess is (342.2 - 51.1) - (316.0 - 50.0) = +25.1, 6.6 over
  18.5.

The entry should restate the table from h473d's listing (5.9).

### R2. F2: PASS

Form D (scratch/r473f/form-d.diff) gives the arm CALLEE alone and derives
the ClosureRef inside (the word less TAG_VECTORLIKE, as XCLOSURE does).
That is funcall_lambda's `fun' (eval.c 3044, 3252).

Attribution:
- D's rise is in the same three functions and the same sizes as form C's:
  +10.0, +30.0, +2.0.
- So the cause is the word's live range through the in-line dispatch, not
  C's second argument.
- On `funcall' D is +1.0 over the head: the dispatch goes 58 to 57 and the
  arm 121 to 123.  My insdiff (58 to 60 differing) shows the untag and the
  word's spill and reload in the arm.

Withdrawing form C's "trade" is right: C is not GNU's form, and GNU's form
D gains nothing to trade.  The re-tag is shown.

### R3. F3 and F4: PASS

- F3: Step 3's lex-rec paragraph is restated as asked.
- F4: cb2320c0's two comments match the code:
  - run_entered_inline is reached from funcall_closure_in_place, in line in
    funcall_closure (`#[inline(never)]'), and from run_entered, below
    execute_closure, which is in line in Fbyte_code
    (predicates.rs 176-188).
  - leave_returned_funcall's callers are leave_innermost_funcall
    (variables.rs 3434) and RecordedCall::returned (vm.rs 4810).

### R4. 36d4a11e: PASS

The commit is form-h.diff plus the reworded SAFETY comment (the diff
compared).

Soundness:
- `leave_entered_frame' (vm.rs 186-197) reads the header through
  `words.as_ptr()' and writes only the stack's `frame', `top' and `base'
  fields, never a word, so `*slot!(0)' still reads TOP.
- Nothing allocates or collects between the leave and the read.
- The value's exposure is the old code's (then it sat in a register across
  the leave).

Behaviour, on h473d against GNU:
- The guard's program: 50 lines, identical to GNU (md5 31a3598a), plain and
  under EMAXX_GC_VERIFY=1.
- My program: 92 lines, identical to GNU (md5 2a7c89f0), plain and under
  EMAXX_GC_VERIFY=1.

Rows run on Emaxx only (b473a, h473b and h473d plain; h473d also under
EMAXX_GC_VERIFY=1):
- The binding-left rows (left.el, left2.el): identical on all three.
- A new row, beh/hleft.el: an entry frame that returns with a
  condition-case handler still pushed, then a signal caught outside.  It
  takes the full-return path, where the pop moved; callgrind on h473d shows
  that branch (7ed825) run 6,007 times.  Identical on all three.

Comments: the `exit:' and SAFETY comments state the code and bytecode.c
1774-1779 rightly.  Only run_verified and the arm differ in code from the
base (rn-h473d.txt).

### R5. Cost on the final release: PASS

h473d's .text is byte-identical to s473f's: the same address and size, and
md5 2a80ff6c for both sections.

I measured it anyway (units5.txt, with GNU from units.txt):

| probe | GNU | base | h473d |
|---|---|---|---|
| native-funcall | 316.0 | 352.1 | 342.2 |
| native-base | 50.0 | 51.2 | 51.1 |
| native-apply | | 563.2 | 553.1 |
| native-mapcar | | 4,756.9 | 4,656.9 |
| native-maphash | | 3,176.1 | 3,076.2 |
| native-mapcar-nat | | 3,049.1 | 3,049.1 |
| native-maphash-nat | | 1,396.1 | 1,396.2 |
| native-apply-nat | | 424.1 | 424.2 |
| mapcar-bc | | 33,688.0 | 33,496.4 |
| startup, mean of four | | 111,449,601 | 111,445,838 |

callint in my directory is +166.6.  By fn.py (fn6.txt) it is +163.9 at
PAD min and -30.4 at PAD 1000:
- The PAD-min rise is in obarray lookups, the same functions and sizes as
  h473b's: unchanged code.
- run_verified, the only changed function callint runs, is -4.0.
- So it is placement, and its sign changes.

lex-rec by fn.py (fn5.txt), all in live_small_vector_holding (unchanged
code):
- Against the base: +4.3 (PAD min), +6.2 (PAD 1000).
- Against h473b: +3.9, +3.5.
- run_verified runs 0 a unit in lex-rec.

These agree with the log's +4.5 to +4.9 over the head.  This is the cost
the landing side took for form H's -2 a return.  It is a trade, theirs to
decide, and not placement: the rise has one sign in every environment.

Outside the round: mapcar-bc on h473b in my directory was +10.4 over the
base; the fix pass's fn.py reads it as placement, and H supersedes it.
