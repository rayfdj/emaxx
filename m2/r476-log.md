# Round 476 log: D4 stage S24, one Ffuncall path for native code

Worktree /home/user/emaxx-r476, branch wip/r476 from 3b62b255.  Base
release bin/b476a (eac8d1c7's).  GNU 636f166c (/home/user/emacs).
Scratch: scratch/r476/.

## Step 0: reading

Read: the briefs (r476.txt, common476.txt), AGENTS.md, HANDOVER's
entries of rounds 461, 470, 474 and 475, the plan's 5.7, 5.8 (funcall,
funcall-subr), 5.9, S24 and "S24's design (round 475)", the review
m2/r475-review.md (Q2, the re-check, R1, R2).  Code read at 3b62b255:
`rt' 4436-5535 (direct_native_funcall, plain_native_funcall, the three
arms, invoke_native_funcall, invoke_native_apply, native_funcall_in_subr),
core.rs begin_funcall, plain_bcall_entry, refresh_call_depth_gate,
funcall_unnamed, debug_on_call_entry, call_function_value_inner;
variables.rs enter_plain_native_funcall, leave_plain_funcall,
push_native_backtrace_frame, capture_current_backtrace_context; GNU
eval.c 3030-3101, 3230-3270.

## Step 1: the guard (f65d068d)

Programs drafted under scratch/r476/ (g1.el, g2.el, g3.el, g3e.el) and
run on GNU (`ulimit -v 3000000', `timeout') and on bin/b476a directly
before they went into cli_parity:

- `native_funcall_takes_each_case_after_its_one_record_as_ffuncall'
  (g1, 87 rows): C8 (seven and eight arguments, fixed and with
  optionals, counts 0 to 9), C6 (a vector, a record, a bool vector, a
  symbol with position under `symbols-with-pos-enabled' nil and t),
  C2 (void symbols, t, nil, an alias to a void symbol and its alias),
  C5 (numbers, strings, a car that is no symbol, another car, `(lambda
  . 1)', symbols whose function is a number, a vector or such a list,
  an alias to a number: R1's rows), C20 (interpreted closures that
  signal, throw, take a wrong count, mark their frame), C7 (a dynamic
  native function at each count).
- `native_funcall_takes_a_quit_the_depth_a_collection_and_the_debugger_as_ffuncall'
  (g2, 41 lines): C11 (a quit set under `inhibit-quit', with
  `debug-on-quit' t, where GNU's debugger lets the code go on,
  eval.c 1953-1956, and nil; throw-on-input's tag as the quit flag),
  C14 (the debugger at the call returning, throwing, signalling), C18
  (a 200,000-element list made, gc-cons-percentage 0 so the collection
  falls at the call: post-gc-hook's frames, the callee's record first,
  on all six rows), C12 (recursion through native funcall, apply and
  mapcar to max-lisp-eval-depth 400, twice: the handler's frames, the
  depth against the limit, the counts compared).
- `native_funcall_of_backtrace_eval_evaluates_in_each_frame_as_ffuncall'
  (g3, 229 lines, twice): C19 over interpreted lexical, interpreted
  dynamic and byte-compiled callers, frames 0-4, bases; then C17 with
  Edebug loaded and `edebug-entered' t.

Spread lists of one element are left out of `apply' (round 472's
reason: GNU's Fapply stores the car in the vector `apply''s frame
shows, 2719-2723); the first draft had them and differed only there.

C17: the brief asks for a row of Emaxx alone.  GNU's answers with
`edebug-entered' t are the same as without (g3e against g3 on GNU: no
difference; backtrace--locals, g4.el, the same), and the base's equal
GNU's both ways, so the Edebug rows are written against GNU.  None of
these answers can tell the capture from the fallback
(`backtrace_frame_context'), so the rows pin the answers through the
capture's path, not that the capture is made; no Lisp-visible answer
was found that would, and an expected value that is not GNU's is
forbidden.  C13, C15, C16 have no row (as the design), C10 no call.

Results on the base code (gate profile): the second and third pass
plain and under EMAXX_GC_VERIFY=1 (guard-base-plain.txt,
guard-base-verify.txt).  The first fails in three rows, plain and under
verify (guard-base-plain2.txt, guard-base-verify2.txt): `(fset 'zz-to-t
t)', then funcall, apply and mapcar of `zz-to-t' answer
`(invalid-function zz-to-t)' where GNU answers `(void-function
zz-to-t)': funcall_general's SYMBOLP takes t (3035-3037), reads its
void cell, and 3047-3048 signal with original_fun.  The base's full
path gives funcall_body the original, and the evaluator's
`lookup_function_symbol' returns t as the function (its chain follows
`Kind::Symbol' only).  Form A's cold general walks from FUN = t as a
symbol, as the design says ("a non-nil symbol walked from there"), so
the rows show a fault the stage fixes for native code; committed as a
Test commit before it.  Outside the round: the same `lookup_function_symbol'
returns t for a chain `a' -> `b' -> t (GNU: void-function a), from every
caller; no row of it is in the guard.

## Step 2: form A (uncommitted until measured; scratch/r476/formA.diff)

As the design (S24's design, round 475), in `rt':

- `plain_native_funcall' answers the word: the gate and the collection
  test read once; when they hold, `enter_plain_native_funcall' in line
  (3078, 3086); else `enter_native_funcall' (cold, never in line), made
  of `invoke_native_funcall''s entry: begin_funcall, the record
  (`push_native_backtrace_frame'), the capture, the trampoline,
  `debug_on_call_entry' (its error settled by signal_or_quit with the
  frame recorded, then the pop, `end_funcall', the error remembered),
  answering `Option<usize>', None meaning 0 for the caller; the
  `Option' is tested only on that cold route.  Then the dispatch's one
  read of the cell and the header tests, the arms given the index.
- The arms test nothing on the way in and record nothing: the native
  arm's arity failure (C7-C10), the subr arm's `backtrace-eval' (until
  commit 3) and the byte-code arm's interpreted closure (C20) go to
  `native_funcall_general' (cold, never in line), as does every word
  the dispatch does not take (C1-C6).
- `native_funcall_general' (made of `invoke_native_funcall''s dispatch
  and exit) is given FUN (what the dispatch read) and the index, reads
  ORIGINAL_FUN from the record (`backtrace_frame_function', a new
  accessor of the record's function in variables.rs: the design's "read
  from the record at the index"), and reads no cell again.  FUN t, a
  symbol, or a symbol with position while the flag is set
  (`callable_symbol_name', the evaluator's own XSYMBOL) is walked by
  `lookup_function_symbol', its VoidFunction turned into void-function
  with ORIGINAL_FUN (R1); then `funcall_target_of' and
  `DirectFuncallTarget::invoke' (subr, byte code, native C8/C9); nil
  void-function; an interpreted closure, a native function without a
  direct target (dynamic), a module function, a list whose car is
  `lambda' `funcall_body' of the function found; a list whose car is
  `autoload' `funcall_body' of ORIGINAL_FUN (GNU's retry); anything
  else invalid-function with ORIGINAL_FUN.  The exit is
  `invoke_native_funcall''s unchanged.
- Callers: `direct_native_funcall' calls `plain_native_funcall' alone
  (its count test stays); `invoke_native_apply' takes its word and
  answers Some (its own None, an improper list and a dynamic native
  function's padding, stays: the design's "outside S24");
  `native_funcall_in_subr' loses its FUNCALL index (mapcar1, Fmaphash,
  Fplist_member).  `invoke_native_funcall', `funcall_function_cell'
  and `NativeArgs::split_first' went with their last caller;
  `direct_funcall_target' is left to the unit test that uses it
  (`native_funcall_dispatches_bytecode_like_eval_c') as `#[cfg(test)]',
  its assertion unchanged.
- The in-line arms are given INTERPRETER (the pointer the record was
  made from), so that they keep the base's register for it across the
  callee; the byte-code arm reads ACTIVE's, as it did.
- Comments corrected: `direct_native_funcall''s (the debugger's
  next-call stop no longer goes to funcall's subr), Fapply's entry
  (its None now an improper list or a dynamic function's padding),
  `leave_plain_native_funcall''s and `leave_marked_native_funcall''s
  (do_debug_on_call now marks the records of the one path).

Where the design is not followed literally:
- The cons case tests the car with `is_key' (BASE_EQ): GNU 30's EQ
  also takes a symbol with position for its bare symbol while
  `symbols-with-pos-enabled' is set, so a list whose car is `lambda'
  with a position, called while the flag is set, is funcall_lambda's
  in GNU and invalid-function here.  No code makes that call (the
  compiler binds the flag only around macroexpansion and its own
  passes); noted, not built.
- Nothing else departs from it.

## Step 3: form A built and checked (bin/h476a; form R bin/s476r)

h476a: relbuild.sh of the worktree at f65d068d with formA.diff
uncommitted (build.log).  s476r: form R (scratch/r476/formR.diff
against f65d068d, formR-on-A.diff against form A; mk_formr.py makes
it), built only to measure.  bin/b476a is the base (its directory's
name as long as the tags').

Checks of form A (gate profile, one test thread): every cli_parity
test whose name holds "native" (39, the three guards among them, round
461's, 459's, 472's, 473's), plain and under EMAXX_GC_VERIFY=1: 39
passed each time (cli-a-plain.txt, cli-a-verify.txt); the guard's three
zz-to-t rows now answer GNU's void-function.

First look (keep.py, 100,000/300,000, a unit; np/np-b476a.txt,
np-h476a.txt): native-funcall 342.1 -> 349.2 (+7.1), funcall-subr
191.1 -> 191.1, funcall-native 188.1 -> 180.1 (-8.0), apply 553.1 ->
556.2 (+3.1).  By function (cgi.py on the kept files), funcall:
direct_native_funcall 58 -> 92, the byte-code arm 121 -> 94, run_verified
106 and the rest unchanged.  Form A's funcall is past the design's
range (-2 to +4) and the condition (2).

## Step 4: form R measured; form A's funcall path accounted

Every native probe on the base (np/np-bas76.txt) and form R
(np-frR76.txt), one session, labels of one length; GNU (np-gnu76.txt):
funcall 316.0, base 50.0, funcall-subr 209.0, funcall-native 207.0,
apply 545.0, mapcar 5,777.7, maphash 3,188.0.

Form R against the base: funcall 342.2 -> 349.1 (+6.9), funcall-subr
191.2 -> 192.1 (+0.9), funcall-native 188.1 -> 181.2 (-6.9), apply
553.2 -> 556.1 (+2.9), mapcar 4,657.1 -> 4,742.0 (+84.9, 8.5 an
element), maphash 3,076.1 -> 3,126.1 (+50.0), the rest within 0.1.
Form R fails the condition too, on funcall, apply, mapcar and maphash.

Form A's funcall path against the base's, by the executed listings
(acct/b476a-dnf.txt, b476a-arm.txt, h476a-dnf.txt, h476a-arm.txt):
base 58 + 121 = 179, form A 92 + 94 = 186.
- gone, as the design said: the `Option' (`test $0x1; je'), the `jmp'
  after it and the `mov; jmp' join (5 against form A's `mov; jmp', -3);
  the function passed (its register now carries the index, 0).
- the hoisted entry tests: the shell's pointer and ACTIVE spilled at
  the shared site (`mov %rax,0x10(%rsp)', `mov %rdi,0x18(%rsp)') and a
  jump-erratum `nop', against the base arm's `mov %rdi,%rbx': +2.
  These are the spills the design named as a risk outside the ranges
  (the native and subr arms' exits need the shell and ACTIVE after
  their callee); LLVM places them at the shared record.
- the record: its index spilled for the arm's call (`mov %rsi,0x8(%rsp)'
  and the reload in place of the function's move), +1.
- the dispatch: SUBRP tested before CLOSUREP (GNU's order, 3039-3044;
  LLVM laid the base's closure test first), `movabs; cmp; jne' +3,
  against the base's executed pad, its `mov %r15,%r13' and its spill
  of the words' address, -4: -1.
- the arm: four argument moves at its entry (+4; the base's arm had
  `mov %rdi,%rbx' and one spill, and spilled the environment, -3),
  the index spilled, then index + 1 made from the slot and spilled for
  `run_entered_then''s compare, reloaded after the call, the frame's
  offset made again (`mov; mov; shl'), where the base's arm had its own
  record in `%rbp' and `%r15' (`lea 0x1(%rbp)' alone): +7 against the
  design's +4 ("1 to pass, 1 to hold, 2 to recompute").
- the rest the same instruction for instruction.  Sum -3 + 2 + 1 - 1
  + 1 + 7 = +7.
Form R, which keeps each arm's record and passes no index, measures the
same +6.9: what costs is the entry's tests and their spills hoisted
before the dispatch, not the record's place.

Decision (the brief, the design's "The stage"): form A fails the
condition (funcall +7.1, apply +3.1, above 2) and does not cost less
than form R on every probe (funcall-native 180.1 against 181.2, funcall
349.2 against 349.1); nothing of either form is committed.  Both forms'
figures are reported for the landing side; form A's diff is
scratch/r476/formA-final.diff, form R's formR.diff.

## Status at hand-back (context limit; the exact state)

Done:
1. The guard, f65d068d, pushed.  Its first test fails at f65d068d in
   three rows (`zz-to-t', a base fault: invalid-function where GNU
   signals void-function) that form A fixes; with form A not landed,
   that test fails at the branch's head.  The landing side must choose:
   land a fix of the fault (form A's cold general, or the evaluator's
   `lookup_function_symbol' following t as SYMBOLP takes it, which is
   the fault's source for every caller), or take the three rows out.
2. Form A built (bin/h476a) and checked (39 native cli_parity tests,
   plain and under EMAXX_GC_VERIFY=1, all pass); form R built
   (bin/s476r).  Both fail the condition on funcall (+7.1, +6.9) and
   apply (+3.1, +2.9); form R also mapcar +84.9 and maphash +50.0.
   Nothing of either is committed (diffs in scratch/r476/).
3. Clippy `--all-targets --all-features -D warnings' clean on the
   worktree as it stands (the guard committed, the exclusion's removal
   below uncommitted); rustfmt clean.

In flight when handed back (my processes; results land by themselves):
- q1.sh (pid 30494): form A's 43 native probes, np/np-frA76.txt (form
  R's in np-frR76.txt, the base's in np-bas76.txt).
- q2.sh (pid 31842), after q1: probes.sh of the base, form A, form R
  (m2/probes/r476-b.txt, r476-a.txt, r476-r.txt), then, once h476x is
  built, every native probe of h476x (np-exc76.txt) and its probes.sh
  (r476-x.txt).
- relbuild.sh h476x (pid 31766): f65d068d with the exclusion's removal.
- cargo test cli_parity "native" on the exclusion's removal, plain then
  verify (cli-x-plain.txt, cli-x-verify.txt): expected to fail only
  the three zz-to-t rows of the guard.

Left, in order:
1. The exclusion's removal (scratch/r476/exclusion.diff, uncommitted in
   the worktree: the subr arm's `backtrace-eval' test and its comment,
   plain_bcall_entry's comment): check cli-x, measure funcall-subr on
   h476x against bas76 (the design: -2), commit and push as its own
   commit if it meets the condition.  It is on the base's code, form A
   not having landed.
2. abi.rs on the gate profile (`cargo test --profile gate -j2 --lib
   native_comp::abi'): not run.
3. The probe tables of form A (frA76) and probes.sh (r476-*), with the
   three natively compiled callees; startup four runs; fn.py of any
   rise.
4. `funcall''s leftover over GNU's at the head (342.2 against 316.0, the
   loops 51.1 and 50.0: +25.1, 5.7's bound 18.5) instruction by
   instruction with 5.8's classes: not written; the unshown pieces of
   5.9: not built.
5. Text: base .text 10,090,696, form A 10,089,992 (-704).

## Step 5 (the round continued): the landing side's decisions

Brief r476b.txt: the three zz-to-t rows stay and the fault is fixed at
its source, the evaluator's `lookup_function_symbol', for every caller;
the exclusion's removal lands if it meets the condition; S24's 4 are not
removed and S24's result is written into the plan; then abi.rs, the
head's measure, `funcall' against GNU, the forms' tables, text.

State found: q1 done (frA76 complete), q2 running (r476-b done, then
r476-a, r476-r, exc76, r476-x: all now done), h476x built, cli-x plain
and verify done: 38 passed, 1 failed each, the failing test the guard's
first and its only differing rows the three zz-to-t rows (rows 42-44 of
87, invalid-function against GNU's void-function), so the exclusion's
removal changes no answer of the 39.

### The t fix: callers checked against GNU

GNU: indirect_function (data.c 2517-2522) loops `while (SYMBOLP (object)
&& !NILP (object))'; t is SYMBOLP.  eval_sub (eval.c 2531-2535),
funcall_general (3035-3037, reached by Ffuncall and Bcall, bytecode.c
814), Fapply (2729-2735, NILP leaves the error to Ffuncall), Ffunc_arity
(3376-3380) read the cell and call indirect_function when it is SYMBOLP;
void-function with ORIGINAL_FUN at 2649, 3047-3048, 3396-3397.  FUNCTIONP
(3000-3004) and Fdocumentation (doc.c 356-358) use Findirect_function.
Ffset's cycle check (data.c 905-908) follows t too; Emaxx's
`validate_function_binding_symbol' does (lisp_symbol_identity takes t).

Emaxx: `lookup_function_symbol' (bindings.rs) returned the cell as the
function unless `symbol_cell()' named a symbol cell (t and nil excluded),
and its chain walk stepped on `Kind::Symbol' only, so a cell holding t
answered t.  Its callers: resolve_symbol_call (eval of a form),
resolve_callable (Rust's Ffuncall, func-arity), function_value_p
(functionp), direct_funcall_target and apply_padded_count (native
code), keymap.rs's indirect_function, commandp's and command-modes'
lookups, and others (grep: about 40 sites).  Not callers: the Lisp
`indirect-function' (buffer_meta.rs, its own loop through
lisp_symbol_identity, already GNU's), `fboundp' and `symbol-function'
(the cell itself).

Program t/g5.el, then g6.el (frames), then g7.el (the test's text): a
symbol zz-to-t whose cell is t, aliases zz-a2t -> zz-to-t and zz-a3t ->
zz-a2t, every caller, then the same after `(fset t 'car)'.  GNU
against the base (b476a), 28 rows: 18 differ.
- eval of a form (lexical and dynamic), Rust's funcall, apply, mapcar,
  byte code (a call by name, funcall, apply, mapcar), native code (by
  name, funcall, apply, mapcar): GNU (void-function SYMBOL-CALLED), base
  (invalid-function SYMBOL-CALLED); after (fset t 'car) GNU calls car
  (1), the base still invalid-function (`(funcall t ...)' and `(t ...)'
  as a form already followed t's own cell: equal).
- handler-bind frames at the signal: equal but for the error symbol.
- func-arity and documentation: GNU (void-function zz-a2t), base
  (void-function t); after (fset t 'car) equal.
- functionp after (fset t 'car): GNU t, base nil.
- indirect-function, fboundp, symbol-function, commandp,
  interactive-form, macroexpand: equal both ways.
The base under EMAXX_GC_VERIFY=1 prints the same as plain.  No existing
test expects invalid-function there (grep of `(fset 'x t)'-like stores:
only the guard's row and t's own cell, ownership_tests and cli_parity's
t-cell tests, which this does not touch).

fdf3f901 Test: the cli_parity test
`a_function_cell_holding_t_is_followed_as_indirect_function_follows_it'
(14 rows twice; fails at f65d068d in the 18 rows above, as the base).

701843ce the fix: `lookup_function_symbol''s in-line test is now
`!binding.is_symbol()' (SYMBOLP, t included; nil and the unbound marker
are never stored, and reach the walk's unchanged answer if they were),
and the walk steps by `indirect_function_step' (a new private fn beside
the impl: the bare symbol of a non-nil SYMBOLP, lispsym's t for t), in
its first step, its loop and its tortoise.  The first walk step answers
VoidFunction with the symbol called, so every caller signals
(void-function SYMBOL-CALLED) as GNU's ORIGINAL_FUN.  The test's comment
and the fix's comments were checked against the code and GNU's lines.

On the tree with the fix (and the exclusion's removal, h476t's tree),
gate profile, one thread: the new test and the guard's three, plain
4/4 and EMAXX_GC_VERIFY=1 4/4 (t/cli-t-plain.txt, cli-t-verify.txt).

### The exclusion's removal: measured, not landed

h476x (f65d068d + exclusion.diff) against the base, native probes
(np-exc76 against np-bas76, one session): funcall-subr 191.2 -> 190.2
(-1.0, the design -2), funcall-native 188.1 -> 186.1 (-2.0), funcall
342.2 -> 343.1 (+0.9), apply 553.2 -> 554.1 (+0.9), mapcar 4,657.1 ->
4,677.2 (+20.1), maphash 3,076.1 -> 3,086.1 (+10.0), every other within
0.1.  probes.sh (r476-x against r476-b): native-mapcar-nat +20.1,
native-maphash-nat +19.9, native-apply-nat +2.0, native-funcall and
native-apply +1.0, native-mapcar -8.0, callint -114.4, the rest within
1.4, startup -1,052.

By function (cgi.py on the kept callgrind files, a call): mapcar1 89.6
-> 91.6, Fmaphash 69.2 -> 70.2, Fapply's entry 177 -> 178,
direct_native_funcall on `funcall' 58 -> 59, on `funcall-subr' 121 ->
120, on `funcall-native' 129 -> 127; the byte-code arm and run_verified
unchanged.  Instruction by instruction (t/acct/x-*.txt, insdiff.py):
the rises are executed padding only: mapcar1 two pads a call (`nopl
0x0(%rax,%rax,1)' and `nopl (%rax)' after `cs'-prefixed instructions,
the jump-erratum alignment), Fmaphash one `nopl', Fapply's entry one
`nop', direct_native_funcall's byte-code path one `nopl'; the subr path
loses `backtrace-eval''s compare and jump and runs its record's code in
other registers (-1 net), the native path -2.  Removing the test moves
the in-line arm's code in each in-line Ffuncall, and with it which
instructions the jump-erratum options pad.

It does not meet the condition (mapcar +20.1, maphash +10.0,
native-mapcar-nat +20.1, native-maphash-nat +19.9, a function rising in
each: not layout by fn.py's definition), so it is not committed: a trade
of funcall-subr -1.0 and funcall-native -2.0 against those, the landing
side's to decide.  Its diff stays scratch/r476/exclusion.diff (and the
worktree's stash "r476-exclusion-not-landed").  The head is the guard,
the Test commit and the fix.

### S24's result in the plan (7643124f)

"S24's result (round 476)" appended after S24's design: the forms, the
table (base, A, R, GNU), why each costs what it costs (by function: the
arm 121 -> 94 / 109, the caller 58 -> 92 / 77, Fapply's entry 177 ->
207 / 192, mapcar1 89.6 -> 125.9 / 110.1, Fmaphash 69.2 -> 102.2 /
86.2; the hoisted tests' spills; form A's index), `funcall''s path in
form A instruction by instruction (step 4), the result: the 4 stay,
shown, 5.8's name 7.  Marked: F9's class, S24's entry (Result), the
(a)-stages list, name 7's list, the row after S20 (about 340, shown
40) and the A2.3 paragraph's arithmetic under it (348).  d74265ce
corrects that commit's excesses, which had left the loops in: as 5.7
measures, the loops subtracted, about 340 is +23 (over the bound by
4.5) and 348 about +31.  No other decision recorded; the exclusion's
trade is not in the plan.

Form A's full set (np-frA76) against the base and form R:

| Probe | Base | A | R |
|---|---|---|---|
| native-funcall | 342.2 | 349.1 | 349.1 |
| native-funcall-subr | 191.2 | 191.2 | 192.1 |
| native-funcall-native | 188.1 | 180.1 | 181.2 |
| native-apply | 553.2 | 556.1 | 556.1 |
| native-mapcar | 4,657.1 | 4,749.7 | 4,742.0 |
| native-maphash | 3,076.1 | 3,136.1 | 3,126.1 |
| every other native probe | | within 0.1 | within 0.1 |

probes.sh (r476-b, r476-a, r476-r): native-funcall 380.1, 387.2,
387.1; native-apply 380.2, 387.2, 387.1; native-mapcar 2,950.2,
2,920.8, 2,923.4; native-mapcar-nat 3,048.6, 2,990.9, 2,993.9;
native-maphash-nat 1,396.2, 1,326.1, 1,336.2; native-apply-nat 424.1,
415.2, 416.1; mapcar-bc 33,494.0, +0.6, -6.6; lex-rec 43,497.0, +8.2,
+5.2; dyn-rec +1.0, -0.1; callint 1,159,833.9, -1,034.5, -912.4;
callint-p -14.0, -9.9; replace-match 30,110.5, +11.2, +3.9; killall
-0.6, -1.7; the rest within 0.6; startup 111,460,609, -23,279, -17,906.

### The head measured (bin/h476f: 701843ce, the guard, the Test commit, the fix)

h476f is relbuild.sh of the worktree at 701843ce with nothing
uncommitted (the exclusion stashed); the plan commits after it change no
code.  Labels of one length (hdf76, bas77, gnu77; r476-f), work
directories of one length, base copy bin/b476a.  Text: .text
10,090,696 (base) -> 10,090,280 (head, -416); h476x 10,090,632 (-64),
h476t (fix and exclusion) 10,090,216 (-480), form A 10,089,992 (-704),
form R 10,091,496 (+800).

Every native probe, head against the base (np-hdf76 against np-bas76):
all 43 within 0.3 (funcall 342.2 = 342.2, funcall-subr 191.2 = 191.2,
funcall-native 188.1 -> 188.2, apply 553.2 -> 553.1, mapcar 4,657.1 ->
4,656.8, maphash 3,076.1 -> 3,076.2).  The base again at the end of the
session (bas77): funcall 342.1, base 51.1, funcall-subr 191.1,
funcall-native 188.1, apply 553.1, mapcar 4,657.2, maphash 3,076.2.
GNU in the same session (gnu77): funcall 316.0, base 50.0,
funcall-subr 209.0, funcall-native 207.0, apply 545.0, mapcar 5,777.7,
maphash 3,188.0.

`funcall': (342.2 - 51.1) - (316.0 - 50.0) = +25.1 over GNU, 6.6 over
5.7's 18.5 (the base the same).  Its path at the head is the base's
instruction for instruction: t/normdis.py (objdump of each function,
addresses, jump targets, jump tables, large displacements and
immediates normalized) gives no differing line between b476a and h476f
for direct_native_funcall (1,701 bytes each), invoke_plain_bytecode_funcall
(1,648), run_verified (36,973) and the probe loop's subr entries
(native_subr_1285, 1314).  So `funcall''s leftover over GNU's is the
base's as rounds 473 and 474 listed it (5.8's F and R pieces after S22),
with S24's 4 (F9's `Option' 3 and function 1) now under name 7 by the
plan's S24 result; nothing moved.

probes.sh (r476-f against r476-b): native-funcall 380.1 -> 380.2,
native-apply 380.2 -> 380.1, native-mapcar 2,950.2 -> 2,950.0, the three
natively compiled callees native-mapcar-nat 3,048.6 -> 3,048.3,
native-maphash-nat 1,396.2 -> 1,396.1, native-apply-nat 424.1 -> 424.2;
mapcar-bc 33,494.0 -> 33,497.7 (+3.7), interp-ignore -0.1, lex-rec
43,497.0 -> 43,468.3 (-28.7), dyn-rec 28,624.5 -> 28,595.9 (-28.6),
apply-11 -0.1, callint 1,159,833.9 -> 1,159,876.8 (+42.9, the bound
50), callint-p -14.8, string-match 0, killall -0.7, replace-match -0.2,
upcase-unibyte 0; startup 111,460,609 -> 111,460,889 (+280).

mapcar-bc, by fn.py (t/fn-mcbc-min.txt, fn-mcbc-1000.txt): -10.5 at
PAD min, +6.5 at PAD 1000; every function that differs is startup's
(hashbrown's insert under RandomState, pdumper_load, num_bigint's
division and remainder), one-off costs spread over 400 iterations; no
function of the loop differs.  Layout and run noise, not code.

Startup, four runs each, alternating, the minimal environment
(t/startup.txt, cwd t/st/b476a and t/st/h476f): base 111,462,549,
111,463,180, 111,462,720, 111,461,629 (mean 111,462,520), head
111,466,993, 111,467,284, 111,466,760, 111,471,809 (mean 111,468,212,
+5,692).  Above the base, so by function (t/st2.sh, t/stfn.py: two
runs each at PAD min and 1000, base and head alternately; totals head
minus base +4,867, +5,611 at PAD min, +1,119, -1,403 at PAD 1000; the
base against itself -534):
- glibc's memcmp +6,616 and +6,671 at PAD min, -389 and -303 at PAD
  1000: its page-cross path, taken by the buffers' page offsets, which
  move with the environment (round 474's callint-p);
- the same in all four pairs: standard_hash_entry -4,176,
  hash_table_lookup -1,140, coding_id_symbol +3,104,
  load_coding_system +1,600, coding_spec_of_key +496, whose code is the
  base's instruction for instruction (normdis.py: 0 differing lines),
  their counts moved by the data they hash and probe; and
  lookup_function_symbol_chain -628, the fix's own code, the one
  function of startup whose code changed (cheaper).  Net -744.
The rise is memcmp's and the hashed data's, in unchanged code: layout
by the evidence of round 474, not round 471's literal test (at PAD min
its sign holds).  The landing side places it; nothing was changed for
it.

### Checks of the head (gate profile, one test thread a process)

- cli_parity "native" and the new test: 40 passed plain, 40 passed under
  EMAXX_GC_VERIFY=1 (t/cli-f-plain.txt, cli-f-verify.txt).
- abi.rs, `cargo test --profile gate -j2 --lib native_comp::abi': 8
  passed (t/abi.txt).
- lib tests matching indirect, fset, alias, functionp, func_arity,
  void_function, invalid_function, ownership_tests, lookup_function: 111
  passed (t/lib-f.txt).
- clippy `--all-targets --all-features -- -D warnings' clean; rustfmt
  clean before each commit; `git diff --check' clean.

### Outside the round (not done)

- keymap.rs's `indirect_function' answers nil for t itself ("nil and t
  have no function"), where indirect_function reads t's cell: differs
  once `fset' fills it.  No row.
- `macro_position_function_symbol' (Fmacroexpand's walk) stops at a
  cell holding t, where Fmacroexpand's loop (eval.c) reads t's cell: a
  macro in t's cell expands in GNU only.  No row.
- `command-modes''s walk steps on `Kind::Symbol' only, so stops at t.
- (Step 2's) form A's cons case: a positioned `lambda' car under
  `symbols-with-pos-enabled'.

## Status at hand-back (round 476 continued; the exact state)

Branch wip/r476, pushed, head d74265ce, worktree clean:
- f65d068d Test: the guard (its first test now passes).
- fdf3f901 Test: a function cell holding t (18 rows failing at
  f65d068d, as the base b476a prints).
- 701843ce eval.c: the t fix in `lookup_function_symbol'.
- 7643124f, d74265ce Plan: S24's result; the marks in 5.8.
Not landed: the exclusion's removal (a trade: funcall-subr -1.0 and
funcall-native -2.0 against mapcar +20.1, maphash +10.0,
native-mapcar-nat +20.1, native-maphash-nat +19.9, all from executed
jump-erratum pads in the in-line Ffuncalls), its diff
scratch/r476/exclusion.diff and the repository's stash@{0}
"r476-exclusion-not-landed".  Forms A and R not landed (S24's result).
The head's cost: every native probe within 0.3 of the base, probes.sh
within 2 but mapcar-bc +3.7 (fn.py: run noise, no loop function) and
callint +42.9 (bound 50); lex-rec -28.7, dyn-rec -28.6; startup's four
runs +5,692, by function layout in unchanged code (memcmp's page-cross
at PAD min only; hashed data in coding and hash functions of identical
code), for the landing side to place.  `funcall' +25.1 over GNU (6.6
over 18.5), its path the base's instruction for instruction.  Left: the
landing side's review and gate; HANDOVER's entry.
