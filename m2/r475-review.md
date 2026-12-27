# Round 475 review: S24's design (f6d2d88d, "S24's design (round 475)")

Read: the brief, briefs r475.txt and common475.txt, the plan's S11, 5.7,
5.8 (`funcall`'s and `funcall-subr`'s tables), S21, S22, S24, 5.9, the
design log r475-log.md and round 473's log (forms C, D, E).  Checked
against `rt` at f6d2d88d (its `rt` is 261990ea's), eval.c at 636f166c,
and my own listings of b475a's `direct_native_funcall` and
`invoke_plain_bytecode_funcall` (objdump, scratch/r475rev/dnf.txt,
arm.txt; they match the implementer's dnf-base.txt line for line).
No build, no valgrind: the design's base figures match
m2/probes/r474-b.txt (native-funcall 380.1, the callees 3,048.3,
1,396.2, 424.2), and my count of the byte-code path through
`direct_native_funcall` in dnf.txt is the design's 58.

Verdicts: Q1 FAIL (F1, F2), Q2 FAIL (F3), Q3 FAIL (F4), Q4 FAIL (F5,
F6), Q5 FAIL (F7), Q6 PASS, Q7 PASS, Q8 FAIL (F8).  Every finding has a
small correction in the text.  None of them touches form A's main
claim: every case can be taken after one record, in Ffuncall's order,
with functions that already exist.

## Q1. The inventory: FAIL (F1, F2)

Complete.  A grep of `rt` 4436-5560 finds these returns of None from
the plain path: 4939 (`callee.vectorlike_header()?`), 4970, 5005, 5096,
5102 and 5225: six.  The full path has 5291 (`split_first()?`), 5306
(`decode_live(..).ok()?`) and 5313.  Fapply's own are 5414, 5417 and
5433, and mapcar's own are 5546 and 5550.  `invoke_native_funcall` is
called at 4449, 5452 and 5532 only.  The conditions behind the six
returns:
- 4939: the callee is not vectorlike (C1-C5).
- 4970: a vectorlike that is neither PVEC_SUBR nor PVEC_CLOSURE (C6).
- 5005: `!(admits || admits_many)`.  `refresh_register_counts`
  (`alloc/vectors/native_functions.rs:191-203`) gives no count for a
  null target (C10), for a dynamic function (C7) or for a maximum
  outside 0..=6, which for a fixed function means 7 or 8 (C8; comp.el
  makes anything above 8 MANY).  A count outside the arity is C9.  Then
  the gate (`core.rs:2784-2791`, set by 2828-2841: C11-C17) and the
  collection test (C18).
- 5096: C19.
- 5102: the gate and the collection test.
- 5225: `!is_bytecode` (C20), then the gate and the collection test.

That makes twenty.  The eval.c lines are right for C1-C5 and C7-C20,
and so is what the design says GNU does there.  C6 is wrong for a
symbol with position (F1).  C8's "3148-3176" is loose (a7 and a8 are at
3172-3177) but harmless.

The cases called unreachable are unreachable:
- `split_first` is None only for a count of 0 (rt:152).
- Every caller passes at least one word: `funcall`'s test (rt:4440),
  Fapply's `given.max(1)` (5422) and `assert!(N >= 1)` (5528).
- `decode_live` is `Ok` always (rt:7700-7702).
- C10: no register count without a target (native_functions.rs:195).
  The target is null only for an image's function before RELOC, and a
  failed relocation is a dump load error (loader.rs:1824-1834).

One destination is misstated (F2).

## Q2. Form A against Ffuncall: FAIL (F3)

The question lists maybe_gc before the record.  eval.c records first
(3086), then runs maybe_gc (3088), and the design follows eval.c.

Form A takes every case in GNU's order:
- Hot path: the gate and the collection test, read only.  Then
  `enter_plain_native_funcall` (`variables.rs:3395-3405`: the depth's
  increment and the frame, 3078 and 3086), the in-line dispatch, and an
  arm or the cold general given the index.
- Cold path: begin_funcall (`core.rs:1896-1907`: 3076-3084), then
  `push_native_backtrace_frame`, the capture, the trampoline (3088) and
  do_debug_on_call (3090-3091).  After that comes the same in-line
  dispatch.
- Exactly one of the two records runs.  The cold general and the arms
  record nothing.  So the frame is recorded once on every path,
  Fapply's and the subrs' included, since their fallbacks go.

What a signal or a throw leaves behind:
- C11-C13: begin_funcall returns before the push.
  `excessive_lisp_nesting` runs signal_or_quit at the depth reached and
  then decrements (core.rs:1915-1925); the C stack test decrements
  first.  No frame is left and the depth is as it was, which is GNU's:
  nothing is recorded before 3086, and unwind_to_catch restores the
  depth.
- C14: the debugger's error is settled with the frame recorded, then
  the frame is popped, then the depth, then the error is remembered.
  GNU's longjmp pops the same frame.
- Throws pass through.  `remember_helper_error` may jump nonlocally
  (rt:6715-6720), after the pop, as rt:5394-5404 does now.

The byte-code arm after a cold entry is sound:
- `funcall_entry_recorded`'s assertion that the record is innermost
  (vm.rs:4585) holds, because the cold entry's Lisp (hooks, the
  debugger) leaves the backtrace balanced.
- `leave_recorded_call` takes a record do_debug_on_call marked.
- `funcall_closure_recorded`, like the full path's `funcall_closure`,
  tests neither termination nor the profiler (C15, C16 unchanged).

A collection happens only in the cold entry, after the record, through
the trampoline (rt:760-781), and the cell is read after it.  S-DERIVED
is kept.  The fault is in the cold entry's answer (F3).

## Q3. Scope: FAIL (F4)

Nothing new is added.  The cold entry and the cold general are
`invoke_native_funcall` split in two.  The gate exists already.  No
static, cache, table, thread-local or tag is added.

The Edebug capture (C17) is a mechanism GNU lacks (5.8 F5, (c) A2.3:
GNU's debugger reads the lexical environment from the specpdl).  The
design keeps it where the full path has it, rt:5330: after the record,
before maybe_gc.  Its test stays one read in the gate (core.rs:2790),
so it is not widened.  Removing `backtrace-eval`'s exclusion narrows
A2.3's pieces.

Building form R beside form A as a measured comparison is consistent
with 5.8 and 5.9: a shown piece needs a built form.  Letting it land on
cost alone is not (F4).

## Q4. What goes and the estimates: FAIL (F5, F6)

The pieces are where the design says, in b475a:
- the arm's `mov $0x1,%eax` at bbe93d (the return path bbe6ce, bbe6d1,
  bbe6d9, bbe6e0, bbe91c-bbe942);
- the caller's `test $0x1,%al; je` at ba5f4c-ba5f4e;
- `mov %r15,%rsi` at ba5f3a;
- `jmp` at ba5f50;
- `mov (%rax),%rbp` at bbe45d and `mov %rbp,%r15; shl $0x5,%r15` at
  bbe477-bbe47a;
- the entry tests at bbe3e6-bbe44a, the record at bbe44c-bbe49f and
  `is_bytecode` at bbe3d1-bbe3e4.

The new cost is real.  After run_verified the exit uses the index
(`lea 0x1(%rbp),%r8` bbe598, `mov %rbp,(%rdi)` bbe6ce) and the offset
(`testb $0x20,0x27(%rdi,%r15,1)` bbe5b6, `lea (%rdi,%r15,1)` bbe5c6).
The build has no BMI2 `shlx`, so remaking the offset costs `mov; shl`.

The tail-call claim is right.  `direct_native_funcall` is `extern "C"`.
Cargo.toml sets no `panic`, so the default unwind applies, and the
listing holds the abort pad (ba63e0 calls `panic_cannot_unwind`).  The
arm can unwind (`_Unwind_Resume` at bbea2b), so its call is an invoke
and cannot be a sibling call.

The method, counting moved instructions in the listings, is sound in
kind.  The ranges do not follow from it (F5), and one removed piece
rests on an unstated choice (F6).  `funcall-subr`'s -2 (ba5f52-ba5f59,
no pad there), `funcall-native`'s 0 and the callees' -10 to +30 (forms
C, D and E: +30.1, +10.0, -9.9) are supported.

## Q5. The stages and the guard: FAIL (F7)

The existing rows really do pin these against GNU:
- C1, C2 (void, nil), C3, C4, C5 (a macro), C7, C14 and C20 in
  50b4a574 (callees at cli_parity.rs:5934-5941; the dnc rows with the
  debugger's arguments at the call and the exit; frames read inside
  each callee);
- C9 and the special forms in 030abae8;
- the byte-code arm's ends in e0284a38;
- the count in 7807f563 and 341fc7c0.

The missing rows named (C8, C6, C11, C12, C18, C14's debugger
signalling and throwing, C19, C17) are the right ones, and each can be
written against GNU:
- C11: a native `let` of `inhibit-quit` nil, then the funcall.
  `throw-on-input` uses the tag in `quit-flag`.
- C18: GC timing depends on Emaxx's accounting; the S26 row's method
  (cons past the threshold in one subr call, then the funcall) applies.

C13, C15 and C16 are given reasons and C10 no call.  The table
overclaims, and one group of paths has no row (F7).

The one-stage order (guard, form A, then the exclusion apart) is sound.

## Q6. S11's reason: PASS

S11 kept the decline because the full path makes its own begin_funcall
and record (rt:5316, 5328), so a call that had been recorded and then
declined would be counted twice.  In form A the full path's entry runs
only in place of the in-line record, and its general part only after
one record.  One entry, and the reason no longer applies.

Debug-on-next-call keeps GNU's behaviour.  Today the call goes from
rt:5312-5314 to `invoke_subr_many(SFUNCALL)` (4450-4452), then
lists.rs:1004-1011, `call_function_value_general` (begin_funcall),
`funcall_unnamed` (push, capture, maybe_gc, `debug_on_call_entry`,
core.rs:1690-1695).  That is the same do_debug_on_call (core.rs:1786-1800
= eval.c 331-336) at the same point.  Form A calls it at 3090's point in
the cold entry.  The marked record then leaves through each arm's marked
path:
- rt:5039-5041 for the native and subr arms;
- `leave_recorded_call` for the byte-code arm;
- rt:5382 for the cold general.

Changes the stage must make:
- The frame becomes the native shape every other native call records,
  where `funcall_unnamed` records a borrowed frame.
- `leave_marked_native_funcall`'s comment (rt:5050-5051, "the plain arms
  decline while debug-on-next-call is set") becomes false.
- Fapply's route today is Rust's Fapply (F2).

## Q7. `backtrace-eval`'s exclusion: PASS

It is dead, as the design says:
- The arm already declines whenever `edebug_may_be_entered`
  (core.rs:2790), a superset of `edebug_entered_active`
  (variables.rs:3212-3220).
- The full path's capture passes no name (rt:5330) and returns at once
  unless Edebug is entered (variables.rs:3228-3233).
- The frame shape is the same on both routes (variables.rs:3132-3139,
  3395-3405), and so is the call: a fixed maximum of 3.

The comment at rt:5085-5087 is wrong.  Rust's unnamed Ffuncall captures
nothing for it either (core.rs:1693).

The design removes it in S24, in its own commit, measured apart.  That
is within S24's scope: 5096 is one of the six returns form A ends, and
keeping the test would leave a dead branch to the cold general.  Also
for the stage:
- plain_bcall_entry's doc (core.rs:2779-2780) changes with it.
- The stage's entry records that S6 leaves 5.8's (c) list and 5.9's
  A2.3 list.
- Form A's commit comes before the exclusion's own, so in between it
  must send `backtrace-eval` to the cold general.  The design does not
  say so.

## Q8. Anything else: FAIL (F8)

## Findings

**F1 (Q1). C6's GNU column is wrong for a symbol with position.**
- What: the row reads "a symbol with position (4970) | ... else
  3049-3050 invalid-function".
- Evidence: while `symbols-with-pos-enabled` is non-nil, GNU's SYMBOLP
  is true for a symbol with position (lisp.h:1114-1118), and XSYMBOL
  takes its bare symbol (1158-1166).  So 3035-3037 reads that symbol's
  cell and the call is made; invalid-function comes only when the
  variable is nil.  Emaxx's evaluator does the same in function
  position (core.rs:310-324).  The new C6 row expects invalid-function
  only.
- Correction: split C6's GNU column on the variable, and write the
  guard row with it nil and t.

**F2 (Q1). The third destination of the full path's None is missing.**
- What: the inventory says the None at 5313 goes "to funcall's own
  subr, Rust's Ffuncall (rt:4450-4452, 5533)".  The C14 bullet and
  "their fallbacks to the full path and to funcall's subr gone" repeat
  it.
- Evidence: for Fapply's call (5452) the None rises through
  `invoke_native_apply` to `apply`'s own subr entry (rt:4491-4492,
  `invoke_subr_entry` rt:3382).  That is Rust's Fapply, which redoes
  the spread and then calls Rust's Ffuncall.
- Correction: name that destination in the inventory and in C14's
  bullet.  Form A ends that route too, and 50b4a574's dnc-apply rows
  check it.

**F3 (Q2). The cold entry's answer is ambiguous.**
- What: the cold entry "answers the record's index, or 0 with the error
  remembered".
- Evidence: 0 is a valid index.  The index is the backtrace's length
  before the push (rt:5325; variables.rs:3398), and a backtrace starts
  empty (`Backtrace::new`, eval.rs:8582; a thread's own,
  thread_context.rs:23).  As written, the caller cannot tell "dispatch
  at record 0" from "return nil, error remembered".
- Correction: state an unambiguous answer, such as `Option<usize>`, or
  the index plus one with 0 for the error, tested only after the cold
  call.

**F4 (Q3). The landing rule lets form R land on cost alone.**
- What: "The form that meets the condition at the lower cost lands",
  where form R is, in the design's own words, "not GNU's order
  (Ffuncall records before funcall_general)".
- Evidence:
  - Under the owner's rule a form that is not GNU's lands only if it is
    strictly superior in every respect.  Form R loses on structure, so
    a lower count does not let it land.
  - The common brief makes a trade the landing side's to decide ("record
    nothing yourself").
  - 5.7 and 5.9 make a piece that is not GNU's a deviation, recorded by
    name by the landing side.
  - The design names no deviation for form R landing.
- Correction: form A is S24's form, and form R is built and measured as
  the comparison only.  If form A fails the condition or costs more
  than form R, report both forms' listings and figures and leave the
  choice to the landing side.  Form R could then land only as a
  deviation by name (e.g. "the record after funcall_general's
  dispatch").

**F5 (Q4). The ranges do not follow from the stated method.**
- What: the design says "the ranges are round 473's forms C, D and E's
  measured departures from their readings".
- Evidence:
  - Form E read -4 and measured +0.9 on `funcall` (r473-log.md
    517-531), a departure of +4.9.  Applied to form A's -1 that gives
    about +4, above the stated "-2 to +3".  `apply` is the same (form E
    555.1 to 556.1 from a reading of about -4).
  - The reading counts the moved record as 0.  But the record that
    becomes shared before the dispatch is the native arm's, with its
    spills for the exits after a C call (ba5e96 `mov %esi,0x2c(%rsp)`,
    ba5eb2 `mov %r8,0x8(%rsp)`, ba5ee4 `mov %rdx,0x20(%rsp)`, ba5f02
    `mov %rcx,0x70(%rsp)`).  The byte-code path does not need them, but
    LLVM may place them at the shared record.
- Correction: give `funcall` and `apply` "-2 to +4", or state the ranges
  as judgment, and name the spills' placement among the stage's risks.

**F6 (Q4). The function's -1 rests on an unstated choice.**
- What: the table removes "the function passed for the arm's record"
  (-1).
- Evidence: the arm's C20 branch calls the cold general.  As specified,
  that reads the cell again from the function word: rt:5338-5344
  (`funcall_function_cell(.., original_function)`) and
  `funcall_body(original_function, ..)` at 5365.  The design does
  not say where the out-of-line arm gets the function.  If it is passed
  in, the -1 stays and the index needs a sixth register.
- Correction: say the cold general reads the function from the record
  at the index (the frame holds it), or from the word before the
  arguments (every caller's array has the function there), or takes
  the closure as funcall_lambda's `fun` (eval.c 3044, 3245).

**F7 (Q5). The existing-row table overclaims, and the cold general's
signal paths have no row.**
- What: the table credits 50b4a574 with "C1 to C7".
- Evidence:
  - 50b4a574's callees (cli_parity.rs:5934-5941) include no vectorlike
    that is neither subr nor closure.  That is C6, which the design
    itself lists as missing.  They also include no number, string or
    `t`, which are parts of C5 and C2.
  - Its rows print errors as `(caught ...)` with no frames (zz-catch,
    5895-5896).
  - No listed row pins the frames at the signal for the cases the cold
    general takes: void-function (C2), a malformed list (C3),
    invalid-function (C5), an interpreted closure that signals, throws
    or marks its frame (C20).  The design asks for frames at the signal
    for C6 alone, although form A moves these cases' record from
    rt:5328 to the in-line record.
  - Round 459's guard (cli_parity.rs:5632; its `sig` and `thrower`
    closures, 5719-5742) pins C20's signal and throw answers and is
    S11's named guard, but it is not listed.
- Correction: the table reads "C1 to C5 (aliases, void, nil, a lambda
  list, an autoload, a macro), C7, C14, C20", with round 459's guard
  added.  The missing rows add handler-bind frames at the signal for
  void, invalid-function (a number, a string, a car that is no symbol)
  and an interpreted closure that signals, throws and marks its frame,
  from native `funcall`, `apply` and `mapcar`.

**F8 (Q8). The reason given for reading the cell again is false in
form A.**
- What: the C1-C6 bullet says "the cell read again (rt:5338-5344: after
  a collection it may hold another function)".
- Evidence: in form A, maybe_gc and do_debug_on_call run only in the
  cold entry, before the in-line dispatch reads the cell.  Nothing runs
  between that read and the cold general.  So the reason does not hold,
  and the second read is one GNU's funcall_general does not make: it
  reads the cell once (3036) and then runs indirect_function on what it
  read.
- Correction: drop the reason, and give the cold general what the
  dispatch read, so the cell is read once.  Otherwise state the re-read
  as a kept cold-path piece with its true reason.

## Outside the round

- Fapply's own None (an improper list, rt:5417; a dynamic native
  function's padding, rt:5426-5433) still sends native `apply` to
  Rust's Fapply and Ffuncall (rt:4491-4492): a second Fapply that S24
  keeps, and the design gives no reason.
- The context capture for `backtrace-eval` depends on the entry.  Rust's
  unnamed Ffuncall captures none (core.rs:1693), while the named entries
  and Bcall do (core.rs:709, 865, 1439, 2063; vm.rs:681).

## Re-check

This checks 6431ea8b ("Plan: S24's design, the review's corrections")
against `rt` (unchanged, 261990ea's), eval.c at 636f166c, and the log's
"Fix pass".  No build was run and nothing in the worktree was changed.

Verdicts: F1 PASS, F2 PASS, F3 PASS, F4 PASS, F5 FAIL (one figure), F6
PASS, F7 PASS, F8 PASS, with R1 as a condition.  R1 and R2 are new.

**F1: PASS.**
- C6's GNU column now splits on `symbols-with-pos-enabled`:
  - non-nil: SYMBOLP (lisp.h:1114-1118) and XSYMBOL's bare symbol
    (1158-1166) make 3035-3037 read that symbol's cell and call it;
  - nil: 3049-3050 invalid-function.
- The C6 guard row asks for both values.

**F2: PASS.**
- The inventory, the fallbacks' sentence and C14's bullet now name the
  third destination.
- That destination is Fapply's: `invoke_native_apply`'s None goes to
  `apply`'s own subr entry (rt:4491-4492, `invoke_subr_entry` rt:3382),
  that is Rust's Fapply, which spreads the list again and calls Rust's
  Ffuncall.  Both lines are right.

**F3: PASS.**
- The cold entry answers `Option<usize>`: the index, or None with the
  error remembered, for which the path answers 0.
- The text says 0 is an index (eval.rs:8582).
- It says the `Option` is tested only on the cold route, after the cold
  call.  The hot path makes the record in line and never sees the
  `Option`: the test sits in the branch the failed gate takes, so it
  costs nothing on `funcall`'s path.
- Fapply and the subrs share the path.  Their 0 is their call's word,
  as `invoke_native_apply`'s `Some(0)` after `words.release` is now.

**F4: PASS.**
- Form A, GNU's order, is S24's form.  It lands if it meets the
  condition and costs no more than form R.
- Otherwise both forms' listings and figures go to the landing side and
  nothing lands.
- Form R could land only as the landing side's trade, its order a
  deviation named by 5.9's rules, "never as the stage's default".  This
  agrees with the owner's rule and with the common brief ("a trade ...
  is the landing side's").
- Note: "costs no more than form R" does not say on which probes.  Read
  as "on no probe", a mixed result (cheaper on `funcall`, dearer on a
  callee) is a trade and goes to the landing side, which is right.
  Saying so would remove the doubt.

**F5: FAIL, one figure.**
- The stated method: the reading, down by 1 a call, up by the departure
  of the nearest built form on the same path.  The checks:

  | Probe | Range by the method | The design |
  |---|---|---|
  | `funcall` | -1 - 1 = -2; -1 + 4.9 = +3.9 (form E read -4, measured +0.9, r473-log.md 517-531) | -2 to +4, matches |
  | `apply` | -1 + about 5 (form E 555.1 to 556.1) = about +4 | -2 to +4, matches |
  | `maphash` | -20 - 10 = -30; ten calls at -2 + 5 (form E +10.1 a unit, +1.0 an element, from about -4) = +30 | -30 to +30, matches |
  | the callees | forms C, D and E's measured +30.1, +10.0, -9.9 | -10 to +30, as stated |
  | `funcall-subr`, `funcall-native` | labelled judgment, reading ±2 | -4 to 0 and -2 to +2, consistent |
  | `mapcar` | ten calls at -1 + 8.5 = +7.5: about +75 (form E +45.3 a unit = +4.5 an element from about -4) | -20 to +70 |

- Only `mapcar`'s upper end does not follow the method: the design's own
  "+8.5 an element" gives about +75.  That end is "the method's bound,
  not an expectation", so it should be the method's figure.
- The four spills (ba5e96, ba5eb2, ba5ee4, ba5f02) are now a named risk
  outside the ranges, as asked.
- Correction: `mapcar` "-20 to +75".

**F6: PASS.**
- C20's call of the cold general passes the closure (the arm's FUN) and
  the index.
- The original function is read from the record at the index.  Both the
  in-line record (`enter_plain_native_funcall`) and the cold entry's
  (`push_native_backtrace_frame`) store it in the frame.
- C20's signals are funcall_lambda's, made with `fun` (eval.c 3311,
  3329), so they do not need the original at all.
- So the arm needs no function argument and the -1 holds.

**F7: PASS.**
- The table now gives 50b4a574 "C1 to C5 (aliases, void, nil, a lambda
  list, an autoload, a macro), C7, C14, C20", with no frames at an
  error.
- It adds round 459's 9823a6a8, which `git log -S` confirms added
  `native_byte_compiled_and_interpreted_calls_take_each_subr_s_own_path`.
  Its interpreted `sig` and `thrower` closures pin C20's signal and
  throw answers.  It reaches them by native `apply`, `mapcar`,
  `maphash` and `plist-member`; the design names only the first two,
  which understates but is not wrong.
- The missing rows add handler-bind frames at the signal for:
  - void (a symbol, t);
  - invalid-function (a number, a string, a car that is no symbol, a
    malformed lambda list);
  - an interpreted closure that signals, throws, takes a wrong count and
    marks its frame;
  - a dynamic native function given a wrong count, with GNU's `fun` as
    the data.
- The alias cases that F8's new walk makes matter are not among them
  (R1).

**F8: PASS, with R1 as a condition.**
- The cold general is given what the dispatch read (FUN) and reads no
  cell again.  Nothing runs between the dispatch's read (3036's) and the
  cold general on either route.
- For an alias (C1), the walk starts at FUN, the symbol 3036 read, so
  its first read is FUN's cell.  That is indirect_function (3037) on
  what funcall_general read, and GNU's single read of the original's
  cell is kept.
- For C6's symbol with position, the dispatch read no cell (it is no
  `symbol_cell`), so reading its bare symbol's cell is the first and
  only read, 3036's.
- C2's and C5's data are GNU's: "void-function with the original
  function (3047-3048)" and "invalid-function with the original function
  (3049-3053, 3062-3063)", the original read from the record.  For `t`
  and nil the dispatch gives FUN = nil, since Emaxx stores a void cell
  as nil (symbol_cells.rs:193-201), so they reach void-function with
  the original, as GNU's 3047-3048 does.
- C3, C7, C20 and a module function go to funcall_body given FUN, as
  funcall_lambda is given `fun` (3044, 3055).  So a malformed lambda
  list signals with the list (3243) and a dynamic function's wrong
  count with the function (3311, 3329), and the new rows check both.
- C4 goes to funcall_body given the original, GNU's retry from
  original_fun (3058-3060).  The evaluator then reads the cell once
  more before the load, to find the autoload form; GNU reads it once
  before and once after.  This is on the cold path, not observable, and
  is a note only.

**R1 (new).** The walk's own void error names the wrong symbol, and no
row catches it.
- `direct_funcall_target`'s walk is `lookup_function_symbol`.  It
  answers a void chain with `LispError::VoidFunction` of the symbol it
  started from (bindings.rs:884-886, 904-906).
- Today it starts from the original function (rt:4791-4796).  Started
  from FUN it names the alias's target, where GNU's 3048 names
  original_fun: `(defalias 'a 'b)` with `b` void must give
  `(void-function a)`, not `(void-function b)`.
- Also, `direct_funcall_target` answers None both for a void chain and
  for any found function that is no direct target (`.ok()?`, then
  `funcall_target_of`).  The cold general therefore needs the walk's
  value itself, not that function's answer, to dispatch "what it finds".
- The design states GNU's data, but no row checks it: the missing rows
  have void "a symbol, t" only, and 50b4a574's aliases all end in
  functions.
- Correction: say the cold general takes `lookup_function_symbol`'s
  value from FUN and turns its void answer into void-function with the
  original.  Add rows of an alias whose chain ends void and one whose
  chain ends in a number (invalid-function with the alias), from native
  `funcall`, `apply` and `mapcar`, with the frames at the signal.

**R2 (new, trivial).** "`funcall_unnamed` records a borrowed one
(`core.rs:1691`)": the push is at core.rs:1692 (1691 is `let depth`).
