# Round 475: D4 stage S24, one Ffuncall path for native code (design round)

Worktree /home/user/emaxx-r475, branch wip/r475, from 261990ea; base
release bin/b475a (eac8d1c7's).  No code; the round's diff is
docs/plans/d4-native-subrs.md, a subsection "S24's design (round 475)"
under S24.  Scratch: scratch/r475/ (dnf-base.txt and arm-base.txt, the
base's listings of direct_native_funcall and
invoke_plain_bytecode_funcall; perfn-native-funcall-base.txt;
tools/perfn.py, fn.py for one binary with the values printed).

## Read first

AGENTS.md; HANDOVER rounds 474, 473 (and 472, 470, 461); the plan's 5.4
S11, 5.7, 5.8 (`funcall''s table F1-F18, R1-R6), S21, S22, S24, 5.9;
round 473's log (form E, the nearest built form to S24).  GNU: eval.c
3031-3100 (funcall_general, Ffuncall), 3136-3194 (funcall_subr),
3232-3355 (funcall_lambda), 331-336 (do_debug_on_call); lisp.h
3807-3815 (record_in_backtrace), 3942-3946 (maybe_quit), 5926-5929
(maybe_gc).

## Measured (only what the design needs)

native-funcall (probes.sh's probe, a byte-compiled callee of two
arguments) on b475a, callgrind, the minimal environment, 100,000 and
300,000: 380.1 a unit; run_verified 143.0, invoke_plain_bytecode_funcall
121.0, direct_native_funcall 58.0, the ELN loop 31.0, `+''s entry 27.0
(perfn-native-funcall-base.txt).  direct_native_funcall and the arm are
round 473's 58 and 121: b475a's funcall path is h473d's.

## The inventory (step 1)

Grep of every `None' and every call of `invoke_native_funcall' in rt
4436-5535 (direct_native_funcall to native_funcall_in_subr):

- plain path returns of None: rt:4939 (`callee.vectorlike_header()?'),
  4970 (`else { None }'), 5005 (native arm), 5096 (backtrace-eval),
  5102 (subr arm's tests), 5225 (byte-code arm): six.
- calls of invoke_native_funcall: rt:4449 (Ffuncall's entry), 5452
  (Fapply), 5532 (mapcar1, Fmaphash, Fplist_member): three.
- the full path's own None: rt:5291 (split_first, never: count >= 1),
  5306 (decode_live, never: rt:7701-7703 is `Ok' always), 5314
  (debug-on-next-call): to funcall's subr (invoke_subr_many(SFUNCALL),
  rt:4450-4452; invoke_subr, rt:5533), Rust's Ffuncall.

Twenty conditions (the plan's table C1-C20).  Checked against the code:
the gate's bits are refresh_call_depth_gate's (core.rs:2828-2841: quit
flag, termination, debug-on-next-call, profiler, max depth, C stack
depth); plain_bcall_entry (core.rs:2784-2791) adds PENDING_SIGNALS and
Edebug; the native arm's register counts admit only a target, lexical
binding and a maximum 0..=6 (native_functions.rs:191-203); a null target
is only an image's before RELOC_NATIVE_SUBR (loader.rs:1834), set
before any Lisp runs.

Found: backtrace-eval's exclusion in the subr arm (rt:5095-5097) is
dead.  The full path it declines to captures no context for it
(rt:5330 passes no name, and capture_current_backtrace_context returns
at once unless Edebug is entered, variables.rs:3228-3233), while the
arm already declines whenever Edebug may be entered; so both routes run
backtrace-eval with no captured context (backtrace_frame_context's
fallback, variables.rs:3762-3776).  The arm's comment ("whose frame the
full path records with the evaluator's environment for it") is wrong for
native Ffuncall; Rust's Ffuncall does capture (core.rs:709, 865, 1439).

## The design (step 2): form A, GNU's order

Every case can be taken after one record: the full path already takes
each after its own record (rt:5328), with existing functions (begin_
funcall, capture, the trampoline, do_debug_on_call, direct_funcall_
target, target.invoke, funcall_body, signal_or_quit).  Form A: the gate
(plain_bcall_entry, collection_cannot_be_due), read only, once before
the dispatch; failing, the cold entry (invoke_native_funcall's entry);
holding, the record in line; then funcall_general in line; the cases
the in-line dispatch does not take go to the cold general
(invoke_native_funcall's dispatch and exit) given the record's index.
debug-on-next-call is taken by do_debug_on_call (core.rs:1786) after
the record and maybe_gc, at GNU's 3090, not by Rust's Ffuncall.  No
static, cache, table, thread-local, tag or fast path is added; two
functions are made out of one (invoke_native_funcall).

Decision: no case needs a mechanism GNU lacks, so no deviation is named
for a mechanism.  C13, C15, C16, C17 are Emaxx's existing mechanisms
(the C stack test, termination, the dev profiler, Edebug's capture),
taken where the full path takes them today.

## What goes, what comes (step 3), by b475a's listing

The record moving out of the out-of-line byte-code arm has a price the
plan's estimate left out: S22 put Ffuncall's exit inside the arm
(funcall_closure_recorded, RecordedCall reading the record unchecked on
run_entered_then's compare), so the arm needs the record's index, which
it now makes itself at its record (`mov (%rax),%rbp', bbe45d; `mov
%rbp,%r15; shl $0x5,%r15', bbe477-bbe47a, used by the exit's
`testb $0x20,0x27(%rdi,%r15,1)' and `mov %rbp,(%rdi)').  Given it, the
arm receives it in an argument register, must move it to a callee-saved
one across run_verified (+1) and make the offset again (+2); the index
replaces the function in the call's registers (0).  The arm making the
index from the backtrace's length instead costs 5 (block, length, `lea',
`mov; shl').  The exit moved to direct_native_funcall instead undoes S22
(F13's saves and F16's index test, 6).

Tail call checked and rejected: direct_native_funcall is `extern "C"'
under panic=unwind, and its listing holds the abort-on-unwind landing
pad (ba63e0, panic_cannot_unwind), so the arm's call is an invoke and
cannot become a sibling call; the return's join stays as form E found
it (one `jmp' and the word's moves).

By reading, `funcall': -4 (the arm's `mov $0x1,%eax' bbe93d, `test
$0x1,%al; je' ba5f4c-4e, `mov %r15,%rsi' ba5f3a), -1 (`jmp' ba5f50),
+1 index passed, +1 held, +2 offset: -1.  Form E (round 473: the arm's
tests before its call, no Option, the record kept in the arm) read -4
and measured +0.9 (the tests' padding in the dispatch, the word moved to
%r12 and back).  Expect -2 to +3: S24 may not lower `funcall'.

## Decisions

- Form A is the design (GNU's order: tests, record, maybe_gc,
  do_debug_on_call, funcall_general, exit).  Form R (the tests once
  before the dispatch, each arm keeping its record, no decline: -4 by
  reading, no index to pass; named R so as not to clash with round
  473's forms B to H) is built beside it as the comparison 5.9 needs;
  the cheaper that meets the condition lands, else nothing lands and
  the 4 are (b) shown, name 7.
- One stage, one round: the guard, form A, then backtrace-eval's dead
  exclusion in its own commit (funcall-subr -2 by reading: `cmp; je',
  ba5f52-ba5f59; b475a executes no pad there).
- The subr arm's exit index test (round 472's deviation) stays: a C-ABI
  subr runs between record and exit with no compare to rest on.

## Status

Done: the inventory (twenty conditions at six returns, three calls),
the per-case design, the pieces and estimates, the stage, the guard
rows (existing: 50b4a574, 030abae8, e0284a38, 7807f563/341fc7c0;
missing: C8, C6, C11, C12, C18, C14's debugger signalling, C19, C17),
S11's reasons; written to the plan, committed as f6d2d88d ("Plan:
S24's design, one Ffuncall path for native code") and pushed to
wip/r475.  Checks: cargo fmt --check clean; cargo check clean; clippy
--all-targets --all-features -D warnings clean (docs-only diff).  Left:
nothing in this round; S24's implementation round follows the plan's
subsection.

## Fix pass

The review (m2/r475-review.md) passed Q6 and Q7 and failed eight
findings, all in the text; none touches form A's claim.  Corrections in
the plan's subsection:

- F1: C6's GNU column split on `symbols-with-pos-enabled': with it
  non-nil SYMBOLP (lisp.h 1114-1118) and XSYMBOL's bare symbol
  (1158-1166) make 3035-3037 call that symbol's function; with it nil,
  invalid-function.  The C6 guard row asks for both values.
- F2: the full path's None from Fapply goes to `apply''s own subr entry
  (rt:4491-4492, invoke_subr_entry rt:3382), Rust's Fapply; named in the
  inventory, the fallbacks' sentence and C14's bullet.
- F3: the cold entry answers `Option<usize>' (the index, or None with
  the error remembered, for which the entry answers 0), tested only on
  the cold route: 0 is a valid index (eval.rs:8582).
- F4: form A lands if it meets the condition and costs no more than
  form R; form R is built only to measure.  Otherwise both forms'
  listings and figures go to the landing side; form R could land only
  as its trade with a deviation named by 5.9's rules.
- F5: ranges redone by a stated method (the reading, less 1, up to the
  nearest built form's departure on the same path): funcall and apply
  -2 to +4 (form E's +4.9, +5), mapcar -20 to +70 and maphash -30 to
  +30 (form E's about +8.5 and +5 an element), callees -10 to +30;
  funcall-subr and funcall-native judgment, 2 either way.  The native
  arm's four spills (ba5e96, ba5eb2, ba5ee4, ba5f02) at the shared
  record named as a risk outside the ranges.
- F6: C20's call of the cold general passes the closure (FUN) and the
  index; the original function is read from the record.  The -1 holds.
- F8: the cold general is given what the dispatch read and reads no
  cell again (nothing runs in between; GNU reads once, 3036): walks an
  alias from FUN, funcall_body given FUN for C3, C7, C20 and a module
  function (funcall_lambda's `fun'), the original function for C4
  (GNU's own retry read, 3058-3060), and makes C2's and C5's signals
  itself with the original function.
- F7: the table credits 50b4a574 with C1-C5 (aliases, void, nil, a
  lambda list, an autoload, a macro), C7, C14, C20, notes it prints no
  frames at an error, and adds round 459's 9823a6a8 (C20's signal and
  throw).  Missing rows add handler-bind frames at the signal for void
  (a symbol, t), invalid-function (a number, a string, a car no symbol,
  a malformed lambda list), an interpreted closure that signals, throws,
  is given a wrong count and marks its frame, and a dynamic native
  function given a wrong count.
- Also from Q6 and Q7: between form A's commit and the exclusion's,
  `backtrace-eval' goes to the cold general; the stage corrects
  leave_marked_native_funcall's, plain_bcall_entry's and the subr arm's
  comments, notes C14's frame becoming the native shape, and records S6
  leaving 5.8's (c) and 5.9's A2.3 lists.
- Outside S24, recorded in the subsection: Fapply's own None sends
  native `apply' to Rust's Fapply (rt:5417, 5426-5433, 4491-4492);
  `backtrace-eval''s context depends on the entry (core.rs:1693 against
  709, 865, 1439, 2063; vm.rs:681).

Committed as 6431ea8b ("Plan: S24's design, the review's corrections")
and pushed to wip/r475; cargo fmt --check and cargo check clean
(docs-only diff).
