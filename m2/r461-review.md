# Round 461 review: D4 stage S11, native code's Ffuncall decodes its function once

Commits fd98f5aa..82c985f8 on wip/r461 (50b4a574, 6f29a58e, 7807f563,
82c985f8).  `rt` = src/lisp/native_comp/runtime.rs at 82c985f8 unless
marked "base" (fd98f5aa, kept as scratch/r461rev/base-runtime.rs).
Binaries: base bin/b461, head bin/y461; bin/c461 (RELBUILD-DONE) is
byte-identical to y461 (sha256 95dc853b...f5e7 for both), so y461's runs
stand for it.  GNU ran under `ulimit -v 3000000` and `timeout 60`, Emaxx
under `timeout 120`; HOME a scratch directory, LC_ALL=C.  No cargo, no
edit or git in the worktree.  Scratch: scratch/r461rev/.

Verdicts: Q1 PASS, Q2 PASS, Q3 FAIL (F1), Q4 FAIL (F1), Q5 FAIL (F2),
Q6 PASS, Q7 FAIL (F1, F2).

## Q1. Scope: PASS

`git diff --stat fd98f5aa..82c985f8`: src/lisp/native_comp/runtime.rs
(+174/-101) and tests/cli_parity.rs (+227) only.  The diff adds no
`static`, `OnceLock`, thread-local, cache, table or type (grep of the
added lines for static/OnceLock/thread_local/struct/enum/impl/Map: one
hit, the word "static" in a comment, rt:4442).  New items: the method
`NativeArgs::split_first_unchecked` (rt:165) and a const parameter on
`native_funcall_in_subr` (rt:4930).  The dispatch is no new one: the
SUBRP test then the allocated-area split (native function or DEFUN
subr) then CLOSUREP are the three tests the base already made
(base 4440 `native_function_ref`, 4497 `builtin_ref`, 4578
`closure_ref`), now made once.  No allow/expect attribute added.

## Q2. The dispatch against GNU: PASS

GNU (eval.c): Ffuncall 3067-3101 (maybe_quit, depth, record_in_backtrace
(args[0], &args[1], nargs - 1), maybe_gc, do_debug_on_call, then
funcall_general (args[0], nargs - 1, args + 1), backtrace_debug_on_exit,
pop); funcall_general 3031-3065: `SYMBOLP (fun) && !NILP (fun)` reads
`XSYMBOL (fun)->u.s.function` once, indirect_function only if that is a
symbol; `SUBRP && !DYNP` -> funcall_subr (3136-3192), `CLOSUREP || DYNP
|| MODULE` -> funcall_lambda (3232-), else void-function /
invalid-function / lambda list / autoload retry.

Head `plain_native_funcall` (rt:4432-4475): `symbol_cell()` (types.rs
2715-2723: a symbol-tagged word >= 0x80, i.e. not nil, t or unbound,
which mirrors `!NILP (fun)`), then `name.cell().function.get()` once
(rt:4438-4441); `vectorlike_header()?` (types.rs 2898); `is_subr` then
`subr_is_allocated` -> `invoke_plain_native_funcall` (rt:4496) or
`invoke_plain_builtin_funcall` (rt:4554); else `header_is(Closure)` ->
`invoke_plain_bytecode_funcall` (rt:4633); else None.  Source order is
GNU's (SUBRP, then CLOSUREP); the log's note that LLVM emits the closure
compare first is not observable (the tests are disjoint).

Every case GNU follows, loads or signals for reaches
`invoke_native_funcall` unchanged: a symbol in the cell (alias), a void
cell (nil), a cons (lambda list, macro, autoload), nil, t and a
symbol-with-pos are not vectorlike or not subr/closure -> None before
any arm; a module function -> final `else None`; an interpreted closure
-> byte-code arm, `!closure.is_bytecode()` first (rt:4640), None with
nothing done; a dynamic native function -> native arm, `admits` and
`admits_many` false (rt:4364-4373) -> None before `plain_bcall_entry`;
a special form or `backtrace-eval` -> subr arm's entry tests (rt:4567-
4573) -> None.  The guard below shows the same 190 rows on GNU, base and
head for all of these, from every caller.

The `from_raw` calls (rt:4449, 4456, 4466) are exactly those of the
helpers the base called: `NativeFunctionRef::from_raw(header)` for an
allocated PVEC_SUBR (types.rs 2906-2918), `BuiltinRef::from_raw(header
as usize)` for a static one (types.rs 2793-2805; contract abi.rs 313-
317 "a registered static NativeSubr"), `ClosureRef::from_raw(header)`
for any PVEC_CLOSURE including an interpreted one (types.rs 2835-2846),
each after the same tag and header tests.  Sound to the same degree as
before; nothing new is assumed.

## Q3. The removed count and null test: FAIL (F1)

Paths to `direct_native_funcall` (rt:4019), `funcall`'s function word
(generated table, generated_native_subrs_x86_64_unknown_linux_gnu.rs
6365-6369):

- Rust callers of the word all test the minimum first:
  `invoke_plain_builtin_funcall` (`count < min_args`, rt:4567),
  `DirectFuncallTarget::invoke` (`arguments.len() < minimum`,
  rt:4290); `invoke_subr_many`/`invoke_subr`/`invoke_other_subr`
  (rt:6043, 2964, 2990) call the subr's Rust body, not the word;
  `invoke_native_apply` passes TOTAL = `given.max(1)` or more
  (rt:4851, `NativeWords::stored` gives all TOTAL words);
  `native_funcall_in_subr`'s arrays are 2 and 3 words (rt:4984, 5315,
  5798).  Library-test helpers (`many_entry_call`, rt:11318-11347;
  `call_subr_at`, rt:10538; `invoke_context_free_subr`, fixed only) pass
  at least the function; MANY_ENTRY_CALLS (rt:10876) has no `funcall`.
- Null or negative: never.  comp.c's emit_call_ref (1098-1107) passes
  `gcc_jit_lvalue_get_address`; emit_limple_call_ref (2144-) passes
  `Flength (CDR (insn))`.  Emaxx's backend.rs `call_ref` (1298-1360)
  and `named_call_ref` (1262-1277) the same (`lvalue_address`,
  `mvars.len()`).
- Count 0: generated code CAN pass it.  comp.el's comp--fwprop
  (2781-2802) runs comp--dead-code (2967) before propagating, and
  comp--dead-assignments-func (2928-2965) turns a call whose value is
  unused into a bare `(callref funcall F)`.  comp--call-optim-func
  (2885-2898) rewrites the bare form too (its second pattern), so
  trampoline removal makes `(callref funcall)`; comp--fwprop-insn
  (2688-2694) calls comp--fwprop-call only for `(set LVAL ...)`, so the
  compilation does not stop.  comp.c 2427-2430 emits the bare callref:
  emit_call_ref (callee, 0, comp.frame[0]), i.e. Ffuncall (0, &frame[0]).

The Lisp (scratch/r461rev/z1/disc3.el, disc4.el):

    (defun zz-f1 (c)
      (let ((f 'funcall))
        (when c (setq f 'funcall))
        (funcall f)
        'done))
    (native-compile 'zz-f1)   ; compiles on GNU, base and head
    (condition-case e (zz-f1 ARG) (error (list 'caught e)))

frame[0] is C.  Results (disc3.txt, disc4.txt):

| ARG | GNU | base b461 | head y461 |
|---|---|---|---|
| nil | (void-function nil) | (wrong-number-of-arguments #<subr funcall> 0) | same as base |
| car, cons | (wrong-number-of-arguments #<subr car> -1) | (w-n-o-a #<subr funcall> 0) | same as base |
| list | (w-n-o-a #<subr list> -1) | (w-n-o-a #<subr funcall> 0) | **abort, exit 134**: "a native backtrace frame contains valid Lisp words: unknown native cons word 0xb5d20b" (variables.rs:88), "panic in a function that cannot unwind" |
| + | (w-n-o-a #<subr +> -1) | (w-n-o-a #<subr funcall> 0) | (native-ice "negative native subroutine argument count") |
| byte code (&rest r) | (w-n-o-a (0 . 0) -1) | (w-n-o-a #<subr funcall> 0) | **SIGSEGV, exit 139** |
| native (&rest r) | (w-n-o-a #<subr zz-nat-rest> -1) | (w-n-o-a #<subr funcall> 0) | **abort, exit 134** (same panic) |
| byte code (&optional a b) | (w-n-o-a (0 . 2) -1) | (w-n-o-a #<subr funcall> 0) | (w-n-o-a (0 . 2) -1) |
| native (&optional a b), void symbol | (w-n-o-a ... -1) / (void-function zz-void) | (w-n-o-a #<subr funcall> 0) | same as base |

Cause: `split_first_unchecked` (rt:165-177) computes `count - 1` with
count 0, i.e. usize::MAX (release wraps; the gate profile, with
overflow-checks, panics inside the extern "C" entry and aborts for every
ARG).  An arm that does not decline at that count records a frame of
usize::MAX words and calls the callee with them (subr arm MANY,
rt:4576-4583; native arm `admits_many`, rt:4370; byte-code arm,
rt:4645-4655).  See F1.

## Q4. Behaviour of each change: FAIL (F1)

- Error remembered inside each arm after the pop: same order as before.
  Base: the arm popped (`leave_plain_funcall`) and returned the Result;
  the layer remembered (base 4404-4408).  Head: `leave_plain_funcall`
  (rt:4538, 4610, 4670) then `remember_helper_error` (rt:4540, 4612,
  4674).  No answer, signal, frame or debugger entry changes.
- `is_bytecode` before `plain_bcall_entry`: not moved in effect; the base
  already filtered `closure_ref()` by `is_bytecode` before its entry
  tests (base 4576-4583).  An interpreted closure declines with nothing
  done in both.
- `native_funcall_in_subr`'s const array (rt:4930-4945): same calls;
  `invoke_subr(funcall, arguments)` gets the same slice.  No change.
- `invoke_native_apply`'s unchecked split (rt:4880): TOTAL is at least
  one and `stored()` has TOTAL words (rt:5110-5115).  Sound; no change.
- `direct_native_funcall` now calls `invoke_subr_many` inside
  `with_active`'s closure (base called it after): the same call; the base
  already ran Lisp (`invoke_native_funcall`) inside the closure, and
  `native_funcall_in_subr` called `invoke_subr` inside it.  No change.
- Quit points, collection, thread switch, debug-on-next-call,
  debug-on-exit: each arm's entry tests, frame and exit are the base's
  text; the guard rows (dnc rows, frames) agree.
- `direct_native_funcall`'s unchecked read (82c985f8): changes answers
  and crashes for a count of 0 (Q3).  F1.

## Q5. The guards: FAIL (F2)

Expected outputs come from GNU at test time (`both`, tests/cli_parity.rs
745-763, runs `oracle()` then Emaxx; `assert_same` compares stdout,
stderr, status).  I extracted both programs (scratch/r461rev/extract.py)
and ran them myself: 50b4a574's program, 190 lines, and 7807f563's, 20
lines: GNU, base and head identical, stdout and stderr (g1/, g2/).  No
Emaxx code path hands work to GNU; the tests use GNU only as the oracle,
as all of cli_parity does.

50b4a574 checks what its name says (every caller, call site and kind,
`backtrace-frames` inside each callee): a wrong arm (a native function
taken as a DEFUN subr, a closure in the subr arm, an interpreted closure
in the byte-code arm) or a declined call that recorded a frame would
change rows.  Its signals all come from declined calls, raised by the
full path; the native and subr arms' own `Err` arises only from
`native_funcall_exit_debugger` (rt:4524-4536, 4596-4608), which no new
row reaches (debug-on-next-call makes every arm decline).  The byte-code
arm's remembered signal is covered by the older
native_code_calls_byte_code_through_funcall_as_ffuncall_does
(`zz-nat-1 #'zz-bc-signal`), not by the new tests.  A gap, not a failure.

7807f563 does not check what its name says: its comment and message
state that comp--fwprop-call stops "the one call that would pass no
word"; the value-discarded form above compiles and passes no word, and
the test has no row of it, so it passes on the head that crashes.  F2.

## Q6. `apply`'s kept test: PASS

- Null half: protects nothing comp.c (emit_call_ref, 1098-1107) or the
  backend (backend.rs 1262-1277) passes: an lvalue's address.  Right.
- Count half: protects Fapply (0, &frame[0]), from `(apply)` and from a
  funcall of a variable found to hold `apply` (and, by the same dead-code
  route as Q3, a discarded one).  Ran the implementer's zero2.el and
  zero3.el (scratch/r461rev/z2/zero.txt): GNU `(zz-a00 nil)` ->
  `(wrong-type-argument listp :box)` and zero3 aborts (exit 134); base
  and head `(wrong-number-of-arguments #<subr apply> 0)`.
- GNU's answer is undefined: eval.c:2711 `Lisp_Object spread_arg =
  args[nargs - 1];` reads args[-1].  (The log cites 2703; the line is
  2711.  The log only; no code or message carries it.)
- Could the count half go?  The explicit 6-instruction test could be
  replaced without changing an answer: `invoke_native_apply` begins with
  `arguments.split_last()?` (rt:4843), which sends an empty slice to
  `invoke_subr_entry`, the subr's own call (the log says as much).  The
  protection itself cannot go: reading args[count - 1] unchecked would
  turn the answer above into a read below the frame.

## Q7. Anything else in the round's own change: FAIL (F1, F2)

- Unsafe contract not met: `direct_native_funcall`'s `# Safety` ("As
  comp.c's call: ARGUMENT_COUNT, at least one", rt:4016-4018) and
  `plain_native_funcall`'s ("as Ffuncall's NARGS is at least one",
  rt:4427-4430) are not met by comp.c's own calls (Q3).  F1.
- Comments and messages that misstate GNU: rt:4007-4011 ("no native code
  calls Ffuncall with no word ... comp--fwprop-call stops the
  compilation of the `(callref funcall)'"), 82c985f8's message (same),
  7807f563's message and test comment, and log §3 ("`funcall''s entry
  ... never gets a call the test protects").  F2.
- The probe figures in the messages and the log were not re-measured
  here.

## Findings

**F1 (82c985f8): native code's `(callref funcall)` crashes the head.**
GNU's comp.el emits Ffuncall (0, &frame[0]) for a funcall whose function
is found to be `funcall` and whose value is discarded (comp--dead-code
before comp--call-optim; comp--fwprop-call sees only `set`s).
`split_first_unchecked` then reads frame[0] and passes a count of
usize::MAX.  Evidence: Q3's table; with frame[0] `list` the head aborts
(134), a byte-code `&rest` function SIGSEGV (139), a native `&rest`
function aborts, `+` gives a native-ice; base answers
`(wrong-number-of-arguments #<subr funcall> 0)` for each.  Smallest
correction: put a count test back in `direct_native_funcall` before the
read (revert 82c985f8's runtime change, or `argument_count >= 1` alone,
the null half protecting nothing), and record `funcall`'s test by name
beside `apply`'s with this call as what it protects (brief item 3).

**F2 (7807f563, 82c985f8): the claim that no native code calls Ffuncall
with no word is false, and the guard lacks the row that shows it.**
Evidence: Q3, Q5, Q7.  Smallest correction: correct the comments
(rt:4003-4018, rt:4427-4430, the test's comment) and add a row of
the value-discarded form to the guard, printing only the condition's
symbol for frame[0] `car`, `list` and `+` (GNU and the base both print
`wrong-number-of-arguments`; the head aborts).

## Outside the round

- Native `(callref funcall)` (above): the base answers
  `(wrong-number-of-arguments #<subr funcall> 0)`; GNU's Ffuncall reads
  frame[0] and answers funcall_general's (`(void-function nil)`, or
  wrong-number-of-arguments with -1 through funcall_subr's violated
  `eassume (numargs >= 0)`).
- `(funcall '(autoload "f" nil nil nil) 1)`: GNU `(wrong-type-argument
  symbolp (autoload ...))`, base `(invalid-function (autoload ...))`
  (checked, scratch/r461rev/z3; the log reported it).
- No guard drives the native or subr arm's exit-debugger error through a
  plain arm (backtrace-debug on the callee's frame and a debugger that
  signals at exit).

## Re-check after the fix (341fc7c0, 63f44e98)

`git log 82c985f8..63f44e98`: 341fc7c0 "Test: native code's discarded
funcall of `funcall' passes no word", 63f44e98 "eval.c: native code's
Ffuncall with no word is funcall's own path"; the same two files only.
Binary bin/f461 (63f44e98, RELBUILD-DONE).  Same rules as before.

**F1: FIXED.**  `direct_native_funcall` tests `argument_count >= 1`
again before `plain_native_funcall` (rt:4029-4049) and sends any other
count to `invoke_subr_many` (rt:4050-4057), as the base did.  Every row
of the Q3 table on f461 (scratch/r461rev/z1/disc3-f461.txt,
disc4-f461.txt): nil, car, cons, list, `+`, byte code (&optional and
&rest), native (&optional and &rest), void symbol: each
`(wrong-number-of-arguments #<subr funcall> 0)`, exit 0, as on b461.
`plain_native_funcall` (rt:4448) has three callers, each with at least
one word: the entry (now tested, rt:4035), `invoke_native_apply` (TOTAL
= `given.max(1)` or more, rt:4897) and `native_funcall_in_subr` (`const
{ assert!(N >= 1) }`, arrays of 2 and 3, rt:4953); `split_first_unchecked`
has no other caller (rt:156 behind `split_first`'s own test, rt:4450).
No path is left where the dispatch gets fewer than one word.  The only
code difference from 6f29a58e at the entry is the null half, which stays
out: no caller passes a null address (Q3), and GNU does not test it.
`apply`'s probes (z2) on f461 answer as the base.

**F2: FIXED.**  The entry's comment (rt:4003-4022) now states the
discarded-value route correctly (comp--dead-code, comp--call-optim's
bare pattern, comp--fwprop-call seeing only a `set`; comp.el
2781-2802, 2885-2898, 2928-2965, 2688-2694) and that the count test
protects Ffuncall (0, &frame[0]); its Safety no longer claims a count
of at least one.  `plain_native_funcall`'s Safety (rt:4440-4446) names
the three callers' guarantees, which hold.  The test's comment, new name
and both commit messages describe GNU rightly: Ffuncall reads frame[0]
as the function with -1 arguments (eval.c 3067-3101, 3031-3065), and
funcall_subr's error path signals for a subr there (its `eassume
(numargs >= 0)` violated).  The new rows check the value-discarded call:
extracted from the test (scratch/r461rev/g3), the program prints 23
lines; GNU, b461 and f461 identical, stdout and stderr; the last three
are `(car wrong-number-of-arguments)`, `(list ...)`, `(+ ...)`.  On y461
(82c985f8) the same program aborts (exit 134, no output), so the rows
catch the regression.  The name ("answers as GNU's") holds for the
count-0 rows only at the condition's symbol, which the comment says.
The each-kind guard is unchanged and prints GNU's 190 rows on f461.

**F3 (63f44e98, comment only, minor).**  rt:4015-4017 says "that call,
and any count below one, is funcall's own path, whose arity check
answers as funcall_subr's does for funcall itself"; a negative count
reaches `invoke_subr_many`'s native-ice "negative native subroutine
argument count" (rt:6064-6077, the error at 6076), not an arity check.  No native code
passes a negative count (Q3) and the base behaves the same, so no
answer is wrong; the log's §6 repeats it.  Smallest correction: "a count
of 0 is funcall's own path ...; a negative one, which comp.c never
passes, is `invoke_subr_many`'s error".

**Anything else.**  No other code change: the code diff from 6f29a58e
to 63f44e98 is `split_first_unchecked`, the entry's test without its
null half, the `unsafe` calls of `plain_native_funcall` and
`native_funcall_in_subr`'s const array, all reviewed above.  Open, not
verified here: the log's §6 measures lex-rec +3.5 over the base on f461
(common461 allows 2 unless shown to be layout), puts it in the
collector's conservative stack scan by fn.py, and leaves it to the
landing side; I did not re-measure.
