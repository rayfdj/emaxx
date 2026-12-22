# Round 456 review: D4 stage S7, the MANY entry in the wrapper

Commits 272ea87a..206024e9 on wip/r456 (/home/user/emaxx-r456, HEAD 206024e9,
clean): 018dd293 (tests), 5332717a (call_by_facts), 206024e9 (the stage).
Programs and outputs: /home/user/emaxx-work/scratch/r456rev/ (run3.sh runs
GNU under `ulimit -v 3000000' and `timeout 60', then bin/b456 and bin/r456,
`--batch -Q', LANG=C LC_ALL=C, a HOME of each; outputs in out/).

## Verdicts

1. Answers: PASS.  2. State: PASS.  3. GNU's form: PASS.  4. Tables: PASS.
5. Tests: PASS.  No finding against the round.

## 1. Answers

- progA.el + zz-defs.el (63 natively compiled callers, each checked with
  `native-comp-function-p'; every row called twice): 107 rows, GNU = base =
  head byte for byte, plain; base and head also under EMAXX_GC_VERIFY=1.
  Covers minimums 0, 1, 2 and 4; counts 0, at and above the minimum;
  wrong-type, range, arith and format errors; hooks, `sort''s predicate,
  `run-hook-wrapped''s wrapper and `widget-apply''s function running Lisp
  and collecting; `handler-bind' (handler-bind-1), `funcall-interactively',
  `make-hash-table', `insert', `json-*', `encode-time', `make-byte-code';
  `throw' from inside the subr to a native `catch' (4 rows); `quit' by
  signal (2 rows) and by `quit-flag' set in a hook (the second hook does not
  run on any of the three); `apply' and `funcall' of the same subrs with the
  function a variable and a constant, including `(wrong-number-of-arguments
  #<subr format> 0)' and `#<subr widget-apply> 1' from funcall/apply.
- progB.el: fresh process loading the .eln made by progA (no compilation in
  the process), first and second calls of logxor, bool-vector,
  unibyte-string, widget-apply, run-hook-wrapped, json-serialize,
  make-byte-code, ...: 15 rows, all three equal, first = second.
- progC.el: recursion through run-hook-with-args-until-success from native
  code: deepest 794 then (excessive-lisp-nesting 1601), and 94/201 under
  max-lisp-eval-depth 200, on all three; `mapbacktrace' inside a hook run by a
  native `run-hooks' call shows no run-hooks frame on any of the three.
- progD.el: handlers and catch tags pushed and popped natively before a MANY
  call that signals or throws (no-catch, outer handler): all three equal.
- progF.el: objects made by native code and held only in the caller's MANY
  vector across `garbage-collect' plus allocation: all three equal, and base
  and head under EMAXX_GC_VERIFY=1 equal GNU.
- Below the minimum (progBelow.el): GNU segfaults (exit 139: native
  Fformat (0, args) is undefined); base `(wrong-number-of-arguments format 0)'
  (the symbol), head `(wrong-number-of-arguments #<subr format> 0)' for
  format, /, sort, run-hook-with-args, run-hook-wrapped (1), widget-apply
  (1), make-byte-code (3), funcall #'format; progE.el: the subr in the data
  is `eq' to (symbol-function 'format) on the head; progH.el: the uncaught
  message is GNU's funcall_subr text.
- Fast branch only for subrs whose general path was the direct call: all 53
  general MANY subrs (list53.py over both tables) have kind Other
  (runtime.rs DirectSubr::of_name, 2979-3028, by name only); for Other,
  invoke_subr (3181) went to invoke_other_subr (3254): the active call, the
  `direct' word, count >= min_args, `note_full_arity_entry' (never stores for
  MANY: the count never equals -2), the call.  The fast branch is that with
  the same word (`resolved_many_entry', abi.rs:344).
- 5332717a (abi.rs:364-389): NativeSubr::call has one caller,
  invoke_subr_entry (runtime.rs:3716); nothing outside native_comp reaches
  it (the interpreter uses descriptor().direct_entry(), eval/core.rs:682,
  841).  Fixed/optional subrs always arrive in range (wrappers pass the
  whole arity; comp.el pads; internal callers inspected, all in range); no
  fixed subr has max_args above 8 in either table, so GNU's no-upper-bound
  case for those cannot arise.  Native funcall/apply check the arity in
  DirectFuncallTarget::invoke (runtime.rs:4741) before the wrapper.
  UNEVALLED (-1) is skipped.  The check uses GNU's table range, so no
  in-range count is signalled.

## 2. State

call_many_subr (runtime.rs:3333-3354) + invoke_direct_subr (3281) against
invoke_subr_many (6426) + invoke_subr + invoke_other_subr at 272ea87a
(unchanged in the round): same ACTIVE_CALL read and abort, same direct word,
same Err path (remember_active_helper_error), no entered-subr, backtrace
record, eval depth, handler sync or quit check on either path (none in
GNU's emit_call_ref call either); the vector is the caller's in both, not
copied.  Skipped: the bounds/full-arity/kind/maximum/note tests, all true or
no-ops for these subrs.  Negative count (minimum >= 0) and null vector go to
invoke_subr_many unchanged; the library test's -1 rows compare with it.
Head wrapper disassembled (bin/r456 native_subr_1272): the stage's shape.

## 3. Form

No static, cache, table or second dispatch; the helper holds no string
literal (scanned-span literals 48 = 48, base and head); its name does not
match `\bcall\s*\(`.  One added test line matches that pattern with
"equal", a C primitive (anti_cheat tests, 28, pass).  The null test for every
minimum departs from the plan's wording, harmlessly (GNU never passes null).

## 4. Tables

Generators of 272ea87a and 206024e9 compiled with rustc 1.100.0 into
scratch/r456rev/gen/; CI recipe reproduces each committed Linux table
byte for byte; --reemit reproduces each committed Darwin table, and the head
generator re-emits the base Darwin table into the head's bytes.  Each table
differs in exactly 53 one-line hunks, invoke_subr_many(N, ...) to
call_many_subr(N, MIN, ...), same N, MIN = the entry's min_args.
anti_cheat.rs unchanged; generator's scanned span untouched.

## 5. Tests

018dd293 precedes 5332717a and 206024e9.  many_entries_answer_as_invoke_subr
passes plain and under EMAXX_GC_VERIFY=1 (gate); the cli_parity test passes
plain and verify, run directly under ulimit and timeout 60 (44.5 s); its
program run by run3.sh: 71 rows, GNU = base = head.  018dd293's non-test code
is 272ea87a's (abi.rs: comment and two cfg(test) fns; runtime.rs hunk inside
`mod tests'), whose native `(format)' answers with the symbol (base run), so
the `format (list)' row fails there.  Round audit: 0 hard findings.  No
forward to GNU, test-name keying, lint suppression or attribution.

Nits: 018dd293's message says twenty subrs for the library test (eighteen).
bin/r456 was built from 5332717a plus the stage's uncommitted files
(build.log); the gate binaries are of the committed source.

## Outside the round

- Native `(<)' (and the other comparisons) with no argument: GNU t
  (arithcompare_driver), Emaxx signals (base symbol, head subr);
  `(file-name-concat)' likely the same class by reading fileio.c:844.
