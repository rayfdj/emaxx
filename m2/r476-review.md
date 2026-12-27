# Round 476 review: D4 S24's guard, a function cell holding t, S24's result

Under review: 3b62b255..d74265ce on wip/r476 (f65d068d, fdf3f901, 701843ce,
7643124f, d74265ce), plus the landing side's uncommitted forms A and R
(bin/h476a, bin/s476r) and the exclusion (bin/h476x).  GNU 636f166c.  Base
bin/b476a, head bin/h476f (701843ce's release, 0 dirty).  Scratch:
scratch/r476rev/ (programs b1.el to b3.el; the guard's and the t test's
programs taken from cli_parity at d74265ce; outputs *-gnu/base/head.txt;
measures np/, st/, pr/, q6/, q7/; tools/ holds the parsers).  Every GNU run was
under `ulimit -v 3000000` and `timeout 60`, every Emaxx run under `timeout 120`.
Two short startup callgrinds (st/di-*.cg) overlapped the last probe runs; all
other valgrind runs were one at a time.  No cargo, no git in emaxx-work, nothing
changed in emaxx-r476.

## Verdicts

| Q | Verdict |
|---|---|
| 1 Scope | PASS |
| 2 The t fix against GNU | PASS in behaviour; comments FAIL (F1) |
| 3 Behaviour | PASS |
| 4 The guard | PASS, except F3 (a gap in the Edebug rows) |
| 5 Cost | PASS (a, c); b: unchanged code, round 474's kind of evidence only, +14,186 here |
| 6 S24's result | PASS on figures, listings and builds; one false sentence (F2) |
| 7 The exclusion | PASS on the rises; of the falls only funcall-subr's is the removed test |
| 8 Anything else | F1, F2 |

## 1. Scope: PASS

- `git diff --numstat 3b62b255..d74265ce`: docs/plans/d4-native-subrs.md
  90/7, src/lisp/eval/bindings.rs 25/10, tests/cli_parity.rs 613/0.  The
  only source change is 701843ce in bindings.rs.  Its added lines contain no
  `static`, OnceLock, thread-local, cache, `#[allow` or `#[expect`.  It adds
  one private `#[inline(always)] fn indirect_function_step` (bindings.rs:87-98),
  changes the in-line test from `symbol_cell().is_none()` to `!is_symbol()`
  (:888), and the walk now steps by the helper (first step, loop, tortoise).
  No table, tag, fast path or dispatch is added.  The in-line test is the
  existing test, eval_sub's "Optimize for no indirection".
- Binary: a normalized objdump of all 11,116 function names
  (tools/wholedis.py, wd-*.txt) finds 0 added, 0 removed and 88 differing.
  These are callers that inline the lookup (the in-line test `cmp $0x80; setb`
  became `cmp $0x60; sete`), the chain walk itself, and padding and path-string
  noise.  direct_native_funcall, invoke_plain_bytecode_funcall and
  run_verified are identical, so `funcall`'s path is the base's.
- The debug_assert (bindings.rs:928-932): the old form was
  `matches!(raw(tortoise).map(kind), Some(Kind::Symbol(_)))`.  The new form is
  `raw(tortoise).and_then(indirect_function_step).is_some()`.  Each says "the
  tortoise's cell exists and is the walk's step", under the walk's own step.
  With t now a step, the old form would fire falsely on a chain through t.  The
  new one still fails if the walk or the tortoise ever passes a cell that is not
  a step.  It is the same invariant, not weakened.

## 2. The t fix against GNU: behaviour PASS, comments F1

- GNU follows t at three places.  eval_sub, eval.c:2531-2535, runs
  `fun = XSYMBOL (fun)->u.s.function, SYMBOLP (fun)` then indirect_function.
  funcall_general, 3035-3037, does the same and signals void-function with
  ORIGINAL_FUN at 3047-3048.  indirect_function, data.c:2519-2520, loops
  `while (SYMBOLP (object) && !NILP (object))`.  t is SYMBOLP, so a cell
  holding t leads to t's own cell.
- The head follows t in both places.  The in-line test sends a SYMBOLP cell to
  the walk; the walk steps through t (lispsym's t, types.rs:234) to t's cell.
  When that cell is void, the first walk step answers `VoidFunction(symbol
  called)`.  Rows in b1-*.txt: eval (lexical and dynamic), funcall, apply,
  mapcar, byte code and native code all answer `(void-function zz-to-t)`,
  `(void-function zz-a2)` and `(void-function zz-a1)`, as GNU does.  The base
  answers `(invalid-function ...)`.
- `is_symbol` (types.rs:2731) takes nil, t and every symbol cell (the symbol
  tag, any word but the unbound marker).  `bare_symbol` (:2753) takes the same
  set and answers lispsym's cells for nil and t.  Neither takes a symbol with
  position, with `symbols-with-pos-enabled` nil or t, because it is a
  vectorlike.  So the step is BARE_SYMBOL_P && !NILP.  That is GNU's SYMBOLP
  only while the flag is nil; with the flag t, SYMBOLP takes a symbol with
  position (lisp.h:1114-1118, XSYMBOL 1158-1166).  Row `swp-cell`:
  `(fset 'zz-swp (position-symbol 'car 5))` called with the flag t gives GNU 1;
  the base and the head both give `(invalid-function zz-swp)`.  This was there
  before the round (outside it), but the new comments call the step SYMBOLP
  (F1).
- The cycle: Ffset refuses a cycle through t on both GNU and Emaxx (data.c
  905-908).  `(fset t 'zz-a2)`, with zz-a2 -> zz-a1 -> zz-to-t -> t, gives
  `(cyclic-function-indirection t)`.  `(fset t 'zz-cyc)` then `(fset 'zz-cyc t)`
  gives `(cyclic-function-indirection zz-cyc)` (b1 row `cycle`, equal on all
  three).  No Lisp-made cycle reaches the walk's tortoise.  By reading, t is
  an ordinary node to it (compared as lispsym's SymbolName), so a cycle made
  another way would still be met.

## 3. Behaviour: PASS

b1.el has 76 rows: t's cell void, then holding `car`, then an interactive
lambda with modes, then a macro, then a keymap, plus a command-modes property,
the cycle and a symbol with position.  b3.el covers Fapply's own path
(numargs >= 2).  Head against GNU: 4 lines differ (below), all four alike at the
base.  Base against GNU: 35 lines differ.  Every base-to-head change is to GNU's
answer:

- calls by eval, funcall, apply (both of Fapply's paths), mapcar, byte code
  and native code;
- func-arity and documentation, which now name the symbol given instead of
  `(void-function t)`;
- functionp t, commandp t, interactive-form, command-modes and func-arity of a
  macro once t's cell is filled;
- keymapp and lookup-key through zz-to-t;
- eval of a macro in t's cell, which now expands.

Unchanged and already GNU's: indirect-function, fboundp, symbol-function.
EMAXX_GC_VERIFY=1 prints the same (v-*.txt).

The three callers the log names stay different from GNU.  The base answers
the same, so each is outside the round:

- Fmacroexpand's walk (`macro_position_function_symbol`, bindings.rs:952)
  stops at t.  `(macroexpand '(zz-to-t 1))` gives GNU `'(expanded 1)` and the
  head `(zz-to-t 1)`.
- keymap.rs's `indirect_function` (keymap.rs:87, "nil and t have no
  function") makes `(keymapp t)` nil where GNU says t.
- command-modes' walk (buffer_meta.rs:950) differs more widely than "stops at
  t".  It jumps to the chain's end through `lookup_function_symbol`, so it
  never reads an alias's or t's `command-modes` property.  b2.el: GNU `(m1)`,
  `(mt)` and `(mt)`; the head nil, nil and nil.  `(command-modes t)` is nil
  because Kind::T is not Kind::Symbol.

## 4. The guard: PASS except F3

- Run directly (g-*.txt): the head prints GNU's output exactly on all five
  programs (86, 41, 229, 229 and 28 lines).  The base differs only in the three
  zz-to-t rows of the first program and the 18 rows of the t test.  The
  expected values are GNU's own output at test time (`assert_same`,
  cli_parity.rs:757), so none is hard-coded.  No test is changed or removed (0
  deleted lines in tests/).  No code path hands work to GNU: only cli_parity's
  harness runs GNU, as its oracle.
- Each row checks what its name and comment say.  Arities 7 and 8 are tested at
  every count, fixed and optional, natively compiled and asserted so.  A
  dynamic native function and the other vectorlikes are covered, and a
  symbol with position under both flag values.  The quit rows show the debugger
  with `(error (quit))` and the callee then running.  The gc rows (6 of them)
  show the callee's frame first in post-gc-hook.  The depth row gives
  `(counts 0 3)`.  The debugger rows return, throw and signal.  Every eval.c,
  bytecode.c, doc.c and lisp.h line cited was checked against 636f166c.
- The Edebug rows: GNU prints the same with and without Edebug, and so does the
  head (`cmp` of the two outputs each).  Without Edebug the native funcall of
  backtrace-eval captures nothing: runtime.rs:5330 passes no name, so only
  Edebug makes it capture.  So the second program runs the capture path (with
  Edebug entered the entry declines, then the full path captures) and checks
  its answers.  It cannot fail if the capture were dropped.  The comment
  (cli_parity.rs:6997-7001) and the commit message say only that GNU answers
  alike, which is honest, but the brief's row "of Emaxx alone that it still
  happens" is missing (F3).

## 5. Cost: PASS (a, c); b rests on round 474's kind of evidence only

a. One session, kp.py (unit.py's measure, --dump-instr), np/np-*.txt:

| Probe | Base | Head | Base again | Log (base, head) |
|---|---|---|---|---|
| native-funcall | 342.1 | 342.2 | 342.2 | 342.2, 342.2 |
| native-funcall-subr | 191.2 | 191.2 | 191.2 | 191.2, 191.2 |
| native-funcall-native | 188.2 | 188.2 | 188.1 | 188.1, 188.2 |
| native-apply | 553.2 | 553.1 | 553.1 | 553.2, 553.1 |
| native-mapcar | 4,657.2 | 4,656.9 | 4,657.2 | 4,657.1, 4,656.8 |
| native-maphash | 3,076.1 | 3,076.2 | 3,076.2 | 3,076.1, 3,076.2 |

GNU: funcall 316.0, base 50.0, apply 545.0.  Every figure agrees with the log
within 0.5.  `funcall` against GNU: (342.2 - 51.2) - (316.0 - 50.0) = +25.0,
6.5 over 18.5 (the log +25.1).

b. Startup (st/startup.txt), four runs each, minimal environment, work
directories of one length:

- base 111,482,210 mean (spread 2,554); head 111,496,396 (spread 3,243); base
  again 111,482,402.
- Head minus base: **+14,186**, not the log's +5,692.  The two base sets agree
  within 192.

By function (fn.py's annotate parse, tools/fns.py), at PAD min and 1000, two
pairs each:

- Totals: +14,064 and +12,208 at PAD min, +8,215 and +6,336 at PAD 1000.  The
  base against itself: -1,429 to +1,968.
- glibc's memcmp: +14,424, +14,556, +7,589 and +7,452.  It gets the same 1,992
  calls from name_facts (38,192 -> 52,654 Ir; tools/calls.py), and its
  page-cross branch (`and $0xfff; cmp $0xfe0; jg`) is taken 1,820 more times
  (st/mc-*.txt).
- Constant in all four: coding_id_symbol +3,104, load_coding_system +1,600,
  coding_spec_of_key +496, buffer_meta's `lifted` +290, standard_hash_entry
  -4,176, hash_table_lookup -1,140, lookup_function_symbol_chain -628.
- The rising functions run instruction sequences identical to the base's.
  Their normalized objdump is identical; `lifted`'s executed instructions
  differ only in immediates, the static symbol base 0xf35f40 -> 0xf35c00, and
  in hash-probe counts (31 -> 46).
- Changed functions run at startup only fall: the chain walk -628,
  function_value_p -60.  The exceptions are initialize_interpreter and
  do_auto_save, +2 each from executed jump-erratum pads (st/ch-*.n).

So the rise is in unchanged code only.  It does not meet round 471's test: in
this session the head is above the base in every run and every environment.
Only the log's PAD-1000 pair (+1,119, -1,403) touches zero, within the base's
own spread.  The placement rests on round 474's per-instruction kind of
evidence alone.  Read literally, "no function of the binary rises" is not
met: four functions of the binary rise, in identical code.  The landing side
places it.

c. unit.py, base / head / base again (pr/units.txt):

- callint: 1,159,982.7, 1,159,911.0, 1,159,980.5.  The head is -71.7 here, so
  the log's +42.9 is not reproduced; it is within 50 either way.
- mapcar-bc: 33,499.2, 33,501.0, 33,490.2, so +1.8, with the base itself
  varying by 9.0.
- mapcar-bc by fn.py: +12.7 at PAD min and -9.5 at PAD 1000.  Only startup's
  one-off functions differ (pdumper_load, hashbrown insert, bigint); no loop
  function does.  Noise, confirmed.

## 6. S24's result in the plan: PASS on figures, listings and builds (F2 for one sentence)

- Measured here: form A funcall 349.1 (+7.0 against 342.1, +6.9 against
  342.2) and apply 556.1 (+2.9, +3.0).  Form R funcall 349.2 (+7.1, +7.0) and
  apply 556.2 (+3.0, +3.1).  All inside the stated +6.9 to +7.1 and +2.9 to +3.1.
- By function, the plan's figures hold (q6/; the implementer's kept cg
  files re-parsed with tools/cgins.py):

| Function | Base | Form A | Form R |
|---|---|---|---|
| the byte-code arm | 121 | 94 | 109 |
| direct_native_funcall | 58 | 92 | 77 |
| Fapply's entry (native_subr_0908) | 177 | 207 | 192 |
| mapcar1 | 89.6 | 125.9 | 110.1 |
| Fmaphash | 69.2 | 102.2 | 86.2 |
| the native arm | 129 | 121 | 122 |
| the subr arm | 121 | 121 | 122 |

  So the arm saves 27 (A) or 12 (R), and the callers pay +30 to +36.3 (A) or
  +15 to +20.5 (R).  The brief's "33-36" leaves out Fapply's +30.
- The listings support the explanation.
  - Form A's caller spills the shell pointer (`mov %rax,0x10(%rsp)`) and ACTIVE
    (`cs.. mov %rdi,0x18(%rsp)`, then a `nop`) at the shared record, spills the
    index (`mov %rsi,0x8(%rsp)`) and reloads it for the call.
  - Form A's arm spills the index (`mov %r8,0x8(%rsp)`), makes index + 1 and
    spills it, reloads it for `cmp %r8,(%rdi)`, and remakes the frame offset
    with `mov; mov; shl $5`.
  - Form R's caller spills and reloads the shell pointer and the words, plus
    pads.
  - The base's 4 are where the plan says: `mov %r15,%rsi` before the call,
    `test $0x1,%al` (and its `je`) after it, and `mov $0x1,%eax` in the arm.
- Each build is the form named.  Each build.log shows f65d068d with 2 dirty
  files, and each diff touches 2 files (form A and form R: variables.rs and
  runtime.rs; the exclusion: core.rs and runtime.rs).  formA.diff was written at
  12:51, before h476a's build at 12:56, and is identical to formA-final.diff.
  h476a holds `enter_native_funcall` and `native_funcall_general` and no
  `invoke_native_funcall`; s476r also holds `native_funcall_cold` and
  `native_funcall_general_recorded`.  h476x has no new symbols and lacks the
  base's `cmp $0x355200,%r13; je`.
- Name 7: 5.8 defines "(b) shown" as a GNU form built that gave no fewer
  instructions.  Form A, GNU's order (the record before the dispatch, SUBRP
  before CLOSUREP), was built and gives +6.9 on `funcall`, the piece's probe.
  Form R is close to GNU's order.  So the record meets 5.8/5.9's letter, and no
  other of the seven names fits.  Two caveats for the landing side:
  - The 4 are the base's own structure (S11's decline), not LLVM's code of
    GNU's form; the form's extra spills are what fit that name.
  - GNU's form is cheaper on funcall-native (-8.0), native-mapcar-nat (-57.7),
    native-maphash-nat (-70.1), native-apply-nat (-8.9) and probes.sh's
    native-mapcar (-29.4).  So the kept form is a trade, not strictly superior;
    the table shows this, but "each built and dearer" (plan:1836) holds only
    for `funcall`, `apply`, `mapcar` and `maphash`.
- Arithmetic: about 340 gives +23, 4.5 over; A2.3's 348 gives +31.  Consistent
  with 5.7 (d74265ce).

## 7. The exclusion: PASS on the rises; the funcall-native fall is not the removed test

h476x against the base, here: funcall-subr 190.1 (-1.1), funcall-native 186.1
(-2.0), mapcar 4,677.1 (+19.9), maphash 3,086.1 (+10.0), funcall +1.0, apply
+0.9; native-mapcar-nat 3,049.4 -> 3,069.4, native-maphash-nat 1,396.1 ->
1,416.1 (np/nat.txt).  By instruction (q7/*.n):

- mapcar1: per unit of ten elements, +10 `nopl 0x0(%rax,%rax,1)`, +9
  `nopl (%rax)` and +1 `xchg %ax,%ax`, each before a fused cmp+jcc that now
  starts on a 32-byte boundary (bc0d60, bc0d80, bc1120).
- Fmaphash: +10 `nopl` before `cmp %rax,%rbp; jb` at bb7600.
- native-mapcar-nat: pads +30, one `jmp` -10.
- native-maphash-nat: pads +20.

All of these are executed jump-erratum padding (.cargo/config.toml:55-56) in
the in-line Ffuncalls.  Confirmed.

- funcall-subr's -1: the removed `cmp $0x355200,%r13; je` (-2), plus one
  instruction of register reallocation (+1).  Confirmed.
- funcall-native's -2.0: **not** the removed test.  The base's native path
  never executes it (0 occurrences in its listing).  Real instructions go 127
  -> 124 (a spill and two reloads of the frame offset gone) and pads 2 -> 3.
  It is reallocation and layout, which matters for the landing side's trade.

## 8. Anything else: F1, F2

Every other new or changed comment checked holds: the GNU line citations in
the three guard comments and the t test, the fix's commit lines (Fapply's read
is 2728-2735; "2729-2735" names the cell's read), the plan's figures and
tables against np-*.txt and m2/probes/r476-*.txt.

## Findings

**F1 (comments: SYMBOLP named for BARE_SYMBOL_P).**
- What is wrong: bindings.rs:87-90 ("the symbol whose cell comes next when it
  is SYMBOLP and not nil") and :883-886 (`SYMBOLP (fun)': ... a symbol (t
  too)`) describe the step as SYMBOLP.  701843ce's message adds "It now steps
  as indirect_function does ... (SYMBOLP, t included)".  The code tests
  `is_symbol`/`bare_symbol`, which is BARE_SYMBOL_P.
- Evidence: with `symbols-with-pos-enabled` t, GNU's SYMBOLP (lisp.h
  1114-1118) follows a symbol with position in a cell; the head does not (row
  `swp-cell`: GNU 1, head `(invalid-function zz-swp)`).  The guard's comment
  "(3035-3037: t is a symbol, nil is not)" (cli_parity.rs:6562) is also loose:
  nil is SYMBOLP, and it is `!NILP` that excludes it.
- Correction: say "BARE_SYMBOL_P (SYMBOLP as `symbols-with-pos-enabled` nil
  reads it)" in both comments, and note the positioned-symbol cell as a known
  difference.  Write "nil excluded by !NILP" in the test comment.

**F2 (plan: a claim the evidence does not support).**
- What is wrong: S24's result (plan:1797-1799) reads "probes.sh: `lex-rec`
  +8.2 and +5.2, `replace-match` +11.2 and +3.9, `callint` -1,034.5 and
  -912.4, the rest within 2".
- Evidence: m2/probes/r476-a.txt and r476-r.txt against r476-b.txt give
  native-funcall +7.1 and +7.0, native-apply +7.0 and +6.9 (probes.sh's apply
  spreads one element, so it takes Ffuncall's path; the table shows only
  run.sh's `apply` +2.9), native-mapcar -29.4 and -26.8, and callint-p -14.0
  and -9.9.
- Correction: list those four rows.

**F3 (guard gap, not a regression: S24 did not land).**
- What is wrong: the Edebug rows cannot detect a lost native capture, and the
  row r476.txt asked for, "of Emaxx alone that it still happens as at the
  base", is absent.
- Evidence: GNU, the base and the head print the same output with and
  without Edebug, and runtime.rs:5330 captures only under Edebug.  A
  library-level row on the frame's `lexical_context`, as eval_02.rs:5920-5958
  does for an interpreted call, was not tried.
- Correction: add that row before S24 is attempted again, or say in the test
  comment that these rows cannot tell the capture from its absence.

## Outside the round (each the same at the base)

- Fmacroexpand's walk (bindings.rs:952) stops at a cell holding t: a macro in
  t's cell expands only in GNU.
- keymap.rs:87 treats t as having no function: `(keymapp t)` is nil where GNU
  says t once t's cell holds a keymap.
- command-modes (buffer_meta.rs:950) skips every intermediate alias's and t's
  `command-modes` property (GNU `(m1)` and `(mt)`, Emaxx nil), and
  `(command-modes t)` is nil.
- A symbol with position in a function cell, called with
  `symbols-with-pos-enabled` t: GNU follows it; Emaxx signals
  invalid-function, though `indirect-function` follows it.
