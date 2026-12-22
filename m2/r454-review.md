# Review of round 454 (D4 stage S5): 970106c6..702d9868 on wip/r454

Reviewer's notes.  Read: the review brief, /home/user/emaxx-r454/AGENTS.md
(the HANDOVER pointer only; nothing edited), the plan
docs/plans/d4-native-subrs.md §1.5, §2, §3 and S5 (line 237), the
implementer's brief briefs/r454.txt, then the log m2/r454-log.md.  Nothing in
/home/user/emaxx-r454 was edited, checked out, built or cleaned; `git status`
stays clean at 702d9868.  No valgrind, no callgrind, no new emaxx build.  The
landing side's gate (pid 12787, user gate) was running throughout and was not
touched.

Programs and outputs: /home/user/emaxx-work/scratch/r454rev/
(`run3.sh PROG.el` runs a program with `--batch -Q -l`, LANG=C LC_ALL=C,
HOME a scratch directory, on GNU /home/user/emacs/src/emacs, the base
bin/b454/emaxx and the head bin/r454/emaxx, and compares stdout and stderr
byte for byte; `reach.sh LABEL PROG.el` counts, under gdb with ignore
counts, entries into the twelve generated wrappers and into
invoke_subr_many / invoke_kind_subr / invoke_word_level_subr /
invoke_variable_subr; every caller in every program is `native-compile'd
and checked with `native-comp-function-p').

Commits: 72b39b15 (Test, tests/cli_parity.rs only), 014b7a58 (nine probes),
702d9868 (runtime.rs, generator, both tables).  Messages and files carry no
attribution line (grep of the messages and of the added lines for a
trailer or a tool's name: nothing).

## 1. The answers — PASS

Code read: runtime.rs 6341-6362 `invoke_fixnum_arithmetic' is the base's
two-fixnum block of `invoke_word_level_subr' (runtime.rs 3467-3512, still
there) moved verbatim: two fixnums, `+'/`-' in i64 (two 62-bit fixnums cannot
overflow it), range test against MOST_NEGATIVE/POSITIVE_FIXNUM (6981-6982),
else `invoke_subr_many' (the base wrapper's call).  Max/min return the first
word unless the second is strictly greater/less (6353-6354), as
minmax_driver keeps accum (data.c 3426-3437); for two equal fixnums the two
words are the same word, so "which word" is unobservable.  The fast case
only takes two fixnums, for which GNU's Fplus/Fminus/Fmax/Fmin never signal.
`direct_native_member' (4144) keeps the arm's guard (3621: bare-symbol tag or
fixnum, else the subr's entry).  The five variable entries (4161-4195) pass
their kind as a constant to `native_variable_entry' (3348), which is the
base's `invoke_variable_subr' body unchanged (the diff touches only its
signature and doc comment).  mapcar/maphash (4106, 4124) are with_active,
entered_subr, invoke_native_mapcar/maphash, else invoke_subr_entry — the
order invoke_word_level_subr ran them in (none of its earlier arms matches
these kinds).

Programs (all three outputs byte-identical, stdout and stderr):
- arith.el, 1,781 rows: +, -, max, min of 22 x 15 operands (0, ±1, -7, 3,
  both extremes and their neighbours, the bignums one past, 4*hi, 1.5, ±0.0,
  NaN, ±inf, a marker, nil, a string, a symbol), exact results at and past
  the extremes ((+ hi 1) bignum, (+ (1- hi) 1) fixnum hi, (- lo hi), ...),
  `-' of one (negate's fallback: lo -> bignum, (1+ hi) -> fixnum lo, floats,
  marker, nil), and 0/1/2/3 operands through native `funcall' (symbol and
  subr object) and `apply'; each row with fixnump/bignump/floatp/which
  argument it is eq to/isnan.  gdb: 441/454/439/439 entries into the +, -,
  max, min wrappers for the rows (funcall/apply of 0 to 3 operands among
  them).
- varmem.el, 459 rows: member of fixnums, bare symbols, positioned symbols,
  nil, t, a keyword, bignum, float, string, circular, dotted and non-lists,
  under symbols-with-pos-enabled nil and t, direct and through funcall;
  boundp, default-boundp, default-value, local-variable-p (1 and 2 args) of a
  plain, a void, a buffer-local (defvar-local and make-local), aliases (to a
  plain, a buffer-local, fill-column, a void), fill-column,
  case-fold-search, gc-cons-threshold, load-path, buffer-file-name,
  major-mode, nil, t, :kw, most-positive-fixnum, a defconst, a watched
  variable, 5, "s", a cons, a positioned symbol (also under the flag t);
  local-variable-p with nil, the current, another live, a killed and a
  fixnum buffer; set-default of all of those, inside a let and after it.
- t1.el / t2.el: the round's two cli_parity programs extracted verbatim.
- tramp.el: the five subrs advised after their native callers were
  compiled (comp.c 4591 trampolines): the slots still lead to the advice.
- With EMAXX_GC_VERIFY=1 and gc-cons-threshold 20000, the head's arith,
  bt, t2 and varmem outputs equal GNU's (varmem's three gc-cons-threshold
  rows differ only because the run sets that variable).
No row where a fast path answers what GNU signals, signals what GNU answers,
or signals other data.

## 2. State — PASS

- No handler sync is left to drop: `git grep sync_handlers\|handlers_in_sync
  970106c6 -- src' is empty; f21d3d45 is an ancestor of 970106c6.
  `entered_subr' (3439) is a table lookup that remembers an error only past
  the table.
- The base path for these subrs was wrapper -> invoke_subr(_many) ->
  kind byte -> invoke_kind_subr -> invoke_variable_subr or
  invoke_word_level_subr (with_active, entered_subr) -> the same callees.
  The only state it touched that the entries skip is the kind byte's
  one-time store (of_subr_slow, 3113), read by invoke_subr alone.  No
  backtrace/specpdl record, lisp-eval depth or quit check is on that
  dispatch; those happen in the callees (funcall of the mapped function,
  invoke_subr_entry), which both paths call alike.  GNU's freloc call
  (comp.c 865) skips the same: no frame, no depth, no quit.
- The arithmetic fast path reads no active call at all (the base's
  with_active would have aborted with none; unobservable).  Nothing on any
  fast path allocates, signals or runs Lisp before the answer.
- bt.el (15 cases) and bt2.el (11 cases, one process each because GNU enters
  the debugger once per input event): signals from inside mapcar's (list,
  vector, string; byte-code, interpreted, symbol and native-lambda callee)
  and maphash's function and from set-default's watcher, with the callee's
  `backtrace-frames' and the debugger's frames (debug-on-signal), caught by
  the native function's condition-case and by the caller; plus
  excessive-lisp-nesting depth through mapcar/maphash/set-default/+:
  identical on GNU, base and head.  A direct call records no mapcar /
  maphash / set-default frame on any of the three; a call inside the native
  function's own condition-case does on all three (GNU's comp.el leaves it a
  funcall: shape.el, `(t boundp 1)' only in the condition-case form).

## 3. GNU's form — PASS

`invoke_fixnum_arithmetic' has `invoke_numeric_comparison''s signature,
guard and fallback (6296-6316 against 6341-6362); the operation is an enum
constant of the generated entry, as Fplus passes Aadd and Flss ARITH_LESS.
No table, cache or static; neither function has an out-of-line symbol in
either release binary (inlined into the wrappers).  The fallback re-enters
the cascade, whose two-fixnum arms for these kinds stay (plan: S10), exactly
as the comparisons' fallback does.  `native_variable_entry' is one body for
both paths; in the head `invoke_variable_subr' shrinks from 0x5a5 to 0x72
bytes because the with_active closure is now one shared out-of-line function
(the log says so) — same body, same order.  Nothing outside native_comp
changed; the interpreter and the VM call primitives through dispatch, not
the generated words (only native funcall/apply use `descriptor.function',
runtime.rs 4934).

## 4. The generator and the tables — PASS

- driver_native_target (485) and wrapped_native_target (512) lie between
  `fn direct_native_target' (378) and `fn read_min_arg_constants' (519); the
  eight fixed entries are in indexed_native_target.  Every selection goes
  through assert_entry_arity (264, 294, 312, 324); wrapped also asserts a
  fixed arity.  The old cons (max_args 2) and comparison (-2) asserts are
  the same arities.
- Re-emitted in scratch/r454rev/gen with rustc +1.100.0 (CI's recipe;
  generate_native_subrs /home/user/emacs/src /home/user/emacs/src/emacs;
  rustfmt +1.100.0): the base generator reproduces both base tables, the
  head generator both head tables (Darwin by --reemit of 970106c6's Darwin
  table), byte for byte; re-emitting each head table is a fixed point.  Each
  diff is 52 lines, the twelve wrappers' bodies only (indices and names
  checked: Linux 1161 mapcar ... 1306 boundp; Darwin 1150 ... 1295).
- T2: anti_cheat.rs is unchanged; t2_literals.py replays its scan
  (anti_cheat.rs 931-975) on both revisions: the set of GNU primitive names
  is the same 90; the 20 new literals are runtime identifiers
  (FixnumArithmetic::*, FixnumComparison::*, direct_native_*, invoke_*).
  anti_cheat::gate_tests::native_comp_fast_paths_are_audited_against_gnu_c
  passes.

## 5. The tests — PASS (one finding)

- 72b39b15 holds both cli_parity tests and only them, two commits before
  702d9868, which does not touch tests/.  Both programs give GNU's output on
  the base and the head (byte-identical stdout and stderr, stricter than
  assert_same, which drops primitive frames).
- Reach (gdb, rows minus a control that stops after the native-compile):
  t1 enters +, -, max, min 114, 124, 114, 114 times; t2 enters mapcar,
  maphash, member, boundp, default-boundp, default-value, local-variable-p,
  set-default 20, 4, 11, 8, 4, 7, 8, 9 times; on the head
  invoke_variable_subr is entered 0 times in every program.  t2's calls sit
  in the native function's condition-case, so they reach the entries
  through native funcall (invoke_plain_builtin_funcall -> the subr's
  function word = the new entry), not the direct freloc call its comment
  names (tests/cli_parity.rs 3333-3334); my varmem/bt2 programs cover the
  direct shape.
- Discrimination: t1's two-fixnum rows include sums and differences past
  both extremes (a wrapped fixnum would print a different number and
  fixnump t) and both orders of max/min; t2's string and float member rows
  would catch a widened member guard; the temp-buffer default-value row
  catches a local-for-default mixup.  No t2 row tells boundp from
  default-boundp (no variable is local with a void default).
- The agreement test: READING_ENTRIES (runtime.rs 9483-9503) gives member,
  boundp, default-boundp, default-value and local-variable-p to
  `assert_entry_agrees', which calls native_subr_address(index), over every
  sample / every pair, under symbols-with-pos-enabled nil and t
  (9625-9672); the generator-span cross-check (9556-9610) accepts the
  driver's operation.  Passes, with the six contract tests and the
  anti-cheat test, on the existing gate test binary (built 08:40 from the
  head's sources; it contains native_variable_entry's closure).
- Finding: the fast-path inventory's contract tests for mapcar, maphash,
  member, max, min and the five variable subrs (anti_cheat.rs 563-665) call
  `invoke_subr(index, ..)' (runtime.rs 10686-10752 call_mapcar,
  call_maphash, call_named_subr; 17760-17766 for min/max): the kind-byte
  path, which native code stops taking in this round.  They passed before
  as coverage of the production path; now they cover the bypassed one.  The
  new entries' coverage is the agreement test (member and four readers),
  native_arithmetic_follows_... (+, -) and the two cli_parity tests; the
  set-default, mapcar and maphash entries in the direct freloc shape are in
  no committed test.  No behavioural consequence found.
- Nothing else: no forward to GNU, no test-name keying, no lint
  suppression, no attribution.  `python3 tools/round_audit.py --base
  970106c6': HARD 0; 646 changed lines; tests +2/-0; assertions +2/-0.
  Not run: the cli_parity tests through cargo (they re-dump the image in
  the worktree's target; the programs were run three-way instead).

## Outside the round

- None.
