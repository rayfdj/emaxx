# Round 457 review: D4 stage S8, the static entries

Commits 15bc0c85..a76d294d on wip/r457 (/home/user/emaxx-r457, HEAD a76d294d,
clean): a3cb8640 (test), 757d33d0 (stage), 7ad7daef, 2a4a7c81, 0daa1b34 (test),
defa18b8, a76d294d.  Programs, outputs and the re-emitted tables:
/home/user/emaxx-work/scratch/r457rev/ (run3.sh runs GNU under `ulimit -v
3000000' and `timeout 60', then bin/b457 and bin/r457, `--batch -Q', LANG=C
LC_ALL=C, a HOME of each; outputs in out/).  bin/r457 is a76d294d's tree: its
build.log records 0daa1b34 plus 2 modified files (loading.rs and variables.rs,
both last written 23:12:29, before the 23:16 build; no file of src, tools or
tests is newer than the build), committed unchanged as defa18b8 and a76d294d.

## Verdicts

1. Answers: PASS.  2. State: PASS.  3. GNU's form: PASS.  4. Tables: PASS.
5. Frame and tests: PASS.  No finding against the round.

## 1. Answers

- progA.el + zz-defs.el (67 natively compiled functions, each checked with
  `native-comp-function-p'; callers have no handler, so each call is
  comp.el's direct call; every row called twice): 110 lines, GNU = base =
  head byte for byte; base and head equal GNU again under EMAXX_GC_VERIFY=1.
  Hand-list bodies (symbol-name, 1+, 1-, elt, nthcdr, memql, rassq, setcar,
  equal, string-match, goto-char, char-after, forward-line,
  re-search-forward, match-beginning, buffer-substring, looking-at,
  skip-chars-forward, delete-region, garbage-collect), lifted arms
  (symbol-plist, delq, assoc 2 and 3 args, char-table-p, substring 1/2/3
  args, make-string, string-to-number, mapc, mapconcat 2/3, eval, throw,
  signal, logcount, char-equal under both case-fold-search values, reverse,
  plist-get, plist-put 4, string-distance, bool-vector-count-population,
  make-bool-vector, char-table-subtype, string-version-lessp), None
  constants (file-name-nondirectory, directory-file-name,
  file-name-directory, file-exists-p), MANY (concat 0/3, format 1/3, nconc,
  *, run-hook-with-args 1/3, sort, insert).  Wrong-type, range, invalid
  regexp, search-failed, bignum, float, marker; bodies running Lisp and
  collecting (mapc, mapconcat, assoc's test, sort's predicate, a hook);
  throws to a native catch from Fthrow itself, mapc, mapconcat, a hook,
  sort, eval; `no-catch'; quit by Fsignal, from mapc's function, from a
  hook, and quit-flag set inside mapc's function: ((quit (quit)) (1) nil)
  on all three.
- Counts: fixed subrs are always called with their whole arity (comp.el
  pads with nil, comp--call-optim-form-call fill-args); a native call below
  a fixed subr's minimum, or above its maximum, does not compile: comp.el's
  cl-assertion on GNU and on Emaxx alike.  MANY below the minimum
  (progE.el, base and head only: GNU's DEFUN reads past the vector, r456):
  `(wrong-number-of-arguments #<subr format> 0)', run-hook-with-args, sort:
  base = head.
- progJ.el: arguments made by the native caller and held only as the subr's
  arguments, across a collection inside the body (mapconcat, assoc, mapc,
  sort, run-hook-with-args, eval), three rounds: GNU = base = head, and
  head under EMAXX_GC_VERIFY=1 = GNU.
- Fresh process (progB.el, loads progA's .eln, no compilation): first and
  second calls of logcount (first call signals), bool-vector-count-population,
  string-distance, char-table-subtype, string-version-lessp,
  make-bool-vector, throw, mapconcat throwing, a collecting hook, Fsignal
  quit, file-name-nondirectory, format error, plist-put: 15 rows, all three
  equal, first = second; also under EMAXX_GC_VERIFY=1.
- The 46 None constants: the 45 file-name operations that have general
  wrappers (system.rs's table has 71 names; 26 have no general wrapper)
  and frame-windows-min-size.  progC.el, with ("\\`/zz:" . zz-fh) in
  file-name-handler-alist: native file-exists-p (None) reaches the handler
  through expand-file-name first, then file-exists-p; native
  expand-file-name (a constant, the lifted arm, whose body searches the
  handler) reaches it; file-name-nondirectory and directory-file-name (None)
  reach it; the handler's operation log is the same 8 entries on all three;
  without the entry, nil and "/zz:dir/x".  frame-windows-min-size: native
  8, funcall 10, on all three (window.el's definition; comp.el emits a named
  call since the function is native Lisp at compile time).
- Agreement: abi.rs:843-885 compares `subr_entry(name)' with
  `facts().ordinary_direct()' (what `direct_entry_slow', abi.rs:422-426,
  stores in the `direct' word) for every subr of native_subrs(), panics on
  any mismatch, and asserts (1,388, 67) on Linux x86_64 plus named members
  of each class: not vacuous.  Run here (gate lib binary, fresh for the
  tree; cargo built nothing): ok, also under EMAXX_GC_VERIFY=1.  The link
  from a wrapper to its constant: in both tables each `const ENTRY' reads
  SUBR_DEFINITIONS[i] inside native_subr_i, whose definition's function is
  native_subr_i and whose index field is its position (1,344 and 1,334
  wrappers, 0 mismatches).  Limit: the 33 Darwin-only subrs (ns-*, kqueue-*,
  x-select-font, x-load-color-file, system-move-file-to-trash) are covered
  only when the test runs on a Darwin build (its loop takes the compiled
  table; the count is Linux-only).
- Advice and redefinition (progD.el, a fresh process, callers compiled
  before): advice-add :around on symbol-name (hand list), char-table-p (arm
  inlined) and delq; native callers and funcall see the advice; removed,
  they do not; fset of string-to-number seen, restored seen: GNU = base =
  head on all 7 lines.  The trampoline writes the link-table slot
  (runtime.rs:2244-2260), not the wrapper.
- progH.el: native calls of the six subrs the first pass's audit named
  (object-intervals, bool-vector-count-consecutive, treesit-node-check,
  treesit-search-forward, treesit-search-subtree, sqlite-load-extension):
  all three equal.

## 2. State

The constant path (runtime.rs:3308-3323 fixed, 3338-3363 MANY) ends in the
same `invoke_direct_subr' (3281-3298, unchanged) that 15bc0c85's word path
reached: ACTIVE_CALL and its abort, `live_values' over the wrapper's array
(or the caller's vector), the body with interpreter and environment, Err to
`remember_active_helper_error'.  Neither path enters the subr
(`entered_subr' is the kinds' cascade only), records a backtrace frame,
touches lisp-eval depth, syncs handlers or checks quit: GNU's freloc call
does none of these either (progF shows no call-interactively frame under a
native caller on all three).  Skipped against 15bc0c85: the word's load and
test, and on a subr's first call the kind byte's learning, the facts'
OnceLock and the word's recording (invoke_subr 3181, invoke_other_subr
3254, or invoke_other_subr_slow to NativeSubr::call): the kind byte is read
only by invoke_subr, the facts are a pure function of the name resolved on
demand, the word serves only invoke_subr's first branch.  No general subr
has a kind: none of the 46 DirectSubr names has a call_fixed_subr or
call_many_subr wrapper (wrappers.py over the Linux table).  MANY: the same
count and null tests, reordered after the constant's test.
Remaining readers: `full_arity_entry' only invoke_subr (3188), written only
by invoke_other_subr (3268); `direct' by eval/core.rs:682 and 841,
NativeSubr::call (abi.rs:355) and invoke_other_subr (3265).  abi.rs:42-48's
comment says so; the moved debug assertions state arity and minimum only.
No comment claims a general wrapper reads a word.

## 3. GNU's form

- R4: NATIVE_SUBRS is the same static (type, values, .data 316,264 bytes in
  both binaries); only its initializer is the const fn.  The two `name:
  &'static CStr' lines are a field and a parameter of a Copy, const-only
  struct: the pattern's "static" is a lifetime.  SUBR_DEFINITIONS is a
  const used only in const contexts (the static's initializer, the 1,344
  ENTRY constants); subr_entry is called only there and in tests.
  direct_primitive and file_name_handler_operation now scan constant tables
  (the plan's S8), called only by compute_name_facts, whose result is
  cached (abi.rs:328-331, dispatch.rs:477-491): no per-call path changes.
  The tables are the old match exactly: 74 pairs in order; 11 groups, 71
  names, the same specifications (script).
- subr_entry restates compute_name_facts's rule at compile time (the plan's
  design); the agreement test ties the two.
- Layout: NativeSubr and NativeSubr::new unchanged; every definition's
  name, arity, function and index equals 15bc0c85's NativeSubr::new
  arguments (section 4); progG.el: subr-name, subr-arity, func-arity,
  special-form-p, primitive-function-p of 13 subrs equal on all three.
- Anti-cheat: anti_cheat.rs untouched; the three runtime spans and the
  generator span give the same primitive-name literals as at 15bc0c85 (the
  only added literals are the two debug-assertion messages, in span
  invoke_subr..slow_unary_subr; the generator span is identical); no added
  line matches `call(<arg>, "<name>"'.  native_comp_fast_paths_are_audited_
  against_gnu_c, runtime_native_dispatch_calls_only_configured_gnu_c_
  primitives, runtime_does_not_publish_generated_or_compat_loaddefs: ok.

## 4. Generator and tables

rustc --edition 2024 -O of tools/generate_native_subrs.rs; the tool on
../emacs/src ../emacs/src/emacs; rustfmt: cmp equal to the committed Linux
table.  --reemit of each committed table, rustfmt: equal.  `c"NAME",'
lines: 1,455 and 1,445, byte-identical to 15bc0c85's, in order.  With the
head's imports, constructor name, array declaration, static line, ENTRY
lines and `, ENTRY' arguments mapped back, both tables equal 15bc0c85's
modulo whitespace (rustfmt reflowed 11 and 10 seven- and eight-argument
calls).  Nothing entered or left anti_cheat's lists (section 3).

## 5. Frame and tests

- defa18b8 (loading.rs:379-401): push_backtrace_frame_borrowed over
  `frame_args', pop inside the closure after call_function_value on Ok and
  Err alike, before the vector's scope ends.  Signals, throws and the
  native escape all return as Err here (native longjmps land in the
  wrapper or the native call's own escape buffer, below or above this
  frame, never across it).  The debugger runs inside the signal, inside
  the call.  The collector marks every frame's `lisp_values()' whether
  owned or borrowed (eval.rs:6810-6814, 1738-1748; only native-word frames
  skipped).  Every value is also held elsewhere: call_target a local of the
  frame, the rest CallintArgs's cells or rooted vector.  A Rust panic
  unwinding through it would leave a dangling frame, as for every
  production borrowed frame (variables.rs:3053-3058 states the invariant).
- progF.el (natively compiled commands, a native caller of
  call-interactively, interpreted and byte-compiled commands): rows of
  called-interactively-p, mapbacktrace, backtrace-frame, `backtrace''s
  printed lines, error and throw out, and the batch debugger's backtrace
  (stdout and stderr): GNU = base = head; also under EMAXX_GC_VERIFY=1.
  progI.el: native commands leaving by throw and error through native
  frames leave no funcall-interactively frame: all three equal.
- variables.rs at a76d294d is 15bc0c85's blob (32d394d1).
- The tests' programs, extracted and run: a3cb8640's 62 lines and
  0daa1b34's 7 lines, GNU = base = head (assert_same compares with GNU's
  binary).  a3cb8640 is an ancestor of 757d33d0 and 0daa1b34 of defa18b8.
  The first reaches the wrappers by direct calls and fails on a wrong
  body; the second reaches call_interactively_bound and fails on a missing,
  wrong or unpopped frame.
- R8: whole_arity_entry's debug assertion is in call_fixed_subr with the
  index in range added; resolved_many_entry's is in call_many_subr,
  unconditional (it ran only for a count in range with a vector before);
  the fixed test's `known == has direct' becomes `not known' (the word is
  forgotten first, and three calls through invoke_subr would record it)
  plus constant = direct entry; the MANY test's `known after the first
  call' becomes `known iff below the minimum'; `direct is some' gains
  constant = direct.  Each the same strength or stronger.  The lib tests
  run here: the two entry tests, the tables' text test, word_level_entries
  and the fast-path audit ok; entries and agreement under EMAXX_GC_VERIFY=1
  ok.
- No attribution, lint suppression, test-name key or forward to GNU in the
  diff or the messages.
- round_audit --base 15bc0c85: 0 hard; R4 the 4 lines above; R8 the 5
  above; 14,877 changed lines, tests +3/-0, assertions +13/-5.

## Outside the round

- runtime.rs:4079-4084: "the next general entry reconciles it" (handler
  sync); no general entry syncs handlers at 15bc0c85 or a76d294d.
- runtime.rs:3239-3246: invoke_other_subr's doc and `#[inline(never)]'
  sit above invoke_subr_object (pre-existing).
- frame-windows-min-size's subr has no dispatching module (facts None),
  GNU's DEFUN returns 0; unreachable from Lisp after window.el here and in
  GNU; not checked further.
