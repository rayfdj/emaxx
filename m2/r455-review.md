# Round 455 review: D4 stage S6, the fixed-arity entry in the wrapper

Commits under review: dd217907..702629c6 on wip/r455 (/home/user/emaxx-r455):
a9957007 (tests), 702629c6 (helper, accessor, generator, both tables).
Base release bin/b455 (round 454's code), head release bin/r455; the
implementer's gate-profile binary target/gate/emaxx (debug assertions on,
the debug_assert of `whole_arity_entry' present in its code) also run.
GNU 30.2: /home/user/emacs/src/emacs.  Programs, outputs and scripts:
/home/user/emaxx-work/scratch/r455rev/ (run3.sh runs a program with
`--batch -Q -l', LANG=C LC_ALL=C, HOME in the scratch directory, on GNU,
base and head; outputs in out/).  The worktree was left as found (clean,
HEAD 702629c6).

Not run: cargo tests.  target/ in the worktree has no deps directory in
any profile (gate, release, debug), so `cargo test --profile gate --lib'
or `--test cli_parity' would rebuild every dependency and the crate (a new
build; 7.8 GB free on a 89% full disk, the landing gate running).  The two
new tests' content was run instead as programs (below).

## Verdicts

1. Answers: PASS.  2. State: PASS.  3. GNU's form: PASS.  4. Generator
and tables: PASS.  5. Tests: PASS.  Findings against the round: none.

## 1. Answers

Every program below printed the same bytes on GNU, the base and the head
(and on the gate-profile head where listed: `gate'), exit status included.

| program | covers | lines | result |
|---|---|---|---|
| q1-answers.el | arities 0-8: buffer-string, byteorder, recursion-depth, point-marker, region-beginning (signal); symbol-name, copy-sequence, 1+, logcount, char-to-string, upcase, proper-list-p; delq, nthcdr, elt, mapcan, eval (with and without LEXICAL), rassq, string-equal, memql, make-list; assoc (testfn, absent, erroring, invalid), substring (absent END), mapconcat (absent SEPARATOR), plist-get; string-match (absent), plist-put; md5 (absent), text-property-any; compare-buffer-substrings; compare-strings (absent IGNORE-CASE); completing-read (8, and 2 given); each row three times in one process | 289 | base=head=gate=GNU |
| q1-first-signal.el | the first native call of each subr in a fresh process signals or throws (word still 0), the next answer | 22 | base=head=gate=GNU |
| q1-nonlocal.el | Fthrow to a native catch; throw from mapc's, mapconcat's and assoc's function arguments; signals from mapc/mapconcat functions to a native condition-case; an outer catch reached after an inner one; no-catch; Fsignal; Feval throwing; dynamic binding restored after each; `(length (backtrace-frames))' unchanged across the exits (0) | 43 | base=head=gate=GNU |
| q1-quit.el | quit-flag t with inhibit-quit nil: symbol-name/substring take no quit; mapc, delq (FOR_EACH_TAIL), eval, nthcdr after string-match, assoc with `=' take it where GNU does; inhibit-quit t takes none; three times each | 25 | base=head=gate=GNU |
| q1-gc.el | collection from mapconcat's, mapcan's, assoc's TESTFN, plist-put's PREDICATE, completing-read-function, eval's form, garbage-collect itself, a 200000-element make-vector, all arguments fresh | 29 | base=head=gate=GNU; also base and head with EMAXX_GC_VERIFY=1 = GNU |
| q1-funcall.el | the subr as a function value from native code (funcall, apply, mapcar, mapconcat, mapc) with fewer arguments than its maximum, too few, too many | 72 | base=head=gate=GNU (the byte-compiler's warnings too) |
| q1-advice.el | symbol-plist advised after and before its native caller is compiled, then unadvised (comp.c's trampoline slot) | 4 | base=head=GNU |
| q1-noentry.el | file-exists-p, expand-file-name, file-name-directory natively seven times | 2 | base=head=GNU |

First call and later calls (gdb, a breakpoint on runtime::invoke_subr
counting calls whose first argument is the subr's index):
- q1-firstcall.el (symbol-name, index 1313, 100 native calls): head 3
  entries into invoke_subr, and 3 again with 1,000 calls; base 4,125.  The
  first call goes wrapper -> invoke_subr -> invoke_subr_first ->
  invoke_subr -> invoke_other_subr (records the word); every later call
  takes the inline branch.
- t5-paths.el / t5-paths2.el: each of the 36 subrs of the round's library
  test called natively seven times: 3 entries each (ash 2), so every one
  has a recorded entry and takes the new branch from its second call.
- q1-noentry.el: file-exists-p 10 and file-name-directory 23 entries for
  seven calls: no full-arity entry, every call on invoke_subr as before.

Which subrs can take the fast branch: the word is written only by
`note_full_arity_entry', called only from `invoke_other_subr'
(runtime.rs:3268), which invoke_subr reaches only for kind Other
(runtime.rs:3198; invoke_subr_object's two callers pass
C_VARIABLE_WATCHERS, outside the table, abi.rs:528, 537), and only after
`resolved_direct_admitting(count)' found an entry; it records only when
count equals max_args_word (abi.rs:238-245).  None of the 46 DirectSubr
names (runtime.rs:2979-3028) has a call_fixed_subr wrapper in either
table (scratch: comm of directsubr_names.txt with fixed_names_*.txt is
empty).  No MANY or UNEVALLED subr has one (tables.py: 0 findings).  A
word of 0 (or the never-written 1) fails `cmp $1; ja' and calls
invoke_subr, the base's whole path.

## 2. State

Base invoke_subr (dd217907, runtime.rs:3181-3190): table bound, subr
address, `full_arity_entry(len)' (word, flatten, len == max_args_word),
then `invoke_direct_subr'.  Head (runtime.rs:3308-3319): the same word
through `whole_arity_entry(N)' (abi.rs:205-217, the comparison only in a
debug_assert), then the same `invoke_direct_subr' (unchanged,
runtime.rs:3281-3299); else `invoke_subr(index, &arguments)'.

Machine code (objdump of bin/r455's native_subr_1313 and native_subr_1177
against bin/b455's invoke_subr at 0xb76700): base checks index < 0x5af,
computes the subr's address, loads the word, `cmp $2; jb', compares
`movswq 0x12' (max_args) with the length, then ACTIVE_CALL (fs), null ->
abort, interpreter (0), environment (0x10), call, Result test.  Head:
arguments stored in the wrapper's frame, word load (constant address),
`cmp $1; ja', ACTIVE_CALL, null -> abort, interpreter, environment, call
with the frame's array, Result test, error -> remember_active_helper_error
then 0; slow side `call invoke_subr' with the constant index and count.

Skipped against the base's fast branch: the table bound (the index is the
wrapper's own, checked for every wrapper of both tables) and the arity
comparison (array length = parameter count = Fixed(n), checked for every
wrapper).  Not done by either: a subr entered record, a backtrace record,
lisp-eval depth, a handler sync (none since round 437; no
handlers_in_sync/sync_handlers left in runtime.rs), a quit check.  GNU's
direct call skips the same: comp.c:865 stores subr->function.a0 in the
freloc slot and emit_call (comp.c:1044) calls through it; the
maybe_quit, lisp_eval_depth and record_in_backtrace are Ffuncall's
(eval.c:3076-3086) and eval_sub's (2500, 2518).  Argument rooting: the
array lives in the wrapper's frame, as the base's `&[..]' did, below the
active call's scanned range; q1-gc.el agrees with GNU plain and under
EMAXX_GC_VERIFY=1.

debug_assert: holds for every wrapper of both tables (tables.py: each
call_fixed_subr wrapper's index is its own, its parameter count, array
length and the entry's Fixed(n) agree; 1,291 and 1,281), and
`call_fixed_subr' has no other caller.  Every program above ran on the
gate-profile head, whose wrapper reads max_args_word and branches to the
assertion (objdump of target/gate/emaxx native_subr_1313: `cmpw $0x1'),
without a panic.  In a release build a mismatch would call the recorded
max-arity entry with N words: N within [min, max] answers as with absent
optionals, N > max signals from the arm's own count check where the base
signalled from the facts path (data could differ); no unsafety (the slice
is the wrapper's array, bounds-checked).  Unreachable as generated.

## 3. GNU's form

The helper is 20 lines (runtime.rs:3301-3319) plus the accessor (abi.rs
202-217): no static, OnceLock, thread-local, cache, table or second
dispatch (added lines grepped).  Name and body against §4.1:
`\bcall\s*\(' does not match `call_fixed_subr(' (0 captures in either
generated table); the body has no string literal, so the fast-path
inventory is unchanged although the helper sits inside the scanned span
`pub(crate) fn invoke_subr'..`fn slow_unary_subr' (the plan suggested
the unscanned band; inside is stricter, not looser).  The two cfg(test)
helpers (abi.rs:219-233) are called only from runtime.rs's `mod tests'
(7561-), lines 10846, 10847, 10887.  Paths that do not use it: the
interpreter's and byte code's subr calls go through NativeSubr::call /
the direct entry, untouched; the wrappers are reached only from native
code's link table, native funcall/apply/mapcar of a subr value
(call_word_target, runtime.rs:196, always at the subr's maximum, padded
with nil), as in the base.

## 4. Generator and tables

Re-emitted in scratch (rustc --edition 2024 -O of
tools/generate_native_subrs.rs; `../emacs/src ../emacs/src/emacs'; rustfmt
--edition 2024, and again with the 1.100.0 rustfmt): byte-identical to the
committed Linux table.  --reemit of the committed Darwin table and of
dd217907's Darwin and Linux tables: byte-identical to the committed
tables.  tables.py against dd217907: entry lists identical (1,455 /
1,445), text outside wrappers identical, 1,291 / 1,281 wrappers changed,
each from `invoke_subr(I, &[a..])' to `call_fixed_subr(I, [a..])' with the
same I and arguments (Linux by arity 0-8: 141, 553, 314, 157, 69, 33, 13,
10, 1; Darwin 141, 554, 310, 154, 68, 34, 10, 9, 1); every other wrapper
(21 UNEVALLED, 53 MANY, 13 indexed, 9 drivers, cons) byte-identical.
anti_cheat.rs and the workflow are untouched; anticheat.py (the
inventory's span-and-literal extraction) gives the same 184 literals at
base and head; the native-dispatch scan gains one capture, "equal"
(runtime.rs test code, `primitives::call(interpreter, "equal", ..)'),
fns.c:Fequal, which passes its check.

## 5. Tests

- Order: a9957007 adds both tests and the two cfg(test) helpers; 702629c6
  adds only the helper (+20 runtime lines), accessor, generator and
  tables.
- cli_parity native_fixed_arity_subrs_answer_and_signal_as_their_defuns:
  its program (t5-cli.el, extracted verbatim) prints the same 80 lines on
  GNU, base and head.  Each of its 15 subrs has two or more rows (5 for
  assoc plus 2 through zz-assoc-fn), so every row after a subr's first
  runs the fast branch (t5-paths.el counts); a different answer or a lost
  signal would change a printed row against GNU.  GNU line citations in
  its comment checked (data.c 818, 810; fns.c 761, 163, 2075, 1755, 1856,
  340, 2043, 2000, 1585, 2578, 6557, 2636; search.c 442; comp.c 865;
  comp.el's fill-args).
- runtime.rs fixed_entries_answer_as_invoke_subr: calls the link-table
  entry itself (runtime.invoke on link_table_entry), so the native caller
  is the wrapper; three calls after forgetting the word: call 0 the slow
  path, calls 1 and 2 the fast branch (all 36 subrs have recorded entries,
  gdb counts), each compared with primitives::call by `equal' on value
  or condition: a differing fast answer fails.  The closing form's
  expected string is GNU's (t5-lib-final.el: GNU, base and head print
  exactly the test's literal).  forget/known race with other test threads
  is excluded by the runtime lock (.cargo/config.toml's note).
- No forward to GNU, no test-name keying, no #[allow]/#[expect], no
  attribution in messages (author line only) or files.
- tools/round_audit.py --base dd217907: HARD findings 0; 5,517 changed
  lines; tests +2/-0; assertions +8/-0.

## Notes (not faults)

- abi.rs:52 says the word "is written only by `set'"; the cfg(test)
  `forget_full_arity_entry' (abi.rs:229-233) stores 0 directly.  0 is a
  marker, so the "word past 1 is a DirectPrimitive" argument still holds.
- My runtime evidence is on the implementer's binaries, built from
  a9957007 plus the five files later committed as 702629c6 (bin/r455
  build.log); the gate on 702629c6 is the landing side's.

## Outside the round

- runtime.rs:3239-3246: `invoke_other_subr''s doc comment and
  `#[inline(never)]' sit above `invoke_subr_object' (present at dd217907).
- The worktree's target/ has no deps directory in any profile, so targeted
  cargo tests there need a full rebuild.
