# Round 459 review: D4 stage S10 (the cascade and the lazy words retired)

Under review: 81113164..1fc890ac on wip/r459 (9823a6a8, f19f85ff,
1fc890ac).  Worktree /home/user/emaxx-r459 read only (no edit, checkout
or clean).  Programs and outputs: /home/user/emaxx-work/scratch/r459rev/
(outputs in out/).  GNU: /home/user/emacs/src/emacs, every run under
`ulimit -v 3000000' and `timeout 60'.  Base release bin/b459 (= bin/r458,
built from b848f390, which differs from 81113164 in HANDOVER.md alone);
head release bin/r459, rebuilt from 1fc890ac (build.log: 1fc890ac, clean
tree, RELBUILD-DONE).  LANG=C LC_ALL=C, HOME a scratch directory.

## 1. The removals

My own git grep at 81113164 (scratch/r459rev/base-grep.txt and the
targeted greps below) for `kind', `facts', `direct', `full_arity_entry',
DirectSubr, of_name, invoke_kind_subr, invoke_word_level_subr and their
helpers:

- `kind': abi.rs 37-39 (field), 249 (NativeSubr::new stores 0);
  runtime.rs 3049 (known_of_subr load), 3116-3117 (of_subr_slow store),
  3196 (invoke_subr's match).  Head: all gone; invoke_subr (rt 2953) is
  the subr at its index and invoke_other_subr.
- `direct': abi.rs 41-42, 251, 286-298 (test accessors), 336-341
  (direct_entry), 355 (call), 364-372 (direct_admitting), 374-385
  (resolved_direct_admitting), 421-426 (direct_entry_slow); core.rs 682,
  841 (eval_sub); rt 3265 (invoke_other_subr); tests rt 10940, 11192,
  11193, 11207, 11221, 11309.  Head: field `entry:
  Option<DirectPrimitive>' (abi.rs 37-42), given by NativeSubr::new from
  the generated ENTRY_NNNN constant; direct_entry() returns it;
  direct_admitting filters it; resolved_direct_admitting and
  direct_entry_slow gone; invoke_other_subr calls direct_admitting.
- `full_arity_entry': abi.rs 43-48, 252, 256-284, 302-311; rt 3188
  (invoke_subr's first branch), 3268 (note_full_arity_entry); tests rt
  10894-10895, 10936.  Head: all gone, with DirectPrimitiveWord.
- `facts': abi.rs 40, 250, 327-330, 417, 423, 463, 848; core.rs 550,
  687, 846, 1216, 1439, 1441, 2476, 2575.  Head: all but abi 423 (gone
  with direct_entry_slow) stay; the new test reads it at abi.rs 1000.
- DirectSubr/of_name/cascade: rt 2918-2921 (anchor, cfg(test)),
  2923-3118 (enum, of_name, of_index, of_subr, known_of_subr,
  OTHER_BYTE, of_byte, of_subr_slow), 3134-3179
  (invoke_context_free_kind), 3194-3236 (invoke_subr, invoke_subr_first,
  invoke_kind_subr), 3400-3406 (invoke_variable_subr), 3415-3502
  (native_variable_entry/subr on DirectSubr), 3520-3708
  (invoke_word_level_subr), 4226-4261 (the five variable entries),
  tests 8753-8803, 11187; abi.rs 37 (comment).  Head: none left
  (`git grep' of every name at 1fc890ac: no hit outside the plan).

The implementer's table (m2/r459-log.md) covers every one of these.  Two
line numbers are off (known_of_subr's load is rt 3049, not 3039;
of_subr_slow's store 3116-3117, not 3126-3128) and the `direct' test
readers in many_entries_answer_as_invoke_subr (rt 11192-11221) are
accounted for in its H6 section, not its table.  Complete otherwise.

Nothing survives under another name.  The diff adds no static,
OnceLock, thread-local, cache or table: the only R4 lines are
NATIVE_SUBRS (both tables) and C_VARIABLE_WATCHERS, the same statics
re-expressed (array literal of NativeSubr::new, native_subr_table of two
definitions).  ENTRY_NNNN are `const' items.  The five variable entries'
const parameter (rt 3124-3128, native_variable_entry::<SUBR>) folds at
compile time; native_funcall_in_subr (rt 4861) is mapcar1's existing
sequence made a helper, no new dispatch.

What a NativeSubr carries at the head: GNU's prefix (header .. type,
offsets asserted), `name' (a &str view of symbol_name), `index', `entry'
(a link-time constant: the body, GNU's `function' as Rust calls it) and
`facts' (OnceLock, filled at first use).  So "nothing learned at the
first call" is not met, by `facts' alone; reported by the implementer
(item 6).

## 2. Behaviour

Programs (each run on GNU, base and head; and base and head under
EMAXX_GC_VERIFY=1):

- a13.el, 159 lines: the thirteen of 1.5 called directly from one
  natively compiled function with no handler of its own, its byte-code
  twin and the interpreted one, each through `rv-catch' (native, catch +
  condition-case with error and quit handlers); counts 0-3 for the
  arithmetic and min/max, bignums, floats, markers, NaN, wrong types;
  apply of nil, 5, a special form, a macro, a void function, a subr of
  the wrong arity, an improper and a circular list, functions that
  throw, signal, collect; mapcar/maphash with every function kind (subr
  of the wrong arity, special form, void symbol, nil, byte code), every
  sequence, signals, throws, a quit (quit-flag set by the function at
  its second element/entry: GNU, base and head all take the quit
  inside rv-catch); member on long, dotted, circular lists; the variable subrs
  on plain, void, alias, buffer-local (in its buffer and another),
  forwarded (case-fold-search set locally), let-bound, watched
  (watcher signals), constant, read-only (enable-multibyte-characters),
  keyword, nil/t, wrong types; then funcall and apply of the symbol and
  of the subr object, from each mode, of all 13, including wrong
  numbers of arguments (`(wrong-number-of-arguments #<subr boundp> 0)'
  etc.).  GNU = base = head, all 159 lines (and under GC verify).
- bt.el, 90 lines: `backtrace-frames' (evald flag, function, args) and
  `backtrace''s lines inside an interpreted, byte-compiled and native
  callback called by mapcar, apply (one and two arguments), maphash,
  funcall and plist-member's predicate, from native, byte and
  interpreted callers.  GNU = base = head (the base already agrees with
  GNU here).
- other.el, 124 lines: subrs the general entries reach, not in the
  thirteen: fixed 0 (buffer-string, zlib-available-p,
  long-line-optimizations-p), 1 (symbol-name, upcase, string-to-char), 2
  (nthcdr, make-list, elt), 3 (substring, make-string, string-search), 4
  (string-match, frame-windows-min-size: no body, entry none), 5
  (text-property-any, md5), 6 (compare-buffer-substrings), 7
  (compare-strings), 8 (completing-read, with completing-read-function
  bound: runs Lisp), MANY (concat, format, vector, logior, *, /, nconc),
  six fileio.c operations (entry none: handler search, with a handler
  that runs Lisp), each direct, funcall of symbol and subr, apply of
  symbol and subr, from all three modes, with wrong types, ranges and
  counts; 37 special forms through `eval' (lexical and dynamic), with
  wrong counts (`(wrong-number-of-arguments if 0)'), throws, unwinds;
  funcall/apply of six special forms (invalid-function).  GNU = base =
  head.
- watch.el, 9 lines: alloc.c's two watcher subrs (outside the defsubr
  table, now native_subr_table's) from setq/let/set-default in the three
  modes and by funcall of the subr object.  GNU = base = head.
- guard.el (the committed cli_parity program, byte-identical to the
  test's text), 143 lines: GNU = base = head.

The one change of quit points by reading: at the base, `length' of a
dotted or circular list from native code walked the list in its entry,
again in the cascade's Length arm, then in Flength; the head drops the
middle walk (GNU walks once).  Observable only for a quit arriving
asynchronously between the walks; nearer GNU, not a regression.  Every
other arm the cascade retried (car/cdr, type-of, symbol-value,
nreverse, fboundp/symbol-function, funcall's native paths, the fixnum
arms of the drivers) declined again with nothing done (rt-base.rs
3134-3179, 3520-3708, 4884, 5775, 5814, 5931, 6349-6431 read).

## 3. Traps

- anti_cheat.rs: `git diff 81113164..1fc890ac -- '*anti_cheat*'' empty.
  Anchors unchanged and in order (fn invoke_context_free_subr rt 2923,
  pub(crate) fn invoke_subr 2953, fn slow_unary_subr 3270, fn
  native_subr_address 4161, enum DirectFuncallTarget 4166).  scan.py
  (scratch) replays the inventory's scan at both commits: all 46 of
  of_name's names are in the generator's direct_native_target span at
  both; the scanned literal sets differ only by the removed
  `unreachable!' message, not a primitive name.  Tests: see the end.
- Tables: the head generator built with rustc --edition 2024 -O, run on
  /home/user/emacs/src under the ulimit/timeout, rustfmt'd: byte-equal
  to the committed Linux table.  --reemit of the base Darwin table with
  the head generator: byte-equal to the committed Darwin table; both
  re-emits are fixed points; the base generator reproduces the base
  Linux table.  Not hand-edited.
- Tests at the head (gate profile, -j1; cargo rebuilt the lib test
  binary target/gate/build/emaxx/a1971998f4a040de/out/emaxx-a19719...,
  10:00): 22 of the 28 anti_cheat tests (all but the six that spawn
  GNU's binary unbounded: gnu_c_manifest, gnu_c_defsym_manifest,
  gnu_c_forwarded_variable_manifest, gnu_c_forwarded_defaults_manifest,
  gnu_byte_boolean_vars_manifest, builtin_arities ..._fresh_regeneration;
  they check manifests the round does not touch, left to the landing
  gate), native_comp_fast_paths_are_audited_against_gnu_c and
  runtime_native_dispatch_calls_only_configured_gnu_c_primitives among
  them; the 7 abi tests; the runtime guard, the stringp test,
  fixed_entries/many_entries_answer_as_invoke_subr and
  native_variable_subrs_answer_as_data_c_does: 34 passed
  (out/libtests-plain.log).  Under EMAXX_GC_VERIFY=1 the four runtime
  ones and each_subr_carries_the_constant_entry_of_its_name: 5 passed
  (out/libtests-gcv.log).  (A first run whose filter would have
  included the six was stopped by me during its compile.)  cli_parity
  not run: its program was run directly on GNU, base and head (item 2).
- H6 (round_audit: tests +5/-2, assertions +15/-14, 0 hard):
  - removed direct_subr_kinds_follow_the_abi_table_names (3) and
    each_kind_reads_back_from_the_byte_it_is_stored_as (4): mechanism
    tests of the byte; carried now by each_subr_carries_the_constant_
    entry_of_its_name (each subr's body), each_subr_with_a_path_of_its_
    own_has_an_entry_of_its_own (46 names listed, own entry) and
    each_general_entry_calls_its_own_subr_s_constant.  As strong for
    what remains (no byte is left to test).
  - removed the two `!full_arity_entry_known' (fixed_entries) and
    `!direct_entry_known', `direct_entry_known() == below' (many_entries):
    they observed at run time that an in-range call took the constant
    and not invoke_subr.  The replacement is textual (the generated
    entries call call_fixed_subr/call_many_subr with ENTRY_NNNN); it
    cannot fail if call_fixed_subr or call_many_subr sent an in-range
    call out of line.  Weaker for that (cost-only) property; nothing can
    observe it without a word.
  - removed `DirectSubr::of_name(name) == Other' (many_entries): no
    kind left.  DirectPrimitiveWord::set's debug_assert: its word is
    gone.  capture[4] -> capture[5]: one for one.
  - Of the 15 added, two can fail only if the test's own list is
    edited: abi.rs:865 `distinct.len() == OWN_PATHS.len()' and
    runtime.rs:10601 `names.len() == 45' (names is built from the
    constant OWN_PATH_CALLS).  Counting assertions that test code, the
    balance is 13 against 14.
  - abi.rs:986 and 1001: the guard committed in f19f85ff with
    fn_addr_eq was changed in the removal commit to `one_function'
    (item 6): weaker.
- H5: no `#[allow'/`#[expect' added or moved (audit, and grep of the
  diff).  H2/H3: none (audit; grep).

## 4. Round 457's comments

native_context_entry (rt 3599-3608) is untouched, text identical; its
comment ("the next general entry reconciles it") is still the one round
457's review recorded as wrong (outside the round).  invoke_other_subr:
its doc comment (reworded: "the subr's body (its constant direct entry)")
and #[inline(never)] now sit on invoke_other_subr (rt 2969-2976), the
function they describe; invoke_subr_object keeps its own comment and no
attribute.  The remaining text is true.

## 5. Tests and the rest

- cli_parity guard (tests/cli_parity.rs:3916): expected output is GNU's
  live run (assert_same).  The library guards compare Emaxx's paths with
  each other and with Emaxx's primitive (no GNU values, none hardcoded).
- Order: 9823a6a8 and f19f85ff precede 1fc890ac, but 1fc890ac rewrote
  each_general_entry_calls_its_own_subr_s_constant for the new form and
  changed each_subr_carries_the_constant_entry_of_its_name (fn_addr_eq
  -> one_function, plus the facts assertion).
- Reach at the base: gdb on bin/b459 with a breakpoint on
  invoke_kind_subr printing the index (scratch gdb-kind.cmd;
  out/gdb-full.log minus out/gdb-prefix.log, the program up to its rows):
  the guard's rows enter the cascade 63 times, for funcall 25 (maphash's
  and plist-member's function, funcall's declined cases), length 6, +
  6, - 6, max 4, < 3, min 2, nreverse 2, type-of 2, fboundp 2,
  symbol-function 2, = 1, car 1, symbol-value 1.  apply, mapcar, member
  and the five variable subrs never entered the cascade from native
  code at the base (their own entries call invoke_subr_entry
  directly), so for them the guard pins behaviour only.  The
  runtime guard calls invoke_subr for all 45, the cascade at the base
  by construction.
- No forward to GNU, no keying on a test name, no lint suppression, no
  attribution (messages and diff searched).
- round_audit --base 81113164: 0 hard; R8 14; R4 3 (existing statics);
  15,650 changed lines; tests +5/-2; assertions +15/-14.

## 6. What the stage adds

- ENTRY_NNNN: 1,455 (Linux) / 1,445 (Darwin) `const' items,
  `SUBR_DEFINITIONS[NNNN].entry()', i.e. subr_entry of the name; the
  static's elements and the general entries take them.  No storage, no
  run-time state.  Same body as the base's word: round 457's unchanged
  each_subr_s_constant_entry_is_the_one_its_facts_resolve (strict
  fn_addr_eq, run-time subr_entry against facts().ordinary_direct(), the
  word's source) plus the new test (compile-time constant against
  run-time subr_entry).
- Generator: ENTRY_NNNN per subr, static elements from them, wrappers
  reading them (dropping the per-wrapper local constant).  The per-subr
  constant is what the lint needs (one evaluation per lookup); sharing
  it with the wrapper halves the evaluations.  Minimal.  Table
  byte-for-byte (item 3).
- one_function (abi.rs:940): when the addresses differ it compares bytes
  from the start to the first 0xc3 byte (x86-64), which may sit inside
  an instruction (a ModRM or an immediate), within 64 bytes, i.e. only
  the path up to the first return.  elf/onefn.py over the head release
  binary: 101 such keys shared by distinct functions, 12 by two or more
  lifted/direct bodies; e.g. 13 functions (8 predicates.rs lifted
  bodies, and collections, overlays, misc_keymaps, display, frames)
  share one; the predicates at 0xabc200 and 0xabc280 are identical to
  their first `ret' (+0x1c) and then test pseudovector code 8 against
  31.  In the gate test binary, the key of predicates.rs's
  direct_symbolp (0x19ea200) and a lifted body (0x19fdb60) ends at the
  ModRM byte of `test $0x7,%bl' (f6 c3 07), after 20 bytes of prologue.
  So one_function(A, B) is true for two different bodies, and the
  assertions at abi.rs:986/1001 could pass where a subr carried the
  wrong one.  Weaker than fn_addr_eq.  Why the address differed:
  rustc infers small leaf functions cross-crate-inlinable and
  instantiates a local copy in each codegen unit that references them
  (gate profile: 16 units); the constant in NATIVE_SUBRS is the
  generated table's unit's copy, the run-time subr_entry another's.  At
  the base both sides were run-time lookups.
- The same hazard reaches runtime.rs:8287-8290 (added: link-table entry
  `== direct_native_stringp as *mut c_void', a small leaf extern fn,
  address taken in the test's unit, stored in the table's): passes in
  today's partition, can fail spuriously in another.  Round 457's
  fn_addr_eq of run-time subr_entry against direct_entry() (rt 10679,
  11032) now compare against the table's constant (outside the round;
  the implementer noted them).
- facts: confirmed.  Its remaining readers need `module'
  (DispatchModule::for_name, 27 non-const `handles'), the fileio.c
  handler specification and `native_form' (call_with_facts_general,
  dispatch.rs 565-603; core.rs 550, 1216), which GNU's `function' gives
  through bodies Emaxx lacks for the 67 subrs with entry none; also
  finish_eval_call and Lisp's funcall (core.rs 1439-1441, 2476, 2575)
  pass facts for every subr.  No constant or GNU field gives module,
  handler or form without new bodies or a by-name table.  S10 as the
  plan states it names kind, DirectSubr, the cascade, direct and
  full_arity_entry; it is complete without facts.

## Outside the round

- runtime.rs native_context_entry's comment still says the next general
  entry reconciles handlers native code popped (round 457's record).
- The slow paths still find their subr by name through OnceLock index
  statics filled at first use (subr_index, CAR_SUBR_INDEX ...,
  FUNCALL_SUBR_INDEX in mapcar1/maphash/plist-member).
- Round 457's fn_addr_eq assertions (rt 10679, 11032) share the codegen
  unit copy hazard.

## Verdicts

1 PASS; 2 PASS; 3 FAIL (H6 substance only: F2, F3; anti-cheat, tables,
H5, H2/H3 pass); 4 PASS; 5 PASS; 6 FAIL (F1; the rest passes).

- F1 abi.rs:940-972, 986, 1001: one_function weaker than fn_addr_eq.
- F2 runtime.rs:10601, abi.rs:865: assertions on the test's own lists.
- F3 fixed_entries/many_entries: route assertions replaced by text only.
- F4 runtime.rs:8287-8290: cross-codegen-unit address equality.
- F5 (note) `length' of a dotted/circular list: one redundant walk (a
  quit check) gone; base 3 walks, head 2, GNU 1.
- F6 (note) implementer's table: two line numbers off.

## Re-check of the fixes (4070be50: 71878016, cb4c5f3f, 4070be50)

Production code unchanged: every runtime.rs hunk is inside `mod tests'
(7139-20714), every abi.rs hunk inside `mod tests' (575-), and
FunctionSymbols is in src/test_support.rs, declared `#[cfg(test)]
pub(crate) mod test_support;' (lib.rs 127-128).  round_audit --base
81113164 at 4070be50 (clean tree): 0 hard; tests +6/-2; assertions
+20/-14.  Gate profile, -j1 (cargo rebuilt the lib test binary, 10:43):
the 7 abi tests, the stringp test, the runtime guard, the new
general_entries_call_their_constant_body_in_line, fixed/many entries:
9 selected, 9 passed plain and 9 passed under EMAXX_GC_VERIFY=1
(out/fix-tests-gcv.log, out/fix-tests-gcv1.log).

- F1 FIXED.  FunctionSymbols::one_function (test_support.rs 953-975):
  equal addresses, or both addresses start STT_FUNC symbols of nonzero
  size sharing a name (`.llvm.<digits>' stripped) and size, with the
  same bytes over the whole size.  Size-0 and non-FUNC symbols are
  skipped, so they can only make it say "not one" (a spurious failure,
  never a pass).  Rust's mangled names are unique per item, so a shared
  name is a copy of one item; `.llvm.N' stripping only undoes LLVM's
  promotion of such a name.  Aliases (LLVM MergeFunctions) put several
  names at one start; a pass through an alias needs IR-identical
  functions, which fn_addr_eq also takes as one.  elf/symcheck.py
  replays the rule over the gate test binary: 175 pairs it calls one,
  all Rust names, none non-Rust; 5,786 same-name same-size pairs it
  refuses for different bytes.  The early-ret collisions of my first
  review (different names) now fail.  It is at least as strong as
  fn_addr_eq for both tests.
- F4 FIXED: runtime.rs 8289-8293 (assert at 8290) uses the same check; another function
  at stringp's link-table slot has another name and fails.
- F2 FIXED: both list-only assertions are removed, with the sets they
  counted.  The one new assertion that tests no round code is
  test_support's ELF header check (always true on the Linux targets
  where it compiles); without it the balance is +19/-14.
- F3 FIXED.  call_general_entry_with_another_body gives the helpers one
  subr's index and another's body.  In line answers the body's result,
  out of line the index subr's.  Expected values checked on GNU (f3.el,
  f3b.el): (1+ 5) 6 [1- 4], (string-equal 'a 'b) nil [string-lessp t],
  (logand) -1 [logior 0], (logand 12 10) 8 [logior 14], logior of a
  null vector 0, funcall of `/' with no argument
  (wrong-number-of-arguments #<subr /> 0); the test asserts only the
  car of the last one.  Routing a Some entry through invoke_subr or
  invoke_subr_many, or running an in-line call below the minimum or with
  a null vector, would fail an assertion.  It shows the index's subr did
  not run, which is the property the removed `*_known' assertions
  checked; inlining as such is not observable.

Account check: m2/r459-log.md says "Five negative controls are added
to each_subr_carries_the_constant_entry_of_its_name (1+/1-, car/cdr,
...)" and counts their assertion in the balance.  The code at
4070be50 has no such controls (the test body at abi.rs 939-990; the fix
commits add 7 assertions: 6 + 1 in the routing test, 1 ELF header).  The
account is wrong on this point; the code's balance (+20/-14) is as above.
