# Round 454: the D4 plan's stage S5, the kinds still on general wrappers get entries of their own (M2, D4)

Worktree /home/user/emaxx-r454, branch wip/r454, from 970106c6 (round
452's code and handover, round 451's CI).  Plan:
docs/plans/d4-native-subrs.md §1, §2, §3.1, S1-S4 (rounds 374 and 377),
S5, §4.  GNU: /home/user/emacs (636f166c).  Base release: bin/r452b,
copied to bin/b454 for the measurements (a tag as long as r454).
Scratch: scratch/r454/.

## What the rounds since 377 changed of the thirteen

The plan (§1.5, written at round 371) names thirteen subrs that arrive
through a general wrapper on every call: `+', `-', `min', `max',
`apply', `mapcar', `maphash', `member', `boundp', `default-boundp',
`default-value', `local-variable-p', `set-default'.  On 970106c6:

- `apply' already has its own entry: tools/generate_native_subrs.rs's
  `indexed_native_target' selects `direct_native_apply' (MANY, indexed;
  added in b09102ee), runtime.rs 4348, which takes the active call, the
  subr (`entered_subr') and `invoke_native_apply', else the subr's own
  entry.  Native code's `apply' reaches no cascade.  It is not this
  round's.
- The other twelve are as the plan found them: the Linux table's
  wrappers native_subr_1280 (`+'), 1279 (`-'), 1273 (`min'), 1274
  (`max') call `invoke_subr_many', and 1161 (`mapcar'), 1226
  (`maphash'), 1184 (`member'), 1306 (`boundp'), 1299
  (`default-boundp'), 1298 (`default-value'), 1293
  (`local-variable-p'), 1297 (`set-default') call `invoke_subr', whose
  kind byte sends them to `invoke_kind_subr' (runtime.rs 3219), then
  `invoke_variable_subr' (3341) or `invoke_word_level_subr' (3446).

The list this round takes: the twelve.

## The sync

The plan's risk (S5): "today `+' on two fixnums syncs first
(`entered_subr') and the new entry would not".  On 970106c6 there is no
sync to keep or drop.  Round 437 (f21d3d45, "Native handlers live on the
thread's handler list alone") made native code's catches and
condition-cases records on the thread's handler list alone, as eval.c's
handlerlist, and removed sync_handlers, handlers_in_sync and their 28
calls; `entered_subr' (runtime.rs 3432) is now the subr's lookup by
index and nothing else, and `with_active' (999) reads the active call.
So the general path of `+' on two fixnums today is: the wrapper,
`invoke_subr_many', `invoke_subr' (the full-arity word, then the kind
byte), `invoke_kind_subr', `invoke_context_free_kind' (no arm),
`invoke_word_level_subr', `with_active', `entered_subr', the tests of
the kind; none of these reads or writes handler state.  The new entry
answers the same two fixnums with the same words and touches the same
state (none): there is no difference to observe.  Even under the plan's
model, where the sync existed, nothing between the entry and its answer
allocates, signals, runs Lisp or reads the handler list, and the
comparisons (`invoke_numeric_comparison', runtime.rs 6193, which never
synced) and the plain-variable path (`invoke_variable_subr' 3341-3371,
which answers a plain variable before `entered_subr') already answered
before any sync.

## GNU (current lines, emacs-mirror 636f166c)

- comp.c 847 freloc_check_fill: 865 `freloc.link_table[freloc.size] =
  subr->function.a0' -- a native function calls a subr through the C
  function's own address (4591: a trampoline replaces the slot).
- data.c 3215 arith_driver: `accum' an intmax_t; for a fixnum first
  operand the loop takes each next operand through
  check_number_coerce_marker (2682), INTEGERP and integer_to_intmax,
  ckd_add/ckd_sub, and returns make_int (accum) after the last;
  float_arith_driver (3148) or bignum_arith_driver (3164) otherwise.
  3271 Fplus: nargs 0 is 0, nargs 1 the coerced argument, else
  arith_driver (Aadd).  3282 Fminus: nargs 1 negates (make_int of a
  fixnum, make_float, mpz_neg), else arith_driver (Asub).
- data.c 3426 minmax_driver: accum the first argument coerced; each
  next replaces it when arithcompare says so, and a NaN that does not
  returns at once; 3441 Fmax (ARITH_GRTR), 3450 Fmin (ARITH_LESS).
- data.c 2828-2877: Feqlsign, Flss, Fgtr, Fleq, Fgeq each
  `return arithcompare_driver (nargs, args, ARITH_...)'.
- fns.c 3460 Fmapcar (Flength, mapcar1, Flist), 5967 Fmaphash
  (check_hash_table, DOHASH_SAFE, call2), 1899 Fmember
  (eq_comparable_value: Fmemq; else FOR_EACH_TAIL with Fequal,
  CHECK_LIST_END).
- eval.c 2700 Fapply (not this round's: it has its entry).
- data.c 714 Fboundp, 1973 Fdefault_boundp, 1986 Fdefault_value
  (xsignal1 void-variable), 2097 Fset_default (set_default_internal),
  2383 Flocal_variable_p (decode_buffer before CHECK_SYMBOL).
- comp.el 1386-1391: byte-diff, byte-plus, byte-max, byte-min become
  calls of `-', `+', `max', `min' with two arguments; byte-negate a call
  of the emitted `negate' (comp.c 3827), whose fallback is Fminus (1,
  &TOP) for a word that is no fixnum or is most-negative-fixnum.  The
  byte compiler makes `(+ x)' and `(max x)' `(* x 1)' and three
  operands two binary operations, so native code calls these four subrs
  with two arguments, and `-' with one from `negate'; three arguments
  reach them only through `apply' and `funcall'.

## Design

The plan's S5, as written, with the existing precedents of the tree:

- `+', `-', `max', `min': `invoke_fixnum_arithmetic (index, operation,
  nargs, args)' beside `invoke_numeric_comparison' (runtime.rs, the
  twin), with `FixnumArithmetic' {Plus, Minus, Max, Min} as
  `FixnumComparison' is: two fixnums whose sum or difference is a
  fixnum, and max/min of two fixnums (the winning word, the first of
  two equal ones, as minmax_driver keeps accum unless arithcompare
  says the next is greater/less), answered from the words; every other
  case `invoke_subr_many', the path the wrappers took before.  The
  answers are the ones the cascade (invoke_word_level_subr's two-fixnum
  block, runtime.rs 3461-3506) gave, moved, not rewritten.  The
  generated entry is GNU's DEFUN calling its driver with a code, as
  Flss calls arithcompare_driver.
- `mapcar', `maphash', `member': indexed entries as `direct_native_apply'
  (the precedent b09102ee made): `with_active', `entered_subr',
  then what invoke_word_level_subr's arm called (`invoke_native_mapcar',
  `invoke_native_maphash', `native_memq' under member's guard, an ELT
  that is a fixnum or a bare symbol), else `invoke_subr_entry' -- the
  same calls in the same order.
- `boundp', `default-boundp', `default-value', `local-variable-p',
  `set-default': the body of `invoke_variable_subr' becomes
  `native_variable_entry' (#[inline(always)]), which
  `invoke_variable_subr' (still #[inline(never)], for the kind byte's
  path) and five indexed entries call with their kind a constant.  The
  plain-variable answers, the alias test, `native_variable_subr' and
  the subr's own entry run in the same order; `local-variable-p''s guard
  (a nil buffer) and the others' arities are the arms' own.
- The generator: `driver_native_target' (the nine data.c subrs whose
  DEFUN is a driver with an operation: the five comparisons, moved from
  `emit', and the four of this round) and `wrapped_native_target'
  (`cons', moved from `emit') between `fn direct_native_target' and
  `fn read_min_arg_constants', the span anti_cheat.rs scans; the eight
  fixed-arity entries in `indexed_native_target'.  `emit''s two inline
  matches go; the arity of each selection is asserted by
  `assert_entry_arity', as every other selection's is.  The emitted
  text of `cons' and the comparisons is unchanged (both tables differ
  in exactly the twelve wrappers' bodies).
- anti_cheat.rs is not changed: all thirteen names, `cons' and the
  comparisons are already contracts of EXACT_NATIVE_C_FAST_PATHS (they
  are in DirectSubr::of_name, inside the scanned span); the generator's
  span adds names already in the set.
- runtime.rs's `word_level_entries_agree_with_their_primitives' reads
  the generator's span and requires each name listed with its arity:
  its pattern admits the driver's operation between target and arity
  (and the trailing comma rustfmt puts there), `member', `boundp',
  `default-boundp', `default-value' and `local-variable-p' are compared
  over the samples (READING_ENTRIES), and the MANY drivers, `cons',
  `mapcar', `maphash' and `set-default' are listed uncompared with the
  reason (the harness calls no MANY entry; a new cons each call; they
  call Lisp; it stores).  `local-variable-p' is not marked a predicate
  there: no sample is a variable local to the current buffer, so it
  answers only nil.
- Not done (S10's): the cascade's arms for these kinds stay; each
  entry's slow path reaches them through `invoke_subr' as before.

## Tests (guards; none shows a fault)

72b39b15, tests/cli_parity.rs, both natively compiled on both sides
with `native-compile' as the existing native tests are (each function
checked with `native-comp-function-p'):

- native_arithmetic_answers_as_data_c_arith_driver_and_minmax_driver:
  438 rows.  zz-plus, zz-minus, zz-max, zz-min of two (14 first
  operands: 0, 1, -7, both fixnum extremes, the bignums one past them,
  1.5, -0.0, NaN, infinity, a marker, nil, a string; 7 second: 3, both
  extremes, 1.5, NaN, the marker, nil), zz-negate (`-' of one, the
  `negate' fallback), and three operands of each (sums past the
  extremes, a float and a marker, NaN first and second, nil third).
  Each row: the answer or the condition, fixnump, bignump, floatp,
  whether the answer is one of the arguments (memq), isnan.  GNU, the
  base (bin/r452b) and the head agree in every row.
- native_mapping_member_and_variable_subrs_signal_as_their_defuns: 62
  rows: mapcar of a list, a vector, a string, a fixnum (wrong-type
  sequencep), a dotted list (wrong-type listp 2), a signalling
  function over a list and a vector (caught by the native
  condition-case), `car' of a fixnum; maphash's answer, a fixnum
  (hash-table-p), a signalling function, a function of the wrong
  arity; member of a symbol, a fixnum, a string, a float, a fixnum list
  (listp), a dotted list, a circular list with a symbol and with a
  string (circular-list caught), a dotted tail; boundp of a bound, a
  void, a buffer-local, an alias's, a C variable, nil, a fixnum and a
  string; default-boundp, default-value (void-variable caught),
  local-variable-p with nil, with the buffer, of a fixnum, with a
  fixnum buffer (bufferp before symbolp, as decode_buffer comes first),
  of one argument and in a buffer where the variable is local;
  set-default of a plain, an alias, a buffer-local, a watched variable
  (a watcher that signals, caught), nil and a keyword
  (setting-constant), a fixnum, a void variable.  GNU, the base and
  the head agree.

Both pass plain and under EMAXX_GC_VERIFY=1 on the head; on the base
plain (the run that built 72b39b15's binary).

runtime.rs's `word_level_entries_agree_with_their_primitives' now also
compares `member', `boundp', `default-boundp', `default-value' and
`local-variable-p' (link-table entry against the primitive over every
sample, every pair for the two-argument ones, under both settings of
`symbols-with-pos-enabled'); passes plain and under EMAXX_GC_VERIFY=1,
with the contract tests the fast-path inventory names for the twelve
(native_arithmetic_follows_data_c_fixnum_and_fallback_paths,
native_string_length_and_fixnum_extrema_answer_as_their_subrs,
native_mapcar_follows_fns_c_list_branch,
native_maphash_calls_each_live_slot_through_funcall,
native_member_follows_the_fns_c_walks,
native_variable_subrs_answer_as_data_c_does), the comparisons', cons's,
apply's, the context entries', the tables' text test and the anti-cheat
inventory (anti_cheat::gate_tests::native_comp_fast_paths_are_audited_against_gnu_c).

## Probes (014b7a58)

Nine new probes in tools/perf/probes: native-minus, native-min,
native-member, native-boundp, native-default-boundp,
native-default-value, native-local-variable-p, native-set-default,
native-maphash (DIV 10).  Each answers on GNU and the base.

## Measurements

Release builds: bin/b454 (bin/r452b copied, the base: round 452's code)
and bin/r454 (relbuild.sh of 702d9868, clean tree; relbuild.sh builds
with -j3 as written).  Install paths of one length; probes.sh labels
b454 and r454; the native probes by scratch/r454/nprobes.sh (unit.py,
100000 and 300000 runs, work directories scratch/r454/w-LABEL, labels
of four characters).  GNU's figure: unit.py on
/home/user/emacs/src/emacs with the same probe file (the program
native-compiles the probe's function in the measured process on both
sides; the compilation is in both runs and cancels), label gnu4.

### The native probes (instructions a loop iteration; a unit of
native-mapcar and native-maphash is ten calls of the callee)

| probe | base | head | GNU | head - base |
|---|---|---|---|---|
| native-base (the loop) | 51.2 | 51.1 | 50.0 | -0.1 |
| native-plus | 164.2 | 86.1 | 151.0 | -78.1 |
| native-minus | 164.1 | 86.1 | 152.0 | -78.0 |
| native-max | 158.1 | 83.2 | 185.0 | -74.9 |
| native-min | 158.1 | 83.1 | 182.0 | -75.0 |
| native-mapcar (10 elements) | 5154.2 | 5088.1 | 5777.6 | -66.1 |
| native-maphash (10 entries) | 4289.2 | 4222.1 | 3188.0 | -67.1 |
| native-member | 247.1 | 175.1 | 160.0 | -72.0 |
| native-boundp | 149.1 | 135.1 | 73.0 | -14.0 |
| native-default-boundp | 151.2 | 137.2 | 77.0 | -14.0 |
| native-default-value | 146.2 | 130.1 | 76.0 | -16.1 |
| native-local-variable-p | 163.1 | 137.2 | 78.0 | -25.9 |
| native-set-default | 151.1 | 133.2 | 150.0 | -17.9 |
| native-apply (guard) | 642.2 | 642.1 | 545.0 | -0.1 |
| native-funcall-subr (guard) | 286.1 | 286.1 | 209.0 | 0 |
| native-cons (guard) | 88.0 | 88.0 | 401.1 | 0 |
| native-eqlsign (guard) | 82.2 | 82.2 | 140.0 | 0 |
| native-geq (guard) | 83.1 | 83.1 | 81.0 | 0 |
| native-subr (`bufferp' and `<', guard) | 76.2 | 76.1 | 73.0 | -0.1 |
| native-nth (constant index, guard) | 58.1 | 58.1 | 57.0 | 0 |

Per call (less the loop, 51.1 head, 51.2 base, 50.0 GNU): `+' 113.0
to 35.0 (GNU's Fplus 101.0), `-' 112.9 to 35.0 (102.0), `max' 106.9 to
32.1 (135.0), `min' 106.9 to 32.0 (132.0), `member' 195.9 to 124.0
(110.0), `boundp' 97.9 to 84.0 (23.0), `default-boundp' 100.0 to 86.1
(27.0), `default-value' 95.0 to 79.0 (26.0), `local-variable-p' 111.9
to 86.1 (28.0), `set-default' 99.9 to 82.1 (100.0); `mapcar' and
`maphash' 6.6 and 6.7 fewer an element, 66 and 67 fewer a call.

The plan's expectations: `+' and `max' about 84 an iteration (86.1 and
83.2); `mapcar' and `member' about 45 fewer a call (66 and 72);
`boundp' about 45 fewer -- 14.  The variable kinds did not pass through
the cascade the plan measured: `invoke_kind_subr' sent them to
`invoke_variable_subr' before `invoke_word_level_subr', so what this
entry removes is `invoke_subr's kind byte and `invoke_kind_subr''s
tests; the rest is the variable path's own body (below).  The guards
are unchanged.

### The common probes (probes.sh, instructions a unit)

| probe | b454 | r454 | r454 - b454 |
|---|---|---|---|
| native-funcall | 422.1 | 422.1 | +0.0 |
| native-apply | 422.2 | 422.2 | +0.0 |
| native-mapcar | 3299.9 | 3234.1 | -65.8 |
| mapcar-bc | 33594.9 | 33595.4 | +0.5 |
| interp-ignore | 2961.1 | 2961.1 | +0.0 |
| lex-rec | 44584.0 | 44591.5 | +7.5 |
| dyn-rec | 29637.4 | 29637.6 | +0.2 |
| apply-11 | 1259.7 | 1259.7 | +0.0 |
| callint | 1176790.2 | 1174835.0 | -1955.2 |
| callint-p | 16367.7 | 16367.5 | -0.2 |
| string-match | 2566.6 | 2566.6 | +0.0 |
| killall | 33820.9 | 33821.0 | +0.1 |
| replace-match | 30271.2 | 30263.6 | -7.6 |
| upcase-unibyte | 6832.2 | 6832.4 | +0.2 |
| startup | 112131015 | 112113135 | -17880 |

Every probe is within 2 of the base but lex-rec (+7.5 here; +3.6 and
+4.5 in two more runs of each binary at work directories of one
length, base 44,436.8 and 44,435.6, head 44,440.4 and 44,440.1:
each binary repeats within 1.2) and callint below the base (-1,955).
replace-match is 7.6 fewer, startup 17,880 fewer.

**lex-rec by function** (fn.py 2000/6000): +4.0 at PAD min, +7.0 at
1000; every function that moves is the collector's conservative stack
scan: live_small_vector_holding +3.5 and +6.0, mem_find +0.4 and +0.4,
conservative_values' candidate closure +0.4 and +0.4,
DumpPrivate::marked_last +0.3 and +0.5; no function of the mutator
moves.  One callgrind run of each binary at N=6000 with its call
counts: 3 collections each, mem_find called 15,363 times and
live_small_vector_holding 825 times in both; the two functions'
machine code is the same in both binaries (sizes 0x678 and 0x199, the
disassembly identical but for addresses).  So the scan meets the same
number of candidate words in small vector blocks, and the excess is the
length of live_small_vector_holding's walk from a block's start to the
candidate (alloc.c's live_vector_holding walk): where the stack's words
point inside the vector blocks.  Nothing this round changes is on
lex-rec's path (a byte-code recursion: no native code, no link-table
entry); it is placement of data, which the rule's "no function rises"
does not admit, so it is recorded here for the landing side as it
stands (+3.6 to +7.5 a unit of 44,436, 0.02%).

**boundp by function** (fn.py, PAD min): invoke_variable_subr 61.0,
invoke_subr 19.0 and invoke_kind_subr 8.0 go; the entry
(native_subr_1306) is 26.0 (8.0 before) and the body, now the
LocalKey::with instance of `native_variable_entry''s closure, 56.0.
The body is the plain-variable path as it was (the closure is not
inlined into the entry, so the kind is a byte captured on the stack,
not folded); GNU's whole Fboundp is 23.  What is left over GNU's in the
variable subrs is that body, not the dispatch S5 removes.

## Checks

- Both tables: the Linux one regenerated from GNU's build by CI's
  recipe (rustc of the generator, generate_native_subrs ../emacs/src
  ../emacs/src/emacs, rustfmt), the Darwin one by --reemit; each
  differs from 970106c6's in the twelve wrappers' bodies alone (52
  lines each); re-emitting the new Linux table writes the same bytes;
  the old generator reproduced both old tables byte for byte first.
- Library tests (gate profile), plain and EMAXX_GC_VERIFY=1: the
  fourteen named above; then every test matching `native_comp' or
  `anti_cheat', 252 passed, 0 failed (plain).
- cli_parity: the round's two tests, plain and EMAXX_GC_VERIFY=1, on the
  head; plain on the base.
- cargo fmt --check clean before each commit; clippy --all-targets
  --all-features -D warnings clean on the implementation (no code
  changed after it).
- tools/round_audit.py --base 970106c6: no hard finding, no review
  finding; 646 changed lines, 2 tests and 2 assertions added, none
  removed.
- Census (the Linux table, 1,455 subrs): direct targets 67 (67),
  indexed entries 13 (5), comparison drivers 5 (5), arithmetic drivers
  4 (0), cons 1 (1), general fixed and UNEVALLED wrappers 1,312
  (1,320), general MANY wrappers 53 (57).

## Status (end of round)

Commits: 72b39b15 (Test), 014b7a58 (Probes), 702d9868 (the stage).
S5 is done as the plan states it: the twelve subrs not yet changed
(`apply' had its entry) have entries of their own, the generator's
selections for them, for `cons' and for the comparisons are inside the
scanned span, the guards are unchanged.  Its expected counts: `+' and
`max' met (86.1 and 83.2 against about 84); `mapcar' and `member' met
(66 and 72 fewer a call against about 45); `boundp' not (14 fewer):
the variable body is what remains.  Open for the landing side: lex-rec
+3.6 to +7.5 a unit in the conservative scan's walk (above).  Left of
D4 after S5: S6 (the fixed-arity entry in the wrapper), S7 (the MANY
entry), S8, S9, S10 (the cascade, now reached only from slow paths,
and DirectSubr's kinds for these twelve with it); the variable subrs'
body (56 against GNU's 23 for the whole of Fboundp) is no stage's yet.
No handover entry written (not asked).
