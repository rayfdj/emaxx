# Round 445: the mirrors plan's stage R13, nil and t at lispsym (M2, A3.6, A2.3)

Worktree /home/user/emaxx-r445, branch wip/r445, from 7eb44d0c (round 444
landed, with round 443's CI).  Plan: docs/plans/mirrors-registries.md, §0
item 3, §2.2, §3's preamble, R13, §4's T1-T4 and T6.  GNU: /home/user/emacs
(636f166c).  Base release: /home/user/emaxx-work/bin/r444f2.

## Starting census (7eb44d0c)

- Value::Nil, T and Unbound are the words 0, 48 and 96 (types.rs:1733);
  every other symbol's word is its cell's address with tag 0.
- nil's and t's cells are ordinary cells of each Symbols table (one per
  editor and the runtime's host table), marked BUILTIN_NIL/BUILTIN_T in
  the cell's state (alloc/symbols.rs:64-65) and found through the table's
  `builtins' slots (types/symbols.rs:1359, note_builtin_boolean :1686,
  builtin_boolean :1706, through with_current).  Value::Symbol tests the
  marks on every construction (types.rs:1776).
- `git grep builtin_boolean -- src': 73 lines in 25 files.
- The image carries nil's and t's flags, function and plist as root slots
  NilCells/TCells (pdumper/image.rs:556-557; context.rs:1069
  dump_builtin_symbol_roots; load.rs:1296 and load_builtin_cells :2595).
- The plan's names that S7 removed: symbol_name_by_tag (gone); the line
  numbers are the ones above.

## Probes

Added to env/probes in make-symbol.el's form: getnil.el ((get nil 'foo)),
plistnil.el ((symbol-plist nil)), get.el ((get 'probe-get-sym 'foo) of a
symbol with a plist) and symname-nil.el ((symbol-name nil)).  Run with
unit.py at 100000:300000 (make-symbol, intern-new, priv-intern at
20000:60000, as round 444).

Base and GNU on the new probes (unit.py, instructions a loop iteration;
the plan's appendix figures in brackets, measured with another loop):
getnil GNU 375.0 [388.0], plistnil 336.0 [354.0], get 328.0 [338.0],
symname-nil 177.0 [176.0]; make-symbol 1,810.9, intern-new 2,549.9,
priv-intern 2,417.9.  (Base figures below, with the head's.)

## Tests (committed before the change)

- fbf29cf6, four guards: cli_parity
  nil_and_t_have_one_cell_each_whatever_reads_them (get, put,
  symbol-plist, setplist; symbol-name, eq, symbolp of nil and t from the
  reader, intern, a list, byte-compiled constants, a hash table, a
  variable; make-symbol's and a private obarray's "nil"/"t"),
  nil_and_t_s_plists_and_t_s_function_survive_a_dump_and_a_load,
  native_code_passes_and_returns_nil_and_t_as_the_cells_they_are, and the
  library test a_symbol_named_only_by_a_stack_word_survives_a_collection
  (verifier_tests.rs).  GNU and the base answer alike on all four.
- 42859f89, the editor sequence (ownership_tests.rs): the first editor
  puts fresh objects on nil's and t's plists and an interpreted function
  in t's cell, is dropped; a second editor collects twice and reads them
  back.  Fails on the base: each editor had its own nil and t cells
  (void-function t).  The keys are nil and t themselves, the only symbols
  both editors name: every other symbol is its editor's obarray's, so a
  key symbol from the first editor is not the second's (found when a
  first version keyed by `r445-seq' read nil in the second editor).

Found, not this round's: GNU -Q's nil plist holds
event-symbol-element-mask, event-symbol-elements and modifier-cache
after startup (parse_modifiers was run on nil); Emaxx's is empty.  The
first test reads its own properties only.

## Design

- alloc/symbols.rs: `LISPSYM', a static `LispSym([SymbolCell; 3])',
  align 64, nil t unbound (globals.h's lispsym; lread.c's
  init_obarray_once makes Qunbound, Qnil, Qt first).  Initialized const:
  nil and t SPECIAL, CONSTANT, their own values (SET_SYMBOL_VAL,
  make_symbol_constant, declared_special); unbound void (init_symbol),
  never interned (define_symbol skips Qunbound).  Sync by the runtime
  lock's claim, stated as HostSymbols states its Send (commit
  170c1592 removed ProcessTable's unfounded claim; this one holds: a test
  thread holds the runtime from its first Lisp to its exit);
  `builtin_lisp_symbol' asserts the hold in debug builds.  GNU's
  counterpart for the round audit's R4 (new state): globals.h:1387
  lispsym.
- Words: Value::Symbol is `cell - lispsym_base()' (make_lisp_symbol);
  kind()/symbol_cell()/bare_symbol() add it back (XBARE_SYMBOL,
  `SymbolName::of_word').  No test in Value::Symbol.  The words of nil, t
  and unbound stay 0, 48, 96.
- c_symbol_p: `SymbolCell::is_c_symbol' (address range).
- The obarrays: each editor (and the runtime's host table) has an
  initial obarray of its own, which GNU has not (one Vobarray).  Each
  files lispsym's nil and t at creation (`define_lispsym', lread.c's
  define_symbol: named on the first creation, by the C string's bucket),
  so one cell is in several chains linked through `next'.  Sound only if
  its `next' is the same in all: none.  So a lispsym cell ends its chain:
  filed first into an empty bucket, and `grow' and the image's order file
  lispsym cells first (debug assertion in `insert').  nil's and t's
  buckets never coincide (knuth_hash: nil bucket 1 of 8, t bucket 4 of 8,
  so they differ in the top bit at every size).  Not GNU's order after a
  grow (GNU's grow puts the old tail first); Emaxx's bucket contents are
  not GNU's anyway.
- Roots: `mark_lispsym_roots' (visit_static_gc_roots) from
  mark_scope_roots, which every collection runs through
  mark_thread_local_roots: name, value, function, plist of the three.
  The host table is made before marking begins, since its creation reads
  names (found: the first version read nil's marked name string in a
  host table made during the mark: "the length of a marked string read
  outside the collector").  The words naming the cells are immediates to
  the mark, which never sets their gcmarkbit, so the sweep has nothing to
  clear; it counts LISPSYM_SIZE used (sweep_symbols's num_used =
  ARRAYELTS (lispsym)).
- Conservative scan: `maybe_values' tries the word (mark_maybe_pointer
  (p, false)) and the word plus lispsym for a symbol only (alloc.c
  5313-5318), both always, as GNU does: a symbol's offset word can also
  be an address inside another object, and taking only the first find
  would free the symbol.  scan_words and conservative_values (native
  roots) use it; conservative_value is test-only now.
- Native runtime: bare_symbol_value_state is XBARE_SYMBOL of any symbol
  word (nil and t included), so the special cases of 0 and 48 in
  invoke_native_symbol_value and native_get_symbol_name go; decode_word's
  validity check of a symbol word looks at word + lispsym.
- Image: RootSlot::NilCells/TCells (11, 12) go; nil's and t's cells
  records (flags, function, plist) are written as before and carried by
  a copy relocation, EmacsRelocKind::CopyFromDump (code 2; pdumper.c's
  RELOC_EMACS_COPY_FROM_DUMP), whose slot field is the lispsym offset (0,
  48) and payload the record's dump offset; the loader installs them
  into lispsym's cells.  References to nil and t stay self-representing
  words.  The image's PermanentImage is never unmapped, so what a load
  installs stays valid.
- Test copier (cfg(test)): a lispsym cell copies to itself.

## T6: what process-wide nil and t did to the tests

- Every fresh initial obarray now holds nil and t, bound to themselves:
  symbol_cells's tests counted an empty fresh obarray (bound_len 0, 1,
  2, 4 become NIL_AND_T + 0, 1, 2, 4; the sorted names gain "nil" and
  "t").
- native_comp's canonical_nil_and_t_keep_their_obarray_owned_names_through_gc
  found the cells with mem_find; now asserts their addresses are
  lispsym's entries and that no block holds them.
- types.rs's nil_and_t_count_as_symbols read nil's name without the
  runtime or an obarray: it now takes the runtime and enters an obarray
  (lispsym's names are made by the first initial obarray, as
  init_obarray_once makes them).
- alloc/symbols.rs's tests' witnessed_symbol hid the symbol's word as its
  cell's address; it hides the cell's address now.
- Seen in a run: nil's and t's plists accumulate entries from many
  editors of one test process (event-symbol-element-mask,
  event-symbol-elements, modifier-cache, cl--class, each keyed by its
  editor's own symbol, so `put' adds them again for each editor: t's
  plist held five event-symbol-element-mask entries after a dozen
  tests).  That is one GNU process's behaviour (ERT runs share nil's
  plist) made odd by per-editor obarrays: the keys are distinct symbols,
  appended at the end, and they keep their dead editors' symbols alive.
  Not resolved; the GNU-faithful fix is that an editor made from an
  image (pdumper load, the test template's clone) installs that image's
  nil and t cells, which the template would have to keep, as a dump
  does.

## Status at hand-back (context limit)

Done, committed and pushed on wip/r445:
1. fbf29cf6 Test: the four guards (pass on the base and GNU).
2. 42859f89 Test: the editor sequence (fails on the base).
3. 25d2e006 the change (LISPSYM, offset words, define_lispsym and the
   chain-end rule, roots, sweep count, two-probe conservative scan,
   native XBARE_SYMBOL, the image's copy relocations, copier, test
   conversions).  fmt and clippy -D warnings clean (all targets and
   features); cargo check clean.

Checked on 25d2e006's gate build: the round's library tests
(nil_and_t_s_cells_outlive_the_editor_that_filled_them,
a_symbol_named_only_by_a_stack_word_survives_a_collection) pass plain
and under EMAXX_GC_VERIFY=1; nil_and_t (12 tests), types::symbols,
types::obarray, symbol_cells and ownership_tests pass.  The three
cli_parity tests passed on the base; not yet run on the head.

Open, in order:
1. alloc::symbols::tests::a_freed_symbol_s_function_is_the_dead_object
   fails after a_cell_past_the_frontier_is_no_symbol_whatever_it_holds in
   one process (its dead symbol kept, 1 witness), and the three tests
   after it then fail with "Lisp runtime panicked while active" (the
   failed test held the runtime).  Alone it passes; with a build that
   differed only by an environment-variable test in `maybe_values' (code
   layout) the pair passed, with and without the symbol probe.  A stack
   or register word that names the cell (as a pointer, or plus lispsym)
   in this build; find which (print the words of the scan that find the
   cell) before deciding whether it is the test's fragility or a fault.
2. The full library run (only filtered sets were run), cli_parity (the
   three new tests and the dump tests), pdumper's tests in full.
3. The mechanical commit: the 73 builtin_boolean lines to
   SymbolName::nil()/t() (builtin_boolean is now the constant cell, a
   wrapper; delete it after).
4. Release build r445 (relbuild.sh), probes.sh against bin/r444f2, the
   four new probes with make-symbol, intern-new and priv-intern
   (runprobes.sh in scratch/r445 runs them); disassemble a plist or
   function-cell read of the release build to see the add fold.
5. The accumulation of nil's and t's plists across a test process's
   editors (above).
6. HANDOVER and the plan's R13 bullets are the landing side's.

## Continuation

### 1. The failing test (b764f193)

On 25d2e006's gate build a_freed_symbol_s_function_is_the_dead_object
failed alone as well (`--exact', RUST_MIN_STACK as the cargo config
sets it), so it was this build's layout, not the order.  Instrumenting
`scan_words' moved the code and the failure went, so the word was found
with gdb on the unchanged binary (scratch/r445/gdb/scan.py): the cell's
address from `function_word''s argument, then at mark_all_stacks's
entry a read of the stack from rsp to its end for any word naming the
cell as a pointer or plus lispsym, with the frames' stack pointers.
One hit: 0x7ffff53fc020, the word 0x7fffeca2b9e0, the cell's address
(a pointer, not an offset from lispsym), at the stack pointer of
witnesses_after_collection's frame.  Its code (`sub $0x68,%rsp', then
the call to clobber_stack) never writes that slot before the
collection: it is what the test's preceding `scan_finds' left there
(conservative_value -> maybe_values -> mem_find of the address, whose
frames lay at the same depth).  clobber_stack inside
witnesses_after_collection clears below that frame, not the frame.

Decision: the scan and the sweep are right; a word in a live frame that
names a cell is a root to mark_memory too, and GNU promises no stale
word is gone.  The test clears the stack below its own frame before
the collection (`clobber_stack()' in its body, as
a_dead_symbol_at_the_frontier_s_block_end_dies_in_its_first_collection
does); its assertions are unchanged.  alloc::symbols::tests 8 of 8,
plain and under EMAXX_GC_VERIFY=1, and the test alone.

The poisoning of the tests after a failed one is runtime.rs's design
(`Runtime::lock': "Do not recover a poisoned heap after a panic escapes
the runtime"); every test releases the runtime that way, so nothing
changes there.

### 2. nil's and t's cells across editors (66a1b86a test, 3ab11c4c fix)

The paths that make an editor (test_support.rs, batch.rs):
`Interpreter::new()' (temacs: many library tests directly, and a boot
whose image does not load), `Interpreter::for_image()' then
pdumper_load (a boot from `--dump-file' or the harness's fixture image,
EMAXX_FIXTURE_IMAGE_DIR, which the gate sets), and the image template's
`deep_clone_image' (EMAXX_IMAGE_TEMPLATE; `Interpreter::clone' plus the
copier, no construct).  Both constructors go through
`Interpreter::construct'.

Test (66a1b86a, ownership_tests.rs
an_editor_after_another_finds_nil_and_t_as_a_new_process_does): a first
editor, in a frame of its own, puts a list naming an uninterned symbol
on nil's plist, a vector naming one of its obarray's symbols on t's,
an interpreted function in t's cell, witnesses the two symbols in a
weak-key table and is dropped; after clobber_stack a second editor
collects twice and reads (get nil t) (get t t) (symbol-function t)
(symbol-function nil) and the table's count.  GNU -Q in a new process:
(nil nil nil nil); the first editor's forms answer as GNU's
(scratch/r445/seq1.el).  On 25d2e006 it fails: the second editor read
(("xxx" r445-u 1.5) [(r445-a . "b") [r445-a r445-a]] (lambda (x) (* x
3)) nil 2).  It replaces 42859f89's test, whose expectation (the second
editor reads the first's) was the interim design; the round's diff from
7eb44d0c has one such test either way.

Fix (3ab11c4c), GNU's model: the cells are the process's; a process
starts them as temacs (lread.c's init_symbol, init_obarray_once) or its
image installs them (pdumper.c's RELOC_EMACS_COPY_FROM_DUMP).
- `alloc::init_lispsym', called first in `Interpreter::construct':
  flags, state, value, function and plist as the const initializer
  (`lispsym_cells', which the static also uses); the name, `interned'
  and `next' kept.  construct marks every name builtin at its end, nil
  and t again.  for_image's load then installs the image's records
  through `install_lispsym_cells' (the load's loop, now shared).
- The template: `keep_lispsym_cells' (cfg(test)) records nil's and t's
  function, plist and trapped_write in the new InterpreterState field
  `kept_lispsym' (cfg(test)), called by test_support when the template
  is stored (the moment a dump would be made); `deep_clone_image'
  installs copies made by its copier, and the clone keeps none.  The
  field is marked in mark_static_roots_into (every live state is marked
  at every collection) and listed in ROOTS_RESET_AFTER_LOAD.  Round
  audit R4 (new state): GNU's counterpart is the dump's copied records
  of the lispsym entries (dump_drain_copied_objects) that
  RELOC_EMACS_COPY_FROM_DUMP installs.
- Test of the template path in the fix commit (it calls the new
  keeping): a_clone_of_the_image_template_finds_nil_and_t_as_the_
  template_kept_them; the template puts (r445-kept "kk") on nil's plist
  and car in t's cell; a first clone fills the cells and is dropped; a
  second clone reads ((r445-kept "kk") nil car 0).
Both pass plain and under EMAXX_GC_VERIFY=1; anti_cheat 28 of 28.
Not this round's (recorded only): GNU -Q's nil plist holds
event-symbol-element-mask, event-symbol-elements and modifier-cache;
Emaxx's is empty (r444f2 too).

### 3a. Tests that read the old representation (f4ba3de0)

The first full run stopped being useful at its first failure (the
runtime is poisoned after a test panics, by design):
- verifier_tests' a_symbol_named_only_by_a_stack_word_survives_a_
  collection (round's own) failed in the full run only: with two
  tries a word can find two objects, and the test-only
  conservative_value kept the first; the symbol's word taken as an
  address (34 MB below the cell) fell inside another block in the full
  run's heap.  conservative_value is the first try alone again
  (mark_maybe_pointer (p, false), what the tests that ask
  live_symbol_holding mean: scan_finds in alloc::symbols and strings);
  the symbol test asks conservative_values (both tries) for its word.
- native_comp's native_gc_uninterned_symbols_are_weak_across_collectors
  looked for a symbol's cell at its word; it keeps cell addresses.  It
  failed on 25d2e006 already (not in the earlier filtered runs).
native_comp 224 of 224, alloc::symbols, strings, verifier_tests pass
plain and under EMAXX_GC_VERIFY=1.

### 3b. Dumped aliases (69597870 test, beb64b3f fix)

pdumper's image_records_symbol_cells_from_the_interpreter segfaulted
(Debug of an Option<SymbolName> in a failed assert_eq: the mapped
`zz-dump-alias''s alias was not a cell), and every cli_parity test
failed on 25d2e006: target/gate/emaxx.pdmp, which the harness dumps
with the head binary, crashed the head at startup.  Cause: a mapped
cell's val.alias is a raw pointer (SymbolName, the cell's address),
and the dumper wrote it with field_lv, the target's Lisp_Object, which
was its address only while a symbol's word was; nil's and t's words
were never addresses, so the base already crashed loading an image of
`(defvaralias 'x nil)' (scratch/r445/alias: segfault on the load).
GNU: dump_symbol's `dump_field_lv_rawptr (..., &symbol->u.s.val.alias,
Lisp_Symbol, ...)', dump_do_fixup's DUMP_FIXUP_LISP_OBJECT_RAW
(pdumper.c:3986-4027): RELOC_DUMP_TO_EMACS_PTR_RAW to a lispsym entry,
RELOC_DUMP_TO_DUMP_PTR_RAW otherwise.
- Test (cli_parity a_dumped_variable_alias_points_at_its_target_after_
  the_load): aliases to a defvar, nil, t and case-fold-search, dumped
  and loaded; GNU (5 nil t zz-base nil t t t 9 (setting-constant
  zz-alias-t)); the base segfaults on the load, the head at its own
  startup.
- Fix: Fixup::LispObjectRaw from field_lv_rawptr_symbol (no
  self-representing shortcut), resolved to DumpToEmacsPtrRaw (12, the
  entry's offset from lispsym), DumpToDumpPtrRaw (a cell of the
  blocks) or DumpToDumpObjectPtrRaw (13, by number: Emaxx's loader
  makes the unmapped symbols, named by number as DumpToDumpObject
  names them; GNU has every symbol at a dump offset).
  relocate_symbols writes the target's cell for those codes on the
  value word.  image.rs's round trip lists codes 12 and 13 and asserts
  none past 13 (it asserted none past 11: a format extension, T3).
After it: pdumper 70 of 70 plain and under EMAXX_GC_VERIFY=1; the
round's four cli_parity tests pass (nil_and_t_have_one_cell...,
nil_and_t_s_plists..._dump_and_a_load, native_code_passes..., the
alias test).

### 4. The mechanical commit (567dde0b)

`git grep builtin_boolean -- src' had 56 lines at 25d2e006's
successor: 54 calls, the wrapper and a test's name
(standard_unintern_preserves_builtin_boolean_identity, kept).  The 54
calls name SymbolName::nil()/t() (lisp.h's builtin_lisp_symbol (0) and
(1)), the wrapper is deleted, rustfmt rejoined shortened lines; nothing
else in the commit.  Its message says 55 calls; the count is 54.
fmt and clippy (all targets, all features, -D warnings) clean.

### 5a. The release build and the disassembly

bin/r445 (relbuild.sh at 567dde0b, clean tree).  `file': "ELF 64-bit
LSB executable", not position-independent; LISPSYM at 0xf2dcc0.  In
`objdump -d' of the binary, 734 instructions take a displacement from
lispsym: 523 `lea 0xf2dcc0(%reg),%reg' (a cell made from a word: the
add is the lea itself, e.g. checked_symbol_identity and direct_get),
and 39 loads of a function or plist word straight from the word, the
add folded into the load's displacement: Interpreter::funcall_value at
0x622da5 `mov 0xf2dcd8(%rsi),%r15' (lispsym + 24, the function cell,
the symbol's word in %rsi), intervals::symbol_get at 0x667355 `mov
0xf2dce0(%rax),%rdi' (lispsym + 32, the plist).  Where the cell is
passed on (direct_symbol_function gets it from
checked_symbol_identity, then `mov 0x18(%rdx),%rdx'), the add is one
lea, as GNU's XSYMBOL is in a non-PIE build.

### 5b. Probes (bin/r445 at 567dde0b against bin/r444f2)

probes.sh r445 (m2/probes/r445.txt), instructions a unit, base -> head:
native-funcall 423.2 -> 422.1, native-apply 423.2 -> 422.2,
native-mapcar 3,223.7 -> 3,206.9, mapcar-bc 33,691.8 -> 33,594.1,
interp-ignore 3,042.7 -> 3,073.0 (+30.3), lex-rec 46,435.6 -> 46,437.8
(+2.2), dyn-rec 29,643.3 -> 29,854.4 (+211.1), apply-11 1,260.7 ->
1,259.6, callint 1,139,289.4 -> 1,121,679.0, callint-p 17,182.5 ->
17,189.6 (+7.1), string-match 2,566.6 -> 2,566.7, killall 34,064.8 ->
34,079.7 (+14.9), replace-match 31,677.4 -> 30,989.3, upcase-unibyte
7,986.4 -> 7,942.3; startup 120,328,847 -> 120,288,195.
runprobes.sh (extra-r445.txt; GNU from extra-gnu.txt): getnil 497.7
-> 465.6 (GNU 375.0), plistnil 332.7 -> 299.7 (GNU 336.0), get 210.7
-> 218.7 (+8.0; GNU 328.0), symname-nil 96.7 -> 96.7 (GNU 177.0),
make-symbol 1,194.0 -> 1,189.9, intern-new 3,778.9 -> 3,729.7,
priv-intern 3,248.3 -> 3,178.5.

By function (fn.py, PAD min and 1000, scratch/r445/fn-*.txt):
- lex-rec and callint-p: fn.py's own runs put the head lower (lex-rec
  -30.0 and -74.8, callint-p -54.9 and -46.6): probes.sh's +2.2 and
  +7.1 are the runs' spread (the conservative scan's second try,
  conservative_values' closure and mem_find, +250 there, against
  mark_names -150 to -300: the host table no longer files per-editor
  nil and t cells).
- dyn-rec +213.2 / +212.5: funcall_interpreted_lambda'2 +168.0 in both
  environments, eval_cons_call'2 +16, eval_native_form'2 +12,
  funcall_interpreted_lambda +12.  A function rises: not layout.  Not
  yet read by instruction.
- interp-ignore +30.3 / +30.3: eval_sub'2 +20, lookup_symbol_plain +12,
  eval_native_form'2 +8 (mark_names -15).  Not layout; not yet read by
  instruction.
- killall +14.4 / +14.2: get_symbol_property_of +71,
  checked_symbol_identity +70 (LIFTED_PRIMITIVES -108 and -39).
- get +8.0 / +8.0: get_symbol_property_of +6, get_plain +2.  Read by
  instruction: the plist walk's key test goes through Value::kind(),
  which for a symbol word tests 0, 48 and 96 and then forms the cell
  (`lea 0xf2dcc0(%rcx),%rcx') to compare it with PROPERTY's cell, and
  the call makes PROPERTY's word (`mov $0xf2dcc0; sub') for the nil
  and t keys: the add itself, in a place where GNU's plist_get adds
  nothing (EQ compares the words).  The base compared the word with
  the cell's address, which was the same number.
So the dearer probes are not layout, and at least get's (and by its
functions killall's) is the add the representation brings to code
that forms a cell to compare symbols where GNU compares words.  As the
brief says, stopped and reported rather than changed: the GNU-faithful
remedy would be EQ by word at those comparisons (plist_get's
`EQ (XCAR (tail), prop)'), which is GNU's code, not a way around its
representation, but it is a change of each such site and was not made
here; dyn-rec's and interp-ignore's functions are to be read by
instruction first.

getnil is 465.6, not the plan's 225: Bget's fast path (get_plain)
takes a symbol cell, and nil's word is Kind::Nil, not Kind::Symbol, so
(get nil 'foo) goes through op_in_place's general call (161 of the
465.6), as on the base (fn.py: the head lost builtin_boolean's 29 and
nothing else moved).  GNU's Bget takes any symbol.  That is D128's
matter (nil and t kinds apart from symbols; round 367's draft), M3's.

### 3c. The full library run at 567dde0b

`cargo test --profile gate --lib -j2', two test threads, as root, with
EMAXX_FIXTURE_IMAGE_DIR (the gate's loadup image, scratch/r445/
fixture-images; without it every boot reconstructs and a run took 30
minutes for 800 tests).  One process does not fit: the OOM killer took
it at 2,396 of 3,897 (full4.log); the remaining 1,501 in a second
process (--exact, rest.sh) grew to 12 GB RSS (full5-rss.log) and was
stopped at 935 of them, by me, to free memory.  So 3,331 run, 3,897
not all: about 566 (lisp::primitives::tests from
print_prunes_charset_properties... on, and after) not run at the head.
Failures (11):
- Root only (pass as user gate, env -i): eval_02's
  byte_compile_file_reports_an_unwritable_target_like_gnu, compat_01's
  file_writable_p_is_nil_for_missing_files_in_unwritable_directories,
  compat_02's save_buffer_skips_unmodified_and_unchanged_files.
- My shell's environment only (pass under env -i LANG=C, the gate's):
  uninterned_symbols' coding_types_and_eol_types_are_their_symbols_
  not_their_names, primitives::tests' char_charset_family_follows_
  charset_c, conversions_run_in_codings_work_buffer_through_safe_call,
  current_column_scans_back_as_indent_c_in_a_plain_buffer,
  file_names_reach_the_host_through_encode_file_and_return_through_
  decode_file (and print_prunes_charset_properties..., not rerun).
- OPEN, real at this build: primitives::tests'
  fonts_sqlite_and_treesit_objects_cons_their_gnu_structs ((13 100 99
  1386) ... against GNU's (13 100 100 1400) ...),
  make_mutex_condvar_and_thread_cons_thread_h_s_structs and
  module_user_pointers_and_functions_cons_their_gnu_structs: each
  census reads one vector fewer made than kept (99 for 100), alone and
  under env -i, at 567dde0b's gate build.  A build differing only by an
  environment test in `maybe_values' passes all three, with the scan's
  second try on and off: layout, a stale word that keeps the `cells'
  probe's object alive through the "before" census, as item 1 was.
  Not yet found which word (the gdb method of item 1 applies: break at
  mark_all_stacks during the `kept' census and search the stack for a
  word naming the last object `cells' made).  The base passed them
  (round 444's gate), so the landing gate would fail them at this
  build.
Other runs at the head: cli_parity's dump tests (11 named with dump,
image or pdmp, the alias test among them) and the round's three, 13 of
13; native_comp_identity 1 of 1; pdumper 70 of 70 (beb64b3f, plain
and EMAXX_GC_VERIFY=1); native_comp 224 of 224, ownership_tests,
alloc::symbols, alloc::strings, verifier_tests, nil_and_t (11),
anti_cheat (28) pass.  clippy -D warnings (all targets, features) and
fmt clean at 567dde0b.

## Status at hand-back (continuation, context limit)

Done and pushed on wip/r445 (head 567dde0b): b764f193, 66a1b86a,
3ab11c4c, f4ba3de0, 69597870, beb64b3f, 567dde0b (above), on the first
implementer's fbf29cf6, 42859f89, 25d2e006.  bin/r445 built at
567dde0b; probes in m2/probes/r445.txt and scratch/r445/extra-r445.txt;
fn.py outputs scratch/r445/fn-*.txt.

Left, in order:
1. The three census tests above (layout; find the stale word, then
   decide as item 1 did).
2. The probes dearer than the base, all shown not layout: dyn-rec
   +213 (funcall_interpreted_lambda +168), interp-ignore +30 (eval_sub
   +20, lookup_symbol_plain +12), killall +14 (get_symbol_property_of
   +71, checked_symbol_identity +70), get +8 (get_symbol_property_of:
   the lispsym add in a kind()-based symbol compare where GNU's
   plist_get compares words with EQ).  Read dyn-rec's and
   interp-ignore's functions by instruction; the remedy GNU's code
   implies is EQ by word at such compares, not made here.
3. The rest of the full run (the ~566 tests not run at the head),
   in groups as the gate runs them (one process OOMs).
4. getnil 465.6 (plan 225) is D128's: Bget's fast path takes symbol
   cells, not Kind::Nil.
5. HANDOVER, the plan's R13 bullets: the landing side's.

## Second continuation

Head 567dde0b at the start; the gate test binary rebuilt there
(target/gate's deps had gone).  Tools added under scratch/r445/c2:
find.py (gdb: the header a pseudovector's allocate returns, then at
each mark_all_stacks every word of the running stack that names it,
as a pointer or plus lispsym, with the frames), watch.py (gdb: a
hardware watch of one stack slot from the object's allocation on),
insn.py (callgrind --dump-instr=yes at two run counts: each
instruction's executions a unit, with objdump's text).

### 1. The three census tests (d73e710f)

At 567dde0b alone (and in the earlier full run, in sequence):
- make_mutex...: ((9 100 99 990) (17 100 198 1881) (64 100 99 6435))
  for GNU's ((9 100 100 1000) (17 100 200 1900) (64 100 100 6500));
- module_user_pointers...: ((2 100 99 297) (8 100 99 891)) for
  ((2 100 100 300) (8 100 100 900));
- fonts_sqlite...: every kind but the parser 99 (13 100 99 1386, 5 100
  99 594 twice, 6 100 99 693, 4 100 99 495; parser 15 100 100 1600).
Each kind's census before counts one object of that kind more (one
mutex, and for the condition variable it and its mutex: 198, 1881 =
1900 - 19), the same in three runs: deterministic.

The object (find.py, mutex test): the mutex `cells' made just before
(the first make-mutex, header 0x7fffec61b8e0).  The word: its own
tagged word 0x7fffec61b8e5 (the first try, mark_maybe_pointer (p,
false); a GNU word, no lispsym offset), at 0x7ffff53fad08 in the
second collection of the census before, in the frame of
Interpreter::funcall_value for `(funcall census)' at sp + 0x68 (frame
sp 0x7ffff53faca0, its caller eval_sub's 0x7ffff53fad80).
funcall_value's frame (6 pushes, `sub $0xa8,%rsp') has no access to
0x68(%rsp) on this path: never written.  Who wrote it (watch.py): the
only write after the allocation, at pc 0xfa3a26 `mov
%rcx,0xe8(%rsp,%r13,8)' in eval_many_native (frame sp 0x7ffff53fac20):
its `argvals[8]' for (ignore x) (eval_sub's argvals; `ignore' is
native code), the word left when the call returned.  In the census
after, it is gone: during the hundred calls eval_native_form's calls
(to eval_list_length and let_with_values) push their return addresses
there.  module and fonts: the same slot of the same frame
(funcall_value, sp + 0x68), the user pointer's and the font-spec's
tagged words.

The base (7eb44d0c's gate test binary, built for this from git
archive in scratch/r445/c2/base with the same target directory; it
passes): the same word in the same slot (funcall_value at
0x7ffff53fac50, sp + 0x68), in both collections of the census before
AND both of the census after, so it counted the stale mutex twice and
the difference was 100.  Frames along the census chain, head against
base: eval_native_form 352/368, funcall_interpreted_lambda 320/336,
call_function_value_general 224/192, the others equal; the loop's
frames now lie 0x50 bytes lower, where they overwrite the slot.

Decision: not a fault of the scan, the sweep or the census (a tagged
word of a live object, found by the first try); no local or spill of
the round holds it (the writer is eval_many_native's argument array,
unchanged; the slot is unwritten in funcall_value's frame in both
builds; the round changed frame sizes only).  A stale word in a live
frame is a root to mark_memory too, and GNU's eval_sub leaves its
argvals the same way.  So the programs change, GNU-identically: each
holds every object it makes to its end (`held', bound first; `cells'
pushes x where it called (ignore x), `kept' pushes its list after the
census after), so no stale word can count an object at one census and
not the other.  Expected strings unchanged; GNU 30.2 -Q --batch
answers the new mutex program ((9 100 100 1000) (17 100 200 1900) (64
100 100 6500)) three times (scratch/r445/c2/gnu/mutex.el), and the
tests' oracle halves run GNU on all three.  The three pass alone and
together, plain and under EMAXX_GC_VERIFY=1.

### 2. The dearer probes

Read by instruction (insn.py, PAD min, bin/r444f2 against bin/r445;
scratch/r445/c2/{get,killall,ignore,dynrec}-*.txt):
- get: get_plain added `lea lispsym(%rdx)' and `lea lispsym(%rcx)'
  (both cells formed for the call), get_symbol_property_of a `lea' per
  key (kind()'s cell, compared with PROPERTY's) and `mov $lispsym; mov;
  sub' (PROPERTY's word for the nil and t keys).
- killall: the same walk (kill-all-local-variables' permanent-local
  test, 23 calls a unit, +71) and checked_symbol_identity (35 calls,
  +2 each: `lea lispsym(%rsi),%rdx; jmp', the cell it returns formed,
  the block order changed).
- interp-ignore: lookup_symbol_plain `mov $lispsym; mov; sub' (the
  form's word made again from the cell for Fassq, 4 a unit = +12);
  eval_sub `lea lispsym(%rbp),%r15' and a `test %r15,%r15; jne' of the
  Option<SymbolName> carried across the tail's check (5 a unit).
- dyn-rec: funcall_interpreted_lambda 238 -> 250 instructions a call
  (all 15 calls of a unit take the same path): one `lea
  lispsym(%rsi),%rdx' (the parameter's cell, whose name's first byte
  is read for `&'), the other 11 register allocation around
  specbind_symbol_record's call (moves before and after it; the frame
  16 bytes smaller); eval_cons_call `lea lispsym(%r14),%r13' (the head's
  cell kept beside the folded function read `mov lispsym+24(%r14)').

Fixes:
- e2081c8e fns.c: plist_get compares the words.  `plist_get(plist,
  prop)' (inline): EQ (XCAR (tail), prop) as a word compare, a symbol
  with position's symbol while the flag is set; get_symbol_property_of
  makes PROPERTY's word once after an empty plist answered; get_plain
  and direct_get pass the property's word (any bare symbol, nil and t
  included, as Fget's plist_get takes any PROP) and read the plist from
  the cell symbol_cell gives (the add folds into the load).
- 25850a24 eval.c: lookup_symbol_plain takes the form's word (unsafe
  fn, the caller has seen symbol_cell answer; the cell formed for the
  value read alone), assq_binding_bare/with_pos take the symbol's
  word; eval_cons tests the head for a symbol after CHECK_LIST (GNU's
  order), the cell formed where the function cell is read.  (Its
  message's 3,044.8 was measured with a further `assert_unchecked
  (cell != 0)' in of_word that changed nothing and was taken out before
  the commit; r445b below is the commit.)
- Not changed: checked_symbol_identity (the lea is XSYMBOL's add, the
  cell formed for its callers to read through; +2 a call, killall is
  cheaper than the base anyway); funcall_interpreted_lambda (below).

Probes, r444f2 -> r445 -> r445b (25850a24, relbuild clean;
m2/probes/r445b.txt, scratch/r445/extra-r445b.txt):
native-funcall 423.2 422.1 422.2; native-apply 423.2 422.2 422.2;
native-mapcar 3,223.7 3,206.9 3,207.0; mapcar-bc 33,691.8 33,594.1
33,579.2; interp-ignore 3,042.7 3,073.0 3,044.9 (+2.2); lex-rec
46,435.6 46,437.8 46,268.3; dyn-rec 29,643.3 29,854.4 29,832.3
(+189.0); apply-11 1,260.7 1,259.6 1,259.6; callint 1,139,289.4
1,121,679.0 1,120,252.1; callint-p 17,182.5 17,189.6 17,138.1;
string-match 2,566.6 2,566.7 2,570.7 (+4.1, new); killall 34,064.8
34,079.7 33,821.3; replace-match 31,677.4 30,989.3 31,070.5;
upcase-unibyte 7,986.4 7,942.3 7,941.8; startup 120,328,847
120,288,195 119,981,258.  Extra (base -> r445 -> r445b; GNU): getnil
497.7 465.6 431.7 (375.0); plistnil 332.7 299.7 299.6 (336.0); get
210.7 218.7 174.7 (328.0); symname-nil 96.7 96.7 96.6 (177.0);
make-symbol 1,194.0 1,189.9 1,189.8; intern-new 3,778.9 3,729.7
3,729.6; priv-intern 3,248.3 3,178.5 3,178.5.

### 3. Tests at 25850a24

Library (gate profile, fixture images): alloc::, types::symbols,
types::obarray, symbol_cells, ownership_tests, verifier_tests,
native_comp, pdumper, the three census tests, `plist', `nil_and_t':
394 of 394 plain and 394 of 394 under EMAXX_GC_VERIFY=1.  cli_parity
(the round's four, and the tests named dump, image or pdmp): 13 of 13.
native_comp_identity 1 of 1.  fmt clean; clippy --all-targets
--all-features -D warnings clean.

## Status at hand-back (second continuation, context limit)

Done and pushed on wip/r445 (head 25850a24): d73e710f (the census
tests), e2081c8e (plist_get by words), 25850a24 (symbol forms by
word).  bin/r445b built at 25850a24.

Left, in order:
1. dyn-rec +189 (funcall_interpreted_lambda: its parameter loop forms
   the cell to read the name's first byte for `&' where GNU's
   funcall_lambda compares EQ (next, Qand_rest) and EQ (next,
   Qand_optional) and never reads the name; the other 11 instructions
   a call are register allocation around specbind_symbol_record).
   GNU's form: the parameter kept as its word, compared with the
   &rest/&optional keys' words, cons_binding and specbind given the
   word; specbind forms the cell where it reads it.  Then
   eval_cons_call's kept cell (`lea', +1 a call).
2. interp-ignore +2.2 (eval_sub's remaining +6 and eval_native_form's
   +8: one `lea' and one `mov $lispsym' a unit each; read them by
   instruction at r445b) and string-match +4.1 (new at r445b: by
   function, PAD min and 1000, before anything else: layout or not).
3. The item 1 census tests in their module (1066 primitives tests)
   not rerun; the full gate is the landing side's.

## Third continuation

Head 25850a24 at the start.  Scratch: scratch/r445/c3 (idiff.py and
isum.py: insn.py listings of one function diffed with addresses and
lispsym masked; gnu/: the test programs and GNU's answers).

### 1. dyn-rec: funcall_lambda's parameter loop

By function at r445b (fn.py, PAD min; fn-dyn-rec-min-r445b.txt):
+190.6 a unit: funcall_interpreted_lambda'2 +168 (+12 a call, 14
calls) and +12 (the outer call), eval_cons_call +18, eval_native_form
+10, checked_symbol_identity +2, let_binding_parts +2;
undo_specpdl_entry -16, eval_sub -5.

GNU's loop, as the oracle has it (eval.c:3279-3322 at 636f166c), is
not quite the brief's: `next = maybe_remove_pos_from_symbol (XCAR
(syms_left)); if (!BARE_SYMBOL_P (next)) xsignal1 (Qinvalid_function,
fun); if (BASE_EQ (next, Qand_rest)) ... else if (BASE_EQ (next,
Qand_optional)) ... lexenv = Fcons (Fcons (next, arg), lexenv) /
specbind (next, arg)'.  The binding gets the bare symbol (a symbol with
position's symbol while the flag is set); the brief's SYMBOLP and EQ
answer the same tests.  Emaxx's lisp.h SYMBOLP-and-XSYMBOL is
primitives::lisp_symbol (the bare symbol first, then the flag and
symbol_with_pos_parts): used for maybe_remove_pos + BARE_SYMBOL_P.

Test first (b53d8e46, cli_parity
an_interpreted_lambda_list_binds_and_signals_as_funcall_lambda):
&rest/&optional misplaced, repeated or last, (1), ("a"), (a . b), (a
&rest b . c), each through an interpreted closure (make-interpreted-
closure), a lambda list with two arguments and with none; nil, t,
(&optional nil), (&rest t), (:k), (a nil) as names, lexical (the
environment read back with internal-make-interpreted-closure-function
nil) and dynamic; a symbol with position as a name, as &optional and
&rest, and as a special variable's name, with the flag nil and t (the
binding's symbol read back: bare).  GNU 30.2, r444f2 and r445b print
the same (gnu/t4.el, src-t4.txt, r444f2-t4.txt, r445b-t4.txt).

Found, not this round's: GNU's eval_sub looks every symbol up in the
lexical environment, nil and t included, so after (funcall
(make-interpreted-closure '(nil) '((list nil)) '(t)) :k) GNU answers
(:k) where Emaxx answers (nil) (eval's fast path returns nil and t
unlooked: is_nil_t_or_fixnum); r444f2 the same.  funcall_lambda's
binding is GNU's in both (the environment holds (nil . :k)); the test
reads the environment, not nil.

The change (d4ffd875): the loop as GNU's, `lisp_symbol' for
maybe_remove_pos + BARE_SYMBOL_P, `cached_symbol!("&rest").with(|key|
Value::Symbol(*key).word() == next.word())' and the same for
&optional (BASE_EQ: Emaxx's keys are per-editor slots holding cells,
so the key's word is its cell less lispsym; GNU's Qand_rest is an
immediate), `Value::cons(Value::cons(next, argument), lexenv)', and
specbind given the word.  specbind_symbol_record became `unsafe fn
specbind(symbol: Value, ...)', eval.c's specbind (Lisp_Object symbol,
...): the cell formed inside (XSYMBOL); its contract is a bare
symbol's word, as lookup_symbol_plain's is (25850a24), since GNU's
CHECK_SYMBOL is the caller's test here; specbind_symbol and
bind_special_symbol pass `Value::Symbol(*symbol)'.  A first try
(r445c-w1: the same loop, specbind still given the cell by reference)
left 244 instructions a call (base 238, r445b 250): the cell formed
and stored for the reference, lispsym kept in a register for the two
key compares and rematerialized after the call.

eval_cons_call's kept cell (317eb9a3, after the guard 4abf2e96):
eval_sub keeps original_fun and reads `XSYMBOL (fun)->u.s.function'
at each retry; eval_cons_call formed the head's cell and carried it
(Option<SymbolName>) into eval_call, eval_call_rooted and
finish_eval_call.  They take `callable: Option<Value>', the bare
symbol's word (the head's, t's, or a symbol with position's symbol
under the flag via callable_symbol_name), and form the cell where the
function cell is read (resolve_symbol_call) and where the call names
its symbol (CallName::Symbol).  eval_many_subr/native lose their cell
parameter (their rooted call gets the head's word).  The guard
4abf2e96 (cli_parity a_form_s_head_and_setq_s_variable_are_taken_as_
their_words): heads that are symbols with position (flag nil and t,
the frame recorded as written), t, nil, a lambda, 1; setq of symbols
with position (lexical and dynamic), nil, t, :k, 1, "s", odd counts.
GNU, r444f2, r445b and the trial build print the same.

### 2. interp-ignore: Fsetq (fc881869)

By instruction at r445b (insn.py, PAD min; c3/ignore-{base,r445b}.txt,
isum.py): eval_sub 875 -> 877 a unit (no lispsym add left: the
function read is folded, `mov lispsym+24(%rsi)'; the +2 are spills of
the reordered head test), eval_native_form 176 -> 184 and
eval_cons_call 62 -> 64 (the kept cell's lea, item 1).
eval_native_form's +8 are sf_setq's, for (setq counter (1+ counter))
in dotimes's expansion: the variable's cell formed (`lea
lispsym(%rcx),%r11') and spilled across the value's evaluation, then
made a word again for Fsetq's Fassq (`mov (%rsp),%rax; mov
$lispsym,%ecx; sub'), with register moves around them.  GNU's Fsetq
keeps SYM and hands Fassq the word.  The change: sf_setq keeps the
bare word (maybe_remove_pos, then BARE_SYMBOL_P: the same symbols as
the old symbol_cell/nil/t match, unbound not), the lexical lookup
takes the word (set_lexical_variable_checked), the cell is formed for
the plain-store test and the stores (`testb $0x4,lispsym+2(%rbp)',
folded).  On the trial build with all three changes (r445c-w2):
eval_native_form 180 (the cell is still formed once, `lea', and
stored for the by-reference calls of the store paths: +1 lea and a
spill over the base, whose word was the cell), eval_cons_call 63,
eval_sub 875; interp-ignore 3,035.6, dyn-rec 29,636.5.

### 3. string-match: layout

fn.py at r445b against r444f2 (c3/fn-string-match-{min,1000}-r445b.txt):
PAD min 2,570.6 -> 2,566.7 (-3.9: libc's __memcmp_avx2_movbe 23 ->
19, nothing else), PAD 1000 2,566.7 -> 2,566.6.  No function of the
binary rises in either environment; the probe's +4.1 in probes.sh is
memcmp's cost moving with the compared strings' placement (fn.py's
run put the base at the dearer figure).  Layout, as the common rules
define it.

### 4. Probes (probes.sh against bin/r444f2; runprobes.sh)

Tags, each relbuild.sh from a clean tree: r445c = d4ffd875
(funcall_lambda), r445d = 317eb9a3 (eval_sub's call), r445e =
fc881869 (Fsetq).  m2/probes/r445{c,d,e}.txt, scratch/r445/
extra-r445{c,d,e}.txt.  Base r444f2 -> r445b -> r445c -> r445d ->
r445e:
- native-funcall 423.2 422.2 422.1 422.1 422.2
- native-apply 423.2 422.2 422.1 422.2 422.1
- native-mapcar 3,223.7 3,207.0 3,207.0 3,207.0 3,207.0
- mapcar-bc 33,691.8 33,579.2 33,593.3 33,588.7 33,590.5
- interp-ignore 3,042.7 3,044.9 3,043.8 3,039.7 3,035.5
- lex-rec 46,435.6 46,268.3 46,116.9 45,987.2 45,982.4
- dyn-rec 29,643.3 29,832.3 29,714.5 29,641.5 29,636.6
- apply-11 1,260.7 1,259.6 1,259.7 1,259.6 1,259.7
- callint 1,139,289.4 1,120,252.1 1,122,590.9 1,122,580.6 1,120,444.7
- callint-p 17,182.5 17,138.1 17,140.8 17,137.4 17,123.4
- string-match 2,566.6 2,570.7 2,570.6 2,570.7 2,566.6
- killall 34,064.8 33,821.3 33,820.9 33,820.3 33,821.3
- replace-match 31,677.4 31,070.5 31,072.4 30,959.5 30,959.7
- upcase-unibyte 7,986.4 7,941.8 7,941.7 7,941.6 7,941.2
- startup 120,328,847 119,981,258 119,983,708 119,988,375 119,983,562
Extra (base -> r445b -> r445e; GNU): getnil 497.7 431.7 431.7
(375.0); plistnil 332.7 299.6 299.7 (336.0); get 210.7 174.7 174.6
(328.0); symname-nil 96.7 96.6 96.6 (177.0); make-symbol 1,194.0
1,189.8 1,189.9 (1,810.9); intern-new 3,778.9 3,729.6 3,729.7
(2,549.9); priv-intern 3,248.3 3,178.5 3,178.7 (2,417.9).
At r445e every probe is at or under the base and startup under it;
string-match is back at the base's figure (its r445b-d +4 was
memcmp's placement, item 3).  dyn-rec by stage: funcall_lambda
-117.8 a unit, eval_sub's call -73.0, Fsetq -4.9.  By instruction on
the trial build r445c-w2 (all three; c3/dynrec-w2.txt):
funcall_interpreted_lambda 242 a call (base 238, r445b 250: the loop
is now the GNU form's, its key reads two slot loads with their
TLS reads and tests, against the old name read), eval_cons_call +33
a unit over the base (the cell is formed once in eval_call's retry
loop, hoisted by LLVM, and passed by reference), eval_sub -93.

### 5. Tests at fc881869

Gate build of fc881869 (clean tree); library groups run with cargo
test under env -i LANG=C and the fixture images
(scratch/r445/c3/tests/run.sh, logs beside it): eval_01+02 719 of
720, eval_03+04 586 of 586, the rest of lisp::eval:: 463 of 463, and
alloc, types::symbols, types::obarray, symbol_cells, ownership_tests,
verifier_tests, native_comp, pdumper, nil_and_t, plist and the three
census tests 394 of 394; the same counts under EMAXX_GC_VERIFY=1.  The
one failure, both runs, is eval_02's
byte_compile_file_reports_an_unwritable_target_like_gnu, root only
(the earlier full run's list): as user gate (runuser, a writable copy
of the fixture image, c3/gatefix) it passes plain and under
EMAXX_GC_VERIFY=1.  cli_parity: the round's four, this
continuation's two and the tests named dump, image or pdmp, 15 of 15
plain and 15 of 15 under EMAXX_GC_VERIFY=1.  native_comp_identity 1
of 1.  cargo fmt --check clean; clippy --all-targets --all-features
-D warnings clean.

Census at fc881869: specbind_symbol_record 0 (it is specbind, taking
the word); `name_first_byte' 5 lines: the definition, display.rs's and
faces.rs's `:' tests, and the byte-code VM's two lambda-list walks
(vm.rs:1234 plain_dynamic_bindings, :5137), which are funcall_lambda
for dynamic-binding byte code and keep the shortcut (not this
round's); builtin_boolean 1 (the kept test name).

## Status at hand-back (third continuation)

Done and pushed on wip/r445 (head fc881869): b53d8e46 (Test: the
lambda list), d4ffd875 (funcall_lambda by word, specbind takes the
word), 4abf2e96 (Test: a form's head and setq's variable), 317eb9a3
(eval_sub's call keeps the head's word), fc881869 (Fsetq by word).
bin/r445c, r445d, r445e built at d4ffd875, 317eb9a3, fc881869; at
r445e every probe is at or under r444f2 and startup under it (table
in item 4); string-match is layout (item 3) and at the base's figure
at r445e.

Left:
1. The byte-code VM's dynamic lambda-list walks (vm.rs:1234, :5137)
   read the name's first byte as funcall_interpreted_lambda did; the
   GNU form is the same loop as d4ffd875's (not measured by a probe
   here).
2. eval_sub's lexical lookup of nil and t (item 1's finding): GNU
   answers a lexically bound nil's value; Emaxx's fast path returns
   nil.  A behaviour change of eval, not this round's.
3. The full gate (all library tests, all cli_parity) is the landing
   side's; HANDOVER and the plan's R13 bullets likewise.

## Fourth continuation

Head a29d6399 at the start (fc881869 merged with runtime-performance's
oracle repin, not this round's).  The review (m2/r445-review.md) found
at fc881869: (a) an editor A alive, a loaded editor B made beside it
native-compiles into t's function cell and is dropped, closing its
units; A's (funcall t 2) jumps into the closed code (SIGSEGV);
(b) Interpreter::new() made while a loaded editor A lives resets
lispsym (construct's init_lispsym), so A's t plist goes from
(built-in-class 8) to (symbol 0); (c) setq of a lexically bound nil or
t now answers as GNU (the base signalled setting-constant), untested.
Scratch: scratch/r445/c4.

### 1. Tests (7dde110f, b911cd34)

7dde110f, ownership_tests.rs, each expecting what each editor answers
alone in a process of its own (GNU's answers to the same forms,
c4/own.el, own2.el, tplist.el):
- an_editor_dropped_beside_another_leaves_the_other_s_nil_and_t_as_it_
  left_them: A fills nil's and t's plists and t's function, B made
  beside it fills them with its own, collects (A's are then B's
  saved-contents roots' business) and is dropped; A collects and reads
  its own: (("aa" r445-own) [2.5 "bb"] (lambda (x) (+ x 1)) 2).  On
  a29d6399 A read B's objects, and B's lambda, whose symbols are B's
  obarray's, was invalid-function for A.
- an_editor_never_calls_the_native_code_an_editor_dropped_beside_it_
  put_in_t: the review's sequence; A reads ((void-function t) nil), GNU
  -Q's.  The sequence runs in a child process (this test again with
  EMAXX_TEST_NATIVE_T_BESIDE set, native_comp/runtime.rs's pattern for
  the tests that expect a process to stop), so the crash is the
  child's status: on a29d6399 "the child: ExitStatus(unix_wait_status
  (11)) (signal Some(11))".
- an_editor_made_beside_a_loaded_one_leaves_the_loaded_one_s_t_plist:
  (list (type-of (get t 'cl--class)) (length (symbol-plist t))) in the
  loaded editor before and after Interpreter::new(): GNU -Q
  (built-in-class 8); a29d6399 after: (symbol 0).
Runs on a29d6399 plus the tests (gate build, each alone, c4/a29-*.log):
all three fail as above.

b911cd34, cli_parity setq_of_a_lexically_bound_nil_or_t_sets_its_
binding_as_fsetq_does (c4/lexsetq.el, verbatim in the test): setq of
nil and t bound by a closure (each, both at once, read back through a
closure made after it, set again from inside one), set and let of them
there, and let, let*, setq, set and a lambda's parameter of nil and t
in lexical and dynamic eval.  GNU 30.2 = bin/r445e (a29d6399's code) =
the test's run at a29d6399 (passes); bin/r444f2 differs from GNU in six
lines (every setq of a lexical binding signals setting-constant), so
the test fails on the base (c4/{gnu,head,base}-lexsetq.txt).  Lines a
first draft had that GNU and the head answer apart (eval of a
lexically bound nil or t returns nil in Emaxx, :k in GNU, the
pre-existing eval_sub fast path the third continuation recorded) are
left out: they are not this round's.

### 2. lispsym's contents follow the active editor (8f2ee52f)

The cause of (a) and (b) is one: lispsym's cells are one per process,
as GNU's, but an Emaxx process holds several editors at once (tests,
the image template, embedding: the mirrors plan's T6, the ownership
plan's open question 5), each editor's native code bound to its
NativeSharedState and closed at its drop.  GNU has one editor a
process; its counterpart is thread.c's unbind_for_thread_switch and
rebind_for_thread_switch (called from post_acquire_global_lock when
the thread that takes global_lock is not the current one), which take
the old thread's let-bindings out of the process's symbols and put
the new one's in.  The design is the brief's, built so:

- Owner: `LispSym' is now `{ cells: [SymbolCell; 3], owner:
  Cell<*const ()> }' (alloc/symbols.rs; the cells stay at offsets 0,
  48, 96, the owner after them; c_symbol_p's range is the cells'
  144 bytes).  `owner' is the address of the editor's obarray owner,
  `types::symbols::Symbols' (the Rc SymbolOwner, ACTIVE and
  EditorSymbolScope hold), null for temacs's contents.  No new static:
  a field of lispsym.  Its Sync is the cells' (the holder of the
  runtime alone reads and writes it).
- Saved contents: `alloc::LispsymContents([SymbolCell; 3])', each
  cell's flags, state, payload (value, alias or forward), function and
  plist (copy_lispsym_contents: what init_lispsym and
  install_lispsym_cells write; trapped_write is a state bit); names,
  `interned' and `next' stay the process's in the cells.  Kept in the
  owner's own state, the new field `Symbols::lispsym: RefCell<Option<
  LispsymContents>>'; none while its contents are installed or before
  it was first active.
- Swap: `set_active_keys' (types/symbols.rs), which every store into
  ACTIVE calls (SymbolOwner::select, SymbolOwner::enter,
  EditorSymbolScope's enter and drop), ends with
  `follow_active_editor': `if let Some(symbols) = active &&
  lispsym_owner() != Rc::as_ptr(symbols)' -> the cold
  `switch_lispsym_contents': the holder's contents saved into its
  Symbols (the owner, when non-null, is live: see Drop), then the new
  table's saved contents installed (LispsymContents::install), or
  temacs's (start_lispsym_contents: init_lispsym) when it has none,
  and the owner set.  ACTIVE set to None (a scope's end with no
  caller, release_thread_state) switches nothing: the host table runs
  no editor, and the next editor's selection compares.  The second
  place the active editor changes is a thread retaking the runtime it
  lent with its ACTIVE kept (runtime::release_while's Retake, test
  only), where the borrower's editor may have installed its own:
  `follow_active_editor_after_lending' there, the counterpart of
  post_acquire_global_lock's rebind.  Found when writing it, not by a
  failure: roots.rs's a_collection_views_an_interpreter_waiting_in_
  the_middle_of_its_lisp has the lender collect with its editor after
  the borrower ran its own.
- Death: `Drop for Symbols' resets the cells to temacs's
  (init_lispsym, owner null) when it is their owner, so no reference to
  its objects or its closed native code remains and a dead owner's
  contents are never saved or installed.  init_lispsym takes no hold:
  runtime::let_go counts its last hold out before
  release_thread_state drops ACTIVE's table, which can be the owner
  (the first build called ensure_held there and panicked "the
  runtime's holder asks for the runtime again" in the template test).
- Roots: `mark_names' (types/symbols.rs) marks a table's saved
  contents (LispsymContents::mark: value or alias root, function,
  plist, as mark_lispsym_roots marks the installed ones).  mark_names
  runs for every live editor's table through mark_static_roots_into ->
  globals.mark_symbol_roots (every live state at every collection),
  and for the host table and ACTIVE's through mark_scope_roots.  Not an
  InterpreterState field, so nothing to list in ROOTS_RESET_AFTER_LOAD:
  a table's saved contents are not dumped (the dumping editor is the
  active one, and the image carries the installed cells, CopyFromDump).
- Construction: `Interpreter::construct' no longer calls init_lispsym;
  its `SymbolOwner::fresh().select()' saves the editor active before
  (so (b) cannot happen) and starts the new one's as temacs does; for
  an image the load then installs the image's cells, now as the new
  editor's contents.
- The template's kept_lispsym: kept, not unified.  A clone
  (deep_clone_image) enters its own new owner, so its contents start
  as temacs's, and installs copies of the kept cells as its first
  contents, as a load installs a dump's; the template's own contents
  live in its table like any editor's.  Unifying would have the clone
  copy the template's saved contents instead (no keep_lispsym_cells,
  no field, no reset-list entry), but its test calls
  keep_lispsym_cells, the kept copy is the image's moment (a dump's)
  rather than whatever the template ran after it, and keeping it
  changed one line: keep_lispsym_cells selects its editor first, since
  the cells hold its contents only while it is active.
- GNU's counterpart for the round audit's R4 (new state): the owner
  and the saved contents are thread.c's per-thread state that
  rebind_for_thread_switch installs (struct thread_state's specpdl
  bindings), here per editor.

### 3. Tests at 8f2ee52f

Gate build of 8f2ee52f's tree (c4/tests-fix.bin), run directly under
env -i LANG=C, RUST_MIN_STACK as the cargo config sets it, two test
threads and the fixture images (c4/tests/run.sh, logs and summary.txt
beside it), one process at a time, plain then EMAXX_GC_VERIFY=1:
- G4 (lisp::alloc, types::symbols, types::obarray, symbol_cells,
  ownership_tests, verifier_tests, native_comp, pdumper, nil_and_t,
  plist, the three census tests, anti_cheat): 423 of 423, both modes.
- G1 (eval_01, eval_02): 719 of 720, both modes; the one failure is
  byte_compile_file_reports_an_unwritable_target_like_gnu, root only
  (root writes the 0555 directory): as user gate (runuser, a copy of
  the build's fixture image at scratch/r445/gatefix4, where the image's
  relative native-lisp paths resolve) it passes, plain and under
  EMAXX_GC_VERIFY=1.
- G2 (eval_03, eval_04): 586 of 586, both modes.
- G3 (the rest of lisp::eval::): 463 of 463, both modes.
- The new tests alone: ownership_tests 7 of 7 plain, under
  EMAXX_GC_VERIFY=1 and under EMAXX_IMAGE_TEMPLATE=1.
cli_parity (the round's seven and every test named dump, image or
pdmp): 16 of 16 plain, 16 of 16 under EMAXX_GC_VERIFY=1;
native_comp_identity 1 of 1.  cargo fmt --check clean; clippy
--all-targets --all-features -D warnings clean (dev and gate
profiles).

### 4. Probes (r445f = 8f2ee52f; probes.sh against bin/r444f2)

bin/r445f: relbuild.sh at 8f2ee52f, clean tree.  m2/probes/r445f.txt,
scratch/r445/extra-r445f.txt (runprobes.sh).  r444f2 -> r445e -> r445f,
instructions a unit:
- native-funcall 423.2 422.2 422.2
- native-apply 423.2 422.1 422.2
- native-mapcar 3,223.7 3,207.0 3,207.0
- mapcar-bc 33,691.8 33,590.5 33,602.1
- interp-ignore 3,042.7 3,035.5 3,035.9
- lex-rec 46,435.6 45,982.4 46,007.1
- dyn-rec 29,643.3 29,636.6 29,637.3
- apply-11 1,260.7 1,259.7 1,259.6
- callint 1,139,289.4 1,120,444.7 1,120,344.8
- callint-p 17,182.5 17,123.4 17,123.6
- string-match 2,566.6 2,566.6 2,566.6
- killall 34,064.8 33,821.3 33,821.6
- replace-match 31,677.4 30,959.7 30,959.9
- upcase-unibyte 7,986.4 7,941.2 7,941.9
- startup 120,328,847 119,983,562 119,945,226
Extra (r444f2 -> r445e -> r445f; GNU): getnil 497.7 431.7 431.6
(375.0); plistnil 332.7 299.7 299.7 (336.0); get 210.7 174.6 174.7
(328.0); symname-nil 96.7 96.6 96.7 (177.0); make-symbol 1,194.0
1,189.9 1,190.1 (1,810.9); intern-new 3,778.9 3,729.7 3,728.8
(2,549.9); priv-intern 3,248.3 3,178.7 3,178.8 (2,417.9).
Every probe is at or under r444f2 and startup under it.

Against r445e the two that moved most, by function (fn.py, r445e
against r445f, c4/fn-*.txt):
- lex-rec (+24.7 in probes.sh): PAD min +2.1 a unit, PAD 1000 +3.0;
  mark_names +1.7 in both (695.2 -> 696.9), the collections' test of
  each marked table for saved contents; the rest is the runs' spread
  (mem_find and conservative_values' closure +0.7 and +0.6 at PAD
  1000, nothing at min: the stack scan's words, as round 445's first
  continuation found for lex-rec).  So 1.7 a unit is the mechanism's
  cost in this probe, and the probes.sh figure's other 23 its spread.
- mapcar-bc (+11.6): PAD min +9.8, PAD 1000 +0.3; at min the moves are
  hashbrown's insert +6.3, pdumper_load -3.5, num_bigint's rem +1.6
  and +1.1, the host allocator +1.1 and +0.7, at 1000 pdumper_load
  +3.0 and the rest under 1.  No function of the evaluator rises in
  both environments: layout and the image's tables.
Startup (callgrind of -Q --batch --eval nil, c4/st): two switches,
from EditorSymbolScope::enter and Interpreter::construct, 49
instructions each inclusive (start_lispsym_contents), one reset in the
entry obarray's drop (Rc<Symbols>::drop_slow, 494 inclusive with the
table's own freeing); the startup's -28,673 against r445e by function
is pdumper_load -38,871 (the image differs: its tables are this
build's) and standard_hash_entry +9,634, find_interned_in_buckets
+3,885, nothing of the mechanism.  The measured cost is in
follow_active_editor's doc comment (bfd9e8a6, comment only).

### 5. Status at hand-back (fourth continuation)

Done and pushed on wip/r445 (head bfd9e8a6): 7dde110f (Test: an
editor's nil and t are its own beside another editor), b911cd34
(Test: setq of a lexically bound nil or t sets its binding), 8f2ee52f
(lispsym's contents follow the active editor), bfd9e8a6 (its comment's
measured cost).  The review's (a) and (b) are fixed and tested; (c)
is tested (passes on the head, fails on the base).

Left:
1. The full gate (all library tests, all cli_parity) is the landing
   side's; lisp::primitives::tests were not run here.
2. Carried from the third continuation: the byte-code VM's dynamic
   lambda-list walks (vm.rs:1234, :5137) read the name's first byte;
   eval_sub's fast path returns a lexically bound nil or t unlooked
   (GNU looks it up: (funcall (make-interpreted-closure '(nil) '((list
   nil)) '(t)) :k) is (:k) in GNU, (nil) in Emaxx); not this round's.
3. HANDOVER and the plan's R13 bullets are the landing side's; the
   plan's T6 and the ownership plan's open question 5 can cite
   8f2ee52f's mechanism.
