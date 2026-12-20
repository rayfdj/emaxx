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
