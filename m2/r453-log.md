# Round 453: the mirrors plan's stage R17a7, the keys filled at first use; records only nil and t (M2, A4.1)

Worktree /home/user/emaxx-r453, branch wip/r453, from 970106c6 (round 452
landed with the CI of round 451).  Plan: docs/plans/mirrors-registries.md
R17 (the census, "The decision (option A, GNU's structure)", R17a7), §4
T1-T3.  GNU: /home/user/emacs (636f166c).  Base release: bin/r452b.
Scratch: scratch/r453/.

## The current lines (970106c6)

- `intern_all_keys': src/lisp/types/symbols.rs 1994, called by
  `Interpreter::construct' (src/lisp/eval.rs 8601) in both kinds of
  process, before the `if !image' part.
- The builtin mark: eval.rs 8602-8604 (every symbol of the obarray at
  that point, `mark_builtin'), alloc/symbols.rs 96 (the BUILTIN bit),
  910 (`mark_builtin'), 914 (`is_builtin'), 927-930 (`image_state'
  refuses a BUILTIN symbol); the test copier copies the bit (eval.rs
  4905).
- `symbol_of_record': pdumper/load.rs 2498 (its intern: 2507,
  `SymbolName::intern_name'), called for every DumpType::Symbol record
  (load.rs 1004).
- `install_symbol': eval/image_install.rs 334, called by
  `install_image' (98-130) for each record.
- The loader's refile of a builtin symbol the process made before the
  load: load.rs 2146-2152 (`unintern_standard_symbol' of the existing
  one when it is builtin).
- nil's and t's copied cells: context.rs 1121-1148
  (`dump_builtin_symbol_cells', DumpType::BuiltinSymbolCells), load.rs
  2840 (`load_builtin_cells', EmacsRelocKind::CopyFromDump), installed
  by `install_lispsym_cells' (image_install.rs 120-127).

## GNU (current lines)

- lisp.h's builtin_lisp_symbol: a DEFSYM's Qfoo is lispsym's entry,
  an address the executable knows; the symbol's word is its offset.
- pdumper.c 726 dump_builtin_symbol_p (c_symbol_p), 738: a builtin
  symbol is self-representing in the dump; 1700-1712
  dump_root_visitor: every lispsym entry (GC_ROOT_C_SYMBOL) is
  enqueued, dumped or not reachable; 1510 dump_emacs_reloc_copy_from_dump
  and 5544 RELOC_EMACS_COPY_FROM_DUMP: lispsym's contents are copied in
  at the load, so Qfoo after a load is the dumped cell, `interned'
  included (an uninterned Qfoo stays uninterned).
- lread.c Funintern: unlinks the symbol, whatever it is; Qfoo still
  names the cell.

## The tests (dd880fa9, before any change)

- cli_parity `a_key_s_symbol_after_a_load_is_the_dumped_one' (a guard):
  a session holds `car', `lambda', `:test' and `integer' in a list and
  puts a property on `lambda'; after its dump and load by each binary,
  and in the -Q image, C's uses of the keys (funcall of the list's
  `car', funcall and functionp of a list whose car is the dumped
  `lambda', make-hash-table with the dumped `:test', `type-of' of 1
  eq with the dumped `integer') and the reader's symbols.  GNU's
  answer after the dump: (t t t t t t 7 42 t equal t t t 1 dumped);
  in the -Q image (... nil image).  The base the same (passes, plain
  and under EMAXX_GC_VERIFY=1).
- cli_parity `a_key_the_dump_uninterned_is_the_dumped_cell_after_the_load'
  (shows a fault): a session uninterns `window-configuration' and
  `overlay', interns `overlay' again and holds the three symbols;
  after its dump and load `type-of' of a window configuration and of
  an overlay.  GNU: (t nil "window-configuration" t nil t nil nil);
  the base: (nil window-configuration "window-configuration" nil nil t
  nil nil): its keys are the symbols for_image interned before the
  load (the dumped key a record made anew by make_symbol, the name
  still interned, the overlay key uninterned by the loader's refile).
- Library `the_obarray_of_a_process_made_for_an_image_holds_only_nil_and_t_at_the_load'
  (the plan's criterion; fails on the base, which holds nil, t, the
  cached keys and `obarray'); after a whole image's load the keys
  `lambda', `:test', `integer', `obarray' are the dumped list's
  symbols and mapped cells.
- Library `a_key_the_dump_uninterned_stays_uninterned_after_the_load'
  (shows a fault, the same as the cli_parity one at the slot): the
  slots of `window-configuration' and `overlay' name the dumped
  cells, uninterned and mapped; the name `overlay' is the image's other
  symbol.
- Library `two_editors_in_one_process_keep_their_own_keys' (a guard,
  passes on the base plain and under EMAXX_GC_VERIFY=1): a process
  made by `new' and one that loaded its image, each key the selected
  editor's symbol of the name, apart, whichever is selected.

## Part A: construct for an image uses no key

With intern_all_keys and the builtin mark moved into `new''s part
(`if !image', first, where init_obarray_once's define_symbol loop of
lispsym runs in temacs: emacs.c 1971), the library criterion test
showed what construct's common part still interned in image mode:
`eq' and `syntax-table' (and, without TZ, `wall'; `obarray' by its
binding).  Each use, and the GNU step it follows now:

- `obarray''s binding (SymbolCells::from_bindings in the state):
  lread.c's DEFVAR_LISP ("obarray", Vobarray) and init_obarray_once
  (emacs.c 1971, 2313, temacs's).  Made in `new' alone; a loading
  process takes the symbol and its value from the image (the dumped
  obarray resolves to the process's initial one).
- `wall' (local_time_zone_rule without TZ): timefns.c's init_timefns,
  emacs.c 2537, every process, after the load; init_after_pdump_load
  already set it after the load.  Construct for an image leaves the
  field nil.
- `syntax-table' (the standard syntax table's purpose,
  bootstrap.rs initial_syntax_table): syntax.c's init_syntax_once,
  emacs.c 1975 (temacs's).  Made in `new' alone; the field
  (Vstandard_syntax_table, staticpro'd) is an Option, None (GNU's nil)
  until init_syntax_once or the load's root group; its readers take it
  through `standard_syntax_table_id ()', which panics before either,
  as GNU would read nil.  (Round 452 kept the table "until the buffers
  plan"; the stage's rule, no key before the load, moves it now; the
  syntax code objects, which name no symbol, stay.)
- `eq' (the standard eq descriptor's name, hash_tables.rs
  standard_descriptor, for Vcharset_hash_table and
  Vcoding_system_hash_table): syms_of_charset and syms_of_coding
  (emacs.c 2313's block, temacs's).  Made in `new' alone; both fields
  Options, None until syms_of_* or the load's root groups, read
  through accessors.  A descriptor made before the load would also
  keep the pre-load `eq' as its name after it.

T1: five library tests that start a process loaded from an image of
explicit roots (symbol_constant_state..., standard_unintern_images...,
image_round_trips_buffers..., image_nilled_frames_preserve...,
the_initial_obarray_is_the_image_s_obarray_root) relied on construct's
standard syntax table (make_initial_frame's minibuffer buffer takes
it); their images now carry it as a whole image does (`dump_starting':
the roots and RootSlot::StandardSyntaxTable), each assertion kept.

A fault the change exposed (keys made at the load are no longer
BUILTIN in a loading process, so a second dump maps them): a mapped
symbol that forwards to a kboard variable (input-decode-map,
local-function-key-map) had its value written by dump_field_lv and its
forward over the same word, two relocations of one word ("relocation
table entry ... out of order" at the load).  dump_fwd_kboard_obj
writes the offset alone, the kboard not being dumped: the value word
of a forwarded mapped symbol is the forward's alone now.

Part A is 64f907bd.  Library filters pdumper, anti_cheat, image, dump,
census, syntax, coding, charset (LANG=C): 412 passed, 3 failed: the
round's two fault and criterion tests (the keys are still records
made at the load), and primitives' dump_emacs_portable_restores_context
(the CodingSystemHashTable group printed with iso-2022-7bit's charset
ids 40 41 52 53 in another place), which fails the same on the base
(dd880fa9's tree, run alone with LANG=C in this session): not this
round's.

## Part B: records only nil and t; keys filled at first use

GNU: a DEFSYM's Qfoo is lispsym's entry, an address the executable
knows (lisp.h builtin_lisp_symbol); the dump treats it as
self-representing (pdumper.c 726, 738), enqueues every entry
(dump_root_visitor, GC_ROOT_C_SYMBOL, 1700-1712) and the load copies
each dumped cell into its entry (RELOC_EMACS_COPY_FROM_DUMP, 1510,
5544).  Emaxx keeps nil and t as lispsym's cells (copied, as now) and
the other keys as per-editor slots (the plan's decision), so:

- The BUILTIN bit is deleted (alloc/symbols.rs: the bit,
  `mark_builtin', `is_builtin'); `image_state' maps every symbol; the
  dumper's record path of dump_symbol is deleted (every symbol but nil
  and t, which are self-representing words, is a cell of the symbol
  blocks); the loader's DumpType::Symbol record is refused, and
  `symbol_of_record' (its intern), Phase 5 (the records' fields) and
  `install_symbol' with the install loops of `install_image' are
  deleted, with what only they used (`forward_at', `field_array',
  `read_fields', SYMBOL_NEXT, RECORD_HEADER_SHIFT,
  `c_variable_header', `install_c_variable_header',
  `header_kboard_offset', C_VARIABLE_STATE, SYMBOL_REDIRECT_MASK and
  SYMBOL_INTERNED_SHIFT, the last two with their pre-existing
  cfg_attr allows); `install_cell' and `clear_alias' are test-only now
  (#[cfg(test)]).  The loader's refile of a builtin symbol the process
  made before the load is deleted: a name already filed is an image
  this executable did not write.  `LoadedSymbol' is nil's or t's copied
  cells alone.
- A key fills at its first use from the loaded obarray, as it did
  (`SymbolKey::with''s cold `intern'); no slot is touched by the load
  unless the image names it.  The steady state of a key read is the
  same as the base's (a filled slot), so no test or branch is added to
  the evaluator's hot paths: a key read is the slot's load and its
  None test, which the base had (its slots were filled at construct).
- A key the slot of which names a symbol the initial obarray does not
  hold under the key's name (Funintern left it so) is written by the
  dumper as an emacs relocation of its slot (`dump_key_slots':
  dump_root_visitor's enqueue of the entry and its copy at the load,
  in Emaxx's form for a per-editor word, dump_emacs_reloc_to_lv), the
  slot's word an offset in the editor's symbol table (the Symbols
  basis, now real offsets: symbols_with_pos_enabled's and each key
  slot's from the table), which the load stores at once in Phase 6
  (CPlace::Key), before anything the load runs can fill it.
- Funintern of a key's name whose slot is still empty fills the slot
  with the symbol it unlinks first (lread.c Funintern leaves Qfoo
  naming the cell): with a slot filled at first use, the key's symbol
  is the obarray's symbol of its name until a use or an unintern fixes
  it, which is GNU's Qfoo in every case (`SymbolKey::of_name', a
  compile-time table of the names, the key table's existing check
  made the table).
- core.rs's `subr_name' (a non-GNU fallback of an autoload that finds
  no file, which the BUILTIN test confined to the keys and `obarray'):
  now `SymbolKey::is_key_symbol', the same set less `obarray'.
- numeric_time.rs's func-arity shortcut (a special form by name, for
  a BUILTIN symbol) is deleted: GNU's Ffunc_arity reads the symbol's
  function, whose subr says (N . unevalled).
- The dumper writes a symbol's `interned' as the dumping editor's
  obarrays hold it: a symbol of another editor's initial obarray
  (tests only) is uninterned in the image, where the record made it
  the loading obarray's symbol of the name before.
  `standard_obarray_contains_object' asks the editor's own obarray,
  not the one selected (the same in a process of one editor).
- A symbol whose name is the singleton empty string is mapped too: the
  loader takes its name, an object start of an EmptyString, as the
  process's own (`load_empty_string').
- A load that fails after filing the image's symbols takes them out
  of the obarray again (`unfile_symbols'): the process made for the
  image is dropped (GNU's failed pdumper_load ends the process), and
  its drop read the forwards of the image's kboard variables, whose
  words the load had not relocated (a crash of
  an_image_naming_a_frozen_hash_table_record_is_refused).

T1, tests converted (each assertion kept, still able to fail):
- pdumper's image_round_trips_* "no record of the gensym / of `car'":
  the image's only records are nil's and t's copied cells; `car' is
  the loading obarray's mapped cell.  The C-variable symbols test's
  "mapped, not a record": the loaded symbol is a mapped cell.
- primitives' dump_emacs_portable test: each symbol of the obarray is
  lispsym's copied cells or a cell of the symbol blocks.
- a_rebuilt_symbol_s_block_is_swept_at_every_collection: no symbol is
  rebuilt by a load now; its helper makes the uninterned symbol while
  the image region is open (as the string test does), every assertion
  kept, and asserts the image's own empty-named uninterned symbol is
  mapped.

Part B is 4c138ebc.  Checks on it: pdumper's library tests 76 passed
(the round's three library tests among them; the uninterned-key and
criterion tests pass now), plain and the round's four under
EMAXX_GC_VERIFY=1; cli_parity filters `after_unintern',
`after_a_dump_and_a_load', `after_a_load' and the round's two: 23
passed (the fault test passes now; the round's two also under
EMAXX_GC_VERIFY=1); clippy `--all-targets --all-features -D warnings'
clean; rustfmt clean.

## Status (written at 4c138ebc, before the measurements)

Done: R17a7's code as the plan states it (Part A 64f907bd, Part B
4c138ebc).  Left, in order: the whole library's result (running:
scratch/r453/lib-a.txt, lib-b.txt); the release build r453 and the
probes against bin/r452b at paths of one length; startup and
construct by function; the census tally on a scratch build of the head.

## The criterion (scratch tally on 4c138ebc, /home/user/r453-census, not committed)

A copy of 4c138ebc (git archive) with three scratch hunks: CENSUS M in
dump_symbol (every symbol the dumper writes), CENSUS K in
dump_key_slots (key slots written), the loader's object kinds with
the symbol blocks' count, and the obarray, frames, terminals and
kboard at pdumper_load's entry (round 452's hunks re-placed by hand;
the record hunks have no place left: there is no record path).  Its
release build (the worktree's release target copied in) and image
(tools/build-image.sh).

- The dumper maps **18,001 symbols** (round 452: 16,871 mapped and
  1,130 records) and writes **no key slot** (CENSUS K 0: no key of the
  -Q session is apart from the obarray).
- At the load (EMAXX_CENSUS=1 `-Q --batch --eval nil', env -i): object
  starts BuiltinSymbolCells 2 and **no Symbol**, Obarray 1, Buffer 4,
  Marker 12, Overlay 4, TextProperties 19, Frame 1, EmptyString 1,
  ZeroVector 1; symbol blocks 18,001.  The image's symbol records are
  nil's and t's two copied cells and nothing else.
- At pdumper_load's entry the obarray of the process made for the
  image holds **2 symbols, nil and t**; no frame, terminal or kboard.
- `git grep -n mark_builtin src' finds nothing (exit 1), nor `BUILTIN'
  or `is_builtin()'.

**The criterion holds.**

## Measurements (bin/r453 = 4c138ebc, relbuild.sh; base bin/r452b copied to bin/b453, one name length; labels b453 and h453)

Startup, callgrind `-Q --batch --eval nil', env -i (scratch/r453/cg):

| function | b453 (r452b) | h453 (r453) |
|---|---|---|
| startup (program total) | 112,129,321 | 109,713,628 (-2,415,693) |
| Interpreter::construct (for_image) | 1,816,949 | 395,885 (-1,421,064) |
| pdumper_load | 83,113,931 | 82,046,683 (-1,067,248) |
| SymbolName::file_image | 2,825,718 | below the threshold (inlined) |
| load_dumped_code | 20,716,681 | 20,921,671 |
| probes.sh's startup | 112,100,774 | 109,730,743 (-2,370,031) |

The plan's saving was about 2.45M (the keys' interning 0.58M, the
records' lookups and installs about 1M, the builtin mark's walk
0.87M); measured 2.42M.

Probes (m2/probes/b453.txt, h453.txt), instructions a unit:

| probe | b453 | h453 | diff |
|---|---|---|---|
| native-funcall | 422.2 | 422.2 | 0.0 |
| native-apply | 422.1 | 422.1 | 0.0 |
| native-mapcar | 3,300.0 | 3,319.8 | +19.8 |
| mapcar-bc | 33,607.5 | 108,662.3 | +75,054.8 |
| interp-ignore | 2,961.0 | 2,973.8 | +12.8 |
| lex-rec | 44,583.6 | 52,209.3 | +7,625.7 |
| dyn-rec | 29,637.8 | 29,637.6 | -0.2 |
| apply-11 | 1,259.6 | 1,259.7 | +0.1 |
| callint | 1,176,358.1 | 1,108,910.6 | -67,447.5 |
| callint-p | 16,354.7 | 16,499.3 | +144.6 |
| string-match | 2,566.7 | 2,564.7 | -2.0 |
| killall | 33,819.5 | 33,823.4 | +3.9 |
| replace-match | 30,263.2 | 38,098.0 | +7,834.8 |
| upcase-unibyte | 6,832.2 | 7,592.5 | +760.3 |

Extras (runprobes, b453 / h453): getnil 431.7 / 431.7, plistnil 299.7
/ 299.7, get 174.6 / 174.7, symname-nil 96.7 / 96.7, make-symbol
1,892.0 / 1,144.8, intern-new 4,429.4 / 3,795.6, priv-intern 3,880.7 /
3,136.0.

The large moves are collections.  Each window's difference times its
units is about 30M, one collection (mapcar-bc 400 units, lex-rec,
replace-match 4,000, upcase-unibyte 40,000; callint -27M, one fewer).
gcs-done after each probe (not under valgrind, env -i, one work
directory for both; tools/gcs.sh): lex-rec at 2000/6000/10000 base
1/3/5, head 1/4/6; replace-match base 2/3/5, head 2/4/5;
upcase-unibyte at 20000/60000/100000 base 3/6/9, head 3/7/11; callint
at 200/600/1000 base 1/4/6, head 1/4/7; mapcar-bc, native-mapcar,
interp-ignore, callint-p the same counts (mapcar-bc collects once more
in the head's 600 run under valgrind only, its window's +30M).  The
head collects more often: its live heap is smaller by what the base
made before the load and at it (the keys, the records, the tables),
which the image now holds mapped, so gc-cons-percentage's threshold is
lower (GNU's dumped and lispsym symbols are in no heap total either).

callint-p (one collection in both windows), fn.py 2000/6000 PAD min:
+135.0, all in the collection: LispReachability::trace_pending +145.5,
mem_find +11.6, the conservative scan's closure +10.8,
collect_below_stack_top -21.8.  One collection measured alone
(scratch/r453/gcp/gc.el, a unit a `garbage-collect', fn.py 10/30 PAD
min): 27,788,139 against 28,427,865 a collection (+639,725, +2.3%):
trace_pending +581,717, mem_find +44,268, the scan's closure +41,997,
LispReachability::mark +17,180, DumpPrivate::marked_last +14,473,
collect_below_stack_top -52,753.  So a collection's mark costs about
0.58M more in the head, in the trace of the objects, not established
further (the same symbols are traced, 18,001; the 1,130 keys are now
mapped cells, marked through the dump's bitset, where the base's were
heap cells of the load's blocks); with the extra collections it moves
every probe that collects in its window.

**The common condition does not hold**: callint-p +144.6 (a
collection's mark), and the probes whose windows hold one more
collection (mapcar-bc, lex-rec, replace-match, upcase-unibyte) or the
mark's extra cost (native-mapcar +19.8, interp-ignore +12.8, killall
+3.9, not yet taken apart by function).  Startup is below the base.

## Checks (gate profile, as root in this session)

- Library: pdumper's tests 76 passed on 4c138ebc; Part A's filters
  above.  The whole library in two processes was started on
  4c138ebc and stopped by me after the first (all but
  lisp::primitives::tests) had run 1,131 tests: 1,130 passed and
  byte_compile_file_reports_an_unwritable_target_like_gnu failed (root:
  the directory is writable, as round 452 saw); the rest, and
  lisp::primitives::tests, not run (the full gate is the landing
  side's).
- cli_parity: the round's two tests and the filters `after_unintern',
  `after_a_dump_and_a_load', `after_a_load': 23 passed; the round's two
  under EMAXX_GC_VERIFY=1 too.
- clippy `--all-targets --all-features -D warnings' clean on 4c138ebc;
  rustfmt clean on every commit.
- tools/round_audit.py --base 970106c6: no hard finding; 1,315
  changed lines; tests +5/-0; assertions +24/-2 (the two record
  assertions of image_round_trips_*, converted: the image's records are
  nil's and t's cells, `car' the obarray's mapped cell).

## Found, not this round's

- primitives' dump_emacs_portable_restores_context fails on the base
  too, run alone with LANG=C (the CodingSystemHashTable group: the
  iso-2022-7bit charset ids 40 41 52 53 printed in another place after
  the load).
- A collection costs 0.58M more in the head's trace (above); not
  explained.

## Status at hand-back

Commits: dd880fa9 (Test: the round's five tests), 64f907bd (construct
for an image interns nothing before the load), 4c138ebc (records only
nil's and t's cells; keys filled at first use).

Done: R17a7's scope as the plan states it; its criterion holds (no
symbol record but nil's and t's copied cells, 18,001 mapped; for_image's
obarray nil and t at the load; `git grep -n mark_builtin src' empty).
Startup 2,415,693 instructions below the base, construct for an image
395,885 (1,816,949), pdumper_load 82.05M (83.11M).

Not done: **the common condition**.  A collection's trace costs about
0.58M more (+2.3% a collection) and the head collects more often (its
live heap smaller by what the image now holds mapped), so callint-p
+144.6 (same collections in its window), mapcar-bc, lex-rec,
replace-match and upcase-unibyte by whole collections, native-mapcar
+19.8, interp-ignore +12.8, killall +3.9; callint -67,447 (one fewer
collection).  Left, in order: find what the trace does more (count the
objects traced by kind in a scratch build of base and head; suspect the
1,130 keys now mapped cells), fix it or show it GNU's; the
collection-frequency change against GNU's threshold (gc-cons-percentage
of a heap without the image's objects); fn.py of native-mapcar,
interp-ignore and killall in PAD min and 1000; the rest of the library
and the full gate (the landing side's).

## Part 2

The cost of a collection, counted.  Scratch (not committed):
scratch/r453/p2/base (git archive of 970106c6) and p2/head (of
4c138ebc), each with counters (p2/gccount.rs, p2/apply_count.py: every
mark_object call by kind and place, the calls that find the object
marked, pushes, traces, symbols split by key, i.e. the initial
obarray's symbol of a KEY_NAMES name, the root phases, the dump
mark's path) and threshold prints, release builds with their own
images.  One `(garbage-collect)' after `-Q --batch' (env -i):
p2/base-count.txt, p2/head-count.txt.  Per-instruction profiles of
bin/b453 and bin/r453 (callgrind --dump-instr=yes, gc.el 10/30;
p2/insdiff.py).

### 1. What the head's collection does more

The same work: mark_object calls 924,972 (base) and 924,958 (head),
already marked 666,699 in both; pushes and traces equal kind by kind
(symbols traced 18,003, conses 164,616, vectors 8,693, ...).  What
moved is the place of 50,607 marks: heap 54,800 -> 4,193, mapped
518,863 -> 569,456 (static 2,976 and immediates 348,333 in both):

- the 1,130 keys: 49,479 mark calls (48,349 find the key marked),
  heap cells' gcmarkbit in the base, the dump's mark bitset in the
  head (the other 16,871 symbols: 135,621 calls, mapped in both);
- the keys' names: 1,128 calls, heap strings in the base (the
  records' names made at the load), mapped in the head.

trace_pending's code is the same instruction for instruction in both
binaries (objdump, addresses normalized); per instruction (a
collection, gc.el 10/30): a symbol mark tests DUMPED_CELL (movzbl,
test, js) and then either the gcmarkbit (test $1, jne: 2
instructions, 2 more to set it) or DUMP.mark inlined (14:
only_start's load, sub, only_len's load, cmp, jae, mov, shr, the
bitset's load, shr, the word's load, bts, store, jb, jmp).  The keys'
marks took the second path at ten sites: 29,079 + 14,753 + 2,737 +
1,130 + 650 + 390 + 198 + 140 + 89 + 6 a collection, each 14
instructions against 2: trace_pending +581,717 exactly (listed sum
+581,740).  The rest of +639,361 a collection:
LispReachability::mark +17,180 (the root marks of keys, the same
path), the conservative stack scan +37.5K net (mem_find +44,244, its
closure +41,976, DumpPrivate::marked_last +14,391,
collect_below_stack_top -52,753, live_small_vector_holding -7,848,
live_symbol_holding -2,530: the stack's words meet mapped cells where
the base's met heap ones), mark_names -1,916 (fewer filled slots).

### 2. Against GNU (alloc.c 4260-4349, pdumper.h 162, pdumper.c 5262-5284)

symbol_marked_p / set_symbol_marked: pdumper_object_p (an inline
range test against dump_public) then pdumper_marked_p_impl and
pdumper_set_marked_impl (out-of-line calls into pdumper.c, a bitset)
for a dumped symbol, else the cell's gcmarkbit.  A DEFSYM's Qfoo is
lispsym's entry (lisp.h builtin_lisp_symbol), in the binary, not in
the dump (pdumper.c 726/738 self-representing; 1510/5544 the copy in
at the load), so GNU marks it by gcmarkbit after the range test, and
visit_static_gc_roots (6372) marks every lispsym entry and
sweep_symbols (7767-7772) clears their bits.  For the 16,871 other
symbols, GNU's form is the bitset (two calls), and Emaxx's inline
14-instruction path is not dearer.  For the 1,130 keys, which are
GNU's DEFSYM symbols, GNU's form is the range test and the gcmarkbit
(about the base's 2 to 4 after the tag test); the head's is the
dump's bitset, 12 instructions more a mark, 49,479 marks a collection
in -Q: +0.60M a collection (+2.2%).  The head's form is dearer than
GNU's for the same objects, a fault of the stage as the plan states
it: the decision keeps the keys as per-editor slots naming obarray
symbols ("making them lispsym cells (§2.2's "can") is not done") and
R17a7 makes every symbol but nil and t mapped.  **Stopped here; nothing
landed for it.**  The options:

- A. Keep R17a7 as landed and record the deviation: 0 lines; startup
  -2.42M kept; each collection +0.60M (+2.2%, the keys' 49,479 marks
  in -Q, more where more of the keys' references are live), and
  step 3's threshold.  Reverses nothing.
- B. §2.2's "can": each key a LISPSYM entry, the image naming it by
  index (self-representing, no relocation), RELOC_EMACS_COPY_FROM_DUMP
  of its cell at the load, marked by gcmarkbit and counted by
  sweep_symbols as ARRAYELTS (lispsym): a collection back to the
  base's cost (-0.60M) plus GNU's lispsym root marks and bit clears
  (about 1,130 of each, a few tens of thousands of instructions);
  startup about the copy of 1,130 cells (no lookup; the round's
  savings kept).  Needs §2.2's symbol words (an offset from LISPSYM,
  d14 S7's 48-byte cell) and per-editor keys as a swapped LISPSYM
  (follow_active_editor's swap of nil's and t's contents, for 1,130
  cells at each switch): reverses the decision's "not done", much
  larger than a stage (more than a thousand lines, not estimated
  further), R17's later work rather than R17a8's.
- C. The keys' cells copied at the load into heap symbol cells of the
  loading editor (the base's records, made by copy, without
  symbol_of_record's name lookup), the image's references to a key
  relocated to its copy and the slot set by the load: a collection
  back to the base's (-0.60M), the 54,240 bytes counted (step 3);
  startup gains back part of the records' cost (the base's lookups
  and installs were about 1M; a copy is cheaper, not measured).
  Reverses the stage's criterion (records only nil and t) and Part
  B's deletions, about 250-300 lines; R17a8's mapped buckets would
  then relocate the keys' chain words to heap copies.  Not GNU's
  place either (GNU copies into the binary's lispsym, never swept).

A mark of mapped keys by their cells' own bit would write into the
image's pages, which GNU never does (pdumper keeps its marks in
mark_bits): invented, not offered.

### 3. The collection frequency

GNU (alloc.c 6149-6160, 6438-6477, 6680; emacs.c 2039) and Emaxx
(runtime.rs consing_threshold 6960, bump_consing_until_gc 6979,
collection_finished 6999; eval.rs total_bytes_of_live_objects 6142;
alloc/symbols.rs sweep_symbols 1464) agree line by line, base and
head (none of it changed in the round): threshold = max
(gc-cons-threshold, GC_DEFAULT_THRESHOLD/10), raised to
percentage x (live + since_gc) when larger; since_gc half the bytes
consed since the last collection; after a collection the threshold
with since_gc 0.  The sweep counts lispsym as used (GNU: num_used =
ARRAYELTS (lispsym), 1,735; Emaxx LISPSYM_SIZE, 3) and heap cells;
dumped objects are in no total in either (Emaxx: image blocks left
out, `num_used += !image_block').  In batch gc-cons-percentage is
1.0 (emacs.c 2039, noninteractive && initialized; 1.0 in all three
binaries).

The heap total at the first collection after `-Q --batch' (the
explicit one; gcs-done 0 before it in both): base 490,770, head
383,131 (conses 1,725, symbols 1,135 / 5, string bytes 24,362 /
7,123, strings 1,342 / 212, vector slots 6,073, hash-table bytes
292,592 in both).  The difference, 107,639, is the 1,130 keys
(54,240 bytes) and their names (1,130 x 32 + 17,239 = 53,399), all
mapped in the head.  The threshold each derives after it: 800,000 in
both (live < 800,000); at maybe_gc, live + since_gc (since_gc >=
400,000) passes 800,000 in the base and not in the head, so the
base's settles at about twice the live total (981,540) and the
head's stays 800,000: 23% more consing between collections in the
base, which is the extra collections of part 1 (upcase-unibyte 9 /
11, lex-rec 5 / 6).

GNU's form for the same objects: the names are dumped strings, in no
total (the head's is GNU's form, the base's was not); the keys are
lispsym's, counted by sweep_symbols (GNU 1,737 symbols live in -Q:
1,735 lispsym and 2 heap).  So the head's accounting is GNU's rule on
Emaxx's structure, and its figure is below GNU's form by the keys'
54,240 bytes, the same constraint as step 2 (with B or C counted: a
total of 437,371, a threshold of about 874,742).  No accounting
change is GNU's form short of the keys' place: nothing landed.

### 4. fn.py, bin/b453 against bin/r453 (both windows collect the same)

Collections at the windows' ends (gcs-done, env -i): native-mapcar
100000/300000 5/11 in both; interp-ignore 20000/60000 1/2 in both;
killall 2000/6000 1/1 in both (gcs.sh's sed replaced one @N@ of the
probe's two; counted with all replaced).  p2/fn/*.txt:

| probe | PAD min | PAD 1000 | by function |
|---|---|---|---|
| native-mapcar | +20.2 | +19.9 | trace_pending +21.9/+22.0, collect_below_stack_top -5.5, scan +1.5, mark +0.4; invoke_native_mapcar +1.2/+1.1 |
| interp-ignore | +12.6 | +12.7 | trace_pending +14.5, collect_below_stack_top -4.3, scan +2.7, mark +0.4 |
| killall | +3.0 | +2.1 | misc_keymaps' lifted primitive +2.0 in both |

- native-mapcar: the mark's cost (6 collections in the window, the
  keys' marks, step 2); invoke_native_mapcar +1.2 is other: its code
  differs from the base's only in InterpreterState field offsets (the
  same instructions), so a data path (the allocator's state after
  the collections), not established further.
- interp-ignore: the mark's cost alone (one collection in the
  window: 581,717 / 40,000 = 14.5).
- killall: not the mark (no collection in its window) and not
  layout (the same function rises in both environments): other, a code
  path the round changed.  The primitive at 0x8691e0 in bin/r453
  (one of misc_keymaps' `lifted', calling buffer_alist_value and
  set_buffer_local_value_symbol) differs in code from the base's at
  0x867820; the round's change on that path is
  reset_buffer_syntax_table's read of Vstandard_syntax_table through
  `standard_syntax_table_id ()', now an Option with `expect' (Part
  A): a None test GNU does not make (buffer.c
  reset_buffer_local_variables copies the default slot, a Lisp_Object
  read without a test).  Likely +2 a unit; not fixed (context), the
  fix in GNU's form would hold Vstandard_syntax_table as a Lisp word
  (nil until init_syntax_once or the load) and store it untested.

### Status at hand-back (part 2)

No commit in part 2; wip/r453 is still 4c138ebc (clean, pushed).
Stopped at step 2: the head's mark of the keys is dearer than GNU's
form for the same objects (the plan's decision to keep keys out of
lispsym, with R17a7's mapping), options A-C above, for the owner.
Steps 3 and 4 answered.  Left: the owner's choice among A-C (R17a7
cannot land as the plan states it without accepting A as a recorded
deviation); killall's +2 (the Option test on
reset_buffer_local_variables' path), to fix in GNU's form with a
test first; the library's remainder and the full gate (landing
side's).  The scratch trees p2/base and p2/head were removed (their
counts, profiles and scripts kept under scratch/r453/p2/).
