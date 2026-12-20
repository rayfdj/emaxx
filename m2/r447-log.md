# Round 447: the mirrors plan's stage R17a1, one kind of loading process (M2, A4.1)

Worktree /home/user/emaxx-r447, branch wip/r447, from 692ce0b9 (round 446
landed).  Plan: docs/plans/mirrors-registries.md R17 (the census, "The
decision (option A, GNU's structure)", R17a1), §4 T1-T3.  GNU:
/home/user/emacs (636f166c).  Base release: bin/r446d.

**Outcome: the stage cannot hold as the plan states it; stopped at the
mechanical commit, as the brief says.**  One guard test is committed
(b6ab55b7).  The construct part of the stage was built and checked in
scratch only (criterion met there, figures below); nothing of it is
committed.  The obstacle: 24 library tests load an image of explicit
roots (a graph) and then evaluate Lisp, which needs a process made by
`new'.

## GNU

- emacs.c:1967 and 2313 (`if (!initialized)'): init_*_once and every
  syms_of_* run in temacs alone; a dumped Emacs takes their symbols from
  the dump.  pdumper.c:5650 `eassert (!initialized)': a dump loads only
  into a fresh process.
- A DEFSUBR's or a non-lispsym DEFSYM's name (intern_c_string) is a heap
  symbol and mapped (dump_symbol); so is a name a C variable's value
  interns, e.g. font.c:5946 `Vfont_slant_table = BUILD_STYLE_TABLE
  (slant_table)' (`reverse-oblique').  process.c:8813 `DEFSYM (Qcomm,
  "comm")'.
- Fdump_emacs_portable dumps every static root and the obarray: GNU has
  no image of a part of a process.

## The test (b6ab55b7, before any change)

the_dumping_process_s_subrs_defsyms_and_c_values_come_from_its_image
(pdumper/tests.rs, with a helper load_whole_image): a whole image
(RootSource::Interpreter) of `Interpreter::new' after `(put 'car 'zz-p
'zz-v)' and `(setq zz-names (list 'car 'comm 'reverse-oblique
(symbol-function 'car)))', loaded into `for_image', installed and
initialized; the probe: car's function a subr and eq the list's, car's
plist, car, `comm' and `reverse-oblique' eq the list's (the last also eq
font-slant-table's), the list's subr called, comm's plist, comm's name.
GNU (batch session dumped and loaded, scratch/r447/gnu): (t t zz-v t t t
t 1 nil "comm"); r446d the same.  A guard: the base makes car, comm and
reverse-oblique at the load from their records (round 446's census:
existing=false for each) and passes, plain and under EMAXX_GC_VERIFY=1.

The plan's other test, "the image maps `car'" (DUMP.contains of car's,
comm's and reverse-oblique's cells after the same load), fails on the
base (they are records) and passes with the construct change: it is a
fault-showing test for the fix, kept in scratch/r447/maps_test.rs and
not committed, since the fix does not land this round.

## The load sites

72 calls of load_image, pdumper_load and load_pdump_at_startup: 60 in
pdumper/tests.rs (one load_pdump_at_startup), 7 in primitives/tests.rs,
1 in native_comp/runtime.rs, 4 in batch.rs.  Targets made by
`Interpreter::new()': 64 (56, 5, 1, and batch.rs's startup_image_loads
(`--fingerprint') and version_banner (`--version')), plus the `new'
branch of the two `image_process' loops (pdumper/tests.rs 3224, 3417);
batch.rs's startup and fixture loads already target `for_image'.  The
conversion: scratch/r447/convert.py (conversion.patch against
692ce0b9).  batch.rs's two must convert with the construct change:
build-image.sh asks `--fingerprint' whether the image loads, and an
image of `new' no longer loads into `new'.

## Where the stage does not hold

The 64 targets converted, on the base construct and then with the
construct change (scratch builds, gate profile; each failure run alone,
since two `Lisp runtime panicked while active' were a previous test's
runtime poisoned: the_unused_cells_* pass alone):

- **24 tests need a process made by `new'**: they dump explicit roots
  (`dump', RootSource::Explicit, cfg(test): a graph, not the process)
  and then evaluate Lisp in the loading process, or read a builtin
  there; the definitions are `new''s own (define_static_symbols), absent
  from a process made for an image, and a graph image does not carry
  them: void-function `let' (7), `progn' (7), `list' (3),
  `prin1-to-string' (2), `garbage-collect', `format', `quote', `+', and
  voided_builtin_cells_..., whose check reads car's subr in the loaded
  process.  The tests: a_collection_clears_the_marks_of_the_image_blocks,
  a_dumped_float_is_never_collected_as_a_dumped_one_is_not,
  a_font_spec_is_dumped_..., a_hash_table_is_mapped_and_thawed_...,
  a_mapped_cons_keeps_the_heap_object_it_holds,
  a_mapped_cons_nothing_reaches_stays_as_a_dumped_one_does,
  a_native_subr_is_mapped_..., a_private_obarray_is_dumped_with_its_symbols,
  a_process_is_dumped_nilled_..., a_rebuilt_string_s_block_is_swept_...,
  a_rebuilt_symbol_s_block_is_swept_..., a_stale_word_does_not_bring_back_...,
  closure_slot_graphs_survive_..., each_mapped_image_has_its_own_marks_...,
  image_conses_are_cells_..., image_keeps_a_private_obarray_symbol_...,
  image_keeps_each_symbols_interned_field,
  image_nilled_windows_are_dead_windows_..., image_round_trips_closures_...,
  image_strings_are_cells_..., image_symbols_keep_their_name_strings_...,
  image_symbols_named_with_control_characters_..., image_vectors_are_the_image_...,
  voided_builtin_cells_and_saved_subrs_....  They fail the same way on
  the base construct (the conversion alone).
- **2 tests** (image_buffers_take_the_places_..., image_killed_buffers_...)
  load a whole image into each kind of process (`for image_process in
  [true, false]'); with the construct change the image maps every name
  temacs makes after the mark, and the `new' process holds each,
  unmarked, so file_image refuses (`image symbol `thread-signal' is
  already a symbol of this process'); the decision adds no displacement
  rule.  Converted, both iterations are `for_image': the loop's second
  half is then a duplicate, to drop or keep (a choice, not mechanical).
- **1 test**, image_round_trips_sharing_cycles_..., asserts `car' among
  the records: the conversion the brief foresees (to mapped).
- The other load sites pass converted: the fresh-process child
  (supported_image_starts_..., load_pdump_at_startup), the three
  `for_image' tests, native_units_and_functions_round_trip_through_the_image,
  dump_writer_observes_native_constant_writes_after_return;
  dump_emacs_portable_restores_context_and_reports_native_image_limit
  fails as it does on this container at round 446 (root group
  CodingSystemHashTable, the iso-2022-7bit charset order).

Without the conversion, the construct change fails 16 library tests
(`already a symbol of this process'), so the two cannot land apart.

## Options for the 24 (and the two loops), with their costs

- **A. Whole-process images** (RootSource::Interpreter of `new', the
  graph held by a variable, loaded into `for_image', installed and
  initialized: GNU's only image).  Shown in scratch on three of the 24
  (image_probe's two and a_collection_clears_the_marks_...): they pass,
  0.07-0.08 s each against 0.05 s.  Cost: about 400 test lines (10 to 25
  a test), not mechanical; the assertions that read the graph image's
  own header or roots (block counts, loaded_root, mapped cell counts)
  restated for the whole image and kept (T1); the two loops lose their
  `new' iteration.  No mechanism; the recommended form.
- **B. Leave the 24 loading into `new'**: the criterion's "no load site
  targets `new'" is not met, and after the construct change any graph
  holding a name temacs makes after the mark (`car', `identity', `if'
  ...) is refused unless a displacement rule for unmarked symbols is
  added, which the decision excludes.
- **C. A test-only step running define_static_symbols in a
  `for_image' process after a graph's load**: an invented mechanism (GNU
  has no partial image); excluded by the brief.
- **D. Probes in Rust instead of Lisp in the loading process**: loses the
  Lisp-level answers the tests exist for; larger than A.

## The construct part, checked in scratch (scratch/r447/construct.patch)

construct ends with its common part, then intern_all_keys and the
builtin mark, then `if !image': the oracle's printed defaults (a method,
define_oracle_printed_defaults, moved from before
mark_forwarded_variables), define_static_symbols, and
gnu_non_special_startup_globals' unmarking (inside the block: GNU's
declared_special changes are syms_of_*'s, temacs's alone).

- `new''s state against the base's (a scratch test printing every
  symbol's name, header bits but BUILTIN, value, function and plist):
  identical but the fingerprint.  Its BUILTIN set is 1,649 names, exactly
  the 1,649 `for_image' interns (base: 3,665 BUILTIN, 2,016 of them not in
  `for_image').  `for_image''s state differs in three flags: `values',
  `top-level' and `features' stay special before the load (their
  unmarking is now temacs's); the load installs their records' flags
  whole (install_cell), non-special.
- The criterion, on an image built by tools/build-image.sh from a gate
  build with round 446's tally (census.patch, census2.patch; scratch,
  reverted): the dumper writes **1,818 records (1,647 BUILTIN, all
  interned in the initial obarray; 167 private, interned1; 4
  uninterned)** and maps 16,183 symbols (14,167 before; 18,001 in all);
  the loader's symbol_of_record finds each of the 1,647 by intern_name
  (existing=true 1,647, false 0; round 446: 1,647 and 2,016); its object
  starts: Symbol 1,818, Obarray 24, Record 87.  No load site targets
  `new' only with the conversion, which cannot land (above).
- The guard and the maps test pass on it, plain and under
  EMAXX_GC_VERIFY=1; the CLI dump and probe of the guard's forms answer
  as GNU's.

### The load's figures (callgrind, `-Q --batch --eval nil', env -i)

bin/r447s is a release build of the scratch tree (construct change and
conversion; not a landing candidate).

| function | r446d | r447s |
|---|---|---|
| startup total | 119,932,778 | 118,412,453 |
| pdumper_load | 86,313,791 | 84,791,414 |
| Loader::load | 51,753,572 | 51,153,704 |
| Interpreter::construct (for_image) | 6,531,442 | 6,527,206 |
| install_symbol | 1,312,006 | 683,700 |
| symbol_of_record | 923,093 | 345,277 |
| SymbolName::file_image | 2,395,462 | 2,739,220 |
| relocate_symbols | 1,227,924 | 1,490,736 |
| load_dumped_code | 20,764,298 | 20,745,542 |

pdumper_load 1.52M lower (the plan said about 0.8M): beside the
records' lookups and installs, Loader::load's own reading of 2,016
fewer records (-0.44M), set_c_slot (-0.33M) and pdumper_load's own
(-0.25M, the counters' scan of the records and install_image's maps);
the 2,016 more mapped symbols cost file_image +0.34M and
relocate_symbols +0.26M.

## Measurements (probes)

The committed head (b6ab55b7) adds a test only; its binary's code is
the base's, so no probe was run for it.  The table is the scratch
construct change (bin/r447s) against the base, both measured in this
session (probes.sh and scratch/r447/runprobes.sh, round 446's extras).

| probe | r446d (this session) | r447s (scratch) | difference |
|---|---|---|---|
| native-funcall | 422.1 | 422.1 | +0.0 |
| native-apply | 422.2 | 422.1 | -0.1 |
| native-mapcar | 3,207.0 | 3,215.2 | +8.2 |
| mapcar-bc | 33,595.8 | 33,590.5 | -5.3 |
| interp-ignore | 3,035.8 | 3,042.0 | +6.2 |
| lex-rec | 45,934.4 | 46,126.7 | +192.3 |
| dyn-rec | 29,637.5 | 29,638.2 | +0.7 |
| apply-11 | 1,259.7 | 1,259.7 | +0.0 |
| callint | 1,120,361.5 | 1,122,229.4 | +1,867.9 |
| callint-p | 17,126.0 | 17,185.6 | +59.6 |
| string-match | 2,566.7 | 2,566.7 | +0.0 |
| killall | 33,821.2 | 33,821.1 | -0.1 |
| replace-match | 31,082.0 | 31,147.2 | +65.2 |
| upcase-unibyte | 7,941.8 | 7,972.7 | +30.9 |
| startup (probes.sh) | 119,944,160 | 118,414,497 | -1,529,663 |
| getnil | 431.7 | 431.7 | +0.0 |
| plistnil | 299.7 | 299.7 | +0.0 |
| get | 174.6 | 174.7 | +0.1 |
| symname-nil | 96.7 | 96.6 | -0.1 |
| make-symbol | 1,190.1 | 1,197.5 | +7.4 |
| intern-new | 3,731.0 | 3,730.4 | -0.6 |
| priv-intern | 3,178.7 | 3,186.2 | +7.5 |

**The scratch construct change does not meet the common condition**:
native-mapcar +8.2, interp-ignore +6.2, lex-rec +192.3, callint +1,867.9
(limit 50), callint-p +59.6, replace-match +65.2, upcase-unibyte +30.9,
make-symbol +7.4, priv-intern +7.5.  fn.py on lex-rec (PAD min,
scratch/r447/fn-lex-rec-min.txt): +125.4 a unit, of it
LispReachability::trace_pending +117.6 and LispReachability::mark +24.2
(the collector), every other function within 9 and lower: not layout.
The 2,016 symbols now mapped are marked in the dump's bitset at every
collection (SymbolCell::mark's DUMP.mark, a region lookup and a bit),
where as records they were heap cells marked by their gcmarkbit; GNU's
symbol_marked_p takes the same two ways (pdumper_object_p, then
pdumper_marked_p or gcmarkbit), so the form is GNU's and the cost is
Emaxx's dump mark.  The other dearer probes collect too; only lex-rec
was shown by function (one environment).  So R17a1, once the 24 tests
are decided, also needs the mapped symbol's mark made as cheap as a heap
symbol's (or the plan's figure for the collection revised); that is not
in R17a1's text.

## Status at hand-back

Done: the guard test (b6ab55b7); the load sites counted and converted in
scratch; the stage's obstacle found and classified; the construct part
built and checked in scratch (state, BUILTIN set, criterion, load
figures).  Not done: the mechanical commit, the construct commit, the
maps test's commit, the converted assertions; R17a1 is not complete.

Ready in scratch for whoever continues (after the decision on the 24):
convert.py (the 64 targets by line, at 692ce0b9 plus b6ab55b7's
appended test), construct.patch (eval.rs), maps_test.rs (the fault test
for the fix), experiment-final.patch (all of it with option A's three
demonstrated conversions).  Order then: the maps test ("Test: ..."); the
mechanical commit with the 24 converted as decided and the loops' second
iteration dropped or kept; the construct commit with
image_round_trips_sharing_cycles_...'s `car' assertion converted to
mapped.

## Checks

On b6ab55b7: `cargo fmt --check' clean; clippy `--all-targets
--all-features -- -D warnings' clean; the guard passes plain and under
EMAXX_GC_VERIFY=1 (gate profile), on the base construct and on the
scratch construct change.  Scratch builds (gate test binaries, the
census binary and image, bin/r447s) were made from uncommitted trees and
reverted; the worktree is clean at b6ab55b7.

## Found, not this round's

- With 2,016 more symbols mapped, every collection marks them through
  DUMP.mark: the collecting probes rise (above); a cheaper dump mark for
  symbols (R16's bitset) would be needed for R17a1 to meet the common
  condition.

# Round 447, continued (r447b): the two decisions

Brief: briefs/r447b.txt.  Decision 1: the 24 tests that dump a graph and
then evaluate Lisp become whole-process images loaded into for_image
(option A).  Decision 2: find the collector's extra cost and fix it in
GNU's form, before the construct commit, so that the common condition
holds.  Start: b6ab55b7.  Scratch: scratch/r447/b (the cost), c (the
mechanical commit).

## Decision 2: where the collector's extra cost is

### Same collections, same objects

- `gcs-done' over lex-rec's runs: 2 collections in 4,000 units, in
  r446d and in r447s alike (GNU: 2).  So lex-rec's +117.6 a unit in
  trace_pending is about 235,000 instructions a collection.
- One collection a unit (scratch/r447/b/gcprobe/gc.el, `(dotimes (_ N)
  (garbage-collect))', fn.py 4 12, PAD min, r446d against r447s):
  30,734,665 against 30,989,668 a collection (+255,003):
  trace_pending 26,709,020 → 26,945,149 (+236,129), mark 1,256,798 →
  1,304,862 (+48,064), NativeHeap::collect_below_stack_top -17,984,
  mem_find -4,914, conservative_values' closure -4,726, sweep_blocks_of
  -1,383, nothing else beyond 600.  lex-rec, PAD 1000 (b/fn-lex-rec-
  1000.txt): +125.1 a unit, trace_pending +117.6, mark +24.2, as at PAD
  min: not layout.
- A scratch counter (b/counter.patch, gate builds of base and change
  with their images, not committed) of every mark_object by kind, path
  (mapped by DUMP.contains, else heap) and result, per collection:

  | kind | base heap new/old | base mapped new/old | change heap new/old | change mapped new/old |
  |---|---|---|---|---|
  | symbol | 3,837 / 75,960 | 14,167 / 99,326 | 1,821 / 53,480 | 16,183 / 121,810 |
  | cons | 1,738 / 31 | 162,889 / 26,290 | the same | the same |
  | string | 1,950 / 927 | 51,903 / 11,033 | the same | the same |
  | vectorlike | 1,237 / 6,255 | 20,568 / 104,560 | the same | 20,568 / 104,552 |

  Floats (6 / 237) and immediates (351,320) the same.  The change
  reaches no object the base does not: 193,290 symbol references
  against 193,294, every other kind equal.
- A per-symbol count (b/head-symcount.patch, both builds; b/syms-*.2,
  b/join.py): 2,002 symbols move from heap to mapped, with 24,325
  references a collection (2,002 first marks, 22,323 of a marked
  symbol): byte-code 1,705, emoji 1,212, defvar 1,138, funcall 562,
  put 546, :version 324, make-closure 212 ...

### The path

r446d's trace_pending (objdump), after the shared DUMPED_CELL test of
the cell's bits byte: a heap symbol is `test $0x1,%al; jne' (2
instructions, and `inc; mov' for a first mark); a mapped one is
DumpPrivate::mark inlined, 14: load only_start, sub, load only_len,
cmp, jae (the region test), mov, shr (the bit), load only_marks, shr
(the word), load the word, bts, store, jb.  So +12 a reference to a
marked symbol, +10 a first mark: 22,323 × 12 + 2,002 × 10 = 287,900
predicted against 284,193 measured (236,129 + 48,064).  The cause is the
dump's mark bitset itself, taken by the 24,325 references a collection
to 2,002 of the 2,016 symbols the image now maps; nothing else.

### GNU's form costs the same

alloc.c 4335 symbol_marked_p: `pdumper_object_p (s) ? pdumper_marked_p
(s) : s->u.s.gcmarkbit'; 4343 set_symbol_marked likewise.  pdumper.h
162 pdumper_object_p is the range test (two loads, two compares) that
GNU's heap symbols pay as well; 236 pdumper_marked_p is a call of
pdumper_marked_p_impl (pdumper.c: the offset from dump_public.start,
the bit number, dump_bitset_bit_set_p's word and bit).  A dumped symbol
costs GNU's collector more than a heap one, by the call and the bitset
word, about what it costs Emaxx's (whose heap test is a bit, not a
range test, and whose bitset test is inline).  The brief's premise that
a mapped symbol must cost what a heap symbol costs is not what GNU's
code does.

Which of the 2,002 GNU dumps: 1,254 are not DEFSYM names (DEFSUBR
names interned by intern_c_string, heap symbols in temacs, dumped:
byte-code, defvar, put, make-closure, boundp, and, mapcar ...), with
15,152 of the 24,325 references: GNU takes its dump mark for those.  748
are DEFSYM names (lispsym in GNU, in the binary's data, not the dump:
the gcmarkbit), with 9,173: emoji, funcall, :version, control, meta,
provide ...  So at least 62% of the extra is GNU's own price for its
dumped symbols.  (GNU's DEFSYM list: every `DEFSYM (Q.., "name")' of
src/*.c and *.h, 2,033 names, b/gnu-defsym.txt; some are of other
platforms, which can only lower the 748.)

**The condition cannot be met by the stage's change in GNU's form**:
the extra is GNU's dump mark per reference, not a dearer path of
Emaxx's and not new objects.  No cost commit; stopped before the maps
test and the construct commit, as the brief says.

### Options, with their costs (not taken; the owner's)

1. Accept the cost for R17a1 (the condition revised for this stage):
   collections about 0.9% dearer in trace (lex-rec +192.3 a unit,
   callint +1,867.9, replace-match +65.2, callint-p +59.6,
   upcase-unibyte +30.9 in part 1's measure).
2. GNU's lispsym form for the DEFSYM names: the 748 made before the
   load as the 1,647 are (records), the rest mapped.  Removes 9,173
   references a collection; about 180,000 remain (by proportion
   lex-rec about +120, callint about +1,160): still fails, and changes
   the plan (1,818 records become about 2,566; R17a7's "records nil's
   and t's alone").
3. A mark in a mapped symbol's own cell (its gcmarkbit written in the
   image): a heap symbol's cost per reference, but not GNU's (alloc.c
   marks every dumped object in the dump's bitset), and the cells
   (16,183) must be cleared for the next collection, about 50,000
   instructions a collection, so it fails too without a further
   invention.
4. Compensation elsewhere in the collector, each GNU's form, sized and
   measured before it is taken: (a) the initial obarray marked as
   mark_object marks a PVEC_OBARRAY, its bucket words, where
   mark_names marks every one of the 18,004 interned symbols as a root
   (mark_names 1,393,871 and part of mark's 1,256,798 a collection in
   r446d); (b) the dump mark tested before it is set, as mark_object
   orders symbol_marked_p and set_symbol_marked (DumpPrivate::mark
   stores its word on every reference; 263,600 marks of a marked mapped
   object a collection), whose gain depends on the code generated for
   the first marks (251,600).  Neither makes a mapped symbol cost what
   a heap one does; (a) is not measured.

## Decision 1, its mechanical part (5cc12181)

The conversion does not depend on the construct change or on the cost:
on the base construct a whole image of `new' loads into for_image (the
guard, b6ab55b7, and the startup's own load), and every load target of
convert.py but the 24 passes converted there.  So the mechanical commit
is made: 38 load targets made by Interpreter::new are made by
for_image (scratch/r447/c/mech.py: convert.py's 64 less the 24 tests'
22 lines and four more in them or in their helpers, voided_builtin_...'s
nested check, image_nilled_windows_..., interpreter_with_mapped_list
(each_mapped_image_...'s) and image_probe (the two image_symbols_...)).
batch.rs's `--fingerprint' and `--version' are among them: GNU loads a
dump only into a fresh process (pdumper.c:5650).  The 24 and the two
image_process loops still target `new', for option A's rewrite; the
sharing-cycles test is converted (it passes on the base; its `car'
assertion changes with the construct commit).

Checks (gate): `cargo fmt --check' clean (one line rewrapped);
the `pdumper' filter 71 passed, plain and under EMAXX_GC_VERIFY=1
(RUST_MIN_STACK as .cargo/config.toml sets it: without it the test
binary run directly overflows the 8 MiB stack in
a_coding_system_defined_at_run_time_..., not a fault); `image' 76
passed and `dump' 108 passed, plain, each with one failure,
dump_emacs_portable_restores_context_and_reports_native_image_limit,
at its root-group comparison (`root group CodingSystemHashTable'),
which part 1's test binary of 14:45 fails the same way and round 446
recorded on this container; native_units_and_functions_round_trip_...
and dump_writer_observes_native_constant_writes_after_return pass
under EMAXX_GC_VERIFY=1.  A gate binary of the commit with its image
(tools/build-image.sh, bin/r447mech-gate): `--fingerprint' exits 0,
`--version' prints GNU's banner, `-Q --batch --eval' evaluates.  The
commit changes no code a probe runs but batch.rs's two options, so no
probe was run for it.

## Status at hand-back (r447b)

Commits: b6ab55b7 (part 1's guard), 5cc12181 (the mechanical part),
pushed to wip/r447.  Clippy `--all-targets --all-features -- -D
warnings' clean on 5cc12181; rustfmt clean.

Done: the collector's extra cost found and measured (above): the dump
bitset's mark per reference, taken by 24,325 references a collection
to the symbols the image now maps; the same objects reached; GNU's own
form costs its dumped symbols the same; at least 62% of the extra falls
on names GNU dumps too.  The mechanical conversion of the load sites
that do not need option A.

Not done, in order (the brief's order kept):
1. The owner's decision on the cost (the options above).  Without one
   the construct commit cannot meet the common condition, so neither
   the maps test (scratch/r447/maps_test.rs, which fails until the
   construct commit) nor the construct commit is committed.
2. Option A's conversions of the 24 tests and the two image_process
   loops (decided; about 400 test lines; each restated expectation's
   old and new to be written here).  They pass on the base construct
   as well (a whole image of `new' loads into for_image there), so
   they may land before the cost is decided.  experiment-final.patch
   shows three; its a_collection_clears_the_marks_... drops the
   header assertions, which must be restated, not dropped.
3. The construct commit (scratch/r447/construct.patch; batch.rs is
   converted already) with image_round_trips_sharing_cycles_...'s `car'
   assertion converted to mapped; then the criterion's tally and the
   probes.  R17a1 is not complete.

Scratch binaries (not landing candidates): bin/r447cnt-base,
bin/r447cnt-head (the aggregate counter), bin/r447sym-base,
bin/r447sym-head (the per-symbol counter), bin/r447mech-gate (5cc12181,
gate).

# Round 447, continued again: the owner's decision on the cost

Option 4: the construct change's +255K a collection offset in GNU's
form, by obarrays marked as mark_object marks them and the dump mark
tested before it is set; options 1-3 not taken.  Order: option A's
conversions; the obarray marking; the dump mark's order; the maps test
and the construct commit; the tally.

Found, outside the round unless the offset needs it: trace_pending is
26.7M a collection under `-Q --batch' (r446d), about 28 instructions a
reference over about 935,000 references (symbols 193,290, conses
191,000, strings 66,000, vectorlikes 133,000, immediates 351,000).

## Option A's conversions (commit 3 of the round)

The 24 tests and the two image_process loops: each graph is held by a
variable of a process made by Interpreter::new, the process dumped
whole (RootSource::Interpreter) and loaded into a process made for one,
installed and initialized (pdumper/tests.rs: load_graph_image,
load_whole_image_with_header, load_image_bytes_into, whole_image_bytes,
whole_image_header, install_whole_image; mapped_object).  The load of
the helpers runs inside an ImageRegion from load_image through
install_image, as pdumper_load's does (pdumper/mod.rs 417), so what the
load makes is in blocks of the image's, as at a real startup.  A loaded
root (image.roots' RootSlot::LoadPath) becomes the variable's value in
the loaded process; the `set_symbol_value_cell'/`set_global_binding'
of it in the target goes (the image binds it).  Every whole image is
written before its loading process is made: written after, it reaches
that process's main thread, a thread object, and is refused
(pseudovector type 22, dump_vectorlike's refusal); likewise
voided_builtin_...'s image is written before its deep clone.  So
load_inner_list, load_uninterned_symbol and make_string_in_image_region
make and return their loading process.  The image_process loops lose
their `new' iteration (the body runs once, in for_image, every
assertion kept; the messages lose `image process {image_process}').

Restated expectations (old → new, and why the new is GNU's image's):

- image_conses_are_cells_of_the_image_where_it_is_mapped:
  `cons_blocks.nr_entries == 5' → `>= 5', with the graph's five conses
  collected and each `mapped_object' (DUMP.contains), `cells.len() ==
  5'.  GNU's image holds every cons of the process; the five are among
  them, cells of the mapped image (dump_cons).
- image_vectors_are_the_image_where_it_is_mapped:
  `large_vectors.nr_entries == 1' → equal to the same process's image
  without the graph (whole_image_header before the variable is set)
  plus one: the process has large vectors of its own; the graph adds
  its one 300-slot vector.  `vector_blocks.nr_entries >= 3' kept.
- image_round_trips_closures_char_tables_records_and_bool_vectors:
  `image.obarray.is_empty()' → the image's initial obarray record lists
  `zz-rec': a graph image had no obarray; GNU's image dumps the obarray
  (dump_obarray), whose symbols include the record's type.
- a_hash_table_is_mapped_and_thawed_where_the_image_holds_it:
  `thawed == allocated' → `thawed - thawed_without == allocated', where
  thawed_without is what loading the same process's image without the
  tables thaws: a whole image thaws the process's own tables too
  (hash_table_thaw for each dumped table); the four add `allocated'.
- image_strings_..., a_collection_clears_the_marks_...: the header
  assertions (`string_blocks.nr_entries >= 205', block alignment, below
  discardable_start; cons and vector blocks nonzero) hold for the whole
  image unchanged and are kept as they were.
- image_nilled_windows_...: the loading process (for_image) is made
  before the load, as before, so its windows are observed before and
  after; every assertion kept.
- a_font_spec_...: the refusal loop still dumps explicit roots: it
  loads nothing, and a whole process holding the tree-sitter parser's
  buffer would refuse the parser before the node or query it tests.

Assertion count in pdumper/tests.rs: assert! 140 → 142, assert_eq! 241
→ 241, assert_ne! 24 → 24, #[test] 66 → 66 (3 restated, 2 added).
Checks: the pdumper filter 71 passed, plain and under EMAXX_GC_VERIFY=1;
`image' 76 and `dump' 108 passed, each with the known
dump_emacs_portable_... failure (root group CodingSystemHashTable).

## The obarray marked by its bucket words (882dec8d)

GNU: alloc.c 7330-7335, mark_object's PVEC_OBARRAY: set_vector_marked,
then mark_stack_push_values of the buckets; 7440-7443, a symbol's mark
goes on to `ptr->u.s.next' (`goto nextsym').  Emaxx's mark_names
(symbols.rs) walked every chain and marked each interned symbol as a
root of its own (`names.for_each').  Now `for_each_head' gives each
bucket's first symbol to the mark, and the symbol's trace, which
already enqueues `next', marks the rest.  The buckets keep a lispsym
cell (nil, t, immediates to the mark) at the end of its chain
(`insert' asserts it, `grow' sorts them last), so nothing lies beyond
one.  A private obarray is marked so already (Kind::Obarray's
each_bucket).  The keys stay roots (GNU's staticpro'd Qsymbols).

Same objects: the scratch counter on a gate build of the commit
(bin/r447cnt-obarray) against the base's (bin/r447cnt-base), the second
collection of gc2.el: every kind's first marks equal (symbols 3,837
heap and 14,167 mapped, conses 1,780 and 162,889, strings 1,950 and
51,903, floats 6, vectorlikes 1,237 and 20,568); marks of a symbol
already marked 75,967 → 73,181 heap and 99,326 → 93,984 mapped
(-8,128).  Every other kind's references equal.

Tests (gate): alloc 80, gc 60, obarray 43, pdumper 71 passed, plain and
under EMAXX_GC_VERIFY=1; `symbol' 270 passed, 1 failed:
uninterned_symbols::coding_types_and_eol_types_are_their_symbols_not_
their_names (a charset text property, `(charset iso-8859-1)', missing
from a decoded string), which part 1's test binary of 14:45 fails the
same way: this container's charset order, as the known dump test.

Measured, release bin/r447o against bin/r446d (one collection a unit,
fn.py, PAD min): 30,735,080 → 30,347,494 a collection (-387,586):
LispReachability::mark -250,978, trace_pending -162,520, mark_names
+26,170.  lex-rec: -194.3 a unit at PAD min and at 1000 (mark -125.5,
trace_pending -81.3, mark_names +13.1); callint: -2,367.7 (min),
-1,975.0 (1000).

## The dump mark tested before it is set (48532ae1)

GNU: alloc.c 7394-7397, `if (symbol_marked_p (ptr)) break; ...
set_symbol_marked (ptr);' (cons_marked_p, vector_marked_p likewise).
DumpPrivate::mark and mark_in_regions wrote the bitset word at every
mark (old | mask, then old & mask == 0); now each returns false at the
test and writes only a first mark; a vector block's mark (heap or
image block) the same.  Tests (gate): gc 60, alloc 80, pdumper 71,
obarray 43 passed, plain and under EMAXX_GC_VERIFY=1.  It changes no
mark's object, only whether a re-mark writes: the references by path
are commit 2's.

**Measured, it is dearer.**  Release bin/r447m against bin/r446d, one
collection a unit (fn.py PAD min): 30,735,235 → 31,564,306 (+829,071),
trace_pending +1,023,607, mark -222,723, mark_names +26,170: against
commit 2's head, +1,216,812 a collection.  lex-rec +414.6 a unit (PAD
min and 1000: trace_pending +511.4, mark -111.4); callint +4,447.8
(min), +4,076.8 (1000), trace_pending +5,092.5.  The cause, in r447m's
trace_pending (objdump): the test is `bt; jb', but the set needs the
mask, which the code now makes before the test (`mov $1; shl %cl'),
and sets with `or' and a jump: a re-mark costs one instruction more
than the old `bts; store; jb' (the mask's two against the store), a
first mark three more and a jump; a collection makes about 251,600
first marks of a mapped object and 263,600 re-marks.

## Probes (part 1's in-session r446d; startup also measured directly)

| probe | r446d | r447o (882dec8d) | diff | r447m (48532ae1) | diff |
|---|---|---|---|---|---|
| native-funcall | 422.1 | 422.1 | +0.0 | 422.2 | +0.1 |
| native-apply | 422.2 | 422.1 | -0.1 | 422.1 | -0.1 |
| native-mapcar | 3,207.0 | 3,193.2 | -13.8 | 3,225.4 | +18.4 |
| mapcar-bc | 33,595.8 | 33,599.9 | +4.1 | 33,584.6 | -11.2 |
| interp-ignore | 3,035.8 | 3,026.2 | -9.6 | 3,056.5 | +20.7 |
| lex-rec | 45,934.4 | 45,806.5 | -127.9 | 46,413.8 | +479.4 |
| dyn-rec | 29,637.5 | 29,636.3 | -1.2 | 29,637.3 | -0.2 |
| apply-11 | 1,259.7 | 1,259.6 | -0.1 | 1,259.6 | -0.1 |
| callint | 1,120,361.5 | 1,118,797.6 | -1563.9 | 1,124,855.5 | +4494.0 |
| callint-p | 17,126.0 | 17,026.1 | -99.9 | 17,329.4 | +203.4 |
| string-match | 2,566.7 | 2,570.7 | +4.0 | 2,570.7 | +4.0 |
| killall | 33,821.2 | 33,820.8 | -0.4 | 33,821.0 | -0.2 |
| replace-match | 31,082.0 | 30,973.6 | -108.4 | 31,279.2 | +197.2 |
| upcase-unibyte | 7,941.8 | 7,899.3 | -42.5 | 8,022.0 | +80.2 |
| startup | 119,944,160 | 119,953,306 | +9146.0 | 119,955,123 | +10963.0 |
| getnil | 431.7 | 431.6 | -0.1 | 431.7 | +0.0 |
| plistnil | 299.7 | 299.7 | +0.0 | 299.7 | +0.0 |
| get | 174.6 | 174.7 | +0.1 | 174.7 | +0.1 |
| symname-nil | 96.7 | 96.7 | +0.0 | 96.7 | +0.0 |
| make-symbol | 1,190.1 | 1,179.3 | -10.8 | 1,210.1 | +20.0 |
| intern-new | 3,731.0 | 3,718.1 | -12.9 | 3,748.8 | +17.8 |
| priv-intern | 3,178.7 | 3,168.1 | -10.6 | 3,198.8 | +20.1 |

Startup measured directly in this session (`-Q --batch --eval nil',
env -i, callgrind): r446d 119,933,142, r447o 119,935,125 (+1,983),
r447m 119,939,105 (+5,963).  string-match +4.0 and mapcar-bc +4.1 at
r447o are within the base's own sessions (r446d read 2,570.7 and
33,593.8 in round 446's); neither is shown by function here.

## Stopped at 48532ae1, as the decision says

Commits 2 and 3 together do not offset the construct change: +829,071
a collection against r446d before the construct (+255,003 more with
it).  Commit 2 alone offsets it: -387,586 a collection, so with the
construct about -132,600 (not measured).  Not done: the maps test
(scratch/r447/c/maps-test.patch, with its comment corrected: GNU
copies lispsym's entries in and maps the rest; it fails on the head
as it must), the construct commit, the tally.  R17a1 is not complete.

What in GNU's form closes the gap:
1. Revert 48532ae1 (a new commit): the head is then commit 2's, which
   offsets the construct with about 132,600 a collection to spare.
2. Or keep GNU's order but let the set be a `bts' on the word already
   loaded (no mask made before the test): e.g. write the word only
   when `old | mask' differs from `old'; whether LLVM keeps `bts'
   there must be measured, the gain at most one instruction a re-mark.
3. Beyond those: mark_names' cost rose 26,170 a collection with the
   head walk (its loop over 2^n buckets is now the whole cost); and
   trace_pending's 28 instructions a reference (outside the round).

# Round 447, continued: the revert and the stage's end

The owner's decision: revert 48532ae1 by a new commit, keep 882dec8d,
then the maps test, the construct commit, the tally and the final
measures, under the unchanged cost condition.

## The revert (a16057f8)

GNU's set is unconditional itself: pdumper.c 5094-5105,
dump_bitset__set_bit_value, `*slot = *slot | bit'; the test is a
separate pdumper_marked_p in mark_object.  Emaxx's dump mark returns
the old bit with its set and its callers return at a re-mark, which is
that same test, so the reverted form is GNU's structure.  The tree is
882dec8d's again (git diff 882dec8d empty).  (Its message gives
lex-rec +606.9 a unit for 48532ae1 over 882dec8d; probes.sh reads
+607.3, fn.py at PAD min +608.9.)

## The maps test (766fdbce) and the construct commit (1e29fd28)

The maps test is part 1's with its comment corrected (GNU copies only
lispsym's entries in, RELOC_EMACS_COPY_FROM_DUMP; this lispsym holds
nil and t alone, so a name only temacs makes is mapped as a heap symbol
is); it fails before the construct commit (`car' is not the image's
cell) and passes after it.  The construct commit is
scratch/r447/construct.patch as part 1 checked it, applied unchanged.

Restated expectation:
- image_round_trips_sharing_cycles_and_every_supported_object_kind:
  `image.symbols' (the records) `.any(is_interned_as("car"))' → `!any'
  plus: the loaded graph's `car' symbol is `DUMP.contains' (a cell of
  the image).  Why: `car' is made by define_static_symbols (defsubr, a
  syms_of_* step), which now runs after the builtin mark, so it is not
  BUILTIN in the dumping process; dump_symbol writes such a heap
  symbol where it lies and the load maps it (pdumper.c 2449), as GNU
  maps a DEFSUBR's intern_c_string name.  One assertion became two;
  none dropped.

Tests on 1e29fd28 (gate): pdumper 72 (the guard and the maps test
among them), gc 60, alloc 80, obarray 43 passed, plain and under
EMAXX_GC_VERIFY=1.

## The criterion (round 446's tally, scratch, reverted)

census.patch and census2.patch on 1e29fd28, a gate build and its image
(tools/build-image.sh, bin/r447census), not committed: the dumper
writes **1,818 symbol records** (1,647 BUILTIN, every one in the
initial obarray, interned2, std=true; 167 interned1, of private
obarrays; 4 interned0, uninterned) and maps 16,183 symbols (round 446:
3,834 records, 14,167 mapped).  At the load (EMAXX_CENSUS=1 `-Q
--batch --eval nil'): symbol_of_record's intern_name finds every
BUILTIN record (existing=true 1,647, false 0: none made at the load);
object starts Symbol 1,818, Obarray 24, Record 87; present-builtin
1,649, unlisted 0.  No load site targets Interpreter::new: every
load_image, pdumper_load and load_pdump_at_startup in src takes a
process made by for_image (5cc12181, 87794dfc).

## The load's figures (callgrind, `-Q --batch --eval nil', env -i)

| function | r446d | r447f (1e29fd28) |
|---|---|---|
| startup total | 119,932,589 | 118,414,912 |
| pdumper_load | 86,313,010 | 84,792,174 |
| Loader::load | 51,752,835 | 51,153,335 |
| Interpreter::construct (for_image) | 6,531,442 | 6,527,206 |
| install_symbol | 1,312,006 | 683,700 |
| symbol_of_record | 923,093 | 46,712 self (part 1: 345,277 inclusive) |
| SymbolName::file_image | 2,395,462 | 2,739,220 |
| relocate_symbols | 1,227,924 | 1,490,736 |
| load_dumped_code | 20,764,298 | 20,745,942 |

pdumper_load 1.52M lower (the plan said about 0.8M), as part 1's
scratch build read.

## The final head's measures (bin/r447f, 1e29fd28)

One collection a unit (fn.py PAD min), against r446d: 30,735,144 →
30,585,339 a collection (-149,805): mark -220,194, trace_pending
+73,609, mark_names +26,170, collect_below_stack_top -17,984, mem_find
-4,914, conservative_values -4,726, sweep_blocks_of -1,383.

| probe, fn.py | PAD min | PAD 1000 |
|---|---|---|
| lex-rec | -76.6 (mark -110.0, trace_pending +36.3, mark_names +13.1, collect_below_stack_top -9.0) | -77.0 (the same) |
| callint | -844.2 (mark -1,100.7, trace_pending +356.9, binding_cell +208.0, lookup -137.5, mark_names +130.7, find_interned_in_buckets -106.2, collect_below_stack_top -96.4) | -671.7 (mark -1,099.9, trace_pending +357.2, binding_cell +208.0, mark_names +130.7, memcmp -91.9, collect_below_stack_top -85.4) |

Probes (unit.py, part 1's in-session r446d):

| probe | r446d | r447f (1e29fd28) | diff |
|---|---|---|---|
| native-funcall | 422.1 | 422.1 | +0.0 |
| native-apply | 422.2 | 422.1 | -0.1 |
| native-mapcar | 3,207.0 | 3,200.8 | -6.2 |
| mapcar-bc | 33,595.8 | 33,596.3 | +0.5 |
| interp-ignore | 3,035.8 | 3,032.0 | -3.8 |
| lex-rec | 45,934.4 | 45,923.6 | -10.8 |
| dyn-rec | 29,637.5 | 29,636.9 | -0.6 |
| apply-11 | 1,259.7 | 1,259.6 | -0.1 |
| callint | 1,120,361.5 | 1,120,207.7 | -153.8 |
| callint-p | 17,126.0 | 17,083.3 | -42.7 |
| string-match | 2,566.7 | 2,566.7 | +0.0 |
| killall | 33,821.2 | 33,820.8 | -0.4 |
| replace-match | 31,082.0 | 31,036.0 | -46.0 |
| upcase-unibyte | 7,941.8 | 7,928.3 | -13.5 |
| startup | 119,944,160 | 118,415,478 | -1528682.0 |
| getnil | 431.7 | 431.6 | -0.1 |
| plistnil | 299.7 | 299.7 | +0.0 |
| get | 174.6 | 174.7 | +0.1 |
| symname-nil | 96.7 | 96.7 | +0.0 |
| make-symbol | 1,190.1 | 1,186.4 | -3.7 |
| intern-new | 3,731.0 | 3,719.3 | -11.7 |
| priv-intern | 3,178.7 | 3,175.2 | -3.5 |

Startup measured directly in this session: r446d 119,932,589 (and
119,933,142 earlier), r447f 118,414,912.  **The common condition
holds**: no probe dearer than r446d by more than 2 a unit (the most,
mapcar-bc +0.5, get +0.1), callint -153.8, startup 1,528,682 lower.

## The per-unit figures reconciled

Collections (gcs-done after the probe, env -i): lex-rec 1 at 2,000
units and 3 at 6,000; callint 1 at 200 and 3 at 600; the same in
r446d, r447o and r447f.  So 0.0005 collections a unit for lex-rec and
0.005 for callint, and a collection there costs what the one-collection
probe's does (callint's trace_pending 133,054 a unit / 0.005 = 26.6M,
the probe's 26.7M).  Per unit, the collector's functions are the
collections a unit times their per-collection change:

- 882dec8d (-387,586 a collection): lex-rec 0.0005 × = -193.8, fn.py
  -194.3; callint 0.005 × = -1,937.9, fn.py -1,975.0 (1000) and
  -2,367.7 (min, of it lookup -239.5 outside the collector).
- 1e29fd28 (-149,805): lex-rec -74.9, fn.py -76.6; callint -749.0,
  fn.py collector functions -751.4 (min), the rest outside it:
  LocalCells::binding_cell +208.0 in both pads, the obarray lookups
  -243.7 at min.
- The construct alone is therefore +237,781 a collection here (+255,003
  in part 1's r447s, against r446d without 882dec8d): +118.9 on
  lex-rec and +1,189 on callint by the rate.  Part 1's unit.py figures
  (+192.3, +1,867.9) took r446d at 45,934.4 and 1,120,361.5, where
  fn.py's runs of the same binary read 46,009.4 and (this session)
  45,978.4 / 1,120,807.8: the base's own runs differ by up to 75 on
  lex-rec and 450 on callint, and part 1's fn.py on lex-rec read
  +125.4, the collector's share.  The coordinator's rate (0.004) came
  from unit.py's callint, -1,563.9, against this noise; fn.py's
  -1,975.0 at PAD 1000 is 0.0051.
- Outside the collector, binding_cell +208.0 a unit on callint in both
  pads is the one function that rises; callint is still 671.7 to
  844.2 lower than r446d by fn.py and 153.8 by unit.py.

## Checks on the final head (1e29fd28, gate)

pdumper 72, gc 60, alloc 80, obarray 43 passed, plain and under
EMAXX_GC_VERIFY=1; `image' 77 and `dump' 109 passed, plain and under
EMAXX_GC_VERIFY=1, each with the known failure,
dump_emacs_portable_restores_context_and_reports_native_image_limit at
`root group CodingSystemHashTable' (as round 446 recorded on this
container and part 1's binary fails); `symbol' 271 passed, 1 failed,
coding_types_and_eol_types_are_their_symbols_not_their_names, which
part 1's binary fails the same way.  clippy `--all-targets
--all-features -- -D warnings' clean; rustfmt clean.  Author and
committer of every commit Ray; no trailer.

## Status: R17a1 complete

Commits of the round: b6ab55b7 (guard), 5cc12181 (mechanical), 87794dfc
(option A's conversions), 882dec8d (obarray by its buckets), 48532ae1
(mark order, reverted), a16057f8 (its revert), 766fdbce (maps test),
1e29fd28 (construct).  The stage's text holds: images load only into
a process made for one; BUILTIN in the dumping process is what
for_image makes; 1,818 records, none made at the load; pdumper_load
86.31M → 84.79M; the common condition holds against r446d.

Found, not this round's:
- LocalCells::binding_cell +208.0 a unit on callint at both pads with
  the construct (its `cells' map is keyed by symbol; the 2,016 symbols
  now have mapped addresses): data layout, not a code path; callint is
  lower overall.
- mark_names +26,170 a collection: its loop over every bucket index is
  now its whole cost (2^n buckets, about 11,000 of them holding a
  chain).
- trace_pending about 28 instructions a reference (above).

## The gate on the final head

r447b on cb541208 (the final code; the two later commits are the
handover entry and round 446's CI note): grouped gate 3,900 passed,
0 failed, 2 ignored; cli 30, cli_parity 284, ert_runner 3,
native_comp_identity 1, native_thread_continuations 18,
package_lifecycle 5, runtime_ownership 7, runtime_forgotten_handle 1;
doctests 9 and 18 compile-fail; the harness's own tests 59.  Landed
on runtime-performance at 268c72c4; CI dispatched (rust 50694403245,
frozen 50694404879, which is which to be read from the job logs).
