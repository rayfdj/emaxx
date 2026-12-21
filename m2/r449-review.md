# Round 449 review: R17a3, native compilation units mapped (5cf03b33..2d0a1cfe)

Reviewer's notes.  Worktree /home/user/emaxx-r449 (2d0a1cfe, clean, not
edited); base release bin/r448, head release bin/r449g; GNU
/home/user/emacs/src/emacs.  Programs and outputs:
/home/user/emaxx-work/scratch/r449rev/.  No build was made: the library
tests ran from the gate build's own lib-test binary
(target/gate/build/emaxx/01b3ca1a11aea6b5/out/emaxx-01b3ca1a11aea6b5,
06:58; no source file is newer than its dep-info), cli_parity from its
binary (…/ac7b0b89ed0c6a01/out/cli_parity-ac7b0b89ed0c6a01, 07:09), one
test thread, LANG=C LC_ALL=C.  Running cli_parity re-dumped
target/gate/emaxx.pdmp through tests/common/mod.rs's own
tools/build-image.sh step (the harness's, same binary).

## 1. The weak tables' fixed point (2c56f00f, eval.rs 6455-6490): PASS

The loop sets `changed' whenever a kept entry's key or value was not
`contains' (eval.rs 6479, 6483), so it ends only if `mark' makes
`contains' true for every kind.  Arm by arm (contains eval.rs 5576-5622,
mark_object 5679-5728; both dispatch on the same Kind to the same mark
object):

- nil, t, unbound (lispsym's three cells, LISPSYM_SIZE 3), fixnums:
  contains true, never marked.
- Every vectorlike kind, BuiltinFunc now included: VectorHeader::mark_bit
  (vectors.rs 362) picks one storage for both is_marked and mark: Dump
  (DUMP.contains: DUMP.is_marked / DUMP.mark, same word and mask, dump.rs
  174-215), Pure (zero vector, static subr: is_marked true, mark false),
  Header (large heap vector: ARRAY_MARK_FLAG read and set), Block (block
  bitmap read and set).  Mapped small and large vectors, mapped native
  subrs and units, markers, rebuilt image-region blocks, static subrs:
  each consistent.
- Float (alloc.rs 579-596): dumped block: is_marked true, mark false;
  heap: the same bit.
- String (strings.rs 459-505): HEAP flag, DUMPED_CELL the dump's bit,
  PURE/PERMANENT true/false.
- Symbol (symbols.rs 1261-1283): DUMPED_CELL (initial obarray, uninterned,
  private obarray's mapped symbols) the dump's bit, else GCMARKBIT.
- Cons (alloc.rs 2072-2091): is_marked also requires the allocated bit;
  mapped cells are allocated (adopt_image_cons_blocks, alloc.rs 2310).
  Only a free (dangling) cons would loop, which is already a fault.
- Another state's objects and a value marked while `retaining': the
  allocator and the marks are the process's (blocks registry, marks on
  the objects), so the main marker's `contains' reads them.

Program weak.el (runweak.sh): for 42 kinds (heap objects of every kind,
static subrs, dumped floats, the image's conses, strings, vectors, large
vectors, char tables, hash tables, weak hash tables, records, initial-
obarray symbols uninterned, a private obarray's mapped symbol, mapped
native subrs, three mapped units with their named functions unset, the
names of uninterned mapped symbols), each object held only as the kept
partner of a strongly held key or value (key, value, key-or-value
tables; "keep"), and only as a weak key ("dead"), each in its own
process with a 60 s timeout.  Head: every run ended (whole suite 6 s);
weak-r449g.txt = weak-r448.txt; = weak-r449g-verify.txt
(EMAXX_GC_VERIFY=1); = weak-gnu.txt except the symbol scenarios, where
the base differs from GNU the same way (outside the round).  The "dead"
runs show which objects were otherwise unreachable, so the "keep" runs
did exercise the mark path for: mapped large vectors, a mapped vector,
char tables, hash tables, weak hash tables (a table found during the
fixed point), native subrs, units, private-obarray and initial-obarray
symbols, eight image conses.

Order: per entry it is sweep_weak_table's (fns.c 5266-5319): both
survives_gc_p answers before either mark, key marked before value, and
the pass repeated while one was marked (alloc.c 6405-6420).  The tables'
order (GNU's weak_hash_tables is LIFO, alloc.c 7324, and a table found
during a pass waits for the next) and the entries' order (bucket chains)
differ, as before the round; the fixed point is monotone, so the result
is the same (the programs' outputs match GNU).

## 2. The vector mark (2d0a1cfe, vectors.rs 350-406): PASS

- heap_mark_bit is reached only from mark_bit after the dump's test and
  from VectorHeader::is_marked, whose only callers are sweep_vectors'
  loops (vectors.rs 1991-2045) over sweep_blocks_of, which filters
  BlockOrigin::Mapped (alloc.rs 2621-2630).  adopt_image_vectors
  registers every mapped block and large vector Mapped (vectors.rs
  1123-1127); the buffer pass uses mark_bit (1968).  release_vector_block,
  free_large_vector and cleanup_vector are reached only from those loops.
  A private obarray's buckets are not vectors; free_buckets tests
  DUMP.contains (types/obarray.rs 513).  Mapped units are in mapped
  blocks.  So no mapped vector reaches a sweep.
- Every mapped block lies in a DUMP region: the vectors are adopted in
  [vector_blocks.offset, min(discardable_start, len)) (load.rs 1513-1523)
  and the region is [0, cold_start or len) (load.rs 891-898); the image
  is made permanent before Loader::load (load.rs 353, mod.rs 438), so a
  refused load never unmaps a registered region.  (A header with
  discardable_start > cold_start is not refused, but its symbols would
  then panic first, base and head alike.)
- The static-subr predicate (vectors.rs 370-371): static DEFUN subrs are
  NativeSubr::new, header (1<<62)|(18<<24), no area words (abi.rs 163);
  native subrs are allocated with rest = PAYLOAD_WORDS (vectors.rs 458-
  468) and mapped ones must have it (vectors.rs 978); a unit is type 26.
  It matches Value::kind's BuiltinFunc test (types.rs 2016-2021) exactly.
  GNU: process_mark_stack tests vector_marked_p (pdumper_object_p first,
  alloc.c 4259-4285) before the type and does not mark a static subr
  (7357-7370); survives_gc_p counts it live (7552-7554).  Same.
- Tests: weak 13, gc 60, alloc::vectors 19, pdumper 73 pass plain and
  under EMAXX_GC_VERIFY=1 with the debug assertion in heap_mark_bit live
  (gate profile has debug-assertions).
- The moved debug_assert_ne!(tag, Free) no longer covers mapped vectors;
  GNU's GC_CHECK_MARKED_OBJECTS skips pdumper objects too (alloc.c 7281-7284).

## 3. The units: PASS

- Image census, read from the images' object-start tables
  (starts.py): base Record (type 17) 87, head 0; late relocations 87,
  all RELOC_NATIVE_COMP_UNIT, in both; the other starts unchanged
  (Buffer 4, Marker 12, Overlay 4, Frame 1, Symbol 1647 …).  The loader
  refuses type 17 as an object start (load.rs 931-945); NativeUnitRef::new
  is called only by native_comp/loader.rs 2018 (an .eln at run time),
  dispatch/comp.rs 336, runtime.rs 9012 and the test copier (eval.rs
  5111): never by pdumper/.
- d/rund.sh: a -Q session dumped, the image probed, the loaded session
  dumped again, that image probed (units of comp-loaded-comp-units-h, each
  file existing, every named native subr's unit listed, before and after
  a collection, calls into several units).  GNU 184 entries / 92 units;
  base and head 174 / 87 and identical, plain and EMAXX_GC_VERIFY=1.
- u/rt.el: an .eln compiled and loaded after startup, its functions
  dropped and collected (the unit leaves comp-loaded-comp-units-h and a
  value-weak table), loaded again, loaded a third time while live: GNU,
  base and head identical (and head under EMAXX_GC_VERIFY=1).
- Round's tests: a_native_compilation_unit_is_one_of_the_image_s_vectors,
  an_image_naming_the_former_native_subr_record_is_refused and the
  cli_parity guard pass plain and under EMAXX_GC_VERIFY=1 (cli 107 s and
  97 s).  Library tests of the changed files: pdumper 73, alloc::vectors
  19, native_unit 6, weak 13, gc 60, native_comp::state 2,
  native_units_and_functions 1: all pass, plain and verify (lib/).

## 4. The tests: PASS

- c9cfef40 (guard): compares with GNU's binary at run time and checks
  GNU's two loads agree; committed first.  ade0f5fa: on the base the
  loader made the unit with NativeUnitRef::new (5cf03b33 load.rs 1029), a
  heap block outside the dump, so mapped_object (tests.rs 5074) is false
  at the first assertion, as the log says (not rerun: no build allowed);
  committed before e8d5e027.  Its expectations are dump_native_comp_unit's
  (data_fdoc_v nil, the undumped words zero).
- an_image_naming_the_former_native_subr_record_is_refused: the Record
  kind is gone; the test now checks that an object start of type 17 is
  refused as a vector outside the vector blocks.  The loader refuses by
  the type before it reads the code word, so the 15 and 14 iterations are
  one check twice (the log's "two, each able to fail" overstates it); it
  can still fail (type 17 accepted, or refused for another reason).  Not
  weaker than the record path it replaced, which no longer exists.
- Part 2 added no test; the behaviour it touches is covered by the
  weak/gc tests and by weak.el above (same as GNU).

## 5. Anything else: PASS

round_audit.py --base 5cf03b33: HARD 0; R8 the two assertions above.
No static, cache, table, forward to GNU, test-name keying, lint
suppression or attribution in the commits or the diff (authors Ray).
`#[inline(never)]' on relocate_conses is a codegen pin, not a mechanism.

## Findings (the round's)

- types.rs 2814-2817: vectorlike_mark's `# Safety' still says the word
  names "no static subr (`builtin_ref')", but since 2d0a1cfe contains
  (eval.rs 5614) and mark_object (5721) call it for Kind::BuiltinFunc,
  which mark_bit now takes as Pure.  No fault; a stale contract.

## Outside the round

- An uninterned DEFSYM symbol (gnutls-symmetric-cipher, selection-symbol,
  xg_frame_set_char_size) held only by a weak table survives in GNU
  (visit_static_gc_roots marks all of lispsym, alloc.c 6381-6385) and is
  removed in Emaxx, base and head alike (weak.el image-symbol-named dead:
  GNU 31 kept, Emaxx 28).
- mapatoms over the initial obarray visits symbols in another order than
  GNU (weak.el image-symbol picks other symbols), base and head alike.
