# Round 449: the mirrors plan's stage R17a3, native compilation units mapped (M2, A4.1)

Worktree /home/user/emaxx-r449, branch wip/r449, from 5cf03b33 (round 448
landed).  Plan: docs/plans/mirrors-registries.md R17 (the census, the
decision, R17a3), §4 T1-T3.  GNU: /home/user/emacs (636f166c).  Base
release: bin/r448.  Scratch: scratch/r449/.

## GNU (current lines)

- comp.h 25 struct Lisp_Native_Comp_Unit: the header, seven Lisp
  fields (file, optimize_qualities, lambda_gc_guard_h,
  lambda_c_name_idx_h, data_fdoc_v, data_vec, data_impure_vec), then
  data_imp_relocs, loaded_once, load_ongoing, handle ("STUFFS WE DO NOT
  DUMP").  ALLOCATE_PSEUDOVECTOR (..., data_impure_vec,
  PVEC_NATIVE_COMP_UNIT) (lisp.h 5568): 7 Lisp words and 3 others.
- pdumper.c 3007 dump_native_comp_unit: a unit whose file is not the pair
  load--fixup-all-elns made is refused ("trying to dump non fixed-up eln
  file"); data_fdoc_v set to nil; START_DUMP_PVEC (the out struct zeroed:
  data_imp_relocs NULL, loaded_once and load_ongoing false),
  dump_pseudovector_lisp_fields (the seven words, WEIGHT_STRONG), handle
  NULL; finish_dump_pvec; then RELOC_NATIVE_COMP_UNIT of the unit's offset
  pushed on LATE_RELOCS.  The unit is a pseudovector of the dump's hot
  section like any other; no object is made for it at the load.
- pdumper.c 5394 dump_do_dump_relocation, RELOC_NATIVE_COMP_UNIT:
  `comp_u = dump_ptr (dump_base, reloc_offset)', the unit where the dump
  holds it, its Lisp words already relocated (EARLY_RELOCS);
  lambda_gc_guard_h a new eq table, the file checked (a string refused,
  not a cons refused), the eln file name made from emacs_execdir and the
  pair (installed or local decided once, by the first unit), comp_u->file
  set, comp_u->handle = dynlib_open_for_eln, load_comp_unit (comp_u, true,
  false) (comp.c 5318).  5466 RELOC_NATIVE_SUBR: `if (!comp_u->handle)
  error ("NULL handle in compilation unit %s")'.
- alloc.c 3419 cleanup_vector's PVEC_NATIVE_COMP_UNIT calls
  unload_comp_unit (comp.c 5468); sweep_vectors walks only vector_blocks
  and large_vectors, never the dump, so a dumped unit is never swept and
  unload_comp_unit never sees one.

## The tests (before any change)

One cli_parity guard (c9cfef40),
a_dumped_native_compilation_unit_answers_as_gnu_s_after_a_load_and_a_second_dump:
a session compiles zz-unit.el (zz-add, a named subr with a docstring;
zz-make returning an anonymous native lambda; zz-times3 holding it)
into its own .eln (CORPUS/<invocation-name>-eln/zz-unit.eln), loads it,
keeps the subrs, the unit and a preloaded subr in zz-held, and is dumped
(load--bin-dest-dir the executable's directory, load--eln-dest-dir an
empty directory, so that every unit resolves by its path from the
executable: dump_do_dump_relocation decides installed-or-local once, by
the first unit, and with source-directory the first, preloaded unit
says installed and the session's own unit is not under native-lisp/).
The probe (after a collection): the subrs called, their arity,
wrong-number-of-arguments; each one's unit, (eq (zz-make) zz-times3),
the held objects eq; the unit's file a string that exists, its
truename the compiled file's, its entry in comp-loaded-comp-units-h,
the documentation (data_fdoc_v was nilled by the dump and is read
back); a preloaded subr (file-name-sans-extension), its unit's file by
name, its entry, a call; then the unit given a fresh copy of its file
string (native-comp-unit-set-file), a collection, the file equal and
not eq, the subrs called.  The loaded session is dumped again after
running the probe (a third run, its exit checked) and the probe runs on
the second image.  What is compared and why: each editor compiles its
own .eln, and dump_do_dump_relocation names a unit's file from the
executable's directory (emacs_execdir, which differs), so the file is
compared by truename with the file the session compiled; the
preloaded units are GNU's own .eln files in both editors (Emaxx loads
native-lisp/30.2-1564b906/preloaded/ of the oracle's tree), so their
names are compared.  GNU's answer, after both loads (scratch/r449/gnu,
gnu.out):

    ((3 15 18 t t t (2 . 2) (1 . 1) wrong-number-of-arguments)
     (t t t t t t) (t t t t "Add A and B.\n\n(fn A B)")
     (t t t t "files-1e8937b2-5181e9c8.eln" t "a/b") (t nil 5 21))

(the hand run's form; the test's lists group the same answers).  r448
answers the same after both loads (r448.out); the test passes on the
base plain and under EMAXX_GC_VERIFY=1: a guard.

One library test that fails on the base (ade0f5fa),
a_native_compilation_unit_is_one_of_the_image_s_vectors: a heap unit
(NativeUnitRef::new) with seven fields (a file pair, a qualities list,
an eq and an equal table, a documentation vector, a data vector the
graph also holds, an impure vector) in a whole image of `new', loaded
into for_image: the unit is mapped (DUMP.contains), image.native_units
is that one unit, fields 0, 1, 5, 6 print as dumped, field 5 is eq the
graph's vector, field 4 nil, fields 2 and 3 the image's hash tables,
no handle, flag or relocations; the same after an image of the loaded
process is loaded again; and with zz-v set to nil and a collection the
unit is still a unit with its file and data.  The base fails at the
first assertion (the unit is a NativeUnitRef::new of an image-region
block).

## The change (e8d5e027)

- Dumper (context.rs): dump_native_comp_unit writes the unit with
  dump_vectorlike_cell, one of the image's vectors: its size word as the
  heap holds it, its seven Lisp words (indices 1-7 from the header)
  field_lv WEIGHT_STRONG with field 4 (data_fdoc_v) nil and the file a
  cons (a string refused, GNU's message), the three words comp.h does
  not dump zero (native_units::PAYLOAD_WORDS = 10 payload words), and
  its RELOC_NATIVE_COMP_UNIT on LATE_RELOCS (its offset placed with the
  other dump relocations once the vector blocks are written).  No object
  start; DumpType::Record (17) renamed NativeCompUnit, a reference to a
  unit is RELOC_DUMP_TO_DUMP_LV of Lisp_Vectorlike (DumpToDumpVectorlike).
  NATIVE_UNIT_CODE (record code 14) is gone.
- Loader (load.rs): image_vector_shape admits PVEC_NATIVE_COMP_UNIT (26)
  with traced 7 and traced + rest 10; ImageVector's end is now past the
  last Lisp word, a pseudovector's PSEUDOVECTOR_SIZE_MASK words
  (mark_vectorlike's count), which is the footprint for every kind
  before (normal vectors, closures, records, fonts, char tables and sub
  char tables have rest 0; subrs, hash tables and obarrays keep the
  footprint, their kind checking each word; bool vectors none), and for
  a unit stops before its C words, so a relocation there is refused
  ("not a Lisp word of a vector") with no test added to the relocation
  loop.  The unit keeps kind Normal in adopt_vectors (all its relocated
  words are Lisp objects): no arm is added to the adoption's match or
  to relocate_vectors' (round 448's lesson).  Phase 2's Record arm
  (NativeUnitRef::new) and phase 3's field loop (fields + set_fields)
  are gone; native_units, after relocate_obarrays, walks the late
  relocations as GNU's dump_do_dump_relocation does (the relocation
  names the unit, dump_ptr (dump_base, reloc_offset)): each must name a
  mapped unit (vector_checked, its tag) whose UNDUMPED_WORDS (8, 9, 10
  from the header) are zero, else the image is refused.  A unit no
  relocation names keeps its NULL handle, which resolve_dumped_function
  refuses for its subrs ("NULL handle in compilation unit", GNU's
  RELOC_NATIVE_SUBR).  An object start of type 17 is refused as a vector
  outside the vector blocks.  reloc_at_from and Loader::fields, used only
  by the removed arms, are removed; NativeUnitState::set_fields is
  cfg(test) (the tests and the test copier use it).
- The late phase (native_comp::load_dumped_code, loader.rs
  load_dumped_unit) is unchanged: it sets field 2 (a new eq table) and
  field 0 (the resolved file) of the unit where the image holds it, and
  install_library sets the handle and data_imp_relocs there.

### A mapped unit is never swept, dropped, freed or unloaded: how checked

- adopt_image_vectors registers the image's vector blocks and large
  vectors with register_image_blocks, BlockOrigin::Mapped; sweep_vectors
  takes its blocks from sweep_blocks_of, which filters Mapped out
  (alloc.rs 2621), so it never reaches a mapped unit; cleanup_vector is
  called only from sweep_vectors (vectors.rs, the two call sites) and is
  the only drop_in_place of a NativeUnitState, whose Drop is the only
  collector path to unload (dlclose).  release_vector_block and
  free_large_vector are reached only from those sweep loops;
  unregister_block debug-asserts a mapped block is never given back.
- The image's bytes are never released: pdumper_load's
  ImageBytes::into_permanent forgets the mapping, and load_image (tests)
  copies into a permanent image as well.
- The one other path that closes a unit's library,
  close_native_units_for_runtime (NativeSharedState's Drop when a host
  editor with linked code ends), walks blocks_of (mapped blocks
  included) and unloads a unit whose current_thread_reloc points at the
  ending editor's thread cell: it closes the handle, frees no memory of
  the unit, and did the same to the rebuilt units of the image-region
  blocks before; it is Emaxx's teardown of an editor within a process,
  which GNU (whose process ends) has no counterpart of.  Unchanged.
- The library test's last assertion: with nothing holding the mapped
  unit, a collection leaves it a unit with its fields.  Before, a
  rebuilt unit was in an image-region block (BlockOrigin::Image), which
  sweep_vectors does sweep: an unreachable one was cleanup_vector'd,
  unloaded and its storage set free, where GNU never frees a dumped unit.

### Converted (T1)

- an_image_naming_the_former_native_subr_record_is_refused: it renamed
  the initial obarray's object start to DumpType::Record with second
  word 15 and asserted "unknown record kind 15"; type 17 is now the
  mapped unit's, so the image is refused as a vector outside the vector
  blocks, asserted for code 15 and for code 14 (the former unit record):
  one assertion, two, each able to fail (an object start of type 17
  accepted, or refused for another reason).
- No other library test counts a unit among the records or checks a
  rebuilt NativeUnitRef: the vectors tests
  (native_unit_allocation_has_actual_gnu_fields_..., native_unit_traces_
  seven_fields_...) are of heap units; primitives/tests.rs 7380
  (image.native_units non-empty when the image has native functions)
  holds as it was; native_units_and_functions_round_trip_through_the_image
  passes unchanged.

### Checks on e8d5e027 (gate)

- Library: pdumper 74 (with the two new), gc 60, alloc 80; native 434
  and image 79 each with only the known
  dump_emacs_portable_restores_context_... failure at `root group
  CodingSystemHashTable' (rounds 446-448); dump 111 likewise.  pdumper,
  native_unit and native_units_and_functions (80) plain and under
  EMAXX_GC_VERIFY=1.
- dump_emacs_portable_...: under the `dump' filter with
  --test-threads=1 it fails earlier, at line 7403 ("the image's objects
  counted as consing"), after the pdumper tests ran in the same process;
  the base (ade0f5fa, the fix stashed) fails the same way at the same
  line under the same filter, and alone it fails at 7432 (the known
  root group).  Not this round's (recorded below).
- cli_parity `dump' 14 passed (the new guard among them); the guard
  under EMAXX_GC_VERIFY=1.
- clippy `--all-targets --all-features -- -D warnings' and rustfmt
  clean.

## The criterion (round 446's tally, scratch, reverted)

census.patch (its symbols.rs hunk re-placed by hand before image_state,
as round 448 did) and census2.patch on e8d5e027, the loader's census
also printing the units native_units returns and the late relocations;
a gate build and its image (tools/build-image.sh, bin/r449census), not
committed (scratch/r449/census-r449.patch; git checkout after, the tree
clean):

- The dumper writes 1,647 symbol records, every one BUILTIN, interned2
  and std=true, and maps 16,354 symbols (round 448's figures, unchanged).
- At the load (EMAXX_CENSUS=1 `-Q --batch --eval nil', env -i): object
  starts Buffer 4, BuiltinSymbolCells 2, EmptyString 1, Frame 1, Marker
  12, Obarray 1, Overlay 4, Symbol 1,647, TextProperties 19, ZeroVector
  1: **no Record** (round 448: Record 87) and no object of the unit's
  type; native units mapped 87, late relocations 87; symbol_of_record
  finds each record (existing=true 1,647); present-builtin 1,649,
  unlisted 0.
- `NativeUnitRef::new' is called by native_comp/loader.rs 2018 (an .eln
  loaded at run time, comp.c's allocate_native_comp_unit),
  dispatch/comp.rs (native-elisp-load's candidate) and the tests; not by
  the loader (src/lisp/primitives/pdumper has no call but the test's).

The criterion holds: Record objects rebuilt 87 -> 0; the loader does not
call NativeUnitRef::new.

## The load (callgrind, `-Q --batch --eval nil', env -i; scratch/r449/cg)

bin/r449 = e8d5e027, bin/r449b = 70d4a7ae, bin/r449c = e86f7a16 (built
from the tree before that commit, the same diff).

| function | r448 | r449 | r449b | r449c |
|---|---|---|---|---|
| startup | 117,803,374 | 118,240,928 | 117,920,634 | 117,112,209 |
| pdumper_load | 84,180,484 | 84,609,578 | 84,287,824 | 83,490,143 |
| Loader::load | 50,538,195 | 50,973,636 | 50,651,827 | 49,854,153 |
| relocate_vectors | 12,200,150 | 12,321,797 | 12,321,797 | 11,871,557 |
| relocate_conses | 12,923,613 | (inlined) | 12,922,913 | 12,745,868 |
| relocate_symbols | 1,525,004 | 1,524,992 | 1,524,992 | 1,510,727 |
| construct | 6,528,132 | | 6,526,960 | 6,527,492 |

- e8d5e027 was +437,554: (1) relocate_vectors +121,647 (identical code,
  objdump): the 609 unit fields now relocated there (they were read by
  `fields', -31,752) and the 5,901 references of native subrs to their
  units, now RELOC_DUMP_TO_DUMP_LV of a vectorlike, which vector_checked
  validates in 19 instructions where an object's number took 6 (+13
  each; per-instruction counts, cg/instr.py); (2) with the records'
  arms gone, the compiler inlined relocate_conses into Loader::load and
  the inlined loop took an instruction more on most of its ~270,000
  iterations (+370,000; histograms cg/hist.py).  Removed: fields
  -31,752, rank_from -24,154 (reloc_at_from), try_allocate_vectorlike
  -10,332 and the units' allocations.
- 70d4a7ae: relocate_conses #[inline(never)] (as seek_reloc and
  reloc_value_slow): +117,260 left, relocate_vectors +121,647 and
  Loader::load's own loops +72,600 (codegen: its loops over the string
  and symbol blocks moved by -2..+3 instructions an iteration).
- e86f7a16: vector_checked tests the starts bitmap alone (an offset
  past the vectors finds no word or no bit; the end test and the
  bitmap index's second bound check go, the same images refused):
  every vectorlike relocation 4 instructions cheaper, startup -691,165
  against r448.  Checks: pdumper, native_units_and_functions, image_
  (97 passed, the known dump_emacs_portable_... at 7432); clippy, fmt.

## The collection (fn.py gc.el 4 12, PAD min, r448 against r449)

30,584,282.0 -> 30,605,438.6 a collection (+21,156.6): trace_pending
+23,343 (the units now marked in the dump's bitset, DUMP.mark, where
the rebuilt ones were marked in their image-region block's bitmap:
about 6,000 references a collection, each native subr's unit word and
comp-loaded-comp-units-h's values, about 4 instructions more each;
GNU's vector_marked_p of a dumped vector also takes pdumper_object_p
and pdumper_marked_p), mark +1,392, contains +3,132, the conservative
scan's functions -6,800.

## Probes (bin/r448 measured again in this session; bin/r449 = e8d5e027)

| probe | r448 | r449 | diff |
|---|---|---|---|
| native-funcall | 422.1 | 422.2 | +0.1 |
| native-apply | 422.1 | 422.2 | +0.1 |
| native-mapcar | 3,201.1 | 3,201.4 | +0.3 |
| mapcar-bc | 33,599.4 | 33,589.9 | -9.5 |
| interp-ignore | 3,031.9 | 3,032.8 | +0.9 |
| lex-rec | 45,895.8 | 45,904.6 | +8.8 |
| dyn-rec | 29,636.8 | 29,637.9 | +1.1 |
| apply-11 | 1,259.8 | 1,259.6 | -0.2 |
| callint | 1,119,472.8 | 1,120,628.1 | +1,155.3 |
| callint-p | 17,118.8 | 17,110.2 | -8.6 |
| string-match | 2,566.7 | 2,566.7 | +0.0 |
| killall | 33,821.8 | 33,821.4 | -0.4 |
| replace-match | 30,973.7 | 30,981.5 | +7.8 |
| upcase-unibyte | 7,928.4 | 7,932.3 | +3.9 |
| startup | 117,805,085 | 118,247,508 | +442,423 |
| getnil | 431.7 | 431.7 | +0.0 |
| plistnil | 299.7 | 299.6 | -0.1 |
| get | 174.7 | 174.7 | +0.0 |
| symname-nil | 96.7 | 96.7 | +0.0 |
| make-symbol | 1,182.3 | 1,182.8 | +0.5 |
| intern-new | 3,721.0 | 3,721.4 | +0.4 |
| priv-intern | 3,172.0 | 3,172.2 | +0.2 |

The later commits change only the load (startup above); the probes were
not run again on e86f7a16.  fn.py, PAD min, r448 against r449b:
- lex-rec +22.8: trace_pending +11.7 (the collection's +21,157 at
  about 0.0005 collections a unit), mem_find +5.2 and conservative
  scan +4.1 (round 448 saw these swing +-110 with the environment).
- callint +788.6: StandardBuckets::lookup +212.0,
  find_interned_in_buckets +170.0, text_key +82.0 (interning walks
  longer chains: the initial obarray's chain order follows the image's
  symbol order, which changed with the dump order now that units are
  vectors, not object starts; R17a8 dumps the obarray), mem_find
  +211.8 and the conservative scan +201.6, trace_pending +126.2 (the
  collection, 0.005 a unit).

**The common condition does not hold yet**: lex-rec (+8.8), callint
(+1,155.3), replace-match (+7.8), upcase-unibyte (+3.9), mapcar-bc is
lower; startup now holds (-691,165 on e86f7a16).

## Status at hand-back (context at about 60%)

Commits: c9cfef40 (cli_parity guard), ade0f5fa (library test, fails on
the base), e8d5e027 (units mapped), 70d4a7ae (relocate_conses out of
line), e86f7a16 (bitmap-only vector start test).  The stage's text and
criterion hold (Record 87 -> 0, the loader never calls
NativeUnitRef::new, units never swept).  Left, in order:
1. Probes on e86f7a16 (probes.sh, runprobes.sh, r448 again in the same
   session), and fn.py in a second environment (PAD 1000) for lex-rec,
   callint, replace-match and upcase-unibyte, to separate the
   conservative scan's and the obarray order's swings (layout or image
   order) from the collector's +21,157 a collection.
2. The collector's +21,157 a collection is the price of the dump's
   bitset for about 6,000 unit references (GNU's pdumper_marked_p for
   its dumped units): at 0.0005 and 0.005 collections a unit it is
   about +10.6 on lex-rec and +106 on callint, above the condition's 2
   and 50 by itself.  Options (the owner's): accept it as GNU's price
   (as round 447's option 1 was framed); or an offset in GNU's form in
   the collector (none found yet: the mark order was tried in round 447
   and was dearer; the region test inside DUMP.mark is also what picks
   the one-image fast path, so it is not simply redundant).
3. The full validation (gate) at landing; native_comp_identity was not
   run (about eight minutes; it compiles no image).

## Found, not this round's

- dump_emacs_portable_restores_context_... fails at tests.rs 7403 ("the
  image's objects counted as consing") when the pdumper tests run
  before it in the same process (`dump' filter, --test-threads=1), on
  the base as well; alone it fails at 7432 (the known root group).
- GNU's dump_native_comp_unit sets the live unit's data_fdoc_v to nil
  (`comp_u->data_fdoc_v = Qnil', a side effect on the dumping session);
  Emaxx nils only the dumped word.
- After -Q, comp-loaded-comp-units-h has 184 entries in GNU and 174 in
  Emaxx.
- callint's interning cost follows the initial obarray's chain order,
  which follows the image's symbol order (R17a8's).

# Part 2: the stage's cost

From e86f7a16.  Release builds: bin/r449d = e86f7a16 committed (the
same binary as r449c), r449e = the first fix's tree, r449f/r449g = the
second's (r449g built from the commit, identical to r449f).  Scratch:
scratch/r449/p2/.

## 1. Measured on r449d (bin/r448 measured again in this session)

probes.sh, base label r448-s449b, head r449d:

| probe | r448 | r449d | diff |
|---|---|---|---|
| native-funcall | 422.2 | 422.1 | -0.1 |
| native-apply | 422.1 | 422.2 | +0.1 |
| native-mapcar | 3,201.0 | 3,201.4 | +0.4 |
| mapcar-bc | 33,585.3 | 33,593.0 | +7.7 |
| interp-ignore | 3,031.8 | 3,032.5 | +0.7 |
| lex-rec | 45,915.7 | 45,879.6 | -36.1 |
| dyn-rec | 29,637.2 | 29,637.1 | -0.1 |
| apply-11 | 1,259.7 | 1,259.7 | +0.0 |
| callint | 1,119,914.6 | 1,119,828.5 | -86.1 |
| callint-p | 17,108.1 | 17,079.6 | -28.5 |
| string-match | 2,566.6 | 2,566.6 | +0.0 |
| killall | 33,821.5 | 33,820.5 | -1.0 |
| replace-match | 30,973.3 | 30,980.4 | +7.1 |
| upcase-unibyte | 7,928.3 | 7,952.3 | +24.0 |
| startup | 117,805,208 | 117,115,615 | -689,593 |

fn.py, r448 against r449d (scratch/r449/p2/fn-d-*.txt):
- upcase-unibyte +24.1 (min), +23.9 (1000): op_in_place +20.0 in
  both, everything else under 2.3.  op_in_place's code is the same
  (fncmp.py: every instruction equal, addresses normalized, but one
  call target's closure number); per instruction (instrdiff.py) the
  extra 20 are one more turn a unit of the probe loop of dispatch's
  name_facts table: 256 slots, a Fibonacci hash of the name text's
  address in the binary's read-only data (0x250c70 in r449d), linear
  probing.  Whether that name collides depends on where the linker
  put the texts: layout.
- replace-match +6.9 / +8.7: trace_pending +5.8 in both (the
  collection), the rest under 1.
- mapcar-bc +6.3 / +7.9: no function above 1.6 at min; at 1000
  hashbrown's insert +6.1 from a negative base figure (run noise);
  layout.
- lex-rec +21.0 / -95.1: trace_pending +11.5 / +9.8 (the collection),
  mem_find and the conservative scan +8.0 / -85.7.
- callint -467.9 / +376.7: mem_find and the conservative scan -336.9 /
  +493.6, trace_pending +112.9 / +130.4, StandardBuckets::lookup
  +121.7 / -49.0, find_interned_in_buckets +85.9 / -42.1.

So the collection's +21,157 is the one cost by function that is not
layout; the conservative scan and the interning (below, section 3)
swing both ways with the environment.

## 2. The collector

### The per-reference path (callgrind --dump-instr=yes, gc.el 4 and 12)

trace_pending is 26,807,889 a collection on r449d (r448 26,784,546),
one function of 47 KB with every mark inlined.  Per collection
(differences of the two runs over 8; scratch p2/gcprof, instr.py,
blocks.py): 1,113,987 tag dispatches (each reference and each pop),
131,652 vector references reaching the block's dumped flag, 153,329
cons references reaching the cons block's flag, 153,172 symbol
references past nil, t and unbound, 490,765 bitset marks of which
487,903 are the dump's, 255,733 objects newly marked, 202,071 pops at
the main loop.  So round 447's "about 935,000 references at about 28
instructions" holds in order (26.8M over the dispatches is 24 an
event); and nearly every mark is now the dump's.

Against alloc.c's process_mark_stack (7176-7495) and fns.c's
sweep_weak_table, the path does two things GNU's does not:

1. It records each new mark in a flag (`reached': a load of the flag's
   address and a byte store, 255,733 times) for the weak tables' fixed
   point to ask whether anything was marked.  GNU's process_mark_stack
   records nothing; sweep_weak_table (fns.c 5309-5319) asks
   survives_gc_p of a kept entry's key and value first, marks those not
   known to survive and says so.  The two answers agree: a key or value
   not known to survive is marked by its mark; a mark that marks
   anything marks the key or value it starts from (the pending list is
   empty between roots, so a marked object's graph is marked, weak
   tables apart, which the same pass's list takes).
2. A vector's mark read the header first (the kind, to leave a static
   DEFUN subr alone), then computed the size (a large vector or one of
   a block; a bool vector's from its length word), then the block's
   dumped flag, and only then took the dump's mark: 42 instructions
   for a mapped vector already marked.  GNU's vector_marked_p and
   set_vector_marked (4260-4285) ask pdumper_object_p first, by the
   address, and process_mark_stack tests vector_marked_p before it
   reads the type (7268-7273).  100,698 of the 131,652 were the
   standard category table's category sets (bool vectors, each
   sub-char-table's slots naming one), the rest the image's other
   vectors.

### The fixes

- 2c56f00f (fns.c: a weak entry is marked when it was not known to
  survive): `reached' removed; mark, mark_env and trace_pending return
  nothing; the fixed point asks survives_gc_p (contains) before it
  marks, as sweep_weak_table.  fn.py gc.el 4 12, PAD min, r449d against
  r449e: 30,608,834.5 -> 29,896,568.4 (-712,266.1): trace_pending
  -663,714, mark -42,736.  Guard: the existing fixed-point test
  (native_gc_weak_tables_reach_a_fixed_point_before_sweeping, the
  case alloc.c's comment names: an earlier table revisited after a
  later one finds a live key) and the 13 `weak' tests, plain and
  under EMAXX_GC_VERIFY=1.
- 2d0a1cfe (alloc.c: a vector's mark asks pdumper_object_p before its
  header): VectorHeader::mark_bit asks DUMP.contains first; then the
  empty vector and a static subr (no Lisp or rest words,
  subr_is_allocated's test) are Pure (never marked, counted live, as
  mark_object's PVEC_SUBR and survives_gc_p take a static subr); then
  heap_mark_bit (the size, the large vector's header or the block's
  bitmap), which the sweep's is_marked calls alone, as sweep_vectors
  reads XVECTOR_MARKED_P without pdumper_object_p.  mark_object and
  contains send Kind::BuiltinFunc to the vector arm, so the compiler
  drops the header read before the dump's test.  A mapped block met
  by heap_mark_bit is a debug assertion (the dumped flag's one reader
  now).  r449e against r449f: 29,894,593.8 -> 27,888,339.9
  (-2,006,253.9): trace_pending -2,105,724, contains -12,513, mark
  +114,465 (LispReachability::mark saves two more registers on each
  of its 28,720 entries a collection: codegen of the larger inlined
  path).  No new test: the decision is the same for every vector
  (mapped iff in a region: adopt_image_vectors' blocks and large
  vectors lie in the hot section DUMP.register entered, as the old
  large-vector arm already relied on); EMAXX_GC_VERIFY=1 checks every
  marked cons's vectorlike referents are marked, and gc, alloc,
  pdumper, obarray, vectors, weak and native_unit pass under it.

The collection, r448 against the head (fn.py gc.el 4 12, PAD min):
30,584,232.5 -> 27,888,253.6 (-2,695,978.9, -8.8%); trace_pending
26,784,546 -> 24,038,451.

### Looked at, not done

- cons_marked_p's order (pdumper_object_p first): with DUMP.contains
  (the bounds, the region list and its length, about 10 instructions)
  it is no cheaper than the cons block's flag (8) for a mapped cons.
- symbol_marked_p's order: the cell's DUMPED_CELL bit is cheaper than
  the range for the 35% of symbol references that are lispsym's or
  the heap's, dearer by 3 for a mapped one; mixed.
- process_mark_stack's car (7464-7467: the car taken at once, not
  pushed): Emaxx pushes a newly marked car and pops it next; not tried,
  the target being met.

## 3. callint's interning

- Code: StandardBuckets::lookup, SymbolName::find_interned_in_buckets
  and text_key are the same in r448 and r449d, instruction for
  instruction with addresses normalized (fncmp.py; mem_find too).
- Counts (instrdiff.py: callgrind --dump-instr=yes, callint 200 and
  600, per unit by offset in the function; working directory p2/idw):
  at PAD min lookup is entered 10.51 times a unit on r448 and 20.00 on
  r449d (1,102.2 and 2,170.5 instructions a unit); the extra entries
  take the hashing path (offsets 0x0-0xed) and none of the rest of the
  function's instructions changes count.  At PAD 1000 both read
  1,045.0, the same calls.  fn.py's runs, in other working directories
  (fnw-callint-*), read +121.7 at min and -49.0 at 1000.
- So in these counts what differs is how often find_interned reaches
  the buckets, not how far a lookup walks: find_interned asks
  AddressNames first (types/symbols.rs 34), a direct-mapped table of
  4,096 slots keyed by a text's address and length, and a name whose
  slot another hot text holds misses every time.  Which texts collide
  depends on where the binary and the heap put them, so the count
  moves with the binary and with the environment (PAD, the working
  directory).  The first part's account (the chains follow the
  image's symbol order) is not what these counts show: the chain
  steps of a lookup are the same; the number of lookups is not.  GNU's
  intern goes to oblookup every time (no such table); R17a8 dumps the
  initial obarray; neither is this round's.
- The collector's saving covers callint by a wide margin (section 4):
  no remainder to report.

## 4. The head (2d0a1cfe, bin/r449g) against bin/r448

probes.sh (base r448-s449b, measured in this session) and
runprobes.sh (base extra-r448b):

| probe | r448 | r449g | diff |
|---|---|---|---|
| native-funcall | 422.2 | 422.2 | +0.0 |
| native-apply | 422.1 | 422.1 | +0.0 |
| native-mapcar | 3,201.0 | 3,126.3 | -74.7 |
| mapcar-bc | 33,585.3 | 33,597.1 | +11.8 |
| interp-ignore | 3,031.8 | 2,964.6 | -67.2 |
| lex-rec | 45,915.7 | 44,521.3 | -1,394.4 |
| dyn-rec | 29,637.2 | 29,637.7 | +0.5 |
| apply-11 | 1,259.7 | 1,259.7 | +0.0 |
| callint | 1,119,914.6 | 1,106,057.7 | -13,856.9 |
| callint-p | 17,108.1 | 16,401.2 | -706.9 |
| string-match | 2,566.6 | 2,566.7 | +0.1 |
| killall | 33,821.5 | 33,821.1 | -0.4 |
| replace-match | 30,973.3 | 30,288.2 | -685.1 |
| upcase-unibyte | 7,928.3 | 7,675.2 | -253.1 |
| startup | 117,805,208 | 117,129,414 | -675,794 |
| getnil | 431.7 | 431.7 | +0.0 |
| plistnil | 299.7 | 299.7 | +0.0 |
| get | 174.6 | 174.7 | +0.1 |
| symname-nil | 96.7 | 96.7 | +0.0 |
| make-symbol | 1,182.2 | 1,113.3 | -68.9 |
| intern-new | 3,721.1 | 3,654.0 | -67.1 |
| priv-intern | 3,171.9 | 3,102.7 | -69.2 |

mapcar-bc, the one probe above 2, by function (fn.py, r448 against
r449g): -4.5 at PAD min, -8.3 at 1000; no function rises by more
than 2.9 (pdumper_load at min, from a negative base figure; -2.7 at
1000): layout and run noise.  The collection, PAD min:
30,584,232.5 -> 27,888,253.6.  **The common condition holds**: no
probe dearer by function, startup below the base.

## Checks (gate profile, on the tree of 2d0a1cfe)

Library, plain and under EMAXX_GC_VERIFY=1, all passed: weak 13, gc
60, alloc 80, pdumper 74 (the round's two library tests among them),
obarray 43, vectors 53, native_unit 6.  cli_parity `dump' 14 passed
(the round's guard among them), plain and under EMAXX_GC_VERIFY=1.
clippy `--all-targets --all-features -- -D warnings' and rustfmt
clean.  native_comp_identity and the full gate were not run (landing).

## Found, not this round's

- GNU dumps bool vectors cold (pdumper.c 3166: `cold = BOOL_VECTOR_P
  (object) || FLOATP (object)'), and vector_marked_p answers true for
  one without a mark (pdumper_cold_object_p); Emaxx maps them in the
  hot vector blocks and marks them in the bitset (100,700 references
  a collection to the category sets).  So a dumped bool vector nothing
  else holds survives a weak table's sweep in GNU and not here.
- dispatch's name_facts table (256 slots, keyed by a hash of the name
  text's address in the binary) and AddressNames (4,096 slots, keyed
  by a text's address) make op_in_place's and the interning's costs
  move with the binary's layout and the environment.
- LispReachability::mark is entered 28,720 times a collection (the
  roots, mostly symbols) and now saves two more registers on each.

## Status at hand-back

Commits of part 2: 2c56f00f (the weak entry's survives_gc_p, -712,266
a collection), 2d0a1cfe (the dump asked first, -2,006,254).  The
collection is 2,695,979 below r448's; the common condition holds (no
probe dearer by function; startup -675,794).  R17a3: the criterion
held after part 1 and the cost now holds; complete as the plan states
it.  Left: the full gate at landing; native_comp_identity (not run in
either part).
