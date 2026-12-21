# Round 448: the mirrors plan's stage R17a2, uninterned, private-obarray and watched symbols mapped (M2, A4.1)

Worktree /home/user/emaxx-r448, branch wip/r448, from 268c72c4 (round 447
landed).  Plan: docs/plans/mirrors-registries.md R17 (the census, the
decision, R17a2), §4 T1-T3.  GNU: /home/user/emacs (636f166c).  Base
release: bin/r447f.  Scratch: scratch/r448/.

## GNU (current lines)

- pdumper.c 2449 dump_symbol: DUMP_FIELD_COPY of redirect, trapped_write,
  interned, declared_special, pinned; name, val.value (or val.alias by
  dump_field_lv_rawptr), function, plist by dump_field_lv; `next' by
  dump_field_lv_rawptr (WEIGHT_STRONG) for every symbol.
- pdumper.c 2775 dump_obarray: START_DUMP_PVEC, count and size_bits
  copied, `buckets' a fixup later, then dump_remember_fixup_ptr_raw of the
  buckets to dump_obarray_buckets (2752): 2^size_bits Lisp words, each
  dump_field_lv WEIGHT_STRONG, aligned.
- alloc.c 824 xfree: `if (pdumper_object_p (block)) return;', so
  grow_obarray (lread.c 5300) and Fobarray_clear (5372) of a dumped
  obarray leave its dumped buckets (hash_table_free_bytes still tallies
  their bytes) and allocate new ones; cleanup_vector (alloc.c 3459) never
  sees a dumped obarray (dumped objects are not swept).
- alloc.c 7330-7335 mark_object's PVEC_OBARRAY: set_vector_marked, then
  the bucket words pushed; a dumped obarray's mark is the dump's bitset.
- data.c Fadd_variable_watcher: trapped_write in the header, the watchers
  in the `watchers' property (Fput).

## The tests (before any change)

Three cli_parity guards (6cc07050), each a session dumped and loaded by
GNU's binary and by Emaxx's (dump_and_probe), scratch/r448/gnu/run.sh for
the hand runs:

- a_private_obarray_s_chains_answer_as_gnu_s_after_a_dump_and_a_load:
  (obarray-make) with zz-s1 zz-s0 zz-s4 "" zz-s5 zz-s15 zz-s18 (bucket 4
  of 8 chains zz-s18 zz-s15 zz-s4 zz-s1; bucket 0 zz-s5 then the empty
  name), each with a plist; after the load: buckets, intern-soft of each,
  unintern from the middle (zz-s4) and the head (zz-s18), mapatoms, growth
  to 16 buckets, obarray-clear, a collection between.  GNU:
  ("#<obarray n=7>" ((zz-s5 ##) (zz-s0) nil nil (zz-s18 zz-s15 zz-s4 zz-s1) nil nil nil) ... ("zz-new")),
  scratch/r448/gnu/gnu-ob.out; r447f the same (cmp).
- an_uninterned_symbol_answers_as_gnu_s_after_a_dump_and_a_load: value
  10, function, plist, an uninterned alias and an interned alias of it, a
  watched uninterned symbol (set, makunbound, removed, a watcher added to
  the base after the load and a set through the interned alias).  GNU:
  ((10 11 12 "zz-u" nil (zz-p 12)) (10 t 10 t nil 13 14) ((zz-watch) (watchers (zz-watch)) (("zz-uw" 21 set nil) ("zz-uw" nil makunbound nil))) (nil nil 22) ((("zz-u" 15 set nil) ("zz-u" 16 set nil)) 16 (zz-watch) (zz-p 12 watchers (zz-watch))));
  r447f the same.
- a_watched_symbol_answers_as_gnu_s_after_a_dump_and_a_load: a defvar'd
  watched symbol with a plist and a watched private symbol; set, let,
  makunbound, defvaralias and a set through it, removal, a new watcher.
  GNU: (((zz-watch) (watchers (zz-watch) zz-p 2) t 1 (zz-watch) 30 t) (("zz-w" 2 set nil) ("zz-w" 3 let nil) ("zz-w" 2 unlet nil) ("zz-pw" 31 set nil) ("zz-w" nil makunbound nil) ("zz-w" nil let nil) ("zz-w" 4 set nil)) (nil nil nil 5 32 (watchers nil zz-p 2)) (("zz-w" 6 set nil)));
  r447f the same.

All three pass on the base, plain and under EMAXX_GC_VERIFY=1: guards.

One library test that fails on the base (4084ea1e),
uninterned_private_and_watched_symbols_are_cells_of_the_image: a whole
image holding an uninterned symbol, zz-s1 and zz-s4 of one bucket of a
private obarray, a watched defvar'd symbol and the obarray; after the
load each symbol is DUMP.contains with its `interned', zz-s4's `next' is
zz-s1, the watched one TRAPPED_WRITE, and the obarray and its buckets
(a cfg(test) accessor, buckets_address) are the image's.  The base
fails at its first assertion (slot 0, the uninterned symbol, is a record
the loader rebuilds).

## Part (a): the symbols mapped (f055536d)

- `SymbolCell::image_state' (alloc/symbols.rs) refuses only BUILTIN and
  the C variable bits (C_SLOT, FORWARD, KBOARD_FORWARD, STORE_EFFECT,
  BUFFER_SLOT, STORE_CONVERTS); TRAPPED_WRITE stays in the mapped state
  (a header bit, dump_symbol's DUMP_FIELD_COPY of trapped_write; the
  watchers are the `watchers' property, data.c Fadd_variable_watcher),
  and an uninterned symbol is admitted.
- `mapped_symbol_state' (context.rs) asks the initial obarray
  (standard_obarray_contains_object) only when the header says
  SYMBOL_INTERNED_IN_INITIAL_OBARRAY; the separate trapped-write refusal
  is gone.  A name that is the process's empty string still makes a
  record (it is not a string of the blocks).
- `image_cell_words' writes `interned' in the bits byte beside
  DUMPED_CELL and takes the next word; dump_symbol_cell writes a private
  symbol's `next' with field_lv_rawptr_symbol (WEIGHT_STRONG, as GNU's
  dump_field_lv_rawptr): RELOC_DUMP_TO_DUMP_PTR_RAW to a mapped cell,
  DumpToDumpObjectPtrRaw to a record's symbol (the empty-named private
  symbol of the guard).  Initial-obarray and uninterned symbols write 0
  (the loader files the first; the record path also dropped an
  uninterned symbol's stale next, kept).
- The loader: `field' admits word 40; relocate_symbols relocates value,
  function, plist and next, next by the raw-pointer path the alias took
  (alias_target renamed symbol_ptr_target); adopt_symbol_blocks files
  only the cells whose header says the initial obarray.

Converted (T1: each assertion kept and able to fail):
- image_round_trips_sharing_cycles_...: `gensyms == 1' (records) ->
  `== 0', plus the two references one word, and that word an uninterned
  cell of the image (DUMP.contains).
- image_records_symbol_cells_from_the_interpreter: the watched
  zz-dump-plain was `record(...)' with value 7, FLAG_TRAPPED_WRITE and
  its plist; now `mapped(2, ...)' with the cell's value 7,
  is_trapped_write and the cell's plist (three assertions, three).
- load_uninterned_symbol (a_rebuilt_symbol_s_block_is_swept_...): the
  symbol is `(make-symbol "")', the uninterned symbol the load still
  rebuilds (its name is the process's empty string); every assertion
  unchanged but the name read back, "" for "rebuilt".

Checks (gate): pdumper 73 (72 and the maps test failing at its obarray
assertion before part (b)), image, dump, obarray 43, watch, symbol:
only the known failures (dump_emacs_portable_restores_context_... at
`root group CodingSystemHashTable', coding_types_and_eol_types_...).

## Part (b): a private obarray mapped with its buckets

- obarray.rs: LispObarray #[repr(C)] (lisp.h's order, asserted:
  buckets 0, size_bits 8, count 12), PAYLOAD_WORDS 2, BUCKETS_WORD 1,
  `image_words' (buckets 0, size_bits and count copied), `free_buckets'
  (xfree's pdumper_object_p test: DUMP.contains) used by `reset' (grow,
  clear) and Drop, `mapped_buckets_are_valid' (each bucket a symbol or
  the fixnum 0); `restore' is the test copier's alone now (cfg(test)).
- dump_obarray: a private obarray is dump_vectorlike_cell (its header,
  then the two words) and its 2^bits bucket words an object of the hot
  section after it (field_lv WEIGHT_STRONG each), its buckets word a
  remember_fixup_ptr_raw to them, as dump_hash_table points at its
  contents; a reference to it is DumpToDumpVectorlike.  The initial
  obarray is unchanged (an object start, R17a8's).
- Loader: image_vector_shape admits PVEC_OBARRAY (15) with traced 0 and
  rest 2, its relocations counted from its header; relocate_vectors'
  obarray_word takes only the buckets word as a PTR_RAW into the image;
  relocate_obarrays, after relocate_symbols, checks the buckets lie in
  the hot section before the cons blocks and relocates their words in
  place, then checks each.  A private obarray object start is refused;
  phase 3's restore of private obarrays is gone.
- Converted: the two refusal tests that renamed a private obarray's
  object start (an_image_naming_the_former_native_subr_record_...,
  an_image_naming_a_frozen_hash_table_record_...) rename the initial
  obarray's (RootSlot::Obarray), the one obarray still an object start;
  their assertions unchanged.

Checks of part (b) (gate): pdumper 73 (the maps test now passes), gc
60, alloc 80, obarray 43, watch 21, image 79 and dump 111 with the known
dump_emacs_portable_... failure (`root group CodingSystemHashTable'),
symbol 273 with the known coding_types_and_eol_types_...; pdumper 73
and obarray 43 under EMAXX_GC_VERIFY=1; cli_parity `dump' 13 (the three
guards, round 446's two, the alias, nil/t, buffers ...) plain and under
EMAXX_GC_VERIFY=1.  clippy `--all-targets --all-features -D warnings'
(one `match' made an `if' in Loader::load's phase 3, whose other arm
went) and rustfmt clean.

## The criterion (round 446's tally, scratch, reverted)

census.patch (its symbols.rs hunk re-placed by hand: image_state moved)
and census2.patch on 5f05825b, the loader's census line also printing
the mapped obarrays; a gate build and its image (tools/build-image.sh,
bin/r448census), not committed (git checkout after):

- The dumper writes **1,647 symbol records, every one interned2
  (SYMBOL_INTERNED_IN_INITIAL_OBARRAY), std=true, BUILTIN** (0 without
  BUILTIN; 23 of them TRAPPED_WRITE, watched C variables, BUILTIN
  first), and maps **16,354** symbols (round 447: 1,818 records = 1,647
  + 167 private + 4 uninterned, 16,183 mapped; 16,183 + 171 = 16,354).
- At the load (EMAXX_CENSUS=1 `-Q --batch --eval nil'): object starts
  Symbol 1,647, **Obarray 1** (round 447: 24), Record 87, Buffer 4,
  Marker 12, Overlay 4, TextProperties 19, Frame 1; mapped obarrays 23;
  symbol_of_record finds each record (existing=true 1,647, false 0);
  present-builtin 1,649, unlisted 0.

The criterion holds: 1,647 records, all of the initial obarray; the
rebuilt obarrays 24 -> 1.

## The load: a third vector kind made every relocation dearer (6bd26443)

The first release build (bin/r448a, 5f05825b) read startup 118,880,812
against r447f's 118,412,254 (+468,558), above the base.  By function
(startcg.sh, cg/r447f against cg/r448): relocate_vectors self
+516,587, relocate_symbols +78,398, pdumper_load self +59,524,
relocate_obarrays +12,204 (new); lower: Loader::load -41,267,
adopt_vectors' closure -38,727, set_c_slot -28,026, install_symbol
-22,878, value_at -19,267, standard_hash_entry -14,208, fields
-10,819, symbol_of_record -7,184, image_vector_shape -6,905 (the 171
records and 23 obarrays the loader no longer makes).

relocate_vectors (objdump of both): the match on the vector's kind
compared 14 and 18 before the Lisp word's path; with the Obarray arm it
compared 14, 15 and 18 and an alignment nop came before the third: +3
instructions on each of about 172,000 relocations of the vector blocks.
GNU's dump_do_dump_relocation dispatches on the relocation type alone;
Emaxx asks the vector's kind only to check the raw words of a native
subr, a hash table and now an obarray.  So the adoption keeps the kind
for those three and Normal for every other vector (whose relocated
words are all Lisp objects, the old default arm), and the loop tests
`tag == Normal' once: no behaviour changes, and the Lisp path is one
compare where it was two.  relocate_symbols: the first form tested
`word == NAME' and then `word == NEXT' on every value/function/plist
relocation; the next word is now handled in the out-of-range branch
(a #[cold] relocate_next_symbol), so only the names' relocations pay
one compare.

pdumper_load self +59K (both forms) is install_image, inlined: it looks
up each of the 17,832 names of the initial obarray's list in its
records map (IdentityHasher); with 1,647 records the table has 2,048
buckets (1,818 had 4,096), so the ~16,000 misses probe a denser table,
about 3.6 instructions each.  Not this stage's to change (R17a8 deletes
the list); recorded below.

### The load's figures (callgrind, `-Q --batch --eval nil', env -i)

bin/r448 is 6bd26443's code (built from 5f05825b plus the uncommitted
load.rs of 6bd26443, `git status' 1; bin/r448a is 5f05825b's).

| function | r447f | r448 |
|---|---|---|
| startup total | 118,415,126 | 117,801,051 |
| pdumper_load | 84,793,199 | 84,179,301 |
| Loader::load | 51,154,393 | 50,536,179 |
| relocate_vectors | 12,728,148 | 12,200,150 |
| relocate_symbols | 1,490,736 | 1,525,004 |
| relocate_obarrays | - | 12,204 |
| install_symbol | 683,700 | 629,794 |
| symbol_of_record (self) | 46,712 | 39,528 |
| SymbolName::file_image | 2,739,220 | 2,739,219 |
| Interpreter::construct | 6,527,206 | 6,529,295 |
| load_dumped_code | 20,745,942 | 20,748,849 |

pdumper_load -613,898: the stage's own part about -86,000 (the records
and obarrays not made, about -190,000; less relocate_symbols +34,268,
relocate_obarrays +12,204 and install_image's map +59,000), and
relocate_vectors' one test -527,998.  The plan said about 0.1M.

## The collection (fn.py gc.el 4 12, PAD min, r447f against r448)

30,584,563.6 -> 30,585,883.2 a collection (+1,319.6): trace_pending
+1,917 (the 171 symbols now mapped, marked in the dump's bitset as
round 447 measured, about 12 instructions a reference), the conservative
scan's functions (live_small_vector_holding +1,834,
collect_below_stack_top -1,715, mem_find -531, conservative_values
-525), nothing else beyond 300.  A mapped private obarray keeps
mark_object's PVEC_OBARRAY path: its mark is the dump's bitset (as any
mapped vector's) and its trace pushes each bucket word (Kind::Obarray's
each_bucket, eval.rs), the words now read where the image holds them.

## Probes (r447f measured again in this session; unit.py)

| probe | r447f | r448 | diff |
|---|---|---|---|
| native-funcall | 422.1 | 422.2 | +0.1 |
| native-apply | 422.1 | 422.1 | +0.0 |
| native-mapcar | 3,200.8 | 3,201.1 | +0.3 |
| mapcar-bc | 33,590.9 | 33,593.7 | +2.8 |
| interp-ignore | 3,031.9 | 3,031.9 | +0.0 |
| lex-rec | 45,854.5 | 45,862.5 | +8.0 |
| dyn-rec | 29,637.1 | 29,637.6 | +0.5 |
| apply-11 | 1,259.7 | 1,259.6 | -0.1 |
| callint | 1,119,767.5 | 1,119,756.9 | -10.6 |
| callint-p | 17,094.8 | 17,094.9 | +0.1 |
| string-match | 2,566.6 | 2,566.7 | +0.1 |
| killall | 33,820.6 | 33,821.1 | +0.5 |
| replace-match | 31,037.8 | 30,973.8 | -64.0 |
| upcase-unibyte | 7,928.3 | 7,928.6 | +0.3 |
| startup (probes.sh) | 118,412,254 | 117,806,998 | -605,256 |
| getnil | 431.7 | 431.7 | +0.0 |
| plistnil | 299.7 | 299.7 | +0.0 |
| get | 174.7 | 174.7 | +0.0 |
| symname-nil | 96.7 | 96.7 | +0.0 |
| make-symbol | 1,186.5 | 1,182.4 | -4.1 |
| intern-new | 3,719.4 | 3,721.1 | +1.7 |
| priv-intern | 3,175.2 | 3,171.8 | -3.4 |

Two above the base by more than 2, settled by fn.py (r447f against
r448):
- mapcar-bc: PAD min 33,587.8 -> 33,585.2 (-2.6), PAD 1000 33,595.3 ->
  33,589.7 (-5.5); no function above +2.2 (pdumper_load's share of the
  two loop counts, -2.3 in the other pad).  Not dearer.
- lex-rec: PAD min -2.6 (no function above +1.1); PAD 1000 +33.2 (mem_find
  +17.5, conservative_values' closure +15.5); PAD 500 -108.5 (mem_find
  -43.5, conservative_values -40.1); PAD 2000 +108.3 (mem_find +47.4,
  conservative_values +42.2).  The conservative stack scan's two
  functions swing both ways with the environment's size (the stack words
  it meets), every other function within 1.5: layout.  0.0005
  collections a unit (round 447).

The first form's probes (bin/r448a, m2/probes/r448a.txt) read callint
+745.8 and startup +468,558; not used.

**The common condition holds** on 6bd26443: none dearer by more than 2
but mapcar-bc and lex-rec, which fn.py shows are not; callint -10.6;
startup 605,256 lower.

## Final checks (6bd26443, gate)

pdumper 73 plain and under EMAXX_GC_VERIFY=1; cli_parity `dump' 13
plain and under EMAXX_GC_VERIFY=1; the maps test under
EMAXX_GC_VERIFY=1; obarray 43, gc 60, alloc 80; image 79 with the
known dump_emacs_portable_... failure (`root group
CodingSystemHashTable', as rounds 446-447 recorded on this container).
On 5f05825b also dump 111 and symbol 273 with the known
coding_types_and_eol_types_... failure, watch 21, obarray 43 under
EMAXX_GC_VERIFY=1.  clippy `--all-targets --all-features -- -D warnings'
and rustfmt clean on 6bd26443.  T1: against 268c72c4, 4 #[test] added,
none removed; assert! +11 -0, assert_eq! +11 -3 (the three restated
above: gensyms 1 -> 0; the watched record's value and trapped-write
flag read from the mapped cell, the second an assert! now), assert_ne!
unchanged.  T2: no Interpreter field added or removed.  T3: the dump
format changes (a private obarray a vector, the mapped header's
`interned' and `next'); the fingerprint refuses an older image.  No
#[allow]/#[expect]; restore() gated #[cfg(test)] (the test copier's
alone now).

## Status: R17a2 complete

Commits: 6cc07050 (three cli_parity guards), 4084ea1e (the maps test,
failing on the base), f055536d (the symbols mapped, three tests
converted), 5f05825b (private obarrays mapped with their buckets, two
tests converted), 6bd26443 (the relocation's vector kind tested only
for the three kinds with raw words).  The stage's text holds:
image_state admits uninterned and TRAPPED_WRITE symbols;
mapped_symbol_state asks the initial obarray only for
SYMBOL_INTERNED_IN_INITIAL_OBARRAY; the mapped header carries
`interned'; a private symbol's `next' is a relocated raw pointer;
adopt_symbol_blocks files only the initial obarray's cells; a private
obarray's buckets are dumped and taken where they lie, never freed.  No
construct change.  Criterion: 1,647 records, all of the initial
obarray; rebuilt obarrays 24 -> 1.  The common condition holds.

## Found, not this round's

- install_image looks up every name of the initial obarray's list
  (17,832) in its records map, though 16,185 of them are mapped cells,
  never records; with fewer records the map's misses cost about 59,000
  more at startup (R17a8 deletes the list).
- A symbol named by the process's empty string is still a record (the
  empty string is not a string of the image's blocks, where GNU dumps
  empty_multibyte_string); R17a7's "records nil's and t's alone" needs
  it mapped.
- The conservative stack scan (mem_find, conservative_values) moves
  lex-rec by +-110 a unit with the environment's size alone.

## Landing (the landing side)

Review: no finding in the round (scratch/r448/review/); three items
outside it, recorded in the handover's "Found after the scope lock
(round 448)".  Gate r448 on 6bd26443: grouped gate 3,901 passed, 0
failed, 2 ignored; cli 30, cli_parity 287, ert_runner 3,
native_comp_identity 1, native_thread_continuations 18,
package_lifecycle 5, runtime_ownership 7, runtime_forgotten_handle 1;
doctests 9 and 18 compile-fail; the harness's own tests 59.  rustfmt
and clippy clean; round audit HARD 0 (842 lines, tests +4, assertions
+22/-3).  Landed on runtime-performance at 5cf03b33 with the handover
entry and round 447's CI note; CI dispatched.
