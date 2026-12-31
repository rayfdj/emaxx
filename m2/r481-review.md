# Review of round 481: R17a7 under option B (da5f274c..ca8b4f8c)

Under review: the three commits f1e82a76, dcbe8e8b, ca8b4f8c of wip/r481, which
change docs/plans/mirrors-registries.md alone (925 lines added, 24 removed).
Judged against the code at da5f274c (the worktree's source), GNU's C in
/home/user/emacs/src (636f166c) and GNU's binary (under `ulimit -v 3000000` and
`timeout 60`).  Nothing was built; no valgrind was run; nothing in
/home/user/emaxx-r481 or /home/user/emaxx-r453 was changed.  Scratch:
/home/user/emaxx-work/scratch/r481rev/.

A question FAILS when a finding of medium weight or more stands against it; a
question with low findings alone PASSES and names them.

| Question | Verdict | Findings |
|---|---|---|
| 1. GNU's structure | PASS | F10 (low) |
| 2. The inventory | PASS | F5, F6 (low) |
| 3. The target | PASS | F7 (low); F1 touches (a)'s fourth consequence |
| 4. Several editors and S1 = (b) | FAIL | F3 (medium) |
| 5. The image and the collector | PASS | F3 (b) and (c), F11, F12 |
| 6. Native code | PASS | none |
| 7. The stages | FAIL | F1, F2 (medium); F4, F8, F9 (low) |
| 8. The estimates | PASS | F11 (low) |
| 9. Anything else | PASS | F6, F7 (low); F2 and F3 (a) are of this kind |

No finding is high.  S1 = (b) and S2 = (i) are stated soundly; neither should
be reopened.

## 1. GNU's structure: PASS

Every statement of part 2 was read against the source, and every cited line.

- lisp.h: the tag row 486; XBARE_SYMBOL 1149-1155 (`(char *) lispsym + i`,
  1153); make_lisp_symbol_internal 1170-1179; builtin_lisp_symbol 1190-1193;
  c_symbol_p 1196-1207; LISPSYM_INITIALLY 915-916; DEFSYM empty at 2412.  Right.
- globals.h: `lispsym[1735]` at 1387, `#define iQnil 0` at 1392 (1,735 `iQ`
  lines), defsym_name[] at 6355, 349,277 bytes.  Right.
- lib-src/make-docfile.c: compare_globals 625-655 puts the type first, then
  for a SYMBOL the five of commonsym (`nil`, `t`, `unbound`, `error`, `lambda`,
  641) by their index, then `strcmp (ga->name, gb->name)` of the C names (654);
  scan_c_file 788-815 opens `.c` for a name ending in `o`, then `.m`; no
  preprocessing.  "nil 0, t 1, unbound 2, error 3, lambda 4, then the C names
  in strcmp order" is right (defsym_name[] goes on `AEAD-ciphers`, `ATOM`).
- lread.c: intern_sym 4910-4936 with the push at 4930-4931; define_symbol
  4996-5010 (Qunbound left out at 5002-5004); init_obarray_once's loop
  5455-5456; grow_obarray 5300; Funintern 5090 and SYMBOL_UNINTERNED 5141.
  Right but for two ends of ranges (F10).  The four not interned: lread.c
  5004, eval.c 4474, editfns.c 4848, print.c 3023.  Right.
- alloc.c: the root loop 6381-6385 and mark_object_root_visitor 6392;
  symbol_marked_p and set_symbol_marked 4335-4349; the mark of a symbol
  7390-7395 with c_symbol_p at 7240; sweep_symbols' count 7767 and clearing
  7771-7772; symbols_consed 8207; mark_memory's two tries 5307-5319;
  mark_maybe_pointer 5136 and mem_find 5180; live_symbol_holding 4957-4998,
  live_symbol_p 5001; valid_lisp_object_p 5589-5590.  Right.
- pdumper.c: dump_builtin_symbol_p 726-729, dump_object_self_representing_p
  736-739; dump_field_lv's copy of the word 1789-1796; the fixup's branches
  3999-4008 and 4010-4013; RELOC_DUMP_TO_EMACS_PTR_RAW applied at 5377;
  dump_root_visitor 1702-1716; dump_object_emacs_ptr 936-937; the copied
  queue 3180-3202; dump_drain_copied_objects 3392-3432 (no object starts
  3407-3412, the copy relocation 3430); dump_emacs_reloc_copy_from_dump
  1510-1528; dump_symbol 2449 (2488, 2491, 2514); the order at the load 5766
  then 5767; RELOC_EMACS_COPY_FROM_DUMP 5544-5549; dump_obarray_buckets
  2752-2772, dump_obarray 2775.  Right.  (The copied objects lie from
  discardable_start, 4308-4310; merged by dump_merge_emacs_relocs, 3885.)
- comp.c: emit_lisp_obj_rval 1790-1802, emit_NILP 1806, the data vector's
  copy 5415-5417.  Right.

## 2. The inventory: PASS (F5, F6)

Ten counts by my own greps (scratch/r481rev: keys.txt, defsym.txt, defvars.py,
soft.el, sites.txt):

| Count | Plan | Mine |
|---|---|---|
| KEY_NAMES | 1,130 | 1,130, none twice |
| GNU's defsym_name[] | 1,735 | 1,735 |
| keys in GNU's list / not / GNU's that are no keys | 759 / 371 / 976 | 759 / 371 / 976 |
| C variables among the 371 | 339 (224, 55, 26, 21, 13) | 339 (224, 55, 26, 21, 13) |
| of the 976: in the base's image / not in GNU either / GNU alone | 930 / 4 / 42 | 930 / 4 / 42 (the same 42 names) |
| literal key sites in src | 2,812 | 2,813 (F5) |
| names with a site | 1,094 | 1,095 (F5) |
| names without a site (KEYBOARD_VARIABLES' three apart) | 33 | 32 (F5) |
| position_in sites | 8, at the lines given | 8, the same lines |
| intern-at-use sites of an entry of both tables, outside test files | 988 (3 and 3 of one) | 988 (3 and 3) |
| the manifest's entries | 2,065 | 2,064 (`grep -c 'GnuCDefsym { name'`) |
| keys of both tables / neither / Linux's alone / Darwin's alone | 744 / 369 / 15 / 2 | 744 / 369 / 15 / 2 |

The marks' split (46,375 / 3,098 / 11,610) is a scratch build's: its method in
the log (section 4: a counter in mark_object by class, calls and already
marked, one `(garbage-collect)` after `-Q --batch`) is sound, and the classes
add to round 453's 49,479 within six.

The line numbers of part 1 in types/symbols.rs, alloc/symbols.rs,
pdumper/context.rs, load.rs, image.rs, image_install.rs and eval.rs are the
code's.  One use of a key is missing from the inventory: F6.

## 3. The target: PASS (F7; F1 for the stage of the fourth consequence)

(a) GNU's answers, run here:

- `(list (sxhash-eq nil) (sxhash-eq t) (sxhash-eq 'lambda) (sxhash-eq 'error)
  (sxhash-eq 'car) (sxhash-eq 'zero-width) (sxhash-eq 'comm))`: GNU `(0 15 60
  45 5634 17690 4152)`, the same after a dump and a load; the base 0, 15 and
  addresses.
- `(assq 'symbols (garbage-collect))` after `-Q --batch`: GNU `(symbols 48
  1736 0)` (by `--eval` and by `-l`); the base `(symbols 48 1134 4)`.
- `(intern-soft "xinput2")`, `":hinting"`, `"expose"`, `"true-color"`: the
  symbols in GNU, nil in the base.
- the weak table whose key `ctime` is uninterned: GNU 1, the base 0.
- symbols-consed: GNU 18,333, the base 18,002 for the plan's form.

The four consequences are GNU's.  What the plan says B does to symbols-consed
is not supported (F7), and the symbols line is not GNU's at the stage that
claims it (F1).

(b) The 371 as slots: honest.  My classification gives the plan's classes;
no stage of any plan owns the 339 C variables' reads (the plan's own 1.8 row
names R1, R2, d14 and d13 for other adapters; `git grep 'A3\.8' docs` finds no
owner), and the plan says so in as many words.  The slot's relocation for a
name the dumping session uninterned (round 453's dump_key_slots) is named.

(c) The set is right: my Darwin table gives the same 15 and 2.  The 14
inotify names have one site each, in inotify_mask_from_flags
(eval/threads.rs 5921-5975, `#[cfg(target_os = "linux")]` at 5921);
`tool-bar-style` at dispatch/display.rs 7269; `frame-title-format` and
`icon-title-format` at eval/tests/eval_01.rs 7434 and 7437.  The rule needs
`cfg` at three sites and generic readers, and no run-time test of a kind.

(d) Sound.  The 93 objects of /home/user/emacs/src/Makefile's doc_obj, given
to `/home/user/emacs/lib-src/make-docfile -d /home/user/emacs/src -g`,
reproduce globals.h byte for byte (cmp; 349,277 bytes; GNU's tree unchanged).
The 86 Darwin objects come out the same two ways: from the rebuild's own
gnu/src/Makefile in the retained archive and from the Linux Makefile with the
seven variables set as configure.ac sets them for the recorded configuration;
every configure.ac and Makefile.in line of the table is the right one.  The
same command gives `lispsym[1661]`: 1,628 common, 33 Darwin's alone, 107
Linux's alone.  The limit is stated in part 3, in B1 and in the risks.  (CI's
macos job is `cargo fmt`, `check` and `clippy` on request, frozen-run.yml
42-73: it compiles B1's checks and runs no regeneration test, as the plan
says.)

## 4. Several editors and S1 = (b): FAIL (F3)

True, as stated:

- `interned` and `next` must be an editor's: Funintern writes the cell
  (lread.c 5141) and intern_sym its `next` (4930); 1,735 names in 2^15 buckets
  share buckets, so "a lispsym cell ends its chain" (obarray.rs 219-229,
  239-246) cannot hold for all.
- The name must be an editor's once a load copies the cell whole: each load
  maps its own image (alloc/dump.rs 14-21).
- The mark bit need not be: no store into ACTIVE happens inside a collection,
  and the sweep clears all the bits.
- Stores into ACTIVE: SymbolOwner::enter (test only, 1626), SymbolOwner::select
  (1636), EditorSymbolScope::enter (1791) and its Drop (1800); each calls
  set_active_keys and so follow_active_editor (1481).  release_thread_state
  (2091) clears without following.  Outside tests `select` has one caller,
  construct (eval.rs 8359), and the scope six (batch.rs 94, 165, 471, 500;
  lisp/mod.rs 1271; tty.rs 574), each constructing its editor next with no
  Lisp between.  The host owner is made by mark_scope_roots (2078) and is
  never stored into ACTIVE.
- No production path interns or reads nil or t by name under an owner that is
  not an editor's: `lisp::types` is `pub(crate)`, so no embedder reaches
  `Value::symbol`; the designer's log of cli_parity's children
  (scratch/r481/sw-children.log) has 1,918 switches, none saving or
  installing, 959 scopes dropped with two names and no slot, and no host table
  above two names; I summed it again.  (b) breaks no production path I found.

Two small points on "one comparison and one store and nothing else": the
scope's enter follows too (1794 to 1481), so a batch start compares twice
unless a bare owner's enter stops following; and a process whose image does
not load makes a second editor while the first lives (batch.rs 665-667), which
under B is one save and one reset of 83 KB before loadup's minutes.  Neither
is a finding.

What fails: the swap does gain a mechanism the plan does not name, and B2's
scope leaves out two things it needs (F3).

## 5. The image and the collector: PASS (F3 (b) and (c), F11, F12)

- The functions named do what the plan says: self_representing_word
  (context.rs 132), mapped_symbol_state (162), in_emacs_image (628),
  dump_builtin_symbol_cells (1122), the copied queue's deferral (1241-1253),
  dump_symbol's record path (1653-1710), dump_symbol_cell (1727),
  sort_copied_objects (2592), drain_copied_objects (2603), CopyFromDump
  (image.rs 521; load.rs 1256), the refile (load.rs 2147), symbol_of_record
  (2498), load_builtin_cells (2844), install_lispsym_cells (image_install.rs
  38), install_symbol (343).  One detail the stage will meet: the image's
  self-representing symbol words today are 0, 8 (unbound) and 16 (t)
  (image.rs 708-710), not the index times 48; B3's scope covers it ("not
  three constants").
- Successors: the copier's kept contents (kept_lispsym, image_install.rs
  49-61; eval.rs 7419) and the anti-cheat lists are named.  Left without one:
  the naming and filing of nil and t in a process made for an image between
  B2 and B3 (F3 (b)), the copier's walk of the template's obarray (F3 (c)),
  and the DEFSYM manifest with its gate (F12).
- Several loads in one process: with whole-cell contents the copy into the
  one static holds, the loading editor being the cells' owner at the copy
  (the pdumper tests select the target's owner before a load), and each load
  relocating its own block first.
- The root loop: 1,735 x (18,542 / 2,619 + 20.0) = 46,985, the plan's "about
  47,000" for GNU; 1,735 x 15 = 26,025 for Emaxx.  The clearing, about 5,000,
  is 3 a cell.  466,267 = 383,131 + 1,732 x 48; twice that is 932,534;
  981,540 / 932,534 = 1.053 and 981,540 / 800,000 = 1.227.  Right.

## 6. Native code: PASS

decode_word (native_comp/runtime.rs 7714-7755) is the one production check of
a symbol word against the blocks: it takes 0, 48 and 96 first and asks
mem_find for the rest (7744-7752).  The other readers of a symbol word need
no range rule: the conservative scan's second try finds no block and marks
nothing (alloc.rs 3249-3259), as alloc.c 5180; `Value`'s decoding adds
lispsym's base to any symbol word (types.rs 189); the mark reads the cell's
own bits (alloc/symbols.rs 1341; eval.rs 5797-5844); EMAXX_GC_VERIFY reads
cons blocks alone (alloc.rs 2812-2860); the other mem_find callers outside
tests are of conses, strings, floats and vectorlikes.  is_c_symbol
(alloc/symbols.rs 283) already is the range test against LISPSYM_SIZE.  I
found no static or thread-local keyed by a symbol's address (PRIM_FACTS,
bytecode/vm.rs 1578, is keyed by a string literal's; LoadedBindings is an
interpreter's); B4's list will say the same.

## 7. The stages: FAIL (F1, F2; F4, F8, F9)

- The order is right: B2 before B3 (a load's copy would otherwise write one
  editor's name into a process-wide word), both at three entries, B4 the size.
- GNU's bracketed answers, run here on the oracle: `(60 45 5634 4152)` in `-Q`
  and after a dump and a load; the four names of the 42; `(symbols 48 1736
  0)`; the weak table's 1; `(1 2 car "nil" "t")` after a dump and a load of
  the session that puts and fsets, `(nil nil nil "nil" "t")` in `-Q`; 7 for
  `(get 'lambda 'r481)` after the load; `(t nil nil overlay)`; `(unintern "t"
  obarray)` t and `(intern-soft "t")` nil; `(t nil "t")` after a dump and a
  load of the session that uninterned t; all 33 names of B1's guard interned.
  Every one is GNU's.
- Against wip/r453's three commits: dd880fa9's five tests are placed rightly
  (`car`, `lambda`, `:test`, `integer`, `window-configuration` and `overlay`
  are all DEFSYMs); 4c138ebc's deletions and its three kept pieces are
  right.  64f907bd is not "dropped but for one move" (F2).
- B4's symbols row and criterion cannot hold at B4 (F1).
- B4 is the stage most likely to pass 500 lines once its ten rows, the
  conversions of the tests that count on three entries (eval/symbol_cells.rs
  392's NIL_AND_T among them) and F2's and F12's parts are in; the plan
  should say that its size is the hand lines without the tests, or split the
  collector's part (roots, sweep, symbols_consed) from the table's.

## 8. The estimates: PASS (F11)

Each figure is marked measured or computed, and B's column says it is
computed throughout.  The disassembly of bin/u480a bears the 9 against 2:
funcall_interpreted_lambda at 75ee49 to 75ee6b is the `%fs:` load, test, je,
the slot's load (0xa0), test, je, sub of lispsym's base (%r10, 0xf31300), cmp,
je, and 75ee71 to 75ee91 the same for the next slot (0xa8); the executable is
not position-independent, so a compare with the constant word is cmp and a
jump.  30 x 7 = 210; 71 x 6 = 426; 61 x 6 = 366; 1,529 x 6 = 9,174; 6 x 6 =
36; 3 x 6 = 18.  The collection's figure leaves one term out (F11).

## 9. Anything else: PASS (F6, F7)

Besides F2 and F3 (a), which are of this kind and counted above: F6 and F7.

## Findings

### F1 (medium).  `(symbols 48 1736 0)` cannot be B4's row or criterion

What is wrong: B4 lists the row `(assq 'symbols (garbage-collect))` [(symbols
48 1736 0)] among its tests first, gives the same line as its criterion, and
"Lisp-visible (B4)" says the count is GNU's.  At B4 the slot keys are still
heap symbols made by intern_all_keys before the load and written as records
("The 371 are slots filled by Fintern as before and still records in the
image"), and sweep_symbols counts every marked cell of a block that is not
the image's (alloc/symbols.rs 1550).

Evidence: the base's 1,134 is 3 lispsym cells, the 1,130 keys and 1.  At B4
the count is 1,735 + 354 + 1 = 2,090, not 1,736; it is GNU's only from B6,
when no key is a heap record.  And nothing in the design accounts for the
base's 4 free cells where GNU has 0 (part 7 itself writes `(symbols 48 1736
...)`).

Smallest correction: move the row and the criterion to B6; at B4 state the
count B4 makes (1,735 and the slot keys' records and 1) or assert the row
only as "at least 1,735"; in B6 say what the 4 free cells are, or write the
row without the third number until they are known.

### F2 (medium).  Two of the four names of 64f907bd are interned by name, not read through a key

What is wrong: part 9 drops 64f907bd "but for one move" because `eq`,
`syntax-table`, `wall` and `obarray` are DEFSYMs and "from B4 a key of theirs
names its cell and interns nothing".  That is true of `syntax-table`
(eval/bootstrap.rs 79, `cached_symbol!`) and `obarray` is moved.  It is false
of the other two.

Evidence: `eq` comes from hash_tables.rs 813-819, `Value::symbol (name)` with
NAME one of "eq", "eql", "equal", called in construct's common part for
Vcharset_hash_table and Vcoding_system_hash_table (eval.rs 8462, 8483) and by
the loader (load.rs 1962); `wall` from `Value::Symbol ("wall".into ())` at
eval.rs 8370 (and image_install.rs 326), taken whenever TZ is unset, as under
`env -i`.  Round 453's log, part A, names the same two uses.  Both are Fintern
in the current obarray.  At B4 a process made for an image has an obarray
without lispsym's names before the load, so each makes a heap symbol of the
name; the load then either refuses ("image symbol ... is already a symbol of
this process", load.rs 2146-2160) or leaves two symbols of the name, the heap
one filed last and found first (restore_dumped_order files `present` again,
types/symbols.rs 1772-1777), and numeric_time.rs 1443 compares with the key.
B7 does not help: it is three stages later, and hash_tables.rs 819 has no
literal for it to find.

Smallest correction: in B4's scope, hash_tables.rs 813-819 names Qeq, Qeql and
Qequal by their keys (fns.c's hashtest_eq, hashtest_eql and hashtest_equal
hold Qeq, Qeql, Qequal) and eval.rs 8370 and image_install.rs 326 read
Qwall's key; and round 453's criterion test comes first in B4 in the form "a
process made for an image holds no name of lispsym in its obarray before the
load" (B6 then tightens it to the empty obarray).  Part 9's sentence becomes
"dropped but for one move and two sites".

### F3 (medium).  B2 needs three things its scope does not state

(a) A mechanism not named.  "follow_active_editor switches between editors'
owners alone" and "an owner that is not an editor's ... never owns the cells"
need something that tells an editor's owner from a bare one.  Today both are
`Rc<Symbols>` made by `Rc::default` (types/symbols.rs 1622, 1793) and every
store into ACTIVE follows (1481).  A restored bare owner (the scope's Drop,
1800-1807, restoring a nested scope's) must not take the cells either.  That
is one bit of state an owner, or a rule by constructor, which GNU lacks and
the plan adds without naming.

(b) nil and t in a process made for an image, between B2 and B3.
define_lispsym (1396-1411) is what names the two cells and files them; B2
deletes it, and the image's record of them carries flags, function and plist
alone until B3 (context.rs 1122-1147; load.rs 2844-2866).  With no name,
name_bucket files a cell under the empty name without complaint
(obarray.rs 66-69), so `(symbol-name nil)` and `(intern "nil")` are wrong
after a load at B2.

(c) Reads of an obarray that is not the active editor's.  Once `next`,
`interned` and the name are contents, a walk of an inactive editor's obarray
runs through the active editor's words in lispsym's cells.  deep_clone_image
enters the clone's scope (eval.rs 7085) and then walks the template's obarray
(7094); copy_symbol returns a lispsym cell as it is (4866-4868).  Today this
is safe because a lispsym cell ends every chain; B2 removes that rule.  B2
names kept_lispsym and not the walk.

Weight medium: each is small, but B2 does not land green as scoped, and (a)
is the kind of addition the brief asked to be named.

Smallest correction: three sentences in B2.  The owner's bit (or: only
`select` follows, and the scope's Drop follows only an editor's owner), named
as part of the recorded deviation.  The loader names and files nil and t at
B2 as define_lispsym did, until B3's copy brings the image's strings (or B2
keeps define_lispsym's naming for the loading editor alone).  The rule "an
owner's obarray is walked only while its contents are installed", with the
copier's walk done before the clone's scope is entered and the copier
copying each lispsym cell's contents through its map.

### F4 (low).  B1 says two things about a list of DEFSYM keys

B1 has "KEY_NAMES ... split into the DEFSYM keys and the slot keys", "The 33
names without a site leave the lists", "Both kinds are still slots and nothing
else changes", and then "no list of DEFSYM keys is kept beside the tables".
Until B5 a DEFSYM key is a slot filled by intern_all_keys and marked BUILTIN
(eval.rs 8607-8610).  If its slots were the table's 1,735, B1 would intern 976
more names (`unbound` and the 42 among them) and write as many more records:
not "nothing else changes", and startup would rise.

Smallest correction: say that the list of DEFSYM keys stays through B4 (744
names and, under `cfg`, 15 and 2), each entry checked at compile time to be
an entry of its target's table, and that B5 deletes it.

### F5 (low).  Four counts are one off, from one pattern

The site pattern (scratch/r481/inv/users.py) wants `"name")` and misses a
literal followed by a comma: `SymbolKey::new ("minibuffer-help-form",)` at
primitives/completion.rs 1602-1604.  So: 2,813 sites, not 2,812; 1,095 names,
not 1,094; 32 names without a site, not 33, of which 17 are slots, not 18;
768 sites of the 371 outside tests, not 767.  Follows: B1 drops 32 names
(dropping `minibuffer-help-form` would not compile) and renames 882 sites;
B4's "353 at most" is 354.  Also: the manifest has 2,064 entries; part 3's
"404 sites of the 976 and 570 of the 759" add to 974 where B7's own 988 and 3
(which I count too) add to 991 (the 12 intern_str sites of keys and a few
trailing commas); and "outside tests" is by file name, so about 164 of the
2,649 are in `#[cfg(test)]` modules of other files.

Smallest correction: the figures above; one clause on what "outside tests"
means.

### F6 (low).  Two of the 18 `SymbolKey::new` sites search at run time

completion.rs 1448 and 1467 call `SymbolKey::new (name)` in a loop over
MINIBUF_SAVE_VARIABLES, a `[&str; 5]` (1433-1439): a linear search of
KEY_NAMES at each minibuffer entry and exit, not "a compile-time search", and
the array holds four slot names and one DEFSYM (`overriding-local-map`).
B1's compile-time check does not reach them (a wrong name would panic at run
time), and "an array of both is split" does not list it, the array being of
strings.

Smallest correction: add the two sites to part 1 and to B1 (the five keys
made constants, the DEFSYM one apart).

### F7 (low).  symbols-consed does not become GNU's

Part 3 lists "symbols-consed is 18,333 against 18,002" under "Every entry is
counted" and "Lisp-visible (B4)" says symbols-consed is GNU's.  B changes the
tally by the entries no allocation makes any more: 1,735 for the table in
place of the 759 and 930 allocations, 46 more, about 18,048.  The other 285
are not lispsym's: for one form GNU's `-Q` obarray holds 18,156 symbols and
the base's 17,833 (mapatoms), 323 apart, 42 of them the DEFSYMs.  The
designer's log lists this figure under "found outside the round".

Smallest correction: "symbols-consed starts with the 1,735, as alloc.c 8207";
strike it from the Lisp-visible list and the stage summary.

### F8 (low).  B7: "No answer changes, so no test comes first"

A site that interns a DEFSYM's name answers the obarray's symbol of that name
today and Qfoo after B7; they differ once the session uninterned the name,
which is B7's point ("GNU's Qfoo where each is an oblookup today") and the
class of round 453's two fault tests.  And the criterion's grep, as written,
finds the 758 such sites in test files and those in `#[cfg(test)]` modules.

Smallest correction: one fault row first (a site of the 988 reached after
`unintern` of its name, GNU's answer), a clause that a site where GNU's C
interns at use keeps its intern, and the criterion's paths.

### F9 (low).  Three criteria are not checkable as written

B5's "at most the 910 sites" counts loads of the thread-local in the release:
inlining and the two instances of each generic reader decide that number, so
it can pass or fail with no DEFSYM read in it; "`SymbolKey` has no function
that reads ACTIVE_KEYS" (a grep of types/symbols.rs) says what is meant.
B2's criterion runs scratch/r481/inv/apply_switch.py, a patch against
da5f274c's types/symbols.rs, which B1 rewrites, over the whole library (the
designer's run reached 845 of 3,923 tests in over an hour): say that the
stage remakes the counter and how long the run is.  B4's "a list, by grep,
of the statics keyed by a symbol's address" is a deliverable, not a test:
give the expected answer (I found none).

### F10 (low).  Two ends of ranges in lread.c

init_obarray_once is 5449-5474 (5475 is blank), and the stores for nil and t
are 5460-5468: "5458-5467" (parts 6 and B2) starts at `DEFSYM (Qunbound)` and
stops before t's `declared_special = true` (5468).

### F11 (low).  One collection: a term left out

Under B the names of the 1,130 keys are the image's strings, marked through
the bitset, where the base's are heap strings marked by their own bit (part
7 says so of the live total).  That is about 1,130 x 12 = 13,600 more, inside
round 453's measured figure and outside the plan's sum: about 57,000 lower
than the base, not 70,000.

### F12 (low).  The DEFSYM manifest after B4

The loop at eval.rs 10074 is the one reader of GNU_C_DEFSYMS.  When B4 deletes
it, generated_gnu_c_defsyms.rs, compat/generate_gnu_c_defsym_manifest.el and
the gate at anti_cheat.rs 1509-1545 (registered at 3643, run at 3788) are
left: an unused constant fails clippy
with `-D warnings`, and removing a gate of the anti-cheat file is something
the round audit asks to be stated (T1).  Say in B4 that the three go and that
B1's regeneration test of the table stands where the gate stood.

## Outside the round

- GNU's `-Q` obarray holds 18,156 symbols and the base's 17,833: 323 names
  apart, of which lispsym's are 42.
- After `-Q --batch` the base has 4 free symbol cells where GNU has none: its
  start makes and drops four symbols.
- eval/coding.rs 253-254 and primitives/fontset.rs 510 intern "nil" and "t"
  by name where GNU's C says Qnil and Qt.
- hash_tables.rs 813-819 interns the test's name at every standard
  descriptor made, the loader's among them (load.rs 1962).
- completion.rs 1448 and 1467 search KEY_NAMES at run time at each minibuffer
  entry and exit.
- is_keyboard_variable (types/symbols.rs 2013) is test-only, so three names
  are keys for a test's function alone.
- A process whose image does not load constructs its `new` editor while the
  one made for the image still lives (batch.rs 665-667).
