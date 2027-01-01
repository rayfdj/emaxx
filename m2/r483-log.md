# Round 483: R17a7 under option B, stage B2: only an editor holds lispsym's symbols (M2; A4.1, A4.2)

Worktree /home/user/emaxx-r483, branch wip/r483, base 98b53a78 (the
landed head; its source is 45c6424a's, the base release bin/h482f).
Scratch: /home/user/emaxx-work/scratch/r483/.  GNU: /home/user/emacs
(636f166c), run under `ulimit -v 3000000' and `timeout 60'.

## 1. Where the plan's places are at 98b53a78

The plan's lines are round 481's (da5f274c); B1 rewrote the files.

| The plan's place | Today (98b53a78) |
|---|---|
| define_lispsym, types/symbols.rs 1396 | types/symbols.rs 611, called by `Symbols::default' 589 |
| `Symbols.lispsym' 1369 | types/symbols.rs 581 |
| set_active_keys 1472 | 693 |
| follow_active_editor 1515, switch_lispsym_contents 1526 | 736, 747 |
| follow_active_editor_after_lending 1549 | 770 |
| `Drop for Symbols' 1573-1590 | 794-811 |
| SymbolOwner::enter 1628, select 1638 | 847, 857 |
| restore_dumped_order 1738, its rule 1746-1759 | 959, 967-981 |
| EditorSymbolScope::enter 1793, Drop 1803 | 1012, 1021 |
| mark_names 2046 | 1495 |
| release_thread_state 2091 | 1542 |
| obarray.rs 219-229 (insert), 239-246 (grow) | the same lines |
| LispSym::owner alloc/symbols.rs 1114 | 1114 |
| lispsym_cells 1151 | 1151 |
| LispsymContents 1215, save 1220, install 1229, mark 1239 | the same lines |
| start_lispsym_contents 1252 | 1252 |
| mark_lispsym_roots 1282 | 1282 |
| construct's selection, eval.rs 8359 | eval.rs 8356 |
| copy_symbol's lispsym arm, eval.rs 4866-4868 | 4861-4866 |
| deep_clone_image 7072, the clone's owner 7080, its scope 7085, the walk 7094-7098 | 7069, 7077, 7082, 7091-7096 |
| kept_lispsym's install 7419 | 7413-7425; the field 7726; its mark 6646; image_install.rs 44-60 |
| `Drop for InterpreterState' 7655-7675 (the lookup 7672) | 7653-7672 (7669) |
| disconnect_forwarded_eval_cells, eval/variables.rs 161-180 | 203-223 |
| dump_builtin_symbol_cells context.rs 1122-1147 | the same lines |
| load_builtin_cells load.rs 2844-2866 | the same lines (read in Phase 6, 1256-1259) |
| install_lispsym_cells image_install.rs 38 | 38 |

## 2. The tests, on GNU and on the base, before any change

GNU's answers are of /home/user/emacs/src/emacs in this round; "the
base" is bin/h482f/emaxx for a form run by hand, and the worktree at
98b53a78 with the test added for a test.

Library (src/lisp/types/ownership_tests.rs; the forms run on GNU one
editor a process, scratch/r483/g2):

- each_editor_of_a_process_has_its_own_nil_and_t_whole: two editors;
  the first puts a property on nil and t and a function on t, holds
  two uninterned symbols only through them (a weak table counts them)
  and uninterns t; the second puts its own.  GNU: `(unintern "t"
  obarray)' is t; the first then reads ((r483-u "aa") [1.5 r483-f]
  (lambda (x) (list x 'r483-u)) nil t "t" 2 (4 r483-u)); the second
  (second nil car t 5) and (second nil car t t "nil").  `interned' is
  read from t's cell after each switch.  The base FAILS at the second
  editor's `interned': Uninterned where its own obarray holds t
  (the field is the process's).  A fault test.
- a_bare_scope_inside_an_editor_leaves_the_editor_s_nil_and_t_in_the_cells:
  GNU's answer to the editor's forms ((1 2) cdr t "nil").  The base
  FAILS inside the scope: the scope's obarray holds nil and t (and the
  cells hold temacs's contents while it is entered).  A fault test.

The plan's `interned' row was to be read by Lisp.  The one Lisp
reader of Qt's `interned' is print.c's print-gensym test, and the base
prints "t" for an uninterned Qt where GNU prints "#:t" (`(let
((print-gensym (eq 1 1))) (prin1-to-string (eq 1 1)))' after the
unintern, one editor alone): found outside, so the test reads the
cell's field.

cli_parity (tests/cli_parity.rs; forms by hand in scratch/r483/g1, g3):

- lispsym_s_t_uninterned_before_a_dump_is_uninterned_after_the_load:
  the plan's form; GNU and the base (t nil "t").  A guard.
- lispsym_s_nil_and_t_are_named_and_interned_after_a_load: the plan's
  second form after a dump and load by each binary; GNU and the base
  ("nil" t t).  A guard.
- lispsym_s_t_uninterned_before_a_dump_keeps_its_function_and_plist
  (not in the plan): after `(unintern "t" obarray)', `(fset (eq 1 1)
  'car)' and `(put (eq 1 1) 'zz-r483 7)', dumped and loaded: GNU
  (t nil "t" car 7 t); the base (t nil "t" nil nil t).  The base's
  dumper finds "nil" and "t" by name (dump_builtin_symbol_cells,
  context.rs 1127: `SymbolName::intern_str'), so its record is of the
  symbol the obarray holds under the name, a new `t', not of lispsym's
  cell.  B2's load step files the cell "the record holds interned", so
  the record must be the cell's.  A fault test.
- grow_obarray_files_nil_and_t_like_any_symbol (not in the plan; the
  rule that a lispsym cell ends its chain): `r483-0-12810' shares
  nil's bucket among 2^16 and `r483-1-27397' t's (found with GNU's
  internal--obarray-buckets on a private obarray of 2^16 buckets,
  g2/find.el); 16,000 more names grow the initial obarray.  GNU, in
  the session and after a dump and load: (65536 ((nil r483-0-12810)
  (t r483-1-27397))); the base both times (65536 ((r483-0-12810 nil)
  (r483-1-27397 t))).  A fault test.

The six tests were committed first (a8912eba); on the base code the
library's two fail as stated (3,926 tests in the library now) and of
cli_parity's four the two guards pass and the two fault tests fail
(333 tests in cli_parity now).

## 3. The change (cfc689d2)

- *Whole-cell contents.*  alloc/symbols.rs copy_lispsym_contents
  copies the flags, bits (but GCMARKBIT, the destination's), state,
  name, payload, function, plist and next; save, install and
  init_lispsym (the reset to the binary's cells) use it.  The marks,
  mark_lispsym_roots for the installed cells and LispsymContents::mark
  for saved ones, are one function, mark_lispsym_cell: name, value,
  function, plist and `next'.  The `next' must be marked there: the
  word naming a lispsym cell is an immediate to the mark (Kind::Nil,
  Kind::T), so a symbol's trace that reaches the cell stops, and the
  rest of the chain is reached from the cell's `next' as a root.
- *The claim rule*, no state added.  SymbolOwner::claim_lispsym:
  ensure_held; save_lispsym_holder (the holder's contents saved into
  its `Symbols.lispsym' when the owner word names one), init_lispsym
  when it saved, then set_lispsym_owner.  follow_active_editor keeps
  its one comparison of the owner word; its cold part,
  install_saved_lispsym, returns at once for an owner with nothing
  saved (a bare one), else saves the holder's and installs.  The facts
  read are the owner word and the Option, both there before.
- *The walks.*  deep_clone_image selects the template (its contents
  installed for the walk), then selects the copy's fresh owner (bare:
  no switch); after the whole walk the clone claims, and
  ImageGraphCopier::copy_lispsym_cells copies the template's saved
  contents into the cells by the field copy a heap symbol gets
  (copy_symbol_fields) and files each cell the template has interned
  in the clone's obarray (SymbolOwner::intern_lispsym).  `Drop for
  InterpreterState' wraps disconnect_forwarded_eval_cells in
  SymbolOwner::with_lispsym_installed, which follows ACTIVE again
  after it through runtime::release_local (ACTIVE may be gone at a
  thread's exit).  kept_lispsym, keep_lispsym_cells and the root
  list's entry are gone; SymbolOwner::enter stays for one test.
- *init_obarray_once* (SymbolOwner): define_symbol (index, intern) for
  0..LISPSYM_SIZE with the names of LISPSYM_NAMES (B1's table), intern
  false for Qunbound alone (BASE_EQ by the word), then init_nil_or_t
  for Qnil and Qt (SET_SYMBOL_VAL, make_symbol_constant,
  declared_special).  define_symbol makes the name, runs
  SymbolCell::init_symbol (alloc.c 3933-3946) and files by
  SymbolName::file_initial in the bucket oblookup ends at; a name
  already there panics (GNU's eassert).  Qunbound's cell is named
  "unbound" in an editor that ran init_obarray_once, as GNU's; in one
  made for an image it stays unnamed until B3 copies the cell.
- *The chain-end rule* is gone from Buckets::insert (its
  debug_assert), Buckets::grow (its sort) and restore_dumped_order
  (the cells filed first), and from mark_lispsym_roots (its
  debug_assert).
- *The load's step*: load_builtin_cells calls
  symbols::define_loaded_symbol (index, whether the record's flags
  hold SYMBOL_INTERNED_IN_INITIAL_OBARRAY): define_symbol in the
  selected editor's obarray, init_nil_or_t, mark_builtin.  For the
  record to be the cell's, dump_builtin_symbol_cells takes the index
  and reads the cell (raw_function_binding_symbol,
  symbol_plist_symbol); the three by-name readers it alone used
  outside tests are `#[cfg(test)]' now.

**What B2's text got wrong.**  (1) "the copier copies each lispsym
cell's contents (name, value, function, plist, `next') through its
map": `next' cannot be a copy.  The clone's obarray is filled by
intern_sym in the order of the walk (copy_symbol's intern_str), each
new symbol first in its bucket, so its chains are the reverse of the
template's; a copied `next' would name the wrong neighbour.  The
clone files its lispsym cells by intern_sym too, after the claim.
(2) The plan read `interned' by Lisp; no Lisp form reads Qt's
`interned' right in the base (section 2).  (3) The image's record of
nil and t was not the cells': the dumper found them by name (the
fourth cli_parity test).

**The image's format.**  No layout, code or slot changes: the record
of nil and t keeps its three words and its CopyFromDump relocation.
What an image holds changes: the record is of lispsym's cell (its
flags' `interned' is read at the load, to file the cell or not; its
function and plist are the cell's after an unintern), and the dumped
obarray's order places nil and t, which the load no longer files
first.  Nothing is bumped by hand: a load checks the magic and the
fingerprint, the executable's SHA-256 (pdumper/image.rs 56-95), so an
image of another build is refused as before; rounds 385 and 410
recorded their format changes the same way.

The round audit at cfc689d2: HARD 0; R8 two lines, the two
debug_asserts of the chain-end rule (alloc/symbols.rs's in
mark_lispsym_roots, obarray.rs's in Buckets::insert).

## 4. The counter, first run, and what it changed

scratch/r483/counter.py patches types/symbols.rs alone (never
committed; it keeps the file as it was and puts it back with `undo'):
a line to $EMAXX_R483_LOG at each owner made (D), claim (C, 1 when a
live editor's contents were saved and the cells reset), install of
saved contents (I, 1 when a holder's were saved), owner dropped (X,
its obarray's count and whether it is the cells' owner, holds saved
contents, or is bare), table a collection marks (M, the same) and
symbol filed in a bare owner's obarray (N, by InternedNames'
with_borrow_mut when the count rose).  swstat.py sums a log.

First run of the library (stopped by me, pids 29140 and 28392, at 833
tests passed and one failed in 37 minutes: the first form of the patch
took a backtrace at every N, and a clone's walk gave 3,655 of them).
The failure is byte_compile_file_reports_an_unwritable_target_like_gnu
(root writes the directory the test makes read-only; rounds 452, 453
and 481 saw it on their bases).  What the log showed:

- 1,207 claims, 866 with no live holder and 341 that saved one; 680
  installs (674 saving a holder); every dropped owner that held names
  was an editor's (871 the cells' owner, 335 holding saved contents);
  one bare owner dropped, empty.
- *The test copier's clone held about 3,655 names while it was no
  editor's.*  Built as B2's text orders it ("the clone claims the
  cells after the walk"), the clone's owner is filled by the whole
  copy before it claims, so by the rule's two facts it is a bare owner
  holding names, in every clone of the library, and its obarray has no
  nil and t for the whole copy (an intern of either name there would
  make a heap symbol).  Changed: deep_clone_image takes the template's
  names (the walk of its obarray, with its contents installed), then
  the clone claims, and copy_lispsym_cells copies and files lispsym's
  cells first, before any other symbol, as init_obarray_once defines
  them first in `new'.  The template's contents are read from its
  saved ones either way.
- *The host obarray reached 37 names*, by eleven tests that select no
  owner (the log's thread names): buffer::gap::tests::
  a_gap_reserved_past_buf_bytes_max_answers_buffer_overflow_s_error
  (1); buffer::tests:: buffer_string_and_substring (22),
  deletion_record_keeps_text_properties (1),
  inherited_text_properties_obey_directional_stickiness (4),
  sparse_text_property_lookup_respects_span_boundaries (1);
  intervals::tests:: adding_properties_splits_and_never_merges (2),
  concat_of_many_intervals_splits_from_the_last_back (1),
  intervals_equal_ignores_order (2); lisp::alloc::verifier_tests::
  marked_cons_edges_to_positioned_symbols_are_checked (1);
  lisp::bytecode::vm::phase_c_tests::
  executes_unwind_protect_through_throw (1); lisp::bytecode::vm::
  tests::executes_rest_args_fixture (1).  Round 481 saw the 34 and the
  three; these are their tests.  Each is converted by one line that
  makes an editor first (scratch/r483/convert.py).

The whole library does not take an hour here: its tests take the
runtime in turn, so one core runs them whatever `--test-threads' is,
and the 1,715 of lisp::eval::tests run at about ten a minute (a plain
run reached 1,040 tests in 65 minutes, a run with
EMAXX_IMAGE_TEMPLATE=1 970 in 50 minutes; both stopped by me, pids
1574/840 and the second's, for the two reasons below).  Round 481 saw
the same rate.

Two more things the runs taught about the counter itself:

- A test is only seen filing a name in the host obarray when the name
  is new there: once the first tests were converted, others that had
  found their names already filed (or in the owner's address cache,
  which `find_interned' asks first) became the first to file them.
  The patch now also logs a thread's first use of a bare owner's
  obarray or address cache (T), whatever it holds, so one run names
  every test that selects no editor and looks a name up.
- Its thread-local (the once-a-thread flag) makes anti_cheat::
  gate_tests::thread_locals_are_released_with_the_runtime_or_per_os_thread
  fail in a counter build: the patch's own, and the check that a
  committed thread-local would meet.

Converted after the second and third runs: intervals::tests::
copies_keep_every_interval, edits_shift_the_intervals_after_them_
through_the_gap, set_text_properties_merges_only_its_range,
deletion_drops_emptied_intervals_without_merging; buffer::gap::tests::
an_insertion_past_buf_bytes_max_answers_buffer_overflow_s_error; nine
of lisp::types::tests (cloning_lambda_shares_argument_and_body_lists,
cons_mutation_snapshot_ignores_unrelated_cells_and_tracks_dependencies,
consp_and_xcons_read_the_cons_tag_alone,
environment_frames_are_the_alist_head_flet_conses,
interned_symbol_names_reuse_one_text_allocation,
is_keyword_reads_the_name_and_the_interned_field,
signaled_string_messages_print_without_lisp_quotes,
tree_mutation_snapshot_tracks_nested_cons_fields,
void_function_errors_print_function_symbols_readably).

## 5. The conversions (eadd1809), after the counter's run over the other modules

A run of every module but lisp::eval::tests and
lisp::primitives::tests under the patch that logs T (1,143 tests,
21 min 30 s with its build): 1,136 passed, 7 failed.  The seven: the
counter's own anti-cheat failure; four that needed an editor
(lisp::reader::tests::atoms, backquote_dot_comma_reads_as_dotted_
comma_tail, nested_data_takes_the_read_stack_not_a_rust_frame_a_level,
each reading `nil' into the host obarray's own symbol, and
native_comp::runtime::tests::native_symbols_and_immediates_share_the_
interpreter_word_across_heaps, `Value::symbol ("nil")' with no
editor); and two that root's permissions fail, the base's too
(compat_01::file_writable_p_is_nil_for_missing_files_in_unwritable_
directories, left T; compat_02::save_buffer_skips_unmodified_and_
unchanged_files).

Every test the log named was converted (eadd1809; counts exact here,
the commit's message says "three more" of symbol_cells and means
two):

- fresh_cells, the fixture of eight tests of eval/symbol_cells.rs (the
  plan's six, two_uninterned_symbols_of_one_name_are_two_variables and
  bound_values_enumerate_in_first_binding_order_and_a_rebinding_moves_
  last), makes an editor's owner by SymbolOwner::for_new_editor
  (false), the first step construct itself calls: the tests assert
  the table's counts with nil and t as its two names, which a whole
  editor's obarray cannot give.
- lisp::reader::tests::nested_data_takes_the_read_stack_not_a_rust_
  frame_a_level, whose reader runs on a 256 KB stack: the same call in
  its thread.
- The scopes: the three of types/symbols.rs make an editor inside each
  scope (five lines); types::tests::nil_and_t_count_as_symbols one in
  its scope.
- 53 tests by one line, `let _editor = Interpreter::new ();', before
  their first symbol: buffer::gap::tests 2, buffer::tests 4,
  intervals::tests 9, alloc::verifier_tests 1, bytecode::vm 2,
  types::tests 10, forwarded_eval_cell_tests 1, json::tests 1,
  native_comp::runtime::tests 4, reader::tests 18, lisp::tests 1.
- Left as they are, and reported: three tests whose subject is the
  host obarray (an intern with no editor): types::ownership_tests::
  host_symbols_move_with_the_runtime (two threads find one symbol of
  the host's), types::tests::symbol_ids_resolve_across_serialized_
  host_threads (the same, with an editor made between), and
  runtime::tests::a_thread_without_the_runtime_waits_at_its_first_
  intern.  Made to select an editor each thread would find its own
  symbol, and the assertion that they find one would not hold.  They
  pass as they are; each leaves one name in the host obarray.
- a_bare_scope_inside_an_editor_... (this round's) looks nil and t up
  in a bare scope to show it holds neither: a T line by design.

72cad68a: deep_clone_image's order (section 4) and for_new_editor.

## 6. The counter's figures (on eadd1809)

- `target/gate/emaxx -Q --batch --eval nil' (the counter build): two
  owners made (the entry's scope and the editor's), the scope dropped
  bare with no name, ONE CLAIM with no live holder, no save, no
  install.  With `(garbage-collect)': the host's owner is made at the
  first collection and marked with no name; the editor's table
  (17,832 names, the cells' owner) is marked twice.
- cli_parity whole under the counter: 333 passed, 0 failed, 34 min
  46 s with its build (1,705 s of tests).  973 child processes: 974
  claims, none with a live holder (one process claims twice, its
  first editor dead by then), no install; 974 bare owners dropped,
  none holding a name; no mark of a bare table that holds a name; no
  thread that used a bare owner's obarray.  A child makes three
  owners (664), or two when it never collects (308).

## 7. Measurement: bin/h482f (base) against bin/h483a (eadd1809)

relbuild.sh built h483a from eadd1809 with no overlaid file.  Both
releases stand under bin/ in directories of one length; probes.sh ran
each once, one at a time, with the labels r483-base and r483-head
(m2/probes/).  Instructions a unit:

| Probe | Base | Head | |
|---|---|---|---|
| startup (`-Q --batch --eval nil', total) | 111,470,294 | 110,972,826 | -497,468 |
| native-funcall | 375.1 | 375.1 | 0.0 |
| native-apply | 375.1 | 375.1 | 0.0 |
| native-mapcar | 2,913.6 | 2,915.0 | +1.4 |
| native-mapcar-nat | 2,984.0 | 2,985.6 | +1.6 |
| native-maphash-nat | 1,366.1 | 1,366.2 | +0.1 |
| native-apply-nat | 420.1 | 420.1 | 0.0 |
| mapcar-bc | 33,491.2 | 33,495.7 | +4.5 |
| interp-ignore | 2,910.3 | 2,910.2 | -0.1 |
| lex-rec | 43,428.0 | 43,478.8 | +50.8 |
| dyn-rec | 28,610.3 | 28,608.9 | -1.4 |
| apply-11 | 1,256.6 | 1,256.7 | +0.1 |
| callint | 1,114,635.7 | 1,114,124.5 | -511.2 |
| callint-p | 16,076.5 | 16,058.2 | -18.3 |
| string-match | 2,568.7 | 2,564.6 | -4.1 |
| killall | 34,085.3 | 33,745.1 | -340.2 |
| replace-match | 30,082.8 | 30,111.0 | +28.2 |
| upcase-unibyte | 6,813.6 | 6,813.2 | -0.4 |

Above the condition by unit.py: lex-rec, replace-match, mapcar-bc;
settled by fn.py below.

fn.py (2000 and 6000; mapcar-bc 200 and 600), both environments:

- lex-rec: PAD min 43,480.3 to 43,483.3 (+3.0); PAD 1000 43,508.5 to
  43,508.6 (+0.1).  unit.py's +50.8 was the session's spread.  The
  movers are the conservative stack scan's functions alone, min and
  1000: live_small_vector_holding -14.0 and -17.6, mem_find +7.3 and
  +8.3, conservative_values' closure +6.9 and +7.7,
  DumpPrivate::marked_last +1.7 and +1.5.  Call counts over the run at
  6000 (scratch/r483/calls.py): mem_find 15,423 to 15,815 and the
  closure 12,120 to 12,512 (392 more candidate words reach mem_find),
  marked_last 1,264 to 1,495, live_small_vector_holding 1,037 to 362:
  what the scanned stack words name differs (the heap's blocks stand
  elsewhere: the head makes nil's and t's names at the load and no
  longer at the first obarray).  No function this round wrote or
  changed is among them.  +3.0 in one environment is above the
  condition and +0.1 in the other is not: named for the landing side.
- replace-match: PAD min 30,082.6 to 30,119.9 (+37.3); PAD 1000
  30,100.5 to 30,121.2 (+20.7).  op_in_place +20.0 in both (147.0 to
  167.0): 6,046 calls in both binaries at 6000, its 2,837 instructions
  identical in the two releases (objdump, addresses normalized), so it
  is round 482's layout-sensitive place, the probe of the table of a
  primitive's name facts indexed by the address of the name's text,
  run once more a unit here and 17 times fewer a unit in killall
  (-340.2).  memcpy (libc's) +7.9 and +8.0 with 36 fewer calls;
  malloc_consolidate +7.1 and -7.2.  Layout, by the counts.
- mapcar-bc: PAD min +3.2, PAD 1000 +1.1; the movers are startup's
  (HashMap<String, i64, RandomState>::insert +2.9, pdumper_load -2.6:
  the random seed's difference between the two runs a unit is made
  of), nothing of the probe's path.

Startup by function (scratch/r483/startfn.py, one run each):
111,450,579 to 110,960,558 (-490,021).  pdumper_load -535,724 (the
dumped order restored in one pass: no list of lispsym cells sorted and
filed first, no test of each symbol for a lispsym cell), mem_find
+68,865 (the scan), memcpy -33,562, memcmp +8,460, standard_hash_entry
-2,758, hash_table_lookup +2,466, `Symbols::default' -206 (gone),
define_symbol +112 (the load's two).

One collection (scratch/r453/gcp/gc.el, unit.py 10 30): 27,764,349.2
to 27,759,623.1 (-4,726); by function (fn.py, PAD min) the scan's
(live_small_vector_holding -5,996, marked_last +1,763, the closure
+1,535, mem_find +1,358), collect_below_stack_top -3,260, and
mark_lispsym_cell +93 (the three cells' roots with their `next').

## 8. The criterion's run: the whole library under the counter

A single process of all 3,926 tests slows as its heap grows: a test of
lisp::eval::tests that takes 1.7 s alone took about 15 s after 1,300
others (the run, stopped by me at 1,315 tests after 2 h 10 min, was at
four tests a minute; the cargo process and its test binary, my own).
So the library is run whole in processes of 150 tests, one after
another (scratch/r483/run-shards.sh: the list of `--list' split in 27,
each `cargo test --profile gate -j2 --lib -- --test-threads=2 --exact
NAMES'), under LANG=C LC_ALL=C.  Every test runs once; 27 processes
instead of one.

Under the counter, on eadd1809: 3,926 tests, 3,917 passed, 7 failed,
2 ignored, 2 h 7 min 29 s.  The failures:

- anti_cheat::gate_tests::thread_locals_are_released_with_the_runtime_
  or_per_os_thread: the counter's own thread-local.
- Four the base fails too (run on 98b53a78's code in this worktree,
  the files put back after): eval_02::byte_compile_file_reports_an_
  unwritable_target_like_gnu, compat_01::file_writable_p_is_nil_for_
  missing_files_in_unwritable_directories, compat_02::save_buffer_
  skips_unmodified_and_unchanged_files (root writes where the tests
  forbid it), and primitives::tests::dump_emacs_portable_restores_
  context_and_reports_native_image_limit (the root group
  CodingSystemHashTable prints iso-2022-7bit's charset list in another
  order after the load than before the dump: ... 36 37 40 41 42 44 ...
  against ... 36 37 42 44 ... 64 40 41 52 53 68 ...; it fails alone
  and on the base).
- Two that read GNU's answer with the reader before they make their
  editor, so `nil' in it was the host obarray's own symbol:
  primitives::tests::native_network_lookup_delegates_numeric_syntax_
  to_the_host_resolver and url_retrieve_synchronously_matches_gnu_
  over_a_real_local_http_connection; both pass on the base.  Converted
  by the one line (the next commit).

The counter over the 41 processes of the run: 6,417 claims (3,979
with no live holder, 2,438 that saved one and reset the cells), 4,848
installs of saved contents (4,794 saving a holder's); 6,424 owners
dropped: 4,029 the cells' owner and 2,382 holding saved contents, all
with names, and 13 bare, none holding a name.  A bare owner held a
name in three processes, the host's: one or two names, those of the
three tests of the host obarray (section 5); the only other threads
that used a bare owner's obarray were the two tests above and this
round's own bare-scope test, which looks nil and t up to show they
are not there.

## 9. The checks on the committed head (6d5d886d)

The two conversions are 6d5d886d; rerun under the counter the two
tests pass and use no bare owner's obarray (no N or T line).

- The whole library, plain, in 27 processes of 150 tests one after
  another (section 8's script), LANG=C LC_ALL=C: 3,926 tests, 3,920
  passed, 4 failed, 2 ignored, 2 h 13 min.  The four are the base's
  (section 8): byte_compile_file_reports_an_unwritable_target_like_gnu,
  file_writable_p_is_nil_for_missing_files_in_unwritable_directories,
  save_buffer_skips_unmodified_and_unchanged_files,
  dump_emacs_portable_restores_context_and_reports_native_image_limit.
- The whole of cli_parity, plain (`cargo test --profile gate -j2
  --test cli_parity'): 333 passed, 0 failed, 31 min.  (A first start
  of it was lost with the container's restart at 14:16 UTC and run
  again from the start.)
- The six integration targets, all passed: ert_runner 3,
  native_comp_identity 1, native_thread_continuations 18,
  package_lifecycle 5, runtime_forgotten_handle 1, runtime_ownership 7.
- The six new tests plain (in the runs above) and under
  EMAXX_GC_VERIFY=1: the library's two and cli_parity's four pass.
- rustfmt clean; clippy `--all-targets --all-features -- -D warnings'
  clean; `git grep -n define_lispsym src' finds nothing.
- The round audit against 98b53a78: HARD 0; R8 two lines, both the
  chain-end rule's debug_asserts (alloc/symbols.rs, in
  mark_lispsym_roots: "a lispsym cell ends its chain"; obarray.rs, in
  Buckets::insert: the same), removed with the rule the plan removes;
  1,122 changed lines, tests +6/-0, assertions +25/-2.

The release h483a is eadd1809's; 6d5d886d adds four lines to one test
file, so the binary's source is the same.

## 10. Status at hand-back

Done: B2 as sections 3 to 9 state it; wip/r483 at 6d5d886d, pushed
(a8912eba, cfc689d2, 72cad68a, eadd1809, 6d5d886d).  The worktree is
clean; the counter is in no commit.

Left for the landing side: lex-rec by fn.py is +3.0 in one environment
and +0.1 in the other, all of it the conservative scan's functions
(section 7); the three tests of the host obarray are not converted
(section 5); HANDOVER's entry and the plan's "as built" note for B2
(what section 3 says B2's text got wrong, and section 4's order of the
copier's claim).  B3 is next.

Found outside the round:

- print.c: with print-gensym, an uninterned Qt prints "t" where GNU
  prints "#:t" (section 2).
- The whole library in one process takes many hours here, not one: a
  test's time grows with the process's heap (section 8).
- primitives::tests::dump_emacs_portable_restores_context_and_reports_
  native_image_limit fails on the base in this environment
  (CodingSystemHashTable's charset list order after a load).
- Three tests fail for root on the base (an unwritable directory).
- eval/coding.rs 253-254 and primitives/fontset.rs 510 still intern
  "nil" and "t" by name; no test reached either with no editor.
- eadd1809's message says "three more" of symbol_cells' tests where
  two more use the fixture (eight in all).
- A stash entry stands in the repository (not this round's).
