# Review of round 483 (R17a7 under option B, stage B2), wip/r483, 98b53a78..6d5d886d

Reviewed: a8912eba, cfc689d2, 72cad68a, eadd1809, 6d5d886d (a483783c, the
records commit on top, is not reviewed).  The worktree was not changed
(`git status --short` empty before and after; HEAD a483783c).  Scratch:
/home/user/emaxx-work/scratch/r483rev/ (`tree/` is `git archive 6d5d886d`
with the review's switchable mutations and five scratch tests; its target
directory is deleted).  GNU is /home/user/emacs/src/emacs under `ulimit -v
3000000` and `timeout 60`; "base" is bin/h482f/emaxx, "head" bin/h483a/emaxx
(eadd1809's source; 6d5d886d adds four lines to one test file).

Verdicts: 1 PASS, 2 PASS, 3 PASS, 4 PASS, 5 PASS, 6 PASS, 7 PASS, 8 FAIL
(F2, low), 9 PASS, 10 FAIL (F4, low), 11 PASS, 12 PASS, 13 FAIL (F3, low),
14 FAIL (F1, medium).  No high finding.

## 1. The criterion: PASS

- `git grep -n define_lispsym 6d5d886d -- src` prints nothing (it is named
  only in HANDOVER.md 27354 and the plan, 1514, 1947, 1992).  No
  `kept_lispsym`, `keep_lispsym_cells`, `start_lispsym_contents` or
  `switch_lispsym_contents` is left in src or tests.
- `Symbols::default` (types/symbols.rs 593-605) makes
  `StandardBuckets::default()` (2^15 buckets, obarray.rs 21, 370-373) and
  files nothing.
- The makers of an owner: `Rc::default()` in `EditorSymbolScope::enter`
  (1141-1147) and `HostSymbols::new` (679-681), `SymbolOwner::fresh` in
  `for_new_editor` (919-927) and `deep_clone_image` (eval.rs 7102).  The
  paths that file a lispsym cell: `define_symbol` (616-628; from
  `init_obarray_once` 953-962 on `for_new_editor`'s owner, and from
  `define_loaded_symbol` 651-656), `intern_lispsym` (997-1009, the clone's
  owner), `restore_dumped_order` (1107-1128, an editor's own) and
  `Buckets::grow` of whatever a table holds.  None files in a bare owner.
  One remark, no finding: `define_loaded_symbol` files through
  `with_current` (861-871), which is the host obarray when no owner is
  selected; every symbol the loader interns goes the same way, and no
  load runs so (the counter's logs, 9 below).
- `for_new_editor`: `fresh`, `select`, `claim_lispsym`, then
  `init_obarray_once` unless made for an image; `construct` calls it first
  (eval.rs 8375).  `init_obarray_once` is lread.c 5455-5468's order:
  `define_symbol` of entries 0, 1, 2 in index order (name from
  `LISPSYM_NAMES`, `SymbolCell::init_symbol` alloc/symbols.rs 286-295 =
  alloc.c 3933-3946, then oblookup's bucket and intern_sym by
  `SymbolName::file_initial`, types.rs 238-255), Qunbound left uninterned
  by BASE_EQ of the word (957), then `init_nil_or_t` (633-639) for Qnil
  and for Qt: SET_SYMBOL_VAL of itself, make_symbol_constant,
  declared_special, in GNU's order.  `Vpurify_flag` (5471) is outside the
  range asked.
- gdb on bin/h483a/emaxx, `-Q --batch --eval nil`, breakpoints on
  `install_saved_lispsym`, `save_lispsym_holder`, `define_symbol` and a
  hardware watchpoint on `LISPSYM.owner` (scratch gdb1.cmd, gdb1.out):
  `install_saved_lispsym` twice (from `EditorSymbolScope::enter` and from
  `construct`), `save_lispsym_holder` once (from `construct`), ONE write
  of the owner (0 to the editor's owner), `define_symbol` twice, both
  from `Loader::load_builtin_cells` (index 0 and 1, intern 1).

## 2. The contents: PASS

- `SymbolCell` has eight fields (alloc/symbols.rs 27-47): flags, bits,
  state, lisp_name, payload, function, plist, next.
  `copy_lispsym_contents` (1199-1209) copies all eight, `bits` without
  GCMARKBIT, the destination keeping its own (1201-1202).  `save` (1249),
  `install` (1258) and `init_lispsym` (1220) all go through it; `interned`
  is bits 1-2 (32-34), so it is carried.  Nothing carried before is
  dropped (before: flags, state, payload, function, plist).
- `mark_lispsym_cell` (1286-1296): name, value or alias, function, plist,
  `next`; used for the installed cells (`mark_lispsym_roots` 1321) and
  the saved ones (`LispsymContents::mark` 1269), which `mark_names`
  calls for every table it marks (types/symbols.rs 1652-1654).
- The case, built in the scratch copy
  (tree/src/lisp/types/ownership_tests.rs,
  `r483rev_an_inactive_editor_s_chain_past_nil_and_t_survives_another_editor_s_collections`):
  a first editor interns `r483-0-12810` and `r483-1-27397` (with plists
  of fresh objects) and 40,000 more names, so its obarray grows to 2^16
  and the chains are (nil r483-0-12810) and (t r483-1-27397), each second
  symbol named by the cell's `next` alone; a second editor is made (the
  first's contents saved), collects three times around 60,000
  make-symbol/make-string/cons and 60,000 interns; the first is selected
  again and collects.  Result, plain and under EMAXX_GC_VERIFY=1
  (s2.plain.out, s2.verify.out): passes; rows `(65536 ((nil r483-0-12810)
  (t r483-1-27397)))` before and after, 43,664 names before and after,
  the plists `(1 "aaa")` and `[2.5]` read back, the chains after nil and t
  the same.  With the mark of `next` taken out (mutation `nomarknext`)
  the same test dies with SIGSEGV, and with `next` left out of
  save/install (`nonext`) it fails its assertion: the case has force.
- In one editor, on GNU, base and head (bat/chain-session.el, and
  bat/chain.el after a dump and load of the grown image): churn and
  collections, unintern of the neighbour, of nil and of t, a second
  growth to 2^17: head's six rows equal GNU's byte for byte in both; the
  worktree's gate build (freed strings overwritten) gives the same,
  plain and under EMAXX_GC_VERIFY=1.

## 3. The claim rule: PASS

- Stores into ACTIVE at the head (types/symbols.rs): `SymbolOwner::enter`
  896-900 (tests), `select` 906-909, `EditorSymbolScope::enter` 1142-1146,
  its Drop 1152-1155, each through `set_active_keys` (723-733) and
  `follow_active_editor` (766-770); `release_thread_state` 1674-1682
  stores None and follows nothing; the lender's path
  (`follow_active_editor_after_lending` 817, runtime.rs 312, tests only)
  and `with_lispsym_installed` (970-979) follow for the owner ACTIVE
  holds.  `follow_editor` (775-779) compares the owner word;
  `install_saved_lispsym` (786-792) returns at once for an owner with
  nothing saved, else saves the holder's and installs.  The claim
  (938-946): save the holder's when one lives, reset then, store the
  owner.  Its callers: `for_new_editor` and `deep_clone_image` (eval.rs
  7111).  Two cases only, as part 5 has them.
- State added: none.  The diff 98b53a78..6d5d886d adds no `static`,
  `thread_local!`, OnceLock, Atomic, Mutex or Cell and no struct field
  (grep of the added and removed lines); one field is removed
  (`InterpreterState::kept_lispsym`, with its entry of
  ROOTS_RESET_AFTER_LOAD).  The audit lists no R4.
- A bare owner never claims, and its store into ACTIVE does not touch
  the cells: the round's test
  `a_bare_scope_inside_an_editor_leaves_the_editor_s_nil_and_t_in_the_cells`
  passes, and fails under the base's rule (mutation `oldfollow`); the
  gdb trace of 1 shows the scope's store calling `install_saved_lispsym`
  and writing nothing.  `for_new_editor (false)` is also called by two
  test fixtures (eval/symbol_cells.rs 406, reader.rs 3157), which make an
  editor's owner without an editor: stated in its comment.
- `Drop for Symbols` (841-859): the diff changes its comment only; the
  owner dying runs `init_lispsym`, which resets the cells and stores no
  owner (alloc/symbols.rs 1220-1225).

## 4. The walks: PASS

- The copier: `deep_clone_image` (eval.rs 7090) selects the template
  (7100), takes `names ()` (7101), makes and selects the clone's owner,
  claims (7111), copies the cells from the template's saved contents and
  files them (`copy_lispsym_cells` 4930-4949, called 7123), then copies
  the names.  Between 7112 and the function's end no line walks the
  template's obarray (grep of the body for `self.globals`,
  `symbol_owner`, `find_initial`, `names ()`, `SymbolName::find`,
  `intern_str`: 7123 and the owner's hand-over at 7130 alone).
- The dying editor: `Drop for InterpreterState` wraps
  `disconnect_forwarded_eval_cells` (eval/variables.rs 203-223, which
  calls `find_initial_name` on its own table) in `with_lispsym_installed`
  (eval.rs 7690-7691).  Scratch test
  `r483rev_a_dying_editor_leaves_the_active_editor_s_cells_and_chains`
  (an editor that uninterned t dropped while another is active, and
  dropped inside a bare scope): the active editor reads `(a car t "nil"
  t)` after both, its t InInitialObarray.  Passes.
- `mark_names` (1624-1656): bucket heads, key slots, then the saved
  contents; `mark_scope_roots` marks the installed cells, the host's
  table and ACTIVE's.  Another live state is marked through
  `mark_static_roots_into` (eval.rs 6550-6565).
- Walks of an owner that is not ACTIVE beyond part 5's list: none found.
  `symbol_owner ()`: eval.rs 7101, 7123 and tests of the selected editor
  (variables.rs 5294, 5476).  `names ()`: eval.rs 7101, 8622 (construct),
  bindings.rs 997 (the running editor's), tests.  `find_initial_name`:
  variables.rs 205, 219 (the wrapped Drop), bindings.rs 1032 (the running
  editor's).  `mark_names`: 1131, 1663, 1666.  The one iteration of
  `&interp.globals` is a test (eval_01.rs 7319).

## 5. The chain-end rule: PASS

- obarray.rs at the head: `insert` 224-232, `grow` 237-247, `remove`
  251-271, `lookup` 202-212, `for_each` 301-309 name no lispsym cell.
  `restore_dumped_order` (types/symbols.rs 1107-1128) files ORDER in one
  pass.  `is_c_symbol` is read in two places only: the copier (eval.rs
  4865) and image_install.rs 82 (the records' install, unchanged).
  `mark_lispsym_roots` has no assertion on `next`.
- intern_sym and grow_obarray against lread.c 4910-4936 and 5298-5335:
  the same pushes.  Lisp's view: after the growth GNU and head answer
  `(65536 ((nil r483-0-12810) (t r483-1-27397)))`, the base
  `((r483-0-12810 nil) (r483-1-27397 t))`, in the session and after a
  dump and load (bat/dl.*.s4).
- The primitives of intern, intern-soft and unintern are not in the diff
  (src/lisp/primitives: pdumper/context.rs, pdumper/load.rs and tests.rs
  only).

## 6. The load's step: PASS

- `Loader::load_builtin_cells` (load.rs 2847-2870) calls
  `define_loaded_symbol (index, record's interned ==
  SYMBOL_INTERNED_IN_INITIAL_OBARRAY)` (2859-2862): `define_symbol` in the
  selected editor's obarray, `init_nil_or_t`, `mark_builtin`.  Its
  comment names it a step that ends at B3 (types/symbols.rs 641-650).
  Beyond naming and filing it voids and stores the cell again
  (`init_symbol`, the stores of 5460-5468) and sets BUILTIN, all of which
  the same define_symbol and construction do for an editor that loads no
  image; the record's function, plist and trapped_write are installed
  after, as before (image_install.rs 113-120).  Nothing of B3.
- The guard's first form, a session that ran `(unintern "t" obarray)`,
  dumped and loaded by each binary (bat/dl.*.s1): GNU `(t nil "t")`, base
  `(t nil "t")`, head `(t nil "t")`; `(visits 1 0)` and t's bucket
  holding the new symbol alone in all three.
- Seven dumped sessions and two more (bat/s1..s7, g2 a dump made from a
  loaded dump, g3 nil uninterned): head equals GNU in every row of every
  one; the base differs from GNU in s3, s6, s7, g2 (an uninterned t's
  function and plist lost) and s4 (the chain order), the faults the
  round's two fault tests show.
- The format: the record of nil and t keeps its three words and its
  CopyFromDump relocation; it is now read from the cell by index
  (context.rs 1124-1147), and the dumped obarray's order places nil and t
  (the load no longer files them first).  A load checks the magic and
  the executable's fingerprint (pdumper/image.rs 17, 56-95); nothing else
  exists to bump.  Tried both ways (bat/cross-image.out): head with the
  base's image and base with the head's both answer `could not load dump
  file ...: not built for this Emacs executable`, exit 1.

## 7. The tests: PASS

- GNU's answers, run here: bat/lt1a.el `t` and `((r483-u "aa") [1.5
  r483-f] (lambda (x) (list x 'r483-u)) nil t "t" 2 (4 r483-u))`; lt1b.el
  `(second nil car t 5)` and `(second nil car t t "nil")`; lt2.el `((1 2)
  cdr t "nil")`: the library tests' strings.  The four of cli_parity
  compare with GNU in the test and hold GNU's constants (s1, s2, s3, s4
  above).
- At the head, in the worktree's target: the two library tests and the
  two older ones beside them pass plain and under EMAXX_GC_VERIFY=1
  (t1.out, t1v.out); cli_parity's four pass plain and under
  EMAXX_GC_VERIFY=1, 94.5 s and 95.1 s (c1.out, c1v.out).
- Undone, in the scratch build, by a switch read from the environment;
  172 tests (lisp::types, eval::symbol_cells, eval::variables,
  eval::roots, eval::image_install, primitives::pdumper, alloc::symbols;
  167 committed and 5 of the review), each in a process of its own (a
  panic poisons the runtime for the tests after it); with no mutation
  all 172 pass (iso.none.txt).  Committed tests that fail:
  - the whole-cell save undone (`save`: flags, state, value, function,
    plist alone, the base's copy):
    `each_editor_of_a_process_has_its_own_nil_and_t_whole` ("the second
    editor's t is in its initial obarray", left Uninterned) and
    `a_clone_of_the_image_template_finds_nil_and_t_as_the_template_kept_them`
    (void-variable t).
  - the claim undone as the base's rule, every store into ACTIVE taking
    the cells (`oldfollow`):
    `a_bare_scope_inside_an_editor_leaves_the_editor_s_nil_and_t_in_the_cells`
    alone.  The claim's call taken out with the new rule kept
    (`noclaim`): 14 committed tests, the round's first among them, ten
    at `copy_lispsym_cells`' expect.
  - the chain-end rule restored in `grow` and `restore_dumped_order`
    (`chain`): no library test.  Its guard is cli_parity's
    `grow_obarray_files_nil_and_t_like_any_symbol`, which cannot be run
    against a scratch binary here; the base, which has the rule, answers
    the test's forms `((r483-0-12810 nil) (r483-1-27397 t))` against the
    expected `((nil r483-0-12810) (t r483-1-27397))`.
  - the saved contents' mark taken out (`nomarksaved`): five committed
    tests (the round's first among them).
  - `next` alone left out of save and install (`nonext`), or its mark
    alone taken out (`nomarknext`): NO committed test of the 167.  See
    F1.
- The weak table of the round's first test does not witness the saved
  period: a state that is not the collecting one has its weak tables
  retained (eval.rs 6552-6565), so the first editor's table holds its two
  symbols itself while the second collects.  The test still fails under
  `nomarksaved`, by the plist's freed string.
- The conversions: eadd1809 removes six lines and 6d5d886d none (`git
  show --format= | grep '^-'`): four comment lines,
  `SymbolOwner::fresh().select();` (now `for_new_editor(false)`) and `let
  _editor = EditorSymbolScope::enter();` (now `_scope`, with an editor
  made inside).  No assertion line is removed or changed in either; the
  added lines are 55 `let _editor = ...Interpreter::new();`, two outer
  and two inner editors, two `for_new_editor(false)`, and comments.
- The audit (`python3 tools/round_audit.py --base 98b53a78`, audit.out):
  HARD 0; R8 two lines, `debug_assert!(cell.next.get().is_none(), "a
  lispsym cell ends its chain")` (alloc/symbols.rs, mark_lispsym_roots)
  and `debug_assert!(` of `Buckets::insert` (obarray.rs), both the
  chain-end rule the plan removes; 1,122 changed lines, tests +6/-0,
  assertions +25/-2.  No test removed, ignored, reordered or retried.

## 8. Behaviour: FAIL (F2, low)

- Equal on base and head, and GNU's but where noted under "Outside":
  intern-soft, symbol-plist, symbol-function, fboundp, symbol-name,
  symbol-value, special-variable-p and `set` of nil and t; put, fset and
  funcall on them; `(unintern t obarray)`, `(unintern "t" obarray)`
  twice, `(unintern "nil" obarray)`, the forms after each; the plan's two
  forms; mapatoms' visits of nil and t (1 1, then 0 0); nil's and t's
  buckets; sxhash-eq (0 15); 17,833 names visited, nil the 3,185th and t
  the 10,491st, in both (bat/out.*.b1, b3, b4, count).
- Differing between base and head as the plan says: the chain order
  after a growth, and an uninterned t's function and plist through a
  dump (6 above).
- Differing and not in the plan or the log: see F2.

## 9. Cost: PASS

- The tables (m2/probes/r483-base.txt, r483-head.txt) are the log's.
  Above 2 a unit by unit.py: lex-rec +50.8, replace-match +28.2,
  mapcar-bc +4.5; callint -511.2; startup 111,470,294 to 110,972,826.
- By fn.py (scratch/r483/fn.out): replace-match +37.3 and +20.7, of which
  `op_in_place` +20.0 in both; its instructions are the same in the two
  releases (od/fncmp.py: IDENTICAL, 2,818 rows) and it is called 6,046
  times in both at 6000 (my callgrind runs: self 889,232 against
  1,009,192): the layout-sensitive place round 482 named.  mapcar-bc +3.2
  and +1.1: `HashMap<String, i64, RandomState>::insert` and
  `pdumper_load`, run once a process, are the movers.  lex-rec: 13.
- Startup, measured again here (cg/st): 111,452,680 to 110,962,013
  (-490,667).  `pdumper_load` 3,418,281 to 2,882,271 is the change (the
  dumped order restored in one pass), which the plan does not name.  The
  entry's part: base `switch_lispsym_contents` 98 and `Symbols::default`
  206; head `install_saved_lispsym` 78 (two calls that find nothing
  saved), `save_lispsym_holder` 16, `define_symbol` 112, no reset.  So
  the switch's copies and the reset leave; its two calls stay (F4).
- The counter: scratch/r483/sw-one.log has D D X C M D M M: one claim
  with detail 0, no I.  swstat.py over sw-cli.log: 973 processes, 974
  claims none saving, no install, 974 bare owners dropped with no name,
  no bare table marked holding a name.  Over sw-lib5.log (41 processes):
  6,417 claims, 4,848 installs, no bare owner dropped holding a name; a
  bare table holding one or two names marked in three processes, the
  three tests of 12; sw-two.log (the two tests 6d5d886d converts): no N
  or T line.  These are the implementer's logs, read here, not run
  again.  Spot check of the first without the patch, on the release: the
  gdb trace of 1, and callgrind's counts (`save_lispsym_holder` 1 call,
  `install_saved_lispsym` 2 calls, 78 instructions).

## 10. Rules: FAIL (F4, low)

- HARD 0 (H2, H4, H5 among them).  No `#[allow(`, `#[expect(` or
  `cfg_attr` in an added line.  No attribution in the five messages or in
  an added line; author and committer Ray on all five; no body line over
  72 columns.  `git diff 98b53a78..6d5d886d -- tools .github` is empty.
  primitives/print.rs and types/defsym_key_names.rs are not in the diff,
  and no line of SLOT_KEY_NAMES is.  `rustfmt --check` clean.
- Nothing of B3 to B7: `LISPSYM_SIZE` is 3 (alloc/symbols.rs 1138); the
  record of nil and t is three words under a CopyFromDump relocation;
  `load_builtin_cells`, `install_lispsym_cells` and
  `dump_builtin_symbol_cells` stand; no key list is touched.
- GNU's names and lines in the added comments checked against the
  source: lread.c 4996-5010, 5002-5004, 5141, 5449-5474, 5460-5468,
  make_obarray (15); alloc.c 3933-3946, 7330, 7441; emacs.c 1971.  Right.
- Comments that misstate: F4.

## 11. What the implementer changed of B2's text: PASS

- (a) The template's obarray is walked once, by `names ()` at eval.rs
  7101, the line after its owner is selected (7100), so with its contents
  installed; after the claim (7111) nothing walks it (4 above), and its
  cells' contents are read from what the claim saved (`saved_lispsym`).
  The plan itself puts the claim where the copier makes the clone's
  owner (part 5, "Who takes the cells").  Claiming after the copy would
  leave the clone's owner, by the rule's two facts, a bare owner holding
  every copied name and no nil or t.  Right against the rule; no state.
- (b) A copied `next` would name the copy of the template's neighbour,
  which stands elsewhere in the clone's chain: the clone's obarray is
  filled by intern_sym in the order of the walk.  Measured (scratch test
  `r483rev_report_a_clone_s_obarray_order_against_its_template_s`,
  43,671 names): the clone's mapatoms order is neither the template's nor
  its reverse; the names are the same set; the template's own order and
  rows are the same before and after its clone; the clone reads
  `((r483-in-nil-plist 1) car t "nil" t t)`.  So yes, a Lisp program in a
  clone sees another mapatoms order than in its template; the base's
  copier filled the clone by the same `intern_str` (the same lines), so
  the order differed before this round too.  What is new is nil's and
  t's own places, which are now intern_sym's and grow_obarray's, as the
  plan wants.  A template whose t is uninterned clones right
  (`r483rev_a_clone_of_a_template_whose_t_is_uninterned`: `(nil 9 car 3
  "t")` in the clone and in the template).
- (c) pdumper.c dumps lispsym's cells themselves, whatever the obarray
  holds under their names (dump_drain_copied_objects 3392-3432).  GNU
  after `(unintern "t" obarray) (fset (eq 1 1) 'car) (put (eq 1 1)
  'zz-r483 7)`, dump and load: `car 7`; head the same; base `nil nil`
  (bat/dl.*.s3; s6, s7, g2 the same way).  Right.

## 12. The three tests left with no editor: PASS

- `host_symbols_move_with_the_runtime` (ownership_tests.rs 80-117): one
  thread interns a name, another finds it and asserts `Some(made)`; with
  an editor a thread the finder's obarray would be its own editor's and
  the assertion false.
- `symbol_ids_resolve_across_serialized_host_threads` (types.rs
  4892-4934): the same across two threads, then a third makes an editor,
  collects, and finds the first symbol in the host owner it entered: its
  subject is the host obarray surviving an editor's collection.
- `a_thread_without_the_runtime_waits_at_its_first_intern` (runtime.rs
  861-865): the waiter asserts `!held()` before its first use; an editor
  made first would take the runtime at its construction and the intern
  would show nothing.
- They file `runtime-host-obarray-probe`,
  `runtime-symbol-id-thread-probe` and `runtime-frontier-intern-probe`:
  none is nil, t or an entry of globals.h (grep 0).  All three pass at
  the head (t2.out).
- Any other: by the implementer's logs (9 above) none; not run again
  here.

## 13. lex-rec: FAIL (F3, low)

- The four functions are the same instructions in bin/h482f and
  bin/h483a (od/fncmp.py, objdump by symbol, addresses and jump targets
  normalized): `alloc::mem_find` 388 rows, `conservative_values`' closure
  325, `live_small_vector_holding` 105, `DumpPrivate::marked_last` 99,
  IDENTICAL each.  (The tool reports DIFFERENT for
  `Loader::load_builtin_cells` and `mark_names`, which the round changed.)
- Not every mover is among them: F3.
- What the evidence shows: layout of what the scanned words name, and no
  instruction of the round's on the path.  My own callgrind runs at 6000
  in another work directory give the opposite direction to the log's:
  `mem_find` 14,639 calls at the base and 13,855 at the head (the log:
  15,423 to 15,815), the closure 11,336 to 10,552,
  `live_small_vector_holding` 888 to 316, `marked_last` 1,043 to 1,125.
  The round's own cost in a collection is `mark_lispsym_cell`, 279
  instructions for the run's three collections.  Whether +3.0 in one
  environment and +0.1 in the other meets the condition's words ("no
  function of the binary rises": `mem_find` rises in both, +7.3 and
  +8.3, against `live_small_vector_holding` -14.0 and -17.6) is the
  landing side's.

## 14. Anything else: FAIL (F1, medium)

## Findings

**F1 (medium).  No committed test guards `next` in the contents: neither
its save and install nor its mark.**  With `next` left out of
`copy_lispsym_contents` (the rest whole), and separately with the mark of
`next` taken out of `mark_lispsym_cell`, all 167 committed tests of
lisp::types, eval::symbol_cells, eval::variables, eval::roots,
eval::image_install, primitives::pdumper and alloc::symbols pass
(iso.nonext.txt, iso.nomarknext.txt); the review's case fails the first
and dies with SIGSEGV on the second.  No editor of a library test has a
symbol after nil or t in a chain: in the `-Q` image their buckets are
`(nil)` and `(t)`, an intern pushes before them, and only a growth past
32,768 names puts a symbol after.  Part 5's third walk (an inactive
obarray's chain past a lispsym cell reached from the saved `next`) and
the reason `next` is a content at all are so unguarded in the library;
cli_parity's growth test reads the chain in one editor and depends on a
collection falling between the growth and the read.  Smallest
correction: one library test, two editors, the first's obarray grown so
that nil and t each stand before a symbol nothing else names, collections
in the second, the first's chains and plists read after
(scratch/r483rev/tree/src/lisp/types/ownership_tests.rs, the first test
after "The review's scratch tests"; 0.3 s).

**F2 (low).  Two counts a Lisp program reads changed and are not in the
plan or the log.**  After `-Q --batch` (bat/out.*.gc, out.*.names):
`strings-consed` 75,114 at the base and 75,115 at the head,
`string-chars-consed` 6,080,682 and 6,080,689 (one string of seven
characters more, the size of the name "unbound" that the dumping
process's define_symbol now makes; not traced further);
`(garbage-collect)`'s `(strings 32 1721 406)` and `(string-bytes 1
48178)` at the base, `(strings 32 1719 408)` and `(string-bytes 1 48174)`
at the head: two strings and four bytes fewer in use, the size of nil's
and t's names, which are made at the load now (why they leave the count
was not traced).  The names are alive: after 400,000 kept strings and three collections `(symbol-name
nil)` and `(symbol-name t)` read "nil" and "t" and both are found by
intern, on the release and on the worktree's gate build, plain and under
EMAXX_GC_VERIFY=1.  B1's "As built" note records counts of this kind.
Smallest correction: the two in B2's "as built" note.

**F3 (low).  The log's "The movers are the conservative stack scan's
functions alone" (section 7) is not what fn.out shows.**  lex-rec, PAD
min and 1000: besides the four, `alloc::mark_stack::<...
weak_hash_reachability ...>` +0.9 and +0.9, `LispReachability::mark`
+0.5 and +0.4, `trace_pending` +0.3, `collect_active` -0.5, and
`NativeHeap::collect_below_stack_top` -0.4 and -0.5.  The first four are
the same instructions in both releases (128, 334, 10,189 and 293 rows,
IDENTICAL); `collect_below_stack_top` is not (4,987 against 4,978 rows:
it holds the collection's roots, which the round changed) and it falls.
And "392 more candidate words reach mem_find" is one session's: here 784
fewer (13).  Smallest correction: the log's sentence, with the
other movers named and the count given as one environment's.

**F4 (low).  Comments and messages that misstate.**
- types/symbols.rs 760-764 (`follow_active_editor`): "The cost: one
  comparison at each store into ACTIVE ... a process with one editor
  stores the owner once, at the claim, and saves, installs and resets
  nothing."  A store of an owner that is not the cells' also calls
  `install_saved_lispsym`, which borrows and takes the Option before it
  returns: twice in every batch start (the entry's scope and the new
  owner's select), 78 instructions by callgrind, against the base's 98
  for its two switches.  The plan's "one comparison and one store of the
  owner" is not what a start pays either.  Smallest correction: the
  comment (or the Option tested inline).
- types.rs 4618, `make_symbol_names_the_symbol_by_the_string_itself`:
  "An editor, in whose obarray the symbols below are interned."  The test
  interns none: it makes two uninterned symbols and looks one name up.
  The line is the one eadd1809 and 6d5d886d add to 55 tests.
- eadd1809's message: "three more" tests of symbol_cells use the fixture
  (two: eight in all; the log says so), and "eleven of types::tests" by
  one line (ten: the eleventh is nil_and_t_count_as_symbols, which the
  message counts with the scopes).  Not amendable: for the round's
  record.

## Outside the round

- print.c: with print-gensym an uninterned Qt prints `t`, GNU `#:t`; base
  and head alike (bat/out.*.b4).
- nil's plist after `-Q`: GNU `(event-symbol-element-mask (nil 0)
  event-symbol-elements (nil) modifier-cache ((0)))`, base and head nil
  (bat/out.*.b1).
- `(aset (symbol-name nil) 0 ?N)` stores into Qnil's name on base and
  head (a `nil` read after is a new, void symbol); GNU dies with SIGSEGV
  there (bat/aset.el).
- lisp::primitives::tests::dump_emacs_portable_restores_context_and_reports_native_image_limit
  fails run alone at the head here (t3.out, 28.9 s: iso-2022-7bit's
  charset list in CodingSystemHashTable), as m2/NOTES.md 98 and r453's
  log record for earlier bases; not run on the base here.
- mapatoms visits 17,833 names after `-Q`, GNU 18,156.
- eval/coding.rs 253-254 and primitives/fontset.rs 510 intern "nil" and
  "t" by name, so in an editor whose Qt is uninterned they answer another
  symbol than Qt (the log names the two sites).
- A panicking library test poisons the runtime for the tests after it in
  the same process ("Lisp runtime panicked while active"): one failure
  in a shard shows as many.
