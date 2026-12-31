# Round 481: R17a7 under option B, GNU's DEFSYM symbols as lispsym's entries: the design (M2; A4.1, A4.2)

Worktree /home/user/emaxx-r481, branch wip/r481, from da5f274c.  No
source or test change: the round writes one subsection of
docs/plans/mirrors-registries.md.  GNU: /home/user/emacs (636f166c).
Base release: /home/user/emaxx-work/bin/u480a.  Scratch:
/home/user/emaxx-work/scratch/r481/ (inv/ the lists and scripts, cnt/ a
git archive of da5f274c with mark counters, never committed).

## 1. The brief's counts, checked

- KEY_NAMES (src/lisp/types/symbols.rs 179-1353): 1,130 names, none
  twice (inv/keys.txt; the compile-time check at 1880-1900 agrees).
- GNU's lispsym: /home/user/emacs/src/globals.h 1387 `extern struct
  Lisp_Symbol lispsym[1735]', defsym_name[] from 6355: 1,735 names
  (inv/gnu-defsym.txt), the first five nil, t, unbound, error, lambda
  (make-docfile's compare_globals: those five, then strcmp of the C
  name), 1,735 `#define iQ' lines.
- 759 keys are in GNU's list, 371 are not (inv/keys-not-defsym.txt),
  976 of GNU's entries are not keys (inv/defsym-not-keys.txt).  `comm'
  of the sorted lists.  The brief's figures hold.
- GNU's list is the configured build's: make-docfile scans the build's
  GLOBAL_SOURCES, #ifdef'd DEFSYMs included.  Emaxx already holds a
  table of every DEFSYM of src/*.c, all platforms:
  src/lisp/primitives/generated_gnu_c_defsyms.rs, 2,065 entries (2,064
  names), sorted by name with the files of origin, made by
  compat/generate_gnu_c_defsym_manifest.el and checked against a fresh
  regeneration by anti_cheat.rs 1540; define_static_symbols (eval.rs
  10074) interns the entries of the files it takes for compiled.  All
  1,735 of the oracle's names are in it; 329 of its names are not the
  oracle's.

## 2. Commands (so far)

- inv/classify.py: the 371 against GNU's src/*.[chm] (DEFVAR_*, DEFUN,
  intern, any string literal).
- inv/users.py, inv/sites_by_class.py: the literal `cached_symbol!' and
  `SymbolKey::new' sites by name and by consumer.
- inv/sites976.py: the Rust calls that take a literal naming one of
  the 976.
- GNU and the base, `-Q --batch --eval' of sxhash-eq of six symbols,
  `(garbage-collect)', symbols-consed and gcs-done (GNU under ulimit -v
  3000000 and timeout 60; the base under env -i):
  GNU `(0 15 60 45 5634 17690)', `(symbols 48 1736 0)', `(18333 2)';
  the base `(0 15 26495848936272 26495848911076 26495845522214
  26495848922093)', `(symbols 48 1134 4)', `(18002 1)'.

## 3. The inventory's counts (scripts in scratch/r481/inv)

- `cached_symbol!' (lisp/mod.rs 24-31) and `SymbolKey::new' literal
  sites: 2,812 in src (18 name `SymbolKey::new'), 2,648 outside tests
  (1,881 of the 759 over 743 names, 767 of the 371 over 340 names),
  164 in tests; 1,094 names in all, 3 more through KEYBOARD_VARIABLES
  alone, 33 names with no site (users.py prints them).
- Consumers outside tests (sites_by_class.py): symbol_value_key 591
  (163 DEFSYM keys, 428 others), set_symbol_value_key 172 (39, 133),
  set_global_binding_key 61 (17, 44), `is' 179, `is_key' 220, `.symbol
  ()' on a literal 223, `.with (' on a literal 83 and on a parameter
  16, position_in 8, name 2, held 1 (purecopy.rs 271).
- The 371 (classify.py): DEFVAR_LISP 224, DEFVAR_BOOL 55,
  DEFVAR_PER_BUFFER 26, DEFVAR_INT 21, DEFVAR_KBOARD 13 (339 C
  variables); DEFUN names 5 (run-hooks, defalias, format-message,
  set-buffer-redisplay, this-command-keys-vector); intern_c_string
  at syms_of_keymap 5 (mouse-1..5); 22 names in no C file
  (inv/classes-full.txt).
- The 976 (sites976.py): 398 named by a literal a call takes (1,295
  sites: Value::symbol 306, LispError::WrongTypeArgument 250,
  wrong_type_argument 209, Value::Symbol 92, ...), 16 by tests alone,
  562 by none.  The 759 keys named by a non-key literal too: 275 names,
  1,261 sites (Value::symbol 413, Value::Symbol 157, WrongTypeArgument
  153, wrong_type_argument 94).
- The 976 in the base's -Q image: gcw/missing.el in both binaries.  GNU
  lacks 4 of its 1,735 in the obarray (unbound and the three it
  uninterns); the base lacks those and 42 more: :autohint :embolden
  :hinting :hintstyle :lcdfilter :minspace :rgba XdndActionAsk
  XdndActionPrivate bottom-margin ctrl direct-color expose freetype
  freetypehb ftcr ftcrhb gray-scale imitate-pager landscape
  modifier-value monospace orientation pdf portrait pseudo-color
  raise-and-focus really-fast resize-mode reverse-landscape
  reverse-portrait sans "sans serif" sans-serif theme-name top-margin
  true-color undefined-color vendor-specific-keysyms when-mapped
  x-gtk-map-stock xinput2.

## 4. The marks of one collection by class (scratch/r481/cnt)

cnt/ is `git archive' of da5f274c with inv/apply_count.py (a counter
in mark_object: symbols by class, heap or mapped, calls and already
marked; inv/gccount.rs), release build with its own image
(tools/build-image.sh with ../emacs linked beside the copy).  `env -i
... EMAXX_GCCOUNT=1 emaxx -Q --batch --eval (garbage-collect)':

| class | found | marks | already marked | where |
|---|---|---|---|---|
| keys that are DEFSYMs (759) | 759 | 46,375 | 45,616 | heap |
| keys that are not (371) | 371 | 3,098 | 2,727 | heap |
| DEFSYMs that are not keys (976) | 930 | 11,610 | 10,682 | mapped |
| every other symbol | | 124,008 (+5 heap) | 108,065 | mapped |

The keys take 49,473 (round 453 counted 49,479 on 970106c6).

## 5. GNU's lispsym loop and sweep (callgrind, gcp/gc.el 10 and 30)

GNU 52,946,596 a collection.  visit_static_gc_roots 18,542 self a
collection, calling mark_object_root_visitor 2,619 times (1,735
lispsym, 732 staticpro, 152 from the two buffer roots);
mark_object_root_visitor 52,380 self (20.0 a call); the lispsym
loop's calls 146,250 inclusive (84.3 an entry); sweep_symbols 12,230.
The base (bin/u480a): 27,772,920 a collection (unit.py gc.el 10 30;
round 453's base 27,788,139), startup 111,476,234 (`-Q --batch --eval
nil').

## 6. Key reads on the probes (scratch/r481/kr)

kr/sites.py: every load of ACTIVE_KEYS in the base release (`mov
%fs:0xffffffffffffeea8', 2,376 sites) with the slot read after it:
1,466 sites of DEFSYM keys, 740 of the others, 170 whose slot the
pattern does not find (an index in a register: position_in's loops).
kr/keyreads.py: callgrind --dump-instr=yes at two counts, the
executions a unit of each load.

| probe | DEFSYM keys | other keys | unplaced |
|---|---|---|---|
| lex-rec | 30 (&rest 15, &optional 15) | 0 | 0 |
| dyn-rec | 30 (the same) | 0 | 0 |
| interp-ignore, apply-11, mapcar-bc | 0 | 0 | 0 |
| callint | 1,529 | 1,953 | 606 |
| callint-p | 6 | 7 | 0 |
| killall | 71 | 126 | 0 |
| string-match | 0 | 1 | 0 |
| replace-match | 61 | 57 | 15 |
| upcase-unibyte | 3 | 1 | 0 |

The disassembly (bin/u480a): funcall_interpreted_lambda's `&rest'
test at 75ee49 is the thread-local's load, test, je, the slot's load
(0xa0), test, je, sub (lispsym's base), cmp, je: 9 instructions, and
`&optional' 9 more; function_head (b86fe0) pays 8 a key.  A key as a
constant is cmp and a jump: 2.

## 7. GNU's answers for the stages' test rows (scratch/r481/gt, gcw)

- `(unintern "t" obarray)' in a session: GNU and the base answer `(t
  nil nil t t nil nil overlay)' for gcw/un.el (t uninterned,
  intern-soft nil, a new `t' not eq to Qt; the same for `overlay' and
  type-of).  After a dump of that session and a load (gt/t1.el,
  t2.el): GNU and the base `(t nil t t)' (a `t' interned anew by the
  load's reading).
- gt/a.el dumped, gt/b.el after the load.  GNU: `(1 2 car nil t 7 t nil
  comm 60 45 5634 4152)' and `(1 (symbols 48 1736 0))'; in -Q `(nil nil
  nil nil t nil nil comm comm 60 45 5634 4152)' and `(1 (symbols 48
  1741 0))'.  The base: the same but the four sxhash-eq numbers
  (addresses), the weak table's count 0 (the uninterned `ctime' is
  freed) and symbols 1134 / 1139.

## 8. The switches (scratch/r481/cnt with inv/apply_switch.py)

The patch appends a line to scratch/r481/sw.log at each
switch_lispsym_contents (S, with whether a holder was saved and
whether saved contents were installed), each Symbols::default (D), each
Drop for Symbols (X, with the obarray's count and the filled slots),
HostSymbols::new (H) and each mark_names (M, the count and whether the
table has saved contents), with the pid and the thread's name.
inv/swstat.py sums a log.  The mark counter of section 4 is inert
without EMAXX_GCCOUNT (the first library run aborted in
lisp::eval::roots' alternate-stack tests with it active).

- One batch process (target/gate/emaxx -Q --batch, two collections;
  pw/prod.log): D S D X(2 names, 0 slots) S, then at the first
  collection H D; each collection M of the editor's table twice and of
  the host's once (2 names).  The dumping process the same.
- The library, gate profile, two test threads: slow (about 650 tests
  in the first 70 minutes with cli_parity beside it); the figures in
  the plan are of the tests run when it was committed (the status
  section below gives the last snapshot).
- cli_parity (328 tests): every child 2 switches, at most 3 owners, no
  save or install.

## 9. Decisions, and what was rejected

- lispsym is GNU's list exactly (not a subset): the index is Lisp's
  (sxhash-eq), the membership is Lisp's (42 names, the weak table, the
  counts).  A table a target, generated; S2 for macOS.
- The 371 stay slots (candidate (a)).  Rejected: lispsym entries GNU
  lacks (an invention); their reads as GNU's forwarded C variables in
  this plan (767 sites, each a field and a forward: no stage owns it;
  it is A3.8's).
- One key type with a run-time test of its kind: rejected (2
  instructions on every read through a function that is not inlined,
  dearer than the base for the 371).  Two types and generic consumers.
- The contents of a cell are the whole cell but the mark: the name
  (per-editor images), `interned', `next'.  Rejected: keeping "a
  lispsym cell ends its chain" (1,735 cells in 2^15 buckets collide,
  and GNU's chains run through them); the process's names kept and the
  copy skipping the name word (a loading process would have to make
  1,735 names before the load, which GNU does not).
- S1 is stopped for the landing side: (a) every owner defines, (b) only
  an editor, (c) one editor a process.  The stages take (b).
- Stage order: the owners and whole-cell contents (B2) before the
  image's whole cells (B3), both at three entries, so that B4 changes
  the size and the key and nothing structural.  B4 and "a key is its
  index" are one stage: with the 1,735 defined, a slot of a DEFSYM key
  filled by intern before the load would name a symbol the load then
  replaces.
- 64f907bd is not needed under B: its four names are DEFSYMs.
- Not designed: a mark of mapped cells by their own bit; a cache of
  name to index at run time (the index is found at compile time).

## 10. Found outside the round (one line each)

- The selected editor's obarray is marked twice a collection (its
  interpreter's mark_roots and mark_scope_roots' ACTIVE): two M lines
  of one table a collection in a batch process.
- 33 of KEY_NAMES' names have no site and are interned at every start.
- 42 DEFSYM names the Linux oracle interns are not interned by Emaxx
  (the manifest's compiled-files rule); B4 brings them.
- `(sxhash-eq 'lambda)' is 60 in GNU and an address in Emaxx; B4.
- A weak-key table's uninterned DEFSYM key is freed in Emaxx and kept
  in GNU (`ctime': 1 against 0); B4 (round 448's line, a row now).
- symbols-consed after -Q --batch is 18,333 in GNU and 18,002 in
  Emaxx; gcs-done 2 against 1 for the same form.
- docs/plans/d4-native-subrs.md 930 and 969 call purify-flag "a
  DEFSYM"; GNU has DEFVAR_LISP ("purify-flag") and no Qpurify_flag.
- The C_SLOT variables' GNU form (the forwarded C variable, §2.1) is
  owned by no stage of any plan: 339 keys, 767 sites.
- After `(unintern "t" obarray)' in one editor of a test process, t's
  `interned' is the process's today; B2 makes it the editor's.
- In the scratch cli_parity run
  a_dumped_native_compilation_unit_answers_as_gnu_s_after_a_load_and_a_second_dump
  failed on the scratch copy's ../emacs link (section 11): the test
  needs the GNU tree beside the repository as a directory.

## 11. The switches, final (section 8's runs)

- cli_parity ran whole: 327 passed, 1 failed
  (a_dumped_native_compilation_unit_answers_as_gnu_s_after_a_load_and_a_second_dump:
  GNU's "Error using execdir" on the path through the scratch copy's
  ../emacs link, the scratch layout's and not the tree's).  960 child
  processes logged: 957 switch twice, one four times (four owners, two
  editors in turn), two with torn lines; 1,918 switches, none saving or
  installing; 959 entry scopes dropped with nil and t alone and no slot
  filled; no host obarray above 2 names.
- The library was stopped by me (pid 23700 and its cargo, 23690) at
  845 tests passed of 3,923 (name order, two test threads; one failed,
  byte_compile_file_reports_an_unwritable_target_like_gnu, root's
  writable directory, as rounds 452 and 453 saw): 1,242 owners made,
  1,257 switches (886 with nothing saved or installed, 355 saving a
  live holder, 6 installing saved contents, 10 both), the most on one
  test's thread 61
  (anti_cheat::gate_tests::bare_runtime_rejects_gnu_elisp_owned_definition_forms),
  205 on unnamed threads the tests start; 143,335 table marks, 3,200
  of a table with saved contents; owners dropped: 1,226 editors' with
  all 1,130 slots filled, 4 with fewer (image copies), 6 bare owners
  that interned (eval/symbol_cells.rs's tests), 1 bare and empty; the
  host obarray reached 39 names (table marks at 17, 36, 37, 38 and 39
  names: 2, 66, 3, 4 and 38,581).  The other 3,078 tests are not
  counted: the rate was 10 to 35 tests a minute.
- A copy of 83,280 bytes is 83,330 instructions under callgrind
  (mc/mc.c, glibc's `rep movsb', 100 and 300 copies).

## 12. Status at hand-back

Commits on wip/r481 (pushed): f1e82a76 "Plan: R17a7 under option B, the
DEFSYM symbols as lispsym's entries" and dcbe8e8b "Plan: the switches
of lispsym's contents over all of cli_parity" (the counts of section
11 in the plan's paragraph).  Only docs/plans/mirrors-registries.md
changed: the heading of R17, one sentence in its decision paragraph,
R17a7's held note, the new subsection "R17a7 under option B (round
481's design)" with its eleven parts, R17a8's item rewritten, and the
stage summary's R17a row.

Done: the eleven items of the brief.  Left to the landing side: S1 and
S2.  Not done: the library's switch count past its first 845 tests
(the patch is inv/apply_switch.py, the summary inv/../swstat.py; the
scratch build's target was removed to free the disk, 3.9 GB).  No
source and no test was changed; no probe table was run (the key reads
a unit of section 6 are callgrind counts of the base alone).

## 13. After the hand-back: the landing side's decisions, the Darwin table, the keys whose kind differs

Decisions written in: S1 = (b), S2 = (i).  Commit ca8b4f8c "Plan:
R17a7 under option B, the two decisions and the keys whose kind
differs by target" (pushed).

### make-docfile and the two lists (scratch/r481/dw)

- GNU's rule: src/Makefile.in 714-716, `$(libsrc)/make-docfile -d
  $(srcdir) -g $(doc_obj) > globals.tmp'; doc_obj = $(base_obj)
  $(NS_OBJC_OBJ) (465-486).  make-docfile.c 788-815: a name ending in
  `o' is opened as `.c', then as `.m'; the sources are read, not the
  objects, and not preprocessed.  compare_globals 625-655.
- dw/docobj.py MAKEFILE [VAR=VALUE ...] prints $(doc_obj) of a
  configured Makefile with its variables expanded.
- Linux: `python3 docobj.py /home/user/emacs/src/Makefile' gives 93
  objects (dw/linux-objs.txt); `/home/user/emacs/lib-src/make-docfile
  -d /home/user/emacs/src -g $(cat linux-objs.txt) > linux-globals.h';
  `cmp linux-globals.h /home/user/emacs/src/globals.h' is silent: the
  whole file, 349,277 bytes, is reproduced, defsym_name[] with it
  (1,735).  GNU's tree was not written (git status clean).
- Darwin: the object list two ways, equal (cmp): (1) docobj.py over the
  Darwin oracle rebuild's own Makefile, extracted from the repository's
  docs/handover/2026-09-30-shared-reader-draft/gnu-macos-rebuild-20261001.tar.gz
  (gnu/src/Makefile) into dw/mac/; (2) docobj.py over the Linux
  Makefile with `XMENU_OBJ=' `XOBJ=' `XGSELOBJ=' `NOTIFY_OBJ=kqueue.o'
  `WINDOW_SYSTEM_OBJ=fontset.o fringe.o image.o' `FONT_OBJ='
  `NS_OBJC_OBJ=nsterm.o nsfns.o nsmenu.o nsselect.o nsimage.o
  macfont.o', the values configure.ac gives for the recorded
  configuration (lines in the plan's table).  86 objects
  (dw/darwin-objs.txt): dispnew frame scroll xdisp menu window charset
  coding category ccl character chartab bidi cm term terminal xfaces
  emacs keyboard macros keymap sysdep bignum buffer filelock insdel
  marker minibuf fileio dired cmds casetab casefiddle indent search
  regex-emacs undo alloc pdumper data doc editfns callint eval
  floatfns fns sort font print lread emacs-module syntax bytecode comp
  dynlib process gnutls callproc region-cache sound timefns atimer
  doprnt intervals textprop composite xml lcms kqueue profiler
  decompress thread systhread sqlite treesit itree json fontset fringe
  image nsterm nsfns nsmenu nsselect nsimage macfont (the last six
  `.m').  `make-docfile -d /home/user/emacs/src -g $(cat
  darwin-objs.txt) > darwin-globals.h': lispsym[1661];
  dw/darwin-defsym.txt.  1,628 common with Linux, 33 Darwin's alone,
  107 Linux's alone.
- Cross-check (dw/xcheck.py): the Darwin native-subr table's 1,445
  names are each a DEFUN of a file of the list; none is a DEFUN only of
  files outside it; files of the list with DEFUNs and none in the
  table: atimer.c (a debug DEFUN) and sound.c (HAVE_SOUND off; its
  DEFSYMs are still entries, the file being in base_obj).  The Linux
  table (1,455) against the Linux list the same, with atimer.c alone.
- Evidence limit: no Darwin globals.h is on this machine or in the
  archive (it holds Makefile and config.h); the Darwin table is
  derived and unconfirmed until a Mac's regeneration test.

### The keys whose kind differs (17; the brief's count was 16)

Of 1,130 keys: 744 in both tables, 369 in neither, 15 in Linux's
alone, 2 in Darwin's alone.  Linux's alone: the 14 inotify.c aspects
(access all-events close close-nowrite close-write delete-self
dont-follow modify move move-self moved-from moved-to onlydir unmount;
`move' is also pgtkterm.c's, compiled on neither) and tool-bar-style
(xsettings.c).  Darwin's alone: frame-title-format, icon-title-format
(nsfns.m).  Sites: the 14 at eval/threads.rs 5927-5951, in
inotify_mask_from_flags (5921-5975, `#[cfg(target_os = "linux")]');
tool-bar-style at primitives/dispatch/display.rs 7269 (both targets);
the two at eval/tests/eval_01.rs 7434 and 7437 (both targets).  B1's
rule: a site's name is checked against its own target's table; three
sites take their macro arm by `cfg'; nothing beyond `cfg'.  B7's
sites: 988 name an entry of both tables, 3 an entry of Linux's alone
(MULTIPLE, mono, underline), 3 of Darwin's alone (dark, retained
twice).

### A bare owner in production: none found

Scope entries: batch.rs 94, 165, 471, 500; lisp/mod.rs 1271; tty.rs
574; each constructs its editor next.  The log of section 11: 959
scopes dropped with nil and t alone and no slot filled, no child's
table between 3 and 1,131 names.  In the library the host obarray's
34 names appear between lines 27623 and 27629 of sw-libonly.log, two
collections of lisp::alloc::root_buffer_tests' first test (alloc.rs
1608), which holds an interpreter itself: the test on the other
thread may have interned them; the log does not say which.

### The stages now

B1 the tables and the keys split in two (300 + 881 mechanical sites);
B2 only an editor holds lispsym, whole-cell contents (400); B3 the
cells dumped whole and copied in (400); B4 the 1,735 entries with the
collector, a DEFSYM key's slot filled from its cell (400); B5 a key
is its index, the deletions (300); B6 the 371 at first use, no symbol
record (400); B7 intern sites read the key (mechanical, 988).  B4 was
split: with the entries defined, a slot filled by Fintern before the
load would name a symbol the load replaces, so B4 fills a DEFSYM
key's slot from its cell (one stage's bridge) and B5 deletes the
slot.

## 14. The fix pass after the review (m2/r481-review.md, F1 to F12)

Commit 24e0e2bf "Plan: R17a7 under option B after its review" (pushed;
the branch also holds 69243ad9, the landing side's HANDOVER.md commit,
taken by fast-forward and not touched).  Each finding was checked
against da5f274c's code and GNU before it was written.

- F1, applied with one difference.  At B4 the slot keys are heap
  records (sweep_symbols counts them, alloc/symbols.rs 1550), so the
  row is B6's.  The difference: for the row as decided,
  `--eval "(princ (nth 2 (assq 'symbols (garbage-collect))))"', GNU
  answers 1737 and the base 1135 (run now); 1736 and 1134 were the
  round's other form.  B6 states both and leaves the free count
  unasserted (the base's 4).
- F2, applied.  Confirmed: hash_tables.rs 813-819 `Value::symbol
  (name)'; eval.rs 8370 and image_install.rs 326 `Value::Symbol
  ("wall".into ())'; bootstrap.rs 79 reads `syntax-table' by its key.
- F3, applied.  (a) The rule needs no bit: an editor's owner is
  always the cells' owner or holds Some in `Symbols.lispsym'; a bare
  owner never claims, so it is neither.  Checked against every store
  into ACTIVE (types/symbols.rs 1628, 1638, 1793, 1803; 2091 stores
  none), `Drop for Symbols' (1573-1590), the lender's follow (1549)
  and the copier (eval.rs 7080-7098, 7419).  The one addition is the
  claim's explicit call at the two constructions.  (b) B2's step for
  nil and t at the load, deleted in B3.  (c) The walks listed:
  deep_clone_image (7085, 7094-7098), copy_symbol (4866-4868), the
  dying editor's lookup (eval.rs 7672; variables.rs 161-180: found
  in this pass, not in the review), mark_names, and the tests that
  read an owner by its handle (variables.rs 5257, 5435).
  anti_cheat.rs 1213's `owner.contains' is a string's, not an
  obarray's.
- F4, applied: the list of DEFSYM keys stays through B4 (729 after the
  15 without a site leave, and under cfg 15 and 2); B5 deletes it.
- F5, applied after a recount with a pattern that takes a trailing
  comma: 2,813 sites; 2,649 outside tests (1,881 and 768); 164 in
  tests (50, 114); 1,095 names; 32 without a site (17 slots, 15
  DEFSYMs, all 15 in both tables); 882 slot sites; 354; the manifest
  2,064 entries; intern-at-use on Linux 409 of the 976 and 582 of the
  759, 991, of which 988 name an entry of both tables.
- F6, applied (completion.rs 1433-1439, 1448, 1467).
- F7, applied.  mapatoms counts 18,157 in GNU and 17,834 in the base
  for one form (323 apart); symbols-consed 18,335 and 18,004 there.
- F8, applied.  The fault row, run on both: after `(unintern "top"
  obarray)', `(x-parse-geometry "80x24+10+20")''s `top' is Qtop in
  GNU, `(nil t)', and a new symbol in the base, `(t nil)'
  (dispatch/frames.rs 712).  GNU's C interns by literal 8 names that
  are entries of both tables; one of the 988 sites names one (`up',
  w32.c's).
- F9, applied: B5's criterion a grep of SymbolKey's impl; B2's counter
  remade by the stage, with its run's time (this round: 845 library
  tests in about 45 minutes beside cli_parity, cli_parity 28
  minutes); B4's statics expected none (a grep of statics and
  thread-locals whose types name a symbol: the frontier, LISPSYM, the
  counters, ACTIVE's three).
- F10, applied: lread.c 5449-5474 and 5460-5468.
- F11, applied: about 57,000 lower.
- F12, applied.  Readers of GNU_C_DEFSYMS or the manifest's file: the
  loop at eval.rs 10074 alone in src; the generator
  compat/generate_gnu_c_defsym_manifest.el and the gate anti_cheat.rs
  1509-1545 (3643, 3788); nothing in tests, tools or .github;
  docs/handover's records and docs/oracle-build-contract.md 130 name
  the file as history.
- Part 12 of the section lists what the design and the review found
  outside it, each with its stage or "outside".

## 15. The landing (the landing side's)

Decided: S1 = (b), S2 = (i) with the Darwin table made here by GNU's
make-docfile; the twelve findings of the review as section 14 applies
them.  The D4 plan's two sentences that called `purify-flag' a DEFSYM
are corrected in 1a8fd326.  Landed: wip/r481 and runtime-performance
at c72edfd7 (f1e82a76, dcbe8e8b, ca8b4f8c, 69243ad9 the CI note of
round 480, 24e0e2bf, 1a8fd326, c72edfd7 the records); main eda6f251.
The round audit against da5f274c: HARD 0, no changed line of source or
test.  No gate and no CI run: the round changes three documents.
Round 480's CI on da5f274c: the Rust run 52984391766 and the frozen
run 52984409223 passed on their first attempts.  B1 is next.
