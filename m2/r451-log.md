# Round 451: the mirrors plan's stage R17a5, forwards as relocated words; the C variables not made in image mode (M2, A4.1)

Worktree /home/user/emaxx-r451, branch wip/r451, from ceea460d (round 450
landed).  Plan: docs/plans/mirrors-registries.md R17 (census, decision,
R17a5), §4 T1-T3.  GNU: /home/user/emacs (636f166c).  Base release:
bin/r450b.  Scratch: scratch/r451/.

## GNU (current lines)

- lread.c 5496 defvar_int, 5506 defvar_bool, 5521 defvar_lisp_nopro,
  5530 defvar_lisp (staticpro of the C variable, then
  defvar_lisp_nopro), 5540 defvar_kboard: the symbol's val.fwd is the
  static forward struct, which names the C variable by address.
- pdumper.c 1539 dump_emacs_reloc_immediate (RELOC_EMACS_IMMEDIATE: the
  variable's emacs_offset, the value and its size), 1594
  dump_emacs_reloc_to_lv (RELOC_EMACS_DUMP_LV / EMACS_LV), 1940
  dump_field_emacs_ptr (the field's word is emacs_offset of the pointer,
  RELOC_DUMP_TO_EMACS_PTR_RAW).
- pdumper.c 2276 dump_fwd_int (an immediate reloc of *intvar, the
  forward's intvar by dump_field_emacs_ptr), 2290 dump_fwd_bool (the
  same), 2304 dump_fwd_obj (an emacs reloc of *objvar unless the
  variable is staticpro'd, which dump_roots writes), 2337
  dump_fwd_kboard_obj (type and offset alone), 2351 dump_fwd.
- pdumper.c 5377 RELOC_DUMP_TO_EMACS_PTR_RAW: the word plus
  emacs_basis; 5536 dump_do_emacs_relocation: each emacs reloc stored at
  emacs_basis + emacs_offset.
- A C variable whose symbol makunbound made SYMBOL_PLAINVAL (data.c
  1785) is dumped only if staticpro'd (a DEFVAR_LISP); a DEFVAR_INT's or
  DEFVAR_BOOL's is zero in the loading process (static storage).

## The tests (before any change)

- cli_parity `the_c_variables_answer_as_gnu_s_after_a_dump_and_a_load'
  (a guard): a session sets throw-on-input, parse-sexp-lookup-properties
  by default, attempt-orderly-shutdown-on-fatal-signal, strings-consed
  (10^9), overriding-terminal-local-map, last-prefix-arg,
  print-escape-newlines (a C variable not a key), word-wrap by default
  and nil in a buffer (a per-buffer one not a key),
  display-fill-column-indicator-column (watched), display-buffer-alist
  and font-lock-mode (two of round 450's 19 Lisp variables bound with
  C_SLOT), detaches print-escape-control-characters and print-circle by
  makunbound; after the load: the evaluator's variables, the counters
  (the set one carried, cons-cells-consed not below the dumped count,
  a store read back), the kboard's (init_kboard's: nil), the C
  variable and C's read of it, the per-buffer default and the buffer's
  value, the watcher, the Lisp variables, the detached symbols' values,
  special-variable-p of ten, a pending quit held by inhibit-quit, the
  nesting limit, a syntax-table property.  GNU's answer:

    ((nil nil zz-throw nil t nil nil nil 1600) (t t t t t) (nil nil nil t)
     (t "\"a\\nb\"" t nil t 1 55 (#<subr set-buffer-redisplay>)
      (("zz" zz-display)) zz-flm) (t zz-plain nil) (t t t t t t t t t t)
     (held excessive-lisp-nesting 4))

  The base answers the same (the test's session and probe run by hand
  on bin/r450b and GNU, outputs compared: identical).  Left out: C's
  reads of the two detached variables, where the base differs from GNU
  with or without a dump (below, "Found").
- Library: `a_loaded_process_s_c_variables_take_the_image_s_values_by_emacs_relocations'
  (the image's root slots hold no evaluator C variable; after a load
  throw-on-input 17, max-lisp-eval-depth 1234 and
  undo-inhibit-record-point t in the C variables): fails on the base
  (QuitFlag and the six others are roots).
- Library: `a_loaded_process_s_c_variables_are_the_image_s_symbols_and_forwards'
  (for_image makes no print-escape-newlines, cons-cells-consed or
  word-wrap before the load; after it cons-cells-consed is mapped and
  forwards to alloc.c's counter, print-escape-newlines mapped with
  C_SLOT, word-wrap mapped with NATIVE_BUFFER_SLOT, throw-on-input
  forwards into the loading editor's C variables and reads 17,
  last-command is kboard-forwarded): fails on the base at the first
  assertion.

## Part B (8e73e2b8): a C variable's value is an emacs relocation

- A C variable is named in the image by its offset from a basis (GNU's
  emacs_offset): `eval::emacs_word' (c_variables.rs) puts the basis in
  the word's high half and the signed offset in the low.  Bases: the
  process's statics, relative to lispsym (alloc.c's counters, the
  fault handler's bool; lispsym's own entries were already offsets from
  it); an editor's CVariableCells, relative to its storage; and
  symbols_with_pos_enabled, which lives in the editor's symbol table
  (lisp.h's EQ reads it there through ACTIVE_POS_FLAG), offset 0 of a
  third basis.  `CPlace' is what a word names in a process (a variable,
  as a LispFwd, or the word holding current_kboard); `c_place_at'
  resolves a word against the loading process by `offset_of!' of each
  field (typed: no raw byte store), `emacs_word_of' the reverse.
- Dumper: dump_roots writes the seven DEFVAR_LISPs' values
  (quit-flag, inhibit-quit, throw-on-input,
  overriding-plist-environment, load-path, case-fold-search,
  inhibit-changing-match-data: lread.c's defvar_lisp staticpro's each)
  as emacs relocations of their words, through
  `dump_roots.rs::dump_lisp_variables' (the anti-cheat roots check
  reads that file); dump_symbol and dump_symbol_cell write a forwarded
  int's, bool's, counter's or static bool's value as dump_fwd_int and
  dump_fwd_bool do (`dump_fwd_value'; a DEFVAR_LISP's is staticpro'd,
  dump_fwd_obj writes none).  On disk an emacs relocation of a C
  variable has (basis + 1) << 16 in its kind word and the offset as
  its target (image.rs EMACS_RELOC_BASIS_SHIFT).
- Loader: phase 6 resolves each such relocation to the loading
  process's variable, refusing one that names none or whose kind does
  not fit (an immediate for an object variable is a Lisp word, for an
  int the integer, for a bool non-zero), into LoadedImage.variables;
  install_image stores the editor's where install_root_slot stored the
  roots, then refreshes the depth gate and the buffers' copies of
  undo-inhibit-record-point (what update_forwarded_eval_cell did for a
  record's value); pdumper/mod.rs stores the process's (counters) where
  it restored the counters from the records, after the loader's own
  allocation.
- Root slots: retired 2-6 (QuitFlag, InhibitQuit, ThrowOnInput,
  OverridingPlistEnvironment, LoadPath), 65 CaseFoldSearch, 66
  InhibitChangingMatchData (C variables' values), and 24 CharsetList
  (named for `charset-list', a C variable; it held nil and installed
  nothing).  Kept, from 7 to 64: LoadsInProgress (lread.c's static
  Vloads_in_progress), LocalTimeZoneRule (timefns.c's tz state),
  FrameAndBufferState, CurrentGlobalMap (keymap.c's
  current_global_map), the finalizer heads, the root groups
  (staticpro'd C objects that are no variable: Vbuffer_alist,
  this_command_keys, raw_keybuf, recent_keys, the charset and coding
  tables, Viso_2022_charset_list, the standard tables, Vfontset_table,
  Vface_alternative_font_*_alist (xfaces.c staticpro, not DEFVARs),
  fringe bitmaps, compositions, labeled restrictions, last thread
  error, font sort order, remembered scalars, syntax codes, the
  unicode menu case table, the interval hooks, QSFundamental, the font
  style table, Vemacs_mule_charset_list, Vprin1_to_string_buffer,
  Vminibuffer_list), and DetachedForwardedVariables: the values of C
  variables whose symbol makunbound detached and which have no storage
  of their own (C_SLOT variables keep their value in the symbol's
  cell; detached, the table is the only place of the C variable's
  value; §2.1's deviation, gone when each DEFVAR has a field).  It is
  the one kept slot that holds C variables' values (see the criterion).
- Tests converted (T1): explicit-root tests that dumped their graph
  under RootSlot::LoadPath use LoadsInProgress; the roots test's
  QuitFlag 42, InhibitQuit t and ThrowOnInput `cdr' use
  LocalTimeZoneRule, FrameAndBufferState and LastThreadError (single
  slots without validation), every assertion kept; the removed-slot
  test also asserts codes 2-6, 24, 65, 66 are refused.
- A failure seen and not this round's: primitives::tests'
  dump_emacs_portable_restores_context_and_reports_native_image_limit
  fails at `root group CodingSystemHashTable' (iso-2022-7bit's charset
  list order) on Part B and on the base alike in this session (base
  built from ceea460d in a separate tree, run alone: the same failure),
  run as root; the gate runs as another user.

## Part C: forwards as relocated words, no C variable made in image mode

- image_state admits every state but BUILTIN; the cell's forward kind
  or kboard offset bits are an image cell's too (image_cell_words'
  FORWARD_BITS).  A mapped FORWARD or KBOARD_FORWARD cell's value word
  is its forward's image word with a RELOC_DUMP_TO_EMACS_PTR_RAW
  (dump_field_emacs_ptr); the loader's relocate_symbols, in the
  raw-pointer branch only (no cost to the hot path), reads the cell's
  header, resolves the word and checks the place fits the header's
  kind (image_header_forwards_to) before writing the pointer.  A void
  kboard variable is written plain, as its record is.
- Records (the cached keys, which a process made for an image still
  makes): the record's flags word carries the cell's C variable state
  above GNU's flags (RECORD_HEADER_SHIFT 16: C_SLOT,
  NATIVE_BUFFER_SLOT, FORWARD, KBOARD_FORWARD, STORE_EFFECT,
  BUFFER_SLOT, STORE_CONVERTS, and the forward's kind or kboard offset;
  FLAG_C_SLOT, bit 15, is gone), and its val word the forward's image
  word with its relocation; install_symbol installs the header's slot
  and store bits and forwards the symbol (forward_to,
  forward_to_kboard).  So NATIVE_BUFFER_SLOT comes from the image
  (round 450's fault stays fixed: the slot test passes), and the
  kboard variables are forwarded and bound to the loading kboard's
  init_kboard fields by their records; init_kboard_after_load keeps
  only the parent of local-function-key-map.
- construct: mark_forwarded_variables (with connect_forwarded_eval_
  cells and connect_kboard_variables) and the per-buffer slots' marking
  run in `new' only, first in init_once_and_syms_of (after the builtin
  mark, so that the C variables are no BUILTIN symbols in a process
  that dumps either); init_kboard's two maps are set in the first
  kboard's fields directly (kset_*), in both kinds of process.  A
  process made for an image starts its C variables as static storage
  (CVariables::static_storage: max-lisp-eval-depth 0,
  case-fold-search nil, every other nil or false), which the
  relocations set; forget_undumped_c_variable and release_forward are
  gone (a detached int or bool is simply not relocated, as in GNU);
  the fault handler's static bool is set false before the process's
  relocations (static storage), as forget_undumped did for a detached
  one.
- The test device that dumps explicit roots (cfg(test)) writes the
  C variables every image carries (the DEFVAR_LISPs, and the
  evaluator's ints and bools by CVariables::scalar_variables, cfg(test)),
  since the process that loads it starts them at zero: a test that
  loads such an image and evaluates needs a nesting limit.
- Tests converted: image_refills_the_buffer_local_c_variables asserts
  the loading process's words before the load are static storage's
  (nil, false) where it asserted the C initializer's (t, false).
- Tests fixed on the way (two Test commits before the change):
  print-escape-newlines is a cached key, so the tests name
  history-delete-duplicates (GNU and the base answer t after a load);
  the forwards test asked DUMP.contains of a symbol's word, which is an
  offset from lispsym, and now asks of its cell's address.  d2bf24e6
  and 501a9b8c were committed with one line rustfmt wraps (the format
  check was not run before them; the next commit carries the wrap).

## The criterion (round 446's tally on Part C, scratch tree, not committed)

The tally (census_reasons, CENSUS R/M in dump_symbol, the loader's
object kinds and symbol_of_record's lookups) on a copy of the Part C
tree in a scratch directory (/home/user/r451-base, its own target), a
gate build and its image (tools/build-image.sh); classified by
lisp.h's KEY_NAMES and the generated gnu_c_forwarded_variables.

- The dumper writes **1,132 symbol records** (round 450: 1,454) and
  maps **16,869** (round 450: 16,547): 16,547 as before, **303 C
  variables** (the 7 counters FORWARD among them, each forwarding to
  its static by a relocated word; 20 NATIVE_BUFFER_SLOT, 5
  TRAPPED_WRITE, 3 CONSTANT, the rest C_SLOT), and **the 19 Lisp
  variables round 450's records bound with C_SLOT** (mapped: R17a5's
  admission of C_SLOT maps them, as round 450 said).
- Records by origin: **1,130 cached keys** (the 12 FORWARD and 14
  KBOARD_FORWARD C variables among them, each record with its forward
  as a relocated word), and **2 the process resources intern**:
  `us-ascii' (the terminal's safe_terminal_coding, init_tty) and
  `main-thread' (thread.c's DEFVAR_LISP, which construct binds in both
  kinds of process to the process's main thread, and the loader
  resolves the image's main thread to it; round 450 counted it among
  the 304 C variables).  No other origin.
- At the load (EMAXX_CENSUS=1 `-Q --batch --eval nil', env -i): object
  starts Symbol 1,132, BuiltinSymbolCells 2, Obarray 1, Buffer 4,
  Marker 12, Overlay 4, TextProperties 19, Frame 1; symbol_of_record
  finds all 1,132 by name (existing=true), makes none.
- Root slots: no evaluator C variable's value (codes 2-6, 65, 66
  retired, and 24); DetachedForwardedVariables is kept and holds the
  values of detached C_SLOT variables (none in the -Q image), which
  have no storage of their own: the criterion holds for every C
  variable with storage, and this slot is the exception until each
  DEFVAR has a field (§2.1).

## Checks (gate profile, run as root in this session)

- pdumper library tests: 77 passed on cfb98250 (the two new ones among
  them); on 8e73e2b8 76 passed and the forwards test failed (its for
  Part C); both new tests under EMAXX_GC_VERIFY=1: passed.
- Library groups image, dump, forward, kboard, detached on Part B; and
  anti_cheat, forwarded, keyboard, kill_all, local_variable,
  buffer_local on Part C (112 passed): no failure but
  dump_emacs_portable_restores_context_and_reports_native_image_limit,
  which the base fails the same way here (above).
- cli_parity `dump' on 8e73e2b8: 16 passed (the guard among them);
  `dump image detached kboard' on Part C's tree: 19 passed (the guard,
  round 446's two, round 385's detached test, round 450's guard, round
  449's unit test); the guard under EMAXX_GC_VERIFY=1 on Part C: passed.
- clippy `--all-targets --all-features -D warnings' clean on 8e73e2b8
  and on Part C; rustfmt clean on 8e73e2b8 and cfb98250 (not on
  d2bf24e6 and 501a9b8c, test commits, one wrapped line).
- The full library suite and the full gate were not run (the landing
  side's).

## Found, not this round's

- A C_SLOT C variable's symbol detached by makunbound: C's read does
  not keep the C variable's value as GNU's does, with or without a
  dump (print-circle t then makunbound: GNU prints #1= labels, Emaxx
  does not; print-escape-control-characters likewise): the variables
  have no storage but the symbol's cell (§2.1).
- primitives::tests' dump_emacs_portable_restores_context test fails
  as root on the base in this session (iso-2022-7bit's charset list
  order after the load).

## Measurements (bin/r451 = cfb98250, relbuild.sh; bin/r450b measured again in this session)

Startup, callgrind `-Q --batch --eval nil', env -i (scratch/r451/cg):

| function | r450b | r451 |
|---|---|---|
| startup (program total) | 113,693,276 | 112,352,069 (-1,341,207) |
| Interpreter::construct (for_image) | 3,032,318 | 1,962,400 (-1,069,918) |
| pdumper_load | 83,487,375 | 83,239,403 (-247,972) |
| Interpreter::install_symbol | 573,813 | 200,298 |
| probes.sh's startup | 113,698,406 | 112,359,978 |

Probes (m2/probes/r450b-s451.txt, r451.txt), instructions a unit:

| probe | r450b | r451 | diff |
|---|---|---|---|
| native-funcall | 422.1 | 422.1 | 0.0 |
| native-apply | 422.1 | 422.1 | 0.0 |
| native-mapcar | 3,304.1 | 3,301.8 | -2.3 |
| mapcar-bc | 33,596.4 | 33,594.2 | -2.2 |
| interp-ignore | 2,962.3 | 2,961.0 | -1.3 |
| lex-rec | 44,480.6 | 44,468.2 | -12.4 |
| dyn-rec | 29,636.9 | 29,636.6 | -0.3 |
| apply-11 | 1,259.7 | 1,259.7 | 0.0 |
| callint | 1,177,814.4 | 1,175,934.1 | -1,880.3 |
| callint-p | 16,380.0 | 16,369.3 | -10.7 |
| string-match | 2,570.6 | 2,566.7 | -3.9 |
| killall | 33,821.6 | 33,821.0 | -0.6 |
| replace-match | 30,292.6 | 30,273.6 | -19.0 |
| upcase-unibyte | 7,651.5 | 6,832.8 | -818.7 |

Extras (runprobes' seven, 20000/60000 or 100000/300000): getnil 431.6
/ 431.6, plistnil 299.7 / 299.7, get 174.6 / 174.7, symname-nil 96.7
/ 96.7, make-symbol 1,111.7 / 1,890.9, intern-new 3,646.7 / 4,425.0,
priv-intern 3,101.9 / 3,881.6.  The three that make symbols read
about 779 dearer at their window: fn.py (make-symbol, PAD min,
20000/60000) puts it all in the collector (trace_pending +617.7,
mark_names +35.6, mark +28.4, collect_below_stack_top +28.0: each
doubled), and the collections counted at N (gcs-done after the probe,
base/head): 10000 1/1, 20000 1/1, 40000 2/2, 50000 2/2, **60000
2/3**, 80000 3/3, 100000 4/4, 140000 5/5, 180000 6/6 (GNU: 20000 2,
60000 3): the head's third collection falls just inside the window's
end, as round 450 saw for callint and native-mapcar; the consing a
unit is the same (memory-use-counts equal).  By function over
20000/100000 (the same collections in both), below.

By function over 20000/100000 (fn.py, base r450b against r451; the
same collections in both): make-symbol +1.8 at PAD min, -0.7 at 1000;
intern-new +1.1 and +1.8; priv-intern +0.5 and +1.2; the largest
movements are the allocator's block bookkeeping trading places
(btree balancing +2.7 against unregister_block -2.7, register_block
+2.0), no function of the symbol path rises.  **The common condition
holds**: no probe dearer than the base (callint -1,880.3, upcase-unibyte
-818.7, replace-match -19.0, lex-rec -12.4, callint-p -10.7; the rest
within ±4), the three symbol-making extras within 2 by function over a
window of equal collections, startup 1.34M below the base (expected
about 0.6M: the construction also no longer interns the 304 non-key C
variables nor runs connect_* and set_c_slot, 1.07M; install_symbol
0.37M lower with 322 fewer records).

## Status at hand-back

Commits: f8ad5733 (Test: the guard and the two library tests),
8e73e2b8 (the C variables' values by emacs relocations; root slots
2-6, 24, 65, 66 retired), d2bf24e6 (Test: non-key variables in the
tests), 501a9b8c (Test: a mapped symbol asked for by its cell),
cfb98250 (forwards as relocated words; no C variable made in image
mode).  Done: R17a5's scope as the plan states it.  The records
criterion holds (1,132: 1,130 keys, `us-ascii' and `main-thread', both
process resources); round 450's 19 C_SLOT records are mapped; the root
slots hold no evaluator C variable's value, with DetachedForwardedVariables
kept (detached C_SLOT variables' values, which have no other storage).
Left, in order: the full gate (the landing side's); R17a6 next.
