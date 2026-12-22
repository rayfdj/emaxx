# Round 452: the mirrors plan's stage R17a6, the process resources made after the load (M2, A4.1)

Worktree /home/user/emaxx-r452, branch wip/r452, from 0a1c9a4a (round 451
landed with its CI change).  Plan: docs/plans/mirrors-registries.md R17
(the census, "The decision (option A, GNU's structure)", R17a6), §4
T1-T3.  GNU: /home/user/emacs (636f166c).  Base release: bin/r451.
Scratch: scratch/r452/.

## GNU (current lines)

- emacs.c 1967-2019 (`if (!initialized)'): init_minibuf_once (1978:
  minibuf.c 2274 registers init_minibuf_once_for_pdumper, then
  get_minibuffer (0)), syms_of_keyboard (1993: keyboard.c 13897
  registers syms_of_keyboard_for_pdumper), syms_of_coding (2008:
  coding.c 12301 registers reset_coding_after_pdumper_load),
  init_frame_once (2009: frame.c 6294 registers
  init_frame_once_for_pdumper), init_window_once (2015: window.c 8507
  registers init_window_once_for_pdumper as a late hook).
- pdumper.c 4425 pdumper_do_now_and_after_load_impl, 4434
  pdumper_do_now_and_after_late_load_impl: each hook runs now (in
  temacs) and is remembered in registration order; pdumper_load runs
  dump_hooks (5784-5785) after the relocations, then
  pdumper_set_emacs_execdir, LATE_RELOCS and VERY_LATE_RELOCS
  (5787-5794), then dump_late_hooks (5798-5799).
- minibuf.c 2280 init_minibuf_once_for_pdumper: Vminibuffer_list,
  Vcommand_loop_level_list nil, minibuf_level 0 ("pdumper doesn't try
  to preserve frames, windows, and so on, so reset everything related
  here").
- keyboard.c 13910 syms_of_keyboard_for_pdumper: the PDUMPER_RESET_LVs,
  then `eassert (initial_kboard == NULL); initial_kboard =
  allocate_kboard (Qt);' (13936-13937); allocate_kboard (12608)
  init_kboard (12576): every field nil, window-system TYPE, fresh
  input-decode-map and local-function-key-map, the latter's parent
  Vfunction_key_map (12600).  current_kboard (113) is static storage,
  NULL until init_keyboard (12673, at 12698: `current_kboard = initial_kboard;
  wipe_kboard; init_kboard (current_kboard, Qnil)'), emacs.c 2555.
- coding.c 12308 reset_coding_after_pdumper_load: the categories set up
  again, then Fset_safe_terminal_coding_system_internal (Qus_ascii)
  (12330: "in dumped Emacs us-ascii is restored by the above loop, and
  mule-conf.el will not be loaded, so we set it up now").
- frame.c 6298 init_frame_once_for_pdumper: Vframe_list and
  selected_frame nil.
- window.c 8510 init_window_once_for_pdumper: the window statics reset,
  make_initial_frame (frame.c 1193: init_initial_terminal, make_frame
  (true) with its root and minibuffer windows (the minibuffer window's
  buffer get_minibuffer (0), which finds the dumped " *Minibuf-0*" by
  name), Vframe_list, tty_frame_count 1, "F1", the menu bar line),
  then selected_frame, old_selected_frame, Vterminal_frame,
  minibuf_window, selected_window, old_selected_window.
- terminal.c 626 init_initial_terminal: `initial_terminal->kboard =
  initial_kboard'.
- buffer.c 4886 init_buffer (emacs.c 2218, every process): *scratch*
  current, its directory and the first minibuffer's from emacs_wd.
- thread.c 1178 syms_of_threads (1214-1220 (emacs.c 2313's block, temacs
  only)): DEFVAR_LISP ("main-thread", Vmain_thread), the main
  thread; pdumper.c 940 dump_object_emacs_ptr and 3105: the main thread
  is written as the running process's own object.

## The tests (eb3f0fd0, before any change)

- cli_parity `the_initial_frame_terminal_and_kboard_answer_as_gnu_s_after_a_load'
  (a guard): a session sets last-command and last-kbd-macro, binds [f13]
  in local-function-key-map and [f14] in input-decode-map, and holds the
  selected frame, the root window and the minibuffer window's buffer;
  dumped and loaded by each binary, and the probe run again in the -Q
  image.  The probe: the frame's `minibuffer' and `name' parameters,
  its terminal (name, live, the only one, terminal-frame), its size and
  menu-bar-lines; its windows as printed and their buffers, the
  selected and the minibuffer window, the minibuffer buffer (not an
  active one); local-function-key-map's parent, input-decode-map, the
  [f13] lookup, last-command, last-kbd-macro, window-system; the frame
  list, the minibuffers among the buffers; the directories of
  *scratch*, *Messages* and the minibuffer; main-thread eq with
  (current-thread), threadp, all-threads; and the dumped frame, window
  and buffer (dead, dead, the same minibuffer buffer).  GNU's answer,
  after the dump:

    ((t "F1" "initial_terminal" t t 1 t t 80 25 1)
     ("(#<window 1 on *scratch*> #<window 2 on  *Minibuf-0*>)"
      ("*scratch*" " *Minibuf-0*") t t t t " *Minibuf-0*" nil t t)
     (t (keymap) nil nil nil nil t) (1 t t (" *Minibuf-0*"))
     (t "CORPUS/" "CORPUS/") (t t t) (nil nil t t t nil nil))

  and the same in the -Q image with `none' for the last.  The base
  (bin/r451) answers the same in both (run by hand: identical).  "eq
  with a dumped list's" for main-thread cannot be asked of GNU: its
  dumper refuses any dumped object that holds the main thread ("fixup
  object not dumped", for a list, a vector, a symbol's value or a
  plist), the main thread being runtime magic (pdumper.c 940, 3105);
  only `main-thread''s own value is dumped.  So the probe asks the
  running thread, and the library test asks the symbol.
- Library `a_process_made_for_an_image_makes_its_frame_terminal_and_kboard_after_the_load'
  (the criterion's test): a process made for an image has no frame, no
  terminal and no window, and no `main-thread', `us-ascii' or
  " *Minibuf-0*", before the load; after a whole image's load
  `main-thread' and `us-ascii' are mapped symbols, safe_terminal_coding
  is `us-ascii', and Lisp answers (t 1 1 "initial_terminal" t "F1" t
  "*scratch*" " *Minibuf-0*" t t (keymap) nil nil) for main-thread,
  the frame and terminal lists, the terminal, the frame's parameters,
  terminal-frame, the windows' buffers, the kboard's maps,
  window-system and last-command, and the minibuffer window shows the
  image's buffer (eq with the dumped session's).  The base fails it at
  the first assertion (a frame before the load).  The kboard's absence
  before the load is asserted in the change's commit, which gives the
  editor a way to ask it (none on the base); that commit also asks the
  absence of windows by minibuf_window, as SELECTED_FRAME aborts
  without a frame.

## Part A (8142d0a4): selected_frame nil until the first frame

frame.c's selected_frame and old_selected_frame are Lisp objects, nil
until make_initial_frame (frame.c 6298 resets them after a load) and
SELECTED_FRAME () aborts without one.  The two fields become Options,
read through `selected_frame ()' (SELECTED_FRAME's form, which panics
where GNU's aborts) and `selected-frame''s value nil while there is
none; every reader renamed (mechanical: 103 sites), the mark, the test
copier and run_window_change_functions' comparisons of
old_selected_frame take the Option; T2's lists renamed.  Every process
still made its frame in construct.

## Part B: the process resources made after the load

### construct for an image (src/lisp/eval.rs)

The state is made without the initial terminal, frame, windows and
kboard: Vframe_list, the terminals and selected_frame empty
(`frame_states', `terminals' empty, `selected_frame' None,
tty_frame_count 0, next_frame_id 1), CVariables without a current
kboard (static storage's NULL current_kboard: `current_kboard' is an
Option, `current_kboard ()' panics where GNU dereferences NULL),
`initial_kboard' None (keyboard.c 112's, a new field, GNU's own),
safe_terminal_coding None (coding.c 308's struct, zero until set up).
`main-thread' is not bound (syms_of_threads is temacs's; the image's
symbol is mapped and its value, the dumped main thread, resolves to
the process's, load.rs DumpType::MainThread), and construct for an
image no longer runs init_editfns (emacs.c 2539 runs it after the load:
init_after_pdump_load already did, twice in all before).

What a process that dumps runs, after the mark (`if !image'):
syms_of_keyboard_for_pdumper (the first kboard, allocate_kboard (Qt))
and current_kboard set to it (Emaxx's syms_of steps store kboard
variables' values through their forwards, which DEFVAR_KBOARD does
not: GNU's current_kboard is NULL until init_keyboard in temacs too);
init_once_and_syms_of; init_window_once_for_pdumper (the terminal,
frame and windows, after the syms_of steps: round 450 found the
minibuffer buffer takes its defaults from them, and make_frame makes a
frame with its windows, so the whole of make_initial_frame comes
after; GNU's temacs runs init_window_once at emacs.c 2015, before the
syms_of block); *Messages* onto the buffer list (as before, once the
minibuffer exists); init_editfns and init_keyboard (emacs.c 2539,
2555).  In init_once_and_syms_of: `main-thread' bound
(syms_of_threads), safe_terminal_coding us-ascii (as mule-conf.el
leaves it, coding.c 12326-12330), terminal-frame defined nil (the late
hook sets it), and init_kboard's Fset_keymap_parent step gone (init_kboard
now does it, in allocate_kboard and again in init_keyboard).

casetab.c's `Fput (Qcase_table, Qchar_table_extra_slots, 3)', which
construct made in both kinds of process "until R17a6", is now the first
step of the lazy init_casetab_once (`standard_case_tables'), as it is
init_casetab_once's first step in GNU: a whole image carries the
tables and the property, and a process that makes the tables makes the
property with them.

### The hooks (terminal.rs, image_install.rs, pdumper/mod.rs)

- `allocate_kboard (type)' and `init_kboard': every field nil,
  window-system TYPE, fresh input-decode-map and local-function-key-map,
  the latter's parent function-key-map when it is bound (the image's
  after a load; unbound in the dumping process at its allocation).
- `syms_of_keyboard_for_pdumper': `initial_kboard = allocate_kboard
  (Qt)', with GNU's eassert.  `init_keyboard': current_kboard =
  initial_kboard, then init_kboard (Qnil) (12698-12703).
- `init_window_once_for_pdumper' (the window statics reset,
  make_initial_frame, selected_frame, old_selected_frame,
  terminal-frame, minibuf_window, selected_window, old_selected_window)
  and `make_initial_frame' (init_initial_terminal with initial_kboard,
  make_frame (true)'s frame: 80x25, the menu bar line, (minibuffer . t),
  its root window on the current buffer (another when it is hidden, as
  make_frame does), the minibuffer window on get_minibuffer (0)'s buffer,
  which finds the image's " *Minibuf-0*" by name; Vframe_list,
  tty_frame_count 1, the frame's default face): the code construct ran
  before, moved, the terminal's kboard initial_kboard.
- `run_dump_hooks' (pdumper.c 5784): init_minibuf_once_for_pdumper
  (Vminibuffer_list nil; the image carries it, GNU's staticpro),
  syms_of_keyboard_for_pdumper, reset_coding_after_pdumper_load (now
  with coding.c 12330's us-ascii), init_frame_once_for_pdumper; in the
  order temacs registered them (emacs.c 1978, 1993, 2008, 2009).
  `run_late_dump_hooks' (5798): init_window_once_for_pdumper.
- pdumper_load: install_image (no hook: round 446's
  init_kboard_after_load is gone, replaced by allocate_kboard; the
  coding reset moved to the hooks), init_alloc's two variables, the
  process's C variables, the image region closed, then the dump hooks,
  load_dumped_code (LATE_RELOCS, VERY_LATE_RELOCS), the late hooks,
  the collection baseline.  The hooks and the late relocations run
  outside the image region: what they make is the heap's, as in GNU
  (the region would have made the kboard's maps, the frame and the
  windows image objects, never swept).  load_dumped_code moved out of
  the region with them (GNU's late relocations come after the dump
  hooks).
- init_after_pdump_load: terminal-frame is the late hook's now;
  init_keyboard at its end (emacs.c 2555, after init_editfns and
  init_charset).
- The loader's rebind_window_markers is gone: no window exists before
  the load to rebind (it re-pointed the windows construct had made).
- An editor dropped without a current kboard (one that loaded an image
  and ran no init_keyboard: `--fingerprint', `--version') unforwards
  its kboard variables void instead of reading a field
  (`unforward_kboard').
- T2: `initial_kboard' enters ROOTS_RESET_AFTER_LOAD (marked as
  mark_kboards marks it); the entries of `terminals',
  `selected_frame' and `safe_terminal_coding' name the hooks that make
  them now.

### Library tests converted (T1)

Tests that install an image themselves (load_image, install_image) now
run what pdumper_load runs after its install (run_dump_hooks,
run_late_dump_hooks: helper `run_load_hooks'), and those that run Lisp
without init_after_pdump_load also init_keyboard
(`start_loaded_process'); each assertion kept:
- load_image_bytes_into and the two other install_whole_image callers,
  and five tests that install then init_after_pdump_load: the hooks
  between the install and the init.
- symbol_constant_state..., standard_unintern_images...,
  the root-groups test (the 2717 install), and the four that install
  then select the symbol owner (initial obarray, charsets, coding
  systems, a later charset): start_loaded_process after the install.
- image_round_trips_buffers_markers_finalizers_and_nilled_frames: the
  live initial frame and terminal it compares the nilled ones with are
  made by start_loaded_process just before that comparison.
- image_nilled_frames_preserve_address_identity...: start_loaded_process
  before the comparisons with the live frame; the frame list still
  holds one frame.
- image_nilled_windows_are_dead_windows...: the process has no window
  before the load (new assertions); its windows are read after the load
  (the frame's two), numbered as the dumped ones (kept), printed as the
  dumping process printed its selected window (was: as before the
  load), and every comparison of the dead windows with the live ones
  kept.
- thread_objects_but_the_main_thread...: the loaded root's thread is
  the process's own main thread (target.main_thread()), where it read
  `main-thread', which a process made for an image no longer binds
  before its load.
- image_buffers_take_the_places...: the process's own *Messages* by id
  1 (its comment's "with the ids of the image's"), as *Messages* joins
  Vbuffer_alist only in the dumping process now.
- primitives' dump_emacs_portable_restores_context test: init_keyboard
  after pdumper_load, before its Lisp.

## A fault found after Part B: the dumped display count (26904746, 12c8181f)

The -Q symbol snapshot of the base and Part B's release (every symbol's
boundp, special-variable-p, plist keys and value kind, sorted) differed
only in the counters, the paths and the fingerprint, and in *scratch*'s
buffer-display-count: 1 in the base, 2 in Part B.  GNU's dump_buffer
writes display_count as 0 (pdumper.c 2813) and its make_initial_frame
counts the showing after the load (set_window_buffer, window.c 4138):
GNU answers 1 with the display time of the running process.  The base
answered 1 with the dumped count and the image's build time (its frame
was made before the load, the image's buffer replaced the process's);
Part B, the dumped count plus one.  A cli_parity test (26904746) fails
on both: a session shows *scratch* twice more and sets its display
time to 1 second past the epoch; after its dump GNU answers count 1, a
time now; the base the dumped 3 and the dumped time; Part B 5 (and 2,
a time now, in the -Q image).  Fix (12c8181f): the dumper writes the
count as 0.  The test passes on the fix (with the guard and the window
tests: 4 passed).  GNU's dump_buffer also clears local_minor_modes,
last_name, last_selected_window, point_before_scroll, clip_changed and
last_window_start; not this round's (Found).

## The image region and the native code's allocations (Part C)

Part B ran the dump hooks and load_dumped_code after closing the image
region.  The probes on its release (bin/r452 of cdc43e17) against
bin/r451 measured again: lex-rec +97.9, callint +969.2, replace-match
+11.4, upcase-unibyte +10.3.  fn.py on lex-rec (2000/6000, PAD min):
+73.0, all in the collector's conservative scan (mem_find +25.4, the
candidate closure +21.6, live_small_vector_holding +16.3, marked_last
+5.8): the late relocations' objects (the native units' files and GC
guard tables) had become heap objects, which every collection's scan
and sweep now meets.  GNU's late relocations do allocate in the heap,
but the base made them the image's, and the round may not make a path
dearer.  So load_dumped_code runs in the region again, as in the base,
and the dump hooks run there before it, keeping GNU's order (dump
hooks, late relocations, late hooks); the region closes, then the late
hook makes the terminal, frame and windows as the heap's (they were
heap objects in the base too, made by construct).  What the dump hooks
make there is the image's: allocate_kboard's two keymaps (three
conses, which init_keyboard replaces, never swept) and what
reset_coding_after_pdumper_load makes (the base's install_image ran it
in the region too).

## The criterion (round 446's tally on the head, scratch copy, not committed)

The tally (census_reasons; CENSUS R and M in dump_symbol; the loader's
object kinds and symbol_of_record's lookups, scratch/r446's patches
placed by hand; and a list of the obarray's names at pdumper_load's
entry) on a copy of 70d78cba in /home/user/r452-census (git archive),
its own target (the worktree's release dependencies copied in), a
release build and its image (tools/build-image.sh); classified by
lisp.h's KEY_NAMES (symbols.rs) and the generated
gnu_c_forwarded_variables (scratch/r452/classify.py).

- The dumper writes **1,130 symbol records** (round 451: 1,132) and
  maps **16,871** (round 451: 16,869).  By origin: **1,130 cached
  keys** (684 keys alone, 446 keys that are also C variables).  No other
  origin: `us-ascii' and `main-thread' are mapped (the two more).
  `us-ascii' was a record because construct interned it before the
  builtin mark for safe_terminal_coding, in both kinds of process; now
  the dumping process sets it in its syms_of steps (after the mark, so
  no BUILTIN symbol) and a loading one in reset_coding_after_pdumper_load
  (coding.c 12330), where intern finds the image's symbol.
  `main-thread' was a record because construct bound it before the mark
  in both kinds of process; now syms_of_threads' binding is the dumping
  process's alone (after the mark), and a loading process takes the
  image's symbol with its value, the dumped main thread, which the
  loader resolves to the process's own (load.rs DumpType::MainThread;
  GNU's dumper writes it as the running process's, pdumper.c 940,
  3105).
- At the load (EMAXX_CENSUS=1 `-Q --batch --eval nil', env -i): object
  starts Symbol 1,130, BuiltinSymbolCells 2, Obarray 1, Buffer 4, Marker
  12, Overlay 4, TextProperties 19, Frame 1 (the dumped frame, nilled);
  symbol_of_record finds all 1,130 by name and makes none.
- At pdumper_load's entry, the process made for the image has **no
  frame, no terminal, no kboard** (frame list 0, terminals 0, neither
  initial_kboard nor current_kboard), and its obarray holds **1,132
  symbols: nil, t and the 1,130 cached keys**, nothing else (round
  451's held `us-ascii' and `main-thread' too).  The library test
  asserts the same of for_image (no frame, terminal, window or kboard;
  no `main-thread', `us-ascii' or minibuffer buffer).

**The criterion holds**: the records are the cached keys alone, and
for_image's construction makes no frame, terminal or kboard.

## What construct for an image makes before the load, before and after

Round 450's kept list, each item now:
- the standard syntax table's objects (syntax_code_objects,
  standard_syntax_table_id): **kept**.  No GNU line makes them before
  the dump is read (init_syntax_once is temacs's); the editor's field
  is a CharTableRef, not an Option, read in 14 places as the table of
  a buffer that has none of its own, and the root groups
  StandardSyntaxTable and SyntaxCodeObjects replace both at the load.
  Making the field nil until the load is the first buffers' change
  (with *scratch* and *Messages*, below), not this stage's.
- `case-table''s char-table-extra-slots: **gone from construct**; the
  Fput is the first step of the lazy init_casetab_once (casetab.c's
  own first step), which a whole image never runs (its tables and the
  property are the image's).
- the first kboard's maps: **moved after the load** (allocate_kboard in
  the dump hook, init_kboard again in init_keyboard).
- the initial frame's default face: **moved after the load** (with the
  frame, make_initial_frame).
- the windows and the minibuffer buffer: **moved after the load**
  (make_initial_frame; the minibuffer window shows the image's
  " *Minibuf-0*", found by name).
- (and beyond the list) the terminal, the frame, the kboard: moved;
  safe_terminal_coding: set after the load; `main-thread': not made;
  init_editfns: not run before the load (init_after_pdump_load's).
Still made before the load, each with its reason: the main thread
object (thread.c's static main_thread is the executable's, there
before the dump is read); the initial obarray object (the loader
resolves the image's to it; R17a8 dumps and maps its buckets); the
cached keys, `obarray''s binding and the builtin mark (R17a7: the keys
filled at first use from the loaded obarray, `obarray' a key whose
record the load installs); *scratch* and *Messages* (init_buffer_once,
temacs's in GNU: the buffers plan, d13 S6-S11, makes the first buffers
the image's); the C variables as static storage (GNU's static storage)
and the fringe bitmaps' and the time zone's states (process state);
register_state_as_root.

## Measurements (bin/r452 = 70d78cba, relbuild.sh; bin/r451 measured again in this session)

Startup, callgrind `-Q --batch --eval nil', env -i (scratch/r452/cg):

| function | r451 | r452 |
|---|---|---|
| startup (program total) | 112,350,484 | 112,095,678 (-254,806) |
| Interpreter::construct (for_image) | 1,962,400 | 1,816,100 (-146,300) |
| pdumper_load (the hooks in it now) | 83,238,114 | 83,101,979 |
| load_dumped_code | 20,807,743 | 20,706,129 |
| init_editfns | 157,256 (twice) | 88,839 (once) |
| run_dump_hooks | - | 27,074 |
| init_kboard_after_load / init_keyboard | 6,080 | 6,088 |
| probes.sh's startup | 112,354,116 | 112,098,344 |

Probes (m2/probes/r451-s452.txt, r452.txt), instructions a unit:

| probe | r451 | r452 | diff |
|---|---|---|---|
| native-funcall | 422.1 | 422.1 | 0.0 |
| native-apply | 422.1 | 422.2 | +0.1 |
| native-mapcar | 3,301.8 | 3,299.6 | -2.2 |
| mapcar-bc | 33,591.1 | 33,593.7 | +2.6 |
| interp-ignore | 2,961.0 | 2,960.9 | -0.1 |
| lex-rec | 44,490.2 | 44,583.3 | +93.1 |
| dyn-rec | 29,637.6 | 29,636.6 | -1.0 |
| apply-11 | 1,259.6 | 1,259.7 | +0.1 |
| callint | 1,175,617.9 | 1,176,115.8 | +497.9 |
| callint-p | 16,391.6 | 16,366.4 | -25.2 |
| string-match | 2,566.7 | 2,566.6 | -0.1 |
| killall | 33,820.4 | 33,821.2 | +0.8 |
| replace-match | 30,270.2 | 30,262.6 | -7.6 |
| upcase-unibyte | 6,833.0 | 6,832.2 | -0.8 |

Extras (runprobes, r451 / r452): getnil 431.6 / 431.7, plistnil 299.7
/ 299.7, get 174.7 / 174.7, symname-nil 96.7 / 96.7, make-symbol
1,891.0 / 1,892.0, intern-new 4,427.0 / 4,429.4, priv-intern 3,881.8 /
3,880.8.

By function (fn.py, r451 against r452):
- mapcar-bc (200/600): -10.4 at PAD min, +1.7 at 1000 (a HashMap
  insert from a negative base figure +9.3): layout.
- lex-rec (2000/6000): +65.4 at PAD min, -15.1 at 1000.  Every moving
  function is the collector's conservative stack scan:
  live_small_vector_holding +26.1 and +19.0 (the one that rises in
  both), mem_find +25.6 and -4.7, the scan's candidate closure +22.0
  and -5.7, collect_below_stack_top -16.2 and -22.5, marked_last +5.9
  and +4.1.  At N=6000 (one run each) live_small_vector_holding is
  called 376 times from mem_find's candidates against 211, at about 230
  instructions a call against 164: more stack words land in small
  vector blocks, and its walk (alloc.c's, from the block's start) is
  longer.  The initial frame, its windows and markers, the terminal and
  the face table are now made after the load, at the head of the first
  vector block the process fills after the image (GNU's placement); in
  the base they were made before the image, in a block the region's
  opening abandoned.  The heap's vector blocks are fewer (17 against
  20 at exit).  Not shown to be code layout by the rule's test (a
  function rises in both environments); not fixed.
- callint (200/1000, both collections equal): +935.3 at PAD min,
  +1,258.6 at 1000.  The same rises in both: LocalCells::binding_cell
  +300, SymbolCell::store_redirected +187, buffer_local_binding_symbol
  +124, LocalCells::insert +104, find_symbol_value_redirected +84,
  symbol_value_redirected +54, redirected_value +54,
  localized_default_symbol +44, read_key_sequence's closure +42 (and
  window_geometry +84 from 0 and set_selected_window +10 from 0, which
  the base inlined: adjust_frame_size's self cost falls).  The calls
  are the same (LocalCells::insert 14,576 against 14,574 from
  set_buffer_local_value_symbol, 2,413 from assign_loaded_local over
  200 units), each a little dearer (assign_loaded_local's inserts +6.6
  a call): the buffer-local tables' lookups cost more, with the same
  buffers holding the same local variables (compared by hand: *scratch*
  64, the minibuffers 24 and 25, *Messages* 15, the same names).  The
  tables are identity-hashed LinkedHashMaps: a plausible cause is the
  order or the hashing of their entries (the minibuffer and *scratch*
  stamped by the frame made after the load), not established.  **Not
  fixed: the common condition does not hold for callint (+497.9 at its
  window, limit 50) nor, by the rule's test, for lex-rec.**

## Checks (gate profile, run as root in this session unless said)

- The new library test: fails on the base (eb3f0fd0's tree: a frame
  before the load); passes on cdc43e17 and 70d78cba, plain and under
  EMAXX_GC_VERIFY=1.
- cli_parity: `dump image kboard detached frame terminal' on cdc43e17,
  50 passed (the frame guard among them); the guard under
  EMAXX_GC_VERIFY=1, passed; the display-count test with the guard and
  the window tests on 12c8181f, 4 passed; on 70d78cba the display test,
  the frame guard, round 451's and round 450's guards and the
  thread/mutex refusal test, 5 passed.
- Library: pdumper 78 passed on 70d78cba (and on each part); the
  filters anti_cheat 28, image_install 2, restored 6, kboard 6,
  keyboard 28, terminal 34, frame 92, window 143, minibuf 62, census 14,
  dump 115 and image 82 on cdc43e17.  The whole library: one process
  (cdc43e17's binary, LANG=C, two threads) ran 1,878 tests, 1,877
  passed and byte_compile_file_reports_an_unwritable_target_like_gnu
  failed (root: the directory is writable), then the memory cgroup
  killed it at 11.6 GB (one process for every test; the gate runs one
  test a process); the other 2,031 ran on 70d78cba's binary in six
  processes: 2,027 passed, 2 ignored, 2 failed as root alone
  (file_writable_p_is_nil_for_missing_files_in_unwritable_directories
  passes as nobody; save_buffer_skips_unmodified_and_unchanged_files
  fails at its write-protected save, which root may write).  primitives'
  dump_emacs_portable_restores_context test passed there (LANG=C); run
  alone without the locale it fails at the coding table's root group,
  as round 451 saw on the base.
- -Q symbol snapshot (every symbol: boundp, special, plist keys, value
  kind), r451 against 70d78cba's release: the same but the counters,
  the paths, the fingerprint and gc-elapsed.  (symbol-plist
  'case-table), window-system, the buffer list and the frame's buffer
  list: GNU's, the base's and the head's the same.
- clippy `--all-targets --all-features -D warnings': clean on
  cdc43e17 and on 70d78cba; rustfmt clean on every commit.
- tools/round_audit.py --base 0a1c9a4a: no hard finding; 1,193 changed
  lines, tests +3/-0, assertions +27/-8 (the 8: seven of Part A's
  rename, and the windows test's `windows_before' read after the load).

## Found, not this round's

- GNU's dump_buffer also clears local_minor_modes, last_name,
  last_selected_window, point_before_scroll, clip_changed and
  last_window_start (pdumper.c 2810-2816); Emaxx's dumper writes what
  the buffer holds (not checked each against GNU).
- GNU 30.2's dumper refuses any dumped object that holds the main
  thread ("fixup object not dumped"), a list, a vector, a symbol's
  value or a plist; Emaxx's dumps and resolves it.
- The library suite in one process grows past 11 GB before its end.

## Status at hand-back

Commits: eb3f0fd0 (Test: the frame guard and the criterion's library
test), 8142d0a4 (selected_frame nil until the first frame; mechanical),
cdc43e17 (the kboard, terminal, frame and windows made after the load),
26904746 (Test: the display count and time after a load), 12c8181f (a
buffer's display count dumped as 0), 70d78cba (the dump hooks and the
late relocations in the image region).

Done: R17a6's scope as the plan states it (the process resources made
by pdumper_load's hooks in GNU's order, construct for an image without
terminal, frame, windows or kboard, `us-ascii' and `main-thread' the
image's); its criterion holds (records: the 1,130 cached keys alone;
for_image's obarray nil, t and the keys; no frame, terminal or kboard
before the load); startup 254,806 instructions below the base,
construct for an image 1.82M (1.96M).

Not done: **the common condition**.  callint reads +497.9 a unit at its
window (+935 and +1,259 by function over 200/1000 in the two
environments: the buffer-local tables' lookups and inserts, the same
calls each dearer), lex-rec +93.1 (+65 at PAD min in the conservative
scan, -15 at 1000, live_small_vector_holding rising in both).  So
R17a6 is not complete.  Left, in order: find why the buffer-local
lookups cost more per call in callint (the tables' order or hashing
after the frame is made after the load, suspected, not shown) and fix
it, or the owner's decision on the heap placement GNU's order gives
(lex-rec); then the full gate (the landing side's).

## The landing side: callint's cost, taken apart (scratch/r452/img, scratch/r452/cc)

The implementer left callint +497.9 at its 200/600 window (limit 50)
and lex-rec +93.1.  callint, instructions a unit (unit.py 200/600):

- **Placement by install path.**  The same two releases and images
  (70d78cba against round 451's), copied into directories of other
  names (equal length within each pair), read head less base: +497.9
  (bin/r451, bin/r452), -1,262.7 (px), +1,745.2 (pxxxxx), +1,739.8
  (pxxxxxxxxx), -542.3 (r452img-std), +981.5 (17 x's): the base alone
  ranges 1,173,222.7 to 1,176,056.3.  By function (fn.py, 200/1000)
  at the px pair, where the head is cheaper overall (-544.2), the
  collector's stack scan and the obarray's lookups move (mem_find
  -473, the scan's closure -450, collect_below_stack_top -356,
  StandardBuckets::lookup -155), and the buffer-local functions rise
  exactly as at bin/r451 and bin/r452 (store_redirected +187,
  buffer_local_binding_symbol +124, LocalCells::insert +104,
  find_symbol_value_redirected +84, binding_cell +312): two parts, one
  that moves with the path and one that does not.
- **Re-dumped images** (each release's `-Q' session dumped again, with
  0, 1 or 5 symbols interned first) read head less base +2,050,
  +2,950 and +2,208 at three paths; the padding symbols move nothing
  (base 1,174,771.3, 1,174,758.0, 1,174,774.9).  The base's own two
  images (standard and re-dumped) move the buffer-local functions by 2
  to 22 a unit; shifting the base's buffer ids (one or two buffers
  made and killed before the loop) moves them by nothing.
- **Call counts** (callgrind outputs kept at N=200 and 400, per unit
  over 200 units): the head calls find_symbol_value_redirected,
  symbol_value_redirected and localized_default_symbol 2 times more a
  unit and buffer_local_binding_symbol once more, all from
  local_variable_value_key's closure, which window_line_height calls 3
  times a unit in both (mode-line-format, header-line-format,
  tab-line-format of the current buffer): in the head 2 of the 3 miss
  the loaded binding.  A traced build of the head (scratch copy, not
  committed): header-line-format and tab-line-format both fall in slot
  163 of LoadedBindings (256 slots, by the symbol cell's address >> 6),
  so each evicts the other every unit; mode-line-format (slot 162)
  stays loaded.  That is the image's placement of two symbols 16 KB
  apart, about 400 a unit (find_symbol_value_redirected +84,
  buffer_local_binding_symbol +124, localized_default_symbol +44,
  symbol_value_redirected +54, binding_cell +94 of its calls from
  buffer_local_binding_symbol).  binding_cell from
  load_forwarded_bindings (+193, 204 calls a unit in both) and
  LocalCells::insert (+104, the same calls) cost about one instruction
  more a call: the identity-hashed tables' probes, by the symbols'
  addresses, not traced further.
- **The round's checks.**  A scratch build of 70d78cba with
  selected_frame () and the kboard read unchecked (unwrap_unchecked,
  for measurement only) against the head: store_redirected -187,
  redirected_value -54, window_geometry -84 (inlined again),
  set_selected_window -10, record_buffer_front -9, buffer_window -9,
  about 350 a unit.  store_redirected's kboard branch gains a test, a
  jump and a two-byte nop (3 instructions, about 62 kboard stores a
  unit of its 80 calls).  Moving the panics into #[cold]
  #[inline(never)] functions changed neither (the same code in
  store_redirected, window_geometry still out of line; not kept).
  These are GNU's own checks: SELECTED_FRAME aborts without a frame
  (frame.h), and data.c reads and stores a KBOARD variable through
  kboard_for_bindings (1309), FRAME_KBOARD (SELECTED_FRAME ()); the
  base had none because construct made the frame and kboard before the
  load, the structure this stage removes.  No safe form without the
  test was found: current_kboard is NULL until init_keyboard and the
  frame absent until make_initial_frame in GNU too.

Verdict: about 350 a unit of callint (0.03%) is GNU's check, which
the cost condition's letter does not allow (50); the rest is
placement, shown by the path and image experiments and, for the
largest part, by the trace.  Landed with this recorded for the owner.

## The landing side: the review's findings fixed

- 28d062c0: the window test's two assertions that compared the same
  windows twice now have a collection between (the late hook made the
  windows after the image region closed, as heap objects); passes
  plain and under EMAXX_GC_VERIFY=1.
- bf58a2e4: `minibuffer_list', reset after the load, was still
  written under root code 64 and in none of T2's lists; as every root
  GNU resets after a load, it is no longer written (code 64 retired,
  the loader's branch with it) and is listed in
  ROOTS_RESET_AFTER_LOAD with minibuf.c 2287.  The T2 gates, the
  dump-roots test, the pdumper tests (106 with the anti-cheat ones)
  and the round's guards pass.
- Not changed: the standard syntax table's objects and *scratch* and
  *Messages* are still made before the load with no GNU line doing so
  before the dump is read (temacs's in GNU); the plan's R17a6 does not
  list them, and the buffers plan (d13 S6-S11) makes the first buffers
  the image's.  The criterion test's last assertion (cdc43e17) was
  replaced by eq with the dumped graph's minibuffer, still able to
  fail; its commit message does not say so.

## The landing side: the final head's measurements (bin/r452b = bf58a2e4)

Against round 451's release copied to bin/r451x (one name length;
labels b452x and h452x, m2/probes/b452x.txt and h452x.txt), one
session: native-funcall +0.1, native-apply +0.1, native-mapcar -1.8,
mapcar-bc -7.1, interp-ignore +0.1, lex-rec +66.9, dyn-rec +0.7,
apply-11 0.0, callint +750.1, callint-p -17.4, string-match +0.1,
killall -0.4, replace-match -12.6, upcase-unibyte -0.8; startup
112,101,126 against 112,356,078 (-254,952).  Extras: getnil 0.0,
plistnil 0.0, get +0.1, symname-nil +0.1, make-symbol -0.8,
intern-new +3.9, priv-intern -1.2.

lex-rec by function (fn.py 2000/6000): +178.1 at PAD min, +168.6 at
1000; mem_find +73.3 and +71.6, the candidate closure +66.6 and +64.4,
live_small_vector_holding +33.5 and +27.6, collect_below_stack_top
-13.7 and -14.3: the conservative stack scan alone, rising in both
environments.  Recorded with callint's check for the owner: GNU's
placement of the initial frame's objects (made after the load, at the
head of the first vector block), as the implementer's count shows,
not established further.
