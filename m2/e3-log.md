# Round E3 (redo): design log

Worktree /home/user/emaxx-e3, branch wip/e3, from runtime-performance 5e3b449d (round 439).
Brief: /home/user/emaxx-work/briefs/e3.txt; rules common.txt; record m2/recovered-e2-e3.md, section E3.
Scratch: /home/user/emaxx-work/scratch/e3/.

## Setup

- No target directory at the start: the first clippy (all targets and features) builds everything.
- GNU's binary is still building (build-gnu.log not at GNU-BUILD-DONE); base439's release still building.
  Tests are written with GNU's answers read from GNU's C; cli_parity is run once GNU is built.

## Commits

Test programs are run by hand on GNU (/home/user/emacs/src/emacs) and on the base release
(bin/base439/emaxx) before each test is committed; each new cli_parity test then runs plain and under
EMAXX_GC_VERIFY=1 with the fix.

1-2. frame-or-buffer-changed-p (8017d1bb, e7bee8a2).  GNU dispnew.c:6386: compare walk; count; when
  the vector is remade, Fset (watchers run); then a second walk records.  Emaxx gathered `current' (a
  heap Vec of frames, names, buffers, read-only values) once and stored it after Fset.  Fix: drop it
  before Fset and gather again after (only on the Fset branch: no Lisp runs on the other, so the
  gathered state is the same; the common call costs nothing more).  Test (watcher sets a buffer's
  read-only to a fresh list, marks it modified, collects): GNU (t ((new "nnn") t) nil); base
  (t ((lambda lambda lambda lambda lambda) nil) t) -- the freed cell reused.
3-4. Expanded names (46a3137c, b7e9c173).  GNU fileio.c Fcopy_file/Frename_file/Fadd_name_to_file/
  Ffile_newer_than_file_p/write_region: FILE, NEWNAME, ABSNAME1/2, VISIT_FILE are C locals; call8's
  arguments on the stack.  Emaxx's file_primitive_preamble (system.rs) copied args into a Vec and
  stored expanded names there across the next expansion's handler.  The record called the test a
  guard; here it FAILS on base: (file-newer-than-file-p "/e3:h-x" "/e3:h-x") and
  (write-region nil nil "/e3:v-x" ...) -- the first name freed and its string reused.  Fix: FileArgs
  (stack array of 8 words: write-region's 7 arguments + the operation symbol) for args, handler_args,
  native_args and lookups; FileNameDispatch::Native carries FileArgs, so the native body's slice is in
  call_with_facts_general's frame.  The settled-value case became ControlFlow::Break (clippy's
  large_enum_variant refused an enum of a 232-byte and an 8-byte variant).  Non-preamble operations
  keep a Vec of the caller's own arguments (rooted by the caller; process-file has &rest).
5-6. REPLACE's charset runs (567899d4, e7b21bcd).  GNU: the runs live in the conversion buffer's
  intervals; insert_from_buffer copies them after prepare_to_modify_buffer.  Emaxx copies the runs
  (Intervals::copy, copy_plist) before the deletion's hooks and holds them in heap intervals.  Test:
  iso-2022-7bit file of 40 x "a日b Αc本", REPLACE into "<<XYZW>>", a before-change hook that collects:
  GNU (83 (nil (charset chinese-gb2312) (charset greek-iso8859-7))); base printed freed memory.  Fix:
  the copy's plists in a RootedVec until the insertion returns (only when the decoder annotated runs).
  The plain (non-REPLACE) path inserts before any hook: probed, GNU's answer on base.
7-8. skip_debugger (f5c55133, 8041d5b4).  GNU eval.c skip_debugger walks the list CONDITIONS
  (Fget (real_error_symbol, Qerror_conditions), a C local) with EQ while CONSP.  Emaxx passed the
  ConditionNames SmallVec (heap past 8) across error-message-string's substitute-command-keys.  Test
  (advice on substitute-command-keys drops the 14 conditions, collects, makes 3000 uninterned symbols,
  puts them in debug-ignored-errors): GNU (e3-sig done t 3001); base the same (guard, as recorded).
  Fix: the list Value read just before skip_debugger (no Lisp since the names were read), walked as
  GNU's loop; a vector of conditions now matches nothing, as GNU's CONSP loop.
9-10. Window change functions (a02b41f6, a37abd74).  GNU window.c run_window_change_functions_1:
  `next = XCDR (funs)' read before safe_call1, walk while CONSP.  Emaxx called the functions of
  `to_vec()' (a heap copy; a dotted list ran nothing).  Test (pty, run_tty, no input; A cuts the list
  after B, collects, makes closures): GNU writes (a b); base died, "Fatal error 11: Segmentation
  fault" (the record had Fatal error 4).  Fix: the list walked in place with cons_values.
11. Frame walks (75abbbaf).  RootedVec for the snapshots of frame_states walked across Lisp:
  run_window_change_functions_body, the menu bar update (tty.rs), set-face-attribute on frame 0
  (faces.rs), tty_window_change (runtime.rs), delete-terminal.  Read and left (no Lisp in the walk):
  window_change_record, redraw-display, the display-frame search in faces.rs (`equal' only).  No test.
12. Face spans (e13f561d).  FaceSpans/EchoSpans (display.rs) became RootedVec<(usize, usize, Value)>:
  every renderer's spans, window_face_spans, string_face_spans, the overlay strings' spans; plus the
  face jobs (display_face_jobs, extend_jobs) and OverlayString.base_faces in tty.rs.  RootedVec has no
  DerefMut, so remapping writes through `set'.  Probe (scratch/e3/t/spans.el: 20 overlays with
  anonymous :foreground faces; the first realization's tty-color-desc deletes them and collects): GNU
  asks ("unspecified-bg" "#0028c8") -- it reads faces live and finds none after; base asked "brown"
  after the deletion and none of the other 19; head asks all 20 (the stale spans, kept) then "brown"
  (realized first in Emaxx's order).  The stale-span realization is a fidelity difference (Emaxx
  snapshots faces where GNU's iterator reads them), not this round's: FOUND, recorded below.
13. treesit-query-capture (f68e0d54): RESULT consed newest first and nreversed, as GNU; no grammar.
14. Face cache (e1b6c781).  FrameState.face_cache (FRAME_FACE_CACHE): free_all_realized_faces clears
  it in place (frame or all), retire_frame drops it (free_frame_faces); realized_face(frame, ...)
  borrows the frame only for the lookup and the store (frame.is_live() checked before storing);
  TtyState.face_cache_epoch holds (frame.id, epoch) instead of a FrameRef.  The tty menu's face
  resolution no longer borrows the TtyState.

Checks at e1b6c781: rustfmt and clippy (--all-targets --all-features -D warnings) clean at every
commit; the five cli_parity tests pass plain and under EMAXX_GC_VERIFY=1; round_audit --base 5e3b449d:
HARD 0, R2 2 (variables.rs:4284 Fget's nil for an absent `error-conditions'; display.rs:4159 the
hook's value, nil when not local, as before), 792 changed lines, tests +5, assertions +6.  Running the
lib test binary by hand needs RUST_MIN_STACK=134217728 (.cargo/config.toml sets it for cargo).

## Found, not this round's

- tty face spans: Emaxx realizes the faces it gathered before a realization's Lisp changed the
  properties (stale but kept); GNU's iterator reads each face when it reaches it.
- Probe for item 15: GNU 30.2 with x-popup-menu called from window-buffer-change-functions during
  redisplay rings the bell continuously and never reads the menu (scratch/e3/t/menu.el); base
  panics "RefCell already borrowed" at tty.rs:15109.  The test needs another trigger.

Library tests at e1b6c781 (gate, filters tty:: treesit face frame debugger file_name_handler
insert_file window_change, RUST_MIN_STACK=134217728): 296 passed, 0 failed, 2 ignored.

## Status at hand-back (context limit), branch wip/e3 at e1b6c781, pushed

Done: the record's commits 1-14 (14 of 31), each test GNU's answer beside, each test before its fix.
Left, in order:
1. Item 15, the test of a tty menu shown from Lisp that redisplay runs: find a trigger GNU 30.2 handles
   (window-buffer-change-functions during redisplay makes GNU ring the bell without reading the menu);
   the base panics "RefCell already borrowed" at tty.rs:15109 (make_menu_activate's borrow_mut while
   the redisplay hook, tty.rs:733, holds `state.try_borrow_mut()' across redraw_with_echo_policy).
2. Item 16: TtyState borrowed per access: redraw_with_echo_policy (tty.rs ~8053-10100, about 45 uses
   of `state.': painted_rows, views, painted_echo, echo_rows, painted_size, terminal_size,
   painted_faces, last_layout, face_cache_epoch, window_cursor, update_cursor, painted_message_tick,
   activate_terminal), resize_mini_window and draw_echo_row_composed (try_borrow_mut held across
   compose_echo_row's face realization), the resize_echo_area_exactly hook.
3. Items 17-31 as the record lists them (keyboard read hook and terminal hooks as Rc clones,
   tty_menu_activate, replace_range's NEWTEXT intervals after the hooks, casify_object's unibyte
   Fcopy_sequence, the mode line string's invisibility at its check, echo_area_display and
   redisplay_internal called holding nothing, the face-spans test of item 31: a check robust to
   realization order is needed -- see the spans probe above).
4. The census tools borrows.py and heapfields.py (none written yet), and their sites.
5. Checks at the end (cli_parity's new tests and the tty tests in full, round_audit) and the probes
   (relbuild.sh /home/user/emaxx-e3 e3head; probes.sh; callint, callint-p, string-match, replace-match,
   upcase-unibyte read closely).  No release build or probe was run in this part.
Tools: scratch/e3/tools/stage.py + names.txt (stage the new cli_parity tests one commit at a time),
commit.sh (commit as Ray, push with retries), ptyrun.py (run a probe on a pty and type steps).

## Part 2

Second implementer, from wip/e3 e1b6c781.  Scratch: scratch/e3/p2/ (probes, tools/, msg/).

### Point 1: item 15's trigger

The bell was timing, not GNU: GNU 30.2 answers x-popup-menu from window-buffer-change-functions during
redisplay as from anywhere once the keys come after the menu is up (the first probe typed RET 2 s after
start, before GNU's xterm start-up queries and first redisplay were done).  scratch/e3/p2/menu2.el, keys
at 3 s: GNU alpha for window-buffer-change-functions and for a mode line :eval (twice each), base439
panics "RefCell already borrowed" at tty.rs:15109 for both.  Other triggers read on GNU: pre-redisplay-
function and menu-bar-update-hook make GNU 30.2 itself die (Fatal error 11) -- found, not ours;
fontification-functions never ran the menu in GNU (none).  So the record's trigger stands.

15. Test (ba52d7f1): a window change function shows a three-item menu; C-n C-n RET.  GNU gamma (asserted
  as GNU's answer, and Emaxx compared with it); base: no output (the panic).
16. TtyState borrowed per access (cb5ea16d).  GNU: redisplay reads and writes the matrices and
  tty_display_info as plain data, and Lisp it runs may draw on the same terminal (tty_menu_activate
  saves the current matrix, draws, restores).  redraw_with_echo_policy, resize_mini_window,
  selected_window_mode_line_checks and draw_echo_row_composed take &RefCell<TtyState> and borrow per
  access; the paint at the end (no Lisp from "Emit only rows" on: encode_terminal_cells takes
  &Interpreter, paint_row writes bytes) borrows once, dropped before mark_redisplay_done.  The hook's
  try_borrow_mut (redisplay silently skipped when borrowed) and resize_echo_area_exactly's are gone; the
  echo area display no longer drops itself when the state is borrowed (nothing holds it across Lisp now).
  Read and left: the menu's borrows (make_menu_activate) hold the state across menu_display, which takes
  &Interpreter (no Lisp); draw_echo_row's try_borrow (event poller) is a read with no Lisp under it.
  Item 15's test passes plain and under EMAXX_GC_VERIFY=1; lib tty:: 82 passed, 2 ignored.

### Point 2: the tty face spans

A program shows the difference: scratch/e3/p2/spans.el (20 overlays with anonymous :foreground faces;
the first tty-color-desc deletes them and collects), on a pty: GNU (2 ("unspecified-bg" "#0028c8")) --
it realizes overlay 0's face first (buffer order), deletes, and its iterator finds no other; base439
(2 ("brown" "#9028c8")) -- freed spans; head (21 (... all 20 ... "brown")), the 20 kept spans realized in
the spans' order (not buffer order), then escape-glyph's "brown", which GNU never realizes here (it
realizes escape-glyph only when it meets an escape glyph; Emaxx realizes it up front with
glyphless-char).  Three differences, all of the renderer's design: faces are gathered for the whole
window after layout and realized afterwards (display_face_jobs), not by an iterator reading
face_at_buffer_position at each stop.  Reading each face at its turn means realizing during layout
and laying out again from the current position when a realization's Lisp changed properties or
overlays (they can change invisibility and display properties too, as GNU's iterator would see):
a rewrite of the tty renderer's walk, not a change of this round, and no form of it costs nothing (a
modification check per realization at least, and re-layout).  Recorded as found; the rooted form stays.

17-18. A timer reads while a key's bytes are decoded (89f572e9, 0fd87198).  GNU keyboard.c:
  read_decoded_event_from_main_queue waits for the next byte of a multibyte key, timers run in the
  wait, and a timer's read goes through the terminal's read_socket_hook, which stays in struct
  terminal.  Emaxx called the event poller (and the reader) inside the slot's borrow_mut.  Test (C.UTF-8,
  C-c t arms a 0.5 s timer that collects and read-events 0.3 s; \xc3, 1.5 s, \xa9): GNU ((timer nil)
  (key 233)); base panicked "RefCell already borrowed" (local.rs, the slot).  Fix: TtyEventPoller and
  TtyEventReader are Rc<dyn Fn>, cloned out of the slot for the call (the slot's borrow ends before
  the call); the 25 installers (22 test readers) made Rc.
19-20. A tty menu inside a tty menu (36d202fd, ea604780).  GNU term.c: tty_menu_show calls
  tty_menu_activate directly; read_menu_command runs timers.  Test (C-c t: a 1 s timer shows "Inner",
  then "Outer" is shown; C-n RET, C-n C-n RET): GNU ((inner beta) (outer gamma)) twice; base
  ((outer beta)) -- the activation was taken out of its slot, the inner menu got TTYM_FAILURE ("Can't
  activate menu", swallowed by the timer) and its keys went to the outer.  Fix: TtyMenuActivate is an
  Rc<dyn Fn>, cloned for the call.  Both menu tests pass plain and under EMAXX_GC_VERIFY=1.
21-22. replace-match's NEWTEXT intervals (2c0d1eea, dd0034e7).  GNU insdel.c:replace_range: SCHARS and
  SBYTES of NEW before prepare_to_modify_buffer, copy_text of SDATA (new) and string_intervals (new)
  after it (graft_intervals_into_buffer).  Emaxx's replace_match took string_like's copy of NEWTEXT's
  intervals (Intervals::clone, plists in a heap tree) before modify_current_buffer's hooks.  Test
  (before-change sets NEWTEXT's face to (new 1), collects, makes junk; batch): GNU
  #("a12345efgh" 1 6 (face (new 1))) (face (new 1)); base (face (old "12345")).  Fix: a flag
  `newtext_inserted' (literal, or no substitution made) in place of the copy; inside the replacement,
  after the hooks, NEWTEXT's own intervals are lent (newtext_ref.borrow()) to
  replace_range_current_buffer, which runs no Lisp, and grafted without a copy.  The characters stay
  read before the hooks (GNU copies SDATA after them, with SBYTES from before; an aset of NEWTEXT in a
  hook is not followed -- left as found, below).
23-24. upcase of a unibyte string (a2dc3d2b, ...).  GNU casefiddle.c:do_casify_unibyte_string: obj =
  Fcopy_sequence (obj), SSET per cased byte; ascii_casify_character calls uniprop_table (Quppercase),
  which loads the table when char-code-property-alist names a file (save_match_data_load with
  NOSUFFIX: the entry is "NAME.el" under international/).  The record's test was rebuilt: with three
  characters the base held the copied plists where the stack scan found them (passes); with 24
  intervals it fails.  Test (a case table mapping i to U+0130, the `uppercase' entry "e3up.el", whose
  load drops the original's properties and collects): GNU the 24 faces; base freed plists showing the
  load's forms.  Fix: the copy made first (shared_string_copy, as Fcopy_sequence), rooted with
  with_lisp_stack_roots, each changed byte stored with store_character_in_place; no output String,
  no second string.
25-26. A mode line string's invisibility (c29d3e14, 4df21e3e).  GNU: display_mode_element displays each
  element as it comes; handle_invisible_prop's TEXT_PROP_MEANS_INVISIBLE reads BVAR (current_buffer,
  invisibility_spec) at the check.  Emaxx's display_mode_line read the spec into Row.invisibility
  (InvisibilitySpec, its entries' Values in a heap Vec) before any element ran.  Test (pty, screen
  read: an :eval sets the spec to (e3h) before #("HIDDEN" ... invisible e3h), another clears it
  after): GNU draws E3LEFT::E3RIGHT, base E3LEFT:HIDDEN:E3RIGHT.  Fix: text_prop_means_invisible
  (invisible, bvar (buffer-invisibility-spec)) at each check; the field is gone.
27-28. The echo area's own message (2f54fcdb, 54e831ab, 96981821).  GNU: message3_nolog ->
  echo_area_display, by name; the face realization in display_echo_area may run Lisp whose message
  replaces echo_area_buffer[0]'s text and displays at once; the outer display goes on over the new
  text.  Test (pty, screen read; a tty-color-desc advice messages INNERMSG once while OUTERMSG's
  colour realizes; the command then kills Emacs, so no redisplay follows -- tightened in 54e831ab
  from a first form with a sit-for, which the early return alone would have passed): GNU INNERMSG and
  never OUTERMSG; base OUTERMSG only.  Fix: EchoAreaDisplay an Rc<dyn Fn>, cloned for the call; in
  draw_echo_row_composed the message tick is read before resize_mini_window (which composes and
  realizes) and the outer display returns when it changed (the inner display drew the current text;
  GNU's outer one would redraw the same).
29. redisplay_internal (frame redraw hook) an Rc<dyn Fn>, cloned (8 installers).  A nested call
  returns on redisplaying_p, as before it found no hook: no program can show it.
30. The terminal's hooks (448082fc): KeyboardTerminal.read_socket_hook and SysModesHook Rc<dyn Fn>;
  gobble_input clones the read hook out of KEYBOARD_TERMINAL (a terminal deleted during the read stays
  deleted; the old code put a taken terminal back into an emptied slot); run_sys_modes_hook clones.
  No test: no program found that calls these from inside themselves.
31. Face spans guard (5c191c44): scratch/e3/p2/spans2.el, check robust to order: (length <= 30, every
  colour asked is the program's or unspecified-bg/-fg/brown).  GNU (t t), head (t t), base (t t) in
  this form and in a text-property form (spans3.el): the record's failing form (base asked ~101,360
  colours) was not recovered; committed as a guard, run plain and under EMAXX_GC_VERIFY=1.
24b. (ec65ed8a) The first form of item 24 made upcase-unibyte dearer (8,129.5 -> 8,268.7 a unit):
  string_like still copied the text and cloned the intervals before shared_string_copy.  The unibyte
  path now reads each byte from the copy (SREF), per-byte borrow, no string_like; 7,992.6.

### Checks at ec65ed8a (part 2)

- rustfmt and clippy (--all-targets --all-features -D warnings) clean at every commit.
- cli_parity, the 13 tests of the round (5 of part 1, 8 of part 2), --test-threads=1: 13 passed plain
  and 13 under EMAXX_GC_VERIFY=1 (at 5c191c44; the upcase test again at ec65ed8a, both modes).
- lib (gate): tty:: 83 passed 2 ignored; the 26 tests that install the tty reader, poller or frame
  redraw (filters tty_ minibuffer blocking_tty timed_tty input_decode keyboard_macro_records live_
  native_minibuffer read_string_history tmm_nested write_region_mustbenew) 166 passed 2 ignored;
  `case' 115 passed; upcase/downcase/capitalize/casify/case_table 17 passed (ec65ed8a); replace_match 8;
  mode_line 10.
- round_audit --base 5e3b449d (at 5c191c44): HARD 0; R2 4: variables.rs:4284 and display.rs:4155 (part
  1's, as recorded), tty.rs:734 `let _ = redraw_with_echo_policy' (redisplay's io::Result dropped as
  before; the line changed only to pass &state), tty.rs:8534 `.unwrap_or_default()' (a window's view
  before its first display, as before; the line changed only to borrow); 1,521 changed lines, tests
  +13, assertions +20.
- The full cli_parity (its other tty tests) was not run in this part.

### Probes (minimal env, unit.py via probes.sh), base439 against e3head2 (ec65ed8a's tree)

  native-funcall 427.2 427.1; native-apply 427.1 427.1; native-mapcar 3,252.6 3,252.7; mapcar-bc
  33,876.8 33,893.3 (+16.5, see below); interp-ignore 3,055.4 3,055.3; lex-rec 46,515.3 46,480.7;
  dyn-rec 29,795.2 29,795.8; apply-11 1,271.7 1,271.7; callint 1,165,476.0 1,164,896.8; callint-p
  17,324.2 17,321.3; string-match 2,591.6 2,591.7; killall 36,985.9 36,985.2; replace-match 31,960.2
  31,952.1; upcase-unibyte 8,129.5 7,992.6; startup 121,171,245 121,134,330.
  (e3head, 5c191c44, before 24b: mapcar-bc +21.8, upcase-unibyte +139.2, callint -1,644, startup -33,807.)
  mapcar-bc by function (fn.py, base439 against e3head2, scratch/e3/p2/fn-mc-*.txt): PAD min total
  +5.5 (HashMap<String, i64, RandomState>::insert +4.8 -- a randomly seeded hash, it moves either way
  between runs; pdumper_load -1.8; mem_find +0.6), PAD 1000 total +1.2 (pdumper_load +2.3, the same
  HashMap insert +1.5, the collector's stack scan +0.3/mem_find +0.3).  No function of mapcar's path
  rises; the movers are the seeded hash and the image loader's share of the N2-N1 difference, as
  probes.sh's +16.5 against fn.py's +5.5 and +1.2 shows: noise and layout, not a cost of the round.

### Found in part 2, not this round's

- GNU 30.2 itself dies (Fatal error 11) when x-popup-menu runs from pre-redisplay-function or from
  menu-bar-update-hook on a tty (scratch/e3/p2/menu2.el, E3_TRIG=preredisplay / menubar).
- replace-match: GNU's replace_range copies SDATA (new) after the hooks (with SBYTES read before), so an
  aset of NEWTEXT in a before-change function changes the inserted characters; Emaxx inserts the text
  read before the hooks.
- tty face realization order and liveness (point 2 above): the renderer's two-phase walk.

## Status at hand-back of part 2 (context limit), branch wip/e3 at ec65ed8a, pushed

Done: the record's commits 1-31 (part 1: 1-14; part 2: 15-31), plus 54e831ab (item 27's test
tightened before its fix) and ec65ed8a (item 24's cost); both points of the brief settled (point 1: the
record's trigger has GNU's answer, gamma; point 2: found and recorded, rooted form left).
Left, in order:
1. The census tools (none written): /home/user/emaxx-work/census/borrows.py (output borrows.txt): every
   RefCell guard (borrow/borrow_mut/try_borrow*, Ref/RefMut, with_borrow_mut closures) held in a local or
   a temporary across a call that can run Lisp; read each site (HELD BY DESIGN with the reason, FIXED,
   or nothing between).  Known by hand already: the hook slots are all Rc clones now (tty reader,
   poller, frame redraw, echo area display, menu activation, keyboard terminal, sys-modes;
   resize_echo_area_exactly already was); the TtyState borrows in redisplay are per access; the menu's
   borrows hold across menu_display (takes &Interpreter, no Lisp); native_comp/state.rs:272 held by
   design (the record).  Then /home/user/emaxx-work/census/heapfields.py (heapfields.txt): struct
   fields, enum payloads and closure captures holding Lisp values in heap storage across a call that
   can run Lisp or collect (the record: 187 sites, ROOTED 163, NOTHING BETWEEN 13, NO LISP VALUE 2,
   FIXED 9).  Fix what is found, each with its test first.
2. Checks after the census: rustfmt, clippy, the touched files' lib tests, cli_parity's new tests and
   the full cli_parity tty tests (not run in part 2 beyond the round's 13), round_audit --base 5e3b449d.
3. Probes after the census (relbuild.sh, probes.sh), callint, callint-p, string-match, replace-match,
   upcase-unibyte read closely; any probe above +2 by function in two environments.

## Part 3

The census tools, E2's LEFT sites, the final checks.  Scratch: scratch/e3/p3/.  Tools and files in
/home/user/emaxx-work/census/ beside E2's: lispgraph.py (heapvals.py's source tables and call graph,
copied so the three tools read one graph; CENSUS_ROOT names the tree), borrows.py, heapfields.py,
their readings (borrows-readings.txt, heapfields-readings.txt), outputs (borrows.txt, heapfields.txt),
readings-e3.txt (E2's LEFT sites read here, keyed to wip/e3's lines) and heapvals-e3.txt (heapvals.py on
wip/e3 with E2's readings and these).

### borrows.py

A guard: a local bound to a borrow (`let g = x.borrow_mut()', `let Ok(g) = x.try_borrow_mut() else',
with `?', `.ok()', `.unwrap()', `.expect()', `.map_err()' after; `if let Ok(g) = ...'; a call of one of
the 13 functions returning Ref/RefMut), live to its `drop' or its block's end (a guard drops at scope
end, not at last use); a temporary borrow, live to its statement's end, through a `match' or an `if let'
body or a loop, to the end of a plain `if'/`while' condition, and to the end of its operand of `&&'/`||'
(each a temporary scope) unless that operand is a `let'; a `with_borrow(_mut)' closure.  A site: a guard
live across a counted call of the graph.  Checked on round 439's tree (scratch/e3/base439-tree, a
detached worktree): it finds 16 sites there, among them the 6 this round fixed (the tty reader's and
poller's with_borrow_mut, the redisplay hook's and echo area display's TtyState guards, the menu's face
resolution).  Why so few: a guard on a RefCell inside the interpreter (interp.buffer and the rest)
cannot be held across a call taking the interpreter mutably -- the borrow checker refuses it -- so only
cells outside it (Rc<RefCell<..>>, thread-locals, string and buffer handles) can be.
At ab1d08aa: 10 sites; HELD BY DESIGN 1 (native_comp/state.rs:272, the unit's compiler context, as
the record), NOTHING BETWEEN 2 (match guards: display.rs print_error_message, filelock.rs
lock_host_name), NO LISP 7 (calls the graph merges by name that take &Interpreter: stat_visited_modtime,
print_prune_string_charset, string_width_walk with a no-op composition callback, lay_out_line,
encode_terminal_cells, the menu's menu_display); FIXED 7 on the base (listed at borrows.txt's end).

### heapfields.py

Fields and payloads of a heap container of a Lisp-holding type, not RootedVec (170 of them, 72 types);
a site: a function of the Lisp set naming the field through `self' (a method of its type), a parameter
or a local declared with the type, with a counted call between its first and last mention; a payload
matched (`Type::Variant') before a counted call; a stored closure (Box/Rc::new (move |..|)) whose body
runs Lisp, with the enclosing function's locals it names.  19 sites: ROOTED 8 (the tty frontend's stored
closures and the keyboard queue: the queue rooted by with_keyboard_buffer, TtyState's Lisp values in
RootedVecs; UnwindAction::Restriction moved into the marked specpdl), NOTHING BETWEEN 8, NO LISP VALUE 1
(DecodeLayout.eol: positions, codes, charset names), FIXED 2 (ReadLiteral::HashTable: by E2 on wip/e2,
the literal's fields read before its Lisp; not repeated here).  Narrower than the record's tool (187
sites, most of them InterpreterState's and the dumper's fields, ROOTED there by the collector's own
marking): fields reached through paths not naming the type (interp.state.x, elements of vectors) are
not followed.  That is the tool's stated limit, left as is.

### E2's LEFT sites (readings-e3.txt)

50 locals and 8 statics, every one classed (heapvals-e3.txt: none LEFT; the 61 UNREAD left there are
E2's own sites in files E2 changed, read on wip/e2 at other lines):
- redisplay_window.rs (23): Row is three usizes (NO LISP VALUE; the graph merged it with mode_line.rs's
  Row by name); Rc<VisualLine> NOTHING BETWEEN (Rows holds a &Buffer, no interpreter).
- tty.rs (24): the windows held in layout_windows, redisplayed, declined_by_window and the jobs are
  `layout''s (window_render_layout's RootedVec, alive to the end): ROOTED; the specs, visual lines and
  layouts read while the job's buffer is borrowed (no &mut interpreter possible): NOTHING BETWEEN;
  display_face_jobs, extend_jobs, the echo face spans: FIXED by e13f561d (part 1); `let _ =': NOTHING
  BETWEEN; events across next_raw_event: fixnums only; the poller's queue and state: ROOTED.
  margin_string_jobs: FIXED (ab1d08aa, below).
- runtime.rs:2056/2257 (here 2060/2261): ROOTED -- each window is its saved vector's SW_WINDOW, and the
  vectors are in saved_windows (a RootedVec) through the deletion loop.
- mode_line.rs:2103 (here 2101): FIXED by 4df21e3e (the row's InvisibilitySpec was the one heap part).
- the statics: ECHO_AREA_DISPLAY, TTY_EVENT_POLLER, TTY_FRAME_REDRAW, RESIZE_ECHO_AREA_EXACTLY,
  KEYBOARD_TERMINAL, TTY_MENU_ACTIVATE: ROOTED (closures holding the rooted queue and TtyState), each
  called holding nothing since part 2 (96981821, 0fd87198, e71763ee, 448082fc, ea604780);
  TTY_EVENT_READER: no frontend installs one (tests only); WALK_LAYOUTS: NOTHING BETWEEN
  (share_walk_layouts (false) before every fontification).

ab1d08aa xdisp.c: a tty redisplay's margin strings are kept until painted.  GNU produces a margin
  string's glyphs when its iterator reaches the property; the tty redisplay gathered the margin
  strings while planning and painted them after every window's Lisp and the text faces' realization,
  in a plain Vec.  Now a RootedVec.  No test: scratch/e3/p2/margin.el (a tty-color-desc advice deletes
  the overlay and collects): GNU never shows the margin string either (its redisplay goes again when
  its Lisp changes the buffer), nor did the base; without the deletion both show it.

### Final checks at ab1d08aa (part 3)

- rustfmt clean; clippy --all-targets --all-features -D warnings: 0 findings.
- round_audit --base 5e3b449d: HARD 0; R2 4 (the same four as part 2: variables.rs:4284, display.rs:4155,
  tty.rs:734, tty.rs:8538 -- 8534 before ab1d08aa's 4 lines); 1,544 changed lines, tests +13, assertions
  +20.
- cli_parity in full, LANG=C LC_ALL=C, --test-threads=1: 237 passed, 0 failed (2,274.5 s), the tty
  tests included.
- Release build e3final (ab1d08aa, clean tree); probes.sh into m2/probes/e3final.txt, base439 against
  e3final: native-funcall 427.2 427.2; native-apply 427.1 427.1; native-mapcar 3,252.6 3,252.7; mapcar-bc
  33,876.8 33,893.3 (+16.5); interp-ignore 3,055.4 3,055.3; lex-rec 46,515.3 46,480.0; dyn-rec 29,795.2
  29,794.3; apply-11 1,271.7 1,271.7; callint 1,165,476.0 1,164,882.6; callint-p 17,324.2 17,321.8;
  string-match 2,591.6 2,591.7; killall 36,985.9 36,985.6; replace-match 31,960.2 31,951.3;
  upcase-unibyte 8,129.5 7,992.5; startup 121,171,245 121,134,297.
  mapcar-bc by function on e3final (scratch/e3/p3/fn-mc-*.txt): PAD min total -3.8, PAD 1000 +5.6; the
  movers are HashMap<String, i64, RandomState>::insert (a seeded hash: +1.7 and +5.6), pdumper_load
  (+1.7, -2.3) and BigInt remainders (-2.2, +0.9): no function of mapcar's path rises -- layout and
  noise, as at e3head2.
- Library tests, LANG=C LC_ALL=C (gate): the touched areas (filters tty:: case mode_line replace_match
  minibuffer menu echo frame_or_buffer window_change insert_file skip_debugger file_name_handler treesit
  face terminal keyboard read_event timer redisplay): 463 passed, 0 failed, 2 ignored (2,047.7 s).
  A full run was stopped after 1,231 passed (it ran at about 6 tests a minute under the release build and
  valgrind beside it); two failed in it: eval_02 byte_compile_file_reports_an_unwritable_target_like_gnu
  (unexpected-success: this container runs as root, so the "unwritable" directory is writable -- the
  environment, failing alone too) and eval_01 subprocess_exit_is_event_driven_and_notifies_newest_
  process_first_once (passes alone: timing under load).

### Found in part 3, not this round's

- The full library suite takes hours on this machine with two test threads; the root-run container
  makes byte_compile_file_reports_an_unwritable_target_like_gnu fail.
- styled_format.rs lisp_string_width: GNU's lisp_string_width also finds automatic compositions
  (find_automatic_composition, Lisp through auto-composition-function); Emaxx's path for a string with
  no intervals reads only static ones.

## Status at hand-back of part 3, branch wip/e3 at ab1d08aa, pushed

Done: the record's 31 commits and the part 2 additions; ab1d08aa (margin strings rooted); borrows.py and
heapfields.py written, run on the head, every site read (borrows: 10 sites, HELD BY DESIGN 1, NOTHING
BETWEEN 2, NO LISP 7, and 7 FIXED on the base; heapfields: 19 sites, ROOTED 8, NOTHING BETWEEN 8, NO
LISP VALUE 1, FIXED 2); E2's 58 LEFT sites all classed (readings-e3.txt; heapvals-e3.txt has none LEFT,
its 61 UNREAD are E2's own sites in files E2 changed, read on wip/e2); the final checks above.
Left: the port onto wip/e2 (the coordinator's), after which heapvals.py should be rerun on the ported
tree with readings.txt + readings-e3.txt (line keys move); heapfields.py's narrower reach (fields
through paths not naming their type) is its stated limit.
