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
