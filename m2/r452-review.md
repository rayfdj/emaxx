# Round 452 review (R17a6, the process resources made after the load)

Commits 0a1c9a4a..70d78cba on wip/r452.  Programs and outputs:
/home/user/emaxx-work/scratch/r452rev/ (run3.sh: a dump of DUMPn.el then
probeN.el on GNU, bin/r451, bin/r452, and the probe in the -Q image;
run2dump.sh: dump, load, act, dump again, load, probe; out-*.txt and
c-*/ hold the runs).  LANG=C LC_ALL=C, HOME the run's directory.  No
build, no worktree, no valgrind; library tests run from the implementer's
saved test binary scratch/r452/libtest-70d78cba (RUST_MIN_STACK as
.cargo/config.toml sets it).

## 1. Order and hooks: PASS

- GNU pdumper.c: emacs relocations 5767, dump_hooks 5784-5785, LATE and
  VERY_LATE relocs 5793-5794, late hooks 5798-5799.  Registration order
  of the four this round makes: minibuf.c 2274 (emacs.c 1979),
  keyboard.c 13897 (1994), coding.c 12301 (2008), frame.c 6294 (2009);
  window.c 8507 the late one (2016).
- Head: pdumper/mod.rs install_image 452, run_dump_hooks 458
  (image_install.rs 174: minibuf, keyboard, coding, frame, GNU's order),
  load_dumped_code 463, region closed 492, run_late_dump_hooks 495;
  init_keyboard at init_after_pdump_load's end (image_install.rs 327,
  emacs.c 2555).  The process's static C variables (mod.rs 485-489) and
  init_alloc's two (473) are stored after the dump hooks / before the
  late hook, where GNU relocates them at 5767 and runs init_alloc at
  emacs.c 2025; no observable effect found (the base ran its hooks in
  install_image before them too).
- Double dump (run2dump.sh dd: load, define-key in both kboard maps,
  set-coding-system-priority, prefer-coding-system, cons, two
  collections, dump, load, cons, collect, probe): head identical to the
  base line for line; the kboard maps held in variables survive with
  their parent eq function-key-map; categories as GNU's.
- Reading the kboard before the hooks: a dump whose current buffer is
  hidden and no visible buffer is left (dump7.el) runs Lisp from
  make_initial_frame's other_buffer_safely (terminal.rs 1153-1158): the
  head aborts ("current_kboard before init_keyboard",
  get-scratch-buffer-create -> substitute-command-keys), GNU segfaults in
  the same call (gdb: window.c 8538 -> frame.c 1204 -> frame.c 1064 ->
  buffer.c 1803), the base exited 255.  GNU's crash reproduced; not
  counted as a fault.
- --fingerprint, --version, a missing and a non-dump --dump-file: exit
  as the base (the dropped for_image editor's unforward path).

## 2. Nothing lost at the load: PASS

probe1 after dump1 (kboard variables, both maps, a frame and a terminal
parameter, terminal and keyboard coding set) and in -Q: frame
parameters, terminal parameters, codings, buffer lists, the kboard
variables (all 14, probe9 too), directories, frame/terminal/window
lists, read-key-sequence of an unread key, through
local-function-key-map and through input-decode-map, execute-kbd-macro:
head = base = GNU.  Display count and time (probe6): head = GNU, base
not.

## 3. Records: PASS

us-ascii and main-thread found in neither for_image nor its obarray
(library test, passes); main-thread eq (current-thread), in a dumped
list and vector, through a second dump (mt): head = base, GNU refuses
the first dump ("fixup object not dumped").  classify.py on the
implementer's census output: 1,130 records, all keys (684 keys, 446
keys and C variables); the before-load names are the keys plus nil and
t.  (Census not rebuilt.)

## 4. Kept list and T2: FAIL

- T2: `minibuffer_list' is now set after the load
  (init_minibuf_once_for_pdumper, image_install.rs 193, then
  get_minibuffer in the late hook) and is in none of dump_roots.rs's
  lists (dumped as RootSlot::MinibufferList, image.rs 643; GNU
  minibuf.c 2287 resets it).
- The standard syntax table's objects (and *scratch*, *Messages*) are
  kept with no GNU line making them before the dump is read (GNU makes
  them in temacs only, emacs.c 1975, 1978); the log says so and defers
  to the buffers plan: the brief's either/or is not met.
- Moved items: the kboard maps (keyboard.c 13936 hook plus init_keyboard
  12698), the frame's face, windows and minibuffer window
  (make_initial_frame) after the load as GNU's; the case-table Fput is
  init_casetab_once's first step (casetab.c 249).

## 5. Tests: FAIL

- Expected outputs are GNU's (oracle() at run time); eb3f0fd0 precedes
  cdc43e17 and 26904746 precedes 12c8181f; the library test fails on
  the base by construction (eb3f0fd0's eval.rs 8461 makes the frame for
  for_image); the display test fails on the base (probe6).
- pdumper/tests.rs 3087-3088: `assert_eq!(numbers, live_numbers)' and
  `assert_eq!(frame_windows(&target), windows_before)' now compare
  values read after the load from the same windows with nothing between
  (windows_before read at 3055): they cannot fail.
- The criterion test's last assertion (DUMP.contains of the buffer named
  " *Minibuf-0*") was replaced in the fix commit cdc43e17 by eq with the
  dumped graph's minibuffer (tests.rs 5351); still able to fail; the
  commit message does not say so.
- pdumper.c 2813 confirmed for display_count.  No suppression, test-name
  keying, static, cache, forward to GNU or attribution in the diff.
- round_audit.py --base 0a1c9a4a: 0 hard findings, 8 changed assertions
  (7 mechanical renames, windows_before).

## Outside the round

- The dumped current buffer is not carried (GNU buffer.c 4861): after a
  dump with current buffer zz-cur GNU's root window shows zz-cur
  (window-point 6, its count 1, *scratch*'s 0); head and base *scratch*.
- syms_of_keyboard_for_pdumper's resets (keyboard.c 13917-13933) absent:
  this-command, last-command-event, last-input-event, the input-method
  event lists, last-event-frame keep their dumped values (GNU nil);
  base the same.
- A nilled frame prints "#<dead frame F1 ...>" (base F2), GNU "nil"; a
  nilled terminal "#<terminal 1>", GNU "#<terminal 0>".
- init_buffer's *scratch* made after a load runs no
  buffer-list-update-hook (GNU does); base the same.
- Fringe bitmaps' states made before the load; GNU's is a dump hook
  (fringe.c 1803).
- keyboard-coding-system after loading a session that ran
  prefer-coding-system 'latin-1 (dd): GNU iso-latin-1-unix, head and
  base no-conversion.
