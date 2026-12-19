# Review of round 441 (soundness round E3 ported onto round 440)

Branch wip/r441 at e1defb55 (34 commits on 3652d483), and at the coordinator's request wip/r441b =
e1defb55 + 40771f83 ("cleanup_vector: a reclaimed frame's payload is dropped out of line").
Binaries: GNU /home/user/emacs/src/emacs; head bin/r441head/emaxx (e1defb55); bin/r441b/emaxx
(40771f83's tree, built from e1defb55 with the change uncommitted: build.log line 2 is "1"; the
binary has the drop_frame symbol, r441head has not); base bin/r440fin/emaxx (7788dcd8, which differs
from 3652d483 only in HANDOVER.md). Scratch: /home/user/emaxx-work/scratch/r441/ (t/ the programs,
run/<name>-<build>/ each run, ptyrun2.py the pty driver, units*.txt, fn*.txt, cg/ callgrind outputs).
Nothing was edited, committed or pushed.

## Verdicts

1. Cheating: PASS.
2. C/Lisp boundary: PASS.
3. Breakage: (a) one minor regression of the round (F1); (b) cost: FAIL at e1defb55 (callint,
   cleanup_vector +102 a unit, real), PASS at r441b on the layout account, which holds (path rises
   +39 < 50); (c) PASS; (d) PASS, no site misclassed.
4. Tests: PASS (13/13 plain and under EMAXX_GC_VERIFY=1, on e1defb55 and on r441b).

## 1. Cheating

- Port: `git merge-tree --write-tree 3652d483 ab1d08aa` gives tree 52d35b1b, which differs from
  e1defb55 only in src/lisp/eval/variables.rs, the conflict (E3's form taken, 18 lines of the 440
  form dropped). Confirmed.
- Diff scan (3652d483..e1defb55): no `#[allow(`, `#[expect(`, `cfg_attr(..allow`; no change under
  tools/ or .github/; no removed or changed assertion (the only `-` lines in tests are Box::new ->
  Rc::new in 30 lib tests' hook installers, src/lisp/primitives/tests.rs); no `unsafe` added; nothing
  keyed on a test, a file name or a probe. 40771f83 adds one `#[cold] #[inline(never)] unsafe fn
  drop_frame` (vectors.rs), no allow.
- The 13 new tests are all in tests/cli_parity.rs; each compares Emaxx with GNU run live (oracle() =
  CARGO_MANIFEST_DIR/../emacs/src/emacs; assert_same, run_tty, run_pty_typing). Three also pin GNU's
  answer (gamma; (true,false,Some(0)) twice).
- Each test's program re-run by hand (batch: runbatch.sh; tty: ptyrun2.py, 80x24, TERM=xterm, keys
  after 3 s), head = GNU byte for byte in all 13; r441b release = GNU in all 13:

  | program | GNU | head | base r440fin |
  |---|---|---|---|
  | fbc-watcher | (t ((new "nnn") t) nil) | same | (t ((lambda lambda lambda lambda lambda) nil) t) |
  | expanded-names | (... (file-newer-than-file-p "/e3:g-x" "/e3:h-x") (write-region nil nil "/e3:w-x" ...) "/e3:v-x") | same | "/e3:h-x" "/e3:h-x" and "/e3:v-x" as the region's file |
  | replace-charsets | (83 (nil (charset chinese-gb2312) (charset greek-iso8859-7))) | same | freed memory printed |
  | skip-debugger | (e3-sig done t 3001) | same | same (guard) |
  | wcf (pty) | (a b) | same | no output, Fatal error 11 |
  | twm (pty) | gamma | same | panicked tty.rs:15109 RefCell already borrowed |
  | kbd (pty, C.UTF-8) | ((timer nil) (key 233)) | same | panic in local.rs, RefCell already borrowed |
  | nest (pty) | ((inner beta) (outer gamma)) | same | ((outer beta)) |
  | replace-match | #("a12345efgh" 1 6 (face (new 1))) (face (new 1)) | same | (face (old "12345")) |
  | up (24 faces) | the 24 faces, nil, original, 1 | same | freed plists showing the load's forms |
  | ml (screen) | E3LEFT::E3RIGHT, no HIDDEN | same | HIDDEN shown |
  | inner (screen) | INNERMSG, no OUTERMSG | same | OUTERMSG only |
  | spans2 | (t t) | same | (t t) (guard) |

  These are the log's stated answers (e3-log.md items 1-31) in every case.
- Weak tests (not cheats; GNU's answer is compared): skip_debugger_keeps_the_conditions_across_the_message
  never reaches the conditions walk after the Lisp on Emaxx, because Emaxx reads the cdr of
  `debug-ignored-errors' before the message's Lisp (N1 below), so it guards nothing of the fix;
  tty_redisplay_keeps_its_face_spans_while_faces_realize accepts "brown" and up to 30 colours, i.e.
  Emaxx's recorded realization-order difference, and passes on the base.

## 2. The C/Lisp boundary

- Hooks (GNU: function pointers in struct terminal, or static C functions called directly). Each slot
  now holds an Rc<dyn Fn>; the caller clones it (`with_borrow(Option::clone)') and calls it holding
  nothing, the slot left in place, so a call from inside finds it: echo_area_display (display.rs:498),
  TTY_EVENT_READER / TTY_EVENT_POLLER (interactive.rs:1814, 1827), TTY_FRAME_REDRAW (interactive.rs
  run_tty_frame_redraw), SYS_MODES_HOOK (kbd_input.rs:149), KEYBOARD_TERMINAL's read_socket_hook
  (kbd_input.rs gobble_input), TTY_MENU_ACTIVATE (menu.rs:1689). All called directly, as GNU's C, not
  through a symbol. No slot is still taken out (grep for with_borrow_mut(Option::take|mem::take): only
  terminal.rs:241's tputs buffer). Difference without a program: GNU's gobble_input re-reads
  t->read_socket_hook on each iteration of its loop; Emaxx clones once.
- replace_range (insdel.c:1446 prepare_to_modify_buffer, 1562 string_intervals (new)): Rust; NEWTEXT's
  intervals lent after modify_current_buffer's hooks (search_coding.rs:316-328), a substituted text
  none, as Freplace_match's make_specified_string.
- casify_object (casefiddle.c:333 obj = Fcopy_sequence (obj), SSET per changed byte): Rust;
  shared_string_copy = copy_with_properties (a fresh string, intervals copied), store_character_in_place
  only when mapped != code, (cased & 0xff) = make_char_unibyte. Edge probe upc.el (empty unibyte eq,
  raw bytes, capitalize, upcase-initials, propertized): GNU = head = base byte for byte.
- tty_menu_activate (term.c, called by tty_menu_show directly): the frontend closure, called directly;
  faces resolved by realized_face with no TtyState borrow (tty.rs:15147); the state borrowed only
  around menu_display (takes &Interpreter); read_menu_command holds nothing.
- run_window_change_functions_1 (window.c:3825, next = XCDR read before safe_call1): display.rs:4155
  walks the cons cells in place (cons_values), calls window_change_safe_call on the value (funcall).
- skip_debugger (eval.c:2059): Rust; the conditions walked as a list with EQ while CONSP (a vector
  matches nothing, as GNU). error-message-string is reached by `call', but an advice on it is not run
  on any build (skip2.el: e3-adv nil on GNU, head, base), as GNU's direct Ferror_message_string.

## 3. Breakage

### (a) Fixes against GNU; round 440 kept

- Each fix read against the cited C: dispnew.c Fframe_or_buffer_changed_p (6469 Fset, then the
  record walk), fileio.c's locals (FileArgs, system.rs:2662-2717), REPLACE's runs (file_io.rs:3173
  RootedVec of the copied plists), eval.c skip_debugger, window.c, frame walks (RootedVec of
  FrameRefs: runtime.rs:1703, faces.rs:1483, terminals.rs:104, display.rs:4274, tty.rs:10216),
  treesit query_capture (RESULT consed, nreverse, as treesit.c), FRAME_FACE_CACHE
  (eval.rs:4635, cleared in free_all_realized_faces runtime.rs:1176 and retire_frame terminal.rs:1282),
  insdel.c, casefiddle.c, TEXT_PROP_MEANS_INVISIBLE (xdisp.c:5086; mode_line.rs:1017).
- Round 440 kept: the port is the merge; round 440's system.rs hunk (directory_files' `kept'
  RootedVec, system.rs:3304) present; treesit.rs:187/220 Fmapconcat through
  treesit-pattern-expand's symbol present; kill-all's files untouched by E3. Round 440's nine
  cli_parity tests on the head: 9 passed plain (6.6 s) and 9 under EMAXX_GC_VERIFY=1 (6.8 s).
- Behaviour gained: a mode line with buffer-invisibility-spec (nil) (ml2.el): GNU hides every
  property-less string (TEXT_PROP_MEANS_INVISIBLE (nil) is 1 when nil is in the spec), head the same,
  base showed them all; control with spec nil: all three show them.
- F1 (the round's, minor): display.rs:1358/1369, frame-or-buffer-changed-p with a watcher on VARIABLE
  that makes buffers: after the Fset the state is gathered again and stored with aset_vector_value,
  which signals past the vector. fbc2.el (watcher makes 15 buffers): GNU (t 35), base (t 35), head
  ((error "Args out of range") 35). GNU's t comes from writing past the vector (ASET beyond ASIZE,
  only an eassert at dispnew.c:6504), so GNU's own behaviour is undefined there; the base's answer
  was GNU's visible one.

### (b) Cost (unit.py, minimal env, valgrind one at a time)

| probe | r440fin | r441head (e1defb55) | r441b (40771f83) |
|---|---|---|---|
| callint (200 600) | 1,152,900.3; 1,153,021.1; 1,153,016.2; 1,152,925.7 | 1,153,201.0; 1,153,670.1; 1,153,672.2 | 1,153,019.0 |
| callint-p (2000 6000) | 17,328.5; 17,301.6 | 17,315.7 | 17,312.9 |
| string-match | 2,577.6; 2,577.7 | 2,577.7 | 2,577.7 |
| killall | 35,042.9; 35,043.3 | 35,043.2 | 35,042.9 |
| replace-match | 31,715.7; 31,725.8 | 31,704.0 | 31,714.0 |
| upcase-unibyte | 8,129.2; 8,129.4 | 7,992.4 | 7,992.4 |

(The r441b column and the base's second value were measured in one work directory per probe for both
builds; the coordinator's own m2/probes/r441head.txt reads callint 1,153,791.5 and callint-p
17,322.7 against 1,152,894.0 and 17,315.4.)

- e1defb55: callint +180 to +770 by unit.py. fn.py: PAD min +1,167.2, PAD 1000 +317.5. Persisting in
  both: cleanup_vector +102.5 / +102.2. Call counts from kept callgrind outputs (cg/): cleanup_vector
  13,410 calls at 600 and 3,143 at 200 in both builds, 21.1 -> 25.1 instructions a call: +4 a call x
  25.7 calls a unit, as the coordinator's account says (FrameValue's new HashMap drop inlined into
  cleanup_vector). Real, on the probe's path (the sweep): the condition fails at e1defb55.
- r441b: cleanup_vector +0.5 (min) / -0.5 (1000): gone. callint fn.py PAD min +232.1, PAD 1000
  +227.2. Rising in both environments with equal call counts (counted on e1defb55's runs, the same
  code there): clear_message +21.0 (2 calls a unit: the echo area's RootedVec spans dropped,
  display.rs:176-181), read_command_event +6.0 (42 calls), specbind_symbol_record +5.0 (41 calls),
  signal_or_quit_entering +4.0 (4 calls), echo_truncate +3.0 (3 calls): +39 a unit, which is within
  callint's 50. The rest varies between environments: StandardBuckets::lookup +88 / below 0.25,
  find_interned +44.9 / below, memcmp +44.2 / +212.2 -- find_interned's calls equal (388.1 a unit)
  while lookup's calls differ (10 -> 15.5 a unit on e1defb55's runs), i.e. misses of the address-keyed
  AddressNames cache (types/symbols.rs:30, 4,096 direct-mapped slots keyed by a text's address), which
  depend on the binary's and the environment's addresses; and the conservative stack scan (mem_find
  +5.7 / +18.0 with differing call counts, collect_below_stack_top +5.7 / +15.3,
  live_small_vector_holding +3.8 / +16.8). The base alone moves 127 between runs. The coordinator's
  account holds; functions on the path do rise, +39 in all, all five per call constant.
- callint-p r441b: fn.py +11.4 (PAD min: all of it memcmp +12.0) and -0.7 (PAD 1000): no function on
  its path rises; the base alone moved 27 between two unit.py runs. Layout.
- string-match +0.0, killall -0.4, replace-match -11.8, upcase-unibyte -137.0 (r441b).

### (c) Soundness of what the round adds

- Borrows: TtyState is borrowed per access in redraw_with_echo_policy, resize_mini_window,
  draw_echo_row_composed and selected_window_mode_line_checks; a scan of every `state.borrow*'
  statement in tty.rs that also calls the interpreter finds only lnum_for (takes &Interpreter),
  an `if' condition (dropped before its body) and menu_display (&Interpreter). The final paint's
  borrow (tty.rs:10047) covers no Lisp. realized_face (tty.rs:201) borrows the frame only for the
  lookup and the store, after is_live. casify's per-byte borrow and borrow_mut hold no Lisp;
  replace_match's newtext_ref.borrow() is held across replace_range_current_buffer only (no Lisp).
- Roots: FileArgs are stack arrays (8 words) moved by value into FilePreamble and
  FileNameDispatch::Native, read by the caller's frame; RootedVec frames, spans, jobs; RootedIntoIter
  keeps the unconsumed elements in the registered buffer (alloc.rs:1404-1490), so `for .. in
  display_face_jobs' keeps the rest rooted across each realization; the upcase copy is a stack Value
  and with_lisp_stack_roots; skip_debugger's list a stack word.
- unsafe: none added by e1defb55; 40771f83's drop_frame states "FRAME is the payload of an allocated
  frame nothing reaches, dropped once", true: its one caller is cleanup_vector's VectorTag::Frame arm
  under cleanup_vector's own contract, as the inline drop_in_place before it.
- Checked, not a finding: FileArgs::from_slice (system.rs:2686) runs at system.rs:2760 for every
  handler-dispatched operation before the match and would panic past 8 arguments; the only builtins
  dispatched there with more than 6 are write-region (7); process-file and start-file-process are
  Lisp (no Rust builtin), and a 12-argument process-file / start-file-process runs on the head as on GNU.

### (d) Censuses

- Re-run on e1defb55 (CENSUS_ROOT=/home/user/emaxx-r441, the readings given): borrows.py 10 sites,
  same classes (one key moved, display.rs 5111 -> 5115); heapfields.py 19 sites, same classes
  (coding.rs 2333 -> 2356; 172 fields against 170); heapvals.py with readings.txt + readings-e3.txt +
  readings-r441.txt: 292 sites, FIXED 14, NO-LISP-VALUE 67, NOTHING-BETWEEN 52, ROOTED 159, none LEFT
  or UNREAD (as census/heapvals-r441.txt; one type print differs, fontset.rs:701).
- Read: the 7 FIXED of borrows.txt (each removed guard seen in the diff: interactive.rs 1813/1826,
  tty.rs 727, 749-750, 1422, 15109); the 2 FIXED of heapfields.txt (ReadLiteral::HashTable, round
  440's, macros.rs:166 hash_table_from_read_fields); others: native_comp/state.rs:272 (HELD BY
  DESIGN), display.rs:5115 and filelock.rs:321 (match guards), files_process.rs:613, print.rs:400
  (print_prune_string_charset takes &Interpreter), styled_format.rs:256, tty.rs:5423, 10047, 15381,
  15595; heapfields' four run_owned closures, SharedEventQueue.0 (read_avail_input: each borrow_mut a
  statement's temporary), make_event_poller, make_menu_activate, CharacterDisplay.face_spans,
  Rows.visuals, ReadLiteral::Record/Closure (prepare_closure_literal's string-as-unibyte runs no
  advice: bclit.el (0 (x) nil 30 (k30 "kkkk")) on all three), DecodeLayout.eol, the
  UnwindAction::Restriction pair. E3's takeovers of E2's LEFT list: runtime.rs:2060/2261 (windows of
  the saved vectors held in the saved_windows RootedVec), tty.rs:1000 (fixnums), 8306/8311 (from
  `layout', a RootedVec), 8453 and the face jobs (FIXED, RootedVec), mode_line.rs:2101 (FIXED, spec
  field gone), redisplay_window.rs Row (three usizes), the eight statics (each slot's callers seen
  cloning and calling holding nothing). None misclassed.

## 4. Tests

- e1defb55, gate profile, -j2, RUSTUP_TOOLCHAIN=1.100.0, LANG=C LC_ALL=C, --exact --test-threads=1,
  the 13 new cli_parity tests: 13 passed plain (76.1 s), 13 passed under EMAXX_GC_VERIFY=1 (79.2 s)
  (scratch/r441/cli-plain.log, cli-verify.log). No new lib test (the lib changes are the hook
  installers' Box -> Rc).
- r441b (40771f83), the same 13 tests, gate build of /home/user/emaxx-r441b in a copy of the gate
  target (CARGO_TARGET_DIR=scratch/r441/tgt): 13 passed plain (81.4 s), 13 passed under
  EMAXX_GC_VERIFY=1 (79.4 s) (scratch/r441/cli-b-plain.log, cli-b-verify.log).

## Not the round's (the code was the same at 3652d483)

- N1: variables.rs:4349 skip_debugger reads the next cell of `debug-ignored-errors' before the
  element's Ferror_message_string; eval.c:2066 reads XCDR (tail) after it. skip2.el (the message's
  Lisp appends e3-sig to the list): GNU (e3-sig nil nil), head and base (e3-sig t nil). It is why the
  round's skip_debugger test cannot reach the conditions walk after the Lisp.
- N2: variables.rs:4293/4313 maybe_call_debugger reads `error-conditions' itself, after handler-bind
  handlers ran; eval.c:1881 reads CONDITIONS once before them (1917) and passes it to
  maybe_call_debugger (1952). skip3.el (a handler-bind handler changes the conditions): GNU (e3-sig t),
  head and base (e3-sig nil). The resolution's comment "signal_or_quit's CONDITIONS" overstates it.
