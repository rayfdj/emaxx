# Round 463 review: D4 stage S13, the window accessors in window.c's form

Reviewed: wip/r463, c289e046..cd04ec69 (13 commits), read with `git show`/`git diff`
only; nothing in /home/user/emaxx-r463 was edited, checked out or built.  GNU:
/home/user/emacs (636f166c), its binary run under `ulimit -v 3000000` and `timeout 60`.
Binaries: base bin/b463f (c289e046's code), head bin/h463g (cd04ec69, build.log: clean
tree).  Emaxx runs under `timeout 120`, one heavy process at a time.  Scratch:
scratch/r463rev/ (gen/, guard/, tty/, np/, cp/, st/).  No cargo was run; the library
tests and the EMAXX_GC_VERIFY runs are the implementer's (logs in scratch/r463/fix*,
all "ok") and were not re-run here.

Verdicts: 1 PASS, 2 PASS, 3 PASS, 4 PASS, 5 PASS, 6 PASS, 7 PASS, 8 PASS,
9 FAIL (F1, a comment only).

## 1. Scope: PASS

- Added lines (`git diff c289e046..cd04ec69 -- src tools`, grepped for `static`,
  `OnceLock`, `thread_local`, `LazyLock`, `Cell<`, `HashMap`, `struct`, `enum`,
  `impl`, `allow(`, `expect(`, `cfg_attr`, `cache`): no hit outside test code.  New
  are functions only: rt 3617-3722 (three entries, `native_valid_window`,
  `native_selected_window`, two cold `extern "C"` signal functions), window.rs
  `frame_value` 317, `top_child_value` 325, `leaf_buffer` 990, `check_window_error`
  1046, `check_valid_window_error` 1052, types.rs `Value::buffer_ref` 2704 (returns
  the existing BufferRef).  No new type, table or dispatch; the nil-with-no-window
  fallback is the subr's own call (`invoke_unary_subr`), as rounds 461/462's entries.
  The attributes are hints (`#[inline(always)]`, `#[cold]`, `#[inline(never)]`,
  `std::hint::cold_path`, `black_box`); no lint suppression.
- Generator: three lines in `indexed_native_target`
  (tools/generate_native_subrs.rs 499-501), inside the span anti_cheat.rs 984-990
  audits (`fn direct_native_target` 411 .. `fn read_min_arg_constants` 557).  Tables:
  three lines each (Linux 306/309/317, Darwin 299/302/310), `call_fixed_subr(N,
  ENTRY_N, [arg_0])` to `direct_native_window_*(N, arg_0)`; no `c"` line changed.
- Reproduced by CI's recipe (frozen-run.yml 148-151, as round 459): the head's
  generator built with `rustc --edition 2024 -O` (1.100.0), run on
  /home/user/emacs/src and src/emacs under the limits, `rustfmt --edition 2024`:
  `cmp` with the committed Linux table: identical.  `--reemit` of the *base* Darwin
  table with the head's generator, rustfmt'd: identical to the head's Darwin table
  (so its change is exactly the generator's).  Re-emitting either head table is a
  fixed point after rustfmt (scratch/r463rev/gen/).
- abi.rs: `grep -c call_fixed_subr(` gives 1289 to 1286 (Linux) and 1279 to 1276
  (Darwin), MANY 53 both; the assertion's new values.

## 2. The store: PASS

Writers of w->contents at the head: `make_leaf_window` window.rs 1143 (the object;
nil where no buffer is registered under the id, see F1), `wset_buffer` runtime.rs
977, `wset_combination` 997, `unshow_window_tree` 2531 (nil),
`make_parent_window`'s copy display.rs 3206/3210 then `wset_buffer (p, Qnil)` 3228,
`substitute-object-in-subtree` completion.rs 598 (the reader's placeholder only),
the image graph copy eval.rs 5498 (`#[cfg(test)]`, 4819-4838).  Callers of
`wset_buffer` store nil or an object (runtime.rs 995, 1404, 2196, 2302, 2365, 2539;
terminal.rs 1474; buffer_edit.rs 2958, 2970).  No writer of a fixnum is left.

Readers: `contents_buffer_id`/`window_slot_buffer_id` (window.rs 979, 1159-1164,
`Kind::Buffer` only), `live_buffer_id` 1001, `leaf_buffer`, current-window-
configuration's p->buffer runtime.rs 1871, the squirrel 2537, vertical-motion
buffer_edit.rs 2944-2978, delete_all_child_windows display.rs 3431, the kill walk
display.rs 3761.  `git grep` finds no `Kind::Integer` arm or fixnum read of the
contents; every id is taken from the object.

- Marking: `lisp_cells` (alloc/vectors/windows.rs 792-821) holds `contents`;
  eval.rs 5933-5937 enqueues every Lisp field, as alloc.c mark_window's
  mark_vectorlike (7067-7071).
- Dump: context.rs 1318 `dump_nilled_pseudovec` for a window, as pdumper.c
  3087-3090; loading gives `install_dead_window` (eval.rs 6439, contents and frame
  nil).  The first frame is made after the load: on GNU, base and head alike
  `(eq (window-buffer) (current-buffer))`, `(eq ... (get-buffer "*scratch*"))`,
  liveness, the minibuffer window's buffer and an insertion through
  `(window-buffer)` print `(t t t t t "x" "x")` (scratch/r463rev/first.el).
- Counts: `adjust_window_count` (runtime.rs 962-971) and the recount (1008-1024)
  read the same id from the object as from the fixnum; what GNU counts for a live
  buffer (window.c 275-290) is unchanged.  (A killed buffer's count is not adjusted,
  as at the base; nothing reads it.)
- Nilled where GNU nils: delete paths, retire_frame (terminal.rs 1474) and
  make_parent_window go through `wset_buffer (.., nil)`.  One reader changes its
  answer toward GNU: delete_all_child_windows (display.rs 3431-3434, window.c 7565)
  now squirrels a never-redisplayed window's buffer, visible only while the restore
  runs Lisp (trap3.el, Q3/Q6).

## 3. The killed buffer: PASS

c45bdadb: arm (display.rs 7659-7668) and entry (rt 3617-3634) answer `leaf_buffer`
(window.rs 990-996): the contents where BUFFERP, live or not.  GNU window.c 642-651:
`w = decode_any_window (window); return WINDOW_LEAF_P (w) ? w->contents : Qnil;`,
WINDOW_LEAF_P = `BUFFERP ((W)->contents)` (window.h 606-607).  Same.

Runs (scratch/r463rev/guard/):

    trap.el  GNU:  (restored ((#<killed buffer> t)) #<buffer *scratch*> t)
             base: (restored ((nil nil)) #<buffer *scratch*> t)
             head: (restored ((#<killed buffer> t)) #<buffer *scratch*> t)
    g3 (the guard's third program): GNU = head byte for byte; base differs at
    `(restored ((nil nil nil ...` against GNU's `((#<killed buffer> t t ...`.
    trap2.el: head = GNU; base nil where GNU #<killed buffer>.
    trap3.el: head now reads #<killed buffer> as GNU; window-live-p (recorded
    outside) and the restore's order (below, outside) still differ, as at the base.

Section 6 1c's claim holds.  Checked: kill_buffer_id (runtime.rs 2618-2685)
replaces in windows (display.rs 3746-3771, every live frame, MINIBUF t) before
`live.set(false)`; the minibuffer refusal; buffer-swap-text writes no contents;
set-window-buffer refuses a killed buffer before `record-window-buffer` (GNU's
order); the restore installs a saved buffer only when live (runtime.rs 2296) and
keeps the old one only when live (2333-2335); deleted frames and windows hold nil;
the image's windows are dead.  Paths it does not name: `make_leaf_window` from
new_terminal_frame with a killed car of the minibuffer list (stores nil, then
set_window_buffer nil: less than GNU, not a dead buffer; base the same, see F1), and
a dead *current* buffer, which `buffer_object` returns (buffers.rs 649-657) and
make_leaf_window or vertical-motion would store as GNU's set_window_buffer would.
Neither is a dead buffer GNU's window would not hold.

## 4. The entries against GNU: PASS

GNU: decode_any_window 246-256 (NILP, CHECK_WINDOW window.h 486-489),
decode_valid_window 259-269 (NILP, CHECK_VALID_WINDOW = WINDOW_VALID_P, window.h
1186-1192), Fwindow_frame 339-345, Fwindow_buffer 642-651, Fwindow_top_child 685-695
with WINDOW_VERTICAL_COMBINATION_P (window.h 610-619: WINDOWP (contents) &&
!horizontal).  Emaxx: `window != nil` (0); WINDOWP by tag and header
(`WindowRef::from_value`); `is_valid` (contents non-nil) for frame and top-child;
BUFFERP of the contents (`buffer_ref`) for buffer; `from_value(contents) &&
!horizontal()` for top-child.  Each test is GNU's; the one more is the nil path's
`Option` test of `selected_window` (Q8).

| word | window-buffer | window-frame | window-top-child | = GNU, = base |
|---|---|---|---|---|
| nil, a window selected | its leaf buffer | its frame field | its contents if vertical, else nil | yes, yes |
| nil, none selected | subr's own call: panic, abort at the C boundary | same | same | base yes; GNU reads XWINDOW (Qnil); unreachable from native code |
| live leaf | buffer | frame | nil | yes, yes |
| vertical / horizontal internal | nil | frame | first child / nil | yes, yes |
| deleted window | nil | window-valid-p | window-valid-p | yes, yes |
| image's dead window | nil | window-valid-p | window-valid-p | yes, yes |
| non-window | windowp | window-valid-p | window-valid-p | yes, yes |
| leaf holding a killed buffer | the killed buffer | frame | nil | GNU yes; base nil (the decided fix) |

Release entries (objdump of h463g): window-buffer 25 for a leaf (GNU 23),
window-frame 16 (16), window-top-child 26 (25); for nil 23, 12, 25 against GNU 17, 7,
17.

Refused words: the entries jump to `window_buffer_wrong_type` /
`valid_window_wrong_type` (rt 3699, 3712), which call the same
`remember_active_helper_error` (rt 3115) the base's `invoke_direct_subr` called
with the body's error, built by the same constructors (`check_window_error` =
the base arm's `LispError::WrongTypeArgument("windowp", v)`,
`check_valid_window_error` = the base's `wrong_type_argument("window-valid-p", v)`).
No frame, no quit point on either side (the lifted bodies have none).  The guard's
debugger rows (g1, `debugger` lines: the condition and the frames
`zz-nn-... funcall condition-case let`) are identical on GNU, base and head.  nil
with no window goes through `invoke_unary_subr`, aborting where the base aborted;
no shared helper changed from unwinding to abort.

Exclusions: the log's runs show failures for WINDOW_VALID_P (exp-valid.txt,
fix/exp2-valid.txt), WINDOWP of the contents (exp2-windowp.txt) and `!horizontal`
(exp2-horizontal.txt).  window-buffer's BUFFERP test is not in the log's runs; it
sits in `leaf_buffer`, which arm and entry share, so the library agreement cannot
see its removal, but the cli guard does: GNU prints `(1 window-buffer 2 (nil nil nil
(nil nil) nil nil))` and `(4 window-buffer 2 ...)` for the split's parent, where a
removal would print `#<window 1 on *scratch*>` (by reading; not run).

## 5. replace-match: PASS

buffers.rs 376-401 at cd04ec69: `adjust_suspend_auto_hscroll` ->
`suspended_old_point` -> `suspended_old_point_in`: selected window (`?`),
`suspend_auto_hscroll()`, `contents_buffer_id() != Some(buffer_id)`, old point.
insdel.c 226-238: WINDOWP (selected_window), BUFFERP (w->contents) && XBUFFER ==
current_buffer, old_pointm in [from, to].  The identity is GNU's.  Against the base
(`live_buffer_id`): a window showing another buffer, None both; a window holding a
killed buffer while a live one changes, None both (ids never reused); no selected
window, None both; the two differ only if the current buffer is itself killed and
held by the selected window, where the head is GNU's.  Callers checked (buffers.rs
388/466/520/612, buffer_edit.rs 956, display.rs 663, files_process.rs 3119): all
current or freshly found live buffers.  No attribute is left; 508c6f1f's and
81ff1422's were removed.  Default inlining: one call site of
`adjust_suspend_auto_hscroll` in each binary (objdump), as at the base.  unit.py
here: base 30271.1, head 30270.3 (-0.8).

## 6. Behaviour: PASS

- 87fb80c1 (store): answers the same, except the squirrel above, visible only to
  Lisp run inside set-window-configuration's restore (GNU's behaviour).  No signal,
  frame, quit point or debugger change; the registry lookups go (no Lisp, no
  allocation); the collector now also reaches a shown buffer through the window, as
  GNU, and keeps a squirreled killed buffer alive while held (as GNU); no thread
  switch.
- 433ac7aa, 94f494b0 (entries): same answers and signals for every word (Q4), no
  backtrace frame at either side, no quit point at either side, the debugger entered
  in the same `signal_or_quit` with the same condition; the signal path allocates
  the same error list as the base's body; no thread switch.
- c45bdadb: window-buffer (interpreted, byte code, native) answers a killed buffer
  a window holds (restore interval, set-window-buffer after record-window-buffer
  killed it, vertical-motion's restore): GNU's answer; nothing else changes.
- cd04ec69: suspended-hscroll answer the same except in the unreachable dead-current
  case, where it is GNU's.
- bc36689a, e428d8ff, 08b459ea: probes and a test only.

## 7. The guards: PASS

The cli program extracted from the head's tests/cli_parity.rs and run here:
g1 (123 lines) and g2 (46): GNU = base = head byte for byte; g3: GNU = head, base
differs only at the restored line (the Test commit's intended failure).  The
expected outputs are GNU's by construction (assert_same runs the oracle; the only
other use of GNU at test time is the pre-existing `without_primitive_frames`
query); no Emaxx code path calls GNU.  Plausible regressions caught: the store
undone (g1 row 0, `#<buffer *scratch*>`), the liveness test back (g3, the library's
killed row), validity or WINDOWP dropped (deleted and non-window rows), BUFFERP
dropped (parent rows), the horizontal test dropped (library row), a wrong nil read
(`none`/nil rows).  Test names match what they check.  abi.rs's assertion is an
exact equality and still fails on any entry added or removed.

## 8. Cost claims: PASS

Measured here (keep.py, 100,000/300,000, one valgrind at a time; np/np.txt):

| probe | GNU | base | head | bound (GNU+9+0.5) |
|---|---|---|---|---|
| native-window | 144.0 | 243.2 | 148.2 | 153.5, within |
| native-window-nil | 121.0 | 218.1 | 141.1 | 130.5, 10.6 over |
| window-deleted (removed probe) | - | 2791.3 | 2733.2 | not dearer |
| window-wrong (removed probe) | - | 5155.4 | 5107.1 | not dearer |

Per function (callgrind_annotate on the kept files): head `<` 27, the three entries
25, 23, 12, the loop 54; GNU Flss 26, Fwindow_top_child 17, Fwindow_buffer 17,
Fwindow_frame 7, loop 54.  The objdump of both binaries confirms section 6 item 5
instruction by instruction: per nil call ACTIVE_CALL's `test; je` and two loads
against `endbr64` (the floor, 3), `selected_window`'s Option `test; jne/je` (2 each,
6), the tag test `mov; and; cmp; jne` against `lea; and; jne` (+1 in buffer and
top-child), JCC-erratum padding `nop` and `xchg %ax,%ax` in top-child (+2,
.cargo/config.toml's flags), the hoisted `movabs` netting to 0, `<` +1.  The Option
test is the one item a source change could touch: removing it needs either
`unwrap_unchecked` (UB in the state before make_initial_frame) or selected_window
held as a Lisp word read unchecked (GNU's form, the same UB in that state); it is the
same kind of null test 5.3 keeps for ACTIVE_CALL, so 5.7's rule applies: the landing
side records it by name.  The tag form and padding are code generation and layout.

probes.sh rows: callint-p is the one row dearer (+13.1 in the log); fn.py puts it all
in glibc's `__memcmp_avx2_movbe`.  Checked here: memcmp is called 16.0 times a unit
on both binaries (47,451/111,455 calls at 2000/6000 on base, 47,450/111,451 on
head; same callers), so the rise is the cost per call on differently placed data:
layout.  Startup: two runs each here, head 5,452 and 6,802 under the base; item 6's
rise (at h463f) is gone at the head, so its layout argument is moot.

## 9. Anything else: FAIL (minor, comment only)

**F1.**  make_leaf_window's doc comment (window.rs 1115-1117) says "Every caller
names a live buffer: the frame's current buffer or other_buffer_safely's,
get_minibuffer's, the split window's live one."  new_terminal_frame passes the id
of `nth_minibuffer (0)` when the list is non-empty (terminal.rs 1357-1361, 1371),
GNU's `Fcar (Vminibuffer_list)` (frame.c 1076-1080), which no liveness test guards:
*Minibuf-0* can be killed once the minibuffer window shows another buffer
(scratch/r463rev/mini.el prints `(kill t nil 0)` on GNU and the head).  The current
buffer can be a killed one too (kill_buffer_id's comment, runtime.rs 2614-2617).
For the killed minibuffer the new `map_or (Value::Nil, ..)` arm (window.rs 1143)
stores nil, where GNU's set_window_buffer stores the killed object; the
set_window_buffer that follows (terminal.rs 1432) stores nil at base and head alike,
so no answer moves (pty run: base and head both `(made (t nil nil nil nil))`).
Correction: reword the sentence, e.g. "make_initial_frame and split-window-internal
name a live buffer; make_terminal_frame names the current buffer, which Lisp run by
kill-buffer can leave killed, and Fcar (Vminibuffer_list), untested as in frame.c's
make_frame; an id no buffer is registered under leaves the contents nil."

Notes, no finding:
- 81ff1422's message says replace-match "costs the base's"; false at that commit
  (+26.6, fn.py +36.0 in adjust_suspend_auto_hscroll), as the log's section 6 dated
  note says; cd04ec69 supersedes it.  The handover should carry the correction, not
  the message.
- `live_buffer_id` keeps an unused `_interp` parameter (82 call sites); not a
  forbidden form, a later cleanup.
- ab6bae24 was committed with a clippy failure, fixed by 08b459ea.
- No unsafe contract unmet: `Value::from_word` of the caller's live word, `buffer_ref`
  after `header_is`, the cold functions' longjmp leaves no pending destructor (the
  base's path jumped from the same `remember_active_helper_error`).
  `native_selected_window`'s `&*interpreter.get()` has no SAFETY line, as its model
  `native_context_entry` (rt 3883).

## Outside the round

- GNU's make-terminal-frame signals "Selecting deleted buffer" after *Minibuf-0* is
  killed; Emaxx (base and head) makes the frame with a deleted minibuffer window
  (scratch/r463rev/tty/mini-tty2.el on a pty).
- set-window-configuration revives a split's second window before GNU does (trap3:
  GNU's reads `(nil nil nil wrong-type-argument ...)` where Emaxx's reads valid), at
  the base too.
- `direct_native_selected_window`'s comment (rt 3936-3937) speaks of a registry and a
  cache the code does not have; `window_buffer_id`'s (window.rs 1167-1168) says
  BUFFERP where it tests liveness too.  Both pre-existing.
- Emaxx's other_buffer_safely (runtime.rs 2575-2579) takes get-scratch-buffer-create's
  answer only when live, where buffer.c 1803-1810 takes any non-nil one (log 1c).

## Re-check of F1 (5a24240e): fixed

`git show 5a24240e`: one file (src/lisp/primitives/window.rs, 6+/3-), and every
changed line is a `///` doc line (a grep of the diff's added and removed lines
without `///` finds none); the message carries no attribution.  The new text
(window.rs 1115-1120) checked against the callers at 5a24240e:

- "make_initial_frame and split-window-internal name a live buffer": true.
  make_initial_frame (terminal.rs 1150-1250) passes the current buffer, or
  other_buffer_safely's when that one is hidden, at init after the load, and
  get_minibuffer (0)'s, which makes a live one (completion.rs 1923-1946);
  split-window-internal passes `reference.live_buffer_id` (display.rs 3560-3566).
- "make_terminal_frame names the current buffer, which Lisp run by kill-buffer can
  leave killed, and Fcar (Vminibuffer_list), untested as in frame.c's make_frame":
  true.  Emaxx's make_terminal_frame (frames.rs 1306, calling
  `new_terminal_frame` at 1349) passes `current_buffer_id` (terminal.rs 1336) and
  `nth_minibuffer (0)`'s id when the list is non-empty, with no liveness test
  (1359-1361), as frame.c make_frame 1076-1080; kill_buffer_id's comment
  (runtime.rs 2614-2617) is the killed-current case.  One omission, not an error:
  like make_frame (frame.c 1060-1064), terminal.rs 1337-1342 takes
  other_buffer_safely's live buffer when the current one is hidden.
- "An id no buffer is registered under leaves the contents nil": true
  (window.rs 1126, 1143: `buffer_object (id)` None, stored as nil); a killed
  *current* buffer is still registered (buffers.rs 649-651), so it is stored as its
  object, consistent with the sentence.

The test callers (primitives/tests.rs, alloc/vectors/tests.rs) are not named and
need not be.  F1 is fixed; Q9 now passes.
