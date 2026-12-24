# Round 463: the D4 plan's stage S13, the window accessors in window.c's form (M2, D4)

Worktree /home/user/emaxx-r463, branch wip/r463, from c289e046 (round
462's code, 37fa260e's build, and the landing side's notes since).
Plan: docs/plans/d4-native-subrs.md 5.2 (`native-window'), 5.3, S13
(5.4), 5.5 (A3.6) and 5.7.  GNU: /home/user/emacs (636f166c).  Base
release: bin/b463 (37fa260e's build); the head's release bin/h463 (a
directory name as long).  Scratch: scratch/r463/.  `rt' =
src/lisp/native_comp/runtime.rs.

GNU (window.c, frame.c, buffer.c):

- Fwindow_frame (339): `return decode_valid_window (window)->frame;'.
  decode_valid_window (259): nil is the selected window; else
  CHECK_VALID_WINDOW (WINDOW_VALID_P: a window whose contents are not
  nil), the window's struct.
- Fwindow_buffer (642): `struct window *w = decode_any_window (window);
  return WINDOW_LEAF_P (w) ? w->contents : Qnil;'.  decode_any_window
  (247): nil is the selected window; else CHECK_WINDOW.  WINDOW_LEAF_P
  is BUFFERP (w->contents): no liveness test.
- Fwindow_top_child (685): left alone (an entry already, 27 against
  25).
- make_window (4413-4455): allocate_window, every Lisp field nil, the
  frame selected_frame; no buffer stored (contents nil).
- set_window_buffer (4129-): wset_buffer (w, buffer).  wset_buffer
  (296-306): adjust_window_count (w, -1), `w->contents = val',
  adjust_window_count (w, 1); adjust_window_count (275-290) counts
  only where BUFFERP (w->contents): b->window_count (the base buffer's
  for an indirect one), and w->window_end_valid and base_line_pos
  reset.
- frame.c make_frame (1072): make_window for the root and the
  minibuffer window, then set_window_buffer of each (the current
  buffer, else other_buffer_safely's; get_minibuffer (0)'s).
- buffer.c Fkill_buffer (2064): replace_buffer_in_windows_safely
  (buffer) before the buffer dies, then `eassert (b->window_count ==
  0)': no window shows a killed buffer.
- window.c init_window_once_for_pdumper (8510): after a load,
  make_initial_frame makes the first frame and its windows, whose
  set_window_buffer stores the image's buffers.

## 1. The guard

What exists already (searched: cli_parity for `window-buffer',
`window-frame', `window-top-child'; rt's S0 harness):

- cli_parity rows of the interpreter alone (tests/cli_parity.rs 8042-8046,
  8104-8110, 8144-8147): the accessors on a split's windows, a deleted
  window, the minibuffer window, wrong types, and `window-buffer' after
  set-window-buffer and kill-buffer.  No native or byte-compiled caller.
- rt's `sample_objects': a live window (the selected one), a deleted
  window, a frame, a live and a killed buffer; no window entry is in the
  harness (both subrs are general entries, which it does not list).

Added (the guard commit, "Test: ..."):

- cli_parity
  `native_byte_compiled_and_interpreted_window_buffer_frame_and_top_child_answer_as_their_defuns',
  two programs.  The first: each of the three accessors with no
  argument and of nil, the first window of the batch session as it
  starts (no set-window-buffer yet: it holds its buffer's id), the
  minibuffer window and nine objects that are no window (a fixnum, a
  symbol, a string, a cons, a vector, a buffer, a frame, a marker, t);
  of a split's old and new leaves, their parent and a deleted window;
  after set-window-buffer of the first window, then of the new leaf,
  after kill-buffer of the buffer both show, and after the split is
  undone; from a native function with a handler of its own, one with
  none (caught outside), a native function with no argument, native
  `funcall' of a variable and native `mapcar', byte code and the
  interpreter; what every window of the frame and every window the
  program holds shows after each kill (each buffer shown live, the
  deleted windows nil); and the debugger at the signal of each subr's
  own path (5, and a deleted window), the frames outside it.  The
  second kills the buffer the first window shows before anything else
  showed a buffer in it, then splits and kills the buffer shown again.
  A frame prints its address, so frames are printed as their name,
  liveness and whether selected.  GNU and the base (bin/b463) print the
  same (scratch/r463/guard/g1.el, g2.el: 122 and 45 lines).
- rt `window_buffer_and_window_frame_entries_agree_over_the_windows':
  both entries against their primitives over `sample_objects' and the
  first window, the minibuffer window, a split's new leaf and parent, a
  window an image held (`install_dead_window': no contents, no frame),
  as made, after set-window-buffer of the first window and of the leaf,
  after kill-buffer of the buffer both show and after the leaf is
  deleted (each step by the C primitives, as `sample_objects' stages a
  split: no window.el in a bare editor); no answer of `window-buffer' a
  killed buffer; then the deleted leaf given the killed buffer, as
  set-window-configuration's restore gives one (below), of which
  `window-buffer' answers nil.  It passes on the base: both entries
  call the subr's body there.

A window whose frame field is not a frame: only an image's dead window
has one (pdumper.c's dump_nilled_pseudovec, Emaxx's
`install_dead_window': every Lisp field nil).  A program reaches one
only by loading an image that holds it; cli_parity's `-Q' image holds
none a program can name, so the case is the library test's row.  Its
contents are nil, so it is no valid window: `window-frame' signals
window-valid-p before reading the field and `window-buffer' answers
nil.  Every other window's frame field is a frame (searched: the
writers of the field are make_window's `selected_frame_value' (a frame
or a panic), split-window's and make_terminal_frame's `Value::Frame',
make_parent_window's copy of a window's fields, the image graph copy
(tests) and `substitute-object-in-subtree' over a window's fields,
which replaces only the placeholder the reader made).

### The killed-buffer trap: a window can hold a killed buffer

GNU's Fkill_buffer replaces the buffer in every window first and
asserts `b->window_count == 0' (buffer.c 2064-2122).  But
Fset_window_configuration (window.c 7308-7310) gives each window it
restores the buffer its combination limit kept, `if (BUFFERP
(w->combination_limit)) wset_buffer (w, w->combination_limit)', which
delete_all_child_windows put there when the window was deleted, and
that buffer can have been killed since (the window was on no frame);
the window holds the killed buffer until the saved buffer, or
other_buffer_safely's (7404-7411), replaces it, and other_buffer_safely
calls `get-scratch-buffer-create', Lisp, when no other buffer is a
candidate.  Shown (scratch/r463/trap.el): a split's leaf shows zz-x, a
configuration is saved, a one-window configuration restored (the leaf
deleted, zz-x squirreled), zz-x and every visible buffer but *scratch*
killed, `get-scratch-buffer-create' advised to read the leaf's buffer,
the saved configuration restored.  GNU: `((#<killed buffer> t))'; the
base: `((nil nil))'.  Emaxx's restore makes the same store (rt
runtime.rs 2193-2198), so the window holds the killed buffer there too,
and the base's liveness test answers nil.  Dropping the test would
change that answer, so it stays (the brief's alternative); the
divergence from GNU is reported, not this round's.

The guard is c342ffd7.

## 2. The store

### Before (c342ffd7)

`make_leaf_window' (window.rs 1074-1100) stored `Value::Integer
(buffer_id)' in the new window's contents, "until wset_buffer first
stores a buffer": the first frame's two windows (make_initial_frame),
a terminal frame's two (make_terminal_frame) and a split's new window
(split-window-internal) held a fixnum until set_window_buffer.  The
batch session's first window therefore held *scratch*'s id, and
`window-buffer' of it took `live_buffer_id''s fixnum arm
(`has_buffer_id', a search of the registry) and the arm's
`buffer_value', another, to answer the object.

### The search (every writer of a fixnum, every reader of an id)

Writers of the contents: `WindowRef::set_contents' (window.rs 440), whose
callers are make_leaf_window (the one fixnum), make_parent_window's copy
of a window's contents (display.rs 3210, then wset_buffer (p, Qnil) at
3228), `Interpreter::wset_buffer' (runtime.rs 977) and wset_combination
(997, a window or nil), unshow_window_tree's nil (2532); the copies of
every Lisp field (`set_lisp_values': make_parent_window's memcpy,
display.rs 3206; `substitute-object-in-subtree', completion.rs 598,
which replaces only the reader's placeholder; the test-only image graph
copy, eval.rs 5498, which copies a buffer to its own copy).
`wset_buffer''s callers store nil or a buffer object (runtime.rs 995,
1404, 2197, 2303, 2366, 2548; terminal.rs 1474; buffer_edit.rs 2958
and 2970, the latter restoring what the window held before the motion,
the window's own contents, a fixnum only where the window held one).
So make_leaf_window was the only writer of a fixnum, and after it none
is left.

Readers of the contents as an id: `live_buffer_id''s fixnum arm
(window.rs 970-973), `window_slot_buffer_id''s (1119; its callers
`contents_buffer_id' -- is_leaf, adjust_window_count, the recount,
unshow_window_tree, replace_buffer_in_windows_safely, the restore's
"keep the old buffer" arm -- and visual_vertical_motion_from's two,
buffer_edit.rs 2945 and 2972, of the window's contents),
current-window-configuration's p->buffer (runtime.rs 1871-1875: the
id resolved to the object) and unshow_window_tree's squirrel
(2536-2545: the id resolved to the object).  Each fixnum arm and
resolution goes; each reader takes the object, whose id is the one the
fixnum held (`buffer_object (id)' of a live id is the object
registered with it; a buffer is registered while it lives, under the
id it was made with).

Readers that take a buffer object only, and so answered differently
for a window holding a fixnum: delete_all_child_windows (display.rs
3431-3434) squirrels the contents only `if matches!(contents.kind(),
Kind::Buffer(_))' (GNU's `else if (BUFFERP (w->contents))', window.c
delete_all_child_windows); with the store it squirrels the first
windows' buffers too, as GNU does.  Whether that can change an answer
is shown by measurement against GNU and the base below
(scratch/r463/trap2.el, trap3.el: windows a split made, deleted by
delete-window of their parent and by delete-other-windows, their
buffer killed, a configuration holding them restored while
`get-scratch-buffer-create' runs Lisp and reads them).  The printer's
`#<window N on B>' reads `window_buffer_id' (live_buffer_id), the
object's id now.

The window counts (wset_buffer's adjust_window_count): make_leaf_window
stores with `set_contents', the store and no more, as before; its
callers keep the counts after it as before (make_initial_frame's
`recount_buffer_windows', make_terminal_frame's adjust_window_count of
both windows, split-window-internal's of the new one), each reading
the buffer through `contents_buffer_id', the same id from the object
as from the fixnum; the debug build's `check_window_counts_during_change'
compares them at each wset_buffer.  Nothing about the counts moves.

The dump.  A window in an image is nilled (pdumper/context.rs 1318,
`dump_nilled_pseudovec': no field written, none traced, as pdumper.c
dump_vectorlike's PVEC_WINDOW), and loading gives a deleted window of
its own (eval.rs `install_dead_window': contents nil, frame nil).  So
the dump never held a window's contents, fixnum or buffer, and a
buffer is not reached through a window by the dumper.  In a process
that loads an image the first frame and its windows are made after the
load (pdumper/mod.rs 495, `run_late_dump_hooks', window.c's
init_window_once_for_pdumper; `Interpreter::for_image' makes none
before), after install_buffer has put the image's buffers in the
places of the process's own: the windows store the image's *scratch*
and minibuffer objects, as GNU's make_initial_frame after its load
does.  Two comments said the first window held its buffer by id "from
before the load" (pdumper/tests.rs 3178, runtime.rs 2538); both were
stale, the first is corrected and the second goes with its code.

The collector.  The contents are a Lisp field mark_window marks
(windows.rs `lisp_cells' 804, `visit_lisp_values').  Today a fixnum
there marks nothing, and the buffer a first window shows is reached
from the editor's registry (the current buffer and `inactive_buffers',
roots).  After the store the window marks it too, as GNU's mark_window
marks w->contents; the registry still roots every live buffer, so no
object lives or dies differently, except that a killed buffer a window
holds (the restore's squirrel, above, already a buffer object at the
base) stays reachable while held, as in GNU.

`live_buffer_id' keeps its `interp' parameter, now unused (`_interp'):
its 82 callers are readers of the window, and taking the parameter
away is a mechanical change of all of them that the store does not
need.

### Checks of the store (87fb80c1)

The library's window tests (144) and pdumper tests (78, the image's
buffers in the loaded session's window among them), cli_parity's 24
tests named for windows (the guard among them) and 27 named for
buffers pass; the guard and the library test also under
EMAXX_GC_VERIFY=1.  trap.el, trap2.el and trap3.el (windows read while
set-window-configuration restores them, their buffers killed, with
`window-valid-p', `window-live-p', `window-buffer', `window-frame' and
`window-combination-limit') print the same on the store's gate build
as on the base, frames' addresses aside; where they differ from GNU
(the killed buffer read as nil; the order in which the restore revives
windows) they differ at the base too.

The store is 87fb80c1.

## 3. The entries

### The change

- tools/generate_native_subrs.rs: "window-buffer" and "window-frame" in
  `indexed_native_target', inside the scanned span.  Both tables
  regenerated (Linux by CI's recipe: rustc 1.100.0 --edition 2024 -O,
  the tool on ../emacs/src ../emacs/src/emacs under ulimit -v 3000000
  and timeout 60, rustfmt --edition 2024; Darwin by --reemit); the base
  generator first reproduced both committed tables byte for byte, and
  re-emitting either new table writes the same bytes.  Diff: two lines
  each (`call_fixed_subr (N, ENTRY_N, [arg_0])' to
  `direct_native_window_buffer (N, arg_0)' and `..._frame'; Linux 309
  and 317, Darwin 302 and 310); ENTRY_N stays for the static's element.
  `c"' lines changed: 0.
- rt `direct_native_window_buffer' and `direct_native_window_frame'
  (#[inline(always)], given their index as `direct_native_symbol_name'
  is): a word other than nil that WINDOWP admits (`WindowRef::from_value':
  the vectorlike tag, the header's PVEC_WINDOW) is the window;
  `window-frame' asks WINDOW_VALID_P of it (contents not nil); nil is the
  selected window (`native_selected_window', the active call's
  interpreter's `selected_window', as `current-buffer' reads its
  buffer: shape (b)).  `window-buffer' answers `WindowRef::live_buffer'
  (the contents where `Value::buffer_ref' finds a buffer, BUFFERP by the
  tag and the header, and the buffer is live; else nil),
  `window-frame' `WindowRef::frame_value' (w->frame as held).
- window.rs: `live_buffer', `frame_value', and CHECK_WINDOW's and
  CHECK_VALID_WINDOW's errors as functions (`check_window_error',
  `check_valid_window_error'), which the arms (the window-buffer arm,
  decode_valid_window) and the entries' cold parts share; types.rs
  `Value::buffer_ref' (BUFFERP, then XBUFFER, as `symbol_with_pos_ref'
  is made).
- display.rs: the window-buffer arm answers `live_buffer' (the id and
  `buffer_value''s second lookup gone; the answer the same object: a
  live buffer is the registered object of its id), the window-frame arm
  `frame_value' (the field as held: every valid window's is a frame,
  searched above, so `frame()''s nil arm answered nothing a valid window
  reaches).
- src/anti_cheat.rs: window.c:Fwindow_buffer and window.c:Fwindow_frame,
  their contract test the guard's library test; rt's READING_ENTRIES
  gain both names (the S0 harness compares them over every sample, both
  settings of symbols-with-pos-enabled); abi.rs's count of general
  fixed entries two fewer (1,287 on Linux, 1,277 on Darwin), the one
  assertion changed, as round 462 changed it.

No static, cache, table, dispatch or type was added.

### The slow paths (round 462's lesson): first form and final form

First form: every word the entries did not answer went to the subr's
own call, `invoke_unary_subr (word, index)' as round 462's entries do.
Measured (bin/h463 of that form, scratch/r463/np-h463w.txt; the base
np-b463w.txt): `native-window' 243.2 to 158.2, `native-window-nil'
218.2 to 143.2, but `native-window-deleted' 2,791.4 to 2,797.3 and
`native-window-wrong' 5,155.2 to 5,214.1 (two signals an iteration:
+29.5 a signal).  By function (fn.py, PAD min, fn-wrong-min.txt):
`invoke_other_subr' +26.0 a call, `invoke_unary_subr' +7.0,
`invoke_subr' +5.0, the entries 4.5 cheaper: the base's general entry
called the body's constant, inlined by LTO, where the subr's own call
goes through two more calls and `direct_admitting''s tests to an
indirect call of the body.  A path made dearer, so not kept.

Final form: the words the entries refuse are signalled as GNU's
compiler signals them, in the DEFUN's cold part: Fwindow_buffer.cold
and Fwindow_frame.cold are CHECK_WINDOW's and CHECK_VALID_WINDOW's
wrong_type_argument (objdump of the oracle: `jne 49f36
<Fwindow_buffer.cold>', `jne 49f88 <Fwindow_frame.cold>').  The
entries jump to `window_buffer_wrong_type' and
`window_frame_wrong_type', cold `extern "C"' functions (no unwinding,
so no frame in the entry), which remember the same error the arm makes
(`check_window_error', `check_valid_window_error', shared with the
arms) through `remember_active_helper_error', as `invoke_direct_subr'
remembers the body's: the same condition and data, no backtrace frame
(none at the base either: native code calls a subr with no frame), no
quit point on either path.  nil while no window is selected (only
inside make_initial_frame) stays the subr's own call, whose body
panics in `selected_window_ref' and aborts at the entry's C boundary,
as at the base.

The release entries (bin/h463, 433ac7aa's code): `window-frame' of a
window `test; je; mov; and; cmp; jne; movabs; lea; and; cmp; jne; lea;
cmpq $0,0x50; je; mov 0x8; ret' (16; GNU's Fwindow_frame 16, endbr64
included); `window-buffer' 26 (GNU's 23): the same window test, the
contents' tag and header (BUFFERP), the liveness test (`cmpb
$0,0x2ef; je': 2) and the window's header pointer computed once more
(`add'), against GNU's endbr64.  The cold functions return their
answer through `black_box': without it the compiler knew the answer to
be 0, returned 0 itself after a `call' and kept a frame (push, pop) on
every path (measured 160.2 for `native-window').  `#[inline]' on
`live_buffer' and `frame_value' moved the gate build's codegen units so
that abi.rs's `each_subr_carries_the_constant_entry_of_its_name' failed
for `zlib-available-p' (two byte-identical `Ok(t)' bodies merged, round
462's finding); without the hint it passes, and fat LTO inlines both
into the entries either way.

### The exclusions, each guarded (round 462's lesson; not committed)

With the entry's liveness test removed (scratch/r463/exp-live.txt) the
library test fails at the deleted window given a killed buffer: "its
entry answers Buffer(... id: 6 ...), the primitive Nil".  With
`window-frame''s validity test removed (exp-valid.txt) it fails at the
sample deleted window: "the primitive answers Err((wrong-type-argument
window-valid-p ...)), its entry Ok(Frame ...)".  The non-window words
are the samples of every other kind (the test's refusal is WINDOWP
itself; removing it reads another object as a window, which was not
run).  nil while no window is selected has no row: the selected window
is none only inside make_initial_frame, before native code can run.

## 4. Measurement

Callgrind, the minimal environment, 100,000 and 300,000 iterations, one
valgrind at a time, GNU under ulimit -v 3000000 and timeout 60
(scratch/r463/run.sh and keep.py, round 461's with the paths changed);
GNU, the base (bin/b463) and the head (bin/h463, a directory name as
long) in this session; np-gnu.txt, np-b463.txt, np-h463.txt, the table
scratch/r463/table-final.txt (bound = GNU + 3 a call + 0.5).  Every
other native probe is within 0.15 of the base.

| Probe | GNU | base | head | head - base | over 5.7's bound |
|---|---|---|---|---|---|
| `window` | 144.0 | 243.2 | 156.1 | -87.1 | +2.6 |
| `window-nil` | 121.0 | 218.2 | 142.1 | -76.1 | +11.6 |
| `window-deleted` | 1822.6 | 2791.2 | 2735.3 | -55.9 | (signal) |
| `window-wrong` | 3222.0 | 5155.2 | 5107.0 | -48.2 | (signal) |

`window' by function (cgi.py on the kept files): the loop 54.0 and
`<' 27.0 (81 against GNU's 80), `window-buffer' 26 (23),
`window-frame' 16 (16), `window-top-child' 33 (25).  The plan's
estimate was about 150.  Left over GNU's: `window-top-child''s general
entry, left alone as the brief says, rose from 27 to 33 with the store:
its WINDOWP test of the contents met a fixnum at the base (the tag
test fails at once) and now meets a buffer, whose header it tests as
GNU's Fwindow_top_child does; over GNU's 25 it keeps ACTIVE_CALL's
load, test and branch (3), a frame (push, pop) and a `jmp' and a `mov'
of the general entry; `window-buffer''s liveness test (2) and one
`add'.  An entry of its own for `window-top-child' would take out the
first 7 and bring the probe within the bound; that is not this round's
(the brief: leave it).  `window-nil' over GNU's: each nil call reads
ACTIVE_CALL (3, the floor), the interpreter through two loads, and
`selected_window''s Option (`test; je', a state no running editor
has), against GNU's load of selected_window, and `window-top-child''s
general entry as above.

probes.sh (labels b463p and h463p, one length; m2/probes/):
native-funcall, native-apply, native-mapcar, interp-ignore, dyn-rec,
apply-11, string-match, killall (+0.8), upcase-unibyte within 1;
mapcar-bc 6.1 cheaper, lex-rec 15.1 cheaper, callint 676.8 cheaper;
callint-p 20.0 dearer, replace-match 23.9 dearer, startup 9,447 more
(111,712,709 against 111,703,262; again 111,713,992 and 111,711,541
against 111,703,534 and 111,707,166).  By function (fn.py, PAD min and
1000, fn-*-{min,1000}.txt; st/ for startup):
- callint-p: +20.1 and +20.2 all in glibc's memcmp; no function of the
  binary rises (round 462's swing).
- replace-match: +27.0 in `suspended_old_point_in' (buffers.rs 394),
  which the base inlined into its callers and the head calls (its
  callers 3 cheaper), in both environments: its reader
  `live_buffer_id' lost the fixnum arm, so the optimizer inlined it and
  the grown function no longer into the editing functions.  Not
  layout: open (below).
- startup: `standard_hash_entry' +10,142 (792,698 to 802,840): the
  same code (0x285 bytes), the same 11,997 calls, longer bucket chains
  in the image's hash tables, whose eq hashes are the image's object
  addresses (each binary dumps its own image); the window functions
  2,000 fewer (`live_buffer_id' 3,750).  Data layout of the image, but
  startup is above the base: open (below).

## 5. Status at hand-back

Done, pushed: c342ffd7 (guard), 87fb80c1 (store), bc36689a (probes),
433ac7aa (entries).  Checks on 433ac7aa's code: rustfmt; clippy
--all-targets --all-features -D warnings clean; the library tests
named window, word_level_entries, context_entries, anti_cheat, abi,
pdumper and each_subr (272) pass; the guard's library test plain and
under EMAXX_GC_VERIFY=1; cli_parity's 24 tests named window, the guard
under EMAXX_GC_VERIFY=1 too.  The full gate was not run.

Left, in order:
1. replace-match 23.9 dearer: `suspended_old_point_in' no longer
   inlined into the editing functions (above); bring it back (e.g. its
   inlining restored) or show it otherwise, measured by fn.py in two
   environments.
2. startup 9,447 above the base, all in `standard_hash_entry''s chains
   (image data layout); the landing side decides whether that is
   accepted as layout or needs an image whose tables hash alike.
3. `native-window' 2.6 over 5.7's bound and `native-window-nil' 11.6:
   `window-top-child''s general entry (an entry of its own, a later
   stage) and the liveness test kept for the killed-buffer divergence.
4. The divergence itself (GNU answers a killed buffer during
   set-window-configuration's restore, Emaxx nil): a Test: commit and
   a fix are another round's.
5. The handover entry, the full gate and the review are the landing
   side's.
- round_audit.py --base c289e046: no hard finding; R8 the table test's count (1,289/1,279 to 1,287/1,277), R6 src/anti_cheat.rs; 552 changed lines, tests +2, assertions +6/-1.

## 6. The fix (24 December 2026)

Brief: briefs/r463-fix.txt.  The landing side's decisions, in its
order 1a, 2, 1b, 3, 4, then 5 and 6.  Scratch: scratch/r463/fix/.

Dated note on section 1 and 3 (24 December): section 1's "Dropping the
test would change that answer, so it stays" is wrong as a reason:
GNU's Fwindow_buffer (window.c 642-651) is `WINDOW_LEAF_P (w) ?
w->contents : Qnil', no liveness test, so during the restore GNU
answers the killed buffer, and dropping the test is GNU's answer, not
a change away from it.  Section 3's (and r463.txt's) "`window-top-child'
is already an entry of its own" is also wrong: it was a general entry
with its body inlined (27 against GNU's 25 at the base), 33 after the
store.

### 1a. The Test commit (237a0a51)

The guard (tests/cli_parity.rs, the window accessors' test) gains a
third program, native-window-accessors-restored.el, trap.el's case
with the guard's callers: a split's leaf shows zz-x, a configuration
is saved, a one-window configuration restored (the leaf deleted, zz-x
squirreled in its combination limit), zz-x and every buffer not hidden
but the current one killed, and `get-scratch-buffer-create' advised to
read the leaf while the saved configuration is restored: both of
trap.el's elements, `(window-buffer leaf)' and `(eq (window-buffer
leaf) x)', then the same `eq' through a native caller, and each
accessor from every caller (native with and without a handler, native
`funcall' and `mapcar', byte code, interpreted).  The buffers left are
printed by name (the hidden ones a native compilation makes may differ
between the editors).  The library test's row of a deleted window
given a killed buffer now expects that buffer (`answer.word() ==
buffer.word()'), GNU's answer, where it expected nil.

On 433ac7aa both fail.  cli_parity (fix/t1a-cli.log):

    emaxx: (restored ((nil nil nil ((nil nil nil (nil nil) nil nil) ((frame "F1" t t) ...) (nil nil nil (nil nil) nil nil)))) t #<buffer *scratch*>)
    gnu:   (restored ((#<killed buffer> t t ((#<killed buffer> #<killed buffer> #<killed buffer> (#<killed buffer> #<killed buffer>) #<killed buffer> #<killed buffer>) ((frame "F1" t t) ...) (nil nil nil (nil nil) nil nil)))) t #<buffer *scratch*>)

(the other lines, and the first two programs, the same).  The library
test (fix/t1a-lib.log): "window-buffer of a window holding a killed
buffer answers that buffer" panics at runtime.rs:9815.  The base
(bin/b463) prints what 433ac7aa prints (fix/b463-3.out).

### 1c. Can Emaxx's window hold a dead buffer GNU's would not? (searched before 1b)

Where a buffer object stops being live: `object.live.set(false)' in
kill_buffer_id (runtime.rs 2674), and in image loading only
(pdumper/load.rs 1034, a killed buffer the image holds; dump_roots.rs
827 and eval.rs 6355, the process's own buffers an image's replace),
which run before the first frame and its windows are made
(run_late_dump_hooks, section 2's dump paragraph; install_buffer is
compiled for tests alone).  Buffer ids only grow (next_buffer_id, and
reserve_buffer_id for an image's killed ones), so a killed buffer's id
never equals a live one's.  Writers of a window's contents (section 2's
list, at this head): set_contents (make_leaf_window, a live buffer
object; make_parent_window's copy, then nil; wset_combination;
unshow_window_tree's nil), wset_buffer's callers.  Each path the brief
names:

- kill-buffer (files_process.rs 3436-3531, kill_buffer_id): the
  minibuffer shown in minibuf_window is not killed (buffer.c's "Don't
  kill the minibuffer now current"), indirect buffers are killed first
  through kill-buffer, window.el's `replace-buffer-in-windows', then
  kill_buffer_id calls replace_buffer_in_windows_safely before the
  object's `live' goes false: each live frame of the list as it now is
  (FOR_EACH_FRAME), window_list_windows with MINIBUF t (every live leaf
  of the frame and its own minibuffer window, window_loop's
  window_list_1 (window, Qt, frame)), a window showing the buffer
  (`contents_buffer_id', BUFFERP's id) given other_buffer_safely's live
  buffer by set_window_buffer.  An error there returns before the
  buffer dies, as GNU's.  A window on no live frame: retire_frame
  (terminal.rs 1468) stores nil in every window of a deleted frame's
  tree and its minibuffer window (GNU's delete_frame's
  delete_all_child_windows, which also squirrels the buffer: Emaxx
  keeps less, not a dead buffer); a deleted window's contents are nil
  (delete-window-internal and delete-other-windows-internal:
  unshow_buffer, clear_deleted_window's wset_combination nil).  Same
  as GNU.
- buffer-swap-text (buffer_meta.rs 600-680): two live buffers' states
  swapped; no window's contents written (the windows showing either
  get their markers moved, as GNU's).  Same as GNU.
- The minibuffer: no minibuffer buffer is killed but through
  kill-buffer (completion.rs kills none); the window shown in
  minibuf_window is refused above; another frame's minibuffer window
  is in its frame's replacement walk.  Same as GNU.
- set-window-buffer of a killed buffer: refused before any store
  ("Attempt to display deleted buffer", display.rs 7700-7703, as
  Fset_window_buffer).  But `record-window-buffer' runs after that
  test, and if it kills the buffer, set_window_buffer_object stores the
  killed object (show_buffer_object_in_window's comment), as GNU's
  set_window_buffer does: both hold it.  Internal callers pass an id
  (`set_window_buffer', `show_buffer_in_window'), whose
  `buffer_value' of a dead id is nil: never a killed object.
- The image's windows: nilled in the image (dump_nilled_pseudovec),
  loaded as install_dead_window's (contents nil); the first frame is
  made after the load from the image's live buffers.
- Also: set-window-configuration's restore (the squirrel, runtime.rs
  2194-2197, GNU's 7308-7310; the saved buffer only when live; the
  window's own buffer kept only when live; else other_buffer_safely's,
  a live one; a window whose start marker is nil keeps what it holds,
  GNU's `else if (!NILP (w->start))'); vertical-motion
  (buffer_edit.rs 2958-2970: the current buffer shown for the motion,
  then the window's old contents stored back, which Lisp run by the
  motion may have killed, as restore_window_buffer stores them).  Same
  as GNU.  One difference the other way: GNU's other_buffer_safely
  returns whatever `get-scratch-buffer-create' returns, a killed buffer
  if Lisp killed it, where Emaxx's takes it only when live and else
  makes *scratch* itself: Emaxx holds a live buffer where GNU would
  hold a dead one.

No path holds a dead buffer that GNU's would not.  The windows that
hold one are GNU's too: the restore's interval (the trap), a
set-window-buffer whose `record-window-buffer' killed the buffer, and
vertical-motion's restore of a buffer killed during the motion.  The
guard's `zz-shown' rows (every window of the frame and every window
the program holds after each kill: none holds a killed buffer) and the
library test's assertion at each step (no `window-buffer' answer a
killed buffer) pass at the head and keep guarding it.

### 2. `window-top-child''s entry (ab6bae24 Test, 94f494b0)

GNU (objdump of the oracle): Fwindow_top_child is decode_valid_window
inlined (the window's tag and header, `mov 0x50; test; je' to
Fwindow_top_child.cold), then WINDOW_VERTICAL_COMBINATION_P (the
contents' tag and header, `testb $0x2,0x20c' w->horizontal, `cmovne');
25 instructions for a leaf, endbr64 included; nil loads
selected_window and joins at the contents.

The Test commit (ab6bae24): rt `window_top_child_entry_agrees_over_the_windows',
the entry against its primitive over `sample_objects' and the windows
of two splits staged as `split-window' stages split-window-internal,
one below the first window and one `right' of the new leaf: the
first window, the minibuffer window, both leaves (contents a buffer),
the vertical combination's parent (its first child, the first window,
is asserted), the horizontal combination's (nil asserted), the image's
dead window and the deleted sample window (both asserted to signal).
It passed on the general entry, plain and under EMAXX_GC_VERIFY=1.

The entry (94f494b0): rt `direct_native_window_top_child', in
`window-frame''s shape and sharing its decode_valid_window,
`native_valid_window' (a valid window word, nil's selected window, or
the entry's answer: CHECK_VALID_WINDOW's signal from the cold C
function, renamed `valid_window_wrong_type' for both, GNU's
Fwindow_frame.cold and Fwindow_top_child.cold; nil while no window is
selected is the subr's own call, `invoke_unary_subr', as in the other
two), then window.rs `WindowRef::top_child_value' (the contents where
WINDOWP and `!horizontal', else nil).  The brief says anything else
"goes to the subr's own call through a cold C function"; the words
refused go to a cold C function that makes the error the subr's own
call makes (`check_valid_window_error', which the arm's
decode_valid_window also uses), as `window-frame''s and
`window-buffer''s do: section 3 measured the subr's own call 29.5
dearer a signal than the base's general entry, and item 3 requires
the deleted-window and wrong-type probes to be no dearer than the
base.  The generator's `indexed_native_target' gains the name, inside
the scanned span; both tables regenerated (the tool built by `rustc
--edition 2024 -O' under 1.100.0, run on ../emacs/src
../emacs/src/emacs under ulimit -v 3000000 and timeout 60, rustfmt
--edition 2024; Darwin by --reemit; one line each, Linux 14924
`direct_native_window_top_child (306, arg_0)', Darwin 14753 (299);
re-emitting either new table writes the same bytes); anti_cheat.rs
window.c:Fwindow_top_child, contract test the library test above;
READING_ENTRIES gains `window-top-child'; abi.rs's count 1,286 and
1,276 (its comment, stale since 433ac7aa, corrected too).

`#[inline(always)]' on `native_valid_window' made abi.rs's
`each_subr_carries_the_constant_entry_of_its_name' fail for
`zlib-available-p' in the gate build (instrumented, not committed:
the constant's address is treesit's 8-byte `LIFTED_PRIMITIVES lifted'
symbol, the facts' color_lcms's: two byte-identical bodies merged
differently across the gate's 16 codegen units, round 462's finding).
Reported; without the attribute the test passes, and the release
build (fat LTO, one unit) inlines the helper into both entries
anyway (objdump of bin/x463b, a release of this code): the attribute
was not needed, so it is not there.

Release entries (bin/x463b): `window-top-child' for a leaf 26
(`movabs; test; je; mov; and; cmp; jne; lea; and; cmp; jne; lea; mov
0x50; test; je; mov; and; cmp; jne; lea; and; xchg (nop); cmp; jne;
xor; ret'), against 33 at 433ac7aa and GNU's 25: the two tag tests
`mov; and; cmp' against GNU's `lea; test' (+2), against GNU's endbr64
(-1); the two header tests and the contents' load cost alike (14
each: the header constant loaded once, against an alignment nop).
`window-frame' 16 as before (the same instructions; its valid path
now ends in its own `mov 0x8; ret').

The exclusions, each removed in turn from 94f494b0's code and the
library test run (fix/exp2-*.txt; not committed):

- WINDOW_VALID_P (`Some(w) if w.is_valid()' to `Some(w)' in
  `native_valid_window'): fails at the deleted sample window, "the
  primitive answers Err(...), its entry Ok(...)" (runtime.rs 8831).
- WINDOWP of the contents (`top_child_value' without it): fails at nil
  (the selected window, a leaf): "its entry answers Buffer(... id: 0
  ...), the primitive Nil".
- `!horizontal': fails at the horizontal combination's parent (window
  7): its entry answers the child, the primitive nil.
- WINDOWP of the argument: the samples of every other kind (removing
  it reads another object as a window; not run, as in section 3).
  nil while no window is selected: no row (only inside
  make_initial_frame, before native code runs).

### 1b. `window-buffer' answers the contents of a leaf, live or not

The change: window.rs `WindowRef::leaf_buffer' (renamed from
`live_buffer'), `WINDOW_LEAF_P (w) ? w->contents : Qnil': the
contents where `buffer_ref' finds a buffer (BUFFERP), with no liveness
test; the window-buffer arm (display.rs) and the entry
(`direct_native_window_buffer') both answer it.  Nothing else reads
`leaf_buffer'.

The trap's second element, `(eq (window-buffer zz-w2) x)', reads
`window-buffer' interpreted, the arm, whose same liveness test made it
nil: it is GNU's `t' now.  trap.el on the gate build of this code:
`(restored ((#<killed buffer> t)) #<buffer *scratch*> t)', GNU's line;
trap2.el prints GNU's lines (a frame's address aside); trap3.el's
first window now reads `#<killed buffer>' as GNU's does, and still
differs in `window-live-p' (below) and in the order the restore
revives the second window (at the base too, section 2).  The guard
(its third program among them) and the library test pass.

The other readers of the contents keep their behaviour; what each
answers of a window holding a killed buffer (found by renaming
`WindowRef::live_buffer_id' and `window_buffer_id' and reading the
55 compile errors at their call sites, fix/readers.txt; then
`contents_buffer_id''s and `window_slot_buffer_id''s callers):

- BUFFERP's id, as GNU's readers of w->contents: `contents_buffer_id'
  (is_leaf, WINDOW_LEAF_P; adjust_window_count, which finds no live
  buffer of the id to count where GNU adjusts the killed buffer's
  window_count, which nothing reads; replace_buffer_in_windows_safely's
  comparison and set_window_buffer's samebuf, against a live id, which
  a killed buffer's id never equals, as `EQ' of two buffers; the
  restore's squirrel; unshow_window_tree), `suspended_old_point_in'
  (compares with the live buffer being changed: never equal, as GNU's
  `XBUFFER (w->contents) == current_buffer'), kill-buffer's
  minibuf_window comparison (same), choose_minibuf_frame (a minibuffer
  window, which never holds a killed buffer: kill-buffer refuses
  minibuf_window's, and replaces the others').
- No buffer where GNU's code (WINDOW_LIVE_P, CHECK_LIVE_WINDOW,
  decode_live_window, all BUFFERP alone) reads a live window showing
  the killed buffer, and so answering differently from GNU while a
  window holds one: `window-live-p' (nil, GNU t: trap3.el);
  decode_live_window (display.rs 2848) and every subr through it or
  its likes (window-point, set-window-point, window-start and
  set-window-start's helpers in window.rs, window-hscroll's,
  set-window-buffer, select-window, other-window-for-scrolling,
  coordinates-in-window-p, window-text-pixel-size,
  buffer-text-pixel-size, bidi-find-overridden-directionality,
  force-window-update, run-window-scroll-functions, vertical-motion's
  live_motion_window and its restore's test, compute-motion), which
  signal `(wrong-type-argument window-live-p ...)' where GNU proceeds
  with XBUFFER of the killed buffer; the window lists
  (is_live_ordinary_window: window-list, next-window, walk-windows,
  get-buffer-window's buffer_window, buffer-swap-text's walk), which
  omit the window where GNU's window_list_1 includes it; the printer
  (`#<window N>', where GNU's print.c prints " on " and then
  print_string of the killed buffer's name, nil, not a string);
  set-window-configuration's final select (runtime.rs 2467, skips the
  record); get-char-property and get-pos-property of a window
  (textprop.rs), current_active_maps of a position's window, sit_for,
  the window change functions' records (display.rs 4199, 4233, 4314,
  3366), hscroll's stores (4592, 4717), split-window-internal's and
  delete-other-windows' reads (3495, 3555, 3949); and the display's
  readers, which a batch program does not reach (the mode line,
  tty/redisplay_flags.rs, window_render_layout, the menu bar,
  mark_window_display_inaccurate, window_body_pixel_size).

These are pre-existing differences, visible only while a window holds
a killed buffer (the restore's interval, a set-window-buffer whose
`record-window-buffer' killed the buffer, vertical-motion's restore of
a buffer killed during the motion); making them GNU's changes
`live_buffer_id''s 36 call sites and `window_buffer_id''s 19 (one an
import), beyond this item; recorded for the landing side, not
changed.

### 3. Two probes leave the committed set (e428d8ff)

native-window-deleted.el and native-window-wrong.el removed from
tools/perf/probes (nothing else names them); copies in
scratch/r463/fix/probes/, measured base against head at the end
(below).  native-window-nil.el stays.

### 4. replace-match: `suspended_old_point_in' in line again (508c6f1f)

`#[inline]' on `Interpreter::suspended_old_point_in' (buffers.rs 394).
No lint suppression, no static.  GNU's adjust_suspend_auto_hscroll is
called out of line (objdump: from adjust_markers_for_replace, _delete,
_insert and _bytepos), so this is the base's own inlining restored,
not GNU's shape; the alternative, the base's shape, needed
`live_buffer_id''s fixnum arm, gone with its writer.  abi.rs's tests
(22, `each_subr_carries_the_constant_entry_of_its_name' among them)
pass on the gate build with the attribute.

The first form, `#[inline]' on `suspended_old_point_in' (508c6f1f),
did not do it: fn.py on bin/x463c (508c6f1f's release) against the
base, replace-match (fix/fn-rm-{min,1000}.txt), +24.6 and +22.8, the
function still called (+27.0).  `#[inline(always)]' on it put it into
its private wrapper `suspended_old_point', which was then called
(bin/x463d, fix/fn-rm2-*.txt: +27.5 and +25.7, `suspended_old_point'
+33.0).  So both carry `#[inline(always)]' (the next commit); abi.rs's
tests pass on the gate build after each attribute.

### 5. `window-nil' accounted for

Measured on bin/x463c (the code of 1 and 2; 4 does not touch these
entries): `native-window-nil' 141.1 (GNU 121.0; bound 130.5), the
entries for nil `window-buffer' 23, `window-frame' 12,
`window-top-child' 25 against GNU's 17, 7 and 17 (objdump and cgi.py,
fix/cg/x463c/native-window-nil/), the loop and `<' 81 against 80.
`native-window' 148.2 (GNU 144.0; bound 153.5), within it.

GNU's nil read (each accessor): `mov selected_window(%rip)', `lea
-0x5' (XWINDOW), and in Fwindow_buffer and Fwindow_top_child a `jmp'
back into the window's path.  Emaxx's (each entry): ACTIVE_CALL's `mov
%fs:'; its `test; je' to the abort; the interpreter's two loads (`mov
(%rcx),%rcx' the record's interpreter pointer, `mov (%rcx),%rcx' the
interpreter's state behind it); `mov 0x10f0(%rcx)' selected_window;
its Option's `test; je/jne' (to the subr's own call); in
`window-top-child' `mov 0x50; jmp' as GNU's.  current-buffer's entry
(the model, +3 over Fcurrent_buffer): `mov %fs:; test; je; mov; mov;
mov 0xf60; or; ret' against `endbr64; mov current_thread; mov 0x90;
add; ret': ACTIVE_CALL's test and branch (2) and one more load (1),
GNU's endbr64 against the second (5.3's floor, 5.7's 3 a call).

Every instruction over GNU's 121.0 (20.1), by entry (both binaries'
instructions as executed):
- `window-frame' +5: ACTIVE_CALL's `test; je' (2), the two loads
  (2), the Option's `test; jne' (2), against GNU's endbr64 (-1).
- `window-buffer' +6: the same 6; the contents' tag test (+1); its
  Option `jne' is also its join, where GNU's nil path jumps back
  (-1); the header mask's `movabs', hoisted to the entry's first
  instruction (+1), against endbr64 (-1).
- `window-top-child' +8: the same 6; the contents' tag test (+1); a
  padding `nop' after the `%fs' load (+1); a padding `xchg %ax,%ax'
  in the header test (+1) against the header constant loaded once
  where GNU loads it twice (-1); the hoisted `movabs' against endbr64.
- the loop's `<' +1 (27 against Flss 26), in every probe.

Grouped: ACTIVE_CALL's tests 6, the interpreter's two loads 6, against
GNU's three endbr64 (-3), are the model's 3 a call, 9, within 5.7's
bound.  Over it:
- 6: selected_window's Option test.  GNU's selected_window is a Lisp
  word read with no test (XWINDOW of whatever it holds, Qnil before
  make_initial_frame).  Emaxx's Interpreter holds `Option<WindowRef>',
  None only inside init_window_once_for_pdumper between its reset and
  make_initial_frame (terminal.rs 1130-1139), before native code can
  run.  It stays for the reason 5.3 keeps ACTIVE_CALL's null test: it
  turns a call in a state no running editor has into the subr's own
  call, which aborts at the entry's C boundary as at the base, where
  reading without it (`unwrap_unchecked') would be undefined
  behaviour; taking it out GNU's way is the field held as a Lisp word
  and read unchecked, a change of its type across its users (8
  `selected_window()' and 69 `selected_window_ref()' call sites), not
  this round's.  Not taken out.
- 2: the contents' tag tests, `mov; and $7; cmp $5; jne' against
  GNU's `lea -5; and $7; jne': Emaxx's tag form (LLVM canonicalizes
  `(x - 5) & 7 == 0' to `x & 7 == 5', whose `and' needs the copy).
- 2: executed padding in `window-top-child' (`nop', `xchg'): the JCC
  erratum padding .cargo/config.toml asks of LLVM
  (-x86-branches-within-32B-boundaries, -x86-align-branch=...), a nop
  where prefixes (at most 5) do not reach.  Layout, not GNU's form.
- 2 - 2: the hoisted `movabs' in two entries, against `window-buffer''s
  join and `window-top-child''s single header constant.
- 1: the loop, less 5.7's 0.5 allowance.

So `window-nil' stays 10.6 over its bound: 6 of it the Option test,
named above and left, 4 Emaxx's tag form and the build's padding, 0.6
the loop.  Nothing GNU's form does not execute could be taken out
without either undefined behaviour or a change of the selected
window's field.

### 6. Startup

probes.sh (labels b463fp and h463fp, one length; the base release
copied to bin/b463f, a directory name as long as bin/h463f's):
startup 111,707,606 against 111,702,988, +4,618; paired again in
scratch/r463/fix/st/ (the same work directory for both): +6,557,
+1,403 and +6,443.  The base alone varies by about 3,000 from run to
run under callgrind (111,696,326 and 111,699,248 back to back:
hashbrown's RandomState seeds differ).  Still above the base.

By function (fix/st/fndiff.py on the paired runs; both pairs):
`standard_hash_entry' now 1,604 under the base (792,698 to 791,094):
the chains no longer grew.  The rise is `decide_file_coding' +9,660 in
every run: its byte-count loop (SSE, 8 bytes an iteration, 9,659
iterations at startup) is the same code in both binaries, 15
instructions an iteration at the base and 16 at the head, the 16th an
executed `nopl' before the loop's `cmp; jne' (the JCC erratum padding
.cargo/config.toml asks of LLVM, where the head's placement of the
loop would have the fused pair cross a 32-byte boundary;
fix/st/dfc-*.txt).  Layout of the code, deterministic, no function's
code rising.  Less: `live_buffer_id' -3,750 (the store), hashbrown's
insert -1,595 and -2,479 (seeds), `standard_hash_entry' -1,604.

The tables standard_hash_entry walks at startup (callgrind's callers:
`lisp_face_vector_on' 7,149 calls and `make_lisp_face_on' 4,847, and
json's make_hash_table once) are the frame's face table and
`face--new-frame-defaults', both eq tables of face symbols
(fix/st/ht.el).  Run under callgrind (the measurement's address
layout), each holds 133 entries with an index of 256 in both: the base
101 buckets of one entry and 16 of two, the head 105 and 14; the sum
of the keys' `sxhash-eq' (mod 1,000,003) 98,062,864 against 98,040,412:
the same keys at other addresses.  Outside valgrind the same binary
gives another histogram each run (h463f: 99/14/2, then 80/22/3; the
base 70/21/7): the chains follow the objects' addresses, which the
image's placement and the process's layout fix.  GNU's pdumper.c
(5870) thaws every dumped hash table at load and fns.c's
hash_table_thaw (5042) recomputes its index from the keys' hashes as
the load placed them, for the same reason: an eq hash is the object's
address.  So the startup difference at 433ac7aa (standard_hash_entry
+10,142) and at this head (+9,660 in a padded loop) are both layout,
for the landing side to decide.

### Final measurement (bin/h463f, 81ff1422's release; 08b459ea changes test code only)

Native probes (fix/run.sh, keep.py, 100,000 and 300,000, one valgrind at a
time; GNU under ulimit -v 3000000 and timeout 60; GNU, the base bin/b463f
and the head bin/h463f in this session; fix/np-{gnu,b463f,h463f}.txt;
bound = GNU + 3 a call + 0.5).  The two removed probes from
scratch/r463/fix/probes/.

| Probe | GNU | base | head | head - base | over 5.7 bound |
|---|---|---|---|---|---|
| `apply` | 545.0 | 588.2 | 588.1 | -0.1 | +39.6 |
| `assoc` | 167.0 | 193.2 | 193.1 | -0.1 | +22.6 |
| `bare-symbol` | 60.0 | 64.1 | 64.1 | +0.0 | +0.6 |
| `base` | 50.0 | 51.1 | 51.1 | +0.0 | - |
| `boundp` | 73.0 | 84.2 | 84.1 | -0.1 | +7.6 |
| `char-table-p` | 58.0 | 61.1 | 61.1 | +0.0 | - |
| `concat` | 1080.4 | 924.7 | 924.8 | +0.1 | - |
| `cons` | 401.2 | 88.0 | 88.0 | +0.0 | - |
| `current-buffer` | 56.0 | 60.1 | 60.1 | +0.0 | +0.6 |
| `default-boundp` | 77.0 | 84.1 | 84.1 | +0.0 | +3.6 |
| `default-value` | 76.0 | 85.2 | 85.1 | -0.1 | +5.6 |
| `delq` | 151.0 | 185.1 | 185.1 | +0.0 | +30.6 |
| `eqlsign` | 140.0 | 82.1 | 82.1 | +0.0 | - |
| `funcall` | 316.0 | 350.1 | 350.1 | +0.0 | +30.6 |
| `funcall-native` | 207.0 | 201.2 | 201.2 | +0.0 | - |
| `funcall-subr` | 209.0 | 216.1 | 216.2 | +0.1 | +3.7 |
| `geq` | 81.0 | 83.2 | 83.1 | -0.1 | - |
| `keywordp` | 64.0 | 67.1 | 67.2 | +0.1 | - |
| `local-variable-p` | 78.0 | 92.2 | 92.2 | +0.0 | +10.7 |
| `logand` | 147.0 | 150.1 | 150.1 | +0.0 | - |
| `mapcar` | 5777.7 | 4790.0 | 4789.6 | -0.4 | - |
| `maphash` | 3188.0 | 3172.2 | 3172.1 | -0.1 | - |
| `max` | 185.0 | 83.2 | 83.2 | +0.0 | - |
| `member` | 160.0 | 167.1 | 167.1 | +0.0 | +3.6 |
| `min` | 182.0 | 83.1 | 83.1 | +0.0 | - |
| `minus` | 152.0 | 86.2 | 86.2 | +0.0 | - |
| `nth` | 57.0 | 58.1 | 58.1 | +0.0 | - |
| `nth-var` | 101.0 | 82.2 | 82.1 | -0.1 | - |
| `plist` | 58.0 | 60.2 | 60.2 | +0.0 | - |
| `plist-pos` | 71.0 | 84.1 | 84.1 | +0.0 | +9.6 |
| `plus` | 151.0 | 86.2 | 86.1 | -0.1 | - |
| `point` | 57.0 | 70.2 | 70.2 | +0.0 | +9.7 |
| `purecopy` | 57.0 | 85.2 | 85.2 | +0.0 | +24.7 |
| `quo` | 158.0 | 232.2 | 232.2 | +0.0 | +70.7 |
| `recordp` | 58.0 | 59.1 | 59.1 | +0.0 | - |
| `set-default` | 150.0 | 84.2 | 84.1 | -0.1 | - |
| `subr` | 73.0 | 76.2 | 76.1 | -0.1 | - |
| `symbol-name` | 58.0 | 60.1 | 60.1 | +0.0 | - |
| `symbol-name-pos` | 71.0 | 84.2 | 84.1 | -0.1 | +9.6 |
| `symbol-with-pos-p` | 58.0 | 59.2 | 59.2 | +0.0 | - |
| `vectorp` | 58.0 | 71.1 | 71.1 | +0.0 | +9.6 |
| `window` | 144.0 | 243.1 | 148.1 | -95.0 | - |
| `window-deleted` | 1822.6 | 2791.3 | 2733.3 | -58.0 | +904.2 |
| `window-nil` | 121.0 | 218.2 | 141.2 | -77.0 | +10.7 |
| `window-wrong` | 3221.9 | 5155.3 | 5107.1 | -48.2 | +1878.7 |

No native probe is dearer than the base (the largest +0.1);
`window' 148.1 within its bound (153.5), `window-nil' 141.2, 10.7
over (130.5; item 5).  The removed probes (item 3), base against
head: `window-deleted' 2,791.3 to 2,733.3 and `window-wrong' 5,155.3
to 5,107.1, neither dearer.  The other rows over 5.7's bound are other
stages' (S14 to S18), as in round 462's table.

probes.sh (m2/probes/b463fp.txt, h463fp.txt): native-funcall -0.1,
native-apply 0.0, native-mapcar -0.2, mapcar-bc -0.3, interp-ignore
0.0, lex-rec -22.0, dyn-rec +0.8, apply-11 0.0, callint -787.2,
callint-p +19.3, string-match 0.0, killall +0.4, replace-match +26.6,
upcase-unibyte 0.0, startup +4,618 (item 6).  By function (fn.py,
PAD min and 1000):
- callint-p (fix/fn-cp-*.txt): +19.0 and +19.7, glibc's memcmp +20.1
  and +20.2; no function of the binary rises (round 462's swing).
- replace-match (fix/fn-rm3-*.txt): +27.9 and +27.0:
  `adjust_suspend_auto_hscroll' +36.0, called where the base had it in
  line (delete_region_current_buffer_1 -5, replace_range_current_buffer
  -4).  Item 4 is not done: see below.

### Item 4's outcome (24 December, dated note on 81ff1422's message)

81ff1422's message says replace-match "costs the base's"; that was
written before fn.py and is wrong.  With `suspended_old_point_in' and
`suspended_old_point' both `#[inline(always)]' (81ff1422, bin/h463f)
the call moved one level up: `adjust_suspend_auto_hscroll' is called
out of line (+36.0, fn-rm3-*.txt), replace-match +26.6 in probes.sh.
A third `#[inline(always)]', on `adjust_suspend_auto_hscroll'
(fix/exp4-third-inline.diff, not committed), brings replace-match
below the base in the release build (bin/x463g: -9.4 at PAD min,
-10.9 at 1000; replace_range_current_buffer -7, 
delete_region_current_buffer_1 -3, no function rising;
fix/fn-rm4-*.txt), but makes abi.rs's
`each_subr_carries_the_constant_entry_of_its_name' fail on the gate
build, for `internal-stack-stats' this time.  Reported, as the brief
says, not worked around; the head keeps 81ff1422's two attributes
(the test passes with them) and replace-match stays 26.6 dearer.  The
landing side decides between the third attribute with the test's
fragility (identical bodies merged differently across the gate's 16
codegen units, as item 2 found for `zlib-available-p') and another
shape.

## 7. Status at hand-back (24 December)

Commits of the fix, pushed to wip/r463: 237a0a51 (Test: the killed
buffer), ab6bae24 (Test: window-top-child), 94f494b0 (window-top-child's
entry), c45bdadb (window-buffer without the liveness test), e428d8ff
(Probes: two removed), 508c6f1f and 81ff1422 (suspended_old_point_in
in line), 08b459ea (Test: a clippy fix of ab6bae24's test).

Checks on 08b459ea: rustfmt clean; clippy --all-targets --all-features
-D warnings clean; the library tests named window (145),
word_level_entries (2), context_entries (1), anti_cheat (28), abi
(22), pdumper (78) and each_subr (4) pass, plain and under
EMAXX_GC_VERIFY=1; cli_parity's 24 window tests pass, the guard also
under EMAXX_GC_VERIFY=1; round_audit.py --base c289e046: no hard
finding (R8 abi.rs's count, R6 anti_cheat.rs; 739 changed lines, tests
+3, assertions +10/-1).  The full gate was not run.  Release bin/h463f
(81ff1422; 08b459ea changes test code only).

Left, in order:
1. replace-match 26.6 dearer (item 4 above): the third attribute and
   the abi test's fragility, the landing side's decision.
2. `window-nil' 10.7 over its bound (item 5): selected_window's Option
   test (6), the tag form (2), the padding (2), the loop.
3. Startup above the base by a padded loop in decide_file_coding
   (item 6), layout; the landing side decides.
4. The readers of a window's contents that treat a killed buffer as no
   buffer where GNU's BUFFERP-only macros do not (1b's list:
   `window-live-p', decode_live_window's subrs, the window lists, the
   printer): pre-existing, recorded.
5. The handover entry, the full gate and the review.

## 8. replace-match: GNU's comparison, no attribute (24 December)

Brief: briefs/r463-fix2.txt (item 4 of r463-fix.txt again).  Scratch:
scratch/r463/fix2/.  One commit, cd04ec69.

### What GNU does

insdel.c 222-238 (the oracle, 636f166c):

    /* If the selected window's old pointm is adjacent or covered by the
       region from FROM to TO, unsuspend auto hscroll in that window.  */

    static void
    adjust_suspend_auto_hscroll (ptrdiff_t from, ptrdiff_t to)
    {
      if (WINDOWP (selected_window))
        {
          struct window *w = XWINDOW (selected_window);

          if (BUFFERP (w->contents)
              && XBUFFER (w->contents) == current_buffer
              && XMARKER (w->old_pointm)->charpos >= from
              && XMARKER (w->old_pointm)->charpos <= to)
            w->suspend_auto_hscroll = 0;
        }
    }

called first thing by adjust_markers_for_delete (255),
adjust_markers_for_insert (295), adjust_markers_for_replace (351) and
adjust_markers_bytepos (412).  The window shows the buffer when its
contents are that buffer object: an identity, no BUFFER_LIVE_P.

### The change (cd04ec69)

`suspended_old_point_in' (buffers.rs 396) asked
`window.live_buffer_id(self) != Some(buffer_id)', which adds
BUFFER_LIVE_P (the object's `live' cell) to GNU's test; it now asks
`window.contents_buffer_id() != Some(buffer_id)' (window.rs 979, the
contents' id where they are a buffer, BUFFERP's, live or not).  The
`#[inline(always)]' of 508c6f1f (on `suspended_old_point_in') and of
81ff1422 (on `suspended_old_point') are removed, and their doc
comments' "in line" with them.  The order of the tests (the window's
suspend_auto_hscroll first, as before) is untouched.  No attribute,
static or test change.

Whether the answer can change (section 6, 1c: buffer ids only grow,
so a killed buffer's id never equals a live one's): the two forms
differ only when BUFFER_ID is itself a killed buffer and the selected
window holds that same object.  The callers:
- buffers.rs 388, `suspended_old_point', the current buffer's id; it
  serves adjust_suspend_auto_hscroll (376, from case.rs 780,
  completion.rs 1757, search_coding.rs 1111 and buffers.rs 466, 520,
  612), insert_current_buffer_with (440) and
  delete_chars_each_current_buffer (564).
- buffer_edit.rs 956 (set-buffer-multibyte) and files_process.rs 3119
  (zlib-decompress-region): `interp.current_buffer_id()'.
- display.rs 663 (message_dolog): the log buffer found by name in the
  buffer list (`find_buffer_named', `find_buffer_id', which hold live
  buffers only) or just made; and should Lisp kill it before the call,
  `get_buffer_by_id_mut' finds no buffer and the old point is not read.
So every caller asks of the current buffer or of a live one.  The
current buffer is a killed one only when Lisp run by kill-buffer made
it current again after Fkill_buffer's switch (kill_buffer_id's
comment); GNU compares that same current_buffer by identity, so there
the new form is GNU's answer.  For it to differ from the old form the
selected window must also hold that killed buffer with its old point
somewhere, and an edit be made in the killed buffer: a window takes a
killed buffer only through the three paths 1c lists (the restore's
interval, set-window-buffer after `record-window-buffer' killed it,
vertical-motion's restore), each of which leaves w->old_pointm pointing
nowhere (set to the killed buffer, or detached when it was killed)
unless redisplay moved it during vertical-motion's Lisp, which batch
does not run; and GNU's own edit of a killed buffer writes into freed
text (free_buffer_text sets BUF_BEG_ADDR to NULL).  No state a test
could compare with GNU's binary changes, so no Test commit.

### Each candidate's figures

fn.py, replace-match.el 2000 and 6000, against bin/b463f (the base
release in a directory as long as the head's), PAD min and 1000; abi
is `cargo test --profile gate --lib abi' (22 tests).

| Candidate | binary | fn.py min | fn.py 1000 | abi (gate) |
|---|---|---|---|---|
| live_buffer_id, `inline(always)' on the two (81ff1422) | h463f | +27.9 | +27.0 | 22 pass |
| the same and a third on adjust_suspend_auto_hscroll | x463g | -9.4 | -10.9 | fails (`internal-stack-stats') |
| GNU's identity, no attribute (cd04ec69) | x463h = h463g | -0.1 | +1.0 | 22 pass |

(The first two rows are section 6's, fix/fn-rm3-*.txt and
fix/fn-rm4-*.txt.)  The third: fix2/fn-rm-x463h-{min,1000}.txt, total
30,270.8 to 30,270.7 and 30,274.0 to 30,275.0; the rows over 0.25 are
hashbrown's String-keyed insert +0.9 and +0.4 (RandomState's seeds,
section 6), `mem_find' -0.4 and BigInt's `rem' +0.3 at PAD 1000, no
editing function and no hscroll function among them.  The abi run
(fix2/abi-x463h.log): 22 passed, `each_subr_carries_the_constant_entry_
of_its_name' among them.  h463g is cd04ec69's release; x463h was the
same code before its doc comment was shortened, and the two binaries
are byte-identical (cmp).

The default inlining does it: in h463g, as in b463f, the one call of
`adjust_suspend_auto_hscroll' is read_minibuf's (objdump, every `call'
and `jmp' to it), and neither `suspended_old_point' nor
`suspended_old_point_in' is a symbol of the binary.  In h463f it was
called from delete_region_current_buffer_1,
replace_range_current_buffer, casify_buffer_region, search_coding's
lifted primitives, decide_file_coding and read_minibuf.  No other
candidate was needed.

### Measurement (bin/h463g, cd04ec69's release)

probes.sh, labels b463gp (the base, bin/b463f) and h463gp (bin/h463g),
one length, both run in this session (m2/probes/b463gp.txt,
h463gp.txt; section 6's b463fp.txt and h463fp.txt kept):

| Probe | base | head | head - base |
|---|---|---|---|
| native-funcall | 388.1 | 388.1 | 0.0 |
| native-apply | 388.1 | 388.1 | 0.0 |
| native-mapcar | 3017.8 | 3017.6 | -0.2 |
| mapcar-bc | 33595.5 | 33594.6 | -0.9 |
| interp-ignore | 2957.1 | 2957.0 | -0.1 |
| lex-rec | 44563.3 | 44543.6 | -19.7 |
| dyn-rec | 29583.0 | 29583.0 | 0.0 |
| apply-11 | 1254.5 | 1254.6 | +0.1 |
| callint | 1163329.5 | 1162448.6 | -880.9 |
| callint-p | 16101.9 | 16115.0 | +13.1 |
| string-match | 2561.6 | 2561.7 | +0.1 |
| killall | 33836.3 | 33836.3 | 0.0 |
| replace-match | 30269.8 | 30270.2 | +0.4 |
| upcase-unibyte | 6815.1 | 6815.0 | -0.1 |
| startup | 111,701,642 | 111,697,181 | -4,461 |

replace-match +0.4 (was +26.6 at h463f); startup now under the base
(it was +4,618 at h463f, where decide_file_coding was among the
callers of the out-of-line function; not analysed further, being
under).  One row dearer than the base by more than 2, callint-p
+13.1; by function (fix2/fn-cp-h463g-{min,1000}.txt): +13.2 and
+13.4, glibc's `__memcmp_avx2_movbe' +14.1 and +14.2,
`live_small_vector_holding' -1.0 and -1.5, at PAD 1000 also
pdumper_load +0.4 (a once-only function, -0.4 to -0.0 a unit: run
noise) and hashbrown's insert +0.3 (seeds).  No function of the
binary rises: section 6's swing in memcmp (+20.1 and +20.2 at h463f),
round 462's.  The native probes were not run: the change reaches the
editing functions only, which no native probe's loop calls, and
probes.sh's three native rows are within 0.2.

### Checks on cd04ec69

- rustfmt clean; clippy --all-targets --all-features -D warnings:
  clean (fix2/clippy.log).
- Library tests, gate profile, plain and under EMAXX_GC_VERIFY=1:
  abi 22, window 145, buffer_edit 2 (string_and_buffer_edits_keep_
  intervals_as_gnu, tty_minibuffer_edits_complete_and_recall_history),
  all pass both ways (fix2/t-*.log).  The library tests that name
  suspend_auto_hscroll or set-window-hscroll
  (window_redisplay_bits_and_counters_are_the_windows_own,
  native_headless_window_geometry_and_hscroll_match_gnu_c_contracts,
  window_configuration_equality_ignores_view_position_but_compares_layout,
  window_object_has_the_pvec_window_header_and_its_slots_inline) are
  all in `window'.
- cli_parity, every test that reads hscroll (16, fix2/cli.log):
  numeric_edge_arguments_answer_as_gnu_does,
  window_configurations_save_and_restore_gnu_s_fields,
  a_deleted_selected_window_decodes_as_window_c_does,
  frame_and_window_list_primitives_decode_windows_as_gnu_does,
  kill_buffer_and_the_selected_windows_buffer_as_gnu_answers,
  the_review_of_round_332_is_answered_as_gnu_answers,
  windows_display_from_a_start_inside_a_line_as_start_display_does,
  positions_in_a_window_measure_its_display_as_the_iterator_does,
  redisplay_scroll_margins_window_end_and_iterator_stops_as_xdisp_does,
  text_changes_at_the_old_point_resume_auto_hscroll_as_insdel_c_does,
  long_lines_turn_on_the_long_line_optimizations_as_xdisp_c_does,
  the_review_of_round_357_is_answered_as_gnu_answers,
  the_second_review_of_round_357_is_answered_as_gnu_answers,
  truncated_lines_whose_strings_hold_newlines_answer_as_gnu_does,
  the_review_of_round_359_is_answered_as_gnu_answers,
  wide_characters_at_a_truncated_rows_edges_answer_as_gnu_does: 16
  pass; text_changes_at_the_old_point_resume_auto_hscroll_as_insdel_c_
  does (the insdel.c guard) also under EMAXX_GC_VERIFY=1, pass
  (fix2/cli-gcv.log).
- Release bin/h463g (cd04ec69).  The full gate and round_audit.py were
  not run.

### Status at hand-back

Item 4 is done: replace-match +0.4 in probes.sh, -0.1 and +1.0 by
fn.py, no attribute, abi.rs's 22 tests pass on the gate profile.
Section 7's "Left" items 2 to 5 stand as written; item 1 is this
section.

## 9. Landing

- Gate (non-root, cd04ec69): 3,916 passed, 0 failed, 2 ignored;
  cli 30, cli_parity 305, ert_runner 3, native_comp_identity 1,
  native_thread_continuations 18, package_lifecycle 5,
  runtime_ownership 7, runtime_forgotten_handle 1; doctests 9 + 18
  compile-fail; harness 59.
- Audit at 5a24240e: HARD 0, 740 changed lines, tests +3, assertions
  +10/-1 (abi.rs's count, three fewer general entries).
- c4721154 the handover entry; 198f4121 the CI of round 462.
- runtime-performance at 198f4121; CI runs 51573897136 and
  51573908653 (rust and frozen, to be confirmed from the logs).
