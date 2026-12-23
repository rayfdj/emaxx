# Round 460: D4 after its plan, the per-call excesses left (M2, D4): measure, attribute, plan

Worktree /home/user/emaxx-r460, branch wip/r460, from 137f2402 (round
459's code 1049dc3b, its handover and the CI note of round 458).  Plan:
docs/plans/d4-native-subrs.md.  GNU: /home/user/emacs (636f166c), its
binary /home/user/emacs/src/emacs.  Base release: bin/b460, the same
bytes as bin/r459 (cmp: binary and image identical; build.log names
1049dc3b).  Scratch: scratch/r460/.  This round writes no runtime code,
tests or generated tables; docs/milestones.md is not touched.

## Method

- scratch/r460/keep.py: unit.py's measurement (env -i HOME=/root
  PATH=/usr/bin:/bin LANG=C.UTF-8, callgrind's total at N2 less at N1
  over N2-N1) with each valgrind run under `timeout 60' and
  `--dump-instr=yes', the callgrind files kept for attribution.
- scratch/r460/run.sh BIN LABEL PROBES: keep.py at 100000/300000 for
  each probe, one valgrind at a time; GNU's binary under
  `ulimit -v 3000000'.  Callgrind files under scratch/r460/cg/LABEL/.
- Probes: the 39 tools/perf/probes/native-*.el and round 457's
  native-char-table-p (scratch/r457/probes, never committed; used by
  rounds 457 and 459).  Labels `gnu' and `b460'.

## 1. Measurement (scratch/r460/np-gnu.txt, np-b460.txt)

GNU's 40 counts are round 457's to the unit (the oracle binary is the
same); the base's are round 459's head to 0.1.  Each run 8 to 15 s.
Excess a call = (base - 51.1) - (GNU - 50.0), the loops being
native-base's (Emaxx: the `<' driver 27.0 and the loop 24.0; GNU:
Flss 26.0 and the loop 24.0).

| probe | base | GNU | excess |
|---|---|---|---|
| native-maphash (10 entries) | 3494.2 | 3188.0 | +305.1 |
| native-window (3 accessors) | 243.2 | 144.0 | +98.1 |
| native-apply | 628.2 | 545.0 | +82.1 |
| native-quo | 232.1 | 158.0 | +73.0 |
| native-funcall | 384.1 | 316.0 | +67.0 |
| native-funcall-subr | 250.1 | 209.0 | +40.0 |
| native-delq | 185.2 | 151.0 | +33.1 |
| native-keywordp | 93.1 | 64.0 | +28.0 |
| native-symbol-name | 86.2 | 58.0 | +27.1 |
| native-purecopy | 85.1 | 57.0 | +27.0 |
| native-assoc | 193.1 | 167.0 | +25.0 |
| native-plist | 84.1 | 58.0 | +25.0 |
| native-local-variable-p | 92.2 | 78.0 | +13.1 |
| native-point | 70.1 | 57.0 | +12.0 |
| native-vectorp | 71.1 | 58.0 | +12.0 |
| native-boundp | 84.1 | 73.0 | +10.0 |
| native-default-value | 85.2 | 76.0 | +8.1 |
| native-member | 167.1 | 160.0 | +6.0 |
| native-default-boundp | 84.1 | 77.0 | +6.0 |
| native-current-buffer | 60.2 | 56.0 | +3.1 |
| native-bare-symbol | 64.1 | 60.0 | +3.0 |
| native-char-table-p | 61.2 | 58.0 | +2.1 |
| native-logand | 150.1 | 147.0 | +2.0 |
| native-subr | 76.1 | 73.0 | +2.0 |
| native-geq | 83.2 | 81.0 | +1.1 |
| native-base | 51.1 | 50.0 | +0.0 |
| native-nth | 58.1 | 57.0 | +0.0 |
| native-recordp | 59.1 | 58.0 | +0.0 |
| native-symbol-with-pos-p | 59.1 | 58.0 | +0.0 |
| native-funcall-native | 205.2 | 207.0 | -2.9 |
| native-nth-var | 82.1 | 101.0 | -20.0 |
| native-eqlsign | 82.1 | 140.0 | -59.0 |
| native-plus | 86.2 | 151.0 | -65.9 |
| native-minus | 86.1 | 152.0 | -67.0 |
| native-set-default | 84.1 | 150.0 | -67.0 |
| native-min | 83.2 | 182.0 | -99.9 |
| native-max | 83.2 | 185.0 | -102.9 |
| native-concat | 924.6 | 1080.3 | -156.8 |
| native-cons | 88.0 | 401.1 | -314.2 |
| native-mapcar (8 elements) | 5100.4 | 5777.7 | -678.4 |

## 2. Attribution (scratch/r460/fn/*.txt by function; cgi.py by
## instruction, r458's script with .eln names folded; lines.py maps
## GNU's instructions to file:line by addr2line)

The collector: collect_active 0.06 a unit in every Emaxx probe, nothing
in any per-call excess.  GNU's PIE needs no offset under valgrind here.

### The general entry (14 + N fixed, 22 MANY)

native_subr_0309 (window-buffer), 14: push; the argument stored (the
slice); `mov %fs:ACTIVE_CALL'; test; je abort; the interpreter
pointer; slice pointer and length; call; `test $1,%al' (Result); jne;
the value moved; pop; ret.  delq 15, assoc 16 (one word more each),
`/' (MANY) 22: count >= minimum and non-null vector 7, the rest as the
fixed one.  GNU: 0, native code calls the C function through freloc.
When the body inlines (window-top-child 27 against Fwindow_top_child
25, char-table-p) the slice and the Result fold and the residue is the
ACTIVE_CALL load and its null test, +2 to +3.

### Ffuncall's path

GNU (lines.py): Ffuncall 61 (eval.c 3073 prologue 8, 3076 maybe_quit
5, 3078 depth 7, 3086 record_in_backtrace 21, 3088 maybe_gc 2, 3090
debug_on_next_call 2, 3093-3098 exit 10, 3100 epilogue 6),
funcall_general 47 (3032 prologue 11, the symbol's function 3035-3036
13, SUBRP 3039 9, CLOSUREP 3041 3, epilogue 7), funcall_lambda 40
(3233 prologue 9, args template and count 3236-3252 ~22, 3356 7),
exec_byte_code 112 (one argument) / 139 (three) / 130 (two).

Emaxx, native-funcall: direct_native_funcall 70 + invoke_plain_
bytecode_funcall 150 + run_verified 107 = 327; GNU 61 + 47 + 40 +
112 = 260.  The byte-code arm (150 + 107 = 257) costs GNU's whole
Ffuncall -> exec_byte_code (260); inside it are pieces GNU has not:
the per-thread verified-program lookup (verify.rs
cached_entry_program: hash of the closure, CODE_CHANGES and
VECTOR_SWEEPS compares, 16) and the check that the activation left
the backtrace as found (7), paid for by run_verified's cheaper loop.
The excess is the layer in front: direct_native_funcall's 70 = frame
16, count/null test 7, ACTIVE_CALL 3, the function word's symbol test
and cell 8, native_function_ref's and builtin_ref's header tests 15
(the native and subr arms tried before the byte-code one), the call's
arguments 5, the Option<Result> handed back and tested 7, the rest
moves.  invoke_plain_bytecode_funcall then reads the cell and tests
the header again (24).  GNU has no such layer: native code calls
Ffuncall, which records the frame once and dispatches once
(funcall_general).

native-funcall-subr: direct_native_funcall 151 (the subr arm inlined:
its tests, frame and exit) + call_word_target 11 = 162 against
Ffuncall + funcall_general + funcall_subr 147: +15; then symbol-plist
by its function word, the general entry 14 + checked_symbol_identity
17 against Fsymbol_plist 6: +25 (as native-plist).
native-funcall-native: 135 + 11 + callee 2 against 61 + 49 + 39 + 2:
-5 (under GNU).

native-maphash, an entry: native_subr_1226 81.0 (Fmaphash with
native_funcall_in_subr inlined) against Fmaphash 35.5 (fns.c 5979
DOHASH_SAFE 24.6, 5980 call2 8.1, 5982 1, the rest): +45.5; the slot
walk about 22 against 24.6; the call: the 3-word array, the cell, the
native and builtin tests, the call, the Option<Result> about 37
against call2's 8; native_call_has_pending_error after each call 6
(GNU's longjmp leaves from inside call2; Emaxx's error is a value
until the entry).  The byte-code arm 150 + 113 against 61 + 47 + 40 +
130: -15.  Net +30.5 an entry.

native-apply: native_subr_0908 217 + native_proper_list_length 77 +
memcpy 11 = 305 against Fapply 121 + list_length 59 + memcpy 18 + 2 =
200: +105 (the entry +96: Ffuncall's dispatch layer inline about 35,
NativeWords::take/release about 20 (eight words zeroed, the buffer
pushed as an ephemeral root range and popped: GNU's SAFE_ALLOCA_LISP
is alloca, found by the conservative scan), the count arithmetic and
apply_padded_count about 40 against eval.c 2713-2737 about 30, frame
16; list length +18 (the overflow test and quit_check_clear a step);
memcpy -9).  The byte-code arm 264 against 287: -23.  Net +82.

### The window accessors (window.c 236-265, 339-345, 642-650, 685-694)

- window-top-child: native_subr_0306 27 (body inlined) against 25: +2.
- window-frame: entry 14 + lifted 43 = 57 against Fwindow_frame 16:
  +41.  The slice and the optional argument (need_arg_range,
  `unwrap_or(&Nil)') 5; decode_valid_window's tests as GNU's; then
  `window.frame()' decodes w->frame's kind to a FrameRef (tag set,
  header, PVEC_FRAME) and `Value::Frame' encodes it again, about 17,
  where GNU returns the field.
- window-buffer: entry 14 + lifted 49 + live_buffer_id 15 = 78 against
  Fwindow_buffer 23: +55.  The selected window of batch Emacs holds its
  buffer's id, a fixnum (window.rs make_leaf_window: "holds its
  buffer's id until wset_buffer first stores a buffer"), so
  live_buffer_id takes the Integer arm (has_buffer_id), and the arm
  then maps the id back to the object (buffer_value: the current
  buffer's fast path); even for a buffer object it tests liveness and
  goes through the id.  GNU: `WINDOW_LEAF_P (w) ? w->contents : Qnil',
  WINDOW_LEAF_P being BUFFERP of the field.

### The bodies

- quo: entry 22; the `/' arm 30 against Fquo 26 (+4); arith_driver 68
  against 55 (+13); check_number_coerce_marker 36 against 22, two
  calls (+14); normalize_integer_value 20 against 0 (GNU's make_int is
  inline in arith_driver; Emaxx's is out of line with four registers
  saved) (+20).
- delq: entry 15; delq 116 against Fdelq 98 (+18; round 458: a cell 16
  against 12, lisp_eq's two vectorlike tests where EQ reads
  symbols_with_pos_enabled, the quit check 6 against 5).
- assoc: entry 16; Fassoc 36 against 29 (+7), Fassq 86 against 84.
- member: entry 14 against Fmember 22 (-8); native_memq 99 against
  Fmemq 85 (+14).
- keywordp: direct_native_keywordp 24 + is_keyword 16 = 40 against 12:
  the tag set test and the nil/t/unbound arms of `kind' 11, is_keyword
  out of line 4, the name's kind by a jump table 4, the string's size
  tests 7; GNU: SYMBOLP, the name, SREF (name, 0) == ':'.
- symbol-name: entry 14 + direct_symbol_name 19 against 6: frame 4,
  slice 2, nil/t/unbound arms 6 (all three are lispsym cells with a
  name), Result 1.  symbol-plist: entry 14 + checked_symbol_identity
  17 against 6: a 0x48 frame for the cold path 6, nil/t/unbound 4.
- purecopy: 32 against 5.  ACTIVE_CALL and the interpreter 4 (used
  only on the redirected path), ACTIVE_KEYS (the key slot of
  `purify-flag': its symbol is no static, LISPSYM has 3 cells) 5, the
  cell's plain test and the Option 10, frame and moves 13; GNU:
  `NILP (Vpurify_flag)', one compare of a global.
- point: 18 against 6: ACTIVE_CALL load and null test 3 and one more
  indirection against current_thread's load, the RefCell borrow test of
  the buffer's state 3 (A3.6, the buffers plan's fields), the fixnum
  range test 4 (GNU's XSETFASTINT: PT is a fixnum by construction),
  frame 2.  current-buffer: 8 against 5: the null test and the
  indirection, the floor of a context entry.
- vectorp: direct_native_vectorp 8 + is_vector_value 10 against 6:
  the predicate out of line (push, call, ret, pop, the bool turned
  into t/nil) and its tag set test.
- the variable entries: boundp 31 against Fboundp 21, default-boundp
  31 against 25, default-value 32 against 24, local-variable-p 38
  against 25: the arguments spilled and a three-register frame 7
  against 2, the symbol test excluding the three lispsym cells (<0x80)
  3, ACTIVE_CALL read before the plain path, which does not need it,
  3, the Option of plain_variable_value materialized and tested 3; the
  state tests (VALUE_PRESENT, no redirect) 8 against GNU's redirect
  switch 6 and Qunbound compare 2.
- bare-symbol: 11 against 8: the unbound marker excluded (`cmp
  $0x60'), which GNU's SYMBOLP admits.

### Run-time state GNU has as statics

- NativeSubr's `facts' (round 459).
- 16 `OnceLock<usize>' subr indexes in runtime.rs (CAR_SUBR_INDEX ..
  SYMBOL_FUNCTION_SUBR_INDEX and three local FUNCALL_SUBR_INDEX), each
  a name search of the table at first use; GNU names Sfuncall, Scar.

## 3. The plan's section 5 (03f08354)

docs/plans/d4-native-subrs.md "5. After S10: the per-call excesses
left": 5.1 the table above with where each excess lies; 5.2 the pieces
with GNU's lines; 5.3 the floors; 5.4 stages S11 to S19; 5.5 the other
items; 5.6 the proposed closing condition.

Decisions:
- Order by excess removed: S11 Ffuncall dispatching once (funcall,
  apply, maphash, funcall-subr; est. about 400 over the probes, mostly
  maphash's 30 an entry), S12 symbol-name/symbol-plist/keywordp as word
  entries (about 97 with funcall-subr's share), S13 the window accessors
  (about 90), S14 the context reads (about 55), S15 Fquo's body (about
  47), S16 Fapply's own work (about 35), S17 the walks (about 30), S18
  vectorp and bare-symbol (about 13), S19 `facts' and the 16 OnceLock
  indexes (no probe moves).
- Not proposed: a two-fixnum driver for `/' and `*' as `+''s (S5):
  under GNU's count but a path Fquo has not; named for the landing side.
- delq and assoc keep the general entry: delq unlinks as it walks, so
  a word path handing a signalling case to the general entry would walk
  again after a partial unlink.
- The byte-code arm's verified-program lookup (16) is A2.3's, not
  D4's: the arm (invoke_plain_bytecode_funcall + run_verified) already
  costs GNU's Ffuncall -> exec_byte_code (257 against 260).
- `facts': GNU has `function' for all 1,455; Emaxx lacks a body for 67
  (21 special forms, 45 file-name operations, frame-windows-min-size).
  Retiring it: a body for each as its DEFUN (the evaluator's arm; the
  handler search then the module's arm in its C function's order; the
  one function), each its ENTRY_NNNN constant; the readers (abi.rs 298,
  336; core.rs 550, 687, 846, 1216, 1439, 1441, 2476, 2575) take the
  constant or min_args/max_args.  No table, no static.
- Closing condition (proposed): +3 for an entry of its own (17 probes
  named), +6 point and +13 purecopy until A3.6, +9 window (three) with
  the contents as GNU's, the general entry (13 + N or 22) plus 1 a cell
  for delq, assoc, quo, logand, member, +10 funcall and funcall-subr,
  +20 apply, maphash/mapcar/funcall-native/cons/concat/arithmetic at or
  under GNU; 0.5 allowed for the loops and runs; no probe dearer than
  at 1049dc3b.  The estimates of 5.4 were checked against these bounds
  (each estimated count within its bound).

## Checks

- cargo fmt --check clean (before each commit); cargo check -j2 exit 0
  (the tree has no Rust change against 137f2402).
- No runtime code, test, generated table or docs/milestones.md changed;
  git diff 137f2402..HEAD: tools/perf/probes/native-char-table-p.el
  (new) and docs/plans/d4-native-subrs.md (+522 lines, section 5 only).
- probes.sh not run: no runtime change, so head = base (bin/b460 is the
  base's and the head's binary).
- The new probe answers on GNU (58.0) and on the base (61.2), measured
  in this session.
- clippy --all-targets --all-features -- -D warnings (-j2) exit 0 on
  03f08354's tree.
- The callgrind files of both sides (609 MB) are kept under
  scratch/r460/cg/ for review; fn/ holds each probe's split by function.

## Status (end of round)

Commits on wip/r460 (pushed):
- fcdb5636 "Probes: a native call of char-table-p, a general entry
  inlined"
- 03f08354 "D4: the per-call excesses left, measured and staged"

Done: the measurement of all 40 native probes on GNU and the base, the
attribution of the 20 over 3 a call, the plan's section 5 (stages S11
to S19, floors, closing condition).  Left: the stages themselves; the
landing side's decision on the closing condition; no handover entry
written (not asked).

Found, not this round's:
- A batch session's selected window holds its buffer's id, a fixnum, in
  w->contents (window.rs make_leaf_window); GNU's holds the buffer
  (A3.6; S13 needs it).
- Every byte-code call looks the closure up in a per-thread
  verified-program table (verify.rs cached_entry_program, 16
  instructions), a cache GNU has not (A2.3).
- apply's and mapcar's argument buffer is registered as an ephemeral
  root range though it sits in a frame the stack scan reaches (A4.2;
  S16 to confirm).

## After the review (m2/r460-review.md, F1 to F9; d9fa43cf)

One commit, d9fa43cf "D4: the plan's last section corrected after its
review", docs/plans/d4-native-subrs.md section 5 only (git diff --stat:
that file alone); cargo fmt --check clean.  Each finding checked
against scratch/r460/cg and scratch/r460rev.

- F1, agreed.  My split of the two `lifted' bodies was a misread of the
  listing: summed by address (cgi.py), the one at 0x8d46e0
  (window-buffer's, it calls live_buffer_id) is 43.0 and the one at
  0x8d5fa0 (window-frame's) 49.0.  window-buffer 72 (+49), window-frame
  63 (+47) in 5.1, 5.2 and S13; S13's "without" 20 and 170.  One
  difference with the review: its GNU split (Fwindow_buffer 14 + 9 and
  so on) does not match addr2line's here; lines.py gives
  decode_any_window 11 of Fwindow_buffer's 23 (window.c 250-253),
  decode_valid_window 13 of Fwindow_frame's 16 and 14 of
  Fwindow_top_child's 25 (263-266).  The plan cites mine; the totals
  agree.
- F2, agreed and done as decided.  5.3: the 13 + N (22) are the
  out-of-line call's; the floor of a subr on its general entry is
  ACTIVE_CALL's 3, the interpreter pointer 1 when used, and the MANY
  count test 6.  S15 extended (`/' and `logand': Fquo's own part in
  line, arith_driver out of line as Fquo calls it) and S17 extended
  (delq's body and Fassoc's layer in line, Fassq out of line as
  Fassoc's tail jump reaches it), each with its cost (a copy of each
  body, text size to be measured) and expected count; char-table-p in a
  "general entry, body inlined" row.  Fixed and per-cell parts measured
  for the bounds: delq fixed 58 against Fdelq's 52, cells 16 against
  12; Fassq fixed 55 against 47, the tortoise's two-a-call 10 against
  4, cells 7 against 11; Fassoc's layer 36 against 29, of which the
  unbound marker's test 2 stays; native_memq fixed 62 against 55.
- F3, agreed.  geq +1, instruction by instruction: the driver's count
  and vector test 6 against Fgeq's `cmp, jne' (+4), the two fixnums
  together 8 against 7, the answer by cmovl 6 against 5, less GNU's
  endbr64 and three saves/restores against one (-5).
- F4, agreed.  Recounted from scratch/r460's profile of
  direct_native_funcall (frame 16, count test 6 and two moves,
  ACTIVE_CALL 3, cell 9, the native and subr tests 21, call 5,
  Option<Result> 7) and invoke_plain_bytecode_funcall (frame 18, cell
  8, closure test 21, entry tests 11, collection 5, depth and record 19,
  verified lookup 15, arity 7, run_verified's arguments 14, after 15,
  leave 14): S11 removes about 44 (the arm's cell, closure test and
  Option tag 30; the layer's tests and Option become a dispatch of
  about 12 and a return of 2), funcall to about 340, the rest over
  GNU's being the count test 6, ACTIVE_CALL 3 and the verified lookup
  15 (the chain otherwise 1 under).  Bounds: funcall and apply +24 (+9
  once A2.3 removes the lookup), funcall-subr +12 (count test 6,
  ACTIVE_CALL 3, symbol-plist's word entry's unbound test 3).  The
  earlier "about 325" and "floor 6" are gone; 5.3's Ffuncall floor is 9.
  For apply the instructions under GNU's (run_verified's three-argument
  loop 25 under exec_byte_code) are not netted against the bound: they
  are the VM's, not D4's; S16's expected (about 508) is under GNU.
- F5, agreed and done as decided: the store of the buffer object in
  w->contents is part of S13, citing frame.c 1072 (make_frame's
  set_window_buffer), window.c 4129 and 296-303 (wset_buffer),
  4413-4455 (make_window stores none) and window.rs 1098; the note that
  d13-buffers.md:74 calls window contents "already objects"; the trap
  and guard of a window whose frame field is no frame (window.rs
  302-312).  d13-buffers.md and docs/milestones.md not changed.
- F6, agreed.  EQ cited as lisp.h 1354-1360 reads it (the flag with
  SYMBOL_WITH_POS_P first, then BASE_EQ).  Emaxx's lisp_eq
  (values.rs 398-403: words, then two vectorlike tests, then the flag)
  answers alike but is dearer on a mismatching cell (the walks' usual
  case: delq's cell 16 against 12), so S17 takes GNU's order.
- F7, agreed: the A5.3 line names S11, S14 and S16 (and keeps S12, S13,
  S15, S17).
- F8, agreed, and found more: the apply entry by instruction (scratch:
  grouped by address ranges) is frame 16, count test 6 + 2 moves,
  ACTIVE_CALL 3, the list length's call 10, the counts 16,
  apply_padded_count 48 (not "about as GNU's", which my earlier fix had
  written: GNU's 2728-2737 is 22), the argument buffer 42 (zeroing 5,
  count against eight 3, note_call_push 7, root push 11, built 5,
  release 11), store assertion 3, memcpy's call 4, spread 16, dispatch
  35, call 5, Option 7, 4 more.  S16 now also takes
  apply_padded_count to GNU's form; about 74 fewer.
- F9: the 4 are counted as removed, by S15's in-line body (the arm's
  slice and second check fold when the arm's function is in line in the
  entry): quo about 169 with it, about 181 with the body alone; bound
  +10.
- The note on S19: a special form's constant is an UnevalledPrimitive,
  fn(&mut Interpreter, Value, &mut Env) -> Result<Value, LispError>
  (GNU's aUNEVALLED, lisp.h 2195-2211), held in NativeSubr's entry as
  GNU's union is, a Rust union read under max_args == UNEVALLED (an enum
  would add a tag GNU does not store).
- Stage order by estimated saving: S11 ~540, S12 97, S13 94, S16 74, S15
  73, S14 55, S17 47, S18 13, S19 none (numbers kept as first written;
  the order is stated in 5.4).
- Sections 2.2 and 4.2 item 5 not touched, as the brief says.
