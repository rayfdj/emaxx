# Review of round 460 (D4 after its plan: the per-call excesses measured, attributed and staged)

Under review: 137f2402..03f08354 on wip/r460 (fcdb5636, the probe
`tools/perf/probes/native-char-table-p.el`; 03f08354, section 5 of
`docs/plans/d4-native-subrs.md`).  Nothing in /home/user/emaxx-r460 was
edited, checked out or built.  Measurements: callgrind, one valgrind at a time,
the minimal environment (`env -i HOME=/root PATH=/usr/bin:/bin LANG=C.UTF-8`),
the base /home/user/emaxx-work/bin/r459/emaxx, GNU /home/user/emacs/src/emacs
under `ulimit -v 3000000` with `timeout 60` on every valgrind.  Tools, under
/home/user/emaxx-work/scratch/r460rev/: `u.py` (unit.py's measurement with
`timeout 60`, optionally keeping the callgrind files with `--dump-instr=yes`),
`batch.sh`, `fsplit.py` (fn.py's per-function split of one binary, with
`--auto=no`), `cgi.py`/`cgl.py` (self cost by instruction or source line, the
difference of the two runs), `ann.py` (objdump annotated with those counts).
Raw results: `m1.txt`, `m2.txt` (100,000/300,000), `m3.txt` (200,000/400,000);
callgrind files under `cg/`; annotations `win-lifted.txt`, `win-instr.txt`,
`fc-instr.txt`, `ap-ann.txt`, `pt-instr.txt`, `pc-instr.txt`.

## 1. Scope: PASS

- `git diff --stat 137f2402..03f08354`: `docs/plans/d4-native-subrs.md` +522,
  `tools/perf/probes/native-char-table-p.el` +14; nothing else.  The plan's
  diff is one hunk, `@@ -321,3 +321,525 @@`, appended after section 4 (no line
  removed).  `git diff --name-only 137f2402..03f08354 -- docs/milestones.md src
  tests tools/generate_native_subrs.rs` is empty: milestones, runtime code,
  tests and the generated tables are untouched.
- The probe is round 457's byte for byte (`diff` with
  scratch/r457/probes/native-char-table-p.el: same) and has the form of the
  other one-argument predicate probes (`native-vectorp.el`): one
  `(char-table-p x)` an iteration of the native loop, checked native, an
  answer checked for t and nil, `DIV 1`.  It runs on both: base 61.1, GNU 58.0
  (100,000/300,000), 61.1 and 58.0 again at 200,000/400,000.

## 2. The figures: PASS

33 probes measured on both sides at 100,000/300,000 (m1.txt, m2.txt), five of
them again at 200,000/400,000 (m3.txt).  Every count agrees with section 5.1
within 0.1 a unit:

| probe | base (round) | base (mine) | GNU (round) | GNU (mine) | excess (mine) |
|---|---|---|---|---|---|
| window | 243.2 | 243.2 / 243.1 | 144.0 | 144.0 / 144.0 | +98.1 |
| apply | 628.2 | 628.1 / 628.1 | 545.0 | 545.0 / 545.0 | +82.0 |
| funcall | 384.1 | 384.1 / 384.1 | 316.0 | 316.0 / 316.0 | +67.0 |
| maphash | 3494.2 | 3494.1 | 3188.0 | 3188.0 | +305.0 |
| quo | 232.1 | 232.1 | 158.0 | 158.0 | +73.0 |
| funcall-subr | 250.1 | 250.1 | 209.0 | 209.0 | +40.0 |
| delq | 185.2 | 185.1 | 151.0 | 151.0 | +33.0 |
| keywordp | 93.1 | 93.2 | 64.0 | 64.0 | +28.1 |
| symbol-name | 86.2 | 86.1 | 58.0 | 58.0 | +27.0 |
| purecopy | 85.1 | 85.1 | 57.0 | 57.0 | +27.0 |
| assoc | 193.1 | 193.1 | 167.0 | 167.0 | +25.0 |
| plist | 84.1 | 84.1 | 58.0 | 58.0 | +25.0 |
| local-variable-p | 92.2 | 92.2 | 78.0 | 78.0 | +13.1 |
| point | 70.1 | 70.1 | 57.0 | 57.0 | +12.0 |
| vectorp | 71.1 | 71.1 | 58.0 | 58.0 | +12.0 |
| boundp | 84.1 | 84.1 | 73.0 | 73.0 | +10.0 |
| default-value | 85.2 | 85.1 | 76.0 | 76.0 | +8.0 |
| member | 167.1 | 167.1 | 160.0 | 160.0 | +6.0 |
| default-boundp | 84.1 | 84.1 | 77.0 | 77.0 | +6.0 |
| current-buffer | 60.2 | 60.1 / 60.1 | 56.0 | 56.0 / 56.0 | +3.0 |
| bare-symbol | 64.1 | 64.2 | 60.0 | 60.0 | +3.1 |
| char-table-p | 61.2 | 61.1 / 61.1 | 58.0 | 58.0 / 58.0 | +2.0 |
| logand | 150.1 | 150.1 | 147.0 | 147.0 | +2.0 |
| subr | 76.1 | 76.1 | 73.0 | 73.0 | +2.0 |
| geq | 83.2 | 83.2 | 81.0 | 81.0 | +1.1 |
| base | 51.1 | 51.2 | 50.0 | 50.0 | |
| nth, recordp, symbol-with-pos-p | 58.1, 59.1, 59.1 | 58.2, 59.1, 59.2 | 57.0, 58.0, 58.0 | same | 0.0 to +0.1 |
| funcall-native | 205.2 | 205.1 | 207.0 | 207.0 | -3.0 |
| nth-var, eqlsign, set-default | 82.1, 82.1, 84.1 | 82.1, 82.2, 84.2 | 101.0, 140.0, 150.0 | same | -20 to -67 |

(Excess by the plan's formula, (base - 51.1) - (GNU - 50.0); a second value is
the 200,000/400,000 run.)  The per-function totals also agree (section 3).

## 3. The attribution: FAIL (F1, F8)

Checked against my own callgrind files: `window` (the window accessors),
`funcall` (Ffuncall's path), `apply` (Ffuncall's path and Fapply's own work),
and by function `maphash`, `funcall-subr`, `quo`, `symbol-name`, `plist`,
`keywordp`, `purecopy`, `point`, `vectorp`, `boundp`, `geq`.

- **Ffuncall's path (`funcall`)**: agrees.  Base: `direct_native_funcall'2` 70,
  `invoke_plain_bytecode_funcall` 150, `run_verified` 107.  GNU: Ffuncall 61
  (eval.c 35 + lisp.h 26), funcall_general 47 (25 + 22), funcall_lambda 40
  (25 + 15), exec_byte_code 112 (105 + 7).  GNU's Ffuncall by line (cgl.py):
  3073 prologue 8, 3078 depth 7, record_in_backtrace 3086 and 3775-3814 22,
  maybe_quit (lisp.h 3945) 5, maybe_gc (5928) 2, 3090 2, 3093-3098 9, 3100 6,
  as 5.2 says.  The 70 by instruction (fc-instr.txt, at 0xb7ade0): frame 15
  and two moves, the count and vector test 6 (`test/setg/test/setne/test/je`),
  ACTIVE_CALL 3, the symbol test and cell 9, the tag, native and builtin
  header tests 19 with the interpreter load and store 2, the call 5, the
  `Option<Result>` 8.  The pieces 5.2 names are there, within 1 to 4 each.
- **`apply`**: by function agrees (entry `native_subr_0908` 217,
  `native_proper_list_length` 77, memcpy 11, the arm 150 + 114; GNU Fapply 121,
  list_length 59, memcpy 18, 2, then 61 + 47 + 40 + 139).  Inside the entry,
  the argument buffer's take and release is about 40, not "about 20" (F8).
- **`maphash`**: by function agrees (entry 81.0 an entry against Fmaphash
  35.5; the arm 263 against 278).
- **The window accessors**: the probe's total split is right, but the split
  between `window-buffer` and `window-frame` is swapped (F1).
- **Bodies and context reads** (`quo`, `funcall-subr`, `symbol-name`,
  `plist`, `keywordp`, `purecopy`, `point`, `vectorp`, `boundp`): every
  function count 5.1 and 5.2 give is the one I measure (for example
  check_number_coerce_marker 36 against 14 + 8, arith_driver 68 against
  41 + 14, `direct_native_point` 18 with the RefCell test `movabs/cmp/jae` and
  the range test `movabs/add/shr/jne`, purecopy's 32 with ACTIVE_KEYS's
  `fs:` load and the key slot).
- **GNU citations**: eval.c 3031, 3067-3101, 3136, 3232, 2700-2770; fns.c 118,
  1899, 1914, 2000, 2075, 5967-5983; data.c 380, 393, 714, 810, 818, 832,
  1973, 1986, 2383, 2682, 3215, 3315; buffer.c 2282; editfns.c 188; alloc.c
  5981; window.c 236, 259, 339, 642, 685, 4118: each line is the function the
  plan names, and the C does what it says.  Two are wrong: make_window
  (window.c:4413) stores no buffer (F5), and S17's description of EQ (F6).
  5.2's window paragraph cites decode_live_window (236), which none of the
  three accessors calls; Fwindow_buffer calls decode_any_window (247), as S13
  says.

## 4. The stages: FAIL (F5, F6, F7, F9; F4 for S11's text)

- **S11** (Ffuncall dispatching once).  GNU's form (funcall_general's one read
  of the cell and one dispatch), cited correctly; invents nothing.  Neutral if
  each arm keeps its entry tests and order, as it says; the guard (alias,
  autoload, macro, void, `debug-on-next-call`, `backtrace-frames` in each
  callee) covers the frames and the decline paths.  Expected `funcall` about
  325 is plausible: the arm without its second decode (257 - 24 = 233) plus a
  layer that keeps its frame 16, count test 6, ACTIVE_CALL 3, cell 9, one
  dispatch and the call is about 51 + 233 + 42 = 326; but the plan's
  parenthesis "(GNU 316: the floor 6 and the layer's frame)" does not add up
  (6 + 16 = 22 against an excess of 7.9 at 325); the residue is small because
  the arm is then 24 under GNU's chain (F4).  `maphash` about 3,000 and
  `apply` about 595 are plausible (about 53 an entry; my count of apply's
  second decode, call and handoff is 45, so 595 is conservative).  Overlap:
  A5.3's "redundant decoding", not said (F7).
- **S12** (`symbol-name`, `symbol-plist`, `keywordp`).  GNU's form
  (data.c 810, 818, 380; CHECK_SYMBOL reads the flag only for a non-bare
  symbol), the indexed-entry form of S3, no static.  Neutral: the unbound
  marker, the empty name and `is_keyword`'s other callers are named, and the
  harness runs both flag settings.  Expected counts plausible (the general
  entry 14 and the body's 13 or 11 go; `funcall-subr` 31 to about 8).
- **S13** (window accessors).  GNU's form for the two accessors, but the
  dependency it names is not scheduled anywhere and make_window is
  mis-cited (F5).  Behaviour: the dead-buffer answer is named; not named, the
  answer of `window-frame` for a window whose frame field is no frame (today
  nil: `WindowRef::frame`, src/lisp/primitives/window.rs:302-312, "None for a
  window not made by a frame (a dump's dead window)"), which returning the
  field would change unless the field is nil there (F5).  Expected: with F1's
  figures the id path left without A3.6 is about 20 over GNU's (live_buffer_id
  15 and the id-to-object map with its Option test, 12, against BUFFERP's
  few), so "about 165 without" is about 170.
- **S14** (context reads).  GNU's form; reordering the plain read before
  ACTIVE_CALL invents nothing.  Neutral as named; nil, t, constants and
  `set-default` are in the listed rows.  Expected counts plausible from the
  instruction splits (purecopy keeps the key slot and cell test, point the
  floor and RefCell test).  Overlap with A5.3 (the Option materialized, a
  lookup made before it is needed) not said (F7).
- **S15** (Fquo's body).  GNU's form (make_int inline, its bignum out of line);
  the two-fixnum driver rightly not proposed.  Neutral, the edge cases named.
  "What moves" says the arm passes its slice without a second check, but
  "Expected" and 5.6 keep the arm's 4 (F9).
- **S16** (Fapply's own work).  GNU's form (SAFE_ALLOCA_LISP is an alloca the
  stack scan covers; list_length has no overflow test), conditional on the
  conservative scan covering the helper's frame, which it says.  Expected
  "about 35 lower" undercounts (F8).  Overlap with A5.3 (temporary
  allocations, argument copying, bookkeeping) not said; 5.5 puts it under A4.2
  only (F7).
- **S17** (walks).  Keeps the general entries for a stated reason; its
  description of GNU's EQ is wrong (F6).  Expected plausible (4 a cell on
  three cells and the quit check).
- **S18**.  GNU's form; plausible.
- **S19** (`facts`, the 16 OnceLock indexes).  See question 5.
- No stage adds a static, OnceLock, thread-local, cache or table; S19 removes
  sixteen statics and a lazily learned field.

## 5. `facts`: PASS (one gap noted)

GNU's account is right: every Lisp_Subr has `function` (lisp.h:2195-2211), a
union of a0..a8, aUNEVALLED and aMANY; eval_sub calls the special form's
`function.aUNEVALLED (args_left)` (eval.c:2549); each fileio.c operation looks
its handler up in its own body (fileio.c:1052, Fexpand_file_name);
`frame-windows-min-size` is a DEFUN (frame.c:310).  The 67 subrs without an
entry are asserted by src/lisp/native_comp/abi.rs:757-761 ((1_388, 67): 21
special forms, 45 file-name operations, `frame-windows-min-size`); `facts` is
`get_or_init` of `compute_name_facts`, a name search
(abi.rs:225-228, dispatch.rs:390-394).  The proposal (a body for each of the
67 in its DEFUN's order, constants for the 16 indexes) adds no table or
static.  Gap: a special form's body takes the argument list, not a
`DirectPrimitive` slice, so "each is its subr's constant entry, as the 1,388
are" needs the entry to carry GNU's union of shapes (or a second constant for
UNEVALLED); the plan does not say which.

## 6. The closing condition: FAIL (F2, F3, F4)

- It is stated in instructions a call against GNU for named probes, with the
  measuring method, and it adds "no probe dearer than at 1049dc3b".
- Round 321's examples: `bufferp` is the `subr` probe (+3 row); `window-top-child`
  is bounded only inside `window`'s +9 for three calls (today +2).
- The context floor (3: ACTIVE_CALL's `fs:` load, `test`, `je`, the
  interpreter pointer, against GNU's `endbr64`; GNU's Fcurrent_buffer is
  `endbr64`, two loads, `add`, `ret`) and the word-entry floor are justified
  with the instructions named.
- Not justified: the general entry's 13 + N and 22 (F2), the 4 unnamed
  instructions of `funcall`'s +10 and the estimate behind `apply`'s +20 (F4),
  and `geq` in a row it does not meet (F3).
- It can close D4 while excesses where GNU does less remain: `point` +6 and
  `purecopy` +13 (deferred to A3.6, stated), and `delq` +18, `assoc` +19, `quo`
  +26, `logand` +22, `funcall`/`funcall-subr` +10, `apply` +20, presented as
  floors that the evidence does not make floors.

## 7. Anything else: FAIL (F1 to F9 above; two notes)

- Notes, not findings: sections 2.2 (shape (b)) and 4.2 item 5 put the
  buffer's RefCell read under D13; 5.5 says D13 has no piece of D4's excess and
  puts the RefCell under A3.6.  HANDOVER ("Done: D13", round 386) moved the
  rest of the buffers plan to A3.6, so 5.5 is right, but 2.2 and 4.2 now
  contradict it.  The stage order holds on the plan's estimates; with F8,
  S16's saving (up to about 50) may exceed S15's 47.
- No §4.1 risk was found unnamed: the 16 OnceLock name literals (runtime.rs
  3288-3300 and 4891, 5207, 5702) lie outside the three audited spans
  (src/anti_cheat.rs:940-944: 2923-2953, 2953-3270, 4161-4166), so S19's removal
  of them does not move the exact inventory; S12 and S13 name their contract
  entries.

## Findings

**F1. The window accessors' split is swapped (5.1 row `window`, 5.2 "The
window accessors").**  The plan: `window-buffer` 78 against 23 (+55: entry 14,
lifted 49, live_buffer_id 15), `window-frame` 57 against 16 (+41: entry 14,
lifted 43).  Measured: `window-buffer` 72 (+49), `window-frame` 63 (+47).
Evidence: `callgrind_annotate --tree=calling` on cg/b-window-100000:
`native_subr_0309` (window-buffer, generated table line 2179-2184) inclusive
21,600,901 - 7,200,901 over 200,000 = 72.0 a call, calling `lifted` 58.0
(which calls live_buffer_id 15.0); `native_subr_0317` (window-frame) 63.0,
calling `lifted` 49.0.  By instruction (win-lifted.txt): the `lifted` at
0x8d46e0 (window-buffer's) 43, the one at 0x8d5fa0 (window-frame's) 49, of
which the decode of w->frame into a FrameRef and its encoding are
0x8d6025-0x8d6070, about 23.  GNU: Fwindow_buffer 14 + 9, Fwindow_frame 9 + 7,
Fwindow_top_child 17 + 8.  Correction: swap the two accessors' figures in 5.1
and 5.2 (window-buffer +49: entry 14, arguments and frame about 14, the id
path 27 against BUFFERP's few; window-frame +47: entry 14, arguments about 7,
the frame decoded and encoded about 23), and S13's "until then ... about 15"
to about 20, "about 165 without" to about 170.

**F2. The general entry is not a floor (5.3, 5.6).**  5.3 says the 13 + N
(22 MANY) instructions exist because a body is a `DirectPrimitive` and
"GNU's form removes them only by making every body a C-ABI function ...".  The
plan's own 5.2 and my profile contradict it: when the body inlines into the
generated entry, the slice, the call, the `Result` test and the frame fold and
only ACTIVE_CALL's load and test are left.  `native_subr_0306`
(window-top-child, a body that signals wrong-type-argument) is 27 against 25:
`push`, ACTIVE_CALL's three, the body's tests, `xor`, `pop`, `ret`
(win-instr.txt); `char-table-p`, on the same general entry, is +2.0.  So
`delq` +18, `assoc` +19, `quo` +26 and `logand` +22 rest on how the body is
called, not on GNU's form or Emaxx's interpreter-as-parameter, and D4 could
close 11 to 19 a call over GNU where GNU does less.  5.6 also lists
`char-table-p` under "an entry of its own", which it has not (no
`char_table_p` entry in runtime.rs or the generator).  Correction: restate the
floor as "13 + N while the body is called out of line; ACTIVE_CALL's 3 when it
inlines (window-top-child, char-table-p)"; for delq, assoc, quo and logand
either add a stage that inlines the body into its entry, stating its cost (a
second copy of each body; measure size and count), or put those four bounds
to the landing side as an open choice with that cost, not as floors; move
`char-table-p` to a "general entry, body inlined" row.

**F3. `geq` cannot meet its bound (5.6).**  5.6 puts "the arithmetic and
comparison probes" at or under GNU with 0.5 allowed; `geq` measures +1.1
(83.2 against 81.0, both sides; `native_subr_1282` 27 against Fgeq 19 + 7) and
no stage moves it.  The same one instruction is what the loop subtraction
credits to `<` (27 against Flss 26).  Correction: give `geq` a bound of +1
(the comparison entry's instruction over GNU's, the same as `<`'s in the
loop), or name a stage that removes it.

**F4. The Ffuncall bounds are not floors with their instructions named (5.3,
5.6, S11).**  `funcall` and `funcall-subr` get +10 from "Ffuncall's floor 6,
and the subr arm's call through call_word_target"; the second applies to
`funcall-subr` only, so 4 of `funcall`'s 10 are unnamed.  `apply`'s +20 is
"Ffuncall's floor 6 and what S16 measures of the counts' work (est.)", an
estimate, not GNU's form.  The floor 6 counts the count and vector test as 3
("S7's floor"), but the test measures 6 (`test/setg/test/setne/test/je` at
0xb7adf4-0xb7ae02; 5.2 itself says 7).  S11's parenthesis "(GNU 316: the
floor 6 and the layer's frame)" gives 22 for an excess of 7.9 at the expected
325.  Correction: name each bound's instructions (the count test as measured,
the layer's frame, the arm 24 under GNU's chain after S11), or mark the
`funcall`, `funcall-subr` and `apply` bounds as estimates to be replaced by
S11's and S16's measurements before the landing side adopts them.

**F5. S13's prerequisite is unscheduled, and make_window is mis-cited.**  S13
says the window's contents must hold the buffer object "from
`make_leaf_window` on (GNU's make_window and set_window_buffer). This is the
buffers plan's 'ids out' work (A3.6)".  docs/plans/d13-buffers.md:74 lists
window `contents` among holders that are "Already objects", and no plan or
HANDOVER entry schedules the change of make_leaf_window's store
(src/lisp/primitives/window.rs:1098, `Value::Integer(buffer_id)`, its comment
1063-1073), so the +9 for `window` waits on work nobody has planned.  GNU's
make_window (window.c:4413-4455) stores no buffer (allocate_window leaves the
contents nil); make_frame (frame.c:1072) calls set_window_buffer, whose
wset_buffer (window.c:4129, 296-303) stores it.  S13's traps also omit
`window-frame` of a window whose frame field is no frame (today nil,
window.rs:302-312).  Correction: cite frame.c:1072 and window.c:4129; make the
store part of S13 (the object stored where set_window_buffer stores it) or
record it explicitly as a new A3.6 entry and say the closing condition waits
on it; add the frame-field case to the traps and the guard.

**F6. S17 misdescribes GNU's EQ.**  S17: "the cell test of each walk as GNU's
EQ reads it (BASE_EQ, then the flag)".  lisp.h:1354-1360: EQ tests
`symbols_with_pos_enabled && SYMBOL_WITH_POS_P (x)` (and y) before BASE_EQ.
Emaxx's lisp_eq already tests the words first (src/lisp/primitives/values.rs:
398-403).  Correction: cite EQ's order correctly and state "BASE_EQ first" as
Emaxx's order, equal in answer and argued as no dearer, or take GNU's order.

**F7. 5.5 omits overlaps with A5.3.**  A5.3 (docs/milestones.md:85: redundant
decoding, lookups, frame construction, temporary allocations, argument
copying and bookkeeping where GNU does less) covers S11 (the callee decoded
twice), S14 (the `Option` materialized, ACTIVE_CALL read before the plain path
that does not use it) and S16 (the buffer zeroed and registered); 5.5 names
only S12, S13, S15 and S17, and S16's registration under A4.2.  Correction: add
S11, S14 and S16 to the A5.3 line.

**F8. Apply's argument buffer is about 40, not "about 20" (5.2, S16).**  In
`native_subr_0908` (ap-ann.txt): eight words zeroed 5 (0xb7b699-0xb7b6b4), the
count against eight 2, `note_call_push` 7 (0xb7b6cd-0xb7b6e3), the root range
pushed onto its Vec 11 (0xb7b6f4-0xb7b727), the `NativeWords` built 5, the
release 10 (0xb7ba35-0xb7ba5e).  S16's "about 35 lower" therefore undercounts
what it removes (with the list length's 18, up to about 50).  Correction:
restate the piece and S16's estimate.

**F9. S15 contradicts itself on the arm's 4.**  "What moves" includes "the arm
passes its slice to the driver without a second check"; "Expected" says "the
MANY entry 22 and the arm 4 stay", and 5.6 bounds `quo` at +26 with "the arm's
slice 4".  Correction: either drop that line from "What moves" or count the 4
as removed (quo about 181, bound +22).

## Re-check at d9fa43cf

d9fa43cf changes `docs/plans/d4-native-subrs.md` alone (`git diff --stat
03f08354..d9fa43cf`: one file, +276 -142); /home/user/emaxx-r460 is clean.
Plan text read with `git show d9fa43cf:docs/plans/d4-native-subrs.md` (copy:
scratch/r460rev/plan-d9.md).  Re-measured only what is new: the fixed and
per-cell splits of `delq` and `assoc`, using nine-element copies of their probes
(scratch/r460rev/probes9/, m9.txt).  Base: delq9 324.1, assoc9 276.1.  GNU:
264.0, 257.0.

### The findings

- **F1: FIXED.**  5.1, 5.2 and S13 now give `window-buffer` 72 (+49: the entry
  14, `lifted` at 0x8d46e0 43, live_buffer_id 15) and `window-frame` 63 (+47:
  the entry 14, `lifted` at 0x8d5fa0 49).  S13's "without the store" figures are
  now "about 20" and "about 170".  The new GNU splits (decode_any_window 11 of
  23, decode_valid_window 13 of 16 and 14 of 25) come from addr2line's inline
  data.  My line-only data cannot separate them (the lisp.h lines are shared),
  but the totals agree and no bound uses them.
- **F2: FIXED.**  5.3: "The general entry is not a floor".  S15 and S17 put
  the bodies of `/`, `logand`, `delq` and Fassoc in line, with their cost.
  `char-table-p` has its own row.  One gap remains (item 2 of the last list
  below).
- **F3: FIXED.**  `geq` is +1, broken down instruction by instruction, and my
  annotations agree.  `native_subr_1282` 27: frame and moves 5, the count and
  vector test 6, the fixnum tags 10, the compare 6.  Fgeq 26: `endbr64`,
  three saves and the moves 10, `cmp/jne` 2, the tags 9, the compare 5.  Net
  +4 +1 +1 -5.  Left over: 5.1's `geq` row still says "the vector's null test
  3 ... two register saves", which contradicts 5.6's +4 and three saves.
- **F4: FIXED in form.**  Every 5.6 row names its instructions, and 5.6 has no
  "est.".  S11's parenthesis now adds up: 6 + 3 + 15 - 1 = 23, against +22.9 at
  340.  S11's recount fits my profile: the arm's cell read is 8
  (0xb8cbf1-0xb8cc0b) and its closure test 21 (0xb8cc12-0xb8cc63).  The bounds
  themselves are checked below.
- **F5: FIXED, one line left.**  The store is now part of S13, with frame.c:1072,
  window.c:4129, 296-303 and 4413-4455, window.rs:1098, the note on
  d13-buffers.md:74, and the frame-field trap and guard.  But S13's "GNU's
  form" bullet still says "make_window and set_window_buffer store the buffer
  object", and the next bullet contradicts it.
- **F6: FIXED.**  EQ is cited as lisp.h:1354-1360 has it, the flag first, and
  S17 takes GNU's order, with the reason.  GNU's Fmemq does test
  `cmpb $0x0,globals+0x1141` before its compare (0x1ff9b8).
- **F7: FIXED.**  5.5's A5.3 line now names S11, S14 and S16.
- **F8: FIXED.**  The argument buffer is now 42, with its pieces; my count is
  40 (the count test 2, not 3; the release 10, not 11).  `apply_padded_count`
  is 48 against 22; my grouping of the same range is 46.  S16's 74 is
  18 + 26 + 5 + 7 + 11 + 7.
- **F9: FIXED.**  The arm's 4 are counted as removed: `quo` about 169, bound
  +10 (6 + 3 + 1).
- **Note on S19: answered.**  A special form's constant is an
  `UnevalledPrimitive`, held in a Rust `union` read under
  `max_args == UNEVALLED`, as GNU's `function` union is.

### The 5.6 bounds against the instructions they name

Each of these rows is exactly the sum of what it names:
- word entries +3;
- context +3 (2 + 1);
- `char-table-p` +3;
- `point` +6 (3 + 3);
- `purecopy` +10 (6 + 4);
- `window` +9 (3 x 3);
- `quo` +10 (6 + 3 + 1);
- `delq` +10 (3 + 1 + 6);
- `funcall` and `apply` +24 (6 + 3 + 15);
- `funcall-subr` +12 (6 + 3 + 3).

Not the sum: four rows net instructions where Emaxx is under GNU, which 5.6's
own rule forbids ("not netted against a bound"):
- `geq` +1: +6 over, -5 under;
- `logand` +0: 10 over, against a body 20 under;
- `assoc` +8: Fassq's 8 + 6 over, against 12 under, so +18 unnetted;
- `member` +0: 7 over, 8 under.

`apply` goes the other way.  It is not netted, at +24, while S16 expects 508,
an excess of -38.1, so the bound lets `apply` close about 62 above the plan's
own expected count.  The correction is one rule for every row.  Since 5.1
measures a call's excess netted, the cleaner fix is to net everywhere and set
`apply` from S16's expected count.

`assoc`'s named pieces also do not fit a second list length.  "Cells 7
against 11" would put Fassq about 22 under GNU at nine cells, but it measures
169 against 174 (86 against 84 at three cells): about -1.2 a cell, with a
fixed part about +5.5.  The probe's +2 at three cells is measured, so the
bound fits the probe, but its pieces are not supported.  `delq`'s pieces hold:
255 against 211 at nine cells gives a fixed part +5 and +4.3 a cell, against
the plan's +6 and +4.

These bounds include instructions GNU's form does not execute, with no reason
given why no stage removes them:
1. **The MANY count and vector test (6)** in `quo`, `logand`, `funcall`,
   `apply` and `funcall-subr`, and the comparison driver's +4 in `geq`.  GNU's
   freloc call passes the count and the vector unchecked (Fgeq's `cmp $2; jne`
   is its own body's check).  5.3 lists the 6 as a floor without saying why.
   S7 asked only for the count against the minimum, and a null test only
   when the minimum is 0.  As compiled (`setg/setne/test`) it takes 6, where
   two branches would take 4.
2. **`char-table-p`'s ACTIVE_CALL 3.**  S2's word entry would remove them, as
   it did for `vectorp` (`char-table-p` is among S2's names).  No stage takes
   it up.
3. **`window`'s 3 an accessor.**  S13's entries answer a window word from its
   fields (only nil needs the interpreter), so `window-buffer` and
   `window-frame` of the probe's window do not execute these 3.
   `window-top-child` stays on its general entry, and no stage gives a reason.
4. **The context row's `boundp`, `default-boundp`, `default-value` and
   `local-variable-p`.**  The row names ACTIVE_CALL's 3, which S14 removes
   from their plain path (the row says so itself).  What S14 leaves (expected
   -0.1 to +1.9) is not named.
5. **The fixed parts.**  `delq`'s fixed part 6, Fassq's fixed part 8 and
   tortoise 6, and Fassoc's unbound-marker test 2: no stage takes them to
   GNU's form, and no reason is given.
