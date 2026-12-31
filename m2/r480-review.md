# Review of round 480 (wip/r480, 8522462f..90e860e8)

One reviewer, facts only.  Read: the six commits with their patches, m2/r480-log.md, its scratch files
(scratch/r480), the plan's 5.1, 5.6 to 5.10, the entry of round 479 and the summary lines of rounds 471 to
479 in HANDOVER.md at 2b0b0a66, docs/milestones.md.  Run in this session: every figure marked "mine".
Scripts: m2/r480-tools/ (rv_*).  Outputs: scratch/r480/rvw/ (callgrind files kept there are gzipped).
Releases compared: bin/k480a (the control, 8522462f's tree), bin/h480c (eb70c7bf), bin/v480a and bin/h480d
(the head's code), bin/h480a (a02843a6), bin/f480w (the log's W1); GNU's /home/user/emacs/src/emacs under
`ulimit -v 3000000' and `timeout 60'.  No release was built.  A scratch worktree of 90e860e8
(scratch/r480/rv, its own target directory, the gate profile) and a link scratch/r480/emacs to GNU's tree
(the tests' oracle path) were added for question 2 and both removed; the worktree /home/user/emaxx-r480 is
as it was (clean at 90e860e8).

## Verdicts

| Q | | In one line |
|---|---|---|
| 1 Behaviour | PASS | the two accessors are one function of the word; the two hints move blocks only; no program found that tells the head from the control or from GNU |
| 2 The test | PASS | GNU's 20 rows; one mutant is caught by this test alone, the other by it and two older ones; 4 passed plain and verifying |
| 3 Nothing new | PASS | audit: HARD findings 0, no REVIEW row; no state, suppression or assertion change; `cold_path' is stable |
| 4 Two forms | PASS, findings 4 and 5 | 6 readers of the compare, 2 of the subtraction; the compare's extra instructions are executed on nine native probes, on `funcall' outside its bound |
| 5 `delq' | PASS | 121 against 98; the exit `jmp' is gone; +23 = 3 - 1 + 12 + 4 + 1 + 2 + 2 with no instruction left over |
| 6 `window-nil' | PASS, finding 3 | +15 = 9 + 6 + 1 - 1, instruction by instruction; both `movabs' are GNU's too |
| 7 Closing | FAIL | the table and 5.10's figures check; 5.9's "Closing" does not hold as worded (finding 2) |
| 8 Cost | FAIL | `lex-rec' is dearer than the control by more than 2 a unit; the cause is an address, not code (finding 1); startup is under the control |

## Findings

1. **Medium (Q8).  `lex-rec' is over the condition against the control.**  Mine: 43,493.0 on the control
   (three runs 43,493.00, 43,493.62, 43,492.47) and 43,495.9 on the head (43,496.17, 43,496.26, 43,495.36):
   +2.9, every head run above every control run; the log's files (m2/probes/k480a.txt, v480a.txt) give
   +5.5.  All of it and more is `live_small_vector_holding' (+4.99 a unit; the rest of the program -1.8).
   The function's code is the same instructions at another address.  Its calls are the same: 0.164 a unit
   on both (655 and 657 in 4,000 units; 309 and 309 in the run of 2,000).  A call costs 256.0 instructions
   on the control and 285.6 on the head: the walk from the block's start passes 14.8 vectors a call
   against 16.4.  The input that differs is the address asked about, not the heap: read through
   valgrind's gdbserver in the measured environment (rvw/lexrec-args-compare.txt), of the 309 calls 66
   ask the same block and address in both binaries, and the other 243 are the stack scan's second try of
   a word, the word plus lispsym's address (`maybe_values', src/lisp/alloc.rs 3253; mark_memory's second
   mark_maybe_pointer, G/alloc.c 5318-5319), of the same 243 stack words in both: LISPSYM stands at
   0xf31740 in the control and at 0xf31300 in the head (the head's sections end 0x440 lower), so each sum
   is 0x440 lower.  Under valgrind the 243 words all lie in the 4 MiB arenas mapped at
   0xf482000..0x10082000 and the sums fall in the dump image mapped at 0x10088000 (both mapped at the same
   addresses in the two binaries; the images differ in 90 bytes), in its vector blocks, at a mean offset
   of 1,829 bytes on the control and 2,089 on the head.  Run directly under gdb (no valgrind) the two
   binaries make 76 calls each and ask the same block and address at 74 of them.  So the unchanged
   function runs more because of where one static stands, in valgrind's layout of the address space.
   `mapcar-bc', +5.2 by the log's files: mine is -10.8 on the first run and -1.2 over three; three runs of
   one binary in one environment spread 15.4 on the control (33,499.47, 33,484.06, 33,498.37) and 6.5 on
   the head (33,488.68, 33,494.57, 33,495.17); by function the differences are num_bigint's `rem', the
   host allocator and a `HashMap<String, i64, RandomState>' insert, and the functions whose names hold
   `delq' or `window' cost 0.000 a unit on both.
2. **Medium (Q7).  5.9's "Closing" does not hold as worded.**  (a) S24 has not landed: round 476 built
   two forms, landed neither and recorded the 4 as a trade by name (HANDOVER.md at 2b0b0a66, round 476;
   the plan, "S24's result"); S20 to S23, S25 and S26 landed.  (b) On `funcall', 4.5 over its bound,
   bin/v480a executes in `direct_native_funcall' the compare's form of `plain_native_funcall''s
   VECTORLIKEP with the address made apart: ba2052 `mov %r13d,%eax', ba2055 `and $0x7,%eax', ba2058 `nopl'
   (a pad), ba2060 `cmp $0x5,%eax', ba2063 `jne', ba2076 `add $-5,%r13'; bin/h480a, the round's own build
   of lisp.h's form, executes `add; test $0x7,%r13b; je' there, 55 instructions for 58, and one pad more in
   run_verified: `funcall' 340.14 to 338.17 (mine).  The plan nets these inside F8, a credit; no name
   holds them, and deviation 7 cannot (5.10's own "What does not hold": the check of round 470 does not
   cover a test whose difference is the object's address).  5.10 says of `funcall' "unchanged" and "had
   none".  A form for that reader alone, as 0c273f67 made for two readers, was not built.  (c) Two names
   in 5.10's table are the round's own and not yet the landing side's: W4 under "LLVM's code of GNU's
   form, shown" (1), and the Option test as an exception of D44 (finding 3).
3. **Medium (Q6, Q7).  D44 is not an item that removes anything.**  5.10 classes "the selected window's
   Option test" "(c) D44" and lists it among exceptions of which "each is removed with its item".
   docs/milestones.md 525 has D44 under "Accepted: closed as documented (25 items)", "Exit test: none",
   as "Interpreter state behind Option costs a test and branch per field access (kept)".  The name and
   its count 6 are recorded (HANDOVER.md, round 463, "recorded by name as a deviation"; the plan from
   5.10 on); no open item is recorded as removing it.
4. **Low (Q4).  The doc comment of `untag_vectorlike' (src/lisp/types.rs 2921-2928).**  "The readers that
   take it are named below": nothing below names them (`buffer_ref' is 240 lines above, the other is in
   window.rs).  "With every reader of `vectorlike_header' on it, re_match_2_internal, run_verified and
   arith_driver were dearer on their probes": no one build was measured so.  bin/f480w (every reader) ran
   the native probes alone (arith_driver 70 to 74 on `quo', mine); string-match, mapcar-bc and apply-11
   were measured on bin/h480a, where `is_bignum' and `marker_ref' keep the compare and arith_driver is
   the control's (70, 2,242 bytes).  f480w's re_match_2_internal and run_verified have h480a's sizes.
5. **Low (Q4).  Of the three functions, run_verified's increase is padding alone.**  Mine, the control
   against bin/h480a by instruction: on mapcar-bc its executed instructions are the control's and one
   `nopl' an element (7ecf1b in h480a, after the padded `mov 0xc08(%rax),%rdx'): 12,400 to 12,500; on
   apply-11 that `nopl' and an `xchg %ax,%ax' (7ecdfe): 151 to 153.  No tag test is on either path.  The
   function is 22 bytes shorter in h480a and starts 0x160 higher, a multiple of 32, so the pads come from
   its own code's length, not from where it stands.  re_match_2_internal (string-match, 1,106 to 1,125,
   192 bytes longer): its two executed tag tests are 7 cheaper (`mov; and; cmp' to `lea; test', three and
   four times a unit) and spills, moves and executed pads elsewhere in it are 26 dearer: its own code.
   arith_driver (`quo' on f480w, 70 to 74, 35 bytes longer): the tag test 1 cheaper, two header constants
   made and stored at its head 3, a pad 1, a `movabs' for the range test 1: its own code.
6. **Low (Q7).  Where 5.10's figures were measured.**  5.10 says "the head 0c273f67's release
   (bin/h480d)"; the runs are bin/v480a's (np-v480a.txt).  The two executables are the same file byte for
   byte; their images differ in 327 bytes.  bin/h480d/build.log names eb70c7bf with 2 files differing: it
   was built before 0c273f67 was committed.  That its sources are 0c273f67's rests on times:
   target/release/emaxx is bin/h480d/emaxx byte for byte, the library's compile was invoked at 09:58:26,
   types.rs was last written at 09:58:20 and window.rs at 09:17:50, and the tree is clean at the head.
7. **Low (Q7).  `purecopy''s bound.**  5.10 states 13.5 (3, A3.6's 10, 0.5).  5.7's sentence is "until
   A3.6, `point' +6 and `purecopy' +10"; 5.8 reads `point''s as the whole bound (6.5), which read the
   same way makes `purecopy''s 10.5.  The excess is +9.0: within either.
8. **Outside the round, one line.**  The walk that finding 1 moves is one GNU does not make: for the
   second try mark_maybe_pointer returns before live_small_vector_holding (`if (symbol_only) return;',
   G/alloc.c 5245-5248), where `maybe_values' calls `find' and keeps a symbol afterwards (alloc.rs
   3253-3254, commit 25d2e006 of 20 December).

## 1. Behaviour: PASS

- **The two accessors.**  TAG_MASK is 7 and TAG_VECTORLIKE 5 (types.rs 1607, 1612).  For a word x,
  `x & 7 == 5' holds exactly when x is 5 modulo 8; 2^64 is a multiple of 8, so the wrapping difference
  x - 5 is 0 modulo 8 exactly then, which is `(x - 5) & 7 == 0'.  Both answer `x.wrapping_sub (5)' as
  the address when the test holds and `None' otherwise; `then_some' evaluates a wrapping subtraction,
  which has no effect and cannot trap under the gate profile's overflow checks.  By machine
  (rv_tagforms.rs, the two bodies copied, rustc 1.100.0 -O): "same on 176160768 words, 22015802 of them
  vectorlike" (every word below 2^24, within 2^24 of 2^64, 2^63 and 2^32, the eight tags over 2^20 high
  parts, 2^26 generated words).
- **The two readers** take the header pointer and nothing else of the old form: `WindowRef::from_value'
  (src/lisp/primitives/window.rs 282) and `Value::buffer_ref' (types.rs 2687) each pass it to `header_is'.
- **`cold_path'.**  The two added lines are `std::hint::cold_path ();' inside the two error arms of
  `delq_body' (collections.rs 250, 255).  bin/k480a against bin/h480c, .text byte for byte
  (rv_textdiff.py): "373 differing bytes in 2 functions", 232 in `direct_native_delq' and 141 in
  `collections::delq', the sizes equal.  The entry's executed instructions, control against head
  (rvw/delq-kv-insdiff.txt): the same but registers renamed and the exit `jmp' gone.
- **`git diff 8522462f eb70c7bf -- src'** is collections.rs alone: the two lines and six comment lines;
  types.rs at eb70c7bf is the base's file (`git diff --quiet').
- **Programs.**  The new test's program prints the same 20 rows on GNU, k480a, h480c, v480a and h480d
  (status 0, nothing on stderr).  rv_behaviour.el (six one-argument window readers and predicates over 46
  objects of every tag, windows live, internal and deleted, a window showing a killed buffer; `delq' of 7
  elements over 15 proper, dotted and circular lists and non-lists; native, byte-compiled and interpreted
  callers): 423 lines, the same on GNU, the control and the head.  No program was found on which the
  head answers otherwise.

## 2. The test (d23b0bd0): PASS

- The test compares both editors' output, stderr and status at run time (`assert_same', tests/cli_parity.rs
  757; the oracle is GNU's binary).  On GNU by hand: status 0, 20 rows, stderr empty; the rows are the
  log's guard/gnu.out byte for byte.
- **What it guards that the earlier tests do not.**  A quit pending when native code calls `delq' with a
  dotted list, a circular list or a non-list, plain and under `inhibit-quit', with the quit flag after
  the call and the list as left: which of the quit and Fdelq's own signal comes first.  The earlier
  tests have the errors without a quit (5087, 5244) and the quit on proper lists only (5244's rows of 3
  and 100 elements; 7830's of 2 and 3).
- **Mutants** (the scratch copy, gate profile, `cargo test --test cli_parity delq'; rvw/mutant-*.diff,
  t-mutant-*.txt).  A, CHECK_LIST_END's error naming the tail instead of the list: 1 passed, 3 failed
  (this test, 5087's and 5244's).  B, the walk's maybe_quit not made when the tail is neither a cons nor
  nil, so a dotted list's wrong_type_argument comes before a pending quit: 3 passed, 1 failed, this test
  alone, rows 3 to 5 (`(1 2 . 3)': the native caller answers `(caught (wrong-type-argument ...)) t'
  where GNU's answers `(quit (quit)) nil').  Not tried: a mutant with no quit test at all (7830's rows
  would be expected to catch it too), one signalling another condition for a circle.
- **An assertion that cannot fail:** none found.  The one assertion is the comparison with GNU; GNU's run
  is not an error (20 rows, status 0), and the program signals if a caller is not of the kind it names.
- **On the head:** 4 passed, 0 failed, plain (55.78 s) and under EMAXX_GC_VERIFY=1 (53.87 s)
  (rvw/t-head-plain.txt, t-head-verify.txt; the filter `delq', RUST_TEST_THREADS=1).

## 3. Nothing new: PASS

- Added lines of the code diff (rvw/code.diff, everything but docs/) matching `static', `thread_local',
  cache, table, OnceLock, HashMap, `#[allow', `#[expect', `cfg_attr', `unsafe': none.  Removed lines:
  five, two comments and the two `vectorlike_header ()?' calls replaced, one comment line extended.
  tests/cli_parity.rs: 105 lines added, none removed.
- The six commits touch docs/plans/d4-native-subrs.md, collections.rs, window.rs, types.rs and
  tests/cli_parity.rs; nothing under .github/, not tools/round_audit.py, HANDOVER.md or
  docs/milestones.md.  Each commit is Ray|Ray.
- `python3 tools/round_audit.py --base 8522462f' prints "HARD findings: 0" and "summary: 1 - 138 changed
  lines; tests +1/-0; assertions +1/-0", no REVIEW row, exit 0.
- `std::hint::cold_path' compiles on rustc 1.100.0 (0ef1bc386 2026-11-09) with no feature attribute
  (rv_tagforms.rs calls it); the tree has no `#![feature'; the base already calls it six times.
- `untag_vectorlike' is a second spelling of one test, not a path beside another: question 4.

## 4. Two forms of one test: PASS (facts), findings 4 and 5

- **Readers.**  `vectorlike_header' (mask and compare): six, `is_bignum' (types.rs 2662),
  `symbol_with_pos_ref' (2671), `marker_ref' (2857), `plain_native_funcall' (runtime.rs 4939),
  `apply_padded_count' (5494), `ascii_slot' (char_tables.rs 47).  `untag_vectorlike' (subtract and
  test): two, `WindowRef::from_value' (window.rs 282; itself named at 74 places in src) and
  `Value::buffer_ref' (types.rs 2687).  Fifteen more places write the compare out without either
  (`& TAG_MASK != TAG_VECTORLIKE').
- **`buffer_ref''s one reader** is `WindowRef::leaf_buffer' (window.rs 993), "WINDOW_LEAF_P (w) ?
  w->contents : Qnil", called by the native entry (runtime.rs 3739) and the subr's arm (display.rs 7700):
  as the comment says.
- **The compare's extra instructions executed on native probes, bin/v480a** (rv_tagscan.py over the kept
  files, and bin/h480a by instruction, rvw/q4-native-vh-ins.txt; "h480a" is the count that build gives):

  | Probe | Function, addresses | h480a (mine) | The probe against 5.7 |
  |---|---|---|---|
  | `funcall' | direct_native_funcall ba2052 `mov', ba2055 `and', ba2058 pad, ba2060 `cmp', ba2063, ba2076 `add' | 340.14 to 338.17 | over by 4.5: outside the bound, in no name (finding 2) |
  | `funcall-subr', `funcall-native' | the same instructions | 189.14 to 186.17, 187.13 to 182.06 | 21 under GNU's |
  | `apply' | native_subr_0908 ba298d-ba2996, ba29a4 (the dispatch); ba27c6-ba27ce (apply_padded_count) | 551.14 to 548.15 | +5.0 of 18.5: within |
  | `mapcar' | invoke_native_mapcar bbc875-bbc883, bbc889, ten times | 4,634.68 to 4,623.59 | under GNU's |
  | `maphash' | native_subr_1226 bb3110-bb3119, bb311f, ten times | 3,066.11 to 3,026.14 | under GNU's |
  | `assoc' | direct_native_assoc bb1ac3 `mov %rsi,%rax' (the tag kept for symbol_with_pos_ref), pad bb1b3d | 168.10 to 166.11 | -0.0: within |
  | `symbol-name', `plist' | native_subr_1313 bb6480, native_subr_1314 bb6500, `mov %rdi,%rax' | 60.15 to 59.14, 60.11 to 59.12 | +1.0 each, the whole excess, inside the 3 |
  | `quo' | arith_driver b48c9d-b48ca7, native_subr_1277 bb4cef-bb4cf9 (`is_bignum', `marker_ref') | f480w: 166.10 to 171.16 | over by 3.5; lisp.h's form built and dearer |

  `ascii_slot' is on no native probe's path scanned.  `delq''s `mov; and; cmp' (bb18af, three times) is
  `lisp_eq''s `is_vectorlike', whose difference nothing uses: not a reader of the accessor.
- **What a02843a6 made cheaper**, the log's table against mine on bin/h480a: the nine rows above agree
  within 0.1; `window' and `window-nil' I did not run on h480a; upcase-unibyte -55.8, killall -18.6 and
  startup -27,570 are the log's files' (m2/probes/b480a.txt, h480a.txt; scratch/r480/startup.txt), read
  and recomputed, not run again.  "123 functions change size" is the count by demangled name (155
  symbols; nm -S, k480a against h480a).
- **The three dearer functions**: finding 5.

## 5. `delq': PASS

- bin/v480a, `direct_native_delq' (rvw/delq-v480a-ins.txt): 121.00 an iteration over 84 instructions;
  Fdelq 98.00 over 69 (rvw/delq-gnu0a-ins.txt).  The answer's exit is bb17db `nopl', bb17e0 `test
  %r13,%r13', bb17e3 `jne', bb17e9 `mov 0x8(%rsp),%rax' and the return block in line (bb17ee-bb17fc).  The
  only `jmp' executed is bb1840, the setup's into the loop, which Fdelq has too (1ffe71).  The control
  executes 122, with `jmp bb1def' at bb1dd5.
- **The account**, mine, group by group (Emaxx, GNU, difference): frame 15, 16, -1 (GNU's `endbr64');
  ACTIVE_CALL 4, 0, +4 (`mov %fs', `test', `je' and the `nopw' bb17b7); the first consp test 3, 3; the
  setup 18, 14, +4 (the interpreter and the environment each loaded and spilled, bb1800-bb180c); three
  cells 48, 36, +12 (`cmpl $0x5; je; mov; and; cmp; jne' against `cmpb; je', a cell); two steps 10, 10;
  the quit check 9, 8, +1; the regrow 10, 8, +2; the exit 4, 3, +1 (the `nopl' bb17db).  121 and 98; +23.
- **The names**: the bound 3 and credit -1; "lisp_eq tests the tags before the flag" 12 and
  "direct_native_delq keeps the interpreter in a stack slot" 1 (5.8, "recorded already, standing"); "the
  interpreter of a body whose DEFUN reads no thread state" 4 (5.8's deviation 2, "D3 4"); "LLVM's code of
  GNU's form, shown" 2 (deviation 7, "D6 2"); "the jump-erratum padding" 2 (5.9; each pad stands before
  a fused `test; jcc' that would cross or end on a 32-byte boundary: bb17c0, bb17e0).  3 - 1 + 12 + 4 +
  1 + 2 + 2 = 23.  Each is adopted by 5.9 with that count; no executed instruction is left over.
- **Measured** (mine): the control 176.12, the head 175.16, GNU 151.02; the loops 51.12, 51.14, 50.03.

## 6. `window-nil' and `window': PASS, finding 3

- bin/v480a (rvw/wnil-v480a-ins.txt) against GNU (rvw/wnil-gnu0a-ins.txt), executed an iteration:
  native_subr_0309 22 against Fwindow_buffer 17; 0317 12 against Fwindow_frame 7; 0306 22 against
  Fwindow_top_child 17: 56 against 41.
  - **The bound 9.**  In each entry `mov %fs:', `test', `je', `mov (%rax),%rax' twice (b90377-b90388,
    b907fe-b9080f, b90167-b90178) against `endbr64' and `lea -0x5(%rax),%rdx' (c4ec0, c4f3f; c55a0, c55f7;
    c5e60, c5eef): 5 against 2, three times.
  - **The Option test 6.**  `test; jne' (b90392, b90395; b90819, b9081c) and `test; je' (b90182, b90185)
    of the word read at 0x10f0; GNU reads selected_window and tests nothing.
  - **The size word +1.**  b9035f `mov -0x5(%rdx),%rsi', b90363 `and %rcx,%rsi' against c4f19 `and
    -0x5(%rax),%rdx'.
  - **GNU's `jmp' -1.**  c4f43 `jmp c4ef9'; Emaxx's b90395 is the branch.  (`window-top-child' has a
    `jmp' on both sides, b9018b and c5ef7.)
  - Everything else pairs one for one; the tag tests are `lea; test; je' (b90355-b9035a, b9015c-b90162)
    against `lea; and; jne'; no pad is executed.  9 + 6 + 1 - 1 = 15.
- **The two constants.**  c4f0f `movabs $0x400000003f000000,%rdx' in Fwindow_buffer and c5ebc `movabs
  $0x400000000b000000,%rsi' in Fwindow_top_child are each executed once an iteration on this path, as
  the log says; Emaxx's are b90320 and b9018d, and each side makes its second constant with one
  instruction (`add' b90366 against `movabs' c4f05; `lea' b90197 against `movabs' c5eae).
- **The control** (rvw/wnil-k480a-ins.txt): 25, 23 and 12, two compare-form tests and two pads (`xchg'
  b9059e, `nop' b905bf): 5.10's +19.
- **Is the Option test recorded as a deviation with its count and the item that removes it?**  By name
  and count, yes (5.10's W2, 6; HANDOVER.md round 463).  The item, no: finding 3.
- **Is the +1 shown as 5.9 requires?**  The form in the tree is lisp.h's (`VectorTag::typep',
  alloc/vectors.rs 215, is PSEUDOVECTOR_TYPEP, G/lisp.h 1827-1833; `untag_vectorlike' is TAGGEDP and
  XUNTAG, 396-399, 787-788) and the head's release is its measure, which is 5.8's sense of "shown".  No
  other form was built for it.
- **Measured** (mine): `window-nil' 141.13, 137.18, 121.02 (control, head, GNU); `window' 148.17, 140.08,
  144.02.  Excess at the head +15.05 and -5.06.

## 7. The closing table and 5.10: the figures PASS, "Closing" FAIL

- **Recomputed** from the log's files (closing.py v480a b480a gnu0a; rvw/closing-from-log-files.txt): the
  log's table line for line, 5 over and 38 within; it is closing-head.txt byte for byte.
- **Measured again** (mine; rvw/closing-own.txt): all 43 on the head, within 0.10 of the log's figures;
  17 on GNU, within 0.02.  The five over: `delq' +23.03 (over 19.53), `window-nil' +15.05 (5.55),
  `funcall' +23.00 (4.50), `quo' +7.00 (3.50), `point' +9.02 (0.52).  Twelve others within: `apply' +4.99,
  `purecopy' +9.02, `current-buffer' +3.00, `symbol-name' +1.01, `plist' +0.96, `assoc' -0.04, `window'
  -5.06, `member' -14.02, `funcall-subr' -20.99, `maphash' -123.01, `mapcar' -1,144.09, the loop 0.00.
  `funcall''s three functions are round 479's counts (58, 119, 106).
- **5.10's figures** checked against the log and the runs: the forms' table (A to D; f480a to f480e were
  not run again); 121 against 98; 23, 12, 25 and 22, 12, 22; +19 and +15; the twelve cheaper native probes
  of the form not landed (nine run again); the three dearer probes (run again: string-match 2,564.61 to
  2,583.53, mapcar-bc 33,501.53 to 33,599.80, apply-11 1,256.65 to 1,258.65); the 38 excesses; "no probe
  dearer than at 1049dc3b beyond the runs' 0.1" (mine: six probes 0.05 to 0.09 above 5.1's one-decimal
  figures, none more); D44's site counts were not counted again.  Not exact: findings 3, 6 and 7.
- **5.1's correction** holds: tools/perf/probes/native-mapcar.el has `(make-list 10 'foo)', at 1049dc3b
  too.
- **Does 5.9's "Closing" hold at this head?**  No, as worded.  What holds: S20 to S23, S25 and S26
  landed; 38 of 43 probes are within 5.7's bound; each of the five over it is over by amounts whose
  named pieces sum to its excess (`delq' and `window-nil' checked here by instruction; `funcall', `quo'
  and `point' are earlier rounds' records, their code unchanged by this round); `delq' and `window-nil'
  execute no piece that the plan's classes call unshown.  What is missing: finding 2's (a), (b) and (c).

## 8. The cost against the control: FAIL on `lex-rec', the rest PASS

- **Probes** (mine; rv_probes.sh, the control and the head with labels and work directories of one
  length; rvw/probes-kv.txt), the head less the control: native-funcall +0.02, native-apply +0.02,
  native-mapcar -0.04, native-mapcar-nat +0.06, native-maphash-nat +0.05, native-apply-nat -0.02,
  mapcar-bc -10.79, interp-ignore +0.05, **lex-rec +3.17**, dyn-rec +0.63, apply-11 -0.06, callint
  -1,113.22, callint-p -6.21, string-match +0.03, killall +0.16, replace-match +0.77, upcase-unibyte
  +0.28.  The log's files (k480a.txt, v480a.txt): lex-rec +5.5 and mapcar-bc +5.2, the rest within 1.1.
- **Startup** (mine, four runs each, alternating): the control 111,490,037 to 111,493,350, mean
  111,491,537; the head 111,486,122 to 111,489,824, mean 111,488,262: 3,275 under, every head run under
  every control run.
- **`lex-rec' and `mapcar-bc'**: finding 1.
- The log's statement about bin/b480a: the control's startup is 14,657 over it by the log's
  startup.txt (111,473,520 against 111,458,863), recomputed; not run again.

## Not checked

- The full gate, clippy and rustfmt (not run); the library's tests.
- bin/f480a to f480e (the `delq' forms A to D) and bin/x480a: not run; their rows are the log's.
- `window' and `window-nil' on bin/h480a; probes.sh on bin/f480w (the log has none either).
- Whether lex-rec's difference appears in a native run's instruction count: only the function's inputs
  were compared outside valgrind (74 of 76 calls the same), not counts.
- That bin/h480d was built from 0c273f67's sources is shown by file times and a clean tree, not by a
  build of the commit.
- A mutant without any quit test, and one with the wrong condition for a circular list.
- 5.10's counts of `selected_window' readers and writers (136 sites, three writers).
