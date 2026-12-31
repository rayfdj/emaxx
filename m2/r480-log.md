# Round 480: D4's closing work: `delq''s D7 `jmp', `window-nil''s account, the closing table, the plan's record

Implementer's design log.  Worktree /home/user/emaxx-r480, branch
wip/r480, base 8522462f (round 479's code is f2de64d2's; the base
release bin/b480a is its clean build).  `rt' is
src/lisp/native_comp/runtime.rs, `G/' GNU's src/ (emacs-mirror
636f166c); addresses are bin/b480a/emaxx's and /home/user/emacs/src/emacs's.

## 0. What was read

common480.txt and r480.txt in full; AGENTS.md; the plan
(docs/plans/d4-native-subrs.md) 5.1, 5.6, 5.7, 5.8 (every probe's
pieces, the stages, S24's and S25's results, "The (b) pieces", "The (c)
pieces", "After S20 onward") and 5.9; HANDOVER.md's summary lines of
rounds 460 to 478 and its entries of rounds 463, 467 and 474 (the base
has no entry of round 479: its record is m2/r479-log.md, sections 9 to
11, and m2/r479-review.md, section 6, both read); m2/r470-review.md's
tag check (scratch/r470rev/tag/t.rs and t.s).

The gate of round 479 was running (val/r479a/gate-nonroot.log): until
its `PASS primitives' line nothing was built and no valgrind run; the
sections 1 and 2 below start from `objdump -d' of the two binaries.

## 1. `window-nil': the three entries against GNU's, instruction by instruction

The probe (tools/perf/probes/native-window-nil.el) calls
`window-buffer', `window-frame' and `window-top-child' of nil, the
selected window, a leaf showing a buffer.  GNU (G/window.c): Fwindow_buffer
(642-650) is decode_any_window (246-257: `if (NILP (window)) return
XWINDOW (selected_window)') and `WINDOW_LEAF_P (w) ? w->contents :
Qnil' (window.h 606: BUFFERP); Fwindow_frame (339-345) is
decode_valid_window (259-270, the same first line) and `->frame';
Fwindow_top_child (685-695) is decode_valid_window and
`WINDOW_VERTICAL_COMBINATION_P (w) ? w->contents : Qnil' (window.h
610, 618: WINDOWP of the contents and `!w->horizontal').  GCC puts each
decode in line.  Emaxx: `direct_native_window_buffer' (rt 3723),
`direct_native_window_frame' (3746), `direct_native_window_top_child'
(3758), in line in the generated entries native_subr_0309, 0317 and
0306; nil is `native_selected_window' (rt 3793: `with_active' and
`Interpreter::selected_window', src/lisp/eval/runtime.rs 782).

Executed an iteration, by `objdump -d' of both binaries (the base's
counts are the review's and round 479's: 25, 23 and 12 against 17, 17
and 7; 60 against 41, +19, the measured +19.0).

### `window-buffer' (native_subr_0309, 23) against Fwindow_buffer (17): +6

| Emaxx (b480a) | GNU | Size | Class |
|---|---|---|---|
| b905c0 `movabs $0x400000003f000000,%rcx' (the header's mask, at the entry's head) | c4f0f `movabs $0x400000003f000000,%rdx' (the same constant, lisp.h 1832) | 0 | GNU executes it too on this path |
| b905ca `test %rdi,%rdi', b905cd `je' (NILP) | c4ec4, c4ec7 | 0 | |
| b90621 `mov %fs:,%rax', b9062a `test', b9062d `je' (ACTIVE_CALL), b9062f `mov (%rax),%rax' (the record's interpreter), b90632 `mov (%rax),%rax' (the shell's state) (5) | c4ec0 `endbr64', c4f3f `lea -0x5(%rax),%rdx' (XWINDOW's untag) (2) | +3 | the bound |
| b90635 `mov 0x10f0(%rax),%rdi' (selected_window) | c4f38 `mov selected_window(%rip),%rax' | 0 | |
| b90640 `test %rdi,%rdi', b90643 `jne b905f8' | none | +2 | "the selected window's Option test" |
| (b90643's branch is the jump to the join) | c4f43 `jmp c4ef9' (to the join) | -1 | credit |
| b905f8 `mov 0x50(%rdi),%rdx' (w->contents) | c4ef9 `mov 0x50(%rdx),%rax' | 0 | |
| b905fc `mov %edx,%eax', b905fe `and $0x7,%eax', b90601 `cmp $0x5,%eax', b90604 `jne' (VECTORLIKEP) | c4efd `lea -0x5(%rax),%edx', c4f00 `and $0x7,%edx', c4f03 `jne' (lisp.h 396-400) | +1 | the tag test's form (section 3) |
| b90606 `mov -0x5(%rdx),%rsi', b9060a `and %rcx,%rsi' (the size word, then the mask) | c4f19 `and -0x5(%rax),%rdx' | +1 | the header's load apart from its mask (section 3) |
| b9060d `add $0xffffffffce000000,%rcx' (PVEC_BUFFER's code made from the mask) | c4f05 `movabs $0x400000000d000000,%rcx' | 0 | |
| b90614 `xor %eax,%eax', b90616 `cmp %rcx,%rsi', b90619 `cmove %rdx,%rax', b9061d `ret' | c4f20 `mov $0x0,%edx', c4f1d `cmp', c4f25 `cmovne', c4f29 `ret' | 0 | |

Sum: 3 + 2 - 1 + 1 + 1 = +6.

### `window-frame' (native_subr_0317, 12) against Fwindow_frame (7): +5

| Emaxx | GNU | Size | Class |
|---|---|---|---|
| b90a60 `test %rdi,%rdi', b90a63 `je' | c55a4, c55a7 | 0 | |
| b90aab `mov %fs:,%rax', b90ab4 `test', b90ab7 `je', b90ab9 `mov (%rax),%rax', b90abc `mov (%rax),%rax' (5) | c55a0 `endbr64', c55f7 `lea -0x5(%rax),%rdx' (2) | +3 | the bound |
| b90abf `mov 0x10f0(%rax),%rax' | c55f0 `mov selected_window(%rip),%rax' | 0 | |
| b90ac6 `test %rax,%rax', b90ac9 `jne b90aa6' | none | +2 | "the selected window's Option test" |
| b90aa6 `mov 0x8(%rax),%rax', b90aaa `ret' | c55fb `mov 0x8(%rdx),%rax', c55ff `ret' | 0 | |

Sum: 3 + 2 = +5.

### `window-top-child' (native_subr_0306, 25) against Fwindow_top_child (17): +8

| Emaxx | GNU | Size | Class |
|---|---|---|---|
| b903a0 `movabs $0x400000000b000000,%rax' (PVEC_WINDOW's code, at the entry's head) | c5ebc `movabs $0x400000000b000000,%rsi' (the same constant) | 0 | GNU executes it too on this path |
| b903aa `test %rdi,%rdi', b903ad `je' | c5e64, c5e67 | 0 | |
| b90416 `mov %fs:,%rcx', b90420 `test', b90423 `je', b90425 `mov (%rcx),%rcx', b90428 `mov (%rcx),%rcx' (5) | c5e60 `endbr64', c5eef `lea -0x5(%rax),%rdx' (2) | +3 | the bound |
| b9041f `nop' (before b90420's `test; je', which would cross a 32-byte boundary) | none | +1 | "the jump-erratum padding" |
| b9042b `mov 0x10f0(%rcx),%rcx' | c5ee8 `mov selected_window(%rip),%rax' | 0 | |
| b90432 `test %rcx,%rcx', b90435 `je' | none | +2 | "the selected window's Option test" |
| b90437 `mov 0x50(%rcx),%rdx', b9043b `jmp b903e9' | c5ef3 `mov 0x50(%rdx),%rax', c5ef7 `jmp c5ea6' | 0 | |
| b903e9 `mov %edx,%esi', b903eb `and $0x7,%esi', b903ee `cmp $0x5,%esi', b903f1 `jne' | c5ea6 `lea -0x5(%rax),%ecx', c5ea9 `and $0x7,%ecx', c5eac `jne' | +1 | the tag test's form (section 3) |
| b903f3 `lea 0x34000000(%rax),%rsi' (the mask made from the code), b903fa `and -0x5(%rdx),%rsi', b90400 `cmp %rax,%rsi', b90403 `jne' | c5eae `movabs $0x400000003f000000,%rcx', c5eb8 `and -0x5(%rax),%rcx', c5ec6 `cmp %rsi,%rcx', c5ec9 `je' | 0 | |
| b903fe `xchg %ax,%ax' (before b90400's `cmp; jne') | none | +1 | "the jump-erratum padding" |
| b90413 `xor %eax,%eax', b90415 `ret' | c5ecb `xor %eax,%eax', c5ecd `ret' | 0 | |

Sum: 3 + 1 + 2 + 1 + 1 = +8.

6 + 5 + 8 = +19, the measured excess (section 5's table).

### The classes

- The bound (9): ACTIVE_CALL's load, `test' and `je' and the
  interpreter's two loads, 5, against GNU's `endbr64' and XWINDOW's
  `lea', 2, in each entry.
- "The selected window's Option test" (round 463's name; 6): `test;
  jne' (`je' in `window-top-child') of the word read from the state at
  0x10f0, in each entry.  It is what the code executes: the three
  addresses above, the test LLVM makes of `native_selected_window''s
  `Option' (rt 3793; `None' is `invoke_unary_subr', the subr's own
  call).  D44's facts are in section 4.
- The two `movabs' (b903a0, b905c0): each is the constant GNU's code
  loads on this path too (c5ebc, c4f0f), LLVM's at the entry's head and
  GCC's inside the header test; no excess.  LLVM makes the second
  constant of each test from the first (`lea' b903f3, `add' b9060d)
  where GCC loads a second `movabs' (c5eae, c4f05): one instruction
  each side.  On no path of either entry does Emaxx load a constant
  GNU does not: a window's path loads one where GNU loads four.
  What round 463 netted as "the hoisted `movabs' against GNU's `jmp'
  to the join" in `window-buffer' is, paired by operation, the size
  word's `mov' apart from its `and' (b90606, +1) against GNU's `jmp'
  c4f43 (-1); in `window-top-child' nothing is netted (LLVM's `and'
  reads the word from memory, b903fa).
- The tag tests (2) and the header's load (1): section 3.
- The pads (2): b9041f and b903fe, both before a fused `test; je' or
  `cmp; jne' that would otherwise cross or end on a 32-byte boundary
  (.cargo/config.toml's `-x86-branches-within-32B-boundaries');
  5.9's "the jump-erratum padding".

## 4. "The selected window's Option test": what D44 will need

Not changed here (docs/milestones.md, D44: "Interpreter state behind
Option costs a test and branch per field access (kept)").

- The field: `selected_window: Option<primitives::WindowRef>' of the
  interpreter's state (src/lisp/eval.rs 7857; in b480a at 0x10f0 of
  the state the shell points to).  GNU's is the Lisp word
  `selected_window' (G/window.c 84; a global, 8dd228), never tested:
  decode_any_window reads `XWINDOW (selected_window)' (251).
- Its readers (grep of src/, comment lines left out):
  `Interpreter::selected_window()' (src/lisp/eval/runtime.rs 782, the
  `Option' itself) at 18 call sites in 7 files, the native entries'
  `native_selected_window' (rt 3793) among them;
  `selected_window_ref()' (runtime.rs 772: `None => panic!("no window
  is selected")') at 80 call sites in 12 files;
  `selected_window_value()' (runtime.rs 786, through `_ref') at 31;
  the field read directly at 7 more places (eval.rs 6901; runtime.rs
  762, 886, 1096, 1292, 1937, 2088) and by the collector's three root
  sites (eval.rs 4954, 5964, 7217).  35 of the 129 accessor calls are
  in tests.
- Its writers: `set_selected_window' (runtime.rs 792) from 10 call
  sites, 7 with `Some' and 3 with a frame's own `Option'
  (src/lisp/primitives/dispatch/display.rs 7573, set-window-
  configuration; runtime.rs 2404 and 2483, the configuration's
  restore), and `init_window_once_for_pdumper'
  (src/lisp/eval/terminal.rs 1131, 1139).
- A state in which no window is selected exists, twice: from the
  interpreter's construction (eval.rs 8432, `selected_window: None')
  to its `init_window_once_for_pdumper' (called at eval.rs 8640 and
  src/lisp/eval/image_install.rs 185, after each image's load); and
  inside that function from terminal.rs 1131 (`self.selected_window =
  None', window.c 8519's reset) until `make_initial_frame' selects the
  root window it has made (terminal.rs 1224), `make_leaf_window'
  (1217) running between with none selected.  A frame's own
  `selected_window' is `None' from its `FrameState''s construction
  (terminal.rs 1168; eval.rs 6404) until that selection, which is why
  the three writers above pass an `Option'.  No native code runs in
  either state (no Lisp does: the frame is made by Rust code alone),
  so the entries' `None' arm (`invoke_unary_subr', the subr's own
  call, which panics in `selected_window_ref') is not reached by any
  test; GNU has the same window of time (selected_window is Qnil from
  init_window_once_for_pdumper's reset, G/window.c 8519, through
  make_initial_frame, 8538, to `old_selected_window = selected_window
  = f->selected_window', 8545; its comment at 8523-8526 says
  make_initial_frame must not read it then) and reads the word
  untested.
- For D44: the test goes when the field is the word GNU holds (nil
  before the first frame, then a window) and the readers take XWINDOW
  of it as decode_any_window does; the 18 + 80 + 31 + 7 reader sites
  and the 3 `Option'-passing writers are what changes.

## 2. `delq': D7's `jmp'

### 2.1 Why the entry has it (bin/b480a, `direct_native_delq', bb1a40-bb1c5e)

The exit an iteration executes: bb1a7b `nopl' (D7's pad), bb1a80 `test
%r15,%r15' (CHECK_LIST_END's NILP of the tail), bb1a83 `je bb1c30',
bb1c30 `mov 0x8(%rsp),%rax' (LIST from its slot), bb1c35 `jmp bb1c4f',
then the return block bb1c4f (`add $0x38,%rsp', six pops, `ret').
Fdelq's is `mov; test; jne' and the same return block (G/fns.c 2102,
2103): CHECK_LIST_END's wrong_type_argument is `_Noreturn' (lisp.h's
AVOID), so GCC lays the signal out of the path.  LLVM's layout:

    bb1a80  test %r15,%r15 ; je bb1c30
    bb1a89  wrong_type_argument ("listp", LIST)     ; jmp bb1c45
    ...     the walk
    bb1c30  mov 0x8(%rsp),%rax ; jmp bb1c4f         <- the answer
    bb1c37  circular_list (the tortoise)
    bb1c45  remember_active_helper_error ; xor %eax,%eax
    bb1c4f  add $0x38,%rsp ; pop x6 ; ret

Three facts make it, each read from the binary:

1. One return block.  `delq_body' in line gives the entry six saved
   registers and a 0x38 frame, a return block of eight instructions.
   LLVM copies a short return block into each path that reaches it and
   leaves a long one shared.  `direct_native_assoc' (bb1d40), the same
   source shape (`invoke_direct_subr' of a closure, rt 4577-4594), has
   its walks out of line, no saved register, and its return block
   `mov %rdx,%rax; pop %rcx; ret' twice: bb1de4 after the answer's
   `test $0x1,%al; jne', which falls through, and bb1df8 after
   `remember_active_helper_error'.  Every general entry is so
   (native_subr_1178, bb1ca9 and bb1cbd).  What differs in the source
   is only what is in line: `assoc''s first line against `delq''s whole
   walk.
2. The shared return block stands after the error block (bb1c45), not
   after the answer's, so the answer jumps over the error blocks.  The
   same holds wherever a walk with a frame is in line:
   `direct_native_nconc' (rt 4530-4556: `with_active', the body, then
   `remember_helper_error (active, error); 0') ends its answer with
   bb1072 `jmp bb108a' over bb1074-bb1088 (`circular_list',
   `remember_helper_error', `xor %eax,%eax'); the subr's arm's own
   function `collections::delq' (83f840, a Rust function that returns
   the `Result', with no remembering at all) ends its answer with
   83fa2d `xor %eax,%eax' ... 83fa34 `jmp 83fa46'.
3. The entry whose answer falls through with a frame is `native_memq'
   (bbbec0; rt 6340 on): bbbf50/bbbf13 `je bbc092' go straight to the
   return block, and the list's end is bbc08b `test %rax,%rax; jne
   bbc0ab; xor %eax,%eax' falling into bbc092.  Its errors are not
   values: each is a plain `call' of a function that makes the error,
   remembers it and answers 0 (`native_wrong_type_argument',
   `native_circular_list', rt 6212-6234, `#[cold]'), placed after the
   `ret' (bbc0a1, bbc0ab).  It is a second body of Fmemq's walk, native
   code's own, where `delq' has one body for the arm and the entry
   (round 467's review, F3).

So the `jmp' is LLVM's placement of one long return block after the
error block: nothing in the entry says the error is the rare side
(`tail.is_nil ()' is a compare with zero, which LLVM predicts false;
the remembering is an `invoke', the entry being `extern "C"' and its
unwind edge `panic_cannot_unwind', bb1c65).

### 2.2 The tests that exist

Fdelq's error rows from native code are in cli_parity already:
`native_byte_compiled_and_interpreted_assoc_and_delq_answer_as_fns_c'
(tests/cli_parity.rs 5087; round 458's) has dotted lists (5228-5230),
circular lists (5231-5234) and non-lists (5235-5237) from native code,
byte code and the interpreter, each with the list the call leaves;
`..._walks_of_delq_member_and_assoc_answer_as_fns_c' (5244; round
467's) has them from eight callers, and a quit pending at the call on
proper lists of 3 and 100 (5423-5443);
`native_delq_takes_a_quit_pending_when_its_walk_checks_for_one' (7830
at the base) has the quit on proper lists of 2 and 3.  Missing: a quit
pending on a
dotted, a circular and a non-list argument.  The program for them is
scratch/r480/guard/delq-errors.el (20 rows: 7 dotted lists, 8 circular
ones, 5 non-lists; each from native code with no handler and with one,
byte code and the interpreter, plain, with a quit pending and with it
pending under `inhibit-quit'; the list as left and the quit flag
after).  GNU (`ulimit -v 3000000', `timeout 60') and the base print
the same 20 lines.  It is committed as a test only with a form that
lands (2.4).

### 2.3 The forms built (one scratch release each, the base's tree plus the form)

Each form is the base's tree (8522462f) with the diff named, built by
scratch/r480/relbuild2.sh (env/relbuild.sh with `-j2') into
bin/f480X; the diffs are scratch/r480/forms/*.diff and the entry's
listings forms/*-delq.txt.  The native probes are run.sh's (keep.py,
100,000 and 300,000, the minimal environment, one valgrind at a time)
into scratch/r480/np/np-LABEL.txt; the base and GNU in the same
session: `delq' 176.1 and 151.0, the loop 51.1 and 50.0.

| Form | What | The answer's exit | `delq' | Other native probes |
|---|---|---|---|---|
| base | | `test; je; mov 0x8(%rsp),%rax; jmp' to the return block | 176.1 | |
| A (bin/f480a, a.diff) | the order of the arms at the list's end: `std::hint::cold_path ()' in CHECK_LIST_END's error arm alone | the wrong-type block moves after the `ret' (bb1ddb); `test; jne; mov 0x8(%rsp),%rax; jmp bb1dc7': the return block still stands after the error block | 176.1 | within 0.2 |
| A3 (bin/f480c, a3.diff) | the order of the arms at both of Fdelq's own signals: the hint in circular_list's arm (FOR_EACH_TAIL's, G/lisp.h 5914) and in CHECK_LIST_END's (G/fns.c 2102) | `test; jne; mov 0x8(%rsp),%rax' and the return block in line (bb1c20-bb1c3c): the `jmp' is gone; the error block ends `jmp bb1c2e' back to it | 175.1 | within 0.15 (its .text is A2's) |
| A2 (bin/f480b, a2.diff) | A3 and the two `?' written out with the hint (Fsetcdr's and maybe_quit's errors) | as A3: the two releases' .text is the same, byte for byte (10,072,328 bytes) | 175.1 | within 0.15 |
| C (bin/f480d, c.diff) | the answer first, the error's whole work in the function already out of line: `remember_active_helper_error' answers an opaque 0 (`black_box', as `window_buffer_wrong_type' has it), so the entry makes no `xor %eax,%eax' after it | the error block is `call' alone and falls into the return block; the answer is still `mov 0x8(%rsp),%rax; jmp baffed' | 176.1 | the six run (`apply', `assoc', `bare-symbol', `boundp', `char-table-p', the loop) within 0.1; the run was stopped for section 3's |
| D (bin/f480e, d.diff) | the entry's shape as the entries whose answer falls through have it, `direct_native_assoc''s: the body out of line, the entry calling `collections::delq' | the entry is `assoc''s 14 instructions, its answer falling through (`test $0x1,%al; jne; mov %rdx,%rax; pop %rcx; ret'); `delq' keeps its own `jmp' (83fa34 at the base) | 185.1 | not run (round 467 measured this form at 185.1 too) |

A, C and D give no fewer instructions; A3 gives one fewer, the `jmp',
and its .text has the base's size.  With A3 the subr's arm's function
`collections::delq' loses its own exit `jmp' too (bin/f480c 83eee0:
`test; jne; xor %eax,%eax; mov 0x10(%rsp),%rdx' and the return block
in line).  Why A is not enough: with the wrong-type block alone marked,
LLVM still reckons the error block (reached from inside the loop by
circular_list's arm, Fsetcdr's `?' and maybe_quit's `?') hotter than
the answer's and keeps the return block after it; with circular_list's
arm marked too it places it after the answer's.  The two `?' need no
mark (A2 is A3's code).

### 2.4 Outcome: A3 lands

D7's `jmp' is removed by form A3: two `std::hint::cold_path ()' lines
in `delq_body' (src/lisp/primitives/dispatch/collections.rs), at the
two signals Fdelq itself makes, each `_Noreturn' in GNU
(circular_list, G/lisp.h 5914's `(cycle)'; wrong_type_argument through
CHECK_LIST_END, G/fns.c 2102).  A hint, no static, table or cache; it
cannot change an answer (the blocks' order alone moves).  The guard
(2.2's program) is committed first, d23b0bd0.  D7 after it: the pad
bb1c1b (`nopl' before `test %r13,%r13; jne', which would cross a
32-byte boundary) stays, +1, "the jump-erratum padding"; `test; jne;
mov' against Fdelq's `mov; test; jne', 0.

## 3. The contents' tag test, the header's load, and the form built (W1, W2)

**Is the source Q7's form?**  No.  Q7's check (m2/r470-review.md,
"Evidence I added"; scratch/r470rev/tag/t.rs) is a function of its
own outside the tree: `x.wrapping_sub (5) & 7 == 0' and `x & 7 == 5'
compile to one function under rustc 1.100.0, where nothing else uses
the difference.  The same note says `is_cons' gets `lea; test' in
`delq' "only because the subtraction is reused as XCAR's pointer".
The window entries' test is `Value::vectorlike_header'
(src/lisp/types.rs 2915 at the base), reached from
`WindowRef::leaf_buffer' through `buffer_ref' (2685) and from
`top_child_value' through `WindowRef::from_value'
(src/lisp/primitives/window.rs 279): it compared the masked tag
(`self.0 & TAG_MASK == TAG_VECTORLIKE') and then subtracted the tag for
the header's address, the address used at once for the size word.  GNU's
is lisp.h's TAGGEDP (396-399: the tag subtracted, the low bits tested)
and XUNTAG (787-788: the same subtraction, the address), in
PSEUDOVECTORP (1093-1099).  `cons_ref' (types.rs 2773) is written that
way; `vectorlike_header' was not.  So GNU's form was built.

**W1** (forms/w1.diff, bin/f480w): `vectorlike_header' subtracts the
tag first, tests the difference's low bits and answers the difference
as the address.  LLVM's code of the test becomes GNU's, `lea
-0x5(%rdx),%eax; test $0x7,%al; je' (b90975 in `window-buffer''s
entry), 3 for 4.  Native probes against the base (the rest within
0.15): `window-nil' 141.1 to 137.1 (the two tag tests, and the two
pads of `window-top-child''s entry, which no longer fall on a
boundary), `window' 148.1 to 140.1, `maphash' 3,066.1 to 3,026.1,
`mapcar' 4,634.7 to 4,623.6, `funcall-native' 187.1 to 182.1,
`funcall-subr' 189.1 to 186.2, `apply' 551.1 to 548.1, `funcall'
340.1 to 338.1, `assoc' 168.1 to 166.1, `symbol-name' 60.2 to 59.2,
`plist' 60.1 to 59.2; and **`quo' 166.1 to 171.1, +5.0**.  By
function (fn.py, PAD min: scratch/r480/fnw/quo-min.txt) `arith_driver'
70 to 74 and the entry native_subr_1277 40 to 41: functions of the
binary rise, so it is not layout.  By instruction
(forms/quo-b480a-arith.txt against quo-f480w-arith.txt, insdiff.py):
at arith_driver's head LLVM now makes PVEC_MARKER's and PVEC_BIGNUM's
header codes and stores each in a stack slot (`lea
0x3000000(%rax),%rcx; mov %rcx,0x10(%rsp); add $0x2000000,%rax; mov
%rax,0x8(%rsp)', 4 for the base's 2), executes one pad more, and loads
make_int's bound again for the range test (`movabs; cmp' for `cmp
(%rsp)'), on the fixnums' path, which reads neither header.

**W2** (forms/a3w2.diff with A3; bin/x480a, and bin/h480a with the
comments): W1, and `is_bignum'
and `marker_ref' (types.rs), arith_driver's two readers through
`vectorlike_header', keep the base's compare, written out as
`builtin_ref', `sub_char_table_ref' and `native_function_ref' write
it (types.rs 2793, 2899, 2925).  `quo' stays 166.1 and every gain of
W1 on the native probes stays (bin/x480a, then bin/h480a: twelve
probes cheaper, none dearer by more than 0.06).  Only W1 (neither
reader) and W2 (both) were built; whether one of the two alone would
do was not tried.

**W2 was committed too early and is taken back.**  It was committed
(a02843a6) on the native probes alone, before probes.sh.  probes.sh
(m2/probes/b480a.txt, h480a.txt; k480a.txt is the base's tree built in
this worktree, a control for the build's own placement, within 2.0 of
the base on every probe but `callint' +290.9 and `mapcar-bc' -6.2)
then showed three probes dearer than the condition allows:

| Probe | Base | W2 (bin/h480a) | | By function (fn.py, PAD min and 1000, scratch/r480/fnw/) |
|---|---|---|---|---|
| `string-match' | 2,564.6 | 2,583.6 | +19.0 | re_match_2_internal 1,106 to 1,125 in both; the function is 192 bytes longer (it reads a char-table's ascii slot in line, `ascii_slot', a reader of `vectorlike_header') |
| `mapcar-bc' | 33,496.5 | 33,596.9 | +100.4 | run_verified 12,400 to 12,500 in both |
| `apply-11' | 1,256.6 | 1,258.6 | +2.0 | run_verified 151 to 153 in both |

and the rest: `native-funcall' and `native-apply' -2.0,
`native-mapcar' -16.9, `native-mapcar-nat' -21.0, `native-maphash-nat'
-20.0, `native-apply-nat' -2.9, `upcase-unibyte' -55.8, `killall'
-18.6, `replace-match' -3.9, `callint' -1,500.0, `lex-rec' -1.1,
`dyn-rec' -0.8, `interp-ignore' 0.0, `callint-p' +0.2; startup, four
runs each (scratch/r480/startup.txt), the base 111,458,863, W2
111,431,293 (-27,570), the control 111,473,520.  Functions of the
binary rise, so none of the three is layout: 123 functions change size
between the control and W2 (the char-table readers, the window code,
the arithmetic).  That is a trade of probes against probes, the
landing side's; eb70c7bf puts `vectorlike_header', `is_bignum' and
`marker_ref' back as the base has them (types.rs is the base's file
again), with the figures in its message.  The mistake was mine:
the form was committed before the whole condition was measured.

**W4** (forms/w4.diff, bin/v480a), the form for this test alone: a
second accessor in lisp.h's form, `Value::untag_vectorlike', read by
`buffer_ref' (whose one reader is `leaf_buffer', WINDOW_LEAF_P's test)
and by `WindowRef::from_value' (WINDOWP); `vectorlike_header' and its
other readers are the base's.  Its figures are in section 5.

**The header's load** (`window-buffer', +1): at the head the size
word is still read apart from its mask (`mov -0x5(%rdx),%rsi; and
%rcx,%rsi' for GNU's `and -0x5(%rax),%rdx'), because LLVM keeps the
mask in its register to make PVEC_BUFFER's code from it (`add') where
GCC loads a second `movabs'.  The source is GNU's form exactly
(`VectorTag::typep', src/lisp/alloc/vectors.rs 215, is lisp.h 1832's
masked compare; the tag and the address are now TAGGEDP's and
XUNTAG's), built and measured here: "(b), LLVM's code of GNU's form,
shown" by this round's own build.  It pairs with GNU's `jmp' to the
join (c4f43, -1), which Emaxx's path does not execute.

(Note, 08:52 UTC: round 479's gate ended, GATE-NONROOT-DONE, exit 0.
The coordinator's message: round 479 landed with one more commit,
2b0b0a66, HANDOVER.md alone, on runtime-performance and not on
wip/r480; it is not merged here and HANDOVER.md is not touched.)

## 5. The head (0c273f67; bin/h480d) and the closing table

The commits, each Ray|Ray, pushed to wip/r480 after each:

| Commit | Subject |
|---|---|
| d23b0bd0 | Test: native delq's signals with a quit pending at the call |
| e0956893 | fns.c: Fdelq's two signals stand out of the answer's path (form A3) |
| a02843a6 | lisp.h: VECTORLIKEP subtracts the tag, the difference XUNTAG's address (form W2; taken back) |
| eb70c7bf | lisp.h: VECTORLIKEP compares the tag again, three probes being dearer (types.rs the base's again) |
| 0c273f67 | lisp.h: WINDOWP and a window's BUFFERP subtract the tag as TAGGEDP does (form W4) |
| 90e860e8 | Plan: D4's closing record, the figures of round 480 |

Releases: bin/h480c is eb70c7bf's (A3 alone; its .text is bin/f480c's
byte for byte, and differs from the control's, bin/k480a, the base's
tree built in this worktree, in `direct_native_delq' and
`collections::delq' alone, 373 bytes, the size the same); bin/h480d is
0c273f67's, its .text bin/v480a's byte for byte (10,071,336 bytes; the
base's 10,072,328), so v480a's runs are the head's.  In the plan's
5.10 "W1" to "W6" name `window-nil''s pieces, not this log's forms.

**W4's figures** (v480a against h480c, one session): native `window'
148.1 to 140.2 and `window-nil' 141.2 to 137.1, the other 41 within
0.15; the three entries are W1's instruction for instruction (22, 12
and 22 on nil: forms/h480a-native_subr_03*.txt).  probes.sh below.

**The closing table** (scratch/r480/closing.py over np-v480a.txt, the
head; np-b480a.txt; np-gnu0a.txt, GNU in the same session).  Excess =
(head - 51.14) - (GNU - 50.01); the bound is 5.7's (3 a call and 0.5;
`window' and `window-nil' 9.5; `funcall' and `apply' 18.5; `point'
8.5; `purecopy' 13.5).

| Probe | Head | GNU | Excess | Bound | Verdict | At 1049dc3b |
|---|---|---|---|---|---|---|
| `delq' | 175.1 | 151.0 | +22.9 | 3.5 | over by 19.4 | 185.2 |
| `window-nil' | 137.1 | 121.0 | +14.9 | 9.5 | over by 5.4 |  |
| `funcall' | 340.1 | 316.0 | +23.0 | 18.5 | over by 4.5 | 384.1 |
| `quo' | 166.1 | 158.0 | +7.0 | 3.5 | over by 3.5 | 232.1 |
| `point' | 67.1 | 57.0 | +8.9 | 8.5 | over by 0.4 | 70.1 |
| `plist-pos' | 75.2 | 71.0 | +3.0 | 3.5 | within |  |
| `base' | 51.1 | 50.0 | +0.0 | 0.5 | within | 51.1 |
| `current-buffer' | 60.1 | 56.0 | +3.0 | 3.5 | within | 60.2 |
| `symbol-name-pos' | 75.1 | 71.0 | +3.0 | 3.5 | within |  |
| `bare-symbol' | 64.1 | 60.0 | +3.0 | 3.5 | within | 64.1 |
| `char-table-p' | 61.2 | 58.0 | +2.0 | 3.5 | within | 61.2 |
| `subr' | 76.1 | 73.0 | +2.0 | 3.5 | within | 76.1 |
| `keywordp' | 67.1 | 64.0 | +1.9 | 3.5 | within | 93.1 |
| `symbol-name' | 60.2 | 58.0 | +1.0 | 3.5 | within | 86.2 |
| `plist' | 60.1 | 58.0 | +1.0 | 3.5 | within | 84.1 |
| `geq' | 83.1 | 81.0 | +0.9 | 3.5 | within | 83.2 |
| `recordp' | 59.2 | 58.0 | +0.0 | 3.5 | within | 59.1 |
| `nth' | 58.1 | 57.0 | -0.0 | 3.5 | within | 58.1 |
| `vectorp' | 59.1 | 58.0 | -0.0 | 3.5 | within | 71.1 |
| `symbol-with-pos-p' | 59.1 | 58.0 | -0.0 | 3.5 | within | 59.1 |
| `assoc' | 168.1 | 167.0 | -0.1 | 3.5 | within | 193.1 |
| `purecopy' | 67.2 | 57.0 | +9.0 | 13.5 | within | 85.1 |
| `boundp' | 68.1 | 73.0 | -6.0 | 3.5 | within | 84.1 |
| `local-variable-p' | 72.1 | 78.0 | -7.0 | 3.5 | within | 92.2 |
| `default-value' | 69.1 | 76.0 | -8.0 | 3.5 | within | 85.2 |
| `default-boundp' | 68.1 | 77.0 | -10.0 | 3.5 | within | 84.1 |
| `apply' | 551.1 | 545.0 | +4.9 | 18.5 | within | 628.2 |
| `window' | 140.2 | 144.0 | -5.0 | 9.5 | within | 243.2 |
| `member' | 147.1 | 160.0 | -14.1 | 3.5 | within | 167.1 |
| `nth-var' | 82.1 | 101.0 | -20.1 | 3.5 | within | 82.1 |
| `funcall-native' | 187.1 | 207.0 | -21.0 | 3.5 | within | 205.2 |
| `funcall-subr' | 189.1 | 209.0 | -21.1 | 3.5 | within | 250.1 |
| `logand' | 112.1 | 147.0 | -36.0 | 3.5 | within | 150.1 |
| `eqlsign' | 82.1 | 140.0 | -59.0 | 3.5 | within | 82.1 |
| `plus' | 86.1 | 151.0 | -66.0 | 3.5 | within | 86.2 |
| `minus' | 86.2 | 152.0 | -67.0 | 3.5 | within | 86.1 |
| `set-default' | 83.2 | 150.0 | -68.0 | 3.5 | within | 84.1 |
| `min' | 83.1 | 182.0 | -100.0 | 3.5 | within | 83.2 |
| `max' | 83.2 | 185.0 | -103.0 | 3.5 | within | 83.2 |
| `maphash' | 3,066.1 | 3,188.0 | -123.0 | 3.5 | within | 3494.2 |
| `concat' | 924.4 | 1,080.4 | -157.2 | 3.5 | within | 924.6 |
| `cons' | 88.0 | 401.2 | -314.2 | 3.5 | within | 88.0 |
| `mapcar' | 4,634.7 | 5,777.6 | -1144.1 | 3.5 | within | 5100.4 |

5 over the bound, 38 within.  No probe is dearer than at 1049dc3b
beyond the runs' 0.1 (`recordp' 59.16, `nth' 58.15 and `minus' 86.16
against 5.1's 59.1, 58.1 and 86.1; the base in this session 59.10,
58.13 and 86.14), and none is dearer than the base by more than 0.06.

The five over the bound:

- `delq' +23.0 (121 instructions against Fdelq's 98, by cgi.py on
  the kept callgrind files): credit -1 (D1); the bound 3 (D2);
  "lisp_eq tests the tags before the flag" 12 (D4); "the interpreter
  of a body whose DEFUN reads no thread state" 4 (D3); "direct_native_
  delq keeps the interpreter in a stack slot" 1 (D5); "LLVM's code of
  GNU's form, shown" 2 (D6); "the jump-erratum padding" 2 (D2's `nopw'
  bb1ad7, D7's `nopl' bb1afb in bin/h480a's listing, the same
  instructions).  D7's `jmp' is gone.  No unshown piece.
- `window-nil' +15.0: the bound 9; "the selected window's Option
  test" 6 (D44's); the size word's load apart from its mask, +1,
  "LLVM's code of GNU's form, shown" by this round's build; GNU's
  `jmp' to the join, -1.  The two tag tests and the two pads are gone.
- `funcall' +23.0, `quo' +7.0, `point' +9.0: unchanged from the base
  (round 479's log, section 9; no function on their paths differs
  from the control's).

## 6. probes.sh and startup (the base b480a, the head's two releases; labels and work directories of one length)

m2/probes/b480a.txt, h480c.txt (A3 alone), v480a.txt (the head),
k480a.txt (the control: the base's tree, 8522462f, built in this
worktree; the base release was built in another, and the two differ
in where functions stand, the binary crate's hash being the
worktree's), h480a.txt (W2, not landed).  A unit; the difference from
the base:

| Probe | Base | Control | A3 (h480c) | Head (v480a) |
|---|---|---|---|---|
| native-funcall | 378.1 | +0.1 | 0.0 | 0.0 |
| native-apply | 378.1 | 0.0 | 0.0 | 0.0 |
| native-mapcar | 2,931.5 | +0.1 | +0.1 | +0.1 |
| native-mapcar-nat | 3,006.9 | 0.0 | +0.1 | 0.0 |
| native-maphash-nat | 1,386.1 | 0.0 | 0.0 | +0.1 |
| native-apply-nat | 423.1 | 0.0 | 0.0 | 0.0 |
| mapcar-bc | 33,496.5 | -6.2 | -8.7 | -1.0 |
| interp-ignore | 2,910.6 | 0.0 | -0.1 | 0.0 |
| lex-rec | 43,484.0 | -0.2 | -0.9 | **+5.3** |
| dyn-rec | 28,610.4 | -0.1 | -0.6 | -0.1 |
| apply-11 | 1,256.6 | +0.1 | -0.1 | +0.1 |
| callint | 1,159,763.3 | +290.9 | **+285.3** | -553.8 |
| callint-p | 16,035.8 | +0.2 | 0.0 | -6.2 |
| string-match | 2,564.6 | 0.0 | 0.0 | +0.1 |
| killall | 33,748.8 | -2.0 | -0.8 | -0.9 |
| replace-match | 30,084.8 | -1.6 | -1.5 | -1.3 |
| upcase-unibyte | 6,813.3 | -0.1 | -0.1 | 0.0 |

By function (fn.py, scratch/r480/fnw/):

- `callint' at A3, +285.3: the control has it (+290.9), and A3
  against the control is -2.2 (callint-kh-min.txt:
  `direct_native_delq' 87 to 84, the round's change, three calls a
  unit).  The base against A3 at PAD min, +293.8: the obarray walk
  (`StandardBuckets::lookup' +154.0, `find_interned_in_buckets'
  +127.5, `text_key' +49.5, `find_interned' -37.0); at PAD 1000,
  +60.8: glibc's memcmp +35.5, `live_small_vector_holding' +8.5,
  hashbrown's insert +8.3, `direct_native_delq' -3.0.  The build's
  placement, as rounds 466 and 477 found for these functions; no
  function of the round rises.  At the head it is 553.8 under the
  base.
- `lex-rec' at the head, +5.3: the base against the head +2.9 at PAD
  min and +7.4 at 1000, `live_small_vector_holding' +3.7 and +8.7 and
  nothing else over 0.6 (lexrec-bv-*.txt; the head against A3 at min
  +3.3, the same function +3.7).  The function is the collector's
  conservative scan; its code is the same 105 instructions in h480c
  and v480a; the probe runs no window code.  Placement, as round 467
  recorded for the same function (+11.1 and +5.3); the sign is the
  same in both environments, so it does not meet round 471's literal
  test and rests on the function's unchanged code.  The landing
  side's to judge.

Startup (`-Q --batch --eval nil', four runs each, alternating;
startup2.txt): the base 111,457,966, A3 111,472,334 (+14,368), the
head 111,465,384 (+7,418); the control, in startup.txt with the base
at 111,458,863, 111,473,520 (+14,657).  The base's own tree built in
this worktree is 14,657 over the base release; A3 is 289 under that
and the head 7,239 under it.  By function (stfn.py, fnw/startup-*.txt)
the base against A3, +14,520: `standard_hash_entry' +6,776,
`coding_id_symbol' +3,136, `load_coding_system' +1,600, hashbrown's
insert +1,220, `hash_table_lookup' +702 (hash chains by where the
symbols stand); the control against A3, -1,224 (hashbrown -1,091,
`pdumper_load' -837); A3 against the head, -8,555
(`standard_hash_entry' -7,080, glibc's memcmp +7,005,
`coding_id_symbol' -3,168).  None is the round's code.  Against the
base release as given, startup is above it by 7,418 at the head; the
landing side's build decides.

## 7. Checks

- The new test, plain and under EMAXX_GC_VERIFY=1, at a02843a6's
  tree: 1 passed each (t-new-plain.txt, t-new-verify.txt).  GNU's 20
  rows are the base release's by hand (guard/gnu.out, base.out).
- At the head's code (0c273f67's, before the `then_some' spelling
  clippy asked for, which leaves the release's .text the same):
  cli_parity `native' 43 passed; `delq' under EMAXX_GC_VERIFY=1 4
  passed; `window' 26 passed; round 463's window guard under
  EMAXX_GC_VERIFY=1 1 passed; library `native_comp' 235 passed,
  `window' 145 passed (t2-*.txt).  At 0c273f67 itself: cli_parity
  `native_byte_compiled_and_interpreted' (the delq guards, the new one
  among them, and round 463's window guard), 12 passed plain and 12
  under EMAXX_GC_VERIFY=1; library `native_comp' 235 passed, `window'
  145 passed (t3-*.txt).
- `cargo fmt --check' exit 0 before each commit; `cargo check
  --profile gate' before each code commit; `cargo clippy --all-targets
  --all-features -- -D warnings' exit 0 at 0c273f67's tree
  (clippy3.txt; it had failed once on `bool::then' with a closure in
  the new accessor, fixed before the commit).
- No `#[allow', static, thread-local, table or cache added;
  tools/round_audit.py, .github/, docs/milestones.md and HANDOVER.md
  untouched; 2b0b0a66 not merged.

## 8. Status at hand-back

Done, in order: the reading; `delq''s D7 diagnosed, five forms built,
A3 landed after its guard; `window-nil''s account; the tag test's
forms (W1 and W2 a trade, committed too early and taken back; W4
landed); the closing table at the head; probes.sh and startup; the
plan's 5.10 and 5.1's correction.

Left: the round audit, the full gate and the review (the landing
side's); its judgment of `lex-rec' +5.3 and of startup against the
base release; the trade W2 (below).  Before 5.9's "Closing" holds
nothing of this round's two items is left: `delq' executes no unshown
piece and `window-nil''s pieces are classed, by name or shown.

For the landing side to decide (figures in section 3): GNU's
VECTORLIKEP form on every reader of `vectorlike_header' (bin/h480a):
twelve native probes cheaper (`maphash' -40.0, `mapcar' -11.0,
`funcall' -2.0, `funcall-subr' -3.0, `funcall-native' -5.0, `apply'
-2.9, `assoc' -2.0), `upcase-unibyte' -55.8, `killall' -18.6, startup
-27,570, against `string-match' +19.0, `mapcar-bc' +100.4 and
`apply-11' +2.0.

Outside the round (one line each):
- 5.8's deviation 7 calls M5's consp form shown by round 470's check;
  `native_consp' (rt 6157) compares the tag and then reads at the
  difference, the case that check does not cover; not built.
- The base release and a worktree's own build of the same tree differ
  by placement (callint +290.9, startup +14,657 here): a control build
  of the base's tree in the round's worktree separates it.
- `Value::buffer_ref' has one reader (`WindowRef::leaf_buffer').
- With `is_bignum' and `marker_ref' on TAGGEDP's form, arith_driver
  loads two header constants into slots on the fixnums' path (`quo'
  +5.0): LLVM's hoisting of constants only the cold arms read.

## 9. The review and the fix pass (the landing side's)

The review is m2/r480-review.md (one reviewer, 8522462f..90e860e8;
its scripts in m2/r480-tools/).  Questions 1 to 6 pass; 7 and 8 fail.

**Decisions on its findings.**

1. `lex-rec' (medium).  Accepted as shown: the function's code and its
   309 calls are the same, 243 of them the stack scan's second try, and
   what differs is where lispsym stands.  The walk itself is one GNU
   does not make (finding 8): recorded in HANDOVER as found outside the
   round, not built here.
2. The closing (medium).  (a) S24: stated in 5.10 as decided, not
   landed.  (b) The compare's form on `funcall' and eight more native
   probes: built reader by reader, below.  (c) W4 and the Option test's
   names adopted.
3. D44 (medium): 5.10 now says accepted and kept; no item removes it.
4. to 7. (low): the accessor's comment rewritten with its readers and
   the builds' figures; 5.10's account of the three dearer functions
   corrected; the releases named as measured; `purecopy''s bound read
   as `point''s, 10.5.

**Releases in one tree.**  A release's crate hash is its build tree's
path (`CsgUx...' in round 477's worktree, `CsbYg...' in 478's,
`Csldp...' in 479's, `Csf39...' in 480's), the hash is in every
symbol's name and the names decide where functions stand.  The base
release of rounds 477 to 480 was built in the round before's worktree
and the head in the round's own.  env/relbuild.sh now builds in
/home/user/emaxx-rel (hash `CsdLF...'), overlaying the worktree's
uncommitted and untracked files, one build at a time.

Built there: p478 (2f0d2720), p479 (8522462f), p480 (90e860e8), t480a
(the two native-call readers on lisp.h's form), t480b (and
`symbol_with_pos_ref'), t480d (t480a and `native_consp' as TAGGEDP),
u480a (df0a17f1, clean; its .text is t480a's byte for byte).  q479a
and q480a are copies of p479 and p480 under labels of five characters.

**One binary, two label lengths** (p480 and q480a, the same file):
mapcar-bc +9.7, lex-rec +22.8, callint -764.2, callint-p -13.4,
startup -7,428.  Compare only labels of one length.

**Round 479 like for like** (p478 to p479): the native probes as its
entry has them (native-funcall -2.0, native-mapcar -18.9,
native-mapcar-nat -43.0, native-maphash-nat -10.0); mapcar-bc -6.4,
callint -169.2, the rest within 1.1; startup +7,024 on one run and
+8,088 by function (scratch/r480/fix/startup-p478-p479.txt):
`standard_hash_entry' +6,776, `coding_id_symbol' +3,136,
`load_coding_system' +1,600, `direct_native_funcall' -3,548 and -233,
`invoke_native_mapcar' -860, native_subr_0908 -536,
`invoke_plain_bytecode_funcall' -356.

**The reviewed head like for like** (p479 to p480): mapcar-bc +7.8
(by function -1.4 at PAD min and +9.7 at 1000, in a `HashMap<String,
i64, RandomState>' insert, num_bigint's `rem' and the host allocator:
functions that run once), lex-rec +4.5 (+2.6 and +6.4 by function,
`live_small_vector_holding' +3.7 and +9.0), callint -433.7, callint-p
-9.0, startup -1,041.

**The readers, against the reviewed head** (q480a; cmp.py in
scratch/r480/fix/):

| Probe | q480a | t480a | t480b |
|---|---|---|---|
| native `funcall' | 340.1 | -3.0 | -2.0 |
| native `funcall-native' | 187.2 | -5.1 | -5.0 |
| native `funcall-subr' | 189.2 | -2.0 | -3.0 |
| native `apply' | 551.1 | -4.0 | -3.0 |
| native `mapcar' | 4,634.7 | -21.0 | -11.1 |
| native `maphash' | 3,066.1 | -50.0 | -40.0 |
| native `assoc' | 168.1 | 0.0 | -2.0 |
| native `plist', `symbol-name' | 60.1 | 0.0 | -1.0 |
| mapcar-bc | 33,508.2 | -13.3 | +91.3 |
| apply-11 | 1,256.7 | 0.0 | +2.0 |
| killall | 33,748.1 | +0.1 | -18.2 |
| callint | 1,158,793.5 | -585.4 | -596.0 |
| startup | 111,486,650 | -10,484 | -7,721 |

The other native probes are within 0.15 on both and the other probes
within 1 on t480a.  t480d against t480a: no native probe moves; the
other probes within 1 but callint -134.3 and startup -8,739; two
functions change size (`native_plist_get' +3 bytes,
`direct_native_car_safe' -1).

**Landed**: 18a58514 (t480a's code) and df0a17f1 (the plan).  At
18a58514: clippy `-D warnings' exit 0, rustfmt exit 0, cli_parity's
`native_' filter 43 passed plain and 43 under EMAXX_GC_VERIFY=1.  The
round audit against 2b0b0a66: HARD 0, 148 changed lines, tests +1,
assertions +1.

## 10. The gate and the landing

The first gate (r480a, on df0a17f1) was cut off eleven minutes in when
the machine restarted.  The second (r480b, the same commit, run whole)
passed, exit 0: the ten library groups 3,921 passed, 0 failed, 2
ignored (eval_01 415, eval_02 305, eval_03 329, eval_04 257, eval_05
370, primitives 1,066, compat_runtime 108, tty 82 and 2 ignored, batch
69, lightweight 920); cli 30, cli_parity 328, ert_runner 3,
native_comp_identity 1, native_thread_continuations 18,
package_lifecycle 5, runtime_forgotten_handle 1, runtime_ownership 7
(393); the binaries 63 (59, 2, 0, 2); the doctests 9 passing and 31
that must fail to compile.

Landed: wip/r480 and runtime-performance at da5f274c (the records
commit after df0a17f1 changes HANDOVER.md and docs/milestones.md
alone).  The audit against 2b0b0a66 at da5f274c: HARD 0, 148 changed
lines.  CI dispatched on da5f274c: the Rust run 52984391766 and the
frozen run 52984409223.  D4 is marked done; M2 reads 13 of 30.
