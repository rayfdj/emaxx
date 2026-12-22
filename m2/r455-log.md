# Round 455: the D4 plan's stage S6, the fixed-arity entry in the wrapper (M2, D4)

Worktree /home/user/emaxx-r455, branch wip/r455, from dd217907 (round
454's code and handover, round 452's CI).  Plan:
docs/plans/d4-native-subrs.md §1, §2, §3.1, S1-S5 (rounds 374, 377,
454), S6, §4.  GNU: /home/user/emacs (636f166c).  Base release: bin/r454
copied to bin/b455 (a directory name as long as r455's).  Scratch:
scratch/r455/.

## First: what S6 still saves on today's `invoke_subr'

### Today's general fixed call, by instruction

The base (bin/b455, round 454's release), disassembled
(objdump of native_subr_1177, `delq', and invoke_subr) and confirmed by
callgrind (scratch/r455/fn1.py, self cost a call of the probe's loop,
100000/300000 runs): `delq''s wrapper 9.0, `invoke_subr' 28.0, the
lifted arm 7.0, delete_from_list 117.0; `symbol-name''s wrapper 8.0,
`invoke_subr' 28.0, direct_symbol_name 19.0.

The wrapper native_subr_1177 (generated: `invoke_subr(1177, &[arg_0,
arg_1])`), 9 on the taken path:

    sub $0x18,%rsp; mov %rdi,8(%rsp); mov %rsi,0x10(%rsp)   frame, the array
    lea 8(%rsp),%rsi; mov $0x499,%edi; mov $2,%edx          slice and index
    call invoke_subr
    add $0x18,%rsp; ret

`invoke_subr', 28 on the taken path:

    push %rax                                   frame
    cmp $0x5af,%rdi; jae                        index in the table (2)
    mov %rdx,%r8; mov %rsi,%rdx                 shuffles (2)
    imul $0xb8,%rdi,%rcx; lea ..(%rcx),%rax     the subr's address (2)
    mov ..(%rcx),%r9; cmp $2,%r9; jb            full_arity_entry word (3)
    movswq 0x12(%rax),%rcx; cmp %rcx,%r8; jne   its arity against len (3)
    mov %fs:..,%rax; test; je                   ACTIVE_CALL, null test (3)
    mov (%rax),%rdi; mov 0x10(%rax),%rcx        interpreter, environment (2)
    jmp; mov %rdx,%rsi; mov %r8,%rdx            to the call, slice (3)
    call *%r9                                   the subr's Rust entry
    mov %rax,%rcx; mov %rdx,%rax; test $1,%cl; jne   the Result (4)
    pop %rcx; ret                               (2)

So 37 instructions from the wrapper's entry to the Rust entry and back
(36 for one argument), besides the body's own conventions (the lifted
arm's prologue, need_args and `Ok').

### GNU's call

comp.c 865 (freloc_check_fill): `freloc.link_table[freloc.size] =
subr->function.a0'; emit_call (1044) calls through the slot
(`gcc_jit_context_new_call_through_ptr' on the field of
func_relocs_local).  The native function calls Fdelq itself: no
instruction between the call and the C function's body.  Emaxx's native
code makes the same call through the same slot, which holds the
generated wrapper; everything above is Emaxx's alone.

### What S6 removes and what it leaves

With the helper inlined into the wrapper and the index a constant, the
table bound, the address computation (a constant), the arity comparison
(true by construction), the call to `invoke_subr' with its frame, the
register shuffles and one jump fold away.  What is left in the wrapper,
by the same reading: the frame and the array (1 + N stores), the entry
word and its test (3), ACTIVE_CALL and its test (3), interpreter and
environment (2), the slice (2), the call (1), the Result (3), the frame's
end and return (2): 19 for two arguments, 18 for one.  So S6 saves about
18 instructions a general fixed call (37 to 19), well above 5: the stage
is built.

What would still separate the call from GNU's after S6, all of it the
wrapper's (no body counted): the array (N + 2), the entry word (3; S8's
constant entry), the active call (5; the interpreter is a parameter, not
a global, §1.3 item 1) and the Result (3; the body returns an error
rather than jumping, §1.3 item 3).

### The probes before (unit.py, instructions an iteration; loop 51.1/50.0)

| probe | base (b455) | GNU |
|---|---|---|
| native-base (the loop) | 51.1 | 50.0 |
| native-symbol-name | 108.1 | 58.0 |
| native-delq | 215.1 | 151.0 |
| native-assoc | 268.2 | 167.0 |
| native-subr (`bufferp', `<'; guard) | 76.2 | 73.0 |
| native-funcall-subr (guard) | 286.1 | 209.0 |

Expected after S6 (the plan's figure, about 17 fewer, here 18):
`symbol-name' about 90, `delq' about 197, `assoc' about 250.

## Design

The plan's S6, adjusted to today's code:

- abi.rs: `NativeSubr::whole_arity_entry(count)', the full-arity word
  alone (`full_arity_entry' without its comparison of the count with
  max_args_word), with a debug_assert that the count is the subr's fixed
  maximum.  No new state: the word is the one `invoke_subr''s first
  branch reads and `invoke_other_subr' records (note_full_arity_entry).
- runtime.rs: `call_fixed_subr<const N: usize>(index, arguments: [NativeWord;
  N])', #[inline(always)], beside `invoke_direct_subr': the subr at the
  constant index (`native_subrs().get(index)', which folds), its
  whole-arity word, then exactly `invoke_direct_subr''s body (the active
  call, its null test, the interpreter and environment, the call, the
  Result, `remember_active_helper_error' out of line on an error); a word
  not yet recorded (0) is `invoke_subr(index, &arguments)', out of line,
  as every call was before.  The plan's "stale handlers to
  invoke_other_subr_slow" is gone with round 437's handler sync.
  The helper holds no name literal and sits inside the span
  anti_cheat.rs scans (between `pub(crate) fn invoke_subr' and `fn
  slow_unary_subr'), so the fast-path inventory does not change; its
  name matches neither of §4.1's patterns (the native-dispatch scan's
  `\bcall\s*\(' does not match `call_fixed_subr(').
- The generator: every fixed-arity wrapper with no entry of its own
  (the `count' arm of `emit''s last match) is `call_fixed_subr(INDEX,
  [arg_0, ..])'; UNEVALLED and MANY wrappers are unchanged.  No new
  selection, so the scanned span of the generator is unchanged.
- Why it is neutral: the fast branch is `invoke_subr''s first branch
  with its two tests that are true by construction removed (the index is
  in the table; N is the maximum, which the tables' text test checks for
  every wrapper and the debug_assert in the gate profile); every other
  case is `invoke_subr' itself.  Every general fixed subr's kind is
  Other (all 47 DirectSubr names have entries of their own since round
  454), so the word is recorded for each that has a direct entry, at its
  second native call.  The arguments array is in the wrapper's frame,
  scanned as before.

## Tests (guards; neither shows a fault), a9957007

- tests/cli_parity.rs native_fixed_arity_subrs_answer_and_signal_as_their_defuns:
  fifteen subrs of arities 1 to 4 (symbol-name, symbol-plist,
  copy-sequence, safe-length, delq, nthcdr, elt, string-equal, rassq,
  assoc with and without its test, substring, plist-get, string-search,
  string-match, plist-put), each in a natively compiled function with
  its own condition-case: 80 rows, answers and wrong-type, range and
  invalid-regexp signals.  GNU and the base (bin/b455) print the same
  80 lines (scratch/r455/cli/gnu.out, base.out); the test passes on the
  base code (gate profile, plain).
- runtime.rs fixed_entries_answer_as_invoke_subr: forty-one calls of
  thirty-six subrs of every arity 0 to 8 (completing-read's 8 through
  completing-read-function bound to `list'), each called three times
  through its link-table entry and through `primitives::call' with
  fresh arguments, answers `equal' (conditions `equal'), from a
  full-arity word forgotten first (a cfg(test) `forget_full_arity_entry'
  stores 0, the word as before a subr's first call) and asserting that
  the calls recorded it where the subr has a direct entry.  Rows include
  wrong-type and range errors, mapc and assoc running Lisp, mapc and
  mapconcat whose function collects.  Then a natively compiled function
  whose own catch takes a throw from Fthrow and from mapc's function and
  whose condition-case takes symbol-name's signal: printed `(t (thrown
  (from b) (caught (wrong-type-argument symbolp 5))) ...)', the same as
  the function interpreted and as GNU prints for the same form
  (scratch/r455/cli/lambda.el).  Passes on the base code plain and under
  EMAXX_GC_VERIFY=1.

## The implementation (uncommitted when measured; committed unchanged)

Both tables: the Linux one regenerated from GNU's build by CI's recipe
(rustc --edition 2024 -O tools/generate_native_subrs.rs; the tool on
../emacs/src ../emacs/src/emacs; rustfmt --edition 2024), the Darwin one
by --reemit of the committed file.  Each differs from dd217907's in the
general fixed wrappers' bodies alone: Linux 1,291 wrappers (553 of one
argument, 314 of two, 157 of three, 141 of none, 69 of four, 33 of
five, 13 of six, 10 of seven, 1 of eight), Darwin 1,281; UNEVALLED (21)
and MANY wrappers unchanged.  The old generator reproduced both old
tables byte for byte first; re-emitting each new table writes the same
bytes.

The wrapper as built (bin/r455, objdump):

`symbol-name' (native_subr_1313), 19 on the taken path (base 8 + 28 =
36): push; mov %rdi,(%rsp); mov NATIVE_SUBRS+..(%rip),%rax; cmp $1;
ja; mov %fs:..,%rcx; test; je; mov (%rcx),%rdi; mov 0x10(%rcx),%rcx;
mov %rsp,%rsi; mov $1,%edx; call *%rax; mov %rax,%rcx; mov %rdx,%rax;
test $1,%cl; je; pop; ret.

`delq' (native_subr_1177), 22 (base 9 + 28 = 37): the same with a
second store and a 0x18 frame, and two executed padding no-ops
(`nopl (%rax)' before the active call's test, `xchg %ax,%ax' before the
Result's test), which .cargo/config.toml's branch alignment
(-x86-align-branch=fused+jcc+jmp+indirect+call+ret) puts where no
prefix can pad; the one-argument wrapper's layout needs none.  So S6
saves 17 instructions a call, 15 where the alignment adds its two.

`invoke_subr' is called out of line from the not-yet-recorded branch
(`call invoke_subr' with the index, the slice and the count, as
before).

## Measurements

Release builds: bin/b455 (bin/r454 copied: round 454's release, the
base) and bin/r455 (scratch/r455/relbuild2.sh, relbuild.sh with -j2, of
a9957007 with the implementation's five files, committed unchanged as
702629c6).  Install directories of one length (b455, r455); probes.sh
labels b455 and r455; the native probes by scratch/r455/nprobes.sh
(unit.py 100000/300000, work directories scratch/r455/w-LABEL, labels
base, head and gnux of four characters).  GNU: unit.py on
/home/user/emacs/src/emacs with the same probe files (each program
native-compiles its function in the measured process on both sides).

### The native probes (instructions an iteration of the probe's loop;
native-mapcar and native-maphash: ten calls of the callee)

| probe | base | head | GNU | head - base |
|---|---|---|---|---|
| native-symbol-name | 108.1 | 91.2 | 58.0 | -16.9 |
| native-delq | 215.2 | 200.1 | 151.0 | -15.1 |
| native-assoc | 268.2 | 253.1 | 167.0 | -15.1 |
| native-plist (`symbol-plist') | 120.2 | 103.2 | 58.0 | -17.0 |
| native-funcall-subr (`funcall' of `symbol-plist') | 286.2 | 269.2 | 209.0 | -17.0 |
| native-window (three accessors) | 333.2 | 282.1 | 144.0 | -51.1 |
| native-base (the loop) | 51.1 | 51.1 | 50.0 | 0 |
| native-subr (`bufferp', `<') | 76.2 | 76.1 | 73.0 | -0.1 |
| native-apply | 642.1 | 642.1 | 545.0 | 0 |
| native-bare-symbol | 64.1 | 64.1 | 60.0 | 0 |
| native-boundp | 135.1 | 135.2 | 73.0 | +0.1 |
| native-cons | 88.1 | 88.0 | 401.1 | -0.1 |
| native-current-buffer | 60.1 | 60.2 | 56.0 | +0.1 |
| native-default-boundp | 137.2 | 137.2 | 77.0 | 0 |
| native-default-value | 130.2 | 130.1 | 76.0 | -0.1 |
| native-eqlsign | 82.1 | 82.2 | 140.0 | +0.1 |
| native-funcall-native | 205.1 | 205.1 | 207.0 | 0 |
| native-funcall | 384.1 | 384.2 | 316.0 | +0.1 |
| native-geq | 83.2 | 83.2 | 81.0 | 0 |
| native-keywordp | 93.1 | 93.2 | 64.0 | +0.1 |
| native-local-variable-p | 137.2 | 137.1 | 78.0 | -0.1 |
| native-logand (MANY) | 193.1 | 193.2 | 147.0 | +0.1 |
| native-mapcar (10 elements) | 5088.1 | 5088.6 | 5777.6 | +0.5 |
| native-maphash (10 entries) | 4222.2 | 4222.2 | 3188.0 | 0 |
| native-max | 83.1 | 83.2 | 185.0 | +0.1 |
| native-member | 175.1 | 175.1 | 160.0 | 0 |
| native-min | 83.2 | 83.1 | 182.0 | -0.1 |
| native-minus | 86.1 | 86.1 | 152.0 | 0 |
| native-nth-var | 82.2 | 82.2 | 101.0 | 0 |
| native-nth | 58.2 | 58.1 | 57.0 | -0.1 |
| native-plus | 86.1 | 86.1 | 151.0 | 0 |
| native-point | 70.1 | 70.2 | 57.0 | +0.1 |
| native-purecopy | 85.1 | 85.2 | 57.0 | +0.1 |
| native-recordp | 59.2 | 59.2 | 58.0 | 0 |
| native-set-default | 133.1 | 133.1 | 150.0 | 0 |
| native-symbol-with-pos-p | 59.1 | 59.1 | 58.0 | 0 |
| native-vectorp | 71.1 | 71.2 | 58.0 | +0.1 |

Per call, less the loop (51.1; GNU 50.0): `symbol-name' 57.0 to 40.1
(GNU's Fsymbol_name 8.0), `delq' 164.1 to 149.0 (101.0), `assoc' 217.1
to 202.0 (117.0), `symbol-plist' 69.1 to 52.1 (8.0).  The plan's
expectations: about 17 fewer on every general fixed call -- 17 where
the wrapper's layout needs no alignment padding (one argument), 15 for
`delq' and `assoc' (two no-ops); `delq' 203 (200.1), `assoc' 253
(253.1), `symbol-name' about 88 (91.2: the plan's baseline was a guess,
about 105, where the base measures 108.1).  The entries of rounds 374,
377 and 454 (bufferp's native-subr, bare-symbol, nth, point, purecopy,
current-buffer, keywordp, recordp, vectorp, symbol-with-pos-p, +, -,
max, min, mapcar, maphash, member, the five variable subrs) and the
guards (cons, =, >=, apply, funcall) are unchanged within 0.5.

By function (fn.py, native-delq, PAD min): total 215.1 to 200.2;
`invoke_subr' 28.0 to 0, the wrapper native_subr_1177 9.0 to 22.0.

### The common probes (probes.sh, instructions a unit)

| probe | b455 | r455 | r455 - b455 |
|---|---|---|---|
| native-funcall | 422.1 | 422.2 | +0.1 |
| native-apply | 422.2 | 422.1 | -0.1 |
| native-mapcar | 3234.1 | 3097.9 | -136.2 |
| mapcar-bc | 33592.9 | 33591.2 | -1.7 |
| interp-ignore | 2961.1 | 2961.1 | 0 |
| lex-rec | 44591.0 | 44529.4 | -61.6 |
| dyn-rec | 29636.5 | 29637.4 | +0.9 |
| apply-11 | 1259.6 | 1259.7 | +0.1 |
| callint | 1175384.4 | 1172304.2 | -3080.2 |
| callint-p | 16367.4 | 16367.2 | -0.2 |
| string-match | 2566.6 | 2566.6 | 0 |
| killall | 33821.5 | 33820.6 | -0.9 |
| replace-match | 30263.3 | 30273.5 | +10.2 |
| upcase-unibyte | 6832.4 | 6832.9 | +0.5 |
| startup | 112114273 | 112043081 | -71192 |

native-mapcar (env/probes: `mapcar' of `1+' over eight elements, `1+'
a general fixed subr whose `function' word is its wrapper) is 17 fewer
an element.  Every probe is within 2 of the base, startup below it,
but replace-match: +10.2 here, and two more runs of each binary in the
same directories +8.6 and +8.1 (b455 30264.7, 30264.5; r455 30273.3,
30272.6).

**replace-match by function.**  fn.py (2000/6000): PAD min -0.2 in all
(mem_find +0.6, the conservative scan's candidate closure +0.5,
live_small_vector_holding -0.9), PAD 1000 +1.1 (mem_find +0.7, the
closure +0.5, live_small_vector_holding -0.7); in a work directory as
long as probes.sh's (scratch/probes-fnrm/replace-match, PAD min) +7.9:
glibc's malloc_consolidate +7.2, unlink_chunk +1.8 and _int_malloc
+0.5, mem_find +1.1, the closure +0.7, memcpy -0.8,
live_small_vector_holding -0.7, collect_below_stack_top -0.5.  No
function of the mutator moves; what rises is glibc's allocator
consolidating its free chunks and the collector's conservative scan,
whose functions' machine code is identical in both binaries (mem_find
0x678 bytes, live_small_vector_holding 0x199, the disassembly the same
but for addresses).  The probe runs no native code: nothing this round
changes is on its path.  The binary's text is 103.6 KB longer, which
moves where its data and the heap's start lie; the excess follows the
work directory's length (-0.2, +1.1 and +7.9 in three environments):
placement, as round 454's lex-rec.  Recorded for the landing side.

### Code size

The release binary's .text: 9,985,320 bytes (b455) to 10,088,904
(r455), +103,584 (+1.04%), about 80 bytes a wrapper (a two-argument
wrapper 0x2a bytes in a 64-byte slot before, 0x7e in a 128-byte slot
now); `size''s text 13,524,753 to 13,633,593; the file 15,625,048 to
15,733,784 bytes.  The plan estimated about 70 bytes a wrapper and
under 100 KB.

## Checks

- cargo fmt --check clean before each commit; clippy --all-targets
  --all-features -D warnings clean on the implementation (no code
  changed after it).
- Library tests (gate profile): fixed_entries_answer_as_invoke_subr
  plain and EMAXX_GC_VERIFY=1 on the base code (a9957007) and on the
  implementation; generated_native_subr_tables_give_a_shared_name_the_same_entry,
  native_comp_fast_paths_are_audited_against_gnu_c and
  word_level_entries_agree_with_their_primitives on the implementation;
  every test matching `native_comp' (226 passed), `anti_cheat' (28) and
  `native' (435 passed, 1 failed: primitives'
  dump_emacs_portable_restores_context_and_reports_native_image_limit,
  the known as-root failure of round 451's finding; the
  image file it left in the temporary directory, my run's, removed).
- cli_parity native_fixed_arity_subrs_answer_and_signal_as_their_defuns:
  on the base code plain; on the implementation plain and
  EMAXX_GC_VERIFY=1.
- tools/round_audit.py --base dd217907: no hard finding; 5,517 changed
  lines (the two tables 5,148 of them), tests +2/-0, assertions +8/-0.
- Census (the Linux table, 1,455 subrs): direct targets 67, indexed
  entries 13, comparison drivers 5, arithmetic drivers 4, cons 1, fixed
  wrappers calling `call_fixed_subr' 1,291 (0 before), UNEVALLED
  wrappers calling `invoke_subr' 21 (21), general MANY wrappers 53 (53).

## Status (end of round)

Commits on wip/r455 (pushed): a9957007 "Test: native calls of general
fixed-arity subrs answer as their DEFUNs" (the two guards; GNU and the
base agree), 702629c6 "comp.c: a general fixed-arity entry calls its
subr in the wrapper" (the stage, both tables regenerated).

S6 is complete as the brief states it: the helper, the accessor with
its debug_assert, every general fixed wrapper of both tables, the
tests.  The plan's test of "a call made after an inline handler pop"
has nothing left to test since round 437 removed the handler sync (the
context entries' test of round 377 keeps a popped handler case).  Its
expected saving holds at 17 a call for one-argument wrappers and 15 for
the two- and three-argument ones measured, where the build's branch
alignment adds two executed no-ops.

Open for the landing side: replace-match +8.1 to +10.2 a unit in
probes.sh's directories (-0.2 and +1.1 in fn.py's), glibc malloc and
the conservative scan, no mutator function moving (above).

What would close the rest of the gap to GNU's direct call (all of it
the wrapper's; the body's conventions apart): the entry word and its
test, 3 (S8's constant entry, which would also let the body inline and
fold its prologue, need_args and `Ok'); the array, N + 2 (S8 with the
body inlined); the active call, 5, and the Result, 4 (§1.3 items 1 and
3: the interpreter is a parameter and an error a value, which no stage
of the plan removes).  Left of D4: S7 (the MANY entry), S8, S9 (`delq'
and `assoc''s bodies: 149 and 202 a call against GNU's 101 and 117),
S10.  No handover entry written (not asked).
