# Round 474: D4 stage S23, `quo' in line in its entry

Worktree /home/user/emaxx-r474, branch wip/r474, base 82934ec4 (round
473's code, 45bc422c's release; the landed head differs by HANDOVER
only).  Base release bin/b474a.  Scratch scratch/r474/.

## The stage (plan 5.8 S23, decided in 5.9)

GNU: native code calls Fquo through its freloc slot (comp.c), Fquo's own
body with nothing between; Fquo (data.c 3315-3346) reads args[0]
through check_number_coerce_marker, answers one argument itself, scans
args[2..] for a float (floatop_arith_driver) and tail-calls arith_driver
(3346).

Emaxx at the base: `direct_native_quo' (runtime.rs 3166) tests the
count (at least one), makes the slice and calls `invoke_direct_subr'
with a closure calling `primitives::quo' (numeric.rs 239), which LLVM
calls out of line; `quo' tests for no argument again (`args.first()',
Q5) and its `Result' is tested in the entry's match (Q4).

The change (S23): `#[inline(always)]' on `quo', as `delq_body' has it
(round 467): its body in line in the entry, where the entry's count
test already holds, so its test of no argument folds under it.
Nothing new.

## Step 1: the guard

Round 465's guard (238ead58,
native_byte_compiled_and_interpreted_quo_times_and_logand_answer_as_their_defuns):
`/' of no, one, two and three words of each kind (fixnums, a float
first, later, alone, a marker in a buffer and one pointing nowhere, a
zero divisor, integer and float, most-negative-fixnum by -1, bignums,
non-numbers at each place) from native code with no handler (zz-n) and
with one (zz-h), byte code, the interpreter, native `funcall' (symbol
and object), `apply' and `mapcar'; the frames at a signal (17 rows).

Against the brief's list: fixnums, floats, markers, a zero divisor, a
wrong type, one argument and a signal caught by the native caller's
handler are pinned.  Missing:
- many arguments: the native callers name `/' with at most three words,
  so Fquo's float scan over args[2..] runs at most once, and
  arith_driver's loop at most twice, from the entry.  The change puts
  the scan (Q8's padded loop head) in line in the entry, where LLVM may
  shape it anew.
- the depth after many signals: no row repeats a signal from native
  `/' and reads the depth after.

So a guard first (scratch/r474/guard/quo-many.el, then a cli_parity
test): native callers of `/' of one, two, four, five and eight words,
with no handler (zz-nN) and with one (zz-hN), the four-, five- and
eight-word ones also byte-compiled and interpreted (the subr's arm calls
the same `quo'); 51 rows: fixnums, a float at each place, a zero divisor
before and after a float, markers (one pointing nowhere, before a
float), bignums, quotients past the fixnums, non-numbers at each place
and before a float; the frames at a signal from `/' of four, five and
eight words (6 rows); then 500 rounds of returns and signals (caught by
the native caller's own handler and by its caller's) under
max-lisp-eval-depth 200, the last answers and the depth printed.

GNU (ulimit -v 3000000, timeout) and the base (b474a, by hand) print the
same 58 lines, plain and under EMAXX_GC_VERIFY=1
(scratch/r474/guard/gnu.out, base.out, base-v.out).

Committed as 940b8a5f (the guard), pushed.  The test passes on the
base's gate build (the worktree at 82934ec4 with the test alone), plain
and under EMAXX_GC_VERIFY=1 (scratch/r474/guard-base-plain.txt,
guard-base-verify.txt).

## Step 2: the base measured (first look)

Runner scratch/r474/run.sh (round 473's: keep.py, the minimal
environment, 100,000 and 300,000 iterations, a unit the difference over
200,000; GNU under ulimit -v 3000000 and keep.py's timeout 60), one
valgrind at a time.  Labels of one length (b474a, h474a, g474a, and the
scratch builds s474X), the base release in bin/b474a, as long as the
head's bin/h474a.

native-quo 175.2 (b474a), GNU 158.0; native-base 51.2 against 50.0.
The excess (175.2 - 51.2) - (158.0 - 50.0) = +16.0, 5.7's bound 3.5:
12.5 over, as 5.8 (round 470: 175.1).  By function
(acct/b474a-native-quo.txt): the entry native_subr_1277 19, `quo' 30,
arith_driver 70 (119) against Fquo 26, check_number_coerce_marker 22
(twice), arith_driver 55 (103) (acct/gnu-native-quo-ann.txt), each
instruction for instruction round 470's b470a listing (addresses
shifted).  So the plan's table Q1-Q15 holds at this base as written:
the entry's count test (Q1, `test; jle'), ACTIVE_CALL (Q2, `mov %fs;
test; je'), the interpreter (Q3, `mov (%rcx),%rcx; mov (%rcx),%rdi'),
the call of `quo' (Q4: `push; pop', the moves `mov %rsi,%rdx; mov
%rdi,%rax; mov %rdx,%rsi; mov %rax,%rdx', `call', `ret', the `Result''s
`mov; mov; test; jne'), `quo''s `test %rdx,%rdx; je' (Q5), Q8's two
`nopl' in `quo' (b4bd39 before the float scan's loop head b4bd40, b4bd7c
before the tail `jmp' at b4bd80), Q9's four moves of the tail call
(`mov %rsi,%rax; mov $0x3,%esi; mov %rdx,%rcx; mov %rax,%rdx'), Q15's
`xor %eax,%eax; jmp' to arith_driver's epilogue.

## Step 3: the change

`#[inline(always)]' on `quo' (numeric.rs), its comment saying who
takes it in line; `direct_native_quo''s comment says the body is in
line there.  Nothing else.

abi.rs on the gate profile with the hint (`cargo test --profile gate
-j2 --lib native_comp::abi', scratch/r474/abi-head.txt): 8 passed, 0
failed, each_subr_carries_the_constant_entry_of_its_name among them.
Round 465's refusal (that test failing for `zlib-available-p') does not
hold at this base, as round 470 found at bf6822fe (gabi.sh).

## Step 4: the head measured (first look)

The release of the change, bin/h474a (sbuild.sh: relbuild.sh's recipe
at -j2; the worktree at 940b8a5f with the change uncommitted, the text
the commit carries): native-quo 169.1, native-base 51.1
(np/np-h474a.txt).  175.2 to 169.1, the plan's 175.1 to 169.1 (bin/s470a)
at this base.  By function (acct/h474a-native-quo.txt): the entry 43
(`quo' in it), arith_driver 70; the entry is s470a's instruction for
instruction (insdiff.py against scratch/r470/acct/s470a-quo-entry.txt:
no difference), arith_driver the base's (insdiff.py: no difference).

The excess: (169.1 - 51.1) - (158.0 - 50.0) = +10.0, 5.7's bound 3.5:
6.5 over (the base +16.0).

### `quo''s path after S23, instruction by instruction

Emaxx: native_subr_1277 43 (with `quo') and arith_driver 70 (113);
GNU: Fquo 26, check_number_coerce_marker 11 twice, arith_driver 55
(103).  GNU's lines from acct/gnu-native-quo-ann.txt (this session's
GNU run, addr2line).  Each piece signed Emaxx's over GNU's.

The entry with Fquo's body (43) against Fquo and the first check (37):
- frames: `push %r15; push %r14; push %rbx', the three pops, `mov
  %rsi,%r14; mov %rdi,%rbx' (8) against Fquo's `endbr64', four pushes,
  `sub $8', `add $8', four pops, `mov %rsi,%rbp; mov %rdi,%rbx'
  (data.c 3322, 3347; 13): -5, credit (Q6).
- the first check out of line in GNU: `call', its `sub; mov
  %rdi,%rax; add; ret' and Fquo's `mov %rax,%rcx' (2683-2688, 3323; 6):
  -6, credit (Q6).
- Q1, the count test: `test %rdi,%rdi; jle' +2, (b) recorded (round
  465), "`/`'s entry tests its count".
- Q2, ACTIVE_CALL: `mov %fs:..,%rax; test; je' +3, the bound.
- Q3, the interpreter: `mov (%rax),%r15' (the record's pointer) and
  `mov (%r15),%rdi' (the shell's state, arith_driver's first argument)
  +2, (b) "the interpreter of a body whose DEFUN reads no thread state".
- args[0]: `mov (%r14),%r8' against `mov (%rsi),%rdi' (3323): 0.
- MARKERP: `mov; and $7; cmp $5; jne' against `lea -5; mov %edi,%edx;
  and $7; jne' (lisp.h 774, 1095-1096, data.c 2684): 0.
- FIXNUMP in NUMBERP: `mov; and $3; cmp $2; je' against `lea -2; and
  $3; je' (lisp.h 1304, 3057, 3292; data.c 2686): +1, (b) shown (Q7).
- nargs == 1: `cmp $1; jne' against `cmp $1; je' (3324): 0.
- the float scan's entry: `lea (,%rbx,8),%rax; mov $0x10,%ecx; cmp
  %rcx,%rax; je' against `mov $2,%esi; cmp $2,%rbx; jg; jmp' (3343): 0;
  and the loop head's alignment, `data16 data16 data16 cs nopw' at
  bb8b93 before bb8ba0: +1 (Q8, below).
- the call's arguments: `mov $0x3,%esi; mov %r14,%rdx; cs cs mov
  %rbx,%rcx' against `mov %rbp,%rdx; mov %rbx,%rsi; mov $0x3,%edi'
  (3346): 0.  VAL is in %r8 from args[0]'s load (GNU's copy is in the
  check's 6).  Q9, the tail call's fourth move, is gone: there is no
  tail call, and the shuffle of `quo''s incoming registers with it.
- Q4', the `Result' of arith_driver called from the entry: `call' and
  the entry's `ret' against Fquo's tail `jmp' (+1), `mov %rax,%rcx;
  mov %rdx,%rax; jmp bb8b1c; test $0x1,%cl; jne' (+5): +6, (b)
  "the `Result` of a body called from its entry".
- jump-erratum padding: `nopl (%rax)' at bb8a5d before the fused `test
  %rax,%rax; je' at bb8a60 (the pair, 9 bytes, would cross bb8a60;
  `mov %fs:' before it takes no CS prefix, having FS's) and `nopl
  0x0(%rax)' at bb8b1c before the fused `test $0x1,%cl; jne' at bb8b20
  (5 bytes, would cross bb8b20): +2, 5.9's "the jump-erratum padding".
Sum: -5 - 6 + 2 + 3 + 2 + 1 + 1 + 6 + 2 = +6 (43 against 37).

arith_driver (70) against GNU's and its check (66): unchanged by the
stage, 5.8's pieces: Q6 the second check's `call; sub; mov; add; ret'
-5, Q7 +2, Q10 +6, Q11 +2, Q12 +4, Q13 -5, Q14 -1, Q15 +1 (`xor
%eax,%eax' +1, the `jmp' to the epilogue +1, GNU's `mov %rdx,%rax' -1):
+4.  Total +10 = the excess.

Committed as d2dab328 (the change, its two comments as above), pushed.
Before the commit, on the gate profile (scratch/r474/t1.sh): cli_parity
`quo' (round 465's guard and this round's) 2 passed plain and under
EMAXX_GC_VERIFY=1 (cli-head-plain.txt, cli-head-verify.txt); `--lib
native_comp' 235 passed, plain and under EMAXX_GC_VERIFY=1 (lib-head.txt,
lib-head-verify.txt; abi.rs's eight among them).  The function of the
subr's arm (numeric.rs's LIFTED_PRIMITIVES `lifted' for "/") was `jmp
quo' at the base (b3d3a0, 8 bytes); it is Fquo's body at the head (it
tail-jumps to `quo_one', b3dab6), as GNU's subr points at Fquo itself.

## Step 5: the head against the base, every probe

Every native probe (np/np-b474a.txt, np/np-h474a.txt; 43 probes): within
0.3 of the base but native-quo 175.2 to 169.1 (native-mapcar +0.3 a unit
of ten elements, the rest within 0.1).  GNU again at the end
(np/np-g474b.txt): native-quo 158.0, native-base 50.0.

probes.sh (m2/probes/r474-h.txt, r474-b.txt; bin/h474a and bin/b474a,
labels of one length): within 2 of the base but mapcar-bc 33,488.7 to
33,501.5 (+12.8) and callint-p 16,049.6 to 16,060.5 (+10.9); callint
22.4 and lex-rec 1.4 cheaper.  The three natively compiled callees:
native-mapcar-nat 3,048.3 to 3,048.6, native-maphash-nat 1,396.2 to
1,396.1, native-apply-nat 424.2 to 424.1.  Startup (probes.sh) 111,464,142
to 111,461,814; four runs each in one session (startup.txt): the base
111,431,842 to 111,434,871, the head 111,431,153 to 111,431,912, every
head run at or under the base's least.  The two rises go to fn.py
(below).

Text (.text): the base 10,090,376 bytes, the head 10,090,696 (+320).

## Step 6: the unshown pieces, Q8, Q9 and Q15's `jmp'

After the change three alignment pads are executed on the path, all in
the entry: the float scan's loop-head alignment (`data16 data16 data16
cs nopw' at bb8b93, 13 bytes to bb8ba0; LLVM aligns a loop header to 16
bytes; the pair after it ends before bb8ba8 either way, so it is no
jump-erratum pad), and the two jump-erratum pads above (bb8a5d, bb8b1c).
Q8's two at the base were `quo''s loop-head alignment (b4bd39) and a
jump-erratum pad before the tail `jmp' (b4bd7c: the 5-byte `jmp' would
cross b4bd80).

Form B (bin/s474b, forms/formB.py): Fquo's scan in data.c's own form,
3343-3345's `for (ptrdiff_t argnum = 2; argnum < nargs; argnum++) if
(FLOATP (args[argnum]))', as a `while' over ARGNUM from 2 below
`args.len()', where the head had `args[2..].iter().any(..)'.  LLVM
guards the loop by `cmp $0x3,%rbx; jb' (two words go straight to the
call) and aligns the loop's head inside the guard: the two-divisor path
`lea; mov; nopw; cmp; je' (5) becomes `cmp; jb' (2), the pad no longer
executed (insdiff.py, head against s474b: -3; arith_driver identical).
native-quo 166.1 (169.1; GNU 158.0), an excess of +7.0.  Against GCC's
`mov $2,%esi; cmp $2,%rbx; jg; jmp' (4) the guard is 2 under.  A scan of
N >= 3 words: the head 7N - 9 instructions (setup 3, 7 a word, the exit
2), form B 7N - 10 (guard 2, `mov $2' and the pad 2, 7 a word): no count
dearer.  Kept if the whole condition holds (below).

Q9: gone with the stage.  The head's call of arith_driver is `mov
$0x3,%esi; mov %r14,%rdx; mov %rbx,%rcx' against Fquo's `mov %rbp,%rdx;
mov %rbx,%rsi; mov $0x3,%edi' (3346), 3 and 3, VAL in %r8 from args[0]'s
load; `mov (%r15),%rdi' is Q3's.  The base's fourth move came from
shuffling `quo''s incoming %rsi and %rdx into the tail call's %rdx and
%rcx through %rax; with `quo' in line there is no tail call.

Q15's `jmp': arith_driver's `return Ok(normalize_integer_value(accum))'
is data.c's own `return make_int (accum)' (3230) already; the `jmp' is
LLVM's one epilogue block, which eleven jumps of arith_driver reach at
the head (objdump b4c720-b4cfe2: ten `jmp' and a `je', the `Ok' path's
at b4c9fa and `arith_error''s at b4caad among them), where GCC's arith_driver
has the epilogue in place after make_int and its other ends tail calls
or noreturn calls.  Form C (bin/s474c, forms/formC.py, on form B):
bignum_arith_driver out of line, a function of its own as data.c's
(3264-3266 tail-calls it; LLVM had put it in line in arith_driver, its
only caller): arith_driver's frame 0xd8 to 0x28 bytes, but its path is
70 again (insdiff.py, 39 against 39 differing, most of them renamed:
the code byte held in %r9 where the head spills and reloads it and VAL
not copied before its untagging, against a second constant hoisted into
a slot, VAL spilled and a `nopl' before the bound's compare), and the
`Ok' path is `xor %eax,%eax; jmp' to the shared epilogue as before.
native-quo 166.2 against form B's 166.1, native-plus and native-minus
86.1 (the head 86.2 and 86.1).  Not kept (no instruction fewer on any
probe).  So Q15's `jmp' is shown: both forms are data.c's, and the jump
stays; what remains would be a form in no way data.c's (each error end
a tail call of its own, say), short of which no source form places
arith_driver's epilogue.

### fn.py, the head's two probes.sh rises (base against head)

fn-mapcar-bc-min.txt, fn-mapcar-bc-1000.txt: mapcar-bc 13.8 and 10.5
cheaper at PAD min and 1000 (33,505.2 to 33,491.4; 33,497.8 to
33,487.3): no function of the path rises (hashbrown's insert -4.0 and
-12.3, the bignum remainders and the allocator lower; mem_find +1.5 and
+1.0).  Its +12.8 is probes.sh's work directory's.

fn-callint-p-min.txt, fn-callint-p-1000.txt: callint-p +10.3 and +9.6
(16,051.9 to 16,062.2; 16,051.4 to 16,061.1): glibc's
__memcmp_avx2_movbe +8.0 and +7.9 (313.9 to 321.9), and
live_small_vector_holding, the collector's conservative scan, unchanged
code, +1.6 and +1.5; no other function moves by 0.25.  The probe runs
no `/'.  Round 472 measured the same probe -3.2 and -3.4 by fn.py
(memcmp -4.3, -4.4; live_small_vector_holding +1.2, +1.0) on a change
that did not touch its path either.  memcmp's callers: below (m5.sh).

memcmp's callers (m5.sh, edges.py over callgrind files of 2,000 and
6,000 runs at PAD min, bin directories of one length): at the base, the
head and form B the same 15.001 calls a unit from
SymbolName::find_interned (and 1 from name_facts, 19.00 on all three),
294.90 instructions at the base against 302.85 at the head and form B
(19.66 and 20.19 a call); find_interned's own count does not move
(fn.py), so the comparisons are the same, of the same lengths; glibc's
memcmp follows its two buffers' offsets (its page-cross test), and the
binary's .data, .data.rel.ro and .bss sit 320 bytes later at the head
(readelf; .rodata does not move).  Layout, as round 472's -4.3 was.

## Step 7: form B against the whole condition, kept

bin/s474b (forms/formB.py on d2dab328):
- every native probe (np/np-s474b.txt): within 0.4 of the base
  (native-mapcar +0.4 a unit of ten elements) but native-quo 175.2 to
  166.1.
- probes.sh (m2/probes/r474-s.txt, label of one length): within 2 of the
  base but callint-p 16,049.6 to 16,061.4 (+11.8): fn.py +8.1 at PAD min
  and +10.2 at 1000 (fn-callint-p-s-*.txt), memcmp +7.9 and +7.9,
  live_small_vector_holding +1.6 and +1.5, nothing else by 0.8; memcmp's
  calls those of the head (above).  mapcar-bc 2.7 cheaper, callint
  20.0, lex-rec 0.9; the three native callees within 0.3.
- startup, four runs (startup.txt): 111,431,079 to 111,433,132, mean
  111,431,915 against the base's 111,433,535 (its runs 111,431,842 to
  111,434,871).
- gate profile (t2.sh): `--lib native_comp' 235 passed plain and under
  EMAXX_GC_VERIFY=1 (lib-b.txt, lib-b-verify.txt; abi.rs's eight among
  them); cli_parity `quo' (both guards) 2 passed plain and under
  EMAXX_GC_VERIFY=1 (cli-b-plain.txt, cli-b-verify.txt).
- clippy `--all-targets --all-features -- -D warnings' clean
  (clippy.txt), rustfmt clean.
Committed as eac8d1c7, pushed.  Its release bin/h474b (the clean tree at
eac8d1c7) has .text byte-identical to s474b's (objcopy, cmp).

Text (.text): the base 10,090,376, h474a 10,090,696, the final head
(h474b) 10,090,696: +320 bytes.

## `quo''s path on the final code (h474b = s474b), what is left

native-quo 166.1 against GNU's 158.0 (native-base 51.1 and 50.0): the
excess +7.0 (the base +16.0), 5.7's bound 3.5: 3.5 over.  The entry 40
and arith_driver 70 (110) against Fquo 26, the check 11 twice and
arith_driver 55 (103):

Entry (40) against Fquo and the first check (37), +3:
  frames (Q6)            -5  credit: 3 pushes, 3 pops, 2 saves against
                             Fquo's endbr64, 4 pushes, sub, add, 4 pops,
                             2 saves (data.c 3322, 3347)
  first check (Q6)       -6  credit: GNU's call, sub, mov, add, ret and
                             Fquo's copy (2683-2688, 3323)
  Q1 count test          +2  (b) recorded, "`/`'s entry tests its count"
  Q2 ACTIVE_CALL         +3  the bound
  Q3 interpreter         +2  (b) "the interpreter of a body whose DEFUN
                             reads no thread state"
  Q7 FIXNUMP (NUMBERP)   +1  (b) shown, "LLVM's code of GNU's form"
                             (lisp.h 1304, 3057, 3292; data.c 2686)
  the float scan's guard -2  credit: `cmp $0x3,%rbx; jb' against `mov
                             $2,%esi; cmp $2,%rbx; jg; jmp' (3343)
  Q4'                    +6  (b) "the `Result` of a body called from its
                             entry": `call' and `ret' against the tail
                             `jmp' (3346), `mov; mov; jmp; test; jne'
  padding                +2  5.9's "the jump-erratum padding": `nopl' at
                             bb8a5d before the fused `test; je' at bb8a60,
                             `nopl' at bb8b1c before the fused `test $0x1,
                             %cl; jne' at bb8b20
  (MARKERP 4 against 4, args[0], nargs == 1, the three argument moves:
  0)
arith_driver (70) against GNU's and the second check (66), +4,
unchanged: Q6 -5 credit; Q7 +2 (b) shown; Q10 +6 (b): the interpreter's
spill 1, "the interpreter of a body whose DEFUN reads no thread state",
the other 5 shown (s470c); Q11 +2 (b) shown (s470d); Q12 +4 (b) "the
division's 64-to-32-bit bypass"; Q13 -5 and Q14 -1 credits; Q15 +1:
`xor %eax,%eax' (1.3 item 3, under "the `Result` of a body called from
its entry"), the `jmp' to the epilogue, shown (the head's and form C),
"LLVM's code of GNU's form", against GNU's `mov %rdx,%rax'.

By class: credits -25 (frames -5, the checks -11, the scan's guard -2,
Q13 -5, Q14 -1, GNU's `mov %rdx,%rax' in Q15 -1); the bound 3 (Q2); (b)
by the names recorded or adopted, 16 (Q1 2, Q3 2, Q4' 6, Q10's
interpreter spill 1, Q12 4, Q15's `xor' 1); (b) "LLVM's code of GNU's
form, shown", 11 (Q7 3, Q10's other 5, Q11 2, Q15's `jmp' 1); "the
jump-erratum padding" 2.  -25 + 3 + 16 + 11 + 2 = +7.  No unshown piece is left on the path: Q8's loop-head
pad is removed (form B), its jump-erratum pad is under 5.9's deviation
(the two now executed are in the entry), Q9 is gone with the stage, and
Q15's `jmp' is shown.

Q4' at this base: 6, as 5.8 says (the base executes Q4's 12 and Q5's 2
in its place).

## Status at hand-back

Branch wip/r474 at eac8d1c7, pushed, clean.  Commits: 940b8a5f (the
guard), d2dab328 (the change), eac8d1c7 (form B, Q8's loop-head pad).
Done: the guard (GNU and the base alike, plain and under
EMAXX_GC_VERIFY=1); the change; abi.rs on the gate profile (8 passed,
with the hint and again with form B); the guards and `--lib
native_comp' on the gate profile, plain and under EMAXX_GC_VERIFY=1;
clippy and rustfmt; every native probe, probes.sh and startup, base
against h474a and against s474b (= h474b's .text); fn.py of the rises;
Q8 (form B kept), Q9 (gone), Q15's `jmp' (form C, shown, not kept).
Not run (the landing side's): the full gate.  For the landing side:
callint-p's +10.9 to +11.8 in probes.sh, +8.1 to +10.3 by fn.py in both
environments, is glibc's memcmp on the same 15 calls (layout of the
compared buffers, .data 320 bytes later) and the conservative scan
(+1.5), placement by the evidence above, no function of the path
rising.
