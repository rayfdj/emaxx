# Round 472: D4 stage S21, the subr arm in funcall_subr's form

Worktree /home/user/emaxx-r472, branch wip/r472, from bd856f8b (round
471's landed head; its code is 5b27f977's, the base release
bin/b472a).  Scratch: /home/user/emaxx-work/scratch/r472/.

## 1. What S21 asks, and GNU's lines

GNU (eval.c, emacs-mirror 636f166c): Ffuncall (3067-3101) runs
maybe_quit, the depth, `count = record_in_backtrace (args[0], &args[1],
nargs - 1)' (3086), maybe_gc, the debugger on next call, then
funcall_general (3031-3065), which for a SUBRP that is no dynamic
native function calls funcall_subr (3136-3194): `numargs >=
subr->min_args' (3139), then `numargs <= maxargs && maxargs <= 8'
(3143) to the argbuf and the switch on maxargs to function.a0..a8
(3156-3176), else `maxargs == MANY || maxargs > 8' to aMANY (3183-3184),
else (3187-3193) invalid-function for UNEVALLED and
wrong-number-of-arguments with the count for the rest, signalled by
xsignal from inside Ffuncall's frame.  Ffuncall then decrements the
depth, reads `backtrace_debug_on_exit (specpdl_ref_to_ptr (count))'
for the debugger at exit and pops by `specpdl_ptr--' (3095-3098).

Emaxx at the base (runtime.rs): `invoke_plain_builtin_funcall' tests
the count against the minimum and the maximum, UNEVALLED and the
backtrace-eval subr before the record and declines (None) for any of
them, so an arity error goes to `invoke_native_funcall' (the full
path), which records the frame, finds the error in
`DirectFuncallTarget::invoke' and settles it by signal_or_quit inside
the frame; after the record the arm tests MANY and the count against
the maximum again to pass `call_word_target' a convention word, whose
own match tests it and the count again; the exit reads the record by
`current_backtrace_debug_on_exit' (`.last()'), builds a `Result',
pops by `leave_plain_funcall' (truncate_backtrace_frames) and unwraps.

## 2. The guard (030abae8)

Round 461's guard (50b4a574) reads frames inside callees only: no row
reads the frames at an arity error, and its `if' rows show the error
alone.  So a guard first.  Program: scratch/r472/guard/arity.el, run by
scratch/r472/guard/run.sh as cli_parity runs it (HOME a fresh
directory, LC_ALL=C; GNU under ulimit -v 3000000 and timeout).

Rows (each from `zz-catch' -> `zz-n', native with no handler of its own
but a handler-bind inside its caller's condition-case, and from `zz-nh',
native with its own condition-case; `debug-on-error' t, `debug' in each
handler's conditions, `internal-when-entered-debugger' reset each row,
since maybe_call_debugger enters the debugger only when it is below
num_nonmacro_input_events, which batch never raises): wrong counts to
`substring' (1, 3), `car' (1, 1), `point' (0, 0), `completing-read'
(2, 8: GNU's only subr of eight), `max', `funcall' (1, MANY),
`make-byte-code' (4, MANY), `call-process-region' (3, MANY), special
forms `progn', `if', `quote', `setq' by symbol and `if' as the object,
`backtrace-eval' (left to the full path, S6), native `zz-n2' (1, 2),
`zz-nr' (1, &rest), `zz-n9' (2, 9; GNU's funcall_subr calls aMANY for
any count from the minimum, and the native code ignores a tenth word:
GNU answers (n9 1 2 ... 9) for ten); through `apply', `mapcar',
`maphash'; a signal inside `car' and inside byte code `mapcar' runs;
byte code `mapcar' and `funcall' run that signals from `aref' and
catches it, with `debug-on-error' (frames at the signal); and
`backtrace-debug' marking the frame of `mapcar', `funcall', `apply',
`eval' and native `zz-nmark', the exit debugger returning, throwing
and signalling.  Each prints the answer, the handler-bind handler's and
the debugger's arguments with the four frames below their own, and the
change in `(length (backtrace-frames))' over the call; the last line
the depth after 500 rounds of three returning calls and four arity
errors with max-lisp-eval-depth 200.

First runs found one difference, not this stage's: native `apply' of a
spread list of one element.  GNU's Fapply stores the car into
args[nargs - 1] (eval.c 2719-2723), the vector the frame of `apply'
shows when apply itself was called through Ffuncall, so
`backtrace-frames' reads (apply if t) where Emaxx's reads (apply if
(t)).  The rows use spread lists of two elements instead.

GNU and the base (bin/b472a) print the same 51 lines, plain and under
EMAXX_GC_VERIFY=1 (scratch runs gnu.out, base.out, base-v.out); the
cli_parity test passes on the base code, plain and under
EMAXX_GC_VERIFY=1 (guard-base-plain.log, guard-base-verify.log).  At
the base an arity error goes to the full path (invoke_native_funcall),
which records the frame and settles the error by signal_or_quit inside
it: GNU's frames already.  The change must keep them.  (030abae8's
message says 52 lines: it counted the program before a duplicated `car'
row was taken out; the committed program prints 51.)

## 3. The change (draft s472a)

runtime.rs:
- `call_word_target' split: `call_fixed_target(target, maximum, a)',
  funcall_subr's switch on max_args (3156-3176), and
  `call_many_target(target, arguments)', its aMANY (3183-3184), both
  `#[inline(always)]'; `call_word_target' keeps its convention word for
  its other callers (RegisteredNative::call, the full path's
  DirectFuncallTarget::invoke, the tests) and is the two.
- `invoke_plain_builtin_funcall': before the record only the entry
  tests (plain_bcall_entry, the collection test) and S6's
  `backtrace-eval' exclusion; after `enter_plain_native_funcall',
  funcall_subr's tests once in its order: `count >= min_args', then
  `count <= maximum && maximum <= 8' to the argbuf (MaybeUninit, GNU's
  memcpy and memclear, only when count < maximum) and
  `call_fixed_target' on the maximum, else `maximum == MANY || maximum >
  8' to `call_many_target', else the error.  No convention word.
- `signal_plain_funcall_arity' (cold, out of line): invalid-function
  for UNEVALLED, else wrong-number-of-arguments with the subr object and
  the count (funcall_subr 3187-3193), settled by signal_or_quit with the
  frame recorded (handler-bind and the debugger see it, as xsignal from
  inside Ffuncall's frame), then the pop (`leave_plain_funcall') and
  `remember_helper_error', whose second signal_or_quit is a no-op on a
  settled error (`error.signaled()'), as invoke_native_funcall's full
  path does.
- `leave_plain_native_funcall(active, interpreter, depth, word)', the
  exit both arms share: `frame_debug_on_exit(depth)' (the existing
  reader, `backtrace_frames.get(depth)': GNU's read at `count', its
  index test kept) where `current_backtrace_debug_on_exit' read
  `.last()'; unmarked, `leave_plain_funcall(depth)' (truncate as before)
  and the word, no `Result'; marked, `leave_marked_native_funcall'
  (cold, out of line), the old Result path as it was.
- The native arm's MANY call is `call_many_target' (no convention word);
  its fixed call `RegisteredNative::call' is unchanged.

## 4. Drafts measured (callgrind, the minimal environment)

Runner scratch/r472/run.sh (round 471's: keep.py, env -i, valgrind
callgrind --dump-instr=yes, timeout 60, 100,000 and 300,000 iterations,
a unit the difference over 200,000; GNU under ulimit -v 3000000), one
valgrind at a time.  Base bin/b472a (round 471's release, 5b27f977),
drafts bin/s472a.. (sbuild.sh, relbuild.sh's recipe at -j2), every
directory name five characters.

Base, this session: native-funcall-subr 217.1, native-funcall-native
201.2, native-funcall 351.1 (351.2 again), native-base 51.1; GNU
native-funcall-subr 209.0, native-funcall-native 207.0, native-funcall
316.0, native-base 50.0 (np/np-b472a.txt, np/np-gnu.txt).

s472a, the first build: the switch's default arm (the panic of
`unreachable!') stayed, `cmp $0x8; ja' before the table, because
`count as isize <= maximum' lets LLVM take the count for negative; the
test written as funcall_subr's with its `eassume (numargs >= 0)', the
maximum as an unsigned 0 to 8 and then the count against it
(`maximum as u16 <= 8 && count <= maximum as usize'), drops it (s472b).

s472b: native-funcall-subr 190.2 (direct_native_funcall 142 to 126,
call_word_target 11 to none, the plist entry 7); native-funcall-native
197.1; native-funcall 353.1 (+2.0: direct_native_funcall 57 to 59 on
the byte-code arm's path, one executed padding `nop' more and one
`jmp' more where the byte-code arm's answer goes to the epilogue,
block placement of code the stage did not change); native-base 51.2.
In the subr path LLVM hoisted the interpreter pointer's load and spill
above the native/subr split and reloads it from its slot in the subr
arm (`mov (%rbx),%rax; mov %rax,0x28(%rsp)' then `mov 0x28(%rsp),%rax'):
s472c reads the pointer after the backtrace-eval test, so that the
arms do not begin with the same load.

s472c: native-funcall-subr 189.2 (direct_native_funcall 125: the
pointer's reload gone; the load and spill now in the subr arm),
native-funcall-native 197.2, native-funcall 353.1 (still +2.0),
native-base 51.2.

Why `funcall' (byte code) is 2 dearer: its path through
direct_native_funcall is code the stage does not change, but the
function's frame grew from 0x78 to 0x88 bytes: the switch in line
calls `a7' and `a8', whose seventh and eighth words go on the stack,
so the frame gains a 16-byte outgoing area (`movups %xmm0,(%rsp)' in
the a8 arm), and `sub $0x88,%rsp' needs an imm32 where `sub $0x78' had
an imm8.  The three bytes more put the prologue's `test %rdi,%rdi;
jle' (funcall's count test) at an end on the 32-byte boundary, which
the jump-erratum options pad (four `cs' prefixes on each of the two
argument moves and an executed `nop'); and block placement moved the
byte-code arm's Some block (`je' to the fallback, `jmp' to the
answer's move, where the base fell through): one `nop' and one `jmp'.
Rather than accept 2 on a probe whose own stages (S22, S24, S26) are
still to come, s472d tries the switch out of line, as GNU's is in
funcall_subr, a function of its own: `call_fixed_target'
`#[inline(never)]' and `call_word_target' `#[inline(always)]', so that
every caller of the word ABI's fixed call (the subr arm, the native
arm's RegisteredNative::call, the full path) calls the switch with
the target, the maximum and the words, and no convention word.

s472d (the switch out of line): native-funcall-subr 193.1
(direct_native_funcall 121, call_fixed_target 8, the plist entry 7),
native-funcall-native 193.1 (201.2 at the base: the native arm's
RegisteredNative::call now calls the switch with no convention word,
and the exit), native-funcall 352.1 (+1.0), native-base 51.1.  The
frame is 0x78 again and the prologue's padding gone; the 1 left on the
byte-code path is one `jmp': block placement put the subr arm's first
block (the backtrace-eval test and the entry tests, whose failures go
to the fallback) between the byte-code arm's call and the fallback
block, so the byte-code arm's answer, which fell through to its move
at the base, now jumps to it (`test $0x1,%al; je fallback; jmp move'
against the base's `test; jne move').  That is LLVM's placement of
code the stage does not change, within the condition's 2; no hint was
added to steer it (a cold mark on the decline would be a construct of
Emaxx's own on a path GNU does not have).
Over both funcall probes s472d is 1.2 cheaper than s472c in sum
(193.1 + 193.1 + 352.1 against 189.2 + 197.2 + 353.1) and it is
funcall_subr's own structure, the switch a function apart from the
caller's frame; it is kept.  The scratch guard prints GNU's 51 lines
on s472d, plain and under EMAXX_GC_VERIFY=1.

## 5. The head (77daca3b, bin/h472a) and the checks

77daca3b is s472d's code with comments (bin/h472a, built from the
worktree whose diff, recorded in its build.log, is the commit's,
byte for byte).  Checks on that code: rustfmt clean; `cargo check
--all-targets' clean; clippy `--all-targets --all-features -- -D
warnings' clean; the guard (cli_parity) passes plain and under
EMAXX_GC_VERIFY=1 (guard-head-plain.log, guard-head-verify.log); 49
cli_parity tests matching funcall, native, debug, apply, backtrace,
mapcar pass plain and under EMAXX_GC_VERIFY=1 (cli-related-*.log); the
library tests matching native_comp, 235, pass (lib-native-comp.log).
The scratch guard prints GNU's 51 lines on h472a's code (s472d).

Every native probe, base b472a against head h472a (np-b472a.txt,
np-h472a.txt; GNU in brackets where measured): within 0.5 but
native-funcall-subr 217.1 to 193.1 (209.0), native-funcall-native
201.2 to 193.1 (207.0), native-funcall 351.1 to 352.1 (316.0),
native-apply 561.2 to 564.1, native-mapcar 4,761.8 to 4,799.9 (a unit
is ten elements), native-maphash 3,166.2 to 3,176.2 (ten entries).
`funcall-subr' against GNU: (193.1 - 51.2) - (209.0 - 50.0) = -17.1,
5.7's bound 3.5 (the base +7.0).  `funcall-native' 193.1, under 201.

THE COST CONDITION IS NOT MET.  native-mapcar (+38.1), native-maphash
(+10.0) and native-apply (+2.9) are dearer than the base by more than
2, and native-funcall is +1.0.  Each applies a byte-compiled function,
so its path is the byte-code arm, which the stage does not change; by
function the rise is all in the function the dispatch
(`plain_native_funcall', with the subr and native arms in line) is
inlined into: invoke_native_mapcar 901.09 to 939.08 a unit,
maphash's entry native_subr_1226 682 to 692, apply's entry
native_subr_0908 175 to 178, direct_native_funcall 57 to 58 (acct/
b472a-k-*.txt, h472a-k-*.txt).  Per element of mapcar (listing diff):
the callee's header now sits in a callee-saved register and is moved
to %rdx for the byte-code arm's call (`mov %r12,%rdx', +1), the
byte-code arm's answer takes `je fallback; jmp move' where the base
fell through (+1), the loop's bound test is `mov 0x68(%rsp),%rdx; cmp'
where the base compared with the slot (+1), and one executed padding
`nopl' (+0.9).  So functions rise: by the brief's rule it is not
layout and must be fixed.

Tried, measured, not kept (worktree restored to 77daca3b):
- s472e: the switch and aMANY in one out-of-line `call_subr_target'
  (the switch's default arm aMANY), one call site in each caller:
  funcall-subr 191.1, funcall-native 193.2, funcall 353.1, mapcar
  4,799.7, maphash 3,176.1, apply 562.1.  The mapcar and maphash rises
  stay.  (runtime.rs.s472e in scratch.)
- s472f: s472e with the subr's three fields read before the record and
  the arity error's subr found again from FUNCTION, so the header is
  dead across the record: funcall-subr 194.1, funcall-native 194.2,
  funcall 353.1, mapcar 4,800.1, maphash 3,176.2, apply 564.1.  No
  better; the header's liveness is not the cause.

Not run on the head: probes.sh and startup (stopped with the head's
run once the native probes showed the failure; the base's are in
m2/probes/r472-b.txt and startup.txt), fn.py.

## 6. `funcall-subr''s path after the stage, against GNU's

h472a (= s472d's listing, acct/s472d-native-funcall-subr.txt): 136 a
call (direct_native_funcall 121, call_fixed_target 8, the plist entry
7) against GNU's 153 (Ffuncall 61, funcall_general 47, funcall_subr
39, Fsymbol_plist 6; scratch/r470/acct/gnu-native-funcall-subr-ann.txt).
Pieces as 5.8's S1-S13 (Emaxx over GNU):
- S1 frames: direct_native_funcall's 18 (six pushes, `sub', the two
  argument moves, `mov' of the answer, `add', six pops, `ret') and
  call_fixed_target's `sub; add' and its target `mov' (3), against
  Ffuncall's 14, funcall_general's 21, funcall_subr's 18: -32, credit.
- S2 the count test `test; jle': +2, (b) recorded, "funcall's count
  test".
- S3 the context: ACTIVE_CALL's 3, the record's interpreter pointer,
  its spill and the state, after the subr the pointer and the state
  (8) against current_thread's four loads: +4, the bound's 3 and 1,
  the spill across the subr, (b) "S-DERIVED's pointer across a call".
- S4 quit, depth, debug-on-next-call: 9 against 14: -5, credit.
- S5 the Edebug test `mov 0xef8; test; je': +3, (c) A2.3, not covered.
- S6 `cmp $backtrace-eval; je': +2, (c) A2.3 (its padding of 5.8 is
  gone).
- S7 maybe_gc: 5 against 2: +3, (a) S26 for 2, (c) A4.3 1.
- S8 the record: 20 (the arguments' `lea' and spill, the count's
  `lea', the block, the length, the capacity test, the shape, the
  index's `mov; shl', four stores, the arguments' reload, the depth's
  spill, the length's `inc; mov') against record_in_backtrace's 19:
  +1, (b) unshown, as 5.8.
- S9 the dispatch: unchanged from 5.8 (25 and the `nopl' at the tag
  test, against 27): -1, credit -2 and the pad +1, now "the
  jump-erratum padding" (5.9).
- S10 the arity: `movzwl; cmp; jb' (the minimum), the target's and the
  maximum's loads, `cmp $0x8; ja', `cmp; jae' and `jbe' on its flags
  (count against the maximum, and argbuf's test) (9) against
  funcall_subr's 11 and its target load: -3, credit.  (a) S21 done.
- S11 the call: the arguments' address reloaded, the target and the
  maximum moved, `call' (4), call_fixed_target's `cmp $0x8; ja', `jmp
  *', a[0], tail `jmp' (5) against Ffuncall's call of funcall_general
  (4), funcall_general's moves and tail `jmp' (4), funcall_subr's
  bound and PIC table (7), a[0] and tail `jmp' (2): -8, credit.
- S12 the exit: the answer moved, the backtrace block and length, the
  index test `cmp; jae', the mark `testb; jne', truncate's compare
  with the spilled depth plus one (with the spill, 3), the
  owns-nothing `cmpq; je', the length's store from the depth's slot
  (2), the depth's `decq', `jmp' to the epilogue (17) against 4
  (G/eval.c 3095-3098, the depth's decrement counted in S4): +12.
  Classes: the index test 2, kept by S21's terms; truncate's compare
  and its spill 3, (b) shown, the tolerance of frames left above the
  record (S21's terms keep truncate_backtrace_frames); the
  owns-nothing test 2, (c) A2.3 (as F17); the record's address of 5.8
  now made at the record (`shl' in S8), credit; unclassed, to name:
  the answer's move 1, the length's store from a slot 1 (5.8's "(b),
  unshown"), the block and length loads 2 against GNU's base load 1,
  the `jmp' 1.
- S13 the plist entry: 7 against 6, +1, as 5.8 ((b) the unbound test,
  adopted name 5; (b) shown, the tag's form; credit endbr64 and lea).
CORRECTION, unfinished: these pieces do not yet sum to the measured
-17.  Recounted from the listing, S10 is 10 against 12 (-2, not -3)
and S12 15 against 4 (+11, not +12), and the pieces then sum to -21:
the GNU side above counts some instructions twice (funcall_general's
tail-call moves in S1 and in S11; Ffuncall's args[0] load, which 5.8
puts in S9, in S11's call), 158 against GNU's 153, and Emaxx's side
counts 137 against 136.  The table must be redone against h472a's own
listing with 5.8's exact grouping of GNU's 153 before it is used; the
classes above stand for the pieces they name.  Unshown on the path:
S8's 1 and S12's single instructions.

## 7. Status (stopped at the context limit, at a commit boundary)

Done: the guard 030abae8; the change 77daca3b (pushed to wip/r472).
`funcall-subr' and `funcall-native' meet their targets.
Left, in order:
1. The cost condition fails on native-mapcar (+38.1), native-maphash
   (+10.0), native-apply (+2.9), from the byte-code path through the
   functions the dispatch is inlined into (section 5).  Fix it before
   landing: next forms to try are the subr arm's exit and arity path
   kept out of the loops' functions (e.g. the subr and native arms not
   in line in invoke_native_mapcar, maphash's entry and Fapply, as
   GNU's mapcar1 calls Ffuncall out of line), or a form of the arm
   whose code LLVM allocates as the base's; then re-measure every
   native probe.
2. On the final head: probes.sh (label r472-h, same length as r472-b)
   and startup four runs; fn.py for any probe still dearer (PAD min and
   1000).
3. Check section 6's sum against the final head's own listing and
   name the three single unshown instructions or try forms for them.
4. The full gate at landing.

## 8. Continued (a second implementer, from 77daca3b)

Brief r472b: the cost condition first (native-mapcar +38.1,
native-maphash +10.0, native-apply +2.9 at 77daca3b), by GNU's forms
only; then the final head's checks.  Same worktree, branch and runner
(scratch/r472/run.sh, sbuild.sh); drafts bin/s472g.., every bin
directory name five characters.

The base again, this session (np/np-b472a-2.txt): native-funcall-subr
217.1, native-funcall-native 201.2, native-funcall 351.2, native-mapcar
4,761.8, native-maphash 3,166.2, native-apply 561.2, native-base 51.1:
the earlier session's figures to 0.1.

### 8.1 s472g: funcall_subr's whole body in one function apart

GNU: funcall_subr (eval.c 3136-3194) is a function of its own (lisp.h
4854), which Ffuncall reaches through funcall_general; Ffuncall keeps
the record (3086) and the exit (3095-3098).  s472g (runtime.rs.s472h's
subr arm; scratch): `invoke_plain_builtin_funcall' keeps the entry
tests, S6's exclusion, the record and the shared exit, and calls
`funcall_subr(active, subr, arguments)', `#[inline(never)]', which
holds the count tests in funcall_subr's order, the argbuf, the switch
on the maximum (`switch_on_max_args', in line there;
`call_fixed_target' its out-of-line form for `call_word_target's
callers) and aMANY, and the arity error.  The error is signalled as
xsignal is, not returning: `signal_plain_funcall_arity' -> `!' settles
it (signal_or_quit with the frame recorded) and jumps by
prepare_helper_exit and jump_nonlocal to the handler or the call's
escape, whose unwinding pops the frame and restores the depth
(prepare_nonlocal_exit), so that the caller's exit is not reached
after it.  (A returning error path would fall into the exit, whose
`lisp_eval_depth--' would follow the depth the unwinding restored:
the only state where remember_helper_error returns is a null escape,
a test's own frame.)

s472g (np-s472g.txt): funcall-subr 199.2, funcall-native 195.2,
funcall 352.1, mapcar 4,799.6, maphash 3,176.1, apply 563.1, base
51.2.  The loops still rise.  invoke_native_mapcar 901.09 to 938.96 a
unit, per element (lst/b472a-2-mapcar.txt, lst/s472g-mapcar.txt):
the callee's header computed into %r12 and moved to %rdx for the
byte-code arm's call where the base computed it into %rdx (+1); the
byte-code arm's answer `test; je fallback; jmp' where the base had
`test; jne' (+1); the loop's bound `mov 0x68(%rsp),%rdx; cmp' where
the base compared with the slot (+1); one executed `nopl' and
`cs'-prefix padding in the cdr block (+0.9, the jump-erratum
alignment): 3.9 an element, as at 77daca3b.  The function is smaller
than the base's (0x905 bytes against 0xa71): what moves is the
allocation and placement of the loop around the in-line arms' code,
not its size.

### 8.2 s472h and s472i: the arms out of line in the subrs that call Ffuncall

GNU's mapcar1 (fns.c 3351, call1), Fmaphash (5980, call2) and Fapply
(eval.c 2765) call Ffuncall out of line; in GNU's binary mapcar1 calls
Ffuncall.  Emaxx's loops hold `plain_native_funcall' in line, with the
byte-code arm already a call (invoke_plain_bytecode_funcall,
`#[inline(never)]') but the native and subr arms in line.  The form:
`plain_native_funcall::<ARMS_IN_LINE>', true in Ffuncall's own entry
(direct_native_funcall, whose arms stay its code) and false in
`native_funcall_in_subr' (mapcar1, Fmaphash, Fplist_member's callers)
and Fapply, where the native and subr arms are calls of
`invoke_plain_native_funcall_apart' and
`invoke_plain_builtin_funcall_apart' (`#[inline(never)]' wrappers of
the arms).  No table, cache or fast path; the dispatch is the same.

s472h (s472g's subr arm with the arms apart; runtime.rs.s472h):
funcall-subr 199.2, funcall-native 195.1, funcall 352.2, mapcar
4,757.3, maphash 3,145.1, apply 560.1, base 51.2.  The condition is
met.

s472i (77daca3b's subr arm, the s472d form, with the arms apart;
runtime.rs.s472i): funcall-subr 193.2, funcall-native 193.2, funcall
352.2, mapcar 4,757.7, maphash 3,145.1, apply 560.1, base 51.1.  The
condition is met at 6.0 less on funcall-subr and 1.9 less on
funcall-native than s472h: s472i is kept (the brief: the form that
meets the condition at the least cost to both).  funcall_subr's body
apart (s472g/h) is GNU's form of the function, but in Emaxx it adds a
call level under direct_native_funcall where the s472d form already
has the switch apart (call_fixed_target) and its count tests in the
caller's frame; both forms signal the arity error from the frame.

Head 4039bc46 "fns.c: mapcar1, Fmaphash and Fapply call native
Ffuncall's arms apart" (pushed): s472i's code with comments; bin/h472b
built from it (build.log: the commit, a clean tree), whose .text is
s472i's byte for byte.  Its message has one body line of 73 columns
(the rule is 72); it is pushed and is not amended.

### 8.3 probes.sh finds 4039bc46 failing: native `mapcar' of a subr

The final checks on 4039bc46 (bin/h472b): every native probe within
0.5 of the base but funcall-subr 193.1, funcall-native 193.0, funcall
352.1 (+1.0), mapcar 4,757.7, maphash 3,145.1, apply 560.1 (np-h472b.txt
against np-b472a-3.txt, the base again).  But probes.sh (r472-h, kept
as scratch/r472/probes-r472-h-4039bc46.txt) has native-mapcar 2,994.8
to 3,102.9: env/probes/native-mapcar.el maps the subr `1+' over eight
elements, and the subr arm's call apart costs 13.5 an element.  So
4039bc46 fails the condition; it was committed before probes.sh ran.

probes.sh's three native probes on each build (scratch/r472/pm.sh,
unit.py, work directories pm-TAG of one length; pm.txt):

| build | mapcar (subr) | funcall | apply |
|---|---|---|---|
| b472a (base) | 2,994.9 | 389.2 | 389.1 |
| h472a (77daca3b) | 3,009.1 | 390.1 | 390.1 |
| s472g | 3,049.0 | 390.1 | 390.1 |
| s472h | 3,150.7 | 390.1 | 390.1 |
| h472b (4039bc46) | 3,102.9 | 390.1 | 390.1 |
| s472k | 2,955.8 | 390.1 | 390.1 |

77daca3b itself is +14.2 there: the loop's common code (the bound's
reload, the padding: 1.9 an element in 8.1's listing) rises on every
element whatever the arm.

### 8.4 s472k: the native arm alone apart

s472k (runtime.rs.s472k): 77daca3b's subr arm in line in every caller,
the native arm a call in mapcar1's, Fmaphash's and Fapply's
(`plain_native_funcall::<NATIVE_ARM_IN_LINE>', false there).  Tools
probes (np-s472k.txt): mapcar (byte code) 4,754.6 (-7.2), maphash
3,166.1 (-0.1), apply 563.2 (+2.0), funcall-subr 193.1, funcall-native
193.1, funcall 352.1 (+1.0); probes.sh's mapcar (subr) 2,955.8
(-39.1).  So the native arm in line is what moved the loops' code at
77daca3b, not the subr arm.  apply is at the limit, +2.0, not above
it: fn.py (scratch fn-apply) gives apply's entry native_subr_0908 175
to 177 in PAD min (561.2 to 563.1) and in PAD 1000 (561.1 to 563.2),
no other function moving; its listing (lst/b472a-3-apply-ops.txt,
lst/s472k-apply-ops.txt) shows a register move more (`lea
0x8(%r13),%r9; mov %r9,%rcx') and the byte-code arm's answer `cmp;
jne; jmp' where the base had `test; je' (the padding is one 2-byte
`xchg' against one `nop').  s472i's form (both arms apart) has apply
560.1 but costs mapcar of a subr 13.5 an element; a form with the subr
arm apart in Fapply alone and in line in the loops would be a third
mode of the same call, chosen per caller by measurement: not tried.

### 8.5 `funcall-subr''s path on the final code, against GNU's (section 6 redone)

The final code's listing (s472k, whose path is h472b's instruction for
instruction but addresses: lst/s472k-fs-ops.txt, lst/h472b-fs.txt):
136 a call, direct_native_funcall 121, call_fixed_target 8,
`symbol-plist''s entry 7, against GNU's 153 in 5.8's grouping (Ffuncall
61, funcall_general 47, funcall_subr 39, Fsymbol_plist 6;
scratch/r470/acct/gnu-native-funcall-subr-ann.txt).  Measured:
(193.1 - 51.1) - (209.0 - 50.0) = -17.0; the pieces sum to -17.

| Piece | Emaxx | GNU | Size | Class |
|---|---|---|---|---|
| S1 frames | six pushes, `sub', the two argument moves, the answer's `mov', `add', six pops, `ret' (18); call_fixed_target's `sub; add' and its target `mov' (3) | 14 + 21 + 18 | -32 | credit |
| S2 the count test | `test; jle' | | +2 | (b), recorded |
| S3 the context | ACTIVE_CALL's 3, the pointer, its spill, the state; after the subr the pointer and the state (8) | 4 | +4 | bound 3; (b) the spill across the subr, S-DERIVED's, +1 |
| S4 quit, depth, next call | 9 | 14 | -5 | credit |
| S5 Edebug | `mov 0xef8; test; je' | | +3 | (c) A2.3 |
| S6 backtrace-eval | `cmp; je' | | +2 | (c) A2.3 (5.8's pad gone) |
| S7 maybe_gc | 5 | 2 | +3 | (a) S26 for 2; (c) A4.3 1 |
| S8 the record | the arguments' `lea' and spill, the count's `lea', the block, the length, `cmp; je', the shape's `movabs; or', the index's `mov; shl', four stores, the arguments' reload, the depth's spill, the length's `inc; mov' (19) | 19 | 0 | (5.8's +1 gone; the address is made here) |
| S9 the dispatch | 25 and a `nopl' | 27 | -1 | credit -2; the jump-erratum padding +1 (5.9) |
| S10 the arity | the minimum `movzwl; cmp; jb', the maximum's `movzwl', `cmp $8; ja', `cmp; jae' and `jbe' on its flags (9); call_fixed_target's `cmp $8; ja; jmp *' (3) | 18 | -6 | credit; (a) S21 done |
| S11 the call | the target's load, the arguments' address reloaded, the target and the maximum moved, `call', the word moved (6); a[0], tail `jmp' (2) | 6 | +2 | (b), unshown, the arguments' address reloaded +1 (as 5.8); (b), shown, the target passed to the switch apart +1 (forms tried: the switch in line, s472c, and funcall_subr apart, s472g/h) |
| S12 the exit | the depth plus one spilled at the record (1); the block, the length; the index test `cmp; jae'; the mark `testb; jne'; truncate's `cmp; jne'; the owns-nothing `cmpq; je'; the depth reloaded and stored as the length (2); `jmp' to the epilogue (14) | 4 | +10 | S21's terms, the index test and the length it reads 3; (b), shown, truncate's compare 2 (5.8); (c) A2.3 the owns-nothing test 2; (b), unshown, the depth reloaded for the store 1 (5.8's), the depth plus one's spill 1, the `jmp' to the shared epilogue 1 |
| S13 `symbol-plist''s entry | 7 | 6 | +1 | as 5.8 |

Sum: -32 + 2 + 4 - 5 + 3 + 2 + 3 + 0 - 1 - 6 + 2 + 10 + 1 = -17.
Unshown on the path, named (no form tried for them): S11's arguments'
address reloaded; S12's depth plus one spilled at the record, the
depth reloaded for the length's store, the exit's `jmp' to the shared
epilogue.

### 8.6 The final head (2a52ca2d, bin/h472c) and its checks

2a52ca2d "eval.c: native Ffuncall's subr arm in line again in mapcar1's
callers" (pushed): s472k's code, the const named NATIVE_ARM_IN_LINE,
comments.  bin/h472c built from it (build.log: 2a52ca2d, a clean
tree); its .text is s472k's byte for byte, so s472k's runs below are
the head's.  rustfmt clean, clippy `--all-targets --all-features -- -D
warnings' clean (clippy-h2.log).  The 49 related cli_parity tests (the
guard among them) pass plain and under EMAXX_GC_VERIFY=1
(cli-k-plain.log, cli-k-verify.log); the native_comp library tests,
235, pass plain and under EMAXX_GC_VERIFY=1 (lib-k.log,
lib-k-verify.log).  (On 4039bc46 the same passed: cli-final-*.log,
lib-final*.log.)  round_audit --base bd856f8b: HARD findings 0;
summary 1, 588 changed lines, tests +1/-0, assertions +1/-0
(audit.txt).

Every native probe, base again (np-b472a-3.txt) against the head
(np-s472k-f.txt): within 0.5 but funcall-subr 217.1 to 193.1 (GNU
209.0), funcall-native 201.1 to 193.1 (GNU 207.0), funcall 351.2 to
352.1 (+0.9), mapcar 4,761.8 to 4,754.7, apply 561.1 to 563.1 (+2.0,
8.4).  `funcall-subr' against GNU -17.0 (5.7's bound 3.5).

probes.sh, r472-h against r472-b (the earlier session's base run;
labels of one length, bin directories b472a and s472k): native-funcall
389.1 to 390.1, native-apply 389.1 to 390.1, native-mapcar 2,994.8 to
2,955.8, mapcar-bc 33,689.8 to 33,700.1, lex-rec 43,531.5 to 43,537.1,
callint 1,162,558.3 to 1,160,346.9, callint-p 16,039.6 to 16,041.8, the
rest within 0.6; startup 111,515,933 to 111,493,633.  The three above
2, again in this session with unit.py (recheck.txt, work directories
of probes.sh's length): mapcar-bc 33,695.2 to 33,702.3, lex-rec
43,530.8 to 43,538.6 (77daca3b's release: 43,530.7), callint-p
16,039.7 to 16,040.3.  fn.py (fn-final.txt), PAD min and 1000:
mapcar-bc's differences are the probe's fixed costs left over by the
subtraction, with signs that differ between the environments
(HashMap<String, i64, RandomState>::insert, randomly seeded, -2.8 to
2.9 and 0.4 to 3.2; pdumper_load); no function of its loop moves.
lex-rec, which runs no native code, rises in the collector's
conservative stack scan only: live_small_vector_holding +3.0 and
+1.6, mem_find +1.2 and +1.0, conservative_values' closure +1.1 and
+0.9, code the change does not touch, whose work is the words it finds
on the stack; by the strict rule (no function rises) it is not shown
as layout, and no source form on its path exists to try.  Startup,
four runs each side in this session: the head 111,457,763 to
111,460,724, the base 111,477,505 to 111,480,451.

## 9. Status (stopped at the context limit, at a commit boundary)

Done: the guard 030abae8; the change 77daca3b; 4039bc46 (both arms
apart, which probes.sh's native-mapcar showed failing, +108); the
fix 2a52ca2d (the native arm alone apart), pushed to wip/r472.  Every
native probe meets the condition (apply at +2.0, its limit); the
funcall targets are met; the guard, the related tests and the library
tests pass on the head.
Left, in order:
1. The landing side's decision on lex-rec (+7.8 in the collector's
   conservative scan, a probe with no native code) and on apply at
   exactly +2.0; a form with the subr arm apart in Fapply alone is
   untried (8.4).
2. The four unshown single instructions of 8.5, named, no form tried.
3. The full gate at landing.

## 10. The review's findings (fix pass, brief r472-fix)

### Status: stopped before any work, at the context limit

The fix pass arrived after the second implementer's context was past
the brief's 60%.  Following the context rule, I made no change: the
branch stays at 2a52ca2d (pushed, clean), and the review's scratch
has not been measured again in this session.

The reviewer's figures (scratch/r472rev/np/q8.txt; unit.py, a unit):

| probe | GNU | b472a | h472a (77daca3b) | h472b (4039bc46) | h472c (2a52ca2d) |
|---|---|---|---|---|---|
| native-mapcar-nat | 4,688.8 | 3,103.5 | 3,191.5 | 3,359.1 | 3,365.8 |
| native-maphash-nat | 1,938.0 | 1,456.2 | 1,506.1 | 1,695.1 | 1,726.2 |
| native-apply-nat | 415.0 | 430.2 | 420.1 | 434.2 | 439.1 |

Left, in order, for the next implementer (brief r472-fix):
1. F3 decides the code.  Measure the three native-callee probes
   (scratch/r472rev/probes/*.el) on b472a and the head in your own
   session.  Then from the listings find where each path's cost comes
   from at 77daca3b (both arms in line: mapcar-nat +88 already) and at
   2a52ca2d (the apart native arm's call, its prologue and the values
   it derives again; and the native arm's fixed call through
   call_fixed_target out of line since s472d, where the base made the
   call through call_word_target).  Forms the brief and this log point
   to, each built and measured on every covered probe (every native
   probe, the three -nat probes, probes.sh, funcall-subr within 5.7's
   bound, funcall-native not above 201):
   (a) the native arm's fixed call made as the base made it, in line,
       with only the subr arm calling call_fixed_target out of line
       (funcall_subr's switch is the subr arm's alone), first with
       77daca3b's per-call-site choice (both arms in line everywhere),
       because sections 8.1 and 8.4 found the native arm in line moved
       the loops' byte-code path (mapcar +38, maphash +10), so (a)
       may change that;
   (b) (a) with the native arm apart in the loops, as 2a52ca2d does;
   (c) the shared exit's cost in the loops, as the listings show.
   Runner and helpers: scratch/r472/run.sh (tools probes), pm.sh
   (probes.sh's native probes), cgi.py (COMPACT=1 listings), sbuild.sh
   (bin/TAG, five characters).  Commit no form that leaves any covered
   probe above the base by more than 2; if none qualifies, report each
   form's figures and the cheapest trade.
2. F2 and F4 comments on the code kept: Fplist_member among the
   callers whose native arm is a call; call_fixed_target's tail call
   only for a maximum of at most six; leave_marked_native_funcall
   without do_debug_on_call.  Give them their own commit if no code
   changes.
3. F1 (ii): the unshown single instructions of 8.5 (the arguments'
   address reloaded, the depth plus one spilled, the depth reloaded
   for the length's store, the `jmp' to the shared epilogue, or
   whatever the final listing shows), each shown by a GNU form built
   and measured, or removed.  F1 (i): whether the exit's index test
   and its length load (3) go with S22 on the subr arm as F16 does on
   the byte-code arm, or are named for the landing side.
4. On the code kept: the guard and the 49 related cli_parity tests,
   plain and under EMAXX_GC_VERIFY=1; the native_comp library tests;
   every native probe; the three -nat probes; probes.sh (label
   r472-k); startup, four runs; fn.py for any probe still dearer; the
   leftover table; round_audit --base bd856f8b.

### 10.1 A third implementer: the measures again, and where F3's cost comes from

Same worktree and branch, from 2a52ca2d (clean).  Runner
scratch/r472/fix/run.sh (run.sh's measure: keep.py, the minimal
environment, 100,000 and 300,000, a unit the difference over 200,000,
one valgrind at a time; the review's three probes copied into
scratch/r472/probes/, callgrind files kept for the funcall, mapcar,
maphash and apply probes), key.sh (the probes a draft is judged on
first), pm.sh (probes.sh's native-mapcar of the subr `1+', native-funcall
and native-apply by unit.py, work directories fix/pm-TAG of one
length); drafts in bin/s472m.. (sbuild.sh, five characters).
Results in scratch/r472/fix/np/ and fix/pm.txt.

This session, base b472a and head h472c (np-b472a.txt, np-h472c.txt):

| probe | base | head |
|---|---|---|
| native-mapcar-nat | 3,103.4 | 3,365.9 |
| native-maphash-nat | 1,456.2 | 1,726.1 |
| native-apply-nat | 430.1 | 439.1 |
| native-funcall-subr | 217.1 | 193.1 |
| native-funcall-native | 201.1 | 193.1 |
| native-funcall | 351.1 | 352.2 |
| native-mapcar | 4,761.8 | 4,754.6 |
| native-maphash | 3,166.2 | 3,166.1 |
| native-apply | 561.2 | 563.1 |
| native-base | 51.2 | 51.1 |
| probes.sh native-mapcar (subr) | 2,994.8 | 2,955.8 |
| probes.sh native-funcall | 389.1 | 390.1 |
| probes.sh native-apply | 389.1 | 390.1 |

The review's figures to 0.1.

Where the native callee's cost comes from (listings fix/lst/, from the
review's kept callgrind files of mapcar-nat; by function a unit, ten
elements):
- The base: the native arm in line in invoke_native_mapcar, and
  call_word_target in line there too (LLVM's choice: it has no inline
  attribute, and mapcar1's count is the constant 1), so the fixed call
  is `movswq 0x12; cmp $1; jne' (the maximum against the count), the
  word's load and `call *%rax' to the callee: no call of the switch.
  In direct_native_funcall and in Fapply, whose counts are not
  constants, LLVM called call_word_target out of line (11 a call on
  funcall-native, 13 on apply-nat), with the convention word.
- 77daca3b (both arms in line, the native arm's fixed call through
  call_fixed_target, `#[inline(never)]', since s472d): mapcar-nat +88
  a unit, 8.8 an element, the switch's call (its `sub; cmp; ja; jmp *;
  the word; add; tail jmp', 8) and the argument moves for it where the
  base called the callee in line.
- 2a52ca2d (the native arm apart in mapcar1's, Fmaphash's, Fapply's
  and Fplist_member's callers): invoke_native_mapcar 1,593.1 to 955.8,
  plus invoke_plain_native_funcall_apart 820.0 and call_fixed_target
  80.0: +26.3 an element.  The call (five argument moves, `call', the
  Option's `test; je; jmp': 9), the arm's frame (six pushes and pops,
  `sub', `add', `ret': 15), what the arm derives again out of line
  (the interpreter from ACTIVE; `admits' for a count that is no longer
  a constant: `cmp $6; ja; movzbl; bt; jb' against the base's
  `movzbl; test $2; jne'; the count against the maximum in a register
  pair), and call_fixed_target's 8 against the base's direct call;
  less the base's `Result' at the exit (`movq $0' and `cmpq $1; jne').
  maphash-nat is the same per entry (+27.0: the entry 1,382 to 742,
  the arm 820, the switch 90); apply-nat +9.0 (the entry 273 to 203,
  the arm 82, the switch 10, where the base called call_word_target,
  13).

### 10.2 The forms tried (figures a unit; base b472a in brackets)

| probe | base | s472m | s472n |
|---|---|---|---|
| native-mapcar-nat | 3,103.4 | 3,047.7 | 3,091.4 |
| native-maphash-nat | 1,456.2 | 1,406.1 | 1,406.1 |
| native-apply-nat | 430.1 | 420.2 | 424.1 |
| native-funcall-subr | 217.1 | 194.1 | 191.2 |
| native-funcall-native | 201.1 | 192.2 | 197.1 |
| native-funcall | 351.1 | 353.1 | 352.2 |
| native-mapcar | 4,761.8 | 4,756.2 | **4,800.0** |
| native-maphash | 3,166.2 | **3,176.1** | **3,176.2** |
| native-apply | 561.2 | **567.1** | 563.2 |
| native-base | 51.2 | 51.1 | 51.1 |
| probes.sh native-mapcar (subr) | 2,994.8 | 2,965.3 | **3,000.9** |
| probes.sh native-funcall | 389.1 | 391.1 | 390.1 |
| probes.sh native-apply | 389.1 | 391.1 | 390.1 |

(Bold: above the base by more than 2.)

- s472m (runtime.rs.s472m): (a) with 77daca3b's choice, both arms
  in line in every caller (the const generic true everywhere), and
  the native arm's fixed call the switch in line
  (`switch_on_max_args', `#[inline(always)]', the match of
  call_fixed_target, which is now that switch out of line, called by
  the subr arm and by call_word_target's other callers).  The native
  callee's paths are cheaper than the base's on all three (mapcar1
  calls the callee directly again, `cmp $1; jne' then `call *%rax').
  But native-maphash +9.9: one `jmp' an entry, the byte-code arm's
  answer `test $1; je fallback; jmp merge' where the base had `test;
  jne merge' and fell into the fallback: block placement puts the subr
  arm's first block (the backtrace-eval test and the entry tests,
  whose failures fall into the fallback) between the byte-code arm's
  call and the fallback, as 77daca3b did (and s472d in
  direct_native_funcall).  native-apply +5.9: Fapply's frame grows
  0xd8 to 0xf8 (the in-line switch's outgoing words for `a7' and `a8')
  and its registers move (three moves more, a spill's slot).
  native-funcall +2.0: direct_native_funcall's frame 0x78 to 0x88 for
  the same words, and two executed pads.
- s472n (runtime.rs.s472n): the native arm's fixed call made exactly
  as the base made it: `call_word_target' with no inline attribute
  again and its fixed arm the switch in line, so LLVM chooses per call
  site as it did at the base.  LLVM no longer takes the base's choice
  in mapcar1 (it calls call_word_target out of line in the four
  callers): mapcar-nat only -12.  The byte-code paths move again:
  native-mapcar +38.2 (as 77daca3b), maphash +10.0 (the same `jmp'),
  apply +2.0; probes.sh's native-mapcar of a subr +6.1.
- s472p (runtime.rs.s472p, on s472m): Ffuncall's record and exit
  once for both kinds of subr, as Ffuncall records and exits once
  around funcall_general (one `invoke_plain_subr_funcall': each kind's
  decline first, the native function's count, a DEFUN's backtrace-eval
  exclusion, then the entry tests, the record, the call of the kind,
  the exit).  Worse everywhere: mapcar-nat 3,111.7, maphash-nat
  1,426.1, apply-nat 425.1, funcall-subr 203.1, funcall-native 195.2,
  funcall 353.1, mapcar **4,800.1**, maphash **3,186.1**, apply
  **567.1**, base 51.1; probes.sh's mapcar of a subr **3,033.5**,
  funcall 391.1, apply 391.2.
- s472q (runtime.rs.s472q, on s472m): the subr arm's backtrace-eval
  exclusion after the entry tests (`plain_bcall_entry', the collection
  test, then S6's test), to change which decline falls into the
  fallback.  Worse: mapcar-nat 3,086.8, maphash-nat 1,416.1, apply-nat
  421.2, funcall-subr 195.1, funcall-native 192.2, funcall 353.2,
  mapcar **4,775.3**, maphash **3,186.1**, apply **567.1**, base 51.1;
  probes.sh's mapcar of a subr 2,980.4, funcall 391.1, apply 391.2.
- s472r (runtime.rs.s472r, on s472m): the native arm's maximum told
  to the compiler as at most six (`std::hint::assert_unchecked', as
  funcall_subr's `eassume (numargs >= 0)' tells GCC; the register
  counts admit no fixed maximum above six, refresh_register_counts,
  and `call's padded buffer of six already rests on it), so the
  in-line switch has no `a7' or `a8' arm and no outgoing stack words.
  mapcar-nat 3,048.5, maphash-nat 1,396.1, apply-nat 419.1,
  funcall-subr 193.2, funcall-native 188.2, funcall 352.1 (+1.0),
  mapcar 4,756.8, maphash **3,176.2**, apply **567.2**, base 51.1.
  direct_native_funcall's frame is 0x78 again.  Left: maphash's
  `jmp' (s472m's), and Fapply +6.0 (listing against the base's: the
  spread count's `cmovbe' through a register and back, +1; the words'
  address and count saved to slots after the record, +2 against the
  base's one reload; the byte-code arm's two arguments made into
  callee-saved registers and moved, +2; `jmp' over the fallback, +1):
  the in-line native arm's registers in Fapply, whose count is not a
  constant (the base called call_word_target out of line there).
- s472s (runtime.rs.s472s, on s472r): the DEFUN arm before the native
  arm under the SUBRP test (the same test, its branches swapped).
  The same code as s472r (every probe within 0.1: mapcar-nat 3,048.4,
  maphash **3,176.1**, apply **567.1**; probes.sh 2,966.0, 390.1,
  390.1): LLVM orders the blocks as before.
- s472t (runtime.rs.s472t, on s472r): Fapply's native arm in line but
  its fixed call `call_word_target' with no inline attribute (s472n's
  form there, which LLVM calls out of line with the convention word,
  as the base did in Fapply), the switch in line in the other callers
  (`RegisteredNative::call::<SWITCH_IN_LINE>', the const generic false
  in Fapply alone, a per-call-site choice as 2a52ca2d's):
  mapcar-nat 3,048.4, maphash-nat 1,396.2, apply-nat 424.1,
  funcall-subr 191.1, funcall-native 188.1, funcall 352.1 (+1.0),
  mapcar 4,756.9, maphash **3,176.2** (+10.0), apply 563.1 (+1.9),
  probes.sh's mapcar of a subr 2,950.0, funcall 390.2, apply 390.2.
  Every probe measured meets the condition but native-maphash.

The `jmp' is in every form with the native arm in line and S21's subr
arm (77daca3b, s472m, s472n, s472r, s472s, s472t; s472q and s472p
worse): mapcar1's byte-code path has it too (s472t: `test $1; je
fallback; jmp merge' after invoke_plain_bytecode_funcall's call, +10 a
unit, which mapcar's other savings cover, -4.9 in all), Fmaphash's is
not covered.  Its cause is block placement: the fallback (the full
path's call) is laid out after the subr arm's first blocks (S6's test,
the depth's, the pending signals', whose failures fall into it), not
after the byte-code arm's answer, which then jumps over them to the
merge.  At the base the subr arm began with its four count tests,
which made its entry tests' failures rarer by LLVM's static estimate;
at 2a52ca2d the native arm's call apart shares the byte-code arm's
`test' of the answer, whose failure then outweighs them.  No GNU form
of the arms found moves it: the order of S6's test (s472q), the
order of the two kinds (s472s), one record and one exit (s472p).  A
cold mark on the declines (GNU has none) or a likelihood hint is
excluded by the brief.

F3's result: NO FORM MEETS THE WHOLE CONDITION.  The least-cost trade
is s472t: every covered probe measured within 2 of the base but
native-maphash +10.0 (one `jmp' an entry, a byte-code callee from
native `maphash'), against 2a52ca2d's mapcar-nat +262.5,
maphash-nat +269.9, apply-nat +9.0; s472t is also cheaper than
2a52ca2d on funcall-subr (191.1), funcall-native (188.1), the three
native-callee probes and probes.sh's mapcar of a subr (2,950.0).  Not
measured on s472t: the rest of probes.sh, startup, the other native
probes.  By the brief no form is committed: the branch stays at
2a52ca2d's code, and the trade (2a52ca2d's or s472t's) is the landing
side's to decide.  s472t's source is scratch/r472/fix/runtime.rs.s472t
(its patch against s472r, patch-t.py; s472r's against s472m,
patch-r.py).

### 10.3 F2 and F4: 9259a250

9259a250 "Comments: native Ffuncall's arms apart, the switch, the
marked exit" (comments only; pushed): plain_native_funcall's comment
and invoke_plain_native_funcall_apart's name Fplist_member's predicate
among the callers whose native arm is a call (F2), and the comment
states the trade F3 found, the natively compiled callee's 26 and 27
an element on native `mapcar' and `maphash' and 9 on `apply' (the
review's correction of F3, since no form removes it); call_fixed_target's
tail call is for a maximum of at most six (`a7' and `a8' are calls);
leave_marked_native_funcall's record is one `backtrace-debug' marked,
do_debug_on_call marking none of the plain arms' records (F4).
rustfmt clean; clippy `--all-targets --all-features -- -D warnings'
clean (fix/clippy-c.log); the guard passes plain and under
EMAXX_GC_VERIFY=1 (fix/guard-c-plain.log, guard-c-verify.log).

### 10.4 F1 on the code kept (2a52ca2d's code; 8.5's listing and table)

(ii) The four single instructions 8.5 left "(b), unshown":
- S11, the arguments' address reloaded for the switch's call (`mov
  0x10(%rsp),%rdx'): s472g (8.1: funcall_subr's whole body a function
  apart, GNU's form of the function, called with the arguments) passes
  to its call the register it reloaded the address into for the
  record (`mov 0x18(%rsp),%rdx'), so the second reload goes there;
  funcall-subr 199.2 against 193.1.  (b), shown: GNU's form that
  removes it costs 6 more.
- S12, the depth plus one spilled at the record (`mov %rdx,0x20(%rsp)',
  truncate's compare's operand): s472g keeps the depth plus one in a
  callee-saved register (`lea 0x1(%r13),%rbp', `cmp %rbp,%rax'), no
  spill; the same 6 more.  (b), shown, as the first.
- S12, the depth reloaded for the length's store (`mov 0x8(%rsp),%rax;
  mov %rax,(%rdi)'): s472g keeps it (it spills the depth after the
  call to reload it).  s472u (runtime unchanged; variables.rs:3503
  truncate_backtrace_frames's innermost case popping as GNU's
  `specpdl_ptr--', `set_len(frames.len() - 1)', patch-u.py): the
  instructions of funcall-subr's path are 2a52ca2d's but addresses
  (lst/h472c-fs-n.txt, s472u-fs-n.txt; funcall-subr 193.2,
  funcall-native 193.1, funcall 352.2, base 51.1): LLVM rewrites the
  length less one as the depth the compare found equal to it, and
  stores it from its slot.  (b), shown: LLVM's code of GNU's form.
- S12, the `jmp' to the shared epilogue: s472g keeps it (`decq; jmp'),
  as does every form of 10.2.  (b), shown: LLVM's code of GNU's form.
  (The label of 8.5's S11 "(b), shown" piece is the review's: the
  answer's move into %r14, which pairs with S1's move back.)

(i) The exit's index test (`cmp %rax,0x8(%rsp); jae', 2) and the
length it loads (`mov (%rdi),%rax', 1, which truncate's compare uses
too).  On the byte-code arm S22 removes F16's test because that arm
then ends the call inside run_entered_then's returned arm, where
`RecordedCall's read rests on run_entered_then's compare (F14, which
stays (b)).  The subr arm has nothing to rest an unchecked read on:
between the record and the exit runs a C-ABI subr, and the record's
presence at its index afterwards is a property of every path the subr
can take (the review's Q2: a throw restores a catch's length, at least
the depth plus one; an activation drops the frames its byte ops
record), not of a test this arm or its callee makes.  So the same does
not hold on the subr arm, and no stage removes it: S22 is the
byte-code arm's; S24 (one Ffuncall path, the record made once in
direct_native_funcall before the dispatch) rebuilds the exit for every
arm and is the stage that could take it, but its plan names no such
read.  For the landing side: propose it as a (b) by name, "the subr
arm's exit tests its record's index" (2: Rust's bounds check where
GNU's specpdl_ref_to_ptr (count) trusts COUNT; the length's load stays
for truncate's compare), or give it to S24's design round.

### 10.5 s472t in full against the base (the trade's figures)

Every native probe, base b472a and s472t in this session (fix/np/
np-bfull.txt, np-tfull.txt): within 0.1 but native-funcall-subr 217.1
to 191.1, native-funcall-native 201.1 to 188.1, native-funcall 351.1
to 352.1 (+1.0), native-mapcar 4,761.8 to 4,757.0, native-apply 561.1
to 563.1 (+2.0, at the limit), and **native-maphash 3,166.1 to
3,176.1 (+10.0)**.  `funcall-subr' against GNU's 209.0 and 50.0 (the
rounds' figure): (191.1 - 51.2) - 159.0 = -19.1, within 5.7's 3.5;
`funcall-native' 188.1, under 201.

probes.sh, base again (r472-c) against s472t (r472-t), labels of one
length, bin directories b472a and s472t: native-funcall 389.1 to
390.1, native-apply 389.2 to 390.2, native-mapcar 2,994.8 to 2,950.0,
mapcar-bc 33,696.1 to 33,697.9, interp-ignore 2,910.5 to 2,910.6,
**lex-rec 43,530.8 to 43,535.1 (+4.3)**, dyn-rec 28,624.8 to
28,625.4, apply-11 1,259.7 to 1,259.7, callint 1,162,754.6 to
1,160,046.7, **callint-p 16,039.3 to 16,049.3 (+10.0)**, string-match
2,564.7 to 2,564.7, killall 33,746.5 to 33,746.2, replace-match
30,110.8 to 30,111.2, upcase-unibyte 6,814.7 to 6,815.0.  Startup,
four runs a side (fix/startup.txt): base 111,521,081 to 111,523,757,
s472t 111,470,178 to 111,474,375.
fn.py, base against s472t (fix/fn-t.txt), PAD min and 1000:
callint-p -3.2 and -3.4 in fn.py's environments (memcmp -4.3, -4.4;
live_small_vector_holding +1.2, +1.0), so its +10.0 is probes.sh's
work directory's; lex-rec +3.5 and +3.3, live_small_vector_holding
+4.4 and +3.9 alone, the collector's conservative scan as at 2a52ca2d
(8.6, the review's Q9b).  GNU in this session (np-gnu00.txt):
native-funcall-subr 209.0, native-base 50.0.  The code kept
(2a52ca2d's): funcall-subr (193.1 - 51.1) - (209.0 - 50.0) = -17.0,
funcall-native 193.1.

## 11. Status (the fix pass, stopped at a commit boundary)

Branch wip/r472 at 9259a250 (pushed, clean); its code is 2a52ca2d's.
Done:
- F3: seven forms built and measured (10.2: s472m, s472n, s472p,
  s472q, s472r, s472s, s472t), none meeting the whole condition; none
  committed.  The least-cost trade is s472t (10.5): every covered
  probe within 2 of the base but native-maphash +10.0 (a byte-code
  callee from native `maphash', one `jmp' an entry from block
  placement), with lex-rec +4.3 (the collector's scan, as 2a52ca2d)
  and callint-p +10.0 in probes.sh's directory only (-3.2, -3.4 by
  fn.py); against 2a52ca2d's native callees, mapcar-nat +262.5,
  maphash-nat +269.9, apply-nat +9.0.
- F2, F4 and F3's statement of the trade: 9259a250 (comments).
- F1 (ii): the four instructions shown (10.4); F1 (i): named for the
  landing side (10.4).
Left, in order:
1. The landing side's choice between 2a52ca2d's form (the native
   callee's cost, now stated in the comment) and s472t's (the
   `maphash' jmp); the jmp comes from the plain arms' declines before
   their records (the subr arm's entry tests fall into the fallback),
   which S24 (the record once before the dispatch) removes, so S24's
   design round may settle it.  Taking s472t means its comments
   (runtime.rs.s472t is a draft: `call_word_target's and
   `switch_on_max_args's comments, the generic renamed for the switch),
   the guard and the related tests plain and under EMAXX_GC_VERIFY=1,
   the native_comp library tests and round_audit.
2. F1 (i): the subr arm's exit index test, a (b) by name or S24's.
3. The full gate at landing.

## 12. The landing side: s472t taken, the re-checks

The landing side took s472t, the least-cost trade, over 2a52ca2d's
form: 78ba573d is s472t's code on 9259a250, with
invoke_plain_native_funcall_apart removed (unused once every arm is
in line), the generic renamed SWITCH_IN_LINE and the comments
rewritten.  bin/h472d (78ba573d, dirty 0) has a .text byte-identical
to bin/s472t's, so 10.5's runs are the head's.  Checks on 78ba573d's
tree: rustfmt and clippy (`--all-targets --all-features -- -D
warnings') clean; the 49 related cli_parity tests and the native_comp
library tests (235) pass plain and under EMAXX_GC_VERIFY=1
(scratch/r472/land/); round_audit --base bd856f8b HARD 0.

The re-check (m2/r472-review.md, "Re-check (78ba573d)") passed the
code, F3, the cost on the figures and F1 on h472d's path (134 against
GNU's 153; the four instructions of F1 (ii) still there, each shown),
and failed F6 (two comments) and F5: the Fmaphash jump is no "LLVM's
code of GNU's form, shown", since GNU's form of Fmaphash (the arms a
call, 4039bc46) removes it at a native callee's cost, so a trade.
25cbd70b fixes F6 (comments only); the second re-check passed it, the
trade's record (one figure corrected: the subr arm's call alone is
18.4 an element, 4039bc46 against s472k), the decision not to build
the subr arm alone apart in Fmaphash (it would move about 11 an entry
above the base onto an unprobed path, a subr callee), and D2's and
D3's wording.  The three native-callee probes join env/probes and
probes.sh (native-mapcar-nat, native-maphash-nat, native-apply-nat;
100000 and 300000 runs: at 10000 and 30000 the collections make
native-mapcar-nat read 1,806.4 where 3,049.1 is its unit).
