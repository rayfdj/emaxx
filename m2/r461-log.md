# Round 461: the D4 plan's stage S11, Ffuncall from native code dispatches once (M2, D4)

Worktree /home/user/emaxx-r461, branch wip/r461, from fd98f5aa (round
460's documents over round 459's code).  Plan:
docs/plans/d4-native-subrs.md 5.2 (`native-funcall', `native-funcall-subr',
`native-apply', `native-maphash'), 5.3, S11 (5.4) and 5.7.  GNU:
/home/user/emacs (636f166c).  Base release: bin/b461.  Scratch:
scratch/r461/.  `rt' = src/lisp/native_comp/runtime.rs, line numbers of
fd98f5aa.

GNU: Ffuncall (eval.c 3067-3101) makes its tests (maybe_quit, the
depth), records the frame (record_in_backtrace (args[0], &args[1],
nargs - 1)), maybe_gc, do_debug_on_call when debug_on_next_call, then
funcall_general (3031-3065): `fun = XSYMBOL (fun)->u.s.function' once,
indirect_function for a symbol in the cell, SUBRP && !DYNP ->
funcall_subr, CLOSUREP || DYNP || MODULE -> funcall_lambda (which
receives the function found), else the errors and the autoload retry;
then backtrace_debug_on_exit and the pop.

## 1. The guard (50b4a574)

What round 459's guard (9823a6a8) already has, by call site: funcall of
a subr symbol (`1+'), a void symbol, an interpreted closure object;
apply of subr symbols, the single-argument form, improper lists,
interpreted closures that signal, throw, collect and read frames;
mapcar of subrs, interpreted closures, a byte-code object, a native
symbol (wrong count); maphash of interpreted closures, subrs, a
byte-code object; plist-member with nil, subrs and closures.  Also
native_code_calls_byte_code_through_funcall_as_ffuncall_does and
native_code_calls_apply_as_fapply_does (native callers only).

Added (cli_parity
`native_byte_compiled_and_interpreted_funcall_meets_each_kind_of_function_as_funcall_general'):
callers zz-n (native, no handler), zz-b (byte code), zz-i (interpreted);
call sites funcall, apply (one fixed, a one-element list), mapcar
(two elements), maphash (two entries), plist-member (predicate); callees
by symbol: native fixed (&optional a b), native MANY (&rest), native
dynamic, a subr (`list'), a special form (`if'), byte code, an
interpreted closure, aliases of the native, byte-code and subr ones and
a chain of two, an autoload (re-armed before each call by fset), a
macro, void; objects: the three native functions, the byte code, the
interpreted closure, the subr, the macro, a lambda list, nil.  `funcall'
itself as the callee calling five kinds (the subr arm's frame).
debug-on-next-call before each call site for ten kinds.  Each callee
calls `zz-note' (byte code), which reads `backtrace-frames' and logs
the four frames outside it (unevaluated frames by their argument
count); errors and values printed through a summary (`zz-sh': symbols,
numbers, strings as they are, conses to depth 3, else `type-of').

190 rows; GNU and the base (bin/b461) print the same, plain and under
EMAXX_GC_VERIFY=1, and the cli_parity test passes on the base code both
ways (31 s each).

Found, not this round's: funcall of an autoload object itself,
`(funcall '(autoload "f" nil nil nil) 1)', signals
`(invalid-function (autoload ...))' in Emaxx from every caller (and from
plain `funcall' at top level), where GNU's funcall_general calls
Fautoload_do_load, whose CHECK_SYMBOL of the name signals
`(wrong-type-argument symbolp (autoload ...))'; eval of the same form
agrees with GNU.  The row is left out of the guard and named in its
message.

## 2. The stage

### Before (fd98f5aa, rt 4394-4613; the base's assembly at 0xb7ade0)

`plain_native_funcall' (inline in `direct_native_funcall',
`invoke_native_apply' and `native_funcall_in_subr') called
`invoke_plain_native_funcall' (inline), which read the cell
(`symbol_cell', then `cell().function'), tested NATIVE_COMP_FUNCTIONP
(the tag, PVEC_SUBR and the allocated area bits, one combined test) and
else called `invoke_plain_builtin_funcall' (inline: the PVEC_SUBR mask
again, 4 instructions), and when both answered None the layer called
the out-of-line `invoke_plain_bytecode_funcall', which read the cell
again, tested the tag and PVEC_CLOSURE, and answered an
`Option<Result<NativeWord, LispError>>' the layer tested (None, Ok,
Err: `test', `je', `cmp $2', `jne', then `mov $1', `test', `jne') and
converted, remembering an error after the arm's frame pop.

### The change

`plain_native_funcall' is funcall_general's dispatch: the cell read once
(`symbol_cell', `cell().function'; FUNCTION itself for a non-symbol),
VECTORLIKEP once (`vectorlike_header'), then PVEC_SUBR (one masked
compare of the size word) and inside it the allocated area bits
(native function or a DEFUN's static NativeSubr), else PVEC_CLOSURE;
each arm is given the object as the type found (RegisteredNative of a
NativeFunctionRef, a BuiltinRef of the same address as `builtin_ref'
gives, a ClosureRef) and FUNCTION for the frame.  Anything else (an
alias, a void cell, a list, nil) is None at once for
`invoke_native_funcall', as the three arms' failed tests made it
before.  Each arm answers `Option<NativeWord>': None, with nothing
changed, when its entry tests fail; else the word, or its error
remembered and 0 after `leave_plain_funcall' (the order of before: the
layer remembered after the arm's pop; `remember_helper_error' can jump,
so the frame is popped first).  The byte-code arm stays out of line
(`#[inline(never)]'); it tests `is_bytecode' first (funcall_lambda's
CONSP (AREF (fun, CLOSURE_CODE)) case, an interpreted closure
declining as before), then `plain_bcall_entry' and
`collection_cannot_be_due', in today's order.  The native arm's tests
(admits, admits_many, plain_bcall_entry, collection_cannot_be_due) and
the subr arm's (minimum, UNEVALLED, maximum, backtrace-eval,
plain_bcall_entry, collection_cannot_be_due) are today's, in today's
order.  No new static, cache, table or type; GNU's funcall_general
makes the same two tests (SUBRP, then CLOSUREP) after one read of the
cell.

`invoke_native_apply' and `native_funcall_in_subr' (mapcar1's,
Fmaphash's and Fplist_member's Ffuncall) call `plain_native_funcall',
so each Ffuncall a native entry makes takes the one dispatch.

Tests on the head (gate profile): the round's guard, round 459's guard,
native_code_calls_byte_code_through_funcall_as_ffuncall_does,
native_code_calls_apply_as_fapply_does and
a_native_function_that_takes_a_vector_is_called_as_funcall_subr_calls_it
pass, plain and under EMAXX_GC_VERIFY=1.

## 3. The count and vector test

`direct_native_funcall' and `direct_native_apply' begin with
`argument_count >= 1 && !arguments.is_null()' (base: `test %rdi,%rdi;
setg; test %rsi,%rsi; setne; test; je', 6).  GNU's Ffuncall reads
args[0] and Fapply args[nargs - 1] with no test.

What comp.c passes: emit_limple_call_ref (comp.c 2144-2187) passes
nargs = the callref's argument count and the address of comp.frame[0]
(no argument), of the first argument's frame slot (non-local exits or
speed 0) or of a local array; emit_call_ref (1098-1107) takes the
lvalue's address: never null, never negative.  Emaxx's backend
(src/lisp/native_comp/backend.rs `call_ref', `named_call_ref') does the
same.  So the null half protects nothing native code passes; the count
half matters only for a callref with no argument.

Where a callref of `funcall' or `apply' with no argument can come from
(GNU's comp.el, which Emaxx runs): limplify's byte-call
(`(callref funcall F . ARGS)', comp.el 1333) always has F; the byte
compiler compiles `(funcall)' (and `(funcall #'funcall)', `(apply
#'funcall nil)', which byte-opt reduces to it) as a signal of
`(wrong-number-of-arguments funcall 0)'; comp--call-optim's trampoline
removal (comp--call-optim-form-call, 2852-2864) turns `(callref funcall
F . REST)' with F found to be a subr into `(callref F . REST)' with no
arity check.  For F `funcall' and REST empty that is `(set LVAL
(callref funcall))', and the next pass stops: comp--fwprop-call
(2663-2671) tests `(comp-cstr-imm-vld-p (car args))' of the empty
list, and native-compile signals `(wrong-type-argument FN comp-cstr
nil)', on GNU and on Emaxx alike (scratch/r461/count/zero.el).  For
F `apply' nothing stops it: `(apply)' (the byte compiler warns and
compiles the call) and a funcall of a variable found to be `apply'
compile to Fapply (0, &frame[0]).  GNU then reads args[-1]: in
scratch/r461/count/zero2.el and zero3.el GNU signalled
`(wrong-type-argument listp :box)' for one and aborted (exit 134) for
the other; the base answers `(wrong-number-of-arguments #<subr apply>
0)', as funcall_subr's arity check does for byte code.

So: `funcall''s entry (and `funcall-subr''s, the same entry) never gets
a call the test protects; `apply''s does.  Emaxx's own callers of a
subr's function word (invoke_plain_builtin_funcall,
DirectFuncallTarget::invoke) check the minimum first, as funcall_subr
does, and the library tests' helpers pass the function at least.

### First build (bin/r461, of 50b4a574 plus the change) and a second (bin/x461)

Key native probes (instructions an iteration, unit.py's way kept by
scratch/r461/keep.py, 100,000 and 300,000 iterations, the minimal
environment; base bin/b461 measured again this session, all 40 within
0.1 of round 460's):

| probe | base | first | second | GNU |
|---|---|---|---|---|
| native-funcall | 384.2 | 355.1 | 354.2 | 316.0 |
| native-funcall-subr | 250.1 | 246.1 | 243.2 | 209.0 |
| native-funcall-native | 205.1 | 206.1 | 204.2 | 207.0 |
| native-apply | 628.2 | 587.1 | 587.1 | 545.0 |
| native-maphash | 3494.2 | 3222.1 | 3172.1 | 3188.0 |
| native-mapcar | 5100.4 | 4810.7 | 4789.9 | 5777.7 |

The first build: LLVM made the dispatch a two-case switch on the masked
size word and tests PVEC_CLOSURE first, then PVEC_SUBR, then the area
bits (`shl $0x28; je'); the native arm's way is 1 longer than the
base's combined test (direct_native_funcall 135 to 136 under
funcall-native) and the byte-code arm's 3 shorter.  A standalone
reproduction (scratch/r461/order.rs) shows rustc 1.100's LLVM emits two
equality tests of one value in the reverse of their source order; the
source keeps GNU's order (SUBRP, then CLOSUREP) and the machine order
favours the byte-code arm, which funcall, apply, maphash and mapcar's
callees take.  The rest of the native arm's +1 was the layer's
`Option' after the call: `direct = with_active(|a| plain(..).or_else(||
invoke_native_funcall(..)))' then `if let Some(result) = direct'
compiled to `mov $1,%eax; test %rax,%rax; je; jmp' on every way out
(in the base too, at 0xb7b081).  The second build matches on
plain_native_funcall's answer inside `with_active' (the subr's own
path `invoke_subr_many' inside the closure, as native_funcall_in_subr
already calls `invoke_subr' inside it), and native_funcall_in_subr the
same: the dead test is gone (funcall-native 204.2, maphash 3172.1).

### The decision for each entry

`funcall' (and `funcall-subr', its entry): the test comes out (its own
commit, after a guard).  `direct_native_funcall' builds the NativeArgs
of the caller's count and address and `plain_native_funcall' reads the
function by `NativeArgs::split_first_unchecked' (Ffuncall's args[0],
args + 1, nargs - 1), an `unsafe fn' whose contract is Ffuncall's (at
least the function); `invoke_native_apply' meets it (Fapply's
funcall_nargs, TOTAL = given.max(1) or more) and
`native_funcall_in_subr' takes its words as an array `[NativeWord; N]'
with `const { assert!(N >= 1) }' (call2's and call3's arrays).  A
declined call still goes to `invoke_native_funcall' (whose own
`split_first' is the cold path's) and then `invoke_subr_many'.  Every
answer GNU gives for a call native code can make is kept: guard
7807f563 (cli_parity
`every_call_native_code_makes_of_funcall_passes_the_function'):
`funcall' with 1, 2, 3 and 11 words of native, MANY, byte-code, C and
void functions in and out of their arity, `(funcall)', `(funcall
#'funcall)', `(apply #'funcall nil)' (the byte compiler's signal) and
the compilation error of the call-optim case, from native, byte-code
and interpreted callers; GNU and the base the same, plain and under
EMAXX_GC_VERIFY=1.

`apply': stopped, recorded by name.  Its entry (native_subr_0908, the
generated entry with `direct_native_apply' inline) begins `test
%rdi,%rdi; setg %al' (count > 0), `test %rdx,%rdx; setne %cl' (address
non-null), `test %cl,%al; jne' (both, and the branch).  The count half
protects the call `(apply)' and a funcall of a variable found to hold
`apply' make, Fapply (0, &frame[0]): without it LLVM, knowing the count
positive, loads args[count - 1] at once (`mov -0x8(%rdx,%rsi,8),%rbp'
before native_proper_list_length), args[-1] as GNU's Fapply reads
`args[nargs - 1]' (eval.c 2703), which GNU answers with whatever lies
below the frame (an abort, or `(wrong-type-argument listp :box)');
with it the base answers `(wrong-number-of-arguments #<subr apply> 0)'
through the subr's own path, funcall_subr's answer.  The null half
protects nothing comp.c passes (emit_call_ref takes an lvalue's
address).  So 2 of the 6 (`test', `setg') and a branch are what the
test protects; a count test alone (`test', `jle', 2, or
`invoke_native_apply''s own `split_last' test) would keep every answer
and drop 4, but GNU's form has none, and a row of GNU's answer for
`(apply)' cannot be written (GNU's is undefined), so the round does
not change it.

### The count change's build (bin/y461, the tree of the count commit)

| probe | S11 (x461) | count change (y461) | base | GNU |
|---|---|---|---|---|
| native-funcall | 354.2 | 350.2 | 384.2 | 316.0 |
| native-funcall-subr | 243.2 | 238.1 | 250.1 | 209.0 |
| native-funcall-native | 204.2 | 200.1 | 205.1 | 207.0 |
| native-apply | 587.1 | 588.2 | 628.2 | 545.0 |
| native-maphash | 3172.1 | 3172.1 | 3494.2 | 3188.0 |
| native-mapcar | 4789.9 | 4789.7 | 5100.4 | 5777.7 |

`funcall''s entry loses the test (4 to 5 a call: LLVM had kept part of
the work in the branch's shadow).  `apply' is 1.1 dearer than at the
S11 build though its path is the same source but for
`split_first_unchecked' in `invoke_native_apply' (where LLVM already
knew TOTAL positive): native_subr_0908 197 to 198, by register
assignment alone (instruction by instruction: a spill of the padded
count to (%rsp) and its reload, `movaps' stores in another order; no
test or branch added).  It is 40.0 under the base; not chased.

## 4. Final measurement (bin/y461, the tree of 82c985f8; base bin/b461)

Install directories of one length (bin/b461, bin/y461), probes.sh
labels b461 and y461 (m2/probes/), the native probes by
scratch/r461/run.sh (np-b461.txt, np-y461.txt, np-gnu.txt, GNU under
`ulimit -v 3000000', each run under `timeout 60').

Native probes, base, head, GNU: every one of the 40 within 0.1 of the
base but these: funcall 384.2, 350.1, 316.0; funcall-subr 250.1,
238.1, 209.0; funcall-native 205.1, 200.1, 207.0; apply 628.2, 588.1,
545.0; maphash 3494.2, 3172.1, 3188.0; mapcar 5100.4, 4789.7, 5777.7.
None is above the base by more than 0.1.

probes.sh, base and head: native-funcall 422.1, 388.1; native-apply
422.2, 388.1; native-mapcar 3066.6, 3017.5; mapcar-bc 33599.8, 33589.0;
interp-ignore 2957.0, 2957.0; lex-rec 44460.2, 44440.7; dyn-rec
29583.0, 29583.3; apply-11 1254.7, 1254.6; callint 1164528.3,
1163039.9; callint-p 16108.4, 16108.7; string-match 2561.7, 2561.8;
killall 33836.4, 33835.8; replace-match 30265.1, 30263.9;
upcase-unibyte 6814.3, 6814.2; startup 111,718,208 and 111,713,084.
No probe above the base by more than 0.3; startup lower.

Against 5.7 (GNU's count plus 3 for the probe's one call from native
code into a subr; `funcall' and `apply' 15 more until A2.3):

- funcall 350.1 against 334 (316 + 3 + 15): 16.1 over.  By function:
  `<' 27 against Flss 26; direct_native_funcall 57, the byte-code arm
  129 and run_verified 107 (293) against Ffuncall 61, funcall_general
  47, funcall_lambda 40 and exec_byte_code 112 (260): +33, of which the
  verified-program lookup 16 (A2.3, in the arm: the `%fs' load to the
  `je'), ACTIVE_CALL's load, test and branch 3, the check that the
  activation left the backtrace as found 7 (5.2), `is_bytecode' 7
  (the closure's size and its code's tag) against funcall_lambda's
  CONSP test of the code; run_verified's loop 5 under
  exec_byte_code's.
- funcall-subr 238.1 against 212: 26.1 over: `symbol-plist''s general
  entry and body 31 (14 + 17) against Fsymbol_plist's 6 (S12's), and
  direct_native_funcall 139 with call_word_target 11 against Ffuncall,
  funcall_general and funcall_subr 147 (ACTIVE_CALL's 3).
- apply 588.1 against 563: 25.1 over: its entry 198 against Fapply's
  121 (apply_padded_count's second decode, the argument buffer's
  zeroing and root range, the count and vector test kept (3 above),
  ACTIVE_CALL 3: S16's), native_proper_list_length 77 against
  list_length 59 (S16's), the arm and run_verified 243 against GNU's
  chain of 287.
- maphash 3172.1 against 3191: within it, 15.9 under GNU's; an entry
  69.8 against Fmaphash's 35.5 (the dispatch inline about 25 and
  native_call_has_pending_error's 6 after each call), paid for by the
  arm and run_verified, 242 an entry against GNU's 278.

## 5. Checks

- cli_parity on the head (gate profile), plain and under
  EMAXX_GC_VERIFY=1: both new guards, round 459's guard,
  native_code_calls_byte_code_through_funcall_as_ffuncall_does,
  native_code_calls_apply_as_fapply_does,
  a_native_function_that_takes_a_vector_is_called_as_funcall_subr_calls_it;
  on the S11 commit also
  an_interactively_called_command_sees_its_funcall_interactively_frame
  and each_level_of_interleaved_native_byte_code_and_interpreted_frames_takes_its_throw:
  all pass.
- `cargo test --profile gate --lib native_comp': 231 passed, on the S11
  commit and on the head.
- rustfmt --check clean before each commit; clippy --all-targets
  --all-features -D warnings clean on the head.
- tools/round_audit.py --base fd98f5aa: 0 hard findings; 502 changed
  lines; tests +2/-0; assertions +3/-0.
- Not run: the full gate (the landing side's).

## Status

Done, in order: 50b4a574 the guard; 6f29a58e the stage S11; 7807f563 the
guard of funcall's counts; 82c985f8 the count and vector test out of
`funcall''s entry.  Left: `apply''s count and vector test, recorded by
name (3 above), for the landing side; the excesses above are S12's
(funcall-subr), S16's (apply) and A2.3's (the verified-program lookup).
Found, not this round's: funcall of an autoload object (1 above); GNU's
native code calls Fapply with no argument for `(apply)' and reads
args[-1] (an abort in GNU); comp.el's trampoline removal pads a fixed
subr called with fewer than its minimum with nil (comp--call-optim-form-call
`fill-args', 2829-2864) where the call would signal (not tested).

## 6. Correction after the review (23 December 2026; r461-review.md F1, F2)

§3's conclusion and the decision for `funcall' were wrong.  §3 said no
native code calls Ffuncall with no word, because comp--fwprop-call
stops the compilation of `(set LVAL (callref funcall))'.  It does so
only for a call kept as a value.  comp--fwprop (comp.el 2781-2802) runs
comp--dead-code first, and comp--dead-assignments-func (2928-2965)
turns a call whose value is unused into a bare `(callref funcall F)';
comp--call-optim-func's second pattern (2896) rewrites the bare form
too, to `(callref funcall)', and comp--fwprop-insn (2688-2694) calls
comp--fwprop-call only for a `set', so the compilation goes on and
comp.c (2427-2430) emits Ffuncall (0, &frame[0]).  §3 tested only the
`set' form (scratch/r461/count/zero.el) and missed this one.  With
82c985f8's unchecked read the count passed on was usize::MAX: the gate
profile panics on the overflow in `split_first_unchecked' and aborts;
the release build aborted (frame[0] `list', a native `&rest'
function), faulted (a byte-code `&rest' function) or answered a
native-ice (`+'), where the base answers `(wrong-number-of-arguments
#<subr funcall> 0)' (the review's table, scratch/r461rev/z1).

GNU's Ffuncall reads frame[0] there (the function's first argument
slot) as the function and calls funcall_general with -1 arguments,
against funcall_subr's `eassume (numargs >= 0)': `(void-function nil)'
for nil, `(wrong-number-of-arguments #<subr car> -1)' and the like
for a subr, by what the frame holds.

The fix (the landing side's decision):
- 341fc7c0, test first: the guard of 7807f563, renamed
  `each_count_native_code_passes_funcall_answers_as_gnus' (its old name
  made the false claim) and its comment corrected, gains the
  value-discarded form (the review's zz-f1) from a native caller with
  frame[0] `car', `list' and `+', printing only the condition's symbol.
  GNU prints `wrong-number-of-arguments' for each (three runs, under
  the memory and time limits), the base the same; on 82c985f8's runtime
  the test fails ("attempt to subtract with overflow" at
  runtime.rs:173, then the abort).  No row was dropped.
- 63f44e98: `direct_native_funcall' tests `argument_count >= 1' before
  it reads the function, and a smaller count goes to funcall's own path
  (`invoke_subr_many'), the base's answer; the null half stays out
  (Q3: no path passes a null address).  S11's structure is unchanged
  (`plain_native_funcall''s unchecked contract, whose comment now names
  the entry's test, Fapply's count and call2's and call3's arrays).
  The entry's comment says what the test protects.  With the fix the
  review's seven arguments (nil, car, cons, list, +, byte-code and
  native `&rest' functions) all answer `(wrong-number-of-arguments
  #<subr funcall> 0)' on the gate binary, as the base does.

`funcall''s count test, recorded by name beside `apply''s: in the
fixed entry (bin/f461) it is `test %rdi,%rdi; jle' (2), where the base
had `test; setg; test; setne; test; je' (6).  It protects
Ffuncall (0, &frame[0]) from the value-discarded `(callref funcall)'
above (and any count below one), which it sends to funcall's own path,
funcall_subr's arity error for funcall itself; GNU's form has no test
and answers from the frame.

### The fixed head (bin/f461, 63f44e98)

Native probes against the base: none above it by more than 0.1.
funcall 384.2, 350.2 (GNU 316.0); funcall-subr 250.1, 240.1 (209.0);
funcall-native 205.1, 201.1 (207.0); apply 628.2, 588.2 (545.0);
maphash 3494.2, 3172.1 (3188.0); mapcar 5100.4, 4790.0 (5777.7).
Against y461: funcall-subr +2.0 (direct_native_funcall 139 to 141, the
test), funcall-native +1.0, funcall +0.1 (the entry 57 either way).

Against 5.7: funcall 16.2 over 334 (the verified-program lookup 16,
A2.3; ACTIVE_CALL 3; the backtrace check 7; `is_bytecode' 7; the count
test 2; run_verified 5 under exec_byte_code); funcall-subr 28.1 over
212 (`symbol-plist''s entry 25, S12's; ACTIVE_CALL 3 and the count test
2: direct_native_funcall 141 and call_word_target 11 against GNU's 147);
apply 25.2 over 563 (S16's, its six-instruction test among it);
maphash 18.9 under its bound.

probes.sh, base (b461) and fixed head (f461): native-funcall 422.1,
388.1; native-apply 422.2, 388.1; native-mapcar 3066.6, 3017.8;
mapcar-bc 33599.8, 33594.2; interp-ignore 2957.0, 2957.0; lex-rec
44460.2, 44463.7; dyn-rec 29583.0, 29583.0; apply-11 1254.7, 1254.7;
callint 1164528.3, 1164052.4; callint-p 16108.4, 16108.4; string-match
2561.7, 2561.7; killall 33836.4, 33836.9; replace-match 30265.1,
30266.9; upcase-unibyte 6814.3, 6815.0; startup 111,718,208 and
111,700,494.  Above the base by more than 0.3: lex-rec +3.5,
replace-match +1.8, upcase-unibyte +0.7, killall +0.5.  lex-rec by
function (fn.py, b461 against f461): PAD min +3.2, 1000 +1.9, all of it
in the collector's conservative stack scan (live_small_vector_holding
+1.4 and +1.3, mem_find +0.9 and +0.5, conservative_values' closure
+0.7 and +0.4), none on the probe's byte-code path: the scan's cost
follows the words the stack holds, and the outer native frames
(normal-top-level, command-line, load, each through
direct_native_funcall) hold other words with the entry's test back
(82c985f8's build measured lex-rec 19.5 under the base).  Not code
the round runs on the probe's path, but not layout in the strict
sense either (functions of the binary rise); not fixed.

Checks on 63f44e98: the cli_parity tests of §5 and both guards, plain
and under EMAXX_GC_VERIFY=1, all pass (16 runs); `--lib native_comp'
231 passed; rustfmt and clippy -D warnings clean; round_audit --base
fd98f5aa: 0 hard findings, 511 changed lines, tests +2/-0, assertions
+3/-0.

Status: done in order 50b4a574, 6f29a58e, 7807f563, 82c985f8, then
341fc7c0 (the failing rows) and 63f44e98 (the fix).  Left: `funcall''s
and `apply''s count tests, recorded by name (2 and 6 instructions);
lex-rec's +3.5 in the conservative scan, for the landing side; the
excesses over 5.7 are S12's, S16's and A2.3's.
