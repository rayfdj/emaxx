# Round 473: D4 stage S22, the byte-code arm ends the call as Rust's Ffuncall does

Worktree /home/user/emaxx-r473, branch wip/r473, base 25cbd70b's code
(landed head bd90a90d, HANDOVER only).  Base release bin/b473a.

## The stage (plan 5.8 S22, decided in 5.9)

GNU: Ffuncall records the frame (eval.c 3086), funcall_general reaches
funcall_lambda, whose call of a lexical byte-code function's
exec_byte_code is a tail call (3251-3252); Ffuncall reads its record at
`count' for debug-on-exit as soon as funcall_general returns and pops it
(3093-3098): no join of results, no test of the record's index.

Emaxx at the base: `invoke_plain_bytecode_funcall' (runtime.rs 5207)
calls `funcall_closure_in_place' (vm.rs 4531), whose fast entry
`run_entered_inline' saves the specpdl index and the backtrace's length
(loaded) and ends in `AsResult'; the arm then joins its `Result' with
`leave_innermost_funcall''s checked read of the record (the index
against the length, `variables.rs' 3424-3435), and on any other end
calls `settle_call_result' and `leave_plain_funcall'.  Rust's Ffuncall
(`plain_funcall', core.rs 1632-1655) calls `funcall_closure_recorded'
(vm.rs 4556) with the record's depth: the fast return is ended inside
`run_entered_then''s returned arm by `RecordedCall' (vm.rs 4800-4826),
whose `leave_returned_funcall' reads the record unchecked, resting on
`run_entered_then''s compare (F14, which stays); every other end by
`leave_recorded_call' (vm.rs 4607-4620).

The change is the arm calling `funcall_closure_recorded' with DEPTH and
returning its `Result''s word or its error remembered and 0: s470c's
form (bin/s470c/build.log, at round 470's base), without s470c's other
changes (S26's trigger read, Fquo's check, TailWalk).

## Step 1: the guard

Round 461's guard (50b4a574) calls byte code that returns (zz-c-bc,
&optional, the program takes the count) from native `funcall',
`apply', `mapcar', `maphash' and `plist-member', and with
debug-on-next-call (which the plain arms decline); round 472's
(030abae8) reaches byte code only through subrs (`mapcar', `funcall'
and `apply' called as subrs, whose Rust Ffuncall runs it), never
through native code's byte-code arm.  Neither has a byte-code callee
of the arm that signals, throws, marks a frame, or whose program does
not take the count, nor the depth after such calls.  So a guard
first: e0284a38, two cli_parity tests.

1. native_funcall_of_byte_code_returns_signals_and_leaves_its_frame_as_ffuncall:
   the brief's rows, from round 472's program's shape (zz-catch: a
   handler-bind inside a condition-case with `debug', around zz-n,
   native with no handler; zz-nh, native with its own
   condition-case; `debug-on-error', the debugger zz-dbg; each row
   the callers' answers, what the callee (zz-see: the frames below
   it, its own record first), the handler-bind handler and the
   debugger saw, and the frames left).  Callees, byte-compiled:
   zz-b1 (frames), zz-b2 (&optional), zz-bsig, zz-bown and
   zz-bown-debug (its own condition-case, with `debug' and without),
   zz-bthrow, zz-bmark (its own frame marked; exit debugger
   returning, throwing, signalling), zz-bmark-sig and zz-bmark-throw
   (marked, then a signal or a throw: no exit), zz-bmark-caller
   (`backtrace-debug 1': the native caller's frame), and programs
   that do not take the count: zz-brest and zz-bopt-rest (an &rest
   list to make), zz-brest-mark, zz-brest-sig, zz-b2only (a wrong
   count, 1 and 3 words), zz-bdyn, zz-bdyn-mark and zz-bdyn-sig
   (dynamic binding: a list arglist, checked in the program); then
   500 rounds of returns, signals, wrong counts and throws under
   max-lisp-eval-depth 200, the depth and the frames printed.
   The first draft's `apply' rows used one-element spread lists and
   differed from GNU in the frame of `apply' zz-nh's call shows (GNU's
   Fapply stores the list's car in its argument vector, 2719-2723;
   round 472's guard left such rows out for the same reason): the
   `apply' rows now spread two words (the callees take an optional
   second), the wrong count three.  GNU and the base (b473a, by hand,
   scratch/r473/guard) print the same 50 lines; the test passes on
   the base's gate build plain and under EMAXX_GC_VERIFY=1
   (scratch/r473/guard-base-plain.txt, guard-base-verify.txt).
2. native_funcall_of_byte_code_that_leaves_a_binding_returns_without_an_assertion:
   the plan's row: `make-byte-code' of 192 25 194 135 with [2 zz-v
   r] (template 0, and 257 for `mapcar') from native `funcall',
   `apply' and `mapcar' and from interpreted code's `funcall',
   `apply' and `mapcar'; Emaxx alone (GNU frees an invalid pointer or
   aborts, round 470), each call followed by a line naming it; the
   test asserts the six lines, nothing on stderr and status 0.  The
   base passes on the gate profile, plain and under
   EMAXX_GC_VERIFY=1.  (An older test,
   byte_code_returning_to_c_with_a_binding_left_is_undone_where_gnu_is_undefined,
   covers `funcall', `mapcar' and the evaluator from interpreted code
   with the base's values; none from native code.)

## Step 2: the change

The arm calls `funcall_closure_recorded' (vm.rs) with DEPTH, the
index `enter_plain_native_funcall' answered, and maps the `Result' to
the word or remembers the error and answers 0; its join, its
`leave_innermost_funcall', `settle_call_result' and
`leave_plain_funcall' go.  The entry tests, the record, the error
remembered and 0, and `#[inline(never)]' stay; `run_entered_then''s
compare stays.  `funcall_entry_recorded''s debug assertion
(backtrace length RECORD + 1) holds: the record was just written at
DEPTH.

S-DERIVED: the base made the call's references from the activation's
pointers and made new ones after the call for the exit.  Now the
references made for the call serve its exit inside
`funcall_closure_recorded', as `plain_funcall''s `self' and `env' do
for Rust's Ffuncall: every reference the callee's Lisp made (a nested
native call stores its own pointer in the record and puts the
outer one back, `invoke_nested', collect_naming) derives from the one
passed, so the exit's use of it after the call is within its borrow.
The error path still makes its references from the activation after
the call (`remember_helper_error'), when the call's are dead.

Comments: the arm's comment says the call and its ends;
`funcall_closure_recorded''s names its two callers (it named
`plain_funcall' alone); `funcall_closure_in_place''s named
`plain_funcall' as its caller, which calls `funcall_closure_recorded':
its one caller is `funcall_closure' now (the arm was the other);
`plain_funcall''s comment named `funcall_closure_in_place' for its
own call, which is `funcall_closure_recorded'.

Commits: e0284a38 (the guard), 92f5f4c6 (the change), pushed.  The
release of the change is bin/h473a (relbuild.sh, the worktree at
e0284a38 with the change uncommitted, the same text as 92f5f4c6).

## Step 3: measured

Runner scratch/r473/run.sh (round 472's: keep.py, the minimal
environment, 100,000 and 300,000 iterations, a unit the difference
over 200,000, callgrind files kept for the funcall, apply, mapcar and
maphash probes; GNU under ulimit -v 3000000 and timeout 60), one
valgrind at a time (m1.sh).  Base bin/b473a, head bin/h473a: two
directories of one length; run.sh labels h473a and b473a (work
directories np/cg/LABEL/PROBE of one length), probes.sh labels r473-h
and r473-b.

First look (np-q473h.txt, np-q473b.txt): native-funcall 352.1 to
344.2; by function (cgi.py) only the arm moves, 129 to 121;
direct_native_funcall 58 and run_verified 108 on both, instruction
for instruction (insdiff.py: one jump-table address).  The base's arm
is round 470's b470a arm instruction for instruction (insdiff.py: no
difference), so the plan's 8 holds at this base: 8.

The arm's insdiff, base against head (acct/q473b-arm.txt,
q473h-arm.txt):
- gone: the specpdl index loaded and spilled, the backtrace's header
  and length loaded and the length spilled before the call (5;
  vm.rs run_entered_inline, F13's saves), replaced by the index
  loaded into %r12 and, after the call, `lea 0x1(%rbp)' (the length as
  RECORD + 1, funcall_entry_recorded's leaves): F13 -3;
- gone: the two reloads of the saved slots for the compare (F14 -2);
- gone: `xor; jmp; test $0x1,%al' of the join (F15's form), the
  activation's interpreter pointer and state loaded again for the exit
  (`mov (%rbx),%r12; mov (%r12),%r13', F3 -2), the backtrace's load and
  the index test `cmp (%rdi),%rbp; jae' (F16 -3);
- come: `xor %r12d,%r12d; nopl; test %r12,%r12; je', the `Result' of
  funcall_closure_recorded tested at the arm's match (F15's `xor; test;
  je' with a jump-erratum pad before the fused test, where the base's
  `jmp' to the join's test was; the arm's two exit jumps, F18, stay);
- come: `mov %r9,0x18(%rsp)', the environment spilled before the call
  (held for the exit's other ends: settle_call_result,
  leave_recorded_call; %r12 now keeps the index), +1; `xchg %ax,%ax'
  before the count mask's `test; je' (a jump-erratum pad), +1;
  `mov %r13,0x10(%rsp)', the interpreter pointer spilled after the
  call before %r13 takes the state (the error and marked paths use
  it), where the base executed a `nopl' after the call: 0.
Sum -8 (insdiff.py: 39 to 31).  As s470c's arm (round 470), less S26's
trigger read.

Every native probe (np/np-b473a.txt, np/np-h473a.txt; 43 probes):
within 0.1 of the base but native-funcall 352.1 to 344.1, native-apply
563.1 to 555.1, native-mapcar 4,756.9 to 4,677.0 and native-maphash
3,176.1 to 3,096.2 (ten elements a unit: 8.0 an element), each a
byte-compiled callee through the arm, which every native caller of
Ffuncall calls out of line.  No probe is dearer than the base.  GNU in
the same session (np/np-gnu-1.txt): native-funcall 316.0, native-base
50.0.  `funcall' against GNU: (344.1 - 51.2) - (316.0 - 50.0) = +26.9
(the base +35.0), 5.7's bound 18.5 (3.5 and A2.3's 15): 8.4 over.

## `funcall''s path after S22, piece by piece

The head's path: direct_native_funcall 58, invoke_plain_bytecode_funcall
121, run_verified 108 (287) against Ffuncall 61, funcall_general 47,
funcall_lambda 40, exec_byte_code 112 (260): +27, the loop's 57
against 56 (the ELN function 30 and `<''s entry 27 against GNU's ELN
function and Flss) apart.  GNU's lines from round 470's annotated
listing (scratch/r470/acct/gnu-native-funcall-ann.txt; the same
binary).  run_verified is round 470's instruction for instruction
(R1-R6 unchanged); direct_native_funcall is round 470's but one `jmp'
(round 472: the arm's answer is `test; je; jmp' where round 470's
binary had `test; jne', +1, put in F9 below); the arm is S22's.

Piece (head)   size  class
F1 frames       -16  credit
F2 count test    +2  (b) recorded (round 461)
F3 context       +3  bound: ACTIVE_CALL's `mov %fs; test; je' (rt
                     direct_native_funcall), the record's pointer and
                     state at entry, the pointer again and the
                     environment for the call, against current_thread's
                     loads (eval.c 3078, 3095; lisp.h 3811-3812); S22
                     took the pointer and the state after the call (2)
F4 quit, depth   -5  credit
F5 Edebug        +3  (c) A2.3, not covered
F6 maybe_gc      +3  (a) S26 2; (c) A4.3 1
F7 record        -1  credit
F8 dispatch      -6  credit -7; the dispatch's `nopl' +1: the
                     jump-erratum padding
F9 the arm's     +9  (a) S24: the `Option' 3 and the function for
   call              the record 1; (b) ACTIVE passed 1 (1.3 item 1);
                     (b) shown, the word's two moves 2 (s470c); (b)
                     unshown: the arguments' `lea' 1, the `jmp' 1, and
                     round 472's `jmp' after `je' 1 (no form tried);
                     credit, GNU's tail `jmp' (eval.c 3055) -1
F10 closure      -10 credit
F11 arity        +6  (c) A2.3 5 (the count mask); `xchg %ax,%ax'
                     before its `test; je' +1: the jump-erratum padding
F12 lookup       +15 (c) A2.3, covered by 5.7's 15
F13 the machine's
    call         +13 against funcall_lambda's four moves and tail jmp
                     (eval.c 3252): (b) 1.3 item 3 the `Result''s
                     `cmp; jne' and the word moved 3, `Left' 2, the
                     two saves left 2 (the index into %r12, the length
                     as `lea 0x1(%rbp)'; run_unfinished's lengths);
                     (b) shown, two argument moves 2 (s470c); (b)
                     unshown, the closure re-tagged 1 and the state
                     loaded 1; new with S22, (b) unshown: the
                     environment spilled before the call 1 and the
                     interpreter pointer spilled after it 1 (the
                     exit's other ends take both, 1.3 item 1 and
                     S-DERIVED; no form tried); the base's executed
                     `nopl' after the call is gone
F14 return test  +6  (b) "the byte-code arm tests what the activation
                     left" (5.9): the state reloaded, the index against
                     %r12 and the length against RECORD + 1, `cmp; jne'
                     twice with the header's load (vm.rs
                     run_entered_then); none in GNU
F15 the Result   +4  (b) 1.3 item 3 (deviation 1), `xor; test; je'
                     (the arm's match of funcall_closure_recorded's
                     `Result'), shown (Ffuncall's form, this build and
                     s470c) 3; the `nopl' before the fused `test; je'
                     1: the jump-erratum padding
F16 the exit     -1  credit: `testb; jne' and the length's store
                     (leave_returned_funcall) against specpdl's base,
                     `testb; jne' and `subq' (eval.c 3096-3098); S22
                     took the backtrace's load and the index test (3)
F17 owns nothing +4  (c) A2.3, not covered
F18 layout       +2  (b) shown: the arm's two exit `jmp's (s470c's form
                     and this one keep both)
R1-R6            -4  as 5.8: R1 -14 and R2 -28 credits; R3 +21 ((c)
                     A2.3 14, (b) 1.3 item 3 7); R4 +3 (b) unshown; R5
                     +13 ((b) deviation 4's handler test 3, 1.3 item 3
                     the `Option' tag 1, (c) A2.3 7, (b) unshown the
                     `jmp' and the move 2); R6 +1 the jump-erratum
                     padding

Sum: -16 + 2 + 3 - 5 + 3 + 3 - 1 - 6 + 9 - 10 + 6 + 15 + 13 + 6 + 4 - 1
+ 4 + 2 - 4 = +27 (measured +26.9).  By class: credits -83; bound 3;
A2.3 covered 15; (a) 6 (S24 4, est.; S26 2, measured at s470c);
(b) shown 36 (F2 2, F9 3, F13 9, F14 6, F15 3, F18 2, R3 7, R5 4);
the jump-erratum padding 4 (F8, F11, F15, R6); (b) unshown 12 (F9's
`lea' and two `jmp's 3, F13's re-tag, state and two spills 4, R4 3,
R5's 2); (c) not covered 34 (F5 3, F6 1, F11 5, F17 4, R3 14, R5 7).
-83 + 3 + 15 + 6 + 36 + 4 + 12 + 34 = 27.

After S24 and S26 (6): about +21 against 18.5.  With the shown (b)
(36) and the jump-erratum padding (4) recorded, `funcall' meets 5.7 if
the unshown 12 are shown or removed (5.9); S24 changes F9 and S26 F6,
so the final code's listing is theirs.

probes.sh (labels r473-b and r473-h, m2/probes/; base, head): within
2 but native-funcall 390.2 to 382.2, native-apply 390.1 to 382.2,
callint 1,160,036.5 to 1,159,976.2 (-60.3), callint-p 16,049.1 to
16,041.6 (-7.5), and lex-rec 43,535.2 to 43,543.1 (+7.9: by function
below); the three natively compiled callees equal (native-mapcar-nat
3,048.5 to 3,048.4, native-maphash-nat 1,396.1 both,
native-apply-nat 424.1 both); mapcar-bc -1.4, killall +0.8.  Startup,
four runs each (startup.txt): the base 111,437,177 to 111,438,596,
the head 111,425,388 to 111,430,076, about 10,450 lower; probes.sh's
own startup run 111,463,579 to 111,454,066.

lex-rec by function (fn.py, base against head; fn-lex-rec-*.txt):
PAD min 43,374.6 to 43,373.5 (-1.1; no function rises by more than
0.3), PAD 1000 43,463.0 to 43,467.2 (+4.1: live_small_vector_holding
40.1 to 42.9, a hash map's insert +0.8), PAD 37 43,486.4 to 43,487.7
(+1.3: live_small_vector_holding 42.6 to 45.2).  [Restated in the
fix pass, F3.]  lex-rec does not meet round 471's literal test:
live_small_vector_holding, the collector's conservative scan, never
falls below the base (0.0 to +2.9 over eight environments, this
log's three and the review's five), and the total's one negative,
-1.1 at PAD min, comes from functions each under 0.25, within about
twice the base's own spread.  Its placement rests, as round 472
recorded for this probe, on the code: of the binary's 10,886
functions only invoke_plain_bytecode_funcall differs in code between
the base and the head (the review's normalized objdump of all of
them, scratch/r473rev/norm-diff.txt; 993 to 1,648 bytes,
RecordedCall's and leave_recorded_call's ends now in line in it),
live_small_vector_holding's code is the base's (acct/lsvh-*.txt), and
lex-rec executes the arm 0 a unit (the review's instruction files:
21,899 instructions in the whole run, equal at both counts).  Text:
+655 bytes in the arm.

Checks on the head (92f5f4c6's text): the guard's two tests on the
gate profile, plain and under EMAXX_GC_VERIFY=1 (guard-head-*.txt);
cli_parity tests matching funcall, native, debug, apply, backtrace,
mapcar and binding, 60, plain and verified (cli-related-*.txt; round
461's and 472's guards among them); library tests matching native_comp
and bytecode, 324, plain and verified (lib-head*.txt); clippy
--all-targets --all-features -D warnings clean (clippy.txt); rustfmt
clean; round_audit --base bd90a90d: no hard finding, 340 changed
lines, tests +2, assertions +2.

## Status

Done: the guard (e0284a38), the change (92f5f4c6), both pushed; the
measures above.  Left for the landing side: the unshown pieces of
`funcall''s path named above (F9's `lea' and two `jmp's, F13's
re-tag, state and the two spills S22 brings, R4, R5's `jmp' and move),
none tried; lex-rec's +7.9 in probes.sh's directory, placement by
function as above; S24 and S26 change the path again.

## The unshown pieces (second pass, the coordinator's brief)

5.9: a stage whose probe still executes an unshown piece shows it or
removes it.  Forms built from 92f5f4c6 (relbuild.sh, bin/s473a and
s473b, directories of five characters), measured with run.sh as above.

### The two spills S22 brings (form B, bin/s473a)

Cause: across run_verified's call the arm keeps six values for after
it: ACTIVE (the error's path, `remember_helper_error'), the
interpreter and the environment (the exit's other ends take both:
RecordedCall's marked path, settle_call_result, finish_returned,
run_unfinished, leave_recorded_call), the depth and the record's
offset (depth * 32, leave_returned_funcall's read and the length's
store) and the specpdl index saved for run_entered_then's compare.
92f5f4c6 keeps the index in %r12 and the interpreter in %r13, which
the state takes after the call; the environment goes to a stack slot
before the call and the interpreter to another after it.

Form B, GNU's form of the references (scratch/r473/runtime.rs.s473a):
the interpreter and the environment made once from the activation's
pointers at the arm's entry, used for the entry tests, the record and
the call, nothing after the call but the error's path.  native-funcall
344.1 (the head 344.1), the arm 121 (121); native-apply 555.1,
native-mapcar 4,676.9, native-maphash 3,096.2 (all the head's).
insdiff against the head: the cell's reload before the call goes, the
environment's spill and the interpreter's spill go (the two now in
%rbp and %r12 across the call), and the depth and RECORD + 1 are
spilled instead (`mov %r9,0x8(%rsp)', `mov %rcx,0x10(%rsp)') and
reloaded after the call (2), with one executed pad more and one
fewer: 29 differing instructions to 29.  So the two spills are what
six values live across the call cost in LLVM's allocation, whichever
references are made where; shown, not removed.  Reverted.

F13's state load (`mov 0x0(%r13),%rcx' before the call, for the
index): form B keeps it (`mov (%r12),%rcx'): the record's stores
through the backtrace can alias the interpreter's state pointer for
LLVM, which reloads it, as GNU's Ffuncall loads current_thread again
after record_in_backtrace's stores (lisp.h 3811-3812; eval.c 3095):
shown by form B.

### F13's re-tag (form C, bin/s473b)

The arm got the closure untagged (ClosureRef from the header) and
funcall_entry_recorded re-tagged it for run_verified's FUNCTION
(`Value::Closure(closure)', `or $0x5'), where funcall_lambda gives
exec_byte_code the `fun' it was given (eval.c 3252).  Form C passes
the closure's own word on: funcall_closure_recorded and
funcall_entry_recorded take FUN, which Rust's plain_funcall and
funcall_value give as `function' (the cell's value or FUNC, whose
closure_ref is CLOSURE), and plain_native_funcall gives the arm its
`callee'.  native-funcall 344.1 to 341.2 (the arm 121 to 118:
the `or', the count's register copy `mov %r8,%r9' and `mov
%rdx,%rcx' go, and the jump-erratum `xchg' with them, one reload for
`lea 0x1(%rbp)'; direct_native_funcall 58, its 21 differing
instructions register names), native-apply 555.1 to 550.1,
native-mapcar 4,676.9 to 4,646.9, native-maphash 3,096.2 to 3,056.1.
Kept if the whole condition holds (m2.sh: every native probe,
probes.sh label r473-c, startup) and the gate checks pass (t2.sh).

Form C's whole condition (np-s473c.txt, probes r473-c.txt, gate
checks t2.sh): every native probe within 0.3 of the base but funcall
352.1 to 341.1, apply 563.1 to 550.1, mapcar 4,756.9 to 4,646.9,
maphash 3,176.1 to 3,056.1; probes.sh: mapcar-bc -296.2, callint
-86.4, but the natively compiled callees dearer than the base:
native-mapcar-nat 3,048.5 to 3,058.3 (+9.8), native-maphash-nat
1,396.1 to 1,426.2 (+30.1), native-apply-nat 424.1 to 427.1 (+3.0):
the callee's word live in the dispatch the subrs hold in line
(mapcar1, Fmaphash, Fapply) moves their registers on the native arm's
path.  Startup 111,434,399 to 111,437,067 (the base's 111,437,177 to
111,438,596).  The guard, 60 related cli_parity tests and 324 library
tests passed, plain and verified.  It fails the condition: not kept,
reverted (scratch/r473/form-c.diff).  The re-tag is shown: GNU's form
removes it (and 2 more) only at a cost to the native callees, a trade
for the landing side.

### Not built in this pass

F9's arguments' `lea' and its two `jmp's (the `Option''s join in
direct_native_funcall; S24 removes the `Option'), R4's 3 (the verified
machine's frame words read at its first dispatch, A2.3's frame) and
R5's `jmp' and value move (Breturn's `goto exit' and the `Option''s
payload register): no form was built; the context of this pass ran
out.  They stay unshown.

Status: 92f5f4c6 is the head; no commit in this pass (forms B and C
reverted, the worktree clean).

## The review's findings (fix pass)

The review (m2/r473-review.md) passed the head and failed four items:
F1 (unshown pieces on S22's probe with no form), F2 (form C called
GNU's form; GNU's form, the arm given the callee's word alone,
untried), F3 (lex-rec's account), F4 (two stale comments).  Scratch
of this pass: scratch/r473f/ (its runner run.sh, as r473's, into
r473f/np/; relbuild2.sh, relbuild.sh with -j2).  Binaries in
directories of five characters (b473a the base, s473c and on the
forms), probes.sh labels of six characters (r473-k, as r473-b).

### F2: form D, the arm given the callee's word alone

GNU: funcall_general passes funcall_lambda `fun' (eval.c 3044), and
funcall_lambda gives exec_byte_code the same `fun' (3252); XCLOSURE
untags it where a field is read.  Form C gave the arm the ClosureRef
(the header) and the word both, so the in-line dispatch kept two
values live into the closure arm's call.  Form D
(scratch/r473f/form-d.diff): plain_native_funcall's closure branch
passes the arm CALLEE, the cell's word or FUNCTION itself, and no
ClosureRef; the arm makes its ClosureRef from it (the word less
TAG_VECTORLIKE, as XCLOSURE untags) for the entry tests and the
program's lookup, and passes the word on to `funcall_closure_recorded'
and `funcall_entry_recorded' (FUN, as form C), which give it to
`run_entered_then' with no re-tag; Rust's plain_funcall and
funcall_value pass `function' as form C made them (the cell's value or
FUNC, whose `closure_ref' is CLOSURE).  Release bin/s473c.

Measured (scratch/r473f/m1.sh; run.sh, 100,000 and 300,000, work
directories np/cg/LABEL/PROBE, labels b473a and s473c; every native
probe and the three natively compiled callees; np/np-b473a.txt,
np-s473c.txt; the head h473b's funcall probes in the same session,
np-h473b.txt):

| probe | b473a | h473b | s473c (form D) |
|---|---|---|---|
| native-funcall | 352.2 | 344.2 | 345.1 |
| native-apply | 563.2 | 555.1 | 556.1 |
| native-mapcar | 4,756.9 | 4,677.0 | 4,686.8 |
| native-maphash | 3,176.1 | 3,096.1 | 3,106.2 |
| native-mapcar-nat | 3,048.4 | 3,048.4 | 3,058.4 (+10.0) |
| native-maphash-nat | 1,396.1 | 1,396.2 | 1,426.2 (+30.1) |
| native-apply-nat | 424.1 | 424.2 | 426.2 (+2.1) |

Every other native probe within 0.1 of the base.  Startup, four runs
each (r473f/startup.txt): base 111,434,207 to 111,438,959, form D
111,434,633 to 111,438,094.

Form D fails the condition (the three callees +10.0, +30.1, +2.1),
and on `funcall' it is one instruction dearer than the head, not
cheaper: the dispatch 58 to 57 (the word already in %rdx for the
arm's third argument, the head's `mov %r13,%rdx' gone), the arm 121
to 123 (insdiff, acct-s473c-arm.txt against the review's
h473b-arm.txt, 58 to 60 differing): `or $0x5', `mov %rdx,%rcx', `mov
%rax,%rdx' and the jump-erratum `xchg' go; the untag `lea
-0x5(%rdx),%r14' comes (the header for is_bytecode and the program's
lookup, which hashes the header's address), the word is spilled
before the record and reloaded for run_verified's FUNCTION (2),
RECORD + 1 is spilled and reloaded where the head made it by `lea
0x1(%rbp)' (+1), the environment reloaded after the call (1), and an
executed `cs nopw' after the call (1): the arm holds the header and
the word both from its entry to the call, one value more than the
head, which holds the header alone and re-tags it.  Not kept:
reverted (scratch/r473f/form-d.diff).

Where the callees' cost comes from (fn-*-native-*-nat.txt, by
function, base against form D; acct-b473a-mha.txt against
acct-s473c-mha.txt): native_subr_1226 (maphash's entry) +30.0,
invoke_native_mapcar +10.0, native_subr_0908 (apply's entry) +2.0,
nothing else.  In maphash's entry (297 to 327 differing, +3 an
entry, ten a unit): the callee's word, now live from the cell's read
to the closure arm's call in the dispatch in line in Fmaphash, takes
the register the header had (%r13, which now holds the count test's
flag the base kept at 0x7(%rsp)); so on the natively compiled
callee's path the header is made into %rcx, spilled (`mov
%rcx,(%rsp)') and reloaded three times (`mov (%rsp),%rcx'), and the
record's interpreter pointer spilled and reloaded, less the flag's
stack test and one move.  Form C's rise was the same in the same
three functions (+10.0, +30.0, +3.0): it is the word's live range in
the in-line dispatch, not the second argument.

Does any GNU form keep the gain without it?  GNU's form passes the
word (funcall_general's `fun', eval.c 3044, given to exec_byte_code,
3252); in Emaxx the dispatch's type tests and the native and subr
arms need the header (NativeFunctionRef, BuiltinRef, the tag
tests), so passing the word keeps a second value live through the
dispatch Fmaphash, mapcar1 and Fapply hold in line, whichever of the
two the arm then derives (form C passed both, form D the word
alone: the same rise).  The head passes the header the dispatch
already holds and makes the word again in the arm (`or $0x5', one
instruction); form D's word-only arm costs more than that on
`funcall' itself (above).  No GNU form built keeps the re-tag's
removal without the callees' rise; the only other source of the
word, the cell read again in the arm, is not GNU's form either
(funcall_general reads it once).  The re-tag stays, shown (5.9: GNU's
form built and measured, the instruction staying): GNU's form, form
D, is dearer than the head on every probe it moves (`funcall' +0.9,
`apply' +1.0, native `mapcar' and `maphash' of a byte-compiled
function +9.8 and +10.1, the three callees +10.0, +30.0 and +2.0), so
it is no trade.  The log's earlier "shown: GNU's form removes it ...
a trade" (form C) is withdrawn: form C is not GNU's form.

### F1: the unshown pieces on S22's probe

On the code kept (92f5f4c6's, form D reverted; cb2320c0 changes
comments only), each piece's GNU form built from cb2320c0 and
measured with the head h473b (92f5f4c6's release, the same code) in
this session (np/np-h473b.txt, np-s473X.txt).

**F9's two `jmp's** (direct_native_funcall after the arm's call:
`test $0x1,%al; je; jmp; mov %rdx,%r15; jmp; mov %r15,%rax', the
`Option''s join).  Form E (bin/s473d, scratch/r473f/form-e.diff): the
arm's entry tests (is_bytecode, plain_bcall_entry,
collection_cannot_be_due) made in the dispatch before its call
(`plain_bytecode_funcall_admits', in line), the decline staying
there, and the arm returning the word with no `Option' (its error
remembered and 0 as before).  This is not S24's design (S24 records
once before the dispatch and ends the declines), so it can be built
without it.  Measured (base b473a / head h473b / form E):
native-funcall 352.2 / 344.2 / 345.1, native-apply 563.2 / 555.1 /
556.1, native-mapcar 4,756.9 / 4,677.0 / 4,722.3, native-maphash
3,176.1 / 3,096.1 / 3,106.2, native-mapcar-nat 3,048.4 / 3,048.4 /
3,053.7 (+5.3 over the base), native-maphash-nat 1,396.1 / 1,396.2 /
1,386.2, native-apply-nat 424.1 / 424.2 / 422.2.  On `funcall' the
dispatch 58 to 78 and the arm 121 to 102: the `Option''s `test; je;
mov %rdx,%r15' and one of the two `jmp's go, the other `jmp' (after
the call, to the shared epilogue) stays, the word is moved to %r12
and back (`mov %rax,%r12', `mov %r12,%rax', +2), the entry tests move
into the dispatch with their padding; +0.9 on the whole.  In mapcar1
the entry tests in line make invoke_native_mapcar 23.5 instructions
an element dearer (896.1 to 1,131.4 a unit) for 19.0 fewer in the arm.
It fails the condition (native-mapcar-nat +5.3) and is dearer than
the head on `funcall', `apply', `mapcar' and `maphash' of byte code:
not kept, reverted.  So the two `jmp's are shown: GNU's form of the
join (the arm answering the word, the decline decided before it)
removes one of them and the `Option''s test only at a cost to every
probe that reaches the arm; the other `jmp' (form E's `jmp' after
the call) joins the byte-code arm's answer to the epilogue the
native and subr arms share in direct_native_funcall: funcall_general
is in line in Emaxx's Ffuncall (its arms in line, round 472's form for
the natively compiled callees), where GNU's Ffuncall calls it at one
place and falls through from its return to the epilogue (the
listing, 1f68f9-1f692a, has no jump there).  A form without that join
is funcall_general's arms out of line, which round 472 measured in
the subrs that call Ffuncall (2a52ca2d: native `mapcar' and `maphash'
of a natively compiled function 26 and 27 instructions an element
dearer than with the arms in line).

**F9's `lea'** (the arguments' address: the dispatch computes `args
+ 1' and spills it before the type tests, `lea 0x8(%rbp),%rax; mov
%rax,0x18(%rsp)', for the native arm's switch, then makes it again
for the byte-code arm's call, `lea 0x8(%rbp),%rcx').  GNU computes
`args + 1' once, at funcall_general's call (eval.c 3093).  The source
splits the words once, before the type tests
(`split_first_unchecked'); the spill at the split is LLVM's, for the
in-line native arm.  Form F (bin/s473e, form-f.diff): `args + 1' made
at each arm's call, as GNU makes it at funcall_general's one call
(the function read as `args[0]' before the tests).  Measured (base /
head / form F): native-funcall 352.2 / 344.2 / 342.2, native-apply
563.2 / 555.1 / 558.2, native-funcall-native 188.1 / - / 191.1,
native-funcall-subr 191.2 / - / 196.1, native-apply-nat 424.1 /
424.2 / 432.1; mapcar, maphash and the other two callees as the
head.  On `funcall' (acct-s473e-dnf.txt, 14 to 12 differing) the
`lea; mov' before the tests go and the count's copy for the call is
made in place (`lea -0x1(%r14),%r8' for `lea; mov %r12,%r8'), an
executed `nopl' pad comes: -2.  But the native and subr arms, which
now make the address in their own blocks, pay 3.0 and 4.9 a call
and Fapply's natively compiled callee 8.0: it fails the condition.
Not kept, reverted.  Shown: GNU's form of the address removes the
spill and the second `lea' from the byte-code arm's path only at
those costs.

**R5's `mov %r14,%rdx' and `jmp'** (run_verified's Breturn at the
entry frame: the value popped into %r14 at the op's start, then the
exit's `mov $0x1,%eax; jmp' to the epilogue the loop's other way out
shares, whose first instruction moves %r14 to the `Option''s payload
register).  GNU's exit (bytecode.c 1774-1779) restores `bc->fp' and
then reads `result = TOP' and returns it; its Breturn reads TOP
(`val') only on the `saved_top' path (884-886).  Form H (bin/s473f,
form-h.diff): the entry frame's Breturn returns `*sp' read after
`leave_entered_frame', as `result = TOP'; the pop (`value' and the
drop) is made on the other two paths, the handler's full return and
the return into a byte-code caller, where it was.  On `funcall'
(acct-s473f-rv.txt against the review's h473b-rv.txt, 18 to 16
differing): the early pop's `mov (%rbx),%r14' and `add $-8,%rbx', the
payload move `mov %r14,%rdx' and the jump-erratum `xchg' before the
second frame compare go; `mov %rbx,%rcx' (SP kept for the exit) and
`mov (%rcx),%rdx' (TOP read into the payload register at the exit)
come: run_verified 108 to 106.  The `jmp' to the shared epilogue
stays (7ed85a): LLVM joins the exit with the loop's other way out,
None with LEFT written for the full loop to go on (the verified
machine's, A2.3's), at one epilogue it does not duplicate; GNU's
exec_byte_code has one return, `exit:', which falls into its
epilogue.  Measured (scratch/r473f/m2.sh): every native probe within
0.1 of the base but native-funcall 352.2 to 342.2, native-apply 563.2
to 553.1, native-mapcar 4,756.9 to 4,656.9 and native-maphash 3,176.1
to 3,076.1 (2 an element fewer than the head); probes.sh (labels
r473-a, the base in this session, and r473-f): within 2 of the base
but native-funcall 390.1 to 380.2, native-apply 390.1 to 380.1,
mapcar-bc 33,692.3 to 33,488.2, callint 1,160,043.7 to 1,159,960.3,
callint-p -7.1, killall -16.4, apply-11 -3.1, and lex-rec 43,535.2 to
43,541.9 (+6.7; the head's was +7.9 in round 473's session; by
function below); the three callees equal (3,048.4, 1,396.2 to
1,396.1, 424.1 to 424.2).  Startup, four runs each (startup2.txt):
the base 111,433,963 to 111,438,448, form H 111,433,937 to
111,437,263.

**R4's 3** (run_verified's first dispatch: the hoisted constant
`movabs $0x7fffffffffffffff,%r15', the stack top's `lea
(%rax,%rbx,8); add $-8' and the interpreter reloaded, `mov
0x8(%rsp),%r13').  GNU dispatches the first op from the locals its
setup leaves (bytecode.c 606, 1763; its listing reads pc and a flag
from stack slots and hoists a constant there too, 2428c3-2428f1).  A
form short of A2.3 can be built: the loop's constants, top and pc
carried across the outer loop's passes as GNU's locals are, set from
the entry for the first op and again by each pass after an exit
(Continued, Switched), where the outer loop read them back from the
LoopState at every pass.  Form G (bin/s473g, on form H;
form-hg.diff) set them before the loop from the LoopState; form G'
(bin/s473h, form-hg2.diff) took the first op's constants and pc 0
from the entry itself.  Neither removes the three: the `movabs', the
`lea; add' (LLVM splits the three-operand address words + 8 * top - 8,
the slow-LEA tuning) and the interpreter's reload stay at the head,
and the loop-carried values add copies there (G': `xor %r13d,%r13d'
and a register copy for the stack loads go, `mov %rbx,%rcx; ... mov
%rcx,%rbx' and `mov %r13,%r12' come).  Measured against form H
(native-funcall, -apply, -mapcar, -maphash; np-s473g.txt,
np-s473h.txt): G 346.1, 557.1, 4,696.9, 3,116.1 (+3.9 to +40.0); G'
345.1, 556.1, 4,686.9, 3,106.1 (+2.9 to +30.0).  Not kept, reverted.
So the three are shown: GNU's form of the loop's first state leaves
them in place at a cost; they are the register allocation of the
verified machine's loop head, which A2.3 replaces.

Form H and lex-rec: probes.sh put lex-rec +6.7 over the base, and by
function (fn.py, base against form H) +5.0 at PAD min and +5.7 at PAD
1000, all in live_small_vector_holding (+4.7, +6.6), the collector's
conservative scan; against the head h473b, +4.5 (PAD min), +4.9
(1000), +4.9 (37) and +2.5 (200), live_small_vector_holding +4.2 to
+4.8 in all four, nothing else above 0.8 (fn-lex-rec-headH-*.txt).
Only run_verified and the arm differ in code between the base and
form H (renormalized objdump, rn-s473f.txt against the review's
rn-b473a.txt), run_verified's frame is the same size (0x1d8), and
run_verified's own count on lex-rec does not move; but lex-rec runs
run_verified, whose stack slots form H fills differently, and the
scan's rise over the head has one sign in every environment.  So
form H is not free on a covered probe: not kept, reverted
(form-h.diff).  A trade for the landing side, named here and
recorded by nobody: form H takes 2 instructions from every return
of byte code to a caller outside the byte-code loop (native
`funcall' and `apply' -2.0, native `mapcar' and `maphash' of a
byte-compiled function -20.0 a unit of ten, mapcar-bc -204.1,
killall -16.4, callint -83.4, callint-p -7.1, apply-11 -3.1 against
the base) and R5's payload move with them, for lex-rec about 4.5 a
unit dearer in the conservative scan.  R5's `mov' is thus shown
(GNU's form built and measured, kept out for the trade), and its
`jmp' too (form H leaves it).

### F3

The lex-rec paragraph of "Step 3" is restated in place (marked
"Restated in the fix pass, F3"): round 471's literal test not met,
live_small_vector_holding 0.0 to +2.9 over eight environments and
never below the base; the placement resting, as round 472 recorded,
on the code (the arm the only function changed, the review's
normalized objdump of all 10,886; the arm executed 0 a unit in
lex-rec).  "Its sign changing with the environment" is dropped.  No
code changes in this pass (every form reverted), so lex-rec was not
measured again for F3; the final head's figures are below.

### F4

cb2320c0 (comments only): run_entered_inline's comment names
`funcall_closure''s frame (funcall_closure_in_place its body, a frame
of its own below its caller's as exec_byte_code's is below
Ffuncall's) and `run_entered''s (below Fbyte_code's
execute_closure); leave_returned_funcall's names
`run_entered_then''s compare for the nonexistent
`run_entered_returned', and its second caller,
leave_innermost_funcall, which has tested RECORD against the
length.  Checked: the guard's two tests on the gate profile, plain
and under EMAXX_GC_VERIFY=1 (guard-f4-*.txt); rustfmt; clippy
--all-targets --all-features -D warnings.  Pushed.

### `funcall''s path on the final head (cb2320c0, bin/h473c)

The final head's code is 92f5f4c6's: direct_native_funcall 58, the
arm 121, run_verified 108, each instruction for instruction the
review's h473b listings (insdiff: 0 differing in each;
acct-h473c-*.txt).  So the pieces of "`funcall''s path after S22,
piece by piece" stand where the table puts them; this pass changes
their classes only:
- F9's `lea' (1): (b) shown, form F (GNU's `args + 1' at the call:
  -2 on the path, the native and subr arms +3.0 and +4.9,
  native-apply-nat +8.0).
- F9's two `jmp's (2): (b) shown, form E (the arm's answer without
  the `Option', its entry tests before it: one `jmp' and the test go,
  +0.9 on `funcall' and native-mapcar-nat +5.3); the `jmp' form E
  leaves is the in-line funcall_general's join to the shared
  epilogue.
- F13's re-tag (1): (b) shown, form D (GNU's word passed alone:
  `funcall' +0.9 over the head, the callees +10.0, +30.0, +2.0): no
  trade; form C's "trade" withdrawn.
- F13's state load and the two spills S22 brings (3): (b) shown,
  form B (the second pass).
- R4 (3): (b) shown, forms G and G' (the loop's first state carried
  from the entry: the three stay, +2.9 to +3.9 on `funcall').
- R5's `mov' (1): (b) shown, form H (removed, with the early pop and
  a pad: -2 on every return of byte code to a caller outside the
  loop, lex-rec +4.5 in the conservative scan): a trade, named for
  the landing side.  R5's `jmp' (1): (b) shown, form H leaves it.
By class (implementer's table, the unshown 12 now shown): credits
-83; bound 3; A2.3 covered 15; (a) 6 (S24 4, est.; S26 2); (b) shown
48 (F2 2, F9 6, F13 13, F14 6, F15 3, F18 2, R3 7, R4 3, R5 6); the
jump-erratum padding 4; (b) unshown 0; (c) not covered 34.
-83 + 3 + 15 + 6 + 48 + 4 + 34 = 27.

### The final head's checks (cb2320c0, bin/h473c, a clean release)

Measured in this session (scratch/r473f/m5.sh, m6.sh), base b473a:
- Every native probe (np-h473c.txt against np-b473a.txt): within 0.2
  of the base but native-funcall 352.2 to 344.1, native-apply 563.2 to
  555.1, native-mapcar 4,756.9 to 4,676.9, native-maphash 3,176.1 to
  3,096.1; the three callees 3,048.4 to 3,048.4, 1,396.1 to 1,396.2,
  424.1 to 424.1.  GNU in the same session (np-gnu-1.txt):
  native-funcall 316.0, native-base 50.0 (h473c 51.1).  `funcall''s
  excess: (344.1 - 51.1) - (316.0 - 50.0) = +27.0 (the base +35.1);
  5.7's bound 18.5: 8.5 over, about +21 after S24 and S26.
- probes.sh, labels r473-a (the base, this session) and r473-k (the
  final head), of one length with r473-b: within 2 but native-funcall
  390.1 to 382.2, native-apply 390.1 to 382.2, callint 1,160,043.7 to
  1,159,975.8 (-67.9), callint-p -7.0, lex-rec 43,535.2 to 43,543.8
  (+8.6) and mapcar-bc 33,692.3 to 33,698.3 (+6.0); the three callees
  equal.
- By function (fn.py, base against the final head): lex-rec PAD min
  43,385.0 to 43,383.9 (-1.1; live_small_vector_holding -0.4), PAD
  1000 43,488.0 to 43,491.3 (+3.2; live_small_vector_holding +2.6),
  nothing else above 0.4 (fn-lex-rec-final-*.txt); mapcar-bc PAD min
  -6.0, PAD 1000 -9.1, no function rising above 0.7 (pdumper_load
  +0.7 at min, -3.2 at 1000; fn-mapcar-bc-final-*.txt): mapcar-bc's
  +6.0 is probes.sh's work directory's.  lex-rec as F3 states it; here
  live_small_vector_holding is 0.4 under the base at PAD min, within
  the base's own spread.
- Startup, four runs each (startup3.txt): the base 111,437,091 to
  111,438,433, the head 111,423,013 to 111,427,563 (mean -11,622).
- Tests on the gate profile, plain and under EMAXX_GC_VERIFY=1: the
  guard's two (guard-final-*.txt), the cli_parity tests matching
  funcall, native, debug, apply, backtrace, mapcar and binding, 60
  (cli-related-*.txt), the library tests matching native_comp, 235
  (lib-native-*.txt), and bytecode, 95 (lib-bytecode-*.txt): all
  pass.  rustfmt and clippy --all-targets --all-features -D warnings
  clean on cb2320c0's text.  round_audit --base bd90a90d: no hard
  finding, 358 changed lines, tests +2, assertions +2.

### Status of the fix pass

Done: F2 (form D built and measured, reverted: it fails the
condition and is dearer than the head on every probe it moves; the
re-tag shown), F1 (every unshown piece shown by a GNU form built and
measured, each reverted: forms E, F, G, G' cost a covered probe; form
H, R5's move, is a trade named for the landing side), F3 (restated),
F4 (cb2320c0, pushed).  Commits of this pass: cb2320c0 alone; the
head's code is 92f5f4c6's.  Left for the landing side: form H's
trade (R5's move and the pop, 2 an exit of byte code to a caller
outside the loop, against lex-rec about 4.5 a unit in the
conservative scan); lex-rec's placement on the final head (as round
472's); S24 and S26 change the path again.

## The landing side's decision: form H kept, a trade

The landing side takes form H's trade.  The form is GNU's
(exec_byte_code's `exit:' restores bc->fp and then returns `result =
TOP', bytecode.c 1774-1779; the value is not popped first).  It takes
2 instructions from every return of byte code to a caller outside the
byte-code loop, Rust's or native code's (mapcar-bc -204.1, callint
-83.4, killall -16.4, `funcall' and `apply' -2.0, native `mapcar' and
`maphash' of a byte-compiled function -20.0 a unit of ten).  The only
rise is lex-rec, about 4.5 a unit (fn.py against the head: +4.5, +4.9,
+4.9 and +2.5 at PAD min, 1000, 37 and 200), all in
live_small_vector_holding.  That is the collector's conservative scan,
whose code does not change; it reads run_verified's stack slots, which
form H fills differently.  36d4a11e is form-h.diff on cb2320c0 with
the SAFETY comment of the entry frame's return reworded: leaving the
frame restores the frame, base and top and writes no word, so TOP is
still the value at sp.  Tests on the gate profile, plain and under
EMAXX_GC_VERIFY=1: bytecode 95, native_comp 235, the guard's 2, all
pass.  rustfmt and clippy clean; round_audit no hard finding (374
changed lines, tests +2, assertions +2).  Release bin/h473d; gate
r473b.  Recorded by name in the entry: "the entry frame's return
read as GNU's, lex-rec's scan" (a trade, the landing side's).

## Found by the gate: operating-system-release (landing side)

Gate r473b on 36d4a11e was stopped by a container restart.  Its rerun,
r473c, failed one test: 2,741 passed, 1 failed in primitives,
operating_system_release_is_wired_to_the_uname_syscall.  The image
answered 6.18.44-fc-v5705 where uname now answers
6.18.44-fc-v5796; the host's kernel had changed with the restart.
bin/h473d, built before the change, printed v5705.  GNU's binary,
dumped on 19 December, printed v5796.

GNU's init_editfns ends by setting Voperating_system_release from
uname (editfns.c 136-146).  emacs.c:main runs it in every process
(2539), after load_pdump in a dumped one.  Emaxx computed the value
in the variables' initial table (eval.rs) and init_editfns set only
the user names, so an image carried the dump builder's release.

This is pre-existing: not a regression of the round, and not a crash,
hang or data loss.  It is fixed in the round because the gate cannot
pass on this host without either the fix or a rebuilt image, and a
rebuilt image would only hide it.
- d8b14422: the test, restored_process_replaces_the_dump_builders_operating_system_release,
  which failed before the fix.
- 45bc422c: init_editfns sets the variable after the user names, and
  the table leaves it nil.

Checks:
- Tests on the gate profile, plain and under EMAXX_GC_VERIFY=1, all
  pass: operating_system_release (2), restored_process (3),
  init_editfns (1) and image_install (3).
- rustfmt and clippy are clean.  round_audit finds no hard finding
  (427 changed lines, tests +3, assertions +3).
- Release bin/h473e, compared with h473d by normalized objdump
  (scratch/r473rev/norm.py and renorm.py): only init_editfns and
  init_once_and_syms_of differ.  It prints v5796.
- Startup, four runs each in one session:
  - the base: 111,448,056 to 111,449,532 (mean 111,448,796);
  - h473d: 111,443,914 to 111,446,232 (mean 111,445,420);
  - h473e: 111,446,939 to 111,450,140 (mean 111,448,908), 112 over
    the base's mean and within the base's own spread.  The uname call
    in every process costs about 3,500.
- Gate r473d runs on 45bc422c.
