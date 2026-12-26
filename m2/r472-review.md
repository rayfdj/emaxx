# Review of round 472: D4 stage S21, the subr arm in funcall_subr's form

Commits bd856f8b..2a52ca2d on wip/r472 (030abae8 the guard, 77daca3b the stage,
4039bc46 both native arms apart, 2a52ca2d the final form), judged at 2a52ca2d.
Binaries: base bin/b472a (5b27f977); head bin/h472c (build.log: 2a52ca2d, 0 dirty
files, RELBUILD-DONE).  h472c's .text is s472k's byte for byte (objcopy of .text,
cmp), so the log's s472k runs are the head's.  GNU: /home/user/emacs/src/emacs.
Scratch: /home/user/emaxx-work/scratch/r472rev/ (below `S/`).  No build, no cargo
test, nothing changed in /home/user/emaxx-r472.  Every GNU process ran under
`ulimit -v 3000000` and `timeout 60`, every Emaxx process under `timeout 120`;
valgrind one at a time.  (A second instance of this review shares the machine
under S/r2/ and starts valgrind only when none runs; nothing of it is used here.)

`rt` is src/lisp/native_comp/runtime.rs at 2a52ca2d.

| Q | Verdict | Findings |
|---|---|---|
| 1 Scope | PASS | |
| 2 Soundness | PASS | |
| 3 Behaviour | PASS | |
| 4 The guard | PASS | |
| 5 Cost | PASS | (lex-rec by Q9b) |
| 6 The leftover | FAIL | F1 |
| 7 Anything else | FAIL | F2, F3, F4 |
| 8 The const generic | PASS | (the trade is F3) |
| 9 The cost exceptions | PASS (a, b, c) | (9b with a caveat) |

## 1. Scope: PASS

- Files: rt and tests/cli_parity.rs only (`git diff --stat`).  No added line
  holds `static`, `OnceLock`, `thread_local`, `#[allow(`, `#[expect(` or
  `cfg_attr` (grep of the diff's `+` lines).  New items: `call_fixed_target`
  (rt:238, the switch), `call_many_target` (rt:282, aMANY),
  `invoke_plain_native_funcall_apart` (rt:4991, an `#[inline(never)]` wrapper),
  `leave_plain_native_funcall` (rt:5012), `leave_marked_native_funcall`
  (rt:5035), `signal_plain_funcall_arity` (rt:5142), and the const parameter
  NATIVE_ARM_IN_LINE (rt:4891; Q8).  No cache, table, tag, fast path or
  run-time dispatch.
- Machine code (S/objall.py: every function of both binaries disassembled,
  addresses, RIP offsets and data addresses normalized; S/obj/changed.txt):
  10,878 functions each; six changed (direct_native_funcall,
  invoke_native_mapcar, native_subr_1226 maphash's entry, native_subr_0908
  apply's entry, direct_native_plist_member, invoke_native_funcall),
  call_word_target gone, the four new functions above.  Every other function is
  identical.
- Against eval.c, line by line:
  - The record first: rt:5071-5082, S6's exclusion and the entry tests, then
    `enter_plain_native_funcall` = 3086.  No count test before it (the head's
    listing, S/acct/h472c-fs.txt: none between the dispatch and the record).
  - The count once, after the record, in funcall_subr's order: rt:5087-5088
    `count < min_args` (3139); rt:5094 `maximum as u16 <= 8 && count <= maximum`
    (3143, the order the comment explains by `eassume (numargs >= 0)`); the
    argbuf copied and cleared only when count < maximum (3145-3153);
    rt:5116 `maximum == -2 || maximum > 8` to aMANY (3183-3184); else the
    error.  In the listing: `movzwl; cmp; jb`, `cmp $8; ja`, `cmp; jae`, `jbe`,
    and call_fixed_target's own `cmp $8; ja; jmp *` (as GNU's switch bound).
  - The switch with no convention word: `call_fixed_target(target, maximum, a)`
    (rt:5115); its objdump is the bound test, the jump table and a tail `jmp
    *%rax` for a0-a6.
  - The errors from inside the frame with GNU's data: rt:5150-5163,
    `(invalid-function SUBR)` for UNEVALLED, `(wrong-number-of-arguments SUBR
    COUNT)` otherwise (XSETSUBR, make_fixnum (numargs)), signal_or_quit before
    `leave_plain_funcall`, then remember_helper_error: the order of the full
    path the base took for an arity error (rt:5371, 5374-5383).
  - The exit: rt:5019 `frame_debug_on_exit(depth)` is `.get(depth)`
    (variables.rs:3472-3476), the record read at its index with the index test
    kept = `backtrace_debug_on_exit (specpdl_ref_to_ptr (count))` (3096); not
    marked, `leave_plain_funcall(depth)` = truncate_backtrace_frames and
    `lisp_eval_depth--` (variables.rs:3409-3414) and the word, no `Result`;
    marked, `leave_marked_native_funcall`, `#[cold] #[inline(never)]` (3097 as
    call_debugger).  GNU decrements the depth before the test; Emaxx after the
    pop, with call_exit_debugger lowering it around the debugger
    (core.rs:1751-1760): no state between them differs.
  - The native arm shares the exit: rt:4983-4984.
  - S6 stays: rt:5071-5073.
- Spread: past the two arms and their exit the code reaches what they call
  (call_word_target's split, so RegisteredNative::call and the full path's
  DirectFuncallTarget::invoke call call_fixed_target; invoke_native_funcall's
  code changed 617 to 613 lines, the same calls) and the four callers whose
  native arm is now a call (mapcar1, Fmaphash, Fapply and Fplist_member's
  predicate; the last is not named by the round, F2).  Nothing else.

## 2. Soundness: PASS

- No reference across the subr's call.  `interpreter` is the raw pointer read
  from ACTIVE (rt:5074) and kept as a pointer, as at the base; each `&*` and
  `&mut *` of it is made for one statement (rt:5075-5082, 5019, 5022, 5045,
  5161-5163).  `descriptor` (the static subr's) is read before the call only.
  `active: &ActiveCall` spans the call as in the base's arms; a nested call
  writes only its `Cell` fields (rt:793-806).  The apart wrapper passes the
  same `&ActiveCall` out of line, as invoke_plain_bytecode_funcall
  (rt:5184) already did.  In signal_plain_funcall_arity the `&mut` made for
  signal_or_quit lives across the debugger it can run: the pattern of
  prepare_helper_exit (rt:6707-6722) and of the base's full path (rt:5371);
  the debugger's Lisp works from that reference's derivations (S-DERIVED,
  rt:808-831).
- The index after the return.  A throw caught inside the subr restores a
  catch's length, made after the record (at least depth + 1).  Frames a
  signalling byte op records are dropped by the activation itself
  (finish_activation, vm.rs:5037-5046; an in-frame condition-case unwinds
  them, vm.rs:608-611), so none is left above the record when the subr
  returns, and the base's `.last()` and the head's `.get(depth)` read the same
  frame in every reachable state (the guard's mark-and-catch row answers GNU's
  on the base).  Were one left, the head reads the record's own mark (GNU's)
  and truncate drops all above.  A thread switch: each thread's backtrace is
  its own context's (threads.rs:5342-5365), back before the subr returns.  If
  the record were gone, `.get` answers false and truncate pops nothing.
- An error the subr raises leaves inside its entry: remember_helper_error ->
  prepare_helper_exit -> jump_nonlocal (rt:6695-6700); the exit is not reached.
  The base's `Result` held only the exit debugger's error
  (native_funcall_exit_debugger, rt:5245), and it stays in
  leave_marked_native_funcall.  Rows `(1 car (1))` and `(2 mapcar (zz-bc-signal
  (1)))`: GNU, base and head print the same (Q3).

## 3. Behaviour: PASS

- The guard's program (extracted from tests/cli_parity.rs; identical to
  scratch/r472/guard/arity.el), S/guard/run.sh as cli_parity runs it: GNU,
  base and head print the same 51 lines, and base and head the same under
  EMAXX_GC_VERIFY=1 (S/guard/{gnu,base,head,base-v,head-v}.out, cmp).  It
  holds the rows the brief names: wrong counts to `substring` (fixed with
  optionals), `max`, `funcall`, `make-byte-code`, `call-process-region`
  (MANY), `completing-read` (eight), native `zz-n9` (more than eight),
  special forms by symbol and as the object, from native `funcall`, `apply`,
  `mapcar`, `maphash`, with handler-bind's frames and `debug-on-error`'s
  debugger; `backtrace-debug` marking the frame (exit debugger returning,
  throwing, signalling); byte code that signals and is caught inside a subr.
- A second program of mine (S/extra/extra.el): the frame of a subr given
  fewer words than its maximum (`mapconcat` without its separator: the frame
  shows the caller's two words), the same frame marked, a throw and a signal
  caught inside `mapcar`'s callee, wrong counts to `mapconcat` (5 and 1),
  `make-byte-code` (1), `let`, a thread switch inside `thread-join` and
  `thread-yield` called by native `funcall`, and the batch error backtrace of
  `(funcall 'car 1 2 3)` from native code (`car(1 2 3)` recorded): GNU = base
  = head, and base and head under EMAXX_GC_VERIFY=1 (S/guard/x-*.norm).
- No C subr has a finite maximum above eight, in GNU or in Emaxx (the
  program's mapatoms row: nil); only native functions reach "more than eight",
  through the native arm's unchanged decline.
- Per change: the arity test after the record and the signal from the frame
  could alter the signal's data, the frames handler-bind and the debugger see,
  the depth and the frames left: none does.  The base already gave GNU's
  frames through the full path (invoke_native_funcall records and signals
  inside), so the change is behaviour-neutral against the base, not the
  answer change the plan expected.  S6's test moved first: the same decline.
  The switch and aMANY: the answers, unchanged.  The exit at the index:
  debug-on-exit, the same in every reachable state (Q2).  The marked path apart
  and call_word_target's split: the same calls.  The const generic: placement.

## 4. The guard: PASS

- The rows do what the name and the comment say (each named shape, caller and
  exit is a row above), and the expected output is GNU's at run time
  (assert_same, cli_parity.rs:745-763), as cli_parity's rows are.  No source
  path hands work to GNU.
- No test changed or removed: the diff's `-` lines hold no `#[test]` or
  assertion; rt's hunks end at rt:5510 (tests from rt:7792); tests/ only adds.
- A wrong form of each moved piece fails a row: signalling before the record
  or after the pop drops the callee's frame from the hb and dbg lists (every
  arity row); the switch on the count or an uncleared argbuf changes `(1
  substring ("abc"))`; MANY called fixed changes `(2 max (1 2))`; the exit at
  another index loses the exit debugger on the marked rows (`mapcar`,
  `funcall`, `apply`, `eval`, `zz-nmark`); popping before the debugger changes
  the debugger's frames (`(:debug-on-exit t)` gone), and a lost value or error
  changes the return, throw and signal rows; a depth leak on the return
  stops the 500-round loop.
- The base's form of each piece cannot fail any row: the base already prints
  GNU's 51 lines, and each piece is behaviour-neutral against it (Q3).  That
  is the code's property, not a gap in the guard.
- Full-count calls of fixed maxima four to eight are not in cli_parity; the
  library tests call call_word_target -> call_fixed_target for fixed entries
  up to eight words (rt:11317-11330, 11500-11515; the log's runs, 235 pass).
- 030abae8's message says 52 lines; the program prints 51 (the log's section
  2 records it; no amending).

## 5. Cost: PASS

a. In one session (S/np/np.txt; 100,000 and 300,000, the minimal
   environment):

   | Probe | GNU | Base | Head | Log (base, head) |
   |---|---|---|---|---|
   | native-base | 50.0 | 51.1 | 51.2 | 51.1, 51.1 |
   | native-funcall-subr | 209.0 | 217.1 | 193.1 | 217.1, 193.1 (GNU 209.0) |
   | native-funcall-native | 207.0 | 201.2 | 193.2 | 201.1, 193.1 |
   | native-funcall | | 351.1 | 352.2 | 351.2, 352.1 |
   | native-mapcar | | 4,761.8 | 4,754.6 | 4,761.8, 4,754.7 |
   | native-maphash | | 3,166.1 | 3,166.1 | 3,166.2, 3,166.2 |
   | native-apply | | 561.1 (x3) | 563.1 (x3) | 561.1, 563.1 |

   All within 0.5 of the log's (largest: funcall's rise, 1.1 against 0.9).
   `funcall-subr`: (193.1 - 51.2) - (209.0 - 50.0) = -17.1, within 5.7's 3.5;
   `funcall-native` 193.2, not above 201.  Also: callint-p, two runs a side in
   two environments, head - base +0.1 and +0.6 on the means, at most 1.8
   between any two runs (S/np/m5.txt); startup, four runs a side:
   base mean 111,520,851, head 111,501,950; probes.sh's native-mapcar (a subr)
   2,994.9 to 2,955.8 (S/np/q8.txt).  callint and the rest of probes.sh were
   not run again (the log: callint -2,211, the rest within 0.6).
b. fn.py (S/fn/, PAD min and 1000, base against head and base against base):
   lex-rec's rise is in the conservative scan only (live_small_vector_holding
   +1.7/+0.9, mem_find +1.0/+1.2, conservative_values' closure +0.9/+1.0;
   base against base -0.1 and 0.0); mapcar-bc has no function that rises in
   both (Q9).  Neither rising function is code this round changed or put in
   line (normalized objdump identical).  apply's +2 and funcall's +1 are in
   functions the round changed (native_subr_0908 175 to 177, every other
   function equal, S/np/cg/*/native-apply-k; direct_native_funcall) and are
   within 2 without a placement argument.

## 6. The leftover: FAIL (F1)

My listing of one unit (S/acct/h472c-fs.txt; GNU's annotated by addr2line,
S/acct/gnu-fs-ann.txt): head 136 a call (direct_native_funcall 121,
call_fixed_target 8, `symbol-plist`'s entry 7) against GNU's 153 (Ffuncall 61,
funcall_general 47, funcall_subr 39, Fsymbol_plist 6).  Every piece of the log's
8.5 is where it says, instruction for instruction: S1 18 + 3, S2 `test; jle`, S3
8 (ba591d-29, ba5b14-1c, ba5da0-a5), S4 9, S5 3, S6 `cmp $0x354fb8; je`, S7 5,
S8 19, S9 25 and the `nopl` (ba5958), S10 9 + 3, S11 6 + 2, S12 14 (ba5c21 and
ba5da8-ba5df6), S13 7; GNU's S8 19, S10 18, S11 6 and S12 4 check against
eval.c 3086-3098 and 3139-3161.  The pieces sum to -17; measured -17.0.  Classes
as 5.8 and 5.9 give them, but:

F1.  Two pieces are not settled as 5.8 and 5.9 require.  (i) S12's index test
with the length it loads (`mov (%rdi),%rax; cmp %rax,0x8(%rsp); jae`,
ba5daf-ba5db7, 3) is classed "S21's terms": not (a), (b), (c), a credit or the
bound, and none of 5.9's seven names covers it; GNU's specpdl_ref_to_ptr reads
`count` with no test.  (ii) Four single instructions stay "(b), unshown" on the
probe's path (the arguments' address reloaded, ba5d8d; the depth plus one
spilled, ba5c21; the depth reloaded for the length's store, ba5de7; the `jmp`
to the shared epilogue, ba5df6); 5.9: "A stage whose probe still executes an
unshown piece shows it ... or removes it".  The log lists both as left (section
9).  Smallest correction: propose the index test as a (b) by name for the
landing side (its reason: an index Rust bounds-checks where GNU trusts `count`;
Q2 finds the record present in every reachable state, so GNU's unchecked read
is the alternative), and for each of the four build a GNU form or have the
landing side decide it.  (A label only: S11's shown +1 is the answer's move into
%r14, ba5d9d, which pairs with S1's move back; "the target passed to the switch
apart" names it loosely.)

## 7. Anything else: FAIL (F2, F3, F4)

F2.  plain_native_funcall's comment (rt:4875-4880) and the messages of 4039bc46
and 2a52ca2d name mapcar1, Fmaphash and Fapply as the callers whose native arm
is a call, but native_funcall_in_subr (NATIVE_ARM_IN_LINE false, rt:5510) also
serves Fplist_member's predicate (rt:6356); its entry direct_native_plist_member
is one of the six changed functions (615 to 454 lines), and GNU's Fplist_member
calls Ffuncall out of line too (objdump).  Correction: name Fplist_member in the
comment (and in the landing entry).

F3.  The final form's cost to the arm it moves is measured nowhere in the round
and stated nowhere.  With a natively compiled callee (S/probes/*-nat.el, the
tools probes with `native-compile` for `byte-compile`; S/np/q8.txt):

| Probe (unit) | GNU | Base | 77daca3b | 4039bc46 | Head |
|---|---|---|---|---|---|
| mapcar, 10 elements | 4,688.8 | 3,103.5 / 3,104.2 | 3,191.5 | 3,359.1 | 3,365.8 / 3,366.7 |
| maphash, 10 entries | 1,938.0 | 1,456.2 | 1,506.1 | 1,695.1 | 1,726.2 |
| apply, one call | 415.0 | 430.2 | 420.1 | 434.2 | 439.1 |

The head is 26.2 an element dearer on mapcar, 27.0 an entry on maphash and 8.9
on apply (apply of a native function now 24.1 over GNU's, where the base was
15.2 over).  By function (maphash): the entry 1,382 to 742, plus
invoke_plain_native_funcall_apart 820 and call_fixed_target 90.  No probe of
5.1, 5.8 or probes.sh has a native callee for these subrs, so the condition does
not see it; the comment justifies the native arm's call by the byte-code path
and the subr arm's place by the subr path, and is silent on this one.
Correction: state the trade in the comment, the log and the landing entry, for
the landing side to decide (a probe of a native callee would put it under the
condition).  I would keep the form (Q8).

F4.  Two comments misstate the code.  call_fixed_target's (rt:226-232): "the
subr is its tail call", but `a7` and `a8` are calls (`call *%rax` at +0x76 and
+0xe4), as that sentence's own stack words imply; say "its tail call for a
maximum of at most six".  leave_marked_native_funcall's (rt:5026-5027): a record
"`backtrace-debug' or do_debug_on_call marked", but the plain arms decline while
debug-on-next-call is set (the call gate, core.rs:2832-2837, read by
plain_bcall_entry, core.rs:2784), so do_debug_on_call never marks a record they
made; drop "or do_debug_on_call".

Checked and right: GNU's lines cited in the messages and comments (fns.c 3351,
5980; eval.c 2719-2723, 2765, 3067-3101, 3136-3194); 77daca3b's description;
leave_plain_native_funcall's and signal_plain_funcall_arity's comments; the log's
claim that h472c's .text is s472k's.  lex-rec does run native code, at startup
only: the changed functions' counts are equal at 2,000 and 6,000 runs
(S/lr/chk/ann-*.txt), so the log's "no native code runs" holds for the unit.

## 8. The const generic: PASS

- What it is: `plain_native_funcall` is `#[inline(always)]`; NATIVE_ARM_IN_LINE
  is a constant at each call (true rt:4434, false rt:5431 and 5510), so no test
  of it is executed and no type or data exists at run time.  In the binary:
  the native arm in line in direct_native_funcall, and a `call
  invoke_plain_native_funcall_apart` in the four other callers.  The same body
  runs either way; behaviour is unchanged (this guard's rows; round 461's
  guard, whose mapcar, maphash, apply and plist-member rows have native
  callees, extracted with its zz-auto.el and run here: GNU, base and head print
  the same 190 lines, the head also under EMAXX_GC_VERIFY=1,
  S/guard/g461-*.out).  It
  is a per-call-site inline hint, the form Rust allows (it has no call-site
  attribute), and none of common472's forbidden items.
- Forms measured by the log: 77daca3b (all in line) fails native-mapcar +38.1,
  maphash +10.0, apply +2.9 and probes.sh's native-mapcar +14.2; 4039bc46,
  s472h and s472i (the subr arm apart too) fail probes.sh's native-mapcar +108
  to +156.  Forms not tried, reasoned from measured figures: GNU's own, the
  whole dispatch out of line in mapcar1's callers as mapcar1 calls Ffuncall,
  gives every subr callee a call and a frame (s472i's 13.5 an element) and
  fails probes.sh's native-mapcar; `#[inline(never)]` on
  invoke_plain_native_funcall itself, with no generic, leaves those callers as
  the head's but gives Ffuncall's own entry the arm's call, which costs 26 to
  27 a call more than in line (F3), so funcall-native about 213 to 219, above
  201 and the base by more than 2 (an estimate; not built).
- I would keep 2a52ca2d's form: the only one that meets the condition; against
  GNU's form it is no dearer for any kind of callee by the reasoning above (one
  call level fewer for subr and byte-code callees, one call either way for
  native ones).  Its cost to native callees against the base must be recorded
  (F3).

## 9. The cost exceptions: PASS

a. native-apply, three runs a side: 561.1, 561.1, 561.1 against 563.1, 563.1,
   563.1 (561.08 to 563.07 by function): apply's entry 175 to 177, every other
   function equal.  Within 2, at the limit; it is the round's code in a
   function it changed, not placement.
b. lex-rec.  The scan's code is unchanged (live_small_vector_holding, mem_find,
   the closure: identical after normalizing; so is every function lex-rec runs
   each unit).  Head against base (S/lr/lr.txt; the base twice in each):

   | Work directory, PAD | Base | Head | Head - base |
   |---|---|---|---|
   | w1, min | 43,462.7 / 43,462.2 | 43,468.0 | +5.5 |
   | w1, 1000 | 43,492.2 / 43,492.1 | 43,495.0 | +2.9 |
   | 76 characters, min | 43,422.5 / 43,421.7 | 43,428.3 | +6.2 |
   | 76 characters, 1000 | 43,384.6 / 43,384.3 | 43,390.2 | +5.8 |
   | 19 characters, 333 | 43,534.1 / 43,533.6 | 43,541.4 | +7.6 |
   | 19 characters, 2500 | 43,507.2 / 43,507.5 | 43,517.4 | +10.1 |
   | probes.sh's length, min | 43,461.4 / 43,460.6 | 43,465.3 | +4.3 |

   The difference changes size (2.9 to 10.1; the base's own spread 0.1 to
   0.8) but not sign.  Builds whose per-unit path is the same code (normalized
   objdump: only native-code functions differ) move lex-rec far more, under and
   over the base (S/lr/builds.txt, w1 at PAD min and 1000): s472g +59.1 and
   -52.2, s472h +52.6 and -56.6, 4039bc46 +7.0 and +1.8, 77daca3b +1.4 and
   -0.1, b471a +0.8 and +2.0, h471c (the base's code) +0.2 and -0.7.  The
   count follows the binary's layout and the stack's; no source form on its
   path exists to change.  Placement.  Caveat for the landing side: round
   471's literal test (the head itself under and over the base by environment)
   is not met in the seven environments tried; the head stays above.
c. mapcar-bc.  One binary, one environment, three runs: base 33,693.7,
   33,693.6, 33,683.4; head 33,701.1, 33,684.5, 33,687.2; head - base +0.7
   there, -1.1 (w1, min), -17.1 (w1, 1000) (S/mb/mb.txt).  fn.py base against
   base: HashMap<String, i64, RandomState>::insert +7.4 (min) and -11.1 (1000);
   head against base: -5.5 and +5.3, no loop function moving.  The log's
   reading is confirmed: fixed costs that vary from run to run of one binary.

## Outside the round

- Known (the implementer): native `apply` of a one-element spread list shows
  `apply`'s frame with the list unspread (eval.c 2719-2723).
- S12's truncate compare (5.8's "(b), shown", 2) guards frames left above the
  record, which no byte-code path leaves at a subr's return (vm.rs:5037-5046;
  the byte-code arm already relies on its record being innermost,
  leave_innermost_funcall's assertion, variables.rs:3424-3429, rt:5213).
- mapcar-bc cannot resolve 2 instructions: its fixed costs vary by up to 11 a
  unit between runs of one binary.

# Re-check (78ba573d)

Brief r472-recheck: 9259a250 (comments, F2 and F4) and 78ba573d (s472t's code:
the arms in line in every caller, funcall_subr's switch apart for the subr arm,
`RegisteredNative::call::<SWITCH_IN_LINE>` false in Fapply alone), and the
landing side's D1-D3.  bin/h472d: build.log 78ba573d, 0 dirty, RELBUILD-DONE;
its .text is s472t's byte for byte (objcopy, cmp; checked here too), so the
fix pass's s472t runs (log 10.5) stand for it where noted.  My runs: one
valgrind at a time, niced, each started only when no other valgrind ran;
scratch S/rc/ (S = /home/user/emaxx-work/scratch/r472rev).  `rt` is runtime.rs at
78ba573d.  The non-root gate was not touched.

| Item | Verdict |
|---|---|
| R1 the code | PASS |
| R2 the comments | FAIL (F6) |
| R3 F3 | PASS |
| R4 the cost condition | PASS on the figures, with D1 and D2 as named |
| R5 F1 | PASS |
| R6 anything else | FAIL (F5) |
| D1 | the +10 is that one `jmp` an entry: confirmed; its class: not supported (F5) |
| D2 | placement for both; round 471's literal test met for callint-p, not for lex-rec |
| D3 | PASS |

## R1. The code: PASS

- Machine code (normalized objdump of every function, S/rc/changed-h472d.txt):
  against b472a the same six functions change as at 2a52ca2d (Fapply's,
  Fmaphash's entries, direct_native_funcall, direct_native_plist_member,
  invoke_native_funcall, invoke_native_mapcar), plus call_fixed_target,
  leave_marked_native_funcall and signal_plain_funcall_arity; call_word_target
  is back as at the base (out of line, Fapply's native arm and the full
  path).  The diff's added lines hold no `#[cold]`, likelihood hint, static,
  cache, table or fast path; its one new construct is `assert_unchecked`.
  The per-call-site choice is a const parameter folded at each call, as
  2a52ca2d's was (true rt:4446, 5530 and the full path rt:5357; false rt:5451).
- Behaviour: the guard (51 lines), round 461's guard (190 lines) and my extra
  program print GNU's output on h472d, plain and under EMAXX_GC_VERIFY=1
  (S/guard/hd*, g461-hd*, x-hd*).  Only where the switch is reached changes:
  `switch_on_max_args` in line or through `call_word_target`, the same match.
- `assert_unchecked(maximum <= 6)` (rt:4848) is sound.  Both callers of
  `RegisteredNative::call` hold `admits` (rt:5009 under `fixed = admits`, and
  rt:5357 under `.filter(admits)`), and between that test and the call there is
  only the record's write (no Lisp, no write to the function).  `admits` needs
  a register-count bit, and `refresh_register_counts`
  (native_functions.rs:191-204) sets bits only for a maximum in 0..=6.
  `max_args` is written only in `new` and the test-only `set_arity`, both
  followed by a refresh; the image path writes the count byte 0
  (`image_words`) until `set_target` refreshes it (loader.rs:1834, 2084).  It is
  GNU's `eassume` as a form (eval.c:3150, `eassume (maxargs <= ARRAYELTS
  (argbuf))`, UB if false, checked in builds with debug assertions).  The
  six is Emaxx's: the register-count limit that `call`'s six-word buffer
  already rests on, not funcall_subr's eight.

## R2. The comments: FAIL (F6)

True of the code: call_fixed_target's (the subr arm's alone, rt:5135; tail
`jmp *%rax` for 0-6, `call` for `a7` and `a8` in h472d's objdump);
plain_native_funcall's (arms in line everywhere; the switch per call site; the
6 is s472r's 567.2 against 561.1; the maphash instruction is the one `jmp`,
D1); leave_marked_native_funcall's (9259a250, F4 done); RegisteredNative::call's
SAFETY comment (R1).

F6.  Two statements are wrong.  (i) switch_on_max_args's comment (rt:241-244)
"In line in its callers: `call_fixed_target' ... and a native function's call
(`RegisteredNative::call')", and 78ba573d's message ("with two callers"), leave
out its third caller, `call_word_target` (rt:218), which is what Fapply's native
arm and the full path's DirectFuncallTarget::invoke reach.  (ii)
plain_native_funcall's "the subrs that call Ffuncall with call2's and call3's
words (mapcar1, Fmaphash, Fplist_member's predicate)": GNU's mapcar1 calls
`call1` (fns.c 3351) and Fmaphash and Fplist_member `call2` (fns.c 5980, 2598);
the arrays are of two and three words.  Correction: name `call_word_target`
among the callers; say "call1's and call2's" (or "two and three words").

## R3. F3: PASS

Base against h472d (S/rc/np.txt): native-mapcar-nat 3,103.5 to 3,048.5,
native-maphash-nat 1,456.1 to 1,396.1, native-apply-nat 430.2 to 424.1 (log
10.5: 3,048.4, 1,396.2, 424.1).  Also checked, the subr callees of the same
paths (S/probes/*-subr.el): `maphash` of `cons` 3,120.1 to 3,050.2 (2a52ca2d
3,070.1); `apply` of `substring` 1,312.8 to 1,286.9 (2a52ca2d 1,287.8).

## R4. The cost condition: PASS on the figures (D1, D2 as named)

Mine, base against h472d: native-base 51.1, 51.1; funcall-subr 217.1, 191.2
(GNU 209.0); funcall-native 201.1, 188.1; funcall 351.1, 352.1 (+1.0); mapcar
4,761.8, 4,757.0; maphash 3,166.1, 3,176.1 (+10.0, D1); apply 561.18, 563.16
(+2.0, apply's entry, at the limit as at 2a52ca2d).  probes.sh's native probes:
mapcar of `1+` 2,994.9 to 2,950.0, funcall 389.1 to 390.2, apply 389.2 to 390.1.
The other 36 native probes and the rest of probes.sh: s472t's runs (fix/np
np-bfull.txt against np-tfull.txt: 43 probes, none beyond 0.5 but those above;
probes r472-c against r472-t: mapcar-bc +1.8, callint -2,708, the rest within
0.6 but lex-rec and callint-p, D2).  Startup, four runs a side (S/rc/st.txt):
base mean 111,524,545, h472d 111,472,384.

## R5. F1 on h472d's funcall-subr path: PASS

My listing (S/rc/fs-h472d.txt): 134 a call (direct_native_funcall 121,
call_fixed_target 6, `symbol-plist`'s entry 7) against GNU's 153.  Against
2a52ca2d's 136 (instruction multiset, registers and addresses normalized): the
same 121 in direct_native_funcall (the depth plus one now copied into %r13,
`mov %rdx,%r13` and `cmp %r13,%rax`, where it was spilled and compared from the
slot; `inc` become `lea`); call_fixed_target's bound test `cmp $8; ja` gone
(its one caller tests the maximum first and LLVM drops the dead arm).  So 8.5's
table holds with S10 -8 (was -6): -32 + 2 + 4 - 5 + 3 + 2 + 3 + 0 - 1 - 8 + 2 +
10 + 1 = -19; measured (191.17 - 51.13) - (209.0 - 50.0) = -19.0, within 5.7's
3.5.
- F1 (ii): the four instructions are all still there (the arguments' address
  reloaded, ba6015; the depth plus one, now a register copy, ba5fd3; the depth
  reloaded for the length's store, ba6070; the `jmp` to the shared epilogue,
  ba6080), and each is shown by log 10.4's forms: s472g (funcall_subr apart,
  GNU's form, 6 more on the probe) for the first two; s472u (truncate's
  innermost pop as `specpdl_ptr--`, the same instructions) and every form of
  10.2 for the last two.  Shown, within 5.8's definition.
- F1 (i) with D3: the index test (`cmp %rax,0x8(%rsp); jae`, 2) is a (b) by
  name.  The length's load (`mov (%rdi),%rax`) is the operand of truncate's
  compare too (`cmp %r13,%rax`), so it stays with that piece.  The landing
  entry should record truncate's compare as 3 with its load (5.8 recorded
  2), or the load is in no class.

D3: the argument holds.  S22 removes the byte-code arm's test because that
arm's read then rests on a compare its own callee makes (run_entered_then).
Between the subr arm's record and its exit runs any C-ABI subr, and the record
being at its index afterwards is a property of every path (Q2), not of a test.
An unchecked read would be GNU's form with a whole-program precondition and UB
when it fails.  That is the same kind as 5.9's name 4, "the byte-code arm tests
what the activation left".  S24 is the stage that rebuilds the exit for every
arm and should carry it.

## R6. Anything else: FAIL (F5)

F5 (D1).  The +10 is exactly what D1 says on h472d: Fmaphash's entry 682 to
692 a unit, every other function equal (invoke_plain_bytecode_funcall 1,290,
run_verified 1,140).  The instruction mix per unit differs only in one `jmp`
an entry more and one `jne` become a `je` (after the byte-code arm's call:
`test $1,%al; je fallback; jmp merge` against the base's `test; jne merge`;
S/rc/mh-*.txt).  GNU's native-maphash is 3,188.0 (measured here), so the probe
is under GNU's count.  But the class it is recorded under does not hold.  5.8's
name 7, "LLVM's code of GNU's form, shown", needs a GNU form built that gives no
fewer instructions.  The arms in line in Fmaphash are not GNU's form: fns.c 5980
calls `call2`, and GNU's Fmaphash calls Ffuncall out of line (objdump).  The
forms 10.2 lists (s472q, s472s, s472p) all keep them in line.  The form nearer
GNU's that was built, Fmaphash's arms apart (4039bc46, s472h, s472i), does move
it: native-maphash 3,145.1, 21 under the base (log 8.2-8.3).  It is removable
by an allowed placement hint, and its price falls on maphash's native callee:
4039bc46's native-maphash-nat was 1,695.1, against 1,396.1 now and 1,456.1 at
the base.  So it is a trade the landing side chooses, as F3 was, not a (b).
- One per-call-site form is untried: the subr arm alone apart in Fmaphash,
  with the native arm in line.  2a52ca2d, with the native arm apart and the
  subr arm in line, had no `jmp` (maphash 3,166.1).
- Smallest correction: record the +10 as the landing side's decided trade, by
  name, with these figures:
  - in line, Fmaphash's byte-code callee pays +1 an entry, and its native
    callee costs 6 less than at the base;
  - apart, as 4039bc46 measured, the byte-code callee costs 2.1 less, and the
    native callee pays +23.9.

  Or try the untried form.  As recorded now, native-maphash exceeds the
  condition's 2 with no valid exception.

D2, my own runs (S/rc/env.txt; the base twice in each, its spread at most 1.6;
fn.py S/rc/fn/):
- callint-p, h472d - base, by work directory and PAD:
  - +12.0 (probes.sh's length), +8.9 (w1, min), +8.8 (w1, 1000), +6.9 (76
    characters, min), +12.0 (19, 2500);
  - fn.py's directory: +10.5 (min) and +9.6 (1000);
  - S/rc/ci: -2.8;
  - the fix pass's fn.py: -3.2 and -3.4.

  The rise is memcmp (libc) and live_small_vector_holding.  memcmp is
  322.2/321.9/321.8 on h472d, while the base's is 314.2 in one directory and
  325.9 in another.  No native function runs per unit but the collector's,
  whose code is unchanged.  The sign changes by directory, so round 471's
  literal test is met: placement.
- lex-rec, h472d - base: +3.6, +3.3, 0.0 (w1, 1000), +7.2, +6.3; fn.py +3.9
  and +5.0 (live_small_vector_holding +5.5, +5.2); the fix pass +4.3, +3.5,
  +3.3.  It is never under the base, so round 471's literal test is not met,
  as at 2a52ca2d.  Placement still rests on the first review's cross-build
  evidence: builds with the same per-unit code move lex-rec by -57 to +59,
  under and over the base (Q9b).

# Second re-check (25cbd70b)

25cbd70b changes comments only: every `+`/`-` line of `git diff 78ba573d
25cbd70b` is a `///` line.  Checked against the code at 25cbd70b, the figures
of the first review and the re-check, and the log.  bin/h472e was still
building; its .text is the coordinator's to compare.

| Item | Verdict |
|---|---|
| 1 F6's comments | PASS (one note) |
| 2 the F5 record's figures and claims | PASS, one figure to correct |
| 3 declining the subr-arm-alone form | PASS |
| 4 D3 and D2 as worded | PASS |

## 1. F6's comments: PASS

- switch_on_max_args (rt:241-244): three callers, all of which hold it in
  line because it is `#[inline(always)]`: call_fixed_target (rt:236),
  call_word_target's fixed arm (rt:218) and RegisteredNative::call.  True.
- plain_native_funcall: "mapcar1's call1, Fmaphash's and Fplist_member's
  call2" (fns.c 3351, 5980, 2598), true; its safety note and
  native_funcall_in_subr's "call1's or call2's array" match the code
  (N = 2 for mapcar1's [function, item], 3 for the other two).
- "which LLVM lays before the full path's call" is true on h472d (objdump of
  Fmaphash's entry: after the byte-code arm's `test $1; je; jmp`, the subr
  arm's backtrace-eval, depth and pending-signal tests, then the call of
  invoke_native_funcall).
- "With the arms a call in Fmaphash ... a natively compiled callee paid 30
  instructions an entry" is 4039bc46 as measured (1,695.1 against h472d's
  1,396.1, 29.9 an entry).  Note: that 30 includes 4039bc46's out-of-line
  switch for the native fixed call (call_fixed_target, 9 an entry on that
  path at 2a52ca2d).  The arms as a call on today's in-line switch would
  cost about 21 an entry; that is an estimate, not built.  The comment is
  true as a statement of what 4039bc46 measured.

## 2. The F5 record: PASS, one figure to correct

- Confirmed against my runs: 3,166.1 to 3,176.1 and GNU 3,188.0; one `jmp` an
  entry jumping past the subr arm's entry tests to the merge, before the full
  path's call; 4039bc46's 3,145.1 (log 8.3); its native callee's 1,695.1
  against 1,396.1 (S/np/q8.txt, S/rc/np.txt); `maphash` of `cons` 69.9 under
  the base (3,120.1 to 3,050.2, S/rc/np.txt).
- The 13 an element: that is 4039bc46 against the base (2,994.9 to 3,102.9,
  scratch/r472/pm.txt).  The subr arm's call alone costs more.  s472k
  (2a52ca2d's code) and 4039bc46 differ only in that arm's placement, and
  they give 2,955.8 to 3,102.9, 18.4 an element.  Correction: "18 instructions
  an element (4039bc46 against s472k, the subr arm's placement alone)", or
  "13 against the base".
- The 30 is as noted in item 1.  Name it as 4039bc46's form, which the record
  does.
- "S24 ... may remove the jump" is a "may"; log 10.2 traces the jump to the
  declines S24 ends.

## 3. Declining the subr-arm-alone form: PASS

The trade can be reasoned from measured figures.
- What it would save: at most the jump, 1 an entry (3.1 if it went as far as
  4039bc46, which also moved the native arm).
- What it would cost: a subr callee of native `maphash` would pay the arm's
  call, 18.4 an element as isolated in mapcar1, now 7.0 an entry under the
  base.

No outcome of building it could reverse that direction.  Its one open effect
is the probe letter: if it removed the jump, native-maphash would meet the
condition while an unprobed path (a subr callee) rose about 11 an entry above
the base.  That is F3's kind of trade, which the landing side has declined.
The landing entry should say so.  It need not be built before landing.

## 4. D3 and D2 as worded: PASS

- D3: "the subr arm's exit tests its record's index" (2, `cmp; jae`), with
  S12's truncate compare recorded as 3 including the length load it shares.
  This matches h472d's listing (`mov (%rdi),%rax` feeds both `cmp
  %rax,0x8(%rsp)` and `cmp %r13,%rax`) and the re-check's R5.
- D2: callint-p, placement by round 471's literal test.  h472d against the
  base ranges -3.4 to +12.0 by directory, and the sign changes.  lex-rec,
  placement on the cross-build evidence, the literal test not met: 0.0 to
  +7.2 across my five environments (the fix pass's +3.3 to +4.3 within),
  never below the base.  Both as worded.
