# Round 479: D4 stage S26, maybe_gc's test through the existing trigger; D4's closing measure

Worktree /home/user/emaxx-r479, branch wip/r479, base 2f0d2720 (round
478's landed code; release bin/b479a).  Written as the work went.

## 0. What was read

AGENTS.md; HANDOVER.md's entries of rounds 476, 477 and 478; the plan
docs/plans/d4-native-subrs.md (5.7, 5.8 with S24's and S25's results,
5.9); briefs/common479.txt and briefs/r479.txt.  The common brief names
docs/performance-policy.md: no file of that name is in the worktree or
in the repository's history (`git log --all -- docs/performance-policy.md'
prints nothing); docs/core-runtime-performance-contract.md and
docs/performance.md were read in its place.

## 1. GNU

lisp.h 5925-5930: `maybe_gc (void) { if (consing_until_gc < 0)
maybe_garbage_collect (); }', one compare of one global.  Ffuncall
(eval.c 3067-3100) runs it at 3088, after record_in_backtrace (3086)
and before funcall_general (3093).  maybe_garbage_collect (alloc.c
6504-6508) retunes by bump_consing_until_gc (6467-6477) and collects
when the counter is still negative.

## 2. The three arms as they are (src/lisp/native_comp/runtime.rs, `rt')

At 2f0d2720 the plan's `rt:4911', 4969, 5048 are:

- `invoke_plain_native_funcall' (rt:4991), its test at rt:5003:
  `|| !unsafe { &*active.runtime }.heap.collection_cannot_be_due()';
- `invoke_plain_builtin_funcall' (rt:5089), its test at rt:5100, the
  same expression;
- `invoke_plain_bytecode_funcall' (rt:5214), its test at rt:5223, the
  same expression.

Three tests, as the brief says; S24 landed nothing that moves them.
Each reads ACTIVE's runtime (a load), the shell's shared state (a
load: `NativeRuntime''s `Deref', rt:1869-1875), the heap's collector's
`trigger_allocated_bytes' against LISP_ALLOCATED_BYTES
(`NativeHeap::collection_cannot_be_due', rt:7497-7499:
`lisp_allocated_bytes() < self.gc.trigger_allocated_bytes').

`active_collection_cannot_be_due' (rt:917-920) is
`lisp_allocated_bytes() < ACTIVE_GC_TRIGGER.get()'.  Rust's Ffuncall
reads it at src/lisp/eval/core.rs:2806
(`plain_collection_cannot_be_due'); the byte-code machine's tests
(`collection_cannot_be_due', rt:1246-1248) and the evaluator's
`maybe_gc' (rt:1328-1334) and `maybe_gc_active' (rt:1170-1173) read it
first too.

## 3. The equivalence: the active trigger is the activation's heap's

Claim: whenever an arm runs with ACTIVE, `ACTIVE_GC_TRIGGER.get()' is
`(*ACTIVE.runtime).heap.gc.trigger_allocated_bytes'.  Both sides
compare the same `lisp_allocated_bytes()', so the two tests answer the
same.  By code:

(E1) Where the heap is.  A `NativeRuntime' shell reaches its heap
through `shared' (`Deref', rt:1862-1885), a `StateOwner' allocation
whose address does not move (rt:1811-1818); `heap_pointer' (rt:2053-
2058) is `&raw mut (*shared).heap', the same object `runtime.heap'
names.  The collector state is the field `gc' of that heap
(rt:7431-7432), never assigned whole: `gc:' is written once, in
`NativeHeap::new' (rt:7457), and no `.gc = ', `mem::replace', `swap'
or `take' of a heap or a collector state exists outside tests (grep
over native_comp/).

(E2) Every write of ACTIVE_CALL comes with the collector of the
record's runtime, or leaves the runtime as it was.  The writes are six
(grep `ACTIVE_CALL'):
- `with_active_call' (rt:973-975): the record's `runtime' is the
  parameter, and `ActiveGc::replace (&raw const (*heap).gc)' with
  `heap = runtime.heap_pointer ()' (rt:962) follows it;
- `ActiveCallGuard::drop' (rt:945-946): the record's `previous' and
  `previous_gc.restore ()', the pair as `with_active_call' found them;
- `invoke_registers'' nested case (rt:2476-2488): a new record whose
  runtime is `self', taken only when `is_nested_call (previous, self,
  interpreter)' holds, that is `(*previous).runtime == self'
  (rt:1005-1018): the same runtime, the same heap, ACTIVE_GC left as it
  is; `ACTIVE_CALL.set (previous)' after the call;
- `with_thread_suspended' (suspension.rs:265-273): null, with
  `ActiveGc::replace (null)' (trigger 0);
- `SuspendedTlsGuard::drop' (suspension.rs:199-206): the pair saved,
  `gc.restore ()' reading the trigger again as it stands.
`invoke_nested' (rt:2586-2634, `NestedCall') writes no record: it
names its interpreter and environment in the active call's own record
and runs on that record's runtime (`NestedCall::runtime', rt:1040-
1043).  ACTIVE_GC has one writer, `ActiveGc::replace' (rt:895-905),
called from exactly the places above.  So: ACTIVE_CALL non-null
implies ACTIVE_GC is `&(*ACTIVE_CALL).runtime.heap.gc' (by induction
over the writes, each scoped: set, call, put back; generated code is
left only to the Rust frame that called it, through its escape
buffer, rt:1887-1897, so no write is skipped).

(E3) The trigger word follows the collector's.  `ActiveGc::replace'
sets ACTIVE_GC_TRIGGER from `(*gc).trigger_allocated_bytes' in the same
call (rt:898-904).  `trigger_allocated_bytes' is written in one
function, `NativeGcState::publish_trigger' (rt:7319-7329; the struct's
`Default', rt:7302-7305, calls it on a local before the state has a
place), which ends `if ptr::eq (ACTIVE_GC.get (), self)
{ ACTIVE_GC_TRIGGER.set (...) }'; every change of `consing_until_gc' or
`observed_allocated_bytes' is followed by it (rt:7313-7314, 7338-7347,
7357-7361, 7404-7408, 7420-7424, 7488-7489).

(E4) The shell's shared state under an active call.  `shared' moves
only in `with_thread_suspended' (suspension.rs:259-262, 281-282): to
the interpreter's shell while another Lisp thread runs, and back
before the guard restores ACTIVE_CALL; meanwhile ACTIVE_CALL is null
on this OS thread and the suspended frames do not run.  The address of
the heap does not change with the move (E1).

(E5) ACTIVE is the active call, or a record of the same runtime.  An
`ActiveCall' exists in two places (`with_active_call''s local,
`invoke_registers'' nested local) and is handed out only through
ACTIVE_CALL (`with_active', rt:1056-1068, and the readers of
rt:1031, 1717, 3037, 3065).  Every caller of the arms holds ACTIVE
from `with_active' in an entry generated code called
(`direct_native_funcall' rt:4446; Fapply's, mapcar1's, Fmaphash's and
Fplist_member's entries, whose `plain_native_funcall' calls are
rt:5451 and `native_funcall_in_subr' rt:5530), and each ACTIVE_CALL
write made under that frame is put back before the frame runs again
(E2), a thread switch included.

The paths the brief names:
- a nested call (`invoke_nested', a call nested in the active call of
  the same interpreter and runtime): the same record, the same
  runtime; ACTIVE_GC untouched;
- a call on a lent runtime (`current_runtime ()', rt:1149-1158,
  loader.rs:1202 and 1282: the active call's runtime, or the
  loader's registered one): `invoke_registers' either nests (same
  runtime) or enters `with_active_call' with that runtime, which sets
  ACTIVE_GC from it;
- another interpreter's call under an active call (only a test makes
  one, `native_calls_are_all', rt:1079-1091): `with_active_call' with
  the active call's runtime (`current_runtime') or its own state's
  (`call_function_general', mod.rs:207-221): ACTIVE_GC set from the
  runtime the record names either way;
- a Lisp thread: the switch clears both thread-locals and restores
  both, the trigger read again (E2); a thread's own native call enters
  `with_active_call' on the shared state the switch moved to the
  interpreter's shell (E4);
- an OS thread lent the process's runtime (`release_while',
  src/lisp/runtime.rs:303, `#[cfg(test)]' only): its thread-locals are
  its own, and it reaches only its own interpreter's heap; the
  lender's collector state is written by no other thread.

No path was found on which the two differ.  Were the active trigger
below the heap's (it is 0 with no collector named), the arm would
decline and the full path (`invoke_native_funcall', rt:5335) would
read the heap's and go on; only a stale higher trigger could lose a
collection, and (E3) leaves none.

So the three arms take `active_collection_cannot_be_due ()'; no arm
keeps the heap's read.

## 4. The tests (eeb86ab7, before the change)

Two cli_parity tests (tests/cli_parity.rs), their programs first run by
hand on GNU's binary (`ulimit -v 3000000', `timeout 60') and on the
base release (bin/b479a), plain and under EMAXX_GC_VERIFY=1
(scratch/r479/t1: g1.el and g2.el with each run's output).

`native_funcall_collects_at_the_call_when_a_collection_is_due_as_ffuncall'
(48 lines).  Native callers of `funcall', `apply', `mapcar', `maphash'
and `plist-member', the three callers of `plain_native_funcall' and
both `native_funcall_in_subr' forms (call1's and call2's words), each
arm in each.  A collection is due at the call two ways:
- `zz-ngc': 10,000 conses (160,000 bytes) made under `gc-cons-threshold'
  1000 (consing_threshold's floor, 80,000) and `gc-cons-percentage'
  0.0: LISP_ALLOCATED_BYTES passes a trigger that is not 0;
- `zz-nlet': the same conses under a threshold of 100,000,000, then
  `(let ((gc-cons-threshold 1000)) ...)' in the native caller: the
  watcher's bump_consing_until_gc leaves consing_until_gc negative, so
  `publish_trigger' sets the trigger 0, the state the brief calls "the
  trigger's 0 that sends the test its full way".
Callees: `car', `list', `assq', `make-string' with its optional
argument omitted, `eq'; native `zz-nat' (a &optional b) with one and
two, `zz-natr' (&rest), `zz-nat0' (), `zz-nat2' (k v), and `zz-nat''s
own object; byte code `zz-bc', `zz-bcr', `zz-bc2' and `zz-bc''s own
object; the interpreted `zz-int'; and `car', `zz-nat' and `zz-bc' with
a count they do not take.  A row is the caller's answer with
`(- gcs-done zz-g0)' after the call, the callee's own `(- gcs-done
zz-g0)' (1: the collection was made before its body ran), post-gc-hook's
note `(gc 1 FRAMES)' with the three frames below the hook's (the
callee's record first, evaluated), and the frames left (0).  GNU's
answer for every row has one collection, at the call, with the
callee's frame recorded.

`native_funcall_reads_the_collection_counter_as_it_stands_as_ffuncall'
(23 lines):
- `zz-nouter': the first call collects, and post-gc-hook then runs the
  native `zz-nhook', which conses 160,000 bytes and calls `identity',
  `zz-nat' and `zz-bc' by `funcall', `apply' and `mapcar' while
  collection is inhibited: GNU `(1 (nat 2 1) (bc 3 1) ((nat 4 1)) 0)',
  no collection; the caller's second call collects (2), its third does
  not (2);
- `zz-nloop' and `zz-nloop-apply': `(garbage-collect)', then thirty
  calls with `(make-list 1875 nil)' before each: GNU `(10 (3 6 9 12 15
  18 21 24 27 30))' for `identity', `zz-nid' and `zz-bid';
- `zz-nmove': GNU `(0 1 1 2 2 3)';
- `zz-nvia': native callers of two, seven and eleven arguments
  (`zz-ngc', `zz-ngc7', `zz-ngcr') called from byte code (`zz-bc-nest')
  and from an interpreted function (`zz-int-nest') that native code
  called by `funcall', `apply' and `mapcar': a collection at each inner
  call.  By reading: the caller of two arguments nests in the active
  call's record (`call_native_nested' or `call_fixed_function', both
  `invoke_nested_fixed'); the one of seven is called on the runtime the
  active call lends (`current_runtime', `invoke_fixed', a new record by
  `with_active_call'); the &rest one, given eleven, past
  MANY_REGISTER_ARGUMENTS, goes by `call_function_general' and
  `call_active_function' on the lent runtime;
- `zz-nthread', with the variables set globally: GNU `(0 0 0 1 1 3 2 3
  (3 1) 4 4 4)' for `identity': no collection at the first call under
  the large threshold; none while the other thread lowers it; the next
  call collects (1); the thread that collects makes two (its Ffuncall's
  and `garbage-collect''s, 3); the next call none; the thread that runs
  the native `zz-ngc' collects at its call (4); the last call none.

What the base does: the same as GNU on every line of both, plain and
under EMAXX_GC_VERIFY=1 (by hand on bin/b479a, `diff' empty; and
`cargo test --profile gate --test cli_parity native_funcall_' on
eeb86ab7's tree, 8 passed each way: scratch/r479/cli-base-plain.txt,
cli-base-verify.txt).  The tests show no fault of the base; they guard
the change.

## 5. The change

The three arms test `active_collection_cannot_be_due ()' where they
read `unsafe { &*active.runtime }.heap.collection_cannot_be_due ()';
`invoke_plain_native_funcall''s comment says what the test reads and
why it is the heap's.  Nothing else: no static, cache, table,
thread-local or fast path (the function, rt:918, and its thread-local,
rt:884, exist).  `NativeHeap::collection_cannot_be_due' keeps its
other callers (`maybe_gc_active', `collection_cannot_be_due_slow',
`garbage_collection_cannot_be_due', `invoke_native_funcall').

## 6. Commits and checks

- eeb86ab7 "Test: native funcall with a collection due, the counter as
  it stands" (tests/cli_parity.rs, 403 lines).
- f2de64d2 "eval.c: native Ffuncall's arms test maybe_gc on the active
  trigger" (src/lisp/native_comp/runtime.rs, 10 insertions, 6
  deletions).
Both pushed to wip/r479; no amend, rebase or force.

On f2de64d2's tree (gate profile, `-j2', Rust 1.100.0):
- `cargo fmt --check' clean before each commit; `cargo check' clean.
- `cargo test --profile gate --test cli_parity native_funcall_': 8
  passed (the two new tests, round 476's three, rounds 472 and 473's
  three), plain and under EMAXX_GC_VERIFY=1 (scratch/r479/
  cli-head-plain.txt, cli-head-verify.txt).
- `cargo test --profile gate --lib native_comp::abi': 8 passed
  (abi-gate.txt).
- `cargo test --profile gate --lib native_comp::': 224 passed
  (lib-native-comp.txt).
- `cargo clippy --all-targets --all-features -- -D warnings': clean
  (clippy.txt).
- A control, not committed: the three arms' collection test replaced by
  `false' (an arm that never declines for a collection), the gate build
  of that tree run on the same filter: 3 of 8 fail, the two new tests in
  45 of 48 and 23 of 23 rows (every row but the interpreted callee's and
  one wrong count's, each caller and each arm), round 476's guard in its
  5 rows of a collection due through an arm (cli-mutant.txt).  The file
  was restored by `git checkout'; `git status' clean, `git diff HEAD'
  empty.  The gate build was then made again from f2de64d2 and the
  same filter run: 8 passed (cli-head-final.txt), so target/gate holds
  the head's build.
The full gate, the round audit and the review were not run (the landing
side's).

## 7. Measures (callgrind, the minimal environment, one session)

Releases by env/relbuild.sh: the base bin/b479a (8083bbd3's code, round
478's; 2f0d2720 adds records only), the head bin/h479a (f2de64d2, a
clean tree; byte-identical to bin/s479a, the scratch build of the same
source made before the commit: `cmp' of the binaries).  Install
directories and probes.sh labels of one length (b479a, h479a); GNU's
binary under `ulimit -v 3000000' and keep.py's `timeout 60' a run.

What changed in the binary (scratch/r479/fndiff.py over `objdump -d
-C', addresses normalized: dis/fndiff-b-s.txt): six functions,
direct_native_funcall (416 to 413 instructions), native_subr_0908
(`apply''s entry, 553 to 551), direct_native_plist_member (579 to 576),
native_subr_1226 (`maphash''s entry, 399 to 401),
invoke_plain_bytecode_funcall (403 to 401), invoke_native_mapcar (549
to 560 in the function's text; its measured path is 2.3 an element
cheaper); and 93 PLT stubs whose slot and relocation index alone
differ.  .text 10,072,232 to 10,072,328 bytes (+96), .rodata 128
smaller.

### 7.1 Every native probe (tools/perf/probes/native-*.el, 43; 100,000 and 300,000)

scratch/r479/np/np-b479a.txt, np-h479a.txt, np-gnu0a.txt (run.sh,
keep.py).  A unit:

| Probe | Base | Head | GNU |
|---|---|---|---|
| `funcall' | 342.1 | 340.1 (-2.0) | 316.0 |
| `funcall-subr' | 191.1 | 189.2 (-1.9; 189.1 on s479a's run) | 209.0 |
| `funcall-native' | 188.1 | 187.1 (-1.0) | 207.0 |
| `apply' | 553.1 | 551.1 (-2.0) | 545.0 |
| `mapcar' (ten elements) | 4,657.7 | 4,634.6 (-23.1) | 5,777.7 |
| `maphash' (ten entries) | 3,076.1 | 3,066.1 (-10.0) | 3,188.0 |

The other 37 are within 0.1 of the base (the largest moves: `cons'
88.00 to 88.07, `current-buffer' 60.19 to 60.11, `window-nil' 141.17
to 141.09); none is dearer by more than 0.1.  The loops: `native-base'
51.20 (base), 51.13 (head), 50.02 (GNU).

### 7.2 probes.sh (m2/probes/b479a.txt, h479a.txt)

| Probe | Base | Head | |
|---|---|---|---|
| native-funcall | 380.1 | 378.1 | -2.0 |
| native-apply | 380.2 | 378.2 | -2.0 |
| native-mapcar | 2,950.5 | 2,931.5 | -19.0 |
| native-mapcar-nat | 3,049.9 | 3,006.9 | -43.0 |
| native-maphash-nat | 1,396.1 | 1,386.1 | -10.0 |
| native-apply-nat | 424.1 | 423.1 | -1.0 |
| mapcar-bc | 33,494.9 | 33,498.5 | +3.6 |
| interp-ignore | 2,910.6 | 2,910.5 | -0.1 |
| lex-rec | 43,483.5 | 43,482.8 | -0.7 |
| dyn-rec | 28,610.2 | 28,609.6 | -0.6 |
| apply-11 | 1,256.7 | 1,256.6 | -0.1 |
| callint | 1,160,175.6 | 1,160,136.8 | -38.8 |
| callint-p | 16,042.8 | 16,042.7 | -0.1 |
| string-match | 2,564.6 | 2,564.7 | +0.1 |
| killall | 33,747.8 | 33,748.3 | +0.5 |
| replace-match | 30,083.1 | 30,084.1 | +1.0 |
| upcase-unibyte | 6,813.2 | 6,813.0 | -0.2 |

The three natively compiled callees are cheaper (43.0, 10.0, 1.0).
One probe is above the base by more than 2: mapcar-bc +3.6 (a unit is
a four-hundredth of the difference of two runs, and startup's own runs
differ by 3,000, 7.5 a unit).  By function (env/fn.py, the same work
directory for both binaries; fn-mapcar-bc-min.txt, fn-mapcar-bc-1000.txt):
PAD min +7.0 (33,487.9 to 33,494.9), PAD 1000 -5.9 (33,491.3 to
33,485.4), the sign changing; every row of 0.25 or more is a function
startup runs (pdumper_load +1.4 and +2.7, the randomly seeded
hashbrown map's insert +1.0 and -3.6, num_bigint's remainder +0.9 and
-1.1, the host allocator, mem_find -1.3), none on the probe's path
(run_verified, mapcar1 and the call path move by less than 0.25 in
both).  Run noise in startup's functions, as round 476 found for the
same probe; no function on the probe's path rises in either
(`pdumper_load', which runs once, rises in both, by the run's own
spread: the review's six startup runs each give means of 3,423,264 on
the base and 3,423,276 on the head).

### 7.3 Startup (`-Q --batch --eval nil', four runs each, alternating; startup.txt)

Base 111,484,953, 111,487,082, 111,484,092, 111,483,963 (mean
111,485,023); head 111,480,867, 111,482,801, 111,481,692, 111,480,904
(mean 111,481,566): 3,457 lower, every head run under every base run.
probes.sh's own startup lines: 111,482,102 and 111,478,037.

## 8. `funcall' and `funcall-subr' at the head against GNU

Excess as 5.1 measures it, the loops 51.13 and 50.02:
- `funcall': (340.14 - 51.13) - (316.03 - 50.02) = +23.0, 5.7's bound
  18.5 (3, A2.3's 15, 0.5): 4.5 over (the base +25.0).  The plan
  expected 2 fewer: 2 fewer.
- `funcall-subr': (189.17 - 51.13) - (209.02 - 50.02) = -21.0, bound
  3.5: within (the base -19.0).  The plan counted no saving (two
  executed `nopl' arriving in bin/s470c): here 2 fewer, no pad arrives.
- `funcall-native': -21.0 (the base -20.0).

By instruction (cgi.py and insdiff.py over the kept callgrind files,
scratch/r479/acct/*-ins.txt; the base's path is round 473's and round
472's listing, 58 + 121 + 106 and 121 + 6 + 7):
- `funcall': invoke_plain_bytecode_funcall 121 to 119:
  `mov 0x8(%rbx),%rdi' (ACTIVE's runtime) and `mov 0x20(%rdi),%rdi'
  (its shared state) go; `mov LISP_ALLOCATED_BYTES; cmp 0x48(%rdi); jae'
  becomes `mov LISP_ALLOCATED_BYTES; cmp %fs:ACTIVE_GC_TRIGGER; jae'; a
  following `mov' takes three `cs' prefixes (padding by prefix, no
  instruction).  direct_native_funcall 58 and run_verified 106
  unchanged instruction for instruction.  Executed padding as at the
  base: four (`xchg %ax,%ax' and `nopl' in the arm, one `nopl' each in
  run_verified and direct_native_funcall) against GNU's one.
- `funcall-subr': direct_native_funcall 121 to 119, the same two loads
  gone and the same compare; call_fixed_target 6 and `symbol-plist''s
  entry 7 unchanged.  One executed pad, the dispatch's `nopl', as at
  the base.
- `funcall-native': direct_native_funcall 129 to 128: the two loads
  gone, and one executed `nop' arrives before the in-line switch's
  `jmp *' (ba247f; the base padded that `mov' by two prefixes, the head
  by four and the `nop').

What is left over GNU's, classed as 5.8 and 5.9 class it (named, not
recorded):

`funcall' (+23): round 473's record of the final code with S24's and
S26's outcomes.  Credits -83; the bound 3 (F3); A2.3 covered by 5.7's
15 (F12); "the native arms' decline kept" 4 (F9's `Option' 3 and the
function passed 1; a trade recorded in round 476); (b) shown 47 (F2 2
"`funcall''s count test"; F9 6; F13 13; F14 6 "the byte-code arm tests
what the activation left"; F15 3 and R3 7 and R5's tag in "the `Result'
of a body called from its entry"; F18 2; R4 3; R5 5); the jump-erratum
padding 3; (c) not covered 34: A2.3's F5 3, F11 5, F17 4, R3 14, R5 7
and A4.3's F6 1, the test's three instructions (`mov; cmp %fs:; jae')
against GNU's two (`cmpq $0x0,consing_until_gc; js', lisp.h 5928).
-83 + 3 + 15 + 4 + 47 + 3 + 34 = 23.  S26's 2 are gone; nothing
arrives.  No unshown piece: round 473 showed or removed each, and this
round adds no instruction to the path.

`funcall-subr' (-21): round 472's table (its log 8.5, on the final
code) with S7 now 3 against 2.  S1 frames -32 (credit); S2 +2 ("`funcall''s
count test"); S3 +4 (the bound 3; "S-DERIVED's pointer across a call"
1); S4 -5 (credit); S5 +3 ((c) A2.3, the Edebug test); S6 +2 ("the subr
arm's dead `backtrace-eval' test kept", round 476; (c) A2.3); S7 +1
((c) A4.3, as F6); S8 0; S9 -1 (credit -2, the jump-erratum padding
1); S10 -8 (credit); S11 +2 ((b), shown, both: s472g, and the answer's
move); S12 +10 ("the subr arm's exit tests its record's index" 3 with
the length's load; truncate's compare 2, shown; (c) A2.3 the
owns-nothing test 2; three single instructions shown by s472g and
s472u); S13 +1 ("symbol-plist's entry keeps the unbound test" 2, the
tag's form 1, credit -2).  Sum -21.  No unshown piece: round 472
showed each, and this round adds none.

`funcall-native' (-21): the one new executed instruction is the
`nop' before funcall_subr's switch in line, the assembler's padding of
an indirect jump under `-x86-align-branch=...+indirect': 5.9's "the
jump-erratum padding", which no source form removes without dropping
the options for the whole program (5.9); so no form was built.

## 9. D4's closing measure (the head h479a, f2de64d2; GNU in the same session)

Excess = (head - 51.13) - (GNU - 50.02) (scratch/r479/closing.py over
the three np files).  The bound is 5.7's: 3 a call from native code
into a subr and 0.5 (3.5; `window' and `window-nil' three calls, 9.5;
`funcall' and `apply' with A2.3's 15, 18.5; `point' with A3.6's
exception and its frame, 5.9's +8, 8.5; `purecopy' with A3.6's +10,
13.5).  "At 1049dc3b" is 5.1's column.

| Probe | Head | GNU | Excess | Bound | Verdict | At 1049dc3b |
|---|---|---|---|---|---|---|
| `delq' | 176.1 | 151.0 | +24.0 | 3.5 | over by 20.5 | 185.2 |
| `window-nil' | 141.1 | 121.0 | +19.0 | 9.5 | over by 9.5 | (round 463's probe) |
| `funcall' | 340.1 | 316.0 | +23.0 | 18.5 | over by 4.5 | 384.1 |
| `quo' | 166.1 | 158.0 | +7.0 | 3.5 | over by 3.5 | 232.1 |
| `point' | 67.1 | 57.0 | +9.0 | 8.5 | over by 0.5 | 70.1 |
| `purecopy' | 67.1 | 57.0 | +9.0 | 13.5 | within | 85.1 |
| `apply' | 551.1 | 545.0 | +5.0 | 18.5 | within | 628.2 |
| `symbol-name-pos' | 75.2 | 71.0 | +3.0 | 3.5 | within | (round 462's) |
| `plist-pos' | 75.2 | 71.0 | +3.0 | 3.5 | within | (round 462's) |
| `bare-symbol' | 64.1 | 60.0 | +3.0 | 3.5 | within | 64.1 |
| `window' | 148.1 | 144.0 | +3.0 | 9.5 | within | 243.2 |
| `current-buffer' | 60.1 | 56.0 | +3.0 | 3.5 | within | 60.2 |
| `char-table-p' | 61.1 | 58.0 | +2.0 | 3.5 | within | 61.2 |
| `subr' | 76.1 | 73.0 | +2.0 | 3.5 | within | 76.1 |
| `keywordp' | 67.1 | 64.0 | +2.0 | 3.5 | within | 93.1 |
| `symbol-name' | 60.2 | 58.0 | +1.0 | 3.5 | within | 86.2 |
| `plist' | 60.2 | 58.0 | +1.0 | 3.5 | within | 84.1 |
| `geq' | 83.1 | 81.0 | +0.9 | 3.5 | within | 83.2 |
| `base' | 51.1 | 50.0 | 0.0 | 0.5 | within | 51.1 |
| `nth' | 58.2 | 57.0 | 0.0 | 3.5 | within | 58.1 |
| `symbol-with-pos-p' | 59.1 | 58.0 | 0.0 | 3.5 | within | 59.1 |
| `recordp' | 59.1 | 58.0 | 0.0 | 3.5 | within | 59.1 |
| `vectorp' | 59.1 | 58.0 | 0.0 | 3.5 | within | 71.1 |
| `assoc' | 168.1 | 167.0 | 0.0 | 3.5 | within | 193.1 |
| `boundp' | 68.1 | 73.0 | -6.0 | 3.5 | within | 84.1 |
| `local-variable-p' | 72.1 | 78.0 | -7.0 | 3.5 | within | 92.2 |
| `default-value' | 69.1 | 76.0 | -8.0 | 3.5 | within | 85.2 |
| `default-boundp' | 68.1 | 77.0 | -10.0 | 3.5 | within | 84.1 |
| `member' | 147.1 | 160.0 | -14.0 | 3.5 | within | 167.1 |
| `nth-var' | 82.1 | 101.0 | -20.0 | 3.5 | within | 82.1 |
| `funcall-subr' | 189.2 | 209.0 | -21.0 | 3.5 | within | 250.1 |
| `funcall-native' | 187.1 | 207.0 | -21.0 | 3.5 | within | 205.2 |
| `logand' | 112.2 | 147.0 | -36.0 | 3.5 | within | 150.1 |
| `eqlsign' | 82.1 | 140.0 | -59.0 | 3.5 | within | 82.1 |
| `plus' | 86.1 | 151.0 | -66.0 | 3.5 | within | 86.2 |
| `minus' | 86.2 | 152.0 | -67.0 | 3.5 | within | 86.1 |
| `set-default' | 83.1 | 150.0 | -68.0 | 3.5 | within | 84.1 |
| `min' | 83.1 | 182.0 | -100.0 | 3.5 | within | 83.2 |
| `max' | 83.2 | 185.0 | -103.0 | 3.5 | within | 83.2 |
| `maphash' | 3,066.1 | 3,188.0 | -123.0 | 3.5 | within | 3,494.2 |
| `concat' | 924.4 | 1,080.4 | -157.1 | 3.5 | within | 924.6 |
| `cons' | 88.1 | 401.2 | -314.2 | 3.5 | within | 88.0 |
| `mapcar' | 4,634.6 | 5,777.7 | -1,144.1 | 3.5 | within | 5,100.4 |

No probe is dearer than at 1049dc3b beyond the runs' 0.1: `nth' 58.17,
`minus' 86.17 and `cons' 88.07 against 5.1's 58.1, 86.1 and 88.0 (this
session's base 58.15, 86.12 and 88.00; no function on their paths
differs from the base's).

The five over the bound, with what accounts for the rest by name (from
the records of the stage that left each probe's final code; nothing is
recorded here):

- `delq' (+24.0; final code round 467's, 5.8's D1 to D7; its path is
  122 instructions here as there): the bound 3 (D2); "lisp_eq tests the
  tags before the flag" 12 (D4); "direct_native_delq keeps the
  interpreter in a stack slot" 1 (D5); "the interpreter of a body whose
  DEFUN reads no thread state" 4 (D3); "LLVM's code of GNU's form,
  shown" 2 (D6); the jump-erratum padding 2 (D2's `nopw', D7's `nopl',
  both executed at the head); D3's register assignment +1 against
  GNU's copy -1; D1's credit -1.  **Unshown: D7's `jmp' to the
  epilogue, 1** (bb1c35 in h479a: the answer's `mov 0x8(%rsp),%rax;
  jmp' over the error paths' blocks, which fall into the shared
  epilogue, where Fdelq's errors leave by longjmp and its answer falls
  through).  5.8 classed it "(b), unshown", its after-table says `delq'
  meets 5.7 "only if D7's `jmp' and the two pads are recorded", and no
  round from 471 on touches `delq''s path or builds a form for it (grep
  of the logs and reviews of rounds 471 to 478 and of HANDOVER.md for
  `delq' with `jmp', `unshown' or `epilogue': nothing).  This round built none
  either: `delq' is not on S26's path, and the round stopped at its
  context limit.  By 5.9's "Closing" it is the one unshown piece left
  on a probe's path; a form to try is the entry's error return apart
  from the answer's (remember_active_helper_error is already cold).
- `window-nil' (+19.0; round 463's account, its log 5): the bound 9;
  "the selected window's Option test" 6 (recorded, round 463); "LLVM's
  code of GNU's form, shown" 2 (the contents' tag tests, Q7's check);
  the jump-erratum padding 2 (`nop', `xchg' in `window-top-child''s
  entry).  Round 463 also netted two hoisted `movabs' (the header
  mask, 1 in each of two entries) against `window-buffer''s join and
  `window-top-child''s single header constant (-2): single instructions
  that no round classed shown or unshown (the account predates 5.8, and
  5.8 took up six other probes).  The probe is 9.5 over its bound and
  was not among 5.8's six.
- `funcall' (+23.0): section 8.  No unshown piece.
- `quo' (+7.0; round 474's record): credits -25; the bound 3; by name
  16 ("`/''s entry tests its count" 2, "the interpreter of a body whose
  DEFUN reads no thread state" 3, "the `Result' of a body called from
  its entry" 7, "the division's 64-to-32-bit bypass" 4); "LLVM's code
  of GNU's form, shown" 11; the jump-erratum padding 2.  No unshown
  piece.
- `point' (+9.0; round 477's record): the bound 3 (P1); A3.6's
  exception 3 (P2) and the frame 2 (P4, 5.9); the jump-erratum padding
  1, the 0.5 over.  No unshown piece.

Verdict for 5.9's "Closing", as measured (the landing side's to
judge): S20 to S26 have landed or been decided (S24 a trade); 38 of 43
probes are within 5.7's bound; `funcall', `quo' and `point' are over
it by amounts their recorded names cover, with no unshown piece;
`delq' is over by 20.5 with one unshown instruction, D7's `jmp'; and
`window-nil' is over by 9.5 with names for 10 of it and two single
instructions never classed.

## 10. Status at hand-back

Done, in order: the equivalence (3); the tests (eeb86ab7); the change
(f2de64d2); the checks of 6; the measures of 7 and 8; the closing
table (9).  wip/r479 is at f2de64d2, clean and pushed.

Left: the round audit, the full gate and the review (the landing
side's); `delq''s D7 `jmp' shown by a GNU form or removed (9); the
landing side's reading of `window-nil''s two `movabs' (9); the plan's
closing record.  Nothing of the round's own stage is left.

Outside the round (one line each):
- docs/performance-policy.md, which the common brief names, is not in
  the repository.
- The plan's 5.1 calls `mapcar''s probe "(8 elements)"; the probe's
  list has ten.
- Inside post-gc-hook every native Ffuncall declines to the full path
  and calls the collection trampoline, which returns at the inhibition
  test, where GNU's maybe_gc is one compare (inhibit_garbage_collection
  sets consing_until_gc to HI_THRESHOLD, alloc.c 6132): cost only, the
  answers are GNU's (the new test's `zz-nouter' rows).
- `invoke_plain_builtin_funcall''s SAFETY comment stands after the
  `if' whose `unsafe' it explains (as at the base).

## 11. The review and the fix pass (the landing side)

One reviewer, 2f0d2720..f2de64d2 (m2/r479-review.md; its scripts in
m2/r479-tools/).  Questions 1 to 5 pass; 6's figures and sums pass and
5.9's "Closing" does not hold.

| Finding | What | Answer |
|---|---|---|
| 1, medium | no test fails when the end of an active call entered under another puts the caller's trigger back as it stood at that call's start (the review's instrumented build, mode 256: all 8 `native_funcall_` tests pass) | e7eabd8a, a third test: a native function of seven arguments, and one with a rest list of eleven, lowers the threshold and returns, throws or signals, called from byte code and from an interpreted function under a native caller.  GNU's 15 rows are the base's and the head's, plain and verifying; on the review's build with mode 256, 10 of the 15 differ (the byte-code and the interpreted callers' five each), and none with the mode off |
| 2 | `delq' executes D7's unshown `jmp' | round 480 |
| 3 | `window-nil' is 9.5 over its bound and the plan does not carry its account | round 480 |
| 4, low | the subr arm's SAFETY comment stood after its `if' | 8522462f moves it |
| 5, low | section 7.2's sentence on `pdumper_load' | corrected above |
| 6, low | section 6's line counts | corrected above |

The program is scratch/r479/fix/own-record.el (the review's adv1.el
cut to the acts that need no thread, process, timer or file).  The
review's instrumented copy was built again as a release for the check
and removed after it (its worktree, the link to GNU's tree and the
binary).

Checks at 8522462f: the nine `native_funcall_` tests of cli_parity on
the gate profile, plain and under EMAXX_GC_VERIFY=1, 9 passed each;
rustfmt and clippy `-D warnings` exit 0; the round audit against
2f0d2720 reports HARD findings 0 (535 changed lines, 3 tests and 3
assertions added); five commits, each Ray|Ray.

## 12. Gate and landing

Gate r479a on 8522462f (clone dirty 0), started 06:54 UTC and done by
08:51, exit 0.  Library, ten groups: 3,921 passed, 0 failed, 2 ignored.
Integration: cli 30, cli_parity 327, ert_runner 3, native_comp_identity
1, native_thread_continuations 18, package_lifecycle 5,
runtime_forgotten_handle 1, runtime_ownership 7 (392).  Binaries 63 (59,
2, 0, 2).  Doctests 9 passing and 31 compile-fail.

The entry commit is 2b0b0a66 (HANDOVER.md alone; the audit's count stays
535 changed lines, HARD 0).  runtime-performance is at 2b0b0a66, main at
d1efd88f (a merge whose tree is runtime-performance's).  CI dispatched:
runs 52934711434 and 52934731895.
