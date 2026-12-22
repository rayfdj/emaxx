# Round 456: the D4 plan's stage S7, the MANY entry in the wrapper (M2, D4)

Worktree /home/user/emaxx-r456, branch wip/r456, from 272ea87a (round
455's code, handover and CI note).  Plan: docs/plans/d4-native-subrs.md
§1, §2, §3.1, S1-S6 (rounds 374, 377, 454, 455), S7, §4.  GNU:
/home/user/emacs (636f166c).  Base release: bin/r455 copied to bin/b456
(a directory name as long as r456's).  Scratch: scratch/r456/.

## First: what S7 still saves on today's `invoke_subr_many'

### What `invoke_subr_many' reads today

It has no fast branch of its own.  It turns the count and the vector
into a slice (a negative count is an ICE but for `list', whose
non-positive count is the empty list; a null vector with a count is an
ICE) and calls `invoke_subr'.  There the first branch reads the
full-arity word, which is never recorded for a MANY subr (its maximum
-2 equals no count, `note_full_arity_entry'), then the kind byte (Other
for all 53 general MANY subrs: none is a DirectSubr name), then
`invoke_other_subr': the active call, and the subr's resolved `direct'
word (NativeSubr::direct, `resolved_direct_admitting': the count at
least min_args, no maximum), then `note_full_arity_entry' (no store),
the call and the Result.  So the word S7 reads is `direct', which
`direct_entry_slow' records from the subr's facts at its first call
through `NativeSubr::call' (invoke_other_subr_slow on a native call's
first, or any interpreted or byte-code call before it).  No new state.

### Today's general MANY call, by instruction

The base (bin/b456, round 455's release), disassembled (objdump of
native_subr_1272, `logand', of invoke_subr_many and invoke_subr) and
confirmed by callgrind (scratch/r456/fn1.py, self cost a call of the
probe's loop, 100000/300000 runs; fn-logand-base.txt, fn-quo-base.txt):
the wrapper 7.0, `invoke_subr_many' 15.0, `invoke_subr' 43.0, for
`logand' and for `/' alike.

The wrapper native_subr_1272 (generated: `invoke_subr_many(1272, nargs,
args)'), 7:

    push %rax; mov %rsi,%rdx; mov %rdi,%rsi; mov $0x4f8,%edi
    call invoke_subr_many
    pop %rcx; ret

`invoke_subr_many', 15 for a positive count and a vector:

    push %rbx                                      frame
    test %rsi,%rsi; js                             negative count (2)
    setne; test %rdx,%rdx; sete; test; je          a count with a null vector (5)
    test %rsi,%rsi; jne                            the empty slice (2)
    mov; mov; mov                                  slice into invoke_subr's registers (3)
    pop %rbx; jmp invoke_subr                      (2)

`invoke_subr', 43 on a MANY subr's taken path:

    push %rax                                      frame
    cmp $0x5af,%rdi; jae                           index in the table (2)
    mov %rdx,%r8; mov %rsi,%rdx                    shuffles (2)
    imul $0xb8,%rdi,%rcx; lea                      the subr's address (2)
    mov ..(%rcx),%r9; cmp $2,%r9; jb               full-arity word, empty for MANY (3)
    movzbl 0x6c(%rax),%ecx; cmp $1; je             kind byte: Other (3)
    mov %fs:..,%rcx; test; je                      ACTIVE_CALL, null test (3)
    movzwl 0x12(%rax),%esi                         max_args_word (1)
    mov 0xa8(%rax),%r9; cmp $2,%r9; jb             the `direct' word (3)
    movzwl 0x10(%rax),%edi; cmp; jb                count >= min_args (3)
    test %si,%si; setns; cmp; seta; test; jne      count <= a non-negative max (6)
    movswq; cmp; jne                               note_full_arity_entry: count = max? (3)
    mov (%rcx),%rdi; mov 0x10(%rcx),%rcx           interpreter, environment (2)
    mov %rdx,%rsi; mov %r8,%rdx                    slice (2)
    call *%r9                                      the subr's Rust entry
    mov %rax,%rcx; mov %rdx,%rax; test $1,%cl; jne the Result (4)
    pop %rcx; ret                                  (2)

So 65 instructions from the wrapper's entry to the subr's Rust entry
and back (67 for no arguments), besides the body's own conventions.

### GNU's call

comp.c 865 (freloc_check_fill): `freloc.link_table[freloc.size] =
subr->function.a0'.  A MANY subr is called by emit_call_ref (1098): the
count as a constant and the address of the first argument's frame slot,
through emit_call (1044) and the freloc slot, so the native function
calls Flogand (nargs, args) itself: no instruction between the call and
the C function's body, and no count test (comp.el's
comp--call-optim-form-call, 2852-2864, makes a `callref' of any MANY
subr whatever the count).

### What S7 removes and what it leaves

With the helper inlined into the wrapper, the index and the minimum
constants: the call to `invoke_subr_many' and its frame, the slice's
shuffles, the call (tail jump) into `invoke_subr' with its frame, the
table bound and the address, the full-arity word, the kind byte, the
maximum's test, the note's comparison.  What is left, by the same
reading of round 455's built wrapper: the frame (2), the count against
MIN (2), the null vector (2), the `direct' word (3), the active call (3),
interpreter and environment (2), the slice (2), the call (1), the Result
(4), the return (1): about 22.  So S7 saves about 43 instructions a
general MANY call (65 to about 22), far above 5: the stage is built.
(The plan's 27 was read at round 371, before rounds 437 and 454 changed
`invoke_subr'.)

### The probes before (unit.py, instructions an iteration; loop 51.1/50.0)

| probe | base (b456) | GNU |
|---|---|---|
| native-base (the loop) | 51.1 | 50.0 |
| native-logand (`logand' of two fixnums, min 0) | 193.1 | 147.0 |
| native-concat (`concat' of two strings, min 0; new) | 977.8 | 1080.0 |
| native-quo (`/' of two fixnums, min 1; new) | 275.1 | 158.0 |

By function (fn1.py, base): `logand' 193.1 = the probe's function 29,
`<''s wrapper 27, the logand wrapper 7, invoke_subr_many 15,
invoke_subr 43, the lifted arm 52, normalize_integer_value 20; `/'
275.1 = the same 29 + 27 + 7 + 15 + 43, arith_driver 68,
check_number_coerce_marker 36, the arm 30, normalize_integer_value 20.

Expected after S7 (about 43 fewer): `logand' about 150, `/' about 232,
`concat' about 935.

## Tests (written first)

### runtime.rs many_entries_answer_as_invoke_subr (shows a fault)

Thirty-nine calls of eighteen general MANY subrs, minimums 0 (`concat',
`vector', `vconcat', `append', `string', `logand', `logior', `*',
`run-hooks'), 1 (`format', `/', `record', `propertize',
`file-name-concat', `run-hook-with-args-until-success', `sort') and 2
(`run-hook-wrapped', `widget-apply'), each called three times through its
link-table entry with a count and a vector in the calling frame (an
extern "C" function under `NativeRuntime::invoke', as native code calls
it), the answer compared (`equal', conditions `equal') with
`primitives::call''s: at the minimum, above it, zero with the vector and
with a null one, wrong-type and range arguments, `/' by zero, bodies that
run Lisp (the hooks, `sort''s predicate, `run-hook-wrapped''s wrapper,
`widget-apply''s function) and that collect (the predicate, the hook
function and the wrapper call `garbage-collect').  Each subr's `direct'
word is forgotten before its first row (two cfg(test) helpers in abi.rs,
`direct_entry_known' and `forget_direct_entry', as round 455's for the
full-arity word), the first native call made before the primitive's (which
would resolve the word itself), and the test asserts that the call
resolved it, and at the end that each of the eighteen has a direct entry (so
that the later calls are the fast path's).  A count of -1, with the vector
and with a null one, answers as `invoke_subr_many' itself (the same
ICE).  Below the minimum (`format', `/' and `record' with none,
`run-hook-wrapped' with one, `widget-apply' with one) the expected answer
is eval.c:funcall_subr's (3136-3190): `xsignal2
(Qwrong_number_of_arguments, fun, make_fixnum (numargs))' with FUN the
subr itself (XSETSUBR), as the brief states.

**It fails on the base** at its first such row: the entry of `format'
called with no arguments signals `(wrong-number-of-arguments format 0)',
the subr's name where funcall_subr names the subr.  The path:
invoke_subr_many -> invoke_subr -> invoke_other_subr (count below
min_args) -> invoke_other_subr_slow -> invoke_subr_entry ->
NativeSubr::call ("eval.c:funcall_subr for ARGS") -> call_by_facts ->
primitives::call_with_facts -> call_with_facts_general's
`LispError::WrongNumberOfArgs(name, count)'.  `primitives::call' by name
gives the same (eval_sub's form, original_fun the symbol, which is why
the below-minimum rows are compared with funcall_subr's condition and not
with it).  GNU's native code has no such check at all (it calls Fformat
(0, args) itself, comp.el making a `callref' whatever the count), so the
nearest GNU answer is funcall_subr's, as Emaxx's native `funcall' and
`apply' of a subr already give it (native_funcall_wrong_arity_reports_
the_resolved_subr: `(wrong-number-of-arguments #<subr car> 0)').  Every
other row passes on the base.

### tests/cli_parity.rs native_many_subrs_answer_and_signal_as_their_defuns (guard)

Twenty general MANY subrs (`vector', `string', `unibyte-string',
`concat', `vconcat', `append', `logand', `logior', `logxor', `*', `/',
`format', `record', `propertize', `file-name-concat', `run-hooks',
`run-hook-with-args-until-success', `run-hook-wrapped', `sort',
`widget-apply'), each called with none (the minimum-0 subrs that are not
pure, so that the byte optimizer keeps the call), one or several
arguments, 71 rows of answers and conditions: wrong-type, range,
arith-error, `format''s error, propertize's wrong-number-of-arguments,
void-function from widget-apply, hooks, a predicate and a wrapper that
run Lisp and two that collect.  Each subr is called from a natively
compiled function with no handler of its own, and the condition is
caught by its native caller's condition-case (`zz-catch'): a call inside
a function that has a condition-case goes through `funcall' (comp.el's
forward propagation is skipped for a function with a non-local exit,
comp.el 2788, so `comp--call-optim' sees no constant function; measured
first with callgrind's call tree, where every such call reached
direct_native_funcall).  With the handler one frame up, callgrind's tree
(scratch/r456/cli/tree2.txt, base) shows each of the 31 calling
functions calling its subr's wrapper itself.  GNU and the base print the
same 71 lines (scratch/r456/cli/emacs.out, emaxx.out).

## The fault: an entry below its minimum names the subr as funcall_subr does

abi.rs NativeSubr::call is documented as eval.c:funcall_subr and has one
caller, the native runtime's invoke_subr_entry.  Its out-of-line case,
`call_by_facts', went to primitives::call_with_facts, whose arity check
signals `LispError::WrongNumberOfArgs(name, count)': the symbol.  Fixed
in call_by_facts: a count outside the range of a subr that is not
UNEVALLED signals `(wrong-number-of-arguments SUBR COUNT)' with the subr
itself (Value::BuiltinFunc of the subr), as funcall_subr's `XSETSUBR
(fun, subr); ... xsignal2 (Qwrong_number_of_arguments, fun, make_fixnum
(numargs))' (eval.c 3186-3190) and as DirectFuncallTarget::invoke
already does for native `funcall'/`apply' of a subr.  UNEVALLED subrs
are left as they were (funcall_subr's invalid-function for them is not
this round's; native code does not call special forms).  The fast path
(`direct_admitting') is unchanged; the test is two compares on the cold
path.

Who reaches it with a count outside the range: only MANY subrs below
their minimum, through invoke_subr_many (the general MANY entries, and
the entries of `+', `-', `max', `min', the comparisons, `funcall' and
`apply' on their out-of-line path); fixed entries always pass their
whole arity.  In GNU each of these is native code calling the C function
with no count check at all (undefined for most; `(<)' of no arguments is
arithcompare_driver's t, recorded below as a finding), so there is no
GNU answer for the native call; the brief takes funcall_subr's.

Checks: many_entries_answer_as_invoke_subr passes plain and under
EMAXX_GC_VERIFY=1 (gate profile).

## Design (the stage)

The plan's S7, adjusted to today's code:

- abi.rs: `NativeSubr::resolved_many_entry(minimum)', the `direct' word
  alone (`resolved_direct_admitting' without its count comparisons: the
  caller has compared the count with the minimum, and a MANY subr has no
  maximum), with a debug_assert that the subr is MANY and MINIMUM its
  min_args.  No new state: the word is the one `invoke_other_subr''s
  branch reads on every general MANY call today (above).
- runtime.rs: `unsafe fn call_many_subr(index, minimum, argument_count,
  arguments)', #[inline(always)], right after `call_fixed_subr' (the
  span between `pub(crate) fn invoke_subr' and `fn slow_unary_subr' that
  anti_cheat.rs scans; it holds no string literal, so the fast-path
  inventory does not change; its name matches neither of §4.1's
  patterns: the native-dispatch scan's `\bcall\s*\(' does not match
  `call_many_subr(').  The slice: a count that is not negative and at
  least MINIMUM with a vector, or no argument with a null vector when the
  minimum is 0 (GNU's MANY ABI may pass null for none, as
  `invoke_subr_many' says); then the subr at the constant index and its
  `direct' word; both found, `invoke_direct_subr''s body with the
  caller's vector as the slice.  Every other case (a count below the
  minimum, a negative one, a null vector with a count, a word not yet
  resolved or a subr with no direct entry) is `invoke_subr_many(index,
  argument_count, arguments)', out of line, as every call was before.
  The plan's "a non-null vector when MIN is 0 and the count is not" is
  kept for every minimum: from_raw_parts of a null pointer would be
  unsound, and `invoke_subr_many' itself tests every count against a
  null vector (an ICE), so the fast branch is exactly the case it passed
  on; with MINIMUM a positive constant, the count test implies a count
  and the zero arm folds away.
- Why it is neutral: for a general MANY subr (kind Other; none of the 53
  is a DirectSubr name) `invoke_subr_many' -> `invoke_subr' reached
  `invoke_other_subr' with the slice (the full-arity word is never
  recorded for MANY), which called `resolved_direct_admitting(count)'
  (the `direct' word, count >= min_args, no maximum) and, when Some,
  `note_full_arity_entry' (no store: the count never equals -2) and the
  direct entry with the active call's interpreter and environment: what
  the fast branch does.  The kind byte is not learned at a first call
  that takes the fast branch (the `direct' word resolved by an
  interpreted or byte-code call before); for these subrs it can only
  read Other, and nothing else reads it but `invoke_subr''s dispatch.
  The vector is the native caller's, live and in its scanned frame.
- The generator: every MANY wrapper with no entry of its own (the -2 arm
  of `emit''s last match) is `call_many_subr(INDEX, MIN, nargs, args)',
  MIN the subr's min_args from the table; no new selection, so the
  scanned span of the generator is unchanged.  `list' (direct_native_list)
  and `nconc', `funcall', `make-closure', `apply', the four arithmetic
  subrs and the five comparisons keep their own entries; a negative
  count for `list' stays `invoke_subr_many''s.

Both tables: the Linux one regenerated from GNU's build by CI's recipe
(rustc --edition 2024 -O tools/generate_native_subrs.rs; the tool on
../emacs/src ../emacs/src/emacs; rustfmt --edition 2024), the Darwin one
by --reemit of the committed file.  The old generator reproduced both
old tables byte for byte first (scratch/r456/gen/linux0.rs, darwin0.rs);
each new table differs from the base's in the 53 general MANY wrappers'
bodies alone (`invoke_subr_many(N, nargs, args)' to `call_many_subr(N,
MIN, nargs, args)', each MIN checked against the entry's min_args:
minimums 0 x25, 1 x22, 2 x2, 3, 4, 13, 17 one each), and re-emitting each
new table writes the same bytes.  The tables' text test compares the
wrappers' bodies with the index left out, so it also checks that a
shared name has the same minimum in both.

Probes: tools/perf/probes/native-concat.el (`concat' of two strings,
minimum 0) and native-quo.el (`/' of two fixnums, minimum 1), of
native-logand.el's shape.

## The wrapper as built (bin/r456, objdump)

Three shapes were built and disassembled before settling (scratch only):
a match on an `Option' slice zipped with the word made the word's test a
cmov and, for minimum 0, the empty-slice case a select (33 instructions
for `logand', 26 for `/'); the final form tests the count against the
minimum as a signed comparison and the vector, then the word, in one
let-chain, the slice's length the count made unsigned
(`cast_unsigned', exact once the count is at least a minimum that is not
negative).  A null vector with no argument now goes out of line, where
`invoke_subr_many' answers it as the empty slice, as before: GNU's
emit_call_ref always passes the address of a frame slot, so native code
never passes null, and the case costs nothing on the call that happens.

`logand' (native_subr_1272, minimum 0) and `/' (native_subr_1277,
minimum 1), 28 on the taken path each, two of them executed alignment
no-ops (.cargo/config.toml's branch alignment):

    push %rax; mov %rsi,%rdx; mov %rdi,%rax            frame, shuffles (3)
    test %rdi,%rdi; setns/setg %cl; test %rsi,%rsi;
      setne %sil; test %sil,%cl; je                     count >= MIN, vector (6)
    mov NATIVE_SUBRS+..(%rip),%r8; cmp $2,%r8; jae      the `direct' word (3)
    mov %fs:..,%rcx; xchg %ax,%ax; test; je             ACTIVE_CALL (3 + no-op)
    mov (%rcx),%rdi; mov 0x10(%rcx),%rcx                interpreter, environment (2)
    mov %rdx,%rsi; mov %rax,%rdx                        slice (2)
    call *%r8                                           (1)
    mov %rax,%rcx; mov %rdx,%rax; nopl; test $1,%cl; je the Result (4 + no-op)
    pop %rcx; ret                                       (2)

(LLVM folds the two tests into one branch with set/test, 6 where two
branches would be 4.)  `invoke_subr_many' is called out of line from the
other branch, `mov $INDEX,%edi; mov %rax,%rsi; call'.  So S7 saves 37
instructions a general MANY call (65 to 28), 39 less the two no-ops.

By function (fn1.py, head): `logand' 156.1 = the probe's function 29,
`<''s wrapper 27, the logand wrapper 28, the arm 52,
normalize_integer_value 20; invoke_subr_many and invoke_subr 0.  `/'
238.2: the wrapper 28, invoke_subr_many and invoke_subr 0.

## Measurements

Release builds: bin/b456 (bin/r455 copied: round 455's release, the
base) and bin/r456 (scratch/r456/relbuild2.sh, relbuild.sh with -j2, of
5332717a with the stage's files, committed unchanged).  Install
directories of one length (b456, r456); probes.sh labels b456 and r456;
the native probes by scratch/r456/nprobes.sh (unit.py 100000/300000,
work directories scratch/r456/w-LABEL, labels base, head and gnux of
four characters).  GNU: unit.py on /home/user/emacs/src/emacs with the
same probe files (each program native-compiles its function in the
measured process on both sides).

### The native probes (instructions an iteration of the probe's loop;
native-mapcar and native-maphash: ten calls of the callee)

| probe | base | head | GNU | head - base |
|---|---|---|---|---|
| native-logand (MANY, min 0) | 193.1 | 156.2 | 147.0 | -36.9 |
| native-concat (MANY, min 0; new) | 977.8 | 940.8 | 1079.9 | -37.0 |
| native-quo (MANY, min 1; new) | 275.1 | 238.2 | 158.0 | -36.9 |
| native-base (the loop) | 51.1 | 51.1 | 50.0 | 0 |
| native-symbol-name | 91.2 | 91.1 | 58.0 | -0.1 |
| native-plist | 103.2 | 103.1 | 58.0 | -0.1 |
| native-delq | 200.2 | 200.1 | 151.0 | -0.1 |
| native-assoc | 253.1 | 253.2 | 167.0 | +0.1 |
| native-funcall-subr | 269.1 | 269.1 | 209.0 | 0 |
| native-window | 282.2 | 282.1 | 144.0 | -0.1 |
| native-subr (`bufferp', `<') | 76.1 | 76.1 | 73.0 | 0 |
| native-vectorp | 71.1 | 71.1 | 58.0 | 0 |
| native-recordp | 59.1 | 59.1 | 58.0 | 0 |
| native-symbol-with-pos-p | 59.2 | 59.1 | 58.0 | -0.1 |
| native-bare-symbol | 64.2 | 64.2 | 60.0 | 0 |
| native-keywordp | 93.2 | 93.1 | 64.0 | -0.1 |
| native-nth | 58.1 | 58.1 | 57.0 | 0 |
| native-nth-var | 82.1 | 82.1 | 101.0 | 0 |
| native-point | 70.1 | 70.2 | 57.0 | +0.1 |
| native-purecopy | 85.1 | 85.2 | 57.0 | +0.1 |
| native-current-buffer | 60.2 | 60.1 | 56.0 | -0.1 |
| native-plus | 86.1 | 86.1 | 151.0 | 0 |
| native-minus | 86.2 | 86.1 | 152.0 | -0.1 |
| native-max | 83.2 | 83.2 | 185.0 | 0 |
| native-min | 83.1 | 83.2 | 182.0 | +0.1 |
| native-member | 175.2 | 175.1 | 160.0 | -0.1 |
| native-boundp | 135.1 | 135.1 | 73.0 | 0 |
| native-default-boundp | 137.2 | 137.1 | 77.0 | -0.1 |
| native-default-value | 130.2 | 130.2 | 76.0 | 0 |
| native-local-variable-p | 137.1 | 137.1 | 78.0 | 0 |
| native-set-default | 133.2 | 133.2 | 150.0 | 0 |
| native-mapcar (10 elements) | 5088.7 | 5088.0 | 5777.6 | -0.7 |
| native-maphash (10 entries) | 4222.1 | 4222.1 | 3188.0 | 0 |
| native-cons | 88.0 | 88.0 | 401.1 | 0 |
| native-eqlsign | 82.1 | 82.2 | 140.0 | +0.1 |
| native-geq | 83.1 | 83.1 | 81.0 | 0 |
| native-apply | 642.1 | 642.2 | 545.0 | +0.1 |
| native-funcall | 384.2 | 384.1 | 316.0 | -0.1 |
| native-funcall-native | 205.1 | 205.2 | 207.0 | +0.1 |

Per call, less the loop (51.1; GNU 50.0): `logand' 142.0 to 105.1
(GNU's Flogand and arith_driver 97.0); `/' 224.0 to 187.1 (108.0);
`concat' 926.7 to 889.7 (1,029.9).  The plan expected about 27 fewer
on a general MANY call; it is 37 (the plan's base, read at round 371,
was a different `invoke_subr').  The entries of rounds 374, 377, 454
and 455 (bufferp's native-subr, vectorp, recordp, symbol-with-pos-p,
bare-symbol, keywordp, nth, nth-var, point, purecopy, current-buffer,
the four arithmetic subrs, member, mapcar, maphash, the five variable
subrs, the general fixed entries of symbol-name, symbol-plist, delq,
assoc, the window accessors and funcall of symbol-plist) and the guards
(cons, =, >=, apply, funcall) are unchanged within 0.7.

### The common probes (probes.sh, instructions a unit)

| probe | b456 | r456 | r456 - b456 |
|---|---|---|---|
| native-funcall | 422.1 | 422.1 | 0 |
| native-apply | 422.1 | 422.1 | 0 |
| native-mapcar | 3097.9 | 3097.9 | 0 |
| mapcar-bc | 33602.3 | 33589.0 | -13.3 |
| interp-ignore | 2961.1 | 2960.9 | -0.2 |
| lex-rec | 44528.8 | 44527.1 | -1.7 |
| dyn-rec | 29637.5 | 29636.7 | -0.8 |
| apply-11 | 1259.7 | 1259.7 | 0 |
| callint | 1172672.7 | 1171421.5 | -1251.2 |
| callint-p | 16368.4 | 16367.9 | -0.5 |
| string-match | 2566.7 | 2566.7 | 0 |
| killall | 33820.6 | 33821.4 | +0.8 |
| replace-match | 30273.5 | 30271.6 | -1.9 |
| upcase-unibyte | 6832.9 | 6832.3 | -0.6 |
| startup | 112043691 | 112032299 | -11392 |

The base measured again in this session (b456; round 455's r455.txt
for the same binary: replace-match 30273.5, lex-rec 44529.4).  Every
probe within 2 of the base (killall +0.8 the only rise), callint 1,251
lower, startup lower: the condition holds; no probe needed fn.py.

### Code size

The release binary's .text: 10,088,904 bytes (b456) to 10,094,312
(r456), +5,408 (+0.05%), about 102 bytes a wrapper for 53 wrappers (a
MANY wrapper 0x18 bytes before, 0x7b now); `size''s text 13,633,593 to
13,639,245; the file 15,733,784 to 15,739,472 bytes.

## Checks

- cargo fmt --check clean before each commit; clippy --all-targets
  --all-features -D warnings clean on the stage's final code (run after
  its last edit, before its commit; the two earlier commits' code is a
  subset of it).
- Library tests (gate profile, plain and EMAXX_GC_VERIFY=1):
  many_entries_answer_as_invoke_subr fails on the base code at its first
  below-minimum row (above) and passes on the fix and on the stage;
  fixed_entries_answer_as_invoke_subr, generated_native_subr_tables_give_
  a_shared_name_the_same_entry, native_comp_fast_paths_are_audited_
  against_gnu_c, word_level_entries_agree_with_their_primitives and
  native_many_empty_and_negative_list_counts_accept_null_storage pass on
  the stage; every test matching `native' (436 passed, 1 failed) on the
  fix and again on the stage, and `anti_cheat' (28 passed) on the stage.
  The one failure is primitives'
  dump_emacs_portable_restores_context_and_reports_native_image_limit,
  the known as-root failure of round 451's finding (the same assertion,
  root group CodingSystemHashTable); the image file each of my two runs
  left in /tmp (emaxx-d12-load-9397.pdmp, -22720.pdmp, root, made during
  my runs) removed.
- cli_parity native_many_subrs_answer_and_signal_as_their_defuns: on the
  base code plain and EMAXX_GC_VERIFY=1; on the stage plain and
  EMAXX_GC_VERIFY=1 (with round 455's
  native_fixed_arity_subrs_answer_and_signal_as_their_defuns).
- Tables: the base generator reproduces both base tables byte for byte;
  the stage's generator, by CI's recipe, writes the committed Linux table
  byte for byte, and re-emits the committed Darwin table to the same
  bytes (checked again after the commit's last edit).
- tools/round_audit.py --base 272ea87a: no hard finding; 784 changed
  lines (the two tables 212 of them), tests +2/-0, assertions +10/-0.  No
  added line has `#[allow(', `#[expect(', a static, a OnceLock, a
  thread-local or any of R2/R3/R5's words.
- Census (the Linux table, 1,455 subrs; Darwin 1,445): direct targets 67,
  indexed entries 13, comparison drivers 5, arithmetic drivers 4, cons 1,
  fixed wrappers calling `call_fixed_subr' 1,291 (Darwin 1,281),
  UNEVALLED wrappers calling `invoke_subr' 21, general MANY wrappers
  calling `call_many_subr' 53 (0 before), wrappers calling
  `invoke_subr_many' 0 (53 before).

## Status (end of round)

Commits on wip/r456 (pushed):
- 018dd293 "Test: native calls of general MANY subrs answer as their
  DEFUNs" (the cli_parity guard, which GNU and the base pass, and the
  library test, which shows the below-minimum fault on the base);
- 5332717a "eval.c: a native entry below its minimum names the subr as
  funcall_subr" (the fault's fix);
- 206024e9 "comp.c: a general MANY entry calls its subr in the wrapper"
  (the stage, both tables regenerated, the two probes).

S7 is complete as the brief states it: the helper beside
`call_fixed_subr', the accessor of the `direct' word with its
debug_assert, every general MANY wrapper of both tables, the tests, the
measurement.  It saves 37 instructions a general MANY call (the plan:
about 27), with every other entry and probe unchanged.  One departure
from the plan's wording, recorded above: the vector is tested for every
minimum, and a null one goes out of line even with no argument (the
plan: a null test only when the minimum is 0; sound and uniform this
way, and the case does not occur from GNU's emit_call_ref).

What would close the rest of the gap to GNU's direct call (the
wrapper's 28, all of it Emaxx's): the `direct' word and its test, 3
(S8's constant entry, which would also let the body inline and fold its
prologue and `Ok'); the count and vector tests, 6 (Emaxx's own checks;
GNU makes none); the active call, 5, and the Result, 4 (§1.3 items 1 and
3: the interpreter is a parameter and an error a value); the shuffles
and frame, 7, two of them alignment no-ops.  Left of D4: S8, S9 (`delq'
and `assoc''s bodies), S10.  No handover entry written (not asked).

Found, not this round's:
- Native `(<)' (and the other comparisons) with no argument: GNU's
  Flss runs arithcompare_driver over no pairs and answers t; Emaxx's
  entry goes out of line and signals wrong-number-of-arguments (now
  with the subr, before with its name).  The byte compiler warns of the
  call; no test covers it.
- Another session's loop on this host runs GNU's emacs on
  scratch/r455ci/profiler-growth.el a thousand times; each run grows to
  11-14 GB and is killed by the memory cgroup we share (eight kills
  seen at 16:32-16:35 UTC in dmesg).  Not stopped (not mine); my runs were
  not hit.
- Correction: the test commit's message (018dd293) says the library
  test makes "thirty-nine calls of twenty subrs"; it is thirty-nine
  calls of eighteen (the cli_parity test has the twenty).  Not amended
  (the rules forbid it).
