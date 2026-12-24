# Round 465: the D4 stage S15, Fquo's body at arith_driver's count, and `/' and `logand' in line in their entries (M2, D4)

Worktree /home/user/emaxx-r465, branch wip/r465, base 63d65159 (round
464's code, 2de19547's build: /home/user/emaxx-work/bin/b465a).  GNU:
/home/user/emacs at 636f166c.  Scratch: /home/user/emaxx-work/scratch/r465.

## GNU's form

data.c check_number_coerce_marker (2682): `if (MARKERP (x)) return
make_fixnum (marker_position (x)); CHECK_TYPE (NUMBERP (x),
Qnumber_or_marker_p, x); return x;` -- MARKERP first (a vectorlike tag
and header test), then NUMBERP (FIXNUMP || BIGNUMP || FLOATP, tags).

data.c arith_driver (3215): `intmax_t accum = XFIXNUM_RAW (val); if
(FIXNUMP (val)) while (true) { argnum++; if (argnum == nargs) return
make_int (accum); val = check_number_coerce_marker (args[argnum]); if
(! (INTEGERP (val) && integer_to_intmax (val, &next))) break; switch
(code) ... case Adiv: if (next == 0) xsignal0 (Qarith_error); accum /=
next; continue; case Alogand: accum &= next; continue; ... } return
FLOATP (val) ? float_arith_driver (...) : bignum_arith_driver (...);`
make_int (lisp.h) is inline: `FIXNUM_OVERFLOW_P (n) ? make_bigint (n)
: make_fixnum (n)`, make_bigint out of line in bignum.c.

data.c Fquo (3315): `a = check_number_coerce_marker (args[0]); if
(nargs == 1) {...}; for (argnum = 2; argnum < nargs; argnum++) if
(FLOATP (args[argnum])) return floatop_arith_driver (Adiv, nargs, args,
0, 0, XFLOATINT (a)); return arith_driver (Adiv, nargs, args, a);`

data.c Flogand (3459): `if (nargs == 0) return make_fixnum (-1); a =
check_integer_coerce_marker (args[0]); return nargs == 1 ? a :
arith_driver (Alogand, nargs, args, a);` -- for later arguments
arith_driver's check_number_coerce_marker, then float_arith_driver's
`wrong_type_argument (Qinteger_or_marker_p, next)' for a float.

## 1. The guard (238ead58)

Searched first: cli_parity's `native_many_subrs_answer_and_signal_as_their_defuns'
(round 456: `logand', `*' and `/' from native code with no handler, one
and three arguments only, through `apply' inside a byte-compiled
condition-case; no marker, no bignum operand but one row, no two-argument
call), `arithmetic_is_data_c_arith_driver' (interpreted only: floats,
NaNs, bignums), and the S0 harness's MANY_ENTRY_CALLS (runtime.rs: `/'
of 0, 1, 3 words and a zero divisor, `logand' of 0 and 2 words and a
symbol, `*' of an overflow and a float, against Emaxx's own primitive)
with `general_entries_call_their_constant_body_in_line' (`logand''s body
under `logior''s index, `/''s index under `*''s body: the general MANY
entry's count and null exclusions).  Not covered: two-argument calls
from native code (the probe's path), markers, a marker pointing nowhere,
bignum operands of `/' and `logand', `most-negative-fixnum' / -1, a float
at each place, `logand' of a float in each place, native callers with a
handler of their own, native funcall/apply/mapcar, byte code and the
interpreter, and the frames at a signal.

The test (`native_byte_compiled_and_interpreted_quo_times_and_logand_answer_as_their_defuns'):
117 rows of (SUBR ARGS...) each through eight callers (native no
handler, native with a condition-case, byte code, interpreted, native
funcall of the symbol and of the subr object, native apply, native
mapcar), then 17 rows of the frames between a `debugger' function
(entered with debug-on-signal, debug-on-error,
internal-when-entered-debugger -1, backtrace-on-error-noninteractive
nil) and the caller.  GNU 118 + 17 lines, the base the same, plain and
under EMAXX_GC_VERIFY=1 (cargo test --profile gate --test cli_parity,
40 s each).

Excluded: `(/)' from native code naming `/' directly.  comp.el's
comp--call-optim-form-call makes a `callref' of a MANY subr whatever
the count, and GNU's Fquo reads args[0] that the caller did not pass:
GNU's binary crashes (a backtrace and abort, scratch guard/q0.el); the
base answers (wrong-number-of-arguments #<subr /> 0).  The zero-argument
`/' is covered through native funcall, apply and mapcar, byte code and
eval.

Seen in GNU's and the base's frames: a native function with a
condition-case of its own calls `/' of one or three words and `logand'
through Ffuncall (a `(/)' frame), while one without calls the entry
directly (no frame); two-word `/' and `*' have no frame in either
(comp's direct call of the Bquo/Bmult operation).

## 2. The base's account, by instruction (callgrind, native-quo)

Base (b465a) 232.1 a unit, GNU 158.0.  By function, a call: the entry
`native_subr_1277' 22 (count and vector test 7, push/pop, ACTIVE_CALL
3, the interpreter, the call, the Result test), the lifted arm 30 (a
four-register frame, the count's None test, the first check's call
and Result test, `nargs == 1', `nargs == 2', the tail jump),
check_number_coerce_marker 36 (18 a call: two pushes, a 0x48 frame,
`kind''s two bit-set tests, the Result in two registers), arith_driver
68 (six pushes and a 0xe8 frame, five spills, the check's call and
Result test, `kind''s bit-set test of the fixnum tags, the jump table
on CODE, the zero test, Rust's INTMAX_MIN / -1 test (movabs, cmp,
jne: 3), LLVM's 32-bit division bypass (mov, or, shr, je: 4, then
`div' of 32 bits), normalize_integer_value's call), and
normalize_integer_value 20 out of line (four pushes, the range test
twice, the tag).  GNU: Fquo 26 (endbr64, four pushes, the check's
call, nargs 1 and 2 tests, tail jump to arith_driver), arith_driver
55 (six pushes, the check's call, FIXNUMP by `lea; and', the jump
table, the zero test, cqto/idiv, make_int in line: movabs, lea, add,
shr, jne), check_number_coerce_marker 11 a call (VECTORLIKEP by `lea
-5; and 7; jne', FIXNUMP by `lea -2; and 3; je', a frame of 8).

## 3. The body (step 1)

- `normalize_integer_value' is `Value::Integer', which is already
  lisp.h's make_int: `#[inline(always)]', the range test and the tag in
  line, `integer_bignum' (make_bigint) `#[cold] #[inline(never)]' out of
  line.  The old body tested the range, then Value::Integer tested it
  again, and kept a bignum construction of its own, which kept it out
  of line with four registers saved.  No attribute added; the existing
  `#[inline]' stays.
- `check_number_coerce_marker' tests in GNU's order: MARKERP by the tag
  and the header (`Value::marker_ref', new, as `closure_ref' and the
  other PSEUDOVECTOR_TYPEP helpers are), then NUMBERP as FIXNUMP ||
  BIGNUMP || FLOATP (INTEGERP || FLOATP, lisp.h), else the signal from
  a function of its own (`number_or_marker_p_error', CHECK_TYPE's
  wrong_type_argument), the same error object as before.  The marker's
  arm is the old one (marker_position, `marker_points_nowhere').
- arith_driver's INTEGERP and integer_to_intmax test the fixnum by the
  tag (`fixnum()') before the bignum's `kind', as integer_to_intmax
  tests FIXNUMP first; Fquo's float scan is FLOATP by the tag
  (`is_float()') where it decoded `kind'.

First build of the body (x465b): normalize_integer_value was gone (in
line everywhere), but number_or_marker_p_error, with one caller, was
in line in check_number_coerce_marker, whose two allocations gave it
the base's frame (push, push, sub 0x48) before its first tag test: 18
a call again.  And arith_driver's loop spilled argnum and accum
(`mov %r12,0x50(%rsp)', `mov %r14,0x48(%rsp)', a reload) because the
bignum operand's reading (`BigInt::from(next).to_i64()': a copy of the
digits, alloc and memcpy) was in line in the loop.

Second build (x465c): number_or_marker_p_error `#[cold] #[inline(never)]'
(data.c's wrong_type_argument is a function of its own; in line its
allocations frame the check), and integer_to_intmax as lisp.h has it:
FIXNUMP in line, else `bignum_to_intmax' out of line (bignum.c's is
extern; `#[inline(never)]', since with one caller LLVM would put it
back), reading the bignum where it is (`to_i64' of the deref'd
BigInt, no copy).  check_number_coerce_marker is then in line in every
caller (no symbol left), with no frame; arith_driver's loop has no
spill.  Left in the loop by LLVM: the fixnum's tag tested twice (the
check's NUMBERP arm joins the float's at a block that tests FIXNUMP
again: mov, and, cmp, jne, 4 a word), Rust's INTMAX_MIN / -1 test
(movabs, cmp, jne: GNU's comment says accum is never INTMAX_MIN, C's
idiv has no test) and LLVM's 64-to-32-bit division bypass (mov, or,
shr, je), the x86 backend's tuning for the generic target.
Text (size): base 13,603,365, x465b 13,603,753, x465c 13,606,409
(+3,044: the check and make_int in line in each caller).

Step 1 committed as 1a71e51e.  Guards on it (gate profile): the new
guard, `native_many_subrs_answer_and_signal_as_their_defuns' and
`arithmetic_is_data_c_arith_driver' pass, plain and under
EMAXX_GC_VERIFY=1.

Instructions a unit, base b465a / step 1 x465c / GNU (scratch probes in
scratch/r465/probes, run.sh with keep.py, the minimal environment):

| probe | base | step 1 | GNU |
|---|---|---|---|
| native-quo `(/ i 3)' | 232.1 | 186.2 | 158.0 |
| native-logand `(logand i 7)' | 150.2 | 134.1 | 147.0 |
| q-1 `(/ zz-one)' | 165.1 | 145.1 | 122.0 |
| q-big `(/ big 3)' | 1693.4 | 1676.4 | 1510.8 |
| q-float `(/ i 3.0)' | 458.0 | 444.1 | 533.4 |
| q-marker `(/ m 3)' | 280.1 | 223.1 | 196.0 |
| q-nonnum (condition-case of `(/ 'x 3)') | 2542.7 | 2547.7 | 1497.7 |
| l-1 `(logand i)' | 114.1 | 114.1 | 81.0 |
| l-big | 789.1 | 790.1 | 301.0 |
| l-float (condition-case) | 2790.1 | 2797.2 | 1641.6 |
| l-marker | 802.1 | 803.1 | 183.0 |
| l-nonnum (condition-case) | 2792.1 | 2799.3 | 1641.5 |
| times `(* i 3)' | 119.1 | 116.2 | 151.0 |
| rem `(% i 3)' | 251.2 | 232.1 | 120.0 |
| mod `(mod i 3)' | 259.9 | 238.8 | 130.0 |
| lss-float `(< i 3.0)' | 773.1 | 745.1 | 158.0 |
| max-float `(max i 3.0)' | 834.1 | 806.1 | 201.0 |
| abs `(abs (- i))' | 172.1 | 154.2 | 75.0 |
| floor `(floor i 3)' | 200.1 | 182.1 | 108.0 |
| minus-1 `(- i)' | 58.1 | 58.2 | 57.0 |

The first three-argument probes were folded by the byte optimizer
(`(/ i 3 1)' is `(/ i 3)'); they now divide by special variables.

The dearer rows, by function (callgrind files kept): l-float and
l-nonnum +6.0 in glibc's __memcmp_avx2_movbe, called as often (two
calls an iteration from SymbolName::find_interned, the signal's
predicate interned) at 22.0 a call against 19.0: the literal's address
moved with the text, data placement, as the memcmp rows of rounds 447,
452, 462 and 463; q-nonnum the same +6.0, the check's 49 now
number_or_marker_p_error's 40 and 8 in line in the arm (-1); and the
`logand' arm +1.0 on its bignum path (l-float, l-big, l-marker: one
`mov %rdi,%rax' more, register assignment in the arm, whose source did
not change).  Step 2 moves the arm into a function of its own; these
are measured again there.

Three-argument probes (divisors from special variables), base / step 1
/ GNU: q-3 `(/ i zz-3 zz-1)' 346.1 / 283.1 / 251.0; l-3 216.2 / 200.1 /
236.0; times-3 242.1 / 236.2 / 309.0; plus-3 176.1 / 176.1 / 309.0.

9a10920e (Test): MANY_ENTRY_CALLS gains `/' of two fixnums,
most-negative-fixnum by -1, a bignum, a float divisor, a later float,
one float, a marker, a marker pointing nowhere and a symbol divisor,
and `logand' of one fixnum, a bignum, a float, a marker and three
fixnums; `many_entries_answer_as_invoke_subr' passes on 1a71e51e, plain
and under EMAXX_GC_VERIFY=1 (its message says "at the base": the code
it ran on is its parent, 1a71e51e).

## 4. The entries (step 2)

- numeric.rs: the arms' bodies are functions, `quo' (Fquo) and `logand'
  (Flogand), which the arms call (`"/" => quo (interp, args)') and the
  entries call; re-exported as primitives::{quo, logand}.
- runtime.rs: `direct_native_quo' and `direct_native_logand', indexed
  MANY entries: the general MANY entry's count and vector test
  (`>= minimum && !null', minimum 1 and 0), then
  `invoke_direct_subr' given a closure calling the body, so the
  ACTIVE_CALL test, the interpreter and the error exit through
  `remember_active_helper_error' are the general entry's own code;
  `invoke_direct_subr' takes `impl FnOnce(...)' where it took a
  DirectPrimitive (its fn-pointer callers instantiate it as before).
  Else `invoke_subr_many'.
- The generator's indexed_native_target gains "/" and "logand" (inside
  the anti-cheat's scanned span, direct_native_target to
  read_min_arg_constants); the Linux table regenerated by CI's recipe
  (rustc +1.100.0 -O, GNU-SRC /home/user/emacs/src, the binary,
  rustfmt) and Darwin by --reemit, two lines each; re-emitting the new
  Darwin table gives the same bytes, and the base generator re-emits
  the base Darwin table byte for byte.  anti_cheat.rs gains "/"
  data.c:Fquo and "logand" data.c:Flogand, contract test
  `many_entries_answer_as_invoke_subr' (its doc now names both);
  abi.rs: general MANY entries 53 to 51 on both tables, OWN_PATHS gains
  both names (48 to 50).

First build (x465d), no attribute: fat LTO did not put `quo' or
`logand' in the entries (the plan's trap): `native_subr_1277' tested
the count, read ACTIVE_CALL and called `quo' out of line, testing its
Result (186.1, step 1's 186.2); `logand' 135.1.  `quo' out of line
keeps a frame of three pushes and 0x50 for its no-argument error's
allocations, `logand' six pushes and 0x98 for its bignum fold, on
every path.

Second build (x465e): `#[inline]' on `quo' and `logand' (the hint the
brief allows), and `logand''s bignum fold a function of its own,
`bignum_logand' `#[inline(never)]' (bignum_arith_driver's Alogand,
out of line as GNU's is; in line it framed the fixnums' fold with six
pushes).

x465e: `logand' in line in its entry (count test, ACTIVE_CALL, the
fold, make_int's range test; the interpreter read only on the bignum
path): native-logand 107.1, l-1 96.2, l-3 173.1; `quo' still called
out of line (186.1).  But each argument the fold sends on was dearer:
l-big 800.1 against the base's 789.1, l-marker 811.2 against 802.1
(l-float and l-nonnum +4, of which memcmp's +6): by function the entry
40 against the general entry's 22 and `bignum_logand' 246 against the
base arm's 253 -- the base arm's bignum loop reused the fold attempt's
registers and end pointer, `bignum_logand' sets them up again (8) and
keeps its count in a register more; with the fold attempt now in the
entry and the bignum fold starting afresh, +11 a call.  The brief's
lesson: the slow path must not get dearer.  So `bignum_logand' goes:
`logand' is the arm's whole function again, `#[inline(always)]'.

x465f: `quo' `#[inline(always)]': in line in its entry (no `quo'
symbol left); native-quo 180.1, q-1 135.1, q-3 277.1, q-big 1671.4,
q-float 438.0, q-marker 218.2, q-nonnum 2526.6, each under the base.
The entry, 50 a call: a frame of three pushes and 0x50 (the one-word
and float paths' calls keep the interpreter, the vector and the count
live: GNU's Fquo pushes four), the count and vector test (mov, mov,
test, setg, test, setne, test, jne), ACTIVE_CALL (3) and the
interpreter (two loads), the check of the first word in line (9),
`nargs == 1' (2), the float scan's emptiness (lea, mov, cmp, je),
arith_driver's call (4 moves and the call) and its Result (mov, mov,
jmp, test, jne) where GNU's Fquo tail-jumps.

The vector test of `/''s entry: with a count of one or more no caller
passes null.  Searched: comp.c's emit_limple_call_ref (2143-2190)
passes &comp.frame[slot] or a local array to emit_call_ref (round 464's
reading); backend.rs `call_ref' (1298) and `named_call_ref' (1262,
`lvalue_address (first_argument)'); the Rust callers of a link-table
entry go through `call_word_target' with `NativeArgs::of' (a slice's
`as_ptr', never null: runtime.rs 137); the tests that pass null to a
MANY entry (`call_many_entry', runtime.rs ~11765) do so only with a
count of 0 (`if count == 0') or -1, both below `/''s minimum, and
`call_general_entry_with_another_body''s null goes to `call_many_subr',
not this entry; `invoke_subr_many(..., null)' callers (runtime.rs
14799) call that function, not an entry.  So `direct_native_quo' tests
the count alone (`argument_count >= 1'), as `direct_native_apply' does
since round 464.  `logand''s keeps both: its minimum is 0, and a count
of 0 may come with a null vector (GNU's MANY ABI; the harness passes
one), which a slice may not be.

x465g (`logand' whole, `#[inline(always)]'; `/''s entry tests the count
alone): native-quo 175.1, native-logand 122.1 (the entry carries the
whole body's six-push frame), q-* all under the base (q-1 130.1, q-3
272.2, q-big 1665.4, q-float 433.1, q-marker 211.2, q-nonnum 2522.7);
but l-big 830.1 (base 789.1) and l-marker 837.1 (802.1): with the body
in the entry, LLVM no longer put num-bigint's BitAndAssign in line (a
call, 185 a unit; the entry 131).  Worse than the split.

The split's own cost was the bignum fold starting afresh: it set up
its loop again and began from `BigInt::from (-1)' (an allocation and
one `&' more).  GNU's bignum_arith_driver does neither: arith_driver
breaks out of its fixnum loop at ARGNUM with IACCUM, and
bignum_arith_driver starts its accumulator from IACCUM, or from the
argument itself at ARGNUM 0 (`if (argnum == 0) { accum = bignum_integer
(&mpz[0], val); goto next_arg; }').  x465h: `logand' as Flogand and
arith_driver's Alogand loop (`accum &= next' while each word is a
fixnum), `#[inline]'; at the first word that is not, `bignum_logand
(interp, args, argnum, iaccum)', `#[inline(never)]', bignum_arith_driver's
Alogand: from IACCUM (or the word itself at 0), each later word through
`logical_operand' in order, so the same errors in the same order and
the same answer (AND is exact and associative; -1 & x is x).

x465h: native-logand 112.2 (x465e's 107.1 plus the loop's rotation
guard, the interpreter read before the loop and executed padding
nops), l-1 96.1, l-3 179.2, l-big 624.2, l-float 2680.2, l-marker
678.1, l-nonnum 2682.2: every `logand' path under the base (bignum
paths 110 to 125 cheaper: no `BigInt::from (-1)' and one `&' fewer).
native-quo 175.2.  Every other native probe within 0.4 of the base
(x465h, scratch np-x465h.txt).

### abi.rs on the gate profile after the attributes

On the step-2 tree (quo `#[inline(always)]', logand `#[inline]',
bignum_logand `#[inline(never)]'), gate profile, the library tests of
abi.rs, anti_cheat, the MANY harness and the numeric tests: 60 pass,
`each_subr_carries_the_constant_entry_of_its_name' FAILS for
`zlib-available-p' -- the failure the brief and round 463 describe (two
byte-identical bodies merged differently across the gate's 16 codegen
units).  Not worked around; the test and test_support's `one_function'
are unchanged.

E1 (in place, gate profile, lib tests): the same tree with the two
hints removed (quo and logand plain functions, bignum_logand still
`#[inline(never)]'): abi.rs's seven tests pass, `zlib-available-p'
among them.  So the hints, not the stage's code, move the gate's
codegen units into the failure.  Without them the release build calls
`quo' (x465d: 186.1, step 1's count) and called the arm's whole
`logand' while its bignum fold was in line (x465d: 135.1).

Decision: step 2 is committed without the two hints, every test
passing; the hinted variant (scratch/r465/numeric-hinted.rs, numeric.rs
with `#[inline(always)]' on `quo' and `#[inline]' on `logand': native-quo
175.2, native-logand 112.2, x465h) is reported for the landing side,
with the abi.rs failure it brings on the gate profile.  The entries'
comments say only what holds either way.

Step 2 committed as 2e4c0099 (no hints).  On its tree, gate profile:
the library tests of abi.rs (7, each_subr_carries_the_constant_entry_of_its_name
among them), anti_cheat (its inventory test among them), the MANY
harness, general_entries_call_their_constant_body_in_line, the numeric
tests: 61 pass, 0 fail; the harness under EMAXX_GC_VERIFY=1 passes;
cli_parity's new guard, `native_many_subrs_answer_and_signal_as_their_defuns'
and `arithmetic_is_data_c_arith_driver' pass plain and under
EMAXX_GC_VERIFY=1.

## 5. Measurement

Releases: base /home/user/emaxx-work/bin/b465a (2de19547's build, as
given), head /home/user/emaxx-work/bin/h465a (2e4c0099, relbuild.sh),
directory names of one length (5); probes.sh labels b465a and h465a.
Native probes: scratch/r465/run.sh (round 464's runner, paths changed;
keep.py, the minimal environment, 100,000 and 300,000, callgrind files
kept in scratch/r465/cg/LABEL/PROBE), base, head and GNU in one
session.  `/' with `#[inline(always)]' on `quo' (x465h): 175.2.

| probe | base | head | GNU | head - base |
|---|---|---|---|---|
| native-apply | 560.1 | 560.1 | 545.0 | +0.0 |
| native-assoc | 193.1 | 193.1 | 167.0 | +0.0 |
| native-bare-symbol | 64.1 | 64.1 | 60.0 | +0.0 |
| native-base | 51.1 | 51.2 | 50.0 | +0.1 |
| native-boundp | 84.1 | 84.1 | 73.0 | +0.0 |
| native-char-table-p | 61.1 | 61.2 | 58.0 | +0.1 |
| native-concat | 924.7 | 924.7 | 1080.3 | +0.0 |
| native-cons | 88.0 | 88.0 | 401.1 | +0.0 |
| native-current-buffer | 60.1 | 60.2 | 56.0 | +0.1 |
| native-default-boundp | 84.1 | 84.2 | 77.0 | +0.1 |
| native-default-value | 85.2 | 85.1 | 76.0 | -0.1 |
| native-delq | 185.1 | 185.1 | 151.0 | +0.0 |
| native-eqlsign | 82.1 | 82.2 | 140.0 | +0.1 |
| native-funcall-native | 201.1 | 201.2 | 207.0 | +0.1 |
| native-funcall-subr | 216.1 | 216.1 | 209.0 | +0.0 |
| native-funcall | 350.1 | 350.1 | 316.0 | +0.0 |
| native-geq | 83.1 | 83.2 | 81.0 | +0.1 |
| native-keywordp | 67.1 | 67.1 | 64.0 | +0.0 |
| native-local-variable-p | 92.1 | 92.2 | 78.0 | +0.1 |
| native-logand | 150.2 | 112.1 | 147.0 | -38.1 |
| native-mapcar | 4768.7 | 4768.9 | 5777.7 | +0.2 |
| native-maphash | 3172.1 | 3172.1 | 3188.0 | +0.0 |
| native-max | 83.2 | 83.2 | 185.0 | +0.0 |
| native-member | 167.1 | 167.1 | 160.0 | +0.0 |
| native-min | 83.1 | 83.1 | 182.0 | +0.0 |
| native-minus | 86.1 | 86.1 | 152.0 | +0.0 |
| native-nth-var | 82.2 | 82.1 | 101.0 | -0.1 |
| native-nth | 58.1 | 58.1 | 57.0 | +0.0 |
| native-plist-pos | 84.2 | 84.1 | 71.0 | -0.1 |
| native-plist | 60.1 | 60.1 | 58.0 | +0.0 |
| native-plus | 86.1 | 86.2 | 151.0 | +0.1 |
| native-point | 70.2 | 70.2 | 57.0 | +0.0 |
| native-purecopy | 85.2 | 85.2 | 57.0 | +0.0 |
| native-quo | 232.1 | 182.1 | 158.0 | -50.0 |
| native-recordp | 59.1 | 59.2 | 58.0 | +0.1 |
| native-set-default | 84.2 | 84.2 | 150.0 | +0.0 |
| native-subr | 76.1 | 76.2 | 73.0 | +0.1 |
| native-symbol-name-pos | 84.1 | 84.2 | 71.0 | +0.1 |
| native-symbol-name | 60.2 | 60.2 | 58.0 | +0.0 |
| native-symbol-with-pos-p | 59.2 | 59.1 | 58.0 | -0.1 |
| native-vectorp | 71.1 | 71.1 | 58.0 | +0.0 |
| native-window-nil | 141.1 | 141.1 | 121.0 | +0.0 |
| native-window | 148.1 | 148.2 | 144.0 | +0.1 |

Scratch probes (slow paths and the bodies' other callers), base / head
/ GNU: q-1 165.1 / 142.2 / 122.0; q-3 346.1 / 279.2 / 251.0; q-big
1693.4 / 1672.4 / 1510.8; q-float 458.0 / 440.1 / 533.4; q-marker
280.1 / 219.1 / 196.0; q-nonnum 2542.7 / 2538.6 / 1497.7; l-1 114.1 /
96.1 / 81.0; l-3 216.2 / 179.1 / 236.0; l-big 789.1 / 624.1 / 301.0;
l-float 2790.1 / 2680.2 / 1641.6; l-marker 802.1 / 678.1 / 183.0;
l-nonnum 2792.1 / 2682.2 / 1641.5; times 119.1 / 116.1 / 151.0;
times-3 242.1 / 236.2 / 309.0; plus-3 176.1 / 176.1 / 309.0; rem 251.2
/ 232.2 / 120.0; mod 259.9 / 238.8 / 130.0; lss-float 773.1 / 745.2 /
158.0; max-float 834.1 / 806.1 / 201.0; abs 172.1 / 154.1 / 75.0;
floor 200.1 / 182.1 / 108.0; minus-1 58.1 / 58.2 / 57.0.  Every path
sent past the fixnums (a bignum, a float, a marker, a non-number,
three words) is cheaper than at the base; the other callers of the
check and of make_int (`*', `%', `mod', the comparisons' and `max''s
slow path, `abs', `floor', unary `-') answer through the same arms and
cost the same or less.

Text (size): base 13,603,365, step 1 13,606,409 (+3,044), head
13,614,701 (+11,336); the hinted variant 13,616,353 (+12,988).  The
second copy: `logand''s fold in its entry, native_subr_1272 282 bytes
against the general entry's 106 (+176), and `bignum_logand' 790 bytes
(split out of the arm); `quo' is one function of 1,421 bytes, called
by the `/' entry (93 bytes); with the hint the `/' entry is 1,354
bytes, the second copy of `quo'.

### 5.7's bound

`logand': 112.1 against GNU's 147.0, under the bound (150.0) by 37.9.
`/': 182.1 (175.2 hinted) against GNU's 158.0, the bound 161.0: 21.1
over (14.2 hinted).  Left over GNU's, a call, at the hinted head (x465h,
instruction by instruction; GNU data.c Fquo 3315-3346, arith_driver
3215-3290, check_number_coerce_marker 2682-2688):
- the entry's count test, `test; jle' (2): GNU's Fquo has none;
  `(/)' from native code crashes GNU (section 1), so it stays, as
  `apply''s does.
- ACTIVE_CALL's load, test and branch (3) and the interpreter, two
  loads (2): 5.3's context floor (3 + 1) and one load more, the
  interpreter's state pointer.
- arith_driver's Result (mov, mov, jmp, test, jne: 5) where Fquo
  tail-jumps (1): the error leaves through remember_active_helper_error.
- three executed padding nops in the entry (cs nopw, nopw, xchg) and
  more in arith_driver: the JCC-erratum alignment .cargo/config.toml
  asks for.
- arith_driver: the fixnum's tag tested twice (4: LLVM joins the
  check's NUMBERP arms before testing FIXNUMP again), Rust's INTMAX_MIN
  / -1 test (movabs, cmp, jne: 3; data.c 3271's comment: accum is never
  INTMAX_MIN, and C's idiv has no test), LLVM's 64-to-32-bit division
  bypass (mov, or, shr, je: 4; GNU's cqto/idiv), the header-mask
  constants of the in-line check hoisted (movabs, lea, mov: 3), the
  code and interpreter spilled (2); against these GNU calls its
  out-of-line check twice (call, frame, ret: about 5 a call) and
  dispatches CODE through a longer jump table (+3).
Without the hint the entry calls `quo' (+7): its frame of three pushes
and 0x50 (GNU's Fquo pushes four), the call and its Result.

probes.sh (bin/b465a and bin/h465a, labels b465a/h465a, m2/probes/):
native-funcall 388.1 / 388.1, native-apply 388.1 / 388.2,
native-mapcar 3000.6 / 3000.6, mapcar-bc 33589.0 / 33591.5 (+2.5),
interp-ignore 2957.0 / 2957.0, lex-rec 44456.8 / 44419.9, dyn-rec
29583.1 / 29534.2, apply-11 1254.7 / 1254.7, callint 1162328.9 /
1161963.4 (-365.5), callint-p 16097.1 / 16098.6 (+1.5), string-match
2561.7 / 2561.7, killall 33836.6 / 33817.1, replace-match 30271.0 /
30276.6 (+5.6), upcase-unibyte 6814.9 / 6814.9; startup 111,681,885 /
111,681,468 (lower).  mapcar-bc and replace-match, over the base by
more than 2, are taken by function (fn.py, PAD min and 1000) below.

Checks: cargo fmt --check clean at each commit; cargo check at each;
clippy --all-targets --all-features -D warnings clean on 2e4c0099.

fn.py (scratch/r465/fn/), base b465a against head h465a:
- replace-match: PAD min 30279.8 -> 30269.2 (-10.6), PAD 1000 30275.1
  -> 30280.5 (+5.3).  The probe's rise is glibc's malloc_consolidate
  (-7.3 at min, +6.9 at 1000) and unlink_chunk (-1.7, +1.7), which
  flip with the environment.  The one function of the binary that
  moves in both: replace-match's arm, which the base had whole in its
  lifted function (219), is now a 3-instruction stub tail-calling a
  function `replace_match' (217): +1.0, LLVM's inlining choice in a
  module this round's code shares, with no source change there.
- mapcar-bc (calls neither subr): PAD min +0.2 (a randomly seeded
  HashMap's insert +5.6, the rest lower), PAD 1000 +4.4 (num-bigint's
  rem +3.1 and +2.2, the allocator +1.9, the HashMap -2.0); no function
  of the binary rises in both environments.  Placement and run-to-run
  variation, as rounds 458 and 464 found for it.

## Status at hand-back (2e4c0099 pushed to wip/r465)

Done, in order: the guard (238ead58); step 1, the body (1a71e51e);
the harness rows (9a10920e); step 2, the entries without the inline
hints (2e4c0099).  `logand' 112.1 (bound 150), `/' 182.1 (bound 161,
21.1 over; 14.2 over with the hint).

Left, in order:
1. The landing side's decision on `#[inline(always)]' for `quo'
   (scratch/r465/numeric-hinted.rs; native-quo 175.2): it makes
   abi.rs's each_subr_carries_the_constant_entry_of_its_name fail for
   `zlib-available-p' on the gate profile (E1 above shows the hint is
   the cause).  Not committed, not worked around.
2. The mutation evidence of lesson 1 (scratch/r465/mutate.py is ready:
   ZZ_MUT=2 drops `logand''s null test, 3 `logand''s count test; its
   `/' pattern predates the entry's count-only test and needs updating
   for ZZ_MUT=1, the count minimum): not run.  Expected catchers: the harness rows (`/' of no word, below
   its minimum; `logand' of no word with a null vector, which the gate
   profile's from_raw_parts check refuses; the negative counts).
3. The remaining 21 of `/' over 5.7's bound, itemized in section 5;
   each is LLVM's, Rust's division test, the context floor, or the
   Result of an out-of-line driver.

## Continuation

From 2e4c0099 on wip/r465 (brief r465-fix.txt).  The landing side's
decisions: no inline hint on `quo' (it fails abi.rs's
each_subr_carries_the_constant_entry_of_its_name on the gate profile);
the mutation evidence before landing; `quo' in line by LLVM's own
choice once its rare arms are out of line; the INTMAX_MIN / -1 test
through `core::hint::assert_unchecked' if the invariant holds on every
path; then the measurement.

### C1. The row for the second division (0afcf67b)

The guard had most-negative-fixnum / -1 (and / -1 1, / 1 -1) but not
that quotient divided by -1 again: 0afcf67b adds (/ most-negative-fixnum
-1 -1), whose first quotient, 2^61, is no fixnum but stays in
arith_driver's accumulator for the second division (GNU:
-2305843009213693952).  Passes on 2e4c0099's code, plain and under
EMAXX_GC_VERIFY=1 (gate profile, 38.7 s and 39.1 s).

### C2. The mutation evidence (lesson 1), first run on 0afcf67b

Method.  scratch/r465/mutate2.py applies each exclusion's removal to
the tree, keyed by name: active only when ZZ_MUT names it and the file
scratch/r465/mut/on exists (so the image build, startup and native
compilation run the real code; the guard program creates the file just
before its rows).  One gate-profile build of the mutated tree
(scratch/r465/mut/bin/emaxx, its own image, built with ZZ_MUT unset);
nothing of it committed, the tree reverted (`mutate2.py revert', git
status clean).  Body mutations run the round's cli_parity guard
program (extracted to scratch/r465/mut/corpus/guard.el, the file's
creation inserted before the rows loop) by the mutated binary and
compare its output with GNU's (scratch/r465/mut/cmp.py; unmutated, 0
lines of 136 differ); a mutation that aborts the process is shown on
its row alone (mut/corpus/row.el, one row from ZZ_ROW, run-row.sh).
Entry mutations run the MANY harness (`cargo test --profile gate --lib
many_entries_answer_as_invoke_subr', the file present), which passes
unmutated (1.6 s).

The first run's table (the tree of 0afcf67b; "base" is the
unmutated binary, which answers as GNU on every row):

| mutation | exclusion removed | failing row (first) | GNU and the unmutated build | with the mutation |
|---|---|---|---|---|
| C1 | check_number_coerce_marker's MARKERP test | 7 `(/ zz-m)` (17 lines differ) | `(0 0) 0 0 0 0 0 (0)` | `(wrong-type-argument number-or-marker-p #<marker at 8 in  zz-b>)` from every caller |
| C2 | its NUMBERP fixnum arm | 0 `(/ 7)` (73 lines) | `(0 0) 0 0 0 0 0 (0)` | `(wrong-type-argument number-or-marker-p 7)` everywhere |
| C3 | its NUMBERP bignum arm | 6 `(/ 2^70)` (14 lines) | 0 from each caller | `(wrong-type-argument number-or-marker-p 1180591620717411303424)` |
| C4 | its NUMBERP float arm | 3 `(/ 7.0)` (20 lines) | 0.14285714285714285 from each | `(wrong-type-argument number-or-marker-p 7.0)` |
| A1 | arith_driver's FIXNUMP test of the first value (loop entered with accum 0) | 16 `(/ 5.0 0)` (15 lines) | 1.0e+INF from each native, byte-code and interpreted caller | `(arith-error)` |
| A2 | integer_to_intmax's bignum read (`bignum_to_intmax' not called: every bignum leaves the loop) | none (0 of 136) | -- | -- |
| A3 | bignum_to_intmax's range fallback (a bignum past intmax_t read as 1) | 24 `(/ 7 2^70)` (2 lines) | `(0 0) 0 0 0 0 0` | `(7 7) 7 7 7 7 7` |
| A4 | its `_ => None' for a float (read as its truncation) | 17 `(/ 5 0.0)` (7 lines) | 1.0e+INF | `(arith-error)` |
| Z1 | arith_driver's zero divisor test | 15 `(/ 5 0)` (row alone) | `(arith-error)` from each caller | process abort, "panicked at numeric.rs:179:21: attempt to divide by zero", status 134 |
| Z2 | Fquo's one-argument zero test | 2 `(/ 0)` (row alone) | `(arith-error)` from each caller | abort, "panicked at numeric.rs:238:55: attempt to divide by zero" |
| Q0 | `quo''s no-argument test | none (0 of 136) | -- | -- |
| Q2 | Fquo's one-argument arm | 0 `(/ 7)` (44 lines) | `(0 0) 0 0 0 0 0 (0)` | `(7 7) 7 7 7 7 7 (7)` |
| Q3 | Fquo's float scan past the first divisor | 37 `(/ 100 3 2.0)` (3 lines) | 16.666666666666668 | 16.5 |
| L3 | `logand''s FIXNUMP test, the jump to bignum_logand (a non-fixnum folded as -1) | 97 `(logand 2^70 -1)` (23 lines) | 1180591620717411303424 | -1 |
| L4a | bignum_logand's start at argnum 0 (the accumulator from IACCUM there too) | none (0 of 136) | -- | -- |
| L4b | bignum_logand's argnum-0 coercion (logical_operand's FIRST false) | 106 `(logand x 3)` (1 line) | `(wrong-type-argument integer-or-marker-p x)` | `(wrong-type-argument number-or-marker-p x)` |
| L5 | `logand''s one-argument arm | none (0 of 136) | -- | -- |
| Q1 | direct_native_quo's count test (>= 1) | harness: `/' of `(list)', count 0 with a null vector (the call order: logand's rows, then `/''s first) | the wrong-number-of-arguments of funcall_subr | abort, "unsafe precondition(s) violated: slice::from_raw_parts requires the pointer to be aligned and non-null" (runtime.rs:3134), SIGABRT |
| L1 | direct_native_logand's count test (>= 0) | harness: `logand' of `(list)', count -1 | invoke_subr_many's answer | the same abort (runtime.rs:3162) |
| L2 | direct_native_logand's null test | harness: `logand' of `(list)', count 0, null vector | -1 | the same abort (runtime.rs:3162) |

The four without a failing row:
- A2 cannot have one: with the read removed, a bignum within
  intmax_t leaves the loop for bignum_arith_driver, which computes the
  same quotient (or product, sum) exactly from IACCUM and goes on with
  the same coercions in the same order (check_number_coerce_marker of
  each later argument, the float's conversion of a value within
  intmax_t exact in both); it is integer_to_intmax's fast path, not an
  exclusion.  But no row read such a bignum in the loop at all, so a
  wrong read would have passed: 86482734 adds rows that do (below),
  and the second run mutates the read itself (A5).
- L4a cannot: at argnum 0 IACCUM is -1, the fold's start, and
  `-1 & x' is x exactly; bignum_arith_driver's `if (argnum == 0)' arm
  is GNU's form, kept for its coercion (L4b), which does fail.
- L5 cannot: `logand' of one word through the fold answers as
  single_logical_operand does (a fixnum -1 & x; a marker, bignum,
  float or non-number through bignum_logand's logical_operand with
  FIRST true, integer-or-marker-p, as check_integer_coerce_marker);
  Flogand's `nargs == 1' arm is GNU's form.  Not in the brief's list;
  shown for completeness.
- Q0 is reached by no Lisp caller: every path to `/''s body tests the
  minimum count first -- call_with_facts's fast case (dispatch.rs 532:
  `args.len() >= min_args') and else call_with_facts_arity_checked
  (dispatch.rs 577-583), which the byte-code VM (vm.rs 1622, 1635),
  native_comp/lisp.rs 427 and abi.rs 298 call; the entry's own count
  test and invoke_subr_many's minimum (the harness's below-minimum
  rows).  It predates the round (the base arm's code, moved), and
  GNU's Fquo has no such test (it reads args[0]); not this round's to
  remove.

### C3. `quo' in line by LLVM's own choice: tried, not reached

86482734 (Test) first: the A2 gap above, rows reading a bignum within
intmax_t in arith_driver's loop -- (/ most-negative-fixnum 2^61) = -1,
(/ most-negative-fixnum -2^63) = 0 (INTMAX_MIN as a divisor),
(/ most-negative-fixnum -1 2^61) = 1 (the accumulator 2^61, no fixnum)
and (* -1 2^61) = most-negative-fixnum, a fixnum again; GNU's answers,
passing on 2e4c0099's code plain and under EMAXX_GC_VERIFY=1 (35.7 s,
34.2 s).

Then Fquo's rare arms out of line, each a function answering as the
arm it replaces (the same code, moved):
- `quo_one' (`#[inline(never)]'): the `nargs == 1' arm, its `kind'
  decode (a 40-way jump table in `quo') and the zero test;
- `quo_float' (`#[inline(never)]'): numeric_to_f64 of the first and
  floatop_arith_driver from argnum 0, after the FLOATP scan, which
  stays in `quo' as in Fquo;
- `quo_without_arguments' (`#[cold] #[inline(never)]'): the error of a
  call by name with no argument (WrongNumberOfArgs("/", 0), the arm's).
x465i (relbuild): `quo' still a function of its own, still with its
frame (three pushes and 0x50): check_number_coerce_marker's marker arm
in line built marker_points_nowhere's error there (a 30-byte string
and a 0x48 box, two allocations).  So that error went out of line too,
in the check: `marker_position_error' (`#[cold] #[inline(never)]',
numeric_time.rs), marker.c's marker_position calling error () out of
line; the check's other callers keep the same answer, their error
path a call where it was in line (measured below).
x465j: `quo' is 95 instructions with no frame but three pushes (the
marker path's make_int range test calls integer_bignum and returns
into the path, so the incoming registers are kept across it), and
LLVM still calls it from `native_subr_1277': the entry tests the
count, reads ACTIVE_CALL and the interpreter, calls `quo' and tests
its Result.  Fat LTO's inline remarks are not emitted for the LTO
step (`-C remark=inline' on the bin printed only the pre-LTO
decisions, 4,492 lines, none about `quo'), so the cost is not known;
what is left in `quo' is GNU's Fquo with check_number_coerce_marker
in line (GNU calls its check out of line: step 1 put it in line in
every caller, measured cheaper), and seven calls (three cold errors,
integer_bignum, and the tail calls of quo_one, quo_float and
arith_driver).  No placement found that LLVM inlines without a hint;
none searched for past these, as the brief's decision 1 forbids
dodging.

x465j against the head (h465a): native-quo 177.1 (182.1), q-1 143.2
(142.2: +1.0, its arm a tail call now; the base 165.1), q-3 274.2
(279.2), q-big 1667.4 (1672.4), q-float 439.1 (440.1), q-marker 217.2
(219.1), q-nonnum 2535.6 (2538.6), native-logand 112.1 (112.1).

9711247a commits it (abi.rs's seven tests, each_subr_carries_the_constant_entry_of_its_name
among them, pass on the gate profile with the helpers' attributes:
51 library tests of abi.rs, anti_cheat, the MANY harness,
general_entries_call_their_constant_body_in_line and numeric, 0
failed; the harness under EMAXX_GC_VERIFY=1; the round's guard,
native_many_subrs_answer_and_signal_as_their_defuns and
arithmetic_is_data_c_arith_driver plain and under EMAXX_GC_VERIFY=1).

### C4. arith_driver's division: data.c's invariant stated

data.c 3248-3251 divides with no test: "This cannot overflow, as
integer overflow can occur only if the dividend is INTMAX_MIN, but
INTMAX_MIN < MOST_NEGATIVE_FIXNUM <= accum."  Rust's `/' tests
`accum == i64::MIN && next == -1' (x465j: `mov %rbp,%rax; neg %rax;
jno', 3 a division, the `cmp $-1; je' to the panic on the overflow
side).  The invariant on every path that reaches the Div arm:
- arith_driver's only caller with ArithOp::Div is `quo' (numeric.rs;
  the others are `+', `-', `*' with Add, Sub, Mult), and CODE is a
  by-value parameter, never assigned, so in a division every pass of
  the loop takes the Div arm: the Add, Sub and Mult arms, the only
  other stores to ACCUM (`accum = result'), never run in that call
  (the Div arm `continue's past the `match result').
- ACCUM is first VAL's fixnum (`if let Some(first) = val.fixnum()'),
  in [MOST_NEGATIVE_FIXNUM, MOST_POSITIVE_FIXNUM] = [-2^61, 2^61 - 1]
  (numeric_time.rs; the loop is not entered otherwise).
- The Div arm stores `accum / next' only for NEXT not 0 (the zero
  test returns before), a truncated quotient, |accum / next| =
  floor(|accum| / |next|) <= |accum| for |next| >= 1, whatever NEXT is
  (a fixnum, or a bignum within intmax_t through bignum_to_intmax,
  INTMAX_MIN among them).  So |ACCUM| <= 2^61 at every pass: ACCUM >=
  -2^61 = MOST_NEGATIVE_FIXNUM > INTMAX_MIN.  The largest value,
  MOST_NEGATIVE_FIXNUM / -1 = 2^61 = MOST_POSITIVE_FIXNUM + 1, divided
  by -1 again is MOST_NEGATIVE_FIXNUM.
- Every exit (`return' at ARGNUM == NARGS, the zero divisor's error,
  `break' at a value that does not fit) leaves the loop; nothing
  re-enters it.
So the arm states it: `unsafe { std::hint::assert_unchecked(accum >=
MOST_NEGATIVE_FIXNUM) }' before `accum /= next', the SAFETY comment
giving the same account (types.rs 2805 states another invariant the
same way).  The gate profile (debug-assertions) checks the assertion
at run time, so the guard's rows check it there: most-negative-fixnum
/ -1, / -1 1, / 1 -1, / -1 -1 (0afcf67b), / -1 2^61 (86482734).
x465k: the test is gone from arith_driver's Div arm (`test %rcx,%rcx;
je' to the error, then LLVM's 32-bit bypass and `cqto; idiv');
native-quo 177.1 to 174.1, q-3 (two divisions) 274.2 to 268.2.

33da8942 commits it.  On its tree, gate profile: the 51 library
tests (abi.rs's seven among them) pass, the harness under
EMAXX_GC_VERIFY=1, and the three cli_parity guards plain and under
EMAXX_GC_VERIFY=1; cargo fmt --check and clippy --all-targets
--all-features -D warnings clean.

### C5. The mutation evidence, second run, on the final tree (33da8942)

scratch/r465/mutate3.py (mutate2's patterns moved to the final code,
and A5, AU, Q1a added), one gate build (scratch/r465/mut2/bin), the
guard program of 86482734 (140 lines, unmutated 0 differ), the tree
reverted after (git status clean at 33da8942).  The table of record:

| mutation | exclusion removed | failing row | GNU / unmutated | with the mutation |
|---|---|---|---|---|
| C1 | check_number_coerce_marker's MARKERP test | 7 `(/ zz-m)` (17 of 140 lines differ) | `(0 0) 0 0 0 0 0 (0)` | `(wrong-type-argument number-or-marker-p #<marker at 8 in  zz-b>)` from every caller |
| C2 | its NUMBERP fixnum arm | 0 `(/ 7)` (77) | `(0 0) 0 0 0 0 0 (0)` | `(wrong-type-argument number-or-marker-p 7)` |
| C3 | its NUMBERP bignum arm | 6 `(/ 2^70)` (18) | 0 | `(wrong-type-argument number-or-marker-p 1180591620717411303424)` |
| C4 | its NUMBERP float arm | 3 `(/ 7.0)` (20) | 0.14285714285714285 | `(wrong-type-argument number-or-marker-p 7.0)` |
| A1 | arith_driver's FIXNUMP test of VAL | 16 `(/ 5.0 0)` (15) | 1.0e+INF | `(arith-error)` |
| A2 | integer_to_intmax's bignum read | none: no answer can differ (section C2) | -- | -- |
| A3 | bignum_to_intmax's range fallback (past intmax_t read as 1) | 24 `(/ 7 2^70)` (2) | 0 | 7 |
| A4 | its `_ => None' for a float (read truncated) | 17 `(/ 5 0.0)` (7) | 1.0e+INF | `(arith-error)` |
| A5 | (the read itself: a bignum within intmax_t read as 1) | 47 `(/ most-negative-fixnum 2^61)` (4), 86482734's | -1 | -2305843009213693952 |
| AU | (not an exclusion: the assertion made one stronger, accum >= MNF + 1) | `(/ most-negative-fixnum -1)` alone | 2305843009213693952 | abort: "unsafe precondition(s) violated: hint::assert_unchecked must never be called when the condition is false" (numeric.rs:192): the gate profile checks the stated invariant on the rows |
| Z1 | arith_driver's zero divisor test | `(/ 5 0)` alone | `(arith-error)` | abort, "attempt to divide by zero" (numeric.rs:193) |
| Z2 | quo_one's zero test | `(/ 0)` alone | `(arith-error)` | abort, "attempt to divide by zero" (numeric.rs:269) |
| Q0 | `quo''s no-argument test | none: no Lisp caller reaches it (section C2) | -- | -- |
| Q2 | Fquo's one-argument arm (`quo_one''s call) | 0 `(/ 7)` (47) | 0 | 7 |
| Q3 | Fquo's float scan (`quo_float''s call) | 37 `(/ 100 3 2.0)` (3) | 16.666666666666668 | 16.5 |
| L3 | `logand''s FIXNUMP test, the jump to bignum_logand | 101 `(logand 2^70 -1)` (23) | 1180591620717411303424 | -1 |
| L4a | bignum_logand's accumulator start at argnum 0 | none: -1 & x is x (section C2) | -- | -- |
| L4b | bignum_logand's argnum-0 coercion | 110 `(logand x 3)` (1) | `(wrong-type-argument integer-or-marker-p x)` | `(wrong-type-argument number-or-marker-p x)` |
| L5 | `logand''s one-argument arm | none: Flogand's form, the fold answers the same (section C2) | -- | -- |
| Q1 | direct_native_quo's count test | harness, `/' of `(list)', count 0, null vector | funcall_subr's `(wrong-number-of-arguments #<subr /> 0)' | abort, from_raw_parts's precondition (runtime.rs:3137) |
| Q1a | the same, admitting only a count of 0 with a vector | harness, `/' of `(list)', call 0 | `(wrong-number-of-arguments #<subr /> 0)' | `(wrong-number-of-arguments / 0)' (`quo''s own error, the symbol): "/ of (list), call 0: expected ... its entry answers ..." |
| L1 | direct_native_logand's count test | harness, `logand' of `(list)', count -1 | invoke_subr_many's answer | abort, from_raw_parts's precondition (runtime.rs:3165) |
| L2 | direct_native_logand's null test | harness, `logand' of `(list)', count 0, null | -1 | the same abort (runtime.rs:3165) |

Every exclusion the brief names has a failing row: each check arm,
the fixnum test, bignum_to_intmax's fallbacks (range and float; its
read now has rows, 86482734), both zero tests, the one-argument arm,
the float scan, `logand''s jump to bignum_logand and bignum_logand's
argnum-0 start (its coercion; the accumulator's start is exact either
way), and both entries' count and null tests (Q1a shows the count
test's answer without the gate's precondition check).  The four
without one (A2, L4a, L5, Q0) are a fast path, two forms of GNU's
whose removal is exact, and a test no Lisp caller reaches.

### C6. Measurement of the final head (33da8942)

Releases: base bin/b465a (2de19547's build, as given), head bin/h465b
(x465k, relbuild of 33da8942's tree, copied; 5-character directory
names), labels b465b, h465b and gnu465b of one length.  Native and
scratch probes by scratch/r465/run.sh (keep.py, minimal environment,
100,000 and 300,000), base, head and GNU in one session
(scratch/r465/measure2.sh; table scratch/r465/np-table2.md, callgrind
files under scratch/r465/cg/LABEL/).

| probe | base | head | GNU | head - base | 2e4c0099 |
|---|---|---|---|---|---|
| native-quo | 232.1 | 174.1 | 158.0 | -58.0 | 182.1 |
| native-logand | 150.2 | 112.2 | 147.0 | -38.0 | 112.1 |
| q-1 | 165.2 | 143.1 | 122.0 | -22.1 | 142.2 |
| q-3 | 346.1 | 268.2 | 251.0 | -77.9 | 279.2 |
| q-big | 1693.4 | 1667.4 | 1510.8 | -26.0 | 1672.4 |
| q-float | 458.0 | 439.1 | 533.4 | -18.9 | 440.1 |
| q-marker | 280.1 | 214.2 | 196.0 | -65.9 | 219.1 |
| q-nonnum | 2542.7 | 2535.6 | 1497.7 | -7.1 | 2538.6 |
| l-1 / l-3 | 114.1 / 216.1 | 96.1 / 179.2 | 81.0 / 236.0 | -18.0 / -36.9 | 96.1 / 179.1 |
| l-big / l-float | 789.1 / 2790.1 | 624.2 / 2680.2 | 301.0 / 1641.5 | -164.9 / -109.9 | 624.1 / 2680.2 |
| l-marker / l-nonnum | 802.2 / 2792.1 | 678.2 / 2682.2 | 183.0 / 1641.4 | -124.0 / -109.9 | 678.1 / 2682.2 |
| times / times-3 | 119.2 / 242.2 | 115.1 / 234.1 | 151.0 / 309.0 | -4.1 / -8.1 | 116.1 / 236.2 |
| rem / mod | 251.2 / 259.8 | 232.1 / 238.9 | 120.0 / 130.0 | -19.1 / -20.9 | 232.2 / 238.8 |
| lss-float / max-float | 773.1 / 834.1 | 749.2 / 806.1 | 158.0 / 201.0 | -23.9 / -28.0 | 745.2 / 806.1 |
| abs / floor | 172.2 / 200.2 | 154.2 / 182.1 | 75.0 / 108.0 | -18.0 / -18.1 | 154.1 / 182.1 |

Every other native probe (41) is within 0.1 of the base (np-table2.md).
Every path of `/' and `logand' sent past the fixnums is under the base
and under 2e4c0099 but q-1 (+0.9: its arm a tail call to quo_one) and
l-3 (+0.1).  The check's other callers: lss-float 749.2 against
2e4c0099's 745.2 (+4.0, numeric_ordering's own count 151 to 155:
register assignment and one spill more in the comparisons' slow path,
whose source did not change, with the check's marker error a call now;
the base 143, the probe 23.9 under the base); `*', `%', `mod', `max',
`abs', `floor' the same as or lower than at 2e4c0099.

probes.sh (m2/probes/b465b.txt, h465b.txt): native-funcall 388.2 /
388.2, native-apply 388.1 / 388.1, native-mapcar 3000.6 / 3000.6,
mapcar-bc 33583.5 / 33596.8 (+13.3), interp-ignore 2956.9 / 2956.9,
lex-rec 44456.4 / 44418.4, dyn-rec 29582.3 / 29540.8, apply-11 1254.6
/ 1254.6, callint 1162339.2 / 1161955.3 (-383.9), callint-p 16096.9 /
16098.1 (+1.2), string-match 2561.6 / 2561.7, killall 33836.3 /
33817.8, replace-match 30271.2 / 30266.9, upcase-unibyte 6814.8 /
6814.8; startup 111,682,862 / 111,673,627 (lower).

mapcar-bc (calls neither subr), fn.py base against head
(scratch/r465/fn2/): PAD min +7.6, PAD 1000 +7.3.  Rising in both:
pdumper_load +4.9 / +0.8 (run once a process: run-to-run variation),
num-bigint's Rem +0.5 / +1.5 and Rem<u32> +0.4 / +1.0, the allocator
+0.2 / +1.1, and the obarray's lookup +0.8 / +0.8,
find_interned_in_buckets +0.6 / +0.6 and text_key +0.3 / +0.3.  The
last three, by callgrind's callers (scratch/r465/fn2/look): the same
number of lookups in base and head (symbol_value_cell's 7 in the
200-iteration run, 13 in the 600), dearer each at the head (the 600
run's 13 cost 2,402 against the base's 1,974, the same in three runs
of the head), on a path the round does not touch (no obarray,
interning or symbol code changed; each image is built by its binary).
Three runs of the head at 600 iterations differ by 2,256 instructions
in all (a randomly seeded HashMap among the probe's costs).  Not
settled as layout by the rule (functions of the binary rise in both
environments, though per lookup of an unchanged count): reported, not
fixed.

Text (size): base 13,603,365, 2e4c0099 13,614,701 (+11,336), head
13,613,113 (+9,748).  `quo' 1,421 bytes to 357, with quo_one 583,
quo_float 86, quo_without_arguments 223; arith_driver 2,445 to 2,181
(the check's marker error a call; the INTMAX_MIN test gone);
marker_position_error 237; the entries unchanged (`/' 93, `logand'
282), `bignum_logand' 790.

### 5.7's bound, at the final head

`logand': 112.2 against GNU's 147.0, under the bound (150.0) by 37.8.
`/': 174.1 against GNU's 158.0, the bound 161.0: 13.1 over.  By
function a call (callgrind, cg/h465b/native-quo): the entry
native_subr_1277 19, `quo' 30, arith_driver 69 (118), against GNU's
Fquo 26, arith_driver 55 and check_number_coerce_marker 11 twice (103);
the probe's loop the rest.  Left over GNU's, instruction by
instruction (GNU data.c Fquo 3315-3346, arith_driver 3215-3264,
check_number_coerce_marker 2682-2688):
- the entry's count test, `test; jle' (2): Fquo has none; `(/)' from
  native code crashes GNU (section 1).  Kept; a deviation by name:
  "`/''s entry tests its count".
- ACTIVE_CALL's load, `test', `je' (3) and the interpreter, two loads
  (2): 5.3's context floor (3 + 1) and one load more.
- the entry's call of `quo' and its Result (`push %rax', 4 register
  moves, `call', `ret', `mov; mov; test; jne', `pop': 12): LLVM keeps
  `quo' out of line (C3) and the inline hint is refused (decision 1).
  Removing it needs the hint: a deviation by name, "`quo' out of line
  in the entry of `/'".
- arith_driver: the fixnum's tag tested twice (`mov; and; cmp; jne',
  4: the check's NUMBERP arms join before FIXNUMP is tested again),
  three spills and a reload around the loop (4), LLVM's 64-to-32-bit
  division bypass (`mov; or; shr; je', 4, then `div' of 32 bits for
  GNU's `cqto; idiv'; the x86 backend's tuning of the generic target,
  removable only by a target flag, invention), the hoisted header
  constants (movabs, lea, a store: 3); against these GNU calls its
  check twice (call, frame, ret).  LLVM's code generation of GNU's
  form; not removable without inventing.
The INTMAX_MIN test of 2e4c0099's account is gone (C4, -3).

## Status at hand-back (33da8942 pushed to wip/r465)

Done, in order: 0afcf67b (Test: most-negative-fixnum / -1 / -1);
86482734 (Test: a bignum within intmax_t read in the loop); 9711247a
(Fquo's rare arms and marker_position's error out of line; `quo' still
not in line by LLVM's choice); 33da8942 (the division's invariant by
assert_unchecked).  The mutation evidence, two runs, in C2 and C5.
`logand' 112.2 (bound 150), `/' 174.1 (bound 161, 13.1 over; the
deviations named above).

Left:
1. mapcar-bc +13.3 over the base in probes.sh (fn.py +7.6 / +7.3):
   not shown to be layout by the rule; the obarray lookups above.
2. The landing side's decision on the deviations named in "5.7's
   bound": the entry's count test, `quo' out of line in its entry,
   LLVM's division bypass and register use.
3. Q0, `quo''s no-argument test, which no Lisp caller reaches and
   GNU's Fquo does not have (predates the round).

## Landing

- The review's findings: F1 and F2 fixed in 31b3360c and eca7f757, F3
  in 67a74c22, F4 by the reviewer's reconciliation in the entry's
  Cost.  The deviations of 5.7's bound recorded by name in the entry:
  "`/''s entry tests its count" and "`quo' out of line in the entry
  of `/'".
- A first gate on 31b3360c (r465b) failed the library test of the
  word-level harness, whose lists lacked the two new entries; fixed in
  c75a0092.  A gate on c75a0092 (r465c) was cut short by a container
  restart and run again (r465d).
- Gate r465d on c75a0092 (non-root, gate profile): 3,916 passed,
  0 failed, 2 ignored; cli 30, cli_parity 308, ert_runner 3,
  native_comp_identity 1, native_thread_continuations 18,
  package_lifecycle 5, runtime_ownership 7, runtime_forgotten_handle 1;
  doctests 9 and 18; harness 59.
- Audit against 63d65159 at c8948d45: no hard finding, 542 changed
  lines, tests +1, assertions +3/-1 (abi.rs's count, 53 to 51).
  Clippy clean on 31b3360c, rustfmt clean at each commit.
- Landed: 4518ad27 (handover entry), c8948d45 (the CI of round 464).
- CI dispatched on c8948d45: runs 51684752049 and 51684798989.
