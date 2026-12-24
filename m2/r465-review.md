# Round 465 review: D4 stage S15, `/' and `logand' in entries of their own

Reviewed 63d65159..33da8942 on wip/r465 (238ead58, 1a71e51e, 9a10920e, 2e4c0099, 0afcf67b,
86482734, 9711247a, 33da8942), read through `git show`/`git diff` only; nothing in
/home/user/emaxx-r465 edited, checked out or built.  GNU: /home/user/emacs (636f166c) under
`ulimit -v 3000000; timeout 60`.  Binaries: base bin/b465a (2de19547), head bin/h465b.  Scratch:
/home/user/emaxx-work/scratch/r465rev/ (guard/, extra/, gen/, cg/, gdb/, dis/, tools/).  Line
numbers: head (33da8942) for Emaxx, `G/data.c' for GNU.

The head binary is 33da8942's numeric code: its arith_driver (0x885 bytes, the log's 2,181) has
no INTMAX_MIN test, the Div arm being `test %rcx,%rcx; je' then LLVM's bypass and `cqto; idiv'
(0x7ccde0-0x7cce29), where the base has `movabs $0x8000000000000000,%rax; cmp %rax,%rbx; jne;
cmp $-1,%rbp; je' (0x7cc7f9-0x7cc80c); quo 357, quo_one 583, quo_float 86,
quo_without_arguments 223, bignum_logand 790, native_subr_1277 93, native_subr_1272 282 bytes,
as the log says.

Verdicts: 1 PASS, 2 FAIL (F3), 3 PASS, 4 PASS, 5 PASS, 6 FAIL (F4), 7 FAIL (F1, F2).
Every failure is of form, comment or account; no answer, signal, frame, quit point or
collection reach moves, and no crash, hang or data loss.

## 1. Scope: PASS

- No static, OnceLock, thread-local, cache, table, type or dispatch is added (`git diff
  63d65159..33da8942 -- src | grep '^+.*\(static \|OnceLock\|thread_local\|struct \|enum
  \|impl \)'`: nothing).  New items are functions: types.rs 2874 `Value::marker_ref' (MARKERP,
  as the existing `closure_ref', `char_table_ref'); numeric_time.rs 427
  `marker_position_error', 437 `number_or_marker_p_error'; numeric.rs 126 `bignum_to_intmax',
  237 `quo', 257 `quo_one', 273 `quo_float', 283 `quo_without_arguments', 293 `logand', 314
  `bignum_logand'; runtime.rs 3120 `direct_native_quo', 3148 `direct_native_logand'.
  `invoke_direct_subr' (3015) takes `impl FnOnce' where it took a `DirectPrimitive': the
  general entries instantiate it with the same fn-pointer type, the same code (the log's 41
  other native probes within 0.1 of the base).  The generator's two names use its existing
  selection (`indexed_native_target', tools/generate_native_subrs.rs 502-503).
- Hints, and whether each is needed: `number_or_marker_p_error' cold/never (needed: x465b,
  in line it framed the check, 0x48); `marker_position_error' cold/never (needed: x465i to
  x465j, it took `quo''s three-push 0x50 frame away); `quo_without_arguments' cold/never
  (needed: 2e4c0099's `quo' kept a frame for that error's allocations); `bignum_to_intmax'
  never (needed: x465b, in line the digits' copy spilled argnum and accum); `bignum_logand'
  never (needed: x465d/e, in line it framed the fixnum fold; one caller); the entries'
  `#[inline(always)]' (as every runtime entry inlined into its generated entry); `marker_ref'
  `#[inline(always)]' (as its siblings; not shown needed, harmless).  `quo_one' and
  `quo_float' never: NOT shown needed.  Their purpose (LLVM putting `quo' in line) was not
  reached, and no build isolates them from the marker error's split; q-1 pays the tail call
  (143.1 against 2e4c0099's 142.2, still 22.0 under the base's 165.1).  No hint on `quo' or
  `logand' (decision 1 kept).
- Spread: only the two subrs' path and the shared bodies (the check, make_int, arith_driver).
  The other callers answer as before (same arms, disjoint tests reordered, the same error
  objects, `Value::Integer' being make_int).  The check's callers: floatop_arith_driver,
  bignum_arith_driver, arith_driver, quo, direct_plus/minus/times (numeric.rs 1022, 1042, 1068),
  numeric_ordering (numeric_time.rs 2205-2206).  `%' and `mod' take remainder_argument, not the
  check, and reach only make_int.  make_int's other callers: alloc/symbols.rs (2),
  eval/variables.rs (1), modules/callbacks.rs (3), numeric.rs (13), numeric_time.rs (5).
  scratch/r465rev/extra/extra.el, 51 rows (`<', `>', `=', `<=', max, min, `+', `-', unary `-',
  `%', mod, abs, 1+, three-word `+', `*', `/', `logand', with markers, markers pointing
  nowhere, NaN, bignums, overflow, non-numbers), native, byte-compiled and interpreted: GNU,
  base and head byte-identical.
- Costs (instructions a unit, base / head): times 119.2 / 115.1, times-3 242.2 / 234.1, rem
  251.2 / 232.1, mod 259.8 / 238.9, lss-float 773.1 / 749.2, max-float 834.1 / 806.1, abs
  172.2 / 154.2, floor 200.2 / 182.1, minus-1 58.1 / 58.2, plus-3 176.1 / 176.1 (log, C6).
  Mine: byte-code `/' 137.7 / 137.7, byte-code `*' 134.7 / 134.7, byte-code `(< i 3.0)' 982.7 /
  958.6, byte-code `logand' 334.7 / 299.6, interpreted `/' 1864.0 / 1811.0
  (scratch/r465rev/np-*.txt).  No caller's probe is dearer than the base.
- numeric_ordering's 143 to 155: the rise is the round's, and paid for.  In the base it
  called check_number_coerce_marker twice out of line (36 a unit, the log's own files:
  cg/b465b/lss-float: numeric_ordering 143.0 + check_number_coerce_marker 36.0 = 179); at the
  head the check is in line twice (cg/h465b/lss-float: 155.0, no check symbol): 24 fewer, the
  probe's -23.9.  The 151 to 155 within the round is 9711247a's marker error, now a call.

## 2. The body: FAIL (F3)

- check_number_coerce_marker (numeric_time.rs 405-418) against G/data.c 2682-2688: MARKERP
  first (`marker_ref': VECTORLIKEP and PSEUDOVECTOR_TYPEP of PVEC_MARKER, `header_is' being
  `typep' of the size word, vectors.rs 215), the position as make_int (positions are fixnums);
  then NUMBERP as FIXNUMP || BIGNUMP || FLOATP (`fixnum()' tests `& 3 == 2', as `kind()''s
  `TAG_INT0 | 6' arm does); else CHECK_TYPE's `number-or-marker-p' with the value.  GNU's order,
  and the same answers.
- arith_driver (numeric.rs 138-200) against 3215-3267: FIXNUMP (val) (3225), the loop's
  `argnum == nargs' and make_int (3229-3230), check_number_coerce_marker (3231), the zero
  divisor (3248-3249), `accum /= next; continue' (3253), the break to the float or bignum
  driver (3265-3267).  All as GNU's except INTEGERP (3235): see F3.
- `quo' (237-251) against Fquo 3315-3346: the check of args[0] (3323), `nargs == 1' (3324,
  `quo_one' answering as 3325-3340: 0 signals arith-error, 1/n, 1.0/x, a bignum 0), the FLOATP
  scan from argnum 2 on the raw words (3343-3345, `quo_float': XFLOATINT of the coerced first,
  floatop_arith_driver from 0), else arith_driver (3346).  Same, plus the no-argument test
  (recorded outside).
- `logand' against Flogand 3459-3468: not GNU's structure.  GNU coerces args[0] with
  check_integer_coerce_marker (3467) and runs arith_driver's Alogand loop.  That loop coerces
  each later argument with check_number_coerce_marker and stays in the machine integer through
  markers and bignums within intmax_t (integer_to_intmax, 3235).  It leaves only for a float
  (float_arith_driver: `integer-or-marker-p', the float as datum) or a bignum past intmax_t
  (bignum_arith_driver).  Emaxx folds raw words by tag and leaves at the first word that is
  no fixnum, a marker or a small bignum included, for a BigInt fold (`bignum_logand').  The
  shape is pre-existing: the base's arm had `fold_fixnums' (all fixnums) and then a BigInt fold
  of every argument from -1.  The round starts the BigInt fold from IACCUM at the break
  (cheaper: l-big 789.2 to 624.2, l-marker 802.2 to 678.2, l-float 2790.1 to 2680.2; mine
  q-marker 280.2 to 214.1, l-big 789.2 to 624.2).
  It answers as Alogand in every case, by analysis and by rows:
  - fixnums before the break cannot signal and need no coercion, so the first signal is at
    the same argument;
  - argnum 0 is coerced by `logical_operand(.., true)', check_integer_coerce_marker's
    `integer-or-marker-p' (rows 95, 96, 108 `(logand 1.5 3)', 110 `(logand x 3)');
  - later arguments: a float gives `integer-or-marker-p' with the float (rows 109, 117, 119),
    anything else `number-or-marker-p' (111, 112, 118, 120), a marker its position (104, 105, 116;
    extra rows `(logand -1 2^62 m)', `(logand m m 2^70)'), a marker pointing nowhere marker.c's
    error (94, 106, 107, 121);
  - AND is exact and associative, so the value is the same, and make_integer's integer-width
    test cannot fire on a result within intmax_t;
  - `(logand big)' returns the object itself in both (extra: `(eq zz-big (logand zz-big))' t).
  The comments say otherwise about GNU (F2).
- `assert_unchecked(accum >= MOST_NEGATIVE_FIXNUM)' (numeric.rs 183): its contract holds on
  every path.  The only Div caller is `quo' (250; Add, Sub and Mult at 1026, 1050, 1072).
  CODE is a by-value parameter, so in a division only the Div arm stores ACCUM.  ACCUM starts
  as VAL's fixnum, in [-2^61, 2^61-1].  Each store is a truncated quotient by NEXT != 0
  (fixnum or intmax_t), with |q| <= |accum|, so ACCUM stays in [-2^61, 2^61] and never
  reaches INTMAX_MIN.  No other arm feeds the loop.  The gate profile checks it at run time,
  and the AU mutation (+1) aborts on `(/ most-negative-fixnum -1)', so the rows reach its edge.

F3.  arith_driver's INTEGERP is folded into the out-of-line bignum_to_intmax.
- What is wrong: G/data.c 3235 tests `INTEGERP (val) && integer_to_intmax (val, &next)'.
  INTEGERP (FIXNUMP || BIGNUMP) is in line, and bignum.c's bignum_to_intmax is called only
  for a bignum.  Emaxx (numeric.rs 155-163, 126-131) calls `bignum_to_intmax' for every NEXT
  that is no fixnum and tests the bignum inside it (`_ => None', the A4 mutation's arm).  A
  float operand of `/', `+', `-' or `*' past the first thus pays a call and 7 instructions
  (cg/h465b/q-float: bignum_to_intmax 7.0 a unit).  GNU breaks there in line (a tag test).
  The base broke in line too (`kind()''s `_ => break').  Not dearer than the base overall
  (q-float 458.0 to 439.1), but dearer than GNU's form on that path.  The comment at 155 calls
  the code "INTEGERP and integer_to_intmax", which it is not.
- Smallest correction: test BIGNUMP in line before the call, `None if val.is_bignum() =>
  match bignum_to_intmax(val) {..}, None => break', with bignum_to_intmax given only a
  bignum, as bignum.c's.  LLVM can merge it with the in-line check's BIGNUMP test.  Measure
  q-float and native-quo.  If a measured path gets dearer, record the folded test as a
  deviation by name.

## 3. The entries: PASS

- `direct_native_quo' (3120): a count >= 1 makes a slice and calls `quo' through
  `invoke_direct_subr' (ACTIVE_CALL test, the interpreter, the error through
  `remember_active_helper_error'); any other count goes to `invoke_subr_many'.  No vector
  test: checked every caller passing count >= 1.
  - backend.rs `call_ref' (1298) passes `lvalue_address' of a frame slot (1311-1334) or a
    local array's element 0 (1338-1366); `named_call_ref' (1262) passes the address.
  - comp.c's emit_limple_call_ref is the same shape.
  - The Rust callers: `call_word_target' (207) with `NativeArgs::of' (a slice) or
    `direct_native_funcall''s words (4362: native code's own pair, count >= 1, split past the
    function).
  - Tests: `call_many_entry' (11746) passes null only for count 0 (`if count == 0') or -1;
    the min/max and `<' tests (19037, 21242) pass arrays.
  - Count 0 (native `(/)', or a funcall of `/' with nothing) goes to `invoke_subr_many':
    funcall_subr's `(wrong-number-of-arguments #<subr /> 0)' (guard's `zero' row; harness Q1a).
- `direct_native_logand' (3148): count >= 0 with a non-null vector; else `invoke_subr_many',
  which takes 0 with null as `&[]' (6443-6450).  Sound for every count and vector.
- Error exit: both entries end in `mov %rax,%rdi; call remember_active_helper_error; xor
  %eax,%eax; pop; ret' (native_subr_1277 0xb883cc, native_subr_1272 0xb88189), as the general
  entry.  The body has returned and dropped its locals; the closures capture nothing;
  `remember_active_helper_error' returns normally (3182-3185).  Nothing droppable is held.
- Tables, rebuilt as rounds 459 and 463's reviewers did (scratch/r465rev/gen/): the head
  generator built with `rustc --edition 2024 -O' (1.100.0) and run on /home/user/emacs/src and
  src/emacs under the limits, then `rustfmt --edition 2024': `cmp' with the committed Linux
  table, identical.  `--reemit' of the base Darwin table, rustfmt'd: identical to the head
  Darwin table.  Re-emitting either head table is a fixed point.  The diff from the base is
  two lines each (Linux 20384, 20433; Darwin 20194, 20243).
- abi.rs: `call_many_subr(' 53 to 51 and `call_fixed_subr(' 1286 / 1276 in the tables match
  934; OWN_PATHS 50 with both names (797, 846-847).  anti_cheat.rs 862-871: data.c:Fquo and
  data.c:Flogand with `many_entries_answer_as_invoke_subr' (it exists, runtime.rs 11797).  The
  names are in the scanned span (generator 411 `direct_native_target' .. 559
  `read_min_arg_constants'; anti_cheat 996-999).  Not re-run by me (no cargo; the gate is
  running).

## 4. Behaviour: PASS

- 1a71e51e: same arms, same error objects (`number_or_marker_p_error' builds what the arm
  built; `marker_position_error' is `marker_points_nowhere()'); make_int's values unchanged;
  the bignum read (`to_i64' of the deref'd BigInt, no copy) gives the same i64.  No frame,
  quit point or allocation moves.
- 2e4c0099: the entries call the same function the arms call.  The error is remembered and
  raised by native code after the entry returns, as from the general entry, so the backtrace
  and debugger entry are unchanged.  Guard frames rows: GNU's, base's and head's identical
  for native callers with and without a handler, byte code, eval, funcall, apply and mapcar.
- A declined call (count below the minimum, null for `logand') goes to `invoke_subr_many' as
  before.  A null vector with count >= 1 for `/' gave the base's ICE error and is now
  undefined behaviour, but no caller passes one (3).
- 9711247a: each helper is the moved code; answers identical (guard).
- 33da8942: no answer can change (contract above).
- Collection's reach: the arguments stay the native caller's words, and the bodies' locals are
  of the same kinds; the guard under EMAXX_GC_VERIFY=1 on the head release matches GNU.
- No quit point in either path, before or after (GNU's have none).
- Keeping `/''s count test is right.  It is the general entry's existing minimum test, kept
  (2 instructions: `test %rdi,%rdi; jle').  Without it a negative count makes a slice of
  `usize::MAX/8' words (undefined behaviour; Q1 shows the gate's precondition abort), and 0
  answers `quo''s own `(wrong-number-of-arguments / 0)' instead of funcall_subr's `#<subr />'
  (Q1a).  GNU's alternative is reading a word not passed (a crash).  The landing side records
  it by name.

## 5. The guards: PASS

- cli_parity `native_byte_compiled_and_interpreted_quo_times_and_logand_answer_as_their_defuns':
  140 lines over 8 callers (each asserted native, byte code or interpreted), plus the frame
  rows; it checks what its name says.  Its expected output is GNU's at run time
  (`assert_same').
- Run by me (scratch/r465rev/guard/): GNU, base and head byte-identical (140 lines, status 0);
  the head again under EMAXX_GC_VERIFY=1, identical; plus the 51 extra rows of section 1.
- 9a10920e's harness rows compare the entry with `primitives::call' (the S0 harness's
  design); GNU's side is cli_parity's.
- Mutation table (log C5), checked against scratch/r465/mutate3.py and its outputs
  (scratch/r465/mut2/*.out via cmp.py; h-*.log):
  - each exclusion the round's code makes has a failing row: C1-C4, A1, A3, A4, A5, AU, Z1,
    Z2, Q2, Q3, L3, L4b, and Q1, Q1a, L1, L2 in the harness;
  - the four with none: A2 and L4a (removal exact), L5 (Flogand's form) and Q0 (unreachable:
    dispatch.rs 534 and 578 test the minimum first, and the arity-checked callers check it
    before; predates the round);
  - the loop's FIXNUMP of NEXT is a fast path like A2, also with no possible row;
  - the outputs match the table.
- No test or code path hands work to GNU's binary at run time.  cli_parity runs it as the
  oracle; the generator runs `nm' on it at generation time.
- Process note: the mutation runners (mut2/run1.sh, run-row.sh) ran GNU's binary under
  `timeout 300', not common465's 60 (GNU took 1 s).

## 6. Cost claims: FAIL (F4)

- Spot-check (scratch/r465rev/run.sh, keep.py, minimal environment, 100,000/300,000), base /
  head / GNU: native-quo 232.1 / 174.2 / 158.0; native-logand 150.1 / 112.2 / 147.0; q-1 165.1
  / 143.1; q-marker 280.2 / 214.1; l-big 789.2 / 624.2.  The log's figures stand.
- Startup (`-Q --batch --eval nil', minimal environment, twice each): base 111,693,657 and
  111,696,006; head 111,684,843 and 111,684,241.  Not above the base.
- `/' over GNU, by function a call (instruction-level, cg/h465b/native-quo, cg/gnu/native-quo):
  - Emaxx: native_subr_1277 19, quo 30, arith_driver 69, total 118;
  - GNU: Fquo 26, check_number_coerce_marker 11 twice, arith_driver 55, total 103;
  - +15, plus `<''s driver +1 (27 against Flss's 26): 16.2 = 174.2 - 158.0.
  - The entry, 19: count test 2; ACTIVE_CALL `mov %fs:..; test; je' 3; interpreter `mov
    (%rcx),%rcx; mov (%rcx),%rdi' 2; `push %rax'/`pop %rcx' 2; argument moves 4; `call' 1;
    Result `mov; mov; test $1,%cl; jne' 4; `ret' 1.
  - quo against Fquo plus its check, 30 against 37 (-7):
    - frame: 3 pushes and 3 pops against endbr64, 4 pushes, two saving moves, sub/add and 4
      pops (13), -7;
    - the no-argument `test %rdx,%rdx; je', +2;
    - the check in line (MARKERP's tag 4, FIXNUMP 4) against the call, 11 and a move, -5;
    - the float scan with an executed `nopl' (0xb33499, loop alignment), +1;
    - the tail call's moves and an executed `nopl' (0xb334dc, before the 32-byte-aligned
      `jmp'), +2.
  - arith_driver against GNU's plus its second check, 69 against 66 (+3):
    - setup +7: the vector and interpreter spills (0x40, 0x18), the header mask `movabs; lea'
      and its store at 0x8, an extra `mov %r13,%rbp', the rotated loop's entry `jmp';
    - loop -5: the in-line check 8, FIXNUMP again 4, LLVM's bypass `mov; or; shr; je' and
      `div %ecx', against GNU's call, its 11 and a 7-instruction switch;
    - exit +1: the Result's `xor %eax,%eax' and a `jmp' to the epilogue, against `mov
      %rdx,%rax'.
- The "irremovable" items hold without invention:
  - the count test (section 4);
  - `quo' out of line (decision 1; `#[inline]' did not inline it in x465e).  In line, LLVM
    could also sink the interpreter loads, as `logand''s entry does;
  - LLVM's 32-bit bypass: a target tuning, removable only by a target flag or asm;
  - the spills: register pressure.  The interpreter's spill is 1.3 item 1's parameter.
  The account itself is incomplete (F4).
- mapcar-bc, settled: placement, not the round's.  Instruction-level callgrind of base and
  head at 200 and 600 (cg/*/mapcar-bc; my run +6.3).
  - The obarray functions rise because of more walks, not padding and not longer chains:
    find_interned_in_buckets is called 1301 / 1301 times at the base (200 / 600), 1303 / 1306
    at the head, at about 60 instructions a call in both (77,815 / 1301 = 59.8; 78,240 / 1306
    = 59.9).
  - Which walks: collect_active's `symbol_value_cell' lookup of "gc-cons-percentage", the
    second of its two (call site 0x832372), once a collection.  It costs 1,314 at 600 at the
    head against 886 at the base.  A call that misses the address cache costs 382, one that
    hits 168: at the head two of the three later calls miss.
  - gdb on find_interned_in_buckets (scratch/r465rev/gdb/): at the head the literal
    "gc-cons-percentage" (0x2c442f, 18) and the literal "read" (0x27e710, 4) both map to slot
    1758 of `AddressNames' (types/symbols.rs 34-63, 4096 direct-mapped slots keyed by a
    literal's address).  They evict each other: the misses at 1287-1301 alternate between
    them, and each misses four times in the run against twice at the base.  At the base they
    sit in slots 2189 and 2392 (0x2c453f, 0x27e938).
  - The round touches no obarray or symbol code.  Its text growth moved the literals'
    addresses.  fn.py's two environments cannot separate this: PAD moves the stack, not
    .rodata, so the functions rise in both.
  - The rest is once-a-process variation divided by 400: bigint_gcd's Euclid steps on clock
    values (16 / 23 `rem' calls at the head, 19 / 19 at the base), pdumper_load, and the
    RandomState HashMap's inserts.  The log's "the same count of lookups, each dearer" is
    inexact: the count of obarray walks differs.

F4.  C6's account of `/''s 13.1 over the bound is not instruction by instruction.
- What is wrong: it lists 34 instructions, then "against these GNU calls its check twice".
  It counts the constant's store `mov %rax,0x8(%rsp)' twice (in "three spills and a reload"
  and in "movabs, lea, a store").  It omits instructions `/' executes beyond GNU's: `quo''s
  no-argument test (2), two executed padding nops in `quo' (0xb33499, 0xb334dc),
  arith_driver's loop-entry `jmp', its epilogue `jmp', the Result's `xor' and the extra
  `mov %r13,%rbp'.  The landing side is asked to record deviations by name against this list.
- Smallest correction: replace the list with the reconciliation above (entry 19; quo -7
  against Fquo and its check; arith_driver +3 against GNU's and its check; `<' +1), naming
  the omitted items, the executed padding among them.

## 7. Other: FAIL (F1, F2)

F1.  Two comments say `/''s entry calls its body in line; it calls `quo' out of line.
- What is wrong: runtime.rs 3011-3013 (`invoke_direct_subr': "the function an entry of its
  own calls in line (`direct_native_quo')") and 11787-11788 (the harness: "one of its own that
  calls its body in line (`/', `logand')").  The head's native_subr_1277 calls `quo' (`call
  b33380' at 0xb883a6), as the landing side decided and 2e4c0099's message says.  The log's
  "The entries' comments say only what holds either way" does not hold for these two
  (`direct_native_quo''s own "which the compiler may put in line" does).
- Smallest correction: "the function an entry of its own calls (`direct_native_quo')" and
  "one of its own that calls its body (`/' out of line, `logand' in line)".

F2.  `logand''s comments misstate GNU's arith_driver.
- What is wrong: numeric.rs 287-292 says "then arith_driver's fold for Alogand, `accum &=
  next' in a machine integer while each argument is a fixnum".  307-313 says
  "bignum_arith_driver's Alogand ... from ARGNUM, the first that is no fixnum ... as
  bignum_arith_driver starts", and 2e4c0099's message says "`logand''s fold runs as
  arith_driver's Alogand loop".  GNU's loop (3225-3263) goes on in the machine integer through
  markers (coerced, 3231) and bignums within intmax_t (3235).  bignum_arith_driver starts at
  the first value past intmax_t, never at a marker or a small bignum.  The fixnum-only fold is
  the base's `fold_fixnums' shape (section 2).
- Smallest correction: say that the fold is the fixnum-only fold kept from the base arm.  It
  leaves for the BigInt fold at the first word that is no fixnum, where arith_driver goes on
  through markers and bignums within intmax_t.  The answers are the same (a deviation of
  form, pre-existing).

Nits, no finding:
- numeric.rs 172 cites data.c's invariant as "(3248-3250)"; the quoted text is at 3250-3252
  (the arm is 3247-3254).
- 9a10920e's message says its rows pass "at the base"; the log says they ran on 1a71e51e.

Other comments checked and right:
- `direct_native_quo''s caller claim (section 3);
- `direct_native_logand''s null account;
- `quo_one', `quo_float', `bignum_to_intmax''s "out of line, as bignum.c's is",
  `number_or_marker_p_error' (wrong_type_argument), `marker_position_error' (marker.c's
  error);
- the SAFETY account;
- normalize_integer_value's make_int;
- the guard's comment on GNU's `(/)' crash and the frames.

## Outside the round

- `AddressNames' (types/symbols.rs 34), a direct-mapped cache keyed by literal addresses that
  GNU has not: its slot collisions move with any change to .rodata and make probes rise or
  fall by placement (mapcar-bc here); the PAD test cannot detect it.
- `logand' takes markers and bignums within intmax_t through a BigInt fold where GNU's
  arith_driver keeps them in the machine integer (l-marker 678.2 against GNU's 183.0, l-big
  624.2 against 301.0): the base's shape, cheaper than the base.
- numeric.rs 1282-1287: `logical_operand''s doc paragraph sits above `single_logical_operand''s
  (two doc comments stacked), pre-existing.

## Re-check (67a74c22, 31b3360c; release bin/h465c, build.log 67a74c22, dirty 0)

Read through `git diff 33da8942 67a74c22' and `git diff 67a74c22 31b3360c'; nothing run with
cargo; one valgrind at a time.

1. F3: fixed, as GNU's form.
- numeric.rs 158-164 at 67a74c22 (the guarded arm at 160): `match val.fixnum() { Some(n) =>
  n, None if val.is_bignum() => match bignum_to_intmax(val) {..}, None => break }'.  That is
  G/data.c 3235's `INTEGERP (val) && integer_to_intmax (val, &next)': FIXNUMP and BIGNUMP
  by the tag in line, and bignum.c's bignum_to_intmax called for a bignum only.
- No answer moves.  Before, a float (the only other kind a coerced value can be) broke
  through bignum_to_intmax's `None'; now it breaks in line.
- Guard program on h465c (scratch/r465rev/guard/headc, headc-gc): byte-identical to GNU's,
  plain and under EMAXX_GC_VERIFY=1.  The 51 extra rows (extra/headc): identical to GNU's.
- q-float 439.1 to 430.1: bignum_to_intmax's 7 a unit gone, arith_driver's call 2.
- Nit: bignum_to_intmax's `_ => None' arm (126-131) is now unreachable; its doc says "VALUE,
  a bignum".

2. F1 fixed; F2 fixed except one parenthetical, and that error was mine.
- F1: runtime.rs 3011-3013 and 11787-11788 now say "calls" and "calls its arm's function".
  True.
- F2: `logand''s doc (numeric.rs 289-296) states both folds correctly for later arguments.
  `bignum_logand''s (311-316) says "(bignum_arith_driver starts at the first value past
  intmax_t)".
  That is wrong for the first argument: arith_driver enters its machine-integer loop only for
  a fixnum VAL (3225), so a first bignum, even one within intmax_t, goes straight to
  bignum_arith_driver at argnum 0 (3265-3267).  The wording comes from my F2 text ("never at
  ... a small bignum"), which was wrong on this point.  Correction: "at a later value past
  intmax_t, or at the first argument when that is a bignum".
- The 3250-3252 nit: fixed.
- Nit: numeric.rs 315 is 97 columns, not re-wrapped.

3. The +1 on the fixnum path is register assignment, not padding, and not an instruction of
   the change.  Keeping GNU's form is right.
- Instruction-level, scratch/r465/cg/h465b and cg/h465c native-quo:
  - native_subr_1277 19 and quo 30 are unchanged, instruction for instruction (quo moved by
    0x40);
  - arith_driver 69 to 70, no executed nop on this path in either build (the `cs' bytes are
    prefixes on executed instructions, not extra instructions).
- Setup, h465b against h465c (+1):
  - h465b: `mov %rdx,0x40(%rsp)' (the vector spilled straight from its argument register),
    `movzbl %sil,%r15d' (CODE into its home);
  - h465c: `mov %rdx,%r14' (the vector into a home), `movzbl %sil,%ecx', `mov
    %rcx,0x8(%rsp)' (CODE zero-extended, then spilled).
- Loop (0): h465b reloads the vector (`mov 0x40(%rsp),%rax' before `mov
  (%rax,%r12,8),%r13'); h465c loads straight from r14 and reloads CODE instead (`cs cs cs cs
  mov 0x8(%rsp),%rax' before `jmp *0x265468(,%rax,8)').
- So LLVM spills a different one of the eight values live across the loop's calls, and the
  one spilled now needs its zero-extension before the store.  The new in-line BIGNUMP test
  runs only for a NEXT that is no fixnum.
- The same choice gives q-3 +1 (setup only; the reload swap is neutral) and q-marker +1.
  q-big gets +2 in the in-line bignum fold:
  - the CODE spill +1;
  - an extra `jmp 7cd0ce' (block layout) +1;
  - an executed `nop' at 0x7cd0df before the 32-byte-aligned `cmp; jne' +1;
  - one vector reload fewer -1.
- None of these probes is dearer than the base.
- Keep GNU's form.  The folded test was 9 dearer on every float operand and so not strictly
  superior.  The +1 is an allocator choice any edit to the function can make or undo, and no
  source change in GNU's form removes it without a hint.  The handover names it as register
  assignment.

4. `/' at h465c: 175.2 against GNU's 158.0, the bound 161.0: 14.2 over.
   Per call (cg/h465c/native-quo, my cg/gnu/native-quo):
   - Emaxx: entry 19, quo 30, arith_driver 70, total 119;
   - GNU: Fquo 26, check_number_coerce_marker 11 twice, arith_driver 55, total 103;
   - `/' +16, `<''s driver +1 (27 against Flss 26): 17 (17.2 measured).
   The handover's list follows: on each side, instructions with no counterpart on the other.
   They give 44 - 28 = 16.

   Emaxx's 44:
   - The entry, 19:
     - the count test `test %rdi,%rdi; jle', 2: the deviation "`/''s entry tests its count";
     - ACTIVE_CALL's `mov %fs:..; test; je', 3: the context floor (5.3, 5.7's 3);
     - the interpreter, `mov (%rcx),%rcx; mov (%rcx),%rdi', 2: the floor's 1 and one load more.
       In line the second sinks to the rare paths, as in `logand''s entry;
     - `quo' called out of line, 12: `push %rax'/`pop %rcx' 2, argument moves 4, `call' 1,
       the Result's `mov; mov; test; jne' 4, the entry's `ret' 1.  The deviation "`quo' out
       of line in the entry of `/'" (decision 1).
   - quo, 7:
     - the no-argument `test %rdx,%rdx; je', 2 (Q0, pre-existing, redundant after the entry's
       test);
     - the tag tests' `mov; and; cmp; jcc' form, 1 more than GCC's `lea; and; jcc', for
       MARKERP and FIXNUMP, 2: LLVM's code generation;
     - executed padding `nopl', 2: 0xb334d9 (loop alignment), 0xb3351c (before the
       32-byte-aligned `jmp');
     - one argument move more in the tail call, 1: register assignment.
   - arith_driver, 18:
     - setup 8: the CODE spill 1 (this round's +1, register assignment); the interpreter's
       spill 1 (1.3 item 1's parameter); the header mask constants hoisted, `movabs; lea;
       mov %rax,(%rsp)', 3 (LLVM's hoisting of the in-line check's constants); a second copy
       of VAL, `mov %r13,%rbp', 1; FIXNUMP (val) in the 4-instruction form, 1; the rotated
       loop's entry `jmp', 1;
     - loop 8: the in-line check's tag-test form, 2; the CODE reload, 1; LLVM's 64-to-32-bit
       division bypass `mov; or; shr; je', 4 (`div %ecx' pairs with `idiv'); the back
       `jmp', 1;
     - exit 2: the Result's Ok tag `xor %eax,%eax', 1; the `jmp' to the shared epilogue, 1.

   GNU's 28:
   - Fquo, 14: `endbr64', a fourth push and pop (2), `sub/add $8' (2), the two moves saving
     nargs and args (2), and check_number_coerce_marker out of line for args[0]: `call', its
     `sub/add', `ret', its two moves and the result's move (7).
   - arith_driver, 14:
     - the second check out of line: `call', `sub/add', `ret', two moves (6);
     - the switch's bound test and table address `cmp; ja; lea; mov; movslq; add' (6);
     - the post-check FIXNUMP's fifth instruction (1);
     - the exit's `mov %rdx,%rax' (1).

   Not an excess, contrary to the log's C6 account and my section 6: "the fixnum's tag tested
   twice".  GNU tests it twice as well, once in check_number_coerce_marker (`lea -2; and 3;
   je') and again for INTEGERP after it (`lea -0x2(%rax),%ebx; ...; and; je', 3235); the two
   pair one for one.  Over the bound the residue is:
   - the two named deviations (the count test 2; `quo' out of line 12, plus the interpreter's
     second load 1 and Q0's test 2, which would fold in line);
   - LLVM's code generation, net of GNU's out-of-line calls and switch: the bypass 4, the
     spills and reloads, the hoisted constants, the tag-test form, the jumps and the Result
     tag;
   - two executed padding nops.

5. Startup on h465c: above the base by placement and seeding, not by the round's code.
- My runs (`-Q --batch --eval nil', minimal environment, callgrind `--dump-instr=yes',
  scratch/r465rev/sti-*/):
  - base 111,690,116 and 111,691,082;
  - h465c 111,693,504 and 111,693,984 (+3,145 mean);
  - h465b 111,679,042 and 111,682,529 (-9,814).
  h465b and h465c differ in code only in arith_driver's loop, which startup barely runs.
- By function, h465c - base (means), each checked instruction by instruction:
  - standard_hash_entry +2,828.  The same code (0x285 bytes, the same offsets) and the same
    11,997 calls (the face functions' eq-table lookups).  The bucket-chain loop (+0x90..0xc4)
    runs 13,092 times against 13,003, and the next-entry block (+0xca..0x1e9) 1,381 against
    1,292: 89 steps more of a longer walk.
    - The keys are heap symbols hashed by their word (hashfn_eq_bare, sxhash.rs 61: XHASH,
      as GNU's hashfn_eq), the cell's offset from LISPSYM.  LISPSYM sits at 0xf40000 in the
      base, 0xf425c0 in h465b and 0xf42600 in h465c.
    - At h465b the same lookups take 1,119 steps (5,506 under the base).  From h465b to
      h465c, with no change to this code, they take 262 more (+8,334).
    - Address-keyed placement, in GNU's own form of eq hashing.
  - install_symbol +1,694.  The same 1,130 calls and instructions, plus executed padding: per
    call `nopl' and `xchg %ax,%ax' (and `nopw' 564 times) where the base executes one `nop'
    (+1,130 +1,130 +564 -1,130).  The function moved (0xbafaa0 to 0xbb1420) and its branch
    padding moved with it; image_install.rs is untouched.
  - eval_buffer_impl +609, assoc_string +56,796 and lists' lifted'2 -57,525: one LLVM split
    of a function the base had whole (62,970 against 5,445 + 56,796 + 609), net -120.
  - pdumper_load +594.  The same code; the only instructions whose counts differ (62) are a
    hashbrown probe loop over symbol addresses (it subtracts LISPSYM, `mov
    $0xf42600,%r15d').  They differ by -114 and +124 between two runs of one binary:
    seeded or address-keyed probing.
  - memcmp +284.  The same call counts.  The RandomState HashMap's own memcmp calls vary
    between runs (10 and 4 in two base runs), and DispatchModule::call's 194 calls cost +251
    (the compared literals' addresses).
  - The RandomState HashMap's inserts vary by about 1,000 between runs of one binary.
  - Lower: hash_table_lookup -504, symbol_value_key -360, BigInt rem -365 and -255 (clock
    values), and the round's own code.
- The AddressNames cache plays no part at startup: find_interned_in_buckets is 75,435 in all
  three builds.
- Verdict: the rise is placement and seeding.  It is accepted by round 464's precedent, not
  by the rule's letter.  The same round's h465b was 9,814 under the base through the same
  functions in the other direction.
