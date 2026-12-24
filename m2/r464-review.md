# Round 464 review: D4 stage S16, Fapply's own work

Commits 198f4121..df0bc32c on wip/r464 (d42214c7, d60ac97c A, 23dc0c26 B,
2de19547 C, df0bc32c).  Binaries: base /home/user/emaxx-work/bin/b464a
(cd04ec69; `git diff cd04ec69 198f4121 -- src` is one doc comment in
window.rs), head /home/user/emaxx-work/bin/h464a (build.log: 2de19547, clean
tree).  Line numbers are the head's (runtime.rs =
src/lisp/native_comp/runtime.rs).
Scratch: /home/user/emaxx-work/scratch/r464rev/.  No build, no test run, no
edit of the worktree.

Verdicts: 1 PASS, 2 PASS, 3 PASS, 4 PASS, 5 PASS, 6 PASS, 7 PASS, 8 PASS,
9 FAIL (F1-F3, comments only).

## 1. Scope -- PASS

- `git diff 198f4121..df0bc32c -- src` touches runtime.rs alone; a grep of
  its +/- lines for `#[`, static, OnceLock, thread_local, struct, enum, impl,
  type finds none (three comment lines with "static").  No attribute: the
  `#[inline(always)]' on `apply_padded_count' is the base's.  No new dispatch:
  B's three arms (not a SUBRP / static subr / allocated subr) are the base's
  `builtin_ref' and `native_function_ref' (types.rs 2817-2828, 2930-2942)
  with the header read once, as `plain_native_funcall' (runtime.rs 4720-4765).
- `apply_padded_count' has one caller (runtime.rs 5145).  `NativeWords::take'
  is unchanged (its three callers 5156, 5284, the test at 21235 are as in the
  base).  `native_proper_list_length' has three callers: 5132 (Fapply's
  list_length), 5264 (Fmapcar's `XFIXNAT (Flength (sequence))', Flength's
  list_length for a cons) and 5744 (native `length', Flength's list_length,
  fns.c 146).  GNU's list_length is `intptr_t i = 0; FOR_EACH_TAIL (list)
  i++;' (fns.c 118-125): A's `length += 1' is GNU's form for all three.
- C is inside `direct_native_apply' (4343-4362), Fapply's entry alone.

## 2. A, the count -- PASS

- Release asm, base b8cd6b: `cmp $0xffffffffffffffff,%rbx; je'; head
  b8d68b goes straight to `mov 0x5(%r15),%r15' (the cdr).  Nothing else in the
  function moved (objdump of both, 0x90 bytes).
- Overflow: every step visits a cons; a cons is 16 bytes (types.rs 1184
  asserts it, `NativeCons = ConsCell'), so at most 2^60 distinct cells exist on
  x86_64/aarch64.  A proper or dotted list is counted at most once per cell.
  For a cycle (tail length mu, period lambda) Brent's teleport detects it
  within about 2*max(mu, lambda) + lambda <= 3 * 2^60 < 2^64 steps.  So
  usize::MAX cannot be reached; the gate's overflow-checks (Cargo.toml 104-107)
  keep the claim checked there.  The log states the cell size and "a cycle
  ends the walk at the tortoise" without the step bound; the bound holds.
- Walk against lisp.h 5905-5913: init {tortoise = tail, max 2, n 0, q 2};
  body `i++' before the step; `--q != 0 || (maybe_quit, 0 < --n) || (q = n =
  max <<= 1, n >>= USHRT_WIDTH, tortoise = tail, false)' then `BASE_EQ (tail,
  tortoise)'.  runtime.rs 5767-5803: `remaining_low' (u16) is q,
  `remaining_high' n, `maximum' max, the quit check (`quit_check_clear', then
  `runtime_maybe_quit') sits where maybe_quit does, the compare only when the
  first clause held.  Identical, and untouched by A apart from the count.
- Signals: the Ok(None) paths are unchanged; each caller still declines to
  its subr's own entry.  Rows 252-268 of the guard (dotted, non-list,
  circular, from six callers) print GNU's data on the head (see 7).

## 3. B, the cell -- PASS

- GNU, eval.c 2728-2735: `if (SYMBOLP (fun) && !NILP (fun) && (fun =
  XSYMBOL (fun)->u.s.function, SYMBOLP (fun))) { fun = indirect_function
  (fun); if (NILP (fun)) fun = args[0]; }', then SUBRP and the arity
  (2737-2747); indirect_function, data.c 2517-2522, follows while `SYMBOLP
  (object) && !NILP (object)'.
- Base: `lookup_function_symbol' (bindings.rs 874-886) reads
  `raw_function_binding_symbol' = `globals.function' (symbol_cells.rs
  193-196: the cell, None for nil; `_env' unused, bindings.rs 863-869, no cfg
  anywhere, no feature in Cargo.toml) and answers `Ok(binding)' when
  `binding.symbol_cell()' is None (any word without the symbol tag, and t 48,
  the unbound marker 96, both < 0x80, types.rs 1751-1753, 2739-2748), else the
  `#[inline(never)]' chain (nil -> VoidFunction -> FUN by `unwrap_or').
- Head (5186-5225): cell read in line; a symbol-tagged cell (nil, t, unbound,
  a symbol cell) takes the same `lookup_function_symbol' call; any other cell
  is taken as is, which is exactly the base's first arm.  Case by case
  (base = head, both by construction): nil cell -> FUN; t cell -> t (no
  padding); unbound -> itself; alias chain -> the same chain walk; cell holding
  5, a vector, a record or a positioned symbol -> the cell, `is_subr' false,
  COUNT; autoload cons -> the cons, COUNT (as GNU: not SUBRP); FUN nil, t or a
  positioned symbol -> `symbol_cell' None, FUN, COUNT.  The differences from
  GNU (which follows t and takes a positioned symbol as SYMBOLP) are the
  base's and recorded.  edge1.el run by me (scratch/r464rev/edge): base and
  head print the same (cmp); GNU differs on the t and positioned rows.
- The cell is global (`symbol.cell().function'), not per environment or
  thread, so reading it outside the lookup is right for any environment.
- Header tests: `vectorlike_header' (types.rs 2922-2926), then `is_subr',
  `subr_is_allocated', `BuiltinRef::from_raw(header as usize)',
  `NativeFunctionRef::from_raw(header)' are word for word the bodies of
  `builtin_ref' and `native_function_ref'; the words reaching them (FUN, the
  cell, the lookup's answer) are the base's.  The SAFETY contract is the one
  those accessors and `plain_native_funcall' state, and is met the same way.
- Head asm (scratch/r464/entry-h.txt b7af6a-b7b07a): FUN tag/0x80 test, cell
  load `0xf40018(%r12)', `test $0x7,%dl', vectorlike, one header compare for
  PVEC_SUBR: one header test, as claimed.

## 4. C, the address -- PASS

- comp.c 2143-2190: count 0 passes `comp.frame[0]'; otherwise a frame slot
  or `call_arr_N[0]', each an lvalue whose address emit_call_ref takes.
  backend.rs 1262-1278 (`lvalue_address (first_argument)') and 1298-1367
  (`state.frame.first()' for none, a frame slot, `call_arr_N') alike.
- Rust callers of apply's entry (`native_subr_0908', table entry
  generated_..._linux_gnu.rs 6372-6377, 18270-18275): `call_word_target' with
  a `NativeArgs' (runtime.rs 207-219), every `NativeArgs' built from a slice
  (`of', 137) or a fixed array (4595, 4678, 4877) or native code's own words
  (4295) or `split_first_unchecked' (address + 1);
  `invoke_plain_builtin_funcall' (4842-4870) and `DirectFuncallTarget::call'
  (4578) refuse a count under apply's minimum 1 before calling, so a
  funcall of `apply' through its entry never passes 0 words;
  `many_entry_call' (11988) passes slices.  The only null vectors in tests
  (`call_many_entry', 11662-11690) go to the names of MANY_ENTRY_CALLS
  (11546-, no `apply') with count 0 or -1.
- Count 0 or negative still goes to `invoke_subr_many' (4361), which
  tolerates null for 0.  So no caller passes null with a count of one or
  more; the removed half was unreachable.

## 5. The registration kept -- PASS

- alloc.rs 3100-3120: STACK_TOP is set only when it is 0 ("the outer record
  stands").  mod.rs 368 wraps `garbage_collect_now_below_top', which runs
  `begin_garbage_collection' (402; runtime.rs 2159-2169: the native scan's
  top is `alloc::stack_top()') and then `finish_garbage_collection' (404),
  which runs `run_doomed_finalizers' (433) inside the same body.  The native
  scan runs from that top to `native_stack_bottom' (runtime.rs 7265-7275);
  the Lisp scan `mark_stack' (alloc.rs 3158-3177) from STACK_TOP to the base.
  A finalizer's frames lie below the outer top: neither scan reads them.
  GNU: mark_threads -> flush_stack_call_func (thread.c 708-711) and
  flush_stack_call_func1 sets `self->stack_top = end' every time (alloc.c
  5528-5536), mark_one_thread scans m_stack_bottom..stack_top (thread.c 663-
  668); run_finalizers (alloc.c 6698) runs after mark_threads (6605) and
  run_finalizer_function (4199-4209) inhibits no collection.  The log is right.
- fin1.el, run by me (scratch/r464rev/fin): GNU `(("qqq" "rrrr") ((1 "mm")
  ... (5 "mm")))'; base `((42822 37689) ((1 "mm") ... (5 "mm")))', under
  EMAXX_GC_VERIFY=1 `((42824 37674) ...)'; head identical to base.  The frame
  value is lost; mapcar's registered words survive.
- Precision of the log (no effect on the decision): "Both start at STACK_TOP"
  and "every collection entry wraps itself" do not hold for `collect_active'
  (runtime.rs 6851-6915, generated code's and the evaluator's automatic
  collection): it gives the native scan the trampoline's own top and runs
  finalizers with no outer record, so the uncovered path is the finalizers of
  a `garbage_collect_now'/`direct_garbage_collect' collection.  One uncovered
  path suffices for the brief's condition.
- Needless after all?  For `apply' the NOREG mutation broke no row (its words
  are also in the recorded frame, `enter_plain_native_funcall(function,
  arguments.slice())', 4866), but `NativeWords::take' is shared and mapcar1's
  inline words fail without it (mut.log: 2 rows).  The brief's condition is
  the conservative scan on every path; it fails, so the registration (and the
  zeroing tied to it in the brief) stays.  The decision is the one required.

## 6. Behaviour -- PASS

- A: answer, signal, frame, quit point, debugger, reach, thread switch:
  none (the only change is the unreachable wrap; in the gate it would panic
  instead of declining).
- B: the skipped lookup, for a non-symbol cell, had no side effect (first
  arm, no quit, no signal, no allocation); every other cell takes the same
  call.  Nothing else moves.
- C: only a null vector with a count >= 1 (unreachable, 4) changes, from a
  native-ice to a fault as in GNU's Fapply.
- The dynamic native function's decline (5221-5228, unchanged): None before
  `NativeWords::take', so nothing is registered or left; the subr's own entry
  pads as Fapply does (guard rows dnc2/dnc3 of zz-c-dyn read the padded frame
  and match GNU, and the ZZ_MUT_DYN build passes every row).  The reading
  "only which path makes the call" is right for answers, frames and reach;
  the one further difference is pre-existing: the own entry walks the spread
  list a second time, with its own maybe_quit points (outside the round).

## 7. The guards -- PASS

- Both tests compare live against GNU's binary (`assert_same' -> `both',
  cli_parity.rs 745-763: the oracle's output is the expected value; nothing
  is hard-coded).  That is cli_parity's method; no code path of Emaxx hands
  work to GNU.
- I extracted both programs from tests/cli_parity.rs (identical to
  scratch/r464's copies) and ran them (scratch/r464rev/guard): the guard on
  GNU, base and head: stdout 269 lines and the 3 warnings identical (cmp);
  head under EMAXX_GC_VERIFY=1 identical; GNU's output equals the
  implementer's gnu.out.  The finalizer test: GNU = base = head = head under
  EMAXX_GC_VERIFY=1.
- Names: the first calls `apply' from six callers (native without and with a
  handler, native funcall of a variable, native mapcar, byte code,
  interpreted: checked by the program's own `native-comp-function-p' and
  kind tests) over 0-12 words, padding past eight words, every callee kind,
  frames, collections, non-functions and improper lists: as named.  The
  second runs native mapcar (3, 9, 40) and apply in a finalizer: as named.
- Exclusions (mut.log, scratch/r464/mutate.py): B's symbol-tag test -> 4
  guard rows and `native_code_calls_apply_as_fapply_does' fail; the
  registration -> 2 finalizer rows fail; the decline -> no row (stated,
  left to the landing side, see 6).  A adds none (it removes the overflow
  decline); C removes only the unreachable null test (4).  Correct.

## 8. Cost claims -- PASS

- Mine (scratch/r464rev/unit120.py = unit.py's environment plus timeout 120;
  work dirs of one length), base -> head: native-apply 588.1 -> 560.1;
  native-mapcar 4789.4 -> 4768.4; the alias slow path 818.2 -> 806.1.  By
  function (apply): entry 198 -> 175, native_proper_list_length 77 -> 72,
  the rest equal.  GNU's (from scratch/r464/cg/gnu): Fapply 121, list_length
  59, Ffuncall 61, funcall_general 47, funcall_lambda 40, exec_byte_code 139,
  memcpy 18.  All as the log.
- Left over GNU: the pieces the log names are in the head's entry (counted on
  entry-h.txt: registration 7 + 14 + 9, zeroing 5, ACTIVE_CALL 3, the two
  range assertions 4, the count against eight 2, the count arithmetic 5 + 3 +
  6).  The specpdl flag is 3 (movb, cmpb, je), not 2.  The account does not
  close to +15.1 by itself: the callee path's saving is stated, not counted;
  counted, the entry's inline dispatch (about 30) + 129 + 114 = 273 against
  GNU's 287 (-14), the rest of the entry 145 against Fapply's 121 (+24),
  list_length +13, memcpy -7, `<' -1.  `apply' is under 5.7's bound (563.5),
  so no deviation report is owed.
- Startup: three runs each by me: base 111,689,134 / 111,692,669 /
  111,692,558, head 111,691,780 / 111,693,289 / 111,692,671 (+1,126 on the
  means).  By function the deterministic differences (identical in every
  run) are the round's own -16,612 (list_length -10,249, apply entry -6,363)
  against +10,138 standard_hash_entry, +3,136 coding_id_symbol, +1,600
  load_coding_system, +336, +130, +120, +64, +45 (hash and coding lookups):
  net -1,043; the rest varies run to run (RandomState map, time-dependent
  bigint arithmetic, the allocator).  The mechanism the log names without
  showing it is confirmed: LISPSYM moved from 0xf40140 to 0xf40000 (nm; .data
  0xf00a00 -> 0xf008c0), a heap symbol's word is its address less LISPSYM
  (the cell load `0xf40018(%r12)' in the head), so every heap symbol's word,
  which eq tables hash (sxhash.rs 41-63: `XHASH' of the word), moved by
  0x140 and the chains changed.  Placement from the smaller .text, not the
  round's code running.  Strictly, functions do rise, which the condition's
  parenthetical calls not layout; the landing side should take it as data
  placement.
- callint and mapcar-bc: fn.py at PAD min and 1000 (scratch/r464/fn):
  callint +7.0 / -53.4, the only riser glibc's memcmp (+32.9 / -21.0, opposite
  signs), Emaxx's changed functions -12 and -9 in both; mapcar-bc -6.9 / -4.4,
  no function above +1.0.  Layout, shown.

## 9. Anything else -- FAIL

F1.  A's new doc comment misstates GNU's circular signal.
runtime.rs 5763-5764 says Ok(None) leaves to the subr "`circular-list' with
the list"; GNU's list_length signals `circular_list (tail)' with the tail at
which FOR_EACH_TAIL found the cycle (lisp.h 5874-5875).  Evidence: guard row
267, `(apply2 zz-c-rest (1 2 3 1 2 3 ...)', GNU (and head) `(circular-list (3
1 2 3 ...))'.  The log repeats it ("`(circular-list LIST)'").  The base's
comment did not make the claim.  Correction: "or `circular-list' with the
tail at which the cycle is found".

F2.  B's doc comment says the chain is followed for a cell holding t.
runtime.rs 5175-5177: "the chain followed when the cell holds a symbol (nil
and t among them)".  For a cell holding t the code calls
`lookup_function_symbol', whose first arm answers t itself (`symbol_cell'
excludes words < 0x80), while Fapply's indirect_function follows t (data.c
2519); edge1.el: GNU calls mapconcat padded, base and head signal
`(invalid-function zz-t)'.  The deviation is in the commit message and log,
not in the comment, which reads as GNU's behaviour.  Correction: "(nil among
them; t is answered as itself, where indirect_function follows its cell)".

F3.  C's comment states a signal a negative count does not give.
runtime.rs 4334-4337: "A count below one (...) is `invoke_subr_many's, which
signals wrong-number-of-arguments"; for a negative count invoke_subr_many
answers a native-ice ("negative native subroutine argument count",
runtime.rs 6368-6371).  comp.c passes none, but the base's comment ("A count
or vector the MANY ABI does not admit is `invoke_subr_many's") was accurate.
Correction: "A count of zero (...) is `invoke_subr_many's, which signals
wrong-number-of-arguments ...; a negative one, which comp.c never passes, is
its native-ice."

No unsafe contract unmet, no stale comment left (the base's "the pointer was
checked above" SAFETY note is replaced), no claim of the log contradicted by
the evidence beyond 5's and 8's precisions.

## Outside the round

- A positioned symbol in a function cell under symbols-with-pos-enabled:
  native apply of `zz-p' (cell `(position-symbol 'mapconcat 5)') -- GNU
  `"(t zz-p zz-mf (a) nil)"', base and head `(invalid-function zz-p)'
  (edge1.el): a failed call, wider than the recorded padding item.
- The subr's own entry, after any decline of the native apply (dynamic
  native function, improper list), walks the spread list again with its own
  maybe_quit points, where Fapply walks once.

## Re-check (b0d7282e)

`git show b0d7282e`: one file, runtime.rs; every changed line is a `///`
doc comment (no code line changes).

- F1 fixed.  runtime.rs 5767 now says "`circular-list' with the tail at
  which the cycle is found", which is GNU's `circular_list (tail)' (lisp.h
  5874-5875) and what the own entries print (guard row 267).
- F2 fixed.  5178-5179: "(nil among them; t is answered as itself, where
  indirect_function follows t's cell)".  It matches the code: a cell holding t
  goes to `lookup_function_symbol', whose first arm answers t (`symbol_cell'
  excludes words below 0x80), and so COUNT.  GNU's indirect_function follows t
  (data.c 2519).
- F3 fixed.  4334-4338: a count of zero is `invoke_subr_many's
  wrong-number-of-arguments; a negative one, which comp.c never passes, is its
  native-ice.  This matches invoke_subr_many (6370-6374 at b0d7282e) and
  comp.c (nargs from Flength).
- The new wording misstates nothing about GNU, a caller or the code.  The
  commit message has no attribution.  Question 9 is now PASS.
