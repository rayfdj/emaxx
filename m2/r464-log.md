# Round 464: the D4 stage S16, Fapply's own work (M2, D4)

Worktree /home/user/emaxx-r464, branch wip/r464, base 198f4121 (round
463's code, cd04ec69's build: /home/user/emaxx-work/bin/b464a).  GNU:
/home/user/emacs at 636f166c.  Scratch: /home/user/emaxx-work/scratch/r464.

## GNU's form

eval.c Fapply (2700-2770): `numargs = list_length (spread_arg)`; for 0
`Ffuncall (max (1, nargs - 1), args)` and for 1 `args[nargs - 1] = XCAR
(spread_arg); Ffuncall (nargs, args)`, both with the caller's own vector;
else `numargs += nargs - 2`, then "Optimize for no indirection": `if
(SYMBOLP (fun) && !NILP (fun) && (fun = XSYMBOL (fun)->u.s.function,
SYMBOLP (fun))) { fun = indirect_function (fun); if (NILP (fun)) fun =
args[0]; }` (2728-2735), then `SUBRP (fun) && max_args > numargs &&
numargs >= min_args` takes SAFE_ALLOCA_LISP (1 + max_args) and memclears
the padding, else SAFE_ALLOCA_LISP (1 + numargs); memcpy of the fixed
arguments, the spread walk, Ffuncall, SAFE_FREE.

fns.c list_length (118): `intptr_t i = 0; FOR_EACH_TAIL (list) i++;
CHECK_LIST_END (list, list);` -- no overflow test; FOR_EACH_TAIL
(lisp.h 5874, 5905) is Brent's teleporting tortoise with maybe_quit at
each teleport (steps 2, 6, 14, ...).

lisp.h SAFE_ALLOCA_LISP_EXTRA: an alloca when it fits in sa_avail (not
cleared), else xzalloc and record_unwind_protect_array.  SAFE_FREE pops
to sa_count.

thread.c mark_threads (708): `flush_stack_call_func (mark_threads_callback,
NULL)`, so every collection, nested or not, takes the running thread's
stack_top afresh (alloc.c flush_stack_call_func1, 5528: `self->stack_top
= end`); mark_one_thread (663) scans m_stack_bottom to stack_top and
mark_specpdl marks each backtrace frame's arguments through its pointer.

## 1. The guard (first commit)

Searched first: cli_parity's `native_code_calls_apply_as_fapply_does'
(native callers only: padding, callee kinds, aliases, special forms,
void, the spread shapes, circular by its symbol alone, quit),
`native_byte_compiled_and_interpreted_funcall_meets_each_kind_of_function_as_funcall_general'
(round 461: apply of each kind with one spread word, no padding),
`native-subrs-own-paths.el' (apply/mapcar/length rows from native,
byte-compiled, interpreted, no counts, no padding), the S0 harness's
apply/mapcar/length rows (runtime.rs 11082-11140).  Not covered: counts
0..12 and the eight-word boundary, padding from byte code, the
interpreter, native funcall and mapcar, the debugger reading the padded
frame, the words live across a collection with no other holder, the
autoload with two spread words, non-functions and the circular data from
each caller.

The new test, `native_byte_compiled_and_interpreted_apply_spreads_and_pads_as_fapply_does'
(272 rows, six callers each: native with no handler, native with a
handler, native `funcall' of a variable holding `apply', native `mapcar'
of it, byte code, interpreted).

Two divergences found while writing it, both GNU storing into a caller's
vector, both excluded from the rows by printing the frame's function
alone (not this round's; found, recorded at the end):
- Fapply with a spread list of one element stores XCAR into
  args[nargs - 1] (2719-2721) and calls Ffuncall with the caller's
  vector; the frame of `apply' (Bcall's, eval_sub's, native funcall's)
  then shows `(zz-c-rest 1)' where Emaxx's shows `(zz-c-rest (1))'.
- run_hook_with_args stores each hook function into args[0] (eval.c
  2925 or so), which `run-hook-with-args''s own frame shows (GNU
  `(zz-hook-read (0 "aa"))', Emaxx `(zz-hook (0 "aa"))').

GNU and the base (b464a) print the same 272 lines, plain and under
EMAXX_GC_VERIFY=1 (scratch/r464/guard/{gnu,base,base-gcv}.out).

## 2. The changes

### A (d60ac97c): list_length's count with no overflow test

`native_proper_list_length' tested `length.checked_add(1)' at each
step (base asm b8cd6b: `cmp rbx,-1; je'), answering Ok(None) on wrap.
GNU's list_length is `i++' (intptr_t) inside FOR_EACH_TAIL.  Now
`length += 1' (the gate's overflow check keeps the claim checked there;
release has no test).  Claim and search: no list reaches usize::MAX
cells -- ConsCell is 16 bytes (types.rs 1184 asserts it), each cell a
distinct allocation, and a cycle ends the walk at the tortoise.  The
quit check (FOR_EACH_TAIL's maybe_quit at each teleport) is unchanged.

Callers, each GNU's list_length: invoke_native_apply (Fapply's
list_length), invoke_native_mapcar (Fmapcar's `XFIXNAT (Flength
(sequence))', Flength's list_length for a cons), the native `length'
entry (Flength's list_length).  Each one's Ok(None) still goes to its
subr's own entry, which signals `(wrong-type-argument listp END)' or
`(circular-list LIST)'.  The doc comment now names the three callers
(it named Fapply and Fmapcar).

### B (23dc0c26): apply_padded_count reads the cell as Fapply does

Before: `function.symbol_cell()' then `lookup_function_symbol(&name,
env)' (bindings.rs 874: `raw_function_binding_symbol' = `globals.function'
= the cell, nil -> None, env unused `_env'; a binding that is no bare
symbol >= 0x80 is answered, else the chain walk), then `builtin_ref()'
(tag, PVEC_SUBR, area bits == 0) and `native_function_ref()' (tag,
PVEC_SUBR, area bits != 0).

After: the cell read in line (`name.cell().function.get()'); a cell with
the symbol tag (nil, t, the unbound marker, a symbol) takes the same
`lookup_function_symbol' call as before; any other cell is the function.
Then `vectorlike_header', `is_subr', `subr_is_allocated' once
(plain_native_funcall's form, round 461).  The arms call the same
`apply_padded_argument_count' and `direct_function' as before.

Search, "they answer alike": for every word FUN native code can pass --
(1) not a bare symbol >= 0x80 (nil, t, non-symbols, positioned
symbols): both answer FUN itself; (2) a bare symbol whose cell has no
symbol tag: base's first arm returns that cell (`Some(binding) if
binding.symbol_cell().is_none()'), the head returns it in line; (3) a
cell with the symbol tag: both call the same lookup.  So no answer moves,
by construction; no lookup is removed from the symbol-tagged case, whose
cost is the base's.  No new attribute (the chain stays in
`lookup_function_symbol', whose walk is already `#[inline(never)]').

The lookup against GNU's own read (eval.c 2728-2735 with data.c 2517
indirect_function): they differ for (a) a cell chain through t when
t's function cell is set -- GNU follows t (`SYMBOLP (t) && !NILP'),
`lookup_function_symbol' stops at t (`symbol_cell' excludes words <
0x80); (b) a symbol with position as FUN, or in a cell, while
symbols-with-pos-enabled is set (lisp.h 1114 SYMBOLP admits it).  Both
shown (scratch/r464/edge/edge1.el, GNU against b464a): `(fset t
#'mapconcat)' then apply of a symbol whose cell is t: GNU calls
mapconcat, padded, the base signals `(invalid-function zz-t)' (its
funcall stops at t too); a positioned `mapconcat' applied from native
code: GNU's frame shows the padding nil, the base's not (the base's
interpreted apply pads).  Both are the base's and stay; following GNU
would alter an answer (stop condition), so recorded as found.

### C: apply's entry tests no address

Round 461 kept `apply''s count and vector test by name and said its null
half "protects nothing and is S16's to take out".  comp.c's
emit_limple_call_ref (2143-2190) passes `comp.frame[slot]' or a local
array (`call_arr_N') to emit_call_ref, which takes its address; Emaxx's
backend.rs `call_ref' (1298-1367) and `named_call_ref' (1262:
`lvalue_address (first_argument)') alike; the Rust callers of the link
table's entry pass slices (`NativeArgs::of').  The count half stays.

### NativeWords::take: the zeroing and the registration stay

The condition (brief): only if the conservative scan covers the
helper's frame on every path.  The scans a collection makes:
- the native heap's (`NativeHeap::collect_below_stack_top', runtime.rs
  ~7237): from `stack_top' to `native_stack_bottom', skipped when that is
  null, plus the registered ranges (`collect_native_heap_now' 2139);
- the interpreter's (`weak_hash_reachability', eval.rs 6508 ->
  alloc.rs `mark_all_stacks' 1870 -> `mark_stack' 3158): from
  `stack_top()' (STACK_TOP) to `continuations::current_stack_base()' or
  the OS stack's base, plus PARKED_STACKS (each parked coroutine's base
  down to its saved sp), DRIVER_REGIONS (each resuming stack's sp up to
  its base) and the SAFE_ALLOCA heap regions.
Both start at STACK_TOP, which `flush_stack_call_func' (alloc.rs 3100)
sets only when it is 0 ("Nested ..., the outer record stands"); every
collection entry wraps itself in it (native_comp/mod.rs 368
`garbage_collect_now', misc_keymaps.rs 1651 `direct_garbage_collect',
runtime.rs 2166 `begin_garbage_collection').

The uncovered path: `garbage_collect_now_below_top' runs
`finish_garbage_collection' (mod.rs 422) inside the outer
`flush_stack_call_func' body, and it runs `run_doomed_finalizers'
(eval/runtime.rs 2718), Lisp with collection allowed (GNU's
run_finalizer_function inhibits none either).  A collection inside a
finalizer keeps the outer STACK_TOP, so every frame between the outer
collection's entry and the nested one -- the finalizer's Lisp, a native
helper's inline words among them -- lies below the scanned range of
both scans.  GNU's mark_threads takes stack_top afresh at every
collection (thread.c 708-711, alloc.c 5528-5536).

Shown on the base (scratch/r464/edge/fin1.el): in a finalizer, a
native function holding a fresh list only in its frame across a
`garbage-collect' returns `(42822 37689)' where GNU returns `("qqq"
"rrrr")' -- the collection freed it and the cells were reused (plain
and under EMAXX_GC_VERIFY=1); in the same finalizer native `mapcar''s
results, held only in its inline words, survive: the registered range
is read whatever STACK_TOP says.  So the registration stays (and with
it the zeroing: the registered words are read as Lisp words by the
collector and the suspension from the moment they are registered, and
mapcar1's are written one per callback, across collections).  The
frame-scan pre-existing fault is recorded as found (data loss, not this
round's).  The words of `apply' are, besides, reached through
Ffuncall's frame, which borrows them (`enter_plain_native_funcall'),
as GNU's mark_specpdl reaches Fapply's vector; that is not the brief's
condition and was not pursued.

The registration's readers, for the record: `collect_native_heap_now'
(2139), the suspension's clone (suspension.rs 233, read back by
`append_words' 131 during a collection while suspended), `finish_call''s
truncation after an escape (2711), `is_pristine' (2017).  None changes.

### The finalizer guard (df0bc32c) and the exclusions, each removed

`native_mapcar_and_apply_in_a_finalizer_keep_their_words_across_collections'
(scratch/r464/edge/fin2.el): a finalizer armed by a byte-compiled
function and run inside the collection that dooms it calls native
`mapcar' of a collecting native callback over 3, 9 and 40 elements and
native `apply' of `run-hook-with-args' whose first hook empties the
spread list and collects.  GNU = base = head, plain and
EMAXX_GC_VERIFY=1.

Mutation build (scratch/r464/mutate.py, env-controlled, gate profile,
reverted after; scratch/r464/mut.log), each removal against the guards:
- the symbol-tag test of B removed (ZZ_MUT_ALIAS: the cell taken as the
  function even when it holds a symbol): the new guard fails, 4 rows
  (zz-c-alias, zz-c-alias2, zz-c-mc, zz-c-mc2 with two spread words:
  GNU's frame `(zz-c-alias (1 2 nil))', mutated `(zz-c-alias (1 2))'),
  and `native_code_calls_apply_as_fapply_does' fails;
- the registration removed (ZZ_MUT_NOREG): the finalizer guard fails, 2
  rows (3 and 9 elements, the inline words): `((3 "mm") (3 "mm") (3
  "mm"))' where GNU has `((1 "mm") (2 "mm") (3 "mm"))'; the 40-element
  row (the specpdl's vector) and every apply row pass;
- the dynamic native function's decline removed (ZZ_MUT_DYN: padded
  from its arity and called): no row fails.  Without the decline the
  call is padded as GNU's Fapply pads any SUBRP and goes through
  `invoke_native_funcall', which is what the subr's own entry does after
  the decline; the decline is the base's, carried unchanged by B, and
  changes which path makes the call, not an answer.  Not removed (what
  a declined call leaves is a stop condition); recorded for the landing
  side.
Change A adds no exclusion (it removes one, the overflow test); C
removes the null test, which no code can reach.

## 3. Measurement

Releases: base /home/user/emaxx-work/bin/b464a (cd04ec69's build, round
463's code), head /home/user/emaxx-work/bin/h464a (2de19547, relbuild.sh;
the later commit df0bc32c is a test only) -- directory names of one
length (5).  Native probes: scratch/r464/run.sh (r461's runner, paths
changed; keep.py, minimal environment, 100,000 and 300,000, callgrind
kept under scratch/r464/cg/LABEL/PROBE), labels b464a, h464a, gnu.

### Native probes (instructions an iteration; base, head, change, GNU)

native-apply 588.1 560.1 -28.0 545.0; native-mapcar 4789.7 4768.7
-21.0 5777.7; every other native probe within 0.1 of the base
(np-b464a.txt, np-h464a.txt, np-gnu.txt; the full table is in the
hand-back).

`apply' by function (fns.py, self a unit): the entry native_subr_0908
198 -> 175, native_proper_list_length 77 -> 72, invoke_plain_bytecode_funcall
129 and run_verified 114 unchanged, memcpy 11.  GNU: Fapply 121,
list_length 59, Ffuncall 61, funcall_general 47, funcall_lambda 40,
exec_byte_code 139, memcpy 18; the loop 32 and Flss 28 (Emaxx 32 and
`<' 27).  Head over GNU, +15.1: the path through the callee 418 against
408 (+10), list_length 72 against 59 (+13), memcpy 11 against 18 (-7),
`<' -1.

5.7's bound for `apply': GNU 545.0 + 3 (one call from native code into
a subr) + 15 (until A2.3) = 563, +0.5: the head's 560.1 is 2.9 under it
(12.1 over the bound A2.3 will leave).  `funcall' 350.2 against 334:
16.2 over, unchanged (round 461's account: the verified-program lookup
16, A2.3's; ACTIVE_CALL 3; the backtrace check 7; is_bytecode 7; the
count test 2).  The plan's estimate (about 508) counted the
registration's removal (25) and the zeroing (5), which stay (above),
and 18 for the list length where the overflow test was 2 a step (4 for
the probe's two cells; the measured 5).

Left over GNU's in `apply', instruction by instruction (entry-h.txt):
- the registration: note_call_push 7, the range's push 13, the pop at
  release 9 (about 29) -- stays, the finalizer path;
- the zeroing of the eight inline words, xorps and four movaps (5) --
  stays with the registration;
- ACTIVE_CALL's fs load, test, je (3), the context floor;
- the specpdl flag's store and test (2), the stores' range assertions
  (4), `total' against eight (2) where SAFE_ALLOCA_LISP tests sa_avail;
- the counts: `given''s saturating add (mov, cmovae: 2) and the test of
  a fixed argument before the padding (3), where GNU's `numargs +=
  nargs - 2' and `fun = args[0]' have neither (the list itself is no
  SUBRP) -- not named by the plan; left;
- list_length's: the quit test reads quit-flag through the active
  call's interpreter (5 more than GNU's global compare), two spills
  (the active call, `maximum') and two executed alignment nops;
- against these the byte-code arm and run_verified are cheaper than
  GNU's Ffuncall-funcall_lambda-exec_byte_code chain (the
  verified-program lookup, 15, A2.3's, inside it).

### The slow paths (scratch probes, scratch/r464/probes; base, head, GNU)

eleven words, the specpdl's vector: 2680.0 2638.4 (-41.6) 3303.6;
a FUN that is no function: 3882.0 3873.1 (-8.9) 1495.3;
a dotted spread list: 2801.5 2793.5 (-8.0) 1672.8;
a native callee padded with nil: 456.1 431.1 (-25.0) 462.0;
through an alias (the lookup kept): 818.1 806.1 (-12.0) 587.0.
None is dearer.  The signal paths and the alias are far over GNU's at
the base too (the funcall of an alias takes the full path); not this
stage's.

### probes.sh (labels r464b and r464h, one length; base b464a, head h464a)

native-funcall 388.1 388.1 +0.0; native-apply 388.2 388.2 +0.0 (this
probe's spread list has one element: no padded count, one step of the
walk); native-mapcar 3017.6 3000.6 -17.0; mapcar-bc 33586.0 33598.9
+12.9; interp-ignore 2957.0 2957.0; lex-rec 44456.8 44457.2 +0.4;
dyn-rec 29583.6 29582.7 -0.9; apply-11 1254.6 1254.7 +0.1; callint
1162446.0 1162668.4 +222.4; callint-p 16115.4 16107.9 -7.5;
string-match 2561.6 2561.7 +0.1; killall 33835.9 33835.9; replace-match
30271.1 30272.1 +1.0; upcase-unibyte 6815.1 6814.9 -0.2; startup
111,698,716 111,700,304 (+1,588).
Over the condition: mapcar-bc (+12.9, byte code's mapcar, which runs
none of the changed code), callint (+222.4 > 50) and startup (+1,588);
each by function below (fn.py, PAD min and 1000; startup one run each).

By function (scratch/r464/fn):
- mapcar-bc (byte code's mapcar; none of the changed code runs): fn.py
  PAD min 33597.2 -> 33590.2 (-6.9), PAD 1000 33597.1 -> 33592.7 (-4.4);
  no function rises past 1.0 (mem_find +1.0 at min, -1.0 at 1000, the
  stack scan).  probes.sh's +12.9 is the stack-word layout of its work
  directory (rounds 461-463's).
- callint: PAD min +7.0 (glibc's memcmp +32.9; the apply entry -12.0,
  native_proper_list_length -9.0, the stack scan -2.3), PAD 1000 -53.4
  (memcmp -21.0, the same -12.0 and -9.0).  No function of the binary
  rises: placement, as rounds 447, 452, 462 and 463 recorded.
- startup: a second pair of single runs +1,114; by function the changed
  code is 16,612 cheaper (list_length -10,249, the apply entry -6,363:
  the startup's native code applies), against
  `Interpreter::standard_hash_entry' +10,138, `coding_id_symbol'
  +3,136 and `load_coding_system' +1,600, each called as often in both
  (11,997 and 113 calls) and of the same size in both binaries (nm -S:
  0x285, 0x1f5, 0x1ce): the probe chains of tables hashed by address,
  which the build moved; and the HashMap<String, i64, RandomState>
  insert, random per run.  Run to run (four runs each): base
  111,690,032 to 111,698,716 (mean 111,693,680), head 111,690,383 to
  111,700,304 (mean 111,694,609): +929 on the means, inside the base's
  own spread of 8,684.  Recorded as placement; not fixable inside
  Fapply's path.

## Status at hand-back

Done, in order: d42214c7 (Test: the guard), d60ac97c (A), 23dc0c26
(B), 2de19547 (C), df0bc32c (Test: the finalizer guard).  Tests:
scratch/r464/tests/FINAL.log (cli_parity's six apply/funcall/finalizer
guards, 35 lib tests by the filters mapcar apply length safe_free
native_apply native_comp::abi, native_thread_continuations' 18, plain
and EMAXX_GC_VERIFY=1, all pass).  clippy --all-targets --all-features
-D warnings clean, rustfmt clean, round_audit against 198f4121: no hard
finding, 406 changed lines, tests +2, assertions +2.

Left: the registration and the zeroing (the finalizer path; the
collection nested in a finalizer must take its own stack top first,
outside Fapply's path); the dynamic native function's decline, which
no row distinguishes (landing side's decision); `given''s saturating
add and the fixed-argument test before the padding (5 instructions,
not named by the plan); list_length's quit test through the active
call (5), the context kind of read.

Found, not this round's:
- a collection nested in a finalizer scans from the outer collection's
  stack top: a native frame's value is freed (fin1.el: `(42822 37689)'
  for `("qqq" "rrrr")'), data loss;
- GNU's Fapply stores a one-element list's element into its caller's
  vector (eval.c 2719-2721) and run_hook_with_args stores each hook
  function into args[0]; Emaxx's frames of `apply' and
  `run-hook-with-args' do not show either;
- apply (native and its funcall) of a symbol whose function chain goes
  through t with t's function cell set: GNU calls it, Emaxx signals
  invalid-function;
- native apply of a symbol with position while symbols-with-pos-enabled
  is set: GNU pads a SUBRP, Emaxx's native path does not (its
  interpreted apply does).

## Landing

- Gate on b0d7282e (non-root, gate profile): 3,916 passed, 0 failed,
  2 ignored; cli 30, cli_parity 307, ert_runner 3,
  native_comp_identity 1, native_thread_continuations 18,
  package_lifecycle 5, runtime_ownership 7, runtime_forgotten_handle 1;
  doctests 9 and 18; harness 59.
- Audit against 198f4121 at 63d65159: no hard finding, 409 changed
  lines, tests +2, assertions +2.  Clippy and rustfmt clean on b0d7282e.
- Landed: 1cfd4a2c (handover entry), c71b770e (the CI of round 463),
  63d65159 (D135 joins M3, now 57 items).
- CI dispatched on 63d65159: runs 51610800630 and 51610818781.
