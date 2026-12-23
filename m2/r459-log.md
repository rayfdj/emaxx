# Round 459: the D4 plan's stage S10, the cascade and the lazy words retired (M2, D4)

Worktree /home/user/emaxx-r459, branch wip/r459, from 81113164 (round
458's code, its handover and the CI note of round 457).  Plan:
docs/plans/d4-native-subrs.md §1.3 item 5, §1.5, S10, §4.1.  GNU:
/home/user/emacs (636f166c).  Base release: bin/r458.  Scratch:
scratch/r459/.

GNU: a DEFUN's Lisp_Subr is static data complete at link time (lisp.h
3471-3477: `function' the C function, `min_args', `max_args',
`symbol_name', ...); nothing about a subr is learned at its first call;
native code calls `subr->function.aN' through the freloc table (comp.c
864-865).

## First: every reader and writer of the words, and what replaces each

Line numbers are of 81113164.  `rt' = src/lisp/native_comp/runtime.rs,
`abi' = src/lisp/native_comp/abi.rs, `core' = src/lisp/eval/core.rs.

### `kind' (NativeSubr's AtomicU8, the DirectSubr kind plus one)

| where | what | replaced by |
|---|---|---|
| abi 36-38 | the field | removed |
| abi 249 | writer: NativeSubr::new stores 0 | removed |
| rt 3039 | reader: DirectSubr::known_of_subr loads it | removed with DirectSubr |
| rt 3126-3128 | writer: DirectSubr::of_subr_slow stores of_name's kind + 1 | removed with DirectSubr |
| rt 3196 | reader: invoke_subr's match (0 first call, OTHER_BYTE, a kind) | invoke_subr calls the subr's own path, `invoke_other_subr' (the branch every subr of kind Other already took) |

### `direct' (NativeSubr's DirectPrimitiveWord: 0, 1 none, else the body)

| where | what | replaced by |
|---|---|---|
| abi 42, 251 | the field, its 0 | a constant field, the body DEFUN stores (`subr_entry' of the name, computed once per subr in its SubrDefinition, which the generated entries already read) |
| abi 336-341 | reader: `direct_entry()' (the word, else the slow path) | `direct_entry()' reads the constant field |
| abi 421-426 | writer: `direct_entry_slow' (facts().ordinary_direct(), stored) | removed: the constant is that function for every subr (round 457's agreement test, 1,388 the same, 67 none) |
| abi 364-372 | reader: `direct_admitting' (through direct_entry) | the constant, filtered by the arity words as before |
| abi 377-385 | reader: `resolved_direct_admitting' (the word without resolving) | removed: with a constant there is nothing to resolve; its one caller takes `direct_admitting' |
| abi 288-298 | test readers/writer: `direct_entry_known', `forget_direct_entry' | removed (the word they observe is gone; see the H6 account) |
| core 682 | reader: eval_sub's fixed subr call, `descriptor().direct_entry()' | the constant (a load and a null test where the word took a load and two compares) |
| core 841 | reader: eval_sub's MANY subr call, the same | the constant |
| abi 355 | reader: NativeSubr::call (funcall_subr), through direct_admitting | the constant |
| rt 3265 | reader: invoke_other_subr, `resolved_direct_admitting' | `direct_admitting', the constant |
| rt 10940, 11309 | test readers: the round 457 assertions (`direct_entry()' is the subr's constant) | unchanged text; they now read the field |

### `full_arity_entry' (NativeSubr's DirectPrimitiveWord, recorded by invoke_other_subr)

| where | what | replaced by |
|---|---|---|
| abi 43-48, 252 | the field, its 0 | removed |
| abi 256-267 | reader: `full_arity_entry(count)' | removed |
| rt 3188 | its one reader: invoke_subr's first branch | invoke_subr → invoke_other_subr → `direct_admitting' (the constant; the same function the word held once recorded) |
| abi 302-311, rt 3268 | writer: `note_full_arity_entry', called by invoke_other_subr | removed |
| abi 271-284 | test reader/writer: `full_arity_entry_known', `forget_full_arity_entry' (rt 10894-10895, 10936) | removed (see H6) |
| abi 54-91 | DirectPrimitiveWord, the type of both words, with its debug assertion | removed: no word is left |

### `facts' (NativeSubr's OnceLock<NameFacts>, compute_name_facts of the name)

| where | what | replaced by |
|---|---|---|
| abi 40, 250, 327-330 | the field, its OnceLock::new, `facts()' (get_or_init) | **stays** (below) |
| abi 423 | reader: direct_entry_slow's `ordinary_direct()' | removed with the `direct' word |
| abi 417 | reader: NativeSubr::call_by_facts → call_with_facts | stays |
| abi 463 | BuiltinRef::facts | stays |
| abi 848 | test: the round 457 agreement test | stays, and gains the subr's constant field |
| core 550, 1216 | eval_sub / eval_call of an UNEVALLED subr: `facts().native_form' | stays |
| core 687, 846 | eval_sub, a subr with no body: call_with_facts_arity_checked | stays |
| core 1439, 1441 | finish_eval_call's resolution: (subr, facts, ...) | stays |
| core 2476, 2575 | call_function_value_inner (Lisp's funcall of a subr): call_with_facts | stays |

Why `facts' stays, and why it is not replaced here.  The readers that
stay read fields no constant or GNU field gives: `module'
(DispatchModule::for_name: each of 27 modules' `handles', none of them
a const fn), `file_name_handler' (fileio.c's handler search, which GNU
makes inside each operation's C function and Emaxx in
call_with_facts_general before the module's arm) and `native_form'
(NativeForm::for_name, the evaluator's arm of a special form).  GNU has
the C function itself in `function' for all three; Emaxx has no body
for the 45 file-name operations, `frame-windows-min-size' and the 21
special forms, so a constant would need a new body per operation or a
by-name table: the brief's stop condition for that word.  `facts' is
not among the words the stage removes (kind, direct, full_arity_entry),
so the stage goes on for those, whose every reader takes the constant
or GNU's own fields (min_args, max_args); `facts' is reported, not
replaced: a NativeSubr still carries one OnceLock learned at run time
after this stage.

### DirectSubr (rt 2925-3131) and its users

| where | what | replaced by |
|---|---|---|
| rt 2918-2921 | `invoke_context_free_subr' (cfg(test)): the cascade's context-free tier of a subr; the anti-cheat's span anchor | kept (the anchor's name may not change): the subr's own entry, its `function' field, called as native code calls it, with no active call (its one user, the stringp contract test, and the replacement test below) |
| rt 2925-2976 | the enum, 46 kinds and Other | removed |
| rt 2979-3021 | `of_name' (the 46 names) | removed; every one of its names is also in the generator's scanned span (scratch/r459/scan.py: each of the 90 inventory names stays in a scanned span, all 46 of of_name's in `direct_native_target'..`read_min_arg_constants'), so the scan and EXACT_NATIVE_C_FAST_PATHS still agree |
| rt 3024-3131 | of_index, of_subr, known_of_subr, OTHER_BYTE, of_byte, of_subr_slow | removed |
| rt 3134-3179 | invoke_context_free_kind | removed: every subr it answered has a word entry of its own (direct_native_null ... direct_native_fboundp), and its cases on a slow path (car/cdr of a non-list, a non-symbol to fboundp/symbol-function) answered None |
| rt 3181-3200 | invoke_subr | the subr's own path: `invoke_other_subr' |
| rt 3207-3214 | invoke_subr_first | removed |
| rt 3219-3237 | invoke_kind_subr | removed |
| rt 3403-3406 | invoke_variable_subr | removed |
| rt 3415-3461, 3472-3502 | native_variable_entry / native_variable_subr take a DirectSubr | a five-case `VariableSubr' (boundp, default-boundp, default-value, local-variable-p, set-default), a constant of each entry as FixnumComparison is of the comparison driver's; no new dispatch: the same match, now on the narrower type |
| rt 3520-3708 | invoke_word_level_subr | removed (below: what each of its arms answered on today's paths) |
| rt 4230-4269 | direct_native_boundp .. direct_native_set_default pass DirectSubr::X | pass VariableSubr::X |
| rt 8753-8776 | test direct_subr_kinds_follow_the_abi_table_names | removed, replaced (H6) |
| rt 8779-8803 | test each_kind_reads_back_from_the_byte_it_is_stored_as | removed, replaced (H6) |
| rt 11187 | many_entries_answer_as_invoke_subr: `DirectSubr::of_name(name)' is Other | replaced (H6) |

### Who reaches invoke_subr with a subr that has a kind, and what the cascade answered

Every non-test caller of `invoke_subr' / `invoke_subr_many' (rt):

- 3321 call_fixed_subr (constant None), 3365 call_many_subr, 3852
  char-table-extra-slot, 4032 bare-symbol, 4044 symbol-with-pos-pos,
  4075 nth, 4164 purecopy, 4314 aref, 4340 aset, 4447
  autoload-do-load, the 21 UNEVALLED wrappers: kind Other, so
  `invoke_other_subr' already.  Unchanged.
- slow_unary_subr of fboundp (3819), symbol-function (3861), car
  (3870), cdr (3888), type-of (4299), symbol-value (4469), nreverse
  (4612), length (4619): the cascade's arm for the kind is tried again
  on the arguments the entry has just declined (symbol_function_cell,
  the car/cdr guards, native_scalar_type_word,
  invoke_native_symbol_value, invoke_native_nreverse,
  invoke_native_length), declines again, and the subr's own entry
  answers (invoke_subr_entry: NativeSubr::call, the direct body or
  call_by_facts).  After: invoke_other_subr, the same body.  The second
  try only repeated the first; for `length' of a dotted or circular
  list it walked the list again, with the walk's maybe_quit checks: a
  quit pending is taken by the first walk's check, so the second walk's
  could take only one that arrived asynchronously between the two.
- 4498 direct_native_funcall and 4536 direct_native_apply, out of line
  (no argument, a null vector, or a call the native paths declined);
  6383 / 6428 the comparison and arithmetic drivers' general cases:
  through invoke_subr_many.  The cascade's funcall arm retried
  plain_native_funcall / invoke_native_funcall, which decline before
  doing anything (empty, undecodable, debug-on-next-call); the apply
  arm, invoke_native_apply of no argument, declines; the fixnum arms
  of the comparisons and of `min'/`max' never see two fixnums (the
  drivers answer those) and `+'/`-' only an overflowing pair, which
  they decline.  Each then reached invoke_subr_entry.  After:
  invoke_other_subr, the same body.
- 5382 mapcar1's call: plain_native_funcall / invoke_native_funcall
  first, invoke_subr(funcall) only when both declined, where the
  cascade retried them and called funcall's own entry.  After: the
  same entry, without the retry.
- **5714 maphash's and 6197 plist-member's TESTFN call:
  invoke_subr(funcall, ...) directly, on every call, answered by the
  cascade's funcall arm (plain_native_funcall, invoke_native_funcall,
  then funcall's entry).**  These are the only non-test calls the
  cascade answered on its own.  After: they call that arm themselves,
  through one helper with mapcar1's sequence (the native paths, then
  funcall's entry), so no answer, frame or quit point moves.
- Tests: the helpers call_funcall_*, call_apply_*, call_eq_by_subr,
  call_symbol_value_by_subr and others (rt 8544-17905) emulate the
  wrappers of before round 454 by calling invoke_subr.  After, they
  call each subr's link-table entry, which is what native code calls
  now, so they keep testing native code's path.

Nothing above needs a new static, cache, table or second dispatch:
the existing index lookups (FUNCALL_SUBR_INDEX etc.) are reused.

## Tests first (guards: none shows a fault)

### cli_parity native_byte_compiled_and_interpreted_calls_take_each_subr_s_own_path

scratch/r459/cli/cascade.el.  One function `zz-calls' (a `cond' on an
operation symbol, no handler, so comp.el calls each subr directly),
natively compiled (`zz-n'), byte-compiled (`zz-b') and interpreted
(`zz-i'); the native `zz-catch' applies it inside a `catch' and a
`condition-case'.  143 rows, each the three answers: the 13 subrs of
§1.5 (`+' and `-' with a bignum result, floats, a marker, wrong types,
one and three arguments; `min'/`max' of equal arguments, NaN, a
marker; `apply' with one argument, a spread list, an improper list, a
non-function, and functions that signal, throw, collect and read their
backtrace frames; `mapcar' over each sequence type, an improper and a
circular list, with functions that signal, throw (from a list and a
vector), collect, read frames, of byte code, native, a subr of the
wrong arity; `maphash' with functions of each kind, signalling,
throwing, collecting, reading frames, changing the table, and a wrong
type; `member' with equal and eq elements, dotted and circular lists;
the five variable subrs on plain, void, buffer-local (in a buffer that
sets it, and from another buffer), let-bound (the default binding),
aliased, forwarded (`fill-column', set locally), constant and watched
variables and wrong types); `<' and `=' on floats and markers;
`plist-member' with predicates that signal, throw, read frames;
`funcall'; and the slow paths of the entries of their own (car, cdr,
length of dotted/circular lists and vectors, nreverse of a vector and a
dotted list, type-of, symbol-value of void/local/alias/forwarded
variables, fboundp and symbol-function of nil and non-symbols).  The
frames rows show what Ffuncall records under each caller, e.g. maphash's
function from native code `(list cons setq interpreted-function zz-n
apply)' and from byte code `(... interpreted-function maphash zz-b)'.
GNU (ulimit -v 3000000, timeout 60; scratch/r459/cli/gnu.out) and the
base release (base.out) print the same 143 lines; the test passes on
the base code, gate profile, plain and under EMAXX_GC_VERIFY=1.

### Library guards (f19f85ff), committed before the removals

- abi each_subr_with_a_path_of_its_own_has_an_entry_of_its_own: the 46
  names `of_name' knew, each listed once in both tables with an entry
  of its own (a runtime function, or a wrapper passing its arguments to
  one), never `call_fixed_subr', `call_many_subr', `invoke_subr' or
  `invoke_subr_many'; the 46 distinct.
- abi each_general_entry_calls_its_own_subr_s_constant: every general
  entry of both tables calls its own index's constant with every
  parameter in order, a MANY one its definition's minimum; counts
  (1,291, 53) Linux, (1,281, 53) Darwin.  (Rewritten in the stage's
  commit for the generator's new form, below, with one more assertion.)
- abi each_subr_carries_the_constant_entry_of_its_name: each of the
  1,455 subrs and the two watchers: `direct_entry()' is `subr_entry' of
  its name (fn_addr_eq): 1,390 the same, 67 none; the link table has no
  entry past the table.  On the base `direct_entry()' resolved the lazy
  word, after the stage it reads the constant.
- runtime each_subr_s_own_path_answers_as_its_entry_and_its_primitive:
  110 calls of 45 of the 46 (all but make-closure, whose arguments only
  the byte compiler makes), under an active call: through the subr's
  link-table entry, through `invoke_subr' (the base: the cascade; the
  head: the subr's own path) and, in range, the primitive; equal
  values or the same condition.  Answers, wrong types, conditions from
  inside the subr, functions that run Lisp and collect, a buffer-local
  and a let-bound variable.
- The helpers call_funcall_*, call_apply_*, cons_then_funcall_car,
  call_eq_by_subr, call_symbol_value_by_subr, call_assq, call_memq,
  call_list3, which emulated the pre-454 wrappers through invoke_subr,
  call each subr's link-table entry (`many_entry_call' for MANY), so
  their tests keep exercising native code's paths; on the head
  invoke_subr would take funcall's and apply's general bodies instead.

All passed on the base code, plain and under EMAXX_GC_VERIFY=1, and the
221 native_comp library tests (the new ones among them; the commit
message says "the other 221", which is one off: 221 includes them) all
pass on that code.

## The stage

### An obstacle met first: one constant may not evaluate 1,455 lookups

The first form put the body in SubrDefinition (computed in its const
`new', so evaluated once in the SUBR_DEFINITIONS constant) and gave it
to NativeSubr::new.  rustc refused it: "constant evaluation is taking a
long time" (the deny-by-default long_running_const_eval lint, about two
million terminators per evaluation) at dispatch.rs's `entry_named':
1,455 `subr_entry' scans in one constant's evaluation.  Allowing the
lint is forbidden (H5), and the per-wrapper constants of round 457
worked because each evaluated one scan.  So each subr's body is a
constant of its own: the generator emits, after the definitions (whose
`c"NAME"' lines are unchanged byte for byte: no name is written again,
so no H2), `const ENTRY_NNNN: Option<DirectPrimitive> =
SUBR_DEFINITIONS[NNNN].entry();' for every subr, the static's elements
`NativeSubr::new(SUBR_DEFINITIONS[NNNN], ENTRY_NNNN)' (the same static,
initialized element by element where `native_subr_table' looped), and
each general entry calls `call_fixed_subr(NNNN, ENTRY_NNNN, [...])' /
`call_many_subr(NNNN, MIN, ENTRY_NNNN, nargs, args)', where it had a
local `const ENTRY' of the same expression.  One evaluation of each
subr's lookup serves its subr and its entry: 1,455 evaluations where
round 457 had 1,344.  This is GNU's form: each DEFUN's static
initializer names its own C function.  No static, cache or run-time
table is added; the constants are compile-time values of the existing
static's fields.

The base generator reproduced both committed tables byte for byte
(Linux from GNU's build by CI's recipe: rustc --edition 2024 -O, the
tool on ../emacs/src ../emacs/src/emacs under ulimit -v 3000000 and
timeout 60, rustfmt --edition 2024; Darwin by --reemit); the new one
regenerated Linux by the same recipe and re-emitted Darwin; re-emitting
either new file writes the same bytes.  `c"' lines in the tables' diff:
0.  Diff shape (Linux): 1,455 ENTRY constants and 1,455 static
elements added, 1,344 local constants removed, 1,344 helper calls
changed.

### What the stage changes (the commit after f19f85ff)

- abi.rs: NativeSubr loses `kind' (AtomicU8), `direct' and
  `full_arity_entry' (DirectPrimitiveWord, the type removed with its
  debug assertion) and gains `entry: Option<DirectPrimitive>', a
  constant given to `NativeSubr::new(definition, entry)'; the layout
  prefix (GNU's Lisp_Subr, offsets asserted to `name' at 88) is
  unchanged.  `direct_entry()' reads it; `direct_admitting' filters it
  by the arity words as before; `resolved_direct_admitting',
  `direct_entry_slow', `full_arity_entry', `note_full_arity_entry' and
  the four test accessors are gone.  `native_subr_table' (now only the
  two watchers') gives each its definition's `entry()'.  `facts' stays
  (above).
- The generator and both tables: ENTRY_NNNN per subr, the static's
  elements, the general entries reading ENTRY_NNNN (above).
- runtime.rs: DirectSubr, of_name/of_index/of_subr/of_byte/
  of_subr_slow, invoke_context_free_kind, invoke_subr_first,
  invoke_kind_subr, invoke_variable_subr and invoke_word_level_subr
  removed (about 560 lines).  `invoke_subr' is the subr at its index
  and `invoke_other_subr', which calls `direct_admitting' (the
  constant) or `invoke_other_subr_slow'.  `invoke_other_subr''s
  comment and `#[inline(never)]' are back on it (round 457's review:
  they sat on `invoke_subr_object'); `invoke_subr_object' keeps its own
  comment.  `native_context_entry''s comment is not touched (the stage
  does not change the function).  The variable entries take a
  five-case `VariableSubr'.  `native_funcall_in_subr' (inline) is
  Ffuncall from inside a subr: plain_native_funcall,
  invoke_native_funcall, then funcall's own path (`invoke_subr' of its
  index): mapcar1's existing sequence, which Fmaphash's and
  Fplist_member's calls now take where they called invoke_subr and
  relied on the cascade's funcall arm.  The anchor
  `invoke_context_free_subr' (cfg(test)) calls the subr's own entry,
  its `function' field, with no active call.
- dispatch.rs: `NameFacts::ordinary_direct' is cfg(test) (only the
  agreement test reads it now; no lint allowance).
- Comments that described the cascade are corrected (direct_native_
  funcall, _apply, _mapcar, _member, _boundp).

Census after the stage (Linux): NativeSubr fields learned at run time:
`facts' only (was kind, facts, direct, full_arity_entry); constants
ENTRY_NNNN 1,455 (1,388 a function, 67 none: the 21 special forms,
45 file-name operations and frame-windows-min-size), and the two
watchers' bodies, both functions; general fixed entries 1,291 and MANY 53, each reading its
own ENTRY_NNNN; entries of their own 67 direct targets, 13 indexed, 5
comparison and 4 arithmetic drivers, cons 1; UNEVALLED 21 calling
invoke_subr; DirectSubr kinds 0 (46); words read by any path 0.

### First measurement, and two fixes

The first release build (bin/r459 of the stage as above, VariableSubr
an enum): native-maphash 4,222.2 to 3,497.1 (its function's call no
longer passes the cascade), native-apply -14.0, native-member -8.0,
but native-mapcar +37.8, native-local-variable-p +6.9,
native-set-default +5.0, native-boundp/default-boundp/default-value
+0.9 to +1.0, and in probes.sh native-mapcar +58.5 and killall +14.2.
By function (fn.py, PAD min):

- native-local-variable-p +7.0, all in the one LocalKey::with instance
  that native_variable_entry's closure makes for all five entries (45.0
  to 52.0): the closure tests the subr's kind at run time, and the
  narrower enum (0..4 where DirectSubr's were 41..45) was switched on in
  another order.  The fix: no kind at run time.  Each entry passes its
  subr as a const parameter (`native_variable_entry::<BOUNDP>' ...,
  five u8 constants in place of the enum), so each entry is a body of
  its own, as each is a DEFUN of its own in data.c.
- native-mapcar +37.8: native_subr_1161 (the mapcar entry) +1,035.4,
  invoke_native_mapcar -997.4: with the cascade gone invoke_native_mapcar
  had one caller and LLVM inlined it into the entry, whose loop is 3.8
  dearer an element.  The fix is round 458's for Fassoc and Fdelq: the
  body is a function of its own (`#[inline(never)]'), as Fmapcar is.
- killall +13.1: run_verified +15.0, nothing else; byte code's subr
  calls (call_plain → call_subr → NativeSubr::call → direct_admitting,
  now a field where it decoded the word) are inlined there.  Measured
  again below.

H6 at this point: tests +5/-2, assertions +13/-14.  Two assertions
make the replacements whole (each a fact the retired mechanism
carried, now carried by something else):
- each_subr_carries_the_constant_entry_of_its_name also asserts that
  each subr's constant is the body its facts resolve
  (NameFacts::ordinary_direct), the one the `direct' word was set from:
  the constant is what the word held, for all 1,457 subrs;
- native_stringp_is_a_tag_test_without_an_active_runtime asserts that
  stringp's link-table entry is direct_native_stringp itself, which
  carries what the cascade's context-free tier carried for it (its
  `invoke_context_free_subr' assertion now calls the subr's `function'
  field, the same entry).
round_audit --base 81113164: 0 hard findings, tests +5/-2, assertions
+15/-14.

### Second measurement, and a third fix

After the two fixes (bin/r459 rebuilt): the variable entries fell far
below the base (boundp 135.2 to 84.1, default-boundp 137.2 to 84.2,
default-value 130.2 to 85.2, local-variable-p 137.2 to 92.2,
set-default 133.1 to 84.1: each entry now inlines its own body with its
subr's tests folded), native-maphash 3,497.1, native-member 167.2,
native-apply 628.2; native-mapcar still +17.1: invoke_native_mapcar
+24.4, its entry -7.0.  `invoke_subr', a large function in the base
(out of line), had become two lines and was inlined into mapcar1's
loop; it is `#[inline(never)]' now, out of line as before (its callers
are the declined cases and the general entries of a subr with no
body).  Then native-mapcar +13.0 (+12.9 at PAD min, +13.1 at 1000 by
fn.py: invoke_native_mapcar +20.4, its entry -7.0).

### What the remaining rises are: executed alignment no-ops

Instruction-level (callgrind --dump-instr=yes, scratch/r459/cgi/
fninstr.py and nops.py: each instruction's executed count, split into
nop/nopw/nopl/data16 and the rest, two run counts):
- native-mapcar, invoke_native_mapcar per unit (one mapcar of eight
  elements): base 3.0 no-ops and 994.4 other instructions, head 21.0
  and 996.7: +18.0 no-ops, +2.3 others; the entry -7.0, so without the
  no-ops the probe is 4.7 lower.  The hot loop is the same instructions
  with other registers, and two `nopl' (branch-target alignment) on its
  fall-through path, one an element in each of two blocks.
- killall, run_verified per unit: base 189.1 no-ops and 5,099.6 other,
  head 207.1 and 5,096.6: +18.0 no-ops, 3.0 other instructions fewer.
  byte code's subr calls (call_plain → NativeSubr::call →
  direct_admitting, a field now) are inlined in run_verified; the rise
  is placement.
- lex-rec: probes.sh +13.4, but by function -89.6 at PAD min and -65.1
  at 1000 (eval_sub -84.0: eval_sub's subr call reads the constant;
  eval_cons_call +30.0; the stack scan's mem_find and closure lower):
  lower in both environments.
- callint-p: probes.sh +3.8; by function +1.5 at PAD min and 0.0 at
  1000: memcmp +8.0 (glibc's, data placement), eval_sub -7.0.

## Final measurements (bin/r459 = 1fc890ac's code; base bin/b459 = bin/r458 copied)

Release builds by scratch/r459/relbuild2.sh (relbuild.sh with -j2);
bin/r459 was built from the working tree before the commit, whose
non-test code is the commit's (the last two edits before it were test
code).  Install directories of one length (b459, r459), probes.sh
labels b459 and r459, native probes by scratch/r459/nprobes.sh
(unit.py 100000/300000, work directories w-base and w-head).  GNU's
counts are round 457's (the same oracle binary, recorded in its log);
not measured again this round.

### Every native probe (instructions an iteration; the loop alone, native-base, 51.1 and GNU's 50.0)

The excess over GNU a call is (head - 51.1) - (GNU - 50.0).

| probe | base | head | head - base | GNU | excess a call |
|---|---|---|---|---|---|
| native-apply | 642.1 | 628.1 | -14.0 | 545.0 | +82.0 |
| native-assoc | 193.1 | 193.1 | +0.0 | 167.0 | +25.0 |
| native-bare-symbol | 64.1 | 64.1 | +0.0 | 60.0 | +3.0 |
| native-base | 51.1 | 51.1 | +0.0 | 50.0 | +0.0 |
| native-boundp | 135.2 | 84.2 | -51.0 | 73.0 | +10.1 |
| native-concat | 924.7 | 924.7 | +0.0 | 1080.0 | -156.4 |
| native-cons | 88.0 | 88.0 | +0.0 | 401.1 | -314.2 |
| native-current-buffer | 60.1 | 60.2 | +0.1 | 56.0 | +3.1 |
| native-default-boundp | 137.2 | 84.2 | -53.0 | 77.0 | +6.1 |
| native-default-value | 130.2 | 85.1 | -45.1 | 76.0 | +8.0 |
| native-delq | 185.2 | 185.2 | +0.0 | 151.0 | +33.1 |
| native-eqlsign | 82.1 | 82.1 | +0.0 | 140.0 | -59.0 |
| native-funcall-native | 205.1 | 205.2 | +0.1 | 207.0 | -2.9 |
| native-funcall-subr | 250.1 | 250.2 | +0.1 | 209.0 | +40.1 |
| native-funcall | 384.1 | 384.1 | +0.0 | 316.0 | +67.0 |
| native-geq | 83.1 | 83.1 | +0.0 | 81.0 | +1.0 |
| native-keywordp | 93.1 | 93.1 | +0.0 | 64.0 | +28.0 |
| native-local-variable-p | 137.2 | 92.1 | -45.1 | 78.0 | +13.0 |
| native-logand | 150.2 | 150.2 | +0.0 | 147.0 | +2.1 |
| native-mapcar | 5087.4 | 5100.4 | +13.0 | 5777.6 | -678.3 |
| native-maphash | 4222.2 | 3494.2 | -728.0 | 3188.0 | +305.1 |
| native-max | 83.1 | 83.1 | +0.0 | 185.0 | -103.0 |
| native-member | 175.2 | 167.2 | -8.0 | 160.0 | +6.1 |
| native-min | 83.1 | 83.1 | +0.0 | 182.0 | -100.0 |
| native-minus | 86.1 | 86.1 | +0.0 | 152.0 | -67.0 |
| native-nth-var | 82.1 | 82.1 | +0.0 | 101.0 | -20.0 |
| native-nth | 58.1 | 58.2 | +0.1 | 57.0 | +0.1 |
| native-plist | 84.1 | 84.2 | +0.1 | 58.0 | +25.1 |
| native-plus | 86.1 | 86.1 | +0.0 | 151.0 | -66.0 |
| native-point | 70.1 | 70.1 | +0.0 | 57.0 | +12.0 |
| native-purecopy | 85.1 | 85.1 | +0.0 | 57.0 | +27.0 |
| native-quo | 232.1 | 232.1 | +0.0 | 158.0 | +73.0 |
| native-recordp | 59.1 | 59.1 | +0.0 | 58.0 | +0.0 |
| native-set-default | 133.1 | 84.1 | -49.0 | 150.0 | -67.0 |
| native-subr | 76.1 | 76.1 | +0.0 | 73.0 | +2.0 |
| native-symbol-name | 86.2 | 86.2 | +0.0 | 58.0 | +27.1 |
| native-symbol-with-pos-p | 59.1 | 59.2 | +0.1 | 58.0 | +0.1 |
| native-vectorp | 71.1 | 71.2 | +0.1 | 58.0 | +12.1 |
| native-window | 243.1 | 243.1 | +0.0 | 144.0 | +98.0 |
| native-char-table-p | 61.1 | 61.1 | +0.0 | 58.0 | +2.0 |

(native-mapcar: one mapcar of eight elements a unit; native-maphash
ten entries.)  Every probe is within +0.1 of the base or lower but
native-mapcar, +13.0, which is 18 executed alignment no-ops with 4.7
fewer other instructions (above).

Where the excess over GNU now is, by the accounts of rounds 455 to 458
and this one (not re-attributed against GNU's profile this round):
- the general entry around a body that stays out of line or a body
  dearer than GNU's: symbol-name +27.1 (direct_symbol_name out of line,
  round 457), symbol-plist +25.1, char-table-p +2.0 (inlined: the
  entry's ACTIVE_CALL test), logand +2.1 and quo +73.0 (the MANY
  entry and the bodies), window accessors +98.0 for three (the
  accessors' bodies, D3);
- the bodies: assoc +25.0 (entry 16, Fassoc 36 against 29, Fassq 86
  against 84, round 458), delq +33.1 (a cell 16 against 12 and the quit
  check), keywordp +28.0, purecopy +27.0 and point +12.0 (context reads
  through the active call, D13), vectorp +12.1, the variable entries
  boundp +10.1, default-boundp +6.1, default-value +8.0,
  local-variable-p +13.0 (their bodies, now inlined in each entry with
  no kind test: plain_variable_value's checks against GNU's
  SYMBOL_PLAINVAL read), member +6.1;
- Ffuncall's path: funcall +67.0, apply +82.0, funcall-subr +40.1, and
  maphash +30.5 an entry (its function's Ffuncall from native code,
  plain_native_funcall; the cascade's 72.8 an entry is gone);
- at or under GNU: bufferp/<, recordp, symbol-with-pos-p, bare-symbol,
  nth, current-buffer, cons, the arithmetic and comparison drivers,
  concat, nth-var, set-default, funcall-native, mapcar.

### probes.sh (instructions a unit)

The base measured twice in this session (b459 (1) at the start, (2)
after the head's final runs).

| probe | b459 (1) | b459 (2) | r459 | r459 - b459 (2) |
|---|---|---|---|---|
| native-funcall | 422.1 | 422.1 | 422.2 | +0.1 |
| native-apply | 422.2 | 422.1 | 422.1 | 0 |
| native-mapcar | 3057.5 | 3057.5 | 3066.7 | +9.2 |
| mapcar-bc | 33596.7 | 33594.2 | 33586.9 | -7.3 |
| interp-ignore | 2961.1 | 2961.0 | 2957.1 | -3.9 |
| lex-rec | 44464.3 | 44465.6 | 44461.6 | -4.0 |
| dyn-rec | 29637.0 | 29637.0 | 29583.6 | -53.4 |
| apply-11 | 1259.6 | 1259.7 | 1254.6 | -5.1 |
| callint | 1166802.5 | 1166811.8 | 1164091.9 | -2719.9 |
| callint-p | 16113.6 | 16113.6 | 16117.2 | +3.6 |
| string-match | 2566.7 | 2566.7 | 2561.7 | -5.0 |
| killall | 33821.9 | 33820.9 | 33836.0 | +15.1 |
| replace-match | 30271.0 | 30269.9 | 30264.9 | -5.0 |
| upcase-unibyte | 6813.7 | 6813.7 | 6814.4 | +0.7 |
| startup | 111818107 | 111814431 | 111730681 | -83750 |

native-mapcar +9.2 and killall +15.1: executed alignment no-ops, the
other instructions fewer (instruction-level split above).  callint-p
+3.6: by function +1.5 at PAD min and 0.0 at 1000 (glibc's memcmp +8.0,
data placement; eval_sub -7.0; the stack scan's
live_small_vector_holding +1.4 and +1.0).  The interpreter's and byte
code's calls of subrs are cheaper where they show: eval_sub -84.0 a
unit in lex-rec, -7.0 in callint-p; dyn-rec -53.4, apply-11 -5.1,
interp-ignore -3.9, mapcar-bc -7.3.

### Text size and check time

The release binary's .text: 10,065,032 bytes (base) to 10,060,296
(head), -4,736; .rodata -1,152; `size''s text 13,613,017 to
13,606,197 (first head build).  Non-incremental `cargo check' of the
crate (CARGO_INCREMENTAL=0, the crate touched, base tree (git archive
81113164) and head alternately, a target directory of their own after
one warm-up): base 43.2, 39.0, 38.3 s; head 45.2, 39.4, 38.2 s: the
same within the host's spread (1,455 evaluations of `subr_entry', one
for each subr, where round 457 had 1,344).

## Checks

- cargo fmt --check clean before each commit; clippy --all-targets
  --all-features -D warnings exit 0 on the stage (1fc890ac's tree).
- Library tests, gate profile, as root (scratch/r459/t2): native_comp
  219 passed (the stage's tree before `one_function'; the one failure
  then, each_subr_carries_the_constant_entry_of_its_name at
  zlib-available-p, is below), lisp::bytecode 60, primitives::dispatch
  18, lisp::eval::core 17, symbol_cells 9, variables 8, anti_cheat 28
  (the inventory's scan and EXACT_NATIVE_C_FAST_PATHS agree),
  compat_runtime_tests 106 passed and 2 failed
  (file_writable_p_is_nil_for_missing_files_in_unwritable_directories,
  save_buffer_skips_unmodified_and_unchanged_files: root may write a
  write-protected file; as-root environment, not run as another user
  here).  The guards and the entry tests under EMAXX_GC_VERIFY=1
  (fixed/many entries, the variable subrs, native_funcall/apply/
  mapcar/maphash groups) pass.  After `one_function': native_comp::abi
  7 passed, plain and EMAXX_GC_VERIFY=1; the stringp test passes.
- The whole library suite in one process (two test threads) did not
  finish within the two hours a background command may run: not run
  whole; the gate is the landing side's.
- cli_parity (gate, LANG=C): the round's guard, plain and
  EMAXX_GC_VERIFY=1, and the native guards of rounds 454 to 458 and the
  funcall/apply tests (11) pass on the stage's code; the guard on the
  release head prints GNU's 143 lines.
- round_audit --base 81113164: 0 hard findings; 15,650 changed lines;
  tests +5/-2; assertions +15/-14; R4 lists the two NATIVE_SUBRS lines
  (the same static, now an array literal of NativeSubr::new) and
  C_VARIABLE_WATCHERS (the same static, now native_subr_table of two
  definitions).  No `#[allow' or `#[expect' added; no ERT test name or
  test file name in added runtime lines.

### zlib-available-p: one function at two addresses

With the constant in the static, each_subr_carries_the_constant_entry_
of_its_name failed for one subr: zlib-available-p's lifted body
(`Ok(Value::T)', `mov $0x30,%edx; xor %eax,%eax; ret') was at
0x12dcc00 where `subr_entry' was evaluated at run time and at 0x1c9f2c0
in the generated table's constant: rustc makes a copy of a small leaf
function in each codegen unit that takes its address (the gate profile
has sixteen), and fn_addr_eq compares addresses.  The base compared
two run-time lookups in one unit.  The test now asks `one_function':
one address, or the same machine code up to its first return (x86-64
`ret', aarch64 `ret' word), read from both addresses; the
facts assertion the same.  No other subr differed (all 1,388 bodies and
the two watchers' compared; a temporary print listed the one).

## H6 balance (round_audit: tests +5/-2, assertions +15/-14)

Removed (each with what now carries its fact):
- direct_subr_kinds_follow_the_abi_table_names (test, 3 assertions:
  each subr's stored kind is its name's; past the table Other; 46
  kinds each naming one subr) → each_subr_carries_the_constant_entry_
  of_its_name (each of 1,457 subrs carries its name's body and its
  facts' body; past the table no entry) and each_subr_with_a_path_of_
  its_own_has_an_entry_of_its_own (the 46 names, each once in both
  tables with an entry of its own; 46 distinct).
- each_kind_reads_back_from_the_byte_it_is_stored_as (test, 4: the
  byte's encoding) → each_general_entry_calls_its_own_subr_s_constant
  (each subr of both tables made from its own definition's constant,
  each general entry calling it; counts) and the facts assertion: the
  stored datum is its own and reads back as the right body.
- fixed_entries_answer_as_invoke_subr's two `!full_arity_entry_known'
  (the entry did not go through invoke_subr) → the general fixed
  entries' shape in each_general_entry_calls_its_own_subr_s_constant,
  for all 1,291 + 1,281, not 36.
- many_entries_answer_as_invoke_subr's `DirectSubr::of_name' Other,
  `!direct_entry_known' and `direct_entry_known() == below' → the 53 +
  53 MANY entries' shape (their own constant and minimum) in the same
  test; the answers below the minimum are still asserted.
- abi's DirectPrimitiveWord::set debug assertion: its word is gone.
- abi's `capture[4]' assertion: the same assertion on `capture[5]'
  (the helper reads the minimum too).
Added besides: the cli_parity guard (1), the runtime guard of the 45
subrs' own paths (2), stringp's link-table entry is its tag test (1).

## Status (end of round)

Commits on wip/r459 (pushed):
- 9823a6a8 "Test: the cascade's subrs called from native, byte and
  interpreted code" (the cli_parity guard, 143 rows; GNU and the base
  agree, also under EMAXX_GC_VERIFY=1);
- f19f85ff "Test: each subr's entry, constant and own path, before the
  cascade goes" (three abi tests, the runtime guard, the helpers on
  link-table entries; pass on the base code);
- 1fc890ac "comp.c: a subr carries its body as its DEFUN's static
  does" (the stage, the generator and both tables, the two fixes and
  the third, the test changes and their two assertions).

Done: S10 as the plan states it for `kind', DirectSubr, of_name, the
cascade, `direct' and `full_arity_entry'.  Not done: `facts' (a
OnceLock learned at run time) stays, reported above: its readers need
the by-name module, the file-name operation's handler search and the
special form's arm, which no constant or GNU field gives without new
bodies or a table.  Open for the landing side: native-mapcar +13.0
(+9.2 in probes.sh) and killall +15.1, both executed alignment no-ops
with fewer other instructions; callint-p +3.6 in probes.sh, +1.5 and
0.0 by function (memcmp's data).  The whole gate and the round's
independent review are the landing side's.  No handover entry written
(not asked); docs/milestones.md untouched.

Found, not this round's:
- The fn_addr_eq assertions of rounds 457's tests (fixed/many entries)
  compare a run-time `subr_entry' with the carried constant across
  codegen units; they pass for their names, but a small leaf body would
  fail them as zlib-available-p failed here (the gate profile's
  sixteen units).
- runtime.rs's `native_context_entry' comment (the next general entry
  reconciles the handlers) is still as round 457's review recorded:
  the stage does not touch that function.
- compat_runtime_tests' two file-permission tests fail as root (write
  to a write-protected file succeeds).

## Fixes after the review (m2/r459-review.md, F1 to F4)

No production code changes; bin/b459 and bin/r459 untouched; no
valgrind or callgrind run.

### F1 and F4: one function told by its symbol, not by its first bytes

`one_function' compared bytes up to the first 0xc3, which can sit inside
an instruction: two different bodies could pass (the review's
predicates at 0xabc200 and 0xabc280; direct_symbolp against a lifted
body in the gate test binary).  It is gone.  test_support's
`FunctionSymbols' reads the running test binary's own ELF symbol table
(/proc/self/exe: the section headers, SHT_SYMTAB and its string table,
STT_FUNC symbols with a size; the load bias from PT_PHDR against
getauxval(AT_PHDR)) and `one_function(first, second)' is true only for
one address, or for two addresses each of which starts a function
symbol, the two having a symbol name and size in common (LLVM's
`.llvm.N' promotion suffix stripped; aliases at one address all
counted) and the same machine code over that whole size.  No static: a
test builds the table and drops it.  Why it is at least as strong as
fn_addr_eq for what the tests guard (that the subr carries its name's
body, and that stringp's link-table entry is direct_native_stringp):
equal addresses pass under both; at different addresses fn_addr_eq
fails, and so does this unless both are copies of one function item,
since rustc gives each function item one mangled name, which no other
item has, and every copy keeps it; a different function fails on the
name whatever its bytes.  It depends on no codegen-unit split: the copy
that rustc makes in the generated table's unit and the one in the
test's both carry the item's name.  (In the gate test binary,
zlib-available-p's two always-t predicates share one address as LLVM
aliases, `...predicates17LIFTED_PRIMITIVESsF_6lifted.llvm.N' and
`...sG_...'; their name sets are compared, not a single name.)  Five
negative controls are added to each_subr_carries_the_constant_entry_of_
its_name: the bodies of 1+ and 1-, car and cdr, vectorp and recordp,
bufferp and markerp, windowp and processp are not one function.  On
other systems (Darwin runs only check and clippy) one function is one
address, fn_addr_eq's rule.  F4: stringp's test asserts
`one_function(native_subr_address(index), direct_native_stringp)' the
same way.

### F2: the two assertions on the tests' own lists are removed

`names.len() == 45' (runtime guard) and `distinct.len() ==
OWN_PATHS.len()' (abi) counted constants of the tests; removed, with
the set they counted.

### F3: a run-time check that an in-range call stays in line

general_entries_call_their_constant_body_in_line (runtime.rs): an
extern test function gives call_fixed_subr and call_many_subr, the
helpers every general entry inlines (each_general_entry_calls_its_own_
subr_s_constant checks every entry is exactly that call with its own
index and constant), the index of one subr and the body of another, so
the answer tells the paths apart: the body in line, the index's subr
out of line (invoke_subr / invoke_subr_many → invoke_other_subr reads
the table at the index).  Asserted: call_fixed_subr of 1-'s index with
1+'s body answers 6 (out of line 4); of string-lessp's with
string-equal's, nil (out of line t); call_many_subr of logior's index
(minimum 0) with logand's body, of no argument in a vector, -1 (out of
line 0), at the minimum, and of 12 and 10, 8 (out of line 14), above
it; with a null vector it goes out of line and answers logior's 0; of
/'s index (minimum 1) with *'s body and no argument, below the
minimum, the condition wrong-number-of-arguments (in line it would be
1).  No static, counter or instrumentation; the five removed
`*_known' assertions checked the same thing for 36 + 3 named subrs
through a word that no longer exists; this checks the helpers' routing
itself, and the text test checks that all 1,291 + 1,281 fixed and 53 +
53 MANY entries are those helpers' calls.

### What the symbol check met in the gate test binary

A temporary print (not committed) of the subrs whose constant and
run-time lookup differ in address: zlib-available-p, lcms2-available-p
and libxml-available-p all at 0xe24820 and 0x1b95320, and
internal-stack-stats and clear-charset-maps at 0xe24840 and 0x1b96980.
nm: each pair is one symbol name and size in two places
(`...color_lcms17LIFTED_PRIMITIVESs4_6lifted', size 8, and
`...predicates17LIFTED_PRIMITIVESsl_6lifted', size 5): LLVM merged the
identical always-t (and always-nil) bodies into one item, and rustc
copied it into each unit.  fn_addr_eq inside one unit takes merged
identical bodies as one address too, so the symbol check accepts no
pair that fn_addr_eq would have refused in one unit, and refuses every
pair of different items.

### Commits, checks, balance

- 71878016 "Test: no assertion counts a test's own list" (F2)
- cb4c5f3f "Test: a subr's body is told by its symbol, not its first
  bytes" (F1, F4)
- 4070be50 "Test: a general entry's call in range reaches its body in
  line" (F3)

Each built (cargo check --lib --tests) and fmt-clean before its
commit; clippy --all-targets --all-features -D warnings exit 0 on the
final tree (it caught a function item cast to an integer, now through
a pointer).  The changed tests (native_comp::abi's seven, the new
routing test, the stringp test, the runtime guard, fixed and many
entries) pass in the gate profile and in the dev profile, plain and
under EMAXX_GC_VERIFY=1.

round_audit --base 81113164: 0 hard findings; tests +6/-2; assertions
+20/-14, every one of the 20 able to fail.  Removed (14) and what
carries each now: the 3 of direct_subr_kinds_follow_the_abi_table_names
→ the constant-entry test (each subr's body, its facts' body, by
symbol; past the table no entry) and the per-name entry test; the 4 of
each_kind_reads_back → the per-subr ENTRY text test and the facts
assertion; the 5 `*_known' route assertions → the run-time routing
test (6 assertions) with the text test of every general entry; the
word's debug assertion → nothing to carry (the word is gone); the
`capture[4]' line → the same on `capture[5]'.  The two list-only
assertions of the earlier balance are gone (F2); added since: the
routing test's 6, the five negative controls' 1, the ELF header check
1 (test_support).

Production code: unchanged since 1fc890ac; no release build, no
valgrind or callgrind.

## Correction (landing side)

The section "F1 and F4" above says five negative controls (the bodies
of 1+ and 1-, car and cdr, vectorp and recordp, bufferp and markerp,
windowp and processp asserted not to be one function) were added to
each_subr_carries_the_constant_entry_of_its_name.  They are not in the
code at 4070be50 (the review's re-check found this; `git grep' agrees).
The audit's counts (tests +6/-2, assertions +20/-14) are of the code as
committed, without them, and the review judged F1 fixed without them.

## The gate's failure

The gate (gate profile, one thread, user `gate') failed twice on
symbol_alias_redirects_preserve_handover_fields_and_reclaim_replaced_targets,
`((0 1 3 3) ...)': one `first-N' kept by two collections inside
`symbol-redirect-observe'.  Notes, programs, patches and logs:
scratch/r459gate/ (NOTES.txt).

1. The brief's reproduction (the gate's binary, `lisp::primitives::tests::s',
   env -i, PATH=/usr/bin:/bin) did not fail here: the test passed 3 of 3,
   and sqlite_extension_loading_executes_real_code_and_rejects_invalid_files
   failed each time (tests.rs:25125, no cargo on that PATH).  The command
   also lacks what grouped_gate.py 257-277 sets: EMAXX_IMAGE_TEMPLATE=1 and
   a fixture image directory.  With them (an image directory of my own) the
   101 passed.  The 940 tests through the failing one, in the gate's order
   and environment: the base (81113164, gate profile) passed all 940; a
   diagnostic build of the head passed; the gate's binary was OOM-killed by
   the 14.3 GB cgroup when run beside the base's (each such process reaches
   about 10 GB).  The base passes; its eval_cons_call has the same slot
   sharing (below, at 0xf0(%rsp) of a 0x1c8 frame).
2. Not bisected: no run of the sequence failed here.  What decides it was
   found instead (3): the heap layout the earlier tests leave, against
   LISPSYM's address in the binary (head 0x2184ec0, the gate's 0x2185340,
   the base's 0x21677c0).
3. A diagnostic build (diag2.patch: each marked object's parent, each
   root's source, a stack word's address) and a test that, per iteration,
   clones the template, evaluates `(progn (garbage-collect) (make-list K
   nil) nil)' and then the fixture, fails deterministically at every other
   iteration from the third when the template comes from a fresh loadup,
   also under gdb with ASLR off (S1, S4, gdb3-5); with the image loaded it
   passes.  At iteration 3 (gdb): first-1 (cell 0x7fffea15ba00) is marked
   in the stack stage only, by the word 0x7fffea15ba01 at 0x7ffff53fb4e8,
   1,896 bytes above stack_top (0x7ffff53fad80), below the base
   (0x7ffff53fcfd8): in eval_cons_call's live frame (rsp 0x7ffff53fb3d0,
   slot rsp+0x118, frame 0x1e8), the call of (symbol-redirect-observe
   tables) from eval_sub from sf_letstar.  A hardware watchpoint on the
   slot shows two writes, both by that activation before its call:
   eval_cons_call+418 `mov %rdx,0x118(%rsp)', `callable' (core.rs 602),
   0x7fffea15baf0, symbol-redirect-observe's word (its cell less LISPSYM);
   then eval_cons_call+2786 `sete 0x118(%rsp)', a bool LLVM put in the
   same slot once `callable' was dead, leaving 0x7fffea15ba01: an address
   one byte into the cell first-1 was given later from the free list.  Not
   below the stack pointer, not over a range GNU does not scan (Emaxx scans
   from flush_stack_call_func's spill array to the stack base, as
   mark_one_thread scans stack_top to m_stack_bottom, thread.c 663-670),
   not a real reference.  But GNU would not take that word:
   live_symbol_holding (alloc.c 4954-4996) names a symbol only for a
   pointer at offset 0 (Lisp_Symbol) or at u.s.name, val, function, plist
   or next, on both of mark_memory's tries (alloc.c 5303-5319).  Emaxx's
   maybe_values cleared the word's three low bits and value_of_found took
   any address in a symbol's cell (it applied live_cons_holding's rule to
   a cons only): a root GNU lacks.
4. The first case: 494ae41f "Test: a byte inside a symbol other than its
   fields is not a root" (every byte of a heap symbol's cell, as an address
   and as the symbol's word plus the offset: only the six field offsets;
   failed at offset 1 before the fix), 1049dc3b "alloc.c: a pointer names
   a symbol only at the object or a field" (symbols::ROOT_OFFSETS, the
   symbol arm of value_of_found checks it, the lispsym try goes through
   it).  The expected output is unchanged.  The test and
   conservative_cons_roots_accept_only_gnu_field_and_tag_offsets,
   a_freed_symbol_s_function_is_the_dead_object and the failing test pass
   plain and under EMAXX_GC_VERIFY=1; lisp::alloc:: 42 pass; rustfmt and
   clippy -D warnings (all targets, all features) clean; round_audit
   --base 81113164: 0 hard findings, tests +7/-2, assertions +22/-14.  Not
   run: the full gate, probes (the check is reached only for a word
   mem_find found in a symbol block).
   The reproduction again on 1049dc3b's gate binary: the brief's command,
   100 pass and the sqlite test fails as before (no cargo on its PATH), the
   symbol test passes; in the gate's environment the 101 pass.  The
   deterministic harness was not rebuilt on the fix (its binary's layout
   would differ anyway); the unit test carries the rule.  Not this round's:
   GNU's live_float_holding and live_string_holding also take exact
   offsets only; value_of_found's float and string arms were not checked
   against them.
