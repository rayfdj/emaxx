# Round 469: the D4 stage S19, `facts' and the run-time subr indexes

Worktree /home/user/emaxx-r469, branch wip/r469, base 5393eb37 (the tree of
3e80e7ab plus a comment and HANDOVER; base release bin/b469a).

## 1. Census (before)

- Subrs in the Linux table: 1,455; with a constant body (`ENTRY_NNNN`
  Some) 1,388, with none 67 (abi.rs's pinned test counts 1,390 and 67:
  the two alloc.c watchers carry a body too).
- The 67, from the generated table and `FILE_NAME_HANDLER_OPERATIONS`
  (system.rs): the 21 UNEVALLED subrs (save-restriction,
  save-current-buffer, save-excursion, interactive, condition-case,
  unwind-protect, catch, while, let*, let, defconst, defvar, function,
  quote, setq, prog1, progn, cond, if, and, or); the 45 names of
  FILE_NAME_HANDLER_OPERATIONS that are subrs (the table names 71; 26 are
  Lisp functions: copy-directory, file-equal-p, file-in-directory-p,
  start-file-process, process-file, abbreviate-file-name,
  byte-compiler-base-file-name, file-name-sans-versions, file-remote-p,
  delete-directory, delete-file, diff-latest-backup-file,
  dired-compress-file, dired-uncache, file-local-copy,
  file-ownership-preserved-p, file-truename, find-backup-file-name,
  insert-directory, make-directory, make-nearby-temp-file,
  make-temp-file, vc-registered, shell-command,
  temporary-file-directory, make-auto-save-file-name); and
  `frame-windows-min-size' (frame.c 310, a placeholder no module arm
  has; window.el's defun replaces it in the dumped image, in GNU and
  Emaxx alike, so Lisp reaches the C subr only before window.el loads).
- The readers of `facts' (NativeSubr's OnceLock<NameFacts>):
  abi.rs `NativeSubr::facts', `call_by_facts', `BuiltinRef::facts';
  core.rs eval_cons's UNEVALLED arm (`native_form'), eval_fixed_subr and
  eval_many_subr's no-body arm (`call_with_facts_arity_checked'),
  eval_call's UNEVALLED arm (`native_form'), finish_eval_call (both
  arms), the funcall path's DirectBuiltin arm and `call_function_value's
  BuiltinFunc arm.  abi.rs's protected test reads `subr.facts()'.
- Not the subrs' path, left alone: `name_facts' (dispatch.rs, a
  thread-local HashMap of NameFacts by name) behind `primitives::call'
  by name (328 call sites in Rust code calling a primitive by its name)
  and `is_builtin' (17), and vm.rs's PRIM_FACTS (256 OnceLock slots of
  the same facts for byte code's calls by name).  Both predate S19 and
  are a mechanism of their own (A2.3 too); the plan's S19 names neither.

- `OnceLock<usize>' lines (grep finds 19): runtime.rs 3382-3394, thirteen
  statics, each a subr index (car, cdr, type-of, symbol-value, nreverse,
  funcall, length, fboundp, aref, char-table-extra-slot, aset,
  autoload-do-load, symbol-function); runtime.rs 5446, 5762 and 6260,
  three function-local `FUNCALL_SUBR_INDEX' statics, subr indexes; 3365
  `slow_unary_subr''s parameter type and 3373 `subr_index''s, not
  statics; interactive.rs 326 `SIGSEGV_STACK', the address of the
  alternate signal stack (sysdep.c's sigsegv_stack), not a subr index,
  left alone.  So 16 subr indexes, as the plan counts.

## 2. The guard

Searched first: cli_parity has `file_primitives_keep_their_expanded_names_
across_handlers' (five operations, interpreted, one handler), a
kill-buffer/unlock-file row, `find-file-name-handler' rows; and one row
of `(funcall 'if 1)' (invalid-function).  No guard calls a file-name
operation from native code, byte code, `funcall' or `apply', nor a
special form through `funcall'/`apply' from native code or byte code,
nor `frame-windows-min-size' at all.  The S0 agreement harness
(src/bin/compat-harness.rs) compares subrs' answers, not handlers.

Two cli_parity tests (tests/cli_parity.rs after round 468's guard):

- `file_name_operations_search_their_handlers_as_their_defuns_from_each_
  caller': the 45 operations, four settings each (a recording handler
  that answers, a recording handler that signals after letting the
  expansions through, no handler, the handler with an argument of a
  wrong type after a file name), seven callers each (native direct with
  the whole arity, byte code direct, interpreted direct, native and
  byte-code `funcall' with the given arguments, native and interpreted
  `apply'), with the handler's log in order and the buffer's size and
  visited file; then `insert-file-contents' into a read-only buffer.
  187 lines; GNU and the base print the same.
- `special_forms_and_frame_windows_min_size_answer_as_their_defuns_from_
  each_caller': the 21 special forms through native, byte-code and
  interpreted `eval' (lexical) and interpreted `eval' (dynamic): forms
  reading their own frames ((nil if (t (zz-frame) 2)) and the like), too
  few and too many arguments, dotted lists; `funcall' and `apply' of each
  by symbol and as the subr from native, byte-code and interpreted
  callers (invalid-function with the subr), `func-arity',
  `special-form-p'; `frame-windows-min-size' from four callers and with
  five arguments.  122 lines; GNU and the base print the same.

Found, not this round's: filelock.c's Funlock_file answers nil after its
handler's call (691-694); Emaxx answers the handler's value.  The guard
does not print that answer (an expected value must be GNU's, and the
base differs); the row's handler log is still compared.

Both guards pass on the base build (gate profile, the worktree at
5393eb37 plus the test), plain and under EMAXX_GC_VERIFY=1 (37.9 s and
39.8 s).  Committed as a86b2d32.

Also seen while writing the guard: natively compiled `(funcall 'if t 1
2)' answers 1 on GNU and Emaxx: byte-opt's byte-optimize-funcall turns a
funcall of a quoted symbol into the call itself, so native code never
reaches a special form's freloc entry (`native_subr_NNNN' of an
UNEVALLED subr, which calls `invoke_subr'); no Lisp reaches it.

## 3. abi.rs's protected test and the plan's 46 DirectPrimitive bodies

`each_subr_carries_the_constant_entry_of_its_name' (not to be changed)
asserts, for every subr, that `subr_entry(name)' and `direct_entry()'
are both Some (one function) or both None, that `direct_entry()' is the
body `subr.facts().ordinary_direct()' resolves, and on Linux x86_64
`(entries, none) == (1_390, 67)'.  So:

- A special form's body as the union's `unevalled' keeps the test: its
  `subr_entry' (Option<DirectPrimitive>) is None, its `direct_entry()'
  reads no `direct' member under max_args == UNEVALLED and answers None,
  and its facts' `ordinary_direct' is None.  The count stays 1,390/67.
- A file-name operation's or `frame-windows-min-size''s body as its
  constant entry (a DirectPrimitive, as the plan says) makes
  `direct_entry()' Some for 46 subrs: with `subr_entry' None the test
  panics ("its name's entry false, the one it carries true"); with
  `subr_entry' Some too the count is (1,436, 21) against the pinned
  (1,390, 67).  No other form passes: the union has no member but
  `direct' for a subr that evaluates its arguments, and nothing else of
  GNU's struct tells such a subr's body from another's.  The test also
  reads `subr.facts()' itself, so `facts' cannot leave NativeSubr while
  it stands.  Shown by a scratch build in 6 below.

So, by the brief's rule, the 46 bodies are dropped and reported; the 46
keep their run-time path through `facts' (the handler search by name and
the module arm), and with it `facts', `NameFacts' and
`DispatchModule::for_name' stay on the subrs' path for those 46 alone.
What is done: the guard; the 21 special forms' DEFUNs as
UnevalledPrimitive bodies, each its subr's constant entry; NativeSubr's
entry as GNU's union read under max_args == UNEVALLED; the special
forms' arm out of `facts' (NameFacts::native_form and NativeForm gone);
the 16 run-time subr indexes as generator constants.

## 4. The special forms' DEFUNs (commit 2)

core.rs: `define_native_forms!' (the NativeForm enum, `for_name' and
`eval_native_form''s match) becomes `define_special_forms!': a module
`special_forms' of 21 functions `fn(&mut Interpreter, Value, &mut Env)
-> Result<Value, LispError>' (eval.c's Fquote ... Fsave_restriction,
each calling the evaluator's arm it called before; Finteractive answers
nil as GNU's does), and `special_form_entry', a const fn of the name, as
`subr_entry' is for the others (21 comparisons when a constant is
evaluated; no table: the list was the enum's match).  dispatch.rs:
`UnevalledPrimitive', beside `DirectPrimitive'.  In this commit the
facts' `native_form' holds the body (found by name at the first use, as
the enum's variant was) and both readers call it.

eval_special_form's shortcut for `quote' and `function' (no frame for one
argument, an Emaxx shortcut of the base, kept) told them by the enum's
variant; it now compares the subr with eval.c's Squote and Sfunction,
`NATIVE_SUBRS[SQUOTE]' and `[SFUNCTION]', index constants the generator
emits as it emitted SBACKTRACE_EVAL (its NAMED_SUBRS list, the dev
tool's).  A function pointer comparison is not used: rustc copies a
small body into each codegen unit that takes its address (round 459).
The Linux table regenerated by CI's recipe (the generator on
/home/user/emacs/src and its binary) is byte-identical to `--reemit''s;
the Darwin table by `--reemit'.

Commit 2 (7d494542): cargo check, clippy `--all-targets --all-features
-D warnings', fmt clean; `cargo test --profile gate --lib native_comp'
234 passed (abi.rs's protected test among them); the guards and round
4xx's `a_macros_and_a_special_forms_frames_keep_the_head_and_the_
arguments_of_the_call' pass, plain and under EMAXX_GC_VERIFY=1.

## 5. The union and the readers (commit 3)

abi.rs: NativeSubr's `entry' is `SubrFunction', a Rust union of
`direct: Option<DirectPrimitive>' (GNU's a0..a8 and aMANY, one function
of the argument slice; the Option for the 46 subrs that still have no
body, see 3) and `unevalled: UnevalledPrimitive' (aUNEVALLED).  No tag:
`max_args' tells the member, as GNU's callers tell it.  The invariant
(a subr whose max_args is UNEVALLED holds `unevalled', any other
`direct') is kept by the two constructors, `NativeSubr::new' (asserts
the maximum is a count or MANY) and `NativeSubr::special_form' (asserts
UNEVALLED), both const, so a table that broke it fails to compile; the
generator emits `special_form' with `ENTRY_NNNN: UnevalledPrimitive =
SUBR_DEFINITIONS[N].special_form_entry()' (which asserts UNEVALLED and
panics at compile time for an UNEVALLED name with no DEFUN) for the 21,
`new' as before for the rest.  The reads, each sound by that invariant:
- `direct_admitting' (invoke_other_subr, NativeSubr::call): reads
  `direct' only past funcall_subr's own tests (eval.c 3139-3143, 3182):
  count >= min_args and (count <= max_args, signed, or max_args == MANY);
  no count is <= -1, so UNEVALLED is never admitted.  The base's test was
  `maximum < 0 || count <= maximum', which admitted UNEVALLED (harmless
  then: its entry was None).  Same instruction count for a fixed arity
  (one compare against the maximum where the base had a sign test and a
  compare), one more compare for MANY.
- `evaluated_entry' (unsafe; eval_fixed_subr in eval_cons's 0..=8 arm,
  eval_many_subr in its MANY arm): `direct' under the arm's test, as
  eval_sub reads function.aN in the arm max_args selects; no test added
  to the interpreter's subr call.
- `unevalled_entry' (unsafe; eval_cons's -1 arm, eval_call's UNEVALLED
  test): `unevalled'.  The facts' `native_form' and its run-time lookup
  go; both arms read the union.  The fall-through of the base's
  `if let Some(native_form)' to the general call is gone: every
  UNEVALLED subr has its DEFUN by construction.
- `direct_entry' (the protected test's reader, now `#[cfg(test)]': no
  other reader is left): `direct' unless max_args is UNEVALLED (None).
A new library test, `a_special_form_admits_no_direct_call_and_holds_
its_defun', gives every subr counts 0 to 10: a special form admits none
and holds its name's DEFUN (`one_function'), every other subr admits
exactly its range; it fails if the exclusion in `direct_admitting' is
removed (round 462 to 468's lesson; shown in 6).
The special form's native wrapper (`native_subr_NNNN' of an UNEVALLED
subr) still calls `invoke_subr', whose path (direct_admitting none, then
call_by_facts) is the base's; no Lisp reaches it (2 above).

First build of commit 3 (not committed): the gate profile's
native_comp tests failed twice.  `each_general_entry_calls_its_own_
subr_s_constant' read every ENTRY line of both tables as the
`Option<DirectPrimitive>' form; it now requires, index by index, the
special form's `UnevalledPrimitive' constant and `NativeSubr::
special_form' where the table has the one, the base's form otherwise,
and counts 21 special forms a table (stronger, not weaker: the base
test could not tell a special form's line from another's).  And the
protected `each_subr_carries_the_constant_entry_of_its_name' failed at
`one_function' for `internal-stack-stats' (round 466's same subr).  The
cause, by reading: the generated table now takes the address of
`special_forms::interactive', whose code is `Ok(Value::Nil)' exactly as
the lifted arm of `internal-stack-stats' is; rustc copies a small
function into each codegen unit that takes its address, and LLVM's
MergeFunctions folds the two copies in the table's unit into one, so the
address the table holds for `internal-stack-stats' is no longer a copy
of its own closure (no symbol name and size in common with the run-time
lookup's).  The test is not changed; the equivalent form tried: the 21
DEFUNs `#[inline(never)]', each a function of its own as a DEFUN is, so
no copy enters the table's unit (an indirect call reaches each in any
case: eval_sub calls through the union).

Commit 3 (10a7c427), with `#[inline(never)]' on the DEFUNs and the
generated-text test as above: `cargo test --profile gate --lib
native_comp' 235 passed (the protected test and the new one among
them); clippy and fmt clean.  The guards passed on its first build
(the same code but the attribute and the test), plain and under
EMAXX_GC_VERIFY=1; they are run again on commit 4's build.

## 6. The run-time subr indexes (commit 4)

The generator's NAMED_SUBRS list gains the 13 names runtime.rs indexed
by a OnceLock filled by a search of the table by name at the first use:
SCAR, SCDR, STYPE_OF, SSYMBOL_VALUE, SNREVERSE, SFUNCALL, SLENGTH,
SFBOUNDP, SAREF, SCHAR_TABLE_EXTRA_SLOT, SASET, SAUTOLOAD_DO_LOAD,
SSYMBOL_FUNCTION (GNU's S objects, data.c, fns.c, eval.c, chartab.c),
emitted as SBACKTRACE_EVAL is.  The 13 statics, the three function-local
FUNCALL_SUBR_INDEX statics (mapcar's, maphash's and plist-member's
native entries) and `subr_index' go; `slow_unary_subr' takes the index.
No OnceLock is left in runtime.rs; interactive.rs's SIGSEGV_STACK (the
alternate signal stack's address) is not a subr index and stays.  Both
tables regenerated; the Linux one by CI's recipe is byte-identical.

Commit 4 (49477254): `cargo test --profile gate --lib native_comp' 235
passed; the guards, round 468's and the other `native_byte_compiled_and_
interpreted' guards (13 tests) pass, and the two new guards under
EMAXX_GC_VERIFY=1; clippy and fmt clean.

## 7. Scratch mutation builds (not committed; scratch/r469/mutation.patch
## and mutation2.patch)

First build, gate profile, the library tests:
- M4, `direct_admitting' with the base's test (`maximum < 0 || count <=
  maximum'), which admits UNEVALLED: `a_special_form_admits_no_direct_
  call_and_holds_its_defun' fails ("save-restriction of 0": the union's
  `direct' read of a special form).
- M5, `file-exists-p' given a body of its own as the plan's form (its
  handler search and module arm, through `call_with_facts_general'), the
  constant `subr_entry' answers: the protected `each_subr_carries_the_
  constant_entry_of_its_name' fails ("file-exists-p: the body it carries
  is the one its facts resolve"), and so does
  `each_subr_s_constant_entry_is_the_one_its_facts_resolve' ("a constant
  entry true, one its facts resolve false").  With the facts' resolution
  made to agree the count would read (1,391, 66) against the pinned
  (1,390, 67).  This is the evidence for 3: the plan's 46 bodies cannot
  pass the protected test, so they are dropped.
- The first M1 to M3 (the operation's name moved in or out of the
  preamble's expanding list) changed what the native bodies receive too,
  and native compilation of the guard's own callers failed (comp.el's
  temporary file names); they are replaced in the second build by
  mutations of the handler search's order alone.

Second build (mutation2.patch; the emaxx binary, gate profile), each
mutation of the search's order alone, the native bodies' arguments as
before; the file guard fails and its own program, run on the binary,
differs from GNU's in exactly these rows:
- M1', `file-exists-p' (Ffile_exists_p expands first, fileio.c
  expand_and_dir_to_file before Ffind_file_name_handler) made to search
  its name as given before the expansion: rows 88 and 89 (recorded,
  signalled), whose handler log loses `(expand-file-name "/zz:a" nil)'.
- M2', `file-name-directory' (Ffile_name_directory: CHECK_STRING, then
  its search) made to expand first: rows 40 and 41, whose log gains
  `(expand-file-name "/zz:d/f" nil)'.
- M3, `insert-file-contents' made to search before its read-only test
  (Finsert_file_contents's barf-if-buffer-read-only): rows 180 to 186,
  the handler answering where GNU signals buffer-read-only.
The tree is restored (git checkout) after each scratch build.

## 8. Census after

- Subrs with a constant body: 1,388 DirectPrimitive (unchanged) and 21
  UnevalledPrimitive (the special forms, new); with none: 46 (the 45
  file-name operations and `frame-windows-min-size', the protected
  test's pinned 67 counting the 21 whose `direct' is none too).
- Readers of `facts' left: abi.rs `NativeSubr::facts', `call_by_facts',
  `BuiltinRef::facts'; core.rs eval_fixed_subr's and eval_many_subr's
  no-body arms, finish_eval_call, the funcall DirectBuiltin arm and
  `call_function_value''s BuiltinFunc arm (the 46's handler search and
  module arm, the arity facts of `call_with_facts'), and the protected
  test.  `native_form' and NativeForm: gone.  Special forms read nothing
  from `facts'.
- `OnceLock<usize>' subr indexes: 16 before, 0 after (interactive.rs's
  SIGSEGV_STACK, not a subr index, stays).

## 9. Measurements (callgrind, the minimal environment; base bin/b469a,
## head bin/h469a = 49477254's release built with -j2; both dirs 5 chars;
## probes.sh labels r469-b and r469-h)

Native probes (scratch/r469/np/np-b469a.txt and np-h469a.txt, 100,000
and 300,000 iterations): every one within 0.1 of the base but
native-mapcar 4,768.8 to 4,762.8 (-6.0) and native-maphash 3,172.1 to
3,166.2 (-5.9) (their entries' FUNCALL_SUBR_INDEX OnceLock read gone),
and +1.0 on native-apply 560.1 to 561.1, native-funcall 350.1 to 351.1,
native-funcall-subr 216.2 to 217.2, native-local-variable-p 72.1 to
73.1 (within the condition's 2; none of their paths reads the union or
an index this round changed: invoke_plain_builtin_funcall calls the
subr's `function' address; placement is the likely reason, not shown
by function).

probes.sh (m2/probes/r469-b.txt, r469-h.txt): native-funcall 388.2 to
389.2, native-apply 388.2 to 389.2, native-mapcar 3,000.7 to 2,995.7,
mapcar-bc 33,588.2 to 33,694.4 (+106.2), interp-ignore 2,957.2 to
2,908.1 (-49.1), lex-rec 44,515.1 to 43,538.9 (-976.2), dyn-rec
29,541.3 to 28,721.3 (-820.0), apply-11 1,254.6 to 1,263.7 (+9.1),
callint 1,161,880.2 to 1,162,101.0 (+220.8), callint-p 16,098.9 to
16,056.6, string-match 2,561.7 to 2,569.7 (+8.0), killall 33,817.0 to
33,825.4 (+8.4), replace-match 30,267.5 to 30,117.0, upcase-unibyte
6,814.8 to 6,814.0.  The interpreter's probes fall: a special form's
evaluation reads the union where it read the facts' OnceLock and
matched the enum.  The rises are accounted for by function below (fn.py,
PAD min and 1000).

Startup, four runs each, interleaved (scratch/r469/startup2.txt): base
111,601,325, 111,598,270, 111,599,192, 111,597,732 (mean
111,599,129.75); head 111,574,211, 111,574,066, 111,575,342,
111,575,623 (mean 111,574,810.5), 24,319 lower.  The base's four
earlier runs: 111,601,426, 111,595,965, 111,595,228, 111,598,446.

Text 13,614,689 to 13,610,897 bytes (-3,792); data -224, bss -224 (the
sixteen OnceLocks).  Generator output: Linux table 723,696 to 725,523
bytes (21,270 to 21,315 lines), Darwin 717,787 to 719,614; no constant
is added but the 15 index constants (the 21 special forms' constants
change type).  Non-incremental `cargo check --lib' after touching the
Linux table (CARGO_INCREMENTAL=0, -j2, a shared machine): head 40.9 and
41.8 s, base 47.4 and 42.9 s.  Head's release build (relbuild with -j2,
the crate alone rebuilt) 3 min 48 s.

By function (fn.py, scratch/r469/fn/, base b469a against head h469a),
the rises are the round's, not placement: in both environments
`vm::run_verified' rises +8.0 a unit on apply-11 (min and 1000),
string-match (min, 1000), killall (min), mapcar-bc (min, 1000), where
the outer byte-code function makes one subr call a unit, and
`run_verified'2' +100.0 on mapcar-bc (+1 a closure call, 100 a unit)
and +1.0 on apply-11; no other function moves by more than 2.4
(pdumper_load, once a process).  The byte code's subr call is
`Interpreter::call_subr' -> `NativeSubr::call' -> `direct_admitting',
in line in run_verified: the new range test with the union read in its
own branch made that path dearer by 8 a call.  Tried (not yet
committed): `direct_admitting' in the base's shape, the union's
`direct' read first and filtered (sound: both members are function
pointers, so a special form's reads as a valid Some, and the test
admits no count for UNEVALLED), the range test `maximum == -2 ||
count <= maximum' (signed).
Result of that try (release h469b, string-match at PAD min): unchanged,
run_verified +8.0.  The cost is not `direct_admitting''s shape; the try
is reverted (scratch/r469/admitting-try.patch) and the tree is
49477254.  callint by function: +826.2 at PAD min (mem_find +543.9 and
the conservative scan's closure +514.3) and +579.1 at PAD 1000
(eval_native_form'2 -321.0, gone into the special forms' DEFUNs;
insdel's signal_after_change +296.0): the functions differ between the
two environments, so not settled; it is above the probe's 50.

## 10. Status at hand-back (stopped at a commit boundary for context)

Done and pushed (wip/r469): a86b2d32 (guard), 7d494542 (special forms'
DEFUNs), 10a7c427 (the union and its readers), 49477254 (the indexes).
Dropped, by the brief's rule: the 46 DirectPrimitive bodies (45
file-name operations, `frame-windows-min-size'), which cannot pass the
protected abi.rs test (3, 7); so `facts', NameFacts and
`DispatchModule::for_name' stay on the 46's path.

Left, in order:
1. The VM's rise: `vm::run_verified' +8 a byte-code subr call and +1 a
   byte-code function's run (mapcar-bc +106, apply-11 +9, string-match
   +8, killall +8; callint +580 to +830 by unsettled functions).  Not
   `direct_admitting''s shape (tried).  Next: release builds of
   7d494542 and 10a7c427 to find the commit, then run_verified's
   instructions annotated (callgrind --dump-instr) base against head;
   suspects: NameFacts' size (its `native_form' field changed type in
   7d494542 and went in 10a7c427; `prim' copies NameFacts by value from
   PRIM_FACTS each call), and the code of the in-line call_subr path.
   Fix or report before landing; the condition is not met for these
   probes.
2. The native probes' +1.0 (native-apply, native-funcall,
   native-funcall-subr, native-local-variable-p) by function.
3. The whole library suite (`cargo test -j3 --lib') was started on
   49477254; its result is below if it finished.
4. For the landing side: whether the protected test may be revised so
   that the 46 bodies (the rest of S19) can land; with them `facts',
   NameFacts' subr path and `for_name' on the subrs' path can go.
Library suite: `cargo test -j3 --lib' (dev profile) on 49477254 ran 442
tests in about 45 minutes, all ok, and was stopped (its pace put the
whole suite at hours); the gate profile's native_comp tests (235) pass
on each commit, and the eval tests on 7d494542 ran 20 minutes with no
failure before their time limit.  The whole suite is still to be run.

## Second pass

Worktree /home/user/emaxx-r469, branch wip/r469 from 49477254; the
landing side's decisions A to F (briefs/r469-fix.txt).  Scratch files
under scratch/r469/p2/.

### B. The VM's rise (commit d3d51487)

The commit: release builds of 7d494542 (bin/s469a) and 10a7c427
(bin/s469b), relbuild with -j2, against b469a, callgrind in the minimal
environment at PAD min (scratch/r469/p2/cgi.sh, --dump-instr=yes; work
directory scratch/r469/p2/ins/w-*, the same name length for each
binary):

| probe (a unit) | b469a | s469a (7d494542) | s469b (10a7c427) | h469a (49477254) |
|---|---|---|---|---|
| string-match (1,000/11,000) | 2,562.1 | 2,562.2 | 2,570.2 | 2,570.1 |
| mapcar-bc (100/1,100) | 63,412.0 | 63,399.1 | 63,433.5 | 63,430.8 |

So 10a7c427, the union and its readers.  run_verified's instructions
(scratch/r469/p2/ins.py, a per-instruction parse of the callgrind file;
ann.sh lays the counts on objdump's text, rv-*.ann and sm-*.ann), base
against h469a, string-match (one byte-code subr call a unit, Bcall2 of
`string-match'): the call's admission was, in the base, `mov
0xa8(%r15)' (the entry), `test', `je', `cmpw $2,0x12(%r15)', `jb' (the
base's `maximum < 0 || count <= maximum' as one unsigned compare of the
word in memory), `cmpw $2,0x10(%r15)', `ja': 7.  At h469a: `cmpw',
`ja' (minimum), `movzwl', `cmp $2', `setl', `cmp $0xfffe', `setne',
`test', `jne' (`count <= maximum || maximum == MANY' as two flags), the
entry's `mov', an executed `nopl', `test', `je': 13.  The rest of the
+8 is padding: an `xchg %ax,%ax' after the call and a `nopl' before a
jump target in the Call arm.  NameFacts' size and `prim' are not on
this path (no instruction of PRIM_FACTS' copy among the hot ones);
the first pass's suspects are cleared.  mapcar-bc's +1 a closure run
(run_verified'2, 100 a unit) is a `nop' executed before the aligned
`cmp 0xd8(%rsp),%rcx' of the Return path, where the base's assembler
padded with segment prefixes on the instructions before it (`cs cs cs
cs mov'): an alignment nop, layout.

The fix (d3d51487): funcall_subr's two tests of the maximum (eval.c
3143 `numargs <= maxargs', 3182 `maxargs == MANY') as one comparison,
exact for GNU's values: MANY -2, UNEVALLED -1 and a count never
negative, so a count is admitted when it lies under the maximum's
successor taken unsigned (`(isize::from(max) + 1) as usize'), which is
a fixed maximum's successor, MANY's the largest word and UNEVALLED's
zero.  No maximum is above 8 in either table (grep of the Linux
table's Fixed counts: 0 to 8), so GNU's `maxargs <= 8' arm test has no
case here.  Compiled alone (scratch/r469/p2/cg/t.rs, rustc -O of the
four forms): the base's test 2 instructions for a known count, 3 for
an unknown one; 10a7c427's 7 and 7; this one 4 and 4; GNU's literal
nesting (each arm's own read and call) 3 for a fixed subr and 9 for
MANY with a known count (LLVM merged its MANY test with the body's
none test into flags), which would make apply-11 dearer than now.  The
+2 left is the body's none test kept beside a test that excludes
UNEVALLED: it goes with the 46 bodies (C), when `direct' has no none.

At bin/h469c (d3d51487's tree), PAD min, string-match 2,566.1 (+4.0:
`cmpw', `ja', `movswq', `add', `cmp', `ja' against the base's 4
instructions, +2, and two executed nops, a `nop' inside the new test
before a jump target and a `nop' at another, layout); mapcar-bc
63,429.9 (+17.9; run_verified'2's Return path `nop' stays, +100, and
other functions fall).  Checks on d3d51487: `cargo test --profile gate
--lib native_comp' 235 passed; the guards (`as_their_defuns', 10 tests
with the two of a86b2d32) pass plain and under EMAXX_GC_VERIFY=1.

### E. The native probes' +1.0, by function (fn.py, b469a against h469c)

- native-funcall (PAD min and 1000) and native-apply (min): +1.0, all
  in run_verified, the callee being a byte-code function: the same
  Return path `nop' as mapcar-bc's, once a byte-code function's run.
- native-funcall-subr (min): +1.0 in direct_native_funcall'2, which no
  commit of the round changes: at the instruction level an `xchg
  %ax,%ax' and a `nop' where the base executed one `nopl (%rax)'
  (scratch/r469/p2/ins/nfs-*.ann), padding, layout.
- native-local-variable-p: 72.1 against 72.1 at h469c (the first
  pass's +1.0 at h469a is gone with the layout).

### B, second commit (e8922f42): the callers' test of UNEVALLED

probes.sh at h469c (d3d51487) against b469a measured again in this
session (labels r469-p2b, r469-p2h, r469-p2d, all 8 characters; the
binaries' directories all 5): string-match +4.1, apply-11 +5.0,
mapcar-bc +92.8 (the Return path's `nop', 100 closure runs), callint
+1,934.8.  The padding is LLVM's 32-byte boundary padding
(.cargo/config.toml: -x86-branches-within-32B-boundaries, prefixes on
the instructions before a jump where they take them, else nops), so
the nops move with any change of size before them.

The two instructions left were in the test itself.  Every caller of
Interpreter::call_subr has taken a special form to its own path
before the call: bcall_callee's Subr arm and plain_bcall_callee
(core.rs 2419-2423 and 2765-2769 at e8922f42; `max_args() ==
Unevalled' answers the full Call arm, whose funcall signals
invalid-function) and call_subr_directly's two tests (2138-2140,
2150-2153); grep finds no
other caller of call_subr, and NativeSubr::call's one other caller is
runtime.rs's invoke_subr_entry (native code's subr calls, which can be
given any subr).  So, as eval_sub reads `function.aN' in the arm its
max_args selects with no test of its own (eval.c 2548-2549), the
interpreter's call makes funcall_subr's tests with their UNEVALLED
case the caller's: `NativeSubr::call_evaluating' (unsafe, the
precondition said at the fn and at each of call_subr's six callers):
at least the minimum, and `maximum < 0 || count <= maximum', MANY the
one negative maximum left, the base's instructions exactly.  `call'
keeps d3d51487's exact test for invoke_subr_entry.

Checks on e8922f42: `cargo test --profile gate --lib native_comp' 235
passed; the guards (as_their_defuns and rounds 462 to 468's
native_byte_compiled_and_interpreted and native_mapcar_and_apply_in_a_
finalizer, 16 tests) pass; clippy `--all-targets --all-features -D
warnings' and fmt clean.

probes.sh, b469a against h469d (e8922f42's tree, release with -j2,
4 min 03 s), this session:

| probe | b469a | h469c (d3d51487) | h469d (e8922f42) |
|---|---|---|---|
| native-funcall | 388.2 | 389.1 (+0.9) | 388.2 (0) |
| native-apply | 388.1 | 389.2 (+1.1) | 388.1 (0) |
| native-mapcar | 3,000.6 | 2,995.8 | 2,995.8 (-4.8) |
| mapcar-bc | 33,605.7 | 33,698.5 (+92.8) | 33,596.5 (-9.2) |
| interp-ignore | 2,957.1 | 2,909.9 | 2,910.1 (-47.0) |
| lex-rec | 44,491.4 | 43,566.4 | 43,571.9 (-919.5) |
| dyn-rec | 29,541.2 | 28,722.0 | 28,720.5 (-820.7) |
| apply-11 | 1,254.7 | 1,259.7 (+5.0) | 1,254.7 (0) |
| callint | 1,161,683.1 | 1,163,617.9 | 1,162,093.9 (+410.8) |
| callint-p | 16,133.7 | 16,087.1 | 16,087.4 (-46.3) |
| string-match | 2,561.6 | 2,565.7 (+4.1) | 2,561.6 (0) |
| killall | 33,818.0 | 33,764.7 | 33,798.9 (-19.1) |
| replace-match | 30,267.8 | 30,110.8 | 30,119.6 (-148.2) |
| upcase-unibyte | 6,814.8 | 6,814.4 | 6,814.8 (0) |

callint by function (fn.py 200/600, b469a against h469d,
scratch/r469/p2/fn/ci-*.txt): -1,090.7 at PAD min, +455.1 at PAD
1000.  In both: eval_native_form'2 -321.0 against the special forms'
DEFUNs `special_forms::setq' +248.0 and `let'2' +40.0 (7d494542's
move of the arms, -33 net); insdel's signal_after_change +296.0 with
its closure's with_lisp_stack_roots -267.0 and defer_after_change
-123.0 gone into it (an inlining choice in code no commit touches, -94
net); eval_sub'2 -61.  The rest changes sign between the two
environments: mem_find -263.0 and +133.9, the conservative scan's
closure -224.5 and +113.6, the obarray's bucket lookup -198.2 and
+104.3, find_interned_in_buckets -170.2 and +84.8, memcmp +121.2 and
+65.4: the stack's words and the hash chains, placement.  So callint
is placement, the round's own functions lower.

Text 13,614,689 to 13,611,173 bytes (-3,516), data -224, bss -512.
Generator output unchanged in this pass (Linux table 725,523 bytes,
Darwin 719,614: no table or generator change).

The whole library on the gate profile, one test thread
(scratch/r469/p2/lib-full.log, the binary of d3d51487, started before
e8922f42): see the status below.

### C and D: not done, a second test pins what they change

abi.rs's `each_subr_s_constant_entry_is_the_one_its_facts_resolve'
(abi.rs 870-917 at e8922f42, from 757d33d0) is not the protected test
decision A revises, and decision A says no other test is changed or
removed to make a change pass.  It cannot pass C or D unchanged:
- 900-902: `for name in ["if", "setq", "quote",
  "file-name-directory", "write-region"] { assert!(none.contains(..))
  }', the two file-name operations having no constant entry, which C
  gives them (`subr_entry' must answer their bodies: the revised
  protected test compares `subr_entry(name)' with the entry the subr
  carries, `one_function', and requires a subr with none to be a
  special form);
- 916: `assert_eq!((entries, none.len()), (1_388, 67))', which C makes
  (1,434, 21);
- 880: `subr.facts().ordinary_direct()', NativeSubr's `facts', which D
  removes; the protected test reads it too (1145), which A removes.
The first pass's M5 showed it failing with the protected test ("a
constant entry true, one its facts resolve false").  No form of the
bodies passes it: its assertions name the subrs C changes.  So, by the
landing side's rule (and r469's: report rather than work around), C
and D stop here for the landing side's decision on this test.  The
work needs nothing else of the landing side; the design is ready:
- the 45 bodies: one function each (a macro over the names), the
  handler search `dispatch_file_name_handler(interp, env, NAME,
  SPECIFICATION, args)' with NAME's FILE_NAME_HANDLER_OPERATIONS entry
  as a constant (`file_name_handler_operation' made a const fn, the
  loop `is_file_name_handler_operation' has), then NAME's module arm as
  a constant (the first module's lifted arm in dispatch order, as
  `subr_entry' finds every other subr's: files_process's for all 45,
  each a literal arm of its match, none in the residual match), on the
  expanded names where the search gives them (FileNameDispatch::
  Native(Some)), as call_with_facts_general does today;
  `subr_entry' answers it where it answers None now (dispatch.rs 251);
  no table regenerated (the generated ENTRY_NNNN constants already call
  `SubrDefinition::entry' for these 46);
- `frame-windows-min-size': frame.c 310-317's body, 0, in the hand list
  (its facts stay not builtin, so `primitives::call' by name is as
  now);
- the protected test revised as A says, the second test as the
  landing side decides; then `direct' loses its none (every subr that
  evaluates its arguments has a body), which takes the body's none test
  (`test', `je') off every subr call, and D: NativeSubr::facts,
  call_by_facts's `call_with_facts' arm (it becomes funcall_subr's
  error alone, invalid-function for UNEVALLED as eval.c 3190-3191),
  BuiltinRef::facts and core.rs's no-body arms go.  The by-name path
  (`name_facts' behind `primitives::call', `is_builtin', vm.rs's
  PRIM_FACTS for `prim') is not a NativeSubr's and stays, named here as
  D asks.

### Measurements at the head (e8922f42, bin/h469d) against b469a

- probes.sh: the table above (every probe within 2 a unit of the base
  or under it but callint, +410.8, placement by function).
- Native probes (scratch/r469/np/np-p2-b469a.txt, np-p2-h469d.txt,
  100,000 and 300,000): every one within 0.3 of the base but
  native-funcall-subr 216.1 to 217.1 (+1.0, E: padding in
  direct_native_funcall'2, which no commit changes), native-mapcar
  4,768.8 to 4,752.9 and native-maphash 3,172.1 to 3,156.2 (-15.9
  each).  native-apply, native-funcall and native-local-variable-p
  equal the base (E's +1.0 at h469a was the Return path's nop, gone).
- Startup, four runs each, interleaved, under env -i
  (scratch/r469/p2/startup-d.txt): base 111,626,264, 111,623,142,
  111,623,918, 111,624,766 (mean 111,624,522.5); head 111,593,153,
  111,593,501, 111,593,120, 111,591,092 (mean 111,592,716.5), 31,806
  lower.  At h469c: base mean 111,625,296.0, head 111,598,841.0.
- Text -3,516 bytes; generator output unchanged; release build 4 min
  03 s (h469c 3 min 38 s, s469b 3 min 34 s; a shared machine).

## Status at hand-back (second pass)

Done and pushed (wip/r469): d3d51487 (funcall_subr's two tests of
the maximum as one comparison, for native code's subr calls),
e8922f42 (the interpreter's and byte code's subr call makes
funcall_subr's tests with UNEVALLED its callers').  B is met: every
probe within 2 of the base or under it, callint placement by function,
startup lower.  E is accounted for.  Checks on e8922f42: native_comp
235 passed; the round's guards and rounds 462 to 468's (16 tests)
plain and under EMAXX_GC_VERIFY=1; clippy and fmt clean.  The whole
library, gate profile, one thread: on d3d51487's binary 555 tests ran,
all ok but the expected eval_02::byte_compile_file_reports_an_
unwritable_target_like_gnu (root), stopped and restarted on
e8922f42's binary, still running in the background
(scratch/r469/p2/lib-full.log; the earlier run's log
lib-full-d3d51487.log).

Left, in order:
1. The landing side's decision on abi.rs's `each_subr_s_constant_
   entry_is_the_one_its_facts_resolve' (C and D above): C and D cannot
   pass it unchanged.
2. Then C: the 46 bodies (the design above) with the protected test
   revised as A says, the guards and the mutations; `direct' without
   its none (the body's none test off every subr call).
3. Then D: `facts', call_by_facts's facts arm, BuiltinRef::facts and
   core.rs's no-body arms.
4. Then F again on that head: native_comp, clippy, the whole library,
   the guards plain and under EMAXX_GC_VERIFY=1, the measurements.

## Third pass

Worktree /home/user/emaxx-r469, branch wip/r469 from e8922f42; the
landing side's decision A2 (briefs/r469-fix2.txt) with A of
r469-fix.txt.  Scratch files under scratch/r469/p3/.

### C. The 46 bodies (commit de8b1276)

- system.rs: `define_file_name_operations!' writes a module
  `file_name_operations' of 45 functions, one a DEFUN (fileio.c's
  Ffile_exists_p ... Fset_file_times, dired.c's Fdirectory_files and
  Ffile_name_all_completions/completion, buffer.c's Fget_file_buffer,
  filelock.c's Flock_file/Funlock_file/Ffile_locked_p, process.c's
  Flist_system_processes and Fprocess_attributes (8440, 8458), alloc.c's
  Fmemory_info (7883)), and `file_name_operation_entry', a const fn of
  the name (45 comparisons when a constant is evaluated, as
  `special_form_entry'; no table).  Each body is
  `file_name_operation(interp, env, NAME, SPECIFICATION, BODY, args)':
  `dispatch_file_name_handler' (the C function's checks and expansions
  before its search, the names searched in its order, the handler's
  call and what the C function does with its value: the preamble the
  first pass's guard and mutations pin), then BODY on the names the
  search expanded (Native(Some)) or on the arguments (Native(None)).
  SPECIFICATION and BODY are constants of the name:
  `file_name_handler_operation' made a const fn (the loop
  `is_file_name_handler_operation' had, which goes), and
  `dispatch::lifted_entry', the first module's lifted arm in dispatch
  order (the loop `subr_entry' had).  `#[inline(never)]' on each, as on
  the special forms' DEFUNs (round 466's and the first pass's
  `one_function' finding).
- Equivalence with the facts' path (call_with_facts_general: arity,
  the handler arm, `facts.module.call'), shown by a scratch library test
  (scratch/r469/p3/scratch-test.rs, not committed, passed): for each of
  the 45, `DispatchModule::for_name' is FilesProcess, the facts are
  builtin with no direct entry, the module's `lifted(name)' and
  `lifted_entry(name)' are one function (`one_function'), and no other
  subr has a file-name body; and files_process's match has no
  non-literal arm at its top level (awk over 569-3632: none), so its
  `call' of each of the 45 reaches the lifted arm by the residual
  `LIFTED_PRIMITIVES' search; none of the 45 arms is under a `cfg'
  (only inotify's are), so the Darwin table's constants evaluate too.
  The arity test call_with_facts_general made first is the callers'
  (eval_sub's, funcall_subr's), as for the other 1,388.
- frame.c 310-318 Fframe_windows_min_size, `return make_fixnum (0)':
  `frames::frame_windows_min_size' in the hand list (DIRECT_PRIMITIVES),
  so its by-name facts stay not builtin (no module has it) and
  `primitives::call' by name is unchanged.  The subr object now answers
  0 where the facts' path signalled "Unknown function"; window.el's
  defun replaces it in the symbol's function cell in the image (GNU and
  Emaxx alike), frame_size.rs calls the symbol (call4's Ffuncall), and
  the guard's rows call the symbol: no Lisp holding the image reaches
  the subr object, and before window.el GNU's answer is 0.
- abi.rs's two tests, as A and A2 say: the comparison with
  `subr.facts().ordinary_direct()' goes from both; the protected test
  pins (1,436, 21) and asserts in its (None, None) arm that the subr is
  a special form; the second keeps `if', `setq' and `quote' among the
  names with none, moves `file-name-directory' and `write-region' to
  the names with an entry, pins (1,434, 21) and makes the same
  assertion.  Its name is kept (the decision revises its assertions
  only).  NameFacts::ordinary_direct (cfg(test)), read by these two
  alone, goes.  No generated table changes: the 46 ENTRY constants
  already called `SubrDefinition::entry'.
- `direct''s none stays.  runtime.rs's library test
  `native_funcall_finite_max_above_eight_matches_gnu_many_dispatch'
  (not this round's) makes `NativeSubr::new(..., None)', a descriptor
  of arity (0 . 9) with no body that is never called, and
  abi.rs's `each_general_entry_calls_its_own_subr_s_constant' pins the
  generated constants' type `Option<DirectPrimitive>' and the text
  `NativeSubr::new(SUBR_DEFINITIONS[N], ENTRY_N)'.  So `new' must take
  an Option and accept None; the union's `direct' can lose its none
  only if None became a body of some kind (a function GNU has not, for
  a test's descriptor) or that test changed.  A third test stands in
  the way (A2's rule): not done, reported.  The places that keep the
  none test (`test', `je', 2 instructions a call, as the base's), none
  of them dearer than the base: `direct_admitting' (native code's
  invoke_other_subr and NativeSubr::call), `call_evaluating' (byte
  code's and the interpreter's call_subr), eval_fixed_subr's and
  eval_many_subr's `evaluated_entry' match, and D's
  `call_resolved_subr'.  The generated entries' constant Option is
  folded at compile time (no instruction).
- Checks on the tree of de8b1276 (less the removal of the unused
  `ordinary_direct' and a comment, made after them): `cargo test
  --profile gate --lib native_comp' 235 passed (both revised tests
  among them); the guards (as_their_defuns, 10 tests: the two of
  a86b2d32 and rounds 462 to 468's), rounds 462 to 468's
  native_byte_compiled_and_interpreted (10), native_mapcar_and_apply_
  in_a_finalizer (1) and file_primitives_keep_their_expanded_names_
  across_handlers (1), plain and under EMAXX_GC_VERIFY=1
  (scratch/r469/p3/guards-c.log); clippy `--all-targets --all-features
  -D warnings' and fmt clean on the commit.

### D. `facts' goes (commit 28ed1858)

- abi.rs: NativeSubr's `facts' field (OnceLock<NameFacts>), its
  `facts()', BuiltinRef::facts and `call_by_facts' go.  NativeSubr::call
  and call_evaluating end in `funcall_subr_error' (out of line), eval.c
  3187-3192 "Anything else is an error": invalid-function with the subr
  for UNEVALLED, else wrong-number-of-arguments with the subr and the
  count.  `call_by_facts' made the second itself and sent anything else
  to the facts: a special form (from native code's freloc wrapper of an
  UNEVALLED subr, `invoke_subr' -> invoke_subr_entry, which no Lisp
  reaches: comp.el compiles special forms in line and byte-opt turns
  `(funcall 'if ...)' into the form, 2 of the first pass) and an
  in-range subr with no body (none in any table after C).  So no
  reachable answer changes; the one before was "Unknown function: if".
- core.rs: `call_resolved_subr' (in line), the body by
  `direct_admitting' (min_args, max_args), else
  `WrongNumberOfArgs(name, count)', for finish_eval_call (both arms:
  the DirectBuiltin one eval_call checked, and Resolved(BuiltinFunc),
  which no caller passes: eval_call's resolution loop turns every
  BuiltinFunc into DirectBuiltin, 1146, and eval_call_rooted takes the
  same `prepared'), funcall_general's DirectBuiltin arm (2484) and
  call_function_value_inner's BuiltinFunc arm (2587).  That is
  call_with_facts's answer for every subr these reach: in range the
  facts' direct entry, which was the subr's constant (the protected
  test's comparison before C) or, for the 45, the handler search and
  arm C's bodies are; out of range call_with_facts_general's
  WrongNumberOfArgs(name), which `builtin_call_error' keeps turning
  into funcall_subr's data where Ffuncall makes it.  A special form
  reaches none of them: resolve_symbol_call excludes UNEVALLED (2284),
  eval_call returns for it before finish_eval_call (1245), and the
  BuiltinFunc arm tests it first (invalid-function).
  frame-windows-min-size's subr answered "Unknown function" on these
  paths too (its facts not builtin) and answers 0 now, as on the
  others since C (unreachable from Lisp in the image, C above).
- eval_fixed_subr's and eval_many_subr's arm for `evaluated_entry()'
  none: `call_resolved_subr' (no table has such a subr; the arm stays
  because `direct' keeps its none, C above).
- dispatch.rs: call_with_facts_arity_checked goes (its readers were
  these), and primitives.rs's re-export of compute_name_facts.
- Left, not a subr's (D's rule): `name_facts' (dispatch.rs, the
  thread-local HashMap of NameFacts by name, filled by
  compute_name_facts with DispatchModule::for_name) behind
  `primitives::call' by name and `is_builtin'; call_with_facts and
  call_with_facts_general (its handler arm serves the 45 called by
  name from Rust code, e.g. expand_and_dir_to_file's
  `directory-file-name'); vm.rs's PRIM_FACTS/`prim' (1592-1639, byte
  code's calls by name) and native_comp/lisp.rs 427 (a call by name);
  `has_builtin_override' (cfg(test)) with for_name.  abi.rs's
  find_builtin keeps its OnceLock HashMap of subrs by name (BY_NAME,
  549-572), a by-name lookup no subr's call reads; not an index S19's
  16 counted.
- The protected test, after D's first build: `cargo test --profile
  gate --lib native_comp' 234 passed and
  each_subr_carries_the_constant_entry_of_its_name failed at
  `internal-stack-stats'.  By the symbols (nm, the test binary): the
  table's entry 814 (NATIVE_SUBRS + 814 * 120 + 112) holds 0x1a1dc60,
  the table unit's copy of predicates' lifted arm (`Ok(Value::Nil)',
  `xor eax; xor edx; ret'), aliased by MergeFunctions with buffer_meta's
  identical s11_ arm; `subr_entry', called at run time by the test, is
  a function of dispatch's unit (0xf03720), whose copy of that arm was
  folded into misc_keymaps' sC_ (0xf65040: sC_, sE_, display's sK_),
  so no name in common: round 466's and the first pass's fragility (the
  units' contents moved with D's removals; C's build passed).  Neither
  the test nor `one_function' changes; the form tried: `#[inline]' on
  `subr_entry', whose only run-time callers are tests (the product
  evaluates it as constants alone, so the release binary is
  unchanged), so that the caller's unit reads its own copies, as the
  table's unit reads its own.  It passes: 235.
- Checks on 28ed1858: native_comp 235 passed (that build); clippy and
  fmt clean; the guards as in C, plain and under EMAXX_GC_VERIFY=1, on
  the build before the attribute, whose binary is the same
  (scratch/r469/p3/check-d.log); a probe of the error data of 18
  subr calls through mapcar, mapc, sort, run-hook-with-args, maphash,
  apply, funcall, eval, mapconcat, seq-filter and the 45's bodies
  (scratch/r469/p3/wna.el): GNU's text, the base's and the head's
  alike.
- Soundness (r469-fix2's question): `call_evaluating''s precondition
  (max_args not UNEVALLED) and its unsafe read stay as they are.  The
  test it keeps of the maximum, `maximum < 0 || count <= maximum',
  admits UNEVALLED's -1 as well as MANY's -2, so without the
  precondition it would read a special form's `unevalled' as `direct';
  the bodies change nothing of that.  Narrowing it would mean the exact
  test of d3d51487 (`count < maximum + 1' taken unsigned), the +2 the
  second pass measured and removed.  It is not widened: its six callers
  are as before.

### Scratch mutation build of C's bodies (not committed;
### scratch/r469/p3/mutation-c.patch, mut-c.log)

The bodies add one ordering, the search before the arm, and one
choice, the arm on the expanded names; both are pinned by the first
pass's guard, from every caller (no row added).  One build (the
emaxx binary, gate profile) with both mutations in
`file_name_operation', the file guard run on it: it fails, and its
188 lines differ from GNU's in exactly these rows, each in all seven
callers (native direct, byte code, the interpreter, native and
byte-code `funcall', native and interpreted `apply'):
- M7, `file-exists-p''s body calling its arm with no handler search:
  rows 88 and 89 (recorded, signalled), the handler never called
  (`nil' where GNU's log has `(expand-file-name "/zz:a" nil)
  (file-exists-p "/zz:a-x")' and the handler's value or signal).
- M6, the arm on the arguments as given instead of the names the
  search expanded: rows 2, 6, 22, 26, 130 and 146 (add-name-to-file,
  copy-file, rename-file, make-symbolic-link, insert-file-contents and
  set-file-times, with no handler: the error data or the answer names the
  relative "zzdir/..." where GNU's names "CORPUS/zzdir/...") and 58
  (access-file, whose arm then gets two arguments where Faccess_file's
  body has three: wrong-number-of-arguments where GNU signals
  file-missing).
file_primitives_keep_their_expanded_names_across_handlers passes under
M6 (its handlers answer the names they are given).  The tree was
restored (git checkout) before the release build.

### F. Measurements at the head (28ed1858, bin/h469e) against b469a

Release h469e: relbuild with -j2 (scratch/r469/p3/relbuild2.sh), cargo
3 min 16 s, with the image 3 min 39 s (the second pass's 4 min 03 s on
a busier machine).  Both binaries' directories 5 characters, probes.sh
labels r469-p3b and r469-p3h (8 each); the base measured again in this
session.

| probe (a unit) | b469a | h469e | change |
|---|---|---|---|
| native-funcall | 388.2 | 389.2 | +1.0 |
| native-apply | 388.2 | 389.1 | +0.9 |
| native-mapcar | 3,000.6 | 2,994.7 | -5.9 |
| mapcar-bc | 33,595.1 | 33,691.7 | +96.6 |
| interp-ignore | 2,957.1 | 2,910.4 | -46.7 |
| lex-rec | 44,491.6 | 43,481.8 | -1,009.8 |
| dyn-rec | 29,540.5 | 28,625.1 | -915.4 |
| apply-11 | 1,254.7 | 1,259.6 | +4.9 |
| callint | 1,161,673.2 | 1,161,974.6 | +301.4 |
| callint-p | 16,138.4 | 16,076.5 | -61.9 |
| string-match | 2,561.6 | 2,564.7 | +3.1 |
| killall | 33,817.4 | 33,745.2 | -72.2 |
| replace-match | 30,268.0 | 30,109.2 | -158.8 |
| upcase-unibyte | 6,814.8 | 6,814.6 | -0.2 |

Native probes (scratch/r469/np/np-p3-b469a.txt, np-p3-h469e.txt,
100,000 and 300,000): every one within 0.3 of the base but
native-local-variable-p 72.2 to 78.1 (+5.9), native-set-default 84.1
to 89.1 (+5.0), native-default-boundp 68.2 to 71.1 (+2.9),
native-default-value 69.1 to 70.1 (+1.0), native-funcall-subr 216.1
to 217.2, native-funcall 350.1 to 351.2, native-apply 560.2 to 561.1
(+0.9 to +1.1), native-concat 924.8 to 924.3, native-mapcar 4,768.8
to 4,761.7 (-7.1), native-maphash 3,172.1 to 3,163.1 (-9.0).

Startup, four runs each, interleaved, under env -i
(scratch/r469/p3/startup.txt): base 111,623,745, 111,621,776,
111,622,294, 111,625,330 (mean 111,623,286.25); head 111,555,659,
111,559,108, 111,556,801, 111,556,153 (mean 111,556,930.25), 66,356
lower (no OnceLock of facts to fill at a subr's first call).

Size (size -A): .text 10,066,184 to 10,089,416 (+23,232: the 45
bodies are 11,933 bytes, each its search's call and its arm);
.rodata 2,400,592 to 2,574,672 (+174,080) and .data 304,616 to 47,944
(-256,672): with no OnceLock a NativeSubr is 120 bytes (it was 296)
and the table, immutable now, is read-only data (1,455 x 120 =
174,600); `size''s text column (which counts .rodata) 13,614,689 to
13,817,005.  Generator output unchanged in this pass (no table or
generator change: Linux 725,523 bytes, Darwin 719,614).

By function (fn.py, PAD min, scratch/r469/p3/fn/):
- native-local-variable-p +6.0, all in its entry native_subr_1293 (18
  to 24); native-set-default +5.0, all in native_subr_1297 (30 to 35).
  The round's, not placement.  Cause, by the entries' code (objdump,
  scratch/r469/p3/nlv-*.s): with `facts' gone NATIVE_SUBRS holds no
  UnsafeCell, so it is a constant global LLVM reads through; the
  variable entries' slow path (`invoke_subr_entry' -> NativeSubr::call,
  both in line) now folds the subr's fields and `direct' at the
  constant index and puts the subr's whole body in line
  (decode_buffer, checked_symbol_identity, resolve_variable_symbol),
  and the entry saves two more registers on its fast path (`push
  r15', `push r12', a `mov' and their pops).  The base's slow path read
  the table's words at run time and made one indirect call (`call
  *%r9') or `call_by_facts'.  (GNU's Lisp_Subr statics are writable
  C globals, so no C compiler folds them either.)  Not fixed: the
  natural form is the slow path as one out-of-line call, the base's
  shape, e.g. `invoke_subr_entry' `#[inline(never)]' (its callers are
  slow paths: invoke_other_subr_slow, the variable entries, mapcar's,
  maphash's, member's and apply's declines), to be measured on all
  native probes.  native-default-boundp +2.9 is likely the same (not
  run by function).
- string-match +3.0, all in run_verified; at the instruction level
  (callgrind --dump-instr, scratch/r469/p3/ins/sm-*.ann, .norm) the
  byte code's subr call has the same real instructions in another
  order (base: entry load, `test', `je', `cmpw' of the maximum, `jb';
  head: `cmpw', `jbe', entry load, `test', `je') and three more
  executed padding nops (`nopl' before a jump target, `nopl' inside
  the test, one more), LLVM's 32-byte boundary padding: layout, as the
  second pass's E.
- mapcar-bc +103.0 at PAD min: run_verified'2 +100.0 (+1 a byte-code
  closure's run) and run_verified +3.0; apply-11 +5.0: run_verified
  +3.0, run_verified'2 +2.0.  Not yet seen at the instruction level;
  the second pass found the same +100 at h469c to be the Return path's
  executed alignment `nop'.  PAD 1000 not run.
- callint +301.4: not run by function (the second pass found its
  moves to be placement, with signs changing between environments).

### Status at hand-back (third pass; stopped at a commit boundary for
### context)

Done and pushed (wip/r469): de8b1276 (the 46 DEFUNs, each its subr's
constant entry; abi.rs's two tests revised as decisions A and A2
say), 28ed1858 (`facts', call_by_facts's facts arm, BuiltinRef::facts
and call_with_facts_arity_checked gone; `subr_entry' `#[inline]').
Census after: 1,434 subrs with a DirectPrimitive body and 21 with an
UnevalledPrimitive (special forms) of 1,455; none without a body; no
subr reads anything learned at run time; 0 OnceLock<usize> subr
indexes (the first pass's).  Checks: native_comp 235 passed on each
commit's build (C's before two edits that remove a cfg(test) method
and change a comment); the guards (round's and 462 to 468's) plain and
under EMAXX_GC_VERIFY=1 on both; clippy and fmt clean.  The whole
library, gate profile, one thread, on 28ed1858 (scratch/r469/p3/
lib-full.log, pid 1766, started 05:50 UTC): at hand-back about 620 of
3,919 run, all ok but eval_02's byte_compile_file_reports_an_
unwritable_target_like_gnu (root, expected); still running.

Left, in order:
1. The variable entries' rise (native-local-variable-p +5.9,
   native-set-default +5.0, native-default-boundp +2.9): the slow path
   out of line again (e.g. `invoke_subr_entry' `#[inline(never)]'),
   then native_comp, the guards, every native probe and fn.py.
2. mapcar-bc (+96.6) and apply-11 (+4.9) at the instruction level
   (run_verified'2's +1 a closure run, run_verified's +3), PAD min and
   1000; string-match is shown to be padding; callint by function.
3. The library run's result (above).
4. Not possible without another test changing: `direct' without its
   none (runtime.rs's native_funcall_finite_max_above_eight_matches_
   gnu_many_dispatch makes NativeSubr::new(..., None)); the landing
   side's decision.

## Fourth pass

Worktree /home/user/emaxx-r469, branch wip/r469 from 28ed1858; the
landing side's decisions E1 to E4 (briefs/r469-fix3.txt).  Scratch
files under scratch/r469/p4/.  No stage work.

### The gate profile's build directory in this pass

The third pass's whole-library run (pid 1766, on 28ed1858) runs the
test binary target/gate/build/emaxx/8c4bfc368446057a/out/emaxx-
8c4bfc368446057a, and seven of its tests still to come re-execute it
by `std::env::current_exe()' (native_comp/runtime.rs 21400 and 21548,
primitives/tests.rs 13644 and 35480, pdumper/tests.rs 1318,
types/ownership_tests.rs 342; `file_system.rs''s has run): a rebuild
of the library's test unit in target/gate replaces that file, and the
running binary's /proc/self/exe then names a deleted file, so those
tests would fail for a reason not theirs.  So `cargo test --profile
gate --lib native_comp' runs in this pass with CARGO_BUILD_BUILD_DIR
target/p4b (scratch/r469/p4/nc.sh), the worktree's target directory
otherwise (no second target: 3.6 GB free on the disk, target/gate is
12 GB; the build directory holds the gate profile's dependencies and
the library's test unit, about 0.5 GB).  cli_parity's guards build
other units (the library's rlib, the emaxx binary) and run in
target/gate as before.

### E1. The variable entries' rise (commit f66e5014)

The cause is the third pass's: with `facts' gone NATIVE_SUBRS is
constant data, and each slow path that calls a subr's own entry holds
the subr at a constant index, so NativeSubr::call, in line there
(invoke_subr_entry `#[inline(always)]', `call' `#[inline(always)]',
both as in the base), folded the subr's fields and took its body into
the slow path; the fast path then saved more registers (h469e's
native_subr_1297, set-default's entry: `push' of r15, r14, r13, r12,
rbx, where the base's and now: r14, rbx, `sub $0x18').

Two forms tried, each a release build of the tree (relbuild with -j2,
bin/t469a and bin/t469b, 5 characters) and all 43 native probes
(scratch/r469/np/np-p4-t469a.txt, np-p4-t469b.txt; base and h469e the
third pass's np-p3-*.txt of this machine):

| probe (a call) | b469a | h469e | t469a | t469b |
|---|---|---|---|---|
| native-local-variable-p | 72.2 | 78.1 | 71.1 | 72.1 |
| native-set-default | 84.1 | 89.1 | 84.1 | 83.1 |
| native-default-boundp | 68.2 | 71.1 | 68.2 | 68.1 |
| native-default-value | 69.1 | 70.1 | 69.1 | 69.1 |
| native-apply | 560.2 | 561.1 | 563.1 | 561.1 |
| native-member | 167.2 | 167.1 | 164.2 | 167.1 |
| native-maphash | 3,172.1 | 3,163.1 | 3,166.2 | 3,166.1 |
| native-mapcar | 4,768.8 | 4,761.7 | 4,762.7 | 4,761.7 |
| native-funcall | 350.1 | 351.2 | 351.1 | 351.1 |
| native-funcall-subr | 216.1 | 217.2 | 217.2 | 217.1 |

(every other native probe within 0.1 of the base in both).

- t469a, `#[inline(never)]' on invoke_subr_entry (the function the
  third pass named; scratch/r469/p4/e1-a.patch): the four entries at
  the base's cost or under, but native-apply +2.9.  fn.py (PAD min,
  p4/fn/na-t-min.txt): +2.0 in apply's entry native_subr_0908, +1.0 in
  run_verified.  At the instruction level (p4/ins/na-*.ann, .norm;
  callgrind --dump-instr, 100,000 and 300,000 calls): the base executes
  175 instructions of the entry a call, 4 of them padding (`nop',
  `nopl', `xchg %ax,%ax', `nopl'), h469e 175 with the same 4, t469a 177
  with 3: 3 real instructions more, spills and reloads around the fast
  path (`mov %rax,(%rsp)', `mov (%rsp),%rdx', `mov %rdx,(%rsp)', `mov
  X(%rsp),%r14' ... where the base keeps the count in r13).  A real
  rise, so not kept.
- t469b, `#[inline(never)]' on NativeSubr::call (the narrower: a part
  of invoke_subr_entry, which is its one caller; objdump of the
  binary finds its call in exactly ten places, the five variable
  entries (native_subr_1293, 1297, 1298, 1299, 1306), mapcar's,
  maphash's, member's and apply's entries and invoke_other_subr_slow):
  every native probe within +1.0 of the base (native-apply,
  native-funcall and native-funcall-subr +0.9 to +1.0, as at h469e and
  the second pass's E, which found them padding), the four entries at
  the base's cost or under, and the entries' prologue the base's
  (`push %r14', `push %rbx', `sub $0x18,%rsp'; set-default's entry
  66 instructions long where the base's is 79 and h469e's 75).  The
  slow path keeps the base's shape: the result's test and
  remember_helper_error in line, the subr's call one call (a direct
  call of `call' with the subr's address a constant, where the base
  read the table's words and called `*%r9').  Kept: commit f66e5014.

Hints only: no lint suppression, table or static.  Checks on f66e5014
below.

### E1's checks and fn.py (b469a against h469f, f66e5014's release)

- `cargo test --profile gate --lib native_comp' (build directory
  target/p4b, above): 235 passed on the tree of t469a and on f66e5014
  (scratch/r469/p4/nc-e1.log, nc-f66e.log); clippy `--all-targets
  --all-features -D warnings' and fmt clean (clippy-e1b.log).
- fn.py, PAD min and 1000 (scratch/r469/p4/fn/nlv-*, nsd-*, ndb-*,
  nmh-*): native-local-variable-p 72.2 -> 72.2 and 72.1 -> 72.1 (no
  function moves 0.25); native-set-default 84.1 -> 83.2 and 84.2 ->
  83.2, -1.0 in its entry native_subr_1297 (30 -> 29) in both;
  native-default-boundp 68.1 -> 68.1 and 68.1 -> 68.2 (none moves);
  native-maphash (moved +3.0 from h469e) 3,172.1 -> 3,166.1 and 3,172.2
  -> 3,166.1, the same two functions in both: maphash's entry
  native_subr_1226 -16.0 (698 -> 682) and run_verified +10.0 (1,130 ->
  1,140, the byte-code function's 10 runs a call; the Return path's
  padding below).  No other native probe moved by more than 1 from
  h469e but those (the table above).

### E2. mapcar-bc, apply-11 and callint at the head (h469f)

By function (fn.py, scratch/r469/p4/fn/mb-*, a11-*, ci-*; mapcar-bc
200/600, apply-11 20,000/60,000, callint 200/600):
- mapcar-bc: PAD min 33,591.1 -> 33,696.3 (+105.2), run_verified'2
  +100.0 (12,500 -> 12,600) and run_verified +3.0 (275.4 -> 278.4);
  PAD 1000 33,595.3 -> 33,698.6 (+103.3), the same +100.0 and +3.0;
  nothing else above 2.2, and those change sign (pdumper_load +2.2 and
  -1.8, the String map's insert +0.9 and -1.0).
- apply-11: 1,254.7 -> 1,259.6 (+4.9) in both, run_verified +3.0 and
  run_verified'2 +2.0 in both, nothing else.
- callint: PAD min 1,163,428.1 -> 1,161,874.3 (-1,553.8), PAD 1000
  1,162,144.0 -> 1,162,116.1 (-27.8): below the base in both.  The
  same in both: eval_native_form'2 -321.0 against the special forms'
  DEFUNs setq +248.0, let'2 +40.0 and while +24.0 (7d494542's, -9
  net); signal_after_change +296.0 with its closure's
  with_lisp_stack_roots -267.0 and defer_after_change -123.0 (an
  inlining choice in code no commit touches, -94 net); eval_sub'2
  -69; funcall_value'2 -26; call_function_value_general'2 -21 and
  -19; prepare_to_modify_buffer +22.0; native code's subr path:
  NativeSubr::call +30.0 (f66e5014's out-of-line function, 2 calls a
  unit of 15 instructions: the admission's 10, four moves of the
  arguments, `self' being the first, and the jump to the body; the
  entries made the admission in line), mapcar's entry native_subr_1184
  -20.0, invoke_other_subr -15.0, local-variable-p's entry
  native_subr_1293 +18.0 and direct_native_funcall'2 +20.9 and +20.8
  (both below).  Sign changes, placement: the obarray's bucket lookup
  -118.7 and +105.8, find_interned_in_buckets -84.4 and +84.8, text_key
  -28.8 and +41.0, live_small_vector_holding -33.2 and +48.6,
  find_interned +17.5 and -37.6; mem_find -515.3 and -83.5, the
  conservative scan's closure -464.9 and -74.4 and
  collect_below_stack_top -120.3 and -19.8 vary with the environment
  (the stack's words).

At the instruction level (callgrind --dump-instr, PAD min; p4/cgi.sh,
ann.sh, insdiff.py; files p4/ins/mb-*, a11-*, ci-*, cif-*, each
binary's .ann (counts a unit on objdump's text) and .norm (addresses
and prefixes taken out); run_verified's two recursion levels summed
by address):
- mapcar-bc, run_verified: 12,774.9 -> 12,877.9 instructions a unit;
  real (every instruction but `nop', `nopl', `nopw' and `xchg
  %ax,%ax') 12,669.4 in both, padding 105.0 -> 208.0.  The real
  instructions differ only in one mnemonic, a `jb' that is a `jbe'
  (the byte-code subr call's maximum test in the other order, the
  third pass's string-match finding).  The padding: h469f executes an
  `xchg %ax,%ax' once a closure run (100 a unit) before the Return
  path's aligned `cmp 0xf0(%rsp),%rcx', after `cs cs cs cs mov
  0xc08(%rax),%rcx' (prefixes are capped at 5, -x86-pad-max-prefix-
  size=5, so the rest of the boundary's padding is a nop), and the
  base's loop-head `data16 x5 cs nopw' (101 a unit) is a `nopl
  0x0(%rax,%rax,1)' (101): the second pass's h469c finding again.
  No real instruction is added.
- apply-11, run_verified: 408.15 -> 413.15; real 403.0 in both (the
  same `jb'/`jbe'), padding 5.0 -> 10.0 (`nopl (%rax)' 0 -> 1, `nopl
  0x0(%rax,%rax,1)' 1 -> 3, `nopl 0x0(%rax)' 1 -> 2, `xchg %ax,%ax'
  0 -> 1).  No real instruction is added.
- callint, direct_native_funcall (both levels): real 17,646.0 ->
  17,645.4, padding 405.0 -> 426.0; native_subr_1293: 351 -> 369, of
  which padding 9 -> 18 (an `xchg %ax,%ax' once a call, 9 calls a
  unit) and real 342 -> 351: one `mov %rsi,%rax' a call on the path
  where native_variable_subr answers (`local-variable-p' of a
  buffer-local variable with a buffer, which reaches no subr call):
  the register the interpreter is loaded into is now `call''s second
  argument register, where the base loaded it for the body's first.
  A real instruction, +9 a unit, in a probe 1,554 and 28 under the
  base; recorded, not fixed (no form tried that keeps the fast paths
  and the slow path's one call removes it: t469a cost apply's entry
  three).

So mapcar-bc's and apply-11's rises are executed padding alone
(LLVM's 32-byte boundary padding, .cargo/config.toml, moving with any
change of size before it), at the Return path and the loop head of
run_verified, not in the round's part of it (the byte-code subr
call's tests, in line there, whose real instructions are the base's
in another order).
string-match: measured again below.

### Checks on the final head (f66e5014)

- `cargo test --profile gate --lib native_comp' (build directory
  target/p4b, removed afterwards for the disk): 235 passed.
- The round's guards and rounds 462 to 468's (scratch/r469/p4/
  guards.sh, the third pass's list: as_their_defuns 10,
  native_byte_compiled_and_interpreted 10, native_mapcar_and_apply_
  in_a_finalizer 1, file_primitives_keep_their_expanded_names_across_
  handlers 1), plain and under EMAXX_GC_VERIFY=1: all pass
  (p4/guards-f66e.log).
- clippy `--all-targets --all-features -D warnings' and `cargo fmt
  --check' clean on the committed tree.
- E4: the third pass's whole-library run (pid 1766) is left running:
  at 06:47 UTC 747 tests ok and one FAILED, eval_02's
  byte_compile_file_reports_an_unwritable_target_like_gnu (root,
  expected), at eval_03 (about 960 of 3,919 by name order).  No other
  whole-library run started.  E3: `direct''s none untouched.

### Measurements, b469a against h469f (f66e5014's release)

Release h469f: relbuild with -j2 (scratch/r469/p4/relbuild.sh), cargo
3 min 34 s, with the image 3 min 58 s.  Both binaries' directories 5
characters (bin/b469a, bin/h469f), probes.sh labels r469-p4b and
r469-p4h (8 each), the base measured again in this session
(scratch/r469/p4/m2.sh).

| probe (a unit) | b469a | h469f | change |
|---|---|---|---|
| native-funcall | 388.1 | 389.2 | +1.1 |
| native-apply | 388.1 | 389.1 | +1.0 |
| native-mapcar | 3,000.6 | 2,994.8 | -5.8 |
| mapcar-bc | 33,589.1 | 33,691.5 | +102.4 |
| interp-ignore | 2,957.1 | 2,910.5 | -46.6 |
| lex-rec | 44,491.1 | 43,481.3 | -1,009.8 |
| dyn-rec | 29,540.9 | 28,624.2 | -916.7 |
| apply-11 | 1,254.6 | 1,259.7 | +5.1 |
| callint | 1,161,670.8 | 1,161,971.5 | +300.7 |
| callint-p | 16,138.4 | 16,077.0 | -61.4 |
| string-match | 2,561.7 | 2,564.7 | +3.0 |
| killall | 33,816.9 | 33,746.0 | -70.9 |
| replace-match | 30,268.0 | 30,111.2 | -156.8 |
| upcase-unibyte | 6,814.8 | 6,814.8 | 0 |

Above the base by more than 2: mapcar-bc and apply-11, executed
padding alone at the instruction level (E2: real instructions equal,
12,669.4 and 403.0 a unit); string-match +3.0, the third pass's
padding (measured again, no more); callint +300.7 here, -1,553.8 at
PAD min and -27.8 at PAD 1000 by fn.py (E2), the total's sign
changing with the environment and the functions that rise in both
being code moved (the special forms' DEFUNs, signal_after_change's
inlining), executed padding (direct_native_funcall'2 +21: real -0.6,
padding +21.0; prepare_to_modify_buffer +22: real -1, padding +23,
p4/ins/cip-*) and native code's subr path (NativeSubr::call +30
against the entries' -35, and local-variable-p's entry's one `mov' a
call, +9 a unit, E2): placement, with that +9 the round's.

Native probes (scratch/r469/np/np-p4-b469a.txt, np-p4-h469f.txt,
100,000 and 300,000): every one within 0.4 of the base but
native-apply 560.1 to 561.1 (+1.0), native-funcall 350.1 to 351.1
(+1.0), native-funcall-subr 216.2 to 217.1 (+0.9) (the second pass's
E: the Return path's padding and direct_native_funcall'2's),
native-set-default 84.1 to 83.2 (-0.9), native-concat 924.8 to 924.3,
native-mapcar 4,768.8 to 4,761.7 (-7.1), native-maphash 3,172.1 to
3,166.1 (-6.0).  native-local-variable-p 72.1 and 72.1,
native-default-boundp 68.1 and 68.1, native-default-value 69.1 and
69.2, native-member 167.2 and 167.2.

Startup, four runs each, interleaved, under env -i
(scratch/r469/p4/startup.txt): base 111,624,920, 111,622,184,
111,624,765, 111,622,242 (mean 111,623,527.75); head 111,564,067,
111,565,072, 111,563,525, 111,565,349 (mean 111,564,503.25), 59,024.5
lower.

Size (size -A): .text 10,066,184 to 10,089,320 (+23,136; h469e's
10,089,416, so f66e5014 -96), .rodata 2,400,592 to 2,574,672, .data
304,616 to 47,944; `size''s text column 13,614,689 to 13,816,913.
No table or generator change in this pass.

### Status at hand-back (fourth pass)

Done and pushed (wip/r469): f66e5014 (NativeSubr::call out of line:
the variable entries at the base's cost or under, every native probe
within +1.0 of the base).  E2 shown: mapcar-bc and apply-11 are
executed padding, no real instruction added; callint placement by
function in two environments, with one real `mov' a call (+9 a unit)
on local-variable-p's buffer-local path recorded; string-match +3.0
as before.  Checks on f66e5014: native_comp 235 passed; the guards
plain and under EMAXX_GC_VERIFY=1; clippy and fmt clean.

Left, in order:
1. The third pass's whole-library run (pid 1766, scratch/r469/p3/
   lib-full.log) is still running on 28ed1858; the landing side's
   non-root gate on f66e5014.
2. Outside the round (E3): `direct''s none.
3. If wanted: local-variable-p's buffer-local path's one `mov' (E2),
   which comes with `call''s argument order (`self' first, the
   interpreter second, where the body takes it first); another order
   is not tried (it changes NativeSubr::call's form, not only a
   hint).

## Fixes after the review (landing side)

The review (m2/r469-review.md) passed scope, soundness, the bodies,
behaviour and cost, and failed F1 (guards) and F2 to F4 (minor).

- F1.  The third pass's claim that no Lisp holding the image reaches
  frame-windows-min-size's subr object (sections C and D) is wrong:
  `defalias' keeps it in the symbol's `function-history' (data.c
  961-982), on GNU and Emaxx alike.  de8b1276 is therefore not
  behaviour-neutral for this subr: it replaces the base's divergence
  ("Unknown function: frame-windows-min-size" for every call the subr
  admits) with GNU's answer, frame.c's 0.  A cli_parity test calls the
  subr taken from that history with 4 arguments and with 3 and 5, from
  natively compiled, byte-compiled and interpreted `funcall', `apply'
  and `eval', and from native code's `mapcar' (scratch/r469/fix/fwms.el,
  gnu.out, base.out, head.out): GNU and the head print the same 6 lines;
  the base signals "Unknown function" in each call with 4 arguments.
- F2.  NativeSubr::call's comment names invoke_other_subr_slow apart:
  it is given any subr, where the declines hold one at a constant index.
- F3.  builtin_call_error's comment back above builtin_call_error;
  invoke_subr's comment no longer names a subr with no body.
- F4.  The third pass's size account: a NativeSubr was 176 bytes at the
  base (`nm -S' of b469a: NATIVE_SUBRS 1,455 x 176), `facts' 56 of
  them, and is 120 now; .data's -256,672 is the table leaving it.
- The reviewer's callint: +517 a unit by unit.py, +335.0 and +138.9 by
  function at PAD min and 1000 in its session (the fourth pass's -1,553.8
  and -27.8 do not reproduce); the excess lies in the collector's scan
  and libc's work, which move with the working directory: placement.
  The one real instruction, f66e5014's `mov' on local-variable-p's
  buffer-local path (+9 a unit), is within callint's 50.
- The re-check (m2/r469-review.md, "## Re-check") passed F1 to F4.
  scratch/r469/fix/test.log holds two runs of the new test: the first
  plain, the second under EMAXX_GC_VERIFY=1.  Its note on the test's
  citation (funcall_subr's signal is at eval.c 3191-3193, the `eval'
  rows' eval_sub's at 2542-2546) and two layouts: e3310109.

## Landing

- Gate r469 on f66e5014 (non-root, gate profile): 3,917 passed,
  0 failed, 2 ignored; cli 30, cli_parity 313, ert_runner 3,
  native_comp_identity 1, native_thread_continuations 18,
  package_lifecycle 5, runtime_ownership 7, runtime_forgotten_handle 1;
  doctests 9 and 18; harness 59.  ca1f4fe0's test ran on its own,
  plain and under EMAXX_GC_VERIFY=1; eaddbf90 and e3310109 change
  comments only.
- Audit against 5393eb37 at e3310109: no hard finding, 1,706 changed
  lines (1,702 at eaddbf90), tests +4, assertions +15/-3.  Clippy clean
  on eaddbf90, rustfmt clean on e3310109.
- Landed: 69a1cbca (handover entry), 27d89d30 (the CI of round 468),
  bf6822fe (the entry's audit count, 1,706 through e3310109; the draft
  had eaddbf90's 1,702).
- CI dispatched on bf6822fe: runs 51922506473 and 51922513051.
