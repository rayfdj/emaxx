# Round 469 review: D4 stage S19 (5393eb37..f66e5014, wip/r469)

Scope read: the brief, AGENTS.md, the plan's 5.1, 5.3, S19 (888-925) and
5.7, r469.txt, common469.txt, r469-fix.txt, r469-fix2.txt, r469-fix3.txt,
the log, and the nine commits.  Binaries: base bin/b469a, head bin/h469f
(build.log: `f66e5014', 0 dirty files).  No build, no test run, nothing
written in /home/user/emaxx-r469.  Scratch: scratch/r469rev/ (np/ native
probes, m.txt and fn/ probes and fn.py, ins/ callgrind with
--dump-instr, guard/ the two guard programs run by hand, sf/ and fw/
behaviour probes, st/ startup, dis/ objdump).  GNU ran under
`ulimit -v 3000000; timeout 60', Emaxx under `timeout 120', one
valgrind at a time.

Verdicts: 1 PASS, 2 PASS, 3 PASS, 4 PASS (one answer altered, to GNU's;
see F1), 5 FAIL (F1), 6 PASS, 7 FAIL (F2 to F4, minor).

## 1. Scope: PASS

- No new static, OnceLock, thread-local, cache or run-time table: the
  added lines of `git diff 5393eb37 f66e5014 -- src tools` contain no
  `static', OnceLock, thread_local, HashMap, Cell or Mutex; the removed
  lines take out NativeSubr's `facts' OnceLock and the 16 index
  OnceLocks (runtime.rs's 13 statics and three function-local
  FUNCALL_SUBR_INDEX).  interactive.rs's SIGSEGV_STACK is untouched.
- `SubrFunction' (abi.rs 56-59): lisp.h 2194-2209's `function' union,
  no tag, `max_args' the discriminant as in eval.c 2548-2549 (plan S19
  names it).  `UnevalledPrimitive' (dispatch.rs 95-99): the aUNEVALLED
  member's type (plan names it).
- `special_form_entry' (core.rs 197), `file_name_operation_entry'
  (system.rs 2687), `dispatch::lifted_entry' (dispatch.rs 265),
  `subr_entry' (dispatch.rs 253): const fns of a name, DEFUN's static
  initializer.  Their only non-const callers are tests (runtime.rs
  11612 and 11981 are inside `mod tests' at 7635; abi.rs 866, 1107,
  1165); `nm -C bin/h469f/emaxx' finds no symbol of any of them, so the
  product evaluates them as constants alone.  The generated
  `ENTRY_NNNN' constants and the 45 bodies' `const SPECIFICATION' and
  `const BODY' (system.rs 2671-2679) are the evaluations.
- `file_name_operation' (system.rs 2753): `#[inline(always)]' shape of
  each DEFUN (search, then the arm), its specification and body
  constants of the name.  `dispatch_file_name_handler' (system.rs 3193)
  is not new and is not a constant: it is the base's run-time preamble,
  which dispatches on the operation's name by string
  (`file_primitive_preamble''s match at 2949, `operation ==
  "insert-file-contents"', the value's match); objdump of
  `file_name_operations::file_exists_p' shows `call
  dispatch_file_name_handler' with the name.  The base's
  call_with_facts_general called the same function; the round keeps it
  (Outside the round, below).
- `facts': no field, method or reader left (`grep -rn '\.facts()\|fn
  facts' src' empty).  `DispatchModule::for_name' is read only by
  `compute_name_facts' (dispatch.rs 402, the by-name path: name_facts
  for `primitives::call', `is_builtin', vm.rs's PRIM_FACTS, lisp.rs
  427) and the test helper `has_builtin_override' (517): no subr's
  path.
- Spread: the diff touches vm.rs (two `unsafe' call sites), core.rs
  (special forms, the subr calls), abi.rs, runtime.rs (indexes),
  dispatch.rs/primitives.rs/eval.rs (types, re-exports, NameFacts's
  `native_form' field), frames.rs and system.rs (the 46 bodies), the
  generator and both tables.  Nothing past the subr call paths and the
  67 bodies.  The generator's NAMED_SUBRS is a dev-tool list emitting
  the S constants (GNU's Scar, Sfuncall, ..., all with GNU's file
  named correctly).

## 2. Soundness: PASS

Reads of the union (abi.rs; `grep -n 'entry\.\(direct\|unevalled\)'`
finds exactly five):
- `direct_entry' (290-297, `#[cfg(test)]'): returns None for
  max_args_word == -1 before reading `direct'.
- `evaluated_entry' (307-312, unsafe): callers core.rs 713
  (eval_fixed_subr, reached only from eval_cons's `maximum @ 0..=8' arm,
  575) and 868 (eval_many_subr, the `-2' arm, 584).
- `unevalled_entry' (321-326, unsafe): callers core.rs 580 (the `-1'
  arm) and 1240 (`if descriptor.max_args_word() == -1'; eval_call's
  resolution loop turns every BuiltinFunc into DirectBuiltin, 1134, so
  a special form reaches this test).
- `direct_admitting' (387-406, safe): `count < (max + 1) as usize',
  which is 0 for UNEVALLED, so `direct' is read for counts or MANY only.
  Callers: runtime.rs 2999, abi.rs 345, core.rs 2288.
- `call_evaluating' (362-379, unsafe, `maximum < 0 || count <=
  maximum' admits -1 too): precondition kept by the one caller,
  `Interpreter::call_subr' (core.rs 2174-2185, unsafe, same
  precondition), whose six callers each exclude UNEVALLED first:
  1. vm.rs 780, bytecode_call: BcallCallee::Subr is built only by
     bcall_callee (core.rs 2421-2428: `max_args() != Unevalled', else
     Funcall).
  2. vm.rs 972, call_plain: PlainCallee::Subr is built only by
     plain_bcall_callee (core.rs 2762-2769: None for UNEVALLED).
  3. core.rs 1566, funcall_value: plain_bcall_callee.
  4. core.rs 1666, plain_funcall: plain_bcall_callee.
  5. core.rs 2123, call_subr_directly, a subr value: the match guard
     `max_args() != Unevalled'.
  6. core.rs 2137, call_subr_directly, a symbol's cell: `return None'
     for UNEVALLED (2131-2135).
  `grep 'PlainCallee::Subr(\|BcallCallee::Subr('' finds the two
  constructors only.  These exclusions predate the round (base core.rs
  2134, 2145, 2409, 2755).
- Constructors: NativeSubr's fields are private; the only constructors
  are `new' (const assert !Unevalled, 206-209), `special_form' (const
  assert Unevalled, 220-223), both through private `with_function'; no
  Clone, no writer (the table is now .rodata).  `native_subr_table'
  (C_VARIABLE_WATCHERS) goes through `new' with fixed arities; the
  runtime.rs test descriptor is Fixed(9) through `new'.  Generated
  output: in the Linux table the 21 UNEVALLED definitions (indexes 655,
  707, 708, 813, 915, 916, 918, 921-923, 927, 930, 934-942), the 21
  `UnevalledPrimitive = ...special_form_entry()' constants and the 21
  `NativeSubr::special_form' lines are the same set (script over the
  table); `special_form_entry' panics at constant evaluation for a
  non-UNEVALLED definition or a name with no DEFUN.  A DirectPrimitive
  cannot reach an UNEVALLED subr or the reverse without a compile
  error.
- The third pass's answer on narrowing `call_evaluating': agreed.  All
  six callers already make GNU's arm selection; making it safe means
  d3d51487's exact test in the byte-code loop (+2 a call, measured in
  the second pass), and the bodies change nothing of the -1 case.

## 3. The bodies: PASS

Every one of the 45 bodies is `dispatch_file_name_handler' (unchanged
from the base) followed by the first module's lifted arm on the
preamble's names (Native(Some)) or the arguments (Native(None)), which
is call_with_facts_general's path less its arity check (now the
callers', as eval_sub's and funcall_subr's); the arm is the one
`facts.module.call' reached (third pass's scratch equivalence test; the
guard).  So no row below differs from the base.  Checked against GNU's
C (fileio.c, dired.c, buffer.c, filelock.c, process.c, alloc.c):
E = Fexpand_file_name (filename, Qnil); EDF = expand_and_dir_to_file;
EB = Fexpand_file_name against BVAR (current_buffer, directory); CS =
CHECK_STRING; "Emaxx" = file_primitive_preamble arm or, with none, the
specification (system.rs 2500-2618).

| Operation (C line) | Before the search | Searched, in order | Handler call | Value | Body's names | Emaxx | Mismatch |
|---|---|---|---|---|---|---|---|
| add-name-to-file (fileio 2852) | E file; expand_cp_target | file, then newname (two searches) | call4 file newname ok | returned | expanded | preamble 3055-3067 | none |
| copy-file (2235) | E file; expand_cp_target | file, newname | call7 | returned | expanded | same arm | none |
| rename-file (2725) | E file; [case-insensitive block under CYGWIN/DOS_NT only]; expand_cp_target (Fdirectory_file_name file) | file, newname | call4 | returned | expanded | same arm, `directory-file-name' by name | none |
| make-symbolic-link (2908) | CS target; fixnum OK: `~' E, `/:' substring; expand_cp_target | linkname only | call4 target linkname ok | returned | target as given/adjusted, linkname expanded | arm 3069-3093 | none |
| file-newer-than-file-p (3794) | CS both; EDF both | abs1, abs2 | call3 | returned | expanded | arm 3022-3031 | none |
| file-name-all-completions (dired 476) | E directory | directory, then file (CS in the search) | call3 file directory | returned | file, expanded directory | arm 3048-3054 | none |
| file-name-completion (dired 441) | E directory | directory, then file | call4 file directory predicate | returned | file, expanded directory | same arm | none |
| write-region (5335) | indirect+visiting error; validate_region; E filename; mustbenew query; visit_file; lockname | filename, then visit as given | call8 (lockname defaulted) | returned after visit bookkeeping | expanded, mustbenew nil after query | arm 3095-3143; bookkeeping 3320-3330 | none |
| directory-file-name (728) | CS | name | call2 | string or "Invalid handler" error | as given | spec Never | none (non-string: arm's CS, same error) |
| file-name-as-directory (635) | CS | name | call2 | same | as given | Never | none |
| file-name-directory (432) | CS | name | call2 | string or nil | as given | Never | none |
| file-name-nondirectory (535) | CS | name | call2 | string or error | as given | Never | none |
| substitute-in-file-name (2044) | CS | name | call2 | string or error | as given | Never | none |
| unhandled-file-name-directory (576) | none (CS inside the search) | name | call2 | string or nil | as given | Never | none |
| access-file (3079) | CS filename; E; CS string | absname | call3 absname string | returned | absname, string, filename for the error | arm 2968-2980 | none |
| directory-files (dired 369) | E | directory | call6 | returned | expanded | arm 2950 | none |
| directory-files-and-attributes (397) | E | directory | call7 | returned | expanded | arm 2950 | none |
| file-accessible-directory-p (3256) | CS; E | absname | call2 | returned (errno set) | expanded | arm 2950 | none |
| file-acl (3535) | EDF | absname | call2 | returned | expanded | arm 3014-3021 | none |
| file-attributes (dired 943) | E under internal_condition_case_2; non-string answers nil | filename | call2, or call3 with a non-nil id_format | returned | expanded | arm 2982-3013 | none |
| file-directory-p (3186) | EDF | absname | call2 | returned | expanded | arm 3014-3021 | none |
| file-executable-p (3023) | E (check_file_access) | file | call2 | returned | expanded | arm 2950 | none |
| file-exists-p (3011) | E (check_file_access) | file | call2 | returned | expanded | arm 2950 | none |
| file-modes (3645) | symlink_nofollow_flag; EDF | absname | call3 absname flag | returned | expanded | arm 3014-3021, nil padded | none |
| file-name-case-insensitive-p (2689) | CS; E | filename | call2 | returned | expanded | arm 2950 | none |
| file-readable-p (3033) | E | file | call2 | returned | expanded | arm 2950 | none |
| file-regular-p (3360) | EDF | absname | call2 | returned | expanded | arm 3014-3021 | none |
| file-selinux-context (3393) | EDF | absname | call2 | returned | expanded | arm 3014-3021 | none |
| file-symlink-p (3163) | CS; E | filename | call2 | returned | expanded | arm 2950 | none |
| file-system-info (6514) | E | filename | call2 | cons/nil or error | expanded | arm 2950 | none |
| file-writable-p (3041) | E | absname | call2 | returned | expanded | arm 2950 | none |
| get-file-buffer (buffer 491) | CS; E | filename | call2 | buffer or nil | expanded | arm 2950 | none |
| insert-file-contents (4040) | indirect+visit error; read-only barf; CS; E | filename | call6 | count read, visit record, `handled' | expanded | prologue (file_io.rs 2605) + arm 2950 + 3293-3319 | none |
| set-file-acl (3581) | EB | absname | call3 | returned | expanded | arm 3032-3047 | none |
| set-file-modes (3667) | CHECK_FIXNUM mode; nofollow; EB | absname | call4 | returned | expanded | same arm | none |
| set-file-selinux-context (3447) | EB | absname | call3 | returned | expanded | same arm | none |
| set-file-times (3742) | lisp_time_argument if non-nil; EB | absname | call4 | returned | expanded | same arm | none |
| file-locked-p (filelock 750) | none (CS in the search) | filename as given | call2 | returned | as given (body expands) | spec Never | none |
| lock-file (657) | CS | file as given | call2 | returned | as given | Never | none |
| unlock-file (680) | CS | file as given | call2 | **nil** (691-694) | as given | Never | handler's value answered: recorded outside |
| list-system-processes (process 8440) | none | BVAR directory | call1 | returned | none | spec Always | BVAR nil: GNU signals, Emaxx skips (outside, new) |
| process-attributes (8458) | none | BVAR directory | call2 pid | returned | none | Always | same |
| memory-info (alloc 7883) | none | BVAR directory | call1 | returned | none | Always | same |
| set-visited-file-modtime (6051) | TIME-FLAG: no search; indirect: error, no search; else E BVAR filename | filename | call2 nil | returned | flag, filename | arm 3161-3178 | none |
| verify-visited-file-modtime (5995) | decode_buffer; no file or unknown modtime: t | BVAR filename as is | call2 buf | returned | buf | arm 3145-3159 | none |

The guard reproduces this from all seven callers: run by hand
(scratch/r469rev/guard, cli_parity's Corpus::run conditions), GNU,
base and head print the same 187 lines.

Special forms: the 21 DEFUNs (core.rs 211-232) are GNU's 21 UNEVALLED
DEFUNs (eval.c 339-1400, editfns.c 818, 843, 3111, callint.c 37;
`setq-default' is subr.el's macro in 30.2, so none in data.c), each
one call of the evaluator arm the base's `eval_native_form' match
called (name to arm compared line by line in the diff: identical, and
Finteractive `Ok(nil)' as before), so argument checks, evaluation
order and quit points (e.g. sf_while's maybe_quit, loops.rs 16, as
eval.c 1129) are the base's.  eval_cons and eval_call still record the
frame and check the minimum before the body (core.rs 965-1007,
1222-1245).  The guard's 122 lines (forms with frames, too few and too
many arguments, dotted lists; funcall/apply by symbol and subr): GNU =
base = head, run by hand.

frame-windows-min-size: frame.c 310-318 `return make_fixnum (0)', 4,
4, const; Emaxx frames.rs 37-47 (`frame_windows_min_size', 41) `Ok(Value::Integer(0))', arity checked
by the callers.  Matches GNU (fw/fwms.el below).

## 4. Behaviour: PASS (one answer altered, to GNU's)

- frame-windows-min-size's subr: altered, and reachable.  `defalias'
  (data.c 961-982) keeps the old definition in the `function-history'
  property, so `(seq-find #'subrp (get 'frame-windows-min-size
  'function-history))' is the subr in GNU and Emaxx alike (fw/fwms.el):
  GNU and head answer 0 from funcall, eval, byte code, native code and
  mapcar; the base signalled `(error "Unknown function:
  frame-windows-min-size")'.  Wrong counts (3, 5) answer
  `(wrong-number-of-arguments #<subr frame-windows-min-size> N)' on all
  three.  A correction to GNU's answer, not a regression; see F1.
- funcall_subr_error's data on every path: sf/wna2.el, 20 subrs (car
  and its subr, cons, funcall, apply, +, if and its subr, quote, setq,
  file-exists-p, copy-file, file-name-directory, insert-file-contents,
  unlock-file, the frame-windows-min-size subr, local-variable-p,
  default-value, set-default, symbol-value) through native, byte-code
  and interpreted funcall with 1, 3 and 0 arguments, native mapcar, mapc
  and maphash, byte-code mapcar, and native, byte-code and interpreted
  apply of 9 and 0 arguments; plus eval (lexical, dynamic) and byte
  compilation of 11 forms (car 1 2, cons 1, if, setq a, copy-file "a",
  file-exists-p, funcall, apply 'car, car of 10, sort with car,
  run-hook-with-args).  47 lines, GNU = base = head byte for byte
  (including the compiler's warnings).
- Special forms through funcall and apply: `(invalid-function #<subr
  if>)' etc. from every caller (wna2 and the guard), unchanged.
- Native code's freloc wrapper of a special form (native_subr_0655 ->
  invoke_subr -> NativeSubr::call -> funcall_subr_error, now
  invalid-function where the base said "Unknown function: if"): not
  reachable.  sf/freloc.el gets comp.el's call optimization to emit
  it (`(let ((f (if g 'if 'if))) (funcall f t 1 2))'): GNU and Emaxx
  both refuse to compile it (libgccjit "too many arguments to fn_ptr:
  freloc->R6966_if_0 (got 2 args, expected 1)", a callref of a one-
  argument slot), and byte-opt turns `(funcall 'if ...)' into the form.
- Backtrace frames, quit points, debugger entry: the special forms'
  DEFUNs add no Lisp frame and call the same arms; eval_special_form's
  quote/function shortcut now compares the subr with Squote/Sfunction
  instead of the enum variant (same subrs); the file-name bodies run
  the base's preamble (same maybe_quit points, same handler calls); a
  declined native call reaches the same `call' (out of line now) with
  the same arguments.  No other answer, signal or frame differs.

## 5. The guards and tests: FAIL (F1)

- The file-name guard does what its name says: 45 operations x 4
  settings x 7 callers with the handler's log in order; expected output
  is GNU's at run time (cli_parity's oracle).  Run by hand: GNU = base =
  head (187 lines), and the head under EMAXX_GC_VERIFY=1 too.
- The special-forms guard checks the 21 forms as named (122 lines, GNU =
  base = head), but its frame-windows-min-size rows (the program's last
  four lines) call the symbol, which is window.el's defun in GNU and
  Emaxx (row 121 prints `(func-arity 'frame-windows-min-size)' = (0 .
  4)); they never reach the subr whose body de8b1276 adds, and the base
  passes them while its subr signalled.  F1.
- Mutation evidence (scratch/r469/p3/mutation-c.patch, mut-c.log):
  M7 (file-exists-p's search removed) and M6 (the arm on the arguments
  as given) each fail the guard from all seven callers; the first pass's
  M1', M2', M3 pin the preamble's orderings and M4 the union exclusion
  in `direct_admitting'.  Every ordering and choice the 45 bodies make
  has a failing row; the frame-windows-min-size body has none (F1).
  The callers' UNEVALLED exclusions (pre-existing, now load-bearing for
  `call_evaluating') were not mutated, but the guard's byte-code and
  native funcall/apply rows of special forms go through bcall_callee,
  plain_bcall_callee and call_subr_directly.
- abi.rs's two revised tests against decisions A and A2 (`git diff
  5393eb37 f66e5014 -- src/lisp/native_comp/abi.rs'):
  each_subr_carries_the_constant_entry_of_its_name loses exactly the
  facts comparison block, pins (1_436, 21) where (1_390, 67), and its
  (None, None) arm gains `assert!(subr.max_args() ==
  NativeMaxArgs::Unevalled, ...)'; the `one_function' arm is unchanged;
  test_support.rs untouched.  each_subr_s_constant_entry_is_the_one_its
  _facts_resolve loses the facts comparison, keeps `if', `setq',
  `quote' among the names with none, moves `file-name-directory' and
  `write-region' to the names with an entry, pins (1_434, 21) and makes
  the same assertion.  Both as decided, word for word; reasons in
  de8b1276's message.
- Other tests: each_general_entry_calls_its_own_subr_s_constant
  (10a7c427) now requires the special-form constant and constructor for
  the special forms' indexes and the base's two lines for every other,
  and counts 21 a table: stronger.  New:
  a_special_form_admits_no_direct_call_and_holds_its_defun.  No #[test]
  removed (`git diff ... | grep '^-.*fn '' lists no test), tests/ only
  gains the two guards.  No product path calls GNU's binary (no
  Command::new or GNU path in the added lines); cli_parity's use of the
  oracle is the harness.
- Status: the third pass's whole-library run (p3/lib-full.log) stopped
  at 06:49 at about 750 tests (eval_03), all ok but the expected root
  failure eval_02::byte_compile_file_reports_an_unwritable_target_like
  _gnu; the non-root gate on the final head is the whole run.

## 6. Cost: PASS

a. Native probes, unit.py, 100,000/300,000, base b469a -> head h469f
   (np/np.txt): native-local-variable-p 72.2 -> 72.1,
   native-set-default 84.1 -> 83.1, native-default-boundp 68.2 -> 68.2,
   native-default-value 69.1 -> 69.1, native-funcall-subr 216.1 ->
   217.2, native-funcall 350.2 -> 351.2, native-apply 560.2 -> 561.1,
   native-member 167.1 -> 167.2, native-boundp 68.1 -> 68.2.  All
   within +1.1; the log's table reproduces.
b. probes.sh's probes, unit.py (m.txt): mapcar-bc 33,595.2 ->
   33,693.8 (+98.6), apply-11 1,254.7 -> 1,259.8 (+5.1), string-match
   2,561.7 -> 2,564.7 (+3.0), callint 1,161,542.8 -> 1,162,060.0
   (+517.2).  By function (fn/*.txt):
   - apply-11: +5.1 and +5.1 (PAD min, 1000), run_verified +3.0 and
     run_verified'2 +2.0 in both, nothing else.  Instruction level
     (ins/a11-*.ann, .norm): run_verified 408.15 -> 413.15 a unit, real
     403.00 -> 403.00, padding 5.0 -> 10.0 (`nopl (%rax)' 0 -> 1, `nopl
     X(%rax)' 1 -> 2, `nopl X(%rax,%rax,1)' 1 -> 3, `xchg %ax,%ax' 0 ->
     1); the only mnemonic change is a `jb' become `jbe'.  Executed
     padding alone: the log is confirmed.
   - mapcar-bc: +110.0 and +103.1, run_verified'2 +100.0 and
     run_verified +3.0 in both; the rest changes sign (hash insert +7.9
     and -1.4, pdumper_load 0 and +2.8).  Consistent with the fourth
     pass's instruction-level account (the Return path's padding).
   - string-match: +3.0 and +3.1, run_verified +3.0 in both: the third
     pass's padding.
   - callint: +335.0 (min) and +138.9 (1000) here, against the fourth
     pass's -1,553.8 and -27.8 with the same binaries: the "below the
     base in both" does not reproduce.  The code-level functions move
     identically in both environments and net below the base: the
     DEFUNs setq +248, let'2 +40, while +24 against eval_native_form'2
     -321; signal_after_change +296 against its closure -267 and
     defer_after_change -123; eval_sub'2 -69; funcall_value'2 -27;
     NativeSubr::call +30 against native_subr_1184 -20 and
     invoke_other_subr -15; direct_native_funcall'2 +21 and
     prepare_to_modify_buffer +22 (padding, p4/ins/cip-*);
     native_subr_1293 +18.  The excess is in data-dependent work whose
     size and sign change with the environment and the session: the GC's
     scan (mem_find +272/+38, the conservative closure +265/+36,
     collect_below_stack_top +80/+17; the fourth pass had mem_find
     -515/-84), live_small_vector_holding +88/+83 (its callers mem_find
     and the closure), memcmp +59/+82 (ins/ci-*.tree: from
     find_interned, +82), memcpy +46/+49 (from read_key_sequence, whose
     own count is identical: alignment).  Placement, apart from 9 real
     instructions.
   - The `mov': real and this round's.  native_subr_1293
     (local-variable-p's entry) at h469f executes `cs mov %rsi,%rax'
     (bb9115) once a call before `mov (%rbx),%rsi', because the active
     call's interpreter is loaded into %rsi, f66e5014's out-of-line
     `NativeSubr::call(self, interp, ...)''s second argument register,
     where the base loaded it into %rax (b887be) and called the body
     `*%r9' on the slow path (p4/ins/ci-*.ann; dis/nlv-*.s).  9 a unit
     in callint (plus one executed `xchg %ax,%ax', padding).  The
     condition does not require it fixed: callint's allowance is 50, the
     round's code-level change in callint nets below the base, and the
     rest is placement.  If the landing side wants it gone, the
     candidate the fourth pass did not try is `call' taking the
     interpreter first, as the body does (untested; it changes the
     signature of `call' and its one caller).
c. Startup (st/, two runs each, interleaved, env -i): base 111,642,670
   and 111,644,089, head 111,582,543 and 111,580,794: 60,127 and 63,295
   lower, as the log's four-run means (59,024.5 lower).  Size (size -A):
   .text +23,136 (the 45 bodies and the DEFUNs), .eh_frame +4,552,
   .rodata +174,080, .data -256,672: NATIVE_SUBRS moves from .data
   (`nm -S': 0x3e850 = 256,080 = 1,455 x 176) to .rodata (0x2aa08 =
   174,600 = 1,455 x 120), immutable once `facts' is gone.  Explained,
   but the subr was 176 bytes, not 296 (F4).

## 7. Anything else: FAIL (minor: F2, F3, F4; and F1's claim)

Checked comments that state callers or GNU: SubrFunction's "no table
has" one (true, the protected test asserts it); call_resolved_subr's
"each has taken a special form to its own path" (true: resolve_symbol_
call 2261, eval_call 1236, the BuiltinFunc arm 2575); the six SAFETY
comments (true, 2 above); `call''s and `call_evaluating''s eval.c lines
(3139, 3143, 3183 cited as 3182, its comment line; 3187-3192;
3190-3191; 2548-2549: right); comp.c 865 (freloc's `function.a0':
right); frame.c 310-318 (right).  Findings below.

## Findings

F1. frame-windows-min-size's subr changes answer with no guard row, and
the log says no Lisp reaches it.
- What: de8b1276 gives the subr frame.c's body (0); the base signalled
  "Unknown function".  The log (third pass, C and D) says "no Lisp
  holding the image reaches the subr object" and "unreachable from Lisp
  in the image".  It is reachable through `function-history' (data.c
  961-982), in GNU and Emaxx.  The guard's frame-windows-min-size rows
  call window.el's function, so nothing pins the body: any body, or
  none, passes them (the base did).
- Evidence: scratch/r469rev/fw/fwms.el: GNU and head `(funcall (nil nil
  nil nil) 0)', `(eval 0)', `(bc 0)', `(native t 0)', `(mapcar (0))';
  base `(err (error "Unknown function: frame-windows-min-size"))' in
  each; guard row 121 `(func-arity 'frame-windows-min-size)' = (0 . 4).
- Correction: a "Test:" commit with a cli_parity row that calls the
  subr from `function-history' from native, byte-code and interpreted
  funcall, apply and eval, with 4 and with 3 or 5 arguments (GNU: 0 and
  wrong-number-of-arguments with the subr); correct the log's claim and
  record de8b1276 as replacing the base's divergence with GNU's answer
  (not behaviour-neutral for this subr).

F2. `NativeSubr::call''s comment misstates its callers.
- What: abi.rs 330-338 says the callers "hold the subr at a constant
  index of the constant table".  The five entries' declines do;
  `invoke_other_subr_slow' (runtime.rs 3172) is reached from
  invoke_other_subr with any subr, a run-time pointer.
- Correction: name the five constant-index slow paths and say
  invoke_other_subr_slow's subr is not constant.

F3. Two comments the change leaves stale or misplaced.
- core.rs 2270-2272: builtin_call_error's `//' comment ("eval.c:
  funcall_subr reports the resolved subr object. eval_sub reports the
  source callee instead...") now sits above call_resolved_subr's doc
  comment, which 28ed1858 inserted between it and builtin_call_error.
  Correction: move call_resolved_subr above that comment.
- runtime.rs 2960-2962, invoke_subr: "the general entries of a subr
  with no body" names a case de8b1276 removed from both tables.
  Correction: drop it (or say only a test descriptor has none).

F4. The log's size account: "a NativeSubr is 120 bytes (it was 296)".
- Evidence: `nm -S' of bin/b469a: NATIVE_SUBRS 0x3e850 = 1,455 x 176.
- Correction: 176 bytes (`facts' was 56 of them).

## Outside the round

- Recorded already: unlock-file answers the handler's value where
  Funlock_file answers nil (filelock.c 691-694); `direct''s none;
  abi.rs's `find_builtin' OnceLock HashMap; the by-name paths
  (`name_facts', `call_with_facts', PRIM_FACTS, lisp.rs's call by name,
  and the preambles' calls by name, e.g. "directory-file-name",
  "barf-if-buffer-read-only"); executed padding of the 32-byte
  alignment.
- memory-info, list-system-processes and process-attributes with
  `default-directory' nil: GNU signals `(wrong-type-argument stringp
  nil)' (Ffind_file_name_handler's CHECK_STRING of BVAR directory);
  Emaxx, base and head, skips the search and answers
  (file_name_handler_candidates filters non-strings, system.rs
  3357-3359; sf/dd.el).
- dispatch_file_name_handler and file_primitive_preamble dispatch on the
  operation's name by string at each call, where GNU's preamble is each
  DEFUN's own code; the round's bodies keep that mechanism.
- funcall_subr admits any count above the minimum for a maximum above 8
  (eval.c 3143, 3183); Emaxx's tests bound it by the maximum.  No table
  has such a subr (runtime.rs's test descriptor only).
- The fourth pass's callint by function (-1,553.8, -27.8) is
  session-specific (this session +335.0, +138.9 with the same binaries):
  callint's GC scan and libc work move with the work directory.

## Re-check (ca1f4fe0, eaddbf90 and the log's "Fixes after the review")

Same rules as before: nothing built or changed in /home/user/emaxx-r469.
Scratch files are in scratch/r469rev/recheck/.  `git diff f66e5014
wip/r469' touches core.rs, abi.rs and runtime.rs (comments only) and
tests/cli_parity.rs (+44 lines).

- F1: fixed.
  - frame_windows_min_size_s_subr_answers_as_its_defun_from_each_caller
    tests what its name says.  It takes the subr from
    `(get 'frame-windows-min-size 'function-history)'; its first row
    prints `(eq zz-s (symbol-function ...))' = nil, so the subr is not
    window.el's function.  It prints the subr's arity, then calls the
    subr with 4, 3 and 5 arguments from native, byte-code and
    interpreted funcall, apply and eval, and from a native lambda under
    mapcar.
  - I extracted the program from the committed test; it is byte for
    byte the landing side's fix/fwms.el.  Run under Corpus::run
    conditions:
    - GNU and the head print the same 6 lines (0 for every 4-argument
      call; `wrong-number-of-arguments #<subr ...> 3/5').
    - The head prints the same under EMAXX_GC_VERIFY=1.
    - The base differs: "Unknown function: frame-windows-min-size" on
      the two 4-argument rows and the mapcar row.
    - So the test fails on the base and passes on GNU and the head.
      Changing the body's answer would fail its 4-argument rows.
  - The comment's claims:
    - data.c 961-982 (`defalias' -> add_to_function_history, 980):
      right.
    - frame.c 310-318 (DEFUN of 4 and 4, `make_fixnum (0)'): right.
    - eval.c 3139-3143 are funcall_subr's admission tests.  The
      signal itself is 3191-3193.  For the three eval callers the
      error comes from eval_sub's own check (2542-2546, original_fun
      being the subr), not funcall_subr.  This is imprecise, not
      wrong in effect: the data is identical.
  - The log now says the subr is reachable and that de8b1276 is not
    behaviour-neutral for it.
- F2: fixed.  abi.rs 332-338 names the five declines with a constant
  index apart from `invoke_other_subr_slow', "which is given any subr".
- F3: fixed.
  - builtin_call_error's `//' comment is back above
    `builtin_call_error' (core.rs 2294-2296).
  - invoke_subr's comment (runtime.rs 2959-2963) now names "the
    UNEVALLED entries and the cases the entries of their own decline"
    (true: native_subr_0655 and the slow_unary_subr callers).
- F4: fixed in the log: 176 bytes at the base (1,455 x 176), `facts' 56
  of them, 120 now.

Nothing new to find.  The new test uses GNU only as cli_parity's
oracle; the added lines have no Command::new and no GNU path.  Product
code changes only in comments.  Two cosmetic leftovers, both passing
fmt and clippy:
- invoke_subr's reflowed comment leaves a short line ("Out of line,
  so that a caller's").
- The new #[test] follows the previous test's closing brace with no
  blank line.

The landing side's test.log records two passing runs (31.8 s and
31.9 s); which of them ran under EMAXX_GC_VERIFY=1 is not in the log.
