# Review of round 445 (mirrors plan R13: nil and t at lispsym)

Commits 7eb44d0c..fc881869 (wip/r445), reviewed from a detached worktree
/home/user/emaxx-r445rev at fc881869 with its own target directory
(gate profile, Rust 1.100.0, -j2, LANG=C LC_ALL=C).  Release binaries:
base bin/r444f2, head bin/r445e (and r445, r445b-d for bisecting).  GNU:
/home/user/emacs/src/emacs.  Programs and logs:
/home/user/emaxx-work/scratch/r445rev/.

## 1. Soundness of the static: FAIL (one hole, overlapping editors)

What holds:
- alloc/symbols.rs:1035 `unsafe impl Sync for LispSym {}`; the claim is
  HostSymbols' (types/symbols.rs:1417).  Reached through `of_word`
  (types.rs:216, no check) and `builtin_lisp_symbol` (alloc/symbols.rs:1103,
  debug_assert of `runtime::held()` only).  Every `of_word` caller is on a
  Lisp-running path (core.rs, bindings.rs, variables.rs, definitions.rs,
  pdumper load, native runtime), which holds the runtime; `Value` is not
  Send and `pub(crate)`, so no public entry reaches a cell.  The SAFETY
  comment's "a symbol's word ... not Send" does not cover the constants
  Value::Nil/T (any thread can make them, and `Value::Nil.bare_symbol()`
  reaches nil's cell with no assertion); in the base the same reach went
  through `with_current`, which took the runtime.  No offending path found.
- Every collection: `mark_static_roots_into` -> `mark_thread_local_roots`
  -> `mark_scope_roots` -> `mark_lispsym_roots` (types/symbols.rs:1981,
  alloc/symbols.rs:1116): name, value/alias, function, plist.  The cells'
  gcmarkbit is never set (eval.rs:5726 marks Kind::Symbol only, never
  nil/t/unbound), so the sweep has nothing to clear; it counts 3 used
  (alloc/symbols.rs:1352).
- Images: `into_permanent` precedes every load (pdumper/mod.rs:438), never
  unmapped; the load installs flags/function/plist into lispsym
  (`install_lispsym_cells`, image_install.rs:38) after `init_lispsym`
  (eval.rs:8221) in construct.
- Sequential editors: `init_lispsym` resets at each construct; template
  clones install `kept_lispsym`.  The round's two ownership tests pass
  plain and under EMAXX_GC_VERIFY=1.
- Dump with fresh objects on nil's/t's plists and t's function, start
  from it (q3/dump.el, after.el): GNU, base, head identical; head also
  under EMAXX_GC_VERIFY=1 (dump and load) and EMAXX_GC_STRESS=1 (it
  exists, alloc.rs:1750, but collects only at some maybe_gc points: 3
  collections for 100 iterations).

The hole (scratch copy of fc881869 with probe tests,
scratch/r445rev/mut, test
`r445rev_a_native_function_in_t_from_a_dropped_clone`): editor A =
Interpreter::new(); editor B = initialized_upstream_batch_interpreter()
made while A lives; B native-compiles (lambda (x) (list 'tf x)) into t's
cell; B is dropped, whose NativeSharedState::drop closes its units
(native_comp/runtime.rs:1793-1800 -> alloc/vectors.rs:1862 dlclose); A
evaluates (funcall t 2): SIGSEGV, gdb: `#0 0x7fffe68f7100 in ?? ()` `#1
native_call_trampoline` `#2 NativeRuntime::invoke_fixed` ... `eval_in`
(native-probe-gdb.log).  In the base A's t was its own (void-function t).
Process-wide cells plus per-editor native units: a dropped editor's
released code stays reachable from t's function cell for an editor that
outlives it.  Not reachable from the CLI binary (its editors follow one
another; construct resets), only from overlapping editors (tests,
embedding).

Overlapping editors, heap objects (probe
`r445rev_an_editor_dropped_beside_another_leaves_nil_and_t_whole`): B
puts fresh strings, uninterned symbols, a float, a vector and a lambda on
nil's/t's plists and t's cell, is dropped, A collects four times and
reads them whole: passes plain and EMAXX_GC_VERIFY=1 (the marking is
sound).  Overlapping, reset (probe
`r445rev_an_editor_made_beside_a_loaded_one_resets_t_s_plist`): A =
initialized_upstream_batch_interpreter(), then Interpreter::new() while A
lives: A's (list (type-of (get t 'cl--class)) (length (symbol-plist t)))
goes from (built-in-class 8) to (symbol 0) (init_lispsym, eval.rs:8221).
In the base A kept its own.  Probe sources: scratch/r445rev/probes.diff.

## 2. The words: PASS

- Made: `Value::Symbol` (types.rs:1796, cell - lispsym), `symbol_of_cell`
  delegates; read: `kind`/`symbol_cell`/`bare_symbol` via `of_word`.
  No `identity_ptr() | TAG_SYMBOL` left; the remaining identity_ptr uses
  compare identities with identities (AddressNames, local_cells,
  handler memo, copier map) or are tests converted to cell addresses.
- Conservative scan: `maybe_values` (alloc.rs:3198) both tries, always,
  as mark_memory 5313-5318; scan_words and conservative_values use it.
  Mutation (second try disabled by an env switch in the scratch copy):
  a_symbol_named_only_by_a_stack_word_survives_a_collection fails ("the
  symbol's word names the symbol"); with the try it passes.
- valid_lisp_object_p's counterpart: native decode_word adds lispsym
  before mem_find (runtime.rs:7319-7330); 0/48/96 are immediates first.
- Image: symbol references go through Value (reloc_value, `.word()`);
  alias raw pointers fixed in beb64b3f (DumpToEmacsPtrRaw 12 /
  DumpToDumpObjectPtrRaw 13, alias_target load.rs:2060); nil/t copied by
  CopyFromDump (code 2).  `next` is rebuilt, lispsym cells first.
- Native: comp.c never dereferences a symbol (no XSYMBOL/lispsym in
  comp.c; nil immediate, the rest d_reloc, 1790-1806); loader encode is
  `value.word()`; backend.rs has no symbol constant but nil.  The 0/48
  cases removed from invoke_native_symbol_value/native_get_symbol_name
  are covered by bare_symbol (unbound still excluded).
- Symbols with position hold the bare symbol's word; symbol_with_pos_is
  and plist_get compare words.

## 3. Behaviour: PASS, with one unstated change (toward GNU)

q3/nt.el (names, symbolp, eq, fset nil/t, set/setq/makunbound/let/
defvaralias/set-default/make-local/watchers/defvar of nil and t,
setplist, put/get, funcall nil/t), interpreted and native-compiled
(runnat2.el), and after a dump and load (after.el): GNU, base and head
identical; head the same under EMAXX_GC_VERIFY=1.

Changed (q3/lexnil.el): a closure binding nil or t lexically,
`(funcall (make-interpreted-closure '(nil) '((setq nil 5) (list 1)) '(t)) :k)`:
GNU (ok (1)); head (ok (1)); base (err (setting-constant nil)); same for
t, and for the environment read back ((nil . 7) t).  Since 567dde0b
(bin/r445 already): Fassq now finds the (nil . x) binding by word.  A
fix toward GNU, but the round says "Lisp-visible: none" and no test
covers it.  Not changed (pre-existing, base same): eval of a lexically
bound nil returns nil (GNU :k); after (unintern "nil" obarray) GNU prints
nil as #:nil under print-gensym, Emaxx as nil.

## 4. Tests: PASS

New tests (9: 6 cli_parity, 3 library) pass at fc881869, plain and
EMAXX_GC_VERIFY=1 (newcli-*.log, newlib-*.log).  Expected outputs: the
cli tests compare with GNU's run; ownership tests' strings checked on GNU
((2 ("xxx" r445-u 1.5) [(r445-a . "b") [r445-a r445-a]] (lambda (x) (* x 3)))
and (nil nil nil nil)).  The alias test: base segfaults on the load,
head = GNU (5 nil t zz-base nil t t t 9 (setting-constant zz-alias-t))
(alias/).  Order: every "Test:" commit precedes its fix (fbf29cf6,
42859f89 < 25d2e006; 66a1b86a < 3ab11c4c; 69597870 < beb64b3f; b53d8e46
< d4ffd875; 4abf2e96 < 317eb9a3, fc881869).  Changed assertions (round
audit R8, 15): equivalent in the new representation (bound_len +2 for
nil and t, cell addresses for words, reloc code 13/14); 42859f89's
expectation was replaced by 66a1b86a's (the interim design's), not
weakened.  d73e710f: the cause is right; the base's own release build
(bin/r444f2) answers the old mutex program ((9 100 99 990) (17 100 198
1881) (64 100 99 6435)), head's release 100s, GNU 100s; new program 100s
on all (census/).  Holding the objects counts them at both censuses, so
the differences are unchanged: not weaker.

Library groups at fc881869 (scratch/r445rev/tests, fixture image of
this build): GA (lisp::alloc, lisp::types, eval::{symbol_cells,core,
variables,roots,runtime}, native_comp, pdumper, bytecode, runtime,
completion, anti_cheat, nil_and_t, plist, the three census tests) 556/556;
eval_01+02 719/720; eval_03+04 586/586; rest of eval::tests 409/409; the
same under EMAXX_GC_VERIFY=1.  The one failure is
byte_compile_file_reports_an_unwritable_target_like_gnu, root only
(unexpected-success: root writes a 0555 directory).  Not run:
lisp::primitives::tests (1066) and the rest of cli_parity.

The "Test:" commits b764f193, f4ba3de0 and d73e710f follow the change:
they adjust tests the change exposed (stale stack words, the scan's two
tries), not guards before a fix; their assertions are unchanged or
equivalent.

## 5. Anything else

- round_audit: HARD 0; R4 LISPSYM (GNU's lispsym); R8 15 (above);
  tests +9/-0, assertions +37/-15.
- No other static/cache/table (diff grep); `kept_lispsym` is cfg(test),
  listed in ROOTS_RESET_AFTER_LOAD.  No test-name keying, no forward to
  GNU, no attribution (messages and diff grepped; author/committer Ray).
- specbind (variables.rs:2722) `unsafe fn` taking a word: callers pass
  `Value::Symbol(*symbol)` (any SymbolName; only nil/t/heap cells exist
  as SymbolNames, builtin_lisp_symbol is called with 0 and 1 only) or
  `lisp_symbol`'s result (is_symbol: unbound excluded): contract met and
  the comment true.  lookup_symbol_plain's callers check symbol_cell.
- funcall_interpreted_lambda (core.rs:2634-2700): maybe_remove_pos +
  BARE_SYMBOL_P, BASE_EQ &rest/&optional, error order (invalid-function
  per parameter, wrong-number-of-arguments, trailing invalid-function,
  then excess) as eval.c:3279-3322.  Fsetq (definitions.rs): value
  evaluated before CHECK_SYMBOL's error, Fassq on the word, as eval.c.

## Incident

At about 08:51:50 UTC the kernel's OOM killer (memory cgroup shared by
this session) killed the landing gate's lisp::primitives::tests process
(pid 29401, user gate, 6.9 GB RSS, /home/gate/out/r445/summary.json:
"primitives exited with -9").  At that moment this review ran its eval
test group (3.3 GB) and a gate-profile build of the probe copy at once.
The landing gate's primitives group needs a rerun.  Later builds and
probes ran alone.
