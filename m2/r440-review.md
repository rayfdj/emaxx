# Review of round 440 (soundness round E2): wip/e2 535e3507 against 5e3b449d

Reviewer's notes.  Worktree /home/user/emaxx-e2 (clean, 535e3507), 23 commits, 31 files, +1,589 -782.
Binaries: GNU /home/user/emacs/src/emacs, base bin/base439/emaxx, head bin/e2final/emaxx; the gate
build of the worktree (target/gate, fresh at 535e3507) for the tests.  Scratch: scratch/r440/ (programs
in progs/ and extra/, runner tools/run3.sh: cwd and HOME a scratch dir, LC_ALL=C, stdin /dev/null, as
cli_parity's Corpus::run).

## Verdicts

1. Cheating: PASS.  2. C/Lisp boundary: PASS with one finding (treesit's symbol by name, a regression
of an edge).  3. Breakage: (a) one regression (the same treesit edge), (b) PASS, (c) PASS, (d) two
misclasses, both harmless to this branch's soundness but one names a site this branch does not fix.
4. Tests: PASS.

## 1. Cheating

- `git diff --stat 5e3b449d 535e3507 -- tools .github`: empty.  No `#[allow(`, `#[expect(`, `cfg_attr`
  in the added lines.  No added line in src names a test, a corpus, an `e2-` symbol, a probe, an
  environment variable or spawns a process (grep of the src diff).
- Assertions: none removed or weakened; the two `unreachable!` lines the diff deletes are re-added
  (native call_word_target, translate_region_internal's re-indent).  Added: add_to_log's
  `assert!(nargs <= 10)` (xdisp.c vadd_to_log's eassert; every caller passes one or two arguments),
  pre_write_convert's `expect` on a string it just made.  Library test edits are the NativeArgs
  signature only.  No library test added; cli_parity +8, none changed.
- Every new test's program, run on the three binaries (scratch/r440/progs):

| test | GNU | base439 | head |
|---|---|---|---|
| killall-watchers | ("new-kkk" (e2-kept-fn) (makunbound)) / ("new-kkk" (e2-kept-fn)) | panic "infallible string copy allocation", abort | = GNU |
| killall-remade | kill: ((e2-hook e2-kept-fn) (e2-keep2 . 2)) nil ...; remake ... "remade"; remake-hook ... | brings the killed e2-keep back in all three | = GNU |
| autosave-error | Error (auto-save) ... No such file or directory, /nonexistent-e2-dir/sss/#e2# / (1 t) | "peculiar error: " and freed words | = GNU |
| hash-literal | (3 (("key-one" "value-one") ...)) | = GNU | = GNU |
| search-propertize | ((44 "xx") (47 "yy") (nil 1) (44 "xx" 1)) | = GNU | = GNU |
| overlay-hooks-recorded | ("abXcdef" "0123x456789" ((a nil) (b nil) (b t))) | ... (b t) (a t)) | = GNU |
| killall-hook-killed (= m2/hookkill.el) | (nil nil ((makunbound nil t) (makunbound (e2-kept) t))) | (t (e2-kept) ...) | = GNU |
| treesit-pattern-advice | (#("(a ZZ [ZZ . \"s\"])" 3 5 (face bold) 7 9 (face bold)) #("ZZ (b @c)" 0 2 (face bold)) 11) | ("(a zz [zz . \"s\"])" "zz (b @c)" 1) | = GNU |

  Each matches the test's comment and the log's stated answers.  The tests compare against GNU live
  (assert_same); no expected value is written in.

## 2. The C/Lisp boundary

- treesit.c Ftreesit_pattern_expand / Ftreesit_query_expand: concat3 and Fmapconcat are direct C
  calls; Emaxx calls the `concat' and `mapconcat' primitives through primitives::call
  (dispatch.rs:427, the direct path, no function cell), and mapconcat funcalls the symbol (an advice is
  seen: the test's 11 calls).  BUT the symbol is `Value::symbol("treesit-pattern-expand")`
  (treesit.rs:220), interned by name at each call, where GNU passes Qtreesit_pattern_expand, its
  startup symbol.  After an `unintern' the two differ, and the base, which recursed in Rust, agreed
  with GNU (finding F1 below).  The keywords' comparison by name (treesit.rs:173) is the base's.
- kill-all-local-variables against buffer.c:1119 reset_buffer_local_variables: `Fget (local_var,
  Qpermanent_local)' read before the watchers (misc_keymaps.rs:1300, as before);
  notify_variable_watchers only when trapped_write (the round's 06b3707b, as GNU), the hook's second
  notification under the same test; the element test `Fget (elt, Qpermanent_local_hook)' now
  misc::direct_get (fns.c Fget, overriding-plist-environment included; it was a by-name primitive
  call); Fnreverse of a non-list the `nreverse' primitive directly; `permanent-local-hook' a KEY_NAMES
  entry (DEFSYM'd by buffer.c).  The hook's list is read after the first notification (GNU's
  XCDR (XCAR (tmp)) after the watchers), the stored value the watchers' when the binding stands.
- prepare_to_modify_buffer (insdel.c:prepare_to_modify_buffer_1): signal_before_change then
  `Fset (Qdeactivate_mark, Qt)' (insdel.rs:164); signal_before_change runs first-change-hook,
  before-change-functions, then report_overlay_modification when buffer_has_overlays;
  report_overlay_modification_before resets and fills last_overlay_modification_hooks (Foverlay_get
  only, no Lisp) and runs a rooted copy (SAFE_ALLOCA_LISP), each hook list only when its overlay is in
  the current buffer, each function called with call4/call5's arguments through Ffuncall
  (call_function_value); signal_after_change runs whatever the vector holds then, after
  after-change-functions, when the buffer has overlays (buffer.c:4084-4160, insdel.c
  signal_after_change).  The vector is marked with the static roots (eval.rs), emptied in the image
  and listed in ROOTS_RESET_AFTER_LOAD (GNU's _used is 0 at a dumped start).  Matches.
- auto_save_error (fileio.c): ring_bell, Fformat and Ferror_message_string direct, display-warning
  through its symbol with Qauto_save: as GNU 30.2.  insert-file-contents' notfound and write_region's
  unlock-then-modtime-then-report order: as fileio.c.

## 3. Breakage

### (a) GNU's behaviour kept

Beyond the tests, a broad overlay program (extra/ov-broad.el: insertion before/inside/behind,
deletion, replace-match, put-text-property, translate-region, subst-char-in-region, upcase-region,
insert-file-contents, a hook that changes the buffer, combine-after-change-calls, a hook that deletes
its overlay): head = GNU in all twelve cases; base differed in the nested case (it ran the first
change's (n t) where GNU runs the nested change's recorded hooks).  Kill-all edges (extra/):

| program | GNU | base | head |
|---|---|---|---|
| ka-sethook (watcher sets the hook) | (t (e2-kept2 e2-kept) ... (makunbound (e2-kept2 e2-kept) t)) | (t (e2-kept) ...) | = GNU |
| ka-sethook-kill (sets, then kills: log's case (a)) | (nil (e2-kept2 e2-other) (... (makunbound (e2-kept2) t))) | (t (e2-kept) ...) | second notification (e2-kept): the documented limit |
| ka-order (three trapped locals) | (e2-c e2-b e2-a) | (e2-a e2-b e2-c) | as base (N1) |
| ka-newbinding case 2 (watcher makes e2-new) | ((e2-keep . 0) (e2-new . made)) | ((e2-keep . 0)) | as base (N2) |
| ka-uninterned (60 uninterned locals made by a watcher, collected) | (60 (80)) | (1 (80)) | (0 (80)), no fault, GC_VERIFY clean (N2) |
| ka-overriding (overriding-plist-environment) | (t t (e2-k)) | (nil nil nil) | as base (N3) |
| ts-unintern | ("(a b [c d])" "(a) b") | = GNU | ((void-function treesit-pattern-expand) ...) (F1) |

### (b) Cost (callgrind, unit.py, minimal environment, one valgrind at a time; workdirs
scratch/r440/w-base and w-head, the same length)

| probe | base439 | e2final | diff |
|---|---|---|---|
| callint (200 600) | 1,244,406.9 (rerun 1,244,406.4, 1,244,395.5) | 1,155,103.2 (1,155,116.7, 1,155,109.4) | -89,304 |
| callint-p (2000 6000) | 17,320.8 | 17,315.0 | -5.8 |
| string-match (20000 60000) | 2,591.6 | 2,577.7 | -13.9 |
| killall (2000 6000) | 36,985.2 | 35,042.9 | -1,942.3 |
| replace-match (2000 6000) | 31,959.0 | 31,716.7 | -242.3 |

callint's base is environment-sensitive (probes.sh's path gave 1,165,476.0 against the head's
1,155,460.2); the head is the cheaper in both.  mapcar-bc by function (fn.py, the same workdir for
both): PAD min 33,906.6 -> 33,892.7 (-13.9), PAD 1000 33,894.9 -> 33,891.1 (-3.8).  Rows of |d| >=
0.25: hashbrown RandomState insert -8.6 / -0.7, pdumper_load -3.1 / +1.1, _int_malloc +0.7 (PAD min
only), bignum division +-0.3..0.7 with signs that flip between the environments: one-time loader and
startup work.  No byte-code, mapcar or funcall function appears (all |d| < 0.25).  The log's account
(probes.sh's +17 is the workdir's path, layout) holds.

### (c) Soundness of what the round adds

- Borrows across Lisp: record_overlay_modification_hooks holds `interp.buffer.borrow()` across
  overlay_property_with_category, which takes `&Interpreter` (no Lisp).  decode_into_work_buffer
  makes its string under the buffer's borrow (no interpreter, no Lisp).  No `&mut' or RefCell
  borrow of the round's is held across a call that runs Lisp.
- Values across Lisp: kill-all's `names'/`kept' (Vec<SymbolName>, heap) are dereferenced only while
  the name's binding stands (buffer_alist_value is Some, so the key is that live symbol);
  SymbolName's Eq and Hash are by address (types.rs:661, 683), LinkedHashMap::remove keeps order; the
  name in use is a stack word across its own watchers.  Memory-safe; an address reused by a new
  symbol bound during the walk could be walked as the old name (semantic only, contrived).
  reset_permanent_hook's held/standing/newlist are stack words.  The spilled SmallVecs (macro args,
  debugger args, condition names twice, format specs) are copied into registered roots for the call;
  directory_files' entries a RootedVec; the process insertion's plists, the dump's referrers, the
  help form's Result, gnutls' results, call-process's error, save-window-excursion's Result: registered
  roots.  OverlayHookCopy is registered while its functions run.
- unsafe: NativeArgs' blocks state their contracts (split_first, word, slice "for a call that
  returns"); the address is a slice's or native code's checked pair.  search.rs: the cell keeps its
  Box::leak'd pattern, freed only when not busy (free_entry, SearchBuf::drop, release_emptied_cell);
  lookups and clear_regexp_cache skip busy cells; mark_regexp_cache reads `syntax_table' alone
  through addr_of (no reference); the running search's `&mut entry.pattern' covers other bytes, so
  the collector's read is disjoint.  True as stated.  Nit, not the round's: loader.rs's
  `unsafe { Library::new(..) }` moved verbatim into open_unit_library without a SAFETY line (none at
  5e3b449d either).
- source_string (treesit.rs:250) clones the Env (a RootedVec) to give query_expand `&mut`: harmless.

### (d) The census (census/heapvals.txt: 293 sites, FIXED 14)

All 14 FIXED read: core.rs:1135 and 1872, variables.rs:4293 and 4417, coding.rs:3926 and 4460,
misc_keymaps.rs:1279, interactive.rs:2371, pdumper/mod.rs:179, processes.rs:3646, styled_format.rs:675
(FormatSpec's only Value is `argument'), system.rs:3228, reader.rs:1060 / print.rs hash_table_from_plist:
each fixed as stated, except
- M1: system.rs:2696 (file_primitive_preamble's `args') is FIXED only on wip/e3 (b7e9c173).  At
  535e3507 it is as at 5e3b449d: file-newer-than-file-p expands args[0], stores it in the Vec, then
  expands args[1] (system.rs:2775-2776, a handler's Lisp).  The log says so; the class is not this
  branch's.
Sampled 23 others: ROOTED vm.rs:3860, resource_forms.rs:292, backend.rs:721, coding.rs:3728,
display.rs:4991, lists.rs:771, file_io.rs:1781, key_sequence.rs:210, loading.rs:272, processes.rs:684,
tty.rs:8212; NOTHING BETWEEN buffer.rs:3736, vm.rs:688, runtime.rs:3633, completion.rs:1143,
file_io.rs:1291 (encode_translation_tables uses direct_get, no Lisp), keys.rs:636, reader.rs:1505;
NO LISP VALUE vm.rs:5302, coding.rs:1439, files_process.rs:2795 (a String), menu.rs:1254,
processes.rs:2933.  Misclassed, harmlessly:
- M2: backend.rs:721 `frame' is Vec<*mut LValueOpaque> (libgccjit handles), no Lisp value: NO LISP
  VALUE, not ROOTED (reachable).
- vm.rs:5302 `entry_exit' (FastExit, whose Return holds a Value inline) is taken before the loop's
  first Lisp: NOTHING BETWEEN rather than NO LISP VALUE.  Label only.

## 4. Tests

- cli_parity, the 8 new tests, `cargo test --profile gate --test cli_parity -- --exact`, LANG=C
  LC_ALL=C: 8 passed plain, 8 passed under EMAXX_GC_VERIFY=1 (the variable reaches the children:
  0.49 s plain, 0.69 s verified for one program).
- No new library test.  Related library tests (filters kill_all overlay interpreter_fields
  every_reset_root treesit auto_save last_overlay regexp_cache add_to_log): 76 passed plain, 76 under
  EMAXX_GC_VERIFY=1.
- The extra programs and hookkill.el on the gate build under EMAXX_GC_VERIFY=1: no fault.

## Findings

The round's:
- F1 treesit.rs:220: query_expand passes `Value::symbol("treesit-pattern-expand")`, interned by name
  at each call; GNU's Fmapconcat is given Qtreesit_pattern_expand.  Program extra/ts-unintern.el
  (keep the two subrs, `unintern' "treesit-pattern-expand", call them on '(a b [c d]) and '((a) b)):
  GNU ("(a b [c d])" "(a) b"), base439 the same, head ((void-function treesit-pattern-expand)
  (void-function treesit-pattern-expand)).  A KEY_NAMES entry with cached_symbol!, as the round did
  for permanent-local-hook, keeps the startup symbol.  The log lists it under "not this round's";
  the by-name call is e17a1bfe's.

Not the round's (the code was the same at 5e3b449d):
- N1 misc_keymaps.rs:1279 / eval.rs:6170: the walk is in first-binding order; GNU's local_var_alist
  has the newest binding first.  ka-order.el: GNU (e2-c e2-b e2-a), base and head (e2-a e2-b e2-c).
- N2 local_cells.rs:318: bindings a watcher makes during the walk are dropped by the splice (base
  dropped them by clearing all); GNU keeps them unless the next deletion has `last' nil.
  ka-newbinding.el case 2: GNU ((e2-keep . 0) (e2-new . made)), base and head ((e2-keep . 0));
  ka-uninterned.el GNU 60 kept, head 0 (base 1).  Also, a binding the walk deletes stays visible to
  later watchers (the deletions are deferred to the splice), where GNU's is gone as it is reached.
- N3 misc_keymaps.rs:1300: `permanent-local' read with get_symbol_property_of, without Fget's
  overriding-plist-environment.  ka-overriding.el: GNU (t t (e2-k)), base and head (nil nil nil).
- N4 system.rs:2775-2776 (census M1): fixed by E3's b7e9c173, not on this branch.
- N5 loader.rs open_unit_library: an unsafe block without a SAFETY line, moved verbatim.
