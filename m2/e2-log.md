# Round E2 (redo): values held across Lisp kept where the collector reads them

Design log, written as the work goes.  Worktree /home/user/emaxx-e2, branch wip/e2, from
runtime-performance 5e3b449d (round 439).  The first attempt's record: m2/recovered-e2-e3.md, section E2.

## 1. The census tool

/home/user/emaxx-work/census/heapvals.py ROOT [READINGS] -> census/heapvals.txt.  Python, by text:
comments, strings and `#[cfg(test)]' items blanked; files of test modules, the gate's audits
(anti_cheat.rs) and src/bin left out.  Functions are found with their impl's type (the owner).

- Types holding Lisp values: Value, SymbolName, the object references (ConsRef ... FinalizerRef),
  LispError, EnvFrame, and every struct, enum or alias whose definition names one, to a fixpoint.
- Heap holders: a container (Vec, SmallVec, Box, VecDeque, HashMap/Set, IndexMap/Set, BTreeMap/Set,
  Rc, Arc, LinkedHashMap, BinaryHeap) whose parameters name a type holding Lisp values; LispError
  (its Box); and every type whose definition names a heap holder, to a fixpoint.  A reference to an
  object (the *Ref types, Value, Kind) is no heap holder: the stack's scan reads it.
- Locals: `let' bindings (type from the annotation; else the initializer: vec!/Vec::new and kin,
  whose elements are read from what is pushed; `collect::<T>'; Box::new; a struct literal or
  T::new; else the return type of the callee as resolved below, `?' taking Result's Ok), by-value
  parameters, and `Err(e)' bindings in functions returning LispError.
- Live: from the end of the `let' statement to the last mention of the name in its block (a later
  `let' of the name ends it).
- The call graph: seeds are the evaluator (eval, eval_sub and its parts, progn_list), funcall and
  apply and call*, the hooks, signal_or_quit, maybe_quit, maybe_gc and the collector, the watchers,
  unbinding, byte code's and native code's calls.  A call is resolved by its form: `Type::f' to
  Type's f, `Self::f' and `self.f' to the impl's own, `module::f' to the free functions of that
  module's files (none: a std or crate path), a free `f' to the same file's or any free f, a method
  on interp/interpreter/editor to Interpreter's and InterpreterState's, any other method to every
  method of the name (counted only when the receiver is interpreter-like or the interpreter or env
  is an argument, never for the std methods' names).  A call of no known function with the
  interpreter or env among its arguments (a closure or function pointer) is counted.  Fixpoint.
- Rooting calls: with_lisp_stack_roots, unbind_to_carrying, unbind_to_with_error and the *_carrying
  that call them; a local handed to one around every Lisp call found reads ROOTED by rule, and a
  RootedVec (or Env) reads ROOTED.
- What it cannot see: functions merged by name where the receiver's type is unknown; calls in Drop;
  Lisp run later by an object a callee stores; macro bodies; a local whose initializer's callee
  resolves to several functions not all of a heap type (not listed; counted); shadowing beyond a
  later `let'; values behind raw pointers (the stack's scan reads those); struct fields (only locals
  of a struct type that holds a heap holder); closures' captures; statics and thread-locals are
  listed separately, read by hand.

First runs: by name alone 2,311 sites (5,295 of 11,036 names "could run Lisp": `Value::list' reached
ptr::write, then batch_stdout's closure); with the owners, module paths that name no file taken as std,
std method names never matched on an unknown receiver: 345; a local handed by value to the Lisp call
that is its last use is that call's (its parameter is the callee's site): 299.  Only the registry's
calls count as rooting (an earlier form took any function passing a parameter to one, which read
skip_debugger as rooted: the known miss).

## 2. The fixes (GNU's lines, each decision)

- kill-all-local-variables (buffer.c:reset_buffer_local_variables).  The record's final form:
  buffer_alist_symbols / buffer_alist_value replace buffer_alist_cells; one walk, `permanent-local'
  read once (cached_symbol), `permanent-local-hook' a new key (KEY_NAMES; DEFSYM'd by buffer.c, so
  interned at GNU's startup); each binding read as the walk reaches it; the hook's newlist from the
  binding as the watchers left it, stored at once (XSETCDR); killed names gathered at the front of
  `names'; LocalCells::splice deletes them and keeps the rest in place (retain to KEPT when a watcher
  made or killed one); clear_buffer_local_state_for_mode_change(id, killed, kept) for both values of
  KILL-PERMANENT (the two functions did the same resets); permanent_hook_elements calls direct_get.
  Decision beyond the record: a name whose binding is gone when the walk reaches it is skipped (GNU's
  walk never reaches a binding a watcher's kill-local-variable spliced out), and a name is read only
  while its binding stands, compared by address otherwise -- so `names' (a Vec of symbols across the
  watchers' Lisp) holds no symbol the walk dereferences after a collection could free it: no root
  needed (an uninterned symbol a watcher unbinds is only compared).
- eval_sub's argument arrays (eval_fixed_subr, eval_fixed_native, eval_many_subr, eval_many_native,
  eval_call): the slots are `Cell::from_mut(&mut argvals[..]).as_slice_of_cells()', each `set' after
  its evaluation, as Flet's temps (let_with_values); eval_call_rooted pushes after the evaluation
  returns (no `&mut' live across it), unchanged.
- The native funcall path: NativeArgs { address, count } (Ffuncall's nargs/args) through
  plain_native_funcall, invoke_plain_{native,builtin,bytecode}_funcall, invoke_native_funcall,
  DirectFuncallTarget::invoke, RegisteredNative::call and call_word_target; a slice is made only for
  a call that returns (the backtrace record, live_values for byte code and funcall_body, the padding
  copy); direct_native_funcall makes NativeArgs from native code's pair with no slice at all.
- insert-file-contents: the open's io::Error kept (save_errno), report_file_errno at notfound's end
  after the visit's Lisp, as fileio.c.
- auto_save_error(error_val: Value): the error object made before the bell (ring-bell-function).
- write_region: the open/lseek/write/close failure kept as (message, errno) and reported after
  Funlock_file's Lisp, as write_region's save_errno; a Lisp error out of the write (a quit) a root
  across the unlock and the modtime.
- save-window-excursion (Bsave_window_excursion): the body's error a root across the restore
  (handlerlist's val in GNU's unwind); TraceLispRoots for ().
- gnutls: flush_gnutls_log_carrying roots the call's result across the log's `message' Lisp (GNU shows
  the log during the call, its result a frame word, the error signalled after).
- call-process: the insertion's error a root across call_process_cleanup's Lisp.
- read_char's input method: the saved this_command_keys (GNU's `keys', Fcopy_sequence, a frame word)
  rooted with the echo state across the input method's Lisp.
- The conversion's result: decode_into_work_buffer returns the string made from the work buffer
  (decode_coding_object's dst_object) before code_conversion_restore kills it (kill-buffer-hook), an
  error a root across that; pre_write_convert keeps what is to be encoded as a string the same way
  and reads it back after.  (StringLike's props are copied intervals whose plists only it holds.)
- prepare_to_modify_buffer: the overlays' recorded hooks rooted across `deactivate-mark''s Fset
  (watchers).  GNU keeps them in last_overlay_modification_hooks (staticpro'd); Emaxx's per-change
  OverlayHookCalls already roots them at every other step; this was the one gap.
- hash_table_from_plist: params a stack array of 8 as GNU's, DATA walked in place, each pair
  Fputhash'ed as reached (the literal's fields read only before any Lisp).
- add_to_log: vadd_to_log's `Lisp_Object args[10]' on the stack.
- The regexp cache (the record's final form): SearchBuf.entry Option<NonNull<CacheEntry>> from
  Box::leak, freed by free_entry only while not busy, SearchBuf: Drop; LentPattern { entry, cell }
  derefs through the address, its Drop only clears busy; release_emptied_cell for a failed compile;
  clear_regexp_cache skips busy cells; mark_regexp_cache reads `syntax_table' alone through the
  address for every cell, busy ones included (GNU's staticpro).

Tests written (each program run on GNU 30.2 and on bin/base439):
- killall watchers: GNU ("new-kkk" (e2-kept-fn) (makunbound)) / ("new-kkk" (e2-kept-fn)); base panics
  "infallible string copy allocation".
- killall remade: GNU the record's three lines; base brought the killed binding back.
- auto-save error with a collecting ring-bell-function: GNU "Error (auto-save): Auto-saving e2-autosave:
  Opening output file: No such file or directory, /nonexistent-e2-dir/sss/#e2#" then (1 t); base
  "peculiar error" followed by freed words.
- hash-table literal whose hash function collects: GNU (3 (...)), base the same (guard).
- search with a syntax-propertize-function that replaces the table, searches and collects: GNU
  ((44 "xx") (47 "yy") (nil 1) (44 "xx" 1)), base the same (guard).  (The record's program was not
  kept; this one needs a `syntax-table' text property for the matcher to reach parse_sexp_propertize.)
- Tried, not shown by a program on the base: overlay hooks across a deactivate-mark watcher that drops
  them and collects (GNU ("abXcdef" (before "after")), base the same); a post-read conversion's
  properties across kill-buffer-hook (GNU's decode-coding-string returns no properties: no test).

## Census readings so far (census/readings.txt; census/heapvals.txt regenerated with them)

296 sites: ROOTED 113 (RootedVec, the registry's rooting calls, and "(reachable)" where every element is
also reachable from a marked object the frame holds -- comp's data from comp-ctxt, translation tables
from the coding spec -- or "(interned)"), NOTHING BETWEEN 23, NO LISP VALUE 30, FIXED 6 (+ the round's
fixes the tool no longer lists), LEFT 2 (window configuration restore's WindowRefs, E3), UNREAD 122
(sites 130 onward of the list, and those marked UNREAD with a note in readings.txt).  The 39 statics and
thread-locals are listed, not yet read (RDSTACK and PRSTACK are RootedVecs; GL_STATE and the echo area's
were made roots in round 393).
Found real and batch-reachable, to fix next: format-mode-line's ModeLine.strings (a Vec<Value>) across
:eval's Lisp (GNU staticpro's mode_line_string_list); a handler's arguments in a Vec (files_process.rs
3943, GNU's CALLN stack array); apply's spilled spread (lists.rs:923); the prompt format arguments of
call-interactively's prompts (interactive.rs:1448).

## Census fixes (commit 88455097)
eval_sub's macro apply1 and call_debugger's debugger apply1 root their SmallVec past its inline slots;
run_pending_funcalls roots the call's words across safe_funcall; maybe_call_debugger roots the
condition names (as Values) past eight across skip_debugger's error-message-string.

## Checks
- round_audit --base 5e3b449d: HARD 0; R2 4: vm.rs:3879 `let _ = restore_window_configuration' (moved,
  as before); misc_keymaps.rs:1312 the hook binding read as nil when a watcher killed it (GNU reads the
  spliced cons's old value: an edge left as the record's form); file_io.rs:1497 the unlock's error after
  a Lisp error from the write (the write's wins, as before); search.rs:1077 release_emptied_cell's
  try_with during thread-local teardown (release_cell's form).  1,218 changed lines, tests +5,
  assertions +6.
- New cli_parity tests (5): pass plain and under EMAXX_GC_VERIFY=1; lib kill_all tests pass.

## Census after the readings (census/heapvals.txt, readings in census/readings.txt)
296 sites: ROOTED 115, NOTHING BETWEEN 25, NO LISP VALUE 44, FIXED 6, LEFT 49, UNREAD 57.  LEFT: 47 tty
redisplay sites (tty.rs, tty/redisplay_window.rs: not reached by a batch run, read as a class, not site
by site) and 2 of window-configuration restore (runtime.rs 2056, 2257).  The 57 UNREAD are listed in
readings.txt (keys.rs copy_keymap, print sinks and Printer, styled_format specs, system.rs handler
args and entries, reader.rs:1505, treesit, font, mode_line, interactive prompts, filelock, completion
exit, display.rs:220/3370, files_process 2795/3943, lists.rs 106/923, loading.rs:334, pdumper ctx,
syntax_scan Scanner, processes 3646/4530, keymap.rs:1488, variables.rs 2362/4097/4377, native_comp
mod.rs:390 and runtime.rs:6346, comp.rs:381's error).  The 39 statics/thread-locals: unread.

## Release build and probes
relbuild.sh /home/user/emaxx-e2 e2head: 88455097, clean tree, RELBUILD-DONE.  probes.sh e2head running.
- clippy --all-targets --all-features -D warnings: clean (at 88455097).

Probes, base439 (m2/probes/base439.txt) against e2head 88455097 (m2/probes/e2head.txt), probes.sh
environment: native-funcall 427.2/427.1, native-apply 427.1/427.1, native-mapcar 3252.6/3240.7, mapcar-bc
33876.8/33897.3 (+20.5), interp-ignore 3055.4/3055.2, lex-rec 46515.3/46495.3, dyn-rec 29795.2/29795.5,
apply-11 1271.7/1271.7, callint 1,165,476.0/1,160,606.6 (-4,869), callint-p 17324.2/17304.3, string-match
2591.6/2577.6 (-14.0), killall 36985.9/37506.4 (+520.5), replace-match 31960.2/31987.1 (+26.9),
upcase-unibyte 8129.5/8129.3, startup 121,171,245/121,157,458.
By function (fn.py, PAD min): killall +519.6 = buffer_alist_value +1,449 (the walk's presence test) and
the walk's body +1,824 (the splice's removals, inlined) against name_facts -441 and find_interned -450
(`get' by name, Value::symbol interning gone), allocation -794, remove_buffer_alist_locals -404,
LocalCells::insert -417: fixed (a1d30e92: the presence test only once Lisp can have run).  replace-match
+18.3 = prepare_to_modify_buffer +27 (the rooting closure around deactivate-mark's Fset): fixed
(5ccd69d8: inline when no hooks).  mapcar-bc: +1.7 in PAD min (hashbrown insert +3.9, malloc +1.1,
pdumper_load -1.8): no function of the binary rises; probes.sh's +20.5 is its workdir path's length
(probes-base439 against probes-e2head), PAD 1000 still to run.
- cli_parity in full (gate profile, at 88455097, GNU built): 229 passed, 0 failed (1,120.8 s).
- Release build of 5ccd69d8 (e2head2) and its probes started.
- e2head2 (5ccd69d8) probes: killall 35995.3 (-990.6 against base439), replace-match 31972.7 (+12.5),
  mapcar-bc 33894.2 (+17.4), callint 1,157,370.4 (-8,105.6), callint-p 17318.6 (-5.6), string-match
  2577.7 (-13.9), lex-rec -35.2, native-mapcar -11.7, the rest within 0.3; startup 121,163,117 (-8.1k).
  By function, base439 against e2head2: mapcar-bc PAD min -2.3, PAD 1000 +4.5 (pdumper_load +3.9,
  hashbrown's insert +2.2: the loader's one-time work, which moves with the heap's state; no function of
  the per-unit path rises): layout.  replace-match PAD min +5.6, PAD 1000 +2.0, prepare_to_modify_buffer
  +3.0 in both (the emptiness test before deactivate-mark's Fset): fixed in cd809cf5 (the Fset made at
  signal_before_change's two exits, where the hooks are known).  e2head3 (cd809cf5) being probed.
- e2head3 (cd809cf5) probes, base439 against head: native-funcall 427.2/427.1, native-apply 427.1/427.1,
  native-mapcar 3252.6/3241.0, mapcar-bc 33876.8/33889.6 (+12.8: layout, by function at e2head2 in PAD
  min -2.3 and 1000 +4.5, the loader's one-time work), interp-ignore 3055.4/3055.4, lex-rec
  46515.3/46480.3, dyn-rec 29795.2/29795.2, apply-11 1271.7/1271.7, callint 1,165,476.0/1,157,390.9
  (-8,085), callint-p 17324.2/17318.4, string-match 2591.6/2577.7 (-13.9), killall 36985.9/35994.7 (-991),
  replace-match 31960.2/31972.1 (+11.9), upcase-unibyte 8129.5/8129.3, startup 121,171,245/121,162,340.
  replace-match by function at e2head3: PAD min +2.9, PAD 1000 +4.8, prepare_to_modify_buffer +3.0 in
  both, unchanged by cd809cf5 (so not the emptiness test): NOT yet explained -- open.
- Library tests (gate, --test-threads=2, filters search regexp kill_all hash_table coding decode encode
  native_* funcall auto_save insert_file write_region gnutls overlay add_to_log input_method
  call_process debugger macro: 572 tests), at 88455097: FAILS
  lisp::eval::tests::uninterned_symbols::coding_types_and_eol_types_are_their_symbols_not_their_names:
  its fourth answer, a 'charset coding's decode-coding-string of "\351" in the test's sequence, is "é"
  where GNU's (recorded) is #("é" 0 1 (charset iso-8859-1)).  Standalone, GNU, base439 and head all
  print "é", so the property comes from the sequence; round 439's gate passed it.  Not diagnosed:
  suspect 9d4dfa98 (decode_into_work_buffer makes its string before the restore) first; bisect the
  round's commits on this one test.  The rest of that run was still going at hand-back
  (scratch/e2/lib_sel.log).

## STATUS at hand-back (exact)
Done: census tool and readings (UNREAD 57 + 39 statics left); the record's fixes all made (kill-all,
eval_sub cells, NativeArgs, the errors, the conversion's result, overlay hooks, hash literal, input
method keys, call-process, add_to_log, the regexp cache) and four census fixes; tests: 5 cli_parity
(3 of the record's form, 2 more), plain and GC_VERIFY pass; clippy clean; rustfmt clean; audit HARD 0;
cli_parity full 229/229 at 88455097; probes as above.
Left, in order: (1) the failing library test (bisect, fix); (2) replace-match's +3 in
prepare_to_modify_buffer; (3) the batch-reachable census holes (format-mode-line's ModeLine.strings,
files_process.rs:3943 handler args, lists.rs:923 apply's spill, interactive.rs:1448 prompt args) and the
57 UNREAD sites, the 39 statics; (4) the full library run and cli_parity again at the final head.
