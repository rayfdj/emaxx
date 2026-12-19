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

# Part 2 (the second implementer, from cd809cf5)

## 1. The library test that failed: the locale, not the round
lisp::eval::tests::uninterned_symbols::coding_types_and_eol_types_are_their_symbols_not_their_names
(its fourth answer), and with it two more of part 1's run, conversions_run_in_codings_work_buffer_
through_safe_call and file_names_reach_the_host_through_encode_file_and_return_through_decode_file:
part 1 ran the library tests with LANG and LC_ALL unset.  tools/grouped_gate.py (gate_environment) runs
them under LANG=C LC_ALL=C.  The `charset' property is there in every case (text-properties-at shows
(charset iso-8859-1) on GNU, base439 and head alike); print.c's print_prune_string_charset prints it
only when CHAR_CHARSET of a character is not the property's charset, and CHAR_CHARSET follows the
charset priority set-locale-environment makes: with LANG unset it puts iso-8859-1 first (GNU prints
"é"), under LANG=C it does not (GNU prints #("é" 0 1 (charset iso-8859-1))).  Checked: the program of
the test's rows on GNU, base439 and e2head3, LANG unset -> "é" for all three, LANG=C -> the property
for all three; the head's library test binary (cd809cf5) passes all three tests under LANG=C, LANG=C
alone, LC_ALL=C alone and LANG=C.UTF-8, and fails them with both unset.  Nothing to bisect or fix.
Part 1's run at cd809cf5 finished: 569 passed, these 3 failed.  Every library run of part 2 sets
LANG=C LC_ALL=C.

## 2. replace-match's +3: GNU's last_overlay_modification_hooks
By instruction (callgrind --dump-instr, rm probe N=200, toggled on prepare_to_modify_buffer, base439
against e2head3): 621 calls, +607 = one instruction more on the 607 calls that reach signal_before_change
(a `jmp' to the common return after the Fset now made at signal_before_change's early exit, where the
base fell through, plus a `nop' moved): the block layout of the Fset's two copies.  GNU's form needs no
rooting at the Fset: report_overlay_modification records the hook lists in
last_overlay_modification_hooks, staticpro'd (buffer.c:4046, 5065), runs a copy (SAFE_ALLOCA_LISP),
and signal_after_change runs a copy of whatever it holds then, when buffer_has_overlays (after the
after-change functions).  Made so: InterpreterState.last_overlay_modification_hooks, a Vec of
(functions, overlay), marked with the static roots (eval.rs), emptied in the image's clone and listed
in ROOTS_RESET_AFTER_LOAD (last_overlay_modification_hooks_used is a plain static, 0 when a dumped Emacs
starts); report_overlay_modification_before resets and fills it (taken out of its slot for the search,
which runs no Lisp: Foverlay_get reads plists) and runs it; report_overlay_modification copies it to a
rooted OverlayHookCopy and runs that.  prepare_to_modify_buffer returns the start (PreparedChange,
OverlayHookCalls and with_overlay_hook_roots are gone: modify_current_buffer, translate-region,
text property changes and insert-file-contents no longer root a per-change list) and makes the Fset
after signal_before_change, as round 439.  A program shows the difference (GNU's behaviour where a
`deactivate-mark' watcher changes another buffer with overlays): cli_parity
a_change_runs_the_overlay_hooks_its_buffer_last_recorded, GNU ("abXcdef" "0123x456789" ((a nil) (b
nil) (b t))), base439 and cd809cf5 ((a nil) (b nil) (b t) (a t)).  Also now as GNU (no test): a
signal_after_change without a prepare of its own (combine-after-change-execute, an empty print into a
buffer) runs the hooks last recorded, filtered by buffer, where Emaxx ran none.
Commits a5803fb7 (test), b5345cca (fix).

## 3. kill-all-local-variables: a hook binding its own watcher kills
m2/hookkill.el: GNU (nil nil ((makunbound nil t) (makunbound (e2-kept) t))), base439 (t (e2-kept) ...
same log), cd809cf5 (t nil ((makunbound nil t) (makunbound nil t))).  The fix: for a trapped
partially permanent hook, `held' = the binding's value read before the watchers (a stack word); after
them `standing' = the binding if it stands; value = standing or held; newlist from it; watchers told
newlist; set into the binding only when it still stands (read again only when Lisp could have run
since: trapped, or Fnreverse of a non-list), else the name is neither killed nor kept (it is gone from
the cells; LocalCells::splice's eq check holds).  An untrapped hook reads once, as before.
Cannot follow (found, left): (a) a watcher that sets the value and then kills the binding: GNU's cons
holds the set value (swap_in_global_binding), Emaxx's `held' the value before the watchers; (b) a
watcher that kills and makes the binding again during the first notification: GNU's XSETCDR goes into
the dead cons and the new binding keeps the watcher's value, Emaxx computes newlist from the new
binding's value and stores it there; (c) GNU's later deletions (a kill of a binding the walk is past)
that splice through the dead cons.  Test: cli_parity
kill_all_local_variables_leaves_killed_a_hook_its_watcher_killed (hookkill.el, GNU's answer).
Both new tests and the three earlier kill-all tests pass plain and under EMAXX_GC_VERIFY=1.
Commits d1d0a215 (test), 6f2c2792 (fix).

## 4. The census (part 2)
The four "batch-reachable holes" of part 1, read again, are not holes:
- format-mode-line's ModeLine.strings is a RootedVec (since b09102ee; the census's type was wrong);
  string_face and string_face_prop are words of the struct on the stack; `pieces' (mode_line.rs:2072)
  copies strings, which still holds them, and concat's frame records them.  ROOTED.
- files_process.rs:3943 handler_args, lists.rs:923 apply's spill, interactive.rs:1448 the prompt's
  arguments: each is handed to call_function_value as the call's ARGS, and the call records them in
  its backtrace frame before any Lisp runs (enter_fitting_funcall / call_function_value_named, GNU's
  record_in_backtrace), which the collector marks (BacktraceFrame::lisp_values, mark_specpdl's
  backtrace args); between the fill and the call nothing runs Lisp (begin_funcall's maybe_quit and the
  excessive-nesting signal can, but then the call fails and ARGS is never read again, as in GNU, whose
  Ffuncall also signals before record_in_backtrace).  The handler's other arguments are the caller's;
  the prompt string is the slice's first element (GNU's visargs[1]).  ROOTED.
Fixed in GNU's form (b58f97b2, no program shows either): comp.rs:381, Fnative_elisp_load's error made
after the rename back (the open's dlerror text held across it, as comp.c); variables.rs:4417,
dispatch_handler_bindings' condition names past eight rooted across each handler-bind handler
(signal_or_quit's CONDITIONS, as 88455097 did for skip_debugger).
Found, to fix next: treesit.rs:191 pattern_expand copies a vector's (or list's) elements and prin1s
them (print-unreadable-function can run Lisp) where GNU's Fmapconcat reads each as it reaches it.
The 39 statics and thread-locals, each read: ROOTED 14, NO LISP VALUE 17, LEFT 8 (tty frontend
closures capturing TtyState or the input queue: ECHO_AREA_DISPLAY, TTY_EVENT_READER, TTY_EVENT_POLLER,
TTY_FRAME_REDRAW, RESIZE_ECHO_AREA_EXACTLY, KEYBOARD_TERMINAL, TTY_MENU_ACTIVATE; and WALK_LAYOUTS,
whose layouts hold glyph strings across a tty redisplay): E3.  Readings in census/readings.txt.
Counts now (census/heapvals.txt at b58f97b2): 292 sites; ROOTED 130, NOTHING BETWEEN 29, NO LISP
VALUE 46, FIXED 8, LEFT 50, UNREAD 29.  LEFT: 47 tty redisplay sites (tty.rs,
tty/redisplay_window.rs), 2 of window-configuration restore (runtime.rs 2056, 2257), the tty mode
line's row (mode_line.rs:2103).  UNREAD (29, in census/heapvals.txt): treesit.rs:191 (found, above),
file_io.rs:1781 sink, filelock.rs:708, font.rs 1627 and 2169, interactive.rs:2371,
key_sequence.rs:828, keymap.rs:1488, keys.rs 636/714/732, loading.rs:334, loading/file.rs:170,
pdumper/mod.rs:179, print.rs 712/771/934, print/object.rs 224/253/1867, processes.rs 3646/4530,
styled_format.rs:675, syntax_scan.rs:3317, system.rs 2696/2990/3228/3330, reader.rs:1505.

## Probes at b58f97b2's tree with 6f2c2792 (e2p2a; label e2p2aaa, the base's path length)
base439 against e2p2a: native-funcall 427.2/427.1, native-apply 427.1/427.1, native-mapcar
3252.6/3240.6, mapcar-bc 33876.8/33899.5 (+22.7), interp-ignore 3055.4/3055.2, lex-rec
46515.3/46499.8, dyn-rec 29795.2/29794.6, apply-11 1271.7/1271.7, callint 1,165,476.0/1,156,782.3
(-8,694), callint-p 17324.2/17322.2, string-match 2591.6/2577.7 (-13.9), killall 36985.9/36122.2,
replace-match 31960.2/31715.2 (-245: the per-change list and its rooting gone), upcase-unibyte
8129.5/8129.3, startup 121,171,245/121,133,203.
killall against cd809cf5 (35994.7): +127.5.  By function (fn.py PAD min, e2head3 against e2p2a):
+127.0 all in the walk (misc_keymaps' lifted dispatch): `hook', `trapped' and `held' kept across
every binding's notification call.  Fixed in the working tree (to commit): the walk tests
trapped_write before notifying, as reset_buffer_local_variables does (an untrapped binding makes no
call), and the hook's steps are a function of their own (reset_permanent_hook).  Release e2p2b of that
tree building.
mapcar-bc +22.7: still to show by function in two environments (part 1 at e2head2: PAD min -2.3, PAD
1000 +4.5, the loader's one-time work).
- e2p2b (b58f97b2 + the walk's trapped test, committed as 06b3707b): killall 35,042.9 (cd809cf5
  35,994.7, base439 36,985.9); callint 1,155,158.8 (cd809cf5 1,157,390.9, base439 1,165,476.0).
- mapcar-bc by function, base439 against e2p2a: PAD min total -8.8 (no function of the binary rises
  above 0.7: hashbrown's insert, loader side); PAD 1000 +3.8 = pdumper_load +2.5 and hashbrown's
  HashMap<String, i64, RandomState> insert +1.5 (one-time loader work whose N1/N2 difference is the
  random hash seed's noise, values near 0 or negative), _int_malloc +0.8: no function of the per-unit
  path rises; the probes.sh +22.7 is layout/environment, as part 1 found at e2head2.

## Checks (part 2)
- Library tests (gate, LANG=C LC_ALL=C, --test-threads=2; filters overlay change kill_all
  insert_file translate text_prop modification every_reset_root interpreter_fields
  image_round_trips deactivate combine_after insdel hook: 209 tests) at 6f2c2792's tree with
  b58f97b2's edits in progress: 208 passed, 1 failed:
  compat_02::save_buffer_skips_unmodified_and_unchanged_files expects a write-protected save to
  prompt; the container runs as root (uid 0), for whom the file is writable: GNU 30.2 as root saves it
  too ((t saved) from file-writable-p and save-buffer).  The environment's, not the round's.
- New cli_parity tests (2) and the three earlier kill-all tests: pass plain and under
  EMAXX_GC_VERIFY=1 at 06b3707b's tree.
- clippy --all-targets --all-features -D warnings: clean at 06b3707b.  rustfmt clean.
- round_audit --base 5e3b449d at 06b3707b: HARD 0; R2 8: vm.rs:3879 and file_io.rs:1497 and
  search.rs:1077 as part 1; buffers.rs:429/473 and file_io.rs:3053/3086 lines re-indented when the
  rooting closures went (unchanged); misc_keymaps.rs:1751 the trapped hook's held value with nil for
  no binding (the walk has verified the binding stands).  Part 1's misc_keymaps R2 (a killed hook
  binding read as nil) is gone with its fault.  2,188 changed lines; tests +7, assertions +8.
- cli_parity in full at 06b3707b (gate, LANG=C): 231 passed, 0 failed (1,119.9 s).

## STATUS at hand-back of part 2 (exact)
wip/e2 at 06b3707b, pushed.  Part 2's commits: a5803fb7 Test (overlay hooks recorded), b5345cca
buffer.c last_overlay_modification_hooks, d1d0a215 Test (kill-all hook killed by its watcher),
6f2c2792 buffer.c hook binding not made again, b58f97b2 the load failure's error and spilled
conditions, 06b3707b kill-all notifies only trapped bindings.
Done: items 1 (diagnosed: the locale; nothing to fix), 2, 3; item 4 in part: the four holes read
(not holes), two census fixes, the 39 statics read, 28 local sites read.
Left, in order: (1) treesit.rs:191 pattern_expand in Fmapconcat's form (found); (2) the 29 UNREAD
local sites listed above, each read and fixed in GNU's form where it holds a value across Lisp
without a root; (3) at the final head: cli_parity in full (231/231 at 06b3707b), the library tests of the files touched (under LANG=C LC_ALL=C;
the root-only save test fails in this container whatever the tree), clippy, round_audit, the release
build e2final and probes.sh e2final against base439 (use a 7-character label or account for the
workdir's path length).

# Part 3 (from 06b3707b)

## 1. treesit-pattern-expand in Fmapconcat's form
GNU (treesit.c:2597): a vector or list is concat3 (open, Fmapconcat (Qtreesit_pattern_expand, pattern,
" "), close), and Ftreesit_query_expand is Fmapconcat (Qtreesit_pattern_expand, query, " "): each element
read as mapcar1 reaches it, expanded by the function the symbol names (an advice sees it), the pieces Lisp
strings (their properties kept).  Emaxx copied the elements into a Vec (held across prin1's Lisp) and
expanded them in Rust.  Now pattern_expand and query_expand call the mapconcat and concat primitives
(primitives::call, GNU's direct C calls) with the symbol; source_string reads the text of the string
treesit-query-expand makes.  A batch program shows it (treesit is built into GNU here):
cli_parity treesit_pattern_expand_maps_its_elements_through_the_function, GNU (#("(a ZZ [ZZ . \"s\"])" 3
5 (face bold) 7 9 (face bold)) #("ZZ (b @c)" 0 2 (face bold)) 11), base439 and 06b3707b ("(a zz [zz .
\"s\"])" "zz (b @c)" 1); passes plain and under EMAXX_GC_VERIFY=1.  Commits e0b2c4db (test), e17a1bfe.

## 2. The 29 UNREAD sites, each read (census/readings.txt, "# part 3")
Fixed in GNU's form (535e3507; no program showed a difference on base439: tried a help form read at EOF
(GNU and base both wait at stdin's EOF), a process's latin-1 output under collecting
before-change-functions (the same answer on GNU, base439 and the gate build under EMAXX_GC_VERIFY=1), a
format of six %S whose printer's print-unreadable-function collects (the same answer)):
- interactive.rs:2371 run_help_form: the read's Result rooted across the configuration's restore (an
  error on its way out was not; GNU's handler value is).
- pdumper/mod.rs:179: the referrers map and the unsupported object rooted across print_paths_to_root's
  prin1 (GNU's ctx->referrers is a Lisp hash table in the frame).
- processes.rs:3646: the decoded charset runs' plists rooted across the insertion's change hooks until
  grafted (GNU's produce_charset puts them on the buffer text).
- styled_format.rs:675: past four specs, the texts made so far rooted across each later prin1 (GNU's
  info array is SAFE_ALLOCA's stack block).
- system.rs:3228 directory_files: the entries made so far a RootedVec (dired.c's LIST, a frame word)
  across the next names' decoding.
Read FIXED by E3, not repeated here: system.rs:2696 file_primitive_preamble's expanded names (wip/e3
b7e9c173, "a file primitive's expanded names are stack words"); at E2's head alone the site is as round
439 left it, and the landing of E3 closes it.
The others: ROOTED (print sinks and the Printer: an enum or struct on the stack; key_sequence's reader:
RootedVecs; keymap.rs:1488 mirrored in a rooted list; loading.rs:334 CallintArgs; the scanner's gl_state
rooted across its Lisp; system.rs:2990 handler arguments recorded by the call; processes.rs:4530 the
caller's arguments; the two treesit sites moved by part 3's edit), NOTHING BETWEEN (filelock.rs:708,
font.rs 1627 and 2169, keys.rs 636/714/732 (copy-keymap runs no Lisp, as copy_keymap_1),
loading/file.rs:170, system.rs:3330 (&Interpreter), reader.rs:1505), NO LISP VALUE
(print/object.rs:1867, a name's bytes).
Census at 535e3507 (census/heapvals.txt): 293 sites; ROOTED 144, NOTHING BETWEEN 38, NO LISP VALUE 47,
FIXED 14, LEFT 50, UNREAD 0.  LEFT: 47 tty redisplay sites (tty.rs, tty/redisplay_window.rs), 2 of
window-configuration restore (runtime.rs 2056, 2257), the tty mode line row (mode_line.rs:2103), all
E3's class.  Statics and thread-locals (39): ROOTED 14, NO LISP VALUE 17, LEFT 8 (the tty frontend
closures and WALK_LAYOUTS, E3).

## Found (not this round's)
- treesit-pattern-expand compares the keywords :anchor ... :pred by name where GNU compares with the
  symbols (BASE_EQ QCanchor ...), and calls `treesit-pattern-expand' by name where GNU calls its startup
  symbol: after an `unintern' the two differ (round 438's class).
- directory-files sorts its names in Rust where GNU's Fsort calls `string-lessp' (or
  `file-attributes-lessp') by its symbol: an advice on either is not run.
- directory-files: verified, GNU runs an advice on string-lessp 14 times for /home/user/emaxx-work/briefs,
  Emaxx 0.
- lisp::primitives::tests::dump_emacs_portable_restores_context_and_reports_native_image_limit fails
  in this container at round 439's own tree too (5e3b449d built in a scratch worktree
  /home/user/emaxx-e2-base, since removed: the same panic at tests.rs:7432, "root group
  CodingSystemHashTable"): iso-2022-7bit's charset list prints (... 37 40 41 42 ... 50 52 53 54 ...) in
  the writer and (... 37 42 ... 50 54 ... 64 40 41 52 53 68 ...) after the load.  Under LANG=C, LANG=C.UTF-8
  and LANG unset alike.  Not the round's; not diagnosed.

## 3. Final-head checks (535e3507)
- rustfmt: clean.  clippy --all-targets --all-features -D warnings: clean.
- round_audit --base 5e3b449d: HARD 0; R2 8 (the same 8 as part 2's list); 2,371 changed lines; tests +8,
  assertions +9.
- cli_parity in full (gate, LANG=C LC_ALL=C): 232 passed, 0 failed (1,120.3 s).
- Library tests of the files touched (gate, LANG=C LC_ALL=C, --test-threads=2; filters search regexp
  kill_all hash_table coding decode encode native_mapcar native_apply native_funcall funcall auto_save
  insert_file write_region gnutls overlay add_to_log input_method call_process debugger macro change
  translate text_prop modification every_reset_root interpreter_fields image_round_trips deactivate
  combine_after insdel hook treesit format process directory dump help_form print): 1,031 tests, 1,029
  passed, 2 failed, both the container's: compat_02::save_buffer_skips_unmodified_and_unchanged_files
  (needs a user other than root; GNU as root saves too) and the dump test above (fails at round 439's
  tree too).
- The new cli_parity tests (3 in parts 2 and 3) and the three earlier kill-all tests pass plain and
  under EMAXX_GC_VERIFY=1.
- Release build e2final (535e3507, clean tree; bin/e2final) and probes.sh e2final (label of the base's
  length) against base439 (m2/probes/e2final.txt):
  native-funcall 427.2/427.1, native-apply 427.1/427.2, native-mapcar 3252.6/3241.0, mapcar-bc
  33876.8/33893.9 (+17.1, the layout accounted for at e2p2a: by function PAD min -8.8, PAD 1000 +3.8 in
  pdumper_load and a RandomState HashMap insert, the loader's one-time work), interp-ignore
  3055.4/3055.3, lex-rec 46515.3/46480.0, dyn-rec 29795.2/29795.1, apply-11 1271.7/1271.7, callint
  1,165,476.0/1,155,460.2 (-10,016), callint-p 17324.2/17324.3, string-match 2591.6/2577.6 (-14.0),
  killall 36985.9/35043.3 (-1,942.6), replace-match 31960.2/31715.7 (-244.5), upcase-unibyte
  8129.5/8129.2, startup 121,171,245/121,135,491.  No other probe is dearer than the base by more than
  0.1.

## STATUS at hand-back of part 3 (exact)
wip/e2 at 535e3507, pushed.  Part 3's commits: e0b2c4db Test (treesit-pattern-expand through the
function), e17a1bfe treesit.c Fmapconcat, 535e3507 five more places kept as GNU keeps them.
Census: 293 sites, UNREAD 0 (ROOTED 144, NOTHING BETWEEN 38, NO LISP VALUE 47, FIXED 14, LEFT 50, all
LEFT tty redisplay or window-configuration restore); statics 39 (ROOTED 14, NO LISP VALUE 17, LEFT 8,
tty).  system.rs:2696 is closed by E3's b7e9c173, not on this branch.  All three items of part 3 done.
