# Soundness rounds E2 and E3: what is known, recovered after the container change of 19 Dec

The work tree of 14 Dec was lost with its container: E2 (16 commits ported onto round 439, plus 2 commits of
the kill-all-local-variables cost fix) and E3 (31 commits on top), none pushed, and the working directory
(plans, the design log a2-design.md, the census tools and files, probes, scripts, saved binaries, the GNU
build).  What is below is what the session's record still holds.  Both rounds are redone from round 439's
landed tree (runtime-performance 5e3b449d), E2 on wip/e2 and E3 on wip/e3, pushed as they go.

A2.5's closing condition: "the aliasing plan's stages A0 to A7 are landed; every site of the unbind sweep is
fixed or shown to hold no value across Lisp; the gate allows a non-local jump only from the one helper; a
closing audit finds no other".  E2 and E3 are its last soundness rounds; the closing audit follows.

## E2 (was round 440): values held across Lisp kept where the collector reads them

GNU's forms, Before, Now (the handover entry's text as drafted):

- **GNU**: eval.c's eval_sub stores each evaluated argument into its SAFE_ALLOCA_LISP array after the
  evaluation returns, and Ffuncall passes `nargs' and `args', an address and a count; buffer.c's
  reset_buffer_local_variables reads each binding of local_var_alist as it reaches it and splices out the
  conses it deletes, the kept ones staying in the list; fileio.c keeps an open's errno in save_errno and
  auto_save_error's error in a C local, coding.c's conversions keep their result in a Lisp_Object the stack
  scan reads while the work buffers die, and xdisp.c's add_to_log puts its arguments in a stack array;
  search.c's compile_pattern marks the cache cell busy and the search reads `cp->buf' through the cell, the
  cells' fields staticpro'd by syms_of_search.
- **Before**: eval_sub's loops held a `&mut' slot of the argument array across each argument's evaluation
  while the collector read the array, which Rust's aliasing model makes undefined; the native funcall path
  passed a slice of its words through frames a non-local exit below them could free;
  kill-all-local-variables gathered the bindings' values before running the watchers and read them after, so
  a watcher that collected left freed strings to copy, and cleared the bindings and made the kept ones again,
  so a kept binding a watcher killed came back; some errors, a conversion's result, the recorded overlay
  hooks, a hash table literal's fields, the input method's saved keys, call-process's insertion error and
  add_to_log's arguments waited in heap vectors or places no collection saw across Lisp; the regexp cache lent
  a pattern out of its cell for the search and put it back after.
- **Now** (target): eval_sub writes each argument through a cell after its evaluation, as Flet's temporaries
  are written; the native funcall path (plain_native_funcall, invoke_plain_*, invoke_native_funcall, the
  word-level invoke, RegisteredNative::call, call_word_target) takes NativeArgs (address and count) and makes
  a slice only for a call that returns; kill-all-local-variables reads each binding in its turn and splices
  out what it kills, the kept bindings staying where they stand; the errors (insert-file-contents' OS error as
  save_errno, auto_save_error's ERROR_VAL, an error held across an unwind's Lisp in readevalloop,
  save-window-excursion, gnutls' log, write_region's unlock), the conversion's result, prepare_to_modify_buffer's
  overlay hooks, a #s(hash-table) literal's fields, read_char's input-method saved keys and call_process's
  insertion error are held as GNU's code holds them, and add_to_log's arguments are a stack array; the regexp
  cache cell keeps its pattern and the search reads it through the cell.
- The census of values held in heap storage across calls that can run Lisp (a tool listing locals of heap
  types holding Lisp values live across a call that can run Lisp or collect; each site read by hand): 390
  sites, ROOTED 105 (by rule), NOTHING BETWEEN 78, NO LISP VALUE 37, FIXED 30, LEFT 33 (27 of them in terminal
  and redisplay code batch runs do not reach); the 20 statics and thread-locals each rooted or holding none.
  The review's sample of 17 found one wrong: variables.rs skip_debugger's SmallVec of condition symbols held
  across error-message-string (spills to the heap), read as NO LISP VALUE.

### The regexp cache (the final form, 365a630c of the lost tree)
- The cache entry stays in its cell, held as `Option<NonNull<CacheEntry>>` from Box::leak, freed by
  free_entry only when the cell is not busy; SearchBuf has a Drop.  (A Box reached through another search's
  lookup would claim the pattern the running search holds into: Rust's requirement, hence the address.)
- LentPattern { entry: NonNull, cell } derefs through the address; its Drop calls release_cell(cell), which
  only clears busy.  release_emptied_cell frees a failed compile's entry.  clear_regexp_cache skips busy cells.
- mark_regexp_cache reads `addr_of!((*entry.as_ptr()).syntax_table)` for every cell (GNU: staticpro).
- Result: 17.3 instructions a search cheaper than round 439; startup (minimal env) 119.01M -> 118.98M.
- PITFALL: an earlier form lent the pattern out and kept a lent-table array for the collector: +16
  instructions a search.  Not GNU's form; rejected.
- An earlier commit marked a lent pattern's table taken to be unmarked; the table is also held in
  LispMatchEnv::syntax_table on the search's stack, so that fault could not be reached.

### kill-all-local-variables (the final form, d64a533c of the lost tree)
PITFALL: E2's first form rebuilt `buffer_alist_cells' once per kept hook (find_map) and again at the end
(filter by `permanent.contains'): a minibuffer read (callint probe) +8,897 instructions a call.  The final
form, GNU's single pass:
- `buffer_alist_symbols(id) -> Vec<SymbolName>' (cells.keys(), first-binding order) and
  `buffer_alist_value(id, symbol) -> Option<Value>' (binding_cell(symbol).get()) replace buffer_alist_cells.
- The walk: `names = buffer_alist_symbols'; `permanent_local = cached_symbol!("permanent-local").symbol()'
  taken once; for each name: a per-buffer slot keeps if always_local || (permanent && !kill_permanent);
  otherwise prop = get_symbol_property_of(name, permanent_local) filtered by !kill_permanent && truthy;
  notify watchers (makunbound, nil); if prop is the key `permanent-local-hook' (new KEY_NAMES entry in
  types/symbols.rs), value = buffer_alist_value(..).unwrap_or(nil), newlist = permanent_hook_elements, notify
  watchers (makunbound, newlist), set_buffer_local_value_symbol(newlist), keep; Some(_) keep; None kill.
  Killed: mark_buffer_local_special_binding_killed, then compacted to the front of `names'.
- After: `clear_buffer_local_state_for_mode_change(buffer_id, &killed, &kept)' for both kill_permanent and
  not (it does the same resets as clear_buffer_local_state, but splices): splice_buffer_alist_locals ->
  LocalCells::splice(killed, kept, loaded): remove each killed (LinkedHashMap remove keeps order; unload;
  forwarded_eval count), and if `cells.keys().eq(kept)' done, else (a watcher made or killed a binding during
  the walk) retain only kept's (unload and count the rest).  Then refresh_forwarded_eval_cells if current.
- permanent_hook_elements calls `misc::direct_get(interp, &[element, property])' with the property symbol
  held (GNU's Fget direct), not `call(interp, "get", ...)' by name.
- Cost against round 439 (callgrind by function, minimal env): callint 1,736,731 -> 1,724,811 (-11,920);
  killall.el (20 locals, 3 permanent, one permanent-local-hook; unit = remake 17 + one call) 52,809.7 ->
  51,278.2.

### E2's tests and what Lisp sees (GNU 30.2's answers)
- kill-all-local-variables with a `makunbound' watcher that sets a later permanent local and collects returns
  ("new-kkk" (e2-kept-fn) (makunbound)), then ("new-kkk" (e2-kept-fn)); the build before panicked copying the
  freed string.  (cli_parity `kill_all_local_variables_keeps_what_the_watchers_left'.)
- a search whose syntax-propertize function replaces the syntax table and collects returns
  ((47 "xx-yy") 1 (47 "xx-yy") (nil "xx-yy")), as before.
  (cli_parity `a_search_keeps_its_cached_pattern_while_syntax_propertize_collects'.)
- cli_parity `kill_all_local_variables_leaves_a_kept_binding_the_watchers_remade' (program below); GNU and the
  final form print
  (kill ((e2-hook e2-kept-fn) (e2-keep2 . 2)) nil (e2-kept-fn))((e2-hook e2-kept-fn) (e2-keep2 . 2) (e2-b . 3))
  (remake ((e2-hook e2-kept-fn) (e2-keep2 . 2) (e2-keep . "remade")) "remade" (e2-kept-fn))((e2-hook e2-kept-fn) (e2-keep2 . 2) (e2-keep . "remade") (e2-b . 3))
  (remake-hook ((e2-keep . 1) (e2-keep2 . 2) (e2-hook e2-other-fn e2-kept-fn)) 1 (e2-other-fn e2-kept-fn))((e2-keep . 1) (e2-keep2 . 2) (e2-hook e2-other-fn e2-kept-fn) (e2-b . 3))
  where round 439 brought the killed binding back ((kill ((e2-keep . 1) (e2-hook e2-kept-fn) (e2-keep2 . 2)) 1 ...).

```elisp
;;; -*- lexical-binding: t -*-
(defun e2-locals ()
  (let (locals)
    (dolist (binding (buffer-local-variables) (nreverse locals))
      (when (and (consp binding)
                 (string-prefix-p "e2-" (symbol-name (car binding))))
        (push binding locals)))))
(dolist (s '(e2-a e2-b e2-keep e2-keep2 e2-hook)) (set-default s nil))
(put 'e2-keep 'permanent-local t)
(put 'e2-keep2 'permanent-local t)
(put 'e2-hook 'permanent-local 'permanent-local-hook)
(defun e2-kept-fn ()) (put 'e2-kept-fn 'permanent-local-hook t)
(defun e2-other-fn ())
(defvar e2-case nil)
(add-variable-watcher
 'e2-a (lambda (_s _n op _w)
         (when (eq op 'makunbound)
           (pcase e2-case
             ('kill (kill-local-variable 'e2-keep))
             ('remake (kill-local-variable 'e2-keep)
                      (setq-local e2-keep (concat "re" "made")))
             ('remake-hook (kill-local-variable 'e2-hook)
                           (setq-local e2-hook (list 'e2-other-fn 'e2-kept-fn)))))))
(dolist (case '(kill remake remake-hook))
  (setq e2-case case)
  (with-temp-buffer
    (setq-local e2-keep 1 e2-hook (list 'e2-other-fn 'e2-kept-fn) e2-a 1
                e2-keep2 2 e2-b 2)
    (kill-all-local-variables)
    (prin1 (list case (e2-locals) e2-keep e2-hook))
    (setq-local e2-b 3)
    (prin1 (e2-locals))
    (terpri)))
```

### E2's review (no cheat, no break) and probes
- The review ran kill-all with collecting watchers, insert-file-contents of missing/looping/directory files
  with REPLACE and a collecting coding function, auto-save and save errors, conversions whose functions
  collect/kill buffers/signal, errors and throws out of load/eval-buffer/save-window-excursion, call-process
  with change hooks that signal or quit, searches nested twenty deep inside syntax-propertize, native
  funcall/apply/mapcar of 1 to 25 arguments through callbacks that collect/throw/signal; GC_VERIFY clean;
  memcheck 0 errors.  Before panicked on the round's test and crashed on an auto-save error whose
  ring-bell-function collects.
- callint-p's +5 (in some environments) was libc memcmp layout: by function, no function of the binary
  differed.  LESSON: callint (the minibuffer path) must be in every review's condition.
- Round 439's release figures (probes.sh environment), for comparison: native-mapcar 514.1, native-apply
  640.1, native-funcall 388.2, mapcar-bc 565.6, mapc-bc 273.4, interp-ignore 2547.0, lex-rec 328.1, dyn-rec
  593.1, bc-base 96.7, mapc-subr 173.4, callint 1,702,021.4, callint-p 20,334.5, apply-11 3,900.7,
  string-match 2,556.6, startup 122,984,642.

### Found after E2's scope lock, outside the round (record in its HANDOVER entry)
- kill-all-local-variables walks the bindings oldest first where reset_buffer_local_variables walks
  local_var_alist newest first, so the watchers run in the other order and a permanent hook keeps `(kf1)'
  where GNU's keeps `(kf2 kf1)', and a local a watcher makes during the walk is dropped where GNU's stays
  (local-variable-p t).
- a throw or quit out of a syntax-propertize-function run inside a search is swallowed where GNU's
  propagates.
- the comment before the byte-code machine's pop_handlers_above says it runs unwinds, which it does not.
- each binding kill-all deletes walks every let record and every thread's binding stack
  (mark_buffer_local_special_binding_killed), about 3,200 instructions of a twenty-binding call, with no
  counterpart in GNU's.
- In A2.5's class (taken into E3): frame-or-buffer-changed-p, the face cache's FrameRef, skip_debugger's
  SmallVec, the census's struct-field blind spot, the 33 LEFT sites, kill-all's walk symbols in a Vec while
  the watchers' Lisp runs.
- Also open, to put to the owner: call-process's ISO-2022-JP decode miscount (15,002 against GNU's 15,000).

## E3 (was to be round 441): the rest of the census, struct fields, borrows held across Lisp

Commits of the lost tree, oldest first (each fix in GNU's form, each test with GNU's answer beside):
1. Test: frame-or-buffer-changed-p records the state after its watcher (GNU (t 0 nil), base (t 2 t))
2. dispnew.c: frame-or-buffer-changed-p records after its Fset
3. Test: file primitives keep their expanded names across handlers (guard; passes on base)
4. fileio.c: a file primitive's expanded names are stack words
5. Test: insert-file-contents' REPLACE keeps the decoded charset runs (base put a reused cell's plist on text)
6. fileio.c: REPLACE's decoded charset runs are roots until inserted
7. Test: skip_debugger keeps the conditions across the message (guard; passes on base)
8. eval.c: a signal's condition names are roots across its Lisp
9. Test: window change functions are walked in place (base ran a spliced-out closure or Fatal error 4; pty)
10. window.c: run_window_change_functions_1 walks its list in place
11. frame.c: the frames and terminals walked across Lisp are kept (RootedVec; no test: probes give GNU's on base)
12. xdisp.c: a tty redisplay's face spans are kept while faces realize
13. treesit.c: treesit-query-capture keeps its captures across #pred (no grammar installed: no test)
14. xfaces.c: a frame's realized faces are kept in its face cache (FrameState.face_cache, as FRAME_FACE_CACHE;
    free_all_realized_faces empties it in place; the frame's retirement drops it; no borrow held while a face
    realizes)
15. Test: a tty menu shown from a window change function
16. xdisp.c: the tty display state is not borrowed across redisplay's Lisp (TtyState borrowed per access; base
    panicked "RefCell already borrowed")
17. Test: a timer reads while a tty key's bytes are decoded (base SIGABRT)
18. keyboard.c: the terminal's read hook is called holding nothing (an Rc clone of the hook, not taken out)
19. Test: a tty menu shown inside a tty menu reads its item (base "Can't activate menu")
20. term.c: tty_menu_activate is called holding nothing
21. Test: replace-match grafts NEWTEXT's intervals after the hooks (GNU (face (new 1)), before (face (old "12345")))
22. insdel.c: replace_range reads NEWTEXT's intervals after the hooks
23. Test: upcase of a unibyte string keeps the copied plists (before: freed plists reused)
24. casefiddle.c: a unibyte string is cased in its Fcopy_sequence (rooted, in place)
25. Test: a mode line string reads the invisibility spec at its check (pty; before: the hidden string shown)
26. xdisp.c: a mode line string's invisibility is tested at its check
27. Test: a message from the echo area's own Lisp is shown at once (GNU shows INNERMSG)
28. xdisp.c: echo_area_display is called holding nothing
29. xdisp.c: redisplay_internal is called holding nothing (frame redraw hook; no program can show it)
30. keyboard.c: the terminal's hooks are called holding nothing (keyboard terminal and sys-modes hooks)
31. Test: a tty redisplay keeps its face spans while faces realize (GNU t; base asked ~101,360 colours from
    freed spans)

The pattern of 18, 20, 28-30: a hook taken out of its slot (Option::take) for its call is now cloned (Rc)
out of the slot, so a nested call finds it.  Census tools of E3: heapvals (locals) extended; heapfields
(struct fields, payloads, closure captures: 187 sites, ROOTED 163, NOTHING BETWEEN 13, NO LISP VALUE 2,
FIXED 9, LEFT 0); borrows (RefCell guards held across a call that can run Lisp: every site read, LEFT 0;
native_comp/state.rs:272 held by design).  heapvals at the end: ROOTED 106, NOTHING BETWEEN 78, NO LISP VALUE
37, FIXED 62, LEFT 0.  What the tools cannot see: values behind raw pointers (the stack scan reads those),
thread-locals (read by hand), guards outside locals (read by grep).

E3's closing state (at its head): stages A0..A7 landed (A0+A1 round 401 f203a005..99bdf722; A2 rounds 406 and
409; A3 ec021f4c and f716d0be; A4 through b614fc01; A5 eff4b59c..a4d2e4b0 and 4e512015..10f5f3f5; A6+A7 through
b1eb1210); sweep sites all fixed or shown to hold no value; the gate's non-local jump only from the one helper
(anti_cheat::gate_tests::native_helper_errors_leave_plain_frames; jump_nonlocal's only caller in
remember_helper_error).  The closing audit is a separate step.

E3's probes against its base (minimal env): every probe within 2 but callint-p +7.3, located wholly in the
collector's stack scan (collect_below_stack_top, mem_find), whose cost moves with stack layout (by environment
-12.8, -2.3, +4.7, +0.4; minimal env -6.4 on a recheck, memcmp).  New probes: replace-match 9697 -> 9610,
upcase-unibyte 6869 -> 6614.

Found by E3, not its own: native_comp/state.rs:272 a nested comp--release-ctxt during compile-ctxt-to-file0's
make-temp-file panics on release_cell's borrow_mut (GNU frees comp.ctxt in use); GNU 30.2 itself SIGSEGVs when a
tty-color-desc advice reads an event during redisplay; frame-or-buffer-changed-p: a watcher that makes buffers
can overflow GNU's vector (its eassert), Emaxx signals args-out-of-range.
