# A2.5 closing audit — runtime-performance a3b89061 (19 Dec 2026)

Tree: /home/user/emaxx-draft, runtime-performance at a3b89061c4fcbc4911e1448bdbb04e9a9cbe69ac, clean
(`git status --short` 0 lines before and after; nothing edited, committed or pushed).  Its src/ is
c689bbb7's (a3b89061 and fb96368f touch HANDOVER.md only).

Builds (mine, outside the tree): RUSTUP_TOOLCHAIN=1.100.0, LANG=C LC_ALL=C, -j2,
CARGO_TARGET_DIR=/home/user/emaxx-work/scratch/a25/target.
- gate-profile binary target/gate/emaxx and its image (tools/build-image.sh, EMAXX_IMAGE_FORCE=1;
  note: setting EMAXX_DUMP_SOURCE_DIRECTORY in the environment makes the dump fail with "resolve runtime
  source directory", batch.rs:920 — the default ../emacs is right);
- the gate-profile lib test binary target/gate/build/emaxx/82329fbabe483180/out/emaxx-82329fbabe483180.
GNU: /home/user/emacs/src/emacs (30.2).  Cross-check build: bin/r441c (release, c689bbb7).

Verdict: **A2.5 does not close.**  Part 1 CLOSED, part 2 OPEN (one site), part 3 CLOSED, part 4 OPEN
(the same hole, which no round listed).

## The hole

`src/lisp/primitives/interactive/key_sequence.rs:780` (read_key_sequence_vs), kind (b) lifetimes:
`read: Result<ReadKeySequence, LispError>` is held across `unbind_to_carrying(count, &read, env)`, the
undo of `input-method-use-echo-area` and `input-method-exit-on-first-char`, whose watchers are Lisp.
`ReadKeySequence.keys` is a `Vec<Value>` (key_sequence.rs:803-809): heap storage no collection reads.
`unbind_to_carrying` roots only an `Err` (variables.rs:2579-2590: "A value is left to the caller ... a
Value word of its frame"); for `Ok` it is plain `unbind_to`.  GNU's read_key_sequence_vs builds the
vector before `unbind_to (count, Fvector (i, keybuf))`, and keybuf is a C stack array.

Program: /home/user/emaxx-work/scratch/a25/progs/rks-many.el (13 cons events through a chain of
prefix maps; a watcher of the unlet clears last-input-event and the command keys, overwrites the raw
key buffer with a nested read, collects, then conses).
- GNU: `(((count-after-gc 12)) 13 [(a25-p "payload-0") ... (a25-end "end")])`
- Emaxx gate build, plain and EMAXX_GC_VERIFY=1 (exit 0, no verifier report):
  `(((count-after-gc 0)) 13 [((junk "zzzzzzz") (junk "zzzzzzz") ...` — all twelve events were freed
  during the unbinding and the returned vector holds reused cells (out-rks-many-{gnu,plain,verify}.txt).
- bin/r441c (release): the same.
- Through an ordinary command, rks-callint.el (`(call-interactively (lambda (k) (interactive "K") k))`,
  callint's `K' reads through read_key_sequence_vs): GNU returns the 13 events; Emaxx exits 255 with
  `error ("KEY must be an integer, cons, symbol, or string")` from key-description over the reused cells
  (out-rks-callint-*.txt).

Why the rounds missed it: the census tool heapvals.py lists the local (heapvals-r441.txt:176) and reads
it `ROOTED  rooting call`.  Its rule (heapvals.py:408-411, lispgraph.py:379-380) takes every
`*_carrying' call as rooting the whole local; it roots only the error.  I checked every other local the
census reads ROOTED by a carrying call (29 lines) and every carrying call's T in the tree: all other
Ok types are frame words (Value, (), counts, bytes, (Value, Value), (usize, SymbolName), InteractiveArgs,
LiveObjectCensus, FaceSpans which is a RootedVec).  tty.rs:15771 (read_menu_command) also holds a
ReadKeySequence across a plain unbind_to (echo-keystrokes), but reads only `keys.is_empty()` and `cmd`
after it, so no freed element is read.

## 1. The stages A0–A7 — CLOSED

The plan's working copy (m2/aliasing-plan.md, census-a0.md, a2-design.md, model/) is lost; stages are
judged against HANDOVER's entries and recovered-e2-e3.md's mapping (A0+A1 round 401; A2 rounds 406
and 409; A3 rounds 412/417 and 420; A4 425; A5 427 (+435); A6+A7 430).  The commit ids that file
names (f203a005, b1eb1210, ...) are the lost tree's and are not in this repository.

- A0/A1 (401): probably_quit inhibits collection around process_quit_flag and the pending signals
  (eval/core.rs:1982-1995).  The four helpers' references end at the call (sampled
  direct_native_gethash/puthash runtime.rs:4174-4232, unbind_n_running 6495-6507).
- A2 (406/409): ActiveCall holds the interpreter and environment as Cell<*mut> and names its nested
  call's own pointer (runtime.rs:748-761, S-DERIVED 763ff); the evaluator's collection names its own
  record and returns its exit (collect_naming 1158, collect_active 6723-6795 makes references per scope);
  prepare_nonlocal_exit makes `&*runtime' per statement (2795-2895).
- A3 (412/417/420): unbind_to_carrying/unbind_to_with_error exist and are used (sweep below);
  RootedVec has no DerefMut, writes through `cells'/`set' from Vec::as_mut_ptr (alloc.rs:1139-1155),
  retain/extend write through raw pointers; 3 compile_fail doctests in alloc.rs.  The carry's premise
  (Ok is a frame word) is broken at key_sequence.rs:780 — part 2.
- A4 (425): string bytes only through a state reference (`bytes(&self)', string_data.rs:810), 5
  compile_fail doctests in alloc/strings.rs; matcher through raw pointers.
- A5 (427): Buffer::match_view now returns raw parts (buffer.rs:2405-2430, MatchView 567ff);
  GapText::view_unbounded gone; 2 compile_fail doctests in buffer/gap.rs.
- A6/A7 (430): production transmutes: abi.rs:72 (a direct entry's word) and system.rs:403
  (dynlib_func's transmute_copy) — the two the entry names; one `unsafe impl Send' left
  (HostSymbols, symbols.rs:1360) with the token constructor.

## 2. The unbind sweep — OPEN (1 hole in 158 site lines)

/home/user/emaxx-work/scratch/a25/sweep.txt, generated by scratch/a25/tools/mksweep.py from the site
extraction scratch/a25/tools/sites2.py (comments, literals and #[cfg(test)] modules removed).
Scope: every call of unbind_to, unbind_to_carrying, unbind_to_with_error, unbind_to_after_error,
restore_special_binding{,_carrying,_with_error} (105 calls), the callers of the non-carrying
restore_special_dynamic and of the carrying wrappers (restore_special_dynamic_bindings,
restore_bindings), the byte-code machine's unbinders and direct undo_specpdl_entry calls, the native
runtime's (runtime_unbind_n, unbind_n_running, unwind_one, release_specpdl, prepare_nonlocal_exit) and
the minibuffer's hand-run unwinding.  158 lines: CARRIED 89, HELPER-BODY 21, FRAME-WORD 17,
NOTHING-HELD 13, ROOTED 11, NO-LISP-IN-UNDO 6 (only excursion/restriction records, whose undo runs no
Lisp: specpdl.rs:454-461), HOLE 1 (key_sequence.rs:780).  Round 417's 121 lines are a different
granularity (its list is lost); mine also counts wrapper callers and the forms' own bodies.
Wrapper T's checked: with_inhibit_quit ((), (String, FaceSpans)), with_minibuffer_edits_inhibited (()),
with_print_overrides (Value), with_printer_buffer_escape (PrintOutput bytes), with_macro_lexical_binding
(Value).  ert.rs:237/261 (the ERT runner, not GNU code) hold an Err box across a plain restore and a
kill-buffer call: noted, not GNU's path.

## 3. The one helper — CLOSED

- `anti_cheat::gate_tests::native_helper_errors_leave_plain_frames': `ok' (1 passed, 0 failed,
  0.42 s) on my gate lib binary.
- jump_nonlocal (runtime.rs:6317) has one caller, remember_helper_error (6331); platform_longjmp and
  emaxx_native_longjmp are called only from jump_nonlocal; no siglongjmp, sigsetjmp, swapcontext,
  `extern "C-unwind"' or _Unwind_* anywhere in src; the asm escape (register_call!, 487ff) resumes
  only in the frame that made the call.  Panics: every Rust `extern "C" fn' aborts on unwind (Rust
  1.100); catch_unwind/resume_unwind only in batch, startup, modules, loader, suspension (rethrown on
  the original stack).  No image libraries with longjmp error handlers are linked through FFI.
- Beyond the gate's textual owning-type list: scratch/a25/tools/jumpers.py lists the 127 jumping
  functions (85 with production sites, 139 production jumping calls) and every `let' live at each
  jumping call (scratch/a25/jumpers-prod.txt); none of the crate's 90 Drop types (RootFrame,
  RootedVec, StringBorrow, ActiveCallGuard, CollectionUnderway, HandlerRecords, ...) is live at a jump;
  the SmallVec of invoke_native_make_closure (5573) is scoped before its jump.

## 4. No other — OPEN

- The hole above (kind b), found by me; no round lists it.
- Census tools run on this tree (CENSUS_ROOT=/home/user/emaxx-draft, python3 -B; outputs in scratch/a25):
  heapvals.py with readings.txt+readings-e3.txt+readings-r441.txt: 292 sites, ROOTED 159, NOTHING-BETWEEN
  51, NO-LISP-VALUE 67, FIXED 14, **UNREAD 1**, LEFT 0.  The UNREAD is line drift from c689bbb7:
  display.rs:3380 `inner' (run_window_configuration_change_hook), whose reading is filed at 3375; read
  by me: NOTHING-BETWEEN holds (only select_window_norecord between).  borrows.py: 10 sites (HELD BY
  DESIGN 1, NO LISP 7, NOTHING BETWEEN 2), none unread or left, 0 stale readings.  heapfields.py: 19
  sites (ROOTED 8, NOTHING BETWEEN 8, NO LISP VALUE 1, FIXED 2), none unread or left.  The tool's
  `rooting call' rule is wrong for *_carrying (above); its 324 unlisted locals (callee resolving to
  several functions) remain a blind spot I did not triage.
- Spot reads, no hole: hooks walked in place (hooks_overlays.rs:139ff; cons cells don't move); vm.rs
  breturn/leave_frame (popped frame copies; values on bc_stack); prepare_nonlocal_exit roots the error
  across every undo; ActiveMinibuffer's Values passed by value (frame words); thread access: helper
  threads (processes.rs:1201/4476, threads.rs:414) touch no Lisp object; SIGPROF forwards to the Lisp
  thread (profiler.rs:615-640).
- Observation, not shown reachable: Runtime::release asserts that no HostSymbols clone is left only
  after the lock is released (runtime.rs:187-204); if it ever fired, the panic's unwinding would drop
  the clone (a non-atomic Rc count) while another thread may hold the runtime — the Send claim
  (symbols.rs:1350-1360) holds only while the assertion never fires.
- Not reproduced: the E3 note that a nested comp--release-ctxt panics on the compiler context's
  RefMut (native_comp/state.rs:272): progs/ncrelease.el (advice on make-temp-file calling
  comp--release-ctxt during native-compile) gives `(result t 1)' on GNU and on Emaxx.  That finding is
  in recovered-e2-e3.md but not in HANDOVER's found lists.
- Broad check: 12 GNU test files (keyboard, eval, data, minibuf, callint, fns, print, lread,
  casefiddle, editfns, search, buffer) with gc-cons-threshold 4000 on both: identical outcomes (all
  as expected; scratch/a25/stress/summary2.txt).  EMAXX_GC_STRESS=1 changed no timing, so it was not
  used as evidence.

## Files
- sweep: /home/user/emaxx-work/scratch/a25/sweep.txt
- programs and outputs: /home/user/emaxx-work/scratch/a25/progs/
- census outputs: /home/user/emaxx-work/scratch/a25/{heapvals,borrows,heapfields}-a25.txt
- jumping-frame scan: /home/user/emaxx-work/scratch/a25/jumpers-prod.txt
