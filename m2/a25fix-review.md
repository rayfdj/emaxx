# Review of wip/a25fix (34d3b47c test, 91453277 fix), base a3b89061

Reviewer notes, 19 Dec 2026.  Tree untouched; build: the worktree's own target/gate (cargo found it
fresh: sources last written 11:31, binary 11:37, HEAD 91453277 clean), RUSTUP_TOOLCHAIN=1.100.0, -j2,
LANG=C LC_ALL=C.  Programs in m2/a25progs/ (copied from the review's scratch directory) (the key ones are inlined
below, since that directory can be cleared).

## Verdicts

1. Fidelity: FAIL, narrow.  The hole's fix is GNU's order; two divergences remain in the callint `k`/`K`
   block the fix rewrote.  Both are older than the fix, but the commit message and the new doc comment say
   the code matches GNU here.
2. Test: PASS.
3. Readings and tool: FAIL.  The 25 sampled readings hold, but a second hole of the same class is still
   present and the corrected tool cannot see it.
4. Commits: PASS.  No attribution, no dropped result, no removed assertion; clippy -D warnings exits 0.

## 1. Fidelity

- keyboard.c:11421-11475 against key_sequence.rs:770-813: specbind both input-method variables, keys
  cleared without CONTINUE-ECHO, read_key_sequence, then on -1 `Vquit_flag = Qt; maybe_quit ()` with the
  bindings still in place, then `unbind_to (count, (allow_string ? make_event_array : Fvector) (i,
  keybuf))`.  The fix does the same: the rejected menu quits inside the and_then before the unbinding
  (key_sequence.rs:801-810), and the array is made before `unbind_to_carrying` (811).  The order matches.
- What changes beyond the hole: (a) the rejected menu now quits before the unbinding, as in GNU (I could
  not show this in batch, which has no menus); (b) `last` for a string array is now the string's character
  where it used to be the raw event.  Nothing can observe (b), because `last` is only tested for a
  symbol/cons with `down`.  The dispatch's vector or string choice is unchanged (!allow_string ==
  old force_vector).
- FINDING interactive.rs:1618-1620: callint.c:574-575 calls Fkey_description for `K` *before*
  unbind_to (speccount1); for `k` (callint.c:541-542) it calls it after.  Emaxx calls it after for both.
  K-order.el (unread event 1.5, so key-description signals; a watcher on cursor-in-echo-area and
  signal-hook-function):
    GNU  ("K" 1.5 ((watch let t) (signal error t) (watch set nil) (watch unlet nil) (err error)))
    fix  ("K" 1.5 ((watch let t) (watch set nil) (watch unlet nil) (signal error nil) (err error)))
  The base gives the same as the fix.
- FINDING interactive.rs:1306-1321 (last_key, "nil for no keys"): callint.c's
  `Faref (args[i], length - 1)` signals on an empty sequence.  k-empty.el (`k`/`K` read at a
  keyboard macro's end):
    GNU  (err (args-out-of-range "" -1)) / (err (args-out-of-range [] -1))
    fix  (got "") / (got [])            (the base gives the same)
- Is the flags struct justified?  Yes.  The fixed function would take 8 parameters (interp, prompt,
  5 flags, env), which is more than clippy's too_many_arguments threshold of 7, and CI runs
  `cargo clippy ... -D warnings` (.github/workflows/frozen-run.yml:73).  I ran
  `cargo clippy --locked --all-targets --all-features -j2 -- -D warnings` on the fix: exit 0.  A plainer form
  closer to GNU's shape exists: callint calls Fread_key_sequence or Fread_key_sequence_vector with GNU's
  argument list (callint.c:539, 569), and read_key_sequence_vs takes (args, allow_string).  That is a
  suggestion, not a defect.
- Out of scope, but observed: with the event ((a)), GNU signals wrong-type-argument inside
  read-key-sequence, while Emaxx reads it and then fails in key-description.

## 2. Test

- cargo test --profile gate --test cli_parity read_key_sequence_keeps_its_keys_across_its_unbinding:
  ok plain, and ok 3 times out of 3 with EMAXX_GC_VERIFY=1.
- The test's program run directly:
    GNU and the fix  (((count-after-gc 12)) 13 [(a25-p "payload-0") ... (a25-end "end")]) twice, exit 0.
    base r441c       (((count-after-gc 0)) 13 [((junk "zzzzzzz") ...] followed by key-description
                     "Two bases given in one event", exit 255.
  So the test fails on the base and passes on the fix.  Its expected output is GNU's, compared at run time:
  stdout and exit status are checked, stderr is not.
- The audit's rks-many.el and rks-callint.el, with EMAXX_GC_VERIFY=1: GNU and the fix give the same
  md5 (7f6c...); the base gives garbage, and exits 255 on rks-callint.el.
- The test covers `K` and read-key-sequence-vector only.  My variant for `k` and read-key-sequence
  (rks-unbind-k.el) also matches GNU on the fix, plain and verified, and fails on the base (exit 255).
  The string arrays (rks-string.el) match GNU.

## 3. Readings and tool

All 25 sampled readings, read at a3b89061, hold:
- ROOTED: runtime.rs:372, file_io.rs:2342 and loading.rs:1326 are env.clone(), and Env is
  RootedVec<EnvFrame> (types.rs:2405), whose Clone goes through from_vec.  tty.rs:695 is a clone of the
  SharedEventQueue Rc, which with_keyboard_buffer roots for the session (tty.rs:875-889).
  search_coding.rs:1241 and 1683: dec-hook.el gives the same md5 on GNU and the fix, plain and verified.
- NOTHING-BETWEEN: display.rs:3380 (the Err is held only across select_window_norecord, which takes no
  env).  print.rs:400, styled_format.rs:256 (its composition closure is `|_, _| Ok(None)`, and
  display_char_width takes &Interpreter), tty.rs:5423 (ScreenLineLayouter holds &'a Interpreter),
  tty.rs:10047 (encode_terminal_cells and minibuffer_echo_owns_hardware_cursor take &Interpreter), and
  tty.rs:15595 (the menu_display closure takes &Interpreter).
- NO-LISP-VALUE: composition.rs:1179 is Option<Vec<Option<(usize,usize)>>>, file_io.rs:1715 is an
  AtomicI32, file_io.rs:2838 and 2976 are InsertFileRead{Vec<u8>, io::Error}, pdumper:529 is a PathBuf,
  print.rs:1150 is a String, and tty.rs:15574 and 15594 are Vec<usize>.
- NO-HEAP: vm.rs:3868 (Cell<Value>::get), core.rs:2128 (Option<Value>), runtime.rs:2741 (Value),
  completion.rs:2089 (Option<Value>) and faces.rs:1220 (Value).
- readings-a25fix key_sequence.rs:790 (NO-LISP-VALUE): this holds.  A rejected menu returns keys empty
  and cmd and remapped nil (key_sequence.rs:931-936).

The `*_carrying(` call sites: 73 (43 restore_special_binding_carrying, 26 unbind_to_carrying,
4 flush_gnutls_log_carrying; not counted, the wrapper at variables.rs:2972).  Every Ok type is one of:
- Value, ();
- (Value, Value) (interactive.rs:1618);
- InteractiveArgs{Option<Value>, bool} (loading.rs:348, 351);
- (usize, SymbolName) (processes.rs:3603);
- Vec<u8> (file_io.rs:1231-1237);
- a generic T instantiated with Value or () (with_minibuffer_edits_inhibited, with_print_overrides,
  with_macro_lexical_binding).
None of them holds a Lisp value in heap storage.

FINDING, the tool's blind spot (heapvals.py:669-671): a local's uses are cut at a later `let` of the same
name, *including that let's own initializer*.  So `let x = f(.., x ..)` or `let x = x?` after a Lisp call
hides the hold.  A copy that keeps the initializer (scratchpad tools/heapvals_shadow.py) lists 16 more
sites on the fix.  Thirteen are noise or harmless: `_` bindings, values handed by move, Cell::get, PathBuf,
Vec<u8>, i32s and PaintRow.  The remaining three:
- FINDING (a real hole, older than the fix) files_process.rs:4083 `let arguments = command.to_vec()?`
  (a Vec<Value> on the heap) is held across make_process_arguments (processes.rs:2926).  That function runs
  Lisp for each multibyte argument: load_coding_system at 2951, and the pre-write-conversion of
  encode_coding_value_recording at 2954.  GNU's Fmake_process walks the live COMMAND list instead.
  Program mkproc-uaf.el (below):
    GNU (plain and verified)      (((copy-length 43) (alive 40)) "[é1]")
    fix (plain and verified, 4/4) (((copy-length 43) (alive 1)) "[é1][zzzzzzz][zzzzzzz]...")
    base                          (((copy-length 43) (alive 13)) "[é1][zzzzzzz]...")
  The fix passes freed, reused strings to the child process.  With the process's command copy left
  alone (mkproc-many.el), nothing is freed, but the output still differs: GNU "[é1]", Emaxx all 40
  arguments.
- FINDING (same class, harmless) tty.rs:15766 read_menu_command's `read`
  (Result<ReadKeySequence>, keys a heap Vec) is held across unbind_to at 15768-15772 and is unlisted.
  After the unbinding only keys.is_empty() and cmd, a word of the frame, are read.  GNU reads the global
  read_key_sequence_cmd *after* unbind_to (keyboard.c read_menu_command), so a watcher of echo-keystrokes
  that reads a key sequence changes GNU's answer but not Emaxx's.  This path is tty only and I did not run it.
- Bookkeeping: readings-a25fix.txt does not carry interactive.rs:2371 `read` FIXED to 2392.  The fix's
  census reads it `ROOTED rooting call`, so FIXED falls from 15 to 13 (key_sequence.rs is the other).

## 4. Commits

- Messages: no Co-Authored-By, no tool attribution, no session links.  No assertion is removed, and the
  test commit only adds.  Each `?` on unbind_to_carrying and restore_special_binding_carrying is kept.
  The `maybe_quit(env)?` error goes through `keys` and is carried by unbind_to_carrying, which roots it.
- last_key borrows the string only inside the call.  event_array runs no Lisp (it takes no interp).

## Programs (inlined)

mkproc-uaf.el:
    (defvar r-cmd nil) (defvar r-log nil)
    (defvar r-wt (make-hash-table :test 'eq :weakness 'key))
    (defun r-pre-write (_from _to)
      (when r-cmd
        (let ((copy (process-command (get-process "r"))))
          (push (list 'copy-length (length copy)) r-log)
          (setcdr (cddr copy) nil))
        (setcdr (cddr r-cmd) nil) (setq r-cmd nil)
        (garbage-collect)
        (push (list 'alive (hash-table-count r-wt)) r-log)
        (let (junk) (dotimes (_ 20000) (push (list 'junk (make-string 7 ?z)) junk))))
      nil)
    (define-coding-system 'r-pw "test" :coding-type 'utf-8 :mnemonic ?R
      :pre-write-conversion 'r-pre-write)
    (setq r-cmd (append (list "printf" "[%s]" (concat "\u00e9" "1"))
                        (let (l) (dotimes (i 40) (let ((s (format "arg%d" i)))
                                                   (puthash s t r-wt) (push s l))) (nreverse l))))
    (let* ((out "")
           (p (condition-case err
                  (make-process :name "r" :command r-cmd :coding 'r-pw :connection-type 'pipe
                                :filter (lambda (_p s) (setq out (concat out s))))
                (error (push (list 'error err) r-log) nil))))
      (when p (while (process-live-p p) (accept-process-output p 0.1)) (accept-process-output p 0.1))
      (prin1 (list (reverse r-log) (substring out 0 (min 300 (length out))))) (terpri))

K-order.el:
    (defvar r-log nil)
    (add-variable-watcher 'cursor-in-echo-area
      (lambda (_s new op _w) (push (list 'watch op new) r-log)))
    (dolist (code '("k" "K"))
      (dolist (ev (list 1.5 '((a))))
        (setq r-log nil unread-command-events (list ev))
        (let ((signal-hook-function
               (lambda (sym _data) (push (list 'signal sym cursor-in-echo-area) r-log))))
          (condition-case err
              (push (list 'got (call-interactively (eval `(lambda (k) (interactive ,code) k) t))) r-log)
            (error (push (list 'err (car err)) r-log))))
        (prin1 (list code ev (reverse r-log))) (terpri)))

k-empty.el: `(global-set-key "a" CMD)` where CMD calls
`(call-interactively (lambda (k) (interactive "k") k))` under condition-case, then
`(execute-kbd-macro "a")`.  The same with "K".
