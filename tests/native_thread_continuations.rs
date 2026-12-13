use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Exercise generated native frames, not only hand-written ABI probes.
/// Each editor receives identical Lisp and its own HOME and temporary files.
#[test]
fn thread_suspension_and_signals_match_gnu_with_real_native_code() {
    let cases = [
        (
            "early-signal",
            include_str!("fixtures/thread-early-signal.el"),
            None,
            "(t nil)\n",
        ),
        (
            "native-workers",
            include_str!("fixtures/thread-native-suspension.el"),
            None,
            "(t 2 (0 0) (1 caught 1) [1 1])\n",
        ),
        (
            "nil-signal-roots",
            include_str!("fixtures/thread-nil-signal-roots.el"),
            Some(
                "(progn (garbage-collect) \
                 (prin1 (list nil-signal-retained (hash-table-count nil-signal-table))) \
                 (terpri))",
            ),
            "(1 0)\n",
        ),
        (
            "signal-data-identity",
            include_str!("fixtures/thread-signal-data-identity.el"),
            None,
            "(t after)\n",
        ),
        (
            "signal-condition-broadcast",
            include_str!("fixtures/thread-signal-condition-broadcast.el"),
            None,
            "2\n",
        ),
        (
            "signal-caller-boundary",
            include_str!("fixtures/thread-signal-caller-boundary.el"),
            None,
            "caught\n",
        ),
    ];
    run_cases("native-thread-contract", &cases, false);
}

/// A native helper that calls Lisp makes its references to the
/// interpreter, the runtime and the environment again after the call:
/// the callee parks its thread, another thread runs, and the helper then
/// goes on with its own frame.  One case for each such helper: Ffuncall
/// (each kind of callee, and one that signals), helper_unbind_n (a
/// cleanup, a watcher), Fget under `overriding-plist-environment' (the
/// debugger entered for a quit in Fassq) and helper_sanitizer_assert;
/// and one for Ffuncall's plain path of a subr that runs Lisp, of a
/// byte-compiled function and of a native function, with a native call
/// nested from eval and from byte code between them, each thread's
/// backtrace as deep after the call as before it; and one for
/// Ffuncall's exit debugger, whose debugger parks the thread, after a
/// subr and a native function of the plain path and an interpreted
/// function of the full path; and one for lisp.h:maybe_gc in the
/// evaluator's frames under native code's funcall of an interpreted and
/// of a byte-compiled allocator, whose collections' post-gc-hook parks
/// the thread; and one for eval.c:unwind_to_catch and
/// comp.c:helper_unbind_n from native code, an unwind-protect's native
/// cleanup calling native code that parks the thread, after a normal
/// exit and past a signal; and one for eval.c:funcall_lambda's binding of
/// a native function compiled with dynamic binding, whose variable
/// watcher calls native code that parks the thread.
/// The collector's verifier is on in each editor's environment; GNU
/// reads no such variable.
#[test]
fn native_helpers_go_on_after_their_callee_parks_the_thread() {
    let cases = [
        (
            "funcall-yield",
            include_str!("fixtures/thread-native-funcall-yield.el"),
            None,
            "(t t ((40 (0 40)) (80 (1 40))) ((40 (0 40)) (80 (1 40))) \
             ((40 (0 40)) (80 (1 40))) ((40 (0 40)) (80 (1 40))) \
             ((40 (0 40)) (80 (1 40))))\n",
        ),
        (
            "unbind-yield",
            include_str!("fixtures/thread-native-unbind-yield.el"),
            None,
            "(t t ((40 unbound) (80 unbound)) ((40 unbound unbound) 40) 40 unbound unbound)\n",
        ),
        (
            "get-yield",
            include_str!("fixtures/thread-native-get-yield.el"),
            None,
            "(t ((280 nil) (280 nil)) 80)\n",
        ),
        (
            "sanitizer-yield",
            include_str!("fixtures/thread-native-sanitizer-yield.el"),
            None,
            "(t (120 120) 80)\n",
        ),
        (
            "plain-funcall-yield",
            include_str!("fixtures/thread-native-plain-funcall-yield.el"),
            None,
            "(t t t t t t (((2 3) t) ((11 12) t) 4))\n",
        ),
        (
            "exit-debugger-yield",
            include_str!("fixtures/thread-native-exit-debugger-yield.el"),
            None,
            "(t t t ((((replaced t) after) t) (((replaced (native 1)) after) t) \
             (((replaced (interpreted 2)) after) t) 6) (exit exit exit))\n",
        ),
        (
            "collect-hook-yield",
            include_str!("fixtures/thread-native-collect-hook-yield.el"),
            None,
            "(t t t ((((5000 after) t) 20) (((5000 after) t) 20)) t)\n",
        ),
        (
            "unwind-cleanup-yield",
            include_str!("fixtures/thread-native-unwind-cleanup-yield.el"),
            None,
            "(t t ((1 (caught listp 1)) (2 (caught listp 2)) 10) (1 2 11 12))\n",
        ),
        (
            "dynamic-watcher-yield",
            include_str!("fixtures/thread-native-dynamic-watcher-yield.el"),
            None,
            "(t t (1 . 1) ((1 body) (2 body) 10) ((watch-a let 1) (watch-a unlet nil) \
             (watch-b let 2) (watch-b unlet nil)))\n",
        ),
    ];
    run_cases("native-helper-yield", &cases, true);
}

/// eval.c:unwind_to_catch out of alloc.c:garbage_collect's Lisp when
/// lisp.h:maybe_gc began the collection in the evaluator's own frames
/// under native code's funcall: post-gc-hook (or a finalizer) throws to a
/// catch in that native code, which goes on calling Lisp, consing and
/// collecting.  The evaluator runs in the native call's environment, or
/// in one of its own under `eval' (lexical and dynamic); a hook that
/// signals, caught by safe_run_hooks, is the control with no exit.  The
/// collector's verifier is on in each editor's environment.
#[test]
fn a_throw_out_of_a_collection_the_evaluator_began_reaches_native_code() {
    let cases = [
        (
            "same-env",
            include_str!("fixtures/native-collect-exit-same-env.el"),
            None,
            "((thrown (1 2 3) (3 4 7)) t (10 (1 2 3) (3 4 7)))\n",
        ),
        (
            "eval-lexical",
            include_str!("fixtures/native-collect-exit-eval-lexical.el"),
            None,
            "((thrown (1 2 3) (3 4 7)) t (10 (1 2 3) (3 4 7)))\n",
        ),
        (
            "eval-dynamic",
            include_str!("fixtures/native-collect-exit-eval-dynamic.el"),
            None,
            "((thrown (1 2 3) (3 4 7)) t (10 (1 2 3) (3 4 7)))\n",
        ),
        (
            "then-collect",
            include_str!("fixtures/native-collect-exit-then-collect.el"),
            None,
            "((thrown 2000 (1 2 3)) t)\n",
        ),
        (
            "finalizer",
            include_str!("fixtures/native-collect-exit-finalizer.el"),
            None,
            "((fin-thrown (1 2 3) (3 4 7)) t)\n",
        ),
        (
            "hook-signal",
            include_str!("fixtures/native-collect-exit-hook-signal.el"),
            None,
            "((5000 (1 2 3) (3 4 7)) t)\n",
        ),
    ];
    run_cases("native-collect-exit", &cases, true);
}

/// eval.c:unwind_to_catch out of alloc.c:garbage_collect's Lisp over the
/// frames between the collection and the catch: post-gc-hook throws to a
/// catch of the interpreted or the byte-compiled function that is consing
/// under native code's funcall, and to a catch of that native code over
/// interpreted unwind-protect cleanups and a watched binding, which read
/// lexical variables and yield, or after the hook itself yielded, with the
/// native code's interpreted caller reading its own lexical variable
/// after.  The collector's verifier is on in each editor's environment.
#[test]
fn a_throw_out_of_a_collection_unwinds_the_frames_it_leaves() {
    let cases = [
        (
            "evaluator-catch",
            include_str!("fixtures/native-collect-exit-evaluator-catch.el"),
            None,
            "((thrown after) t 10)\n",
        ),
        (
            "bytecode-catch",
            include_str!("fixtures/native-collect-exit-bytecode-catch.el"),
            None,
            "(t (thrown after) t 10)\n",
        ),
        (
            "cleanups",
            include_str!("fixtures/native-collect-exit-cleanups.el"),
            None,
            concat!(
                "((thrown 2000 (1 2 3)) ((watch let bound) (inner-cleanup inner) ",
                "(watch unlet nil) (outer-cleanup (outer 5000))) 30 nil)\n"
            ),
        ),
        (
            "yield-lexical",
            include_str!("fixtures/native-collect-exit-yield-lexical.el"),
            None,
            "((thrown 2000 (1 2 3)) 30)\n",
        ),
    ];
    run_cases("native-collect-unwind", &cases, true);
}

/// eval.c:funcall_lambda's unbinding of a native function compiled with
/// dynamic binding, after its body signalled: a watcher of the parameter
/// conses enough to collect while the signal is on its way to the
/// handler, which then gets the signal's data whole.  The collector's
/// verifier is on in each editor's environment.
#[test]
fn a_signal_out_of_a_native_dynamic_function_outlives_its_unbinding() {
    let cases = [(
        "dynamic-unbind-collect",
        include_str!("fixtures/native-dynamic-unbind-collect.el"),
        None,
        "(t ((err (wrong-type-argument listp 3)) 5) nil ((let 2) (unlet nil) (let 4) \
         (unlet nil)))\n",
    )];
    run_cases("native-dynamic-unbind", &cases, true);
}

/// fns.c:mapcar1 stores each result into Fmapcar's SAFE_ALLOCA_LISP
/// array after its Ffuncall, and Fapply copies its arguments into its
/// Ffuncall's array, which the collector marks while the callee runs:
/// native code's mapcar over lists of 10 and 32 elements (the helper's
/// own array, an ephemeral root range) and of 33 and 40 (the specpdl's
/// vector), whose callback collects, conses and makes strings at two
/// elements, and its apply of eleven arguments to a function that
/// collects, each value a string made before the collections.  The
/// collector's verifier is on in each editor's environment.
#[test]
fn native_mapcar_and_apply_keep_their_words_through_the_callbacks_collections() {
    let cases = [(
        "native-mapcar-collect",
        include_str!("fixtures/native-mapcar-collect.el"),
        None,
        concat!(
            "(t ((10 10 \"r1\" nil \"r10\" t) (32 32 \"r1\" \"r31\" \"r32\" t) ",
            "(33 33 \"r1\" \"r31\" \"r33\" t) (40 40 \"r1\" \"r31\" \"r40\" t)) ",
            "\"a1,b,c,d4,e,f,g,h,i,j,k\")\n"
        ),
    )];
    run_cases("native-mapcar-collect", &cases, true);
}

/// eval.c:unbind_to (COUNT, VALUE) of an interpreted form's dynamic
/// bindings while a signal or a throw leaves the form: the variable's
/// `unlet' watcher conses enough to collect, and the handler or the catch
/// outside gets the signal's data or the thrown value whole.  The forms
/// are a function with dynamic binding, `let', `let*', a throw through
/// `let', a dynamic condition-case's handler and a macro's expansion,
/// which binds `lexical-binding'.  The collector's verifier is on in each
/// editor's environment.
#[test]
fn a_signal_outlives_the_unbinding_of_the_interpreted_form_it_leaves() {
    let cases = [(
        "interp-unbind-collect",
        include_str!("fixtures/interp-unbind-collect.el"),
        None,
        concat!(
            "(t ((err (wrong-type-argument listp 3)) (err (error \"let\" \"lll\" (1 2))) ",
            "(err (error \"let*\" \"sss\" (3 4))) (\"throw\" \"ttt\" (5 6)) ",
            "(err (error \"handler\" \"hhh\" (9 10))) (err (error \"macro\" \"mmm\" (7 8)))) ",
            "nil ((unbind-param unlet nil) (unbind-param unlet nil) (unbind-param unlet nil) ",
            "(unbind-param unlet nil) (unbind-param unlet nil) (lexical-binding unlet t)))\n"
        ),
    )];
    run_cases("interp-unbind", &cases, true);
}

/// eval.c:unbind_to of a function's two dynamic parameters as it returns,
/// innermost first: the second's `unlet' watcher signals, and the first's
/// then conses enough to collect while that signal waits for the
/// unbinding to end.  The handler gets the watcher's data whole, for an
/// interpreted, a byte-compiled and a native-compiled function.  The
/// collector's verifier is on in each editor's environment.
#[test]
fn a_watchers_signal_outlives_the_rest_of_its_unbinding() {
    let cases = [(
        "unbind-watcher-error-collect",
        include_str!("fixtures/unbind-watcher-error-collect.el"),
        None,
        concat!(
            "(t t t ((err (error \"b's watcher\" \"bbb\" (1 2 3))) ",
            "(err (error \"b's watcher\" \"bbb\" (1 2 3))) ",
            "(err (error \"b's watcher\" \"bbb\" (1 2 3)))) nil 6 ",
            "((b nil) (a nil) (b 2) (a nil) (b 4) (a nil)))\n"
        ),
    )];
    run_cases("unbind-watcher-error", &cases, true);
}

/// eval.c:unbind_to (COUNT, VALUE) of a primitive's own dynamic binding
/// while a signal from the Lisp it called leaves it: the variable's
/// `unlet' watcher conses enough to collect, and the handler outside gets
/// the signal's data whole.  The primitives are insdel.c's
/// signal_before_change and signal_after_change, print.c's call of
/// print-unreadable-function under prin1-to-string with and without
/// OVERRIDES, lread.c's Feval_region and Feval_buffer, and dired.c's
/// file_name_completion with a predicate that signals.  The collector's
/// verifier is on in each editor's environment.
#[test]
fn a_signal_outlives_the_unbinding_of_the_primitive_it_leaves() {
    let cases = [(
        "prim-unbind-collect",
        include_str!("fixtures/prim-unbind-collect.el"),
        None,
        concat!(
            "(((err (error \"before\" \"xxx\" (1 2))) (err (error \"after\" \"xxx\" (1 2))) ",
            "(err (error \"unreadable\" \"xxx\" (1 2))) ",
            "(err (error \"overrides\" \"xxx\" (1 2))) (err (error \"region\" \"xxx\" (1 2))) ",
            "(err (error \"buffer\" \"xxx\" (1 2))) ",
            "(err (error \"completion\" \"xxx\" (1 2)))) t)\n"
        ),
    )];
    run_cases("prim-unbind", &cases, true);
}

/// eval.c:unbind_to (COUNT, VALUE) of alloc.c:Fgarbage_collect's binding of
/// symbols-with-pos-enabled while an exit from the collection leaves it:
/// a throw out of post-gc-hook, and undo-outer-limit-function's signal out
/// of compact_buffer.  The variable's watcher conses enough to collect,
/// and the catch or the handler outside gets the thrown value or the
/// signal's data whole.  The collector's verifier is on in each editor's
/// environment, and the standard input is empty.
#[test]
fn a_collections_exit_outlives_the_unbinding_of_garbage_collect() {
    let cases = [(
        "gc-unbind-collect",
        concat!(
            include_str!("fixtures/unbind-collect-prelude.el"),
            include_str!("fixtures/gc-unbind-collect.el")
        ),
        None,
        concat!(
            "((\"post-gc-hook\" \"xxx\" (1 2)) t)\n",
            "((err (error \"undo-outer-limit\" \"xxx\" (1 2))) t)\n"
        ),
    )];
    run_cases("gc-unbind", &cases, true);
}

/// eval.c:unbind_to (COUNT, VALUE) of lread.c:Fload's bindings while the
/// signal of a form of the file leaves the load: lexical-binding and
/// lread--unescaped-character-literals around a source file, those and
/// load-file-name and load-in-progress around a compiled file and a
/// native one, and the earlier bindings when the watcher of a later one
/// signals as it is bound.  Each line is the handler's data and whether
/// the unbinding's watcher, which conses enough to collect, ran.
#[test]
fn a_signal_outlives_the_unbinding_of_the_load_it_leaves() {
    let cases = [(
        "load-unbind-collect",
        concat!(
            include_str!("fixtures/unbind-collect-prelude.el"),
            include_str!("fixtures/load-unbind-collect.el")
        ),
        None,
        concat!(
            "((err (error \"source\" \"xxx\" (1 2))) t)\n",
            "((err (error \"source\" \"xxx\" (1 2))) t)\n",
            "((err (error \"compiled\" \"xxx\" (1 2))) t)\n",
            "((err (error \"compiled\" \"xxx\" (1 2))) t)\n",
            "((err (error \"compiled\" \"xxx\" (1 2))) t)\n",
            "((err (error \"let\" \"xxx\" (1 2))) t)\n",
            "((err (error \"native\" \"xxx\" (1 2))) t)\n",
            "((err (error \"native\" \"xxx\" (1 2))) t)\n",
            "((err (error \"let\" \"xxx\" (1 2))) t)\n"
        ),
    )];
    run_cases("load-unbind", &cases, true);
}

/// eval.c:unbind_to (COUNT, VALUE) of the bindings fileio.c, process.c,
/// callproc.c, coding.c and pdumper.c make around Lisp or a failing
/// write: Finsert_file_contents' around after-insert-file-functions and
/// around a REPLACE's deletion, read_and_dispose_of_process_output's and
/// exec_sentinel's around a filter and a sentinel, create_temp_file's
/// around write_region, call_process's around the decoding with
/// safe_call's around a conversion function, and Fdump_emacs_portable's.
/// Each line is the handler's data or the thrown value and whether the
/// unbinding's watcher, which conses enough to collect, ran.
#[test]
fn a_signal_outlives_the_unbinding_of_the_file_or_process_primitive_it_leaves() {
    let cases = [(
        "file-unbind-collect",
        concat!(
            include_str!("fixtures/unbind-collect-prelude.el"),
            include_str!("fixtures/file-unbind-collect.el")
        ),
        None,
        concat!(
            "((err (error \"after-insert\" \"xxx\" (1 2))) t)\n",
            "((err (error \"after-insert-motion\" \"xxx\" (1 2))) t)\n",
            "((err (error \"replace\" \"xxx\" (1 2))) t)\n",
            "((err (error \"filter\" \"xxx\" (1 2))) t)\n",
            "((err (error \"sentinel\" \"xxx\" (1 2))) t)\n",
            "((\"pre-write\" \"xxx\" (1 2)) t)\n",
            "((\"pre-write\" \"xxx\" (1 2)) t)\n",
            "((\"post-read\" \"xxx\" (1 2)) t)\n",
            "((\"post-read\" \"xxx\" (1 2)) t)\n",
            "((err (file-missing \"Opening dump output\" \"No such file or directory\" ",
            "\"/nonexistent-unbind-directory/dump.pdmp\")) t)\n"
        ),
    )];
    run_cases("file-unbind", &cases, true);
}

/// eval.c:unbind_to (COUNT, VALUE) of the bindings callint.c, keyboard.c,
/// minibuf.c and eval.c:call_debugger make around Lisp: a command and the
/// reading of its arguments, a key sequence's translation, an input
/// method, a timer, a recursive edit and its command hooks,
/// auto-save-hook, the minibuffer's reads (which fail at the end of the
/// standard input), the debugger, and cmd_error around
/// `command-error-function'.  Each line is the handler's data or the
/// thrown value and whether the unbinding's watcher, which conses enough
/// to collect, ran.  The last is `internal--track-mouse', with the
/// handler's data alone: keyboard.c:Finternal_track_mouse binds nothing.
#[test]
fn a_signal_outlives_the_unbinding_of_the_command_loops_primitive_it_leaves() {
    let cases = [(
        "command-unbind-collect",
        concat!(
            include_str!("fixtures/unbind-collect-prelude.el"),
            include_str!("fixtures/command-unbind-collect.el")
        ),
        None,
        concat!(
            "((err (error \"command\" \"xxx\" (1 2))) t)\n",
            "((err (end-of-file \"Error reading from stdin\")) t)\n",
            "((err (end-of-file \"Error reading from stdin\")) t)\n",
            "((err (error \"translation\" \"xxx\" (1 2))) t)\n",
            "((err (error \"string-spec\" \"xxx\" (1 2))) t)\n",
            "((err (error \"translation\" \"xxx\" (1 2))) t)\n",
            "((err (error \"translation\" \"xxx\" (1 2))) t)\n",
            "((err (error \"input-method\" \"xxx\" (1 2))) t)\n",
            "((\"timer\" \"xxx\" (1 2)) t)\n",
            "((err (error \"eee\")) t)\n",
            "((\"recursive-edit\" \"xxx\" (1 2)) t)\n",
            "((\"pre-command\" \"xxx\" (1 2)) t)\n",
            "((\"auto-save\" \"xxx\" (1 2)) t)\n",
            "((err (error \"read-buffer\" \"xxx\" (1 2))) t)\n",
            "((err (end-of-file \"Error reading from stdin\")) t)\n",
            "((err (end-of-file \"Error reading from stdin\")) t)\n",
            "((err (error \"debugger\" \"xxx\" (1 2))) t)\n",
            "((\"debugger-throw\" \"xxx\" (1 2)) t)\n",
            "((err (error \"let\" \"xxx\" (1 2))) t)\n",
            "((err (error \"command-error\" \"xxx\" (1 2))) t)\n",
            "((err (error \"command-error-output\" \"xxx\" (1 2))) t)\n",
            "((err (error \"let\" \"xxx\" (1 2))) t)\n",
            "(err (error \"track-mouse\" \"xxx\" (1 2)))\n"
        ),
    )];
    run_cases("command-unbind", &cases, true);
}

/// minibuf.c:read_minibuf records run_exit_minibuf_hook, and Fread_string
/// leaves by unbind_to (count, val).  A keyboard macro types C-g into a
/// command's minibuffer; keyboard.c:recursive_edit_1 signals the quit, and
/// `minibuffer-exit-hook' collects while the minibuffer is unwound with
/// the quit on its way to cmd_error, which rings the bell, prints "Quit"
/// and ends the macro.  `execute-kbd-macro' then returns nil each time.
///
/// The second fixture leaves read_minibuf before the read: the second of
/// the two bindings around the minibuffer's erasure signals, the first is
/// undone and read_minibuf's records run, a watcher consing enough to
/// collect, with the signal on its way to the handler.  Its lines are the
/// handler's data and whether the watcher ran, then the minibuffer's depth
/// and the current buffer afterwards.
///
/// The third has `minibuffer-exit-hook' itself throw (safe_run_hooks mutes
/// a signal, not a throw), and `minibuffer-inactive-mode-hook' collect as
/// read_minibuf_unwind runs with the thrown value on its way to its catch:
/// six reads that exited, then six whose setup had signalled.  Each line
/// counts the catches that got the value whole.
#[test]
fn a_quit_outlives_the_unbinding_of_the_minibuffer_read_it_leaves() {
    let cases = [
        (
            "minibuffer-quit-collect",
            include_str!("fixtures/minibuffer-quit-collect.el"),
            None,
            "\x07Quitno-gc: nil\n\x07Quitgc-in-exit-hook: nil\n\x07Quitgc-in-exit-hook-2: nil\n",
        ),
        (
            "minibuffer-setup-unbind-collect",
            concat!(
                include_str!("fixtures/unbind-collect-prelude.el"),
                include_str!("fixtures/minibuffer-setup-unbind-collect.el")
            ),
            None,
            "((err (error \"let\" \"xxx\" (1 2))) t)\n(0 \"*scratch*\")\n",
        ),
        (
            "minibuffer-exit-hook-throw-collect",
            include_str!("fixtures/minibuffer-exit-hook-throw-collect.el"),
            None,
            concat!(
                "read: whole=6 reclaimed=0 hook-ran=t depth=0\n",
                "setup: whole=6 reclaimed=0 hook-ran=t depth=0\n"
            ),
        ),
    ];
    run_cases("minibuffer-quit", &cases, true);
}

/// eval.c:unbind_to (COUNT, VALUE) of print.c:PRINTPREPARE's binding of
/// print-escape-nonascii or print-escape-multibyte around a print into a
/// buffer, left by print-unreadable-function's signal, and of keymap.c's
/// binding of standard-output in Fdescribe_vector and
/// Fhelp__describe_vector, left by the describer's.  Each line is the
/// handler's data and whether the unbinding's watcher, which conses
/// enough to collect, ran.
#[test]
fn a_signal_outlives_the_unbinding_of_the_print_it_leaves() {
    let cases = [(
        "print-unbind-collect",
        concat!(
            include_str!("fixtures/unbind-collect-prelude.el"),
            include_str!("fixtures/print-unbind-collect.el")
        ),
        None,
        concat!(
            "((err (error \"multibyte\" \"xxx\" (1 2))) t)\n",
            "((err (error \"unibyte\" \"xxx\" (1 2))) t)\n",
            "((err (error \"describe-vector\" \"xxx\" (1 2))) t)\n",
            "((err (error \"help--describe-vector\" \"xxx\" (1 2))) t)\n"
        ),
    )];
    run_cases("print-unbind", &cases, true);
}

/// eval.c:probably_quit inhibits the collection while a quit is
/// processed.  Native code sets `quit-flag' and calls `string-match' with
/// no call entry between, so the matcher's own maybe_quit finds the quit
/// and the debugger is entered for it; the debugger frees the strings
/// allocated just before the subject, calls `garbage-collect' and
/// allocates again.  A collection there would move the subject's data
/// under the matcher, which goes on reading when the debugger returns.
#[test]
fn a_quit_processed_inside_a_string_match_collects_nothing() {
    let cases = [(
        "string-match-quit",
        include_str!("fixtures/thread-native-string-match-quit.el"),
        None,
        "(((0 61) (0 61) (0 61) (0 61) (0 61) (0 61) (0 61) (0 61)) 8)\n",
    )];
    run_cases("native-string-match-quit", &cases, true);
}

/// A collection in the windows where the collector reads what another
/// stack or an outer native call holds.  In the first case a Lisp thread
/// is parked in each way a thread parks (thread-yield, mutex-lock,
/// condition-wait, thread-join, sleep-for), in native code, in the
/// evaluator and in byte code, each holding a list and a string that
/// nothing else holds as the evaluated arguments of a pending call, and
/// the main thread collects, allocates and collects.  Native code's
/// arguments are found by the parked stack's scan and again among its
/// suspended native words; the evaluator's are words of the parked
/// machine stack and nothing else; byte code's are on the byte-code
/// stack.  In the second case three native calls are nested, an
/// interpreted and a byte-compiled function between them, and the
/// innermost collects; each then reads what its own frame holds and its
/// special binding.  The weak table's count there is compared as a
/// bound: how many keys of the rounds before are still in it depends on
/// the words those rounds left on the machine stack, in GNU Emacs too.
#[test]
fn collections_keep_what_parked_threads_and_outer_native_calls_hold() {
    let cases = [
        (
            "parked-kinds",
            include_str!("fixtures/thread-native-parked-kinds.el"),
            None,
            concat!(
                "((native interpreted byte-code) 15)\n",
                "(0 1 \"aaaaaaaaaaaaaaaaaaaa\" 0 waited)\n",
                "(1 2 \"bbbbbbbbbbbbbbbbbbbbb\" 1 waited)\n",
                "(2 3 \"cccccccccccccccccccccc\" 2 waited)\n",
                "(3 4 \"ddddddddddddddddddddddd\" 3 waited)\n",
                "(4 5 \"eeeeeeeeeeeeeeeeeeeeeeee\" 4 waited)\n",
                "(5 6 \"fffffffffffffffffffffffff\" 5 waited)\n",
                "(6 7 \"gggggggggggggggggggggggggg\" 6 waited)\n",
                "(7 8 \"hhhhhhhhhhhhhhhhhhhhhhhhhhh\" 7 waited)\n",
                "(8 9 \"iiiiiiiiiiiiiiiiiiiiiiiiiiii\" 8 waited)\n",
                "(9 10 \"jjjjjjjjjjjjjjjjjjjjjjjjjjjjj\" 9 waited)\n",
                "(10 11 \"kkkkkkkkkkkkkkkkkkkkkkkkkkkkkk\" 10 waited)\n",
                "(11 12 \"lllllllllllllllllllllllllllllll\" 11 waited)\n",
                "(12 13 \"mmmmmmmmmmmmmmmmmmmmmmmmmmmmmmmm\" 12 waited)\n",
                "(13 14 \"nnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnnn\" 13 waited)\n",
                "(14 15 \"oooooooooooooooooooooooooooooooooo\" 14 waited)\n",
            ),
        ),
        (
            "nested-collect",
            include_str!("fixtures/thread-native-nested-collect.el"),
            None,
            concat!(
                "(t t t top (",
                r#"((1 "ooooooooooooooooooooo") outer 1 (2 "mmmmmmmmmmmmmmmmmmmmmm" middle 2 "#,
                r#"(3 "iiiiiiiiiiiiiiiiiiiiiii" inner 3 t))) "#,
                r#"((1 "ooooooooooooooooooooo") outer 1 (2 "mmmmmmmmmmmmmmmmmmmmmm" middle 2 "#,
                r#"(3 "iiiiiiiiiiiiiiiiiiiiiii" inner 3 t))) "#,
                r#"((1 "ooooooooooooooooooooo") outer 1 (2 "mmmmmmmmmmmmmmmmmmmmmm" middle 2 "#,
                r#"(3 "iiiiiiiiiiiiiiiiiiiiiii" inner 3 t)))"#,
                "))\n"
            ),
        ),
    ];
    run_cases("native-collection-windows", &cases, true);
}

/// thread.h keeps a `stack_top' in each thread's struct thread_state:
/// alloc.c:flush_stack_call_func1 records the running thread's there,
/// and thread.c:post_acquire_global_lock's switch of `current_thread'
/// makes each collection read the collecting thread's own.  Here a
/// thread parks inside its own collection: the watcher of
/// `symbols-with-pos-enabled', which alloc.c:Fgarbage_collect unbinds as
/// its collection ends, yields, and the thread that runs next collects.
/// The main thread yields from a watcher of an unbinding after the body
/// signalled or returned (around `eval', `prin1' into a buffer and
/// `load'), from a watcher of `setq' and from an `unwind-protect'
/// cleanup run while a signal unwinds.  The controls yield at top level
/// with no watcher armed, to a collector that does not collect, and
/// from inside the main thread's own collection (post-gc-hook throws).
/// Once without and once with the collector's verifier on in each
/// editor's environment.
#[test]
fn each_thread_collects_from_its_own_stack_top() {
    let cases = [(
        "yield-collect",
        include_str!("fixtures/thread-yield-collect.el"),
        None,
        concat!(
            r#"E plain yield to collector, no watcher: ((val ("plain" "xxx" (1 2))) nil)"#,
            "\n",
            "F prin1 buffer, signal, unlet yields, collector does not collect: ",
            r#"((err error "print" "xxx" (1 2)) t)"#,
            "\n",
            r#"G gc post-gc-hook throws, unlet yields+collects: (("post-gc" "xxx" (1 2)) t)"#,
            "\n",
            "A round-C let, body signals, unlet yields+collects: ",
            r#"((err error "let" "xxx" (1 2)) t)"#,
            "\n",
            "A2 round-C let, value, unlet yields+collects: ",
            r#"((val ("let-val" "xxx" (1 2))) t)"#,
            "\n",
            "B prin1 buffer, unreadable fn signals, unlet yields+collects: ",
            r#"((err error "print" "xxx" (1 2)) t)"#,
            "\n",
            "C load source signals, unlet yields+collects: ",
            r#"((err error "load-src" "xxx" (1 2)) t)"#,
            "\n",
            "D setq watcher yields+collects, no exit in flight: ",
            r#"((val ("setq" "xxx" (1 2))) t)"#,
            "\n",
            "H round-C let, body ok, unwind-protect form yields+collects, then signal: ",
            r#"((err error "uwp" "xxx" (1 2)) t)"#,
            "\n",
            "joined\n"
        ),
    )];
    run_cases("thread-yield-collect", &cases, false);
    run_cases("thread-yield-collect-verify", &cases, true);
}

/// Each case's Lisp run by GNU Emacs and by Emaxx, each in a directory of
/// its own under one named PREFIX, with the standard output compared
/// with the case's expectation.  VERIFY sets `EMAXX_GC_VERIFY'.  The
/// standard input is empty, so a read of it ends at once.
fn run_cases(prefix: &str, cases: &[(&str, &str, Option<&str>, &str)], verify: bool) {
    let project = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let oracle = project.join("../emacs/src/emacs");
    let subject = PathBuf::from(env!("CARGO_BIN_EXE_emaxx"));
    let nonce = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("timestamp")
        .as_nanos();
    let work = std::env::temp_dir().join(format!("{prefix}-{}-{nonce}", std::process::id()));
    for &(name, program, observer, expected) in cases {
        let case = work.join(name);
        std::fs::create_dir_all(&case).expect("create contract directory");
        let source = case.join("contract.el");
        std::fs::write(&source, program).expect("write identical Lisp fixture");
        for (editor, binary) in [("gnu", &oracle), ("emaxx", &subject)] {
            let root = case.join(editor);
            let home = root.join("home");
            let temporary = root.join("tmp");
            for directory in [&home, &temporary] {
                std::fs::create_dir_all(directory).expect("create isolated editor directory");
            }
            let stdout = root.join("stdout.log");
            let stderr = root.join("stderr.log");
            let mut command = Command::new(binary);
            command.args(["-Q", "--batch", "-l"]).arg(&source);
            if let Some(observer) = observer {
                // Both editors observe GC after their loader frames unwind.
                command.args(["--eval", observer]);
            }
            command.env_clear();
            if verify {
                command.env("EMAXX_GC_VERIFY", "1");
            }
            let mut child = command
                .stdin(Stdio::null())
                .env(
                    "PATH",
                    std::env::var_os("PATH").expect("compiler toolchain PATH"),
                )
                .env("HOME", home)
                .env("TMPDIR", temporary)
                .env("LANG", "C")
                .env("LC_ALL", "C")
                .stdout(Stdio::from(
                    std::fs::File::create(&stdout).expect("stdout log"),
                ))
                .stderr(Stdio::from(
                    std::fs::File::create(&stderr).expect("stderr log"),
                ))
                .spawn()
                .expect("run real editor");
            let deadline = Instant::now() + Duration::from_secs(300);
            let status = loop {
                if let Some(status) = child.try_wait().expect("poll editor") {
                    break status;
                }
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!("{editor} {name} timed out; artifacts: {}", root.display());
                }
                std::thread::sleep(Duration::from_millis(20));
            };
            assert!(
                status.success(),
                "{editor} {name}: {status}\n{}",
                std::fs::read_to_string(&stderr).expect("read stderr")
            );
            assert_eq!(
                std::fs::read(&stdout).expect("read stdout"),
                expected.as_bytes(),
                "{editor} {name}; artifacts: {}",
                root.display()
            );
        }
    }
}
