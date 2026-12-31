use super::*;

#[test]
fn tls_reads_wait_for_the_event_loop_to_finish_negotiation() {
    use std::ffi::{c_int, c_void};

    #[derive(Default)]
    struct Transport {
        handshakes: usize,
        reads: usize,
    }
    unsafe extern "C" fn handshake(state: *mut c_void) -> c_int {
        // SAFETY: The session below borrows this Transport until it is dropped.
        unsafe { &mut *state.cast::<Transport>() }.handshakes += 1;
        0
    }
    unsafe extern "C" fn receive(state: *mut c_void, _: *mut c_void, _: usize) -> isize {
        // SAFETY: The session below borrows this Transport until it is dropped.
        unsafe { &mut *state.cast::<Transport>() }.reads += 1;
        -28 // GNUTLS_E_AGAIN: no application data has arrived.
    }
    unsafe extern "C" fn send(_: *mut c_void, _: *const c_void, length: usize) -> isize {
        length as isize
    }
    unsafe extern "C" fn deinit(_: *mut c_void) {}
    unsafe extern "C" fn bye(_: *mut c_void, _: c_int) -> c_int {
        0
    }
    unsafe extern "C" fn error_is_fatal(code: c_int) -> c_int {
        // gnutls_error_is_fatal: GNUTLS_E_AGAIN is not.
        c_int::from(code != -28)
    }
    unsafe extern "C" fn check_pending(_: *mut c_void) -> usize {
        0
    }
    unsafe extern "C" fn strerror(_: c_int) -> *const std::ffi::c_char {
        c"Resource temporarily unavailable, try again.".as_ptr()
    }
    unsafe extern "C" fn alert_get(_: *mut c_void) -> c_int {
        0
    }

    let mut transport = Transport::default();
    let mut session = ProcessGnuTlsSession::new(
        std::sync::Arc::new(()),
        std::ptr::from_mut(&mut transport).cast(),
        std::ptr::null_mut(),
        false,
        GnuTlsSessionApi {
            session_deinit: deinit,
            credential_deinit: deinit,
            record_recv: receive,
            record_send: send,
            record_check_pending: check_pending,
            handshake,
            bye,
            error_is_fatal,
            strerror,
            alert_get,
            alert_get_name: strerror,
        },
        false,
    );
    // gnutls.c:emacs_gnutls_read returns EAGAIN before GNUTLS_STAGE_READY.
    // Even a server ready to finish negotiation must not move the handshake
    // behind process.c's back when ordinary output polling asks for bytes.
    assert_eq!(session.receive(65_536).unwrap(), (Vec::new(), false));
    assert_eq!((transport.handshakes, transport.reads), (0, 0));
    assert_eq!(session.handshake_step(), (0, false));
    assert_eq!(session.receive(65_536).unwrap(), (Vec::new(), false));
    assert_eq!((transport.handshakes, transport.reads), (1, 1));
}

/// A weak-key `eq' table in the global variable NAME: what GNU's Lisp
/// observes of a cons it no longer reaches, the entry gone after a
/// collection.
fn weak_key_table(interp: &mut Interpreter, name: &str) -> Value {
    let table = crate::lisp::primitives::call(
        interp,
        "make-hash-table",
        &[
            Value::symbol(":test"),
            Value::symbol("eq"),
            Value::symbol(":weakness"),
            Value::symbol("key"),
        ],
        &mut Env::new(),
    )
    .expect("make-hash-table");
    interp.set_symbol_value_cell(name, table);
    table
}

fn table_count(interp: &mut Interpreter, table: Value) -> Value {
    crate::lisp::primitives::call(interp, "hash-table-count", &[table], &mut Env::new())
        .expect("hash-table-count")
}

#[test]
fn collection_frees_unreached_conses_and_expires_weak_slots() {
    // alloc.c's sweep: a chain no root reaches is returned to the free
    // list by `garbage-collect', a weak-key table's entry for one of its
    // cells is gone after, and a cell a root reaches survives.  The stack
    // is scanned conservatively, so the chain is built out of this frame
    // and the frames below clobbered before the collection.
    #[inline(never)]
    fn build_chain(interp: &mut Interpreter, table: Value) {
        let mut chain = Value::Nil;
        for index in 0..100_000 {
            chain = Value::cons(Value::float(index as f64), chain);
        }
        crate::lisp::primitives::call(
            interp,
            "puthash",
            &[chain, Value::T, table],
            &mut Env::new(),
        )
        .expect("puthash");
    }
    let mut interp = Interpreter::new();
    let mut env = Env::new();
    let kept = Value::cons(Value::Integer(37), Value::Nil);
    interp.set_symbol_value_cell("emaxx-gc-test-kept", kept);
    let table = weak_key_table(&mut interp, "emaxx-gc-test-weak");
    let before = crate::lisp::types::census_live_conses();
    let floats_before = crate::lisp::types::census_live_floats();
    build_chain(&mut interp, table);
    assert!(crate::lisp::types::census_live_conses() >= before + 100_000);
    assert!(crate::lisp::types::census_live_floats() >= floats_before + 100_000);
    crate::lisp::alloc::clobber_stack();
    crate::lisp::primitives::call(&mut interp, "garbage-collect", &[], &mut env).expect("collect");
    assert_eq!(
        table_count(&mut interp, table),
        Value::Integer(0),
        "the unreached chain is swept"
    );
    assert!(
        crate::lisp::types::census_live_conses() < before + 10_000,
        "the sweep returned the chain to the free list"
    );
    assert!(
        crate::lisp::types::census_live_floats() < floats_before + 10_000,
        "the sweep returned the chain's floats to the float free list"
    );
    assert!(matches!(
        interp.symbol_value("emaxx-gc-test-kept").map(|v| v.kind()),
        Some(Kind::Cons(_))
    ));
    assert!(matches!(
        kept.car().expect("kept cell").kind(),
        Kind::Integer(37)
    ));
}

#[test]
fn a_swept_cell_taken_again_answers_no_earlier_weak_reference() {
    // The allocation that takes a swept cell's slot next is not the one a
    // weak-key table held: the table's entry went with the swept cell, and
    // the new cell at its address is no key of it until it is put there.
    // The doomed cells are interleaved with kept ones in new blocks, so
    // that their blocks stay (a block the sweep finds all free goes back
    // to the allocator) and the free list hands their slots out again;
    // the stack is scanned conservatively, so the doomed chain is built
    // out of this frame, its address kept hidden.
    #[inline(never)]
    fn build_chains(interp: &mut Interpreter, table: Value) -> usize {
        // The free list drained first, the chains take fresh cells of new
        // blocks, each doomed cell beside a kept one.
        let mut drain = Value::Nil;
        for _ in 0..=crate::lisp::alloc::free_conses() {
            drain = Value::cons(Value::Nil, drain);
        }
        assert!(drain.is_cons());
        let mut kept = Value::Nil;
        let mut doomed = Value::Nil;
        for index in 0..20_000 {
            kept = Value::cons(Value::Integer(index), kept);
            doomed = Value::cons(Value::Integer(index), doomed);
        }
        interp.set_symbol_value_cell("emaxx-gc-test-interleaved", kept);
        crate::lisp::primitives::call(
            interp,
            "puthash",
            &[doomed, Value::T, table],
            &mut Env::new(),
        )
        .expect("puthash");
        let Kind::Cons(cell) = doomed.kind() else {
            unreachable!("constructed cons");
        };
        (cell.as_ptr() as usize) ^ HIDE
    }
    const HIDE: usize = 0x5555_5555_5555_5555;
    let mut interp = Interpreter::new();
    let mut env = Env::new();
    let table = weak_key_table(&mut interp, "emaxx-gc-test-reused");
    let hidden = build_chains(&mut interp, table);
    crate::lisp::alloc::clobber_stack();
    crate::lisp::primitives::call(&mut interp, "garbage-collect", &[], &mut env).expect("collect");
    assert_eq!(
        table_count(&mut interp, table),
        Value::Integer(0),
        "the doomed chain is swept"
    );
    // The collection's own value is consed after the sweep, from the head
    // of the free list, which may be the swept cell already; otherwise
    // Fcons takes the free list before a new block, so the slot comes
    // back within as many allocations as there are free cells.
    let address = hidden ^ HIDE;
    let mut fresh = Value::Nil;
    for _ in 0..=crate::lisp::alloc::free_conses() {
        if crate::lisp::alloc::cons_allocated_at(address) {
            break;
        }
        fresh = Value::cons(Value::Nil, fresh);
    }
    assert!(
        crate::lisp::alloc::cons_allocated_at(address),
        "the free list hands the swept slot out again"
    );
    // SAFETY: an allocated cell starts at ADDRESS, kept until the test ends.
    let cell = Value::Cons(unsafe { crate::lisp::alloc::ConsRef::from_raw(address as *const _) });
    let lookup = |interp: &mut Interpreter, key: Value| {
        crate::lisp::primitives::call(interp, "gethash", &[key, table], &mut Env::new())
            .expect("gethash")
    };
    assert!(
        lookup(&mut interp, cell).is_nil(),
        "the slot's new cell is not the one the weak table held"
    );
    assert_eq!(table_count(&mut interp, table), Value::Integer(0));
    crate::lisp::primitives::call(&mut interp, "puthash", &[cell, Value::T, table], &mut env)
        .expect("puthash");
    assert_eq!(lookup(&mut interp, cell), Value::T, "and answers its own");
    assert!(fresh.is_nil() || fresh.is_cons());
}

#[test]
fn eval_atoms() {
    assert_eq!(eval_str_bare("42"), Value::Integer(42));
    assert_eq!(
        eval_str_bare("\"hello\""),
        Value::String(SharedText::from_host_str("hello"))
    );
    assert_eq!(eval_str_bare("nil"), Value::Nil);
    assert_eq!(eval_str_bare("t"), Value::T);
}

#[test]
fn native_printer_obeys_gnu_print_symbols_bare_contract() {
    // GNU 30.2 src/print.c handles PVEC_SYMBOL_WITH_POS directly and exposes
    // `print-symbols-bare' as a dynamically scoped DEFVAR_BOOL.
    assert_eq!(
        eval_str_bare(
            r#"(let ((positioned (read-positioning-symbols "sample")))
                  (list (format "%s" positioned)
                        (format "%S" positioned)
                        (let ((print-symbols-bare t))
                          (list (format "%s" positioned)
                                (format "%S" positioned)))
                        (boundp 'print-symbols-bare)
                        print-symbols-bare
                        (special-variable-p 'print-symbols-bare)))"#,
        ),
        Value::list([
            Value::String(SharedText::from_host_str("#<symbol sample at 0>")),
            Value::String(SharedText::from_host_str("#<symbol sample at 0>")),
            Value::list([
                Value::String(SharedText::from_host_str("sample")),
                Value::String(SharedText::from_host_str("sample")),
            ]),
            Value::T,
            Value::Nil,
            Value::T,
        ])
    );
}

#[test]
fn assq_and_rassq_obey_gnu_eq_for_positioned_symbols() {
    // GNU 30.2 fns.c defines both searches in terms of lisp.h's EQ.
    assert_eq!(
        eval_str_bare(
            r#"(let ((positioned (read-positioning-symbols "sample")))
                  (list (let ((symbols-with-pos-enabled nil))
                          (assq positioned '((sample . found))))
                        (let ((symbols-with-pos-enabled t))
                          (assq positioned '((sample . found))))
                        (let ((symbols-with-pos-enabled nil))
                          (rassq positioned '((found . sample))))
                        (let ((symbols-with-pos-enabled t))
                          (rassq positioned '((found . sample))))))"#,
        ),
        Value::list([
            Value::Nil,
            Value::cons(
                Value::Symbol("sample".into()),
                Value::Symbol("found".into())
            ),
            Value::Nil,
            Value::cons(
                Value::Symbol("found".into()),
                Value::Symbol("sample".into())
            ),
        ])
    );
}

#[test]
fn structural_equality_and_searches_unwrap_positioned_symbols_only_while_enabled() {
    // GNU 30.2 fns.c's recursive `equal' walk and the searches built on it
    // see the underlying symbol while the byte compiler dynamically enables
    // source positions.  Generated package code relies on this for keyword
    // membership tests during macro expansion.
    assert_eq!(
        eval_str_bare(
            r#"(let ((positioned (position-symbol :line 1)))
                  (list
                   (let ((symbols-with-pos-enabled nil))
                     (list (equal positioned :line)
                           (equal (list positioned) '(:line))
                           (member positioned '(:line))
                           (assoc positioned '((:line . found)))
                           (rassoc positioned '((found . :line)))
                           (member (list positioned) '((:line)))
                           (equal (vector positioned) [:line])))
                   (let ((symbols-with-pos-enabled t))
                     (list (equal positioned :line)
                           (equal (list positioned) '(:line))
                           (if (member positioned '(:line)) t nil)
                           (if (assoc positioned '((:line . found))) t nil)
                           (if (rassoc positioned '((found . :line))) t nil)
                           (if (member (list positioned) '((:line))) t nil)
                           (equal (vector positioned) [:line])))))"#,
        ),
        Value::list([
            Value::list([
                Value::Nil,
                Value::Nil,
                Value::Nil,
                Value::Nil,
                Value::Nil,
                Value::Nil,
                Value::Nil,
            ]),
            Value::list([
                Value::T,
                Value::T,
                Value::T,
                Value::T,
                Value::T,
                Value::T,
                Value::T,
            ]),
        ])
    );
}

#[test]
fn feature_primitives_accept_positioned_symbols_while_enabled() {
    // GNU 30.2 fns.c implements all three entry points with CHECK_SYMBOL;
    // XSYMBOL then addresses the positioned object's underlying symbol.
    assert_eq!(
        eval_str_bare(
            r#"(let* ((symbols-with-pos-enabled t)
                       (feature (read-positioning-symbols
                                 "emaxx-positioned-feature-probe")))
                  (list (symbol-with-pos-p feature)
                        (eq (provide feature) feature)
                        (featurep feature)
                        (eq (require feature) feature)))"#,
        ),
        Value::list([Value::T, Value::T, Value::T, Value::T])
    );
}

#[test]
fn read_positioning_symbols_interns_its_wrapped_symbols() {
    // GNU 30.2 lread.c:read0 interns the symbol before constructing its
    // symbol-with-position wrapper.  The wrapper must not hide that obarray
    // side effect from `intern-soft'.
    assert_eq!(
        eval_str_bare(
            r#"(progn
                  (unintern "read-position-intern-probe")
                  (read-positioning-symbols "read-position-intern-probe")
                  (intern-soft "read-position-intern-probe"))"#,
        ),
        Value::Symbol("read-position-intern-probe".into())
    );
}

#[test]
fn read_positioning_symbols_positions_expanded_and_shorthand_exempt_symbols() {
    // GNU 30.2 lread.c expands a shorthand before constructing the position
    // wrapper, while `#_' suppresses expansion and locates the raw symbol
    // after the two-character reader prefix.
    assert_eq!(
        eval_str_bare(
            r##"(let ((read-symbol-shorthands '(("s-" . "long-"))))
                   (list
                    (format "%S"
                            (read-positioning-symbols
                             "(defun s-target () 42)"))
                    (format "%S" (read-positioning-symbols "#_s-raw"))))"##,
        ),
        Value::list([
            Value::String(SharedText::from_host_str(
                "(#<symbol defun at 1> #<symbol long-target at 7> nil 42)"
            )),
            Value::String(SharedText::from_host_str("#<symbol s-raw at 2>")),
        ])
    );
}

#[test]
fn read_positioning_symbols_materializes_hash_literals_before_macroexpansion() {
    // bytecomp.el reads source with positions enabled.  GNU returns the real
    // identity-bearing hash table, keeps its payload symbols bare, and still
    // locates an ordinary source symbol after that opaque literal.
    assert_eq!(
        eval_str_bare(
            r#"(let* ((form (read-positioning-symbols
                            "(#s(hash-table data (foo bar)) tail)"))
                       (table (car form))
                       (tail (car (cdr form)))
                       entry)
                  (maphash (function
                            (lambda (key value)
                              (setq entry
                                    (list (symbol-with-pos-p key)
                                          (symbol-with-pos-p value)
                                          key value))))
                           table)
                  (list (hash-table-p table)
                        entry
                        (symbol-with-pos-p tail)
                        (format "%S" tail)))"#,
        ),
        Value::list([
            Value::T,
            Value::list([
                Value::Nil,
                Value::Nil,
                Value::Symbol("foo".into()),
                Value::Symbol("bar".into()),
            ]),
            Value::T,
            Value::String(SharedText::from_host_str("#<symbol tail at 31>")),
        ])
    );
}

#[test]
fn gnu_early_lisp_test_runtime_executes_the_upstream_defun_owner() {
    let value = eval_str_with_gnu_early_lisp(
        "(progn
           (defun early-owner-probe (value) (* value 2))
           (list (macrop 'defun)
                 (early-owner-probe 21)
                 (catch 'found
                   (mapc (lambda (entry)
                           (when (member '(defun . defun) entry)
                             (throw 'found (car entry))))
                         load-history))))",
    );
    let items = value.to_vec().expect("early-owner probe list");
    assert_eq!(items[0], Value::T);
    assert_eq!(items[1], Value::Integer(42));
    // The dumped image records the preloaded files the way loadup.el
    // loaded them, relative to the Lisp directory; startup.el's
    // normal-top-level is what later converts them to absolute names
    // ("Convert preloaded file names in load-history to absolute"), and
    // this fixture stops before startup.
    let owner = primitives::string_text(&items[2]).expect("defun source file");
    assert!(
        owner == "emacs-lisp/byte-run.el" || owner == "emacs-lisp/byte-run.elc",
        "unexpected defun owner: {owner}"
    );
}

#[test]
fn unmatched_throw_signals_no_catch_but_outer_catches_still_receive_throws() {
    assert_eq!(
        eval_str(
            r#"(list
                 (condition-case err
                     (throw 'missing 7)
                   (no-catch err))
                 (catch 'outer
                   (condition-case err
                       (throw 'outer 9)
                     (no-catch (list 'wrong err))))
                 (condition-case err
                     (let ((caught (copy-sequence "tag"))
                           (thrown (copy-sequence "tag")))
                       (catch caught (throw thrown 11)))
                   (no-catch (car err))))"#,
        ),
        Value::list([
            Value::list([
                Value::Symbol("no-catch".into()),
                Value::Symbol("missing".into()),
                Value::Integer(7),
            ]),
            Value::Integer(9),
            Value::Symbol("no-catch".into()),
        ])
    );
}

#[test]
fn unwind_protect_cleanup_nonlocal_exit_supersedes_the_protected_result() {
    assert_eq!(
        eval_str(
            r#"(let (cleaned log)
                 (list
                  (catch 'done
                    (unwind-protect 'protected
                      (throw 'done 'cleanup)))
                  (condition-case err
                      (unwind-protect (error "protected")
                        (error "cleanup"))
                    (error (cadr err)))
                  (catch 'done
                    (unwind-protect 'protected
                      (push 'first log)
                      (throw 'done (nreverse log))
                      (push 'late log)))
                  (catch 'done
                    (unwind-protect (throw 'done 'protected)
                      (setq cleaned t)))
                  cleaned))"#,
        ),
        Value::list([
            Value::Symbol("cleanup".into()),
            Value::String(SharedText::from_host_str("cleanup")),
            Value::list([Value::Symbol("first".into())]),
            Value::Symbol("protected".into()),
            Value::T,
        ])
    );
}

#[test]
fn subprocess_exit_is_event_driven_and_notifies_newest_process_first_once() {
    run_with_large_stack(|| {
        assert_eq!(
            eval_str_with_upstream_batch(
                r#"(let* ((shell (executable-find "sh"))
                         ;; The child waits for its input's end, so that it
                         ;; is still live when first asked, however soon a
                         ;; loaded machine would otherwise see it exit.
                         (command
                          (list shell "-c" "printf err >&2; read line; true"))
                         (events nil)
                         (stderr
                          (make-pipe-process
                           :name "event-order-stderr"
                           :sentinel
                           (lambda (_process _event)
                             (setq events (append events '(stderr))))))
                         (child
                          (make-process
                           :name "event-order-primary"
                           :command command
                           :connection-type 'pipe
                           :stderr stderr
                           :sentinel
                           (lambda (_process _event)
                             (setq events (append events '(primary))))))
                         (initially-live (process-live-p child))
                         (pid (process-id child)))
                    (process-send-eof child)
                    (while (process-live-p child)
                      (sit-for 0.01))
                    ;; A second pump must not repeat either terminal event.
                    (sit-for 0.01)
                    (list initially-live
                          (and (integerp pid) (> pid 0)
                               (= (process-id child) pid))
                          (null (get-process "event-order-primary"))
                          events
                          (process-exit-status child)
                          (process-live-p child)
                          (equal (process-command child) command)))"#,
            ),
            Value::list([
                // GNU subr.el's `process-live-p' returns this `memq' tail.
                Value::list([
                    Value::Symbol("run".into()),
                    Value::Symbol("open".into()),
                    Value::Symbol("listen".into()),
                    Value::Symbol("connect".into()),
                    Value::Symbol("stop".into()),
                ]),
                Value::T,
                Value::T,
                Value::list([
                    Value::Symbol("primary".into()),
                    Value::Symbol("stderr".into()),
                ]),
                Value::Integer(0),
                Value::Nil,
                Value::T,
            ])
        );
    });
}

#[test]
fn process_waits_end_on_output_and_on_a_child_signal_before_their_timeout() {
    // process.c:wait_reading_process_output selects on the processes'
    // channels and the child signal pipe: a wait for a process's output
    // ends when output comes, and when the process stops running, as a
    // child on a pty does when it exits (Emacs keeps the slave open, so no
    // hangup reaches the master; the child's SIGCHLD ends the select).
    // Each wait below may last five seconds; the whole exchange must not.
    run_with_large_stack(|| {
        let _permit = crate::test_support::acquire_host_test_permit();
        let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
        let start = std::time::Instant::now();
        eval_str_with(
            &mut interp,
            r#"(setq emaxx-wait-exit
                     (make-process :name "wait-exit"
                                   :command (list (executable-find "sh") "-c" "sleep 0.2")
                                   :connection-type 'pty :noquery t))"#,
        );
        eval_str_with(&mut interp, "(accept-process-output emaxx-wait-exit 5)");
        assert!(
            start.elapsed() < std::time::Duration::from_secs(4),
            "the wait for a pty child's exit lasted until its timeout"
        );
        assert_eq!(
            eval_str_with(&mut interp, "(process-live-p emaxx-wait-exit)"),
            Value::Nil
        );
        let start = std::time::Instant::now();
        eval_str_with(
            &mut interp,
            r#"(setq emaxx-wait-output nil
                     emaxx-wait-talker
                     (make-process :name "wait-output"
                                   :command (list (executable-find "sh") "-c"
                                                  "sleep 0.2; printf x; sleep 30")
                                   :connection-type 'pipe :noquery t
                                   :filter (lambda (_process string)
                                             (setq emaxx-wait-output string))))"#,
        );
        assert_eq!(
            eval_str_with(&mut interp, "(accept-process-output emaxx-wait-talker 5)"),
            Value::T
        );
        assert!(
            start.elapsed() < std::time::Duration::from_secs(4),
            "the wait for a child's output lasted until its timeout"
        );
        assert_eq!(
            eval_str_with(
                &mut interp,
                "(prog1 emaxx-wait-output (delete-process emaxx-wait-talker))"
            ),
            Value::string("x")
        );
    });
}

#[test]
fn a_pipe_child_without_stderr_writes_its_errors_into_its_output_pipe() {
    // callproc.c:emacs_spawn: with no :stderr the child's standard error is
    // its standard output (std_err < 0), one pipe, so the filter sees the
    // two streams in the order the child wrote them.
    run_with_large_stack(|| {
        assert_eq!(
            eval_str_with_upstream_batch(
                r#"(let* ((out "")
                         (process
                          (make-process
                           :name "shared-output"
                           :command (list (executable-find "sh") "-c"
                                          "printf a; printf b >&2; printf c")
                           :connection-type 'pipe :noquery t
                           :filter (lambda (_process string)
                                     (setq out (concat out string))))))
                    (while (accept-process-output process))
                    (list out (process-exit-status process)
                          (process-tty-name process 'stderr)))"#,
            ),
            Value::list([Value::string("abc"), Value::Integer(0), Value::Nil])
        );
    });
}

#[test]
fn process_tty_name_keeps_the_terminal_and_its_streams_after_the_exit() {
    // process.c:Fprocess_tty_name reads p->tty_name, p->pty_in and
    // p->pty_out, which outlive the child: an exited process still names
    // the terminal of each stream that used one.
    run_with_large_stack(|| {
        let printed = eval_str_with_upstream_batch(
            r#"(prin1-to-string
                 (mapcar (lambda (type)
                           (let ((p (make-process :name "t" :command '("true")
                                                  :connection-type type :noquery t)))
                             (while (accept-process-output p))
                             (list type (process-status p)
                                   (mapcar (lambda (stream)
                                             (stringp (process-tty-name p stream)))
                                           '(nil stdin stdout stderr))
                                   (condition-case e (process-tty-name p 'other)
                                     (error e)))))
                         '(pty pipe (pipe . pty) (pty . pipe))))"#,
        );
        assert_eq!(
            crate::lisp::primitives::string_like(&printed)
                .expect("printed")
                .text,
            "((pty exit (t t t t) (error \"Unknown stream\" other)) \
             (pipe exit (nil nil nil nil) (error \"Unknown stream\" other)) \
             ((pipe . pty) exit (t nil t t) (error \"Unknown stream\" other)) \
             ((pty . pipe) exit (t t nil nil) (error \"Unknown stream\" other)))"
        );
    });
}

#[test]
fn make_process_stderr_buffer_creates_the_linked_gnu_pipe_process() {
    run_with_large_stack(|| {
        assert_eq!(
            eval_str_with_upstream_batch(
                r#"(let* ((shell (executable-find "sh"))
                         (name-holder
                          (make-pipe-process
                           :name "stderr-buffer-parent"
                           :noquery t))
                         (stderr-buffer (generate-new-buffer "*stderr-buffer-target*"))
                         (before (process-list))
                         (parent
                          (make-process
                           :name "stderr-buffer-parent"
                           :command
                           (list shell "-c" "cat >/dev/null; printf err >&2")
                           :connection-type 'pipe
                           :stderr stderr-buffer
                           :noquery t))
                         (created
                          (seq-filter (lambda (process) (not (memq process before)))
                                      (process-list)))
                         (snapshot
                          (mapcar
                           (lambda (process)
                             (list (process-name process)
                                   (eq process parent)
                                   (let ((buffer (process-buffer process)))
                                     (and buffer (buffer-name buffer)))
                                   (process-status process)
                                   (process-query-on-exit-flag process)
                                   (let ((command (process-command process)))
                                     (and command
                                          (cons (file-name-nondirectory (car command))
                                                (cdr command))))))
                           created)))
                    (process-send-eof parent)
                    (while (process-live-p parent)
                      (accept-process-output parent 0.1))
                    (accept-process-output nil 0.1)
                    (list snapshot
                          (with-current-buffer stderr-buffer
                            (buffer-string))))"#,
            ),
            Value::list([
                Value::list([
                    Value::list([
                        Value::String(SharedText::from_host_str("stderr-buffer-parent<1>")),
                        Value::T,
                        Value::Nil,
                        Value::Symbol("run".into()),
                        Value::Nil,
                        Value::list([
                            Value::String(SharedText::from_host_str("sh")),
                            Value::String(SharedText::from_host_str("-c")),
                            Value::String(SharedText::from_host_str(
                                "cat >/dev/null; printf err >&2"
                            )),
                        ]),
                    ]),
                    Value::list([
                        Value::String(SharedText::from_host_str("stderr-buffer-parent stderr")),
                        Value::Nil,
                        Value::String(SharedText::from_host_str("*stderr-buffer-target*")),
                        Value::Symbol("open".into()),
                        Value::Nil,
                        Value::Nil,
                    ]),
                ]),
                Value::String(SharedText::from_host_str(
                    "err\nProcess stderr-buffer-parent stderr finished\n"
                ),),
            ])
        );
    });
}

#[test]
fn accept_process_output_drains_the_gnu_post_delivery_readiness_window() {
    run_with_large_stack(|| {
        assert_eq!(
            eval_str_with_upstream_batch(
                r#"(let* ((stdout-buffer (generate-new-buffer "*readiness-stdout*"))
                         (stderr-buffer (generate-new-buffer "*readiness-stderr*"))
                         (shell (executable-find "sh"))
                         (process
                          (make-process
                           :name "readiness-window"
                           :command
                           (list shell "-c"
                                 "printf early >&2; IFS= read -r line; printf late")
                           :buffer stdout-buffer
                           :stderr stderr-buffer
                           :connection-type 'pipe
                           :sentinel #'ignore
                           :noquery t)))
                    (let ((stderr-process (get-buffer-process stderr-buffer)))
                      (set-process-sentinel stderr-process #'ignore)
                      (set-process-filter
                       stderr-process
                       (lambda (stderr text)
                         (with-current-buffer (process-buffer stderr)
                           (goto-char (point-max))
                           (insert text))
                         ;; A zero-delay continuation releases stdout only
                         ;; after the first descriptor was delivered.  A
                         ;; caller that returns on that first delivery misses
                         ;; it; GNU's readiness window pumps it on the next
                         ;; cycle without a scheduler-sensitive sleep.
                         (run-at-time
                          0 nil
                          (lambda () (process-send-string process "go\n"))))))
                    (accept-process-output nil 1)
                    (list (with-current-buffer stdout-buffer (buffer-string))
                          (with-current-buffer stderr-buffer (buffer-string))))"#,
            ),
            Value::list([
                Value::String(SharedText::from_host_str("late")),
                Value::String(SharedText::from_host_str("early")),
            ])
        );
    });
}

#[test]
fn process_send_eof_keeps_linked_stderr_separate_from_stdout() {
    run_with_large_stack(|| {
        assert_eq!(
            // `executable-find' is GNU Elisp owned by preloaded files.el;
            // process creation and I/O remain native primitives beneath it.
            eval_str_with_upstream_batch(
                r#"(let* ((shell (executable-find "sh"))
                         (stdout "")
                         (stderr-output "")
                         (stderr
                          (make-pipe-process
                           :name "send-eof-stderr"
                           :filter
                           (lambda (_process text)
                             (setq stderr-output
                                   (concat stderr-output text)))))
                         (child
                          (make-process
                           :name "send-eof-primary"
                           :command
                           (list shell "-c"
                                 "input=$(cat); printf 'out:%s' \"$input\"; printf err >&2")
                           :connection-type 'pipe
                           :stderr stderr
                           :filter
                           (lambda (_process text)
                             (setq stdout (concat stdout text))))))
                    (process-send-string child "value")
                    (process-send-eof child)
                    (while (process-live-p child)
                      (accept-process-output child 0.1))
                    ;; A wait on CHILD that finds it ended reads CHILD alone
                    ;; and returns, in GNU as here, so the `:stderr' pipe
                    ;; process is read until it has nothing more.
                    (while (accept-process-output stderr 0.1))
                    (list stdout stderr-output))"#,
            ),
            Value::list([
                Value::String(SharedText::from_host_str("out:value")),
                Value::String(SharedText::from_host_str("err")),
            ])
        );
    });
}

#[test]
fn with_demoted_errors_returns_nil_after_catching_errors() {
    run_with_large_stack(|| {
        assert_eq!(
            eval_str_with_upstream_batch("(with-demoted-errors \"%S\" (error \"boom\"))"),
            Value::Nil
        );
    });
}

#[test]
fn prin1_writes_to_buffer_streams() {
    assert_eq!(
        eval_str(
            "(with-temp-buffer \
                   (prin1 '(alpha \"beta\") (current-buffer)) \
                   (buffer-string))"
        ),
        Value::String(SharedText::from_host_str("(alpha \"beta\")"))
    );
}

#[test]
fn read_accepts_buffer_and_marker_streams() {
    assert_eq!(
        eval_str(
            "(with-temp-buffer \
                   (insert \"(1 2)\") \
                   (goto-char 1) \
                   (list (read (current-buffer)) (point) (read (point-min-marker))))"
        ),
        Value::list([
            Value::list([Value::Integer(1), Value::Integer(2)]),
            Value::Integer(6),
            Value::list([Value::Integer(1), Value::Integer(2)]),
        ])
    );
}

#[test]
fn read_advances_buffer_and_marker_streams_across_trailing_comments_at_eof() {
    assert_eq!(
        eval_str(
            "(with-temp-buffer
               (insert \"(one)\\n;; trailing comment\")
               (goto-char (point-min))
               (let* ((marker (point-min-marker))
                      (buffer-first (read (current-buffer)))
                      (buffer-eof
                       (condition-case nil
                           (read (current-buffer))
                         (end-of-file (list 'end-of-file (point)))))
                      (marker-first (read marker))
                      (marker-eof
                       (condition-case nil
                           (read marker)
                         (end-of-file
                          (list 'end-of-file (marker-position marker))))))
                 (list buffer-first buffer-eof (point)
                       marker-first marker-eof (marker-position marker)
                       (point-max))))"
        ),
        Value::list([
            Value::list([Value::symbol("one")]),
            Value::list([Value::symbol("end-of-file"), Value::Integer(26)]),
            Value::Integer(26),
            Value::list([Value::symbol("one")]),
            Value::list([Value::symbol("end-of-file"), Value::Integer(26)]),
            Value::Integer(26),
            Value::Integer(26),
        ])
    );
}

#[test]
fn runtime_read_returns_raw_backquote_symbols_and_accepts_dot_comma() {
    assert_eq!(
        eval_str(
            "(let* ((value (car (read-from-string \"`(t .,t)\")))
                    (body (car (cdr value))))
               (and (eq (car value) (intern \"`\"))
                    (eq (car body) t)
                    (eq (car (cdr body)) (intern \",\"))
                    (eq (car (cdr (cdr body))) t)
                    (null (cdr (cdr (cdr body))))))"
        ),
        Value::T
    );
}

#[test]
fn defalias_replaces_an_existing_function_cell() {
    assert_eq!(
        eval_str_bare(
            "(progn
               (defalias 'sample-redefined-function
                 (function (lambda () 'first)))
               (defalias 'sample-redefined-function
                 (function (lambda () 'second)))
               (sample-redefined-function))"
        ),
        Value::symbol("second")
    );
}

#[test]
fn md5_accepts_buffer_sources_and_coding_symbols() {
    assert_eq!(
        eval_str_with_upstream_batch(
            "(with-temp-buffer \
                   (insert \"abc\") \
                   (md5 (current-buffer) nil nil 'utf-8-emacs-unix))"
        ),
        Value::String(SharedText::from_host_str(
            "900150983cd24fb0d6963f7d28e17f72"
        ))
    );
}

#[test]
fn intern_soft_accepts_symbol_arguments() {
    assert_eq!(
        eval_str(
            "(let* ((private (obarray-make))\
                    (private-symbol (intern \"private-symbol\" private))\
                    (sample-symbol (intern \"sample-symbol\")))\
               (list (intern-soft nil)\
                     (intern-soft t)\
                     (intern-soft sample-symbol)\
                     (intern-soft (make-symbol \"sample-symbol\"))\
                     (intern-soft nil private)\
                     (intern-soft t private)\
                     (eq private-symbol (intern-soft private-symbol private))\
                     (null (intern-soft sample-symbol private))))"
        ),
        Value::list([
            Value::Nil,
            Value::T,
            Value::Symbol("sample-symbol".into()),
            Value::Nil,
            Value::Nil,
            Value::Nil,
            Value::T,
            Value::T,
        ])
    );
}

#[test]
fn intern_preserves_canonical_nil_and_t_values() {
    assert_eq!(
        eval_str(
            "(list (intern \"nil\") (intern \"t\") (intern-soft \"nil\") (intern-soft \"t\"))"
        ),
        Value::list([Value::Nil, Value::T, Value::Nil, Value::T])
    );
}

#[test]
fn runtime_readers_honor_dynamic_symbol_shorthands_and_escapes() {
    assert_eq!(
        eval_str(
            r##"(let ((read-symbol-shorthands '(("s-" . "long-")
                                                ("-" . "fooey-"))))
                 (list
                  (car (read-from-string "s-name"))
                  (with-temp-buffer
                    (insert "s-buffer")
                    (goto-char (point-min))
                    (read (current-buffer)))
                  (car (read-from-string "(/= (-name))"))
                  (car (read-from-string "#_s-raw"))))"##,
        ),
        Value::list([
            Value::Symbol("long-name".into()),
            Value::Symbol("long-buffer".into()),
            Value::list([
                Value::Symbol("/=".into()),
                Value::list([Value::Symbol("fooey-name".into())]),
            ]),
            Value::Symbol("s-raw".into()),
        ])
    );
}

#[test]
fn standard_obarray_unintern_detaches_membership_until_reinterned() {
    assert_eq!(
        eval_str(
            r#"(progn
                 (defun emaxx-standard-unintern-target () 42)
                 (let ((symbol 'emaxx-standard-unintern-target))
                   (list (unintern symbol)
                         (intern-soft symbol)
                         (fboundp symbol)
                         (unintern "emaxx-standard-unintern-missing")
                         (progn
                           (intern "emaxx-standard-unintern-target")
                           (intern-soft "emaxx-standard-unintern-target")))))"#,
        ),
        Value::list([
            Value::T,
            Value::Nil,
            Value::T,
            Value::Nil,
            Value::Symbol("emaxx-standard-unintern-target".into()),
        ])
    );
}

#[test]
fn handler_bind_errors_skip_inner_condition_case() {
    let mut interp = gnu_early_lisp_interpreter();
    let mut env = crate::lisp::types::Env::new();
    let forms = Reader::new(
        r#"
            (condition-case nil
                (handler-bind
                    ((error (lambda (_err)
                              (signal 'wrong-type-argument nil))))
                  (list 'result
                        (condition-case nil
                            (user-error "hello")
                          (wrong-type-argument 'inner-handler))))
              (wrong-type-argument 'wrong-type-argument))
            "#,
    )
    .read_all()
    .unwrap();
    let result = interp.eval(&forms[0], &mut env).unwrap();
    assert_eq!(result, Value::Symbol("wrong-type-argument".into()));
}

#[test]
fn full_handler_bind_regression_sequence() {
    let mut interp = gnu_early_lisp_interpreter();
    let mut env = crate::lisp::types::Env::new();
    let forms = Reader::new(
        r#"
            (progn
              (equal (catch 'tag
                       (handler-bind ((error (lambda (_err) (throw 'tag 'wow))))
                         'noerror))
                     'noerror)
              (equal (catch 'tag
                       (handler-bind ((error (lambda (_err) (throw 'tag 'err))))
                         (list 'inner-catch
                               (catch 'tag
                                 (user-error "hello")))))
                     '(inner-catch err))
              (condition-case nil
                  (handler-bind
                      ((error (lambda (_err)
                                (signal 'wrong-type-argument nil))))
                    (list 'result
                          (condition-case nil
                              (user-error "hello")
                            (wrong-type-argument 'inner-handler))))
                (wrong-type-argument 'wrong-type-argument)))
            "#,
    )
    .read_all()
    .unwrap();
    let result = interp.eval(&forms[0], &mut env).unwrap();
    assert_eq!(result, Value::Symbol("wrong-type-argument".into()));
}

#[test]
fn handler_bind_preserves_error_object_identity_for_condition_case() {
    let mut interp = gnu_early_lisp_interpreter();
    let mut env = crate::lisp::types::Env::new();
    let forms = Reader::new(
        r#"
            (let* (inner-error
                   (outer-error
                    (condition-case err
                        (handler-bind ((error (lambda (err) (setq inner-error err))))
                          (car 1))
                      (error err))))
              (eq inner-error outer-error))
            "#,
    )
    .read_all()
    .unwrap();
    let result = interp.eval(&forms[0], &mut env).unwrap();
    assert_eq!(result, Value::T);
}

#[test]
fn handler_bind_runs_for_a_second_signal_after_its_inner_condition_case_exits() {
    // Each signal's handler search is kept while it unwinds; the second
    // signal of the same condition under the same handlers, the inner
    // `condition-case' gone, reaches the `handler-bind'.
    let mut interp = gnu_early_lisp_interpreter();
    let mut env = crate::lisp::types::Env::new();
    let forms = Reader::new(
        r#"
            (let ((log nil))
              (list
               (condition-case nil
                   (handler-bind ((wrong-type-argument
                                   (lambda (err) (push (cdr err) log))))
                     (condition-case nil
                         (car 'first)
                       (wrong-type-argument nil))
                     (car 'second))
                 (wrong-type-argument 'outer))
               log))
            "#,
    )
    .read_all()
    .unwrap();
    let result = interp.eval(&forms[0], &mut env).unwrap();
    assert_eq!(
        result,
        Value::list([
            Value::Symbol("outer".into()),
            Value::list([Value::list([
                Value::Symbol("listp".into()),
                Value::Symbol("second".into()),
            ])]),
        ])
    );
}

#[test]
fn aref_out_of_range_signals_args_out_of_range_condition() {
    assert_eq!(
        eval_str(
            "(condition-case nil (aref [1] 1) (args-out-of-range 'caught) (error 'plain-error))"
        ),
        Value::Symbol("caught".into())
    );
}

#[test]
fn length_distinguishes_gnu_closure_slots_from_record_type_tags() {
    assert_eq!(
        eval_str(
            r#"
            (let ((f4 (make-byte-code 0 "" [] 0))
                  (f5 (make-byte-code 0 "" [] 0 "doc"))
                  (f6 (make-byte-code 0 "" [] 0 "doc" "p")))
              (list
               (length f4)
               (length f5)
               (length f6)
               (condition-case err
                   (aref f5 5)
                 (args-out-of-range (car err)))
               (aref f6 5)
               (length (record 'sample 1 2))
               (condition-case err
                   (length (make-hash-table))
                 (wrong-type-argument (car err)))))
            "#,
        ),
        Value::list([
            Value::Integer(4),
            Value::Integer(5),
            Value::Integer(6),
            Value::Symbol("args-out-of-range".into()),
            Value::String(SharedText::from_host_str("p")),
            Value::Integer(3),
            Value::Symbol("wrong-type-argument".into()),
        ])
    );
}

#[test]
fn handler_bind_handlers_do_not_apply_inside_handlers() {
    let mut interp = gnu_early_lisp_interpreter();
    let mut env = crate::lisp::types::Env::new();
    let forms = Reader::new(
        r#"
            (condition-case nil
                (handler-bind
                    ((error (lambda (_err)
                              (signal 'wrong-type-argument nil)))
                     (wrong-type-argument
                      (lambda (_err) (user-error "wrong-type-argument"))))
                  (user-error "hello"))
              (wrong-type-argument 'wrong-type-argument)
              (error 'plain-error))
            "#,
    )
    .read_all()
    .unwrap();
    let result = interp.eval(&forms[0], &mut env).unwrap();
    assert_eq!(result, Value::Symbol("wrong-type-argument".into()));
}

#[test]
fn handler_bind_1_accepts_gnu_condition_lists_and_multiple_pairs() {
    assert_eq!(
        eval_str(
            "(let (seen)
               (list
                (condition-case err
                    (handler-bind-1
                     (lambda () (signal 'wrong-type-argument '(x)))
                     '(wrong-type-argument error)
                     (lambda (err) (push (car err) seen))
                     '(wrong-type-argument)
                     (lambda (_err) (push 'second seen)))
                  (wrong-type-argument
                   (list (nreverse seen) (car err))))
                (handler-bind-1
                 (lambda () 'ok)
                 nil
                 (lambda (_err) 'bad))
                (condition-case err
                    (handler-bind-1 (lambda () t) '(error))
                  (error (car err)))))",
        ),
        Value::list([
            Value::list([
                Value::list([
                    Value::symbol("wrong-type-argument"),
                    Value::symbol("second"),
                ]),
                Value::symbol("wrong-type-argument"),
            ]),
            Value::symbol("ok"),
            Value::symbol("error"),
        ])
    );
}

#[test]
fn lambda_without_body_still_reports_invalid_function_for_bad_args() {
    let mut interp = Interpreter::new();
    let mut env = crate::lisp::types::Env::new();
    let forms = Reader::new(r#"(funcall (function (lambda (&rest &optional))))"#)
        .read_all()
        .unwrap();
    let error = interp.eval(&forms[0], &mut env).unwrap_err();
    assert_eq!(error.condition_type(), "invalid-function");
}

#[test]
fn lambda_with_only_string_body_returns_that_string() {
    let mut interp = Interpreter::new();
    let mut env = crate::lisp::types::Env::new();
    let form = Reader::new(r#"(funcall (function (lambda () "foo")))"#)
        .read()
        .unwrap()
        .unwrap();
    let result = interp.eval(&form, &mut env).unwrap();
    assert_eq!(result, Value::String(SharedText::from_host_str("foo")));
}

#[test]
fn lambda_rest_ignores_missing_optional_arguments() {
    run_with_large_stack(|| {
        assert_eq!(
            eval_str("(funcall (lambda (a &optional b c &rest rest) (list a b c rest)) 1)"),
            Value::list([Value::Integer(1), Value::Nil, Value::Nil, Value::Nil,])
        );
    });
}

#[test]
fn with_connection_local_variables_uses_lisp_macro_definition() {
    assert_eq!(
        eval_str_with_upstream_batch(
            "(progn
                   (defmacro with-sample-connection-local-variables (&rest body)
                     (cons 'progn body))
                   (with-sample-connection-local-variables 1 2 3))",
        ),
        Value::Integer(3)
    );
}

#[test]
fn with_eval_after_load_runs_forms_when_feature_is_provided() {
    assert_eq!(
        eval_str_with_upstream_batch(
            r#"
                (progn
                  (setq sample-after-load-events nil)
                  (with-eval-after-load 'sample-after-load
                    (push 'deferred sample-after-load-events))
                  (with-eval-after-load 'simple
                    (push 'immediate sample-after-load-events))
                  (provide 'sample-after-load)
                  sample-after-load-events)
                "#
        ),
        Value::list([
            Value::Symbol("deferred".into()),
            Value::Symbol("immediate".into()),
        ])
    );
}

#[test]
fn load_runs_real_gnu_after_load_forms_after_unbinding_file_context() {
    run_with_large_stack(|| {
        assert_eq!(
            eval_str_with_upstream_batch(
                r#"(let ((file (make-temp-file "sample-after-load-" nil ".el")))
                     (unwind-protect
                         (progn
                           (write-region
                            "(setq sample-loaded-from-file t)\n"
                            nil file nil 'silent)
                           (setq sample-after-load-events nil
                                 sample-loaded-from-file nil)
                           (eval-after-load
                               (file-name-nondirectory file)
                             (lambda ()
                               (push (list 'form (null load-file-name))
                                     sample-after-load-events)))
                           (let ((after-load-functions
                                  (list
                                   (lambda (loaded)
                                     (push
                                      (list 'hook (equal loaded file)
                                            (null load-file-name))
                                      sample-after-load-events)))))
                             (load file nil t t))
                           (list sample-loaded-from-file
                                 sample-after-load-events))
                       (delete-file file)))"#
            ),
            // Use this editor's canonical symbols. Calling eval_str again
            // would create a different editor with distinct hook/form objects.
            Value::list([
                Value::T,
                Value::list([
                    Value::list([Value::symbol("hook"), Value::T, Value::T]),
                    Value::list([Value::symbol("form"), Value::T]),
                ]),
            ])
        );
    });
}

#[test]
fn mutating_if_tail_reports_void_variable() {
    assert_eq!(
        eval_str(
            r#"
                (let ((if-tail (list '(setcdr if-tail "abc") t)))
                  (list
                   (condition-case nil
                       (progn (eval (cons 'if if-tail) nil) 'ok)
                     (void-variable 'void-variable)
                     (wrong-type-argument 'wrong-type-argument))
                   (condition-case nil
                       (progn (eval (cons 'if if-tail) t) 'ok)
                     (void-variable 'void-variable)
                     (wrong-type-argument 'wrong-type-argument))))
                "#
        ),
        Value::list([
            Value::Symbol("void-variable".into()),
            Value::Symbol("void-variable".into()),
        ])
    );
}

#[test]
fn eval_arithmetic() {
    assert_eq!(eval_str("(+ 1 2)"), Value::Integer(3));
    assert_eq!(eval_str("(- 10 3)"), Value::Integer(7));
    assert_eq!(eval_str("(* 4 5)"), Value::Integer(20));
    assert_eq!(eval_str("(/ 2)"), Value::Integer(0));
    assert_eq!(eval_str("(/ -1)"), Value::Integer(-1));
    assert_eq!(eval_str("(/ 2.0)"), Value::float(0.5));
    {
        let mut interp = Interpreter::new();
        let mut env = crate::lisp::types::Env::new();
        let form = Reader::new("(/ 0)").read().unwrap().unwrap();
        assert!(matches!(
            interp.eval(&form, &mut env).map_err(LispError::into_kind),
            Err(LispErrorKind::SignalValue(value))
                if value == Value::list([Value::Symbol("arith-error".into())])
        ));
    }
    assert_eq!(eval_str("(+ 1 2 3 4)"), Value::Integer(10));
    assert_eq!(eval_str("(1+ 5)"), Value::Integer(6));
    assert_eq!(eval_str("(1- 5)"), Value::Integer(4));
    assert_eq!(eval_str("(logand)"), Value::Integer(-1));
    assert_eq!(eval_str("(logand 7 3 1)"), Value::Integer(1));
    assert_eq!(eval_str("(logior 1 2 4)"), Value::Integer(7));
    assert_eq!(eval_str("(logxor 1 2 3)"), Value::Integer(0));
    assert_eq!(eval_str("(lognot 5)"), Value::Integer(-6));
    let (_permit, mut interp) = upstream_batch_interpreter_with_features(&["cl-lib"]);
    assert_eq!(
        // `cl-evenp' and `cl-oddp' are GNU Elisp functions in cl-lib.el.
        eval_str_with(
            &mut interp,
            "(list (cl-evenp 4) (cl-oddp 5) (cl-evenp -2) (cl-oddp -3))",
        ),
        Value::list([Value::T, Value::T, Value::T, Value::T])
    );
    assert_eq!(
        // These conversion macros and `float-pi' are GNU Elisp owners in
        // emacs-lisp/float-sup.el.
        eval_str_with(
            &mut interp,
            "(and (< (abs (- (degrees-to-radians 180) float-pi)) 0.000000001)
                      (< (abs (- (radians-to-degrees float-pi) 180.0)) 0.000000001))"
        ),
        Value::T
    );
}

#[test]
fn integer_arithmetic_preserves_exact_results_across_checked_overflow() {
    assert_eq!(
        eval_str(
            "(list
               (= (+ 9223372036854775807 1) 9223372036854775808)
               (= (+ 9223372036854775807 1 -1) 9223372036854775807)
               (= (- -9223372036854775808 1) -9223372036854775809)
               (= (* 3037000500 3037000500) 9223372037000250000)
               (= (* 3037000500 3037000500 0) 0)
               (= (1+ 9223372036854775807) 9223372036854775808)
               (= (1- -9223372036854775808) -9223372036854775809)
               (< 9223372036854775807 9223372036854775808)
               (> -9223372036854775808 -9223372036854775809))"
        ),
        Value::list(std::iter::repeat_n(Value::T, 9))
    );
}

#[test]
fn aref_reads_strings_bound_in_lexical_variables() {
    assert_eq!(
        eval_str("(let ((buf (make-string 4 0))) (aref buf 0))"),
        Value::Integer(0)
    );
}

#[test]
fn aset_mutates_make_string_storage() {
    assert_eq!(
        eval_str("(let ((buf (make-string 2 ?x))) (aset buf 0 ?a) (equal buf \"ax\"))"),
        Value::T
    );
}

#[test]
fn aset_is_a_normal_primitive_with_left_to_right_argument_evaluation() {
    assert_eq!(
        eval_str(
            "(let ((buf (vector 0)) events)
               (aset buf
                     (progn (push 'index events) 0)
                     (progn (push 'value events) 7))
               (list buf events
                     (special-form-p 'aset)
                     (subrp (symbol-function 'aset))))"
        ),
        Value::list([
            Value::vector([Value::Integer(7),]),
            Value::list([Value::Symbol("value".into()), Value::Symbol("index".into()),]),
            Value::Nil,
            Value::T,
        ])
    );
}

#[test]
fn aset_mutates_shared_string_identity_without_rebinding_its_variable() {
    assert_eq!(
        eval_str(
            "(let* ((string \"abc\")
                    (alias string))
               (aset string 0 ?x)
               (list string alias (eq string alias)))"
        ),
        Value::list([
            Value::String(SharedText::from_host_str("xbc")),
            Value::String(SharedText::from_host_str("xbc")),
            Value::T,
        ])
    );
}

#[test]
fn aset_on_an_ascii_string_keeps_its_properties_multibyteness_and_identity() {
    // The in-place ASCII store (data.c's one-byte case) must leave the text
    // properties, the multibyte flag and the object identity as the general
    // path does, for a unibyte and for a multibyte ASCII string.  (fns.c's
    // string_to_multibyte copies no properties, so M gets its own.)
    // Verified against the oracle.
    assert_eq!(
        eval_str(
            r#"(let* ((s (propertize "abc" 'face 'bold))
                      (m (propertize (string-to-multibyte "abc") 'face 'bold))
                      (alias s))
                 (aset s 1 ?x)
                 (aset m 2 ?y)
                 (list (prin1-to-string s)
                       (eq s alias)
                       (multibyte-string-p s)
                       (prin1-to-string m)
                       (multibyte-string-p m)
                       (condition-case err (aset s 5 ?z) (error (car err)))))"#
        ),
        Value::list([
            Value::String(SharedText::from_host_str("#(\"axc\" 0 3 (face bold))")),
            Value::T,
            Value::Nil,
            Value::String(SharedText::from_host_str("#(\"aby\" 0 3 (face bold))")),
            Value::T,
            Value::Symbol("args-out-of-range".into()),
        ])
    );
}

#[test]
fn equal_and_string_equal_compare_multibyteness_when_a_string_is_not_ascii() {
    // fns.c's internal_equal and Fstring_equal compare byte counts (a
    // unibyte raw byte is one byte, the same byte in a multibyte string is
    // two); string_cmp orders a unibyte byte as the character 192 before
    // the raw-byte character; compare-strings converts the unibyte byte to
    // the raw-byte character and finds them equal.  Verified against the
    // oracle: (nil t t nil nil t t nil t t t t).
    assert_eq!(
        eval_str(
            r#"(list (equal "\300" (string-to-multibyte "\300"))
                     (equal "abc" (string-to-multibyte "abc"))
                     (equal (string-to-multibyte "\300") (string-to-multibyte "\300"))
                     (equal (string-to-unibyte "abc\300") (string-to-multibyte "abc\300"))
                     (string= "\300" (string-to-multibyte "\300"))
                     (string= "abc" (string-to-multibyte "abc"))
                     (string-lessp "\300" (string-to-multibyte "\300"))
                     (string< (string-to-multibyte "\300") "\300")
                     (string> (string-to-multibyte "\300") "\300")
                     (compare-strings "\300" nil nil (string-to-multibyte "\300") nil nil)
                     (string-lessp "abc" "abd")
                     (string-lessp "ab" "abc"))"#
        ),
        Value::list([
            Value::Nil,
            Value::T,
            Value::T,
            Value::Nil,
            Value::Nil,
            Value::T,
            Value::T,
            Value::Nil,
            Value::T,
            Value::T,
            Value::T,
            Value::T,
        ])
    );
}

#[test]
fn eval_throw_and_call_interactively_keep_their_gnu_function_boundary() {
    assert_eq!(
        eval_str(
            "(mapcar
               (lambda (name)
                 (list name
                       (special-form-p name)
                       (subrp (symbol-function name))))
               '(eval throw call-interactively))"
        ),
        Value::list([
            Value::list([Value::Symbol("eval".into()), Value::Nil, Value::T,]),
            Value::list([Value::Symbol("throw".into()), Value::Nil, Value::T,]),
            Value::list([
                Value::Symbol("call-interactively".into()),
                Value::Nil,
                Value::T,
            ]),
        ])
    );
}

#[test]
fn defalias_provide_and_require_keep_their_gnu_function_boundary() {
    assert_eq!(
        eval_str(
            "(mapcar
               (lambda (name)
                 (list name
                       (special-form-p name)
                       (subrp (symbol-function name))))
               '(defalias provide require))"
        ),
        Value::list([
            Value::list([Value::Symbol("defalias".into()), Value::Nil, Value::T,]),
            Value::list([Value::Symbol("provide".into()), Value::Nil, Value::T,]),
            Value::list([Value::Symbol("require".into()), Value::Nil, Value::T,]),
        ])
    );
}

#[test]
fn defalias_provide_and_require_evaluate_arguments_left_to_right() {
    assert_eq!(
        eval_str(
            "(let (events)
               (defalias
                 (progn (push 'alias-name events) 'sample-ordered-alias)
                 (progn (push 'definition events) #'ignore)
                 (progn (push 'docstring events) \"ordered alias\"))
               (provide
                 (progn (push 'feature events) 'sample-ordered-feature)
                 (progn (push 'subfeatures events) '(:first :second)))
               (require
                 (progn (push 'required-feature events)
                        'sample-ordered-feature)
                 (progn (push 'filename events) nil)
                 (progn (push 'noerror events) t))
               (list events
                     (featurep 'sample-ordered-feature :second)
                     (get 'sample-ordered-alias
                          'function-documentation)))"
        ),
        Value::list([
            Value::list([
                Value::Symbol("noerror".into()),
                Value::Symbol("filename".into()),
                Value::Symbol("required-feature".into()),
                Value::Symbol("subfeatures".into()),
                Value::Symbol("feature".into()),
                Value::Symbol("docstring".into()),
                Value::Symbol("definition".into()),
                Value::Symbol("alias-name".into()),
            ]),
            Value::T,
            Value::String(SharedText::from_host_str("ordered alias")),
        ])
    );
}

#[test]
fn migrated_gnu_c_primitives_keep_native_metadata_and_headless_results() {
    assert_eq!(
        eval_str(
            "(list
               (mapcar
                 (lambda (name)
                   (list name
                         (special-form-p name)
                         (subrp (symbol-function name))))
                 '(documentation-stringp current-idle-time posn-at-point))
               (mapcar #'documentation-stringp
                       (list \"doc\" 1 (ash 1 100) '(\"file.elc\" . 2)
                             (cons \"file.elc\" (ash 1 100)) nil
                             '(\"file.elc\" 2)))
               (current-idle-time)
               (posn-at-point))"
        ),
        Value::list([
            Value::list([
                Value::list([
                    Value::Symbol("documentation-stringp".into()),
                    Value::Nil,
                    Value::T,
                ]),
                Value::list([
                    Value::Symbol("current-idle-time".into()),
                    Value::Nil,
                    Value::T,
                ]),
                Value::list([Value::Symbol("posn-at-point".into()), Value::Nil, Value::T,]),
            ]),
            Value::list([
                Value::T,
                Value::T,
                Value::Nil,
                Value::T,
                Value::Nil,
                Value::Nil,
                Value::Nil,
            ]),
            Value::Nil,
            Value::Nil,
        ])
    );
}

#[test]
fn interactive_is_the_gnu_unevaluated_declaration_primitive() {
    assert_eq!(
        eval_str(
            "(list
               (special-form-p 'interactive)
               (subrp (symbol-function 'interactive))
               (interactive (error \"must remain unevaluated\")))"
        ),
        Value::list([Value::T, Value::T, Value::Nil])
    );
}

#[test]
fn native_table_function_and_runtime_introspection_matches_gnu() {
    assert_eq!(
        eval_str(
            "(let ((case (make-char-table 'case-table))
                   (syntax (make-char-table 'syntax-table))
                   (other (make-char-table 'other)))
               (list
                 (case-table-p case)
                 (syntax-table-p syntax)
                 (case-table-p syntax)
                 (syntax-table-p other)
                 (progn
                   (set-char-table-extra-slot case 0 t)
                   (case-table-p case))
                 (subr-type (symbol-function 'car))
                 (condition-case err
                     (subr-type (lambda () t))
                   (wrong-type-argument (car err)))
                 (let ((make (lambda (x) (lambda () x))))
                   (function-equal (funcall make 1) (funcall make 2)))
                 (function-equal (lambda () t) (lambda () t))
                 (let ((runtime (get-internal-run-time)))
                   (list (length runtime) (mapcar #'natnump runtime)))
                 (flush-standard-output)))"
        ),
        Value::list([
            Value::T,
            Value::T,
            Value::Nil,
            Value::Nil,
            Value::Nil,
            Value::Nil,
            Value::Symbol("wrong-type-argument".into()),
            // GNU profiler.c compares captured closure environments as well
            // as code; closures capturing 1 and 2 are not equal.
            Value::Nil,
            Value::Nil,
            Value::list([
                Value::Integer(4),
                Value::list([Value::T, Value::T, Value::T, Value::T]),
            ]),
            Value::Nil,
        ])
    );
}

#[test]
fn lambda_code_identity_rejects_recycled_source_cons_addresses() {
    assert_eq!(
        eval_str(
            "(let ((first (eval (list 'lambda nil 0) t))
                   second)
               (dotimes (index 128)
                 (setq second
                       (eval (list 'lambda nil (1+ index)) t)))
               (list
                 (funcall first)
                 (funcall second)
                 (function-equal first second)))"
        ),
        Value::list([Value::Integer(0), Value::Integer(128), Value::Nil])
    );
}

#[test]
fn native_property_change_primitives_use_interval_boundaries() {
    assert_eq!(
        eval_str(
            "(with-temp-buffer
               (insert \"abcd\")
               (add-text-properties 2 4 '(face bold))
               (let ((overlay (make-overlay 3 4)))
                 (overlay-put overlay 'help-echo 'from-overlay)
                 (list
                   (next-property-change 1)
                   (next-property-change 2)
                   (previous-property-change 5)
                   (next-property-change 1 nil 3)
                   (next-property-change 1 nil t)
                   (let ((found
                          (get-char-property-and-overlay 3 'help-echo)))
                     (list (car found) (eq (cdr found) overlay)))
                   (get-char-property-and-overlay 2 'face)
                   (next-property-change
                     0 (propertize \"abc\" 'face 'bold) t))))"
        ),
        Value::list([
            Value::Integer(2),
            Value::Integer(4),
            Value::Integer(4),
            Value::Integer(2),
            Value::Integer(2),
            Value::list([Value::Symbol("from-overlay".into()), Value::T]),
            Value::list([Value::Symbol("bold".into())]),
            Value::Integer(3),
        ])
    );
}

#[test]
fn native_char_property_changes_merge_overlay_and_text_boundaries() {
    assert_eq!(
        eval_str(
            "(with-temp-buffer
               (insert \"abcdef\")
               (add-text-properties 3 5 '(face bold))
               (let ((overlay (make-overlay 2 4)))
                 (list
                   (mapcar #'next-char-property-change
                           (number-sequence 1 7))
                   (mapcar #'previous-char-property-change
                           (number-sequence 1 7))
                   (next-char-property-change 1 99)
                   (next-char-property-change 1 2)
                   (previous-char-property-change 7 -9)
                   (previous-char-property-change 7 5)
                   (list
                     (subrp (symbol-function
                              'next-char-property-change))
                     (func-arity 'next-char-property-change)))))"
        ),
        Value::list([
            Value::list([2, 3, 4, 5, 7, 7, 7].map(Value::Integer)),
            Value::list([1, 1, 2, 3, 4, 5, 5].map(Value::Integer)),
            Value::Integer(2),
            Value::Integer(2),
            Value::Integer(5),
            Value::Integer(5),
            Value::list([Value::T, Value::cons(Value::Integer(1), Value::Integer(2)),]),
        ])
    );
}

#[test]
fn setf_supports_aref_places_bound_in_lexical_variables() {
    assert_eq!(
        eval_str_with_upstream_batch(
            "(let ((stats (vector 0 0)) (i 1)) (setf (aref stats (mod i 2)) 7) stats)",
        ),
        Value::vector([Value::Integer(0), Value::Integer(7),])
    );
}

#[test]
fn setf_aref_mutates_record_slots_without_losing_identity() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-lib",
            "(let ((object (record 'sample 1 '(2))))
               (cl-pushnew 3 (aref object 2))
               (list (recordp object) (aref object 0) (aref object 2)))"
        ),
        Value::list([
            Value::T,
            Value::Symbol("sample".into()),
            Value::list([Value::Integer(3), Value::Integer(2)]),
        ])
    );
}

#[test]
fn setf_uses_symbol_gv_setter_declarations() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-lib",
            "(progn
                   (cl-defstruct sample-gv alpha beta)
                   (defun sample-alpha-setter (object value)
                     (setf (sample-gv-alpha object) value)
                     value)
                   (defun sample-alpha-view (object)
                     (declare (gv-setter sample-alpha-setter))
                     (sample-gv-alpha object))
                   (let ((object (make-sample-gv :alpha 1 :beta 2)))
                     (list
                      (setf (sample-alpha-view object) 9)
                      (sample-gv-alpha object)
                      (sample-gv-beta object))))"
        ),
        Value::list([Value::Integer(9), Value::Integer(9), Value::Integer(2),])
    );
}

#[test]
fn setf_resolves_conditional_places() {
    assert_eq!(
        eval_str_with_upstream_batch(
            "(let ((left nil) (right nil) (choose-right t))
                   (setf (cond (choose-right right) (t left)) '(stored))
                   (list left right))"
        ),
        Value::list([Value::Nil, Value::list([Value::Symbol("stored".into())])])
    );
}

#[test]
fn aset_mutates_vectors_bound_in_lexical_variables() {
    assert_eq!(
        eval_str("(let ((stats (make-vector 2 nil))) (aset stats 1 'ok) stats)"),
        Value::vector([Value::Nil, Value::Symbol("ok".into()),])
    );
}

#[test]
fn prog1_returns_vectors_after_in_place_mutation() {
    assert_eq!(
        eval_str("(let ((stats (make-vector 2 nil))) (prog1 stats (aset stats 1 'ok)))"),
        Value::vector([Value::Nil, Value::Symbol("ok".into()),])
    );
}

#[test]
fn prog2_returns_second_form_after_evaluating_remaining_body() {
    assert_eq!(
        eval_str(
            "(let ((events nil))
                   (list
                    (prog2
                        (push 'first events)
                        (push 'second events)
                      (push 'third events))
                    events))"
        ),
        Value::list([
            Value::list([
                Value::Symbol("second".into()),
                Value::Symbol("first".into())
            ]),
            Value::list([
                Value::Symbol("third".into()),
                Value::Symbol("second".into()),
                Value::Symbol("first".into()),
            ]),
        ])
    );
}

#[test]
fn prog2_returns_vectors_after_in_place_mutation() {
    assert_eq!(
        eval_str(
            "(let ((stats (make-vector 2 nil)))
                   (prog2 'ignored stats (aset stats 1 'ok)))"
        ),
        Value::vector([Value::Nil, Value::Symbol("ok".into()),])
    );
}

#[test]
fn make_temp_name_preserves_prefix_and_changes_across_calls() {
    assert_eq!(
        eval_str(
            r#"(let ((a (make-temp-name "x-dnd-test-"))
                         (b (make-temp-name "x-dnd-test-")))
                     (list (string-prefix-p "x-dnd-test-" a)
                           (string-prefix-p "x-dnd-test-" b)
                           (equal a b)))"#
        ),
        Value::list([Value::T, Value::T, Value::Nil])
    );
}

#[test]
fn temporary_file_directory_names_a_directory_with_trailing_separator() {
    assert_eq!(
        eval_str_with_upstream_batch(
            r#"(list (string-suffix-p "/" temporary-file-directory)
                     (equal temporary-file-directory
                            (file-name-as-directory temporary-file-directory)))"#
        ),
        Value::list([Value::T, Value::T])
    );
}

#[test]
fn write_region_accepts_string_data_even_with_numeric_end_argument() {
    assert_eq!(
        eval_str_with_upstream_batch(
            r#"(let ((path (make-temp-name temporary-file-directory)))
                     (unwind-protect
                         (progn
                           (write-region "" 0 path)
                           (file-exists-p path))
                       (ignore-errors (delete-file path))))"#
        ),
        Value::T
    );
}

#[test]
fn url_encode_url_preserves_reserved_chars_and_escapes_spaces() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "url-util",
            r#"(url-encode-url "file:///tmp/a b?x=1#frag")"#,
        ),
        Value::String(SharedText::from_host_str("file:///tmp/a%20b?x=1#frag"))
    );
}

#[test]
fn url_scheme_get_property_reports_standard_default_ports() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "url-methods",
            "(list
                   (url-scheme-get-property \"https\" 'default-port)
                   (url-scheme-get-property \"http\" 'default-port)
                   (url-scheme-get-property \"unknown\" 'default-port))"
        ),
        Value::list([Value::Integer(443), Value::Integer(80), Value::Integer(0)])
    );
}

#[test]
fn preferred_native_fallback_delegates_to_loaded_gnu_url_owner() {
    assert_eq!(
        eval_str_with_upstream_batch(
            r#"(progn
                 (require 'url-expand)
                 (list
                  (url-scheme-get-property "file" 'expand-file-name)
                  (featurep 'url-file)
                  (url-expand-file-name "bar.html"
                                        "file:///a/b/c/foo.html")))"#,
        ),
        Value::list([
            Value::Symbol("url-file-expand-file-name".into()),
            Value::T,
            Value::String(SharedText::from_host_str("file:///a/b/c/bar.html")),
        ])
    );
}

#[test]
fn assoc_matches_strings_bound_in_lexical_variables() {
    assert_eq!(
        eval_str(
            "(let ((key \"--foo\") (alist (list (cons \"--foo\" 1)))) (cdr (assoc key alist)))"
        ),
        Value::Integer(1)
    );
}

#[test]
fn assoc_and_assq_ignore_non_cons_alist_entries() {
    assert_eq!(
        eval_str(
            "(list (assoc 'target '(dummy (other . 1) (target . 2)))
                       (assq 'target '(dummy (other . 1) (target . 2))))"
        ),
        Value::list([
            Value::cons(Value::Symbol("target".into()), Value::Integer(2)),
            Value::cons(Value::Symbol("target".into()), Value::Integer(2)),
        ])
    );
}

#[test]
fn cl_list_accessors_return_positional_elements() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-lib",
            "(list (cl-first '(a b c)) (cl-second '(a b c)) (cl-third '(a b c)))",
        ),
        Value::list([
            Value::Symbol("a".into()),
            Value::Symbol("b".into()),
            Value::Symbol("c".into()),
        ])
    );
}

#[test]
fn cl_list_accessors_cover_first_ten_elements() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-lib",
            "(list
               (cl-fourth '(1 2 3 4 5 6 7 8 9 10))
               (cl-fifth '(1 2 3 4 5 6 7 8 9 10))
               (cl-sixth '(1 2 3 4 5 6 7 8 9 10))
               (cl-seventh '(1 2 3 4 5 6 7 8 9 10))
               (cl-eighth '(1 2 3 4 5 6 7 8 9 10))
               (cl-ninth '(1 2 3 4 5 6 7 8 9 10))
               (cl-tenth '(1 2 3 4 5 6 7 8 9 10))
               (condition-case err
                   (cl-fourth \"1234\")
                 (wrong-type-argument (car err))))"
        ),
        Value::list([
            Value::Integer(4),
            Value::Integer(5),
            Value::Integer(6),
            Value::Integer(7),
            Value::Integer(8),
            Value::Integer(9),
            Value::Integer(10),
            Value::Symbol("wrong-type-argument".into()),
        ])
    );
}

#[test]
fn cl_endp_distinguishes_empty_lists_from_cons_cells() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-lib",
            "(list
               (cl-endp nil)
               (cl-endp '(1))
               (condition-case err
                   (cl-endp 1)
                 (wrong-type-argument (car err)))
               (condition-case err
                   (cl-endp [1])
                 (wrong-type-argument (car err))))"
        ),
        Value::list([
            Value::T,
            Value::Nil,
            Value::Symbol("wrong-type-argument".into()),
            Value::Symbol("wrong-type-argument".into()),
        ])
    );
}

#[test]
fn proper_list_p_returns_length_for_proper_lists_only() {
    assert_eq!(
        eval_str(
            "(list
                   (proper-list-p nil)
                   (proper-list-p '(a b))
                   (proper-list-p '(a . b))
                   (let ((x (list 'a)))
                     (setcdr x x)
                     (proper-list-p x)))"
        ),
        Value::list([Value::Integer(0), Value::Integer(2), Value::Nil, Value::Nil])
    );
}

#[test]
fn rassq_delete_all_filters_matching_alist_values() {
    assert_eq!(
        eval_str("(rassq-delete-all 'drop '(noise (a . drop) (b . keep) (c . drop)))"),
        Value::list([
            Value::Symbol("noise".into()),
            Value::cons(Value::Symbol("b".into()), Value::Symbol("keep".into())),
        ])
    );
}

#[test]
fn format_prompt_uses_first_default_choice() {
    run_large_stack_test(assert_format_prompt_uses_first_default_choice);
}

#[test]
fn warn_formats_message_and_returns_nil() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "warnings",
            "(progn
                   (warn \"sample %s\" \"warning\")
                   (list (current-message)
                         (warn \"ignored\")))"
        ),
        Value::list([
            Value::Nil,
            Value::String(SharedText::from_host_str("Warning (emacs): ignored")),
        ])
    );
}

#[test]
fn run_hook_with_args_until_success_returns_first_truthy_result() {
    assert_eq!(
        eval_str(
            "(progn
                   (defvar sample-success-hook nil)
                   (setq sample-success-hook
                         (list
                          (lambda (value) nil)
                          (lambda (value) (list 'hit value))
                          (lambda (value) (error \"must not run\"))))
                   (run-hook-with-args-until-success 'sample-success-hook 7))"
        ),
        Value::list([Value::Symbol("hit".into()), Value::Integer(7)])
    );
}

#[test]
fn run_hook_with_args_until_failure_stops_at_first_nil_result() {
    assert_eq!(
        eval_str(
            "(progn
                   (defvar sample-failure-hook nil)
                   (setq sample-failure-hook
                         (list
                          (lambda (value) t)
                          (lambda (value) nil)
                          (lambda (value) (error \"must not run\"))))
                   (run-hook-with-args-until-failure 'sample-failure-hook 7))"
        ),
        Value::Nil
    );
    assert_eq!(
        eval_str(
            "(progn
                   (defvar sample-no-failure-hook nil)
                   (setq sample-no-failure-hook
                         (list (lambda () t) (lambda () 'ok)))
                   (run-hook-with-args-until-failure 'sample-no-failure-hook))"
        ),
        Value::T
    );
}

#[test]
fn global_write_file_hooks_remain_visible_in_new_buffers() {
    assert_eq!(
        eval_str(
            "(progn
               (setq-default write-file-functions nil)
               (let ((calls 0))
                 (add-hook 'write-file-functions
                           (lambda () (setq calls (1+ calls)) nil))
                 (with-temp-buffer
                   (list (local-variable-p 'write-file-functions)
                         (length write-file-functions)
                         (run-hook-with-args-until-success
                          'write-file-functions)
                         calls
                         (length (default-value 'write-file-functions))
                         (local-variable-p 'write-contents-functions)
                         (progn
                           (setq write-contents-functions nil)
                           (local-variable-p
                            'write-contents-functions))))))"
        ),
        Value::list([
            Value::Nil,
            Value::Integer(1),
            Value::Nil,
            Value::Integer(1),
            Value::Integer(1),
            Value::Nil,
            Value::T,
        ])
    );
}

#[test]
fn add_hook_orders_functions_by_gnu_depth() {
    assert_eq!(
        eval_str_with_upstream_batch(
            "(progn
               (defvar depth-order-hook nil)
               (defvar depth-order-log nil)
               (setq depth-order-hook nil depth-order-log nil)
               (defun depth-order-f70 () (push 'f70 depth-order-log))
               (defun depth-order-f60 () (push 'f60 depth-order-log))
               (defun depth-order-fzero () (push 'fzero depth-order-log))
               (defun depth-order-fneg () (push 'fneg depth-order-log))
               (defun depth-order-flate () (push 'flate depth-order-log))
               (add-hook 'depth-order-hook #'depth-order-f70 70)
               (add-hook 'depth-order-hook #'depth-order-f60 60)
               (add-hook 'depth-order-hook #'depth-order-fzero)
               (add-hook 'depth-order-hook #'depth-order-fneg -10)
               (add-hook 'depth-order-hook #'depth-order-flate 'append)
               (list depth-order-hook
                     (progn (run-hooks 'depth-order-hook)
                            (nreverse depth-order-log))
                     (symbolp (get 'depth-order-hook 'hook--depth-alist))))"
        ),
        Value::list([
            Value::list([
                Value::Symbol("depth-order-fneg".into()),
                Value::Symbol("depth-order-fzero".into()),
                Value::Symbol("depth-order-f60".into()),
                Value::Symbol("depth-order-f70".into()),
                Value::Symbol("depth-order-flate".into()),
            ]),
            Value::list([
                Value::Symbol("fneg".into()),
                Value::Symbol("fzero".into()),
                Value::Symbol("f60".into()),
                Value::Symbol("f70".into()),
                Value::Symbol("flate".into()),
            ]),
            Value::T,
        ])
    );
}

#[test]
fn add_hook_respects_a_dynamic_binding_of_a_buffer_local_hook() {
    assert_eq!(
        eval_str(
            "(progn
               (defvar sample-dynamic-local-hook nil)
               (setq sample-dynamic-local-hook nil)
               (with-temp-buffer
                 (add-hook 'sample-dynamic-local-hook #'sample-local nil t)
                 (let ((during
                        (let ((sample-dynamic-local-hook nil))
                          (add-hook 'sample-dynamic-local-hook #'sample-temporary)
                          (list sample-dynamic-local-hook
                                (default-value 'sample-dynamic-local-hook)))))
                   (list during sample-dynamic-local-hook
                         (default-value 'sample-dynamic-local-hook)))))"
        ),
        Value::list([
            Value::list([
                Value::list([Value::Symbol("sample-temporary".into())]),
                Value::Nil,
            ]),
            Value::list([Value::Symbol("sample-local".into()), Value::T]),
            Value::Nil,
        ])
    );
}

#[test]
fn local_hook_depth_splices_the_default_at_depth_zero() {
    assert_eq!(
        // The nonzero-depth branch of GNU subr.el's `add-hook' uses gv.el,
        // which loadup installs after the deliberately minimal early-Lisp
        // phase.
        eval_str_with_upstream_batch(
            "(progn
               (defvar depth-splice-hook nil)
               (defvar depth-splice-log nil)
               (setq depth-splice-hook nil depth-splice-log nil)
               (defun depth-splice-global () (push 'global depth-splice-log))
               (defun depth-splice-before () (push 'before depth-splice-log))
               (defun depth-splice-after () (push 'after depth-splice-log))
               (add-hook 'depth-splice-hook #'depth-splice-global)
               (with-temp-buffer
                 (add-hook 'depth-splice-hook #'depth-splice-after 60 t)
                 (add-hook 'depth-splice-hook #'depth-splice-before -60 t)
                 (list depth-splice-hook
                       (progn (run-hooks 'depth-splice-hook)
                              (nreverse depth-splice-log)))))"
        ),
        Value::list([
            Value::list([
                Value::Symbol("depth-splice-before".into()),
                Value::T,
                Value::Symbol("depth-splice-after".into()),
            ]),
            Value::list([
                Value::Symbol("before".into()),
                Value::Symbol("global".into()),
                Value::Symbol("after".into()),
            ]),
        ])
    );
}

#[test]
fn dynamically_filtered_local_hook_still_splices_the_default() {
    assert_eq!(
        eval_str(
            "(progn
               (defvar dynamic-splice-hook nil)
               (defvar dynamic-splice-log nil)
               (defun dynamic-splice-global ()
                 (push 'global dynamic-splice-log))
               (defun dynamic-splice-a () (push 'a dynamic-splice-log))
               (defun dynamic-splice-b () (push 'b dynamic-splice-log))
               (add-hook 'dynamic-splice-hook #'dynamic-splice-global)
               (with-temp-buffer
                 (add-hook 'dynamic-splice-hook #'dynamic-splice-a nil t)
                 (add-hook 'dynamic-splice-hook #'dynamic-splice-b nil t)
                 (let ((dynamic-splice-hook
                        (remq #'dynamic-splice-a dynamic-splice-hook)))
                   (run-hooks 'dynamic-splice-hook)
                   (list dynamic-splice-hook
                         (nreverse dynamic-splice-log)))))"
        ),
        Value::list([
            Value::list([Value::Symbol("dynamic-splice-b".into()), Value::T]),
            Value::list([Value::Symbol("b".into()), Value::Symbol("global".into()),]),
        ])
    );
}

fn assert_format_prompt_uses_first_default_choice() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "minibuffer",
            r#"(format-prompt "Regexp to unhighlight" '("a" "b"))"#,
        ),
        Value::String(SharedText::from_host_str(
            "Regexp to unhighlight (default a): "
        ))
    );
}

#[test]
fn ngettext_selects_singular_only_for_one() {
    assert_eq!(
        eval_str(
            r#"(list (ngettext "item" "items" 1)
                         (ngettext "item" "items" 0)
                         (ngettext "item" "items" 2))"#
        ),
        Value::list([
            Value::String(SharedText::from_host_str("item")),
            Value::String(SharedText::from_host_str("items")),
            Value::String(SharedText::from_host_str("items")),
        ])
    );
}

#[test]
fn assoc_string_matches_symbols_single_strings_and_case_fold() {
    assert_eq!(
        eval_str(
            "(list (assoc-string 'foo '((bar . 1) (foo . 2)))
                       (assoc-string \"foo\" '(dummy \"foo\"))
                       (assoc-string \"FOO\" '((\"foo\" . 3)) t))"
        ),
        Value::list([
            Value::cons(Value::Symbol("foo".into()), Value::Integer(2)),
            Value::String(SharedText::from_host_str("foo")),
            Value::cons(
                Value::String(SharedText::from_host_str("foo")),
                Value::Integer(3)
            ),
        ])
    );
}

#[test]
fn assoc_string_handles_nil_t_and_empty_alists_like_symbols() {
    assert_eq!(
        eval_str(
            r#"(list (assoc-string nil nil)
                         (assoc-string 1 nil)
                         (assoc-string nil '((nil . nil-value) ("nil" . string-value)))
                         (assoc-string t '((t . t-value) ("t" . string-value)))
                         (assoc-string "nil" '((nil . nil-value)))
                         (assoc-string "t" '((t . t-value))))"#
        ),
        Value::list([
            Value::Nil,
            Value::Nil,
            Value::cons(Value::Nil, Value::Symbol("nil-value".into())),
            Value::cons(Value::T, Value::Symbol("t-value".into())),
            Value::cons(Value::Nil, Value::Symbol("nil-value".into())),
            Value::cons(Value::T, Value::Symbol("t-value".into())),
        ])
    );
}

#[test]
fn assoc_string_case_fold_avoids_multi_character_uppercase_matches() {
    let value =
        eval_str("(assoc-string \"ß\" '((\"ss\" . wrong) (\"ß\" . right) (\"ẞ\" . upper)) t)");
    let Some((key, result)) = value.cons_values() else {
        panic!("assoc-string should return an alist entry");
    };
    assert_string_value(key, "ß");
    assert_eq!(result, Value::Symbol("right".into()));
}

#[test]
fn cl_delete_if_filters_matching_items() {
    run_large_stack_test(assert_cl_delete_if_filters_matching_items);
}

fn assert_cl_delete_if_filters_matching_items() {
    assert_eq!(
        eval_str_with_upstream_batch_feature("cl-lib", "(cl-delete-if #'numberp '(a 1 b 2 c))",),
        Value::list([
            Value::Symbol("a".into()),
            Value::Symbol("b".into()),
            Value::Symbol("c".into()),
        ])
    );
}

#[test]
fn remove_filters_lists_vectors_and_strings() {
    let value = eval_str(
        "(list
               (remove 'a '(a b a c))
               (remove 2 [1 2 3 2])
               (remove ?a \"aba\"))",
    );
    let items = value.to_vec().unwrap();
    assert_eq!(
        items[0],
        Value::list([Value::Symbol("b".into()), Value::Symbol("c".into()),])
    );
    assert_eq!(
        items[1],
        Value::vector([Value::Integer(1), Value::Integer(3),])
    );
    assert_eq!(primitives::string_text(&items[2]).unwrap(), "b");
}

#[test]
fn unibyte_string_sequences_return_byte_values() {
    assert_eq!(
        eval_str("(let ((s (unibyte-string 225 16))) (aref s 0))"),
        Value::Integer(225)
    );
    assert_eq!(
        eval_str("(let ((s (unibyte-string 225 16))) (string-to-list s))"),
        Value::list([Value::Integer(225), Value::Integer(16)])
    );
}

#[test]
fn byte_to_string_preserves_octets_as_unibyte_strings() {
    assert_eq!(
        eval_str_with_upstream_batch(
            r#"(list
                 (mapcar (lambda (byte)
                           (let ((string (byte-to-string byte)))
                             (list (multibyte-string-p string)
                                   (length string)
                                   (aref string 0))))
                         '(0 127 128 195 255))
                 (decode-coding-string
                  (concat (byte-to-string 195) (byte-to-string 167))
                  'utf-8))"#,
        ),
        Value::list([
            Value::list([
                Value::list([Value::Nil, Value::Integer(1), Value::Integer(0)]),
                Value::list([Value::Nil, Value::Integer(1), Value::Integer(127)]),
                Value::list([Value::Nil, Value::Integer(1), Value::Integer(128)]),
                Value::list([Value::Nil, Value::Integer(1), Value::Integer(195)]),
                Value::list([Value::Nil, Value::Integer(1), Value::Integer(255)]),
            ]),
            Value::String(SharedText::from_host_str("ç")),
        ])
    );
}

#[test]
fn eval_comparisons() {
    assert_eq!(eval_str("(= 3 3)"), Value::T);
    assert_eq!(eval_str("(= 3 4)"), Value::Nil);
    assert_eq!(eval_str("(< 1 2)"), Value::T);
    assert_eq!(eval_str("(> 1 2)"), Value::Nil);
    assert_eq!(eval_str("(<= 3 3)"), Value::T);
    assert_eq!(eval_str("(>= 4 3)"), Value::T);
}

#[test]
fn eval_let() {
    assert_eq!(eval_str("(let ((x 10)) x)"), Value::Integer(10));
    assert_eq!(eval_str("(let ((x 2) (y 3)) (+ x y))"), Value::Integer(5));
}

#[test]
fn eval_if() {
    assert_eq!(eval_str("(if t 1 2)"), Value::Integer(1));
    assert_eq!(eval_str("(if nil 1 2)"), Value::Integer(2));
    assert_eq!(eval_str("(if t 1)"), Value::Integer(1));
    assert_eq!(eval_str("(if nil 1)"), Value::Nil);
}

#[test]
fn eval_progn() {
    assert_eq!(eval_str("(progn 1 2 3)"), Value::Integer(3));
}

#[test]
fn eval_and_or() {
    assert_eq!(eval_str("(and 1 2 3)"), Value::Integer(3));
    assert_eq!(eval_str("(and 1 nil 3)"), Value::Nil);
    assert_eq!(eval_str("(or nil nil 3)"), Value::Integer(3));
    assert_eq!(eval_str("(or nil nil)"), Value::Nil);
}

#[test]
fn eval_defalias_and_call() {
    let mut interp = Interpreter::new();
    assert_eq!(
        eval_str_with(
            &mut interp,
            "(defalias 'double (function (lambda (x) (* x 2))))",
        ),
        Value::symbol("double")
    );
    assert_eq!(
        eval_str_with(&mut interp, "(double 21)"),
        Value::Integer(42)
    );
}

#[test]
fn defun_without_body_returns_nil() {
    assert_eq!(
        eval_str("(progn (defun sample-empty-function (arg)) (sample-empty-function 1))"),
        Value::Nil
    );
}

#[test]
fn defmacro_without_body_expands_to_nil() {
    assert_eq!(
        eval_str("(progn (defmacro sample-empty-macro (arg)) (sample-empty-macro value))"),
        Value::Nil
    );
}

#[test]
fn macro_missing_required_args_signals_wrong_number_of_arguments() {
    // GNU signals wrong-number-of-arguments when a macro call omits
    // required parameters.
    assert_eq!(
        eval_str(
            "(progn (defmacro sample-macro (required &rest rest) rest)
                    (condition-case e (eval '(sample-macro) t) (error (car e))))"
        ),
        Value::Symbol("wrong-number-of-arguments".into())
    );
}

#[test]
fn fixed_arity_subr_past_its_maximum_signals_before_evaluating_arguments() {
    // eval_sub's SUBRP arm: `list_length' of the argument forms, then
    // `wrong-number-of-arguments' with the count, before any argument is
    // evaluated.  (Nine arguments to `car' reached the eight-slot
    // argvals path without a count before, and wrote past it.)
    assert_eq!(
        eval_str(
            "(condition-case e
                 (car (setq emaxx-arity-probe 1) 2 3 4 5 6 7 8 9)
               (wrong-number-of-arguments
                (if (and (equal (cdr e) '(car 9)) (not (boundp 'emaxx-arity-probe)))
                    'unevaluated
                  (list e (boundp 'emaxx-arity-probe)))))"
        ),
        Value::Symbol("unevaluated".into())
    );
}

#[test]
fn eval_call_validates_improper_and_circular_arguments_before_evaluation() {
    // GNU eval.c:eval_sub/apply_lambda call fns.c:list_length before
    // evaluating any argument.  The error includes the improper tail or
    // circular object, rather than a substitute diagnostic string.
    for (program, expected) in [
        (
            r#"(let ((seen nil))
               (list (condition-case e (eval '(list (setq seen t) . 17))
                       (error e)) seen))"#,
            "((wrong-type-argument listp 17) nil)",
        ),
        (
            r#"(condition-case e (eval '(quote 1 . 17)) (error e))"#,
            "(wrong-type-argument listp 17)",
        ),
        (
            r#"(let ((seen nil) (args (list '(setq seen t))))
               (setcdr args args)
               (list (condition-case e (eval (cons 'list args))
                       (circular-list (list (car e) (eq (cadr e) args))))
                     seen))"#,
            "((circular-list t) nil)",
        ),
        (
            r#"(let ((args (list 1)))
               (setcdr args args)
               (defalias 'argument-cycle-target (lambda (&rest values) values))
               (condition-case e (eval (cons 'argument-cycle-target args))
                 (circular-list (list (car e) (eq (cadr e) args)))))"#,
            "(circular-list t)",
        ),
    ] {
        assert_eq!(eval_str(program).to_string(), expected, "{program}");
    }
}

#[test]
fn eval_call_classifies_the_function_before_arguments() {
    for (program, expected) in [
        (
            r#"(fset 'resolution-target 42) (let ((seen nil)) (list (condition-case e (resolution-target (setq seen t)) (error e)) seen))"#,
            r#"((invalid-function resolution-target) nil)"#,
        ),
        (
            r#"(fset 'resolution-target 42) (condition-case e (eval '(resolution-target 1 . 17)) (error e))"#,
            r#"(invalid-function resolution-target)"#,
        ),
        (
            r#"(fset 'resolution-target '(17)) (condition-case e (eval '(resolution-target 1 . 17)) (error e))"#,
            r#"(invalid-function resolution-target)"#,
        ),
        (
            r#"(fset 'resolution-target '(17)) (let ((seen nil)) (list (condition-case e (resolution-target (setq seen t)) (error e)) seen))"#,
            r#"((invalid-function resolution-target) nil)"#,
        ),
        (
            r#"(fset 'resolution-target 42) (fset 'resolution-alias 'resolution-target) (let ((seen nil)) (list (condition-case e (resolution-alias (setq seen t)) (error e)) seen))"#,
            r#"((invalid-function resolution-alias) nil)"#,
        ),
        (
            r#"(let ((seen nil)) (list (condition-case e (eval '(42 (setq seen t))) (error e)) seen))"#,
            r#"((invalid-function 42) nil)"#,
        ),
        (
            r#"(let ((seen nil)) (list (condition-case e (eval '((progn (setq seen t) (lambda () 42)))) (error e)) seen))"#,
            r#"((invalid-function (progn (setq seen t) (lambda nil 42))) nil)"#,
        ),
        (
            r#"(fset 'resolution-target '(lambda (one two) one)) (let ((seen nil)) (list (condition-case e (resolution-target (setq seen t)) (error (car e))) seen))"#,
            r#"(wrong-number-of-arguments t)"#,
        ),
        (
            r#"(fset 'if '(lambda (&rest values) values)) (if 1 2 3)"#,
            r#"(1 2 3)"#,
        ),
    ] {
        assert_eq!(eval_str(program).to_string(), expected, "{program}");
    }
}

#[test]
fn eval_call_rejects_malformed_autoloads_without_evaluating_arguments() {
    for (program, expected) in [
        (
            r#"(fset 'resolution-target '(autoload 17)) (let ((seen nil)) (list (condition-case e (resolution-target (setq seen t)) (error e)) seen))"#,
            r#"((wrong-type-argument stringp 17) nil)"#,
        ),
        (
            r#"(fset 'resolution-target '(autoload)) (let ((seen nil)) (list (condition-case e (resolution-target (setq seen t)) (error e)) seen))"#,
            r#"((wrong-type-argument stringp nil) nil)"#,
        ),
        (
            r#"(fset 'resolution-target '(autoload "missing" . 17)) (let ((seen nil)) (list (condition-case e (resolution-target (setq seen t)) (error e)) seen))"#,
            r#"((wrong-type-argument listp (autoload "missing" . 17)) nil)"#,
        ),
        (
            r#"(condition-case e (autoload-do-load '(autoload "missing") 17) (error e))"#,
            r#"(wrong-type-argument symbolp 17)"#,
        ),
        (
            r#"(condition-case e (eval '((autoload "missing"))) (error e))"#,
            r#"(wrong-type-argument symbolp (autoload "missing"))"#,
        ),
    ] {
        assert_eq!(eval_str(program).to_string(), expected, "{program}");
    }
}

#[test]
fn nthcdr_errors_retain_the_original_improper_list() {
    assert_eq!(
        eval_str(
            "(let ((cells '(a b . 17)))
               (list (nthcdr 2 cells)
                     (condition-case e (nthcdr 3 cells)
                       (error (list (car e) (cadr e) (eq (caddr e) cells))))
                     (condition-case e (nth 2 cells) (error e))
                     (condition-case e (nth 3 cells)
                       (error (list (car e) (cadr e) (eq (caddr e) cells))))))"
        )
        .to_string(),
        "(17 (wrong-type-argument listp t) (wrong-type-argument listp 17) (wrong-type-argument listp t))"
    );
}

#[test]
fn eval_call_autoloads_before_counting_or_evaluating_arguments() {
    // eval.c:eval_sub calls Fautoload_do_load, then retries the original
    // callee.  Each fixture is loaded through the ordinary file loader.
    let root = std::env::temp_dir().join(format!(
        "emaxx resolution {}",
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&root).unwrap();
    for (file, symbol, definition, body, expected, macro_kind) in [
        (
            "ordinary.el",
            "call-order-target",
            "(defun call-order-target (value) value)",
            "(list (call-order-target (progn (setq resolution-log (cons 'argument resolution-log)) 42)) (reverse resolution-log))",
            "(42 (loaded argument))",
            "nil",
        ),
        (
            "signals.el",
            "call-order-error",
            "(error \"resolution fixture error\")",
            "(list (condition-case e (call-order-error (setq resolution-log (cons 'argument resolution-log))) (error (car e))) (reverse resolution-log))",
            "(error (loaded))",
            "nil",
        ),
        (
            "missing definition.el",
            "call-order-missing",
            "nil",
            "(list (condition-case e (call-order-missing (setq resolution-log (cons 'argument resolution-log))) (error (car e))) (reverse resolution-log))",
            "(error (loaded))",
            "nil",
        ),
        (
            "subr alias.el",
            "call-order-subr",
            "(defalias 'call-order-subr (symbol-function 'cons))",
            "(list (condition-case e (call-order-subr (setq resolution-log (cons 'argument resolution-log))) (error e)) (reverse resolution-log))",
            "((wrong-number-of-arguments call-order-subr 1) (loaded))",
            "nil",
        ),
        (
            "macro.el",
            "call-order-macro",
            "(defmacro call-order-macro (&rest values) (car values))",
            "(list (condition-case e (eval '(call-order-macro 42 . 17)) (error e)) (reverse resolution-log))",
            "((wrong-type-argument listp 17) (loaded))",
            "'macro",
        ),
    ] {
        let path = root.join(file);
        std::fs::write(
            &path,
            format!("(setq resolution-log (cons 'loaded resolution-log))\n{definition}\n"),
        )
        .unwrap();
        let quoted_path = Value::string(path.to_str().unwrap()).to_string();
        let program = format!(
            "(defvar resolution-log nil)
             (autoload '{symbol} {quoted_path} nil nil {macro_kind})
             (let ((resolution-log nil)) {body})"
        );
        assert_eq!(eval_str(&program).to_string(), expected, "{program}");
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn eval_call_checks_minimum_before_side_effects_including_subr_aliases() {
    for callee in ["setcar", "argument-count-alias"] {
        let program = format!(
            "(progn
               (defalias 'argument-count-alias (symbol-function 'setcar))
               (let ((seen nil))
                 (list (condition-case e
                           ({callee} (progn (setq seen t) (cons 1 2)))
                         (error e))
                       seen)))"
        );
        assert_eq!(
            eval_str(&program).to_string(),
            format!("((wrong-number-of-arguments {callee} 1) nil)")
        );
    }
}

#[test]
fn eval_call_fixed_subrs_read_cdr_after_evaluation_and_fill_optional_positions() {
    for (program, expected) in [
        (
            r#"(setq form '(cons (progn (setcdr (cdr form) (list 3)) 1) 2))
             (eval form)"#,
            "(1 . 3)",
        ),
        (
            r#"(setq form '(substring
                          (progn (setcdr (cddr form) (list 3)) "abcdef") 1))
             (eval form)"#,
            "\"bc\"",
        ),
        (
            r#"(setq form '(cons (progn (setcdr (cdr form) 17) 1) 2))
             (condition-case e (eval form) (error e))"#,
            "(wrong-type-argument listp 17)",
        ),
        (
            r#"(defalias 'argument-cons-alias (symbol-function 'cons))
             (setq form '(argument-cons-alias
                          (progn (setcdr (cdr form) (list 3)) 1) 2))
             (eval form)"#,
            "(1 . 3)",
        ),
    ] {
        assert_eq!(eval_str(program).to_string(), expected, "{program}");
    }
}

#[test]
fn eval_call_variable_subrs_and_lambdas_keep_original_bounds() {
    for (program, expected) in [
        (
            r#"(setq form '(list
                          (progn (setcdr (cddr form) (list 3 4 5 6 7 8 9 10 11 12)) 1)
                          2))
             (eval form)"#,
            "(1 2)",
        ),
        (
            r#"(setq form '(list
                          (progn (setcdr (last form) (list 10 11 12)) 1)
                          2 3 4 5 6 7 8 9))
             (eval form)"#,
            "(1 2 3 4 5 6 7 8 9)",
        ),
        (
            r#"(setq form '(list (progn (setcdr (cddr form) nil) 1) 2 3))
             (eval form)"#,
            "(1 2)",
        ),
        (
            r#"(setq form '((lambda (&rest x) x)
                          (progn (setcdr (cddr form) nil) 1) 2 3))
             (eval form)"#,
            "(1 2 nil)",
        ),
        (
            r#"(setq form '((lambda (&rest x) x)
                          (progn (setcdr (cddr form) nil) 1) 2 3 4 5 6 7 8 9))
             (eval form)"#,
            "(1 2 nil nil nil nil nil nil nil)",
        ),
        (
            r#"(setq form '(list (progn (setcdr (cddr form) 17) 1) 2 3))
             (eval form)"#,
            "(1 2)",
        ),
        (
            r#"(setq form '((lambda (&rest x) x)
                          (progn (setcdr (cddr form) 17) 1) 2 3))
             (condition-case e (eval form) (error e))"#,
            "(wrong-type-argument listp 17)",
        ),
    ] {
        assert_eq!(eval_str(program).to_string(), expected, "{program}");
    }
}

fn assert_eval_string_ops() {
    assert_eq!(
        eval_str(r#"(concat "hello" " " "world")"#),
        Value::String(SharedText::from_host_str("hello world"))
    );
    assert_eq!(eval_str(r#"(string= "abc" "abc")"#), Value::T);
    assert_eq!(eval_str(r#"(string= "abc" "def")"#), Value::Nil);
    assert_eq!(eval_str(r#"(string= "4" nil)"#), Value::Nil);
    assert_eq!(eval_str(r#"(string= nil nil)"#), Value::T);
    assert_eq!(eval_str(r#"(string< 'a 'b)"#), Value::T);
    assert_eq!(eval_str(r#"(length "hello")"#), Value::Integer(5));
    assert_string_value(eval_str(r#"(reverse "stressed")"#), "desserts");
    assert_string_value(eval_str(r#"(nreverse "drawer")"#), "reward");
    assert_string_value(eval_str(r#"(substring-no-properties "hello" 1 4)"#), "ell");
    assert_string_value(eval_str(r#"(substring "hello" 0 -1)"#), "hell");
    assert_eq!(
        eval_str(r#"(substring [255 99 98 97] 1 4)"#),
        Value::vector([Value::Integer(99), Value::Integer(98), Value::Integer(97),])
    );
    assert_eq!(eval_str(r#"(string-to-number "1e-1")"#), Value::float(0.1));
    assert_eq!(
        eval_str(r#"(string-to-number ".1..e1")"#),
        Value::float(0.1)
    );
    assert_eq!(
        eval_str(r#"(string-to-number "1e+1.1")"#),
        Value::float(10.0)
    );
    assert_eq!(
        eval_str(r#"(string-to-number "ffzz" 16)"#),
        Value::Integer(255)
    );
    assert_eq!(
        eval_str(r#"(int-to-string 12345)"#),
        Value::String(SharedText::from_host_str("12345"))
    );
    assert_string_value(
        eval_str(r#"(internal--format-docstring-line "Return non-nil if %S is ready." 'object)"#),
        "Return non-nil if object is ready.",
    );
    assert_string_value(
        eval_str(r#"(replace-regexp-in-string "\\([a-z]+\\)" "<\\1>" "abc 123")"#),
        "<abc> 123",
    );
    assert_string_value(
        eval_str(r#"(replace-regexp-in-string "[0-9]+" "x" "a1b22" t t)"#),
        "axbx",
    );
    assert_eq!(
        eval_str(
            r#"(progn
                 (string-match "\\(before\\)" "before")
                 (let ((saved (match-data)))
                   (list
                    (replace-regexp-in-string
                     "x\\([0-9]+\\)"
                     (lambda (matched) (match-string 1 matched))
                     "pre x42 post")
                    (equal (match-data) saved))))"#,
        ),
        Value::list([
            Value::String(SharedText::from_host_str("pre 42 post")),
            Value::T
        ])
    );
    assert_string_value(
        eval_str(r#"(subst-char-in-string ?/ ?! "/home/me/src")"#),
        "!home!me!src",
    );
    assert_eq!(
        eval_str(
            r#"(let ((s (copy-sequence "a/b/c")))
                     (and (eq (subst-char-in-string ?/ ?! s t) s)
                          (string= s "a!b!c")))"#
        ),
        Value::T
    );
    assert_string_value(
        eval_str(
            r#"(replace-regexp-in-string "%[[:xdigit:]][[:xdigit:]]"
                                              (lambda (_match) "/")
                                              "file:///tmp/a%20b"
                                              t t)"#,
        ),
        "file:///tmp/a/b",
    );
    assert_string_value(
        eval_str(
            r#"(replace-regexp-in-string "\\`\\([ACMHSs]-\\)*"
                                              "\\&down-"
                                              "S-mouse-2"
                                              t)"#,
        ),
        "S-down-mouse-2",
    );
    assert_eq!(
        // `string-join' is GNU Elisp owned by emacs-lisp/subr-x.el.
        eval_str_with_upstream_batch_feature("subr-x", r#"(string-join '("foo" "bar" "zot") " ")"#,),
        Value::String(SharedText::from_host_str("foo bar zot"))
    );
    assert_eq!(
        eval_str(r#"(equal (mapcar #'reverse '("abc" "abd")) '("cba" "dba"))"#),
        Value::T
    );
    assert_eq!(
        eval_str(r#"(compiled-function-p (lambda (x) x))"#),
        Value::Nil
    );
    assert_eq!(
        eval_str(r#"(equal (sort '(3 1 2) :lessp #'< :in-place t) '(1 2 3))"#),
        Value::T
    );
    // fns.c:Fsort takes a positional predicate only in the two-argument
    // call; with keywords after it, the argument list is invalid.
    assert_eq!(
        eval_str(
            r#"(equal (condition-case err (sort '(3 1 2) #'< :in-place t) (error err))
                      '(error "Invalid argument list"))"#
        ),
        Value::T
    );
    assert_eq!(
        // `isearch-no-upper-case-p' and its search policy are GNU Elisp
        // owned by isearch.el.
        eval_str_with_upstream_batch_feature(
            "isearch",
            r#"(list (isearch-no-upper-case-p "abc" t)
                         (isearch-no-upper-case-p "Abc" t)
                         (isearch-no-upper-case-p "A\\b" t)
                         (isearch-no-upper-case-p "[:upper:]" t)
                         (with-temp-buffer
                           (insert "a A")
                           (goto-char (point-min))
                           (let ((search-spaces-regexp search-whitespace-regexp))
                             (re-search-forward "a   a" nil t))))"#
        ),
        Value::list([
            Value::T,
            Value::Nil,
            Value::Nil,
            Value::T,
            Value::Integer(4),
        ])
    );
}

#[test]
fn eval_string_ops() {
    run_large_stack_test(assert_eval_string_ops);
}

#[test]
fn reader_printer_and_string_to_number_share_gnu_special_float_syntax() {
    let positive_infinity = eval_str(r#"(string-to-number "1.0e+INFjunk")"#);
    assert!(matches!(positive_infinity.kind(), Kind::Float(value) if value.get() == f64::INFINITY));
    let negative_infinity = eval_str(r#"(string-to-number "-2.e+INF")"#);
    assert!(
        matches!(negative_infinity.kind(), Kind::Float(value) if value.get() == f64::NEG_INFINITY)
    );

    let positive_nan = eval_str(r#"(string-to-number "2.e+NaNjunk")"#);
    assert!(
        matches!(positive_nan.kind(), Kind::Float(value) if value.is_nan() && value.is_sign_positive())
    );
    let negative_nan = eval_str(r#"(string-to-number "-2.e+NaN")"#);
    assert!(
        matches!(negative_nan.kind(), Kind::Float(value) if value.is_nan() && value.is_sign_negative())
    );

    assert_eq!(
        eval_str(r#"(string-to-number "1e-INF")"#),
        Value::Integer(1)
    );
    assert_eq!(eval_str("'1e-INF"), Value::Symbol("1e-INF".into()));
    assert!(
        matches!(eval_str("1e+INF").kind(), Kind::Float(value) if value.get() == f64::INFINITY)
    );
    assert_string_value(eval_str(r#"(prin1-to-string (intern "1e-INF"))"#), "1e-INF");
    assert_string_value(
        eval_str(r#"(prin1-to-string (intern "1e+INF"))"#),
        r"\1e+INF",
    );
}

#[test]
fn string_match_failure_preserves_existing_match_data() {
    let value = eval_str(
        r#"
            (progn
              (string-match "a\\(b\\)" "ab")
              (string-match "z" "ab")
              (match-string 1 "ab"))
            "#,
    );
    assert_eq!(
        primitives::string_text(&value).expect("match-string result"),
        "b"
    );
}

#[test]
fn posix_string_match_chooses_longest_match_and_honors_inhibit_modify() {
    assert_eq!(
        eval_str(
            r#"(progn
                 (posix-string-match "\\(a\\|aa\\)\\(a*\\)" "xaaa" 1)
                 (let ((longest (list (match-beginning 0) (match-end 0)
                                      (match-beginning 1) (match-end 1)
                                      (match-beginning 2) (match-end 2))))
                   (string-match "z" "z")
                   (posix-string-match "\\(a\\|aa\\)" "aa" nil t)
                   (list longest (match-beginning 0) (match-end 0))))"#,
        ),
        Value::list([
            Value::list([
                Value::Integer(1),
                Value::Integer(4),
                Value::Integer(1),
                Value::Integer(2),
                Value::Integer(2),
                Value::Integer(4),
            ]),
            Value::Integer(0),
            Value::Integer(1),
        ])
    );
}

#[test]
fn string_match_treats_reversed_bracket_ranges_as_empty() {
    assert_eq!(
        eval_str(
            r#"(list (string-match "[z-a]" "z")
                         (string-match "[az-c]" "a")
                         (string-match "[az-c]" "z")
                         (string-match "[^z-a]" "z")
                         (string-match "[^az-c]" "a")
                         (string-match "[^az-c]" "z"))"#
        ),
        Value::list([
            Value::Nil,
            Value::Integer(0),
            Value::Nil,
            Value::Integer(0),
            Value::Nil,
            Value::Integer(0),
        ])
    );
}

#[test]
fn string_match_handles_leading_hyphen_bracket_ranges() {
    assert_eq!(
        eval_str(
            r#"(list (string-match "[--/]" ".")
                     (string-match "[--/]" "a")
                     (string-match "[^---]" "-ab")
                     (string-match "X[^---]Y" "X-YXaYXbY"))"#
        ),
        Value::list([
            Value::Integer(0),
            Value::Nil,
            Value::Integer(1),
            Value::Integer(3),
        ])
    );
}

#[test]
fn string_match_handles_leading_closing_bracket_ranges() {
    assert_eq!(
        eval_str(
            r#"(list (string-match "[]-a]" "^")
                     (string-match "[]-a]" "b")
                     (string-match "[^]-~]" "^")
                     (string-match "[^]-~]" "!"))"#
        ),
        Value::list([Value::Integer(0), Value::Nil, Value::Nil, Value::Integer(0),])
    );
}

#[test]
fn string_match_treats_incomplete_posix_class_openers_as_literal_members() {
    assert_eq!(
        eval_str(
            r#"(let ((regexp "[ \t\n[:?;{=*/%&|,<>!@+-]"))
                 (mapcar (lambda (string) (string-match-p regexp string))
                         '("[" ":" "x" "-")))"#
        ),
        Value::list([
            Value::Integer(0),
            Value::Integer(0),
            Value::Nil,
            Value::Integer(0),
        ])
    );
}

#[test]
fn string_match_rejects_complete_malformed_posix_classes() {
    assert_eq!(
        eval_str(
            r#"
                (list
                 (string-match "[[:alpha:]]" "a")
                 (string-match "[x[:y]]" "x]")
                 (condition-case err
                     (string-match "[[:unknown:]]" "x")
                   (invalid-regexp (list (car err) (cadr err))))
                 (condition-case err
                     (string-match "a[[:]:]]b" "ab")
                   (invalid-regexp (list (car err) (cadr err)))))
                "#,
        ),
        Value::list([
            Value::Integer(0),
            Value::Integer(0),
            Value::list([
                Value::Symbol("invalid-regexp".into()),
                Value::String(SharedText::from_host_str("Invalid character class name")),
            ]),
            Value::list([
                Value::Symbol("invalid-regexp".into()),
                Value::String(SharedText::from_host_str("Invalid character class name")),
            ]),
        ])
    );
}

#[test]
fn string_match_reports_ascii_and_multibyte_capture_positions_in_characters() {
    assert_eq!(
        eval_str(
            r#"
            (list
             (progn
               (string-match "\\(b+\\)" "aaabbb")
               (match-data))
             (progn
               (string-match "\\(β+\\)" "ééββ")
               (match-data)))
            "#,
        ),
        Value::list([
            Value::list([
                Value::Integer(3),
                Value::Integer(6),
                Value::Integer(3),
                Value::Integer(6),
            ]),
            Value::list([
                Value::Integer(2),
                Value::Integer(4),
                Value::Integer(2),
                Value::Integer(4),
            ]),
        ])
    );
}

#[test]
fn newline_inserts_requested_line_breaks() {
    assert_string_value(
        // `newline' is GNU Elisp owned by the dumped simple.el runtime.
        eval_str_with_upstream_batch(
            r#"(with-temp-buffer (insert "a") (newline 2) (insert "b") (buffer-string))"#,
        ),
        "a\n\nb",
    );
}

#[test]
fn completing_read_returns_default_when_typed_input_is_empty() {
    // minibuf.c read_minibuf: DEF applies when a real read submits empty
    // input.  The old test asserted the default with no input source at
    // all -- an answer GNU never invents (finding 12).
    // `completing-read-function' and RET's `exit-minibuffer' are
    // minibuffer.el's, read as ert-simulate-keys reads.
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "ert-x",
            r#"(ert-simulate-keys "\r"
                 (completing-read "File: " '("one" "two") nil nil nil nil "two"))"#
        ),
        Value::String(SharedText::from_host_str("two"))
    );
}

#[test]
fn completing_read_returns_typed_candidate() {
    // The replaced test pinned pure invention: the first candidate out of
    // thin air, which GNU never does (it reads or signals).
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "ert-x",
            r#"(ert-simulate-keys "two\r" (completing-read "File: " '("one" "two")))"#
        ),
        Value::String(SharedText::from_host_str("two"))
    );
}

#[test]
fn re_search_failure_preserves_existing_match_data() {
    let value = eval_str(
        r#"
            (with-temp-buffer
              (insert "ab")
              (goto-char (point-min))
              (re-search-forward "a\\(b\\)")
              (re-search-forward "z" nil t)
              (match-string 1))
            "#,
    );
    assert_eq!(
        primitives::string_text(&value).expect("match-string result"),
        "b"
    );
}

#[test]
fn re_search_forward_respects_limit_argument() {
    let value = eval_str(
        r#"
            (with-temp-buffer
              (insert "ab ab")
              (goto-char (point-min))
              (re-search-forward "a\\(b\\)")
              (goto-char (point-min))
              (list (re-search-forward "a\\(b\\)" 2 t)
                    (match-string 1)))
            "#,
    );
    let items = value.to_vec().unwrap();
    assert_eq!(items[0], Value::Nil);
    assert_eq!(primitives::string_text(&items[1]).unwrap(), "b");
}

#[test]
fn search_spaces_regexp_binding_crosses_function_calls() {
    assert_eq!(
        eval_str(
            r#"(progn
                 (defun emaxx-test-search-spaces ()
                   (with-temp-buffer
                     (insert "a \n\t b")
                     (goto-char (point-min))
                     (re-search-forward "a b" nil t)))
                 (let ((search-spaces-regexp "\\s-+"))
                   (list (special-variable-p 'search-spaces-regexp)
                         (emaxx-test-search-spaces))))"#
        ),
        Value::list([Value::T, Value::Integer(7)])
    );
}

#[test]
fn re_search_forward_honors_nested_point_assertion_at_search_start() {
    assert_eq!(
        eval_str(
            r#"(with-temp-buffer
                 (insert "xxx| rev *>temp")
                 (goto-char 4)
                 (list
                  (re-search-forward
                   "\\(?:\\=\\|[^*]\\|\\S-\\*\\)\\(|\\)" nil t)
                  (match-beginning 0)
                  (match-beginning 1)
                  (match-end 0)))"#,
        ),
        Value::list([
            Value::Integer(5),
            Value::Integer(4),
            Value::Integer(4),
            Value::Integer(5),
        ])
    );
}

#[test]
fn re_search_forward_respects_positive_count_argument() {
    assert_eq!(
        eval_str(
            r#"
                (with-temp-buffer
                  (insert "a\nb\nc\n")
                  (goto-char (point-min))
                  (list (re-search-forward "^[abc]" nil t 2)
                        (match-beginning 0)
                        (point)))
                "#
        ),
        Value::list([Value::Integer(4), Value::Integer(3), Value::Integer(4),])
    );
}

#[test]
fn re_search_forward_count_zero_sets_empty_match_at_point() {
    assert_eq!(
        eval_str(
            r#"
                (with-temp-buffer
                  (insert "a\nb\n")
                  (goto-char (point-min))
                  (list (re-search-forward "^[ab]" nil t 0)
                        (point)
                        (match-beginning 0)
                        (match-end 0)))
                "#
        ),
        Value::list([
            Value::Integer(1),
            Value::Integer(1),
            Value::Integer(1),
            Value::Integer(1),
        ])
    );
}

#[test]
fn re_search_forward_negative_count_searches_backward() {
    assert_eq!(
        eval_str(
            r#"
                (with-temp-buffer
                  (insert "a\nb\n")
                  (goto-char (point-max))
                  (list (re-search-forward "^[ab]" nil t -1)
                        (point)
                        (match-beginning 0)
                        (match-end 0)))
                "#
        ),
        Value::list([
            Value::Integer(3),
            Value::Integer(3),
            Value::Integer(3),
            Value::Integer(4),
        ])
    );
}

#[test]
fn re_search_backward_negative_count_searches_forward() {
    assert_eq!(
        eval_str(
            r#"
                (with-temp-buffer
                  (insert "a\nb\n")
                  (goto-char (point-min))
                  (list (re-search-backward "^[ab]" nil t -1)
                        (point)
                        (match-beginning 0)
                        (match-end 0)))
                "#
        ),
        Value::list([
            Value::Integer(2),
            Value::Integer(2),
            Value::Integer(1),
            Value::Integer(2),
        ])
    );
}

#[test]
fn re_search_backward_clamps_below_min_bound() {
    assert_eq!(
        eval_str(
            r#"
                (with-temp-buffer
                  (insert "foo")
                  (goto-char (point-max))
                  (list (re-search-backward "foo" -100 t)
                        (point)
                        (match-beginning 0)
                        (match-end 0)))
                "#
        ),
        Value::list([
            Value::Integer(1),
            Value::Integer(1),
            Value::Integer(1),
            Value::Integer(4),
        ])
    );
}

#[test]
fn match_string_no_properties_reads_existing_match_data() {
    let value = eval_str(
        r#"
            (progn
              (string-match "a\\(b\\)" "ab")
              (match-string-no-properties 1 "ab"))
            "#,
    );
    assert_eq!(
        primitives::string_text(&value).expect("match-string-no-properties result"),
        "b"
    );
}

#[test]
fn eval_list_ops() {
    assert_eq!(eval_str("(car '(1 2 3))"), Value::Integer(1));
    assert_eq!(eval_str("(cadr '(1 2 3))"), Value::Integer(2));
    assert_eq!(
        eval_str("(cddr '(1 2 3))"),
        Value::list([Value::Integer(3)])
    );
    assert_eq!(eval_str("(identity 'ok)"), Value::Symbol("ok".into()));
    assert_eq!(eval_str("(length '(1 2 3))"), Value::Integer(3));
}

#[test]
fn dlet_binds_values_for_evalled_body_forms() {
    assert_eq!(
        eval_str(
            "(dlet ((day \"25\") (month \"10\") (year \"1917\"))
                   (mapconcat #'eval '(year \"-\" month \"-\" day) \"\"))"
        ),
        Value::String(SharedText::from_host_str("1917-10-25"))
    );
}

#[test]
fn eval_symbol_with_escaped_trailing_space() {
    assert_eq!(eval_str("'GNU\\ "), Value::Symbol("GNU ".into()));
    assert_eq!(eval_str("(eq 'GNU\\  'GNU\\ )"), Value::T);
}

#[test]
fn eval_font_get_returns_xlfd_foundry_symbol() {
    assert_eq!(
        eval_str(
            "(equal (font-get (font-spec :name \"-GNU -FreeSans-semibold-italic-normal-*-*-*-*-*-*-0-iso10646-1\") :foundry) 'GNU\\ )"
        ),
        Value::T
    );
}

#[test]
fn eval_buffer_ops() {
    let mut interp = Interpreter::new();
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(let ((original (current-buffer))
                     (test-buffer (get-buffer-create " *eval-buffer-ops*")))
                 (unwind-protect
                     (progn
                       (set-buffer test-buffer)
                       (erase-buffer)
                       (insert "hello")
                       (list (point) (string-equal (buffer-string) "hello")))
                   (set-buffer original)
                   (kill-buffer test-buffer)))"#,
        ),
        Value::list([Value::Integer(6), Value::T])
    );
}

#[test]
fn c_mode_matches_gnu_comment_and_modeline_defaults() {
    assert_eq!(
        eval_str_with_upstream_batch(
            r#"
                (with-temp-buffer
                  (c-mode)
                  ;; GNU 30.2 owns `c-mode' in progmodes/cc-mode.el.  Its
                  ;; `c-update-modeline' appends the active block-comment and
                  ;; electric-indent flags to the derived mode's base name.
                  (equal
                   (list major-mode mode-name comment-start comment-end
                         comment-start-skip comment-end-skip comment-use-syntax
                         comment-style comment-multi-line)
                   '(c-mode "C/*l" "/* " " */"
                     "\\(?://+\\|/\\*+\\)\\s *"
                     nil undecided indent t)))
                "#
        ),
        Value::T
    );
}

#[test]
fn js_mode_sets_electric_layout_defaults() {
    assert_eq!(
        eval_str_with_upstream_batch(
            r#"
                (with-temp-buffer
                  (js-mode)
                  (list c-basic-offset
                        (cdr (assq ?{ electric-layout-rules))
                        (cdr (assq ?} electric-layout-rules))
                        (memq ?{ electric-indent-chars)))
                "#
        ),
        Value::list([
            // GNU 30.2 leaves CC Mode's `c-basic-offset' at 2 here;
            // `js-indent-level' is the separate JavaScript default of 4.
            Value::Integer(2),
            Value::Symbol("after".into()),
            Value::Symbol("before".into()),
            Value::list([
                Value::Integer('{' as i64),
                Value::Integer('}' as i64),
                Value::Integer('(' as i64),
                Value::Integer(')' as i64),
                Value::Integer(':' as i64),
                Value::Integer(';' as i64),
                Value::Integer(',' as i64),
                Value::Integer('\n' as i64),
            ]),
        ])
    );
}

#[test]
fn emacs_lisp_mode_sets_minimal_font_lock_defaults() {
    assert_eq!(
        eval_str_with_upstream_batch(
            r#"
                (with-temp-buffer
                  (emacs-lisp-mode)
                  (insert ";x\n")
                  (equal
                   (list major-mode (car mode-name) comment-start comment-end
                         comment-use-syntax
                         (equal (car font-lock-defaults)
                                '(lisp-el-font-lock-keywords
                                  lisp-el-font-lock-keywords-1
                                  lisp-el-font-lock-keywords-2))
                         (nth 4 (syntax-ppss 3)))
                   '(emacs-lisp-mode "ELisp" ";" "" t t t)))
                "#
        ),
        Value::T
    );
}

#[test]
fn eval_ert_deftest_and_run() {
    // `ert-deftest' and `should' are GNU Elisp owners in ert.el.  The host
    // only supplies the C/Rust substrate and the test-result bridge.
    let (_permit, mut interp) = upstream_batch_interpreter_with_features(&["ert"]);
    eval_str_with(
        &mut interp,
        r#"
            (ert-deftest basic-insert ()
              (with-temp-buffer
                (insert "hello")
                (should (= (point) 6))
                (should (string= (buffer-string) "hello"))))
            "#,
    );
    let (passed, failed, total) = interp.run_ert_tests();
    assert_eq!(total, 1);
    assert_eq!(passed, 1);
    assert_eq!(failed, 0);
}

#[test]
fn ert_resource_file_uses_test_defining_file_during_execution() {
    // `ert-deftest' and `ert-resource-file' are GNU Elisp owners in ert.el
    // and ert-x.el.  Run those real owners over the C/Rust load-file state.
    let (_permit, mut interp) = upstream_batch_interpreter_with_features(&["ert", "ert-x"]);
    let temp_root = std::fs::canonicalize("/tmp").expect("canonical temporary directory");
    let test_file = temp_root
        .join("sample-pcmpl-linux-tests.el")
        .to_string_lossy()
        .into_owned();
    let expected = temp_root
        .join("sample-pcmpl-linux-resources/fs")
        .to_string_lossy()
        .into_owned();
    interp.set_current_load_file(Some(test_file.clone()));
    interp.set_symbol_value_key(
        symbol_key!("current-load-list"),
        Value::list([Value::String(SharedText::new(test_file.clone()))]),
    );
    eval_str_with(
        &mut interp,
        &format!(
            r#"
                (ert-deftest ert-resource-file-keeps-defining-file ()
                  (should (string= (ert-resource-file "fs") "{expected}")))
                "#
        ),
    );
    interp.set_symbol_value_key(symbol_key!("current-load-list"), Value::Nil);
    interp.set_current_load_file(None);
    assert_eq!(
        eval_str_with(
            &mut interp,
            "(progn
               (funcall
                (ert-test-body
                 (ert-get-test 'ert-resource-file-keeps-defining-file)))
               t)",
        ),
        Value::T
    );
}

#[test]
fn native_message_log_limit_matches_gnu_xdisp_value_cell_contract() {
    assert_eq!(
        eval_str(
            "(progn
               (defalias 'sample-read-message-log-max
                 (function (lambda () message-log-max)))
               (list (boundp 'message-log-max)
                     message-log-max
                     (special-variable-p 'message-log-max)
                     (let ((message-log-max 7))
                       (sample-read-message-log-max))
                     message-log-max))"
        ),
        Value::list([
            Value::T,
            Value::Integer(1000),
            Value::T,
            Value::Integer(7),
            Value::Integer(1000),
        ])
    );
}

#[test]
fn macroexp_file_name_survives_nested_ert_macro_expansion() {
    let (_permit, mut interp) = upstream_batch_interpreter_with_features(&["ert"]);
    let test_file = "/tmp/sample-nested-resource-tests.el";
    interp.set_current_load_file(Some(test_file.into()));
    interp.set_symbol_value_key(
        symbol_key!("current-load-list"),
        Value::list([Value::String(SharedText::from_host_str(test_file))]),
    );
    eval_str_with(
        &mut interp,
        &format!(
            r#"
                (defmacro sample-test-call-site-file ()
                  `(quote ,(macroexp-file-name)))
                (ert-deftest macroexp-file-name-keeps-defining-file ()
                  (should (string= (sample-test-call-site-file) "{test_file}")))
                "#
        ),
    );
    interp.set_symbol_value_key(symbol_key!("current-load-list"), Value::Nil);
    interp.set_current_load_file(None);
    assert_eq!(
        eval_str_with(
            &mut interp,
            "(type-of
               (ert-run-test
                (ert-get-test 'macroexp-file-name-keeps-defining-file)))",
        ),
        Value::symbol("ert-test-passed")
    );
}

#[test]
fn keyword_symbols_self_evaluate() {
    assert_eq!(eval_str(":default"), Value::Symbol(":default".into()));
}

#[test]
fn defconst_binds_global_like_defvar() {
    let mut interp = Interpreter::new();
    assert_eq!(
        eval_str_with(&mut interp, "(defconst sample-constant 42)"),
        Value::symbol("sample-constant")
    );
    assert_eq!(
        eval_str_with(&mut interp, "sample-constant"),
        Value::Integer(42)
    );
}

#[test]
fn defconst_reinitializes_existing_binding() {
    assert_eq!(
        eval_str("(progn (defvar sample-constant 1) (defconst sample-constant 2) sample-constant)"),
        Value::Integer(2)
    );
}

#[test]
fn defvar_without_initializer_keeps_variable_void() {
    let mut interp = Interpreter::new();
    assert_eq!(
        eval_str_with(&mut interp, "(defvar sample-unbound)"),
        Value::symbol("sample-unbound")
    );
    assert_eq!(
        eval_str_with(&mut interp, "(boundp 'sample-unbound)"),
        Value::Nil
    );
    assert_eq!(
        eval_str_with(
            &mut interp,
            "(condition-case err sample-unbound (void-variable (car err)))",
        ),
        Value::symbol("void-variable")
    );
}

#[test]
fn missing_function_and_variable_cells_signal_distinct_conditions() {
    assert_eq!(
        eval_str(
            r#"(list
                 (condition-case err
                     emaxx-test-unbound
                   (void-variable (list (car err) (cadr err))))
                 (condition-case err
                     (emaxx-test-unbound)
                   (void-function (list (car err) (cadr err)))))"#
        ),
        Value::list([
            Value::list([
                Value::symbol("void-variable"),
                Value::symbol("emaxx-test-unbound"),
            ]),
            Value::list([
                Value::symbol("void-function"),
                Value::symbol("emaxx-test-unbound"),
            ]),
        ])
    );
}

#[test]
fn preloaded_list_processes_keeps_lisp_policy_over_native_process_records() {
    assert_eq!(
        eval_str_with_upstream_batch(
            r#"(let ((process
                       (make-pipe-process
                        :name "emaxx-process-list"
                        :buffer (current-buffer)
                        :noquery nil)))
                 (unwind-protect
                     (list
                      (list-processes t)
                      (with-current-buffer "*Process List*"
                        (string-match-p "emaxx-process-list"
                                        (buffer-string))))
                   (delete-process process)))"#
        ),
        Value::list([Value::Nil, Value::Integer(0)])
    );
}

#[test]
fn frame_c_default_frame_alist_is_bound_nil_and_special() {
    assert_eq!(
        eval_str(
            "(list (boundp 'default-frame-alist)
                   default-frame-alist
                   (special-variable-p 'default-frame-alist))"
        ),
        Value::list([Value::T, Value::Nil, Value::T])
    );
}

#[test]
fn defvar_nil_initializer_binds_variable() {
    let mut interp = Interpreter::new();
    assert_eq!(
        eval_str_with(&mut interp, "(defvar sample-nil-bound (if nil 1))"),
        Value::symbol("sample-nil-bound")
    );
    assert_eq!(
        eval_str_with(&mut interp, "(boundp 'sample-nil-bound)"),
        Value::T
    );
    assert_eq!(eval_str_with(&mut interp, "sample-nil-bound"), Value::Nil);
}

#[test]
fn file_remote_p_parses_tramp_style_names() {
    assert_eq!(
        // `file-remote-p' is GNU Elisp owned by files.el and is present in
        // GNU's dumped batch image.
        eval_str_with_upstream_batch(
            r#"(list
                     (file-remote-p "/ssh:user@host:/tmp/x")
                     (file-remote-p "/ssh:user@host:/tmp/x" 'method)
                     (file-remote-p "/ssh:user@host:/tmp/x" 'user)
                     (file-remote-p "/ssh:user@host:/tmp/x" 'host)
                     (file-remote-p "/ssh:user@host:/tmp/x" 'localname)
                     (file-remote-p "/mock::/tmp/x" 'method)
                     (file-remote-p "/mock::/tmp/x" 'localname))"#,
        ),
        Value::list([
            Value::String(SharedText::from_host_str("/ssh:user@host:")),
            Value::String(SharedText::from_host_str("ssh")),
            Value::String(SharedText::from_host_str("user")),
            Value::String(SharedText::from_host_str("host")),
            Value::String(SharedText::from_host_str("/tmp/x")),
            Value::String(SharedText::from_host_str("mock")),
            Value::String(SharedText::from_host_str("/tmp/x")),
        ])
    );
    assert_eq!(
        // `file-local-name' is defined immediately after `file-remote-p' by
        // the same GNU Elisp owner.  Exercise the reconstructed dumped owner,
        // not a file-less host interpreter.
        eval_str_with_upstream_batch(
            r#"(list
                     (file-local-name "/tmp/local")
                     (file-local-name "/ssh:user@host:/tmp/x"))"#,
        ),
        Value::list([
            Value::String(SharedText::from_host_str("/tmp/local")),
            Value::String(SharedText::from_host_str("/tmp/x")),
        ])
    );
}

#[test]
fn file_name_handlers_honor_precedence_operations_and_inhibition() {
    assert_eq!(
        eval_str(
            r#"(progn
                 (put 'emaxx-handler-late 'operations '(copy-file))
                 (let ((file-name-handler-alist
                        '(("^/ssh:" . emaxx-handler-broad)
                          ("host:" . emaxx-handler-late))))
                   (list
                    (find-file-name-handler
                     "/ssh:user@host:/tmp" 'copy-file)
                    (find-file-name-handler
                     "/ssh:user@host:/tmp" 'start-file-process)
                    (let ((inhibit-file-name-operation 'copy-file)
                          (inhibit-file-name-handlers
                           '(emaxx-handler-late)))
                      (find-file-name-handler
                       "/ssh:user@host:/tmp" 'copy-file))
                    (let ((inhibit-file-name-operation
                           'start-file-process)
                          (inhibit-file-name-handlers
                           '(emaxx-handler-late)))
                      (find-file-name-handler
                       "/ssh:user@host:/tmp" 'copy-file)))))"#,
        ),
        Value::list([
            Value::symbol("emaxx-handler-late"),
            Value::symbol("emaxx-handler-broad"),
            Value::symbol("emaxx-handler-broad"),
            Value::symbol("emaxx-handler-late"),
        ])
    );
}

#[test]
fn file_name_handler_lookup_matches_gnu_short_circuiting_and_identity() {
    // The same source was executed through both editors' normal CLIs;
    // fileio.c:Ffind_file_name_handler supplies the order and Fmemq tests.
    // Change names and paths as well as the malformed/cyclic contents.
    let program = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/fixtures/file-name-handler-lookup.el"
    ));
    for (prefix, pattern, directory) in [
        ("audit", "needle", "/dir/"),
        ("lookup-alternative", "target-73", "/another-directory/"),
    ] {
        let source = program
            .replace("audit", prefix)
            .replace("needle", pattern)
            .replace("/dir/", directory);
        let symbol = |suffix| Value::symbol(&format!("{prefix}-handler-{suffix}"));
        assert_eq!(
            eval_str(&source),
            Value::list([
                symbol("a"),
                Value::Nil,
                Value::Nil,
                Value::list([
                    Value::symbol("invalid-regexp"),
                    Value::string("Unmatched [ or [^"),
                ]),
                symbol("a"),
                Value::T,
                symbol("d"),
                Value::Nil,
                symbol("a"),
                Value::list([Value::Nil, Value::Nil]),
            ]),
            "{prefix}"
        );
    }
}

#[test]
fn file_name_handler_repeated_lookup_returns_the_same_handler() {
    let mut interp = crate::test_support::initialized_gnu_early_lisp_interpreter();
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(let ((file-name-handler-alist
                      '(("cache-target" . emaxx-cache-handler))))
                 (list (find-file-name-handler
                        "/tmp/cache-target" 'file-exists-p)
                       (find-file-name-handler
                        "/tmp/cache-target" 'file-exists-p)))"#,
        ),
        Value::list([
            Value::symbol("emaxx-cache-handler"),
            Value::symbol("emaxx-cache-handler"),
        ])
    );
}

#[test]
fn file_name_handler_lookup_observes_mutation_and_rebinding() {
    assert_eq!(
        eval_str(
            r#"(let* ((entry (cons "cache-one" 'emaxx-cache-first))
                      (file-name-handler-alist (list entry)))
                 (list
                  (find-file-name-handler "/tmp/cache-one" 'file-exists-p)
                  (progn
                    (setcar entry "cache-two")
                    (find-file-name-handler "/tmp/cache-one" 'file-exists-p))
                  (find-file-name-handler "/tmp/cache-two" 'file-exists-p)
                  (let ((file-name-handler-alist
                         '(("cache-two" . emaxx-cache-second))))
                    (find-file-name-handler "/tmp/cache-two" 'file-exists-p))
                  (find-file-name-handler "/tmp/cache-two" 'file-exists-p)
                  (progn
                    (put 'emaxx-cache-first 'operations '(copy-file))
                    (find-file-name-handler "/tmp/cache-two" 'file-exists-p))
                  (find-file-name-handler "/tmp/cache-two" 'copy-file)))"#,
        ),
        Value::list([
            Value::symbol("emaxx-cache-first"),
            Value::Nil,
            Value::symbol("emaxx-cache-first"),
            Value::symbol("emaxx-cache-second"),
            Value::symbol("emaxx-cache-first"),
            Value::Nil,
            Value::symbol("emaxx-cache-first"),
        ])
    );

    // `aset' changes the regexp without replacing its enclosing cons cells;
    // the next lookup must use the current contents.
    assert_eq!(
        eval_str(
            r#"(let* ((pattern (copy-sequence "mutable-a"))
                      (file-name-handler-alist
                       (list (cons pattern 'emaxx-mutable-handler))))
                 (list
                  (find-file-name-handler "/tmp/mutable-a" 'file-exists-p)
                  (progn
                    (aset pattern 8 ?b)
                    (list
                     (find-file-name-handler "/tmp/mutable-a" 'file-exists-p)
                     (find-file-name-handler
                      "/tmp/mutable-b" 'file-exists-p)))))"#,
        ),
        Value::list([
            Value::symbol("emaxx-mutable-handler"),
            Value::list([Value::Nil, Value::symbol("emaxx-mutable-handler")]),
        ])
    );
}

#[test]
fn file_name_handler_lookup_preserves_results_across_unrelated_writes() {
    let mut interp = crate::test_support::initialized_gnu_early_lisp_interpreter();
    let handler = Value::symbol("emaxx-cache-keep-handler");
    // Unrelated cons, function and property mutations leave the selected
    // handler unchanged.
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(progn
                 (setq file-name-handler-alist
                       (list (cons "cache-keep" 'emaxx-cache-keep-handler)))
                 (let ((unrelated (list 1 2 3)))
                   (list (find-file-name-handler "/tmp/cache-keep" 'file-exists-p)
                         (progn
                           (setcar unrelated 4)
                           (setq unrelated (nreverse unrelated))
                           (defun emaxx-cache-keep-unrelated () nil)
                           (put 'emaxx-cache-keep-unrelated 'operations '(copy-file))
                           (find-file-name-handler "/tmp/cache-keep" 'file-exists-p)))))"#,
        ),
        Value::list([handler, handler])
    );

    // Exercise every way the handler's operations property changes:
    // first `put', `setplist' in both directions, and removal of the head
    // pair as `cl-remprop' does it.
    let mut step = |form: &str, expected: Value| {
        assert_eq!(eval_str_with(&mut interp, form), expected, "{form}");
    };
    step(
        r#"(progn (put 'emaxx-cache-keep-handler 'operations '(copy-file))
                  (find-file-name-handler "/tmp/cache-keep" 'file-exists-p))"#,
        Value::Nil,
    );
    step(
        r#"(progn (setplist 'emaxx-cache-keep-handler nil)
                  (find-file-name-handler "/tmp/cache-keep" 'file-exists-p))"#,
        handler,
    );
    step(
        r#"(progn (setplist 'emaxx-cache-keep-handler '(operations (file-exists-p)))
                  (find-file-name-handler "/tmp/cache-keep" 'file-exists-p))"#,
        handler,
    );
    step(
        r#"(find-file-name-handler "/tmp/cache-keep" 'file-exists-p)"#,
        handler,
    );
    step(
        r#"(progn (setplist 'emaxx-cache-keep-handler
                            (cddr (symbol-plist 'emaxx-cache-keep-handler)))
                  (find-file-name-handler "/tmp/cache-keep" 'file-exists-p))"#,
        handler,
    );

    // Keep syntax- and category-dependent patterns covered too. The
    // optional group makes the match independent of the early fixture's
    // table definitions.
    step(
        r#"(let ((file-name-handler-alist
                  (list (cons "\\(?:\\cl\\)?" 'emaxx-cache-keep-handler))))
             (list (find-file-name-handler "/tmp/cache-keep" 'file-exists-p)
                   (find-file-name-handler "/tmp/cache-keep" 'file-exists-p)))"#,
        Value::list([handler, handler]),
    );
    step(
        r#"(let ((file-name-handler-alist
                  (list (cons "\\(?:\\sw\\)?" 'emaxx-cache-keep-handler))))
             (list (find-file-name-handler "/tmp/cache-keep" 'file-exists-p)
                   (find-file-name-handler "/tmp/cache-keep" 'file-exists-p)))"#,
        Value::list([handler, handler]),
    );
}

#[test]
fn syntax_property_matches_follow_property_and_table_changes() {
    // Under `parse-sexp-lookup-properties', `\sw' and `\s(' read the
    // `syntax-table' property at each position (regex-emacs.c's SYNTAX
    // after UPDATE_SYNTAX_TABLE); a property write, a syntax-table change
    // and an edit are all seen by the next search.  The match results are
    // GNU's.
    let mut interp = crate::test_support::initialized_gnu_early_lisp_interpreter();
    let mut step = |form: &str, expected: Value| {
        let form =
            format!("(with-current-buffer (get-buffer-create \"*syntax-encoding-probe*\") {form})");
        assert_eq!(eval_str_with(&mut interp, &form), expected, "{form}");
    };
    step(
        r#"(progn
             (erase-buffer)
             (insert "foo(bar)baz (qux) quux")
             (set-syntax-table (make-syntax-table))
             (set (make-local-variable (quote parse-sexp-lookup-properties)) t)
             (put-text-property 4 5 'syntax-table '(2))
             (list (progn (goto-char 1) (looking-at "\\sw+")) (match-end 0)
                   (progn (goto-char 5) (looking-at "\\sw+")) (match-end 0)
                   (progn (goto-char 13) (looking-at "\\s(")) (match-end 0)))"#,
        Value::list([
            Value::T,
            Value::Integer(8),
            Value::T,
            Value::Integer(8),
            Value::T,
            Value::Integer(14),
        ]),
    );
    step(
        r#"(progn (put-text-property 13 14 'syntax-table '(2))
                  (goto-char 13)
                  (list (looking-at "\\sw+") (match-end 0)))"#,
        Value::list([Value::T, Value::Integer(17)]),
    );
    step(r#"(progn (goto-char 1) (looking-at "\\sw+"))"#, Value::T);
    step(
        r#"(progn (modify-syntax-entry ?q "." (syntax-table))
                  (goto-char 14)
                  (looking-at "\\sw+"))"#,
        Value::Nil,
    );

    // `internal--set-buffer-modified-tick' moves the Lisp-visible tick
    // backwards; an edit then reuses an old tick value, and the search
    // still sees the new text.  (buffer.c's primitive; `primitive-undo'
    // and `restore-buffer-modified-p' use it.)
    step(
        r#"(let ((tick (buffer-modified-tick)))
             (goto-char 5)
             (insert "(")
             (internal--set-buffer-modified-tick (1- tick))
             (goto-char 5)
             (looking-at "\\s("))"#,
        Value::T,
    );
    step(r#"(progn (goto-char 5) (looking-at "\\s("))"#, Value::T);
}

#[test]
fn syntax_property_matches_follow_edits_and_buffer_text_swaps() {
    // Edits before and inside the propertized range, writes of other text
    // properties, many edits in a row and `buffer-swap-text' are all seen
    // by the next `looking-at'; the match results are GNU's.
    let mut interp = crate::test_support::initialized_gnu_early_lisp_interpreter();
    let mut step = |form: &str, expected: Value| {
        let form =
            format!("(with-current-buffer (get-buffer-create \"*syntax-replay-probe*\") {form})");
        assert_eq!(eval_str_with(&mut interp, &form), expected, "{form}");
    };
    let matched = |end: i64| Value::list([Value::T, Value::Integer(end)]);
    step(
        r#"(progn
             (erase-buffer)
             (insert "foo(bar)baz (qux) quux")
             (set-syntax-table (make-syntax-table))
             (set (make-local-variable (quote parse-sexp-lookup-properties)) t)
             (put-text-property 4 5 'syntax-table '(2))
             (goto-char 1)
             (list (looking-at "\\sw+") (match-end 0)))"#,
        matched(8),
    );
    step(
        r#"(progn (goto-char 1) (insert "x") (goto-char 1)
                  (list (looking-at "\\sw+") (match-end 0)))"#,
        matched(9),
    );
    step(
        r#"(progn (put-text-property 14 15 'syntax-table '(2)) (goto-char 14)
                  (list (looking-at "\\sw+") (match-end 0)))"#,
        matched(18),
    );
    step(
        r#"(progn (goto-char 1) (delete-char 1) (goto-char 13)
                  (list (looking-at "\\sw+") (match-end 0)))"#,
        matched(17),
    );
    // 100 edits in a row.
    step(
        r#"(let ((i 0))
             (while (< i 50) (insert "y") (delete-char -1) (setq i (1+ i)))
             (goto-char 1)
             (list (looking-at "\\sw+") (match-end 0)))"#,
        matched(8),
    );
    step(
        r#"(progn (put-text-property 1 3 'face 'bold) (goto-char 1)
                  (list (looking-at "\\sw+") (match-end 0)))"#,
        matched(8),
    );
    step(
        r#"(progn (put-text-property 4 5 'syntax-table '(1)) (goto-char 1)
                  (list (looking-at "\\sw+") (match-end 0)))"#,
        matched(4),
    );
    step(
        r#"(progn (with-current-buffer (get-buffer-create "*syntax-replay-other*")
                    (erase-buffer)
                    (insert "(x")
                    (put-text-property 1 2 'syntax-table '(2)))
                  (buffer-swap-text (get-buffer "*syntax-replay-other*"))
                  (goto-char 1)
                  (list (looking-at "\\sw+") (match-end 0)))"#,
        matched(3),
    );
}

#[test]
fn removing_a_variables_last_watcher_stops_its_notifications() {
    // data.c's trapped_write: set by the first watcher, cleared with the
    // last, set again by the next; the binding and the stores in between
    // notify no one.  The oracle's values.
    let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
    assert_eq!(
        eval_str_with(
            &mut interp,
            "(progn (defvar zz-tw 1)
               (let* ((log nil)
                      (w (lambda (sym new op _where) (push (list sym new op) log))))
                 (add-variable-watcher 'zz-tw w)
                 (let ((zz-tw 2)) (setq zz-tw 3))
                 (remove-variable-watcher 'zz-tw w)
                 (setq zz-tw 4)
                 (let ((zz-tw 5)) (set 'zz-tw 6))
                 (add-variable-watcher 'zz-tw w)
                 (setq zz-tw 7)
                 (list zz-tw (length (get-variable-watchers 'zz-tw)) (nreverse log))))",
        )
        .to_string(),
        "(7 1 ((zz-tw 2 let) (zz-tw 3 set) (zz-tw 1 unlet) (zz-tw 7 set)))"
    );
}

#[test]
fn plain_stores_still_see_watchers_aliases_and_locals_added_later() {
    // data.c:set_internal and eval.c:specbind on a symbol whose cell is
    // SYMBOL_PLAINVAL and untrapped store into the cell alone; the bit
    // that says so is cleared by whatever changes the answer, so a watcher,
    // an alias or a buffer-local binding added after the first store is
    // honored by the next one.  The oracle's values.
    let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
    let mut step = |form: &str, expected: &str| {
        assert_eq!(
            eval_str_with(&mut interp, form).to_string(),
            expected,
            "{form}"
        );
    };
    step(
        "(progn (defvar zz-ps 1) (setq zz-ps 2)
           (let ((log nil))
             (add-variable-watcher 'zz-ps (lambda (sym new op where) (push (list sym new op where) log)))
             (setq zz-ps 3)
             (let ((zz-ps 4)) (setq zz-ps 5))
             (list zz-ps (nreverse log))))",
        "(3 ((zz-ps 3 set nil) (zz-ps 4 let nil) (zz-ps 5 set nil) (zz-ps 3 unlet nil)))",
    );
    step(
        "(progn (defvar zz-pa 1) (setq zz-pa 2) (defvar zz-pb 10)
           (defvaralias 'zz-pa 'zz-pb) (setq zz-pa 3) (list zz-pa zz-pb))",
        "(3 3)",
    );
    step(
        "(progn (defvar zz-pl 1) (setq zz-pl 2)
           (with-temp-buffer (make-local-variable 'zz-pl) (setq zz-pl 3)
             (list zz-pl (default-value 'zz-pl))))",
        "(3 2)",
    );
    step(
        "(progn (defvar zz-pm 1) (setq zz-pm 2) (make-variable-buffer-local 'zz-pm)
           (with-temp-buffer (setq zz-pm 3)
             (list zz-pm (default-value 'zz-pm) (with-temp-buffer zz-pm))))",
        "(3 2 2)",
    );
    step(
        "(progn (defvar zz-pv)
           (list (let ((zz-pv 1)) zz-pv) (boundp 'zz-pv)
                 (progn (setq zz-pv 9) (let ((zz-pv 1)) (setq zz-pv 2)) zz-pv)))",
        "(1 nil 9)",
    );
    step(
        "(progn (defvar zz-pn 0) (setq zz-pn 7)
           (list (let ((zz-pn 1)) (let ((zz-pn 2)) (setq zz-pn 3)) zz-pn) zz-pn))",
        "(1 7)",
    );
    step(
        "(progn (defvar zz-pstr nil)
           (let ((s (copy-sequence \"abc\"))) (setq zz-pstr s) (aset zz-pstr 0 ?z)
             (list s zz-pstr (eq s zz-pstr))))",
        "(\"zbc\" \"zbc\" t)",
    );
}

#[test]
fn byte_code_hot_loop_falls_through_to_the_full_ops() {
    // The hot dispatch loop handles an op only when its operands let it
    // finish without the interpreter: a positioned symbol in `eq' or
    // `memq', fixnum overflow, division by zero, a wrong type, and an
    // out-of-range `aref' all reach the full arms.  The oracle's values.
    let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
    let mut step = |form: &str, expected: &str| {
        assert_eq!(
            eval_str_with(&mut interp, form).to_string(),
            expected,
            "{form}"
        );
    };
    step(
        "(let ((symbols-with-pos-enabled t))
           (let ((sym (car (read-positioning-symbols \"(foo)\"))))
             (list (funcall (byte-compile (lambda (a b) (eq a b))) sym 'foo)
                   (funcall (byte-compile (lambda (a b) (memq a b))) sym '(bar foo)))))",
        "(t (foo))",
    );
    step(
        "(list (funcall (byte-compile (lambda (a) (1+ a))) most-positive-fixnum)
               (funcall (byte-compile (lambda (a b) (+ a b))) most-positive-fixnum 1)
               (funcall (byte-compile (lambda (a b) (* a b))) most-positive-fixnum 2))",
        "(2305843009213693952 2305843009213693952 4611686018427387902)",
    );
    step(
        "(list (condition-case e (funcall (byte-compile (lambda (a b) (/ a b))) 7 0) (error e))
               (condition-case e (funcall (byte-compile (lambda (a) (car a))) 5) (error e))
               (condition-case e (funcall (byte-compile (lambda (a b) (< a b))) 1 'x) (error e))
               (funcall (byte-compile (lambda (a b) (+ a b))) 1.5 2))",
        "((arith-error) (wrong-type-argument listp 5) (wrong-type-argument number-or-marker-p x) 3.5)",
    );
    step(
        "(list (funcall (byte-compile (lambda (v i) (aref v i))) [1 2 3] 1)
               (condition-case e (funcall (byte-compile (lambda (v i) (aref v i))) [1 2 3] 5) (error e))
               (funcall (byte-compile (lambda (v i) (aref v i))) \"abc\" 1))",
        "(2 (args-out-of-range [1 2 3] 5) 98)",
    );
}

#[test]
fn skip_syntax_reads_the_property_interval_like_a_scan() {
    // syntax.c's skip_syntaxes sets up the syntax table once and reads
    // the `syntax-table' property per interval; the character `(' made
    // a word constituent by the property is skipped only under
    // `parse-sexp-lookup-properties'.  The oracle's values.
    let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
    let mut step = |form: &str, expected: &str| {
        assert_eq!(
            eval_str_with(&mut interp, form).to_string(),
            expected,
            "{form}"
        );
    };
    step(
        "(with-temp-buffer
           (insert \"abc(def ghi\")
           (put-text-property 4 5 'syntax-table '(2))
           (goto-char 1)
           (let ((plain (list (skip-syntax-forward \"w\") (point))))
             (setq-local parse-sexp-lookup-properties t)
             (goto-char 1)
             (let ((armed (list (skip-syntax-forward \"w\") (point))))
               (goto-char 8)
               (let ((back (list (skip-syntax-backward \"w\") (point))))
                 (goto-char 8)
                 (list plain armed back (list (skip-syntax-backward \"^w\") (point)))))))",
        "((3 4) (7 8) (-7 1) (0 8))",
    );
}

#[test]
fn looking_at_matches_at_point_only() {
    // search.c's looking_at_1 runs re_match_2 AT point: a pattern that
    // occurs later in the buffer does not match, the match data of a
    // match at point is its own (groups, an empty pattern, `\\=', word
    // boundaries with their left context), and a search still finds the
    // later occurrence.  The oracle's values.
    let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
    let mut step = |form: &str, expected: &str| {
        assert_eq!(
            eval_str_with(&mut interp, form).to_string(),
            expected,
            "{form}"
        );
    };
    step(
        "(with-temp-buffer
           (insert \"xx int yy int\")
           (goto-char 1)
           (list (looking-at \"int\")
                 (progn (goto-char 4) (looking-at \"int\"))
                 (match-data t)
                 (looking-at \"\\\\<int\\\\>\")
                 (progn (goto-char 5) (looking-at \"\\\\<nt\\\\>\"))
                 (looking-at \"nt\\\\>\")
                 (progn (goto-char 4) (looking-at \"\\\\(i\\\\)\\\\(n\\\\)\\\\(x\\\\)?\"))
                 (match-data t)
                 (looking-at \"\\\\=int\")
                 (progn (goto-char 1) (re-search-forward \"int\" nil t))
                 (match-beginning 0)
                 (progn (goto-char 1) (looking-at \"\"))
                 (match-data t)))",
        "(nil t (4 7 #<buffer  *temp*>) t nil t t (4 6 4 5 5 6 #<buffer  *temp*>) t 7 4 t (1 1 #<buffer  *temp*>))",
    );
}

#[test]
fn a_variable_holding_a_lambda_never_shadows_the_function_cell() {
    // eval.c's Ffuncall reads the function cell of the symbol in
    // function position whatever a `let' bound the variable of that
    // name to; only cl-flet's function-namespace binding (which expands
    // to a `funcall' of a variable) changes what the name calls, and an
    // alias of the name reads the cell too.  The oracle's values.
    let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
    let mut step = |form: &str, expected: &str| {
        assert_eq!(
            eval_str_with(&mut interp, form).to_string(),
            expected,
            "{form}"
        );
    };
    step(
        "(progn
           (require 'cl-lib)
           (defun emaxx-shadow-test-f (x) (+ x 1))
           (defalias 'emaxx-shadow-test-g 'emaxx-shadow-test-f)
           (list (let ((emaxx-shadow-test-f (lambda (x) (* x 10)))) (emaxx-shadow-test-f 3))
                 (let ((emaxx-shadow-test-f (lambda (x) (* x 10)))) (emaxx-shadow-test-g 3))
                 (let ((emaxx-shadow-test-f (lambda (x) (* x 10)))) (funcall 'emaxx-shadow-test-f 3))
                 (cl-flet ((emaxx-shadow-test-f (x) (* x 100))) (emaxx-shadow-test-f 3))
                 (cl-flet ((emaxx-shadow-test-f (x) (* x 100))) (emaxx-shadow-test-g 3))
                 (let ((car (lambda (x) 99))) (car '(1 2)))))",
        "(4 4 4 300 4 1)",
    );
}

#[test]
fn a_collection_in_a_let_value_form_keeps_the_values_before_it() {
    // eval.c's Flet keeps the values computed so far in `temps' while
    // the next value form runs (the RootedVec past eight bindings, the
    // stack array below), and a collection there marks them, here the
    // only holders of these fresh lists: a value the collection lost
    // would be free, or reused by the conses made after it, when the
    // body read it.  Run as well with EMAXX_GC_STRESS (a collection at
    // every call) and EMAXX_GC_VERIFY=1.
    let mut interp = Interpreter::new();
    let value = |name: char| format!("(list '{name} (make-string 3 ?{name}))");
    let later = |name: char| {
        format!(
            "(progn (garbage-collect) (make-list 200 nil) {})",
            value(name)
        )
    };
    let varlist = |names: &str| {
        names
            .chars()
            .enumerate()
            .map(|(index, name)| {
                let form = if index == 0 { value(name) } else { later(name) };
                format!("({name} {form})")
            })
            .collect::<Vec<_>>()
            .join(" ")
    };
    let expected = |names: &str| {
        let values = names
            .chars()
            .map(|name| format!("({name} \"{name}{name}{name}\")"))
            .collect::<Vec<_>>();
        format!("({})", values.join(" "))
    };
    for names in ["abcdefghij", "abc"] {
        let body = names
            .chars()
            .map(String::from)
            .collect::<Vec<_>>()
            .join(" ");
        let form = format!("(let ({}) (list {body}))", varlist(names));
        assert_eq!(
            eval_str_with(&mut interp, &form).to_string(),
            expected(names),
            "{form}"
        );
    }
}

#[test]
fn let_varlists_are_read_as_flet_reads_them() {
    // eval.c's Flet and FletX: a binding with a second value form
    // signals `error' with the element's own elements as the data, a
    // dotted element signals listp on its tail, a dotted varlist signals
    // listp with the whole varlist, a bare non-symbol element listp, and
    // a non-symbol name symbolp.  The oracle's values.
    let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
    let mut step = |form: &str, expected: &str| {
        assert_eq!(
            eval_str_with(&mut interp, form).to_string(),
            expected,
            "{form}"
        );
    };
    step(
        "(list (condition-case e (let ((x 1 2)) x) (error e))
               (condition-case e (let* ((x 1 2)) x) (error e))
               (let ((x) y (z 3)) (list x y z))
               (let* ((x 1) (y (1+ x))) (list x y))
               (condition-case e (let (5) 1) (error e))
               (condition-case e (let ((5 1)) 1) (error e))
               (condition-case e (let ((x . 1)) x) (error e))
               (condition-case e (let* ((x . 1)) x) (error e))
               (condition-case e (let* (x . 1) x) (error e)))",
        "((error \"`let' bindings can have only one value-form\" x 1 2) (error \"`let' bindings can have only one value-form\" x 1 2) (nil nil 3) (1 2) (wrong-type-argument listp 5) (wrong-type-argument symbolp 5) (wrong-type-argument listp 1) (wrong-type-argument listp 1) (wrong-type-argument listp (x . 1)))",
    );
}

#[test]
fn watchers_hear_a_let_of_lexical_binding_as_data_c_reports_it() {
    // eval.c:specbind on a localized symbol: with a cell in the buffer
    // the let is SPECPDL_LET_LOCAL (watchers hear `let' and `unlet' in
    // that buffer); without one it is SPECPDL_LET_DEFAULT, whose store
    // is set_internal's (`let', the current buffer, as the symbol is
    // local if set there) and whose unbind is set_default_internal's
    // (`set', no buffer).  eval_sub binds `lexical-binding' around a
    // macro's expander; Fmacroexpand does not.  The oracle's value.
    let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
    assert_eq!(
        eval_str_with(
            &mut interp,
            "(let ((log nil))
  (defun ctl-watch (s n o w) (push (list s n o (and w (buffer-name w))) log))
  (add-variable-watcher 'lexical-binding #'ctl-watch)
  (with-temp-buffer
    (let ((lexical-binding t)) (ignore))
    (setq-local lexical-binding nil)
    (let ((lexical-binding t)) (ignore)))
  (let ((before (length log)))
    (with-temp-buffer (eval '(when-let ((x 1)) (1+ x)) t))
    (push (- (length log) before) log)
    (setq before (length log))
    (with-temp-buffer (macroexpand '(when-let ((x 1)) (1+ x))))
    (push (list 'macroexpand (- (length log) before)) log))
  (remove-variable-watcher 'lexical-binding #'ctl-watch)
  (let ((lexical-binding t)) (ignore))
  (nreverse log))",
        )
        .to_string(),
        "((lexical-binding t let \"*scratch*\") (lexical-binding t unlet \"*scratch*\") (lexical-binding t let \"*scratch*\") (lexical-binding t unlet \"*scratch*\") (lexical-binding t let \" *temp*\") (lexical-binding nil set nil) (lexical-binding t let \" *temp*\") (lexical-binding nil set nil) (lexical-binding nil set \" *temp*\") (lexical-binding t let \" *temp*\") (lexical-binding nil unlet \" *temp*\") (lexical-binding t let \"*scratch*\") (lexical-binding t unlet \"*scratch*\") (lexical-binding t let \"*scratch*\") (lexical-binding t unlet \"*scratch*\") (lexical-binding t let \" *temp*\") (lexical-binding nil set nil) (lexical-binding t let \" *temp*\") (lexical-binding nil set nil) (lexical-binding t let \" *temp*\") (lexical-binding nil set nil) (lexical-binding t let \"*scratch*\") (lexical-binding t unlet \"*scratch*\") 12 (lexical-binding t let \"*scratch*\") (lexical-binding t unlet \"*scratch*\") (lexical-binding t let \"*scratch*\") (lexical-binding t unlet \"*scratch*\") (lexical-binding t let \"*scratch*\") (lexical-binding t unlet \"*scratch*\") (macroexpand 6))",
    );
}

#[test]
fn special_forms_signal_their_min_args_as_eval_sub_does() {
    // eval_sub checks `numargs < XSUBR (fun)->min_args' for an UNEVALLED
    // subr before it runs (`(if)', `(quote)', `(function)', `(prog1)' and
    // `(condition-case)' returned nil here); Fsetq signals on a symbol
    // without its value form; the arithmetic, comparison and list
    // primitives called through their pointers.  The oracle's values.
    let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
    assert_eq!(
        eval_str_with(
            &mut interp,
            "(mapcar (lambda (form) (condition-case e (eval form t) (error e)))
  '((setq x) (setq) (let) (let*) (catch) (while) (unwind-protect) (defvar) (defconst x) (if) (quote) (function) (progn) (prog1) (cond) (and) (or) (condition-case) (save-excursion) (setq x 1 y) (let ((x 1)) (setq x 2 y)) (interactive)
    (let ((x 1)) (setq x (1+ x)) (list x (eq x 2) (car (cons 1 2)) (cdr (cons 1 2)) (- 5) (- 5 3) (* 2 3) (= 1 1 1) (< 1 2 3) (> 3 2 1) (<= 1 1 2) (>= 2 2 1) (1- 3) (+)))
    (let ((y 5)) (setq y 6) (list y (boundp 'zz-unbound-20a)))))",
        )
        .to_string(),
        "((wrong-number-of-arguments setq 1) nil (wrong-number-of-arguments let 0) (wrong-number-of-arguments let* 0) (wrong-number-of-arguments catch 0) (wrong-number-of-arguments while 0) (wrong-number-of-arguments unwind-protect 0) (wrong-number-of-arguments defvar 0) (wrong-number-of-arguments defconst 1) (wrong-number-of-arguments if 0) (wrong-number-of-arguments quote 0) (wrong-number-of-arguments function 0) nil (wrong-number-of-arguments prog1 0) nil t nil (wrong-number-of-arguments condition-case 0) nil (wrong-number-of-arguments setq 3) (wrong-number-of-arguments setq 3) nil (2 t 1 2 -5 2 6 t t t t t 2 0) (6 nil))",
    );
}

#[test]
fn newline_scans_cross_the_gap() {
    // find_newline over a buffer whose gap an edit left inside it, with
    // multibyte text so byte and character offsets differ on either side
    // of it: line starts, ends, `forward-line' both ways, and
    // `skip-chars' over a line.  The oracle's values.
    let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
    let mut step = |form: &str, expected: &str| {
        assert_eq!(
            eval_str_with(&mut interp, form).to_string(),
            expected,
            "{form}"
        );
    };
    step(
        "(with-temp-buffer
           (dotimes (i 300) (insert (format \"línea %d — texto\\n\" i)))
           (goto-char 3003) (insert \"x\") (delete-char -1)
           (goto-char 3000)
           (let ((middle (list (line-beginning-position) (line-end-position)
                               (forward-line 2) (point) (forward-line -3) (point))))
             (goto-char (point-max))
             (let ((at-max (list (line-beginning-position) (line-end-position)
                                 (forward-line 1) (point))))
               (goto-char 2500)
               (list middle at-max
                     (list (skip-chars-forward \"^\\n\") (point)
                           (skip-chars-backward \"^\\n\") (point))))))",
        "((2987 3004 0 3023 0 2969) (5291 5291 1 5291) (0 2500 -17 2483))",
    );
}

#[test]
fn region_modification_checks_without_intervals_still_see_the_buffer_flag() {
    // A read-only buffer signals on a deletion with no text properties
    // (the interval walk is skipped only when the buffer flag is off);
    // a `read-only' property signals `text-read-only' where it lies and
    // not elsewhere.  The oracle's values.
    let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
    let mut step = |form: &str, expected: &str| {
        assert_eq!(
            eval_str_with(&mut interp, form).to_string(),
            expected,
            "{form}"
        );
    };
    step(
        "(with-temp-buffer
           (insert \"hello\")
           (setq buffer-read-only t)
           (let ((flag (condition-case err (delete-region 1 3) (error (car err)))))
             (setq buffer-read-only nil)
             (put-text-property 2 3 'read-only t)
             (list flag
                   (condition-case err (delete-region 1 3) (error err))
                   (progn (delete-region 4 5) (buffer-substring-no-properties 1 (point-max))))))",
        "(buffer-read-only (text-read-only) \"helo\")",
    );
}

#[test]
fn string_matches_reuse_the_last_compiled_pattern_under_its_key() {
    // search.c:compile_pattern keeps the most recently used compiled
    // patterns in its cache, found by the pattern, its translate table and,
    // for a pattern holding syntax-table contents, that table: a repeated
    // `string-match' compiles nothing, `\\s-' reads the syntax table only
    // while matching (no compile in another buffer's table), and
    // `case-fold-search' changes the translate table.  Match positions are
    // GNU's.
    let mut interp = crate::test_support::initialized_gnu_early_lisp_interpreter();
    let mut step = |form: &str, expected: Value, compiles_delta: usize| {
        crate::lisp::primitives::reset_elisp_regex_compile_count();
        assert_eq!(eval_str_with(&mut interp, form), expected, "{form}");
        assert_eq!(
            crate::lisp::primitives::elisp_regex_compile_count(),
            compiles_delta,
            "compiles during {form}"
        );
    };
    step(
        r#"(let ((n 0) (i 0)) (while (< i 50) (setq i (1+ i)) (when (string-match "b\\s-c" "ab cd") (setq n (1+ n)))) n)"#,
        Value::Integer(50),
        1,
    );
    step(r#"(string-match "b\\s-c" "ab_cd")"#, Value::Nil, 0);
    step(
        r#"(with-current-buffer (get-buffer-create "*front-syntax*")
             (set-syntax-table (make-syntax-table))
             (modify-syntax-entry ?_ " ")
             (string-match "b\\s-c" "ab_cd"))"#,
        Value::Integer(1),
        0,
    );
    step(
        r#"(let ((case-fold-search nil)) (list (string-match "B" "abc") (string-match "B" "aBc")))"#,
        Value::list([Value::Nil, Value::Integer(1)]),
        1,
    );
    step(
        r#"(let ((case-fold-search t) (i 0)) (while (< i 10) (setq i (1+ i)) (string-match "B" "abc")) (match-beginning 0))"#,
        Value::Integer(1),
        1,
    );
}

#[test]
fn syntax_patterns_compile_once_across_buffers_with_like_tables() {
    // search.c's compile_pattern cache keys a pattern on its syntax table
    // only when compiling read the table (`used_syntax'); `\\sw' reads it
    // while matching, so a mode that copies its table into every buffer
    // (cperl-mode) and puts `syntax-table' properties in each compiles the
    // pattern once, and `modify-syntax-entry''s clear_regexp_cache keeps
    // it.  Match results are GNU's.
    let mut interp = crate::test_support::initialized_gnu_early_lisp_interpreter();
    let mut step = |form: &str, expected: Value, compiles_delta: usize| {
        crate::lisp::primitives::reset_elisp_regex_compile_count();
        assert_eq!(eval_str_with(&mut interp, form), expected, "{form}");
        assert_eq!(
            crate::lisp::primitives::elisp_regex_compile_count(),
            compiles_delta,
            "compiles during {form}"
        );
    };
    step(
        r#"(progn
             (setq like-table (make-syntax-table))
             (modify-syntax-entry ?_ "w" like-table)
             (with-current-buffer (get-buffer-create "*like-a*")
               (erase-buffer) (insert "foo(bar)baz_qux")
               (set-syntax-table (copy-syntax-table like-table))
               (set (make-local-variable (quote parse-sexp-lookup-properties)) t)
               (put-text-property 4 5 'syntax-table '(2))
               (goto-char 1)
               (list (looking-at "\\sw+") (match-end 0))))"#,
        Value::list([Value::T, Value::Integer(8)]),
        1,
    );
    step(
        r#"(with-current-buffer (get-buffer-create "*like-b*")
             (erase-buffer) (insert "zap(zip)zop_zup")
             (set-syntax-table (copy-syntax-table like-table))
             (set (make-local-variable (quote parse-sexp-lookup-properties)) t)
             (put-text-property 4 5 'syntax-table '(2))
             (goto-char 1)
             (list (looking-at "\\sw+") (match-end 0)))"#,
        Value::list([Value::T, Value::Integer(8)]),
        0,
    );
    step(
        r#"(with-current-buffer "*like-b*"
             (modify-syntax-entry ?_ "." (syntax-table))
             (goto-char 9)
             (list (looking-at "\\sw+") (match-end 0)))"#,
        Value::list([Value::T, Value::Integer(12)]),
        0,
    );
    step(
        r#"(with-current-buffer "*like-a*"
             (goto-char 9)
             (list (looking-at "\\sw+") (match-end 0)))"#,
        Value::list([Value::T, Value::Integer(16)]),
        0,
    );
}

#[test]
fn case_folded_patterns_ignore_writes_to_tables_that_are_not_case_tables() {
    // search.c's compile_pattern keys a case-folded pattern on the
    // buffer's case_canon_table object: a write to a char-table of
    // another purpose (`regexp-opt' building its charset table, a script
    // table, a display table) compiles nothing again, and neither does a
    // write to the downcase table, whose canonicalization `set-case-table'
    // computed before.  Match results are GNU's.  The pattern is not a
    // trivial regexp, which search_buffer would search as a string with
    // nothing compiled.
    let mut interp = crate::test_support::initialized_gnu_early_lisp_interpreter();
    let mut step = |form: &str, expected: Value, compiles_delta: usize| {
        crate::lisp::primitives::reset_elisp_regex_compile_count();
        assert_eq!(eval_str_with(&mut interp, form), expected, "{form}");
        assert_eq!(
            crate::lisp::primitives::elisp_regex_compile_count(),
            compiles_delta,
            "compiles during {form}"
        );
    };
    let search = r#"(with-current-buffer (get-buffer-create "*fold*")
             (erase-buffer) (insert "Foo bar")
             (goto-char 1)
             (let ((case-fold-search t))
               (list (re-search-forward "fo+" nil t) (match-end 0))))"#;
    step(
        search,
        Value::list([Value::Integer(4), Value::Integer(4)]),
        1,
    );
    step(
        &format!(
            "(progn (let ((table (make-char-table 'regexp-opt-charset)))
                      (aset table ?a t))
                    {search})"
        ),
        Value::list([Value::Integer(4), Value::Integer(4)]),
        0,
    );
    step(
        &format!("(progn (aset (standard-case-table) ?Z ?z) {search})"),
        Value::list([Value::Integer(4), Value::Integer(4)]),
        0,
    );
}

#[test]
fn a_cached_case_folded_pattern_scans_with_the_canon_table_as_it_is_now() {
    // re_search_2's translated scan reads the case_canon_table at each
    // character (RE_TRANSLATE, char_table_translate), and the pattern
    // keyed on that table object is compiled once: a store into the
    // canonicalization between two searches is seen by the next one, in
    // a buffer and in a string.  The pattern is not a trivial regexp.
    // GNU 30.2's answer.
    let mut interp = crate::test_support::initialized_gnu_early_lisp_interpreter();
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(with-temp-buffer
                 (set-case-table
                  (let ((copy (copy-sequence (standard-case-table))))
                    (set-char-table-extra-slot copy 1 nil)
                    (set-char-table-extra-slot copy 2 nil)
                    copy))
                 (insert "qqqqq")
                 (let ((case-fold-search t) (r nil))
                   (goto-char 1) (push (re-search-forward "xy*" nil t) r)
                   (aset (char-table-extra-slot (current-case-table) 1) ?q ?x)
                   (goto-char 1) (push (re-search-forward "xy*" nil t) r)
                   (push (string-match "xy*" "aqb") r)
                   (aset (char-table-extra-slot (current-case-table) 1) ?q ?q)
                   (goto-char 1) (push (re-search-forward "xy*" nil t) r)
                   (push (string-match "xy*" "aqb") r)
                   (nreverse r)))"#,
        ),
        Value::list([
            Value::Nil,
            Value::Integer(2),
            Value::Integer(1),
            Value::Nil,
            Value::Nil
        ])
    );
}

#[test]
fn a_scan_reads_each_syntax_entry_from_the_table_as_it_is_now() {
    // syntax.c's SYNTAX reads SYNTAX_ENTRY, CHAR_TABLE_REF of gl_state's
    // table, at each character: an `aset' into the syntax table between
    // two scans, which clears no cache, is seen by the next.  GNU 30.2's
    // answer.
    let mut interp = crate::test_support::initialized_gnu_early_lisp_interpreter();
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(with-temp-buffer
                 (set-syntax-table (make-syntax-table))
                 (insert "ab-cd ef")
                 (let (r)
                   (goto-char 1) (forward-word 1) (push (point) r)
                   (aset (syntax-table) ?- '(2))
                   (goto-char 1) (forward-word 1) (push (point) r)
                   (push (progn (goto-char 1) (skip-syntax-forward "w")) r)
                   (aset (syntax-table) ?- '(1))
                   (goto-char 1) (forward-word 1) (push (point) r)
                   (push (progn (goto-char 1) (skip-syntax-forward "w")) r)
                   (nreverse r)))"#,
        ),
        Value::list([
            Value::Integer(3),
            Value::Integer(6),
            Value::Integer(5),
            Value::Integer(3),
            Value::Integer(2)
        ])
    );
}

#[test]
fn an_ascii_character_reads_the_subtable_a_char_table_ascii_slot_holds() {
    // lisp.h's CHAR_TABLE_REF_ASCII and CHAR_TABLE_SET read and store an
    // ASCII character's entry in the sub-char-table the table's `ascii'
    // slot holds, contents[c], whatever its depth.  `set-char-table-range'
    // with t stores a `#^^[' subtable of depth 1 (16 contents) there and
    // in each top slot: characters 0 to 15 are its contents, a character
    // past ASCII is char_table_ref's walk down the top slot, and (aref
    // table 97) reads past the contents in GNU (other memory) and nil
    // here, the table's default.  GNU 30.2's answers but that one.
    let mut interp = crate::test_support::initialized_gnu_early_lisp_interpreter();
    assert_eq!(
        eval_str_with(
            &mut interp,
            r##"(let ((table (make-char-table 'probe))
                      (sub (car (read-from-string
                                 "#^^[1 0 a b c d e f g h i j k l m n o p]"))))
                  (set-char-table-range table t sub)
                  (let ((before (list (aref table 0) (aref table 5) (aref table 15)
                                      (aref table 200) (aref table 97))))
                    (aset table 3 'z)
                    (list before (aref table 3) (aref table 4)
                          (eq (char-table-range table nil) nil))))"##,
        ),
        Value::list([
            Value::list([
                Value::symbol("a"),
                Value::symbol("f"),
                Value::symbol("p"),
                Value::symbol("a"),
                Value::Nil,
            ]),
            Value::symbol("z"),
            Value::symbol("e"),
            Value::T,
        ])
    );
}

#[test]
fn obarray_make_conses_the_two_words_of_a_lisp_obarray() {
    // lread.c's Fobarray_make makes a struct Lisp_Obarray, two words
    // after its header (the buckets' pointer, size_bits and count),
    // whose buckets are allocated outside the vector cells
    // (hash_table_alloc_bytes) whatever their number.  GNU 30.2's answer.
    let mut interp = crate::test_support::initialized_gnu_early_lisp_interpreter();
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(let ((cells (lambda (make)
                              (let ((before (nth 2 (memory-use-counts))))
                                (funcall make)
                                (- (nth 2 (memory-use-counts)) before)))))
                 (list (funcall cells (lambda () (obarray-make)))
                       (funcall cells (lambda () (obarray-make 100)))))"#,
        ),
        Value::list([Value::Integer(2), Value::Integer(2)])
    );
}

#[test]
fn intern_and_unintern_check_the_initial_obarray_then_a_private_one() {
    // lread.c's check_obarray, which Fintern, Fintern_soft and Funintern
    // make before they read NAME: the initial obarray, Vobarray's, and a
    // private one are obarrays, and anything else is refused with
    // `obarrayp' whatever NAME is.  A symbol interned in either is found
    // and uninterned there.  GNU 30.2's answer.
    let mut interp = crate::test_support::initialized_gnu_early_lisp_interpreter();
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(list (condition-case e (unintern 5 'zz) (error e))
                     (condition-case e (intern "q" 'zz) (error e))
                     (condition-case e (intern-soft "q" 'zz) (error e))
                     (let ((o (obarray-make)))
                       (list (eq (intern "q" o) (intern-soft "q" o))
                             (unintern "q" o) (intern-soft "q" o)))
                     (let ((s (intern "zz-initial-obarray-fresh")))
                       (list (eq s (intern-soft "zz-initial-obarray-fresh"))
                             (unintern "zz-initial-obarray-fresh" obarray)
                             (intern-soft "zz-initial-obarray-fresh")))
                     (obarrayp obarray) (obarrayp (obarray-make))
                     (obarrayp [0]) (obarrayp (make-vector 3 0)))"#,
        ),
        Reader::new(
            "((wrong-type-argument obarrayp zz) (wrong-type-argument obarrayp zz) \
             (wrong-type-argument obarrayp zz) (t t nil) (t t nil) t t nil nil)"
        )
        .read()
        .expect("read the expected answer")
        .expect("an expected answer")
    );
}

#[test]
fn an_obarray_s_buckets_are_consing_as_a_hash_table_s_arrays_are() {
    // alloc.c's hash_table_alloc_bytes, which lread.c's make_obarray and
    // fns.c's make_hash_table allocate through, tallies its bytes as
    // consing (tally_consing): fifty obarrays of 100,000 symbols' buckets
    // (a megabyte each) collect, as fifty hash tables of that size do.
    // GNU 30.2 collects 50 times for each with these settings.
    let mut interp = crate::test_support::initialized_gnu_early_lisp_interpreter();
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(let ((gc-cons-threshold 800000) (gc-cons-percentage 0.1))
                 (list (let ((g gcs-done))
                         (dotimes (_ 50) (obarray-make 100000))
                         (> (- gcs-done g) 5))
                       (let ((g gcs-done))
                         (dotimes (_ 50) (make-hash-table :size 100000))
                         (> (- gcs-done g) 5))))"#,
        ),
        Value::list([Value::T, Value::T])
    );
}

#[test]
fn a_cleared_obarray_gives_its_buckets_bytes_back_to_the_consing() {
    // alloc.c's hash_table_free_bytes, through which lread.c's
    // Fobarray_clear frees the old buckets, gives their bytes back to the
    // consing (tally_consing of a negative count): a hundred obarrays of
    // 100,000 symbols' buckets (a megabyte each), each cleared at once,
    // come to nothing of a threshold of four megabytes.  GNU 30.2 collects
    // 0 times here.
    let mut interp = crate::test_support::initialized_gnu_early_lisp_interpreter();
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(let ((gc-cons-threshold 4000000) (gc-cons-percentage 0.0))
                 (garbage-collect)
                 (let ((g gcs-done))
                   (dotimes (_ 100) (obarray-clear (obarray-make 100000)))
                   (< (- gcs-done g) 3)))"#,
        ),
        Value::T
    );
}

#[test]
fn a_private_obarray_holds_its_symbols_and_is_reclaimed_unreachable() {
    // alloc.c's mark_object marks a PVEC_OBARRAY's buckets, and each
    // symbol its chain's next: the symbols a private obarray alone
    // holds, with their plists, survive collections (EMAXX_GC_STRESS
    // collects at every allocation besides).  An obarray nothing holds
    // goes from a weak table, and so does a symbol only it held (twenty
    // of each, so that no stale stack word of GNU's keeps all).  GNU
    // 30.2's answer.
    let mut interp = crate::test_support::initialized_gnu_early_lisp_interpreter();
    eval_str_with(
        &mut interp,
        r#"(progn
             (setq zz-ob (obarray-make))
             (dotimes (i 40) (put (intern (format "s%d" i) zz-ob) 'v i))
             (setq zz-w (make-hash-table :test 'eq :weakness 'key))
             (puthash (intern "s0" zz-ob) 'kept zz-w)
             (dotimes (_ 20)
               (puthash (obarray-make) 'lost-obarray zz-w)
               (puthash (intern "lost" (obarray-make)) 'lost-symbol zz-w))
             (unintern "s1" zz-ob)
             nil)"#,
    );
    crate::lisp::alloc::clobber_stack();
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(progn
                 (garbage-collect) (garbage-collect)
                 (let ((ok 0) (tags nil))
                   (dotimes (i 40)
                     (let ((s (intern-soft (format "s%d" i) zz-ob)))
                       (when (and s (eq (get s 'v) i)) (setq ok (1+ ok)))))
                   (maphash (lambda (_ tag) (push tag tags)) zz-w)
                   (list ok (length tags) (memq 'kept tags))))"#,
        ),
        Value::list([
            Value::Integer(39),
            Value::Integer(1),
            Value::list([Value::symbol("kept")])
        ])
    );
}

#[test]
fn the_initial_obarray_answers_as_a_pvec_obarray_does() {
    // lread.c's initial_obarray, Vobarray's value, is a struct
    // Lisp_Obarray (PVEC_OBARRAY) as a private obarray is: type-of and
    // cl-type-of `obarray', obarrayp and no record, printed
    // `#<obarray n=COUNT>' (print.c), equal only to itself, no array or
    // sequence, value< of it and itself unordered and of it and a number
    // a type mismatch, and alloc.c's purecopy refuses it as an object it
    // does not know how to purify.  GNU 30.2's answer.
    let mut interp = crate::test_support::initialized_gnu_early_lisp_interpreter();
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(list (type-of obarray) (cl-type-of obarray) (obarrayp obarray)
                     (recordp obarray) (vectorp obarray) (sequencep obarray)
                     (string-match-p "\\`#<obarray n=[0-9]+>\\'"
                                     (prin1-to-string obarray))
                     (equal obarray obarray) (equal obarray (obarray-make))
                     (condition-case e (aref obarray 0) (error (car e)))
                     (condition-case e (length obarray) (error (car e)))
                     (value< obarray obarray)
                     (condition-case e (value< obarray 1) (error (car e)))
                     (let ((purify-flag t))
                       (condition-case e (purecopy obarray)
                         (error (string-match-p
                                 "\\`Don't know how to purify: #<obarray n=[0-9]+>\\'"
                                 (cadr e))))))"#,
        ),
        Reader::new(
            "(obarray obarray t nil nil nil 0 t nil wrong-type-argument \
             wrong-type-argument nil type-mismatch 0)"
        )
        .read()
        .expect("read the expected answer")
        .expect("an expected answer")
    );
}

#[test]
fn the_initial_obarray_is_one_pvec_obarray_through_collections() {
    // lread.c's initial_obarray is a PVEC_OBARRAY object, staticpro'd: the
    // collector marks it (a weak table keyed by it keeps its entry) and
    // never moves or frees it, and a symbol it alone holds keeps its
    // plist through collections.  GNU 30.2 answers (1 t 7 t).
    let mut interp = crate::test_support::initialized_gnu_early_lisp_interpreter();
    let initial = interp.standard_obarray_value();
    assert!(
        matches!(initial.kind(), Kind::Obarray(_)),
        "the initial obarray is a PVEC_OBARRAY: {initial:?}"
    );
    eval_str_with(
        &mut interp,
        r#"(progn
             (setq zz-initial-witness (make-hash-table :test 'eq :weakness 'key))
             (puthash obarray 'initial zz-initial-witness)
             (put (intern "zz-initial-only") 'v 7)
             nil)"#,
    );
    crate::lisp::alloc::clobber_stack();
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(progn
                 (garbage-collect) (garbage-collect)
                 (list (hash-table-count zz-initial-witness)
                       (eq (gethash obarray zz-initial-witness) 'initial)
                       (get (intern-soft "zz-initial-only" obarray) 'v)
                       (eq (intern-soft "car" obarray) 'car)))"#,
        ),
        Value::list([Value::Integer(1), Value::T, Value::Integer(7), Value::T])
    );
    assert_eq!(
        interp.standard_obarray_value().word(),
        initial.word(),
        "the initial obarray is the same object after the collections"
    );
    assert_eq!(
        eval_str_with(&mut interp, "obarray").word(),
        initial.word(),
        "Vobarray holds the initial obarray"
    );
}

#[test]
fn each_former_host_record_is_found_by_its_own_word() {
    // A Lisp_Object of each kind the record registry once kept by id is
    // the word that points at the object: a mutex, a condition variable,
    // a thread, a process, the initial obarray and a private one, a
    // window configuration, a font-spec and a database each decode, by
    // their header alone, to their own kind, name the same object after
    // collections, and answer their type.  GNU 30.2 answers the types.
    let mut interp = crate::test_support::initialized_gnu_early_lisp_interpreter();
    let objects = eval_str_with(
        &mut interp,
        r#"(setq zz-objects
             (list (make-mutex) (make-condition-variable (make-mutex)) main-thread
                   (make-pipe-process :name "zz-pipe" :noquery t)
                   obarray (obarray-make) (current-window-configuration)
                   (font-spec :family "zz") (sqlite-open)))"#,
    );
    let before = objects.to_vec().expect("a list of the objects");
    assert!(matches!(before[0].kind(), Kind::Mutex(_)), "a mutex");
    assert!(
        matches!(before[1].kind(), Kind::CondVar(_)),
        "a condition variable"
    );
    assert!(matches!(before[2].kind(), Kind::Thread(_)), "a thread");
    assert!(matches!(before[3].kind(), Kind::Process(_)), "a process");
    assert!(
        matches!(before[4].kind(), Kind::Obarray(initial) if initial.is_initial()),
        "the initial obarray"
    );
    assert!(
        matches!(before[5].kind(), Kind::Obarray(private) if !private.is_initial()),
        "a private obarray"
    );
    assert!(
        matches!(before[6].kind(), Kind::WindowConfiguration(_)),
        "a window configuration"
    );
    assert!(matches!(before[7].kind(), Kind::Font(_)), "a font-spec");
    assert!(matches!(before[8].kind(), Kind::Sqlite(_)), "a database");
    crate::lisp::alloc::clobber_stack();
    assert_eq!(
        eval_str_with(
            &mut interp,
            "(progn (garbage-collect) (garbage-collect) (mapcar #'type-of zz-objects))",
        ),
        Reader::new(
            "(mutex condition-variable thread process obarray obarray \
             window-configuration font-spec sqlite)"
        )
        .read()
        .expect("read the expected answer")
        .expect("an expected answer")
    );
    let after = eval_str_with(&mut interp, "zz-objects")
        .to_vec()
        .expect("a list of the objects");
    assert_eq!(
        after.iter().map(|value| value.word()).collect::<Vec<_>>(),
        before.iter().map(|value| value.word()).collect::<Vec<_>>(),
        "each object is the same word after the collections"
    );
    eval_str_with(
        &mut interp,
        "(progn (delete-process (nth 3 zz-objects)) (sqlite-close (nth 8 zz-objects)))",
    );
}

#[test]
fn set_case_table_completes_a_table_and_buffers_keep_the_tables_they_were_given() {
    // casetab.c:set_case_table computes a missing upcase table (identity,
    // then shuffle), canonicalization (DOWN[UP[DOWN[c]]]) and equivalences
    // and stores all four in the buffer: clearing the table's slots later
    // leaves the buffer folding with the canonicalization it was given,
    // and casefiddle.c's prepare_casing_context installs the table again.
    // The oracle's values.
    let mut interp = crate::test_support::initialized_gnu_early_lisp_interpreter();
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(let ((tbl (make-char-table 'case-table)))
                 (dotimes (i 26) (aset tbl (+ ?A i) (+ ?a i)) (aset tbl (+ ?a i) (+ ?a i)))
                 (aset tbl ?\u00C9 ?\u00E9) (aset tbl ?\u00E9 ?\u00E9)
                 (with-temp-buffer
                   (set-case-table tbl)
                   (list (char-table-p (char-table-extra-slot tbl 0))
                         (char-table-p (char-table-extra-slot tbl 1))
                         (char-table-p (char-table-extra-slot tbl 2))
                         (eq (char-table-extra-slot (char-table-extra-slot tbl 1) 2)
                             (char-table-extra-slot tbl 2))
                         (mapcar (lambda (c) (aref (char-table-extra-slot tbl 0) c))
                                 '(?A ?a ?1 ?\u00E9 ?\u00C9))
                         (mapcar (lambda (c) (aref (char-table-extra-slot tbl 1) c))
                                 '(?A ?a ?1 ?\u00E9 ?\u00C9))
                         (mapcar (lambda (c) (aref (char-table-extra-slot tbl 2) c))
                                 '(?A ?a ?1 ?\u00E9 ?\u00C9))
                         (progn (set-char-table-extra-slot tbl 1 nil)
                                (set-char-table-extra-slot tbl 2 nil)
                                (let ((case-fold-search t)) (string-match "x" "X")))
                         (progn (aset tbl ?Q ?z)
                                (let ((case-fold-search t)) (string-match "q" "Q")))
                         (char-table-extra-slot tbl 1)
                         (progn (upcase "abc") (char-table-p (char-table-extra-slot tbl 1)))
                         (let ((case-fold-search t)) (string-match "q" "Q"))
                         (let ((case-fold-search t)) (string-match "z" "Q")))))"#,
        )
        .to_string(),
        "(t t t t (97 65 nil 201 233) (97 97 nil 233 233) (97 65 nil 201 233) 0 0 nil t 0 0)"
    );
}

#[test]
fn parse_partial_sexp_state_carries_the_syntax_a_two_char_construct_started_with() {
    // syntax.c:scan_sexps_forward's state element 10 is the syntax of the
    // last character when it may start a two-character construct (here
    // the `#' of `#|', the escape before `e'), else nil, and
    // internalize_parse_state resumes from it: parsing to the middle of a
    // comment opener and on from that state gives the parse of the whole.
    // The oracle's values.
    let mut interp = crate::test_support::initialized_gnu_early_lisp_interpreter();
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(with-temp-buffer
                 (let ((st (make-syntax-table)))
                   (modify-syntax-entry ?# ". 14" st)
                   (modify-syntax-entry ?| ". 23n" st)
                   (modify-syntax-entry ?\\ "\\" st)
                   (set-syntax-table st)
                   (insert "(a #|b #|c|# d|# \\e)")
                   (let* ((s4 (parse-partial-sexp 1 5))
                          (rest (parse-partial-sexp 5 (point-max) nil nil s4))
                          (whole (parse-partial-sexp 1 (point-max)))
                          (q (parse-partial-sexp 1 19))
                          (q2 (parse-partial-sexp 19 (point-max) nil nil q)))
                     (list s4 (equal rest whole) whole q q2 (point)))))"#,
        )
        .to_string(),
        "((1 1 2 nil nil nil 0 nil nil (1) 589825) t (0 nil 1 nil nil nil 0 nil nil nil nil) \
         (1 1 2 nil nil t 0 nil nil (1) 9) (0 nil 1 nil nil nil 0 nil nil nil nil) 21)"
    );
}

#[test]
fn scans_propertize_only_as_far_as_they_read() {
    // syntax.c:parse_sexp_propertize: a scan under
    // `parse-sexp-lookup-properties' calls `internal--syntax-propertize'
    // with one past the position it is about to read, each time it reaches
    // `syntax-propertize--done', and never past where it stops.  The
    // oracle's calls.
    let mut interp = crate::test_support::initialized_gnu_early_lisp_interpreter();
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(progn
                 (defvar r51-calls nil)
                 (fset 'internal--syntax-propertize
                       (lambda (pos)
                         (push pos r51-calls)
                         (setq syntax-propertize--done (+ pos 9))))
                 (with-temp-buffer
                   (insert "(a b) (c d) (e f) (g h) (i j) (k l) (m n) (o p) ; z\n(q)")
                   (set (make-local-variable 'parse-sexp-lookup-properties) t)
                   (setq syntax-propertize--done 1)
                   (list (scan-sexps 1 2) (reverse r51-calls)
                         (progn (setq r51-calls nil) (goto-char 30) (forward-comment 1) (point))
                         (reverse r51-calls)
                         (progn (setq r51-calls nil) (parse-partial-sexp 1 40))
                         (reverse r51-calls)
                         syntax-propertize--done)))"#,
        )
        .to_string(),
        "(12 (2 12) 31 (31) (1 37 38 nil nil nil 0 nil nil (37) nil) nil 40)"
    );
}

#[test]
fn scans_read_a_unibyte_buffer_as_raw_bytes_and_skip_syntax_as_bytes() {
    // FETCH_CHAR_AS_MULTIBYTE makes a unibyte buffer's byte 0351 the
    // raw-byte character, whose syntax the sexp scan reads, while
    // skip_syntaxes looks the byte itself up (as the character 0351).
    // The oracle's values.
    let mut interp = crate::test_support::initialized_gnu_early_lisp_interpreter();
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(with-temp-buffer
                 (set-buffer-multibyte nil)
                 (insert "(a \351\352 b)")
                 (let ((st (make-syntax-table)))
                   (modify-syntax-entry ?\351 "." st)
                   (set-syntax-table st)
                   (list (scan-sexps 4 1)
                         (progn (goto-char 4) (skip-syntax-forward "w") (point))
                         (progn (modify-syntax-entry (unibyte-char-to-multibyte ?\351) "." st)
                                (scan-sexps 4 1)))))"#,
        )
        .to_string(),
        "(6 4 6)"
    );
}

#[test]
fn regexps_read_syntax_table_properties_of_strings_and_buffers() {
    // regex-emacs.c's SYNTAX goes through gl_state, which
    // RE_SETUP_SYNTAX_TABLE_FOR_OBJECT points at the string or buffer
    // matched, so `syntax-table' properties of either apply under
    // `parse-sexp-lookup-properties'.  The oracle's values.
    let mut interp = crate::test_support::initialized_gnu_early_lisp_interpreter();
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(let ((s (copy-sequence "ab-cd ef")))
                 (put-text-property 2 3 'syntax-table '(2) s)
                 (list (let ((parse-sexp-lookup-properties t)) (string-match "\\w+" s) (match-end 0))
                       (let ((parse-sexp-lookup-properties nil)) (string-match "\\w+" s) (match-end 0))
                       (with-temp-buffer
                         (insert "foo-bar baz")
                         (put-text-property 4 5 'syntax-table '(2))
                         (put-text-property 9 10 'syntax-table '(1))
                         (set (make-local-variable 'parse-sexp-lookup-properties) t)
                         (goto-char 1)
                         (list (re-search-forward "\\_<\\w+\\_>" nil t)
                               (progn (goto-char (point-max)) (re-search-backward "\\bba" nil t))
                               (progn (goto-char 1) (looking-at "\\sw+") (match-end 0))))))"#,
        )
        .to_string(),
        "(5 2 (8 nil 8))"
    );
}

#[test]
fn regexp_searches_propertize_only_past_their_property_bounds() {
    // A search's gl_state starts with the interval run around its start
    // and runs `internal--syntax-propertize' only when a SYNTAX lookup
    // crosses e_property with the text past `syntax-propertize--done'
    // (update_syntax_table_forward); scan_words propertizes as the other
    // scans do.  The oracle's calls.
    let mut interp = crate::test_support::initialized_gnu_early_lisp_interpreter();
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(progn
                 (defvar r52-calls nil)
                 (fset 'internal--syntax-propertize
                       (lambda (pos)
                         (push pos r52-calls)
                         (setq syntax-propertize--done (+ pos 9))))
                 (with-temp-buffer
                   (insert "aa bb cc dd ee ff gg hh ii jj kk ll mm nn")
                   (put-text-property 7 8 'syntax-table '(1))
                   (put-text-property 20 21 'syntax-table '(1))
                   (set (make-local-variable 'parse-sexp-lookup-properties) t)
                   (setq syntax-propertize--done 1)
                   (list (progn (goto-char 1) (re-search-forward "\\bkk" nil t))
                         (reverse r52-calls)
                         syntax-propertize--done
                         (progn (setq r52-calls nil) (goto-char 1) (forward-word 3))
                         (point) (reverse r52-calls))))"#,
        )
        .to_string(),
        "(33 (31) 40 t 9 nil)"
    );
}

#[test]
fn word_motion_and_case_commands_follow_scan_words() {
    // syntax.c:scan_words with `words-include-escapes', a
    // `find-word-boundary-function-table' function (checked with
    // `fboundp', so a non-symbol signals) and the accessible text's end,
    // Fforward_word's value, and casefiddle.c's casify_word moving point
    // to the cased region's end for either sign.  The oracle's values.
    let mut interp = crate::test_support::initialized_gnu_early_lisp_interpreter();
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(with-temp-buffer
                 (insert "one tw\\o three-four  fi_ve")
                 (let ((table (make-char-table nil)))
                   (defvar r52-calls nil)
                   (list (progn (goto-char 1) (list (forward-word 2) (point)))
                         (progn (set (make-local-variable 'words-include-escapes) t)
                                (goto-char 1) (list (forward-word 2) (point)))
                         (progn (goto-char (point-max)) (list (forward-word -2) (point)))
                         (progn (goto-char 1) (list (forward-word 10) (point)))
                         (progn (aset table ?t "not a symbol")
                                (set (make-local-variable 'find-word-boundary-function-table) table)
                                (goto-char 1)
                                (condition-case err (forward-word 2) (error err)))
                         (progn (fset 'r52-wb (lambda (pos limit)
                                                (push (list pos limit) r52-calls)
                                                (if (< pos limit) (+ pos 2) (- pos 2))))
                                (aset table ?t 'r52-wb)
                                (goto-char 1)
                                (list (forward-word 2) (point) (forward-word -1) (point)
                                      (reverse r52-calls))))))"#,
        )
        .to_string(),
        r#"((t 7) (t 9) (t 22) (nil 27) (wrong-type-argument symbolp "not a symbol") (t 7 t 5 ((5 27))))"#
    );
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(with-temp-buffer
                 (insert "one TWO three")
                 (goto-char 1) (upcase-word 1)
                 (let ((a (list (point) (buffer-string))))
                   (goto-char (point-max)) (capitalize-word -2)
                   (list a (point) (buffer-string)
                         (progn (goto-char 5) (downcase-word 5) (list (point) (buffer-string))))))"#,
        )
        .to_string(),
        r#"((4 "ONE TWO three") 14 "ONE Two Three" (14 "ONE two three"))"#
    );
}

#[test]
fn patterns_holding_syntax_classes_compile_per_table_and_after_syntax_edits() {
    // regex-emacs.c fills `[[:space:]]' for ASCII from the syntax table
    // while compiling (`used_syntax'); search.c's cache then keys the
    // pattern on that table, and syntax.c:Fmodify_syntax_entry's
    // clear_regexp_cache drops every such pattern.  Match results are
    // GNU's.
    let mut interp = crate::test_support::initialized_gnu_early_lisp_interpreter();
    let mut step = |form: &str, expected: Value, compiles_delta: usize| {
        crate::lisp::primitives::reset_elisp_regex_compile_count();
        assert_eq!(eval_str_with(&mut interp, form), expected, "{form}");
        assert_eq!(
            crate::lisp::primitives::elisp_regex_compile_count(),
            compiles_delta,
            "compiles during {form}"
        );
    };
    step(
        r#"(list (string-match "x[[:space:]]y" "x_y x y")
                 (string-match "x[[:space:]]y" "x_y x y"))"#,
        Value::list([Value::Integer(4), Value::Integer(4)]),
        1,
    );
    step(
        r#"(with-current-buffer (get-buffer-create "*space-b*")
             (set-syntax-table (make-syntax-table))
             (modify-syntax-entry ?_ " ")
             (string-match "x[[:space:]]y" "x_y x y"))"#,
        Value::Integer(0),
        1,
    );
    step(
        r#"(string-match "x[[:space:]]y" "x_y x y")"#,
        Value::Integer(4),
        1,
    );
    step(
        r#"(with-current-buffer "*space-b*"
             (modify-syntax-entry ?_ "_")
             (string-match "x[[:space:]]y" "x_y x y"))"#,
        Value::Integer(4),
        1,
    );
    step(
        r#"(with-current-buffer "*space-b*" (string-match "x[[:space:]]y" "x_y x y"))"#,
        Value::Integer(4),
        0,
    );
}

#[test]
fn markers_held_only_by_the_interpreter_survive_a_collection() {
    // GNU's collector scans the C stack conservatively, so a marker an
    // argument list or a C local holds through a Lisp call is reached.
    // Here such holders are registered roots: the arguments of a call
    // whose function autoloads (the file's load conses and collects
    // before the call is made), and the bounds `delete-region' preserves
    // through `before-change-functions'.  Found by the gate after 19p's
    // sweep: `set-auto-mode' on an HTML buffer called a search with a
    // marker bound through mhtml-mode's autoload, and the load's
    // collection unchained the marker.  The values are the oracle's
    // (positions a collection cannot change).
    let unique = format!(
        "{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let dir = std::env::temp_dir().join(format!("emaxx-marker-autoload-{unique}"));
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("emaxx-marker-echo.el"),
        "(defconst emaxx-marker-echo-ballast (make-list 20000 (list 1 2 3)))\n\
         (defalias 'emaxx-marker-echo\n  (function (lambda (m) (marker-position m))))\n\
         (provide 'emaxx-marker-echo)\n",
    )
    .unwrap();
    let mut interp = crate::test_support::initialized_gnu_early_lisp_interpreter();
    let dir_literal = format!("{:?}", dir.display().to_string());
    let result = eval_str_with(
        &mut interp,
        &format!(
            r#"(with-temp-buffer
             (insert "0123456789")
             (push {dir_literal} load-path)
             (autoload 'emaxx-marker-echo "emaxx-marker-echo")
             (add-hook 'before-change-functions
                       (lambda (&rest _) (let ((gc-cons-threshold 100)) (make-list 2000 nil)))
                       nil t)
             (list (let ((gc-cons-threshold 100))
                     (emaxx-marker-echo (copy-marker 4)))
                   (progn (delete-region 3 6) (buffer-string))))"#
        ),
    );
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(
        result,
        Value::list([Value::Integer(4), Value::string("0156789")])
    );
}

#[test]
fn normal_mode_survives_collections_during_its_autoloads() {
    let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
    // The gate's shape: `set-auto-mode' on an HTML buffer, with the
    // collection threshold low enough that mhtml-mode's autoload
    // collects while the search's marker bound is held only by the
    // call's argument list.  GNU: mhtml-mode.
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(with-temp-buffer
                 (insert "<!doctype html>")
                 (let ((gc-cons-threshold 100)) (normal-mode))
                 major-mode)"#,
        ),
        Value::Symbol("mhtml-mode".into()),
        "GNU Lisp messages: {}",
        eval_str_with(
            &mut interp,
            r#"(if (get-buffer "*Messages*")
                   (with-current-buffer "*Messages*" (buffer-string))
                 "No messages buffer")"#,
        )
    );
}

#[test]
fn a_store_into_a_full_keymaps_list_keeps_its_character_prefixes() {
    // keymap.c reads the list itself, so a `setcar' into a keymap's list
    // changes nothing about C-x C-f.  Here the record is rebuilt from the
    // view after such a store, and the rebuilt record must carry the
    // sparse entries `define-key' keeps beside the char-table's
    // bindings, or `key-binding' loses every character prefix while
    // `lookup-key' still finds it (found by the gate's template-cloned
    // interpreters, whose records are rebuilt the same way).  The
    // oracle's values.
    assert_eq!(
        eval_str_with_upstream_batch(
            r#"(progn
                 (setcar (cdr global-map) (cadr global-map))
                 (setcar (cdr ctl-x-map) (cadr ctl-x-map))
                 (list (key-binding [24 6]) (key-binding [?\M-x]) (key-binding "a")
                       (lookup-key global-map [24 6])
                       (and (member [24 6] (where-is-internal 'find-file)) t)))"#,
        ),
        Value::list([
            Value::Symbol("find-file".into()),
            Value::Symbol("execute-extended-command".into()),
            Value::Symbol("self-insert-command".into()),
            Value::Symbol("find-file".into()),
            Value::T,
        ])
    );
}

#[test]
fn autoloaded_file_name_handlers_keep_their_symbol_identity() {
    let unique = format!(
        "{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let dir = std::env::temp_dir().join(format!("emaxx-file-handler-autoload-{unique}"));
    std::fs::create_dir_all(&dir).unwrap();
    // file-exists-p expands its name through the `expand-file-name'
    // handler first, which is the call that loads the handler; that
    // operation it passes on, as a handler must (GNU signals "Invalid
    // handler" for a non-string expansion).
    std::fs::write(
        dir.join("emaxx-sample-handler.el"),
        "(defalias 'emaxx-sample-handler\n  (function (lambda (operation &rest args)\n    (if (eq operation 'file-exists-p)\n        t\n      (let ((inhibit-file-name-handlers '(emaxx-sample-handler))\n            (inhibit-file-name-operation operation))\n        (apply operation args))))))\n(provide 'emaxx-sample-handler-feature)\n",
    )
    .unwrap();

    let mut interp = Interpreter::new();
    interp.set_load_path(vec![dir.clone()]);
    let result = eval_str_with(
        &mut interp,
        r#"(progn
             (autoload 'emaxx-sample-handler "emaxx-sample-handler")
             (let ((file-name-handler-alist
                    '(("\\`/emaxx-autoload-handler" . emaxx-sample-handler))))
               (list (featurep 'emaxx-sample-handler-feature)
                     (file-exists-p "/emaxx-autoload-handler")
                     (featurep 'emaxx-sample-handler-feature))))"#,
    );
    let _ = std::fs::remove_dir_all(&dir);

    assert_eq!(result, Value::list([Value::Nil, Value::T, Value::T]));
}

#[test]
fn file_name_handler_insertion_rejoins_the_common_coding_tail() {
    assert_eq!(
        // GNU's dumped image owns `after-insert-file-set-coding' in
        // international/mule.el.  Exercise that real owner rather than a
        // file-less substitute for the common native tail.
        eval_str_with_upstream_batch(
            r#"(progn
                 (defun sample-insert-handler (operation filename &rest _args)
                   (cond
                    ((eq operation 'expand-file-name) filename)
                    ((eq operation 'insert-file-contents)
                     (let ((start (point)))
                       (insert "handled\n")
                       (goto-char start)
                       (setq last-coding-system-used 'iso-2022-7bit-unix)
                       (list filename 8)))))
                 (defun format-decode (_format inserted _visit) inserted)
                 (defvar sample-after-insert-count nil)
                 (defun sample-after-insert (inserted)
                   (setq sample-after-insert-count inserted)
                   inserted)
                 (let ((file-name-handler-alist
                        '(("\\`/sample-insert-handler" . sample-insert-handler)))
                       (after-insert-file-functions '(sample-after-insert))
                       sample-after-insert-count)
                   (with-temp-buffer
                     (let ((result
                            (insert-file-contents "/sample-insert-handler")))
                       (list result
                             (buffer-string)
                             buffer-file-coding-system
                             sample-after-insert-count)))))"#,
        ),
        Value::list([
            Value::list([
                Value::String(SharedText::from_host_str("/sample-insert-handler")),
                Value::Integer(8),
            ]),
            Value::String(SharedText::from_host_str("handled\n")),
            Value::Symbol("iso-2022-7bit-unix".into()),
            Value::Integer(8),
        ])
    );
}

#[test]
fn file_name_handlers_drive_real_io_and_quoted_names_reach_only_the_host_path() {
    let mut interp = Interpreter::new();
    crate::test_support::replace_with_gnu_batch_runtime(&mut interp);
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(let* ((path (make-temp-file "emaxx-handler-io"))
                      (quoted (file-name-quote path))
                      (link (concat path ".link"))
                      (magic (concat path ".magic"))
                      (magic-handler
                       (lambda (operation &rest arguments)
                         (let ((file-name-handler-alist nil))
                           (setcar arguments
                                   (substring (car arguments) 0 -6))
                           (apply operation arguments)))))
                 (unwind-protect
                     (let ((file-name-handler-alist
                            (cons (cons "\\.magic\\'" magic-handler)
                                  file-name-handler-alist)))
                       (list (file-name-quoted-p quoted)
                             (file-exists-p quoted)
                             (file-exists-p magic)
                             (progn (add-name-to-file quoted link)
                                    (prog1 (and (file-exists-p link)
                                                (null (access-file link "test")))
                                      (delete-file link)))
                             (equal (file-name-directory quoted)
                                    (file-name-quote
                                     (file-name-directory path)))
                             (with-temp-buffer
                               (insert-file-contents quoted :visit)
                               (let* ((actual nil)
                                      (base-handlers file-name-handler-alist)
                                      (log (lambda (&rest arguments)
                                             (setq actual arguments)
                                             (let ((file-name-handler-alist base-handlers))
                                               (apply #'file-name-non-special arguments))))
                                      (file-name-handler-alist
                                       (cons (cons "\\`/:" log)
                                             file-name-handler-alist))
                                      (visiting (current-buffer)))
                                 (and (equal buffer-file-name quoted)
                                      (file-name-quoted-p buffer-file-name)
                                      (with-temp-buffer
                                        (verify-visited-file-modtime visiting))
                                      (verify-visited-file-modtime)
                                      actual)))
                             (find-file-name-handler
                              quoted 'file-exists-p)))
                   (delete-file path)))"#,
        ),
        Value::list([
            Value::T,
            Value::T,
            Value::T,
            Value::T,
            Value::T,
            Value::list([
                Value::Symbol("verify-visited-file-modtime".into()),
                Value::Nil,
            ]),
            Value::Symbol("file-name-non-special".into()),
        ])
    );
}

#[test]
fn preloaded_file_name_transforms_and_temp_directory_are_dynamic() {
    let mut interp = Interpreter::new();
    crate::test_support::replace_with_gnu_batch_runtime(&mut interp);
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(progn
                 (defun sample-make-temp-file () (make-temp-file "child"))
                 (with-temp-buffer
                   (setq buffer-file-name "/tmp/foo.txt")
                   (let* ((directory (make-temp-file "emaxx-temp-scope" t))
                          (temporary-file-directory
                           (file-name-as-directory directory))
                          (child (sample-make-temp-file)))
                     (unwind-protect
                         (list (make-auto-save-file-name)
                               (let ((auto-save-file-name-transforms
                                      '(("\\`/.*/\\([^/]+\\)\\'"
                                         "/var/tmp/\\1" t))))
                                 (make-auto-save-file-name))
                               (let ((lock-file-name-transforms nil))
                                 (make-lock-file-name buffer-file-name))
                               (string-prefix-p temporary-file-directory child))
                       (delete-file child)
                       (delete-directory directory)))))"#,
        ),
        Value::list([
            Value::String(SharedText::from_host_str("/tmp/#foo.txt#")),
            Value::String(SharedText::from_host_str("/var/tmp/#!tmp!foo.txt#")),
            Value::String(SharedText::from_host_str("/tmp/.#foo.txt")),
            Value::T,
        ])
    );
}

#[test]
fn quoted_visited_buffers_use_local_host_paths_without_losing_lisp_spelling() {
    let mut interp = Interpreter::new();
    crate::test_support::replace_with_gnu_batch_runtime(&mut interp);
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(let* ((path (make-temp-file "emaxx-quoted-visit"))
                      (quoted (file-name-quote path))
                      (buffer (find-file-noselect quoted)))
                 (unwind-protect
                     (with-current-buffer buffer
                       (list (file-name-quoted-p buffer-file-name)
                             (stringp (make-auto-save-file-name))
                             (null (set-visited-file-modtime))))
                   (kill-buffer buffer)
                   (delete-file path)))"#,
        ),
        Value::list([Value::T, Value::T, Value::T])
    );
}

#[test]
fn quoted_visited_buffers_compose_with_earlier_file_name_handlers() {
    assert_eq!(
        eval_str_with_upstream_batch(
            r#"
                (progn
                  (require 'ert-x)
                  (defconst emaxx-test-special-extension ".special")
                  (defconst emaxx-test-special-regexp "\\.special\\'")
                  (defun emaxx-test-special-handler (operation &rest args)
                    (let ((args (copy-sequence args))
                          (file-name-handler-alist
                           (delete
                            (rassoc 'emaxx-test-special-handler
                                    file-name-handler-alist)
                            file-name-handler-alist)))
                      (let ((tail args))
                        (while tail
                          (when (and (stringp (car tail))
                                     (not (file-name-quoted-p (car tail)))
                                     (string-match emaxx-test-special-regexp
                                                   (car tail)))
                            (setcar tail (replace-match "" nil nil (car tail))))
                          (setq tail (cdr tail))))
                      (apply operation args)))
                  (let* ((directory (make-temp-file "emaxx-special-quoted" t))
                         (temporary-file-directory
                          (file-name-as-directory directory))
                         (file-name-handler-alist
                          `((,emaxx-test-special-regexp
                             . emaxx-test-special-handler)
                            . ,file-name-handler-alist))
                         (actual (make-temp-file "emaxx-special-file"))
                         (name (concat actual emaxx-test-special-extension))
                         (quoted (file-name-quote name))
                         quoted-buffer normal-buffer)
                    (unwind-protect
                        (progn
                          (setq quoted-buffer (find-file-noselect quoted))
                          (let ((quoted-auto-save
                                 (with-current-buffer quoted-buffer
                                   (make-auto-save-file-name)))
                                (quoted-name
                                 (buffer-file-name quoted-buffer)))
                            (kill-buffer quoted-buffer)
                            (setq quoted-buffer nil)
                            (setq normal-buffer (find-file-noselect name))
                            (with-current-buffer normal-buffer
                              (list (equal quoted-name quoted)
                                    (stringp quoted-auto-save)
                                    (null (set-visited-file-modtime))
                                    (equal buffer-file-name actual)
                                    (not (equal quoted-auto-save
                                                (make-auto-save-file-name)))))))
                      (when (bufferp quoted-buffer) (kill-buffer quoted-buffer))
                      (when (bufferp normal-buffer) (kill-buffer normal-buffer))
                      (when (file-exists-p actual) (delete-file actual))
                      (delete-directory directory t))))
                "#
        ),
        Value::list([Value::T, Value::T, Value::T, Value::T, Value::T])
    );
}

#[test]
fn unix_file_metadata_buffer_lookup_and_exec_path_use_host_facts() {
    let mut interp = Interpreter::new();
    crate::test_support::replace_with_gnu_batch_runtime(&mut interp);
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(let ((path (make-temp-file "emaxx-host-file")))
                 (unwind-protect
                     (progn
                       (set-file-modes path #o755)
                       (with-temp-buffer
                         (insert-file-contents path :visit)
                         (list (= (file-attribute-user-id
                                   (file-attributes path 'integer))
                                  (user-uid))
                               (consp (visited-file-modtime))
                               ;; files.el records the truename, not
                               ;; insert-file-contents.
                               (null buffer-file-truename)
                               (progn
                                 (setq buffer-file-truename (file-truename path))
                                 (eq (find-buffer 'buffer-file-truename
                                                  (file-truename path))
                                     (current-buffer)))
                               (let ((exec-path
                                      (list (file-name-directory path))))
                                 (equal path
                                        (executable-find
                                         (file-name-nondirectory path)))))))
                   (delete-file path)))"#,
        ),
        Value::list([Value::T, Value::T, Value::T, Value::T, Value::T])
    );
}

#[test]
fn preloaded_file_buffer_policy_is_bound_and_truly_buffer_local() {
    assert_eq!(
        eval_str_with_upstream_batch(
            r#"(progn
                 (defun sample-dialog-policy () use-dialog-box)
                 (let ((first (generate-new-buffer " *sample-policy-1*"))
                     (second (generate-new-buffer " *sample-policy-2*")))
                 (unwind-protect
                     (progn
                       (with-current-buffer first
                         (setq buffer-offer-save t vc-mode 'Git))
                       (list (boundp 'uniquify-trailing-separator-p)
                             uniquify-trailing-separator-p
                             (with-current-buffer first buffer-offer-save)
                             (with-current-buffer second buffer-offer-save)
                             (with-current-buffer first vc-mode)
                             (with-current-buffer second vc-mode)
                             (let ((use-dialog-box nil))
                               (sample-dialog-policy))
                             (fboundp 'uniquify--create-file-buffer-advice)
                             (fboundp 'vc-before-save)
                             (null (string-match mounted-file-systems
                                                 "/private/var/tmp"))
                             (numberp (string-match mounted-file-systems
                                                    "/mnt/share"))))
                   (kill-buffer first)
                   (kill-buffer second))))"#,
        ),
        Value::list([
            Value::T,
            Value::Nil,
            Value::T,
            Value::Nil,
            Value::Symbol("Git".into()),
            Value::Nil,
            Value::Nil,
            Value::T,
            Value::T,
            Value::T,
            Value::T,
        ])
    );
}

#[test]
fn normal_mode_uses_gnu_cookie_directory_interpreter_and_magic_precedence() {
    let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
    assert_eq!(
        eval_str_with(
            &mut interp,
            r##"(let ((directory (make-temp-file "emaxx-mode-pipeline" t)))
                 (unwind-protect
                     (let ((file (expand-file-name "sample.quux" directory))
                           (locals (expand-file-name ".dir-locals.el" directory)))
                       (with-temp-file locals
                         (insert "((auto-mode-alist . ((\"\\\\.quux\\\\'\" . tcl-mode))))"))
                       (with-temp-file file (insert "puts hello"))
                       (list
                        (with-temp-buffer
                          (insert "-*- mode: notexist; mode: text -*-")
                          (normal-mode)
                          major-mode)
                        (with-temp-buffer
                          (insert "Local variables:\nmode: text\nmode: outline\nend:\n")
                          (normal-mode)
                          major-mode)
                        (with-current-buffer (find-file-noselect file) major-mode)
                        (with-temp-buffer
                          (insert "#!/bin/bash")
                          (normal-mode)
                          (list (derived-mode-p 'sh-base-mode) sh-shell))
                        (let ((magic-mode-alist '(("my-tag" . text-mode))))
                          (with-temp-buffer
                            (insert "my-tag")
                            (normal-mode)
                            major-mode))
                        (with-temp-buffer
                          (insert "<!doctype html>")
                          (normal-mode)
                          major-mode)))
                   (delete-directory directory t)))"##,
        ),
        Value::list([
            Value::Symbol("text-mode".into()),
            Value::Symbol("outline-mode".into()),
            Value::Symbol("tcl-mode".into()),
            // GNU `derived-mode-p' returns the matching ancestor symbol, not
            // a canonical boolean.
            Value::list([
                Value::Symbol("sh-base-mode".into()),
                Value::Symbol("bash".into()),
            ]),
            Value::Symbol("text-mode".into()),
            Value::Symbol("mhtml-mode".into()),
        ]),
        "GNU Lisp messages: {}",
        eval_str_with(
            &mut interp,
            r#"(if (get-buffer "*Messages*")
                   (with-current-buffer "*Messages*" (buffer-string))
                 "No messages buffer")"#,
        )
    );
}

#[test]
fn remote_default_directory_does_not_reclassify_absolute_or_remote_probe_names() {
    assert_eq!(
        // `file-remote-p' is GNU Elisp owned by preloaded files.el.
        eval_str_with_upstream_batch(
            r#"(let ((default-directory "/mock::/tmp/work/"))
                 (list (file-remote-p "sh")
                       (file-executable-p "/bin/sh")
                       (file-regular-p "/bin/sh")))"#
        ),
        Value::list([Value::Nil, Value::T, Value::T])
    );
}

#[test]
fn buffer_lock_lifecycle_uses_the_public_file_handler_route() {
    assert_eq!(
        eval_str(
            r#"(let (operations)
                  (defun emaxx-test-lock-handler (operation &rest _args)
                    (push operation operations)
                    nil)
                  (let ((file-name-handler-alist
                         '(("\\`/sample:" . emaxx-test-lock-handler))))
                    (with-temp-buffer
                      (setq buffer-file-name "/sample:host:/tmp/file"
                            buffer-file-truename buffer-file-name)
                      (insert "x")
                      (set-buffer-modified-p nil)))
                  (nreverse operations))"#,
        ),
        Value::list([Value::symbol("lock-file"), Value::symbol("unlock-file"),])
    );
}

#[test]
fn make_process_file_handler_uses_the_registered_gnu_dispatch_route() {
    assert_eq!(
        eval_str(
            r#"(progn
                 (defvar process-handler-call nil)
                 (defalias
                  'process-handler
                  #'(lambda (operation &rest arguments)
                      (setq process-handler-call (cons operation arguments))
                      'handled))
                 (let ((default-directory "/sample:host:/tmp/")
                       (file-name-handler-alist
                        '(("\\`/sample:" . process-handler))))
                   (list
                    (make-process :name "sample"
                                  :command '("unused")
                                  :file-handler t)
                    process-handler-call)))"#,
        ),
        Value::list([
            Value::symbol("handled"),
            Value::list([
                Value::symbol("make-process"),
                Value::symbol(":name"),
                Value::String(SharedText::from_host_str("sample")),
                Value::symbol(":command"),
                Value::list([Value::String(SharedText::from_host_str("unused"))]),
                Value::symbol(":file-handler"),
                Value::T,
            ]),
        ])
    );
}

#[test]
fn make_process_delegates_before_command_validation_and_empty_call_returns_nil() {
    assert_eq!(
        eval_str(
            r#"(progn
                 (defalias
                  'process-handler
                  #'(lambda (operation &rest arguments)
                      (list operation arguments)))
                 (let ((default-directory "/sample:host:/tmp/")
                       (file-name-handler-alist
                        '(("\\`/sample:" . process-handler))))
                   (list
                    (make-process)
                    (make-process :name "sample"
                                  :command nil
                                  :file-handler t))))"#,
        ),
        Value::list([
            Value::Nil,
            Value::list([
                Value::symbol("make-process"),
                Value::list([
                    Value::symbol(":name"),
                    Value::String(SharedText::from_host_str("sample")),
                    Value::symbol(":command"),
                    Value::Nil,
                    Value::symbol(":file-handler"),
                    Value::T,
                ]),
            ]),
        ])
    );
}

#[test]
fn system_process_queries_use_remote_default_directory_handlers_like_emacs() {
    assert_eq!(
        eval_str(
            r#"(progn
                 (defalias
                  'process-query-handler
                  #'(lambda (operation &rest arguments)
                      (list operation arguments)))
                 (let ((default-directory "/sample:host:/tmp/")
                       (file-name-handler-alist
                        '(("\\`/sample:" . process-query-handler))))
                   (list (list-system-processes)
                         (process-attributes 42))))"#,
        ),
        Value::list([
            Value::list([Value::symbol("list-system-processes"), Value::Nil,]),
            Value::list([
                Value::symbol("process-attributes"),
                Value::list([Value::Integer(42)]),
            ]),
        ])
    );
}

#[test]
fn lexical_file_name_operations_ignore_a_remote_default_directory() {
    assert_eq!(
        eval_str(
            r#"(progn
                 (defun sample-unreachable-file-handler
                     (&rest _args)
                   (error "lexical operation reached remote handler"))
                 (let ((default-directory "/mock::/tmp/work/")
                       (file-name-handler-alist
                        '(("\\`/mock:" . sample-unreachable-file-handler))))
                   (list (file-name-nondirectory "sh")
                         (file-name-directory "bin/sh")
                         (file-name-as-directory "bin"))))"#
        ),
        Value::list([
            Value::String(SharedText::from_host_str("sh")),
            Value::String(SharedText::from_host_str("bin/")),
            Value::String(SharedText::from_host_str("bin/")),
        ])
    );
}

#[test]
fn default_directory_binding_is_visible_to_called_functions() {
    assert_eq!(
        eval_str(
            r#"(progn
                 (defun sample-called-default-directory () default-directory)
                 (let ((default-directory "/mock::/tmp/work/"))
                   (list (special-variable-p 'default-directory)
                         (sample-called-default-directory))))"#
        ),
        Value::list([
            Value::T,
            Value::String(SharedText::from_host_str("/mock::/tmp/work/")),
        ])
    );
}

#[test]
fn copy_alist_copies_entry_cells() {
    assert_eq!(
        eval_str(
            "(let* ((orig (list (cons 'a 1)))
                        (copy (copy-alist orig)))
                   (setcdr (car copy) 2)
                   (list orig copy))"
        ),
        Value::list([
            Value::list([Value::cons(Value::symbol("a"), Value::int(1))]),
            Value::list([Value::cons(Value::symbol("a"), Value::int(2))]),
        ])
    );
}

#[test]
fn copy_alist_rejects_vectors_and_strings() {
    assert!(matches!(
        eval_str("(condition-case err (copy-alist [(a . 1)]) (wrong-type-argument 'caught))").kind(),
        Kind::Symbol(name) if name.is_interned_as("caught")
    ));
    assert!(matches!(
        eval_str("(condition-case err (copy-alist \"abc\") (wrong-type-argument 'caught))").kind(),
        Kind::Symbol(name) if name.is_interned_as("caught")
    ));
}

#[test]
fn float_constants_are_available_as_builtin_variables() {
    // float-sup.el owns these; they exist only in the loaded image.
    assert_eq!(
        eval_str_with_upstream_batch("float-e"),
        Value::float(std::f64::consts::E)
    );
    assert_eq!(
        eval_str_with_upstream_batch("float-pi"),
        Value::float(std::f64::consts::PI)
    );
}

#[test]
fn preloaded_system_name_variable_matches_the_host_primitive() {
    assert_eq!(
        eval_str(
            "(list (boundp 'system-name) (stringp system-name)\
                        (equal system-name (system-name)))"
        ),
        Value::list([Value::T, Value::T, Value::T])
    );
}

#[test]
fn native_window_scroll_policy_is_bound_and_dynamically_special() {
    assert_eq!(
        eval_str(
            "(progn
               (defun sample-window-scroll-targets ()
                 (list minibuffer-scroll-window
                       other-window-scroll-buffer
                       other-window-scroll-default))
               (list
                (mapcar #'boundp '(minibuffer-scroll-window
                                    other-window-scroll-buffer
                                    other-window-scroll-default))
                (mapcar #'special-variable-p '(minibuffer-scroll-window
                                                other-window-scroll-buffer
                                                other-window-scroll-default))
                (let ((minibuffer-scroll-window 'mini)
                      (other-window-scroll-buffer 'buffer)
                      (other-window-scroll-default 'fallback))
                  (sample-window-scroll-targets))))"
        ),
        Value::list([
            Value::list([Value::T, Value::T, Value::T]),
            Value::list([Value::T, Value::T, Value::T]),
            Value::list([
                Value::symbol("mini"),
                Value::symbol("buffer"),
                Value::symbol("fallback"),
            ]),
        ])
    );
}

#[test]
fn format_mode_line_is_a_batch_no_op_before_inspecting_the_format() {
    assert_eq!(
        eval_str(
            "(list (format-mode-line 'missing-mode-line-variable)
                   (format-mode-line '(\"ignored\" (:eval (error \"unreachable\")))
                                     t nil nil))"
        ),
        Value::list([
            Value::String(SharedText::new(String::new())),
            Value::String(SharedText::new(String::new()))
        ])
    );
}

#[test]
fn buffer_modified_p_honors_its_optional_buffer_argument() {
    assert_eq!(
        eval_str(
            "(let ((clean (get-buffer-create \" *clean*\"))
                   (dirty (get-buffer-create \" *dirty*\")))
               (with-current-buffer clean
                 (insert \"clean\")
                 (set-buffer-modified-p nil))
               (with-current-buffer dirty
                 (insert \"dirty\")
                 (list (buffer-modified-p clean)
                       (buffer-modified-p dirty)
                       (buffer-modified-p))))"
        ),
        Value::list([Value::Nil, Value::T, Value::T])
    );
}

#[test]
fn native_buffer_ticks_are_signed_distinct_and_honor_buffer_arguments() {
    assert_eq!(
        eval_str(
            "(let* ((current (current-buffer))
                    (before (buffer-modified-tick current))
                    (other (get-buffer-create \" *tick-contract*\")))
               (internal--set-buffer-modified-tick -3 other)
               (list
                 (buffer-modified-tick other)
                 (buffer-chars-modified-tick other)
                 (with-current-buffer other
                   (insert \"x\")
                   (list
                     (buffer-modified-tick)
                     (buffer-chars-modified-tick)))
                 (= before (buffer-modified-tick current))
                 (list
                   (subrp
                     (symbol-function
                       'internal--set-buffer-modified-tick))
                   (func-arity
                     'internal--set-buffer-modified-tick))))"
        ),
        Value::list([
            Value::Integer(-3),
            Value::Integer(1),
            Value::list([Value::Integer(-2), Value::Integer(-2)]),
            Value::T,
            Value::list([Value::T, Value::cons(Value::Integer(1), Value::Integer(2)),]),
        ])
    );
}

#[test]
fn gc_counter_variables_are_available_for_benchmark() {
    // alloc.c's gcs_done and Vgc_elapsed: the collections so far and the
    // seconds they took.  Loading the fixture conses past the threshold,
    // so collections may already have run (GNU's batch boot reports one).
    assert_eq!(
        eval_str("(list (natnump gcs-done) (floatp gc-elapsed) (>= gc-elapsed 0.0))"),
        Value::list([Value::T, Value::T, Value::T])
    );
    assert_eq!(
        eval_str(
            "(let ((done gcs-done) (elapsed gc-elapsed)) \
               (garbage-collect) \
               (list (- gcs-done done) (>= gc-elapsed elapsed)))"
        ),
        Value::list([Value::Integer(1), Value::T])
    );
}

#[test]
fn case_fold_search_is_special_and_auto_buffer_local() {
    let mut interp = gnu_early_lisp_interpreter();
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(progn
                     (defun case-fold-helper ()
                       (string-match-p "A" "a"))
                     (list
                      (let ((case-fold-search nil))
                        (case-fold-helper))
                      (with-temp-buffer
                        (setq case-fold-search nil)
                        (default-value 'case-fold-search))
                      case-fold-search))"#
        ),
        Value::list([Value::Nil, Value::T, Value::T])
    );
}

#[test]
fn line_formats_are_bound_special_and_auto_buffer_local() {
    let mut interp = gnu_early_lisp_interpreter();
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(let ((default-mode-line mode-line-format))
                 (list
                  (mapcar (lambda (variable)
                            (list (boundp variable)
                                  (special-variable-p variable)
                                  (local-variable-if-set-p variable)))
                          '(mode-line-format header-line-format tab-line-format))
                  (with-temp-buffer
                    (setq mode-line-format '(temporary))
                    (list mode-line-format
                          (equal (default-value 'mode-line-format)
                                 default-mode-line)))
                  (equal mode-line-format default-mode-line)))"#
        ),
        Value::list([
            Value::list([
                Value::list([Value::T, Value::T, Value::T]),
                Value::list([Value::T, Value::T, Value::T]),
                Value::list([Value::T, Value::T, Value::T]),
            ]),
            Value::list([Value::list([Value::Symbol("temporary".into())]), Value::T,]),
            Value::T,
        ])
    );
}

#[test]
fn header_line_format_accepts_a_quoted_eval_form_as_data() {
    assert_eq!(
        eval_str(
            "(with-temp-buffer
               (setq header-line-format
                     '(:eval (get-text-property (point-min) 'header-line)))
               header-line-format)"
        ),
        Value::list([
            Value::Symbol(":eval".into()),
            Value::list([
                Value::Symbol("get-text-property".into()),
                Value::list([Value::Symbol("point-min".into())]),
                Value::list([
                    Value::Symbol("quote".into()),
                    Value::Symbol("header-line".into()),
                ]),
            ]),
        ])
    );
}

#[test]
fn editing_command_state_defaults_are_bound() {
    let mut interp = gnu_early_lisp_interpreter();
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(list
                    buffer-read-only
                    this-command
                    last-command
                    (with-temp-buffer
                      (setq buffer-read-only t)
                      (default-value 'buffer-read-only))
                    buffer-read-only)"#
        ),
        Value::list([Value::Nil, Value::Nil, Value::Nil, Value::Nil, Value::Nil])
    );
}

#[test]
fn command_loop_c_variables_are_dynamic_across_function_calls() {
    assert_eq!(
        eval_str(
            r#"(progn
                 (defun emaxx-test-command-loop-state ()
                   (list this-command
                         real-this-command
                         this-original-command
                         last-command))
                 (let ((this-command 'self-insert-command)
                       (real-this-command 'self-insert-command)
                       (this-original-command 'self-insert-command)
                       (last-command 'previous-command))
                   (list
                    (emaxx-test-command-loop-state)
                    (memq this-command '(self-insert-command delete-backward-char))
                    (mapcar #'special-variable-p
                            '(this-command real-this-command
                              this-original-command last-command)))))"#
        ),
        Value::list([
            Value::list([
                Value::Symbol("self-insert-command".into()),
                Value::Symbol("self-insert-command".into()),
                Value::Symbol("self-insert-command".into()),
                Value::Symbol("previous-command".into()),
            ]),
            Value::list([
                Value::Symbol("self-insert-command".into()),
                Value::Symbol("delete-backward-char".into()),
            ]),
            Value::list([Value::T, Value::T, Value::T, Value::T]),
        ])
    );
}

#[test]
fn installation_directory_c_variables_are_dynamic_across_function_calls() {
    assert_eq!(
        eval_str(
            r#"(progn
                 (defun emaxx-test-installation-directories ()
                   (list source-directory data-directory doc-directory
                         configure-info-directory))
                 (let ((source-directory "/source/")
                       (data-directory "/data/")
                       (doc-directory "/doc/")
                       (configure-info-directory "/info/"))
                   (list
                    (emaxx-test-installation-directories)
                    (mapcar #'special-variable-p
                            '(source-directory data-directory doc-directory
                              configure-info-directory)))))"#
        ),
        Value::list([
            Value::list([
                Value::String(SharedText::from_host_str("/source/")),
                Value::String(SharedText::from_host_str("/data/")),
                Value::String(SharedText::from_host_str("/doc/")),
                Value::String(SharedText::from_host_str("/info/")),
            ]),
            Value::list([Value::T, Value::T, Value::T, Value::T]),
        ])
    );
}

#[test]
fn recursive_minibuffer_c_policy_is_bound_and_special() {
    assert_eq!(
        eval_str(
            r#"(progn
                 (defun emaxx-test-recursive-minibuffer-policy ()
                   enable-recursive-minibuffers)
                 (list enable-recursive-minibuffers
                       (special-variable-p 'enable-recursive-minibuffers)
                       (let ((enable-recursive-minibuffers t))
                         (emaxx-test-recursive-minibuffer-policy))))"#
        ),
        Value::list([Value::Nil, Value::T, Value::T])
    );
}

#[test]
fn file_completion_minibuffer_policy_is_bound_and_special() {
    assert_eq!(
        eval_str(
            "(list minibuffer-completing-file-name
                   (special-variable-p
                    'minibuffer-completing-file-name))"
        ),
        Value::list([Value::Nil, Value::T])
    );
}

#[test]
fn native_minibuffer_completion_session_state_is_bound_and_special() {
    assert_eq!(
        eval_str(
            "(mapcar (lambda (name)
                       (list (boundp name)
                             (symbol-value name)
                             (special-variable-p name)))
                     '(minibuffer-completion-table
                       minibuffer-completion-predicate
                       minibuffer-completion-confirm))"
        ),
        Value::list(std::iter::repeat_n(
            Value::list([Value::T, Value::Nil, Value::T]),
            3
        ))
    );
}

#[test]
fn evaluator_debugger_policy_is_bound_and_dynamic_across_function_calls() {
    let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(progn
                 (defun emaxx-test-active-debugger-policy ()
                   (list debugger debug-on-error debug-on-quit debug-on-signal
                         debugger-may-continue debug-on-next-call
                         backtrace-on-error-noninteractive))
                 ;; debug-on-next-call enters the debugger at the call
                 ;; below, clearing the flag, and again with (exit VALUE)
                 ;; as it returns, whose value is the call's.
                 (defun emaxx-test-debugger (&rest args) (cadr args))
                 (list
                  (emaxx-test-active-debugger-policy)
                  (mapcar #'special-variable-p
                          '(debugger debug-on-error debug-on-quit debug-on-signal
                            debugger-may-continue debug-on-next-call
                            backtrace-on-error-noninteractive))
                  (let ((debugger 'emaxx-test-debugger)
                        (debug-on-error t)
                        (debug-on-quit t)
                        (debug-on-signal t)
                        (debugger-may-continue nil)
                        (debug-on-next-call t)
                        (backtrace-on-error-noninteractive nil))
                    (emaxx-test-active-debugger-policy))))"#
        ),
        Value::list([
            Value::list([
                Value::Symbol("debug".into()),
                Value::Nil,
                Value::Nil,
                Value::Nil,
                Value::T,
                Value::Nil,
                Value::T,
            ]),
            Value::list([
                Value::T,
                Value::T,
                Value::T,
                Value::T,
                Value::T,
                Value::T,
                Value::T,
            ]),
            Value::list([
                Value::Symbol("emaxx-test-debugger".into()),
                Value::T,
                Value::T,
                Value::T,
                Value::Nil,
                Value::Nil,
                Value::Nil,
            ]),
        ])
    );
}

#[test]
fn process_runtime_defaults_match_dumped_process_c_state() {
    assert_eq!(
        eval_str(
            "(list delete-exited-processes
                   default-process-coding-system
                   process-connection-type
                   process-adaptive-read-buffering
                   process-prioritize-lower-fds
                   interrupt-process-functions
                   signal-process-functions
                   internal--daemon-sockname
                   read-process-output-max
                   fast-read-process-output
                   process-error-pause-time)"
        ),
        Value::list([
            Value::T,
            // coding.c leaves it nil until mule-cmds.el sets it.
            Value::Nil,
            Value::T,
            Value::T,
            Value::Nil,
            Value::list([Value::Symbol("internal-default-interrupt-process".into())]),
            Value::list([Value::Symbol("internal-default-signal-process".into())]),
            Value::Nil,
            Value::Integer(65_536),
            Value::T,
            Value::Integer(1),
        ])
    );
}

#[test]
fn coding_system_eol_type_treats_nil_as_no_conversion() {
    assert_eq!(eval_str("(coding-system-eol-type nil)"), Value::Integer(0));
}

#[test]
fn buffer_read_only_let_binding_is_local_to_its_buffer() {
    assert_eq!(
        eval_str(
            r#"(with-temp-buffer
                  (let ((buffer-read-only t))
                    (list
                     (condition-case err
                         (progn (insert "blocked") 'wrong)
                       (buffer-read-only (car err)))
                     (with-temp-buffer
                       (insert "writable")
                       (buffer-string))
                     buffer-read-only)))"#
        ),
        Value::list([
            Value::Symbol("buffer-read-only".into()),
            Value::String(SharedText::from_host_str("writable")),
            Value::T,
        ])
    );
}

#[test]
fn new_buffers_inherit_default_directory_but_not_read_only() {
    assert_eq!(
        eval_str(
            r#"(let ((default-directory "/tmp/emaxx-inherited-directory/")
                     (buffer-read-only t))
                  (with-temp-buffer
                    (list default-directory buffer-read-only)))"#,
        ),
        Value::list([
            Value::String(SharedText::from_host_str("/tmp/emaxx-inherited-directory/")),
            Value::Nil,
        ])
    );
}

#[test]
fn buffer_local_variables_order_lists_every_native_slot_once() {
    let mut ordered = crate::lisp::eval::BUFFER_LOCAL_VARIABLES_ORDER.to_vec();
    let mut manifest = GNU_NATIVE_PER_BUFFER_VARIABLES
        .iter()
        .map(|variable| variable.name)
        .filter(|name| *name != "buffer-undo-list")
        .collect::<Vec<_>>();
    ordered.sort_unstable();
    manifest.sort_unstable();
    assert_eq!(ordered, manifest);
}

#[test]
fn native_per_buffer_manifest_is_special_and_automatically_local() {
    let interp = Interpreter::new();
    let mut unbound = Vec::new();
    for variable in GNU_NATIVE_PER_BUFFER_VARIABLES {
        let name = variable.name;
        assert!(
            interp.is_per_buffer_special(name),
            "GNU DEFVAR_PER_BUFFER `{name}` must retain native forwarding semantics"
        );
        assert!(
            interp.is_auto_buffer_local_symbol(&SymbolName::intern_str(name)),
            "GNU DEFVAR_PER_BUFFER `{name}` must become local when assigned"
        );
        assert_eq!(
            interp.is_always_buffer_local_symbol(&SymbolName::intern_str(name)),
            variable.always_local,
            "GNU DEFVAR_PER_BUFFER `{name}` has the wrong default-inheriting/always-local subtype"
        );
        assert_eq!(
            interp
                .get_symbol_property(name, "permanent-local")
                .is_some_and(|value| value.is_truthy()),
            variable.permanent,
            "GNU DEFVAR_PER_BUFFER `{name}` has the wrong permanence metadata"
        );
        if interp.symbol_value(name).is_none() {
            unbound.push(name);
        }
    }
    assert!(
        unbound.is_empty(),
        "GNU DEFVAR_PER_BUFFER slots cannot be void: {unbound:?}"
    );
    let mut unique = std::collections::HashSet::new();
    assert!(
        GNU_NATIVE_PER_BUFFER_VARIABLES
            .iter()
            .all(|variable| unique.insert(variable.name)),
        "native per-buffer manifest contains a duplicate entry"
    );
}

#[test]
fn builtin_startup_defaults_are_intrinsically_special() {
    let interp = Interpreter::new();
    for name in [
        "resize-mini-windows",
        "max-mini-window-height",
        "inhibit-point-motion-hooks",
        "inhibit-x-resources",
        "tab-bar-mode",
        "auto-resize-tab-bars",
        "auto-raise-tab-bar-buttons",
        "auto-resize-tool-bars",
        "auto-raise-tool-bar-buttons",
        "tab-bar-border",
        "tab-bar-button-margin",
        "tab-bar-button-relief",
        "tool-bar-border",
        "tool-bar-button-margin",
        "tool-bar-button-relief",
        "read-minibuffer-restore-windows",
    ] {
        assert!(
            interp.builtin_var_value(name).is_some(),
            "missing `{name}` default"
        );
        assert!(
            interp.is_special_variable_symbol(&crate::lisp::types::SymbolName::intern_str(name)),
            "builtin startup variable `{name}` did not inherit special binding semantics"
        );
    }
    assert_eq!(
        eval_str(
            "(progn
               (defun emaxx-test-native-startup-bindings ()
                 (list resize-mini-windows max-mini-window-height
                       inhibit-point-motion-hooks inhibit-x-resources
                       tab-bar-mode))
               (let ((resize-mini-windows nil)
                     (max-mini-window-height 7)
                     (inhibit-point-motion-hooks nil)
                     (inhibit-x-resources nil)
                     (tab-bar-mode t))
                 (emaxx-test-native-startup-bindings)))"
        ),
        Value::list([
            Value::Nil,
            Value::Integer(7),
            Value::Nil,
            Value::Nil,
            Value::T,
        ])
    );
    assert_eq!(
        eval_str(
            "(list auto-resize-tab-bars auto-raise-tab-bar-buttons
                   auto-resize-tool-bars auto-raise-tool-bar-buttons
                   tab-bar-border tab-bar-button-margin tab-bar-button-relief
                   tool-bar-border tool-bar-button-margin tool-bar-button-relief
                   read-minibuffer-restore-windows)"
        ),
        Value::list([
            Value::T,
            Value::T,
            Value::T,
            Value::T,
            Value::Symbol("internal-border-width".into()),
            Value::Integer(1),
            Value::Integer(1),
            Value::Symbol("internal-border-width".into()),
            Value::Integer(4),
            Value::Integer(1),
            Value::T,
        ])
    );
}

#[test]
fn native_symbol_position_switch_is_bound_nil_and_dynamically_special() {
    assert_eq!(
        eval_str(
            "(progn
               (defalias 'test--read-symbol-position-switch
                 (function (lambda () symbols-with-pos-enabled)))
               (list (boundp 'symbols-with-pos-enabled)
                     symbols-with-pos-enabled
                     (special-variable-p 'symbols-with-pos-enabled)
                     (let ((symbols-with-pos-enabled t))
                       (test--read-symbol-position-switch))))"
        ),
        Value::list([Value::T, Value::Nil, Value::T, Value::T])
    );
}

#[test]
fn fboundp_obeys_gnu_check_symbol_for_positioned_symbols() {
    assert_eq!(
        eval_str(
            "(let ((positioned (position-symbol 'car 7)))
               (list
                 (let ((symbols-with-pos-enabled t))
                   (fboundp positioned))
                 (let ((symbols-with-pos-enabled nil))
                   (condition-case nil
                       (progn (fboundp positioned) 'no-error)
                     (wrong-type-argument 'wrong-type-argument)))))"
        ),
        Value::list([Value::T, Value::Symbol("wrong-type-argument".into()),])
    );
}

#[test]
fn delete_and_delete_dups_obey_positioned_symbol_equality() {
    // `let-alist' uses `delete-dups' while macroexpanding forms read by the
    // byte compiler.  Distinct source occurrences of the same symbol must
    // therefore compare as equal while symbols-with-pos-enabled is active.
    assert_eq!(
        eval_str(
            r#"(let* ((symbols-with-pos-enabled t)
                       (symbols (read-positioning-symbols "(foo foo)"))
                       (first (car symbols))
                       (second (cadr symbols)))
                  (list (length (delete second (list first second)))
                        (length (delete-dups (list first second)))))"#
        ),
        Value::list([Value::Integer(0), Value::Integer(1)])
    );
}

#[test]
fn get_and_put_use_gnu_eq_for_arbitrary_and_positioned_property_keys() {
    assert_eq!(
        eval_str(
            "(let ((bare-owner (make-symbol \"bare-owner\"))
                   (record-owner (make-symbol \"record-owner\"))
                   (integer-owner (make-symbol \"integer-owner\"))
                   (positioned (position-symbol 'rx-definition 7)))
               (put bare-owner 'rx-definition 42)
               (put integer-owner 9 81)
               (list
                (let ((symbols-with-pos-enabled nil))
                  (get bare-owner positioned))
                (let ((symbols-with-pos-enabled t))
                  (get bare-owner positioned))
                (let ((symbols-with-pos-enabled nil))
                  (put record-owner positioned 12)
                  (list (get record-owner positioned)
                        (get record-owner 'rx-definition)
                        (symbol-with-pos-p (car (symbol-plist record-owner)))))
                (list (put integer-owner 9 82)
                      (get integer-owner 9))))"
        ),
        Value::list([
            Value::Nil,
            Value::Integer(42),
            Value::list([Value::Integer(12), Value::Nil, Value::T]),
            Value::list([Value::Integer(82), Value::Integer(82)]),
        ])
    );
}

#[test]
fn evaluator_dispatches_positioned_callees_only_while_enabled() {
    // GNU eval.c and bytecode.c strip the source position when a positioned
    // symbol occupies function position.  The upstream byte compiler relies
    // on this while evaluating macro conditions from positioned source.
    assert_eq!(
        eval_str(
            "(progn
               (defmacro positioned-call-probe (&rest body)
                 (cons 'progn body))
               (setq positioned-call-value 37)
               (let ((symbols-with-pos-enabled t))
                 (list
                   (eval (position-symbol 'positioned-call-value 0) t)
                   (eval (list (position-symbol 'fboundp 1) '(quote car)) t)
                   (eval (list (position-symbol 'if 2) nil 7 9) t)
                   (eval (list (position-symbol 'positioned-call-probe 3) 11) t)
                   (funcall (position-symbol 'car 4) '(ok))
                   (not (null (macrop (position-symbol 'positioned-call-probe 5))))
                   (eq (car (indirect-function
                              (position-symbol 'positioned-call-probe 6)))
                       'macro)
                   (let ((symbols-with-pos-enabled nil))
                     (condition-case error
                         (eval (list (position-symbol 'fboundp 7) '(quote car)) t)
                       (invalid-function (car error)))))))"
        ),
        Value::list([
            Value::Integer(37),
            Value::T,
            Value::Integer(9),
            Value::Integer(11),
            Value::Symbol("ok".into()),
            Value::T,
            Value::T,
            Value::Symbol("invalid-function".into()),
        ])
    );
}

#[test]
fn evaluator_handles_every_bare_symbol_variant_inside_positioned_symbols() {
    // GNU eval.c evaluates a symbol-with-position through its underlying
    // symbol, including the dedicated nil/t representations and keywords.
    // Byte compilation routinely evaluates positioned `t' forms.
    assert_eq!(
        eval_str(
            "(progn
               (setq positioned-eval-probe 42)
               (let* ((symbols-with-pos-enabled t)
                      (truth (read-positioning-symbols \"t\"))
                      (nothing (position-symbol nil 1))
                      (keyword (read-positioning-symbols \":eat-key\"))
                      (ordinary
                       (read-positioning-symbols \"positioned-eval-probe\"))
                      (void
                       (read-positioning-symbols \"positioned-eval-void\")))
                 (list
                  (eval truth t)
                  (eval nothing t)
                  (eval keyword t)
                  (eval ordinary t)
                  (condition-case error
                      (eval void t)
                    (void-variable (eq (cadr error) void)))
                  (let ((symbols-with-pos-enabled nil))
                    (eq (eval truth t) truth)))))"
        ),
        Value::list([
            Value::T,
            Value::Nil,
            Value::Symbol(":eat-key".into()),
            Value::Integer(42),
            Value::T,
            Value::T,
        ])
    );
}

#[test]
fn equal_hash_tables_match_positioned_and_bare_keys_while_enabled() {
    // GNU's byte compiler builds pcase jump tables from positioned source
    // forms, then replaces TAG values through equivalent bare keys.  The
    // dynamic `equal' contract must prevent duplicate table entries.
    // After insertion, toggling the hash mode can leave the identical key
    // in the same bucket by chance. GNU checks EQ before the stored hash,
    // so its lookup can either hit or miss. A copy must retain that result;
    // distinct bare keys must miss while positions remain significant.
    assert_eq!(
        eval_str(include_str!(
            "../../../../tests/fixtures/hash-positioned-equality-copy.el"
        )),
        Value::list([
            Value::Integer(1),
            Value::Integer(207),
            Value::Integer(207),
            Value::list([
                Value::T,
                Value::Symbol("missing".into()),
                Value::Symbol("missing".into()),
                Value::Nil,
            ]),
            Value::Integer(207),
        ])
    );
}

#[test]
fn define_key_populates_symbolic_event_parse_caches() {
    // GNU keymap.c parses every symbolic vector event during define-key.
    // subr.el's event-basic-type deliberately reads that populated cache.
    // SYMBOLP includes nil, t, and an enabled symbol-with-position in GNU.
    assert_eq!(
        eval_str(
            "(let ((map (make-sparse-keymap))
                   (positioned
                    (let ((symbols-with-pos-enabled t))
                      (read-positioning-symbols \"mouse-1\"))))
               (put 'mouse-1 'event-symbol-element-mask nil)
               (put 'mouse-1 'event-symbol-elements nil)
               (put nil 'event-symbol-element-mask nil)
               (put nil 'event-symbol-elements nil)
               (put t 'event-symbol-element-mask nil)
               (put t 'event-symbol-elements nil)
               (define-key map [nil] 'ignore)
               (define-key map [t] 'ignore)
               (let ((symbols-with-pos-enabled t))
                 (define-key map (vector positioned) 'ignore)
                 (setq positioned-lookup
                       (eq (lookup-key map (vector positioned)) 'ignore)))
               (list (event-basic-type '(mouse-1 nil))
                     (event-modifiers '(mouse-1 nil))
                     (get 'mouse-1 'event-symbol-elements)
                     (get nil 'event-symbol-elements)
                     (get t 'event-symbol-elements)
                     positioned-lookup))"
        ),
        Value::list([
            Value::Symbol("mouse-1".into()),
            Value::list([Value::Symbol("click".into())]),
            Value::list([
                Value::Symbol("mouse-1".into()),
                Value::Symbol("click".into()),
            ]),
            Value::list([Value::Nil]),
            Value::list([Value::T]),
            Value::T,
        ])
    );
}

#[test]
fn intern_soft_obeys_gnu_symbolp_for_positioned_symbols() {
    assert_eq!(
        eval_str(
            "(let ((positioned (position-symbol 'car 7)))
               (list
                 (let ((symbols-with-pos-enabled t))
                   (eq positioned (intern-soft positioned)))
                 (let ((symbols-with-pos-enabled nil))
                   (condition-case nil
                       (progn (intern-soft positioned) 'no-error)
                     (wrong-type-argument 'wrong-type-argument)))))"
        ),
        Value::list([Value::T, Value::Symbol("wrong-type-argument".into()),])
    );
}

#[test]
fn native_overlay_arrow_cluster_matches_xdisp_startup_contract() {
    let interp = Interpreter::new();
    for name in [
        "overlay-arrow-position",
        "overlay-arrow-string",
        "overlay-arrow-variable-list",
    ] {
        assert!(
            interp.is_special_variable_symbol(&crate::lisp::types::SymbolName::intern_str(name)),
            "xdisp.c startup variable `{name}` must be dynamically special"
        );
    }
    assert_eq!(
        interp.symbol_value_key(cached_symbol!("overlay-arrow-position")),
        Some(Value::Nil)
    );
    assert_eq!(
        interp.symbol_value_key(symbol_key!("overlay-arrow-string")),
        Some(Value::String(SharedText::from_host_str("=>")))
    );
    assert_eq!(
        interp.symbol_value_key(cached_symbol!("overlay-arrow-variable-list")),
        Some(Value::list([Value::symbol("overlay-arrow-position")]))
    );
}

#[test]
fn startup_global_values_and_special_declarations_share_one_registry() {
    let interp = Interpreter::new();
    for (name, _) in &interp.globals {
        let special = interp.is_special_variable_symbol(
            &crate::lisp::types::SymbolName::intern_str(&name.name_text()),
        );
        if crate::lisp::eval::gnu_non_special_startup_globals()
            .any(|global| name.name_bytes_eq(global.as_bytes()))
        {
            assert!(
                !special,
                "`{}` is a startup global GNU leaves non-special",
                name.name_text()
            );
        } else {
            assert!(
                special,
                "startup global `{}` was not registered as special",
                name.name_text()
            );
        }
    }
}

#[test]
fn c_owned_defaults_are_not_replaced_with_later_dumped_values() {
    let interp = Interpreter::new();
    let env = Env::new();
    assert_eq!(
        interp.symbol_value_key(symbol_key!("gc-cons-percentage")),
        Some(Value::float(0.1))
    );
    assert_eq!(
        interp.symbol_value_key(cached_symbol!("undo-outer-limit")),
        Some(Value::Integer(24_000_000))
    );
    assert_eq!(
        interp.symbol_value_key(cached_symbol!("font-log")),
        Some(Value::Nil)
    );
    assert_eq!(
        interp.symbol_value_key(cached_symbol!("purify-flag")),
        Some(Value::T)
    );
    assert_eq!(
        interp.symbol_value_key(cached_symbol!("display-hourglass")),
        Some(Value::T)
    );
    for name in [
        "inhibit-x-resources",
        "internal-doc-file-name",
        "load-source-file-function",
        "resize-mini-windows",
        "exec-suffixes",
        "temporary-file-directory",
    ] {
        assert_eq!(
            interp.symbol_value(name),
            Some(Value::Nil),
            "wrong C initializer for {name}"
        );
    }
    assert_eq!(
        interp.symbol_value_key(symbol_key!("debugger")),
        Some(Value::symbol("debug-early"))
    );
    assert_eq!(
        interp.symbol_value_key(cached_symbol!("native-comp-enable-subr-trampolines")),
        Some(Value::Nil)
    );
    assert_eq!(
        interp.symbol_value_key(cached_symbol!("use-dialog-box")),
        Some(Value::T)
    );
    assert_eq!(
        interp.symbol_value_key(cached_symbol!("frame-internal-parameters")),
        Some(Value::list([
            Value::symbol("name"),
            Value::symbol("parent-id"),
            Value::symbol("window-id"),
        ]))
    );
    assert_eq!(
        interp.symbol_value_key(cached_symbol!("auto-save-list-file-prefix")),
        None,
        "startup.el, not Rust, owns auto-save-list-file-prefix"
    );
    assert_eq!(
        interp.get_symbol_property("temporary-file-directory", "standard-value"),
        None,
        "cus-start.el, not Rust, owns the Custom standard value"
    );
    assert_eq!(
        interp.symbol_value_key(cached_symbol!("terminal-frame")),
        Some(Value::Frame(interp.selected_frame()))
    );
    for name in [
        "redisplay--all-windows-cause",
        "redisplay--mode-lines-cause",
    ] {
        let table = interp
            .symbol_value(name)
            .unwrap_or_else(|| panic!("xdisp.c did not initialize {name}"));
        assert_eq!(
            crate::lisp::json::hash_table_entries(&interp, &table),
            Some(("eql".to_string(), Vec::new()))
        );
    }
    assert_eq!(
        interp.symbol_value_key(cached_symbol!("eol-mnemonic-dos")),
        Some(Value::string("\\"))
    );
    assert_eq!(
        interp.symbol_value_key(cached_symbol!("eol-mnemonic-mac")),
        Some(Value::string("/"))
    );
    // xdisp.c's variables in every build; nsfns.m has DEFSYMs of the two
    // names, so the Darwin build's lispsym holds them.
    #[cfg(target_os = "linux")]
    let (frame_title_format, icon_title_format) = (
        cached_symbol!("frame-title-format"),
        cached_symbol!("icon-title-format"),
    );
    #[cfg(target_os = "macos")]
    let (frame_title_format, icon_title_format) = (
        symbol_key!("frame-title-format"),
        symbol_key!("icon-title-format"),
    );
    let frame_title = interp
        .symbol_value_key(frame_title_format)
        .expect("xdisp.c initializes frame-title-format");
    let icon_title = interp
        .symbol_value_key(icon_title_format)
        .expect("xdisp.c initializes icon-title-format");
    assert!(crate::lisp::primitives::values::values_eq_in_env(
        &interp,
        &frame_title,
        &icon_title,
        &env,
    ));
    assert_eq!(
        frame_title,
        Value::list([
            Value::symbol("multiple-frames"),
            Value::string("%b"),
            Value::list([
                Value::string(""),
                Value::string("%b - GNU Emacs at "),
                Value::symbol("system-name"),
            ]),
        ])
    );
    let Kind::HashTable(comp_units) = interp
        .symbol_value_key(cached_symbol!("comp-loaded-comp-units-h"))
        .expect("comp.c initializes the loaded-unit table")
        .kind()
    else {
        panic!("comp-loaded-comp-units-h is not a hash table")
    };
    assert_eq!(
        crate::lisp::primitives::hash_table_weakness_value(comp_units),
        Value::symbol("value")
    );
}

#[test]
fn startup_features_own_their_capability_metadata_in_one_manifest() {
    let interp = Interpreter::new();
    let mut unique = std::collections::HashSet::new();
    for feature in STARTUP_FEATURES {
        assert!(
            unique.insert(feature.name),
            "startup feature manifest contains duplicate `{}`",
            feature.name
        );
        assert!(
            interp.has_feature(feature.name),
            "startup feature `{}` was not provided",
            feature.name
        );
        if let Some(subfeatures) = feature.subfeatures {
            assert_eq!(
                interp.get_symbol_property(feature.name, "subfeatures"),
                Some(subfeatures()),
                "startup feature `{}` lost its subfeatures",
                feature.name
            );
        }
    }
}

#[test]
fn native_syntax_propertize_progress_is_buffer_local() {
    let interp = Interpreter::new();
    assert_eq!(
        interp.builtin_var_value("syntax-propertize--done"),
        Some(Value::Integer(-1))
    );
    assert!(interp.is_auto_buffer_local_symbol(&SymbolName::intern_str("syntax-propertize--done")));
    assert!(
        interp.is_special_variable_symbol(&crate::lisp::types::SymbolName::intern_str(
            "syntax-propertize--done"
        ))
    );
    assert_eq!(
        interp.symbol_value_key(cached_symbol!("font-lock-defaults")),
        None,
        "font-core.el, not Rust, owns font-lock-defaults"
    );
}

#[test]
fn native_change_hook_controls_are_bound_and_dynamically_special() {
    let interp = Interpreter::new();
    for name in GNU_CHANGE_HOOK_SPECIAL_VARIABLES {
        assert_eq!(interp.symbol_value(name), Some(Value::Nil));
        assert!(
            interp.is_special_variable_symbol(&crate::lisp::types::SymbolName::intern_str(name)),
            "GNU native change-hook variable `{name}` must be dynamically special"
        );
    }
}

#[test]
fn native_permanent_buffer_locals_survive_major_mode_reset() {
    assert_eq!(
        eval_str(
            "(with-temp-buffer
               (setq truncate-lines t
                     buffer-file-coding-system 'iso-2022-7bit)
               (kill-all-local-variables)
               (list truncate-lines
                     buffer-file-coding-system
                     (local-variable-p 'truncate-lines)
                     (local-variable-p 'buffer-file-coding-system)))"
        ),
        Value::list([
            Value::T,
            Value::Symbol("iso-2022-7bit".into()),
            Value::T,
            Value::T,
        ])
    );
}

#[test]
fn builtin_text_codings_expose_complete_eol_variant_families() {
    // These coding systems and their eol variants are created by
    // international/mule-conf.el in GNU's dumped image; coding.c defines only
    // no-conversion and undecided, so a file-less host has neither.
    let interp = crate::test_support::initialized_upstream_batch_interpreter();
    for base in [
        "undecided",
        "us-ascii",
        "iso-latin-1",
        "cyrillic-koi8",
        "utf-8",
        "utf-8-with-signature",
        "utf-16",
        "utf-16le",
        "utf-16be",
        "utf-8-auto",
        "prefer-utf-8",
        "raw-text",
        "mac-roman",
        "euc-jp",
        "iso-2022-7bit",
        "sjis",
        "big5",
        "chinese-gb18030",
    ] {
        for suffix in ["unix", "dos", "mac"] {
            let variant = format!("{base}-{suffix}");
            assert!(
                SymbolName::find(&variant)
                    .is_some_and(|variant| interp.has_coding_system_symbol(&variant)),
                "GNU coding-system variant `{variant}` must be registered"
            );
        }
    }
    for suffix in ["unix", "dos", "mac"] {
        assert!(
            !SymbolName::find(&format!("no-conversion-{suffix}"))
                .is_some_and(|variant| interp.has_coding_system_symbol(&variant))
        );
    }
}

#[test]
fn dumped_simple_shell_command_state_is_available_at_startup() {
    // simple.el's options, as GNU's loadup loads them.
    assert_eq!(
        eval_str_with_upstream_batch(
            "(list shell-command-buffer-name
                   shell-command-buffer-name-async
                   shell-command-history
                   shell-command-default-error-buffer
                   async-shell-command-buffer
                   async-shell-command-display-buffer
                   async-shell-command-width
                   shell-command-prompt-show-cwd
                   shell-command-dont-erase-buffer
                   shell-command-saved-pos)"
        ),
        Value::list([
            Value::String(SharedText::from_host_str("*Shell Command Output*")),
            Value::String(SharedText::from_host_str("*Async Shell Command*")),
            Value::Nil,
            Value::Nil,
            Value::Symbol("confirm-new-buffer".into()),
            Value::T,
            Value::Nil,
            Value::Nil,
            Value::Nil,
            Value::Nil,
        ])
    );
}

#[test]
fn startup_features_are_the_c_providers_newest_first() {
    // fns.c starts `features' as (emacs) and each Fprovide conses onto it;
    // bindings.el's `base64', `md5', `sha1', `overlay' and
    // `text-properties' come with loadup, not before it.
    assert_eq!(
        eval_str(
            "(list (featurep 'md5)
                   (featurep 'text-properties)
                   (car (last features))
                   (length (memq 'threads features))
                   (progn (provide 'startup-features-probe) (car features))
                   (progn (provide 'emacs) (length (memq 'emacs features))))"
        ),
        Value::list([
            Value::Nil,
            Value::Nil,
            Value::symbol("emacs"),
            // threads, inotify (kqueue), lcms2, multi-tty,
            // make-network-process, native-compile and emacs; the preloaded
            // Lisp's features (subr.el's hashtable-print-readable) come after.
            Value::Integer(7),
            Value::symbol("startup-features-probe"),
            Value::Integer(1),
        ])
    );
}

#[test]
fn gnu_callproc_host_program_manifest_is_bound_and_special() {
    assert_eq!(
        eval_str(
            "(mapcar (lambda (entry)
                       (let ((name (car entry))
                             (expected (cdr entry)))
                         (list name
                               (boundp name)
                               (equal (symbol-value name) expected)
                               (special-variable-p name))))
                     '((ctags-program-name . \"ctags\")
                       (etags-program-name . \"etags\")
                       (hexl-program-name . \"hexl\")
                       (emacsclient-program-name . \"emacsclient\")
                       (movemail-program-name . \"movemail\")
                       (ebrowse-program-name . \"ebrowse\")
                       (rcs2log-program-name . \"rcs2log\")))"
        ),
        Value::list([
            Value::list([
                Value::Symbol("ctags-program-name".into()),
                Value::T,
                Value::T,
                Value::T
            ]),
            Value::list([
                Value::Symbol("etags-program-name".into()),
                Value::T,
                Value::T,
                Value::T
            ]),
            Value::list([
                Value::Symbol("hexl-program-name".into()),
                Value::T,
                Value::T,
                Value::T
            ]),
            Value::list([
                Value::Symbol("emacsclient-program-name".into()),
                Value::T,
                Value::T,
                Value::T
            ]),
            Value::list([
                Value::Symbol("movemail-program-name".into()),
                Value::T,
                Value::T,
                Value::T
            ]),
            Value::list([
                Value::Symbol("ebrowse-program-name".into()),
                Value::T,
                Value::T,
                Value::T
            ]),
            Value::list([
                Value::Symbol("rcs2log-program-name".into()),
                Value::T,
                Value::T,
                Value::T
            ]),
        ])
    );
}

#[test]
fn category_primitives_honor_gnu_optional_tables_ranges_and_reset() {
    assert_eq!(
        eval_str(
            "(let ((table (make-category-table)))
               (set-category-table table)
               ;; These omitted TABLE arguments are the form used by GNU's
               ;; dumped character and word-wrap setup.
               (define-category ?x \"category x\")
               (define-category ?y \"category y\")
               (modify-category-entry ?B ?y)
               ;; A range update must retain the narrower pre-existing value.
               (modify-category-entry '(?A . ?C) ?x)
               ;; Category tables span GNU's complete internal character
               ;; range, not only Unicode scalar values.
               (modify-category-entry #x200020 ?x)
               ;; Nil TABLE also means the current buffer's table.
               (modify-category-entry ?B ?x nil t)
               (list (category-docstring ?x)
                     (mapcar
                      (lambda (character)
                        (let ((set (char-category-set character)))
                          (list (aref set ?x) (aref set ?y))))
                      '(?A ?B ?C))
                     (aref (char-category-set #x200020) ?x)
                     (category-table-p (copy-category-table))))"
        ),
        Value::list([
            Value::String(SharedText::from_host_str("category x")),
            Value::list([
                Value::list([Value::T, Value::Nil]),
                Value::list([Value::Nil, Value::T]),
                Value::list([Value::T, Value::Nil]),
            ]),
            Value::T,
            Value::T,
        ])
    );
}

#[test]
fn regexp_category_atoms_use_live_buffer_and_standard_category_tables() {
    assert_eq!(
        eval_str(
            r#"(with-temp-buffer
                 (let ((table (make-category-table))
                       (case-fold-search t))
                   (define-category ?x "category x" table)
                   (set-category-table table)
                   (insert "A")
                   (goto-char (point-min))
                   (list
                    (looking-at "\\cx")
                    (progn
                      (modify-category-entry ?A ?x)
                      (looking-at "\\cx"))
                    (progn
                      (modify-category-entry ?A ?x nil t)
                      (looking-at "\\Cx"))
                    ;; String matching uses the standard category table,
                    ;; not this buffer's replacement table.
                    (string-match-p "\\cx" "A"))))"#,
        ),
        Value::list([Value::Nil, Value::T, Value::T, Value::Nil])
    );
}

#[test]
fn self_insert_calls_internal_auto_fill_only_for_configured_characters() {
    assert_eq!(
        eval_str_with_upstream_batch(
            r#"(progn
                 (setq sample-auto-fill-calls nil)
                 (fset 'internal-auto-fill
                       (lambda ()
                         (setq sample-auto-fill-calls
                               (cons (list (point) (buffer-string))
                                     sample-auto-fill-calls))
                         t))
                 (with-temp-buffer
                   (setq-local auto-fill-function 'ignore)
                   (self-insert-command 1 ?x)
                   (self-insert-command 1 ?\s)
                   (self-insert-command 1 ?\n)
                   (list (nreverse sample-auto-fill-calls)
                         (point)
                         (buffer-string))))"#,
        ),
        Value::list([
            Value::list([
                Value::list([
                    Value::Integer(3),
                    Value::String(SharedText::from_host_str("x "))
                ]),
                Value::list([
                    Value::Integer(3),
                    Value::String(SharedText::from_host_str("x \n"))
                ]),
            ]),
            Value::Integer(3),
            Value::String(SharedText::from_host_str("x\n")),
        ])
    );
}

#[test]
fn get_unused_category_scans_the_complete_printable_category_range() {
    assert_eq!(
        eval_str(
            "(let ((table (make-category-table)))
               (prog1
                   (list
                     (get-unused-category table)
                     (progn
                       (define-category 32 \"space\" table)
                       (get-unused-category table))
                     (subrp
                       (symbol-function 'get-unused-category)))
                 (let ((category 33))
                   (while (<= category 126)
                     (define-category category \"used\" table)
                     (setq category (1+ category)))
                   (unless (null (get-unused-category table))
                     (error \"category range was not exhausted\")))))"
        ),
        Value::list([Value::Integer(32), Value::Integer(33), Value::T])
    );
}

#[test]
fn dumped_define_prefix_command_sets_function_and_requested_value_cell() {
    let mut interp = Interpreter::new();
    crate::test_support::replace_with_gnu_batch_runtime(&mut interp);
    assert_eq!(
        eval_str_with(
            &mut interp,
            "(progn
               (define-prefix-command 'emaxx-test-prefix
                                      'emaxx-test-prefix-map
                                      \"Test menu\")
               (list (keymapp (symbol-function 'emaxx-test-prefix))
                     (keymapp emaxx-test-prefix-map)
                     (eq (symbol-function 'emaxx-test-prefix)
                         emaxx-test-prefix-map)
                     (boundp 'emaxx-test-prefix)))"
        ),
        Value::list([Value::T, Value::T, Value::T, Value::Nil])
    );
}

#[test]
fn gnu_lread_c_variables_are_declared_special() {
    let interp = Interpreter::new();
    for name in GNU_LREAD_SPECIAL_VARIABLES {
        assert!(
            interp.is_special_variable_symbol(&crate::lisp::types::SymbolName::intern_str(name)),
            "GNU lread.c DEFVAR `{name}` must remain dynamically scoped"
        );
        assert!(
            interp.symbol_value(name).is_some(),
            "GNU lread.c DEFVAR `{name}` must have a startup value"
        );
    }
}

#[test]
fn gnu_keyboard_c_startup_policy_has_one_bound_special_value_cell() {
    let mut interp = Interpreter::new();
    assert_eq!(
        eval_str_with(
            &mut interp,
            "(progn
               (defalias 'emaxx-read-echo-keystrokes
                 (function (lambda () echo-keystrokes)))
               (list
                echo-keystrokes
                echo-keystrokes-help
                polling-period
                double-click-time
                double-click-fuzz
                (let ((echo-keystrokes 0))
                  (emaxx-read-echo-keystrokes))
                (special-variable-p 'echo-keystrokes)))"
        ),
        Value::list([
            Value::Integer(1),
            Value::T,
            Value::float(2.0),
            Value::Integer(500),
            Value::Integer(3),
            Value::Integer(0),
            Value::T,
        ])
    );
}

#[test]
fn gnu_allocator_emergency_state_exists_before_jit_lock_loads() {
    assert_eq!(
        eval_str(
            "(list
               memory-full
               memory-signal-data
               (special-variable-p 'memory-full)
               (special-variable-p 'memory-signal-data))"
        ),
        Value::list([
            Value::Nil,
            Value::list([
                Value::symbol("error"),
                Value::String(SharedText::from_host_str(
                    "Memory exhausted--use M-x save-some-buffers then exit and restart Emacs"
                ),),
            ]),
            Value::T,
            Value::T,
        ])
    );
}

#[test]
fn gnu_emacs_c_locale_variables_exist_before_lisp_startup_policy_runs() {
    let interp = Interpreter::new();
    for name in GNU_EMACS_LOCALE_SPECIAL_VARIABLES {
        assert!(
            interp.is_special_variable_symbol(&crate::lisp::types::SymbolName::intern_str(name)),
            "GNU emacs.c locale DEFVAR `{name}` must remain dynamically scoped"
        );
        assert_eq!(
            interp.symbol_value(name),
            Some(Value::Nil),
            "GNU emacs.c locale DEFVAR `{name}` must start bound to nil"
        );
    }
}

#[test]
fn batch_lread_loader_policy_defaults_are_complete() {
    // lread.c: `load-suffixes' conses MODULES_SUFFIX and then
    // MODULES_SECONDARY_SUFFIX onto (".elc" ".el"); `dynamic-library-suffixes'
    // is DYNAMIC_LIB_SUFFIX then DYNAMIC_LIB_SECONDARY_SUFFIX.
    #[cfg(target_os = "macos")]
    let (module_suffixes, dynamic_suffixes) = ([".so", ".dylib"].as_slice(), [".dylib", ".so"]);
    #[cfg(all(unix, not(target_os = "macos")))]
    let (module_suffixes, dynamic_suffixes) = ([".so"].as_slice(), [".so", ""]);
    #[cfg(windows)]
    let (module_suffixes, dynamic_suffixes) = ([".dll"].as_slice(), [".dll", ""]);
    let dynamic_suffixes = Value::list(
        dynamic_suffixes.map(|suffix| Value::String(SharedText::from_host_str(suffix))),
    );
    let suffix_vector = module_suffixes
        .iter()
        .map(|suffix| Value::String(SharedText::from_host_str(suffix)))
        .chain([
            Value::String(SharedText::from_host_str(".elc")),
            Value::String(SharedText::from_host_str(".el")),
        ]);
    assert_eq!(
        eval_str_with_upstream_batch(
            "(list load-suffixes
                   dynamic-library-suffixes
                   load-file-rep-suffixes
                   load-source-file-function
                   load-force-doc-strings
                   load-convert-to-unibyte
                   load-dangerous-libraries
                   force-load-messages
                   load-prefer-newer
                   load-no-native
                   read-symbol-shorthands)"
        ),
        Value::list([
            Value::list(suffix_vector),
            dynamic_suffixes,
            Value::list([
                Value::String(SharedText::new(String::new())),
                Value::String(SharedText::from_host_str(".gz")),
            ]),
            Value::Symbol("load-with-code-conversion".into()),
            Value::Nil,
            Value::Nil,
            Value::Nil,
            Value::Nil,
            Value::Nil,
            Value::Nil,
            Value::Nil,
        ])
    );
}

#[test]
fn fill_column_binding_crosses_lexical_function_boundaries_and_assigns_locally() {
    assert_eq!(
        eval_str(
            r#"(progn
                  (defun emaxx-test-read-fill-column () fill-column)
                  (let ((original (current-buffer)))
                    (list
                     (special-variable-p 'fill-column)
                     (let ((fill-column 5))
                       (list (emaxx-test-read-fill-column)
                             (with-temp-buffer
                               (emaxx-test-read-fill-column))))
                     (let ((buffer-file-name "outer"))
                       (with-temp-buffer buffer-file-name))
                     (progn
                       (setq fill-column 30)
                       (with-temp-buffer
                         (list fill-column
                               (progn (setq fill-column 40) fill-column)
                               (with-current-buffer original fill-column)))))))"#,
        ),
        Value::list([
            Value::T,
            Value::list([Value::Integer(5), Value::Integer(5)]),
            Value::Nil,
            Value::list([Value::Integer(70), Value::Integer(40), Value::Integer(30),]),
        ])
    );
}

#[test]
fn host_noninteractive_flag_is_dynamically_visible_across_function_calls() {
    assert_eq!(
        eval_str(
            r#"(progn
                  (setq noninteractive t)
                  (defun emaxx-test-read-noninteractive () noninteractive)
                  (list (let ((noninteractive nil))
                          (emaxx-test-read-noninteractive))
                        noninteractive))"#,
        ),
        Value::list([Value::Nil, Value::T])
    );
}

#[test]
fn trimmed_closure_frame_does_not_alias_same_shaped_caller_frame() {
    let mut interp = Interpreter::new();
    interp.push_lambda_eval_context(true);
    let result = eval_str_with(
        &mut interp,
        r#"(let* ((make-inner
                    (function
                     (lambda (string pred action)
                       (function (lambda () action)))))
                   (inner (funcall make-inner "captured" nil nil))
                   (make-caller
                    (function
                     (lambda (string pred action)
                       (function
                        (lambda ()
                          (list string pred action)
                          (funcall inner))))))
                   (caller
                    (funcall make-caller "current" nil 'lambda)))
              (funcall caller))"#,
    );
    interp.pop_lambda_capture_override();

    assert_eq!(result, Value::Nil);
}

#[test]
fn letstar_initializer_closure_does_not_capture_a_later_binding() {
    let mut interp = Interpreter::new();
    interp.set_global_binding("later-binding", Value::Symbol("global".into()));
    interp.push_lambda_eval_context(true);
    let result = eval_str_with(
        &mut interp,
        r#"(let* ((reader (function (lambda () later-binding)))
                      (later-binding 'local))
                 (funcall reader))"#,
    );
    interp.pop_lambda_capture_override();

    assert_eq!(result, Value::Symbol("global".into()));
}

#[test]
fn locate_user_emacs_file_uses_user_emacs_directory() {
    assert_eq!(
        // GNU 30.2 owns `locate-user-emacs-file' in files.el.  Bind the
        // directory explicitly: the real subr.el defvar computes it from
        // the live HOME, so an unbound test would depend on the machine.
        eval_str_with_upstream_batch_feature(
            "files",
            r#"(let ((user-emacs-directory "/nonexistent/.emacs.d/"))
                 (locate-user-emacs-file "ido.last" ".ido.last"))"#,
        ),
        Value::String(SharedText::from_host_str("/nonexistent/.emacs.d/ido.last"))
    );
}

fn assert_seq_some_returns_first_truthy_result() {
    assert_eq!(
        // GNU 30.2 owns `seq-some' in emacs-lisp/seq.el.
        eval_str_with_upstream_batch_feature("seq", r#"(seq-some #'identity '(nil nil ok))"#,),
        Value::Symbol("ok".into())
    );
}

#[test]
fn seq_some_returns_first_truthy_result() {
    run_large_stack_test(assert_seq_some_returns_first_truthy_result);
}

#[test]
fn directory_listing_regexp_matches_common_ls_output() {
    for listing in [
        "-rw-r--r--@    1 alpha  staff      0 Mar 16 04:57 foo.c",
        "-rw-r--r--     1 501    20    238779 06-12 13:35 src/alloc.c",
        "-rw-r--r--     1 alpha  staff      0 2026-06-12 13:35 foo.c",
    ] {
        assert_ne!(
            eval_str_with_upstream_batch(&format!(
                "(string-match-p directory-listing-before-filename-regexp {listing:?})"
            )),
            Value::Nil,
            "listing should match: {listing}"
        );
    }
}

#[test]
fn defvar_local_loads_like_defvar() {
    let mut interp = gnu_early_lisp_interpreter();
    assert_eq!(
        eval_str_with(&mut interp, "(defvar-local sample-local :default)"),
        Value::symbol("sample-local")
    );
    assert_eq!(
        eval_str_with(&mut interp, "sample-local"),
        Value::Symbol(":default".into())
    );
}

#[test]
fn native_variable_definitions_follow_gnu_owners_without_custom_policy() {
    assert_eq!(
        eval_str(
            r#"(progn
                 (defalias 'sample-defcustom-alias 'defvar)
                 (defalias 'sample-constant-alias 'defconst)
                 (list
                  (defvar sample-variable 1 "doc-v")
                  (get 'sample-variable 'variable-documentation)
                  (defconst sample-constant 2 "doc-c")
                  (get 'sample-constant 'variable-documentation)
                  (get 'sample-constant 'risky-local-variable)
                  (sample-constant-alias sample-aliased-constant 3)
                  (get 'sample-aliased-constant 'risky-local-variable)
                  (condition-case error
                      (sample-defcustom-alias sample-option 17 "doc"
                                              :type 'integer)
                    (error
                     (list (car error)
                           (boundp 'sample-option)
                           (get 'sample-option 'standard-value))))))"#
        ),
        Value::list([
            Value::Symbol("sample-variable".into()),
            Value::String(SharedText::from_host_str("doc-v")),
            Value::Symbol("sample-constant".into()),
            Value::String(SharedText::from_host_str("doc-c")),
            Value::T,
            Value::Symbol("sample-aliased-constant".into()),
            Value::T,
            Value::list([Value::Symbol("error".into()), Value::Nil, Value::Nil]),
        ])
    );
}

#[test]
fn defcustom_initializer_runs_setter_at_declaration_time() {
    let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(progn
                 (defun sample-custom-initialize-reset (symbol exp)
                   (funcall (get symbol 'custom-set)
                            symbol
                            (if (boundp symbol) (symbol-value symbol) (eval exp t))))
                 (defvar sample-dependent-value nil)
                 (defun sample-option-setter (symbol value)
                   (set-default symbol value)
                   (setq sample-dependent-value (concat "[" value "]")))
                 (defcustom sample-option "abc" "doc"
                   :set #'sample-option-setter
                   :initialize #'sample-custom-initialize-reset
                   :type 'string)
                 (list sample-option sample-dependent-value))"#
        ),
        Value::list([
            Value::String(SharedText::from_host_str("abc")),
            Value::String(SharedText::from_host_str("[abc]")),
        ])
    );
}

#[test]
fn kmacro_frontier_defcustom_uses_the_standard_reset_initializer_by_default() {
    let mut interp = Interpreter::new();
    crate::test_support::replace_with_gnu_batch_runtime(&mut interp);
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(progn
                 (defvar sample-default-initializer-side-effect nil)
                 (defun sample-default-initializer-setter (symbol value)
                   (set-default symbol value)
                   (setq sample-default-initializer-side-effect value))
                 (defcustom sample-default-initializer-option 42 "doc"
                   :set #'sample-default-initializer-setter
                   :type 'integer)
                 (list sample-default-initializer-option
                       sample-default-initializer-side-effect))"#
        ),
        Value::list([Value::Integer(42), Value::Integer(42)])
    );
}

#[test]
fn delayed_defcustom_initializer_runs_setter_after_startup() {
    let mut interp = Interpreter::new();
    crate::test_support::replace_with_gnu_batch_runtime(&mut interp);
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(progn
                 (defun sample-delayed-setter (symbol value)
                   (set-default symbol value)
                   (setq sample-delayed-side-effect
                         (concat "[" value "]")))
                 (defcustom sample-delayed-option
                   (concat "runtime-" "default")
                   "doc"
                   :set #'sample-delayed-setter
                   :initialize #'custom-initialize-delay
                   :type 'string)
                 (list sample-delayed-option
                       sample-delayed-side-effect
                       custom-delayed-init-variables))"#
        ),
        Value::list([
            Value::String(SharedText::from_host_str("runtime-default")),
            Value::String(SharedText::from_host_str("[runtime-default]")),
            Value::T,
        ])
    );
}

#[test]
fn setopt_runs_defcustom_setter() {
    let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
    assert_eq!(
        eval_str_with(
            &mut interp,
            "(progn
                   (defun sample-setter (symbol value)
                     (set-default symbol value)
                     (setq sample-setter-result value))
                   (defcustom sample-option nil \"doc\" :set #'sample-setter :type 'boolean)
                   (setopt sample-option t)
                   (list sample-option
                         sample-setter-result
                         (get 'sample-option 'custom-set)
                         (get 'sample-option 'custom-type)))"
        ),
        Value::list([
            Value::T,
            Value::T,
            Value::Symbol("sample-setter".into()),
            Value::Symbol("boolean".into()),
        ])
    );
}

#[test]
fn customize_set_variable_runs_defcustom_setter() {
    run_with_large_stack(|| {
        let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
        let mut env = crate::lisp::types::Env::new();
        eval_str_with(
            &mut interp,
            "(defun sample-setter (symbol value)
                   (set-default symbol value)
                   (setq sample-setter-result value))",
        );
        eval_str_with(
            &mut interp,
            "(defcustom sample-option nil \"doc\" :set #'sample-setter :type 'boolean)",
        );

        let forms = Reader::new("(customize-set-variable 'sample-option t)")
            .read_all()
            .expect("parse customize-set-variable form");
        assert_eq!(interp.eval(&forms[0], &mut env).unwrap(), Value::T);
        assert_eq!(
            interp.lookup_symbol(&"sample-option".into(), &env).unwrap(),
            Value::T
        );
        assert_eq!(
            interp
                .lookup_symbol(&"sample-setter-result".into(), &env)
                .unwrap(),
            Value::T
        );
    });
}

#[test]
fn switch_to_buffer_accepts_bound_string_values() {
    assert_eq!(
        eval_str_with_upstream_batch(
            "(let ((buffer-name \"foo\"))
                   (switch-to-buffer buffer-name)
                   (buffer-name))"
        ),
        Value::String(SharedText::from_host_str("foo"))
    );
}

#[test]
fn window_buffer_tracks_selected_buffer() {
    assert_eq!(
        eval_str_with_upstream_batch(
            "(progn
                   (switch-to-buffer \"foo\")
                   (buffer-name (window-buffer (selected-window))))"
        ),
        Value::String(SharedText::from_host_str("foo"))
    );
}

#[test]
fn with_temp_buffer_does_not_change_the_selected_windows_buffer() {
    assert_eq!(
        eval_str(
            "(let ((shown (window-buffer)))
               (with-temp-buffer
                 (list (eq (window-buffer) (current-buffer))
                       (eq (window-buffer) shown))))"
        ),
        Value::list([Value::Nil, Value::T])
    );
}

#[test]
fn set_window_buffer_accepts_nil_for_selected_window() {
    let mut interp = Interpreter::new();
    assert_eq!(
        eval_str_with(
            &mut interp,
            "(let ((buffer (get-buffer-create \" set-window-buffer-target\")))
                   (set-window-buffer nil buffer)
                   (eq (window-buffer) buffer))"
        ),
        Value::T
    );
}

#[test]
fn set_window_buffer_honors_keep_margins_and_default_reset() {
    assert_eq!(
        eval_str(
            "(let ((buffer (get-buffer-create \" set-window-buffer-margins\")))
               (with-current-buffer buffer
                 (make-local-variable 'left-margin-width)
                 (make-local-variable 'right-margin-width)
                 (setq left-margin-width 1
                       right-margin-width 2))
               (set-window-margins nil 4 5)
               (set-window-buffer nil buffer t)
               (list
                (window-margins)
                (progn
                  (set-window-buffer nil buffer nil)
                  (window-margins))))"
        ),
        Value::list([
            Value::cons(Value::Integer(4), Value::Integer(5)),
            Value::cons(Value::Integer(1), Value::Integer(2)),
        ])
    );
}

#[test]
fn window_parameters_round_trip_and_support_setf() {
    assert_eq!(
        eval_str_with_upstream_batch(
            "(let ((window (selected-window)))
                 (set-window-parameter window 'alpha 1)
                 (setf (window-parameter nil 'beta) 2)
                 (list (window-parameter window 'alpha)
                       (window-parameter nil 'beta)
                       (progn
                         (set-window-parameter window 'alpha nil)
                         (window-parameter window 'alpha))
                       (assq 'beta (window-parameters window))))"
        ),
        Value::list([
            Value::Integer(1),
            Value::Integer(2),
            Value::Nil,
            Value::cons(Value::Symbol("beta".into()), Value::Integer(2)),
        ])
    );
}

#[test]
fn killing_selected_window_buffer_moves_window_to_live_buffer() {
    let mut interp = Interpreter::new();
    assert_eq!(
        eval_str_with(
            &mut interp,
            "(let ((victim (get-buffer-create \" kill-window-buffer-victim\")))
                   (set-window-buffer nil victim)
                   (kill-buffer victim)
                   (buffer-live-p (window-buffer)))"
        ),
        Value::T
    );
}

#[test]
fn killing_current_buffer_ignores_recent_internal_minibuffer_as_replacement() {
    let mut interp = Interpreter::new();
    assert_eq!(
        eval_str_with(
            &mut interp,
            "(let* ((original (current-buffer))
                    (victim (get-buffer-create \"kill-visible-victim\"))
                    (minibuffer (get-buffer-create \" *Minibuf-1*\")))
               (set-window-buffer nil victim)
               (set-buffer victim)
               ;; Reproduce the storage order left by an interactive read:
               ;; the internal minibuffer was current most recently, while
               ;; Vbuffer_alist still ranks ORIGINAL as the visible fallback.
               (set-buffer minibuffer)
               (set-buffer victim)
               (kill-buffer victim)
               (list (eq (current-buffer) original)
                     (eq (window-buffer) original)))"
        ),
        Value::list([Value::T, Value::T])
    );
}

#[test]
fn killing_buffer_replaces_it_in_every_window() {
    let mut interp = Interpreter::new();
    assert_eq!(
        eval_str_with(
            &mut interp,
            "(let* ((original (current-buffer))
                    (victim (get-buffer-create \" kill-other-window-buffer-victim\"))
                    (other (progn
                             (set-window-new-pixel (selected-window) 14)
                             (split-window-internal (selected-window) 10 'below 0))))
               (set-window-buffer other victim)
               (kill-buffer victim)
               (list (window-live-p other)
                     (buffer-live-p (window-buffer other))
                     (eq (window-buffer other) original)))"
        ),
        Value::list([Value::T, Value::T, Value::T])
    );
}

#[test]
fn kill_buffer_nil_kills_the_current_buffer() {
    let mut interp = Interpreter::new();
    assert_eq!(
        eval_str_with(
            &mut interp,
            "(let ((victim (get-buffer-create \" kill-buffer-nil-victim\")))
               (set-buffer victim)
               (list (kill-buffer nil) (buffer-live-p victim)))"
        ),
        Value::list([Value::T, Value::Nil])
    );
}

#[test]
fn gnu_visual_line_mode_exposes_the_complete_minor_mode_contract() {
    assert_eq!(
        // GNU 30.2 owns `visual-line-mode' in simple.el.
        eval_str_with_upstream_batch_feature(
            "simple",
            "(let (events)
               (with-temp-buffer
                   (add-hook 'visual-line-mode-hook
                             (lambda () (push visual-line-mode events))
                             nil t)
                   (visual-line-mode)
                   (list visual-line-mode
                         (local-variable-p 'visual-line-mode)
                         (keymapp visual-line-mode-map)
                         (eq (lookup-key visual-line-mode-map
                                         [remap kill-line])
                             'kill-visual-line)
                         (eq (cdr (assq 'visual-line-mode
                                        minor-mode-map-alist))
                             visual-line-mode-map)
                         (not (null (memq 'visual-line-mode
                                          local-minor-modes)))
                         (progn (visual-line-mode 0) visual-line-mode)
                         events)))"
        ),
        Value::list([
            Value::T,
            Value::T,
            Value::T,
            Value::T,
            Value::T,
            Value::T,
            Value::Nil,
            Value::list([Value::Nil, Value::T]),
        ])
    );
}

#[test]
fn ert_simulate_command_runs_hooks_and_tracks_commands() {
    assert_eq!(
        // GNU 30.2 owns `ert-simulate-command' in emacs-lisp/ert-x.el.
        eval_str_with_upstream_batch_feature(
            "ert-x",
            "(let (events)
                   (fset 'ert-simulation-test-command
                         (lambda (arg)
                           (interactive)
                           (push (list 'command arg this-command) events)
                           'done))
                   (add-hook 'pre-command-hook
                             (lambda () (push (list 'pre this-command) events)))
                   (add-hook 'post-command-hook
                             (lambda () (push (list 'post this-command) events)))
                   (list (ert-simulate-command '(ert-simulation-test-command 7))
                         last-command
                         real-last-command
                         (nreverse events)))"
        ),
        Value::list([
            Value::Symbol("done".into()),
            Value::Symbol("ert-simulation-test-command".into()),
            Value::Symbol("ert-simulation-test-command".into()),
            Value::list([
                Value::list([
                    Value::Symbol("pre".into()),
                    Value::Symbol("ert-simulation-test-command".into()),
                ]),
                Value::list([
                    Value::Symbol("command".into()),
                    Value::Integer(7),
                    Value::Symbol("ert-simulation-test-command".into()),
                ]),
                Value::list([
                    Value::Symbol("post".into()),
                    Value::Symbol("ert-simulation-test-command".into()),
                ]),
            ]),
        ])
    );
}

#[test]
fn display_warning_matches_gnu_batch_return_message_and_log() {
    assert_eq!(
        // GNU 30.2 owns `display-warning' in emacs-lisp/warnings.el.
        eval_str_with_upstream_batch_feature(
            "warnings",
            r#"(let ((result (display-warning 'todo "check this" :warning)))
                  (list result
                        (current-message)
                        (with-current-buffer "*Warnings*" (buffer-string))))"#
        ),
        Value::list([
            Value::String(SharedText::from_host_str("Warning (todo): check this")),
            Value::Nil,
            Value::String(SharedText::from_host_str("Warning (todo): check this\n")),
        ])
    );
}

#[test]
fn deactivate_mark_clears_active_region() {
    assert_eq!(
        // GNU 30.2 owns both `region-active-p' and the `deactivate-mark'
        // function in simple.el.  (`deactivate-mark' the variable is a
        // separate C-owned command-loop variable from src/keyboard.c.)
        eval_str_with_upstream_batch(
            r#"(let ((transient-mark-mode t))
                  (with-temp-buffer
                    (insert "abc")
                    ;; This bare interpreter fixture does not preload GNU
                    ;; simple.el.  Install the mark through native marker
                    ;; storage; `deactivate-mark' is the behavior under test.
                    (set-marker (mark-marker) 1 (current-buffer))
                    (setq mark-active t)
                    (goto-char 3)
                    (list (region-active-p)
                          (deactivate-mark)
                          (region-active-p))))"#
        ),
        Value::list([Value::T, Value::Nil, Value::Nil])
    );
}

#[test]
fn bury_buffer_moves_buffer_to_end_and_selects_next_buffer() {
    let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(let ((first (current-buffer))
                         (second (get-buffer-create " *bury-second*")))
                     (switch-to-buffer second)
                     (bury-buffer)
                     (list (eq (current-buffer) first)
                           (eq (car (last (buffer-list))) second)))"#
        ),
        Value::list([Value::T, Value::T])
    );
}

#[test]
fn scroll_up_moves_point_with_window_when_point_would_scroll_off_top() {
    assert_eq!(
        eval_str_with_upstream_batch(
            "(with-temp-buffer
                   (insert \"\\n\\n\\n\")
                   (goto-char (point-min))
                   (switch-to-buffer (current-buffer))
                   (scroll-up 1)
                   (list (window-start)
                         (save-excursion (move-to-window-line 0) (point))
                         (point)))"
        ),
        Value::list([Value::Integer(2), Value::Integer(2), Value::Integer(2)])
    );
}

#[test]
fn scroll_up_respects_scroll_preserve_screen_position() {
    assert_eq!(
        eval_str_with_upstream_batch(
            "(with-temp-buffer
                   (insert \"\\n\\n\\n\")
                   (goto-char (+ (point-min) 1))
                   (switch-to-buffer (current-buffer))
                   (let ((scroll-preserve-screen-position 'always))
                     (scroll-up 1)
                     (list (window-start)
                           (save-excursion (move-to-window-line 1) (point))
                           (point))))"
        ),
        Value::list([Value::Integer(2), Value::Integer(3), Value::Integer(3)])
    );
}

#[test]
fn define_minor_mode_enables_buffer_local_state_and_runs_body() {
    let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
    assert_eq!(
        eval_str_with(
            &mut interp,
            "(progn
                   (define-minor-mode sample-mode \"doc\"
                     :init-value nil
                     (setq sample-mode-ran sample-mode))
                   (sample-mode 1)
                   (let ((enabled sample-mode)
                         (ran sample-mode-ran))
                     (switch-to-buffer \"other\")
                     (list enabled sample-mode ran)))"
        ),
        Value::list([Value::T, Value::Nil, Value::T])
    );
}

#[test]
fn only_defcustom_declarations_gain_a_standard_value() {
    assert_eq!(
        eval_str_with_upstream_batch(
            "(progn
               (defvar sample-ordinary-variable nil)
               (defvar-local sample-local-variable nil)
               (defcustom sample-custom-variable nil \"doc\" :type 'boolean)
               (list (get 'sample-ordinary-variable 'standard-value)
                     (get 'sample-local-variable 'standard-value)
                     (not (null (get 'sample-custom-variable
                                     'standard-value)))))"
        ),
        Value::list([Value::Nil, Value::Nil, Value::T])
    );
}

#[test]
fn define_minor_mode_registers_mode_line_and_keymap_metadata() {
    assert_eq!(
        eval_str_with_upstream_batch(
            "(progn
               (defvar-keymap sample-mode-map \"x\" 'ignore)
               (defvar sample-mode-name \" Sample\")
               (define-minor-mode sample-mode \"doc\"
                 :lighter sample-mode-name
                 :keymap sample-mode-map)
               (list (assq 'sample-mode minor-mode-alist)
                     (eq (cdr (assq 'sample-mode minor-mode-map-alist))
                         sample-mode-map)
                     (car minor-mode-list)))"
        ),
        Value::list([
            Value::list([
                Value::Symbol("sample-mode".into()),
                Value::Symbol("sample-mode-name".into()),
            ]),
            Value::T,
            Value::Symbol("sample-mode".into()),
        ])
    );
}

#[test]
fn batch_startup_defers_url_variables_to_url_el() {
    assert_eq!(
        eval_str_with_upstream_batch(
            "(list (featurep 'url)
                     (featurep 'url-http)
                     (autoloadp (symbol-function 'url-retrieve))
                     (boundp 'url-configuration-directory)
                     (boundp 'url-redirect-buffer)
                     (boundp 'url-retrieve-number-of-calls)
                     (boundp 'url-asynchronous)
                     (boundp 'url-dead-buffer-list))"
        ),
        Value::list([
            Value::Nil,
            Value::Nil,
            Value::T,
            Value::Nil,
            Value::Nil,
            Value::Nil,
            Value::Nil,
            Value::Nil,
        ])
    );
}

#[test]
fn batch_loaddefs_variable_defaults_match_gnu() {
    assert_eq!(
        eval_str_with_upstream_batch(
            r#"(list (car image-file-name-extensions)
                   (member "webp" image-file-name-extensions)
                   image-file-name-regexps
                   (special-variable-p 'mail-personal-alias-file)
                   (equal package-user-dir
                          (locate-user-emacs-file "elpa"))
                   ;; package.el: an `elpa' under every `site-lisp' on
                   ;; load-path -- two in a session without -Q, none with
                   ;; it; the fixture is the former, like the CLI.
                   (equal package-directory-list
                          (let (result)
                            (dolist (f load-path)
                              (and (stringp f)
                                   (equal (file-name-nondirectory f) "site-lisp")
                                   (push (expand-file-name "elpa" f) result)))
                            (nreverse result)))
                   (equal package-quickstart-file
                          (locate-user-emacs-file "package-quickstart.el"))
                   rmail-spool-directory)"#
        )
        .to_string(),
        r#"("png" ("webp") nil t t t t "/var/mail/")"#
    );
}

#[test]
fn set_buffer_major_mode_uses_the_default_without_selecting_the_buffer() {
    assert_eq!(
        eval_str_with_upstream_batch(
            "(let ((original (current-buffer))
                   (target (generate-new-buffer \"set-major-mode-target\")))
               (unwind-protect
                   (progn
                     (set-buffer-major-mode target)
                     (list (eq original (current-buffer))
                           (buffer-local-value 'major-mode target)))
                 (kill-buffer target)))"
        ),
        Value::list([Value::T, Value::Symbol("fundamental-mode".into())])
    );
}

#[test]
fn define_global_minor_mode_uses_default_value_even_if_variable_becomes_buffer_local() {
    let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
    assert_eq!(
        eval_str_with(
            &mut interp,
            "(progn
                   (define-minor-mode sample-global-mode \"doc\" :global t)
                   (make-variable-buffer-local 'sample-global-mode)
                   (sample-global-mode 1)
                   (switch-to-buffer \"other\")
                   (list sample-global-mode
                         (default-value 'sample-global-mode)
                         (local-variable-p 'sample-global-mode)))"
        ),
        Value::list([Value::T, Value::T, Value::Nil])
    );
}

#[test]
fn defcustom_local_options_are_buffer_local_and_permanent_when_requested() {
    assert_eq!(
        eval_str_with_upstream_batch(
            "(progn
                   (defcustom sample-local-option 'initial \"doc\" :local t)
                   (defcustom sample-permanent-option 'initial \"doc\" :local 'permanent)
                   (with-temp-buffer
                     (setq sample-local-option 'changed)
                     (setq sample-permanent-option 'changed)
                     (let ((before (list sample-local-option
                                         sample-permanent-option
                                         (default-value 'sample-local-option)
                                         (default-value 'sample-permanent-option))))
                       (kill-all-local-variables)
                       (list before
                             sample-local-option
                             sample-permanent-option
                             (default-value 'sample-local-option)
                             (default-value 'sample-permanent-option)))))"
        ),
        Value::list([
            Value::list([
                Value::Symbol("changed".into()),
                Value::Symbol("changed".into()),
                Value::Symbol("initial".into()),
                Value::Symbol("initial".into()),
            ]),
            Value::Symbol("initial".into()),
            Value::Symbol("changed".into()),
            Value::Symbol("initial".into()),
            Value::Symbol("initial".into()),
        ])
    );
}

#[test]
fn defcustom_uses_stashed_non_user_theme_value_once() {
    assert_eq!(
        eval_str_with_upstream_batch(
            "(progn
                   (put 'sample-themed-option 'theme-value
                        '((sample-theme 'theme-value)))
                   (put 'sample-themed-option 'saved-value
                        '('theme-value))
                   (defcustom sample-themed-option 'standard \"doc\")
                   (list sample-themed-option
                         (eval (car (get 'sample-themed-option 'standard-value)))
                         (get 'sample-themed-option 'saved-value)))"
        ),
        Value::list([
            Value::Symbol("theme-value".into()),
            Value::Symbol("standard".into()),
            Value::Nil,
        ])
    );
}

#[test]
fn define_minor_mode_call_without_arg_enables_instead_of_toggling() {
    assert_eq!(
        eval_str_with_upstream_batch(
            "(progn
                   (define-minor-mode sample-mode \"doc\")
                   (sample-mode)
                   (sample-mode)
                   sample-mode)"
        ),
        Value::T
    );
}

#[test]
fn define_global_minor_mode_call_without_arg_enables_instead_of_toggling() {
    let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
    assert_eq!(
        eval_str_with(
            &mut interp,
            "(progn
                   (define-minor-mode sample-global-mode \"doc\" :global t)
                   (make-variable-buffer-local 'sample-global-mode)
                   (sample-global-mode)
                   (switch-to-buffer \"other\")
                   (sample-global-mode)
                   (list sample-global-mode
                         (default-value 'sample-global-mode)))"
        ),
        Value::list([Value::T, Value::T])
    );
}

#[test]
fn defvar_keymap_supports_custom_setters_toggling_bindings() {
    assert_eq!(
        eval_str_with_upstream_batch(
            "(progn
                   ;; GNU `defcustom' invokes :set while defining the option,
                   ;; so the keymap must already exist for this setter.
                   (defvar-keymap sample-map :doc \"doc\")
                   (defun sample-option-setter (symbol value)
                     (if value
                         (keymap-unset sample-map \"C-c <left>\")
                       (keymap-set sample-map \"C-c <left>\" #'sample-command))
                     (set-default symbol value))
                   (defcustom sample-flag nil \"doc\" :set #'sample-option-setter)
                   (setopt sample-flag sample-flag)
                   (list
                    (keymap-lookup sample-map \"C-c <left>\")
                    (progn
                      (setopt sample-flag t)
                      (keymap-lookup sample-map \"C-c <left>\"))
                    (progn
                      (setopt sample-flag nil)
                      (keymap-lookup sample-map \"C-c <left>\"))))"
        ),
        Value::list([
            Value::Symbol("sample-command".into()),
            Value::Nil,
            Value::Symbol("sample-command".into()),
        ])
    );
}

#[test]
fn declaration_stub_forms_do_not_error_during_loads() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-lib",
            "(progn
                   (defgroup treesit nil \"doc\")
                   (defface treesit-face '((t :inherit default)) \"doc\")
                   (defvar-keymap treesit-map :doc \"doc\")
                   (define-minor-mode treesit-mode \"doc\")
                   (define-globalized-minor-mode global-treesit-mode treesit-mode ignore)
                   (define-derived-mode treesit-derived fundamental-mode \"TS\")
                   (cl-defstruct (ppss (:constructor make-ppss) (:type list)) depth)
                   (and (keymapp treesit-map)
                        (boundp 'treesit-mode)
                        (fboundp 'treesit-mode)
                        (boundp 'global-treesit-mode)
                        (fboundp 'treesit-derived)))"
        ),
        Value::T
    );
}

#[test]
fn face_attribute_tracks_runtime_values_and_inheritance() {
    let value = eval_str_with_upstream_batch_feature(
        "faces",
        "(progn
               (defface parent-face '((t (:foreground \"white\"))) \"doc\")
               (defface child-face '((t (:inherit default))) \"doc\")
               (set-face-attribute 'parent-face nil :foreground \"blue\")
               (set-face-attribute 'child-face nil :inherit 'parent-face)
               (list
                (face-attribute 'tool-bar :foreground)
                (face-attribute 'parent-face :foreground)
                (face-attribute 'child-face :foreground nil t)
                (face-attribute 'child-face :inherit)))",
    );
    let items = value.to_vec().unwrap();
    assert_eq!(primitives::string_text(&items[0]).unwrap(), "black");
    assert_eq!(primitives::string_text(&items[1]).unwrap(), "blue");
    assert_eq!(primitives::string_text(&items[2]).unwrap(), "blue");
    assert_eq!(items[3], Value::Symbol("parent-face".into()));
}

#[test]
fn native_default_face_id_views_share_gnu_xfaces_initialization() {
    assert_eq!(
        eval_str_bare(
            "(list (get 'default 'face)
                   (car (gethash 'default face--new-frame-defaults))
                   (special-variable-p 'face--new-frame-defaults))"
        ),
        Value::list([Value::Integer(0), Value::Integer(0), Value::T])
    );
}

#[test]
fn facep_recognizes_defined_faces() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "faces",
            "(progn
                   (defface sample-face '((t (:foreground \"red\"))) \"doc\")
                   (list
                    (not (null (facep 'sample-face)))
                    (not (null (facep \"sample-face\")))
                    (face-name 'sample-face)
                    (facep 'missing-face)))"
        ),
        Value::list([
            Value::T,
            Value::T,
            Value::String(SharedText::from_host_str("sample-face")),
            Value::Nil,
        ])
    );
}

#[test]
fn face_list_includes_defined_faces() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "faces",
            "(progn
                   (defface sample-listed-face '((t (:foreground \"red\"))) \"doc\")
                   (and (memq 'default (face-list))
                        (memq 'sample-listed-face (face-list))
                        t))"
        ),
        Value::T
    );
}

#[test]
fn face_list_uses_the_native_face_registry_for_runtime_faces() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "faces",
            "(let ((define-runtime-face
                    (lambda (name)
                      (eval (list 'defface name
                                  ''((t :extend t)) \"doc\")))))
               (funcall define-runtime-face 'sample-runtime-face)
               (and (facep 'sample-runtime-face)
                    (memq 'sample-runtime-face (face-list))
                    t))"
        ),
        Value::T
    );
}

#[test]
fn cl_typep_recognizes_nil_and_cons_as_lists() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-macs",
            "(list (cl-typep nil 'list) (cl-typep '(a b) 'list) (cl-typep 'a 'list))",
        ),
        Value::list([Value::T, Value::T, Value::Nil])
    );
}

#[test]
fn eieio_registers_the_gnu_initialize_instance_method_and_class_lineage() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "eieio",
            "(progn
               (defclass sample-eieio-registration-probe nil nil)
               (let* ((generic (cl--generic 'initialize-instance))
                      (methods (cl--generic-method-table generic))
                      (object
                       (copy-sequence
                        (eieio--class-default-object-cache
                         (eieio--class-object
                          'sample-eieio-registration-probe))))
                      (tag (cl-type-of object))
                      (class (cl--find-class tag)))
                 (list (length methods)
                       (mapcar #'cl--generic-method-specializers methods)
                       tag
                       (type-of class)
                       (cl--class-allparents class))))",
        ),
        Value::list([
            Value::Integer(1),
            Value::list([Value::list([Value::symbol("eieio-default-superclass")])]),
            Value::symbol("sample-eieio-registration-probe"),
            Value::symbol("eieio--class"),
            Value::list([
                Value::symbol("sample-eieio-registration-probe"),
                Value::symbol("eieio-default-superclass"),
                Value::symbol("record"),
                Value::symbol("atom"),
                Value::T,
            ]),
        ])
    );
}

#[test]
fn eieio_object_type_does_not_leak_the_host_record_representation() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "eieio",
            "(progn
                   (defclass sample-eieio-root nil nil)
                   (let ((object (make-instance 'sample-eieio-root))
                         (table (make-hash-table))
                         (plain-record (record 'sample-plain-record)))
                     (list
                      (cl-typep object 'eieio-object)
                      (eieio-object-p object)
                      (recordp (eieio--object-class object))
                      (cl-typep table 'eieio-object)
                      (eieio-object-p table)
                      (cl-typep plain-record 'eieio-object)
                      (eieio-object-p plain-record)
                      (cl-typep [] 'eieio-object)
                      (eieio-object-p []))))"
        ),
        Value::list([
            Value::T,
            Value::T,
            Value::T,
            Value::Nil,
            Value::Nil,
            Value::Nil,
            Value::Nil,
            Value::Nil,
            Value::Nil,
        ])
    );
}

#[test]
fn eieio_internal_object_class_reports_record_class_name() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "eieio",
            "(progn
                   (defclass sample-eieio-class-name nil nil)
                   (eieio--class-name
                    (eieio--object-class
                     (make-instance 'sample-eieio-class-name))))"
        ),
        Value::Symbol("sample-eieio-class-name".into())
    );
}

#[test]
fn eieio_object_p_and_slot_boundp_accept_record_backed_instances() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "eieio",
            "(progn
                   (defclass sample-eieio-slot-bound nil
                     ((known :initform nil)))
                   (let ((object (make-instance 'sample-eieio-slot-bound)))
                     (list (eieio-object-p object)
                           (slot-boundp object 'known)
                           (slot-exists-p object 'known)
                           (slot-exists-p object 'missing)
                           (condition-case err
                               (slot-boundp object 'missing)
                             (invalid-slot-name (car err))))))"
        ),
        Value::list([
            Value::T,
            Value::T,
            Value::Integer(1),
            Value::Nil,
            Value::symbol("invalid-slot-name"),
        ])
    );
}

#[test]
fn eieio_slots_without_initform_start_unbound() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "eieio",
            "(progn
                   (defclass sample-eieio-unbound nil
                     ((missing-initform)
                      (explicit-nil :initform nil)))
                   (let ((object (make-instance 'sample-eieio-unbound)))
                     (list (slot-boundp object 'missing-initform)
                           (slot-boundp object 'explicit-nil)
                           (condition-case err
                               (eieio-oref object 'missing-initform)
                             (unbound-slot (car err))))))"
        ),
        Value::list([Value::Nil, Value::T, Value::Symbol("unbound-slot".into())])
    );
}

#[test]
fn eieio_clone_copies_record_backed_instances_and_applies_initargs() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "eieio",
            "(progn
                   (defclass sample-eieio-clone nil
                     ((name :initarg :name :initform \"old\")
                      (count :initarg :count :initform 1)))
                   (let* ((object (make-instance 'sample-eieio-clone :name \"old\"))
                          (copy (clone object :name \"new\")))
                     (list (not (eq object copy))
                           (eieio-oref object 'name)
                           (eieio-oref copy 'name)
                           (eieio-oref copy 'count))))"
        ),
        Value::list([
            Value::T,
            Value::String(SharedText::from_host_str("old")),
            Value::String(SharedText::from_host_str("new")),
            Value::Integer(1),
        ])
    );
}

#[test]
fn set_face_attribute_rejects_unknown_faces() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "faces",
            "(condition-case err
                     (progn
                       (set-face-attribute 'runtime-face nil :foreground \"blue\")
                       'ok)
                   (error err))"
        ),
        Value::list([
            Value::Symbol("error".into()),
            Value::String(SharedText::from_host_str("Invalid face")),
            Value::Symbol("runtime-face".into()),
        ])
    );
}

#[test]
fn defface_only_records_default_display_clauses() {
    assert_eq!(
            eval_str_with_upstream_batch(
                "(progn
                   (defface sample-nongraphic-face '((((type graphic)) :foreground \"red\")) \"doc\")
                   (face-attribute 'sample-nongraphic-face :foreground))"
            ),
            Value::Symbol("unspecified".into())
        );
}

#[test]
fn defface_records_nested_default_plists() {
    assert_eq!(
        eval_str_with_upstream_batch(
            "(progn
                   (defface sample-nested-face '((t (:weight bold :extend t))) \"doc\")
                   (list
                    (face-attribute 'sample-nested-face :weight)
                    (face-attribute 'sample-nested-face :extend)))"
        ),
        Value::list([Value::Symbol("bold".into()), Value::T])
    );
}

#[test]
fn tty_face_attrs_resolve_through_the_face_machinery() {
    // The GNU image supplies defface, faces.el's face-attribute, and
    // tty-colors.el's real tty-color-translate; the terminal publishes
    // eight colors exactly as the live frontend does.
    let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
    interp.set_tty_display_colors(8);
    eval_str_with(
        &mut interp,
        "(progn
           (tty-register-default-colors)
           (defface sample-parent-face '((t :background \"magenta\")) \"doc\")
           (defface sample-resolved-face
             '((t :foreground \"cyan\" :weight bold :extend t
                  :inherit sample-parent-face))
             \"doc\"))",
    );
    let mut env: Env = crate::lisp::types::Env::new();
    let attrs = crate::lisp::primitives::resolve_tty_face_attrs(
        &mut interp,
        &mut env,
        &Value::Symbol("sample-resolved-face".into()),
    );
    assert_eq!(attrs.foreground, Some(6));
    assert_eq!(
        attrs.background,
        Some(5),
        "unspecified attributes merge from the :inherit parent"
    );
    assert!(attrs.bold && attrs.extend);
    assert!(!attrs.reverse && attrs.underline == crate::lisp::primitives::FACE_NO_UNDERLINE);
}

#[test]
fn tty_face_attrs_apply_buffer_local_face_remapping() {
    let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
    interp.set_tty_display_colors(8);
    eval_str_with(
        &mut interp,
        "(progn
           (tty-register-default-colors)
           (defface sample-base-face '((t :underline t)) \"doc\")
           (defface sample-remapped-face
             '((t :foreground \"cyan\" :weight bold)) \"doc\")
           (make-local-variable 'face-remapping-alist)
           (setq face-remapping-alist
                 '((sample-base-face sample-remapped-face sample-base-face))))",
    );
    let mut env: Env = crate::lisp::types::Env::new();
    let attrs = crate::lisp::primitives::resolve_tty_face_attrs(
        &mut interp,
        &mut env,
        &Value::Symbol("sample-base-face".into()),
    );
    assert_eq!(attrs.foreground, Some(6));
    assert!(attrs.bold && attrs.underline == crate::lisp::primitives::FACE_UNDERLINE_SINGLE);
}

#[test]
fn tty_face_supports_conditions_merge_nested_face_references() {
    let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
    interp.set_tty_display_colors(8);
    assert_eq!(
        eval_str_with(
            &mut interp,
            "(progn
               (setq noninteractive nil)
               (tty-register-default-colors)
               (list
                (display-supports-face-attributes-p '(:box t))
                (display-supports-face-attributes-p '((:box t)))
                (face-spec-choose
                 '((((supports (:box t))) :box t)
                   (t :inverse-video t))
                 nil)))",
        ),
        Value::list([
            Value::Nil,
            Value::Nil,
            Value::list([Value::Symbol(":inverse-video".into()), Value::T]),
        ])
    );
}

#[test]
fn window_face_spans_layer_text_properties_region_and_overlays() {
    let mut interp = Interpreter::new();
    eval_str_with(
        &mut interp,
        "(progn
           (insert \"abcdefghij\")
           (put-text-property 2 4 'face 'bold)
           (setq transient-mark-mode t)
           (set-marker (mark-marker) 5)
           (setq mark-active t)
           (goto-char 8)
           (let ((overlay (make-overlay 6 9)))
             (overlay-put overlay 'face 'isearch)
             (overlay-put overlay 'priority 1001)))",
    );
    let buffer_id = interp.current_buffer_id();
    let spans = crate::lisp::primitives::window_face_spans(&mut interp, buffer_id, 1, 11, true);
    assert_eq!(
        spans,
        vec![
            (2, 4, Value::Symbol("bold".into())),
            (5, 8, Value::Symbol("region".into())),
            (6, 9, Value::Symbol("isearch".into())),
        ],
        "text properties first, then the active region, overlays above"
    );

    let without_region =
        crate::lisp::primitives::window_face_spans(&mut interp, buffer_id, 1, 11, false);
    assert!(
        without_region.iter().all(
            |(_, _, face)| !matches!(face.kind(), Kind::Symbol(s) if s.is_interned_as("region"))
        ),
        "non-selected windows do not paint the region"
    );
}

#[test]
fn window_face_spans_resolve_faces_inherited_from_text_categories() {
    let mut interp = Interpreter::new();
    eval_str_with(
        &mut interp,
        "(progn
           (insert \"button text\")
           (put 'sample-button-category 'face 'link)
           (put-text-property 1 7 'category 'sample-button-category))",
    );
    let buffer_id = interp.current_buffer_id();
    let spans = crate::lisp::primitives::window_face_spans(&mut interp, buffer_id, 1, 12, true);
    assert_eq!(
        spans,
        vec![(1, 7, Value::Symbol("link".into()))],
        "redisplay inherits the face from a text button's category plist"
    );
}

#[test]
fn window_face_spans_resolve_faces_inherited_from_overlay_categories() {
    let mut interp = Interpreter::new();
    eval_str_with(
        &mut interp,
        "(progn
           (insert \"diagnostic text\")
           (put 'sample-diagnostic-category 'face 'error)
           (let ((overlay (make-overlay 1 11)))
             (overlay-put overlay 'category 'sample-diagnostic-category)))",
    );
    let buffer_id = interp.current_buffer_id();
    let spans = crate::lisp::primitives::window_face_spans(&mut interp, buffer_id, 1, 16, true);
    assert_eq!(
        spans,
        vec![(1, 11, Value::Symbol("error".into()))],
        "redisplay inherits an overlay face from its category plist"
    );
}

#[test]
fn window_face_spans_honor_font_lock_face_aliases_on_overlays() {
    let mut interp = Interpreter::new();
    eval_str_with(
        &mut interp,
        "(progn
           (insert \"overlay text\")
           (make-local-variable 'char-property-alias-alist)
           (setq char-property-alias-alist '((face font-lock-face)))
           (let ((overlay (make-overlay 1 8)))
             (overlay-put overlay 'font-lock-face 'highlight)))",
    );
    let buffer_id = interp.current_buffer_id();
    assert_eq!(
        crate::lisp::primitives::window_face_spans(&mut interp, buffer_id, 1, 13, true,),
        vec![(1, 8, Value::Symbol("highlight".into()))]
    );
}

#[test]
fn header_line_glass_honors_propertized_align_to_columns() {
    let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
    eval_str_with(
        &mut interp,
        "(progn
           (list-buffers)
           (set-window-buffer (selected-window) \"*Buffer List*\"))",
    );
    let mut env: Env = crate::lisp::types::Env::new();
    let window = interp.selected_window_ref();
    let measure = crate::tty::ModeLineMeasure::for_window(&interp, window);
    let text = crate::lisp::primitives::render_window_header_line(
        &mut interp,
        &mut env,
        window,
        1,
        crate::lisp::primitives::InteractiveWindowMetrics { window_end: 1 },
        80,
        &measure,
    )
    .expect("Buffer Menu header renders")
    .0;
    assert!(
        text.starts_with("CRM Buffer                 Size Mode             File"),
        "tabulated-list display properties align the header, got {text:?}"
    );
}

#[test]
fn header_line_glass_keeps_partial_sort_column_face() {
    let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
    eval_str_with(
        &mut interp,
        "(progn
           (switch-to-buffer (get-buffer-create \"*tabulated header test*\"))
           (tabulated-list-mode)
           (setq tabulated-list-format
                 [(\"Name\" 20 t) (\"Version\" 10 t)])
           (setq tabulated-list-sort-key '(\"Name\" . nil))
           (tabulated-list-init-header))",
    );
    let mut env: Env = crate::lisp::types::Env::new();
    let window = interp.selected_window_ref();
    let measure = crate::tty::ModeLineMeasure::for_window(&interp, window);
    let (text, spans) = crate::lisp::primitives::render_window_header_line(
        &mut interp,
        &mut env,
        window,
        1,
        crate::lisp::primitives::InteractiveWindowMetrics { window_end: 1 },
        80,
        &measure,
    )
    .expect("sortable tabulated-list header renders");
    assert!(
        text.contains("Name"),
        "sortable header text is present: {text:?}"
    );
    assert!(
        spans.iter().any(|(from, to, face)| {
            face == &Value::Symbol("bold".into())
                && from < to
                && text
                    .chars()
                    .skip(*from)
                    .take(to - from)
                    .collect::<String>()
                    .contains("Name")
        }),
        "the sortable Name column keeps its partial bold face, got {spans:?}"
    );
}

#[test]
fn tab_line_glass_evaluates_per_buffer_format() {
    let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
    eval_str_with(
        &mut interp,
        "(setq-local tab-line-format
                     '(:eval (propertize \" Group: M-1 flat\"
                                         'face 'bold)))",
    );
    let mut env: Env = crate::lisp::types::Env::new();
    let window = interp.selected_window_ref();
    let measure = crate::tty::ModeLineMeasure::for_window(&interp, window);
    let (text, spans) = crate::lisp::primitives::render_window_tab_line(
        &mut interp,
        &mut env,
        window,
        1,
        crate::lisp::primitives::InteractiveWindowMetrics { window_end: 1 },
        80,
        &measure,
    )
    .expect("tab line renders");
    assert_eq!(text.trim_end(), " Group: M-1 flat");
    assert_eq!(
        spans,
        vec![(
            0,
            text.trim_end().chars().count(),
            Value::Symbol("bold".into())
        )]
    );
}

#[test]
fn propertized_messages_carry_face_spans_to_the_echo_area() {
    let mut interp = Interpreter::new();
    eval_str_with(
        &mut interp,
        "(message \"%sabc\" (propertize \"I-search: \" 'face 'minibuffer-prompt))",
    );
    let (text, spans) = crate::lisp::primitives::echo_area_message_with_spans()
        .expect("message sets the echo area");
    assert_eq!(text, "I-search: abc");
    assert_eq!(
        spans,
        vec![(0, 10, Value::Symbol("minibuffer-prompt".into()))],
        "format keeps the argument's face properties in char offsets"
    );
    eval_str_with(&mut interp, "(message \"plain\")");
    let (_, spans) = crate::lisp::primitives::echo_area_message_with_spans().unwrap();
    assert!(spans.is_empty(), "plain messages carry no spans");
}

#[test]
fn current_message_preserves_properties_when_a_temporary_message_restores_it() {
    let mut interp = Interpreter::new();
    let properties = eval_str_with(
        &mut interp,
        "(progn
           (message \"%s\"
                    (concat \"Type \"
                            (propertize \"q\" 'face 'help-key-binding
                                             'font-lock-face 'help-key-binding)))
           (let ((saved (current-message)))
             (message \"temporary\")
             (message \"%s\" saved))
           (let ((restored (current-message)))
             (list (get-text-property 5 'face restored)
                   (get-text-property 5 'font-lock-face restored))))",
    );
    assert_eq!(
        properties,
        Value::list([
            Value::Symbol("help-key-binding".into()),
            Value::Symbol("help-key-binding".into()),
        ]),
        "current-message keeps the Lisp string's complete property set"
    );
    let (text, spans) = crate::lisp::primitives::echo_area_message_with_spans().unwrap();
    assert_eq!(text, "Type q");
    assert_eq!(
        spans,
        vec![(5, 6, Value::Symbol("help-key-binding".into()))],
        "restoring through message keeps the face on the echo glass"
    );
}

#[test]
fn minibuffer_prompt_keeps_embedded_faces_under_prompt_face() {
    let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
    let mut env = crate::lisp::types::Env::new();
    let prompt = crate::test_support::eval_lisp(
        &mut interp,
        &mut env,
        "(progn
           (setq minibuffer-prompt-properties
                 '(read-only t face minibuffer-prompt))
           (concat \"Proceed? (\"
                   (propertize \"y\" 'face 'help-key-binding)
                   \" or \"
                   (propertize \"n\" 'face 'help-key-binding)
                   \") \"))",
    )
    .expect("propertized prompt is constructed");
    let active = crate::lisp::primitives::activate_minibuffer(
        &mut interp,
        &prompt,
        &Value::String(SharedText::from_host_str("")),
        Value::Nil,
        &mut env,
    )
    .expect("minibuffer accepts the propertized prompt");
    assert_eq!(
        interp
            .buffer
            .borrow()
            .text_property_at(1, symbol_key!("face")),
        Some(Value::Symbol("minibuffer-prompt".into()))
    );
    assert_eq!(
        interp
            .buffer
            .borrow()
            .text_property_at(11, symbol_key!("face")),
        Some(Value::list([
            Value::Symbol("help-key-binding".into()),
            Value::Symbol("minibuffer-prompt".into()),
        ])),
        "the y key keeps its specific face before the appended prompt face"
    );
    assert_eq!(
        interp
            .buffer
            .borrow()
            .text_property_at(16, symbol_key!("face")),
        Some(Value::list([
            Value::Symbol("help-key-binding".into()),
            Value::Symbol("minibuffer-prompt".into()),
        ])),
        "the n key keeps its specific face before the appended prompt face"
    );
    crate::lisp::primitives::unwind_active_minibuffer(&mut interp, active, &mut env)
        .expect("unwind the read");
}

#[test]
fn gnu_faces_provides_face_ids_and_colors_at_point() {
    let mut interp = Interpreter::new();
    load_gnu_batch_runtime(&mut interp);

    let value = eval_str_with(
        &mut interp,
        "(progn
               (defface sample-face '((t :foreground \"red\" :background \"blue\")) \"doc\")
               (with-temp-buffer
                 (insert (propertize \"x\" 'face '(sample-face)))
                 (goto-char 1)
                 (list
                  (= (face-id 'sample-face) (1+ (face-id 'tooltip)))
                  (= (face-id 'sample-face) (face-id 'sample-face))
                  (face-id 'default)
                  (foreground-color-at-point)
                  (background-color-at-point))))",
    );
    // Absolute IDs depend on GNU's platform-specific preloaded face set.  The
    // portable contract is that default remains zero, a new face follows the
    // last preloaded face, and repeated lookup is stable.
    assert_eq!(
        value,
        Value::list([
            Value::T,
            Value::T,
            Value::Integer(0),
            Value::String(SharedText::from_host_str("red")),
            Value::String(SharedText::from_host_str("blue")),
        ])
    );
}

#[test]
fn gnu_faces_reports_named_faces_at_point_in_precedence_order() {
    let mut interp = Interpreter::new();
    load_gnu_batch_runtime(&mut interp);

    assert_eq!(
        eval_str_with(
            &mut interp,
            "(progn
               (defface sample-point-face-a '((t :weight bold)) \"a\")
               (defface sample-point-face-b '((t :slant italic)) \"b\")
               (list
                (with-temp-buffer
                  (insert \"x\")
                  (let ((overlay (make-overlay 1 2)))
                    (overlay-put overlay 'face 'sample-point-face-a)
                    (goto-char 1)
                    (face-at-point)))
                (with-temp-buffer
                  (insert (propertize
                           \"x\" 'face
                           '(sample-point-face-a (:weight bold)
                             sample-point-face-b sample-point-face-a)))
                  (goto-char 1)
                  (face-at-point nil t))
                (with-temp-buffer
                  (insert (propertize
                           \"x\" 'face 'sample-point-face-a
                           'read-face-name 'sample-point-face-b))
                  (goto-char 1)
                  (face-at-point))
                (face-list-p '(sample-point-face-a sample-point-face-b))
                (face-list-p '(:weight bold))))",
        ),
        Value::list([
            Value::symbol("sample-point-face-a"),
            Value::list([
                Value::symbol("sample-point-face-a"),
                Value::symbol("sample-point-face-b"),
            ]),
            Value::symbol("sample-point-face-b"),
            Value::T,
            Value::Nil,
        ])
    );
}

#[test]
fn gnu_custom_preserves_builtin_user_themes() {
    let mut interp = Interpreter::new();
    load_gnu_batch_runtime(&mut interp);

    assert_eq!(
        eval_str_with(
            &mut interp,
            "(and (memq 'user custom-known-themes)
                  (memq 'changed custom-known-themes)
                  t)"
        ),
        Value::T
    );
}

#[test]
fn set_frame_parameter_accepts_batch_theme_updates() {
    let mut interp = Interpreter::new();
    load_gnu_batch_runtime(&mut interp);

    assert_eq!(
        eval_str_with(
            &mut interp,
            "(let ((frame (selected-frame)))
              (list
              (window-system frame)
              (face-set-after-frame-default frame)
              (terminal-live-p (frame-terminal frame))
              (set-frame-parameter frame 'background-color \"white\")
              (frame-parameter nil 'background-color)
              (cdr (assq 'background-color (frame-parameters)))))"
        ),
        Value::list([
            Value::Nil,
            Value::Nil,
            Value::T,
            Value::Nil,
            Value::String(SharedText::from_host_str("white")),
            Value::String(SharedText::from_host_str("white")),
        ])
    );
}

#[test]
fn modify_frame_parameters_persists_values_and_first_duplicate_wins() {
    assert_eq!(
        eval_str(
            "(list
               (subrp (indirect-function 'modify-frame-parameters))
               (modify-frame-parameters
                nil
                '((sample-parameter . first)
                  (sample-parameter . second)
                  (foreground-color . \"green\")))
               (frame-parameter nil 'sample-parameter)
               (cdr (assq 'sample-parameter (frame-parameters)))
               (frame-parameter nil 'foreground-color)
               (cdr (assq 'foreground-color (frame-parameters)))
               (frame-parameter nil 'menu-bar-lines))"
        ),
        Value::list([
            Value::T,
            Value::Nil,
            Value::Symbol("first".into()),
            Value::Symbol("first".into()),
            Value::String(SharedText::from_host_str("green")),
            Value::String(SharedText::from_host_str("green")),
            Value::Integer(1),
        ])
    );
}

#[test]
fn gnu_faces_color_at_point_skips_unspecified_faces() {
    let mut interp = Interpreter::new();
    load_gnu_batch_runtime(&mut interp);

    let value = eval_str_with(
        &mut interp,
        r#"(progn
                 (defface sample-color-face
                   '((t :background "black" :foreground "black"))
                   "doc")
                 (defface sample-box-face '((t :box 1)) "doc")
                 (with-temp-buffer
                   (insert (propertize "STRING"
                                       'face
                                       '(sample-box-face sample-color-face)))
                   (goto-char (point-min))
                   (list (background-color-at-point)
                         (foreground-color-at-point))))"#,
    );
    let items = value.to_vec().unwrap();
    assert_string_value(items[0], "black");
    assert_string_value(items[1], "black");
}

#[test]
fn gnu_faces_color_at_point_matches_upstream_cases() {
    let mut interp = Interpreter::new();
    load_gnu_batch_runtime(&mut interp);

    let value = eval_str_with(
        &mut interp,
        r#"(progn
                 (defface sample-color-face
                   '((t :background "black" :foreground "black"))
                   "doc")
                 (defface sample-box-face '((t :box 1)) "doc")
                 (list
                  (with-temp-buffer
                    (insert (propertize "STRING"
                                        'face
                                        '(sample-box-face sample-color-face)))
                    (goto-char (point-min))
                    (list (background-color-at-point)
                          (foreground-color-at-point)))
                  (with-temp-buffer
                    (insert (propertize "STRING"
                                        'face
                                        '(:foreground "black" :background "black")))
                    (goto-char (point-min))
                    (list (background-color-at-point)
                          (foreground-color-at-point)))
                  (with-temp-buffer
                    (emacs-lisp-mode)
                    (setq-local font-lock-comment-face 'sample-color-face)
                    (setq-local font-lock-constant-face 'sample-box-face)
                    (insert ";; `symbol'")
                    (font-lock-fontify-region (point-min) (point-max))
                    (goto-char (point-min))
                    (let ((comment (list (background-color-at-point)
                                         (foreground-color-at-point))))
                      (goto-char 6)
                      (list comment
                            (list (background-color-at-point)
                                  (foreground-color-at-point)))))))"#,
    );
    let cases = value.to_vec().unwrap();
    assert_eq!(cases.len(), 3);
    for pair in cases[0].to_vec().unwrap() {
        assert_string_value(pair, "black");
    }
    for pair in cases[1].to_vec().unwrap() {
        assert_string_value(pair, "black");
    }
    let font_lock_cases = cases[2].to_vec().unwrap();
    for pair in font_lock_cases[0].to_vec().unwrap() {
        assert_string_value(pair, "black");
    }
    for pair in font_lock_cases[1].to_vec().unwrap() {
        assert_string_value(pair, "black");
    }
}

#[test]
fn gnu_faces_load_theme_recomputes_theme_faces() {
    run_large_stack_test(assert_gnu_faces_load_theme_recomputes_theme_faces);
}

fn assert_gnu_faces_load_theme_recomputes_theme_faces() {
    let mut interp = Interpreter::new();
    load_gnu_batch_runtime(&mut interp);

    let unique = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let theme_dir = std::env::temp_dir().join(format!("emaxx-theme-{unique}"));
    std::fs::create_dir_all(&theme_dir).unwrap();
    let theme_file = theme_dir.join("sample-theme-theme.el");
    std::fs::write(
        &theme_file,
        "(deftheme sample-theme \"doc\")\n\
             (custom-theme-set-faces 'sample-theme '(sample-base ((t (:extend t)))))\n\
             (provide-theme 'sample-theme)\n",
    )
    .unwrap();

    let theme_dir_literal = serde_json::to_string(&theme_dir.display().to_string()).unwrap();
    let program = format!(
        "(progn
               (defface sample-base '((t :background \"grey\")) \"doc\")
               (defface sample-child '((t :inherit sample-base)) \"doc\")
               (setq custom-theme-load-path (list {theme_dir_literal}))
               (load-theme 'sample-theme t t)
               (list
                (face-attribute 'sample-child :extend nil t)
                (progn
                  (enable-theme 'sample-theme)
                  (face-attribute 'sample-child :extend nil t))
                (progn
                  (disable-theme 'sample-theme)
                  (face-attribute 'sample-child :extend nil t))))"
    );

    assert_eq!(
        eval_str_with(&mut interp, &program),
        Value::list([
            Value::Symbol("unspecified".into()),
            Value::T,
            Value::Symbol("unspecified".into()),
        ])
    );
}

#[test]
fn hash_table_iteration_and_mutation_primitives_cover_ert_cases() {
    run_large_stack_test(assert_hash_table_iteration_and_mutation_primitives_cover_ert_cases);
}

#[test]
fn hash_table_eq_test_uses_cons_identity() {
    assert_eq!(
        eval_str(
            "(let ((ht (make-hash-table :test #'eq))
                       (left (list 'a))
                       (right (list 'a)))
                   (puthash left 'left ht)
                   (list (gethash left ht)
                         (gethash right ht 'missing)
                         (hash-table-count ht)))"
        ),
        Value::list([
            Value::Symbol("left".into()),
            Value::Symbol("missing".into()),
            Value::Integer(1),
        ])
    );
}

#[test]
fn eq_distinguishes_cons_cells_that_share_car_storage() {
    assert_eq!(
        eval_str(
            "(let* ((cell (list 'a))
                        (left (cons (car cell) nil))
                        (right (cons (car cell) nil)))
                   (eq left right))"
        ),
        Value::Nil
    );
}

fn assert_hash_table_iteration_and_mutation_primitives_cover_ert_cases() {
    assert_eq!(
        eval_str(
            "(let ((ht (make-hash-table :test #'equal))
                       (seen nil))
                   (puthash \"a\" 1 ht)
                   (puthash \"b\" 2 ht)
                   (list
                    (maphash (lambda (key value)
                               (push (cons key value) seen))
                             ht)
                    (progn
                      (remhash \"a\" ht)
                      (hash-table-count ht))
                    (gethash \"a\" ht 'missing)
                    (let ((cleared (clrhash ht)))
                      (list (hash-table-p cleared)
                            (hash-table-count ht)))
                    (length seen)))"
        ),
        Value::list([
            Value::Nil,
            Value::Integer(1),
            Value::Symbol("missing".into()),
            Value::list([Value::T, Value::Integer(0)]),
            Value::Integer(2),
        ])
    );
}

#[test]
fn hash_table_copy_and_clear_string_cover_password_cache_cases() {
    let result = eval_str(
        "(let ((original (make-hash-table :test #'equal)))
               (puthash \"foo\" 1 original)
               (let ((copy (copy-hash-table original))
                     (secret (copy-sequence \"bar\")))
                 (puthash \"bar\" 2 copy)
                 (clear-string secret)
                 (list
                  (equal (gethash \"foo\" copy 'missing) 1)
                  (not (eq (gethash \"bar\" original 'missing) 'missing))
                  (hash-table-count copy)
                  (hash-table-count original)
                  secret)))",
    );
    let items = result.to_vec().unwrap();
    assert_eq!(
        items,
        vec![
            Value::T,
            Value::Nil,
            Value::Integer(2),
            Value::Integer(1),
            items[4],
        ]
    );
    assert_string_value(items[4], "\0\0\0");
}

#[test]
fn thread_join_executes_zero_arg_lambda_with_closure_state() {
    assert_eq!(
        eval_str("(let ((value 42)) (thread-join (make-thread (lambda () value))))"),
        Value::Integer(42)
    );
}

#[test]
fn custom_hash_table_tests_are_registered_and_used_for_lookup() {
    assert_eq!(
        eval_str(
            "(let ((calls 0))
                   (defun my-cmp (a b)
                     (setq calls (1+ calls))
                     (equal a b))
                   (defun my-hash (_value) 0)
                   (let ((spec (define-hash-table-test 'my-test 'my-cmp 'my-hash))
                         (table (make-hash-table :test 'my-test)))
                     (puthash \"a\" 1 table)
                     (list spec
                           (hash-table-test table)
                           (gethash (copy-sequence \"a\") table 'missing)
                           (> calls 0))))"
        ),
        Value::list([
            Value::list([
                Value::Symbol("my-cmp".into()),
                Value::Symbol("my-hash".into()),
            ]),
            Value::Symbol("my-test".into()),
            Value::Integer(1),
            Value::T,
        ])
    );
}

#[test]
fn custom_hash_table_hash_functions_cannot_mutate_their_table() {
    assert_eq!(
        // This is GNU's fns-tests.el regression.  The hash-table operations
        // are C-owned; its `should-error' assertion macro is owned by ert.el.
        eval_str_with_upstream_batch_feature(
            "ert",
            "(progn
                   (define-hash-table-test 'badeq 'eq 'bad-hash)
                   (let ((h (make-hash-table :test 'badeq :size 1 :rehash-size 1)))
                     (defun bad-hash (k)
                       (if (eq k 100)
                           (clrhash h))
                       (sxhash-eq k))
                     (should-error
                      (dotimes (k 200)
                        (puthash k k h)))
                     (hash-table-count h)))"
        ),
        Value::Integer(100)
    );
}

#[test]
fn assoc_honors_optional_test_function() {
    run_with_large_stack(|| {
        assert_eq!(
            eval_str(
                "(let ((alist '((\"a\" . 1) (\"b\" . 2))))
                       (list
                        (assoc \"a\" alist #'ignore)
                        (eq (assoc \"b\" alist #'string-equal) (cadr alist))
                        (assoc \"b\" alist #'eq)))"
            ),
            Value::list([Value::Nil, Value::T, Value::Nil])
        );
    });
}

#[test]
fn require_edmacro_supports_edmacro_parse_keys_cases() {
    run_with_large_stack(assert_require_edmacro_supports_edmacro_parse_keys_cases);
}

fn assert_require_edmacro_supports_edmacro_parse_keys_cases() {
    assert_eq!(
        eval_str_with_upstream_batch(
            "(progn
                   (require 'edmacro)
                    (and
                    (equal (edmacro-parse-keys \"\") [])
                    (equal (edmacro-parse-keys \"x ;; ignored\") [?x])
                    (equal (edmacro-parse-keys \"<<goto-line>>\")
                           [?\\M-x ?g ?o ?t ?o ?- ?l ?i ?n ?e ?\\r])
                    (equal (edmacro-parse-keys \"3*C-m\") [?\\C-m ?\\C-m ?\\C-m])
                    (equal (edmacro-parse-keys \"10*foo\")
                           (apply #'vconcat (make-list 10 [?f ?o ?o])))))"
        ),
        Value::T
    );
}

#[test]
fn let_alist_binds_dotted_pair_keys() {
    assert_string_value(
        eval_str_with_upstream_batch_feature(
            "let-alist",
            "(let ((x '((buffer-text . \"hi\")))) (let-alist x .buffer-text))",
        ),
        "hi",
    );
}

#[test]
fn let_alist_duplicate_keys_keep_the_first_assq_value() {
    assert_string_value(
        eval_str_with_upstream_batch_feature(
            "let-alist",
            "(let-alist '((port . \"7070\") (port . \"70\")) .port)",
        ),
        "7070",
    );
}

#[test]
fn cl_loop_supports_simple_for_from_to_do() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-macs",
            "(let ((n 0)) (cl-loop for i from 1 to 3 do (setq n (+ n i))) n)",
        ),
        Value::Integer(6)
    );
}

#[test]
fn cl_loop_supports_step_and_unless_collect() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-macs",
            "(cl-loop for i below 6 by 2
                          unless (memq i '(2))
                          collect (nth i '(:alpha \"sample\" :max 1 :omega 22)))"
        ),
        Value::list([
            Value::Symbol(":alpha".into()),
            Value::Symbol(":omega".into())
        ])
    );
}

#[test]
fn cl_loop_supports_repeat_collect() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-macs",
            "(let ((n 0)) (cl-loop repeat 3 collect (setq n (1+ n))))",
        ),
        Value::list([Value::Integer(1), Value::Integer(2), Value::Integer(3)])
    );
}

#[test]
fn cl_loop_supports_parallel_in_thereis_until() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-macs",
            "(cl-loop for a in '(1 2 3) for b in '(1 3 2) thereis (< a b) until (> a b))",
        ),
        Value::T
    );
}

#[test]
fn cl_loop_supports_destructuring_with_and_return() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-macs",
            "(cl-loop with (a b c) = '(1 2 3) return (+ a b c))",
        ),
        Value::Integer(6)
    );
}

#[test]
fn cl_loop_supports_dotted_pair_destructuring_for_in() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-macs",
            "(cl-loop for (k . v) in '((a . 1) (b . 2)) collect (list k v))",
        ),
        Value::list([
            Value::list([Value::Symbol("a".into()), Value::Integer(1)]),
            Value::list([Value::Symbol("b".into()), Value::Integer(2)]),
        ])
    );
}

#[test]
fn cl_loop_supports_when_collect_into_finally_return() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-macs",
            "(cl-loop for item in '((\"one\" . 1) (\"two\" . 2) (\"other\" . 3))
                          when (string-match \"^t\" (car item))
                          collect item into matches
                          finally return matches)"
        ),
        Value::list([Value::cons(
            Value::String(SharedText::from_host_str("two")),
            Value::Integer(2)
        )])
    );
}

#[test]
fn assq_delete_all_filters_matching_alist_keys() {
    assert_eq!(
        eval_str("(assq-delete-all 'drop '(noise (drop . a) (keep . b) (drop . c)))"),
        Value::list([
            Value::Symbol("noise".into()),
            Value::cons(Value::Symbol("keep".into()), Value::Symbol("b".into())),
        ])
    );
}

#[test]
fn assoc_delete_all_filters_matching_alist_keys_with_equal() {
    assert_eq!(
        eval_str("(assoc-delete-all \"drop\" '(noise (\"drop\" . a) (\"keep\" . b)))"),
        Value::list([
            Value::Symbol("noise".into()),
            Value::cons(
                Value::String(SharedText::from_host_str("keep")),
                Value::Symbol("b".into())
            ),
        ])
    );
}

#[test]
fn add_to_list_updates_quoted_variable() {
    let mut interp = gnu_early_lisp_interpreter();
    eval_str_with(&mut interp, "(setq sample-list '(b c))");
    assert_eq!(
        eval_str_with(&mut interp, "(add-to-list 'sample-list 'a)"),
        Value::list([
            Value::Symbol("a".into()),
            Value::Symbol("b".into()),
            Value::Symbol("c".into()),
        ])
    );
    assert_eq!(
        eval_str_with(&mut interp, "sample-list"),
        Value::list([
            Value::Symbol("a".into()),
            Value::Symbol("b".into()),
            Value::Symbol("c".into()),
        ])
    );
    assert_eq!(
        eval_str_with(&mut interp, "(add-to-list 'sample-list 'c t)"),
        Value::list([
            Value::Symbol("a".into()),
            Value::Symbol("b".into()),
            Value::Symbol("c".into()),
        ])
    );
    assert_eq!(
        eval_str_with(
            &mut interp,
            "(progn
                   (setq sample-strings '(\"a\"))
                   (add-to-list 'sample-strings (symbol-name 'a) t)
                   sample-strings)"
        ),
        Value::list([Value::String(SharedText::from_host_str("a"))])
    );
}

#[test]
fn cl_pushnew_supports_key_and_test_not() {
    let _permit = crate::test_support::acquire_host_test_permit();
    let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
    eval_str_with(&mut interp, "(require 'cl-lib)");
    assert_eq!(
        eval_str_with(
            &mut interp,
            "(let ((list '((1 2) (3 4))))
                   (cl-pushnew '(3 7) list :key #'cdr)
                   list)"
        ),
        Value::list([
            Value::list([Value::Integer(3), Value::Integer(7)]),
            Value::list([Value::Integer(1), Value::Integer(2)]),
            Value::list([Value::Integer(3), Value::Integer(4)]),
        ])
    );
    assert_eq!(
        eval_str_with(
            &mut interp,
            "(let ((list '((1 2) (3 4))))
                   (cl-pushnew '(3 5) list :test-not #'equal)
                   list)"
        ),
        Value::list([
            Value::list([Value::Integer(1), Value::Integer(2)]),
            Value::list([Value::Integer(3), Value::Integer(4)]),
        ])
    );
}

#[test]
fn push_uses_generalized_place_updates() {
    let (_permit, mut interp) = upstream_batch_interpreter_with_features(&[]);
    assert_eq!(
        eval_str_with(
            &mut interp,
            "(let ((cell '(root tail)))
                   (push 'middle (cdr cell))
                   cell)"
        ),
        Value::list([
            Value::Symbol("root".into()),
            Value::Symbol("middle".into()),
            Value::Symbol("tail".into()),
        ])
    );
    assert_eq!(
        eval_str_with(
            &mut interp,
            "(let ((ht (make-hash-table :test #'eq)))
                   (puthash 'item '(b) ht)
                   (push 'a (gethash 'item ht))
                   (gethash 'item ht))"
        ),
        Value::list([Value::Symbol("a".into()), Value::Symbol("b".into())])
    );
}

#[test]
fn generalized_place_subforms_are_evaluated_once_for_push() {
    assert_eq!(
        // GNU's generalized `push' branch is owned jointly by subr.el,
        // macroexp.el, and gv.el.  Those owners are all present in the dumped
        // runtime; the deliberately minimal early-Lisp fixture is not a valid
        // environment for this branch.
        eval_str_with_upstream_batch(
            "(let ((n 0)
                       (cell (list nil)))
                   (push 'x (car (progn (setq n (1+ n)) cell)))
                   (list n cell))"
        ),
        Value::list([
            Value::Integer(1),
            Value::list([Value::list([Value::Symbol("x".into())])]),
        ])
    );
}

#[test]
fn setf_nth_mutates_existing_list_cell() {
    assert_eq!(
        eval_str_with_upstream_batch(
            "(let ((state (list 'depth 'last 'old)))
                   (setf (nth 2 state) 'new)
                   state)"
        ),
        Value::list([
            Value::Symbol("depth".into()),
            Value::Symbol("last".into()),
            Value::Symbol("new".into()),
        ])
    );
}

#[test]
fn define_abbrev_table_creates_real_runtime_table() {
    assert_eq!(
        eval_str_with_upstream_batch(
            "(progn
                   (defvar sample-abbrevs nil)
                   (define-abbrev-table 'sample-abbrevs '((\"a\" \"alpha\" nil :case-fixed t)))
                   (abbrev-table-put sample-abbrevs :marker 'ok)
                   (list
                    (abbrev-table-p sample-abbrevs)
                    (abbrev-expansion \"a\" sample-abbrevs)
                    (abbrev-table-get sample-abbrevs :marker)
                    (abbrev-table-name sample-abbrevs)))"
        ),
        Value::list([
            Value::T,
            Value::String(SharedText::from_host_str("alpha")),
            Value::Symbol("ok".into()),
            Value::Symbol("sample-abbrevs".into()),
        ])
    );
}

#[test]
fn derived_mode_add_parents_updates_runtime_mode_hierarchy() {
    // GNU returns the first matching requested mode, not normalized `t'.
    assert_eq!(
        eval_str_with_upstream_batch(
            "(progn
                   (define-derived-mode sample-parent fundamental-mode \"Parent\")
                   (define-derived-mode sample-child sample-parent \"Child\")
                   (defalias 'sample-alias #'sample-child)
                   (derived-mode-add-parents 'sample-parent '(sample-alias))
                   (setq major-mode 'sample-child)
                   (list
                    (derived-mode-p 'sample-parent)
                    (derived-mode-p 'sample-alias)
                    (derived-mode-p 'fundamental-mode)))"
        ),
        Value::list([
            Value::Symbol("sample-parent".into()),
            Value::Symbol("sample-alias".into()),
            Value::Nil,
        ])
    );
}

#[test]
fn derived_mode_all_parents_reports_parent_alias_and_extra_modes() {
    // The alias points back to the child, so GNU's cycle-tolerant traversal
    // retains the repeated child as its final meaningful parent entry.
    assert_eq!(
        eval_str_with_upstream_batch(
            "(progn
                   (define-derived-mode sample-parent fundamental-mode \"Parent\")
                   (define-derived-mode sample-child sample-parent \"Child\")
                   (defalias 'sample-alias #'sample-child)
                   (derived-mode-add-parents 'sample-parent '(sample-alias))
                   (derived-mode-all-parents 'sample-child))"
        ),
        Value::list([
            Value::Symbol("sample-child".into()),
            Value::Symbol("sample-parent".into()),
            Value::Symbol("sample-alias".into()),
            Value::Symbol("sample-child".into()),
        ])
    );
}

#[test]
fn defun_navigation_delegates_to_bound_mode_functions() {
    assert_eq!(
        eval_str_with_upstream_batch(
            "(let* (bod-param (eod-calls 0)
                       (beginning-of-defun-function
                        (lambda (arg) (setq bod-param arg) 'bod-result))
                       (end-of-defun-function
                        (lambda () (setq eod-calls (1+ eod-calls)))))
                   (let ((bod-value (beginning-of-defun 3))
                         (first-bod-param bod-param))
                     (end-of-defun)
                     (list bod-value first-bod-param bod-param eod-calls)))"
        ),
        Value::list([
            Value::T,
            Value::Integer(3),
            Value::Integer(-1),
            Value::Integer(2),
        ])
    );
}

#[test]
fn cl_letf_binds_special_variables_dynamically() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-macs",
            "(progn
                   (defvar cl-letf-probe-var nil)
                   (defun cl-letf-probe () cl-letf-probe-var)
                   (list (cl-letf ((cl-letf-probe-var t))
                           (let ((cl-letf-probe-var 'inner))
                             (cl-letf-probe)))
                         cl-letf-probe-var))"
        ),
        Value::list([Value::Symbol("inner".into()), Value::Nil])
    );
}

#[test]
fn special_forms_resolve_through_function_cells() {
    assert_eq!(
        eval_str("(list (fboundp 'while) (macrop 'while) (eventp 1) (eventp ?A) (eventp 'foo))"),
        Value::list([Value::T, Value::Nil, Value::T, Value::T, Value::T])
    );
}

#[test]
fn defun_navigation_defaults_bracket_the_current_top_level_form() {
    assert_eq!(
        eval_str_with_upstream_batch(
            "(with-temp-buffer
                   (insert \"(defun one ()\\n  1)\\n\\n(defun two ()\\n  2)\\n\\n(defun three ()\\n  3)\\n\")
                   (goto-char (point-min))
                   (search-forward \"defun two\")
                   (let (positions)
                     (end-of-defun)
                     (push (point) positions)
                     (beginning-of-defun)
                     (push (point) positions)
                     (nreverse positions)))"
        ),
        Value::list([Value::Integer(40), Value::Integer(21)])
    );
}

#[test]
fn forward_sexp_honors_syntax_table_category_properties() {
    assert_eq!(
        // GNU 30.2 owns `forward-sexp' in emacs-lisp/lisp.el, which loadup
        // preloads without providing a feature — `(require 'lisp)' signals
        // in GNU too, so the batch image's preload is the honest source.
        eval_str_with_upstream_batch(
            "(with-temp-buffer
                   ;; syntax.c:253: the properties participate only under
                   ;; a non-nil parse-sexp-lookup-properties; the oracle
                   ;; answers 4 without it and 5 with it.
                   (setq-local parse-sexp-lookup-properties t)
                   (set-syntax-table (make-syntax-table))
                   (modify-syntax-entry ?< \".\")
                   (modify-syntax-entry ?> \".\")
                   (put 'open-angle 'syntax-table '(4 . ?>))
                   (put 'close-angle 'syntax-table '(5 . ?<))
                   (insert \"<()>\")
                   (put-text-property 1 2 'category 'open-angle)
                   (put-text-property 4 5 'category 'close-angle)
                   (goto-char (point-min))
                   (forward-sexp)
                   (point))"
        ),
        Value::Integer(5)
    );
}

#[test]
fn define_derived_mode_installs_callable_mode_body() {
    let value = eval_str_with_upstream_batch(
        "(progn
               (defun sample-parent-mode ()
                 (setq-local parent-ran t))
               (define-derived-mode sample-child-mode sample-parent-mode \"Child\"
                 (setq-local child-ran t))
               (with-temp-buffer
                 (sample-child-mode)
                 (list major-mode mode-name parent-ran child-ran)))",
    );
    let items = value.to_vec().unwrap();
    assert_eq!(items[0], Value::Symbol("sample-child-mode".into()));
    assert_string_value(items[1], "Child");
    assert_eq!(items[2], Value::T);
    assert_eq!(items[3], Value::T);
}

#[test]
fn define_derived_mode_is_a_command_unless_interactive_is_disabled() {
    assert_eq!(
        eval_str_with_upstream_batch(
            r#"(progn
                 (define-derived-mode sample-command-mode fundamental-mode "Command")
                 (define-derived-mode sample-function-mode fundamental-mode "Function"
                   :interactive nil)
                 (list (commandp 'sample-command-mode)
                       (commandp 'sample-function-mode)))"#
        ),
        Value::list([Value::T, Value::Nil])
    );
}

#[test]
fn define_derived_mode_delays_parent_hooks_and_runs_after_hooks() {
    assert_eq!(
        eval_str_with_upstream_batch(
            r#"(progn
                 (define-derived-mode sample-parent-mode fundamental-mode "P"
                   :after-hook
                   (let ((f (let ((x "S")) (lambda () x))))
                     (insert (format "AFP=%s " (let ((x "D")) x (funcall f)))))
                   (insert "PB "))
                 (define-derived-mode sample-child-mode sample-parent-mode "C"
                   :after-hook
                   (let ((f (let ((x "S")) (lambda () x))))
                     (insert (format "AFC=%s " (let ((x "D")) x (funcall f)))))
                   (insert "CB "))
                 (with-temp-buffer
                   (let ((sample-child-mode-hook (lambda () (insert "MH "))))
                     (sample-child-mode)
                     (buffer-string))))"#
        ),
        Value::String(SharedText::from_host_str("PB CB MH AFP=S AFC=S "))
    );
}

#[test]
fn font_lock_add_keywords_accumulates_derived_mode_keywords() {
    assert_eq!(
        // GNU 30.2 owns `font-lock-add-keywords' in font-lock.el.
        eval_str_with_upstream_batch_feature(
            "font-lock",
            r#"(progn
                 (define-derived-mode mode-a fundamental-mode "mode-a"
                   (font-lock-add-keywords nil `(("a" 0 'font-lock-keyword-face))))
                 (define-derived-mode mode-b mode-a "mode-b"
                   (font-lock-add-keywords nil `(("b" 0 'font-lock-builtin-face))))
                 (define-derived-mode mode-c mode-b "mode-c"
                   (font-lock-add-keywords nil `(("c" 0 'font-lock-constant-face))))
                 (with-temp-buffer
                   (mode-c)
                   (equal font-lock-keywords
                          '(t (("c" 0 'font-lock-constant-face)
                               ("b" 0 'font-lock-builtin-face)
                               ("a" 0 'font-lock-keyword-face))
                              ("c" (0 'font-lock-constant-face))
                              ("b" (0 'font-lock-builtin-face))
                              ("a" (0 'font-lock-keyword-face))))))"#
        ),
        Value::T
    );
}

#[test]
fn face_alias_predicates_and_fringe_bitmap_registry_load() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "faces",
            "(progn
               (defface sample-face '((t :foreground \"red\")) \"doc\")
               (list
                (face-equal 'sample-face 'sample-face)
                (face-equal 'sample-face 'default)
                (face-differs-from-default-p 'sample-face)
                (face-differs-from-default-p 'default)
                (define-obsolete-face-alias 'old-sample-face 'sample-face \"31.1\")
                (define-fringe-bitmap 'sample-bitmap [0 1 2])))"
        ),
        Value::list([
            Value::T,
            Value::Nil,
            Value::Nil,
            Value::Nil,
            Value::String(SharedText::from_host_str("31.1")),
            Value::Symbol("sample-bitmap".into()),
        ])
    );
}

#[test]
fn loaded_with_current_buffer_window_macro_owns_its_display_lifecycle() {
    assert_eq!(
        eval_str(
            r#"(progn
                 (defmacro with-current-buffer-window
                     (_buffer action _quit &rest body)
                   `(list :macro
                          ,action
                          (progn ,@body)))
                 (with-current-buffer-window
                     "*sample-output*"
                     (progn (setq sample-display-action :evaluated)
                            :action)
                     nil
                   :body))"#
        ),
        Value::list([
            Value::Symbol(":macro".into()),
            Value::Symbol(":action".into()),
            Value::Symbol(":body".into()),
        ])
    );
}

#[test]
fn dumped_with_current_buffer_window_runs_setup_body_display_and_quit() {
    let mut interp = Interpreter::new();
    crate::test_support::replace_with_gnu_batch_runtime(&mut interp);
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(let ((original (current-buffer))
                     (target-name "*sample-current-buffer-window*")
                     phases)
                 (let ((result
                        (with-current-buffer-window
                            target-name
                            (progn (push :action-evaluated phases) nil)
                            (lambda (window value)
                              (list (windowp window)
                                    value
                                    (not (null
                                          (get-buffer-window target-name)))))
                          (push :body phases)
                          (list (eq standard-output (current-buffer))
                                (buffer-name)))))
                   (list result
                         (eq (current-buffer) original)
                         (nreverse phases))))"#
        ),
        Value::list([
            Value::list([
                Value::T,
                Value::list([
                    Value::T,
                    Value::String(SharedText::from_host_str("*sample-current-buffer-window*")),
                ]),
                Value::T,
            ]),
            Value::T,
            Value::list([
                Value::Symbol(":action-evaluated".into()),
                Value::Symbol(":body".into()),
            ]),
        ])
    );
}

#[test]
fn dumped_simple_completion_policies_exist_before_minibuffer_display() {
    let mut interp = Interpreter::new();
    crate::test_support::replace_with_gnu_batch_runtime(&mut interp);
    assert_eq!(
        eval_str_with(
            &mut interp,
            "(list completion-auto-wrap
                   completion-auto-select
                   completion-show-help
                   (not (null
                         (custom-variable-p 'completion-auto-select))))"
        ),
        Value::list([Value::T, Value::Nil, Value::T, Value::T])
    );
}

#[test]
fn evaporating_overlays_die_empty_and_revive_through_move_overlay() {
    let values = eval_str(
        "(with-temp-buffer
           (insert \"alpha\")
           (let ((ov (make-overlay 3 3)))
             (overlay-put ov 'before-string \"{\")
             (list (progn (overlay-put ov 'evaporate t) (overlay-buffer ov))
                   (progn (move-overlay ov 2 4) (overlay-buffer ov))
                   (overlay-get ov 'before-string)
                   (progn (move-overlay ov 3 3) (overlay-buffer ov))
                   (progn (move-overlay ov 1 2) (goto-char 1)
                          (insert \"x\")
                          (list (overlay-start ov) (overlay-end ov))))))",
    )
    .to_vec()
    .unwrap();
    assert!(
        values[0].is_nil(),
        "overlay-put of evaporate on an empty overlay deletes it"
    );
    assert!(!values[1].is_nil(), "move-overlay revives it with a span");
    assert_string_value(values[2], "{");
    assert!(values[3].is_nil(), "moving to an empty span deletes again");
    assert_eq!(
        values[4],
        Value::list([Value::Integer(1), Value::Integer(3)]),
        "a live span survives modification, growing over the insertion"
    );
}

#[test]
fn the_mark_keeps_its_place_across_insertion_at_point() {
    let values = eval_str(
        "(with-temp-buffer
           (insert \"ab\")
           (goto-char 2)
           (set-marker (mark-marker) 2)
           (insert \"XY\")
           (list (marker-position (mark-marker)) (point)))",
    )
    .to_vec()
    .unwrap();
    assert_eq!(
        values[0],
        Value::Integer(2),
        "the mark marker has nil insertion type: text inserted at it goes after it"
    );
    assert_eq!(values[1], Value::Integer(4));
}

#[test]
fn menu_bar_captions_follow_keymap_order_and_final_items() {
    // Redisplay calls subr.el's real keymap-canonicalize, as GNU does.
    let mut interp = gnu_early_lisp_interpreter();
    eval_str_with(
        &mut interp,
        "(progn
           ;; C leaves current_global_map nil (keymap.c syms_of_keymap);
           ;; subr.el installs the real one, so a bare-runtime test must
           ;; bring its own via the use-global-map primitive.
           (use-global-map (make-sparse-keymap))
           (define-key (current-global-map) [menu-bar help-menu] (cons \"Help\" (make-sparse-keymap \"Help\")))
           (define-key (current-global-map) [menu-bar tools] (cons \"Tools\" (make-sparse-keymap \"Tools\")))
           (define-key (current-global-map) [menu-bar file]
             (list 'menu-item \"File\" (make-sparse-keymap \"File\")))
           (define-key (current-global-map) [menu-bar hidden]
             (list 'menu-item \"Hidden\" (make-sparse-keymap) :visible nil))
           (define-key (current-global-map) [menu-bar broken] 'undefined)
           (setq menu-bar-final-items '(help-menu)))",
    );
    let mut env: Env = crate::lisp::types::Env::new();
    let captions =
        crate::lisp::primitives::menu::menu_bar_item_names(&mut interp, &mut env).expect("items");
    assert_eq!(
        captions,
        vec!["File".to_string(), "Tools".to_string(), "Help".to_string()],
        "definition order with final items moved to the end; invisible and undefined dropped"
    );
}

#[test]
fn menu_bar_captions_include_composed_major_mode_maps() {
    let (_permit, mut interp) = upstream_batch_interpreter_with_features(&["org"]);
    eval_str_with(&mut interp, "(org-mode)");
    let mut env = Env::new();
    let expected = [
        "File", "Edit", "Options", "Buffers", "Tools", "Table", "Org", "Text", "Help",
    ];
    assert_eq!(
        crate::lisp::primitives::menu::menu_bar_item_names(&mut interp, &mut env).expect("items"),
        expected,
        "composed Org and text-mode menu prefixes have GNU's visible order"
    );
    eval_str_with(
        &mut interp,
        "(advice-add 'keymap-canonicalize :before (lambda (&rest _) (garbage-collect)))",
    );
    assert_eq!(
        crate::lisp::primitives::menu::menu_bar_item_names(&mut interp, &mut env).expect("items"),
        expected,
        "active maps and collected menu entries survive Lisp canonicalization"
    );
}

#[test]
fn tty_menu_pane_lays_out_margins_hints_and_submenu_markers() {
    // single_keymap_panes walks the keymap through keymap.el's
    // `keymap-canonicalize' (map_keymap_canonical), so the menu needs the
    // loaded Lisp.
    let (_permit, mut interp) = upstream_batch_interpreter_with_features(&[]);
    eval_str_with(
        &mut interp,
        "(progn
           (use-global-map (make-sparse-keymap))
           (define-key (current-global-map) \"\\C-t\" 'transpose-chars)
           (defalias 'demo-noop (function (lambda () (interactive))))
           (defvar demo-submenu (make-sparse-keymap \"More\"))
           (defvar demo-menu (make-sparse-keymap \"Demo\"))
           (define-key demo-menu [more] (list 'menu-item \"More\" demo-submenu))
           (define-key demo-menu [toggle]
             '(menu-item \"Marker\" demo-noop :button (:toggle . t)))
           (define-key demo-menu [sep] '(\"--\"))
           (define-key demo-menu [swap] '(menu-item \"Swap\" transpose-chars)))",
    );
    let mut env: Env = crate::lisp::types::Env::new();
    let menu = eval_str_with(&mut interp, "demo-menu");
    let built =
        crate::lisp::primitives::menu::tty_menu_of_menu(&mut interp, menu, &mut env).expect("menu");
    // One pane, named by the keymap's prompt, whose submenu holds the
    // items (tty_menu_activate's onepane).
    assert_eq!(built.text, vec![b"Demo".to_vec()]);
    let pane = built.submenu[0].as_ref().expect("the pane's items");
    let texts: Vec<String> = pane
        .text
        .iter()
        .map(|text| String::from_utf8_lossy(text).into_owned())
        .collect();
    assert_eq!(
        texts,
        vec!["    Swap    C-t", "--", "[X] Marker", "    More"],
        "the first button lines up the items before it with four blanks \
         and every later item gets them (separators excepted); a key \
         equivalent follows the name padded to the widest name's bytes; \
         a submenu gets \" >\" only on a text terminal's frame"
    );
    assert_eq!(pane.width, 15, "pane width is the widest item");
    assert_eq!(
        pane.panenumber[1], 1,
        "a separator is enabled; only the menu bar drops definition-less items"
    );
}

#[test]
fn menu_bar_menu_at_x_y_maps_columns_to_bar_items() {
    let mut interp = gnu_early_lisp_interpreter();
    eval_str_with(
        &mut interp,
        "(progn
           (use-global-map (make-sparse-keymap))
           (define-key (current-global-map) [menu-bar edit]
             (cons \"Edit\" (make-sparse-keymap \"Edit\")))
           (define-key (current-global-map) [menu-bar file]
             (cons \"File\" (make-sparse-keymap \"File\"))))",
    );
    let query = "(prin1-to-string
        (list (menu-bar-menu-at-x-y 0 0)
              (menu-bar-menu-at-x-y 4 0)
              (menu-bar-menu-at-x-y 5 0)
              (menu-bar-menu-at-x-y 42 0)
              (menu-bar-menu-at-x-y 0 1)))";
    // Before any redisplay computed and placed the frame's menu-bar items
    // there is nothing to find (GNU's batch frame has no items vector,
    // which its menu-bar-menu-at-x-y does not check for).
    assert_string_value(eval_str_with(&mut interp, query), "(nil nil nil nil nil)");
    let mut env = Env::new();
    let frame = interp.selected_frame();
    frame.borrow_mut().menu_bar_lines = 1;
    crate::lisp::primitives::menu::update_menu_bar(&mut interp, frame, true, false, true, &mut env)
        .expect("update_menu_bar");
    crate::lisp::primitives::menu::display_menu_bar_items(&interp, frame);
    assert_string_value(
        eval_str_with(&mut interp, query),
        "(file file edit nil nil)",
        // Each caption owns its columns plus the separating blank
        // (menu.c's menu_bar_menu_at_x_y); anything off the bar row or
        // past the last caption answers nil.
    );
}

#[test]
fn key_binding_resolves_function_keys_and_menu_entries() {
    let mut interp = Interpreter::new();
    let result = eval_str_with(
        &mut interp,
        "(progn
           (use-global-map (make-sparse-keymap))
           (define-key (current-global-map) [f9] 'ignore)
           (define-key (current-global-map) [menu-bar demo]
             (cons \"Demo\" (make-sparse-keymap \"Demo\")))
           (prin1-to-string
            (list (key-binding [f9])
                  (car (key-binding [menu-bar demo])))))",
    );
    // A symbolic event must not round-trip through kbd text (a bare
    // \"f9\" re-reads as the keys f 9), and a (\"Demo\" . KEYMAP) menu
    // entry resolves through get_keyelt to the keymap itself.
    assert_string_value(result, "(ignore keymap)");
}

#[test]
fn where_is_internal_prefers_ascii_and_rejects_menus_under_firstonly() {
    let mut interp = Interpreter::new();
    let result = eval_str_with(
        &mut interp,
        "(progn
           (use-global-map (make-sparse-keymap))
           (defalias 'demo-where-is-command (function (lambda () (interactive))))
           (define-key (current-global-map) [f6] 'demo-where-is-command)
           (define-key (current-global-map) \"\\C-t\" 'demo-where-is-command)
           (define-key (current-global-map) [menu-bar demo]
             (cons \"Demo\" (make-sparse-keymap \"Demo\")))
           (defalias 'demo-menu-only-command (function (lambda () (interactive))))
           (define-key (current-global-map) [menu-bar demo run]
             '(menu-item \"Run\" demo-menu-only-command))
           (prin1-to-string
            (list (key-description (where-is-internal 'demo-where-is-command nil t))
                  (where-is-internal 'demo-menu-only-command nil t)
                  (key-description
                   (car (where-is-internal
                         (lookup-key (current-global-map) [menu-bar demo])))))))",
    );
    // A character sequence (C-t) beats the symbolic f6 no matter the
    // definition order; a non-nil FIRSTONLY rejects menu bindings
    // entirely (keymap.c's nomenus); and a keymap object as DEFINITION
    // finds the key bound to that very keymap when menus are allowed.
    assert_string_value(result, "(\"C-t\" nil \"<menu-bar> <demo>\")");
}

#[test]
fn lookup_key_converts_lucid_event_lists_but_not_event_conses() {
    let mut interp = Interpreter::new();
    let result = eval_str_with(
        &mut interp,
        "(progn
           (use-global-map (make-sparse-keymap))
           (defalias 'demo-lucid-command (function (lambda () (interactive))))
           (define-key (current-global-map) [(control ?t)] 'demo-lucid-command)
           (define-key (current-global-map) [C-down-mouse-3] 'demo-lucid-command)
           (prin1-to-string
            (list (lookup-key (current-global-map) \"\\C-t\")
                  (lookup-key (current-global-map)
                              (vector
                               (list 'C-down-mouse-3
                                     (list nil 'menu-bar (cons 5 0) 0)))))))",
    );
    // keymap.c's lookup converts a Lucid list such as (control ?t)
    // through event-convert-list — its car is a modifier, not an event
    // head — while a genuine composite event still traverses by its
    // EVENT_HEAD symbol.
    assert_string_value(result, "(demo-lucid-command demo-lucid-command)");
}

#[test]
fn echo_renders_event_heads_with_the_dash() {
    let mut interp = Interpreter::new();
    let mut env: Env = crate::lisp::types::Env::new();
    // simple.el's prefix echo, which echo_update consults, describes no
    // prefix command here, and help.el's keystroke hint is off.
    eval_str_with(
        &mut interp,
        "(progn (fset 'internal-echo-keystrokes-prefix '(lambda () nil)) \
                (setq echo-keystrokes-help nil))",
    );
    let click = Value::list([
        Value::Symbol("C-down-mouse-3".into()),
        Value::list([
            Value::Nil,
            Value::Symbol("menu-bar".into()),
            Value::cons(Value::Integer(5), Value::Integer(0)),
            Value::Integer(0),
        ]),
    ]);
    interp.keyboard_input.command_keys = vec![Value::Integer(24), click];
    crate::lisp::primitives::echo_now(&mut interp, &mut env).expect("echo");
    // echo_add_key renders a character by its key description and a
    // composite event by its bare head symbol, space-separated, and
    // echo_dash appends the dash; with `echo-keystrokes-help' nil no
    // help suffix follows.
    let echo = interp.keyboard_input.echo_string.expect("echo string");
    assert_eq!(
        crate::lisp::primitives::string_text(&echo).expect("text"),
        "C-x C-down-mouse-3-"
    );
    assert!(interp.keyboard_input.immediate_echo);
    assert!(interp.keyboard_input.echo_kboard);
    crate::lisp::primitives::cancel_echoing(&mut interp);
    assert!(interp.keyboard_input.echo_string.is_none());
    assert!(!interp.keyboard_input.immediate_echo);
}

#[test]
fn unread_command_events_pop_ahead_of_the_terminal() {
    let mut interp = Interpreter::new();
    eval_str_with(
        &mut interp,
        "(setq unread-command-events (list 97 (cons t 98)))",
    );
    let first = crate::lisp::primitives::take_unread_command_event(&mut interp);
    assert_eq!(first, Some(Value::Integer(97)));
    let second = crate::lisp::primitives::take_unread_command_event(&mut interp);
    assert_eq!(
        second,
        Some(Value::Integer(98)),
        "the (t . EVENT) don't-re-record form unwraps"
    );
    assert_eq!(
        crate::lisp::primitives::take_unread_command_event(&mut interp),
        None
    );
}

#[test]
fn quoted_objects_share_reader_identity_through_mutation_and_gc() {
    // eval.c:Fquote returns its reader-owned argument unchanged. The
    // literal graphs and eval-buffer definitions use the same Lisp as
    // the retained GNU controls, including the alias's error identity.
    let source = include_str!("../../../../tests/fixtures/quote-object-sharing.el");
    assert_eq!(
        eval_str(source).to_string(),
        "((wrong-number-of-arguments quote 2) (wrong-number-of-arguments quote 2) (t changed) (t 19) (t changed) (t t 23) (t t changed) (t 29) (t changed))"
    );
    let renamed = source
        .replace("quote-object", "alternate-reader")
        .replace("quote-buffer", "buffer-reader")
        .replace("'changed", "'replacement")
        .replace("19 first", "73 first")
        .replace("23 (aref", "47 (aref")
        .replace("29 first", "101 first");
    assert_eq!(
        eval_str(&renamed).to_string(),
        "((wrong-number-of-arguments quote 2) (wrong-number-of-arguments quote 2) (t replacement) (t 73) (t replacement) (t t 47) (t t replacement) (t 101) (t replacement))"
    );
}

#[test]
fn cond_reads_each_clause_in_place_and_forward_line_takes_only_integers() {
    // eval.c:Fcond evaluates (car CLAUSE) and then runs the true
    // clause's cdr, read after the test, with Fprogn: a dotted body is no
    // form, and a clause that is no list signals. cmds.c:Fforward_line's
    // CHECK_INTEGER rejects a float, a symbol or a marker. The expected
    // text is GNU 30.2's.
    assert_eq!(
        eval_str(
            r#"(list (cond (t . 7)) (cond ((progn 3) . 7)) (cond (nil . 7) (t 8))
                     (cond (nil) (5))
                     (condition-case err (cond 5) (error err))
                     (let ((clause (list nil 1 2)))
                       (setcar clause
                               (list 'progn (list 'setcdr (list 'quote clause) ''(9)) t))
                       (eval (list 'cond clause) t)))"#,
        )
        .to_string(),
        "(nil nil 8 5 (wrong-type-argument listp 5) 9)"
    );
    assert_eq!(
        eval_str(
            r#"(with-temp-buffer
                 (insert "a\nb\nc")
                 (let ((marker (copy-marker 1)))
                   (list (progn (goto-char 1) (forward-line)) (point)
                         (forward-line 5) (point) (forward-line -5) (point)
                         (condition-case err (forward-line 1.5) (error err))
                         (condition-case err (forward-line 'a) (error err))
                         (condition-case err (forward-line marker) (error (car err)))
                         (forward-line (1+ most-positive-fixnum)) (point))))"#,
        )
        .to_string(),
        "(0 3 3 6 -3 1 (wrong-type-argument integerp 1.5) (wrong-type-argument integerp a) \
         wrong-type-argument 2305843009213693949 6)"
    );
}

#[test]
fn bitwise_operations_on_fixnums_cross_into_bignums_as_gnus_do() {
    // `ash', `logand', `logior', `logxor' and `lognot' compute fixnums as
    // i64s and leave other integers to bignums; the results at the fixnum
    // and i64 boundaries are GNU 30.2's.
    assert_eq!(
        eval_str(
            r#"(list (ash 1 60) (ash 1 61) (ash 1 62) (ash -1 61) (ash -1 62) (ash -1 63)
                     (ash most-positive-fixnum 1) (ash most-negative-fixnum 1) (ash 3 61)
                     (ash 5 -1) (ash -5 -1) (ash 5 -100) (ash -5 -100) (ash 0 100)
                     (ash most-negative-fixnum -61) (ash (1+ most-positive-fixnum) -1)
                     (logand) (logior) (logxor) (logand 12 10 -1) (logior 12 10)
                     (logxor 12 10 6)
                     (logand most-negative-fixnum most-positive-fixnum)
                     (logior most-negative-fixnum most-positive-fixnum)
                     (logxor most-negative-fixnum -1) (lognot most-negative-fixnum)
                     (lognot most-positive-fixnum) (logand (1+ most-positive-fixnum) -1))"#,
        )
        .to_string(),
        "(1152921504606846976 2305843009213693952 4611686018427387904 -2305843009213693952 \
         -4611686018427387904 -9223372036854775808 4611686018427387902 -4611686018427387904 \
         6917529027641081856 2 -3 0 -1 0 -1 1152921504606846976 -1 0 0 8 14 0 0 -1 \
         2305843009213693951 2305843009213693951 -2305843009213693952 2305843009213693952)"
    );
    // data.c's argument checks: the first argument of `logand', `logior'
    // and `logxor' an integer or marker, a later one a number or marker
    // and no float; `lognot', `ash' and `logcount' integers alone.
    assert_eq!(
        eval_str(
            r#"(with-temp-buffer
                 (insert "abcdef")
                 (let ((m (copy-marker 3)))
                   (mapcar (lambda (form)
                             (condition-case err (eval form t) (error (cadr err))))
                           `((logand 1.5 2) (logand 2 1.5) (logand 2 'a) (logand 'a)
                             (logior 1 'a) (logxor 3 2.0) (logand ,m 7) (logior ,m)
                             (lognot 1.0) (lognot ,m) (ash 1 2.0) (ash ,m 1)
                             (logcount ,m) (logcount -7)))))"#,
        )
        .to_string(),
        "(integer-or-marker-p integer-or-marker-p number-or-marker-p integer-or-marker-p \
         number-or-marker-p integer-or-marker-p 3 3 integerp integerp integerp integerp integerp 2)"
    );
}
