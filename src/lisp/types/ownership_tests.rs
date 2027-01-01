use super::*;
use crate::lisp::runtime::with_runtime;

#[test]
fn a_symbol_sweep_on_another_host_thread_frees_the_creators_uninterned_symbols() {
    // The heap is the process's: symbols one host entry made and dropped
    // are freed by a collection another OS thread's entry runs, while the
    // creating thread waits, holding no handle.  Each of the creator's
    // symbols is looked for where it was, by the collecting entry while it
    // still holds the runtime: a cell there that is not free and still has
    // the symbol's own name, which no other symbol of this run has, is that
    // symbol, kept; a free cell, or one a later symbol took, is freed.
    const HIDE: usize = 0x5555_5555_5555_5555;
    let base = format!(
        "host-entry-reclamation-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("a time after the epoch")
            .as_nanos()
    );
    let (made_tx, made_rx) = std::sync::mpsc::channel();
    let (collected_tx, collected_rx) = std::sync::mpsc::channel::<()>();
    let creator = std::thread::spawn(move || {
        #[inline(never)]
        fn make(base: &str) -> Vec<(usize, String)> {
            (0..64)
                .map(|id| {
                    let name = format!("{base}-{id}");
                    let symbol = SymbolName::make_symbol(Value::string(&name));
                    // The address hidden from the stack scans.
                    (symbol.identity_ptr() ^ HIDE, name)
                })
                .collect()
        }
        let made = with_runtime(|| {
            let made = make(&base);
            crate::lisp::alloc::clobber_stack();
            made
        });
        made_tx.send(made).expect("creation complete");
        collected_rx.recv().expect("collection complete");
    });
    let made = made_rx.recv().expect("wait for symbol creation");
    let collection = with_runtime(|| {
        let mut interp = crate::lisp::eval::Interpreter::new();
        crate::lisp::primitives::call(&mut interp, "garbage-collect", &[], &mut Env::new())
            .map_err(|error| error.to_string())?;
        // Still this hold: nothing has been allocated since the sweep.
        Ok::<Vec<usize>, String>(
            made.iter()
                .map(|(hidden, name)| (hidden ^ HIDE, name))
                .filter(|(address, name)| {
                    // SAFETY: mem_find reads nothing it does not find in a
                    // block; a live cell's name string lives with it.
                    matches!(
                        unsafe { crate::lisp::alloc::mem_find(*address) },
                        Some(crate::lisp::alloc::Found::Symbol(cell))
                            if cell as usize == *address
                                && unsafe { &*cell }.lisp_name.get().as_string().ok().as_ref()
                                    == Some(name)
                    )
                })
                .map(|(address, _)| address)
                .collect(),
        )
    });
    collected_tx.send(()).expect("notify creator");
    creator.join().expect("creator finishes");
    let kept = collection.expect("collect through the ordinary primitive");
    assert_eq!(made.len(), 64);
    assert!(
        kept.is_empty(),
        "the swept symbols are freed: {} of 64 kept at {kept:#x?}",
        kept.len()
    );
}

#[test]
fn host_symbols_move_with_the_runtime() {
    // The obarray of code that makes no editor is the runtime's: an OS
    // thread without the runtime takes it before it looks a name up, and
    // every holder in turn sees the same symbols.
    use crate::lisp::runtime::held;
    const NAME: &str = "runtime-host-obarray-probe";
    let (made_tx, made_rx) = std::sync::mpsc::channel();
    let (finish_tx, finish_rx) = std::sync::mpsc::channel::<()>();
    let maker = std::thread::spawn(move || {
        assert!(!held());
        let made = SymbolName::intern_str(NAME).identity_ptr();
        assert!(held(), "interning took the runtime");
        made_tx.send(made).expect("announce the symbol");
        finish_rx.recv().expect("wait to finish");
    });
    let made = made_rx.recv().expect("the symbol is made");
    let (found_tx, found_rx) = std::sync::mpsc::channel();
    let finder = std::thread::spawn(move || {
        let found = SymbolName::find(NAME).map(|symbol| symbol.identity_ptr());
        assert!(held(), "the lookup took the runtime");
        found_tx.send(found).expect("announce the lookup");
    });
    assert!(
        found_rx
            .recv_timeout(std::time::Duration::from_millis(200))
            .is_err(),
        "no lookup in the host obarray while another thread holds the runtime"
    );
    finish_tx.send(()).expect("let the maker finish");
    maker.join().expect("the maker exits");
    assert_eq!(
        found_rx
            .recv_timeout(std::time::Duration::from_secs(60))
            .expect("the lookup runs once the maker has exited"),
        Some(made)
    );
    finder.join().expect("the finder exits");
}

fn eval_in(interp: &mut crate::lisp::eval::Interpreter, source: &str) -> Value {
    interp.select_symbol_owner();
    let mut env = Env::new();
    let form = crate::lisp::read_next_load_form(interp, source, &mut 0, &mut env)
        .expect("read")
        .expect("a form");
    interp.eval(&form, &mut env).expect("eval")
}

fn printed(interp: &mut crate::lisp::eval::Interpreter, value: Value) -> String {
    crate::lisp::primitives::call(interp, "prin1-to-string", &[value], &mut Env::new())
        .expect("prin1-to-string")
        .as_string()
        .expect("a string")
}

/// An editor MAKE makes that puts objects naming two symbols of its own
/// on nil's and t's plists and a function in t's cell, and witnesses the
/// symbols in a weak table, which it returns; it is dropped on return,
/// in a frame of its own, so that no word of the caller's names its
/// symbols.
#[inline(never)]
fn first_editor_fills_nil_and_t(make: impl FnOnce() -> crate::lisp::eval::Interpreter) -> Value {
    let mut first = make();
    let answer = eval_in(
        &mut first,
        "(let ((u (make-symbol \"r445-u\")) (a (intern \"r445-a\")))
           (setq r445-witnesses (make-hash-table :test 'eq :weakness 'key))
           (puthash u t r445-witnesses) (puthash a t r445-witnesses)
           (put nil t (list (make-string 3 ?x) u 1.5))
           (put t t (vector (cons a \"b\") (make-vector 2 a)))
           (fset t (list 'lambda '(x) (list '* 'x 3)))
           (garbage-collect)
           (list (hash-table-count r445-witnesses) (get nil t) (get t t) (symbol-function t)))",
    );
    // GNU's answer to the same forms.
    assert_eq!(
        printed(&mut first, answer),
        r#"(2 ("xxx" r445-u 1.5) [(r445-a . "b") [r445-a r445-a]] (lambda (x) (* x 3)))"#,
        "the first editor reads what it put"
    );
    eval_in(&mut first, "r445-witnesses")
}

#[test]
fn an_editor_after_another_finds_nil_and_t_as_a_new_process_does() {
    // globals.h's lispsym is the process's and every collection visits
    // its cells as roots (alloc.c's visit_static_gc_roots).  A process
    // starts them as temacs does (lread.c's init_symbol and
    // init_obarray_once: plist and function nil) or from its image
    // (pdumper's RELOC_EMACS_COPY_FROM_DUMP), never from what an editor
    // before it left: a second editor of a test process reads them as
    // GNU -Q answers in a new process, (nil nil nil nil), and what the
    // first put there is garbage, its symbols freed by the second's
    // collection, as the first's weak table witnesses.
    with_runtime(|| {
        let witnesses = first_editor_fills_nil_and_t(crate::lisp::eval::Interpreter::new);
        crate::lisp::alloc::clobber_stack();
        let mut second = crate::lisp::eval::Interpreter::new();
        second.set_global_binding("r445-witnesses", witnesses);
        let answer = eval_in(
            &mut second,
            "(progn (garbage-collect) (make-list 1000 (make-string 3 ?y)) (garbage-collect)
                    (list (get nil t) (get t t) (symbol-function t) (symbol-function nil)
                          (hash-table-count r445-witnesses)))",
        );
        let answer = printed(&mut second, answer);
        // What the first editor left is not left for the editors after.
        eval_in(
            &mut second,
            "(progn (put nil t nil) (put t t nil) (fset t nil))",
        );
        assert_eq!(
            answer, "(nil nil nil nil 0)",
            "a new process's nil and t, and the first editor's symbols freed"
        );
    });
}

#[test]
fn a_clone_of_the_image_template_finds_nil_and_t_as_the_template_kept_them() {
    // The test harness's image template is the process's image: each
    // clone starts nil's and t's cells with copies of what the
    // template's hold (`deep_clone_image'), as a load installs a dump's
    // (pdumper.c's RELOC_EMACS_COPY_FROM_DUMP), never as the clone before
    // it left them; what that clone put there is then garbage.
    with_runtime(|| {
        let mut template = crate::lisp::eval::Interpreter::new();
        eval_in(
            &mut template,
            "(progn (put nil t (list 'r445-kept (make-string 2 ?k))) (fset t 'car))",
        );
        let witnesses = first_editor_fills_nil_and_t(|| template.deep_clone_image());
        crate::lisp::alloc::clobber_stack();
        let mut second = template.deep_clone_image();
        second.set_global_binding("r445-witnesses", witnesses);
        let answer = eval_in(
            &mut second,
            "(progn (garbage-collect) (make-list 1000 (make-string 3 ?y)) (garbage-collect)
                    (list (get nil t) (get t t) (symbol-function t)
                          (hash-table-count r445-witnesses)))",
        );
        let answer = printed(&mut second, answer);
        drop(second);
        eval_in(
            &mut template,
            "(progn (put nil t nil) (put t t nil) (fset t nil))",
        );
        assert_eq!(
            answer, r#"((r445-kept "kk") nil car 0)"#,
            "the template's nil and t, and the first clone's symbols freed"
        );
    });
}

/// A second editor, made while the caller's lives, that fills nil's and
/// t's plists and t's function with objects of its own, collects while
/// they are there, reads them back and is dropped on return, in a frame
/// of its own.
#[inline(never)]
fn an_editor_beside_fills_nil_and_t_and_is_dropped() {
    let mut beside = crate::lisp::eval::Interpreter::new();
    let answer = eval_in(
        &mut beside,
        "(progn (put nil t (list (make-string 3 ?x) (make-symbol \"r445-u\") 1.5
                                 (vector (make-string 2 ?v) (cons 1 2))))
                (put t t (cons (make-string 4 ?z) (list (make-symbol \"r445-w\"))))
                (fset t (list 'lambda '(x) (list '* 'x 3)))
                (garbage-collect) (make-list 3000 (make-string 3 ?y)) (garbage-collect)
                (list (get nil t) (get t t) (symbol-function t) (funcall t 2)))",
    );
    // GNU's answer to the same forms.
    assert_eq!(
        printed(&mut beside, answer),
        r#"(("xxx" r445-u 1.5 ["vv" (1 . 2)]) ("zzzz" r445-w) (lambda (x) (* x 3)) 6)"#,
        "the editor beside reads what it put"
    );
}

#[test]
fn an_editor_dropped_beside_another_leaves_the_other_s_nil_and_t_as_it_left_them() {
    // Each editor of a process is a process of GNU's: what one puts in
    // nil's and t's cells is its own, and an editor made, filled, run
    // and dropped beside it changes nothing the first reads.  The first
    // editor's objects stay alive while the other's collections run.
    // The answers are GNU's to the same forms, each editor alone.
    with_runtime(|| {
        let mut first = crate::lisp::eval::Interpreter::new();
        let read = "(list (get nil t) (get t t) (symbol-function t)
                          (condition-case err (funcall t 1) (error err)))";
        let before = eval_in(
            &mut first,
            &format!(
                "(progn (put nil t (list (make-string 2 ?a) (make-symbol \"r445-own\")))
                        (put t t (vector 2.5 (make-string 2 ?b)))
                        (fset t (list 'lambda '(x) (list '+ 'x 1)))
                        {read})"
            ),
        );
        let before = printed(&mut first, before);
        assert_eq!(
            before,
            r#"(("aa" r445-own) [2.5 "bb"] (lambda (x) (+ x 1)) 2)"#
        );
        an_editor_beside_fills_nil_and_t_and_is_dropped();
        crate::lisp::alloc::clobber_stack();
        let after = eval_in(
            &mut first,
            &format!(
                "(progn (garbage-collect) (make-list 3000 (make-string 3 ?q)) (garbage-collect)
                        {read})"
            ),
        );
        assert_eq!(
            printed(&mut first, after),
            before,
            "the first editor's nil and t, as it left them"
        );
    });
}

/// A loaded editor, made while the caller's lives, that native-compiles
/// a function into t's cell, calls it and is dropped on return, which
/// closes its native units.
#[inline(never)]
fn a_loaded_editor_beside_puts_native_code_in_t_and_is_dropped() {
    let mut beside = crate::test_support::initialized_upstream_batch_interpreter();
    let answer = eval_in(
        &mut beside,
        "(progn (require 'comp)
           (let ((comp-no-spawn nil) (comp-running-batch-compilation t)
                 (native-comp-jit-compilation nil))
             (fset t (native-compile '(lambda (x) (list 'tf x)))))
           (list (subr-native-elisp-p (symbol-function t)) (funcall t 1)))",
    );
    assert_eq!(printed(&mut beside, answer), "(t (tf 1))");
}

#[test]
fn an_editor_never_calls_the_native_code_an_editor_dropped_beside_it_put_in_t() {
    // An editor's native code is bound to the editor (its thread cell and
    // link table) and its units close when it is dropped; what it put in
    // t's function cell is its own.  An editor that outlives it calls t
    // as it would alone, in a process of its own: GNU's (void-function
    // t).  Where the closed code is reachable the call jumps into it, so
    // the sequence runs in a child process, this test again with the
    // variable set, and a crash is the child's status.
    use std::os::unix::process::ExitStatusExt;
    const CHILD: &str = "EMAXX_TEST_NATIVE_T_BESIDE";
    if std::env::var_os(CHILD).is_some() {
        with_runtime(|| {
            let mut first = crate::lisp::eval::Interpreter::new();
            a_loaded_editor_beside_puts_native_code_in_t_and_is_dropped();
            crate::lisp::alloc::clobber_stack();
            let answer = eval_in(
                &mut first,
                "(list (condition-case err (funcall t 2) (error err)) (symbol-function t))",
            );
            assert_eq!(printed(&mut first, answer), "((void-function t) nil)");
        });
        return;
    }
    let child = std::process::Command::new(std::env::current_exe().expect("test binary"))
        .args([
            concat!(
                module_path!(),
                "::an_editor_never_calls_the_native_code_an_editor_dropped_beside_it_put_in_t"
            )
            .strip_prefix("emaxx::")
            .expect("the crate's module path"),
            "--exact",
            "--test-threads=1",
            "--nocapture",
        ])
        .env(CHILD, "1")
        .output()
        .expect("run the sequence in a child process");
    let stdout = String::from_utf8_lossy(&child.stdout);
    let stderr = String::from_utf8_lossy(&child.stderr);
    assert!(
        child.status.success(),
        "the child: {:?} (signal {:?})\n{stdout}\n{stderr}",
        child.status,
        child.status.signal()
    );
    assert!(
        stdout.contains("test result: ok. 1 passed"),
        "the child ran the sequence\n{stdout}"
    );
}

#[test]
fn an_editor_made_beside_a_loaded_one_leaves_the_loaded_one_s_t_plist() {
    // A loaded editor's t carries what its image gave it (cl--class among
    // them); an editor made while it lives starts its own nil and t as
    // temacs does, and the loaded editor still reads its own: GNU -Q's
    // (built-in-class 8).
    with_runtime(|| {
        let mut first = crate::test_support::initialized_upstream_batch_interpreter();
        let read = "(list (type-of (get t 'cl--class)) (length (symbol-plist t)))";
        let before = eval_in(&mut first, read);
        assert_eq!(printed(&mut first, before), "(built-in-class 8)");
        let second = crate::lisp::eval::Interpreter::new();
        let after = eval_in(&mut first, read);
        let after = printed(&mut first, after);
        drop(second);
        assert_eq!(after, "(built-in-class 8)", "the loaded editor's t");
    });
}

#[test]
fn each_editor_of_a_process_has_its_own_nil_and_t_whole() {
    // Each editor of a process is a process of GNU's, and a lispsym cell
    // is a process's own whole: its plist and function, and what lread.c
    // keeps in it of the obarray, `interned', which Funintern clears in
    // Qt's cell (5141).  One editor puts a property on nil and on t and a
    // function in t and uninterns t; the other, made before that, puts
    // its own.  After a switch each way, with collections in both, each
    // reads what it put, the first's t uninterned and the second's
    // interned in its initial obarray, and the first's symbols, which
    // only nil's and t's cells name, are alive (its weak table counts
    // both).  The answers are GNU's to the same forms, each editor alone
    // in a process.  After the unintern the first editor's forms say
    // `(eq 1 1)' for Qt: a `t' they read would be a new symbol.
    use crate::lisp::alloc::SymbolInterned;
    with_runtime(|| {
        let mut first = crate::lisp::eval::Interpreter::new();
        let mut second = crate::lisp::eval::Interpreter::new();
        let uninterned = eval_in(
            &mut first,
            "(progn (setq r483-w (make-hash-table :test 'eq :weakness 'key))
               (setq r483-n (symbol-name nil))
               (let ((u (make-symbol \"r483-u\")) (f (make-symbol \"r483-f\")))
                 (puthash u 1 r483-w) (puthash f 2 r483-w)
                 (put nil 'r483-p (list u (make-string 2 ?a)))
                 (put t 'r483-q (vector 1.5 f))
                 (fset t (list 'lambda '(x) (list 'list 'x (list 'quote u)))))
               (unintern \"t\" obarray))",
        );
        assert_eq!(printed(&mut first, uninterned), "t");
        assert_eq!(
            SymbolName::t().cell().interned(),
            SymbolInterned::Uninterned
        );
        let answer = eval_in(
            &mut second,
            "(progn (put nil 'r483-p 'second) (fset t 'car) (garbage-collect)
               (make-list 3000 (make-string 3 ?y)) (garbage-collect)
               (list (get nil 'r483-p) (get t 'r483-q) (symbol-function t) (intern-soft \"t\")
                     (funcall t '(5 6))))",
        );
        assert_eq!(printed(&mut second, answer), "(second nil car t 5)");
        assert_eq!(
            SymbolName::t().cell().interned(),
            SymbolInterned::InInitialObarray,
            "the second editor's t is in its initial obarray"
        );
        let answer = eval_in(
            &mut first,
            "(progn (garbage-collect) (make-list 3000 (make-string 3 ?q)) (garbage-collect)
               (list (get nil 'r483-p) (get (eq 1 1) 'r483-q) (symbol-function (eq 1 1))
                     (intern-soft \"t\") (eq r483-n (symbol-name nil)) (symbol-name (eq 1 1))
                     (hash-table-count r483-w) (funcall (eq 1 1) 4)))",
        );
        assert_eq!(
            printed(&mut first, answer),
            r#"((r483-u "aa") [1.5 r483-f] (lambda (x) (list x 'r483-u)) nil t "t" 2 (4 r483-u))"#,
            "the first editor's nil and t, as it left them"
        );
        assert_eq!(
            SymbolName::t().cell().interned(),
            SymbolInterned::Uninterned,
            "the first editor's t is uninterned still"
        );
        let answer = eval_in(
            &mut second,
            "(list (get nil 'r483-p) (get t 'r483-q) (symbol-function t) (intern-soft \"t\")
                   (eq (intern \"t\") t) (symbol-name nil))",
        );
        assert_eq!(
            printed(&mut second, answer),
            r#"(second nil car t t "nil")"#,
            "the second editor's nil and t, as it left them"
        );
        assert_eq!(
            SymbolName::t().cell().interned(),
            SymbolInterned::InInitialObarray
        );
    });
}

#[test]
fn a_bare_scope_inside_an_editor_leaves_the_editor_s_nil_and_t_in_the_cells() {
    // An obarray owner that is no editor's (a public entry's scope before
    // its editor is made) holds no symbol of lispsym and never takes the
    // cells: it is an empty obarray, as GNU's process is before
    // init_obarray_once (emacs.c 1971) or pdumper_load.  Entered and left
    // inside an editor, it leaves in the cells what the editor put there:
    // read through the cells while the scope is entered, and by the
    // editor after, whose answer is GNU's to the same forms.
    with_runtime(|| {
        let mut editor = crate::lisp::eval::Interpreter::new();
        eval_in(
            &mut editor,
            "(progn (put nil 'r483-b (list 1 2)) (fset t 'cdr))",
        );
        let plist = SymbolName::nil().cell().plist.get();
        let function = SymbolName::t().cell().function.get();
        assert!(plist.is_cons(), "the editor's plist of nil");
        assert_eq!(printed(&mut editor, function), "cdr");
        {
            let _scope = symbols::EditorSymbolScope::enter();
            assert!(
                SymbolName::find("nil").is_none() && SymbolName::find("t").is_none(),
                "a bare obarray holds no symbol of lispsym"
            );
            assert!(
                eq(SymbolName::nil().cell().plist.get(), plist),
                "nil's cell holds the editor's plist while the scope is entered"
            );
            assert!(
                eq(SymbolName::t().cell().function.get(), function),
                "t's cell holds the editor's function while the scope is entered"
            );
            assert_eq!(SymbolName::nil().name_text(), "nil");
        }
        let answer = eval_in(
            &mut editor,
            "(list (get nil 'r483-b) (symbol-function t) (eq (intern \"nil\") nil)
                   (symbol-name nil))",
        );
        assert_eq!(printed(&mut editor, answer), r#"((1 2) cdr t "nil")"#);
    });
}

/// The names of the symbols SYMBOL's chain holds after it, by its `next'.
fn chain_after(symbol: SymbolName) -> Vec<String> {
    let mut names = Vec::new();
    let mut next = symbol.cell().next.get();
    while let Some(symbol) = next {
        names.push(symbol.name_text());
        next = symbol.cell().next.get();
    }
    names
}

/// The buckets that hold nil or t, with the obarray's size.
const NIL_AND_T_BUCKETS: &str = "(let ((buckets (internal--obarray-buckets obarray)) rows)
  (while buckets
    (if (or (memq nil (car buckets)) (memq t (car buckets)))
        (setq rows (cons (car buckets) rows)))
    (setq buckets (cdr buckets)))
  (list (length (internal--obarray-buckets obarray)) (nreverse rows)))";

const MAPATOMS_COUNT: &str = "(let ((n 0)) (mapatoms (function (lambda (s) (setq n (1+ n))))) n)";

#[test]
fn an_inactive_editor_s_chain_past_nil_and_t_outlives_another_editor_s_collections() {
    // lread.c's intern_sym and grow_obarray: a symbol's `next' is the
    // rest of its bucket's chain, and once an obarray has grown past
    // 32,768 names nil and t stand before other symbols in theirs (the
    // two names below have nil's and t's buckets of 65,536, as
    // cli_parity's grow_obarray_files_nil_and_t_like_any_symbol shows
    // against GNU).  Those symbols are reached through the cell's `next'
    // alone, which is the editor's content: saved with the cell while
    // another editor has the cells, and marked from the saved cell by
    // that editor's collections.  With `next' left out of the saved
    // contents the first editor finds neither symbol again; with its
    // mark left out the process dies reading one.
    with_runtime(|| {
        let mut first = crate::lisp::eval::Interpreter::new();
        eval_in(
            &mut first,
            "(progn
               (put (intern \"r483-0-12810\") 'k (list 1 (make-string 3 ?a)))
               (put (intern \"r483-1-27397\") 'k (vector 2.5))
               (let ((i 0)) (while (< i 40000) (intern (format \"r483-fill-%d\" i)) (setq i (1+ i))))
               7)",
        );
        let rows = eval_in(&mut first, NIL_AND_T_BUCKETS);
        let rows_before = printed(&mut first, rows);
        let count = eval_in(&mut first, MAPATOMS_COUNT);
        let count_before = printed(&mut first, count);
        let after_nil = chain_after(SymbolName::nil());
        let after_t = chain_after(SymbolName::t());
        assert!(
            after_nil.iter().any(|name| name == "r483-0-12810"),
            "the case: a symbol after nil in its chain, {after_nil:?}"
        );
        assert!(
            after_t.iter().any(|name| name == "r483-1-27397"),
            "the case: a symbol after t in its chain, {after_t:?}"
        );
        let mut second = crate::lisp::eval::Interpreter::new();
        let done = eval_in(
            &mut second,
            "(progn (garbage-collect)
               (let ((i 0)) (while (< i 60000) (make-symbol \"zz\") (make-string 8 ?z) (cons i i) (setq i (1+ i))))
               (garbage-collect)
               (let ((i 0)) (while (< i 60000) (intern (format \"r483-second-%d\" i)) (setq i (1+ i))))
               (garbage-collect)
               (list (intern-soft \"r483-0-12810\") (symbol-name nil)))",
        );
        assert_eq!(printed(&mut second, done), "(nil \"nil\")");
        assert!(
            chain_after(SymbolName::nil())
                .iter()
                .all(|name| name != "r483-0-12810"),
            "the second editor's chain is its own"
        );
        let answer = eval_in(
            &mut first,
            "(progn (garbage-collect)
               (list (get (intern-soft \"r483-0-12810\") 'k) (get (intern-soft \"r483-1-27397\") 'k)
                     (symbol-name nil) (eq (intern \"nil\") nil) (intern-soft \"r483-second-5\")))",
        );
        assert_eq!(
            printed(&mut first, answer),
            r#"((1 "aaa") [2.5] "nil" t nil)"#,
            "the first editor's symbols after nil and t, and their plists"
        );
        assert_eq!(chain_after(SymbolName::nil()), after_nil);
        assert_eq!(chain_after(SymbolName::t()), after_t);
        let rows = eval_in(&mut first, NIL_AND_T_BUCKETS);
        assert_eq!(printed(&mut first, rows), rows_before);
        let count = eval_in(&mut first, MAPATOMS_COUNT);
        assert_eq!(printed(&mut first, count), count_before);
    });
}
