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
    // clone starts nil's and t's cells as the template kept them when it
    // was made (`keep_lispsym_cells'), as a load installs a dump's
    // (pdumper.c's RELOC_EMACS_COPY_FROM_DUMP), never as the clone before
    // it left them; what that clone put there is then garbage.
    with_runtime(|| {
        let mut template = crate::lisp::eval::Interpreter::new();
        eval_in(
            &mut template,
            "(progn (put nil t (list 'r445-kept (make-string 2 ?k))) (fset t 'car))",
        );
        template.keep_lispsym_cells();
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
