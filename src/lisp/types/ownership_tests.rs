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

#[test]
fn nil_and_t_s_cells_outlive_the_editor_that_filled_them() {
    // globals.h's lispsym is the process's, and every collection visits
    // its cells as roots (alloc.c's visit_static_gc_roots): what one
    // editor puts on nil's and t's plists and in t's function cell is
    // there for the next editor of the process, which collects and reads
    // it back, as one GNU process keeps it from one command to the next.
    // The keys are nil and t, the one symbol each that both editors name
    // (their obarrays' other symbols are their own).  The cells are left as
    // they were found.
    fn eval(interp: &mut crate::lisp::eval::Interpreter, source: &str) -> String {
        interp.select_symbol_owner();
        let mut env = Env::new();
        let form = crate::lisp::read_next_load_form(interp, source, &mut 0, &mut env)
            .expect("read")
            .expect("a form");
        let value = interp.eval(&form, &mut env).expect("eval");
        crate::lisp::primitives::call(interp, "prin1-to-string", &[value], &mut Env::new())
            .expect("prin1-to-string")
            .as_string()
            .expect("a string")
    }
    with_runtime(|| {
        let mut first = crate::lisp::eval::Interpreter::new();
        eval(
            &mut first,
            "(progn (setq r445-saved (list (symbol-plist nil) (symbol-plist t) (symbol-function t)))
                    (put nil t (list (make-string 3 ?x) (make-symbol \"r445-u\") 1.5))
                    (put t t (vector (cons 'r445-a \"b\") (make-vector 2 (quote r445-v))))
                    (fset t (list 'lambda '(x) (list '* 'x 3)))
                    (garbage-collect))",
        );
        let saved = eval(&mut first, "r445-saved");
        drop(first);
        crate::lisp::alloc::clobber_stack();
        let mut second = crate::lisp::eval::Interpreter::new();
        let answer = eval(
            &mut second,
            "(progn (garbage-collect) (make-list 1000 (make-string 3 ?y)) (garbage-collect)
                    (list (get nil t) (get t t) (symbol-function t)))",
        );
        eval(
            &mut second,
            "(progn (put nil t nil) (put t t nil) (fset t nil))",
        );
        assert_eq!(
            answer, r#"(("xxx" r445-u 1.5) [(r445-a . "b") [r445-v r445-v]] (lambda (x) (* x 3)))"#,
            "nil's and t's cells before the first editor's drop: {saved}"
        );
    });
}
