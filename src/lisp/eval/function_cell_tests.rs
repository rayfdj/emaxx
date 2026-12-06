use super::*;

#[test]
fn static_roots_trace_the_current_symbol_function_cell_only() {
    // A collection keeps the function the symbol's cell holds and frees
    // the payload it replaced: each is a weak table's key, made in a frame
    // of its own that is cleared before the collection.
    #[inline(never)]
    fn replace(interp: &mut Interpreter, symbol: SymbolName) -> crate::lisp::types::HashTableRef {
        let old = Value::vector([Value::Integer(17)]);
        let current = Value::vector([Value::Integer(43)]);
        interp.set_function_binding(symbol.host_text(), Some(old));
        // GNU's set_symbol_function writes one cell. Exercise that actual
        // cell here, without updating any detached function payload copy.
        interp.globals.set_function(&symbol, Some(current));
        assert_eq!(
            interp.raw_function_binding_symbol(&symbol, &Env::new()),
            Some(current)
        );
        crate::test_support::weak_witness_table(
            interp,
            "function-root-cell-witnesses",
            &[
                (current, Value::symbol("current")),
                (old, Value::symbol("old")),
            ],
        )
    }
    let mut interp = Interpreter::new();
    let symbol = SymbolName::intern_str("function-root-cell-owner");
    let table = replace(&mut interp, symbol);
    crate::lisp::alloc::clobber_stack();
    let kept = crate::test_support::weak_tags_after_collection(&mut interp, &Env::new(), table);
    assert_eq!(
        (
            kept.contains(&Value::symbol("current")),
            kept.contains(&Value::symbol("old"))
        ),
        (true, false),
        "static roots must retain the current function, not its replaced payload"
    );
}

#[test]
fn function_cycle_validation_follows_the_current_symbol_cells() {
    let mut interp = Interpreter::new();
    let first = SymbolName::intern_str("function-cycle-cell-first");
    let second = SymbolName::intern_str("function-cycle-cell-second");
    let third = SymbolName::intern_str("function-cycle-cell-third");
    interp.set_function_binding(first.host_text(), Some(Value::Symbol(second)));
    // A direct cell write has to be visible to the same cycle check that
    // data.c:Ffset performs before installing third -> first.
    interp
        .globals
        .set_function(&second, Some(Value::Symbol(third)));
    let error = interp
        .validate_function_binding_symbol(&third, Value::Symbol(third), &Value::Symbol(first))
        .expect_err("the new definition closes a three-symbol cycle");
    match error.kind() {
        LispErrorKind::SignalValue(data) => assert_eq!(
            data.to_vec().expect("proper condition data"),
            vec![
                Value::symbol("cyclic-function-indirection"),
                Value::Symbol(third)
            ]
        ),
        other => panic!("wrong error: {other:?}"),
    }
}
