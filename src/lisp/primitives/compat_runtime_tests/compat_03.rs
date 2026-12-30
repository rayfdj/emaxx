use super::*;

#[test]
fn string_version_lessp_matches_upstream_cases() {
    let mut interp = Interpreter::new();
    let mut env = crate::lisp::types::Env::new();
    let string_version_lessp = |interp: &mut Interpreter, left: &str, right: &str| {
        call(
            interp,
            "string-version-lessp",
            &[
                Value::String(SharedText::from_host_str(left)),
                Value::String(SharedText::from_host_str(right)),
            ],
            &mut crate::lisp::types::Env::new(),
        )
        .expect("string-version-lessp")
    };

    assert_eq!(
        string_version_lessp(&mut interp, "foo2.png", "foo12.png"),
        Value::T
    );
    assert_eq!(
        string_version_lessp(&mut interp, "foo12.png", "foo2.png"),
        Value::Nil
    );
    assert_eq!(
        string_version_lessp(&mut interp, "foo12.png", "foo20000.png"),
        Value::T
    );
    assert_eq!(
        string_version_lessp(&mut interp, "foo20000.png", "foo12.png"),
        Value::Nil
    );
    assert_eq!(
        string_version_lessp(&mut interp, "foo.png", "foo2.png"),
        Value::T
    );
    assert_eq!(
        string_version_lessp(&mut interp, "foo2.png", "foo.png"),
        Value::Nil
    );
    assert_eq!(
        string_version_lessp(&mut interp, "foo2", "foo1234"),
        Value::T
    );
    assert_eq!(
        string_version_lessp(&mut interp, "foo1234", "foo2"),
        Value::Nil
    );
    assert_eq!(
        string_version_lessp(&mut interp, "foo.png", "foo2"),
        Value::T
    );
    assert_eq!(
        string_version_lessp(&mut interp, "foo1.25.5.png", "foo1.125.5"),
        Value::T
    );
    assert_eq!(string_version_lessp(&mut interp, "2", "1245"), Value::T);
    assert_eq!(string_version_lessp(&mut interp, "1245", "2"), Value::Nil);

    let sorted = call(
        &mut interp,
        "sort",
        &[
            Value::list([
                Value::String(SharedText::from_host_str("foo12.png")),
                Value::String(SharedText::from_host_str("foo2.png")),
                Value::String(SharedText::from_host_str("foo1.png")),
            ]),
            Value::Symbol("string-version-lessp".into()),
        ],
        &mut env,
    )
    .expect("sort by string-version-lessp");
    assert_eq!(
        sorted,
        Value::list([
            Value::String(SharedText::from_host_str("foo1.png")),
            Value::String(SharedText::from_host_str("foo2.png")),
            Value::String(SharedText::from_host_str("foo12.png")),
        ])
    );
}

#[test]
fn func_arity_matches_upstream_core_cases() {
    let mut interp = Interpreter::new();
    let mut env = crate::lisp::types::Env::new();

    assert_eq!(
        call(
            &mut interp,
            "func-arity",
            &[Value::Symbol("car".into())],
            &mut env,
        )
        .expect("func-arity car"),
        Value::cons(Value::Integer(1), Value::Integer(1))
    );
    // `caar' is subr.el Lisp in GNU; the bare runtime honestly leaves it
    // void, so cover the variadic C case with `format' instead.
    assert_eq!(
        call(
            &mut interp,
            "func-arity",
            &[Value::Symbol("format".into())],
            &mut env,
        )
        .expect("func-arity format"),
        Value::cons(Value::Integer(1), Value::Symbol("many".into()))
    );
    assert_eq!(
        call(
            &mut interp,
            "func-arity",
            &[Value::Symbol("format".into())],
            &mut env,
        )
        .expect("func-arity format"),
        Value::cons(Value::Integer(1), Value::Symbol("many".into()))
    );
    assert_eq!(
        call(
            &mut interp,
            "func-arity",
            &[Value::lambda(
                vec!["&rest".into(), "_x".into()],
                Vec::new(),
                Value::Nil,
            )],
            &mut env,
        )
        .expect("func-arity rest lambda"),
        Value::cons(Value::Integer(0), Value::Symbol("many".into()))
    );
    assert_eq!(
        call(
            &mut interp,
            "func-arity",
            &[Value::lambda(
                vec!["_x".into(), "&optional".into(), "y".into()],
                Vec::new(),
                Value::Nil,
            )],
            &mut env,
        )
        .expect("func-arity optional lambda"),
        Value::cons(Value::Integer(1), Value::Integer(2))
    );
    assert_eq!(
        call(
            &mut interp,
            "func-arity",
            &[Value::Symbol("let".into())],
            &mut env,
        )
        .expect("func-arity let"),
        Value::cons(Value::Integer(1), Value::Symbol("unevalled".into()))
    );
}
