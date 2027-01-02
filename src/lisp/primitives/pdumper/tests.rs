//! D08 controls: an image written from explicit roots reads back as the
//! same object graph (sharing and cycles intact, at different addresses),
//! and the file validation refuses what pdumper_load refuses.

use super::context::{DumpContext, object_key};
use super::image::*;
use super::load::{LoadError, load_image, validate_header};
use super::{RootSource, write_image};
use crate::intervals::{Interval, Intervals};
use crate::lisp::eval::Interpreter;
use crate::lisp::primitives::strings::{make_shared_string_value_with_extended_chars, string_like};
use crate::lisp::types::{Kind, LispErrorKind, SymbolName, Value};
use std::collections::HashMap;

fn dump(interp: &mut Interpreter, roots: Vec<(RootSlot, Value)>) -> Vec<u8> {
    let mut ctx = DumpContext::new(true, interp.main_thread());
    let summary = match write_image(&mut ctx, interp, RootSource::Explicit(roots)) {
        Ok(summary) => summary,
        Err(super::context::DumpError::Unsupported(unsupported)) => {
            ctx.print_paths_to_root(
                interp,
                &mut crate::lisp::types::Env::new(),
                &unsupported.object,
            );
            panic!("unsupported object: {}", unsupported.message)
        }
        Err(super::context::DumpError::Lisp(error)) => panic!("dump failed: {error:?}"),
    };
    assert_eq!(summary.header_bytes, HEADER_LEN as u32);
    ctx.buffer().to_vec()
}

#[test]
fn symbol_constant_state_survives_image_copy_and_restore() {
    use crate::lisp::types::Env;

    fn check(interp: &mut Interpreter, graph: Value) {
        interp.select_symbol_owner();
        let Kind::Vector(slots) = graph.kind() else {
            panic!("constant graph remains a vector")
        };
        let old_keyword = slots.get(0).expect("detached keyword in graph");
        let new_keyword = slots.get(1).expect("replacement keyword in graph");
        let private = slots.get(2).expect("private keyword in graph");
        let old_constant = slots.get(3).expect("detached built-in constant in graph");
        let fresh = slots.get(4).expect("replacement plain symbol in graph");
        let alias = slots.get(5).expect("constant alias in graph");
        let previous = slots.get(6).expect("original constant value in graph");
        assert!(!old_keyword.eq_value(new_keyword));
        assert!(!old_constant.eq_value(fresh));
        let mut env = Env::new();
        let mut call = |name: &str, args: &[Value]| {
            crate::lisp::primitives::call(interp, name, args, &mut env)
        };
        for (symbol, value) in [
            (old_keyword, old_keyword),
            (old_constant, previous),
            (alias, old_keyword),
        ] {
            for read in ["symbol-value", "default-value", "default-toplevel-value"] {
                assert!(
                    call(read, &[symbol])
                        .expect("constant object operation survives image relocation")
                        .eq_value(value),
                    "{read}"
                );
            }
            assert!(
                call("special-variable-p", &[symbol])
                    .expect("constant object operation survives image relocation")
                    .is_truthy()
            );
            for store in ["set", "set-default", "set-default-toplevel-value"] {
                let error = call(store, &[symbol, Value::Integer(47)])
                    .expect_err("the actual constant object rejects stores");
                let LispErrorKind::SignalValue(error) = error.into_kind() else {
                    panic!("setting-constant carries the actual symbol")
                };
                assert_eq!(
                    error
                        .to_vec()
                        .expect("setting-constant condition is a list"),
                    vec![Value::symbol("setting-constant"), symbol],
                );
            }
        }
        assert!(
            call("keywordp", &[old_keyword])
                .expect("constant object operation survives image relocation")
                .is_nil()
        );
        assert!(
            call("keywordp", &[new_keyword])
                .expect("constant object operation survives image relocation")
                .is_truthy()
        );
        assert!(
            call("set", &[new_keyword, new_keyword])
                .expect("constant object operation survives image relocation")
                .eq_value(new_keyword)
        );
        assert!(
            call("indirect-variable", &[alias])
                .expect("constant object operation survives image relocation")
                .eq_value(old_keyword)
        );
        for symbol in [private, fresh] {
            assert!(
                call("default-boundp", &[symbol])
                    .expect("constant object operation survives image relocation")
                    .is_nil()
            );
            assert!(
                call("special-variable-p", &[symbol])
                    .expect("constant object operation survives image relocation")
                    .is_nil()
            );
            call("set-default", &[symbol, Value::Integer(71)])
                .expect("constant object operation survives image relocation");
            assert_eq!(
                call("symbol-value", &[symbol])
                    .expect("constant object operation survives image relocation"),
                Value::Integer(71)
            );
            call("makunbound", &[symbol])
                .expect("constant object operation survives image relocation");
            assert!(
                call("boundp", &[symbol])
                    .expect("constant object operation survives image relocation")
                    .is_nil()
            );
        }
    }

    let mut source = Interpreter::new();
    let form = crate::lisp::reader::Reader::new(
        r#"(let* ((old (intern ":image-constant-λ"))
                  (constant (intern "most-positive-fixnum"))
                  (previous (symbol-value constant))
                  (alias (make-symbol "image-constant-alias")))
             (defvaralias alias old)
             (unintern old)
             (unintern constant)
             (vector old (intern ":image-constant-λ")
                     (make-symbol ":image-constant-λ")
                     constant (intern "most-positive-fixnum") alias previous))"#,
    )
    .read()
    .expect("constant image setup reads")
    .expect("constant image setup form");
    let graph = source
        .eval(&form, &mut Env::new())
        .expect("constant image setup");
    check(&mut source, graph);
    source.set_global_binding("constant-image-root", graph);
    let mut copied = source.deep_clone_image();
    let copied_graph = copied
        .symbol_value("constant-image-root")
        .expect("constant object operation survives image relocation");
    check(&mut copied, copied_graph);

    source.select_symbol_owner();
    let bytes = dump(&mut source, vec![(RootSlot::LoadsInProgress, graph)]);
    let mut restored = Interpreter::for_image();
    let image = load_image(&bytes, &mut restored).expect("constant image loads");
    let loaded_graph = image
        .roots
        .iter()
        .find(|(slot, _)| *slot == RootSlot::LoadsInProgress)
        .map(|(_, value)| *value)
        .expect("constant object operation survives image relocation");
    restored
        .install_image(
            &image,
            crate::lisp::eval::PdumperLoadRecord {
                filename: "symbol-constants.pdmp".into(),
                load_time: std::time::Duration::ZERO,
                dump_size: bytes.len() as u64,
            },
        )
        .expect("constant image installs");
    start_loaded_process(&mut restored);
    check(&mut restored, loaded_graph);
}

#[test]
fn standard_unintern_images_keep_both_same_named_objects() {
    use crate::lisp::types::Env;

    fn check(interp: &mut Interpreter, graph: Value) {
        interp.select_symbol_owner();
        let Kind::Vector(slots) = graph.kind() else {
            panic!("the symbol graph remains a vector")
        };
        let old = slots.get(0).expect("old symbol");
        let new = slots.get(1).expect("new symbol");
        assert!(!old.eq_value(new), "same spelling must not merge objects");
        assert!(old.eq_value(slots.get(2).expect("shared old symbol")));
        assert!(new.eq_value(slots.get(3).expect("shared new symbol")));
        let mut env = Env::new();
        for (symbol, value) in [(old, 17), (new, 43)] {
            assert_eq!(
                crate::lisp::primitives::call(interp, "symbol-value", &[symbol], &mut env)
                    .expect("independent symbol value"),
                Value::Integer(value)
            );
            assert_eq!(
                crate::lisp::primitives::call(interp, "funcall", &[symbol], &mut env)
                    .expect("independent function cell"),
                Value::Integer(value)
            );
            assert!(
                crate::lisp::primitives::call(
                    interp,
                    "get",
                    &[symbol, Value::symbol("owner")],
                    &mut env,
                )
                .expect("self-referential plist")
                .eq_value(symbol)
            );
        }
        assert!(
            crate::lisp::primitives::call(interp, "intern-soft", &[old], &mut env)
                .expect("detached membership")
                .is_nil()
        );
        assert!(
            crate::lisp::primitives::call(interp, "intern-soft", &[new], &mut env)
                .expect("current membership")
                .eq_value(new)
        );
    }

    let mut source = Interpreter::new();
    let form = crate::lisp::reader::Reader::new(
        r#"(let* ((name (concat "symbol-image-" "detached"))
                  (old (intern name)) new)
             (set old 17)
             (fset old '(lambda () 17))
             (setplist old (list 'owner old))
             (unintern old)
             (setq new (intern (copy-sequence name)))
             (set new 43)
             (fset new '(lambda () 43))
             (setplist new (list 'owner new))
             (vector old new old new))"#,
    )
    .read()
    .expect("image setup reads")
    .expect("image setup form");
    let graph = source.eval(&form, &mut Env::new()).expect("image setup");
    check(&mut source, graph);
    source.set_global_binding("membership-image-root", graph);
    let mut clone = source.deep_clone_image();
    let copied = clone
        .symbol_value("membership-image-root")
        .expect("cloned root");
    check(&mut clone, copied);

    source.select_symbol_owner();
    let bytes = dump(&mut source, vec![(RootSlot::LoadsInProgress, graph)]);
    let mut restored = Interpreter::for_image();
    let image = load_image(&bytes, &mut restored).expect("symbol image loads");
    let loaded = image
        .roots
        .iter()
        .find(|(slot, _)| *slot == RootSlot::LoadsInProgress)
        .map(|(_, value)| *value)
        .expect("loaded graph");
    restored
        .install_image(
            &image,
            crate::lisp::eval::PdumperLoadRecord {
                filename: "symbol-membership.pdmp".into(),
                load_time: std::time::Duration::ZERO,
                dump_size: bytes.len() as u64,
            },
        )
        .expect("symbol image installs");
    start_loaded_process(&mut restored);
    check(&mut restored, loaded);
}

#[test]
fn string_images_preserve_empty_roots_distinct_headers_and_restored_mutability() {
    use crate::lisp::types::{Env, StringObjectRef};
    let mut source = Interpreter::new();
    let mut environment = Env::new();
    source.define_special_variable("purify-flag", Value::T);
    let unibyte = Value::StringObject(StringObjectRef::from_unibyte(Vec::new()));
    let multibyte = Value::StringObject(
        StringObjectRef::from_storage(Vec::new(), 0, true).expect("empty multibyte"),
    );
    let ordinary = Value::string("mutable after dump");
    let mut slots = vec![unibyte, multibyte];
    for value in [unibyte, multibyte, ordinary] {
        slots.push(
            crate::lisp::primitives::purecopy_value(&mut source, &value, &mut environment)
                .expect("pure copy"),
        );
    }
    slots.push(slots[4]);
    assert!(!slots[0].eq_value(slots[2]));
    assert!(!slots[1].eq_value(slots[3]));
    let graph = Value::vector(slots);
    source.set_global_binding("string-image-root", graph);
    let cloned = source.deep_clone_image();
    let Kind::Vector(cloned_graph) = cloned
        .symbol_value("string-image-root")
        .expect("cloned graph")
        .kind()
    else {
        panic!("cloned vector")
    };
    for index in 2..=4 {
        let Kind::StringObject(state) = cloned_graph.get(index).expect("cloned pure string").kind()
        else {
            panic!("cloned string")
        };
        assert!(
            state.is_pure(),
            "image cloning preserves read-only allocation state"
        );
    }
    let bytes = dump(&mut source, vec![(RootSlot::LoadsInProgress, graph)]);
    let mut target = Interpreter::for_image();
    let image = load_image(&bytes, &mut target).expect("restore string graph");
    let loaded = image
        .roots
        .iter()
        .find(|(slot, _)| *slot == RootSlot::LoadsInProgress)
        .expect("string graph root")
        .1;
    let Kind::Vector(vector) = loaded.kind() else {
        panic!("string graph vector")
    };
    let restored = vector.slots().collect::<Vec<_>>();
    assert!(restored[0].eq_value(unibyte));
    assert!(restored[1].eq_value(multibyte));
    assert!(!restored[0].eq_value(restored[2]));
    assert!(!restored[1].eq_value(restored[3]));
    assert!(restored[4].eq_value(restored[5]));
    target.set_global_binding("string-image-root", loaded);
    let cloned = target.deep_clone_image();
    let Kind::Vector(cloned_graph) = cloned
        .symbol_value("string-image-root")
        .expect("cloned restored graph")
        .kind()
    else {
        panic!("cloned restored vector")
    };
    assert!(
        !cloned_graph
            .get(0)
            .expect("empty root")
            .eq_value(cloned_graph.get(2).expect("distinct empty"))
    );
    assert!(
        !cloned_graph
            .get(1)
            .expect("multibyte empty root")
            .eq_value(cloned_graph.get(3).expect("distinct multibyte empty"))
    );
    for &value in &restored {
        let Kind::StringObject(state) = value.kind() else {
            panic!("restored string")
        };
        // GNU's dumped headers are outside PURE_P's active pure space.
        assert!(!state.is_pure());
    }
    crate::lisp::primitives::call(
        &mut target,
        "aset",
        &[restored[4], Value::Integer(0), Value::Integer(90)],
        &mut Env::new(),
    )
    .expect("write restored formerly-pure string");
    assert_eq!(
        restored[5].as_string().expect("shared restored bytes"),
        "Zutable after dump"
    );
}

#[test]
fn captured_menu_case_table_is_an_independent_image_root() {
    use crate::lisp::primitives::restore_unicode_menu_case_table;
    let mut source = Interpreter::new();
    // This anonymous table is deliberately absent from the Unicode property
    // alist: GNU's captured static root must survive that registry changing.
    let table = source.make_char_table(None, Value::Nil);
    let Kind::CharTable(original) = table.kind() else {
        panic!("char table")
    };
    original.set(81, Value::Integer(122));
    restore_unicode_menu_case_table(&mut source, table).expect("install captured table");
    let roots = source.dump_root_groups();
    assert!(
        roots.iter().any(|(slot, value)| {
            *slot == RootSlot::UnicodeMenuCaseTable && value.eq_value(table)
        })
    );
    let bytes = dump(&mut source, roots);
    restore_unicode_menu_case_table(&mut source, Value::Nil).expect("clear before load");
    let mut target = Interpreter::for_image();
    assert!(target.unicode_menu_case_table.is_nil());
    let image = load_image(&bytes, &mut target).expect("restore captured table");
    let loaded = image
        .roots
        .iter()
        .find(|(slot, _)| *slot == RootSlot::UnicodeMenuCaseTable)
        .expect("table root is present")
        .1;
    assert!(target.unicode_menu_case_table.eq_value(loaded));
    assert!(
        !loaded.eq_value(table),
        "the loaded table has its own allocation"
    );
    let Kind::CharTable(restored) = loaded.kind() else {
        panic!("restored char table")
    };
    assert_eq!(restored.get(81), Value::Integer(122));
}

#[test]
fn captured_menu_case_table_belongs_to_its_editor_and_image() {
    use crate::lisp::primitives::restore_unicode_menu_case_table;
    let mut source = Interpreter::new();
    let table = source.make_char_table(None, Value::Nil);
    let Kind::CharTable(original) = table.kind() else {
        panic!("char table")
    };
    original.set(81, Value::Integer(122));
    restore_unicode_menu_case_table(&mut source, table).expect("capture source table");
    let second = Interpreter::new();
    assert!(second.unicode_menu_case_table.is_nil());
    assert!(source.unicode_menu_case_table.eq_value(table));
    let image = source.deep_clone_image();
    let Kind::CharTable(copied) = image.unicode_menu_case_table.kind() else {
        panic!("copied char table")
    };
    assert!(!Value::CharTable(copied).eq_value(table));
    assert_eq!(copied.get(81), Value::Integer(122));
    original.set(81, Value::Integer(97));
    assert_eq!(copied.get(81), Value::Integer(122));
    assert!(second.unicode_menu_case_table.is_nil());
}

#[test]
fn text_conversion_buffer_fields_preserve_flags_sharing_and_cycles_in_images() {
    fn check(first: Value, second: Value, original_graph: Value) {
        let Kind::Buffer(first_buffer) = first.kind() else {
            panic!("first buffer")
        };
        let Kind::Buffer(second_buffer) = second.kind() else {
            panic!("second buffer")
        };
        let first_state = first_buffer.borrow();
        let second_state = second_buffer.borrow();
        assert!(!first_state.text_conversion_style_is_local);
        assert!(second_state.text_conversion_style_is_local);
        let graph = first_state.text_conversion_style;
        assert_eq!(graph.word(), second_state.text_conversion_style.word());
        assert_ne!(graph.word(), original_graph.word());
        let Kind::Vector(slots) = graph.kind() else {
            panic!("shared graph")
        };
        assert_eq!(slots.get(0).expect("buffer cycle").word(), first.word());
        assert_eq!(
            slots.get(1).expect("payload"),
            Value::list([Value::Integer(353)])
        );
    }

    let mut source = Interpreter::new();
    let (first_id, _) = source.create_buffer("style-no-local-277");
    let (second_id, _) = source.create_buffer("style-local-281");
    let first = source.buffer_value(first_id).expect("first buffer");
    let second = source.buffer_value(second_id).expect("second buffer");
    let graph = Value::vector([first, Value::list([Value::Integer(353)])]);
    source
        .get_buffer_by_id_mut(first_id)
        .expect("C store")
        .text_conversion_style = graph;
    source.set_buffer_local_value_key(second_id, cached_symbol!("text-conversion-style"), graph);
    for id in [first_id, second_id] {
        assert!(
            source
                .buffer_local_cells(id)
                .iter()
                .all(|(name, _)| !name.is_interned_as("text-conversion-style")),
            "the native field has no duplicate local payload; unrelated locals remain"
        );
    }
    let clone = source.deep_clone_image();
    check(
        clone.buffer_value(first_id).expect("cloned first"),
        clone.buffer_value(second_id).expect("cloned second"),
        graph,
    );

    let bytes = dump(
        &mut source,
        vec![(RootSlot::LoadsInProgress, Value::vector([first, second]))],
    );
    let mut target = Interpreter::for_image();
    let image = load_image(&bytes, &mut target).expect("restore native buffer fields");
    let restored = image
        .roots
        .iter()
        .find(|(slot, _)| *slot == RootSlot::LoadsInProgress)
        .expect("buffer roots")
        .1;
    let Kind::Vector(slots) = restored.kind() else {
        panic!("root vector")
    };
    check(
        slots.get(0).expect("restored first"),
        slots.get(1).expect("restored second"),
        graph,
    );
}

#[test]
fn positioned_symbols_are_rejected_as_in_gnu_dump_vectorlike() {
    let interpreter = Interpreter::new();
    let object = Value::positioned_symbol(Value::symbol("undumpable-position"), Value::Integer(19));
    let mut context = DumpContext::new(true, interpreter.main_thread());
    let result = write_image(
        &mut context,
        &interpreter,
        RootSource::Explicit(vec![(
            RootSlot::LoadsInProgress,
            Value::vector([object, object]),
        )]),
    );
    match result {
        Err(super::context::DumpError::Unsupported(error)) => {
            assert_eq!(error.object.word(), object.word());
            assert_eq!(error.message, "pseudovector type 6");
        }
        Err(super::context::DumpError::Lisp(error)) => panic!("unrelated dump error: {error}"),
        Ok(_) => panic!("GNU rejects a reachable PVEC_SYMBOL_WITH_POS"),
    }
}

#[test]
fn a_window_configuration_is_rejected_as_in_gnu_dump_vectorlike() {
    // pdumper.c's dump_vectorlike has no arm that dumps a
    // PVEC_WINDOW_CONFIGURATION, lisp.h's pvec_type 17: it ends in
    // error_unsupported_dump_object with the type's number.  GNU 30.2, a
    // batch session that dumps with one in a variable: `(error
    // "unsupported object type in dump: pseudovector type 17")'.
    let mut interpreter = Interpreter::new();
    let object = lisp_step(&mut interpreter, "(current-window-configuration)");
    let mut context = DumpContext::new(true, interpreter.main_thread());
    let result = write_image(
        &mut context,
        &interpreter,
        RootSource::Explicit(vec![(
            RootSlot::LoadsInProgress,
            Value::vector([object, object]),
        )]),
    );
    match result {
        Err(super::context::DumpError::Unsupported(error)) => {
            assert_eq!(error.object.word(), object.word());
            assert_eq!(error.message, "pseudovector type 17");
        }
        Err(super::context::DumpError::Lisp(error)) => panic!("unrelated dump error: {error}"),
        Ok(_) => panic!("GNU rejects a reachable PVEC_WINDOW_CONFIGURATION"),
    }
}

#[test]
fn thread_objects_but_the_main_thread_are_rejected_as_in_dump_vectorlike() {
    // pdumper.c's dump_vectorlike has no arm that dumps a PVEC_MUTEX (23)
    // or a PVEC_CONDVAR (24), and its PVEC_THREAD (22) arm keeps the main
    // thread alone (DUMP_OBJECT_IS_RUNTIME_MAGIC, the loading process's
    // own); anything else ends in error_unsupported_dump_object with the
    // type's number.  GNU 30.2, a batch session that dumps with one in a
    // variable: `(error "unsupported object type in dump: pseudovector
    // type 23")', 24 and, for a thread that ran, 22.
    let mut interpreter = Interpreter::new();
    for (source, message) in [
        ("(make-mutex \"zz-m\")", "pseudovector type 23"),
        (
            "(make-condition-variable (make-mutex \"zz-cm\") \"zz-cv\")",
            "pseudovector type 24",
        ),
        (
            "(let ((th (make-thread 'current-thread \"zz-th\"))) (thread-join th) th)",
            "pseudovector type 22",
        ),
    ] {
        let object = lisp_step(&mut interpreter, source);
        let mut context = DumpContext::new(true, interpreter.main_thread());
        let result = write_image(
            &mut context,
            &interpreter,
            RootSource::Explicit(vec![(
                RootSlot::LoadsInProgress,
                Value::vector([object, object]),
            )]),
        );
        match result {
            Err(super::context::DumpError::Unsupported(error)) => {
                assert_eq!(error.object.word(), object.word());
                assert_eq!(error.message, message);
            }
            Err(super::context::DumpError::Lisp(error)) => panic!("unrelated dump error: {error}"),
            Ok(_) => panic!("GNU rejects a reachable {source}"),
        }
    }
    // The main thread is kept: it loads as the loading process's own.
    let main = lisp_step(&mut interpreter, "main-thread");
    let bytes = dump(
        &mut interpreter,
        vec![(RootSlot::LoadsInProgress, Value::vector([main]))],
    );
    let mut target = Interpreter::for_image();
    let image = load_image(&bytes, &mut target).expect("load the main thread");
    let loaded = image
        .roots
        .iter()
        .find(|(slot, _)| *slot == RootSlot::LoadsInProgress)
        .map(|(_, value)| *value)
        .expect("root");
    let Kind::Vector(slots) = loaded.kind() else {
        panic!("root vector")
    };
    // The process's own main thread, which `main-thread' names once its
    // image is in (a process made for an image binds no variable).
    let own = target.main_thread().value();
    assert_eq!(slots.get(0).expect("the thread").word(), own.word());
    assert_ne!(own.word(), main.word());
}

#[test]
fn module_user_pointers_and_functions_are_rejected_as_in_dump_vectorlike() {
    // pdumper.c's dump_vectorlike has no arm that dumps a PVEC_USER_PTR
    // (8) or a PVEC_MODULE_FUNCTION (25): either ends in
    // error_unsupported_dump_object with the type's number.  GNU 30.2, a
    // batch session that loads a module and dumps: `(error "unsupported
    // object type in dump: pseudovector type 25")' (the module's
    // functions, which its symbols hold, are met first).
    let fixture = crate::test_support::ModuleFixture::build();
    let mut interpreter = Interpreter::new();
    // The bare interpreter's purify-flag is t, under which defalias
    // purecopies the module's functions, which signals, as GNU's does.
    lisp_step(
        &mut interpreter,
        &format!("(let ((purify-flag nil)) {})", fixture.load_form()),
    );
    for (source, message) in [
        ("(r9-user-ptr 9)", "pseudovector type 8"),
        ("(r9-function 9)", "pseudovector type 25"),
    ] {
        let object = lisp_step(&mut interpreter, source);
        let mut context = DumpContext::new(true, interpreter.main_thread());
        let result = write_image(
            &mut context,
            &interpreter,
            RootSource::Explicit(vec![(
                RootSlot::LoadsInProgress,
                Value::vector([object, object]),
            )]),
        );
        match result {
            Err(super::context::DumpError::Unsupported(error)) => {
                assert_eq!(error.object.word(), object.word());
                assert_eq!(error.message, message);
            }
            Err(super::context::DumpError::Lisp(error)) => panic!("unrelated dump error: {error}"),
            Ok(_) => panic!("GNU rejects a reachable {source}"),
        }
    }
    fixture.remove();
}

#[test]
fn a_font_spec_is_dumped_and_sqlite_and_treesit_objects_refused_as_in_dump_vectorlike() {
    // pdumper.c's dump_vectorlike dumps a PVEC_FONT that is a font-spec or
    // a font-entity as dump_vectorlike_generic does, its Lisp words, and
    // refuses a PVEC_TS_PARSER (27), PVEC_TS_NODE (28),
    // PVEC_TS_COMPILED_QUERY (29) and PVEC_SQLITE (30) with
    // error_unsupported_dump_object.  GNU 30.2, a batch session that dumps
    // with one in a variable: the font-spec, loaded, is a font-spec of
    // family `r9b', size 12 and weight `bold', `equal' to one made anew;
    // a database and a set say "unsupported object type in dump:
    // pseudovector type 30", a parser 27, a node 28 and a compiled query
    // 29.
    let mut source = Interpreter::new();
    source.register_treesit_language_for_test("json", tree_sitter_json::LANGUAGE.into());
    let font = lisp_step(
        &mut source,
        "(font-spec :family \"r9b\" :size 12 :weight 'bold)",
    );
    let (mut target, _, loaded) =
        load_graph_image(&mut source, "zz-fonts", Value::vector([font, font]));
    let Kind::Vector(slots) = loaded.kind() else {
        panic!("root vector")
    };
    let restored = slots.slots().collect::<Vec<_>>();
    assert_eq!(restored.len(), 2);
    assert_eq!(restored[0], restored[1], "one object for one font-spec");
    assert_ne!(restored[0].word(), font.word());
    target.set_global_binding("r9b-font", restored[0]);
    let answers = lisp_step(
        &mut target,
        "(list (fontp r9b-font 'font-spec) (type-of r9b-font) (font-get r9b-font :family) \
           (font-get r9b-font :size) (font-get r9b-font :weight) \
           (equal r9b-font (font-spec :family \"r9b\" :size 12 :weight 'bold)))",
    );
    assert_eq!(answers.to_string(), "(t font-spec r9b 12 bold t)");
    let parser = "(save-current-buffer \
                    (set-buffer (get-buffer-create \"r9b\")) \
                    (insert \"[1]\") \
                    (treesit-parser-create 'json nil t))";
    for (object, message) in [
        ("(sqlite-open)".to_string(), "pseudovector type 30"),
        (
            "(sqlite-select (sqlite-open) \"select 1\" nil 'set)".to_string(),
            "pseudovector type 30",
        ),
        (parser.to_string(), "pseudovector type 27"),
        (
            format!("(treesit-parser-root-node {parser})"),
            "pseudovector type 28",
        ),
        (
            "(treesit-query-compile 'json \"(number) @n\")".to_string(),
            "pseudovector type 29",
        ),
    ] {
        let value = lisp_step(&mut source, &object);
        let mut context = DumpContext::new(true, source.main_thread());
        let result = write_image(
            &mut context,
            &source,
            RootSource::Explicit(vec![(
                RootSlot::LoadsInProgress,
                Value::vector([value, value]),
            )]),
        );
        match result {
            Err(super::context::DumpError::Unsupported(error)) => {
                assert_eq!(error.object.word(), value.word());
                assert_eq!(error.message, message, "{object}");
            }
            Err(super::context::DumpError::Lisp(error)) => panic!("unrelated dump error: {error}"),
            Ok(_) => panic!("GNU rejects a reachable {object}"),
        }
    }
}

#[test]
fn a_process_is_dumped_nilled_as_dump_vectorlike_does() {
    // pdumper.c's dump_vectorlike writes a PVEC_PROCESS with
    // dump_nilled_pseudovec: its header, every Lisp field nil and the C
    // part zero.  A process a variable of the dumping session held loads
    // as one object, on no Vprocess_alist (init_process_emacs empties
    // it), whose readers answer from nil fields: GNU 30.2, a batch
    // session that dumps with a pipe process in a variable and loads the
    // image, answers `(t process nil nil nil nil nil nil nil nil nil nil
    // nil nil nil 0 t)' below (and crashes printing it: print_string of
    // its nil name).
    let mut source = Interpreter::new();
    let process = lisp_step(
        &mut source,
        "(make-pipe-process :name \"r7b-dumped\" :noquery t)",
    );
    let (mut target, _, loaded) = load_graph_image(
        &mut source,
        "zz-processes",
        Value::vector([process, process]),
    );
    let Kind::Vector(slots) = loaded.kind() else {
        panic!("root vector")
    };
    let restored = slots.slots().collect::<Vec<_>>();
    assert_eq!(restored.len(), 2);
    assert_eq!(restored[0], restored[1], "one object for one process");
    assert_ne!(restored[0].word(), process.word());
    target.set_global_binding("r7b-proc", restored[0]);
    let answers = lisp_step(
        &mut target,
        "(list (processp r7b-proc) (type-of r7b-proc) (process-name r7b-proc) \
           (process-status r7b-proc) (process-id r7b-proc) (process-buffer r7b-proc) \
           (process-command r7b-proc) (process-filter r7b-proc) \
           (process-sentinel r7b-proc) (process-plist r7b-proc) (process-type r7b-proc) \
           (memq (process-status r7b-proc) '(run open listen connect stop)) \
           (memq r7b-proc (process-list)) (process-contact r7b-proc) \
           (process-mark r7b-proc) (process-tty-name r7b-proc) \
           (process-exit-status r7b-proc) (process-query-on-exit-flag r7b-proc))",
    );
    let printed = crate::lisp::native_comp::call_c_primitive(
        &mut target,
        &mut crate::lisp::types::Env::new(),
        "prin1-to-string",
        &[answers],
    )
    .expect("print the answers");
    assert_eq!(
        string_like(&printed).expect("a string").text,
        "(t process nil nil nil nil nil nil nil nil nil nil nil nil nil nil 0 t)"
    );
}

/// Structural equality with identity correspondence: every object of A
/// maps to exactly one object of B, so sharing and cycles are preserved.
fn graph_matches(
    a: &Value,
    b: &Value,
    seen: &mut HashMap<super::context::ObjectKey, super::context::ObjectKey>,
) -> Result<(), String> {
    match (object_key(a), object_key(b)) {
        (Some(key_a), Some(key_b)) => {
            if let Some(mapped) = seen.get(&key_a) {
                return if *mapped == key_b {
                    Ok(())
                } else {
                    Err(format!("{a:?} maps to two objects"))
                };
            }
            if seen.values().any(|mapped| *mapped == key_b) {
                return Err(format!("{b:?} is the image of two objects"));
            }
            seen.insert(key_a, key_b);
        }
        (None, None) => {}
        _ => return Err(format!("identity class differs: {a:?} vs {b:?}")),
    }
    match (a.kind(), b.kind()) {
        (Kind::Nil, Kind::Nil) | (Kind::T, Kind::T) | (Kind::Unbound, Kind::Unbound) => Ok(()),
        (Kind::Integer(x), Kind::Integer(y)) if x == y => Ok(()),
        (Kind::BigInteger(x), Kind::BigInteger(y)) if *x == *y => Ok(()),
        (Kind::Float(x), Kind::Float(y)) if x.to_bits() == y.to_bits() => Ok(()),
        (Kind::StringObject(_), Kind::StringObject(_)) => {
            let x = string_like(a).expect("a string");
            let y = string_like(b).expect("a string");
            if x.text != y.text
                || x.multibyte != y.multibyte
                || x.extended_chars != y.extended_chars
            {
                return Err(format!("string differs: {x:?} vs {y:?}"));
            }
            match (&x.props, &y.props) {
                (None, None) => {}
                (Some(x_intervals), Some(y_intervals)) => {
                    let spans = |intervals: &Intervals| -> Vec<(usize, usize)> {
                        intervals
                            .iter()
                            .map(|(start, end, _)| (start, end))
                            .collect()
                    };
                    if spans(x_intervals) != spans(y_intervals) {
                        return Err(format!("intervals differ: {:?} vs {:?}", x.props, y.props));
                    }
                    for (plist_x, plist_y) in x_intervals.plists().zip(y_intervals.plists()) {
                        graph_matches(&plist_x, &plist_y, seen)?;
                    }
                }
                _ => return Err(format!("intervals differ: {:?} vs {:?}", x.props, y.props)),
            }
            Ok(())
        }
        (Kind::Symbol(x), Kind::Symbol(y)) => {
            let name = |symbol: &SymbolName| string_like(&symbol.lisp_name()).map(|s| s.text);
            if name(&x) != name(&y) {
                return Err(format!("symbol differs: {x:?} vs {y:?}"));
            }
            if x.cell().is_uninterned() != y.cell().is_uninterned() {
                return Err(format!("internedness differs: {x:?} vs {y:?}"));
            }
            Ok(())
        }
        (Kind::BuiltinFunc(x), Kind::BuiltinFunc(y)) if x.as_str() == y.as_str() => Ok(()),
        // Identity-bearing kinds compared by the tests through the
        // interpreters that own them.
        (Kind::Closure(left), Kind::Closure(right)) => {
            if left.public_len() != right.public_len() {
                return Err("closure length differs".into());
            }
            for (left, right) in left.slots().zip(right.slots()) {
                graph_matches(&left, &right, seen)?;
            }
            Ok(())
        }
        (Kind::LispRecord(left), Kind::LispRecord(right)) => {
            if left.len() != right.len() {
                return Err("record length differs".into());
            }
            for (left, right) in left.slots().zip(right.slots()) {
                graph_matches(&left, &right, seen)?;
            }
            Ok(())
        }
        (Kind::BoolVector(left), Kind::BoolVector(right)) => {
            if left.bits().ne(right.bits()) {
                return Err("bool vector differs".into());
            }
            Ok(())
        }
        (Kind::CharTable(_), Kind::CharTable(_)) | (Kind::Thread(_), Kind::Thread(_)) => Ok(()),
        (Kind::Cons(_), Kind::Cons(_)) => {
            graph_matches(&a.car().expect("car"), &b.car().expect("car"), seen)?;
            graph_matches(&a.cdr().expect("cdr"), &b.cdr().expect("cdr"), seen)
        }
        (Kind::Vector(x), Kind::Vector(y)) => {
            let x = x.slots().collect::<Vec<_>>();
            let y = y.slots().collect::<Vec<_>>();
            if x.len() != y.len() {
                return Err("vector length differs".into());
            }
            for (slot_x, slot_y) in x.iter().zip(&y) {
                graph_matches(slot_x, slot_y, seen)?;
            }
            Ok(())
        }
        _ => Err(format!("value differs: {a:?} vs {b:?}")),
    }
}

#[test]
fn image_round_trips_sharing_cycles_and_every_supported_object_kind() {
    let mut interp = Interpreter::new();
    // A shared sublist, a self-referential cons, a vector holding the
    // list twice, immutable and mutable strings (multibyte, unibyte with
    // raw bytes, text properties, an out-of-Unicode character), floats
    // that are one object and two equal objects, a bignum, a wide
    // integer, fixnums at both fixnum bounds, nil, t, the unbound marker,
    // an interned and an uninterned symbol, and a built-in function.
    let shared = Value::list([Value::Integer(1), Value::Integer(2)]);
    let cycle = Value::cons(Value::symbol("loop"), Value::Nil);
    cycle.set_cdr(cycle).expect("setcdr");
    let float = Value::float(2.5);
    let props = Some(Intervals::from_items(
        vec![
            Interval {
                start: 0,
                plist: Value::Nil,
            },
            Interval {
                start: 1,
                plist: Value::list([
                    Value::symbol("face"),
                    Value::symbol("bold"),
                    Value::symbol("shared"),
                    shared,
                ]),
            },
            Interval {
                start: 3,
                plist: Value::Nil,
            },
        ],
        5,
    ));
    let propertized =
        make_shared_string_value_with_extended_chars("héllo".into(), props, true, Vec::new());
    let extended = make_shared_string_value_with_extended_chars(
        format!("a{}b", crate::lisp::json::INVALID_UNICODE_SENTINEL),
        None,
        true,
        vec![(1, 0x20_0000)],
    );
    let unibyte = make_shared_string_value_with_extended_chars(
        format!(
            "raw{}{}",
            crate::lisp::primitives::case::raw_byte_regex_char(0xC3),
            crate::lisp::primitives::case::raw_byte_regex_char(0xA9)
        ),
        None,
        false,
        Vec::new(),
    );
    let multibyte_raw = make_shared_string_value_with_extended_chars(
        format!(
            "x{}",
            crate::lisp::primitives::case::raw_byte_regex_char(0x80)
        ),
        None,
        true,
        Vec::new(),
    );
    let uninterned = Value::Symbol(SymbolName::make_symbol(Value::string("gensym")));
    let bignum = Value::big_integer(
        "123456789012345678901234567890123456789"
            .parse::<num_bigint::BigInt>()
            .expect("a bignum literal"),
    );
    let negative_bignum = Value::big_integer(
        "-987654321098765432109876543210"
            .parse::<num_bigint::BigInt>()
            .expect("a bignum literal"),
    );
    let graph = Value::vector([
        shared,
        shared,
        cycle,
        Value::string("plain ascii"),
        Value::string("ünïcödé"),
        propertized,
        extended,
        unibyte,
        multibyte_raw,
        float,
        float,
        Value::float(2.5),
        bignum,
        negative_bignum,
        Value::Integer(MOST_POSITIVE_FIXNUM + 1),
        Value::Integer(i64::MIN),
        Value::Integer(MOST_POSITIVE_FIXNUM),
        Value::Integer(MOST_NEGATIVE_FIXNUM),
        Value::Integer(0),
        Value::Integer(-7),
        Value::Nil,
        Value::T,
        Value::Unbound,
        Value::symbol("car"),
        uninterned,
        uninterned,
        Value::BuiltinFunc("car".into()),
        Value::BuiltinFunc("car".into()),
        Value::string(""),
        Value::vector([]),
    ]);
    let roots = vec![
        (RootSlot::LoadsInProgress, graph),
        (RootSlot::LocalTimeZoneRule, Value::Integer(42)),
        (RootSlot::FrameAndBufferState, Value::T),
        (RootSlot::CurrentGlobalMap, Value::Unbound),
        (RootSlot::LastThreadError, Value::BuiltinFunc("cdr".into())),
    ];
    let bytes = dump(&mut interp, roots);

    let mut target = Interpreter::for_image();
    let image = load_image(&bytes, &mut target).unwrap_or_else(|error| panic!("load: {error:?}"));
    assert_eq!(image.header.magic, DUMP_MAGIC);
    assert_eq!(image.header.cold_start % (64 * 1024), 0);
    assert!(image.header.discardable_start <= image.header.cold_start);
    let root = |slot: RootSlot| {
        image
            .roots
            .iter()
            .find(|(candidate, _)| *candidate == slot)
            .map(|(_, value)| *value)
            .unwrap_or_else(|| panic!("root {slot:?} missing"))
    };
    assert_eq!(root(RootSlot::LocalTimeZoneRule), Value::Integer(42));
    assert_eq!(root(RootSlot::FrameAndBufferState), Value::T);
    assert_eq!(root(RootSlot::CurrentGlobalMap), Value::Unbound);
    assert!(
        matches!(root(RootSlot::LastThreadError).kind(), Kind::BuiltinFunc(name) if name == "cdr")
    );
    let loaded = root(RootSlot::LoadsInProgress);
    let mut seen = HashMap::new();
    graph_matches(&graph, &loaded, &mut seen).unwrap_or_else(|error| panic!("{error}"));
    // The loaded graph is a different allocation.
    assert_ne!(object_key(&graph), object_key(&loaded));

    // The uninterned symbol is mapped where the image holds it, as
    // pdumper.c's dump_symbol writes any heap symbol, its header's
    // `interned' copied: no record of it, and the graph's two references
    // come back as one cell of the image, uninterned.
    let gensyms = image
        .symbols
        .iter()
        .filter(|symbol| {
            symbol
                .symbol
                .with_name_str(|name| name.starts_with("gensym"))
        })
        .count();
    assert_eq!(gensyms, 0);
    // `car' is a symbol only the dumping process makes (lread.c:defsubr,
    // a syms_of_* step, after its builtin mark): the image writes no
    // record of it and maps its cell, as pdumper.c:dump_symbol does.
    assert!(
        !image
            .symbols
            .iter()
            .any(|symbol| symbol.symbol.is_interned_as("car"))
    );
    let Kind::Vector(slots) = loaded.kind() else {
        panic!("the loaded graph is a vector")
    };
    let gensym = slots.get(24).expect("the graph's uninterned symbol");
    assert_eq!(
        gensym.word(),
        slots.get(25).expect("its second reference").word(),
        "the uninterned symbol comes back once"
    );
    let Kind::Symbol(gensym) = gensym.kind() else {
        panic!("the graph's uninterned symbol is a symbol")
    };
    assert!(
        gensym.cell().is_uninterned()
            && crate::lisp::alloc::DUMP.contains(std::ptr::from_ref(gensym.cell()) as usize),
        "the uninterned symbol is an uninterned cell of the image"
    );
    let car = slots
        .slots()
        .find_map(|slot| match slot.kind() {
            Kind::Symbol(symbol) if symbol.is_interned_as("car") => Some(symbol),
            _ => None,
        })
        .expect("the graph's `car'");
    assert!(
        crate::lisp::alloc::DUMP.contains(std::ptr::from_ref(car.cell()) as usize),
        "`car' is a cell of the image"
    );
}

#[test]
fn image_records_symbol_cells_from_the_interpreter() {
    let mut interp = Interpreter::new();
    let mut env = crate::lisp::types::Env::new();
    interp
        .eval(
            &crate::lisp::reader::Reader::new(
                r#"(progn
                     (defvar zz-dump-special '(1 2 3))
                     (defvaralias 'zz-dump-alias 'zz-dump-special)
                     (setq zz-dump-plain 7)
                     (put 'zz-dump-plain 'zz-prop "value")
                     (fset 'zz-dump-fn 'car)
                     (add-variable-watcher 'zz-dump-plain 'ignore)
                     (makunbound 'zz-dump-void))"#,
            )
            .read()
            .expect("setup parses")
            .expect("setup has a form"),
            &mut env,
        )
        .expect("setup evaluates");
    let roots = vec![(
        RootSlot::LoadsInProgress,
        Value::list([
            Value::symbol("zz-dump-special"),
            Value::symbol("zz-dump-alias"),
            Value::symbol("zz-dump-plain"),
            Value::symbol("zz-dump-fn"),
            Value::symbol("zz-dump-void"),
        ]),
    )];
    let bytes = dump(&mut interp, roots);
    let mut target = Interpreter::for_image();
    let image = load_image(&bytes, &mut target).unwrap_or_else(|error| panic!("load: {error:?}"));
    // The symbols are mapped where the image holds them, each the initial
    // obarray's symbol of its name once the image loads; the watched
    // one's trapped_write is its header's, as pdumper.c's dump_symbol
    // copies it, and its watchers are in its plist.
    let loaded = image
        .roots
        .iter()
        .find(|(slot, _)| *slot == RootSlot::LoadsInProgress)
        .and_then(|(_, value)| value.to_vec().ok())
        .expect("the root list");
    let mapped = |index: usize, name: &str| {
        assert!(
            image
                .symbols
                .iter()
                .all(|symbol| !symbol.symbol.is_interned_as(name)),
            "{name} is mapped, not a record"
        );
        assert_eq!(loaded[index], Value::symbol(name), "{name} is interned");
        let Kind::Symbol(symbol) = loaded[index].kind() else {
            panic!("{name} is a symbol")
        };
        symbol
    };
    let special = mapped(0, "zz-dump-special");
    assert_ne!(
        special.cell().flags.get() & crate::lisp::eval::symbol_cell_flags::SPECIAL,
        0
    );
    assert_eq!(
        special.cell().value().and_then(|value| value.to_vec().ok()),
        Some(vec![
            Value::Integer(1),
            Value::Integer(2),
            Value::Integer(3)
        ])
    );
    let alias = mapped(1, "zz-dump-alias");
    assert_eq!(alias.cell().alias(), Some(special));
    let plain = mapped(2, "zz-dump-plain");
    assert_eq!(plain.cell().value(), Some(Value::Integer(7)));
    assert!(plain.cell().is_trapped_write(), "zz-dump-plain is watched");
    // data.c keeps the watchers in the `watchers' property.
    assert_eq!(
        plain.cell().plist.get().to_vec().ok(),
        Some(vec![
            Value::symbol("zz-prop"),
            Value::string("value"),
            Value::symbol("watchers"),
            Value::list([Value::symbol("ignore")]),
        ])
    );
    let function = mapped(3, "zz-dump-fn");
    assert_eq!(function.cell().function.get(), Value::symbol("car"));
    assert_eq!(mapped(4, "zz-dump-void").cell().value(), None);
    assert!(image.obarray.is_empty(), "explicit roots dump no obarray");
}

#[test]
fn load_refuses_what_pdumper_load_refuses() {
    let mut interp = Interpreter::new();
    let bytes = dump(&mut interp, vec![(RootSlot::LocalTimeZoneRule, Value::Nil)]);
    assert!(validate_header(&bytes).is_ok());
    // Too short to hold a header: PDUMPER_LOAD_BAD_FILE_TYPE.
    assert_eq!(
        validate_header(&bytes[..HEADER_LEN - 1]).err(),
        Some(LoadError::BadFileType)
    );
    // The incomplete marker: PDUMPER_LOAD_FAILED_DUMP.
    let mut incomplete = bytes.clone();
    incomplete[0] = INCOMPLETE_MAGIC_BYTE;
    assert_eq!(
        validate_header(&incomplete).err(),
        Some(LoadError::FailedDump)
    );
    // Another magic: PDUMPER_LOAD_BAD_FILE_TYPE.
    let mut other = bytes.clone();
    other[1] = b'X';
    assert_eq!(validate_header(&other).err(), Some(LoadError::BadFileType));
    // Another binary's fingerprint: PDUMPER_LOAD_VERSION_MISMATCH.
    let mut foreign = bytes.clone();
    foreign[16] ^= 0xFF;
    assert_eq!(
        validate_header(&foreign).err(),
        Some(LoadError::VersionMismatch)
    );
}

#[test]
fn an_image_naming_a_removed_root_slot_is_refused() {
    // Root code 50 was the native timer list; GNU's timers are timer.el's
    // `timer-list', which the obarray carries.  Another build's image is
    // refused by its fingerprint first; one that names the code anyway is
    // refused too, not read into another slot.
    assert_eq!(RootSlot::from_u32(50), None);
    // Code 48 was the ERT test registry, a test now being its symbol's
    // `ert--test' property.
    assert_eq!(RootSlot::from_u32(48), None);
    // Codes 2 to 6, 65 and 66 were the evaluator's C variables, and 24
    // `charset-list': a C variable's value is an emacs relocation of its
    // address.
    for code in [2, 3, 4, 5, 6, 24, 65, 66] {
        assert_eq!(RootSlot::from_u32(code), None, "root code {code}");
    }
    let mut interp = Interpreter::new();
    let bytes = dump(&mut interp, vec![(RootSlot::LocalTimeZoneRule, Value::T)]);
    let header = validate_header(&bytes).expect("a valid header");
    let time_zone = (RootSlot::LocalTimeZoneRule as u32).to_le_bytes();
    let at = (0..header.emacs_relocs.nr_entries)
        .map(|index| (header.emacs_relocs.offset + index * EMACS_RELOC_LEN as u32) as usize)
        .find(|at| bytes[at + 4..at + 8] == time_zone)
        .expect("the time zone root's relocation");
    let mut renamed = bytes.clone();
    renamed[at + 4..at + 8].copy_from_slice(&50_u32.to_le_bytes());
    match load_image(&renamed, &mut Interpreter::for_image()) {
        Err(LoadError::Error(message)) => {
            assert!(message.starts_with("unknown root slot"), "{message}");
        }
        Err(other) => panic!("refused for another reason: {other:?}"),
        Ok(image) => panic!("an unknown root slot was read: {:?}", image.roots),
    }
    let image =
        load_image(&bytes, &mut Interpreter::for_image()).expect("the image as written loads");
    assert_eq!(image.roots, vec![(RootSlot::LocalTimeZoneRule, Value::T)]);
}

#[test]
fn supported_image_starts_in_a_fresh_process_with_new_process_values() {
    use std::os::unix::fs::DirBuilderExt;
    // A supported C-state image, not ordinary loadup or a native image.
    // Exercise production sibling discovery, fingerprint validation,
    // installation and process initialization in a different executable
    // location and OS process, without disabling native loading anywhere.
    const CHILD: &str = "EMAXX_PDUMPER_PROCESS_TEST_CHILD";
    if let Some(parent_pid) = std::env::var_os(CHILD) {
        let mut interpreter = Interpreter::for_image();
        let record = super::load_pdump_at_startup(&mut interpreter, None)
            .expect("the copied executable discovers its actual sibling image");
        assert_eq!(
            interpreter
                .symbol_value_cell("executing-kbd-macro")
                .expect("saved macro array"),
            Value::string("saved macro")
        );
        interpreter
            .init_after_pdump_load()
            .expect("initialize loaded process");
        assert_eq!(
            interpreter
                .symbol_value_cell("executing-kbd-macro")
                .expect("new process macro state"),
            Value::Nil
        );
        assert_eq!(
            interpreter
                .symbol_value_cell("executing-kbd-macro-index")
                .expect("saved macro index"),
            Value::Integer(3)
        );
        assert_eq!(
            interpreter
                .symbol_value_cell("zz-builder-pid")
                .expect("saved marker"),
            Value::Integer(parent_pid.to_string_lossy().parse().expect("parent pid"))
        );
        assert_ne!(parent_pid.to_string_lossy(), std::process::id().to_string());
        let executable = std::env::current_exe().expect("child executable");
        assert_eq!(record.filename, format!("{}.pdmp", executable.display()));
        assert_eq!(
            interpreter
                .symbol_value_cell("invocation-name")
                .expect("fresh name"),
            Value::string("restored-process-test")
        );
        assert_eq!(
            interpreter.symbol_value_key(symbol_key!("default-directory")),
            Some(Value::string(&crate::lisp::primitives::default_directory()))
        );
        let environment = interpreter
            .symbol_value_cell("process-environment")
            .expect("fresh environment")
            .to_vec()
            .expect("environment list");
        assert!(
            environment
                .iter()
                .any(|value| string_like(value).is_some_and(
                    |string| string.text == format!("{CHILD}={}", parent_pid.to_string_lossy())
                ))
        );
        assert!(interpreter.dump_loaded_p());
        return;
    }

    let root = std::env::temp_dir().join(format!("emaxx-pdump-process-{}", std::process::id()));
    // A process id is recycled: a fixture left by an earlier run killed
    // before its cleanup must not fail this one.
    let _ = std::fs::remove_dir_all(&root);
    std::fs::DirBuilder::new()
        .mode(0o700)
        .create(&root)
        .expect("new private process fixture");
    let executable = root.join("restored-process-test");
    std::fs::copy(
        std::env::current_exe().expect("test executable"),
        &executable,
    )
    .expect("copy unchanged executable bytes");
    let mut interpreter = Interpreter::new();
    interpreter.set_global_binding(
        "zz-builder-pid",
        Value::Integer(i64::from(std::process::id())),
    );
    interpreter.set_global_binding_key(
        cached_symbol!("executing-kbd-macro"),
        Value::string("saved macro"),
    );
    interpreter.set_global_binding_key(
        cached_symbol!("executing-kbd-macro-index"),
        Value::Integer(3),
    );
    interpreter.set_buffer_local_value(
        interpreter.current_buffer_id(),
        "default-directory",
        Value::string("/saved-builder-directory/"),
    );
    let mut context = DumpContext::new(false, interpreter.main_thread());
    if let Err(error) = write_image(&mut context, &interpreter, RootSource::Interpreter) {
        match error {
            super::context::DumpError::Unsupported(unsupported) => {
                panic!("unsupported C-state object: {}", unsupported.message)
            }
            super::context::DumpError::Lisp(error) => panic!("write C-state image: {error:?}"),
        }
    }
    let image = root.join("restored-process-test.pdmp");
    std::fs::write(&image, context.buffer()).expect("write complete image");
    let child = std::process::Command::new(&executable)
        .args(["--exact", "lisp::primitives::pdumper::tests::supported_image_starts_in_a_fresh_process_with_new_process_values",
            "--test-threads=1"])
        .env(CHILD, std::process::id().to_string())
        .current_dir(&root)
        .output().expect("launch the fresh process");
    assert!(
        child.status.success(),
        "child failed:\n{}\n{}",
        String::from_utf8_lossy(&child.stdout),
        String::from_utf8_lossy(&child.stderr)
    );
    assert!(
        String::from_utf8_lossy(&child.stdout)
            .contains("test result: ok. 1 passed; 0 failed; 0 ignored;"),
        "the selected child test must actually execute: {}",
        String::from_utf8_lossy(&child.stdout)
    );
    std::fs::remove_dir_all(&root).expect("remove successful process fixture");
}

#[test]
fn queue_order_writes_referents_after_their_referrer_and_each_object_once() {
    let mut interp = Interpreter::new();
    let inner = Value::list([Value::string("a"), Value::string("b")]);
    let outer = Value::vector([inner, inner, Value::string("c")]);
    let bytes = dump(&mut interp, vec![(RootSlot::LoadsInProgress, outer)]);
    let mut target = Interpreter::for_image();
    let image = load_image(&bytes, &mut target).unwrap_or_else(|error| panic!("load: {error:?}"));
    // Object starts are unique and ascending.
    let header = &image.header;
    let mut previous = 0;
    let mut kinds = Vec::new();
    for index in 0..header.object_starts.nr_entries {
        let at = (header.object_starts.offset + index * TABLE_ENTRY_LEN as u32) as usize;
        let offset = u32::from_le_bytes(bytes[at..at + 4].try_into().expect("four bytes"));
        let kind = u32::from_le_bytes(bytes[at + 4..at + 8].try_into().expect("four bytes"));
        assert!(offset > previous, "object starts ascend");
        previous = offset;
        kinds.push(DumpType::from_u32(kind).expect("a known object type"));
    }
    // One vector, two conses and the root's three strings, in the image's
    // blocks, not among the starts: nothing twice.  The image's strings
    // are those three ("a", "b" and "c") and the names of lispsym's
    // entries, which every image holds with their cells ("nil", "t" and
    // "unbound" while the entries are three): six.
    assert!(!kinds.contains(&DumpType::Vector));
    assert!(!kinds.contains(&DumpType::Cons));
    assert!(!kinds.contains(&DumpType::String));
    assert_eq!(header.cons_blocks.nr_entries, 2);
    assert_eq!(
        header.string_blocks.nr_entries as usize,
        3 + crate::lisp::alloc::LISPSYM_SIZE
    );
    assert_eq!(header.vector_blocks.nr_entries, 1);
    assert_eq!(header.large_vectors.nr_entries, 0);
    // The root vector starts its block, its size word the heap's.
    let at = header.vector_blocks.offset as usize;
    assert_eq!(
        u64::from_le_bytes(bytes[at..at + 8].try_into().expect("a word")),
        3
    );
}

#[test]
fn image_conses_are_cells_of_the_image_where_it_is_mapped() {
    // pdumper.c maps the dump and relocates it in place: the conses come
    // back as cells of the image's own blocks, their sharing and their
    // immediates as they were written, and a collection keeps them.
    let mut interp = Interpreter::new();
    let tail = Value::list([Value::Integer(-7), Value::T, Value::string("x")]);
    let root = Value::cons(tail, Value::cons(tail, Value::Nil));
    let (mut target, image, loaded) = load_graph_image(&mut interp, "zz-image-conses", root);
    // The whole process's image: its cons blocks hold the graph's five
    // conses among the process's, each a cell of the mapped image.
    assert!(image.header.cons_blocks.nr_entries >= 5);
    assert!(
        (image.header.cons_blocks.offset as usize)
            .is_multiple_of(crate::lisp::alloc::CONS_BLOCK_BYTES)
    );
    assert!(image.header.cons_blocks.offset < image.header.discardable_start);
    let first = loaded.car().expect("a cons");
    let second = loaded
        .cdr()
        .and_then(|rest| rest.car())
        .expect("a second element");
    assert_eq!(first.word(), second.word(), "the shared tail is one cons");
    assert_eq!(first.to_string(), "(-7 t \"x\")");
    let mut cells = vec![loaded, loaded.cdr().expect("the spine")];
    let mut tail = first;
    while let Kind::Cons(_) = tail.kind() {
        cells.push(tail);
        tail = tail.cdr().expect("a list");
    }
    assert_eq!(cells.len(), 5);
    assert!(cells.iter().all(|cell| mapped_object(*cell)));
    // Reached from a variable, the cells survive collections where they
    // are, the image's storage.
    let answer = crate::test_support::eval_lisp(
        &mut target,
        &mut crate::lisp::types::Env::new(),
        "(progn (garbage-collect) (garbage-collect)
           (list (car zz-image-conses) (eq (car zz-image-conses) (car (cdr zz-image-conses)))
                 (length (cdr zz-image-conses))))",
    )
    .expect("the image conses stay live");
    assert_eq!(answer.to_string(), "((-7 t \"x\") t 1)");
    assert_eq!(super::load::CONS_LV, RelocType::DumpToDumpCons as u32);
}

#[test]
fn a_collection_clears_the_marks_of_the_image_blocks() {
    // The image's conses and vectors are marked in their blocks' bitmaps
    // where the image is mapped, as the heap's are; no sweep reads those
    // blocks, and the collection's last step clears their bits
    // (pdumper.c's pdumper_clear_marks at the end of gc_sweep), so that
    // the next mark phase starts from nothing marked there either.
    let mut interp = Interpreter::new();
    let graph = Value::list([
        Value::vector([Value::Integer(1), Value::string("v")]),
        Value::cons(Value::Integer(2), Value::Nil),
    ]);
    let (mut target, image, _) = load_graph_image(&mut interp, "zz-image-marks", graph);
    assert!(image.header.cons_blocks.nr_entries > 0);
    assert!(image.header.vector_blocks.nr_entries > 0);
    for _ in 0..3 {
        crate::test_support::eval_lisp(
            &mut target,
            &mut crate::lisp::types::Env::new(),
            "(garbage-collect)",
        )
        .expect("a collection");
        assert!(crate::lisp::alloc::every_mark_bit_clear());
    }
    let answer = crate::test_support::eval_lisp(
        &mut target,
        &mut crate::lisp::types::Env::new(),
        "zz-image-marks",
    )
    .expect("the image graph");
    assert_eq!(answer.to_string(), "([1 \"v\"] (2))");
}

#[test]
fn image_strings_are_cells_of_the_image_where_it_is_mapped() {
    // pdumper.c maps the dump and relocates it in place: the strings come
    // back as cells of the image's own string blocks, each string once,
    // with the bytes, characters and properties they were written with,
    // and collections keep them, see them changed and drop them as they
    // do the heap's own.
    let mut interp = Interpreter::new();
    let mut env = crate::lisp::types::Env::new();
    let program = r#"
        (let ((shared "shared")
              (many nil))
          (let ((i 0))
            (while (< i 200)
              (setq many (cons (format "s%d" i) many) i (1+ i))))
          (vector shared shared "abc" "h\u00e9llo" (propertize "pq" 'face 'bold)
                  "\377x" many ""))"#;
    let form = crate::lisp::reader::Reader::new(program)
        .read()
        .expect("setup parses")
        .expect("setup has a form");
    let graph = interp.eval(&form, &mut env).expect("setup evaluates");
    let (mut target, image, loaded) = load_graph_image(&mut interp, "zz-image-strings", graph);
    // The 205 strings, the empty singleton aside, and the property
    // names', over three blocks, among the whole process's.
    assert!(image.header.string_blocks.nr_entries >= 205);
    assert!(
        (image.header.string_blocks.offset as usize)
            .is_multiple_of(crate::lisp::alloc::IMAGE_STRING_BLOCK_BYTES)
    );
    assert!(
        image.header.string_blocks.offset as usize
            + crate::lisp::alloc::image_string_bytes(
                image.header.string_blocks.nr_entries as usize
            )
            <= image.header.discardable_start as usize
    );
    // The graph's strings are the image's: the vector, each of its
    // strings and each of the 200 in its list, and the list's conses, are
    // cells of the mapped image (the empty singleton aside).
    assert!(mapped_object(loaded));
    let Kind::Vector(slots) = loaded.kind() else {
        panic!("the loaded graph is a vector")
    };
    let slots = slots.slots().collect::<Vec<_>>();
    assert!(slots[..6].iter().all(|string| mapped_object(*string)));
    let mut many = slots[6];
    let mut strings = 0;
    while let Kind::Cons(_) = many.kind() {
        assert!(mapped_object(many));
        assert!(mapped_object(many.car().expect("a string")));
        strings += 1;
        many = many.cdr().expect("a list");
    }
    assert_eq!(strings, 200);
    let eval = |target: &mut Interpreter, source: &str| {
        crate::test_support::eval_lisp(target, &mut crate::lisp::types::Env::new(), source)
            .unwrap_or_else(|error| panic!("{source}: {error:?}"))
            .to_string()
    };
    assert_eq!(
        eval(
            &mut target,
            "(let ((v zz-image-strings))
               (garbage-collect)
               (list (eq (aref v 0) (aref v 1)) (aref v 2) (multibyte-string-p (aref v 3))
                     (length (aref v 3)) (string-bytes (aref v 3))
                     (get-text-property 1 'face (aref v 4)) (text-properties-at 0 (aref v 2))
                     (multibyte-string-p (aref v 5)) (aref (aref v 5) 0)
                     (length (aref v 6)) (car (aref v 6)) (car (nthcdr 199 (aref v 6)))
                     (eq (aref v 7) \"\")))"
        ),
        "(t \"abc\" t 5 6 bold nil nil 255 200 \"s199\" \"s0\" t)"
    );
    // Stores into image strings, the one that becomes multibyte and the
    // one whose bytes shrink, and image strings no longer reached, which
    // the collections free, the image's blocks staying where they are.
    assert_eq!(
        eval(
            &mut target,
            "(let ((v zz-image-strings))
               (aset (aref v 2) 0 ?\\N{U+3B1})
               (aset (aref v 3) 1 ?e)
               (aset v 6 nil)
               (garbage-collect)
               (make-string 1000 ?z) (garbage-collect)
               (make-string 1000 ?z) (garbage-collect)
               (list (append (aref v 2) nil) (multibyte-string-p (aref v 2))
                     (aref v 3) (string-bytes (aref v 3)) (aref v 0)
                     (get-text-property 0 'face (aref v 4))))"
        ),
        "((945 98 99) t \"hello\" 5 \"shared\" bold)"
    );
    assert_eq!(super::load::STRING_LV, RelocType::DumpToDumpString as u32);
}

#[test]
fn image_vectors_are_the_image_where_it_is_mapped() {
    // pdumper.c maps the dump and relocates it in place: the vectors, the
    // closures, the records and the char tables come back as the vectors
    // of the image's own blocks and large vectors, their sharing, cycles
    // and immediates as they were written, and collections keep them,
    // see them changed and drop them as they do the heap's own.
    let mut interp = Interpreter::new();
    let mut env = crate::lisp::types::Env::new();
    let program = r#"
        (let ((shared (vector 1 "one" 'one))
              (cycle (make-vector 2 nil))
              (table (make-char-table 'zz-vectors 'dflt))
              (many nil))
          (aset cycle 0 cycle)
          (set-char-table-range table '(?a . ?z) 'lower)
          (set-char-table-range table ?\N{U+3B1} 'alpha)
          (let ((i 0))
            (while (< i 600)
              (setq many (cons (vector i) many) i (1+ i))))
          (vector shared shared cycle (make-vector 300 'big)
                  (eval '(let ((k 3)) (function (lambda (x) (* k x)))) t)
                  (record 'zz-rec 1 shared) table [] many))"#;
    let form = crate::lisp::reader::Reader::new(program)
        .read()
        .expect("setup parses")
        .expect("setup has a form");
    let graph = interp.eval(&form, &mut env).expect("setup evaluates");
    // The image of the same process without the graph.
    let before = whole_image_header(&interp);
    let (mut target, image, loaded) = load_graph_image(&mut interp, "zz-image-vectors", graph);
    let header = &image.header;
    // The 600 small vectors take more than one block; the 300-slot one is
    // large: the whole process's image holds one large vector more than
    // the same process's without the graph.
    assert!(header.vector_blocks.nr_entries >= 3);
    assert_eq!(
        header.large_vectors.nr_entries,
        before.large_vectors.nr_entries + 1
    );
    assert!(
        (header.vector_blocks.offset as usize)
            .is_multiple_of(crate::lisp::alloc::vectors::IMAGE_VECTOR_BLOCK_BYTES)
    );
    assert_eq!(
        header.large_vectors.offset,
        header.vector_blocks.offset
            + header.vector_blocks.nr_entries
                * crate::lisp::alloc::vectors::IMAGE_VECTOR_BLOCK_BYTES as u32
    );
    assert!(header.large_vectors.offset < header.discardable_start);
    let mut seen = HashMap::new();
    graph_matches(&graph, &loaded, &mut seen).unwrap_or_else(|error| panic!("{error}"));
    // The graph's vectorlikes are the image's: the vector, the shared
    // vector, the cycle, the large vector, the closure, the record and the
    // char table, and each of the 600 small vectors in the list, are
    // objects of the mapped image (the empty vector aside).
    assert!(mapped_object(loaded));
    let Kind::Vector(slots) = loaded.kind() else {
        panic!("the loaded graph is a vector")
    };
    let slots = slots.slots().collect::<Vec<_>>();
    assert!(slots[..7].iter().all(|object| mapped_object(*object)));
    let mut many = slots[8];
    let mut vectors = 0;
    while let Kind::Cons(_) = many.kind() {
        assert!(mapped_object(many.car().expect("a vector")));
        vectors += 1;
        many = many.cdr().expect("a list");
    }
    assert_eq!(vectors, 600);
    let eval = |target: &mut Interpreter, source: &str| {
        crate::test_support::eval_lisp(target, &mut crate::lisp::types::Env::new(), source)
            .unwrap_or_else(|error| panic!("{source}: {error:?}"))
            .to_string()
    };
    assert_eq!(
        eval(
            &mut target,
            "(let ((v zz-image-vectors))
               (garbage-collect)
               (list (eq (aref v 0) (aref v 1)) (aref v 0)
                     (eq (aref (aref v 2) 0) (aref v 2)) (length (aref v 3))
                     (aref (aref v 3) 299) (funcall (aref v 4) 5)
                     (aref (aref v 5) 0) (eq (aref (aref v 5) 2) (aref v 0))
                     (aref (aref v 6) ?q) (aref (aref v 6) ?\\N{U+3B1})
                     (aref (aref v 6) ?Q) (eq (aref v 7) []) (length (aref v 8))
                     (aref (car (aref v 8)) 0)))"
        ),
        "(t [1 \"one\" one] t 300 big 15 zz-rec t lower alpha dflt t 600 599)"
    );
    // Stores into image vectors and tables, and image vectors no longer
    // reached, the large one among them, which the collections free, the
    // image's storage staying where it is.
    assert_eq!(
        eval(
            &mut target,
            "(let ((v zz-image-vectors))
               (aset (aref v 0) 0 'changed)
               (aset (aref v 6) ?b 'bee)
               (set-char-table-range (aref v 6) '(?x . ?y) 'ex)
               (aset v 3 nil)
               (aset v 8 nil)
               (garbage-collect)
               (make-vector 1000 'z) (garbage-collect)
               (make-vector 1000 'z) (garbage-collect)
               (list (aref v 1) (aref (aref v 6) ?b) (aref (aref v 6) ?c)
                     (aref (aref v 6) ?y) (aref (aref v 6) ?z)
                     (funcall (aref v 4) 2) (aref v 3)))"
        ),
        "([changed \"one\" one] bee lower ex lower 6 nil)"
    );
    // Nothing of the image reached: every image vector dies, its blocks
    // stay the image's, and later collections and vectors use the heap.
    assert_eq!(
        eval(
            &mut target,
            "(progn
               (setq zz-image-vectors nil load-path nil)
               (garbage-collect) (garbage-collect)
               (let ((fresh (make-vector 3 'fresh)))
                 (garbage-collect)
                 (list (aref fresh 2) (length (make-vector 400 0)))))"
        ),
        "(fresh 400)"
    );
    assert_eq!(
        super::load::VECTORLIKE_LV,
        RelocType::DumpToDumpVectorlike as u32
    );
}

#[test]
fn image_round_trips_closures_char_tables_records_and_bool_vectors() {
    let mut interp = Interpreter::new();
    let mut env = crate::lisp::types::Env::new();
    let program = r#"
        (progn
          (put 'zz-purpose 'char-table-extra-slots 1)
          (let ((shared (eval '(let ((x 1))
                                 (list (function (lambda () x))
                                       (function (lambda (y) (setq x (+ x y))))))
                              t))
                (table (make-char-table 'zz-purpose 'dflt))
                (bits (make-bool-vector 70 nil)))
            (set-char-table-range table '(?a . ?z) 'lower)
            (set-char-table-range table ?A 'upper)
            (set-char-table-extra-slot table 0 "extra")
            (aset bits 0 t)
            (aset bits 65 t)
            (aset bits 69 t)
            (vector shared table bits (record 'zz-rec 1 "two" shared)
                    main-thread)))"#;
    let form = crate::lisp::reader::Reader::new(program)
        .read()
        .expect("setup parses")
        .expect("setup has a form");
    let graph = interp.eval(&form, &mut env).expect("setup evaluates");
    let (mut target, image, loaded) = load_graph_image(&mut interp, "zz-image-closures", graph);
    let mut seen = HashMap::new();
    graph_matches(&graph, &loaded, &mut seen).unwrap_or_else(|error| panic!("{error}"));
    let Kind::Vector(vector) = loaded.kind() else {
        panic!("root vector")
    };
    let slots = vector.slots().collect::<Vec<_>>();

    // Two closures over one environment: the frame is shared, and calling
    // them in the restored interpreter mutates the shared binding.
    let closures = slots[0].to_vec().expect("closure list");
    let (Kind::Closure(first), Kind::Closure(second)) = (closures[0].kind(), closures[1].kind())
    else {
        panic!("closures")
    };
    assert!(
        Interpreter::same_environment(&first.environment_value(), &second.environment_value()),
        "one environment object"
    );
    assert_eq!(
        second.parameters().to_vec().expect("parameter list"),
        vec![Value::symbol("y")]
    );
    let call = |target: &mut Interpreter, function: &Value, args: &[Value]| {
        target
            .call_function_value(*function, None, args, &mut crate::lisp::types::Env::new())
            .expect("closure call")
    };
    assert_eq!(call(&mut target, &closures[0], &[]), Value::Integer(1));
    assert_eq!(
        call(&mut target, &closures[1], &[Value::Integer(5)]),
        Value::Integer(6)
    );
    assert_eq!(call(&mut target, &closures[0], &[]), Value::Integer(6));

    // The char-table with its ranges, subtype, default and extra slot.
    let Kind::CharTable(table_id) = slots[1].kind() else {
        panic!("char-table")
    };
    let table = table_id;
    assert!(crate::lisp::types::eq(
        table.purpose(),
        Value::symbol("zz-purpose")
    ));
    assert_eq!(table.default(), Value::symbol("dflt"));
    assert_eq!(
        table
            .ranges()
            .iter()
            .map(|e| (e.start, e.end, e.value))
            .collect::<Vec<_>>(),
        vec![
            (0, 64, Value::symbol("dflt")),
            (65, 65, Value::symbol("upper")),
            (66, 96, Value::symbol("dflt")),
            (97, 122, Value::symbol("lower")),
            (123, 0x3fffff, Value::symbol("dflt")),
        ]
    );
    assert_eq!(table.extra_count(), 1);
    assert_eq!(
        table
            .extra(0)
            .and_then(|value| string_like(&value))
            .map(|s| s.text),
        Some("extra".into())
    );

    // The bool-vector is mapped where the image's vector blocks hold it.
    let Kind::BoolVector(bits) = slots[2].kind() else {
        panic!("bool-vector")
    };
    assert_eq!(bits.len(), 70);
    let set = bits
        .bits()
        .enumerate()
        .filter(|(_, bit)| *bit)
        .map(|(index, _)| index)
        .collect::<Vec<_>>();
    assert_eq!(set, vec![0, 65, 69]);

    // The record's slots, with the shared list being the same object.
    let Kind::LispRecord(record) = slots[3].kind() else {
        panic!("record")
    };
    assert_eq!(record.type_tag(), Value::symbol("zz-rec"));
    assert_eq!(record.get(1), Some(Value::Integer(1)));
    assert_eq!(
        record
            .get(2)
            .and_then(|value| string_like(&value))
            .map(|s| s.text),
        Some("two".to_owned())
    );
    assert_eq!(
        object_key(&record.get(3).expect("shared field")),
        object_key(&slots[0])
    );

    // The main thread is the restoring process's own.  (The standard
    // obarray reaches every symbol's value, hash tables included: it joins
    // the controls with D10.)
    assert_eq!(slots[4], target.main_thread().value());
    // The image's initial obarray record lists the process's interned
    // symbols (dump_obarray), the record's type among them.
    assert!(
        image
            .obarray
            .iter()
            .any(|symbol| symbol.name_text() == "zz-rec")
    );
    // The image's cells of nil and t: the entries of lispsym the load
    // left named and interned in the initial obarray, those two.
    target.select_symbol_owner();
    let cells = (0..crate::lisp::alloc::LISPSYM_SIZE)
        .map(|index| SymbolName::from_ref(crate::lisp::alloc::builtin_lisp_symbol(index)))
        .filter(|symbol| {
            symbol.lisp_name().is_string()
                && symbol.cell().interned() == crate::lisp::alloc::SymbolInterned::InInitialObarray
        })
        .collect::<Vec<_>>();
    assert_eq!(cells.len(), 2);
    assert_eq!(cells[0].name_text(), "nil");
    assert_eq!(cells[1].name_text(), "t");
}

#[test]
fn image_freezes_and_thaws_hash_tables_as_pdumper_c_does() {
    fn call_in(target: &mut Interpreter, name: &str, args: &[Value]) -> Value {
        crate::lisp::native_comp::call_c_primitive(
            target,
            &mut crate::lisp::types::Env::new(),
            name,
            args,
        )
        .unwrap_or_else(|error| panic!("{name}: {error:?}"))
    }
    let mut interp = Interpreter::new();
    let mut env = crate::lisp::types::Env::new();
    let program = r#"
        (let ((eq-table (make-hash-table :test 'eq))
              (equal-table (make-hash-table :test 'equal :size 100))
              (byte-table (make-hash-table :test 'equal))
              (weak (make-hash-table :weakness 'key))
              (empty (make-hash-table))
              (shared (list 1 2)))
          (puthash 'a 1 eq-table)
          (puthash 'b shared eq-table)
          (puthash "k1" "v1" equal-table)
          (puthash "k2" 2 equal-table)
          (remhash "k1" equal-table)
          (puthash "k3" 3 equal-table)
          (puthash (unibyte-string #x80) 10 byte-table)
          (puthash (string #x3fff80) 20 byte-table)
          (puthash (string #xe080) 30 byte-table)
          (puthash 'w 'x weak)
          (vector eq-table equal-table weak empty shared byte-table))"#;
    let form = crate::lisp::reader::Reader::new(program)
        .read()
        .expect("setup parses")
        .expect("setup has a form");
    let graph = interp.eval(&form, &mut env).expect("setup evaluates");
    let bytes = dump(&mut interp, vec![(RootSlot::LoadsInProgress, graph)]);
    let mut target = Interpreter::for_image();
    let image = load_image(&bytes, &mut target).unwrap_or_else(|error| panic!("load: {error:?}"));
    assert_ne!(image.header.hash_list, 0, "the hash list is written");
    let loaded = image
        .roots
        .iter()
        .find(|(slot, _)| *slot == RootSlot::LoadsInProgress)
        .map(|(_, value)| *value)
        .expect("root");
    let Kind::Vector(vector) = loaded.kind() else {
        panic!("root vector")
    };
    let slots = vector.slots().collect::<Vec<_>>();
    let eq_table = slots[0];
    let equal_table = slots[1];
    let weak = slots[2];
    let empty = slots[3];
    let shared = slots[4];
    let byte_table = slots[5];
    assert_eq!(
        call_in(&mut target, "hash-table-count", &[byte_table]),
        Value::Integer(3)
    );
    // The image stores key/value pairs and thaw recomputes their hashes
    // after relocation. Storage distinctions must survive the new index.
    for (constructor, code, expected) in [
        ("unibyte-string", 0x80, 10),
        ("string", 0x3fff80, 20),
        ("string", 0xe080, 30),
    ] {
        let key = call_in(&mut target, constructor, &[Value::Integer(code)]);
        assert_eq!(
            call_in(&mut target, "gethash", &[key, byte_table]),
            Value::Integer(expected)
        );
    }
    assert_eq!(
        call_in(
            &mut target,
            "hash-table-count",
            std::slice::from_ref(&eq_table)
        ),
        Value::Integer(2)
    );
    assert_eq!(
        call_in(
            &mut target,
            "hash-table-test",
            std::slice::from_ref(&eq_table)
        ),
        Value::symbol("eq")
    );
    assert_eq!(
        call_in(&mut target, "gethash", &[Value::symbol("a"), eq_table]),
        Value::Integer(1)
    );
    // The value is the shared list object, not a copy.
    assert_eq!(
        object_key(&call_in(
            &mut target,
            "gethash",
            &[Value::symbol("b"), eq_table]
        )),
        object_key(&shared)
    );
    // `equal' lookups work through the thawed index; the removed key is
    // gone and the compacted order is the slot order.
    assert_eq!(
        call_in(
            &mut target,
            "hash-table-test",
            std::slice::from_ref(&equal_table)
        ),
        Value::symbol("equal")
    );
    assert_eq!(
        call_in(&mut target, "gethash", &[Value::string("k2"), equal_table]),
        Value::Integer(2)
    );
    assert_eq!(
        call_in(&mut target, "gethash", &[Value::string("k3"), equal_table]),
        Value::Integer(3)
    );
    assert_eq!(
        call_in(&mut target, "gethash", &[Value::string("k1"), equal_table]),
        Value::Nil
    );
    // Weakness and an empty table survive.
    assert_eq!(
        call_in(
            &mut target,
            "hash-table-weakness",
            std::slice::from_ref(&weak)
        ),
        Value::symbol("key")
    );
    assert_eq!(
        call_in(&mut target, "gethash", &[Value::symbol("w"), weak]),
        Value::symbol("x")
    );
    assert_eq!(
        call_in(
            &mut target,
            "hash-table-count",
            std::slice::from_ref(&empty)
        ),
        Value::Integer(0)
    );
    assert_eq!(
        call_in(&mut target, "hash-table-test", std::slice::from_ref(&empty)),
        Value::symbol("eql")
    );
    // The thawed table is mutable.
    call_in(
        &mut target,
        "puthash",
        &[Value::symbol("c"), Value::Integer(3), eq_table],
    );
    assert_eq!(
        call_in(&mut target, "hash-table-count", &[eq_table]),
        Value::Integer(3)
    );
    let Kind::HashTable(equal_id) = equal_table.kind() else {
        panic!("hash table")
    };
    let keys = equal_id
        .entries()
        .map(|(_, key, _)| string_like(&key).map(|s| s.text).unwrap_or_default())
        .collect::<Vec<_>>();
    // fns.c reuses the slot `remhash' freed: k3 sits in k1's slot 0, so
    // the compact contents (hash_table_contents) walk k3 before k2.
    assert_eq!(keys, vec!["k3".to_owned(), "k2".to_owned()]);
    // hash_table_thaw: the allocation is minimal, count entries.
    assert_eq!(Some(equal_id.capacity()), Some(2));
}

#[test]
fn image_refuses_hash_tables_with_user_defined_tests_as_gnu_does() {
    let mut interp = Interpreter::new();
    let mut env = crate::lisp::types::Env::new();
    let program = r#"
        (progn
          (define-hash-table-test 'zz-test 'equal 'sxhash-equal)
          (let ((table (make-hash-table :test 'zz-test)))
            (puthash "k" 1 table)
            table))"#;
    let form = crate::lisp::reader::Reader::new(program)
        .read()
        .expect("setup parses")
        .expect("setup has a form");
    let table = interp.eval(&form, &mut env).expect("setup evaluates");
    let mut ctx = DumpContext::new(false, interp.main_thread());
    let result = write_image(
        &mut ctx,
        &interp,
        RootSource::Explicit(vec![(RootSlot::LoadsInProgress, table)]),
    );
    match result {
        Err(super::context::DumpError::Lisp(error))
            if matches!(error.kind(), LispErrorKind::Signal(_)) =>
        {
            let LispErrorKind::Signal(message) = error.kind() else {
                unreachable!()
            };
            assert_eq!(message, "cannot dump hash tables with user-defined tests");
        }
        Err(super::context::DumpError::Lisp(other)) => panic!("other error: {other:?}"),
        Err(super::context::DumpError::Unsupported(unsupported)) => {
            panic!("unsupported: {}", unsupported.message)
        }
        Ok(_) => panic!("a user-defined test was dumped"),
    }
}

#[test]
fn image_keeps_a_private_obarray_symbol_apart_from_its_namesake() {
    // lisp.h: a symbol interned in another obarray is its own object with
    // SYMBOL_INTERNED, not SYMBOL_INTERNED_IN_INITIAL_OBARRAY.  Emaxx keys
    // it by an internal name; the image carries that name so the loaded
    // object is the one its obarray's lookups produce, and its cells never
    // touch the initial obarray's symbol of the same Lisp name (the
    // loadup state has such a pair: lisp.el's functions were void after
    // a load until this).
    let mut interp = Interpreter::new();
    let mut env = crate::lisp::types::Env::new();
    let program = r#"
        (let* ((ob (obarray-make))
               (sym (intern "car" ob))
               (only (intern "zz-private-only" ob)))
          (set sym 7)
          (fset sym 'cdr)
          (put sym 'zz 'yes)
          (set only 'p)
          (vector ob sym only))"#;
    let form = crate::lisp::reader::Reader::new(program)
        .read()
        .expect("setup parses")
        .expect("setup has a form");
    let graph = interp.eval(&form, &mut env).expect("setup evaluates");
    let (mut target, _, _) = load_graph_image(&mut interp, "zz-v", graph);
    let probe = r#"
        (let ((ob (aref zz-v 0)) (sym (aref zz-v 1)) (only (aref zz-v 2)))
          (list (symbol-value sym) (symbol-function sym) (symbol-plist sym)
                (symbol-name sym) (eq sym 'car) (eq (intern-soft "car" ob) sym)
                (eq (intern "car" ob) sym) (boundp 'car) (subrp (symbol-function 'car))
                (symbol-plist 'car) (eq (intern-soft "zz-private-only" ob) only)
                (symbol-value only) (boundp 'zz-private-only)
                (eq (intern "zz-new" ob) (intern "zz-new" ob))
                (length (let (all) (mapatoms #'(lambda (s) (setq all (cons s all))) ob) all))))"#;
    let form = crate::lisp::reader::Reader::new(probe)
        .read()
        .expect("probe parses")
        .expect("probe has a form");
    let value = target
        .eval(&form, &mut crate::lisp::types::Env::new())
        .unwrap_or_else(|error| panic!("probe: {error:?}"));
    let printed = crate::lisp::primitives::call(
        &mut target,
        "prin1-to-string",
        &[value],
        &mut crate::lisp::types::Env::new(),
    )
    .expect("print");
    assert_eq!(
        string_like(&printed).expect("printed").text,
        "(7 cdr (zz yes) \"car\" nil t t nil t nil t p nil t 3)"
    );
}

#[test]
fn image_keeps_each_symbols_interned_field() {
    // lisp.h's `interned' of the symbols a record holds: an uninterned
    // one, a private obarray's, one uninterned from it, a keyword of the
    // initial obarray and a symbol uninterned from that; the dumped flags
    // word says which, and each loaded symbol has it.  Fkeywordp and
    // print-gensym then answer as GNU 30.2 answers before any dump.
    use crate::lisp::alloc::SymbolInterned;
    let mut interp = Interpreter::new();
    let mut env = crate::lisp::types::Env::new();
    let program = r#"
        (let* ((ob (obarray-make))
               (private (intern ":zz-image-k" ob))
               (removed (intern "zz-image-removed" ob))
               (gone (intern "zz-image-gone")))
          (unintern removed ob)
          (unintern gone obarray)
          (vector (make-symbol ":zz-image-k") private removed (intern ":zz-image-k") gone ob))"#;
    let form = crate::lisp::reader::Reader::new(program)
        .read()
        .expect("setup parses")
        .expect("setup has a form");
    let graph = interp.eval(&form, &mut env).expect("setup evaluates");
    let (mut target, _, vector) = load_graph_image(&mut interp, "zz-v", graph);
    let Kind::Vector(slots) = vector.kind() else {
        panic!("the root is a vector")
    };
    for (index, interned) in [
        SymbolInterned::Uninterned,
        SymbolInterned::Interned,
        SymbolInterned::Uninterned,
        SymbolInterned::InInitialObarray,
        SymbolInterned::Uninterned,
    ]
    .into_iter()
    .enumerate()
    {
        let Kind::Symbol(symbol) = slots.get(index).expect("a slot").kind() else {
            panic!("slot {index} is a symbol")
        };
        assert_eq!(symbol.cell().interned(), interned, "slot {index}");
    }
    let probe = r#"
        (let ((v zz-v) (print-gensym t))
          (list (keywordp (aref v 0)) (keywordp (aref v 1)) (keywordp (aref v 3))
                (mapcar #'prin1-to-string (append v nil))
                (eq (intern-soft ":zz-image-k" (aref v 5)) (aref v 1))
                (intern-soft "zz-image-removed" (aref v 5))
                (eq (intern-soft "zz-image-gone") (aref v 4))))"#;
    let form = crate::lisp::reader::Reader::new(probe)
        .read()
        .expect("probe parses")
        .expect("probe has a form");
    let value = target
        .eval(&form, &mut crate::lisp::types::Env::new())
        .unwrap_or_else(|error| panic!("probe: {error:?}"));
    let printed = crate::lisp::primitives::call(
        &mut target,
        "prin1-to-string",
        &[value],
        &mut crate::lisp::types::Env::new(),
    )
    .expect("print");
    assert_eq!(
        string_like(&printed).expect("printed").text,
        "(nil nil t (\"#::zz-image-k\" \"#::zz-image-k\" \"#:zz-image-removed\" \":zz-image-k\" \"#:zz-image-gone\" \"#<obarray n=1>\") t nil nil)"
    );
}

#[test]
fn image_round_trips_buffers_markers_finalizers_and_nilled_frames() {
    fn printed(interp: &mut Interpreter, value: &Value) -> String {
        let value = crate::lisp::native_comp::call_c_primitive(
            interp,
            &mut crate::lisp::types::Env::new(),
            "prin1-to-string",
            std::slice::from_ref(value),
        )
        .unwrap_or_else(|error| panic!("prin1-to-string: {error:?}"));
        string_like(&value).expect("a string").text
    }
    let mut interp = Interpreter::new();
    let mut env = crate::lisp::types::Env::new();
    // A buffer with text (an out-of-Unicode character in it), a text
    // property, a local variable, its own syntax table, a mark, a
    // narrowing, undo entries (an insertion, a deletion of propertized
    // text, a boundary) and a modtime; a marker into it and a detached
    // one; a deleted overlay; two finalizers; the frame and terminal.
    let program = r#"
        (let* ((buf (get-buffer-create "zz-dump-buf"))
               (m1 (make-marker))
               (m2 (make-marker))
               (f1 (make-finalizer 'car))
               (f2 (make-finalizer 'cdr))
               ov)
          (set-buffer buf)
          (insert "héllo wörld")
          (insert 2097152)
          (put-text-property 1 3 'face 'bold)
          (set (make-local-variable 'zz-dump-local) 42)
          (set-syntax-table (make-char-table 'syntax-table))
          (set-category-table (make-category-table))
          (use-local-map (let ((map (make-sparse-keymap))) (define-key map "z" 'zz-dump-command) map))
          (set-visited-file-modtime '(0 100))
          (goto-char 4)
          (set-marker (mark-marker) 2)
          (set-marker m1 3 buf)
          (set-marker-insertion-type m1 t)
          (setq ov (make-overlay 1 2))
          (overlay-put ov 'zz-prop 'yes)
          (delete-overlay ov)
          (delete-region 1 2)
          (undo-boundary)
          (narrow-to-region 2 6)
          (vector buf m1 m2 f1 f2 (selected-frame) ov
                  (let ((killed (get-buffer-create "zz-killed")))
                    (kill-buffer killed)
                    killed)
                  nil))"#;
    let form = crate::lisp::reader::Reader::new(program)
        .read()
        .expect("setup parses")
        .expect("setup has a form");
    let graph = interp.eval(&form, &mut env).expect("setup evaluates");
    let Kind::Vector(source_vector) = graph.kind() else {
        panic!("root vector")
    };
    let source = source_vector.slots().collect::<Vec<_>>();
    let Kind::Overlay(source_overlay) = source[6].kind() else {
        panic!("overlay")
    };
    let source_plist = source_overlay.plist();
    // A second owner of the actual list must relocate to the same conses.
    // Serializing pairs and rebuilding a new spine would lose this sharing.
    source_vector.set(8, source_plist);
    let Kind::Buffer(source_buffer) = source[0].kind() else {
        panic!("buffer")
    };
    let source_id = source_buffer.id;
    let source_undo_value = interp
        .get_buffer_by_id(source_id)
        .expect("live")
        .undo_list();
    let source_undo = printed(&mut interp, &source_undo_value);
    let source_syntax_table = interp
        .buffer_syntax_table_id(source_id)
        .expect("the buffer set a syntax table");
    let source_syntax = printed(&mut interp, &Value::CharTable(source_syntax_table));
    let source_category_table = interp
        .buffer_category_table_id(source_id)
        .expect("the buffer set a category table");
    let source_category = printed(&mut interp, &Value::CharTable(source_category_table));
    let source_finalizers = interp.finalizer_objects();
    let terminal = Value::Terminal(*interp.terminals.first().expect("initial terminal"));
    let roots = vec![
        (RootSlot::LoadsInProgress, graph),
        (RootSlot::LocalTimeZoneRule, terminal),
    ];
    let bytes = dump(&mut interp, roots);

    let mut target = Interpreter::for_image();
    let image = load_image(&bytes, &mut target).unwrap_or_else(|error| panic!("load: {error:?}"));
    let root = |slot: RootSlot| {
        image
            .roots
            .iter()
            .find(|(candidate, _)| *candidate == slot)
            .map(|(_, value)| *value)
            .unwrap_or_else(|| panic!("root {slot:?} missing"))
    };
    let Kind::Vector(vector) = root(RootSlot::LoadsInProgress).kind() else {
        panic!("root vector")
    };
    let slots = vector.slots().collect::<Vec<_>>();

    // The buffer: text, positions, narrowing, flags, property spans, the
    // side list, the undo entries, the modtime, the local binding, the
    // syntax table, the mark.
    let Kind::Buffer(loaded_buffer) = slots[0].kind() else {
        panic!("buffer")
    };
    assert_eq!(loaded_buffer.id, source_id);
    let buffer = target
        .get_buffer_by_id(source_id)
        .expect("the buffer was installed");
    assert_eq!(buffer.name_text(), "zz-dump-buf");
    assert_eq!(
        buffer.full_buffer_string(),
        format!("éllo wörld{}", crate::lisp::json::INVALID_UNICODE_SENTINEL)
    );
    assert_eq!(buffer.extended_char_at(11), Some(0x20_0000));
    assert_eq!(buffer.point(), 3);
    assert_eq!(buffer.restriction(), (2, 6));
    // The deletion at 1 moved the mark (set at 2) and m1 (set at 3) back.
    assert_eq!(buffer.mark(), Some(1));
    assert!(buffer.is_multibyte());
    assert!(buffer.is_modified());
    let intervals = buffer.intervals().expect("the buffer's intervals");
    assert_eq!(
        intervals
            .iter()
            .map(|(start, end, _)| (start, end))
            .collect::<Vec<_>>(),
        [(1, 2), (2, 12)]
    );
    assert_eq!(
        crate::intervals::plist_get(intervals.plist(0), Value::symbol("face")),
        Value::symbol("bold")
    );
    assert!(intervals.plist(1).is_nil());
    drop(intervals);
    assert_eq!(
        buffer.visited_file_modtime().time(),
        Some(std::time::UNIX_EPOCH + std::time::Duration::from_secs(100))
    );
    assert!(buffer.overlays.iter().all(|overlay| overlay.is_dead()));
    let loaded_undo = buffer.undo_list();
    drop(buffer);
    assert_eq!(printed(&mut target, &loaded_undo), source_undo);
    // The buffer's 14 always-local slots (reset_buffer gives every buffer
    // its own), then `deactivate-mark' -- the edits set it, and
    // keyboard.c makes it buffer-local when set -- and zz-dump-local.
    let locals = target.buffer_local_cells(source_id);
    assert_eq!(
        locals.len(),
        16,
        "the always-local slots, deactivate-mark, zz-dump-local: {locals:?}"
    );
    assert!(
        locals
            .iter()
            .any(|(symbol, value)| symbol.is_interned_as("mode-name")
                && printed(&mut target, value) == "\"Fundamental\"")
    );
    assert!(
        locals
            .iter()
            .any(|(symbol, value)| symbol.is_interned_as("deactivate-mark") && *value == Value::T)
    );
    assert!(
        locals
            .iter()
            .any(|(symbol, value)| symbol.is_interned_as("zz-dump-local")
                && *value == Value::Integer(42))
    );
    let loaded_syntax_table = target
        .buffer_syntax_table_id(source_id)
        .expect("restored syntax table");
    assert_ne!(loaded_syntax_table, source_syntax_table);
    // The purpose symbol relocates to the target editor. Check that actual
    // identity, then compare the complete table payload through its printer.
    assert_eq!(loaded_syntax_table.purpose(), Value::symbol("syntax-table"));
    assert_ne!(
        loaded_syntax_table.purpose().word(),
        source_syntax_table.purpose().word()
    );
    assert_eq!(
        printed(&mut target, &Value::CharTable(loaded_syntax_table)),
        source_syntax
    );
    // BVAR (b, category_table) is a slot of its own, not a local binding.
    let loaded_category_table = target
        .buffer_category_table_id(source_id)
        .expect("restored category table");
    assert_ne!(loaded_category_table, source_category_table);
    assert_eq!(
        loaded_category_table.purpose(),
        Value::symbol("category-table")
    );
    assert_eq!(
        printed(&mut target, &Value::CharTable(loaded_category_table)),
        source_category
    );
    assert!(
        !locals
            .iter()
            .any(|(symbol, _)| symbol.is_interned_as("category-table"))
    );
    // BVAR (b, keymap) likewise.
    assert!(
        !locals
            .iter()
            .any(|(symbol, _)| symbol.is_interned_as("current-local-map"))
    );
    let loaded_keymap = target
        .buffer_object(source_id)
        .expect("restored buffer")
        .borrow()
        .keymap();
    assert_eq!(
        printed(&mut target, &loaded_keymap),
        "(keymap (122 . zz-dump-command))"
    );
    let mark_marker = target
        .buffer_mark_marker_id(source_id)
        .expect("the mark marker relation");
    let mark = mark_marker;
    assert_eq!(mark.buffer().map(|b| b.id), Some(source_id));
    assert_eq!(mark.position(), Some(1));
    assert_eq!(
        target
            .buffer_object(source_id)
            .expect("restored buffer")
            .mark_object(),
        Some(mark)
    );

    // The markers: one into the buffer with its insertion type, one
    // detached.
    let Kind::Marker(m1) = slots[1].kind() else {
        panic!("marker")
    };
    assert_eq!(m1.buffer().map(|b| b.id), Some(source_id));
    assert_eq!(m1.position(), Some(2));
    assert!(m1.insertion_type());
    let Kind::Marker(m2) = slots[2].kind() else {
        panic!("marker")
    };
    assert_eq!(m2.buffer().map(|b| b.id), None);
    assert_eq!(m2.position(), None);
    assert_eq!(
        target.buffer_marker_ids(source_id).len(),
        interp.buffer_marker_ids(source_id).len()
    );

    // The finalizers, in list order, with their functions.
    let Kind::Finalizer(f1) = slots[3].kind() else {
        panic!("finalizer")
    };
    let Kind::Finalizer(f2) = slots[4].kind() else {
        panic!("finalizer")
    };
    assert_eq!(target.finalizer_objects().len(), source_finalizers.len());
    assert_eq!(target.finalizer_objects(), vec![f1, f2]);
    assert_ne!(f1, source_finalizers[0]);
    assert_ne!(f2, source_finalizers[1]);
    assert_eq!(f1.function(), Value::symbol("car"));
    assert_eq!(f2.function(), Value::symbol("cdr"));

    // The frame is nilled: a dead frame object of its own, beside the
    // live initial frame of the loading process.  The terminal is nilled
    // likewise: a dead terminal beside the live initial one.
    let Kind::Frame(frame) = slots[5].kind() else {
        panic!("frame")
    };
    let state = frame.borrow();
    assert!(state.terminal.is_none());
    assert_eq!(frame.name.get(), Value::Nil);
    // The loading process's initial frame and terminal, which
    // pdumper_load's late hooks make after the load.
    start_loaded_process(&mut target);
    assert!(target.selected_frame().is_live());
    assert_ne!(frame, target.selected_frame());
    let Kind::Terminal(dead_terminal) = root(RootSlot::LocalTimeZoneRule).kind() else {
        panic!("terminal")
    };
    assert!(!dead_terminal.borrow().live);
    assert!(
        !target
            .terminals
            .iter()
            .any(|terminal| terminal.ptr_eq(&dead_terminal))
    );
    assert_ne!(
        Value::Terminal(dead_terminal),
        Value::Terminal(*target.terminals.first().expect("initial terminal"))
    );
    assert!(
        target
            .terminals
            .first()
            .expect("initial terminal")
            .borrow()
            .live
    );

    // The deleted overlay retains its properties without a holding buffer.
    let Kind::Overlay(ov) = slots[6].kind() else {
        panic!("overlay")
    };
    let overlay = ov;
    assert!(overlay.is_dead());
    assert_eq!(
        overlay.plist(),
        Value::list([Value::symbol("zz-prop"), Value::symbol("yes")])
    );
    assert_eq!(overlay.plist().word(), slots[8].word());
    assert!(ov.buffer().is_none());

    // The killed buffer is an object with no buffer behind it.
    let Kind::Buffer(killed) = slots[7].kind() else {
        panic!("killed buffer")
    };
    assert!(target.get_buffer_by_id(killed.id).is_none());
    assert!(!target.has_buffer_id(killed.id));
}

#[test]
fn image_refuses_buffers_with_overlays_as_gnu_does() {
    let mut interp = Interpreter::new();
    let mut env = crate::lisp::types::Env::new();
    let program = r#"
        (let ((buf (get-buffer-create "zz-overlaid")))
          (set-buffer buf)
          (insert "text")
          (make-overlay 1 3)
          buf)"#;
    let form = crate::lisp::reader::Reader::new(program)
        .read()
        .expect("setup parses")
        .expect("setup has a form");
    let buffer = interp.eval(&form, &mut env).expect("setup evaluates");
    let mut ctx = DumpContext::new(false, interp.main_thread());
    let result = write_image(
        &mut ctx,
        &interp,
        RootSource::Explicit(vec![(RootSlot::LoadsInProgress, buffer)]),
    );
    match result {
        Err(super::context::DumpError::Lisp(error))
            if matches!(error.kind(), LispErrorKind::Signal(_)) =>
        {
            let LispErrorKind::Signal(message) = error.kind() else {
                unreachable!()
            };
            assert_eq!(message, "dumping overlays is not yet implemented");
        }
        Err(super::context::DumpError::Lisp(other)) => panic!("other error: {other:?}"),
        Err(super::context::DumpError::Unsupported(unsupported)) => {
            panic!("unsupported: {}", unsupported.message)
        }
        Ok(_) => panic!("a buffer with a live overlay was dumped"),
    }
}

#[test]
fn image_carries_the_root_groups_as_pdumper_c_dumps_the_static_roots() {
    fn printed(interp: &mut Interpreter, value: &Value) -> String {
        let value = crate::lisp::native_comp::call_c_primitive(
            interp,
            &mut crate::lisp::types::Env::new(),
            "prin1-to-string",
            std::slice::from_ref(value),
        )
        .unwrap_or_else(|error| panic!("prin1-to-string: {error:?}"));
        string_like(&value).expect("a string").text
    }
    // A bare interpreter with state in the groups a fresh one leaves
    // empty: a second buffer, keys, a detached forwarded variable, a
    // charset with an alias, an ert test, a labeled restriction
    // in the current buffer, a fringe bitmap, a composition, a face.
    let mut interp = Interpreter::new();
    let mut env = crate::lisp::types::Env::new();
    let program = r#"
        (progn
          (get-buffer-create "zz-second")
          (define-fringe-bitmap 'zz-bitmap [1 2 3])
          (let ((ov (make-marker))) ov)
          (internal--labeled-narrow-to-region 1 1 'zz-label)
          (define-charset-alias 'zz-alias 'ascii)
          (let ((m (make-sparse-keymap)) (p (make-sparse-keymap)))
            (set-keymap-parent m p)
            (define-key p "\M-q" 'ignore)
            (define-key m "\C-c" 'car)
            (setq zz-image-child m zz-image-parent p))
          (put 'zz-test 'ert--test
               (record 'ert-test 'zz-test nil '(should t) nil :passed '(fast) "zz.el"))
          t)"#;
    // As in the ordinary reader, publish the names in the interpreter's
    // obarray before evaluation. That real image root owns the symbols
    // whose value cells hold the two maps.
    let form = crate::lisp::read_next_load_form(&mut interp, program, &mut 0, &mut env)
        .expect("setup parses")
        .expect("setup has a form");
    interp.eval(&form, &mut env).expect("setup evaluates");
    interp.keyboard_input.recent_keys = vec![Value::Integer(97), Value::symbol("f1")];
    interp.keyboard_input.command_keys = vec![Value::Integer(97)];
    interp.detached_forwarded_variables.insert(
        SymbolName::intern_str("zz-detached"),
        Value::list([Value::Integer(1)]),
    );
    // An ERT test is its symbol's `ert--test' property, which the
    // obarray carries; there is no registry group.
    let source_tests = interp.discovered_tests();
    assert_eq!(
        source_tests,
        vec![crate::compat::DiscoveredTest {
            name: "zz-test".into(),
            tags: vec!["fast".into()],
            expected_result: ":passed".into(),
        }]
    );
    interp
        .composition_states
        .push(crate::lisp::eval::CompositionState {
            components: Value::vector([Value::Integer(97), Value::Integer(98)]),
            relative: true,
            width: 2,
        });
    let source_groups = interp.dump_root_groups();
    let mut ctx = DumpContext::new(true, interp.main_thread());
    let summary = match write_image(&mut ctx, &interp, RootSource::Interpreter) {
        Ok(summary) => summary,
        Err(super::context::DumpError::Unsupported(unsupported)) => {
            ctx.print_paths_to_root(
                &mut interp,
                &mut crate::lisp::types::Env::new(),
                &unsupported.object,
            );
            panic!("unsupported object: {}", unsupported.message)
        }
        Err(super::context::DumpError::Lisp(error)) => panic!("dump failed: {error:?}"),
    };
    assert!(summary.hot_bytes > 0);
    let bytes = ctx.buffer().to_vec();
    // Capture the image before presentation. GNU print_prepare temporarily
    // binds escape flags, so prin1-to-string advances this interpreter's
    // binding IDs even though it restores the variables afterwards. The
    // remembered scalar values must come from the same pre-print snapshot.
    let source_printed = source_groups
        .iter()
        .map(|(slot, value)| (*slot, printed(&mut interp, value)))
        .collect::<Vec<_>>();
    assert!(
        source_printed
            .iter()
            .any(|(slot, text)| *slot == RootSlot::BufferAlist && text.contains("zz-second"))
    );
    let mut target = Interpreter::for_image();
    let image = load_image(&bytes, &mut target).unwrap_or_else(|error| panic!("load: {error:?}"));
    for (slot, _) in &source_groups {
        assert!(
            image.roots.iter().any(|(candidate, _)| candidate == slot),
            "root group {slot:?} is in the image"
        );
    }
    // Every group prints the same from the restored interpreter.
    let target_groups = target.dump_root_groups();
    for ((slot, source_text), (target_slot, target_value)) in
        source_printed.iter().zip(&target_groups)
    {
        assert_eq!(slot, target_slot);
        let target_text = printed(&mut target, target_value);
        assert_eq!(&target_text, source_text, "root group {slot:?}");
    }
    // The buffers behind the alist are live in the target, in order.
    assert_eq!(
        target
            .buffer_list
            .iter()
            .map(|(_, name)| *name)
            .collect::<Vec<_>>(),
        interp
            .buffer_list
            .iter()
            .map(|(_, name)| *name)
            .collect::<Vec<_>>()
    );
    assert!(target.find_buffer_id("zz-second").is_some());
    // Ordinary startup installs the decoded symbol cells after loading
    // the object graph. The Lisp probe needs the same second step.
    target
        .install_image(
            &image,
            crate::lisp::eval::PdumperLoadRecord {
                filename: "root-groups.pdmp".into(),
                load_time: std::time::Duration::ZERO,
                dump_size: bytes.len() as u64,
            },
        )
        .expect("install the dumped symbol cells");
    start_loaded_process(&mut target);
    assert_eq!(target.discovered_tests(), source_tests);
    // Actual Lisp roots carry both maps; the restored child shares the
    // parent's cons cells. Collection must preserve both while reachable.
    let form = crate::lisp::reader::Reader::new(
        r#"(progn (garbage-collect)
           (list (keymapp zz-image-child) (lookup-key zz-image-child "\C-c")
                 (keymapp (keymap-parent zz-image-child))
                 (lookup-key zz-image-child "\M-q")
                 (eq (keymap-parent zz-image-child) zz-image-parent)
                 (eq (nthcdr 2 zz-image-child) zz-image-parent)))"#,
    )
    .read()
    .expect("probe parses")
    .expect("a form");
    let answer = target
        .eval(&form, &mut crate::lisp::types::Env::new())
        .expect("restored maps remain live");
    assert_eq!(printed(&mut target, &answer), "(t car t ignore t t)");
}

#[test]
fn image_refuses_pending_transient_state_it_cannot_carry() {
    let mut interp = Interpreter::new();
    interp.pending_thread_events.push(Value::symbol("zz-event"));
    let mut ctx = DumpContext::new(false, interp.main_thread());
    match write_image(&mut ctx, &interp, RootSource::Interpreter) {
        Err(super::context::DumpError::Lisp(error))
            if matches!(error.kind(), LispErrorKind::Signal(_)) =>
        {
            let LispErrorKind::Signal(message) = error.kind() else {
                unreachable!()
            };
            assert_eq!(
                message,
                "cannot dump with 1 entries of pending_thread_events pending"
            );
        }
        Err(super::context::DumpError::Lisp(other)) => panic!("other error: {other:?}"),
        Err(super::context::DumpError::Unsupported(unsupported)) => {
            panic!("unsupported: {}", unsupported.message)
        }
        Ok(_) => panic!("pending transient state was dumped"),
    }
}

#[test]
fn closure_slot_graphs_survive_interpreter_cloning_and_dump_restoration() {
    let mut source = Interpreter::new();
    let arguments = Value::list([Value::symbol("parameter")]);
    let body = Value::list([Value::Nil]);
    let environment = Value::list([Value::T]);
    let documentation = Value::cons(Value::Nil, body);
    let closure = source
        .make_interpreted_closure(
            arguments,
            body,
            environment,
            documentation,
            Value::list([Value::symbol("interactive")]),
        )
        .expect("construct a six-slot closure");
    body.set_car(Value::list([Value::symbol("quote"), closure]))
        .expect("body cycle");
    documentation.set_car(closure).expect("documentation cycle");
    let malformed_arguments = Value::list([Value::Nil]);
    let malformed = source
        .make_interpreted_closure(
            malformed_arguments,
            Value::list([Value::Nil]),
            environment,
            Value::Nil,
            Value::Nil,
        )
        .expect("parameter validation is deferred until a call");
    malformed_arguments
        .set_car(malformed)
        .expect("parameter cycle");
    let root = Value::vector([
        closure,
        arguments,
        body,
        environment,
        documentation,
        malformed,
    ]);
    source.set_symbol_value_cell("closure-slot-graph", root);
    let clone = source.clone();
    let cloned = clone
        .symbol_value_cell("closure-slot-graph")
        .expect("cloned graph root");
    graph_matches(&root, &cloned, &mut HashMap::new())
        .expect("clone preserves slot sharing and cycles");
    let (mut target, _, restored) = load_graph_image(&mut source, "closure-slot-graph", root);
    graph_matches(&root, &restored, &mut HashMap::new())
        .expect("dump preserves slot sharing and cycles");
    let Kind::Vector(vector) = restored.kind() else {
        panic!("restored root vector")
    };
    let restored_closure = vector.get(0).expect("first vector slot");
    let returned = target
        .call_function_value(
            restored_closure,
            None,
            &[Value::Integer(19)],
            &mut crate::lisp::types::Env::new(),
        )
        .expect("call restored closure");
    assert_eq!(
        returned.word(),
        restored_closure.word(),
        "the stored body refers to the restored closure itself"
    );
}

#[test]
fn voided_builtin_cells_and_saved_subrs_survive_image_cloning_and_restoration() {
    fn check(interp: &mut Interpreter, saved: Value) {
        let mut env = crate::lisp::types::Env::new();
        assert!(interp.raw_function_binding("identity", &env).is_none());
        assert!(interp.raw_function_binding("if", &env).is_none());
        assert!(matches!(
            interp
                .raw_function_binding("car", &env)
                .map(|value| value.kind()),
            Some(Kind::BuiltinFunc(_))
        ));
        assert_eq!(
            interp
                .call_function_value(saved, None, &[Value::Integer(73)], &mut env)
                .expect("the saved subr remains callable"),
            Value::Integer(73),
        );
    }

    let mut source = Interpreter::new();
    let saved = source
        .raw_function_binding("identity", &crate::lisp::types::Env::new())
        .expect("defsubr installs identity");
    source.set_function_binding("identity", None);
    source.set_function_binding("if", None);
    // The whole process's image is written before the clone is made:
    // written after, it reaches a thread object the clone left (pseudovector
    // type 22).
    let graph = Value::vector([Value::symbol("identity"), Value::symbol("if"), saved]);
    source.set_symbol_value_cell("zz-void-cells", graph);
    let bytes = whole_image_bytes(&source);
    check(&mut source.deep_clone_image(), saved);

    let mut target = Interpreter::for_image();
    load_image_bytes_into(&bytes, &mut target, "zz-void-cells.pdmp");
    let restored = target
        .symbol_value("zz-void-cells")
        .expect("the image binds zz-void-cells");
    let Kind::Vector(restored) = restored.kind() else {
        panic!("the root remains a vector")
    };
    let restored_subr = restored.slots().nth(2).expect("saved subr slot");
    assert_eq!(restored_subr.word(), saved.word());
    check(&mut target, restored_subr);
}

#[test]
fn image_nilled_frames_preserve_address_identity_and_shared_references() {
    let mut source = Interpreter::new();
    let other = Interpreter::new();
    let first = source.selected_frame_value();
    let second = other.selected_frame_value();
    assert_ne!(first, second);
    let bytes = dump(
        &mut source,
        vec![(
            RootSlot::LoadsInProgress,
            Value::vector([first, second, first]),
        )],
    );
    let mut target = Interpreter::for_image();
    let image = load_image(&bytes, &mut target).expect("load nilled frames");
    let graph = image
        .roots
        .iter()
        .find(|(slot, _)| *slot == RootSlot::LoadsInProgress)
        .expect("root")
        .1;
    let Kind::Vector(slots) = graph.kind() else {
        panic!("frame vector")
    };
    let restored = slots.slots().collect::<Vec<_>>();
    assert_eq!(restored.len(), 3);
    assert_ne!(restored[0], restored[1]);
    assert_eq!(restored[0], restored[2]);
    // The loading process's own initial frame, which pdumper_load's late
    // hooks make after the load.
    start_loaded_process(&mut target);
    for value in restored {
        let Kind::Frame(frame) = value.kind() else {
            panic!("dead restored frame")
        };
        assert!(!frame.is_live());
        assert!(frame.name.get().is_nil());
        assert_ne!(frame, target.selected_frame());
    }
    assert_eq!(
        target.frame_states.len(),
        1,
        "nilled objects are not live frame roots"
    );
}

#[test]
fn inline_record_type_and_data_cycles_survive_clone_and_dump() {
    use crate::lisp::types::LispRecordRef;
    let mut source = Interpreter::new();
    let record = LispRecordRef::filled(Value::Nil, 3, Value::Nil);
    let object = Value::LispRecord(record);
    let descriptor = LispRecordRef::new(
        Value::symbol("record-descriptor"),
        &[Value::symbol("cycle-type"), object],
    );
    let shared = Value::vector([object, Value::LispRecord(descriptor)]);
    record.set(0, Value::LispRecord(descriptor));
    record.set(1, object);
    record.set(2, shared);
    record.set(3, shared);
    let root = Value::vector([object, shared, Value::LispRecord(descriptor)]);
    source.set_symbol_value_cell("inline-record-graph", root);
    let clone = source.deep_clone_image();
    let cloned = clone
        .symbol_value_cell("inline-record-graph")
        .expect("cloned root");
    graph_matches(&root, &cloned, &mut HashMap::new())
        .expect("clone preserves every record field and identity relation");
    assert_ne!(root.word(), cloned.word());
    let bytes = dump(&mut source, vec![(RootSlot::LoadsInProgress, root)]);
    let mut target = Interpreter::for_image();
    let image = load_image(&bytes, &mut target).expect("record graph loads");
    let restored = image
        .roots
        .iter()
        .find(|(slot, _)| *slot == RootSlot::LoadsInProgress)
        .expect("restored graph")
        .1;
    graph_matches(&root, &restored, &mut HashMap::new())
        .expect("type descriptors, cycles and shared fields relocate");
    let Kind::Vector(vector) = restored.kind() else {
        panic!("root vector")
    };
    let Kind::LispRecord(record) = vector.get(0).expect("record field").kind() else {
        panic!("inline record")
    };
    let words = record.identity() as *const usize;
    assert_eq!(unsafe { words.add(1).read() }, record.type_tag().word());
    assert_eq!(
        unsafe { words.add(2).read() },
        Value::LispRecord(record).word()
    );
    record.set(3, Value::Integer(101));
    assert_eq!(unsafe { words.add(4).read() }, Value::Integer(101).word());
}

#[test]
fn image_nilled_windows_are_dead_windows_of_their_own_in_the_new_process() {
    // pdumper.c:dump_vectorlike writes PVEC_WINDOW with
    // dump_nilled_pseudovec: every Lisp field nil, so the window a
    // variable of the dumped session held is a deleted window of the
    // process that loads the image -- `#<window 0>', on no frame, showing
    // no buffer -- beside the windows that process made for its first
    // frame.  The dumping process's id for it is no identity there: both
    // processes number their first windows alike.
    fn eval(interp: &mut Interpreter, source: &str) -> Value {
        let form = crate::lisp::reader::Reader::new(source)
            .read()
            .expect("the form parses")
            .expect("a form");
        interp
            .eval(&form, &mut crate::lisp::types::Env::new())
            .unwrap_or_else(|error| panic!("{source}: {error:?}"))
    }
    fn printed(interp: &mut Interpreter, value: &Value) -> String {
        let value = crate::lisp::native_comp::call_c_primitive(
            interp,
            &mut crate::lisp::types::Env::new(),
            "prin1-to-string",
            std::slice::from_ref(value),
        )
        .unwrap_or_else(|error| panic!("prin1-to-string: {error:?}"));
        string_like(&value).expect("a string").text
    }
    // The windows of the frames, as window.c walks them.
    fn frame_windows(interp: &Interpreter) -> Vec<Value> {
        crate::lisp::primitives::foreach_frame_window(interp)
            .iter()
            .map(|window| window.value())
            .collect()
    }
    let mut source = Interpreter::new();
    let selected = source.selected_window_value();
    let minibuffer = source.minibuffer_window_value();
    let dumped_numbers = [selected, minibuffer].map(|window| {
        crate::lisp::primitives::WindowRef::from_value(&window)
            .expect("a window of the dumping process")
            .sequence_number()
    });
    assert_ne!(selected, minibuffer);
    // The dumped selected window has a sequence number and a use time.
    let dumped = crate::lisp::primitives::WindowRef::from_value(&selected).expect("a window");
    assert!(dumped.sequence_number() > 0 && dumped.use_time() > 0);
    source.set_symbol_value_cell(
        "zz-windows",
        Value::vector([selected, minibuffer, selected]),
    );
    let bytes = whole_image_bytes(&source);

    let mut target = Interpreter::for_image();
    // A process made for an image makes its windows after the load
    // (init_window_once_for_pdumper, a late hook): none before.
    assert!(target.selected_window().is_none() && target.minibuf_window().is_none());
    assert!(frame_windows(&target).is_empty());

    load_image_bytes_into(&bytes, &mut target, "zz-windows.pdmp");
    // The loading process's own windows, its initial frame's, numbered
    // and printed as the dumped ones.
    let windows_before = frame_windows(&target);
    let [live_selected, live_minibuffer] = windows_before[..] else {
        panic!("the initial frame's two windows: {windows_before:?}")
    };
    let live_numbers = [live_selected, live_minibuffer].map(|window| {
        crate::lisp::primitives::WindowRef::from_value(&window)
            .expect("a window of the loading process")
            .sequence_number()
    });
    assert_eq!(live_numbers, dumped_numbers, "both processes number alike");
    let live_printed = printed(&mut source, &selected);
    let graph = target
        .symbol_value("zz-windows")
        .expect("the image binds zz-windows");
    let Kind::Vector(slots) = graph.kind() else {
        panic!("window vector")
    };
    let restored = slots.slots().collect::<Vec<_>>();
    assert_eq!(restored.len(), 3);
    assert_ne!(restored[0], restored[1]);
    assert_eq!(restored[0], restored[2], "one object for one window");

    // The late hook made them after the image region closed, as the
    // heap's objects: a collection keeps them, held by the frame list
    // and selected_frame.
    eval(&mut target, "(garbage-collect)");
    // The live windows are the selected and the minibuffer window, with
    // the dumped ones' numbers, and the frame's windows still; the
    // selected one prints as the dumped one did.
    assert_eq!(target.selected_window_value(), live_selected);
    assert_eq!(target.minibuffer_window_value(), live_minibuffer);
    let numbers = [live_selected, live_minibuffer].map(|window| {
        crate::lisp::primitives::WindowRef::from_value(&window)
            .expect("a live window")
            .sequence_number()
    });
    assert_eq!(numbers, live_numbers);
    assert_eq!(frame_windows(&target), windows_before);
    assert_eq!(printed(&mut target, &live_selected), live_printed);
    target.set_global_binding("d3-live", live_selected);
    assert_eq!(
        eval(
            &mut target,
            "(list (window-live-p d3-live) (window-valid-p d3-live) \
               (bufferp (window-buffer d3-live)) (framep (window-frame d3-live)) \
               (eq (selected-window) d3-live))"
        ),
        Value::list([Value::T, Value::T, Value::T, Value::T, Value::T])
    );

    let mut dead_windows = Vec::new();
    for dead in [restored[0], restored[1]] {
        let Kind::Window(window) = dead.kind() else {
            panic!("a restored window is a window")
        };
        assert_ne!(dead, live_selected);
        assert_ne!(dead, live_minibuffer);
        // An object of its own: no window of the frame's, and none the
        // dumping process made.
        assert!(!windows_before.contains(&dead));
        assert!(dead != selected && dead != minibuffer);
        assert!(frame_windows(&target).iter().all(|live| *live != dead));
        dead_windows.push(window);
        // Every Lisp field nil and the bits clear: no contents is what
        // says the window is deleted, the dumped minibuffer window's too.
        let handle = crate::lisp::primitives::WindowRef::from_value(&dead).expect("a window");
        assert!(handle.contents().is_nil());
        assert!(!handle.is_valid() && !handle.is_leaf() && !handle.is_internal());
        assert!(!handle.mini() && !handle.horizontal() && !handle.cursor_off_p());
        // No sequence number and no use time: the dumping process's are
        // not the nilled window's.
        assert_eq!((handle.sequence_number(), handle.use_time()), (0, 0));
        for (index, field) in handle.lisp_values().into_iter().enumerate() {
            assert!(field.is_nil(), "Lisp field {index} of a nilled window");
        }
        assert_eq!(printed(&mut target, &dead), "#<window 0>");
        target.set_global_binding("d3-dead", dead);
        // GNU's answers for the nilled window (window.c's WINDOWP,
        // WINDOW_VALID_P, WINDOW_LIVE_P, Fwindow_buffer's leaf test, and
        // decode_valid_window and decode_live_window's errors).
        let answers = eval(
            &mut target,
            "(list (windowp d3-dead) (window-live-p d3-dead) (window-valid-p d3-dead) \
               (window-buffer d3-dead) (type-of d3-dead) \
               (condition-case err (window-frame d3-dead) (error err)) \
               (condition-case err (window-parent d3-dead) (error err)) \
               (condition-case err (window-list-1 d3-dead t t) (error err)) \
               (condition-case err (window-parameter d3-dead 'x) (error err)) \
               (eq d3-dead (selected-window)) (equal d3-dead (selected-window)))",
        );
        assert_eq!(
            printed(&mut target, &answers),
            concat!(
                "(t nil nil nil window",
                " (wrong-type-argument window-valid-p #<window 0>)",
                " (wrong-type-argument window-valid-p #<window 0>)",
                " (wrong-type-argument window-live-p #<window 0>)",
                " nil nil nil)"
            )
        );
    }
    assert!(!dead_windows[0].ptr_eq(&dead_windows[1]));
    // The frame's windows are the live ones alone, the two dead windows
    // on no frame.
    assert_eq!(frame_windows(&target), windows_before);
    assert_eq!(
        target.frame_states.len(),
        1,
        "nilled objects are not live frame roots"
    );
}

#[test]
fn image_buffers_take_the_places_of_the_loading_process_buffers_of_their_ids() {
    // The image's buffers carry the ids the dumping process gave them,
    // and the process that loads the image made its own *scratch* and
    // *Messages*, with the same ids, before it read the image:
    // install_buffer puts the image's buffer in the place of the
    // process's.  GNU's process has no buffer of its own then (pdumper
    // loads before init_buffer), so what must hold is that the loaded
    // session sees the image's buffers alone -- current, in its window,
    // by name and in the list -- and that the replaced objects, which
    // nothing of the session names, select nothing.  The first window,
    // which the late hooks make after the load (make_initial_frame),
    // holds the image's *scratch*.  A buffer made after the load is a
    // new object.  The process is the one an image loads into, made for
    // one (pdumper.c:5650: a dump loads into a fresh process only).
    fn eval(interp: &mut Interpreter, source: &str) -> Value {
        let form = crate::lisp::reader::Reader::new(source)
            .read()
            .expect("the form parses")
            .expect("a form");
        interp
            .eval(&form, &mut crate::lisp::types::Env::new())
            .unwrap_or_else(|error| panic!("{source}: {error:?}"))
    }
    fn printed(interp: &mut Interpreter, value: &Value) -> String {
        let value = crate::lisp::native_comp::call_c_primitive(
            interp,
            &mut crate::lisp::types::Env::new(),
            "prin1-to-string",
            std::slice::from_ref(value),
        )
        .unwrap_or_else(|error| panic!("prin1-to-string: {error:?}"));
        string_like(&value).expect("a string").text
    }
    // The dumped session: its *scratch* with text, a base with a local
    // case-fold-search, its own syntax and case tables and an indirect
    // buffer, a killed buffer and a killed indirect buffer.
    let setup = r#"
      (let* ((scratch (current-buffer))
             (messages (get-buffer "*Messages*"))
             (base (get-buffer-create "t5-base"))
             (ind (make-indirect-buffer base "t5-ind"))
             (killed (get-buffer-create "t5-killed"))
             (kind (make-indirect-buffer base "t5-kind")))
        (save-current-buffer
          (set-buffer base)
          (insert "Base TEXT")
          (set (make-local-variable 'case-fold-search) nil)
          (let ((table (make-char-table 'syntax-table)))
            (set-char-table-parent table (standard-syntax-table))
            (modify-syntax-entry ?_ "w" table)
            (set-syntax-table table))
          (let ((table (copy-sequence (standard-case-table))))
            (aset table ?X ?y)
            (set-char-table-extra-slot table 0 nil)
            (set-char-table-extra-slot table 1 nil)
            (set-char-table-extra-slot table 2 nil)
            (set-case-table table)))
        (kill-buffer killed)
        (kill-buffer kind)
        (save-current-buffer (set-buffer scratch) (insert "image scratch"))
        (vector scratch messages base ind killed kind))"#;
    let mut source = Interpreter::new();
    let graph = eval(&mut source, setup);
    source.set_global_binding("t5-image", graph);
    let mut ctx = DumpContext::new(false, source.main_thread());
    if let Err(error) = write_image(&mut ctx, &source, RootSource::Interpreter) {
        match error {
            super::context::DumpError::Unsupported(unsupported) => {
                panic!("unsupported: {}", unsupported.message)
            }
            super::context::DumpError::Lisp(error) => panic!("dump: {error:?}"),
        }
    }
    let bytes = ctx.buffer().to_vec();

    let mut target = Interpreter::for_image();
    // The loading process's own first buffers, with the ids of the
    // image's *scratch* and *Messages*.
    let own_scratch = target
        .buffer_object(target.current_buffer_id())
        .expect("the process's *scratch*");
    let own_messages = target.buffer_object(1).expect("the process's *Messages*");
    let image = load_image(&bytes, &mut target).unwrap_or_else(|error| panic!("load: {error:?}"));
    target
        .install_image(
            &image,
            crate::lisp::eval::PdumperLoadRecord {
                filename: "t5.pdmp".into(),
                load_time: std::time::Duration::ZERO,
                dump_size: bytes.len() as u64,
            },
        )
        .expect("install the image's symbols");
    run_load_hooks(&mut target);
    target
        .init_after_pdump_load()
        .expect("initialize the loaded process");
    let Some(Kind::Vector(loaded)) = target.symbol_value("t5-image").map(|value| value.kind())
    else {
        panic!("the image's vector")
    };
    let loaded = loaded.slots().collect::<Vec<_>>();
    for (index, own) in [own_scratch, own_messages].into_iter().enumerate() {
        assert_ne!(
            loaded[index],
            Value::Buffer(own),
            "the image's buffer is its own"
        );
    }
    target.set_global_binding("t5-own-scratch", Value::Buffer(own_scratch));
    target.set_global_binding("t5-own-messages", Value::Buffer(own_messages));
    let probe = r#"
      (let ((scratch (aref t5-image 0)) (messages (aref t5-image 1))
            (base (aref t5-image 2)) (ind (aref t5-image 3))
            (killed (aref t5-image 4)) (kind (aref t5-image 5))
            (live (function (lambda (b) (and (memq b (buffer-list)) t))))
            (selects (function (lambda (b)
                                 (condition-case err
                                     (save-current-buffer (set-buffer b) (buffer-string))
                                   (error err))))))
        (list
         (list (eq scratch (current-buffer)) (eq scratch (window-buffer (selected-window)))
               (eq scratch (get-buffer "*scratch*")) (eq messages (get-buffer "*Messages*"))
               (funcall live scratch) (buffer-live-p scratch) (funcall selects scratch))
         (list (buffer-name base) (funcall selects base) (funcall live base)
               (save-current-buffer
                 (set-buffer base)
                 (list case-fold-search (local-variable-p 'case-fold-search)
                       (char-syntax ?_) (downcase ?X) (downcase ?Y))))
         (list (buffer-name ind) (eq (buffer-base-buffer ind) base) (funcall live ind)
               (funcall selects ind)
               (save-current-buffer
                 (set-buffer ind)
                 (list case-fold-search (char-syntax ?_) (downcase ?X))))
         (mapcar (function (lambda (b) (list (bufferp b) (buffer-name b) (funcall live b)
                                            (funcall selects b))))
                 (list killed kind t5-own-scratch t5-own-messages))
         (list (eq t5-own-scratch (current-buffer))
               (eq t5-own-scratch (window-buffer (selected-window))))))"#;
    let expected = |text: &str| {
        [
            "((t t t t t t \"image scratch\")".to_string(),
            format!(" (\"t5-base\" \"{text}\" t (nil t 119 121 121))"),
            format!(" (\"t5-ind\" t t \"{text}\" (t 95 120))"),
            " ((t nil nil (error \"Selecting deleted buffer\"))".to_string(),
            " (t nil nil (error \"Selecting deleted buffer\"))".to_string(),
            " (t nil nil (error \"Selecting deleted buffer\"))".to_string(),
            " (t nil nil (error \"Selecting deleted buffer\")))".to_string(),
            " (nil nil))".to_string(),
        ]
        .concat()
    };
    let answer = eval(&mut target, probe);
    assert_eq!(
        printed(&mut target, &answer),
        expected("Base TEXT"),
        "the image process"
    );
    // The loaded indirect buffer's text is its base object's
    // own_text, as the loader's share_text_of points it, and the
    // byte positions of each are its text's.
    let (Kind::Buffer(base), Kind::Buffer(ind)) = (loaded[2].kind(), loaded[3].kind()) else {
        panic!("the image's base and indirect buffers")
    };
    // The base's point stands after its insertion, the indirect
    // buffer's where it was made.
    for (buffer, bytes) in [(base, (10, 1, 10)), (ind, (1, 1, 10))] {
        assert!(
            buffer
                .borrow()
                .text_owner()
                .is_some_and(|owner| owner.ptr_eq(&base)),
            "the base's own_text"
        );
        assert_eq!(
            buffer.borrow().position_bytes_stored(),
            bytes,
            "the image process"
        );
    }
    // An edit through the indirect buffer is the base's, and every
    // answer is the same after a collection; a buffer made after the
    // load is none of the image's or the process's.
    eval(
        &mut target,
        "(save-current-buffer (set-buffer (aref t5-image 3)) (goto-char (point-max)) (insert \"!\"))",
    );
    eval(&mut target, "(garbage-collect)");
    let answer = eval(&mut target, probe);
    assert_eq!(
        printed(&mut target, &answer),
        expected("Base TEXT!"),
        "after a collection"
    );
    let fresh = eval(
        &mut target,
        r#"(let ((fresh (get-buffer-create "t5-fresh")))
             (save-current-buffer (set-buffer fresh) (insert "fresh"))
             (list (buffer-name fresh) (buffer-live-p fresh)
                   (let ((same nil) (tail (append t5-image (list t5-own-scratch t5-own-messages))))
                     (while tail (if (eq (car tail) fresh) (setq same t)) (setq tail (cdr tail)))
                     same)
                   (save-current-buffer (set-buffer (aref t5-image 0)) (buffer-string))))"#,
    );
    assert_eq!(
        printed(&mut target, &fresh),
        "(\"t5-fresh\" t nil \"image scratch\")"
    );
}

#[test]
fn image_killed_buffers_and_the_buffers_image_buffers_replace_are_not_live() {
    // buffer.c's BUFFER_LIVE_P is a non-nil name.  pdumper.c dumps a
    // killed buffer with its nil name, so the process that loads the
    // image has it killed: GNU's buffer-live-p answers nil for it.  The
    // loading process's own buffer that an image's buffer of the same id
    // replaces is a buffer nothing of the session names, and answers as
    // a killed one too, so that a buffer is live exactly while it is
    // registered.
    fn eval(interp: &mut Interpreter, source: &str) -> Value {
        let form = crate::lisp::reader::Reader::new(source)
            .read()
            .expect("the form parses")
            .expect("a form");
        interp
            .eval(&form, &mut crate::lisp::types::Env::new())
            .unwrap_or_else(|error| panic!("{source}: {error:?}"))
    }
    fn printed(interp: &mut Interpreter, value: &Value) -> String {
        let value = crate::lisp::native_comp::call_c_primitive(
            interp,
            &mut crate::lisp::types::Env::new(),
            "prin1-to-string",
            std::slice::from_ref(value),
        )
        .unwrap_or_else(|error| panic!("prin1-to-string: {error:?}"));
        string_like(&value).expect("a string").text
    }
    let mut source = Interpreter::new();
    let graph = eval(
        &mut source,
        r#"(let ((killed (get-buffer-create "t5-killed"))
                 (kind (make-indirect-buffer (get-buffer-create "t5-base") "t5-kind")))
             (kill-buffer killed)
             (kill-buffer kind)
             (vector (current-buffer) killed kind))"#,
    );
    source.set_global_binding("t5-image", graph);
    let mut ctx = DumpContext::new(false, source.main_thread());
    if let Err(error) = write_image(&mut ctx, &source, RootSource::Interpreter) {
        match error {
            super::context::DumpError::Unsupported(unsupported) => {
                panic!("unsupported: {}", unsupported.message)
            }
            super::context::DumpError::Lisp(error) => panic!("dump: {error:?}"),
        }
    }
    let bytes = ctx.buffer().to_vec();
    let mut target = Interpreter::for_image();
    let own_scratch = target
        .buffer_object(target.current_buffer_id())
        .expect("the process's *scratch*");
    let image = load_image(&bytes, &mut target).unwrap_or_else(|error| panic!("load: {error:?}"));
    target
        .install_image(
            &image,
            crate::lisp::eval::PdumperLoadRecord {
                filename: "t5-killed.pdmp".into(),
                load_time: std::time::Duration::ZERO,
                dump_size: bytes.len() as u64,
            },
        )
        .expect("install the image's symbols");
    run_load_hooks(&mut target);
    target
        .init_after_pdump_load()
        .expect("initialize the loaded process");
    target.set_global_binding("t5-own-scratch", Value::Buffer(own_scratch));
    let probe = r#"
      (cons (list (buffer-live-p (aref t5-image 0)) (eq (aref t5-image 0) (current-buffer)))
            (mapcar (function (lambda (b)
                                (list (bufferp b) (buffer-live-p b) (buffer-name b)
                                      (condition-case err (set-buffer b) (error err))
                                      (condition-case err
                                          (save-current-buffer (set-buffer b) (buffer-string))
                                        (error err)))))
                    (list (aref t5-image 1) (aref t5-image 2) t5-own-scratch)))"#;
    let killed = "(t nil nil (error \"Selecting deleted buffer\") \
                  (error \"Selecting deleted buffer\"))";
    let expected = format!("((t t) {killed} {killed} {killed})");
    for step in ["before", "after a collection"] {
        let answer = eval(&mut target, probe);
        assert_eq!(printed(&mut target, &answer), expected, "{step}");
        eval(&mut target, "(garbage-collect)");
    }
    assert!(!own_scratch.is_live());
    assert!(target.current_buffer().is_live());
}

#[test]
fn image_buffers_hold_the_images_standard_tables_or_their_own() {
    // pdumper.c:dump_buffer writes each of the buffer's char-table words,
    // the standard tables' too, so a loaded buffer holds the image's
    // standard tables (the objects standard-syntax-table and the others
    // answer in the loaded session) or its own.
    fn eval(interp: &mut Interpreter, source: &str) -> Value {
        let form = crate::lisp::reader::Reader::new(source)
            .read()
            .expect("the form parses")
            .expect("a form");
        interp
            .eval(&form, &mut crate::lisp::types::Env::new())
            .unwrap_or_else(|error| panic!("{source}: {error:?}"))
    }
    let mut source = Interpreter::new();
    let graph = eval(
        &mut source,
        r#"(progn
             (standard-category-table)
             (let ((plain (get-buffer-create "tt-plain"))
                   (own (get-buffer-create "tt-own")))
               (save-current-buffer
                 (set-buffer own)
                 (set-syntax-table (make-char-table 'syntax-table))
                 (set-category-table (make-category-table)))
               (vector plain own)))"#,
    );
    source.set_global_binding("tt-image", graph);
    let mut ctx = DumpContext::new(false, source.main_thread());
    if let Err(error) = write_image(&mut ctx, &source, RootSource::Interpreter) {
        match error {
            super::context::DumpError::Unsupported(unsupported) => {
                panic!("unsupported: {}", unsupported.message)
            }
            super::context::DumpError::Lisp(error) => panic!("dump: {error:?}"),
        }
    }
    let bytes = ctx.buffer().to_vec();
    let mut target = Interpreter::for_image();
    let image = load_image(&bytes, &mut target).unwrap_or_else(|error| panic!("load: {error:?}"));
    target
        .install_image(
            &image,
            crate::lisp::eval::PdumperLoadRecord {
                filename: "tt.pdmp".into(),
                load_time: std::time::Duration::ZERO,
                dump_size: bytes.len() as u64,
            },
        )
        .expect("install the image's symbols");
    run_load_hooks(&mut target);
    target
        .init_after_pdump_load()
        .expect("initialize the loaded process");
    let answer = eval(
        &mut target,
        r#"(let ((plain (aref tt-image 0)) (own (aref tt-image 1))
                 (tables (function (lambda (b)
                                     (save-current-buffer
                                       (set-buffer b)
                                       (list (syntax-table) (category-table)
                                             (current-case-table)))))))
             (list (equal (funcall tables plain)
                          (list (standard-syntax-table) (standard-category-table)
                                (standard-case-table)))
                   (mapcar (function (lambda (pair) (eq (car pair) (cdr pair))))
                           (list (cons (car (funcall tables plain)) (standard-syntax-table))
                                 (cons (nth 1 (funcall tables plain)) (standard-category-table))
                                 (cons (nth 2 (funcall tables plain)) (standard-case-table))
                                 (cons (car (funcall tables own)) (standard-syntax-table))
                                 (cons (nth 1 (funcall tables own)) (standard-category-table))
                                 (cons (nth 2 (funcall tables own)) (standard-case-table))))
                   (char-table-subtype (car (funcall tables own)))))"#,
    );
    assert_eq!(
        answer,
        Value::list([
            Value::T,
            Value::list([
                Value::T,
                Value::T,
                Value::T,
                Value::Nil,
                Value::Nil,
                Value::T
            ]),
            Value::symbol("syntax-table"),
        ])
    );
}

#[test]
fn image_carries_inhibit_changing_match_data_s_c_variable() {
    // search.c's Vinhibit_changing_match_data is staticpro'd: the image
    // carries the C variable's value, which a forwarded symbol shares and
    // a symbol `makunbound' made plain does not, and the loaded process's
    // matchers read it.
    fn eval(interp: &mut Interpreter, source: &str) -> Value {
        let form = crate::lisp::reader::Reader::new(source)
            .read()
            .expect("the form parses")
            .expect("a form");
        interp
            .eval(&form, &mut crate::lisp::types::Env::new())
            .unwrap_or_else(|error| panic!("{source}: {error:?}"))
    }
    for detached in [false, true] {
        let mut source = Interpreter::new();
        if detached {
            eval(&mut source, "(makunbound 'inhibit-changing-match-data)");
        }
        eval(&mut source, "(setq inhibit-changing-match-data 'set)");
        assert_eq!(
            source.inhibit_changing_match_data(),
            if detached {
                Value::Nil
            } else {
                Value::symbol("set")
            }
        );
        let mut ctx = DumpContext::new(false, source.main_thread());
        if let Err(error) = write_image(&mut ctx, &source, RootSource::Interpreter) {
            match error {
                super::context::DumpError::Unsupported(unsupported) => {
                    panic!("unsupported: {}", unsupported.message)
                }
                super::context::DumpError::Lisp(error) => panic!("dump: {error:?}"),
            }
        }
        let bytes = ctx.buffer().to_vec();
        let mut target = Interpreter::for_image();
        let image =
            load_image(&bytes, &mut target).unwrap_or_else(|error| panic!("load: {error:?}"));
        target
            .install_image(
                &image,
                crate::lisp::eval::PdumperLoadRecord {
                    filename: "icmd.pdmp".into(),
                    load_time: std::time::Duration::ZERO,
                    dump_size: bytes.len() as u64,
                },
            )
            .expect("install the image's symbols");
        run_load_hooks(&mut target);
        target
            .init_after_pdump_load()
            .expect("initialize the loaded process");
        let answer = eval(
            &mut target,
            r#"(progn (set-match-data '(0 0))
                      (list (string-match "b" "abc") (match-data) inhibit-changing-match-data))"#,
        );
        let match_data = if detached {
            Value::list([Value::Integer(1), Value::Integer(2)])
        } else {
            Value::list([Value::Integer(0), Value::Integer(0)])
        };
        assert_eq!(
            answer,
            Value::list([Value::Integer(1), match_data, Value::symbol("set")]),
            "detached {detached}"
        );
    }
}

#[test]
fn image_refills_the_buffer_local_c_variables_from_the_current_buffer() {
    // search.c's Vcase_fold_search and syntax.c's
    // parse_sexp_lookup_properties are C variables the image does not
    // carry: the process that loads it fills them from the current
    // buffer's bindings, its own or the defaults, as set_buffer_internal_2
    // and the loaded symbols leave them.
    fn eval(interp: &mut Interpreter, source: &str) -> Value {
        let form = crate::lisp::reader::Reader::new(source)
            .read()
            .expect("the form parses")
            .expect("a form");
        interp
            .eval(&form, &mut crate::lisp::types::Env::new())
            .unwrap_or_else(|error| panic!("{source}: {error:?}"))
    }
    let mut source = Interpreter::new();
    eval(
        &mut source,
        r#"(progn
             (set-default 'case-fold-search t)
             (set (make-local-variable 'parse-sexp-lookup-properties) t)
             (save-current-buffer
               (set-buffer (get-buffer-create "cv-folding"))
               (set (make-local-variable 'case-fold-search) nil)))"#,
    );
    assert!(source.case_fold_search_active() && source.parse_sexp_lookup_properties());
    let mut ctx = DumpContext::new(false, source.main_thread());
    if let Err(error) = write_image(&mut ctx, &source, RootSource::Interpreter) {
        match error {
            super::context::DumpError::Unsupported(unsupported) => {
                panic!("unsupported: {}", unsupported.message)
            }
            super::context::DumpError::Lisp(error) => panic!("dump: {error:?}"),
        }
    }
    let bytes = ctx.buffer().to_vec();
    let mut target = Interpreter::for_image();
    // The loading process's own words are as static storage starts them
    // (its syms_of_* steps do not run): nil and false, so each value
    // below is one the load set.
    assert!(!target.case_fold_search_active() && !target.parse_sexp_lookup_properties());
    let image = load_image(&bytes, &mut target).unwrap_or_else(|error| panic!("load: {error:?}"));
    target
        .install_image(
            &image,
            crate::lisp::eval::PdumperLoadRecord {
                filename: "cv.pdmp".into(),
                load_time: std::time::Duration::ZERO,
                dump_size: bytes.len() as u64,
            },
        )
        .expect("install the image's symbols");
    run_load_hooks(&mut target);
    target
        .init_after_pdump_load()
        .expect("initialize the loaded process");
    assert!(target.case_fold_search_active());
    assert!(target.parse_sexp_lookup_properties());
    let answer = eval(
        &mut target,
        r#"(list (string-match "abc" "ABC")
                 (save-current-buffer (set-buffer "cv-folding") (string-match "abc" "ABC"))
                 (string-match "abc" "ABC"))"#,
    );
    assert_eq!(
        answer,
        Value::list([Value::Integer(0), Value::Nil, Value::Integer(0)])
    );
    assert!(target.parse_sexp_lookup_properties());
}

/// The image's root value for SLOT, as the load installed it.
fn loaded_root(image: &super::load::LoadedImage, slot: RootSlot) -> Value {
    image
        .roots
        .iter()
        .find(|(root, _)| *root == slot)
        .map(|(_, value)| *value)
        .expect("the root was installed")
}

fn cons_address(value: Value) -> usize {
    let Kind::Cons(cell) = value.kind() else {
        panic!("not a cons: {value}");
    };
    cell.as_ptr() as usize
}

// Each step in a frame of its own, the stack below cleared after it, so
// that no stale word keeps what the step made or let go.
#[inline(never)]
/// What pdumper_load runs after it installs an image, which a test that
/// installs one itself runs as well: the dump hooks, then the late hooks
/// (the first kboard, the initial terminal, frame and windows).
fn run_load_hooks(target: &mut Interpreter) {
    target.run_dump_hooks().expect("pdumper_load's dump hooks");
    target
        .run_late_dump_hooks()
        .expect("pdumper_load's late hooks");
}

/// `run_load_hooks', then init_keyboard, the init step of emacs.c:main
/// (2555) that names the first kboard current, for a test that runs
/// Lisp in the loaded process without the other init steps
/// (init_after_pdump_load).
fn start_loaded_process(target: &mut Interpreter) {
    run_load_hooks(target);
    target.init_keyboard().expect("init_keyboard");
}

fn lisp_step(interp: &mut Interpreter, source: &str) -> Value {
    let value = crate::test_support::eval_lisp(interp, &mut crate::lisp::types::Env::new(), source)
        .expect("evaluate the test's Lisp");
    crate::lisp::alloc::clobber_stack();
    value
}

/// The load of a_mapped_cons_nothing_reaches_stays_as_a_dumped_one_does's
/// image, a whole process's whose variable holds the graph, in a frame of
/// its own: the inner list goes to the variable, and its address comes
/// back complemented, a word the conservative scan does not take for a
/// reference.
#[inline(never)]
fn load_inner_list() -> (Interpreter, usize) {
    let mut interp = Interpreter::new();
    let graph = Value::list([Value::Integer(1), Value::list([Value::Integer(2)])]);
    interp.set_symbol_value_cell("zz-dump-inner", graph);
    let (mut target, _) = load_whole_image_with_header(&interp, "zz-inner.pdmp");
    let inner = target
        .symbol_value("zz-dump-inner")
        .expect("the image binds zz-dump-inner")
        .cdr()
        .and_then(|rest| rest.car())
        .expect("the inner list");
    assert!(
        crate::lisp::alloc::cons_is_mapped(cons_address(inner)),
        "the inner list is a cell of the image"
    );
    target.select_symbol_owner();
    target.set_symbol_value_cell("zz-dump-inner", inner);
    let complement = !cons_address(inner);
    (target, complement)
}

#[test]
fn a_mapped_cons_nothing_reaches_stays_as_a_dumped_one_does() {
    // alloc.c's sweeps iterate the heap's own blocks: a dumped object is
    // never swept or freed, dead or not (pdumper.h's pdumper_object_p),
    // and nothing reads its fields again.  A mapped cons nothing reaches
    // stays where the image is, its words as they were, and is no longer
    // an object a word can name (it was not marked last); a heap cons only
    // that cell holds is collected without the verifier taking the dead
    // cell's field for a live one's.
    let (mut target, complement) = load_inner_list();
    crate::lisp::alloc::clobber_stack();
    lisp_step(
        &mut target,
        "(progn
           (setq zz-dump-witness (make-hash-table :test 'eq :weakness 'key))
           (puthash zz-dump-inner t zz-dump-witness)
           (setcar zz-dump-inner (list 'fresh (make-string 3 ?x)))
           (setq zz-dump-inner nil load-path nil)
           nil)",
    );
    let witnessed = lisp_step(
        &mut target,
        "(progn (garbage-collect) (garbage-collect) (hash-table-count zz-dump-witness))",
    );
    assert_eq!(
        witnessed,
        Value::Integer(0),
        "nothing reaches the inner list"
    );
    // SAFETY: a cell of a mapped block, which stays where it is; only its
    // words are read, the car's tag alone and whether the cdr is nil.
    let cell = unsafe { &*(!complement as *const crate::lisp::types::ConsCell) };
    assert!(
        cell.car.get().is_cons() && cell.cdr.get().is_nil(),
        "the mapped cell keeps its words: the list the test set, then nil"
    );
    assert!(
        !crate::lisp::alloc::cons_allocated_at(!complement),
        "a word no longer names the dead mapped cell"
    );
}

#[test]
fn a_mapped_cons_keeps_the_heap_object_it_holds() {
    // A dumped object a root reaches is marked (pdumper_set_marked) and
    // traced, so a heap object stored into it lives through collections.
    let mut interp = Interpreter::new();
    let graph = Value::list([Value::Integer(1), Value::Integer(2)]);
    let (mut target, image, list) = load_graph_image(&mut interp, "zz-dump-list", graph);
    assert!(
        crate::lisp::alloc::cons_is_mapped(cons_address(list)),
        "the list is the image's"
    );
    drop(image);
    lisp_step(
        &mut target,
        "(progn
           (setq zz-dump-witness (make-hash-table :test 'eq :weakness 'key))
           (let ((fresh (make-string 3 ?y)))
             (puthash fresh t zz-dump-witness)
             (setcar zz-dump-list fresh))
           nil)",
    );
    let kept = lisp_step(
        &mut target,
        "(progn (garbage-collect) (garbage-collect) (garbage-collect)
           (hash-table-count zz-dump-witness))",
    );
    assert_eq!(
        kept,
        Value::Integer(1),
        "the string the mapped cell holds lives"
    );
}

/// A stale stack word naming the mapped cons at the complemented ADDRESS,
/// in a frame of its own while a collection runs (the conservative scan
/// reads it as it reads any word).
#[inline(never)]
fn collect_with_a_stale_word(target: &mut Interpreter, complement: usize) -> Value {
    // SAFETY: the address of a cons of a mapped block, which stays where
    // it is; this handle is only a word on the stack for the scan.
    let stale = Value::Cons(unsafe {
        crate::lisp::alloc::ConsRef::from_raw(!complement as *const crate::lisp::types::ConsCell)
    });
    std::hint::black_box(&stale);
    let answer = lisp_step(
        target,
        "(progn (garbage-collect) (hash-table-count zz-dump-witness))",
    );
    std::hint::black_box(&stale);
    answer
}

#[test]
fn a_stale_word_does_not_bring_back_a_dead_mapped_cons() {
    // pdumper_find_object_type_impl: the conservative scan takes a word
    // for a dumped object only if the last collection marked it.  A dead
    // mapped cons whose car held a heap list, freed since, is named again
    // by a stack word: taken for an object, it would be marked, and its car
    // traced into the freed cell (a checked build's "marking a free cons",
    // or a fault when the cell's block has been given back).
    let (mut target, complement) = load_inner_list();
    crate::lisp::alloc::clobber_stack();
    lisp_step(
        &mut target,
        "(progn
           (setq zz-dump-witness (make-hash-table :test 'eq :weakness 'key))
           (let ((fresh (list 'fresh (make-string 3 ?x))))
             (puthash fresh t zz-dump-witness)
             (setcar zz-dump-inner fresh))
           (setq zz-dump-inner nil load-path nil)
           nil)",
    );
    let freed = lisp_step(
        &mut target,
        "(progn (garbage-collect) (garbage-collect) (hash-table-count zz-dump-witness))",
    );
    assert_eq!(
        freed,
        Value::Integer(0),
        "the heap list only the dead cell held is freed"
    );
    let after = collect_with_a_stale_word(&mut target, complement);
    assert_eq!(
        after,
        Value::Integer(0),
        "the collection with the stale word completes"
    );
    // Whether or not the freed cell was made again since, the scan did not
    // take the word: the collection left the dead cell unmarked.
    assert!(
        !crate::lisp::alloc::DUMP.marked_last(!complement),
        "the stale word brought the dead mapped cons back"
    );
}

/// The image of a process whose variable `zz-dump-list' holds one list,
/// (TAG 1 2), loaded into a process made for one.
fn interpreter_with_mapped_list(tag: i64) -> Interpreter {
    let mut interp = Interpreter::new();
    let graph = Value::list([Value::Integer(tag), Value::Integer(1), Value::Integer(2)]);
    let (target, _, list) = load_graph_image(&mut interp, "zz-dump-list", graph);
    assert!(
        crate::lisp::alloc::cons_is_mapped(cons_address(list)),
        "the list is the image's"
    );
    target.select_symbol_owner();
    target
}

#[test]
fn each_mapped_image_has_its_own_marks_in_sequence_and_at_once() {
    // dump_private's bitsets are an image's: each load enters its own
    // region, no region overlaps another, and an image stays mapped for
    // the process's life, so a later one never sees an earlier one's
    // bits.  Two interpreters one after the other, then two alive at
    // once, each collecting with the other's image mapped.  The runtime
    // is this thread's throughout, so no other test's load comes between.
    let _runtime = crate::Runtime::lock();
    let before = crate::lisp::alloc::DUMP.regions_listed();
    let first = interpreter_with_mapped_list(10);
    drop(first);
    let mut second = interpreter_with_mapped_list(20);
    assert_eq!(crate::lisp::alloc::DUMP.regions_listed(), before + 2);
    assert_eq!(
        lisp_step(
            &mut second,
            "(progn (garbage-collect) (garbage-collect) zz-dump-list)"
        )
        .to_string(),
        "(20 1 2)"
    );
    let mut third = interpreter_with_mapped_list(30);
    assert_eq!(crate::lisp::alloc::DUMP.regions_listed(), before + 3);
    for _ in 0..2 {
        assert_eq!(
            lisp_step(&mut third, "(progn (garbage-collect) zz-dump-list)").to_string(),
            "(30 1 2)"
        );
        assert_eq!(
            lisp_step(&mut second, "(progn (garbage-collect) zz-dump-list)").to_string(),
            "(20 1 2)"
        );
    }
}

/// The load of an image whose root lists an uninterned symbol, in a frame
/// of its own: the loaded symbol, which the load rebuilds in one of its
/// own blocks, goes to a variable of TARGET.  The symbol's name is the
/// empty string, the process's own (alloc.c's empty_multibyte_string),
/// not a string of the image's blocks, so the image writes the symbol
/// as a record, as it maps every other uninterned symbol.
#[inline(never)]
fn load_uninterned_symbol() -> Interpreter {
    let mut interp = Interpreter::new();
    let symbol = crate::lisp::primitives::call(
        &mut interp,
        "make-symbol",
        &[Value::string("")],
        &mut crate::lisp::types::Env::new(),
    )
    .expect("make a symbol");
    let graph = Value::list([symbol]);
    interp.set_symbol_value_cell("zz-rebuilt-symbol", graph);
    // pdumper_load's region: what the load allocates is the image's, in
    // blocks of its own.
    let (mut target, _) = load_whole_image_with_header(&interp, "zz-rebuilt.pdmp");
    let loaded = target
        .symbol_value("zz-rebuilt-symbol")
        .expect("the image binds zz-rebuilt-symbol")
        .car()
        .expect("the symbol");
    let Kind::Symbol(name) = loaded.kind() else {
        panic!("not a symbol: {loaded}");
    };
    assert!(
        crate::lisp::alloc::symbol_is_rebuilt(name.identity_ptr()),
        "the load rebuilt the uninterned symbol in a block of its own"
    );
    assert!(!name.is_marked(), "a rebuilt symbol is made unmarked");
    target.select_symbol_owner();
    target.set_symbol_value_cell("zz-rebuilt-symbol", loaded);
    target
}

#[test]
fn a_rebuilt_symbol_s_block_is_swept_at_every_collection() {
    // alloc.c sweeps every symbol block that is not its dump at every
    // collection: sweep_symbols clears the gcmarkbit of each symbol it
    // keeps and frees each one that is not marked.  A symbol the load
    // rebuilt is such a symbol: kept, and unmarked again, while a variable
    // holds it through several collections, and freed by the first one
    // after nothing does.
    let _runtime = crate::Runtime::lock();
    let mut target = load_uninterned_symbol();
    crate::lisp::alloc::clobber_stack();
    lisp_step(
        &mut target,
        "(progn
           (setq zz-rebuilt-witness (make-hash-table :test 'eq :weakness 'key))
           (puthash zz-rebuilt-symbol t zz-rebuilt-witness)
           (setq load-path nil)
           nil)",
    );
    for _ in 0..3 {
        assert_eq!(
            lisp_step(
                &mut target,
                "(progn (garbage-collect) (hash-table-count zz-rebuilt-witness))"
            ),
            Value::Integer(1),
            "the rebuilt symbol a variable holds is kept"
        );
        assert!(
            crate::lisp::alloc::every_mark_bit_clear(),
            "the sweep left no rebuilt symbol marked"
        );
    }
    assert_eq!(
        lisp_step(&mut target, "(symbol-name zz-rebuilt-symbol)").to_string(),
        "\"\""
    );
    lisp_step(&mut target, "(progn (setq zz-rebuilt-symbol nil) nil)");
    assert_eq!(
        lisp_step(
            &mut target,
            "(progn (garbage-collect) (hash-table-count zz-rebuilt-witness))"
        ),
        Value::Integer(0),
        "the rebuilt symbol nothing holds is freed by the next collection"
    );
}

#[test]
fn the_unused_cells_of_the_image_s_last_symbol_block_are_free() {
    // The image's symbols are cells of its blocks where it is mapped, as
    // many as it holds, and nothing is written for one of them.  The
    // cells after the last, to the end of its block, are free cells:
    // their function is dead_object (), alloc.c's free symbol, which
    // live_symbol_holding takes for no symbol.
    let _runtime = crate::Runtime::lock();
    let mut interp = Interpreter::new();
    let graph = Value::list(
        (0..5).map(|index| Value::symbol(format!("zz-mapped-symbol-{index}").as_str())),
    );
    let bytes = dump(&mut interp, vec![(RootSlot::LoadsInProgress, graph)]);
    let mut target = Interpreter::for_image();
    let [held_before, free_before] = crate::lisp::alloc::mapped_symbol_cells();
    let image = load_image(&bytes, &mut target).expect("the graph loads");
    let count = image.header.symbol_blocks.nr_entries as usize;
    let per_block = crate::lisp::alloc::SYMBOLS_PER_BLOCK;
    assert!(count >= 5, "the image maps the graph's symbols");
    assert!(
        !count.is_multiple_of(per_block),
        "the image's last symbol block has unused cells"
    );
    let [held, free] = crate::lisp::alloc::mapped_symbol_cells();
    assert_eq!(
        held - held_before,
        count,
        "each of the image's symbols is found in its cell"
    );
    assert_eq!(
        free - free_before,
        count.div_ceil(per_block) * per_block - count,
        "the rest of the last block is free cells"
    );
}

/// A string made while an image's region is open, in a frame of its own:
/// what is allocated then is the image's, in blocks of its own, a string
/// as a symbol the load rebuilds (`load_uninterned_symbol').  It goes to a
/// variable of TARGET.
#[inline(never)]
fn make_string_in_image_region() -> Interpreter {
    let mut interp = Interpreter::new();
    let graph = Value::list([Value::string("zz-mapped-beside-the-rebuilt")]);
    interp.set_symbol_value_cell("zz-rebuilt-string", graph);
    let bytes = whole_image_bytes(&interp);
    let mut target = Interpreter::for_image();
    // pdumper_load's region: the image's own strings are mapped, and a
    // string allocated before the region closes is in a block of the
    // load's.
    let region = crate::lisp::alloc::ImageRegion::open();
    let image = load_image(&bytes, &mut target).expect("the image loads");
    let string = crate::lisp::primitives::call(
        &mut target,
        "make-string",
        &[Value::Integer(7), Value::Integer(114)],
        &mut crate::lisp::types::Env::new(),
    )
    .expect("make a string");
    install_whole_image(&mut target, &image, bytes.len(), "zz-rebuilt-string.pdmp");
    drop(region);
    run_load_hooks(&mut target);
    target
        .init_after_pdump_load()
        .expect("initialize the loaded process");
    let mapped = target
        .symbol_value("zz-rebuilt-string")
        .expect("the image binds zz-rebuilt-string")
        .car()
        .expect("the mapped string");
    for (value, rebuilt) in [(string, true), (mapped, false)] {
        let Kind::StringObject(text) = value.kind() else {
            panic!("not a string: {value}");
        };
        assert_eq!(
            crate::lisp::alloc::string_is_rebuilt(text.identity()),
            rebuilt,
            "a string made in the region is in a block of the load's; a mapped one is not"
        );
        assert!(!text.mark_bit().is_marked(), "a string is made unmarked");
    }
    target.select_symbol_owner();
    target.set_symbol_value_cell("zz-rebuilt-string", string);
    target
}

#[test]
fn a_rebuilt_string_s_block_is_swept_at_every_collection() {
    // alloc.c sweeps every string block that is not its dump at every
    // collection: sweep_strings unmarks each string it keeps
    // (XUNMARK_STRING) and frees each one that is not marked.  A string
    // in a block an image's load allocated is such a string: kept, and
    // unmarked again, while a variable holds it through several
    // collections, and freed by the first one after nothing does.
    let _runtime = crate::Runtime::lock();
    let mut target = make_string_in_image_region();
    crate::lisp::alloc::clobber_stack();
    lisp_step(
        &mut target,
        "(progn
           (setq zz-rebuilt-witness (make-hash-table :test 'eq :weakness 'key))
           (puthash zz-rebuilt-string t zz-rebuilt-witness)
           (setq load-path nil)
           nil)",
    );
    for _ in 0..3 {
        assert_eq!(
            lisp_step(
                &mut target,
                "(progn (garbage-collect) (hash-table-count zz-rebuilt-witness))"
            ),
            Value::Integer(1),
            "the rebuilt string a variable holds is kept"
        );
        assert!(
            crate::lisp::alloc::every_mark_bit_clear(),
            "the sweep left no rebuilt string marked"
        );
    }
    // What comes back names no string: the test's frame must not hold it.
    assert_eq!(
        lisp_step(
            &mut target,
            "(list (length zz-rebuilt-string) (equal zz-rebuilt-string \"rrrrrrr\"))"
        )
        .to_string(),
        "(7 t)"
    );
    lisp_step(&mut target, "(progn (setq zz-rebuilt-string nil) nil)");
    assert_eq!(
        lisp_step(
            &mut target,
            "(progn (garbage-collect) (hash-table-count zz-rebuilt-witness))"
        ),
        Value::Integer(0),
        "the rebuilt string nothing holds is freed by the next collection"
    );
}

#[test]
fn the_unused_cells_of_the_image_s_last_string_block_are_free() {
    // The image's strings are cells of its blocks where it is mapped, as
    // many as it holds.  The cells after the last, to the end of its
    // block, are free cells: their data is null, alloc.c's free string,
    // which live_string_holding takes for no string.  The loader makes
    // them so whatever the image holds there: the dumper leaves those
    // cells zero, and this image has a word put in the data of each.
    let _runtime = crate::Runtime::lock();
    let mut interp = Interpreter::new();
    let graph = Value::list(
        (0..5).map(|index| Value::string(format!("zz-mapped-string-{index}").as_str())),
    );
    let mut bytes = dump(&mut interp, vec![(RootSlot::LoadsInProgress, graph)]);
    let header = validate_header(&bytes).expect("the image's header");
    let count = header.string_blocks.nr_entries as usize;
    let per_block = crate::lisp::alloc::IMAGE_STRINGS_PER_BLOCK;
    let unused = count.div_ceil(per_block) * per_block - count;
    assert!(count >= 5, "the image maps the graph's strings");
    assert!(
        unused != 0,
        "the image's last string block has unused cells"
    );
    for index in count..count + unused {
        let data = header.string_blocks.offset as usize
            + crate::lisp::alloc::image_string_offset(index)
            + 3 * std::mem::size_of::<u64>();
        assert_eq!(bytes[data..data + 8], [0; 8], "the dumper left it zero");
        bytes[data..data + 8].copy_from_slice(&0x1000_u64.to_le_bytes());
    }
    let mut target = Interpreter::for_image();
    let [held_before, free_before] = crate::lisp::alloc::mapped_string_cells();
    let image = load_image(&bytes, &mut target).expect("the graph loads");
    assert_eq!(image.header.string_blocks.nr_entries as usize, count);
    let [held, free] = crate::lisp::alloc::mapped_string_cells();
    assert_eq!(
        held - held_before,
        count,
        "each of the image's strings is found in its cell"
    );
    assert_eq!(
        free - free_before,
        unused,
        "the rest of the last block is free cells"
    );
}

/// A native subr as comp.c:make_subr makes one, its function not yet
/// resolved: the image keeps it whole, as pdumper.c's dump_subr writes
/// the Lisp_Subr, for RELOC_NATIVE_SUBR to resolve.
fn unresolved_native_subr() -> crate::lisp::types::NativeFunctionRef {
    use crate::lisp::alloc::vectors::native_functions::NativeFunctionSpec;
    let c_name = |name: &str| std::ffi::CString::new(name).expect("a name without NUL");
    crate::lisp::types::NativeFunctionRef::new(NativeFunctionSpec {
        target: std::ptr::null(),
        min_args: 1,
        max_args: -2,
        name: c_name("zz-mapped-subr"),
        c_name: c_name("F7a7a2d6d61707065642d73756272_zz_mapped_subr_0"),
        doc: 42,
        fields: [
            Value::string("p"),
            Value::list([Value::symbol("text-mode")]),
            Value::Nil,
            Value::Nil,
            Value::list([
                Value::symbol("function"),
                Value::list([Value::symbol("t")]),
                Value::symbol("t"),
            ]),
        ],
    })
}

/// What Lisp and the loader see of the native subr ROOT holds twice.
fn native_subr_answers(
    interp: &mut Interpreter,
    root: Value,
) -> (String, crate::lisp::types::NativeFunctionRef) {
    let Some(Kind::NativeFunction(function)) = root.car().ok().map(|car| car.kind()) else {
        panic!("the root holds the native subr: {root}")
    };
    interp.select_symbol_owner();
    interp.set_symbol_value_cell("zz-subrs", root);
    let answers = lisp_step(
        interp,
        "(let ((subr (car zz-subrs)))
           (list (eq subr (car (cdr zz-subrs))) (subr-name subr) (subr-arity subr)
                 (func-arity subr) (interactive-form subr) (command-modes subr)))",
    );
    let state = format!(
        "{answers} {} {} {} {} {} {} {}",
        function.name(),
        function.c_name(),
        function.min_args(),
        function.max_args_word(),
        function.doc_index(),
        function.native_type(),
        function.unit(),
    );
    (state, function)
}

#[test]
fn a_native_subr_is_mapped_where_the_image_holds_it() {
    // pdumper.c:dump_subr writes a native subr as the Lisp_Subr it is,
    // its function pointer null, its names C strings of the cold section
    // its words point at, its Lisp fields relocated where they lie; the
    // load makes nothing for it, and RELOC_NATIVE_SUBR (VERY_LATE_RELOCS)
    // names it for its function to be found.  The subr is the image's
    // object, collected as a dumped one is (never swept), and an image of
    // the loaded process holds it as the first did.
    let mut interp = Interpreter::new();
    let subr = Value::NativeFunction(unresolved_native_subr());
    let root = Value::list([subr, subr]);
    let (expected, _) = native_subr_answers(&mut interp, root);
    let (mut target, image, loaded) = load_graph_image(&mut interp, "zz-native-subr", root);
    let (answers, function) = native_subr_answers(&mut target, loaded);
    assert_eq!(
        answers, expected,
        "the loaded subr answers as the dumped one"
    );
    assert!(
        crate::lisp::alloc::DUMP.contains(function.identity()),
        "the subr is the image's object, where the image is mapped"
    );
    assert_eq!(
        image
            .native_functions
            .iter()
            .map(|dumped| dumped.function.identity())
            .collect::<Vec<_>>(),
        vec![function.identity()],
        "RELOC_NATIVE_SUBR names the mapped subr"
    );
    assert!(
        function.target().is_null() && function.register_counts() == 0,
        "no function until the very late relocation resolves it"
    );
    drop(image);
    lisp_step(
        &mut target,
        "(progn (garbage-collect) (garbage-collect) nil)",
    );
    let (collected, _) = native_subr_answers(&mut target, loaded);
    assert_eq!(
        collected, expected,
        "collections leave the mapped subr whole"
    );
    // The whole loaded process dumped again, its variable holding the list.
    let (mut third, _, reloaded) = load_graph_image(&mut target, "zz-native-subr", loaded);
    let (reloaded, function) = native_subr_answers(&mut third, reloaded);
    assert_eq!(
        reloaded, expected,
        "an image of the loaded process holds the same subr"
    );
    assert!(crate::lisp::alloc::DUMP.contains(function.identity()));
}

#[test]
fn an_image_whose_native_subr_has_no_very_late_relocation_is_refused() {
    // Every native subr of the image is named by its RELOC_NATIVE_SUBR,
    // without which its function would stay null: an image that lacks
    // one is refused, not loaded with a subr no call can reach.
    let mut interp = Interpreter::new();
    let subr = Value::NativeFunction(unresolved_native_subr());
    let mut bytes = dump(
        &mut interp,
        vec![(RootSlot::LoadsInProgress, Value::list([subr]))],
    );
    let header = validate_header(&bytes).expect("a valid header");
    assert_eq!(header.dump_relocs[VERY_LATE_RELOCS].nr_entries, 1);
    // The locator's count: dump_relocs[VERY_LATE_RELOCS].nr_entries.
    let at = 48 + 8 * VERY_LATE_RELOCS + 4;
    bytes[at..at + 4].copy_from_slice(&0_u32.to_le_bytes());
    match load_image(&bytes, &mut Interpreter::for_image()) {
        Err(LoadError::Error(message)) => {
            assert!(message.contains("native subr"), "{message}");
        }
        Err(other) => panic!("refused for another reason: {other:?}"),
        Ok(_) => panic!("a native subr without its very late relocation was loaded"),
    }
}

#[test]
fn an_image_naming_the_former_native_subr_record_is_refused() {
    // Record code 15 was a native subr written as a record of its fields,
    // which the loader made a subr of, and code 14 a native compilation
    // unit, which the loader made a unit of; a native subr is now the
    // image's Lisp_Subr and a unit its Lisp_Native_Comp_Unit, both
    // mapped, and the object type the records had (17) is the unit's,
    // whose objects are vectors of the image, never object starts.
    // Another build's image is refused by its fingerprint first; one
    // that names the type anyway (here the initial obarray's object
    // start named it, its second word 15 or 14) is refused as a vector
    // outside the vector blocks, made neither a subr nor a unit.  (A
    // private obarray is one of the image's vectors, no object start.)
    let mut interp = Interpreter::new();
    let obarray = interp.standard_obarray_value();
    let bytes = dump(&mut interp, vec![(RootSlot::Obarray, obarray)]);
    let header = validate_header(&bytes).expect("a valid header");
    let obarray_code = (DumpType::Obarray as u32).to_le_bytes();
    let entry = (0..header.object_starts.nr_entries)
        .map(|index| (header.object_starts.offset + index * 8) as usize)
        .find(|at| bytes[at + 4..at + 8] == obarray_code)
        .expect("the obarray's object start");
    let start = u32::from_le_bytes(bytes[entry..entry + 4].try_into().expect("four bytes"));
    let kind = start as usize + 8;
    for code in [15_u64, 14] {
        let mut renamed = bytes.clone();
        renamed[entry + 4..entry + 8]
            .copy_from_slice(&(DumpType::NativeCompUnit as u32).to_le_bytes());
        renamed[kind..kind + 8].copy_from_slice(&code.to_le_bytes());
        match load_image(&renamed, &mut Interpreter::for_image()) {
            Err(LoadError::Error(message)) => {
                assert!(
                    message.ends_with("is a vector outside the vector blocks"),
                    "{message}"
                );
            }
            Err(other) => panic!("refused for another reason: {other:?}"),
            Ok(_) => panic!("a record of code {code} was loaded"),
        }
    }
    load_image(&bytes, &mut Interpreter::for_image()).expect("the image as written loads");
}

/// What Lisp sees of the hash tables `zz-tables' holds: their counts,
/// tests and weakness, a lookup of keys the graph put, and the contents
/// in order.  Not their sizes: a thawed table's is its count.
fn hash_table_answers(interp: &mut Interpreter, tables: Value) -> String {
    interp.select_symbol_owner();
    interp.set_symbol_value_cell("zz-tables", tables);
    lisp_step(
        interp,
        r#"(prin1-to-string
            (mapcar
             (function
              (lambda (table)
                (let ((contents nil))
                  (maphash (function
                            (lambda (key value)
                              (setq contents (cons (cons key value) contents))))
                           table)
                  (list (hash-table-count table)
                        (hash-table-test table) (hash-table-weakness table)
                        (gethash 'a table) (gethash "k2" table)
                        (gethash 1.5 table) (eq (gethash (car zz-tables) table) 'itself)
                        (nreverse contents)))))
             zz-tables))"#,
    )
    .to_string()
}

#[test]
fn a_hash_table_is_mapped_and_thawed_where_the_image_holds_it() {
    // pdumper.c's dump_hash_table writes the table as hash_table_freeze
    // left it (its index, hash and next arrays and its test gone, the
    // standard test's code in frozen_test) and its compact key/value
    // array after it (dump_hash_table_contents); thaw_hash_tables gives
    // each table on the dump's list its test and its arrays where it lies
    // (fns.c:hash_table_thaw), the key/value array staying the dump's.
    // The tables are the image's objects; a table that grows frees no
    // dump array (alloc.c's xfree of a pdumper object does nothing); the
    // books of hash_table_allocated_bytes count only what thaw allocates;
    // an image of the loaded process holds the same tables.
    let _runtime = crate::Runtime::lock();
    let mut interp = Interpreter::new();
    let tables = lisp_step(
        &mut interp,
        r#"(let ((eq-table (make-hash-table :test 'eq))
                 (equal-table (make-hash-table :test 'equal :size 100))
                 (weak (make-hash-table :test 'eql :weakness 'key))
                 (empty (make-hash-table)))
             (puthash 'a 1 eq-table)
             (puthash 'b (list 1 2) eq-table)
             (puthash eq-table 'itself eq-table)
             (puthash "k1" "v1" equal-table)
             (puthash "k2" 2 equal-table)
             (remhash "k1" equal-table)
             (puthash "k3" (list "v3") equal-table)
             (puthash 1.5 'float weak)
             (puthash 'a 'weak-a weak)
             (list eq-table equal-table weak empty))"#,
    );
    // What the load of the same process's image without the tables thaws:
    // the process's own tables.
    let thawed_without = {
        let bytes = whole_image_bytes(&interp);
        let mut bare = Interpreter::for_image();
        let books = crate::lisp::alloc::vectors::hash_tables::live_array_bytes();
        load_image(&bytes, &mut bare).expect("the image loads");
        crate::lisp::alloc::vectors::hash_tables::live_array_bytes() - books
    };
    // `zz-tables' holds them from here on.
    let expected = hash_table_answers(&mut interp, tables);
    let bytes = whole_image_bytes(&interp);
    let mut target = Interpreter::for_image();
    let region = crate::lisp::alloc::ImageRegion::open();
    let books = crate::lisp::alloc::vectors::hash_tables::live_array_bytes();
    let image = load_image(&bytes, &mut target).expect("the image loads");
    let thawed = crate::lisp::alloc::vectors::hash_tables::live_array_bytes() - books;
    install_whole_image(&mut target, &image, bytes.len(), "zz-tables.pdmp");
    drop(region);
    run_load_hooks(&mut target);
    target
        .init_after_pdump_load()
        .expect("initialize the loaded process");
    let loaded = target
        .symbol_value("zz-tables")
        .expect("the image binds zz-tables");
    drop(image);
    assert_eq!(hash_table_answers(&mut target, loaded), expected);
    let mut allocated = 0;
    let mut table_list = loaded;
    while let Kind::Cons(_) = table_list.kind() {
        let Kind::HashTable(table) = table_list.car().expect("a cons").kind() else {
            panic!("the root holds hash tables")
        };
        assert!(
            crate::lisp::alloc::DUMP.contains(table.identity()),
            "the table is the image's object, where the image is mapped"
        );
        assert_eq!(
            table.capacity(),
            table.count(),
            "thaw allocates no room to grow"
        );
        assert_eq!(
            table.count() > 0,
            crate::lisp::alloc::DUMP.contains(table.key_and_value_address()),
            "a table's key/value array is the image's"
        );
        allocated +=
            crate::lisp::eval::gnu_hash_table_storage_bytes(table.count()) - 16 * table.count();
        table_list = table_list.cdr().expect("a list");
    }
    assert_eq!(
        thawed - thawed_without,
        allocated,
        "hash_table_allocated_bytes counts the hash, next and index arrays thaw made"
    );
    // Each table grows past its thawed size, frees the arrays it had, and
    // keeps its old entries (the fresh keys are conses: an `eq' and `eql'
    // table holds each, an `equal' table one); collections keep the
    // mapped tables whole.
    lisp_step(
        &mut target,
        r#"(mapc (function
                 (lambda (table)
                   (let ((i 0))
                     (while (< i 20) (puthash (cons 'fresh i) i table) (setq i (1+ i))))))
                zz-tables)"#,
    );
    lisp_step(
        &mut target,
        "(progn (garbage-collect) (garbage-collect) nil)",
    );
    let grown = hash_table_answers(&mut target, loaded);
    // The whole loaded process dumped again, `zz-tables' holding them.
    let (mut third, _, reloaded) = load_graph_image(&mut target, "zz-tables", loaded);
    assert_eq!(
        hash_table_answers(&mut third, reloaded),
        grown,
        "an image of the loaded process holds the same tables"
    );
}

#[test]
fn an_image_naming_a_frozen_hash_table_record_is_refused() {
    // Object type 21 was a hash table written as a record of its frozen
    // fields, which the loader made a table of; a hash table is now the
    // image's Lisp_Hash_Table, one of its vectors, thawed in place.
    // Another build's image is refused by its fingerprint first; one that
    // names the type anyway (here the initial obarray's object start) is
    // refused, not made a table.
    let mut interp = Interpreter::new();
    let obarray = interp.standard_obarray_value();
    let bytes = dump(&mut interp, vec![(RootSlot::Obarray, obarray)]);
    let header = validate_header(&bytes).expect("a valid header");
    let obarray_code = (DumpType::Obarray as u32).to_le_bytes();
    let entry = (0..header.object_starts.nr_entries)
        .map(|index| (header.object_starts.offset + index * 8) as usize)
        .find(|at| bytes[at + 4..at + 8] == obarray_code)
        .expect("the obarray's object start");
    let mut renamed = bytes.clone();
    renamed[entry + 4..entry + 8].copy_from_slice(&(DumpType::HashTable as u32).to_le_bytes());
    match load_image(&renamed, &mut Interpreter::for_image()) {
        Err(LoadError::Error(message)) => {
            assert!(
                message.ends_with("is a vector outside the vector blocks"),
                "{message}"
            );
        }
        Err(other) => panic!("refused for another reason: {other:?}"),
        Ok(_) => panic!("an object start of type 21 was loaded"),
    }
    load_image(&bytes, &mut Interpreter::for_image()).expect("the image as written loads");
}

/// An image of the multibyte string SOURCE, and the offsets in it of its
/// cell and of its bytes.
fn multibyte_string_image(source: &str) -> (Vec<u8>, usize, usize) {
    let mut interp = Interpreter::new();
    let characters = source.chars().count() as u64;
    let bytes = dump(
        &mut interp,
        vec![(RootSlot::LoadsInProgress, Value::string(source))],
    );
    let header = validate_header(&bytes).expect("the image's header");
    let word = |at: usize| u64::from_le_bytes(bytes[at..at + 8].try_into().expect("a word"));
    let cell = (0..header.string_blocks.nr_entries as usize)
        .map(|index| {
            header.string_blocks.offset as usize + crate::lisp::alloc::image_string_offset(index)
        })
        .find(|&cell| word(cell) == characters && word(cell + 8) == source.len() as u64)
        .expect("the multibyte string's cell");
    let data = word(cell + 24) as usize;
    assert_eq!(&bytes[data..data + source.len()], source.as_bytes());
    load_image(&bytes, &mut Interpreter::for_image()).expect("the image as written loads");
    (bytes, cell, data)
}

/// Whether BYTES, an image, is refused at load because a string's count
/// is not its bytes'.
fn refused_for_a_string_count(bytes: &[u8]) -> bool {
    match load_image(bytes, &mut Interpreter::for_image()) {
        Err(LoadError::Error(message)) => {
            assert!(message.contains("character count"), "{message}");
            true
        }
        Err(other) => panic!("refused for another reason: {other:?}"),
        Ok(_) => false,
    }
}

#[test]
fn an_image_string_counted_as_its_bytes_over_non_ascii_bytes_is_refused() {
    // pdumper_load reads none of a dumped string's bytes.  Here a reader
    // relies on the count: a multibyte string whose count is its bytes'
    // is ASCII to StringText::new, which takes its bytes for UTF-8
    // (from_utf8_unchecked).  The loader refuses such a string whose
    // bytes are not ASCII, in every build.
    let source = "zz-\u{e9}t\u{e9}-mapped";
    let (mut bytes, cell, _) = multibyte_string_image(source);
    bytes[cell..cell + 8].copy_from_slice(&(source.len() as u64).to_le_bytes());
    assert!(refused_for_a_string_count(&bytes), "the image was loaded");
}

#[test]
fn an_image_string_with_an_invalid_sequence_is_refused() {
    // A multibyte string with fewer characters than bytes is decoded at
    // load: its bytes must be the internal encoding of as many characters
    // as its count, here not, a lead byte followed by an ASCII one.
    let source = "zz-\u{e9}t\u{e9}-mapped";
    let (mut bytes, _, data) = multibyte_string_image(source);
    let lead = source.find('\u{e9}').expect("a non-ASCII character");
    bytes[data + lead + 1] = b'A';
    assert!(refused_for_a_string_count(&bytes), "the image was loaded");
}

#[test]
fn a_miscounted_image_string_is_refused_in_every_build() {
    // One character fewer than its valid bytes hold, still no more than
    // its bytes: the decoding that tells is done in every build.
    let source = "zz-\u{e9}t\u{e9}-mapped";
    let (mut bytes, cell, _) = multibyte_string_image(source);
    let characters = source.chars().count() as u64;
    bytes[cell..cell + 8].copy_from_slice(&(characters - 1).to_le_bytes());
    assert!(refused_for_a_string_count(&bytes), "the image was loaded");
}

#[test]
fn a_private_obarray_is_dumped_with_its_symbols() {
    // pdumper.c's dump_obarray writes a private obarray with its buckets,
    // and the loaded one finds each of its symbols by name, with its
    // plist.  GNU 30.2, an image dumped from a batch session holding one
    // in a variable: `#<obarray n=2> 7 b nil'.
    let mut interp = Interpreter::new();
    let obarray = lisp_step(
        &mut interp,
        "(let ((ob (obarray-make))) (put (intern \"a\" ob) 'v 7) (intern \"b\" ob) ob)",
    );
    // The symbols' cells and plists are installed with the image.
    let (mut target, image, _) = load_graph_image(&mut interp, "zz-ob", obarray);
    drop(image);
    target.select_symbol_owner();
    let answer = "(format \"%S %S %S %S\" zz-ob (get (intern-soft \"a\" zz-ob) 'v) \
                  (intern-soft \"b\" zz-ob) (intern-soft \"c\" zz-ob))";
    assert_eq!(
        lisp_step(&mut target, answer).to_string(),
        Value::string("#<obarray n=2> 7 b nil").to_string()
    );
    lisp_step(&mut target, "(garbage-collect)");
    assert_eq!(
        lisp_step(&mut target, answer).to_string(),
        Value::string("#<obarray n=2> 7 b nil").to_string()
    );
}

#[test]
fn the_initial_obarray_is_the_image_s_obarray_root() {
    // pdumper.c dumps lread.c's initial_obarray, a staticpro'd
    // PVEC_OBARRAY, as an object of the image, and the loaded process's
    // initial_obarray is that root: a variable that held it holds the
    // loading process's obarray, which finds each symbol the dumped one
    // held, with its plist, before and after a collection.  GNU 30.2, an
    // image dumped from a batch session with `obarray' in a variable:
    // `(t 7 t)'.
    let mut interp = Interpreter::new();
    lisp_step(&mut interp, "(put (intern \"zz-initial-dumped\") 'v 7)");
    let initial = interp.standard_obarray_value();
    let held = Value::list([initial, Value::symbol("zz-initial-dumped")]);
    let bytes = dump(
        &mut interp,
        vec![
            (RootSlot::Obarray, initial),
            (RootSlot::LoadsInProgress, held),
        ],
    );
    let mut target = Interpreter::for_image();
    let image = load_image(&bytes, &mut target).expect("the image loads");
    let loaded = loaded_root(&image, RootSlot::LoadsInProgress);
    let loaded_obarray = loaded.car().expect("the held obarray");
    assert!(
        matches!(loaded_obarray.kind(), Kind::Obarray(_)),
        "the image's initial obarray is a PVEC_OBARRAY: {loaded_obarray:?}"
    );
    assert_eq!(
        loaded_root(&image, RootSlot::Obarray).word(),
        loaded_obarray.word(),
        "the obarray root and the variable's obarray are one object"
    );
    target
        .install_image(
            &image,
            crate::lisp::eval::PdumperLoadRecord {
                filename: "initial-obarray.pdmp".into(),
                load_time: std::time::Duration::ZERO,
                dump_size: bytes.len() as u64,
            },
        )
        .expect("the image installs");
    drop(image);
    target.select_symbol_owner();
    start_loaded_process(&mut target);
    assert_eq!(
        target.standard_obarray_value().word(),
        loaded_obarray.word(),
        "the loading process's initial obarray is the image's"
    );
    target.set_symbol_value_cell("zz-held", loaded);
    let answer = "(list (eq (car zz-held) obarray) \
                  (get (intern-soft \"zz-initial-dumped\" (car zz-held)) 'v) \
                  (eq (car (cdr zz-held)) (intern-soft \"zz-initial-dumped\")))";
    assert_eq!(lisp_step(&mut target, answer).to_string(), "(t 7 t)");
    lisp_step(&mut target, "(garbage-collect)");
    assert_eq!(lisp_step(&mut target, answer).to_string(), "(t 7 t)");
}

#[test]
fn a_charset_defined_at_run_time_is_carried_by_the_image() {
    // pdumper.c dumps charset.c's charset_table (dump_charset_table) and
    // the staticpro'd Vcharset_hash_table, Vcharset_ordered_list and
    // Vcharset_list: a charset defined at run time, its alias, the plist
    // `set-charset-plist' stored (a variable holds it too: one object)
    // and the priority `set-charset-priority' gave answer in the loading
    // process as they did, before and after a collection, and the next
    // charset defined takes the next id.  GNU 30.2, an image dumped from
    // a batch session (its ids those of a full session's charsets).
    let mut interp = Interpreter::new();
    lisp_step(
        &mut interp,
        r#"(progn
             (define-charset-internal
              'zz-dcs 1 [32 127 0 0 0 0 0 0] nil nil nil nil nil nil nil nil
              #x110000 nil nil nil nil '(:name zz-dcs))
             (define-charset-alias 'zz-dalias 'zz-dcs)
             (set-charset-plist 'zz-dcs (list :short-name "ZZD" :kept 7))
             (set-charset-priority 'zz-dcs)
             (setq zz-plist (charset-plist 'zz-dcs))
             (setq zz-ascii-plist (charset-plist 'ascii))
             nil)"#,
    );
    let mut ctx = DumpContext::new(true, interp.main_thread());
    match write_image(&mut ctx, &interp, RootSource::Interpreter) {
        Ok(_) => {}
        Err(super::context::DumpError::Unsupported(unsupported)) => {
            panic!("unsupported object: {}", unsupported.message)
        }
        Err(super::context::DumpError::Lisp(error)) => panic!("dump failed: {error:?}"),
    }
    let bytes = ctx.buffer().to_vec();
    let mut target = Interpreter::for_image();
    let image = load_image(&bytes, &mut target).unwrap_or_else(|error| panic!("load: {error:?}"));
    target
        .install_image(
            &image,
            crate::lisp::eval::PdumperLoadRecord {
                filename: "charsets.pdmp".into(),
                load_time: std::time::Duration::ZERO,
                dump_size: bytes.len() as u64,
            },
        )
        .expect("the image installs");
    drop(image);
    target.select_symbol_owner();
    start_loaded_process(&mut target);
    let answer = r#"(prin1-to-string
                      (list (charsetp 'zz-dcs) (charsetp 'zz-dalias) (charset-plist 'zz-dcs)
                            (eq zz-plist (charset-plist 'zz-dcs))
                            (eq zz-ascii-plist (charset-plist 'ascii))
                            (eq (charset-plist 'zz-dalias) (charset-plist 'zz-dcs))
                            (decode-char 'zz-dcs 65) (encode-char #x110041 'zz-dalias)
                            (char-charset #x110041)
                            (eq (charset-id-internal 'zz-dalias) (charset-id-internal 'zz-dcs))
                            (charset-priority-list t)
                            (let ((l (charset-priority-list))) (list (nth 0 l) (nth 1 l) (nth 2 l)))
                            (list (nth 0 charset-list) (nth 1 charset-list))))"#;
    let expected = Value::string(
        "(t t (:short-name \"ZZD\" :kept 7) t t t 1114145 97 zz-dcs t zz-dcs \
         (zz-dcs ascii iso-8859-1) (zz-dalias zz-dcs))",
    )
    .to_string();
    assert_eq!(lisp_step(&mut target, answer).to_string(), expected);
    lisp_step(&mut target, "(garbage-collect)");
    assert_eq!(
        lisp_step(&mut target, answer).to_string(),
        expected,
        "after a collection"
    );
    assert_eq!(
        lisp_step(
            &mut target,
            r#"(progn
                 (define-charset-internal
                  'zz-late 1 [32 127 0 0 0 0 0 0] nil nil nil nil nil nil nil nil
                  #x110400 nil nil nil nil '(:name zz-late))
                 (list (= (charset-id-internal 'zz-late) (1+ (charset-id-internal 'zz-dcs)))
                       (decode-char 'zz-late 33)))"#,
        )
        .to_string(),
        "(t 1115137)"
    );
}

#[test]
fn a_coding_system_defined_at_run_time_is_carried_by_the_image() {
    // pdumper.c dumps coding.c's staticpro'd Vcoding_system_hash_table
    // with the spec and attribute vectors it holds, Vsjis_coding_system
    // and the like, and coding_categories and coding_priorities as
    // remembered scalars: a coding system defined at run time, its alias
    // and subsidiaries, the plist `coding-system-put' extended (a variable
    // holds it too: one object) and the priority `set-coding-system-
    // priority' gave answer in the loading process as they did, before
    // and after a collection, and a coding system defined after the load
    // has its subsidiaries.  GNU 30.2, an image dumped from a batch
    // session.
    let mut interp = Interpreter::new();
    lisp_step(
        &mut interp,
        r#"(progn
             (define-coding-system-internal
              'zz-dcs ?D 'charset '(ascii iso-8859-1) nil nil nil nil nil nil nil
              '(:name zz-dcs) nil)
             (define-coding-system-alias 'zz-dalias 'zz-dcs)
             (coding-system-put 'zz-dcs :zz-kept 7)
             (set-coding-system-priority 'zz-dalias)
             (setq zz-plist (coding-system-plist 'zz-dcs))
             (setq zz-nc-plist (coding-system-plist 'no-conversion))
             nil)"#,
    );
    let mut ctx = DumpContext::new(true, interp.main_thread());
    match write_image(&mut ctx, &interp, RootSource::Interpreter) {
        Ok(_) => {}
        Err(super::context::DumpError::Unsupported(unsupported)) => {
            panic!("unsupported object: {}", unsupported.message)
        }
        Err(super::context::DumpError::Lisp(error)) => panic!("dump failed: {error:?}"),
    }
    let bytes = ctx.buffer().to_vec();
    let mut target = Interpreter::for_image();
    let image = load_image(&bytes, &mut target).unwrap_or_else(|error| panic!("load: {error:?}"));
    target
        .install_image(
            &image,
            crate::lisp::eval::PdumperLoadRecord {
                filename: "codings.pdmp".into(),
                load_time: std::time::Duration::ZERO,
                dump_size: bytes.len() as u64,
            },
        )
        .expect("the image installs");
    drop(image);
    target.select_symbol_owner();
    start_loaded_process(&mut target);
    let answer = r#"(prin1-to-string
                      (list (coding-system-p 'zz-dcs) (coding-system-p 'zz-dalias-dos)
                            (coding-system-plist 'zz-dcs)
                            (eq zz-plist (coding-system-plist 'zz-dcs))
                            (eq zz-nc-plist (coding-system-plist 'no-conversion))
                            (eq (coding-system-plist 'zz-dalias-mac) (coding-system-plist 'zz-dcs))
                            (coding-system-aliases 'zz-dcs) (coding-system-aliases 'zz-dalias-unix)
                            (coding-system-base 'zz-dalias-mac) (coding-system-eol-type 'zz-dalias)
                            (coding-system-priority-list t) coding-category-charset
                            (append (encode-coding-string (string ?a #xe9 ?\n) 'zz-dalias-dos)
                                    nil)
                            (append (decode-coding-string (string ?a #xe9) 'zz-dcs) nil)))"#;
    let expected = Value::string(
        "(t t (:ascii-compatible-p t :category coding-category-charset :name zz-dcs :zz-kept 7) \
         t t t (zz-dcs zz-dalias) (zz-dcs-unix zz-dalias-unix) zz-dcs \
         [zz-dcs-unix zz-dcs-dos zz-dcs-mac] zz-dcs zz-dalias (97 233 13 10) (97 233))",
    )
    .to_string();
    assert_eq!(lisp_step(&mut target, answer).to_string(), expected);
    lisp_step(&mut target, "(garbage-collect)");
    assert_eq!(
        lisp_step(&mut target, answer).to_string(),
        expected,
        "after a collection"
    );
    assert_eq!(
        lisp_step(
            &mut target,
            r#"(progn
                 (define-coding-system-internal
                  'zz-late ?L 'utf-8 '(unicode) t nil nil nil nil nil nil '(:name zz-late) nil nil)
                 (list (coding-system-base 'zz-late-mac) (coding-system-aliases 'zz-late-dos)))"#,
        )
        .to_string(),
        "(zz-late (zz-late-dos))"
    );
}

#[test]
fn the_categories_coding_systems_are_set_up_again_after_a_load() {
    // coding.c's reset_coding_after_pdumper_load: after a load each
    // category's coding system (coding_categories[].id) is set up again,
    // which for a full-support ISO-2022 one makes its safe charsets for
    // Viso_2022_charset_list (setup_iso_safe_charsets) when the dumped
    // attributes were made for another list.  A charset defined after
    // the load then extends that list in place and is not safe for the
    // coding: it is designated to G0 (ESC , {) and its designation to G2
    // stays undecoded, where the charset dumped with the coding has the
    // 96-charset register G2.  GNU 30.2, an image dumped from a batch
    // session and loaded with LANG unset.
    let mut interp = Interpreter::new();
    lisp_step(
        &mut interp,
        r#"(progn
             (define-charset-internal
              'zz-g96 1 [32 127 0 0 0 0 0 0] nil nil ?} nil nil nil nil nil #x3E0000
              nil nil nil nil '(:name zz-g96))
             (define-coding-system-internal
              'zz-iso ?@ 'iso-2022 'iso-2022 nil nil nil nil nil nil nil '(:name zz-iso) nil
              [ascii nil nil nil] (cons 0 2) (list (cons 'ascii 0)) 8294)
             (set-coding-system-priority 'zz-iso)
             (set-charset-priority 'ascii)
             nil)"#,
    );
    let mut ctx = DumpContext::new(true, interp.main_thread());
    match write_image(&mut ctx, &interp, RootSource::Interpreter) {
        Ok(_) => {}
        Err(super::context::DumpError::Unsupported(unsupported)) => {
            panic!("unsupported object: {}", unsupported.message)
        }
        Err(super::context::DumpError::Lisp(error)) => panic!("dump failed: {error:?}"),
    }
    let bytes = ctx.buffer().to_vec();
    let mut target = Interpreter::for_image();
    let image = load_image(&bytes, &mut target).unwrap_or_else(|error| panic!("load: {error:?}"));
    target
        .install_image(
            &image,
            crate::lisp::eval::PdumperLoadRecord {
                filename: "categories.pdmp".into(),
                load_time: std::time::Duration::ZERO,
                dump_size: bytes.len() as u64,
            },
        )
        .expect("the image installs");
    drop(image);
    target.select_symbol_owner();
    start_loaded_process(&mut target);
    assert_eq!(
        lisp_step(
            &mut target,
            r#"(progn
                 (define-charset-internal
                  'zz-late96 1 [32 127 0 0 0 0 0 0] nil nil ?{ nil nil nil nil nil #x3E1000
                  nil nil nil nil '(:name zz-late96))
                 (prin1-to-string
                  (list (append (encode-coding-string (string ?a #x3E1021 ?b) 'zz-iso) nil)
                        (append (encode-coding-string (string ?a #x3E0021 ?b) 'zz-iso) nil)
                        (append (decode-coding-string "\e.{\216!" 'zz-iso) nil)
                        (coding-system-priority-list t))))"#,
        )
        .to_string(),
        Value::string(
            "((97 27 44 123 65 27 40 66 98) (97 27 46 125 142 193 98) (27 46 123 4194190 33) \
             zz-iso)"
        )
        .to_string()
    );
}

#[test]
fn a_dumped_float_is_never_collected_as_a_dumped_one_is_not() {
    // pdumper.c's dump_float writes each float in the cold section, where
    // the collector never marks it (mark_object's Lisp_Float arm) and
    // survives_gc_p counts it live: a dumped float a weak table alone
    // holds keeps its entry through collections, where a float the
    // process made goes.  The image's floats are its float block, mapped
    // where the cold section holds it; an image of the loaded process
    // holds the same floats.
    let mut interp = Interpreter::new();
    let floats = lisp_step(&mut interp, "(list 1.5 -0.0 1.0e+INF 0.0e+NaN 2.5)");
    let (mut target, image, _) = load_graph_image(&mut interp, "zz-floats", floats);
    drop(image);
    target.select_symbol_owner();
    let printed = "(1.5 -0.0 1.0e+INF 0.0e+NaN 2.5)";
    assert_eq!(
        lisp_step(&mut target, "(prin1-to-string zz-floats)").to_string(),
        Value::string(printed).to_string()
    );
    lisp_step(
        &mut target,
        "(progn
           (setq zz-float-witness (make-hash-table :test 'eq :weakness 'key))
           (puthash (car zz-floats) 'dumped zz-float-witness)
           (puthash (* (car zz-floats) 3) 'made zz-float-witness)
           (setq zz-floats (cdr zz-floats))
           nil)",
    );
    let kept = lisp_step(
        &mut target,
        "(progn (garbage-collect) (garbage-collect)
           (let ((kept nil))
             (maphash (function (lambda (key value) (setq kept (cons (cons key value) kept))))
                      zz-float-witness)
             (prin1-to-string kept)))",
    );
    assert_eq!(
        kept.to_string(),
        Value::string("((1.5 . dumped))").to_string(),
        "the dumped float stays, the made one goes"
    );
    let rest = lisp_step(&mut target, "zz-floats");
    // The whole loaded process dumped again, `zz-floats' holding the rest.
    let (mut third, _, _) = load_graph_image(&mut target, "zz-floats", rest);
    third.select_symbol_owner();
    assert_eq!(
        lisp_step(&mut third, "(prin1-to-string zz-floats)").to_string(),
        Value::string("(-0.0 1.0e+INF 0.0e+NaN 2.5)").to_string()
    );
}

/// Dump the value of SETUP's form as a root, load the image into a new
/// interpreter as `zz-v', and give PROBE's value there as printed.
fn image_probe(setup: &str, probe: &str) -> String {
    let mut interp = Interpreter::new();
    let form = crate::lisp::reader::Reader::new(setup)
        .read()
        .expect("setup parses")
        .expect("setup has a form");
    let graph = interp
        .eval(&form, &mut crate::lisp::types::Env::new())
        .expect("setup evaluates");
    let (mut target, _, _) = load_graph_image(&mut interp, "zz-v", graph);
    let form = crate::lisp::reader::Reader::new(probe)
        .read()
        .expect("probe parses")
        .expect("probe has a form");
    let value = target
        .eval(&form, &mut crate::lisp::types::Env::new())
        .unwrap_or_else(|error| panic!("probe: {error:?}"));
    let printed = crate::lisp::primitives::call(
        &mut target,
        "prin1-to-string",
        &[value],
        &mut crate::lisp::types::Env::new(),
    )
    .expect("print");
    string_like(&printed).expect("printed").text
}

#[test]
fn image_symbols_keep_their_name_strings_and_identities() {
    // pdumper.c's dump_symbol writes the name, the value, the function,
    // the plist, the next symbol and the `interned' field, and the
    // loaded symbol is that object: an uninterned symbol, a private
    // obarray's, a keyword and a name uninterned and interned again
    // come back as themselves, each with its own name string (`eq' to
    // the string the root holds beside it), the keyword its own constant
    // value, the interned name the obarray's and the uninterned one not.
    let setup = r#"
        (let* ((ob (obarray-make))
               (un-name (copy-sequence "zz-image-un"))
               (un (make-symbol un-name))
               (private (intern "zz-image-private" ob))
               (key (intern ":zz-image-key"))
               (old (intern "zz-image-again")))
          (put un 'zz-prop 1)
          (set private 2)
          (unintern old obarray)
          (let ((new (intern "zz-image-again")))
            (put new 'zz-prop 3)
            (vector un un-name private (symbol-name private) key (symbol-name key)
                    old new (symbol-name new) ob)))"#;
    let probe = r#"
        (let ((v zz-v))
          (list (eq (symbol-name (aref v 0)) (aref v 1))
                (get (aref v 0) 'zz-prop)
                (intern-soft "zz-image-un")
                (eq (symbol-name (aref v 2)) (aref v 3))
                (eq (intern-soft "zz-image-private" (aref v 9)) (aref v 2))
                (symbol-value (aref v 2))
                (intern-soft "zz-image-private")
                (eq (symbol-name (aref v 4)) (aref v 5))
                (keywordp (aref v 4))
                (eq (symbol-value (aref v 4)) (aref v 4))
                (eq (intern ":zz-image-key") (aref v 4))
                (eq (aref v 6) (aref v 7))
                (eq (intern-soft "zz-image-again") (aref v 7))
                (eq (symbol-name (aref v 7)) (aref v 8))
                (get (aref v 7) 'zz-prop)
                (get (aref v 6) 'zz-prop)
                (symbol-name (aref v 6))))"#;
    assert_eq!(
        image_probe(setup, probe),
        "(t 1 nil t t 2 nil t t t t nil t t 3 nil \"zz-image-again\")"
    );
}

#[test]
fn image_symbols_named_with_control_characters_are_interned_as_any_other() {
    // A name holding U+001F or U+001E is a name like any other to
    // lread.c's intern_driver and to pdumper.c, which dumps the symbol's
    // name and `interned' field: loaded, the initial obarray's symbol is
    // the one `intern-soft' finds, the private obarray's its obarray's,
    // and the uninterned one of the same name neither.
    let setup = r#"
        (let ((ob (obarray-make)))
          (vector (intern (string ?z ?z #x1f ?9))
                  (intern (string ?z ?z #x1e ?9) ob)
                  ob
                  (make-symbol (string ?z ?z #x1f ?9))))"#;
    let probe = r#"
        (let ((v zz-v))
          (list (eq (intern-soft (string ?z ?z #x1f ?9)) (aref v 0))
                (eq (intern-soft (string ?z ?z #x1e ?9) (aref v 2)) (aref v 1))
                (intern-soft (string ?z ?z #x1e ?9))
                (eq (aref v 3) (aref v 0))
                (equal (symbol-name (aref v 3)) (symbol-name (aref v 0)))))"#;
    assert_eq!(image_probe(setup, probe), "(t t nil nil t)");
}

/// The process an image of SOURCE, the whole of it as Fdump_emacs_portable
/// dumps it, loads into: one made for an image (`for_image'), the image
/// installed and the process initialized after the load, as emacs.c:main
/// starts a dumped Emacs.
fn load_whole_image(source: &Interpreter, filename: &str) -> Interpreter {
    load_whole_image_with_header(source, filename).0
}

/// Whether VALUE's object (a cons, string or vectorlike) is a cell of a
/// mapped image (pdumper_object_p).
fn mapped_object(value: Value) -> bool {
    crate::lisp::alloc::DUMP.contains(value.word() & !7)
}

/// Whether SYMBOL's cell is one of the image's mapped cells (a symbol's
/// word is its cell's offset from lispsym, not its address).
fn mapped_symbol(symbol: crate::lisp::types::SymbolName) -> bool {
    crate::lisp::alloc::DUMP.contains(std::ptr::from_ref(symbol.cell()) as usize)
}

#[test]
fn a_loaded_process_s_per_buffer_c_variables_are_slots_of_its_buffers() {
    // buffer.c's DEFVAR_PER_BUFFER forwards each variable to its field of
    // the buffer (a Lisp_Buffer_Objfwd, which pdumper.c's dump_fwd writes
    // as the field's offset); the image's record of such a variable
    // carries its value and flags, not the slot, which the process that
    // loads it has made with its other C variables' forwards.  After the
    // load each is still a slot of the buffers.
    let mut interp = Interpreter::new();
    let (target, _image, _loaded) = load_graph_image(&mut interp, "zz-slots", Value::Nil);
    for name in [
        "fill-column",
        "buffer-file-name",
        "default-directory",
        "major-mode",
        "mode-line-format",
        "buffer-display-count",
    ] {
        let symbol = crate::lisp::types::SymbolName::find(name)
            .unwrap_or_else(|| panic!("`{name}' is interned after the load"));
        assert!(
            symbol.cell().is_native_buffer_slot(),
            "`{name}' is a slot of the buffers after the load"
        );
    }
    drop(target);
}

#[test]
fn a_loaded_process_s_c_variables_take_the_image_s_values_by_emacs_relocations() {
    // pdumper.c dumps a C variable's value as an emacs relocation of its
    // address (a DEFVAR_LISP's by its staticpro, dump_roots; a forwarded
    // int's or bool's by dump_fwd_int and dump_fwd_bool), never as a root
    // of its own: the image's root slots are the staticpro'd C objects
    // that are no variable.  After the load each variable holds the
    // dumped value, the evaluator's C variables included.
    let mut interp = Interpreter::new();
    interp.set_global_binding("throw-on-input", Value::Integer(17));
    interp.set_global_binding("max-lisp-eval-depth", Value::Integer(1234));
    interp.set_global_binding("undo-inhibit-record-point", Value::T);
    let (target, image, _loaded) = load_graph_image(&mut interp, "zz-cvars", Value::Nil);
    // RootSlot's former codes of the evaluator's DEFVAR_LISPs: quit-flag,
    // inhibit-quit, throw-on-input, overriding-plist-environment,
    // load-path, case-fold-search and inhibit-changing-match-data.
    let variables = [2, 3, 4, 5, 6, 65, 66];
    assert!(
        image
            .roots
            .iter()
            .all(|(slot, _)| !variables.contains(&(*slot as u32))),
        "the image's root slots hold no C variable's value"
    );
    assert_eq!(target.c_variables.throw_on_input.get(), Value::Integer(17));
    assert_eq!(target.c_variables.max_lisp_eval_depth.get(), 1234);
    assert!(target.c_variables.undo_inhibit_record_point.get());
    assert_eq!(
        target.symbol_value("max-lisp-eval-depth"),
        Some(Value::Integer(1234))
    );
    drop(target);
}

#[test]
fn a_loaded_process_s_c_variables_are_the_image_s_symbols_and_forwards() {
    // A dumped Emacs runs no syms_of_* (emacs.c 2313's `if
    // (!initialized)'): the process made for an image makes no C
    // variable, and every C variable's symbol is the image's, mapped in
    // place, its forward written as the variable's address relative to
    // the executable (dump_field_emacs_ptr, RELOC_DUMP_TO_EMACS_PTR_RAW)
    // and relocated against the loading process's; a kboard variable's
    // is its offset (dump_fwd_kboard_obj).  The cached keys are still
    // records, each with its forward.
    let fresh = Interpreter::for_image();
    fresh.select_symbol_owner();
    for name in [
        "history-delete-duplicates",
        "cons-cells-consed",
        "word-wrap",
    ] {
        assert!(
            crate::lisp::types::SymbolName::find(name).is_none(),
            "a process made for an image has no `{name}' before the load"
        );
    }
    drop(fresh);
    let mut interp = Interpreter::new();
    interp.set_global_binding("throw-on-input", Value::Integer(17));
    let (target, _image, _loaded) = load_graph_image(&mut interp, "zz-fwds", Value::Nil);
    target.select_symbol_owner();
    let symbol = |name: &str| {
        crate::lisp::types::SymbolName::find(name)
            .unwrap_or_else(|| panic!("`{name}' is interned after the load"))
    };
    let consed = symbol("cons-cells-consed");
    assert!(mapped_symbol(consed), "a counter's symbol is mapped");
    assert!(
        matches!(consed.cell().forward(), Some(crate::lisp::alloc::LispFwd::Counter(counter))
            if std::ptr::eq(counter, &crate::lisp::alloc::counters::CONS_CELLS_CONSED)),
        "cons-cells-consed forwards to alloc.c's counter"
    );
    let history = symbol("history-delete-duplicates");
    assert!(mapped_symbol(history) && history.cell().has_c_slot());
    let wrap = symbol("word-wrap");
    assert!(mapped_symbol(wrap) && wrap.cell().is_native_buffer_slot());
    let throw = symbol("throw-on-input");
    assert!(
        matches!(throw.cell().forward(), Some(crate::lisp::alloc::LispFwd::Obj(variable))
            if target.c_variables.holds(variable.as_ptr() as usize)),
        "throw-on-input forwards to the loading process's C variable"
    );
    assert_eq!(throw.cell().value(), Some(Value::Integer(17)));
    assert!(symbol("last-command").cell().kboard_offset().is_some());
    drop(target);
}

#[test]
fn a_process_made_for_an_image_makes_its_frame_terminal_and_kboard_after_the_load() {
    // A dumped Emacs makes no terminal, frame, window or kboard before its
    // dump is read: init_window_once and syms_of_keyboard run in temacs
    // alone (emacs.c 1967's `if (!initialized)'), and pdumper_load's
    // hooks make them after the load: the kboard by
    // syms_of_keyboard_for_pdumper's allocate_kboard (keyboard.c 13937),
    // the terminal, the frame and its windows by make_initial_frame
    // (window.c's init_window_once_for_pdumper, a late hook), the
    // minibuffer window showing the image's " *Minibuf-0*".  Neither
    // `main-thread' (thread.c's DEFVAR_LISP, syms_of_threads) nor
    // `us-ascii' (coding.c's reset_coding_after_pdumper_load) is made
    // before the load: each is the image's symbol.
    let fresh = Interpreter::for_image();
    fresh.select_symbol_owner();
    assert!(
        fresh.frame_states.is_empty(),
        "a process made for an image has no frame before the load"
    );
    assert!(
        fresh.terminals.is_empty(),
        "a process made for an image has no terminal before the load"
    );
    assert!(
        fresh.minibuf_window().is_none() && fresh.selected_window().is_none(),
        "a process made for an image has no window before the load"
    );
    assert!(
        fresh.initial_kboard.is_none() && fresh.c_variables.current_kboard_if_any().is_none(),
        "a process made for an image has no kboard before the load"
    );
    for name in ["main-thread", "us-ascii", " *Minibuf-0*"] {
        assert!(
            crate::lisp::types::SymbolName::find(name).is_none()
                && fresh.find_buffer_id(name).is_none(),
            "a process made for an image has no `{name}' before the load"
        );
    }
    drop(fresh);
    let mut interp = Interpreter::new();
    let minibuffer = lisp_step(&mut interp, "(window-buffer (minibuffer-window))");
    let (mut target, _image, loaded) = load_graph_image(&mut interp, "zz-frames", minibuffer);
    target.select_symbol_owner();
    for name in ["main-thread", "us-ascii"] {
        let symbol = crate::lisp::types::SymbolName::find(name)
            .unwrap_or_else(|| panic!("`{name}' is interned after the load"));
        assert!(mapped_symbol(symbol), "`{name}' is the image's symbol");
    }
    assert_eq!(
        target.safe_terminal_coding,
        crate::lisp::types::SymbolName::find("us-ascii")
    );
    assert_eq!(
        lisp_step(
            &mut target,
            "(list (eq main-thread (current-thread))
                   (length (frame-list)) (length (terminal-list))
                   (terminal-name (frame-terminal))
                   (frame-parameter nil 'minibuffer) (frame-parameter nil 'name)
                   (eq terminal-frame (selected-frame))
                   (buffer-name (window-buffer (frame-root-window)))
                   (buffer-name (window-buffer (minibuffer-window)))
                   (minibufferp (window-buffer (minibuffer-window)))
                   (eq (keymap-parent local-function-key-map) function-key-map)
                   input-decode-map window-system last-command)"
        ),
        lisp_step(
            &mut target,
            "'(t 1 1 \"initial_terminal\" t \"F1\" t \"*scratch*\" \" *Minibuf-0*\" t t
               (keymap) nil nil)"
        )
    );
    assert!(
        loaded.eq_value(lisp_step(
            &mut target,
            "(window-buffer (minibuffer-window))"
        )),
        "the minibuffer window shows the image's buffer"
    );
    drop(target);
}

/// A graph held by the variable VAR of SOURCE, a process made by
/// Interpreter::new: the process dumped whole, as Fdump_emacs_portable
/// dumps every static root and the obarray (GNU has no image of a part
/// of a process), and loaded into a process made for one, installed and
/// initialized (pdumper.c:5650: a dump loads into a fresh process
/// only).  The loaded process, its image, and VAR's value there.
fn load_graph_image(
    source: &mut Interpreter,
    var: &str,
    graph: Value,
) -> (Interpreter, super::load::LoadedImage, Value) {
    source.set_symbol_value_cell(var, graph);
    let (target, image) = load_whole_image_with_header(source, "zz-graph.pdmp");
    let loaded = target
        .symbol_value(var)
        .unwrap_or_else(|| panic!("the image binds `{var}'"));
    (target, image, loaded)
}

/// The image of the whole process SOURCE (RootSource::Interpreter).
fn whole_image_bytes(source: &Interpreter) -> Vec<u8> {
    let mut ctx = DumpContext::new(false, source.main_thread());
    if let Err(error) = write_image(&mut ctx, source, RootSource::Interpreter) {
        match error {
            super::context::DumpError::Unsupported(unsupported) => {
                panic!("unsupported: {}", unsupported.message)
            }
            super::context::DumpError::Lisp(error) => panic!("dump: {error:?}"),
        }
    }
    ctx.buffer().to_vec()
}

/// The header of the whole process SOURCE's image.
fn whole_image_header(source: &Interpreter) -> DumpHeader {
    validate_header(&whole_image_bytes(source)).expect("a valid header")
}

/// `load_whole_image', with the loaded image's header, roots and records.
fn load_whole_image_with_header(
    source: &Interpreter,
    filename: &str,
) -> (Interpreter, super::load::LoadedImage) {
    // The image is written before the loading process is made: written
    // after, it reaches that process's main thread, a thread object,
    // which dump_vectorlike refuses (pseudovector type 22).
    let bytes = whole_image_bytes(source);
    let mut target = Interpreter::for_image();
    let image = load_image_bytes_into(&bytes, &mut target, filename);
    (target, image)
}

/// A whole image's BYTES loaded into TARGET, a process made for one
/// (Interpreter::for_image), installed and initialized.  What the load
/// and the install allocate is the image's, in blocks of their own, as in
/// pdumper_load.
fn load_image_bytes_into(
    bytes: &[u8],
    target: &mut Interpreter,
    filename: &str,
) -> super::load::LoadedImage {
    let region = crate::lisp::alloc::ImageRegion::open();
    let image = load_image(bytes, target).unwrap_or_else(|error| panic!("load: {error:?}"));
    install_whole_image(target, &image, bytes.len(), filename);
    drop(region);
    run_load_hooks(target);
    target
        .init_after_pdump_load()
        .expect("initialize the loaded process");
    image
}

/// pdumper_load's install of a loaded image's symbols and roots.
fn install_whole_image(
    target: &mut Interpreter,
    image: &super::load::LoadedImage,
    len: usize,
    filename: &str,
) {
    target
        .install_image(
            image,
            crate::lisp::eval::PdumperLoadRecord {
                filename: filename.into(),
                load_time: std::time::Duration::ZERO,
                dump_size: len as u64,
            },
        )
        .expect("install the image's symbols");
}

#[test]
fn the_dumping_process_s_subrs_defsyms_and_c_values_come_from_its_image() {
    // emacs.c:main runs the syms_of_* functions in temacs alone (`if
    // (!initialized)', 2313), and a dumped Emacs answers from the dump for
    // what they made: a DEFSUBR (lread.c:defsubr, `car' and its subr), a
    // name only a DEFSYM makes (process.c's `comm'), and a name a C
    // variable's value interns (font.c's BUILD_STYLE_TABLE,
    // `reverse-oblique' in `font-slant-table').  The subr is the one a
    // dumped list holds, the plist put before the dump is car's, and each
    // name is the list's.  GNU's batch session, dumped and loaded,
    // answers (t t zz-v t t t t 1 nil "comm").
    let mut source = Interpreter::new();
    lisp_step(
        &mut source,
        "(progn
           (put 'car 'zz-p 'zz-v)
           (setq zz-names (list 'car 'comm 'reverse-oblique (symbol-function 'car)))
           nil)",
    );
    let mut target = load_whole_image(&source, "zz-syms-of.pdmp");
    let answer = lisp_step(
        &mut target,
        r#"(prin1-to-string
             (list (subrp (symbol-function 'car))
                   (eq (symbol-function 'car) (nth 3 zz-names))
                   (get 'car 'zz-p)
                   (eq (car zz-names) 'car)
                   (eq (intern-soft "comm") (nth 1 zz-names))
                   (eq (intern-soft "reverse-oblique") (nth 2 zz-names))
                   (eq (aref (aref font-slant-table 0) 1) (nth 2 zz-names))
                   (funcall (nth 3 zz-names) '(1 2))
                   (symbol-plist 'comm)
                   (symbol-name (nth 1 zz-names))))"#,
    );
    assert_eq!(
        string_like(&answer).expect("printed").text,
        "(t t zz-v t t t t 1 nil \"comm\")"
    );
}

#[test]
fn the_image_maps_the_symbols_only_the_dumping_process_makes() {
    // pdumper.c:dump_symbol writes a heap symbol where it lies, and the
    // load maps it there: a DEFSUBR's name interned by intern_c_string
    // (lread.c:defsubr) and a name a C variable's value interns are such
    // symbols.  The syms_of_* functions run in temacs alone (emacs.c
    // 2313's `if (!initialized)'), so what they make is the image's:
    // GNU copies only lispsym's entries in (RELOC_EMACS_COPY_FROM_DUMP),
    // and this lispsym holds nil and t alone, so in the loaded process
    // `car', `comm' and `reverse-oblique' are cells of the image.
    let mut source = Interpreter::new();
    lisp_step(&mut source, "(progn (put 'car 'zz-p 'zz-v) nil)");
    let target = load_whole_image(&source, "zz-mapped-syms-of.pdmp");
    target.select_symbol_owner();
    for name in ["car", "comm", "reverse-oblique"] {
        let symbol = SymbolName::find(name).expect("the loaded process has the name");
        assert!(
            crate::lisp::alloc::DUMP
                .contains(symbol.cell() as *const crate::lisp::alloc::SymbolCell as usize),
            "`{name}' is the image's cell"
        );
    }
}

#[test]
fn uninterned_private_and_watched_symbols_are_cells_of_the_image() {
    // pdumper.c's dump_symbol writes every symbol that is not lispsym's
    // where it lies, its header's `interned' and `trapped_write' copied
    // (DUMP_FIELD_COPY) and its `next' a raw pointer (dump_field_lv_rawptr),
    // and dump_obarray writes a private obarray as a pseudovector whose
    // buckets dump_obarray_buckets writes in the dump; the load relocates
    // them where they lie.  So an uninterned symbol, two symbols of one
    // bucket of a private obarray and a watched symbol are cells of the
    // image, each with its `interned', the second of the bucket's `next'
    // the first, the watched one's trapped write kept, and the obarray
    // and its buckets are the image's.
    use crate::lisp::alloc::SymbolInterned;
    let mut source = Interpreter::new();
    let graph = lisp_step(
        &mut source,
        r#"(let ((ob (obarray-make)))
             (defvar zz-watched 1)
             (add-variable-watcher 'zz-watched #'ignore)
             (vector (make-symbol "zz-unint") (intern "zz-s1" ob) (intern "zz-s4" ob)
                     'zz-watched ob))"#,
    );
    let (target, _, loaded) = load_graph_image(&mut source, "zz-v", graph);
    target.select_symbol_owner();
    let Kind::Vector(slots) = loaded.kind() else {
        panic!("the graph is a vector")
    };
    let slot = |index: usize| slots.get(index).expect("a slot");
    let symbol = |index: usize| {
        let Kind::Symbol(symbol) = slot(index).kind() else {
            panic!("slot {index} is a symbol")
        };
        symbol
    };
    for (index, interned) in [
        (0, SymbolInterned::Uninterned),
        (1, SymbolInterned::Interned),
        (2, SymbolInterned::Interned),
        (3, SymbolInterned::InInitialObarray),
    ] {
        assert!(
            crate::lisp::alloc::DUMP.contains(std::ptr::from_ref(symbol(index).cell()) as usize),
            "slot {index} is a cell of the image"
        );
        assert_eq!(symbol(index).cell().interned(), interned, "slot {index}");
    }
    assert_eq!(
        symbol(2).cell().next.get(),
        Some(symbol(1)),
        "zz-s4 chains zz-s1, the first of its bucket"
    );
    assert!(
        symbol(3).cell().is_trapped_write(),
        "the watched symbol keeps its trapped write"
    );
    let Kind::Obarray(obarray) = slot(4).kind() else {
        panic!("slot 4 is the obarray")
    };
    assert!(mapped_object(slot(4)), "the private obarray is the image's");
    assert!(
        crate::lisp::alloc::DUMP.contains(obarray.buckets_address()),
        "its buckets are the image's"
    );
}

#[test]
fn a_native_compilation_unit_is_one_of_the_image_s_vectors() {
    // pdumper.c's dump_native_comp_unit writes a unit as a pseudovector of
    // the dump (START_DUMP_PVEC, its seven Lisp words by
    // dump_pseudovector_lisp_fields, data_fdoc_v nil, data_imp_relocs,
    // the two flags and the handle zero) and names it by a
    // RELOC_NATIVE_COMP_UNIT of the late relocations, which reopens it
    // where it lies (dump_do_dump_relocation's dump_ptr (dump_base,
    // reloc_offset)).  So after a whole image is loaded, the unit is one
    // of its vectors, its Lisp words relocated in place (its file the
    // pair load--fixup-all-elns made, a vector another object holds the
    // same object, its documentation vector nil), its other words as
    // dumped, and the late phase's unit; and an image of the loaded
    // process maps it again.
    let mut source = Interpreter::new();
    let fields = lisp_step(
        &mut source,
        r#"(list (cons "zz-installed.eln" "zz-local.eln") '((comp-speed . 2))
                 (make-hash-table :test 'eq) (make-hash-table :test 'equal)
                 (vector "zz-doc") (vector "zz-data" 'zz-sym) (vector (list 1 2)))"#,
    );
    let mut slots = [Value::Nil; 7];
    let mut rest = fields;
    for slot in &mut slots {
        *slot = rest.car().expect("a field");
        rest = rest.cdr().expect("the fields' list");
    }
    let printed = slots.map(|field| field.to_string());
    let unit = crate::lisp::types::NativeUnitRef::new();
    unit.set_fields(slots);
    let graph = Value::vector([Value::NativeCompUnit(unit), slots[5]]);
    let check = |image: &super::load::LoadedImage, loaded: Value, which: &str| {
        let Kind::Vector(graph) = loaded.kind() else {
            panic!("the graph is a vector")
        };
        let held = graph.get(0).expect("the unit's slot");
        let Kind::NativeCompUnit(unit) = held.kind() else {
            panic!("{which}: slot 0 is a native compilation unit")
        };
        assert!(mapped_object(held), "{which}: the unit is the image's");
        assert!(
            image.native_units.len() == 1 && image.native_units[0].ptr_eq(&unit),
            "{which}: the late relocation names the unit where it lies"
        );
        for index in [0, 1, 6] {
            assert_eq!(
                unit.field(index).to_string(),
                printed[index],
                "{which}: field {index}"
            );
        }
        assert!(
            unit.field(5)
                .eq_value(graph.get(1).expect("the data vector's slot")),
            "{which}: the data vector is the one the graph holds"
        );
        assert_eq!(unit.field(5).to_string(), printed[5], "{which}: field 5");
        assert!(unit.field(4).is_nil(), "{which}: data_fdoc_v is nil");
        for index in [2, 3] {
            assert!(
                matches!(unit.field(index).kind(), Kind::HashTable(_))
                    && mapped_object(unit.field(index)),
                "{which}: field {index} is a hash table of the image"
            );
        }
        assert!(
            !unit.is_loaded()
                && !unit.loaded_once.get()
                && !unit.load_ongoing.get()
                && unit.impure_relocations().is_null(),
            "{which}: no handle, flag or relocations until the late phase"
        );
    };
    let (target, image, loaded) = load_graph_image(&mut source, "zz-v", graph);
    check(&image, loaded, "the first image");
    let bytes = whole_image_bytes(&target);
    let mut again = Interpreter::for_image();
    let image = load_image_bytes_into(&bytes, &mut again, "zz-unit-2.pdmp");
    let loaded = again
        .symbol_value("zz-v")
        .expect("the second image binds `zz-v'");
    check(&image, loaded, "the second image");
    // A dumped object is never swept (sweep_vectors walks the heap's
    // blocks alone, so cleanup_vector's unload_comp_unit never sees a
    // dumped unit): with nothing holding the unit, a collection leaves it
    // where it lies, as it was.
    let unit = image.native_units[0];
    drop(image);
    lisp_step(&mut again, "(progn (setq zz-v nil) (garbage-collect) nil)");
    assert!(
        matches!(Value::NativeCompUnit(unit).kind(), Kind::NativeCompUnit(_))
            && unit.field(0).to_string() == printed[0]
            && unit.field(5).to_string() == printed[5],
        "a collection leaves the unreachable unit as it was"
    );
    drop(target);
}

#[test]
fn lispsym_s_names_after_a_load_are_strings_of_the_image() {
    // pdumper.c dumps every lispsym entry by dump_symbol
    // (dump_drain_copied_objects, 3392-3432), its name a string of the
    // dump (dump_field_lv of u.s.name, 2491), and the load copies the
    // cells back whole (RELOC_EMACS_COPY_FROM_DUMP, 5544-5549).  So in a
    // loaded process Qnil's, Qt's and Qunbound's names are the dump's
    // strings, "nil", "t" and "unbound" (globals.h's defsym_name; lread.c
    // 4996's define_symbol names every entry), nil and t are interned in
    // the initial obarray and Qunbound is not (5004), as the dumping
    // process had them.  Round 484's base (a88e6fd7) fails at the first
    // assertion on a mapped string: its load made "nil" and "t" anew, and
    // it left Qunbound unnamed.
    use crate::lisp::alloc::SymbolInterned;
    let source = Interpreter::new();
    let target = load_whole_image(&source, "zz-lispsym-names.pdmp");
    target.select_symbol_owner();
    for (index, name, interned) in [
        (0, "nil", SymbolInterned::InInitialObarray),
        (1, "t", SymbolInterned::InInitialObarray),
        (2, "unbound", SymbolInterned::Uninterned),
    ] {
        let cell = crate::lisp::alloc::builtin_lisp_symbol(index);
        let held = cell.lisp_name.get();
        assert_eq!(
            string_like(&held).map(|string| string.text),
            Some(name.to_owned()),
            "lispsym's entry {index} is named `{name}'"
        );
        assert!(
            mapped_object(held),
            "the name of `{name}' is a string of the image"
        );
        assert_eq!(cell.interned(), interned, "the `interned' of `{name}'");
    }
    assert!(
        SymbolName::find("nil").is_some_and(|symbol| symbol == SymbolName::nil())
            && SymbolName::find("t").is_some_and(|symbol| symbol == SymbolName::t()),
        "the initial obarray holds lispsym's nil and t under their names"
    );
    assert!(
        SymbolName::find("unbound").is_none_or(|symbol| !symbol.cell().is_c_symbol()),
        "no name of the initial obarray is Qunbound's cell"
    );
}

#[test]
fn an_image_holds_lispsym_s_cells_whole_under_one_copy_relocation() {
    // pdumper.c's dump_drain_copied_objects (3392-3432) writes each
    // lispsym entry in the discardable section with no object start
    // (3407-3412) and a dump_emacs_reloc_copy_from_dump of the cell (3430;
    // 1510-1528), and drain_reloc_list merges the copies of adjacent cells
    // (dump_merge_emacs_relocs, 3885-3924).  So an image's copies from the
    // dump are one: into lispsym from its first byte, every cell of it
    // (144 bytes while its entries are nil, t and Qunbound), out of the
    // discardable section; no object start lies inside those bytes; and
    // each cell there has its gcmarkbit clear (dump_symbol's eassert,
    // 2485) and is marked as no cell of the image's mapped blocks, which
    // the load's copy of the bytes brings into lispsym.  Round 484's base
    // (a88e6fd7) fails at the copies: two, of its records of nil and t in
    // the hot section, which carry no length.
    let source = Interpreter::new();
    let bytes = whole_image_bytes(&source);
    let header = validate_header(&bytes).expect("a valid header");
    let word = |at: usize| u32::from_le_bytes(bytes[at..at + 4].try_into().expect("a word"));
    let copies = (0..header.emacs_relocs.nr_entries as usize)
        .map(|index| header.emacs_relocs.offset as usize + index * EMACS_RELOC_LEN)
        .filter(|at| word(*at) == EmacsRelocKind::CopyFromDump.to_u32())
        .map(|at| (word(at + 4), word(at + 8), word(at + 12)))
        .collect::<Vec<_>>();
    let cells = (crate::lisp::alloc::LISPSYM_SIZE * crate::lisp::alloc::SYMBOL_CELL_BYTES) as u32;
    assert_eq!(copies.len(), 1, "one copy relocation: {copies:?}");
    let (entry, offset, length) = copies[0];
    assert_eq!(
        (entry, length),
        (0, cells),
        "the copy is of every cell of lispsym"
    );
    assert!(
        header.discardable_start <= offset && offset + length <= header.cold_start,
        "the cells are in the discardable section"
    );
    let starts = (0..header.object_starts.nr_entries as usize)
        .map(|index| word(header.object_starts.offset as usize + index * TABLE_ENTRY_LEN))
        .filter(|start| (offset..offset + length).contains(start))
        .collect::<Vec<_>>();
    assert!(
        starts.is_empty(),
        "no object start lies inside the copied cells: {starts:?}"
    );
    // A cell's first word: its flags' byte, then its bits' byte, whose
    // first bit (the word's bit 8) is the gcmarkbit and whose last (bit
    // 15) says a cell of the image's mapped blocks (alloc/symbols.rs).
    for cell in 0..crate::lisp::alloc::LISPSYM_SIZE {
        let at = offset as usize + cell * crate::lisp::alloc::SYMBOL_CELL_BYTES;
        let first = u64::from_le_bytes(bytes[at..at + 8].try_into().expect("a word"));
        assert_eq!(
            first & (1 << 8 | 1 << 15),
            0,
            "the image's cell {cell} is unmarked and no mapped cell: {first:#x}"
        );
    }
}

#[test]
fn an_image_names_a_lispsym_symbol_by_its_offset_from_lispsym() {
    // pdumper.c's dump_object_self_representing_p (736-739) takes a
    // fixnum and a builtin symbol (dump_builtin_symbol_p, 726-729:
    // c_symbol_p), whose word dump_field_lv copies as it is (1789-1796):
    // the entry's offset from lispsym (lisp.h's LISPSYM_INITIALLY), 48
    // for Qt.  So a root whose value is t is an immediate relocation of
    // the word 48, and an image naming a word that is no fixnum and no
    // lispsym cell's offset is refused, not read as a symbol.  Round
    // 484's base (a88e6fd7) fails at the first assertion: it wrote t as
    // 16, one of three words of its own (nil 0, Qunbound 8).
    let mut interp = Interpreter::new();
    let bytes = dump(&mut interp, vec![(RootSlot::LocalTimeZoneRule, Value::T)]);
    let header = validate_header(&bytes).expect("a valid header");
    let time_zone = (RootSlot::LocalTimeZoneRule as u32).to_le_bytes();
    let at = (0..header.emacs_relocs.nr_entries)
        .map(|index| (header.emacs_relocs.offset + index * EMACS_RELOC_LEN as u32) as usize)
        .find(|at| bytes[at + 4..at + 8] == time_zone)
        .expect("the time zone root's relocation");
    let payload = u64::from_le_bytes(bytes[at + 8..at + 16].try_into().expect("a word"));
    assert_eq!(payload, 48, "t is named by lispsym's second cell's offset");
    assert_eq!(payload, Value::T.word() as u64);
    for (word, what) in [(16_u64, "inside nil's cell"), (144, "past lispsym")] {
        let mut renamed = bytes.clone();
        renamed[at + 8..at + 16].copy_from_slice(&word.to_le_bytes());
        match load_image(&renamed, &mut Interpreter::for_image()) {
            Err(LoadError::Error(message)) => {
                assert!(message.starts_with("unknown immediate word"), "{message}");
            }
            Err(other) => panic!("{what}: refused for another reason: {other:?}"),
            Ok(image) => panic!("{what}: the word {word} was read: {:?}", image.roots),
        }
    }
    let image =
        load_image(&bytes, &mut Interpreter::for_image()).expect("the image as written loads");
    assert_eq!(image.roots, vec![(RootSlot::LocalTimeZoneRule, Value::T)]);
}

#[test]
fn a_load_files_lispsym_s_interned_cells_in_the_initial_obarray() {
    // GNU's initial obarray is dumped with its buckets (dump_obarray,
    // 2775), so Qnil and Qt are in it after a load because the dumping
    // process had them there.  Until an image carries those buckets the
    // loader files the image's symbols, lispsym's cells among them, and a
    // process made for an image has neither name before its load: an
    // image of explicit roots, which lists no obarray, loaded into one
    // leaves nil and t found by their names, and no other symbol of those
    // names made.  Round 484's base (a88e6fd7) answers the same: a guard.
    let mut interp = Interpreter::new();
    let bytes = dump(&mut interp, vec![(RootSlot::LocalTimeZoneRule, Value::T)]);
    let mut target = Interpreter::for_image();
    target.select_symbol_owner();
    assert!(
        SymbolName::find("nil").is_none() && SymbolName::find("t").is_none(),
        "a process made for an image has no nil or t in its obarray before the load"
    );
    let image = load_image(&bytes, &mut target).expect("the image loads");
    assert!(image.obarray.is_empty(), "explicit roots dump no obarray");
    target.select_symbol_owner();
    assert_eq!(SymbolName::find("nil"), Some(SymbolName::nil()));
    assert_eq!(SymbolName::find("t"), Some(SymbolName::t()));
    // Fintern of either name finds the cell and makes no symbol.
    let names = target.standard_obarray_count();
    assert_eq!(SymbolName::intern_str("nil"), SymbolName::nil());
    assert_eq!(SymbolName::intern_str("t"), SymbolName::t());
    assert_eq!(target.standard_obarray_count(), names);
}

#[test]
fn a_copy_relocation_that_is_not_of_whole_cells_of_lispsym_is_refused() {
    // pdumper.c's dump_do_emacs_relocation copies reloc.length bytes of
    // the dump to emacs_ptr_at (reloc.emacs_offset) (5544-5549); GNU
    // trusts its dump.  This loader reads an image's tables as data and
    // refuses a copy the dumper does not write: one that is not of whole
    // cells, that is of no bytes, that leaves lispsym, that is not
    // word-aligned, or whose bytes are outside the discardable section.
    // The image as written loads.  (The copy's length is round 484's:
    // its base, a88e6fd7, read none.)
    let mut interp = Interpreter::new();
    let bytes = dump(&mut interp, vec![(RootSlot::LocalTimeZoneRule, Value::T)]);
    let header = validate_header(&bytes).expect("a valid header");
    // The copies are the table's first entries.
    let at = header.emacs_relocs.offset as usize;
    let kind = u32::from_le_bytes(bytes[at..at + 4].try_into().expect("a word"));
    assert_eq!(kind, EmacsRelocKind::CopyFromDump.to_u32());
    let payload = u64::from_le_bytes(bytes[at + 8..at + 16].try_into().expect("a word"));
    let (offset, length) = (payload & 0xFFFF_FFFF, payload >> 32);
    let cell = crate::lisp::alloc::SYMBOL_CELL_BYTES as u64;
    assert_eq!(length, cell * crate::lisp::alloc::LISPSYM_SIZE as u64);
    for (entry, offset, length, what) in [
        (0, offset, length - 8, "not whole cells"),
        (0, offset, 0, "no bytes"),
        (cell, offset, length, "past lispsym's end"),
        (8, offset, length - cell, "not at a cell of lispsym"),
        (0, offset + 4, length, "not word-aligned"),
        (
            0,
            u64::from(header.discardable_start) - cell,
            length,
            "in the hot section",
        ),
        (
            0,
            u64::from(header.cold_start) - cell,
            length,
            "into the cold section",
        ),
    ] {
        let mut changed = bytes.clone();
        changed[at + 4..at + 8].copy_from_slice(&(entry as u32).to_le_bytes());
        changed[at + 8..at + 16].copy_from_slice(&(offset | length << 32).to_le_bytes());
        match load_image(&changed, &mut Interpreter::for_image()) {
            Err(LoadError::Error(message)) => {
                assert!(
                    message.starts_with("the copy relocation"),
                    "{what}: {message}"
                );
            }
            Err(other) => panic!("{what}: refused for another reason: {other:?}"),
            Ok(_) => panic!("{what}: the image was loaded"),
        }
    }
    load_image(&bytes, &mut Interpreter::for_image()).expect("the image as written loads");
}

#[test]
fn a_copied_cell_that_is_interned_and_has_no_string_for_its_name_is_refused() {
    // The loader files a copied cell of lispsym whose first word says
    // SYMBOL_INTERNED_IN_INITIAL_OBARRAY under its name, as it files a
    // mapped symbol, and it refuses a mapped symbol whose name word no
    // relocation makes a string of the image's blocks
    // (`adopt_symbol_blocks': GNU reads its dump without a check; this
    // loader reads an image as data).  It refuses a copied cell the
    // same: nil's cell with its name's relocation taken out of the table
    // and the word nil, and with the relocation made a cons's, are each
    // an error of the load, and the image as written loads.  Before the
    // check the first of the two panicked where the cell was filed
    // ("a string name": the review's F5).
    let mut interp = Interpreter::new();
    let bytes = dump(&mut interp, vec![(RootSlot::LocalTimeZoneRule, Value::T)]);
    let header = validate_header(&bytes).expect("a valid header");
    let word = |at: usize| u32::from_le_bytes(bytes[at..at + 4].try_into().expect("a word"));
    // The copy is the first Emacs relocation, nil's cell its first, and
    // a cell's name its second word.
    let copy = header.emacs_relocs.offset as usize;
    assert_eq!(word(copy), EmacsRelocKind::CopyFromDump.to_u32());
    let name = word(copy + 8) + 8;
    let table = header.dump_relocs[EARLY_RELOCS];
    let entry_at = |index: u32| (table.offset + index * RELOC_ENTRY_LEN as u32) as usize;
    let index = (0..table.nr_entries)
        .find(|index| dump_reloc_offset(word(entry_at(*index))) == name)
        .expect("the relocation of nil's name");
    assert_eq!(
        dump_reloc_type(word(entry_at(index))),
        RelocType::DumpToDumpString as u32
    );
    let refused = |changed: &[u8], what: &str, message_start: &str| match load_image(
        changed,
        &mut Interpreter::for_image(),
    ) {
        Err(LoadError::Error(message)) => {
            assert!(message.starts_with(message_start), "{what}: {message}");
        }
        Err(other) => panic!("{what}: refused for another reason: {other:?}"),
        Ok(_) => panic!("{what}: the image was loaded"),
    };
    // No relocation at the name, which is nil: the table one entry
    // shorter, the entries after it moved down.
    let mut unnamed = bytes.clone();
    unnamed.copy_within(
        entry_at(index) + RELOC_ENTRY_LEN..entry_at(table.nr_entries),
        entry_at(index),
    );
    let mut shorter = validate_header(&bytes).expect("a valid header");
    shorter.dump_relocs[EARLY_RELOCS].nr_entries -= 1;
    unnamed[..HEADER_LEN].copy_from_slice(&shorter.to_bytes());
    unnamed[name as usize..name as usize + 8].copy_from_slice(&0_u64.to_le_bytes());
    refused(
        &unnamed,
        "no relocation at the name",
        "the copied symbol at",
    );
    // A relocation of another type at the name.
    let mut other = bytes.clone();
    other[entry_at(index)..entry_at(index) + RELOC_ENTRY_LEN]
        .copy_from_slice(&dump_reloc(name, RelocType::DumpToDumpCons).to_le_bytes());
    refused(&other, "a cons for a name", "symbol name at");
    load_image(&bytes, &mut Interpreter::for_image()).expect("the image as written loads");
}

#[test]
fn variable_aliases_of_nil_and_t_point_at_lispsym_s_cells_after_a_load() {
    // pdumper.c's dump_symbol writes a symbol's val.alias as a raw
    // pointer (dump_field_lv_rawptr, 2498-2502), and dump_do_fixup
    // writes a raw pointer to a builtin symbol as the symbol's offset in
    // Emacs with a RELOC_DUMP_TO_EMACS_PTR_RAW (4010-4013), which the
    // load makes the cell's address (5377).  So an alias of nil and one
    // of t, dumped and loaded, are cells of the image whose alias is
    // lispsym's cell.  After (defvaralias 'zz-alias-nil nil) and
    // (defvaralias 'zz-alias-t t), a dump and a load, GNU answers
    // (nil t nil t (setting-constant zz-alias-t)) for the form below,
    // and round 484's base (bin/h483b) too: a guard.
    let mut source = Interpreter::new();
    lisp_step(
        &mut source,
        "(progn (defvaralias 'zz-alias-nil nil) (defvaralias 'zz-alias-t t) nil)",
    );
    let mut target = load_whole_image(&source, "zz-aliases.pdmp");
    target.select_symbol_owner();
    for (name, target_cell) in [
        ("zz-alias-nil", SymbolName::nil()),
        ("zz-alias-t", SymbolName::t()),
    ] {
        let alias = SymbolName::find(name).expect("the alias is interned after the load");
        assert!(mapped_symbol(alias), "`{name}' is a cell of the image");
        assert_eq!(
            alias.cell().alias(),
            Some(target_cell),
            "`{name}' points at lispsym's cell"
        );
    }
    let answer = lisp_step(
        &mut target,
        "(prin1-to-string
           (list zz-alias-nil zz-alias-t
                 (indirect-variable 'zz-alias-nil) (indirect-variable 'zz-alias-t)
                 (condition-case err (setq zz-alias-t 1) (error err))))",
    );
    assert_eq!(
        string_like(&answer).expect("printed").text,
        "(nil t nil t (setting-constant zz-alias-t))"
    );
}
