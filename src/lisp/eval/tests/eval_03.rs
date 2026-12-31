use super::*;

#[test]
fn cl_prin1_to_string_autoloads_from_cl_print() {
    assert_string_value(
        eval_str_with_upstream_batch("(cl-prin1-to-string '(a b))"),
        "(a b)",
    );
}

#[test]
fn prin1_to_string_roundtrips_upstream_symbol_cases() {
    let symbols = vec![
        "", "&", "*", "+", "-", "/", "0E", "0e", "<", "=", ">", "E", "E0", "NaN", "\"", "#", "#x0",
        "'", "''", "(", ")", "+00", ",", "-0", ".", ".0", "0", "0.0", "0E0", "0e0", "1E+",
        "1E+NaN", "1e+", "1e+NaN", ";", "?", "[", "\\", "]", "`", "_", "a", "e", "e0", "x", "{",
        "|", "}", "~", ":", "’", "’bar", "\t", "\n", " ", "\u{00A0}", "\u{200B}", "0",
    ];
    let mut interp = Interpreter::new();
    let mut env: Env = crate::lisp::types::Env::new();

    let roundtrip = |interp: &mut Interpreter, env: &mut Env, name: &str| {
        let rendered = primitives::call(
            interp,
            "prin1-to-string",
            &[Value::Symbol(name.to_string().into())],
            env,
        )
        .expect("symbol should print");
        let rendered = primitives::string_text(&rendered).expect("rendered symbol string");
        let parsed = Reader::new(&rendered)
            .read()
            .expect("printed symbol should parse")
            .expect("printed symbol should yield one form");
        assert_eq!(
            parsed,
            Value::Symbol(name.to_string().into()),
            "symbol {:?} printed as {:?}",
            name,
            rendered
        );
    };

    for symbol in &symbols {
        roundtrip(&mut interp, &mut env, symbol);
    }
    for left in &symbols {
        for right in &symbols {
            roundtrip(&mut interp, &mut env, &format!("{left}{right}"));
        }
    }
}

// print.c graphic_base_p reads `unicode-category-table', which the
// preloaded characters.el fills: these run in the loaded runtime.
#[test]
fn prin1_to_string_matches_upstream_integer_character_cases() {
    let printed = eval_str_with_upstream_batch_features(
        &[],
        r#"
            (let ((print-integers-as-characters t))
              (prin1-to-string
               '(?? ?\; ?\( ?\) ?\{ ?\} ?\[ ?\] ?\" ?\' ?\\ ?f ?~ ?Á 32
                 ?\n ?\r ?\t ?\b ?\f ?\a ?\v ?\e ?\d)))
            "#,
    );
    assert_string_value(
        printed,
        r#"(?? ?\; ?\( ?\) ?\{ ?\} ?\[ ?\] ?\" ?\' ?\\ ?f ?~ ?Á ?\s ?\n ?\r ?\t ?\b ?\f 7 11 27 127)"#,
    );
}

#[test]
fn princ_matches_upstream_integer_character_cases() {
    assert_string_value(
        eval_str_with_upstream_batch_features(
            &[],
            r#"
                (let ((print-integers-as-characters t))
                  (with-output-to-string
                    (mapc #'princ '(?? ?\; ?\( ?\) ?\{ ?\} ?\[ ?\] ?\" ?\' ?\\
                                    ?x 32 ?\n ?\r ?\t ?\b ?\f 7 11 27 127))))
                "#,
        ),
        "???;?(?)?{?}?[?]?\"?'?\\?x?\\s?\\n?\\r?\\t?\\b?\\f71127127",
    );
}

#[test]
fn prin1_to_string_escapes_leading_dot_symbols() {
    assert_string_value(eval_str(r#"(prin1-to-string '.foo)"#), r#"\.foo"#);
    assert_string_value(eval_str(r#"(prin1-to-string '.foo.)"#), r#"\.foo."#);
    assert_string_value(eval_str(r#"(prin1-to-string 'foo.bar)"#), "foo.bar");
}

#[test]
fn cl_prin1_respects_charset_text_property_modes() {
    run_with_large_stack(|| {
        assert_eq!(
            eval_str_with_upstream_batch(
                r##"
                    (list
                     (let ((print-charset-text-property nil))
                       (if (string-match
                            "charset"
                            (cl-prin1-to-string
                             (propertize "a" 'charset 'unicode)))
                           t nil))
                     (let ((print-charset-text-property 'default))
                       (if (string-match
                            "charset"
                            (cl-prin1-to-string
                             (propertize "\u00F6" 'charset 'ascii)))
                           t nil))
                     (let ((print-charset-text-property 'default))
                       (if (string-match
                            "charset"
                            (cl-prin1-to-string
                             (propertize "\u00F6" 'charset 'unicode)))
                           t nil))
                     (let ((print-charset-text-property 'default))
                       (if (string-match
                            "charset"
                            (cl-prin1-to-string
                             (propertize "a" 'charset 'unicode)))
                           t nil)))
                    "##
            ),
            Value::list([Value::T, Value::T, Value::T, Value::T])
        );
    });
}

#[test]
fn native_prin1_respects_dynamic_charset_text_property_modes() {
    run_with_large_stack(|| {
        assert_eq!(
            eval_str(
                r##"
                    (defun emaxx-test--native-prints-charset-p (text charset)
                      (if (string-match
                           "charset"
                           (prin1-to-string
                            (propertize text 'charset charset)))
                          t nil))
                    (list
                     (special-variable-p 'print-charset-text-property)
                     print-charset-text-property
                     (let ((print-charset-text-property nil))
                       (emaxx-test--native-prints-charset-p "ö" 'ascii))
                     ;; print.c print_prune_string_charset decides by
                     ;; CHAR_CHARSET: before any `set-charset-priority'
                     ;; (a LANG-less GNU session) the ordered list walk
                     ;; answers iso-8859-1 for U+00F6, so a `unicode'
                     ;; charset property is unsafe and printed; the
                     ;; batch gate's LANG=C selects the ASCII language
                     ;; environment, whose `(set-charset-priority 'ascii)'
                     ;; sets Vcharset_non_preferred_head so the same
                     ;; character answers `unicode' and the property is
                     ;; pruned (both observed on the oracle).
                     (let ((print-charset-text-property 'default))
                       (list
                        (emaxx-test--native-prints-charset-p "ö" 'ascii)
                        (emaxx-test--native-prints-charset-p "ö" 'unicode)
                        (emaxx-test--native-prints-charset-p "a" 'unicode)))
                     (progn
                       (set-charset-priority 'ascii)
                       (let ((print-charset-text-property 'default))
                         (list
                          (emaxx-test--native-prints-charset-p "ö" 'ascii)
                          (emaxx-test--native-prints-charset-p "ö" 'unicode)
                          (emaxx-test--native-prints-charset-p "a" 'unicode))))
                     (let ((print-charset-text-property t))
                       (list
                        (emaxx-test--native-prints-charset-p "ö" 'unicode)
                        (emaxx-test--native-prints-charset-p "a" 'unicode))))
                    "##,
            ),
            Value::list([
                Value::T,
                Value::Symbol("default".into()),
                Value::Nil,
                Value::list([Value::T, Value::T, Value::Nil]),
                Value::list([Value::T, Value::Nil, Value::Nil]),
                Value::list([Value::T, Value::T]),
            ])
        );
    });
}

#[test]
fn cl_prin1_preserves_native_counter_and_public_table_boundaries() {
    run_with_large_stack(|| {
        assert_eq!(
            eval_str_with_upstream_batch(
                r##"
                    (let* ((x (list 1))
                           (y "hello")
                           (g (gensym))
                           (print-circle t)
                           (print-gensym t)
                           (print-continuous-numbering t)
                           (print-number-table nil))
                      (let ((printed
                             (mapconcat #'cl-prin1-to-string
                                        `((,x ,x ,y ,y) (,g ,g) (,x ,y ,g) ,y))))
                        (list
                         (replace-regexp-in-string
                          "#:g[[:digit:]]+" "#:gN" printed)
                         (hash-table-count print-number-table)
                         (gethash g print-number-table))))
                    "##
            ),
            Value::list([
                Value::String(SharedText::from_host_str(
                    "(#1=(1) #1# #2=\"hello\" #2#)(#1=#2=#:gN #1#)((1) \"hello\" #1=#2#)\"hello\""
                ),),
                Value::Integer(1),
                Value::Integer(2),
            ])
        );
    });
}

#[test]
fn native_printer_continuous_numbering_uses_the_public_hash_table() {
    assert_eq!(
        eval_str_with_upstream_batch(
            r#"
                (let* ((x (list 1))
                       (print-circle t)
                       (print-continuous-numbering t)
                       (print-number-table nil))
                  (list (prin1-to-string (list x x))
                        (prin1-to-string x)
                        (hash-table-p print-number-table)
                        (gethash x print-number-table)))
            "#,
        ),
        Value::list([
            Value::String(SharedText::from_host_str("(#1=(1) #1#)")),
            Value::String(SharedText::from_host_str("#1#")),
            Value::T,
            Value::Integer(1),
        ])
    );
}

#[test]
fn cl_prin1_to_string_marks_circular_ellipsis() {
    run_with_large_stack(|| {
        assert_eq!(
            eval_str_with_upstream_batch(
                r##"
                    (let ((wide-obj (list 0 1 2 3 4))
                          (deep-obj (list 0 (list 1 (list 2 (list 3 (list 4))))))
                          (print-length 4)
                          (print-level 3))
                      (setf (nth 4 wide-obj) wide-obj)
                      (setf (car (cadadr (cadadr deep-obj))) deep-obj)
                      (equal
                       (list
                        (let* ((print-circle nil)
                               (result (cl-prin1-to-string wide-obj))
                               (pos (next-single-property-change
                                     0 'cl-print-ellipsis result))
                               (value (get-text-property
                                       pos 'cl-print-ellipsis result)))
                          (list result
                                (with-output-to-string
                                  (cl-print--expand-ellipsis value nil))))
                        (let* ((print-circle nil)
                               (result (cl-prin1-to-string deep-obj))
                               (pos (next-single-property-change
                                     0 'cl-print-ellipsis result))
                               (value (get-text-property
                                       pos 'cl-print-ellipsis result)))
                          (list result
                                (with-output-to-string
                                  (cl-print--expand-ellipsis value nil))))
                        (let* ((print-circle t)
                               (result (cl-prin1-to-string wide-obj))
                               (pos (next-single-property-change
                                     0 'cl-print-ellipsis result))
                               (value (get-text-property
                                       pos 'cl-print-ellipsis result)))
                          (list result
                                (with-output-to-string
                                  (cl-print--expand-ellipsis value nil))))
                        (let* ((print-circle t)
                               (result (cl-prin1-to-string deep-obj))
                               (pos (next-single-property-change
                                     0 'cl-print-ellipsis result))
                               (value (get-text-property
                                       pos 'cl-print-ellipsis result)))
                          (list result
                                (with-output-to-string
                                  (cl-print--expand-ellipsis value nil)))))
                       '(("(0 1 2 3 ...)" "#0")
                         ("(0 (1 (2 ...)))" "(3 (#0))")
                         ("#1=(0 1 2 3 ...)" "#1#")
                         ("#1=(0 (1 (2 ...)))" "(3 (#1#))"))))
                    "##
            ),
            Value::T
        );
    });
}

#[test]
fn cl_prin1_to_string_marks_simple_circular_ellipsis() {
    run_with_large_stack(|| {
        assert_eq!(
            eval_str_with_upstream_batch(
                r##"
                    (let ((wide-obj (list 0 1 2 3 4))
                          (print-length 4)
                          (print-level 3)
                          (print-circle t))
                        (setf (nth 4 wide-obj) wide-obj)
                        (let* ((result (cl-prin1-to-string wide-obj))
                               (pos (next-single-property-change
                                     0 'cl-print-ellipsis result))
                               (value (get-text-property
                                       pos 'cl-print-ellipsis result)))
                          (list result
                                (with-output-to-string
                                  (cl-print--expand-ellipsis value nil)))))
                    "##
            ),
            Value::list([
                Value::String(SharedText::from_host_str("#1=(0 1 2 3 ...)")),
                Value::String(SharedText::from_host_str("#1#")),
            ])
        );
    });
}

#[test]
fn cl_prin1_to_string_marks_cons_ellipsis() {
    run_with_large_stack(|| {
        assert_eq!(
            eval_str_with_upstream_batch(
                r##"
                    (let ((print-length 4)
                          (print-level 3))
                      (equal
                       (mapcar
                        (lambda (object)
                          (let* ((result (cl-prin1-to-string object))
                                 (pos (next-single-property-change
                                       0 'cl-print-ellipsis result))
                                 (value (get-text-property
                                         pos 'cl-print-ellipsis result)))
                            (list result
                                  (with-output-to-string
                                    (cl-print--expand-ellipsis value nil)))))
                        (list
                         '(0 1 2 3 4 5)
                         '(0 1 2 3 4 5 6 7 8 9)
                         '(a (b (c (d (e)))))
                         (let ((x (make-list 6 'b)))
                           (setf (nthcdr 6 x) 'c)
                           x)))
                       '(("(0 1 2 3 ...)" "4 5")
                         ("(0 1 2 3 ...)" "4 5 6 7 ...")
                         ("(a (b (c ...)))" "(d (e))")
                         ("(b b b b ...)" "b b . c"))))
                    "##
            ),
            Value::T
        );
    });
}

#[test]
fn cl_prin1_to_string_marks_string_ellipsis() {
    run_with_large_stack(|| {
        assert_eq!(
            eval_str_with_upstream_batch(
                r##"
                    (progn
                     ;; GNU errors if this special variable is first declared
                     ;; by cl-print while an enclosing lexical let is active.
                     ;; Load its real Elisp owner before binding it.
                     (require 'cl-print)
                     (equal
                     (list
                      (let* ((cl-print-string-length 4)
                             (result (cl-prin1-to-string "abcdefg"))
                             (pos (next-single-property-change
                                   0 'cl-print-ellipsis result))
                             (value (get-text-property
                                     pos 'cl-print-ellipsis result)))
                        (list result
                              (with-output-to-string
                                (cl-print--expand-ellipsis value nil))))
                      (let* ((cl-print-string-length 4)
                             (result (cl-prin1-to-string "abcdefghijk"))
                             (pos (next-single-property-change
                                   0 'cl-print-ellipsis result))
                             (value (get-text-property
                                     pos 'cl-print-ellipsis result)))
                        (list result
                              (with-output-to-string
                                (cl-print--expand-ellipsis value nil))))
                      (let* ((print-length 4)
                             (result (cl-prin1-to-string
                                      #("abcd" 0 1 (bold t)
                                        1 2 (invisible t)
                                        3 4 (italic t))))
                             (pos (next-single-property-change
                                   0 'cl-print-ellipsis result))
                             (value (get-text-property
                                     pos 'cl-print-ellipsis result)))
                        (list result
                              (with-output-to-string
                                (cl-print--expand-ellipsis value nil)))))
                     '(("\"abcd...\"" "efg")
                       ("\"abcd...\"" "efgh...")
                       ("#(\"abcd\" 0 1 (bold t) ...)"
                        "1 2 (invisible t) ..."))))
                    "##
            ),
            Value::T
        );
    });
}

#[test]
fn cl_prin1_to_string_marks_struct_ellipsis() {
    run_with_large_stack(|| {
        assert_eq!(
            eval_str_with_upstream_batch(
                r##"
                    (progn
                      ;; cl-defstruct is owned by GNU cl-macs.el, not by the
                      ;; native runtime or the cl-print autoload.
                      (require 'cl-macs)
                      (cl-defstruct (sample-print-struct
                                     (:constructor make-sample-print-struct))
                        a b c d e)
                      (let ((struct (make-sample-print-struct))
                            (print-length 4)
                            (print-level 3))
                        (equal
                         (list
                          (let* ((result (cl-prin1-to-string struct))
                                 (pos (next-single-property-change
                                       0 'cl-print-ellipsis result))
                                 (value (get-text-property
                                         pos 'cl-print-ellipsis result)))
                            (list result
                                  (with-output-to-string
                                    (cl-print--expand-ellipsis value nil))))
                          (let* ((print-length 2)
                                 (result (cl-prin1-to-string struct))
                                 (pos (next-single-property-change
                                       0 'cl-print-ellipsis result))
                                 (value (get-text-property
                                         pos 'cl-print-ellipsis result)))
                            (list result
                                  (with-output-to-string
                                    (cl-print--expand-ellipsis value nil)))))
                         '(("#s(sample-print-struct :a nil :b nil :c nil :d nil ...)"
                            ":e nil")
                           ("#s(sample-print-struct :a nil :b nil ...)"
                            ":c nil :d nil ...")))))
                    "##
            ),
            Value::T
        );
    });
}

#[test]
fn princ_and_terpri_respect_output_streams() {
    assert_eq!(
        eval_str(
            r#"
                (let ((marker-output
                       (with-current-buffer (get-buffer-create "*printer-test*")
                         (erase-buffer)
                         (insert "seed")
                         (point-max-marker))))
                  (list
                   (with-output-to-string
                     (princ 'abc)
                     (terpri nil t)
                     (terpri nil t)
                     (princ "xyz"))
                   (progn
                     (princ 'abc marker-output)
                     (terpri marker-output t)
                     (terpri marker-output t)
                     (with-current-buffer (marker-buffer marker-output)
                       (buffer-string)))))
                "#
        ),
        Value::list([
            Value::String(SharedText::from_host_str("abc\nxyz")),
            Value::String(SharedText::from_host_str("seedabc\n")),
        ])
    );
}

#[test]
fn terpri_ensure_tracks_batch_standard_output_and_rejects_functions() {
    assert_eq!(
        eval_str_with_upstream_batch_features(
            &[],
            r#"
                (list
                 (let ((standard-output t)
                       (noninteractive t))
                   (message nil)
                   (list
                    (terpri nil t)
                    (terpri nil t)
                    (progn (princ 'abc) (terpri nil t))
                    (terpri nil t)
                    (progn (princ "bulk") (terpri nil t))
                    (progn (princ 123) (terpri nil t))
                    (progn (prin1 "quoted") (terpri nil t))
                    (terpri nil t)
                    (progn (write-char ?x) (terpri nil t))
                    (let ((print-integers-as-characters t))
                      (princ ?x)
                      (terpri nil t))))
                 (condition-case err
                     (terpri (lambda (_char) nil) t)
                   (error (list (car err) (cadr err) (functionp (caddr err))))))
                "#,
        ),
        Value::list([
            Value::list([
                Value::T,
                Value::Nil,
                Value::T,
                Value::Nil,
                Value::Nil,
                Value::Nil,
                Value::T,
                Value::Nil,
                Value::T,
                Value::T,
            ]),
            Value::list([
                Value::Symbol("error".into()),
                Value::String(SharedText::from_host_str("Unsupported function argument")),
                Value::T,
            ]),
        ])
    );
}

#[test]
fn eval_second_argument_controls_lambda_capture() {
    assert_eq!(
        eval_str(
            "(let ((x 1)
                       (form '(funcall (let ((x 2)) (lambda () x)))))
                   (list
                    (condition-case err
                        (eval form nil)
                      (void-variable (car err)))
                    (eval form t)))"
        ),
        Value::list([Value::Symbol("void-variable".into()), Value::Integer(2)])
    );
    assert_eq!(
        eval_str("(let ((standard-output 'marker)) (eval 'standard-output nil))"),
        Value::Symbol("marker".into())
    );
}

#[test]
fn eval_second_argument_controls_delayed_lambda_macroexpansion() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "macroexp",
            "(progn
               (defmacro sample-variable-kind (var)
                 (if (macroexp--dynamic-variable-p var) ''dyn ''lex))
               (let ((form '(lambda (x)
                              (let ((y 1))
                                (list (sample-variable-kind x)
                                      (sample-variable-kind y))))))
                 (list (funcall (eval form nil) 0)
                       (funcall (eval form t) 0))))"
        ),
        Value::list([
            Value::list([Value::symbol("dyn"), Value::symbol("dyn")]),
            Value::list([Value::symbol("lex"), Value::symbol("lex")]),
        ])
    );
}

#[test]
fn eval_lambda_trims_unused_lexical_context_unless_marker_requests_it() {
    assert_eq!(
        eval_str_with_upstream_batch(
            r#"
                (let* ((magic "This-is-a-magic-string")
                       (safe-p (lambda (x)
                                 (not (string-match magic (format "%S" x))))))
                  (list
                   (funcall safe-p (eval '(lambda (x) (+ x 1))
                                         `((y . ,magic))))
                   (funcall safe-p (eval '(lambda (x) :closure-dont-trim-context)
                                         `((y . ,magic))))
                   (funcall safe-p (eval '(lambda (x) :closure-dont-trim-context (+ x 1))
                                         `((y . ,magic))))))
            "#
        ),
        Value::list([Value::T, Value::T, Value::Nil])
    );
}

#[test]
fn documentation_form_is_recorded_for_defun_and_lambda() {
    assert_eq!(
        eval_str(
            r#"
                (let ((fun (function
                            (lambda ()
                              (:documentation (concat "lambda" " documentation"))
                              'ok))))
                  (list (documentation fun t)
                        (funcall fun)
                        (aref fun 4)))
            "#
        ),
        Value::list([
            Value::String(SharedText::from_host_str("lambda documentation")),
            Value::Symbol("ok".into()),
            Value::String(SharedText::from_host_str("lambda documentation")),
        ])
    );
}

#[test]
fn lambda_documentation_metadata_accepts_non_strings_like_gnu_closures() {
    assert_eq!(
        eval_str(
            r#"
                (let ((fun (function
                            (lambda ()
                              (:documentation 'sample-type)
                              'ok))))
                  (list (length fun)
                        (aref fun 4)
                        (documentation fun)
                        (funcall fun)))
            "#
        ),
        Value::list([
            Value::Integer(5),
            Value::Symbol("sample-type".into()),
            Value::Nil,
            Value::Symbol("ok".into()),
        ])
    );
}

#[test]
fn interpreted_closure_slots_follow_gnu_metadata_layout() {
    assert_eq!(
        eval_str(
            r#"
                (let* ((fun (function
                             (lambda ()
                               "doc"
                               (interactive "p" foo bar)
                               1)))
                       (slot (aref fun 5))
                       (plain (make-interpreted-closure
                               nil '(ok) nil nil nil))
                       (empty-interactive
                        (make-interpreted-closure
                         nil '(ok) nil nil '(interactive))))
                  (list (length fun)
                        (aref fun 1)
                        (aref fun 4)
                        (vectorp slot)
                        (aref slot 0)
                        (aref slot 1)
                        (interactive-form fun)
                        (command-modes fun)
                        (condition-case err
                            (aref fun 6)
                          (error (car err)))
                        (length plain)
                        (length empty-interactive)
                        (aref empty-interactive 5)
                        (interactive-form empty-interactive)
                        (commandp empty-interactive)))
            "#
        ),
        Value::list([
            Value::Integer(6),
            Value::list([Value::Integer(1)]),
            Value::String(SharedText::from_host_str("doc")),
            Value::T,
            Value::String(SharedText::from_host_str("p")),
            Value::list([Value::Symbol("foo".into()), Value::Symbol("bar".into())]),
            Value::list([
                Value::Symbol("interactive".into()),
                Value::String(SharedText::from_host_str("p")),
            ]),
            Value::list([Value::Symbol("foo".into()), Value::Symbol("bar".into())]),
            Value::Symbol("args-out-of-range".into()),
            Value::Integer(3),
            Value::Integer(6),
            Value::Nil,
            Value::list([Value::Symbol("interactive".into()), Value::Nil]),
            Value::T,
        ])
    );
}

#[test]
fn interpreted_closure_printing_and_arity_condition_use_readable_slots() {
    assert_eq!(
        eval_str(
            r#"
                (let ((y 5))
                  (let ((fun (lambda (x) (+ x y))))
                    (list
                     (prin1-to-string fun)
                     (format "%S"
                             (condition-case err
                                 (funcall fun)
                               (error err))))))
            "#
        ),
        Value::list([
            Value::String(SharedText::from_host_str("#[(x) ((+ x y)) ((y . 5))]")),
            Value::String(SharedText::from_host_str(
                "(wrong-number-of-arguments #[(x) ((+ x y)) ((y . 5))] 0)"
            ),),
        ])
    );
}

#[test]
fn interpreted_closure_printing_omits_unused_internal_activation_bindings() {
    assert_eq!(
        eval_str_with_upstream_batch(
            r#"
                (let ((lexical-binding t))
                  (let* ((maker (lambda (magic)
                                  (lambda (x) (+ x 1))))
                         (fun (funcall maker "This-is-a-magic-string")))
                    (list (funcall fun 2)
                          (prin1-to-string fun))))
            "#
        ),
        Value::list([
            Value::Integer(3),
            Value::String(SharedText::from_host_str("#[(x) ((+ x 1)) (t)]")),
        ])
    );
}

#[test]
fn interpreted_closure_print_circle_tracks_the_closure_identity() {
    assert_eq!(
        eval_str(
            r#"
                (let (fun)
                  (setq fun (lambda () fun))
                  (let ((print-circle t))
                    (prin1-to-string fun)))
            "#
        ),
        Value::String(SharedText::from_host_str("#1=#[nil (fun) ((fun . #1#))]"))
    );
}

#[test]
fn make_interpreted_closure_preserves_environment_order_and_precedence() {
    assert_eq!(
        eval_str(
            r#"
                (let* ((environment '((alpha . 1) (beta . 2) (alpha . 3)))
                       (fun (make-interpreted-closure
                             nil '((list alpha beta)) environment))
                       (proper-entry
                        (make-interpreted-closure
                         nil '(alpha) '((alpha 1)))))
                  (list (aref fun 2)
                        (funcall fun)
                        (funcall proper-entry)))
            "#
        ),
        Value::list([
            Value::list([
                Value::cons(Value::symbol("alpha"), Value::Integer(1)),
                Value::cons(Value::symbol("beta"), Value::Integer(2)),
                Value::cons(Value::symbol("alpha"), Value::Integer(3)),
            ]),
            Value::list([Value::Integer(1), Value::Integer(2)]),
            Value::list([Value::Integer(1)]),
        ])
    );
}

#[test]
fn make_interpreted_closure_preserves_environment_identity_and_mutation() {
    assert_eq!(
        eval_str(
            r#"
                (let* ((entry (cons 'x 1))
                       (environment (list entry))
                       (fun (make-interpreted-closure
                             nil '((list x)) environment)))
                  (let ((initial
                         (list (eq environment (aref fun 2))
                               (funcall fun))))
                    (setcdr entry 2)
                    (let ((after-value (funcall fun)))
                      (setcar entry 'y)
                      (let ((after-name
                             (condition-case err
                                 (funcall fun)
                               (void-variable
                                (list 'error (car err)
                                      (car (cdr err)))))))
                        (setcar entry 'x)
                        (setcdr environment (list (cons 'z 3)))
                        (let ((extended
                               (funcall
                                (make-interpreted-closure
                                 nil '((list x z)) environment))))
                          (list initial after-value after-name extended
                                (eq environment (aref fun 2))))))))
            "#,
        ),
        Value::list([
            Value::list([Value::T, Value::list([Value::Integer(1)])]),
            Value::list([Value::Integer(2)]),
            Value::list([
                Value::symbol("error"),
                Value::symbol("void-variable"),
                Value::symbol("x"),
            ]),
            Value::list([Value::Integer(2), Value::Integer(3)]),
            Value::T,
        ])
    );
}

#[test]
fn make_interpreted_closure_matches_assq_errors_for_malformed_environments() {
    assert_eq!(
        eval_str(
            r#"
                (let* ((entry (cons 'target 1))
                       (improper (cons entry 'tail))
                       (found-reader
                        (make-interpreted-closure nil '(target) improper))
                       (found-writer
                        (make-interpreted-closure
                         nil '((setq target 5)) improper))
                       (missing-reader
                        (make-interpreted-closure nil '(missing) improper))
                       (invalid-reader
                        (make-interpreted-closure nil '(missing) t))
                       (cycle (list (cons 'other 2)))
                       cycle-reader)
                  (setcdr cycle cycle)
                  (setq cycle-reader
                        (make-interpreted-closure nil '(missing) cycle))
                  (makunbound 'closure-environment-test-unbound)
                  (list
                   (funcall found-reader)
                   (funcall found-writer)
                   (cdr entry)
                   (condition-case err
                       (funcall missing-reader)
                     (wrong-type-argument
                      (list (car err) (car (cdr err))
                            (eq (car (cdr (cdr err))) improper))))
                   (condition-case err
                       (funcall invalid-reader)
                     (wrong-type-argument
                      (list (car err) (car (cdr err))
                            (eq (car (cdr (cdr err))) t))))
                   (condition-case err
                       (funcall
                        (make-interpreted-closure
                         nil
                         '((setq closure-environment-test-unbound 9))
                         improper))
                     (wrong-type-argument
                      (list (car err) (car (cdr err))
                            (eq (car (cdr (cdr err))) improper))))
                   (boundp 'closure-environment-test-unbound)
                   (condition-case err
                       (funcall cycle-reader)
                     (circular-list
                      (list (car err) (eq (car (cdr err)) cycle))))))
            "#,
        ),
        Value::list([
            Value::Integer(1),
            Value::Integer(5),
            Value::Integer(5),
            Value::list([
                Value::symbol("wrong-type-argument"),
                Value::symbol("listp"),
                Value::T,
            ]),
            Value::list([
                Value::symbol("wrong-type-argument"),
                Value::symbol("listp"),
                Value::T,
            ]),
            Value::list([
                Value::symbol("wrong-type-argument"),
                Value::symbol("listp"),
                Value::T,
            ]),
            Value::Nil,
            Value::list([Value::symbol("circular-list"), Value::T]),
        ])
    );
}

#[test]
fn interpreted_closure_equality_and_hash_include_every_public_slot() {
    assert_eq!(
        eval_str(
            r#"
                (let ((first (function (lambda () (interactive "p") 1)))
                      (same (function (lambda () (interactive "p") 1)))
                      (different (function (lambda () (interactive "P") 1))))
                  (list (equal first same)
                        (= (sxhash-equal first) (sxhash-equal same))
                        (equal first different)))
            "#
        ),
        Value::list([Value::T, Value::T, Value::Nil])
    );
}

#[test]
fn call_interactively_preserves_interactive_form_closure_mutations() {
    assert_eq!(
        eval_str(
            r#"
                (let ((f (let ((d 51695))
                           (function
                            (lambda (data)
                              (interactive (progn (setq d (1+ d)) (list d)))
                              data)))))
                  (list (call-interactively f)
                        (funcall f 51695)
                        (call-interactively f)))
            "#
        ),
        Value::list([
            Value::Integer(51696),
            Value::Integer(51695),
            Value::Integer(51697),
        ])
    );
}

#[test]
fn dynamic_lambdas_do_not_write_back_lexical_caller_bindings() {
    assert_eq!(
        eval_str(
            r#"
                (progn
                  (makunbound 'sample-dynamic-write)
                  (let ((sample-dynamic-write nil)
                        (f (eval
                            '(lambda () (setq sample-dynamic-write t))
                            nil)))
                  (funcall f)
                    (list sample-dynamic-write
                          (symbol-value 'sample-dynamic-write))))
                "#
        ),
        Value::list([Value::Nil, Value::T])
    );
}

#[test]
fn lexical_closures_preserve_mutated_bindings_across_funcalls() {
    run_with_large_stack(|| {
        assert_eq!(
            eval_str(
                r#"
                    (let* (ranges
                           got
                           (try (lambda (from to)
                                  (setq got (list from to ranges))
                                  (setq ranges (list from to))
                                  got)))
                      (list (funcall try 3 5)
                            (funcall try 10 12)
                            (progn
                              (setq ranges nil)
                              (funcall try 20 25))))
                    "#
            ),
            Value::list([
                Value::list([Value::Integer(3), Value::Integer(5), Value::Nil]),
                Value::list([
                    Value::Integer(10),
                    Value::Integer(12),
                    Value::list([Value::Integer(3), Value::Integer(5)]),
                ]),
                Value::list([Value::Integer(20), Value::Integer(25), Value::Nil]),
            ])
        );
    });
}

#[test]
fn lexical_closure_mutation_through_fresh_eval_updates_live_outer_binding() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-lib",
            r#"
                (progn
                  (defun sample-invoke-through-fresh-eval (function value)
                    (eval (list function value)))
                  (let ((captured 0))
                    (cl-letf (((symbol-function 'sample-captured-setter)
                               (lambda (value) (setq captured value))))
                      (sample-invoke-through-fresh-eval
                       'sample-captured-setter 42)
                      captured)))
            "#
        ),
        Value::Integer(42)
    );
}

#[test]
fn escaped_lexical_closure_sees_assignment_made_after_capture() {
    assert_eq!(
        eval_str(
            r#"
                (progn
                  (setq sample-escaped-reader nil)
                  (let ((captured 0))
                    (setq sample-escaped-reader (lambda () captured))
                    (setq captured 17))
                  (funcall sample-escaped-reader))
            "#
        ),
        Value::Integer(17)
    );
}

#[test]
fn closure_equality_observes_assignments_made_after_capture() {
    assert_eq!(
        eval_str(
            r#"(let (closures)
                 (let ((captured 0))
                   (setq closures
                         (cons (function (lambda () captured)) closures))
                   (setq captured 17))
                 (let ((captured 0))
                   (setq closures
                         (cons (function (lambda () captured)) closures))
                   (setq captured 23))
                 (list (equal (car closures) (car (cdr closures)))
                       (mapcar #'funcall (reverse closures))))"#
        ),
        Value::list([
            Value::Nil,
            Value::list([Value::Integer(17), Value::Integer(23)]),
        ])
    );
}

#[test]
fn sibling_closure_called_during_writer_sees_the_immediate_update() {
    assert_eq!(
        eval_str(
            r#"
                (let* ((captured 0)
                       (reader (lambda () captured))
                       (write-and-read
                        (lambda (value)
                          (setq captured value)
                          (funcall reader))))
                  (funcall write-and-read 23))
            "#
        ),
        Value::Integer(23)
    );
}

#[test]
fn a_closure_shares_the_binding_conses_of_the_scope_it_was_made_in() {
    // Ffunction stores Vinternal_interpreter_environment itself in the
    // closure: an assignment in the scope is a setcdr on the cons the
    // closure holds, and its slot two shows the new value.
    let mut interp = Interpreter::new();
    let mut env = crate::lisp::types::Env::new();
    Interpreter::push_bindings(&mut env, vec![("cell".into(), Value::Integer(1))]);
    let captured = crate::lisp::types::current_environment_value(&env);
    let Kind::Closure(lambda) = Value::lambda(Vec::new(), vec![Value::Nil], captured).kind() else {
        unreachable!("Value::lambda constructs a lambda");
    };

    // The scope's assignment is Fsetq's `XSETCDR (lex_binding, val)', and
    // its reference eval_sub's Fassq: a store C makes (Fset, a DEFVAR's
    // assignment) never reaches a lexical binding.
    interp
        .eval(
            &Value::list([
                Value::symbol("setq"),
                Value::symbol("cell"),
                Value::Integer(23),
            ]),
            &mut env,
        )
        .expect("setq of the lexical binding");
    assert_eq!(
        interp.eval(&Value::symbol("cell"), &mut env).ok(),
        Some(Value::Integer(23))
    );
    assert_eq!(interp.symbol_value("cell"), None);
    let environment = lambda.environment_value();
    assert!(Interpreter::same_environment(&environment, &captured));
    assert_eq!(
        environment
            .car()
            .and_then(|binding| binding.cdr())
            .expect("closure environment binding"),
        Value::Integer(23)
    );
}

#[test]
fn same_named_lexical_cells_from_distinct_frames_never_alias() {
    assert_eq!(
        eval_str(
            r#"
                (progn
                  (setq lexical-binding t)
                  (defalias
                   'sample-make-independent-cell
                   #'(lambda (initial)
                       (let ((cell initial))
                         (list #'(lambda () cell)
                               #'(lambda (value) (setq cell value))))))
                  (let ((first (sample-make-independent-cell 'first))
                        (second (sample-make-independent-cell 'second)))
                    (funcall (car (cdr first)) 'changed)
                    (list (funcall (car first))
                          (funcall (car second)))))
            "#
        ),
        Value::list([
            Value::Symbol("changed".into()),
            Value::Symbol("second".into()),
        ])
    );
}

#[test]
fn lexical_closures_do_not_capture_same_shaped_record_frames() {
    assert_eq!(
        eval_str(
            "(progn
                 (setq lexical-binding t)
                 (let* ((first (record 'sample-closure-record 'first))
                        (second (record 'sample-closure-record 'second))
                        (make-callback
                         #'(lambda (sti dictionary)
                            #'(lambda () (aref sti 1))))
                        (callback (funcall make-callback first nil)))
                   (funcall #'(lambda (sti dictionary) (funcall callback))
                            second nil)))"
        ),
        Value::Symbol("first".into())
    );
}

#[test]
fn insert_file_contents_leaves_point_at_insert_start() {
    let path = std::env::temp_dir().join(format!(
        "emaxx-insert-file-contents-{}.txt",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::write(&path, "abc").unwrap();

    let path_literal = path.display().to_string().replace('\\', "\\\\");
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "files",
            &format!(
                "(with-temp-buffer \
                   (insert-file-contents-literally \"{path_literal}\") \
                   (list (point) (point-min) (point-max)))"
            )
        ),
        Value::list([Value::Integer(1), Value::Integer(1), Value::Integer(4)])
    );

    std::fs::remove_file(path).unwrap();
}

#[test]
fn literal_file_bytes_keep_the_unibyte_buffer_decoding_contract() {
    let path = std::env::temp_dir().join(format!(
        "emaxx-unibyte-file-bytes-{}.bin",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::write(&path, [0xc3, 0xa4]).unwrap();

    let path_literal = path.display().to_string().replace('\\', "\\\\");
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "files",
            &format!(
                "(with-temp-buffer
               (set-buffer-multibyte nil)
               (insert-file-contents-literally \"{path_literal}\")
               (let ((bytes (buffer-string)))
                 (list (multibyte-string-p bytes)
                       (string-to-list bytes)
                       (decode-coding-string bytes 'utf-8)
                       (multibyte-string-p
                        (decode-coding-string bytes 'utf-8)))))"
            )
        ),
        Value::list([
            Value::Nil,
            Value::list([Value::Integer(0xc3), Value::Integer(0xa4)]),
            Value::String(SharedText::from_host_str("ä")),
            Value::T,
        ])
    );

    std::fs::remove_file(path).unwrap();
}

#[test]
fn insert_file_contents_rejects_circular_after_insert_file_functions() {
    let path = std::env::temp_dir().join(format!(
        "emaxx-insert-file-contents-circular-{}.txt",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::write(&path, "hello\n").unwrap();

    let path_literal = path.display().to_string().replace('\\', "\\\\");
    assert_eq!(
        eval_str_with_upstream_batch(&format!(
            "(let ((after-insert-file-functions (list 'identity))) \
                   (setcdr after-insert-file-functions after-insert-file-functions) \
                   (condition-case err \
                       (insert-file-contents \"{path_literal}\") \
                     (circular-list (car err))))"
        )),
        Value::Symbol("circular-list".into())
    );

    std::fs::remove_file(path).unwrap();
}

#[test]
fn define_inline_lowers_inline_wrappers_into_a_runtime_function() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "inline",
            r#"
            (progn
            (define-inline sample-inline (x y)
              (inline-letevals (x y)
                (inline-quote (list ,x ',y))))
            (let ((sym 'ok)) (sample-inline 1 sym)))
            "#,
        ),
        Value::list([Value::Integer(1), Value::Symbol("ok".into())])
    );
}

#[test]
fn gnu_keymap_setup_calls_return_exact_values() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "keymap",
            r#"
                (let ((map (make-sparse-keymap "demo")))
                  (list (keymapp map)
                        (keymapp (copy-keymap map))
                        (define-key map "a" 'foo)
                        (lookup-key map "a")
                        (define-key map (kbd "<return>") 'bar)
                        (lookup-key map (kbd "<return>"))
                        (eq (suppress-keymap map) map)
                        (keymap-parent map)))
                "#,
        ),
        Value::list([
            Value::T,
            Value::T,
            Value::Symbol("foo".into()),
            Value::Symbol("foo".into()),
            Value::Symbol("bar".into()),
            Value::Symbol("bar".into()),
            Value::Nil,
            Value::Nil,
        ])
    );
}

#[test]
fn standard_minibuffer_local_map_is_available() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "keymap",
            r#"
                (list (boundp 'minibuffer-local-map)
                      (keymapp minibuffer-local-map)
                      (define-key minibuffer-local-map (kbd "C-c t") 'ignore)
                      (lookup-key minibuffer-local-map (kbd "C-c t")))
                "#
        ),
        Value::list([
            Value::T,
            Value::T,
            Value::Symbol("ignore".into()),
            Value::Symbol("ignore".into()),
        ])
    );
}

#[test]
fn keymap_records_compare_equal_to_literal_lists() {
    assert_eq!(
        eval_str(
            r#"
                (let ((map (make-sparse-keymap)))
                  (list
                   (progn
                     (define-key map "a" 'foo)
                     (equal map '(keymap (97 . foo))))
                   (progn
                     (define-key map "a" nil)
                     (equal map '(keymap (97))))
                   (progn
                     (define-key map "a" 'foo)
                     (define-key map "a" nil t)
                     (equal map '(keymap)))))
                "#,
        ),
        Value::list([Value::T, Value::T, Value::T])
    );
}

#[test]
fn independently_created_empty_keymaps_compare_structurally_equal() {
    assert_eq!(
        eval_str(
            "(list (equal (make-keymap) (make-keymap))\
                   (equal (make-sparse-keymap) (make-sparse-keymap)))"
        ),
        Value::list([Value::T, Value::T])
    );
}

#[test]
fn define_key_after_preserves_menu_insertion_order() {
    assert_eq!(
        eval_str(
            r#"
                (let ((map (make-sparse-keymap)))
                  (define-key-after map [cmd1]
                    '(menu-item "Run Command 1" keymap-tests--command-1
                                :help "Command 1 Help"))
                  (define-key-after map [cmd2]
                    '(menu-item "Run Command 2" keymap-tests--command-2
                                :help "Command 2 Help"))
                  (define-key-after map [cmd3]
                    '(menu-item "Run Command 3" keymap-tests--command-3
                                :help "Command 3 Help")
                    'cmd1)
                  (list (caadr map) (caaddr map)))
                "#,
        ),
        Value::list([Value::Symbol("cmd1".into()), Value::Symbol("cmd3".into()),])
    );
}

#[test]
fn global_map_supports_mouse_style_bindings() {
    assert_eq!(
        eval_str(
            r#"
                (let ((map (current-global-map))
                      (event 'mouse-5))
                  (global-set-key [mouse-5] 'mwheel-scroll)
                  (global-set-key [(shift mouse-4)] 'mwheel-scroll)
                  (list
                   (lookup-key map `[,event])
                   (lookup-key map [(shift mouse-4)])
                   (progn
                     (global-unset-key [mouse-5])
                     (lookup-key map [mouse-5]))
                   (progn
                     (global-unset-key [(shift mouse-4)])
                     (lookup-key map [(shift mouse-4)]))))
                "#,
        ),
        Value::list([
            Value::Symbol("mwheel-scroll".into()),
            Value::Symbol("mwheel-scroll".into()),
            Value::Nil,
            Value::Nil,
        ])
    );
}

#[test]
fn define_key_accepts_runtime_mouse_vectors() {
    assert_eq!(
        eval_str(
            r#"
                (let ((map (make-sparse-keymap "demo"))
                      (event 'mouse-5))
                  (define-key map (vector event) 'mwheel-scroll)
                  (list (lookup-key map (vector event))
                        (lookup-key map [mouse-5])))
                "#,
        ),
        Value::list([
            Value::Symbol("mwheel-scroll".into()),
            Value::Symbol("mwheel-scroll".into()),
        ])
    );
}

#[test]
fn global_set_key_accepts_runtime_mouse_vectors() {
    assert_eq!(
        eval_str(
            r#"
                (let* ((map (current-global-map))
                       (event 'mouse-5)
                       (key (vector event)))
                  (global-set-key key 'mwheel-scroll)
                  (list (lookup-key map key)
                        (lookup-key map [mouse-5])
                        (progn
                          (global-unset-key key)
                          (lookup-key map [mouse-5]))))
                "#,
        ),
        Value::list([
            Value::Symbol("mwheel-scroll".into()),
            Value::Symbol("mwheel-scroll".into()),
            Value::Nil,
        ])
    );
}

#[test]
fn frame_dimension_primitives_round_trip() {
    assert_eq!(
        eval_str_with_upstream_batch_features(
            &["frame", "window"],
            r#"
                (let ((width (frame-width))
                      (height (frame-height)))
                  (set-frame-width nil 120)
                  (set-frame-height nil 40)
                  (list width height (frame-width) (frame-height)))
                "#,
        ),
        Value::list([
            Value::Integer(80),
            Value::Integer(25),
            Value::Integer(80),
            Value::Integer(25),
        ])
    );
}

#[test]
fn window_width_tracks_runtime_frame_width() {
    assert_eq!(
        eval_str_with_upstream_batch_features(
            &["frame", "window"],
            r#"
                (progn
                  (set-frame-width nil 120)
                  (window-width))
                "#,
        ),
        Value::Integer(120)
    );
}

#[test]
fn window_height_tracks_runtime_frame_height() {
    assert_eq!(
        eval_str_with_upstream_batch_features(
            &["frame", "window"],
            r#"
                  (progn
                  (set-frame-height nil 40)
                  (list (window-height) (window-height (selected-window) 'floor)))
                "#,
        ),
        Value::list([Value::Integer(39), Value::Integer(39)])
    );
}

#[test]
fn frame_resize_keeps_split_window_tree_geometry_coherent() {
    assert_eq!(
        eval_str_with_upstream_batch_features(
            &["frame", "window"],
            r#"
                (let* ((first (selected-window))
                       (second (split-window-right)))
                  (set-frame-width nil 120)
                  (set-frame-height nil 40)
                  (let ((root (frame-root-window)))
                    (list
                     (windowp root)
                     (eq first second)
                     (eq root first)
                     (eq root second)
                     (eq root (window-parent first))
                     (eq (window-parent first) (window-parent second))
                     (window-total-width root)
                     (window-total-height root)
                     (window-width first)
                     (window-width second)
                     (+ (window-width first) (window-width second))
                     (window-height first)
                     (window-height second)
                     (nth 2 (window-edges second))
                     (nth 3 (window-edges second)))))
                "#,
        ),
        Value::list([
            Value::T,
            Value::Nil,
            Value::Nil,
            Value::Nil,
            Value::T,
            Value::T,
            Value::Integer(120),
            Value::Integer(39),
            Value::Integer(59),
            Value::Integer(60),
            Value::Integer(119),
            Value::Integer(39),
            Value::Integer(39),
            Value::Integer(120),
            Value::Integer(40),
        ])
    );
}

#[test]
fn window_use_times_follow_selection_and_second_most_recent_bumps() {
    assert_eq!(
        eval_str_with_upstream_batch(
            "(let* ((first (selected-window))
                    (second (split-window first)))
               (list
                (window-use-time first)
                (window-use-time second)
                (window-bump-use-time second)
                (window-use-time first)
                (window-use-time second)
                (window-bump-use-time second)
                (progn (select-window second) (window-use-time second))
                (window-use-time first)))"
        ),
        Value::list([
            Value::Integer(1),
            Value::Integer(0),
            Value::Integer(1),
            Value::Integer(2),
            Value::Integer(1),
            Value::Integer(2),
            Value::Integer(4),
            Value::Integer(3),
        ])
    );
}

#[test]
fn frame_selected_window_family_preserves_norecord_state() {
    assert_eq!(
        eval_str_with_upstream_batch(
            "(let* ((first (selected-window))
                    (second (split-window first)))
               (list
                (subrp (indirect-function 'set-frame-selected-window))
                (subrp (indirect-function 'frame-old-selected-window))
                (subrp (indirect-function 'old-selected-window))
                (eq (old-selected-window) first)
                (null (frame-old-selected-window))
                (eq (set-frame-selected-window nil second t) second)
                (eq (selected-window) second)
                (window-use-time second)
                (eq (set-frame-selected-window nil first t) first)
                (eq (selected-window) first)
                (window-use-time first)))"
        ),
        Value::list([
            Value::T,
            Value::T,
            Value::T,
            Value::T,
            Value::T,
            Value::T,
            Value::T,
            Value::Integer(0),
            Value::T,
            Value::T,
            Value::Integer(1),
        ])
    );
}

#[test]
fn terminal_frame_visibility_family_matches_gnu() {
    assert_eq!(
        eval_str(
            r#"(let ((frame (selected-frame)))
                 (list
                  (frame-visible-p frame)
                  (eq (make-frame-visible frame) frame)
                  (condition-case err
                      (progn (make-frame-invisible frame) 'no-error)
                    (error (car err)))
                  (make-frame-invisible frame t)
                  (frame-visible-p frame)
                  (iconify-frame frame)
                  (frame-visible-p frame)
                  (and (memq frame (visible-frame-list)) t)))"#
        ),
        Value::list([
            Value::T,
            Value::T,
            Value::Symbol("error".into()),
            Value::Nil,
            Value::T,
            Value::Nil,
            Value::T,
            Value::T,
        ])
    );
}

#[test]
fn dump_reconstruction_exposes_bare_temacs_initial_frame() {
    let mut interp = Interpreter::new();
    assert_eq!(
        eval_str_with(
            &mut interp,
            "(let ((frames (frame-list)))
               (list (consp frames)
                     (eq (car frames) (selected-frame))
                     (equal frames (visible-frame-list))
                     (frame-parameter nil 'background-mode)
                     (frame-parameter nil 'display-type)))",
        ),
        Value::list([Value::T, Value::T, Value::T, Value::Nil, Value::Nil])
    );
}

#[test]
fn window_edge_aliases_report_selected_window_geometry() {
    assert_eq!(
        eval_str_with_upstream_batch_features(
            &["frame", "window"],
            r#"
                (progn
                  (set-frame-width nil 120)
                  (set-frame-height nil 40)
                  (list (window-edges)
                        (window-inside-edges)
                        (window-body-edges)
                        (window-inside-pixel-edges)))
                "#
        ),
        Value::list([
            Value::list([
                Value::Integer(0),
                Value::Integer(1),
                Value::Integer(120),
                Value::Integer(40),
            ]),
            Value::list([
                Value::Integer(0),
                Value::Integer(1),
                Value::Integer(120),
                Value::Integer(39),
            ]),
            Value::list([
                Value::Integer(0),
                Value::Integer(1),
                Value::Integer(120),
                Value::Integer(39),
            ]),
            Value::list([
                Value::Integer(0),
                Value::Integer(1),
                Value::Integer(120),
                Value::Integer(39),
            ]),
        ])
    );
}

#[test]
fn headless_window_splittability_and_combination_match_gnu() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "window",
            "(list (window-splittable-p (selected-window))
                       (window-splittable-p (selected-window) t)
                       (window-dedicated-p)
                       (window-dedicated-p (selected-window))
                       (window-combined-p)
                       (window-combined-p (selected-window) t))"
        ),
        Value::list([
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
fn split_window_returns_distinct_live_windows_in_headless_runtime() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "window",
            "(let ((window (selected-window))
                       (target (get-buffer-create \"*split-target*\")))
                   (list (eq (split-window-below) window)
                         (eq (split-window-right) window)
                         (let ((new (split-window)))
                           (set-window-buffer new target)
                           (and (not (eq new window))
                                (eq (window-buffer new) target)
                                (not (eq (window-buffer window) target))))))"
        ),
        Value::list([Value::Nil, Value::Nil, Value::T])
    );
}

#[test]
fn query_replace_map_is_preloaded_for_prompt_helpers() {
    assert_eq!(
        eval_str_with_upstream_batch(
            "(list (keymapp query-replace-map)
                       (lookup-key query-replace-map \"y\")
                       (lookup-key query-replace-map \"n\")
                       (lookup-key query-replace-map \" \" )
                       (lookup-key query-replace-map [delete])
                       (lookup-key query-replace-map \"!\")
                       (lookup-key query-replace-map [escape]))"
        ),
        Value::list([
            Value::T,
            Value::Symbol("act".into()),
            Value::Symbol("skip".into()),
            Value::Symbol("act".into()),
            Value::Symbol("skip".into()),
            Value::Symbol("automatic".into()),
            Value::Symbol("exit-prefix".into()),
        ])
    );
}

#[test]
fn buffer_file_name_accepts_explicit_buffer_argument() {
    assert_eq!(
        eval_str(
            "(let ((first (get-buffer-create \"*first-file-buffer*\"))
                       (second (get-buffer-create \"*second-file-buffer*\")))
                   (with-current-buffer first
                     (setq buffer-file-name \"/tmp/first-file\"))
                   (with-current-buffer second
                     (setq buffer-file-name \"/tmp/second-file\"))
                   (set-buffer first)
                   (list (buffer-file-name)
                         (buffer-file-name second)))"
        ),
        Value::list([
            Value::String(SharedText::from_host_str("/tmp/first-file")),
            Value::String(SharedText::from_host_str("/tmp/second-file")),
        ])
    );
}

#[test]
fn dead_buffer_objects_retain_their_visited_file_name() {
    assert_eq!(
        eval_str(
            r#"(let ((buffer (generate-new-buffer "*dead-file-buffer*")))
                  (with-current-buffer buffer
                    (setq buffer-file-name "/tmp/dead-file-buffer"))
                  (kill-buffer buffer)
                  (list (buffer-file-name buffer)
                        (buffer-name buffer)
                        (buffer-live-p buffer)))"#,
        ),
        Value::list([
            Value::String(SharedText::from_host_str("/tmp/dead-file-buffer")),
            Value::Nil,
            Value::Nil,
        ])
    );
}

#[test]
fn headless_window_vscroll_is_zero() {
    assert_eq!(
        eval_str(
            "(list (window-vscroll)
                       (window-vscroll (selected-window) t)
                       (set-window-vscroll (selected-window) 3)
                       (set-window-vscroll (selected-window) 3 t))"
        ),
        Value::list([
            Value::Integer(0),
            Value::Integer(0),
            Value::Integer(0),
            Value::Integer(0),
        ])
    );
}

#[test]
fn mode_line_buffer_identification_is_bound() {
    // bindings.el owns this defvar-local; the bare runtime leaves it
    // unbound rather than fabricating a Lisp-owned value cell.
    assert_eq!(
        eval_str_with_upstream_batch(
            "(and (boundp 'mode-line-buffer-identification) (listp mode-line-buffer-identification))"
        ),
        Value::T
    );
}

#[test]
fn max_lisp_eval_depth_matches_emacs_default() {
    assert_eq!(eval_str("max-lisp-eval-depth"), Value::Integer(1600));
}

#[test]
fn terminal_parameter_places_support_setf() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "gv",
            r#"
                (progn
                  (setf (terminal-parameter nil 'sample-terminal-param) 7)
                  (terminal-parameter nil 'sample-terminal-param))
                "#,
        ),
        Value::Integer(7)
    );
}

#[test]
fn append_treats_strings_as_sequences() {
    assert_eq!(
        eval_str(r#"(append "ab" '(99))"#),
        Value::list([
            Value::Integer('a' as i64),
            Value::Integer('b' as i64),
            Value::Integer(99),
        ])
    );
}

#[test]
fn setcar_supports_expression_targets() {
    assert_eq!(
        eval_str(
            r#"
                (let ((posn '(a b c d)))
                  (setcar (nthcdr 3 posn) 0)
                  posn)
                "#,
        ),
        Value::list([
            Value::Symbol("a".into()),
            Value::Symbol("b".into()),
            Value::Symbol("c".into()),
            Value::Integer(0),
        ])
    );
}

#[test]
fn setcdr_returns_new_cdr_value() {
    assert_eq!(
        eval_str("(let ((cell (cons 'a 'b))) (list (setcdr cell nil) cell))"),
        Value::list([
            Value::Nil,
            Value::cons(Value::Symbol("a".into()), Value::Nil)
        ])
    );
}

#[test]
fn read_key_decodes_xt_mouse_translators() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "keymap",
            r#"
                (progn
                  (setq xterm-mouse-mode t)
                  (defalias 'xterm-mouse-translate (lambda (_event) [decoded]))
                  (let ((input-decode-map (make-sparse-keymap))
                        (unread-command-events '(27 91 77 116 97 105 108)))
                    (define-key input-decode-map "\e[M" 'xterm-mouse-translate)
                    (list (read-key) (length unread-command-events))))
                "#,
        ),
        Value::list([Value::Symbol("decoded".into()), Value::Integer(4)])
    );
}

#[test]
fn read_key_does_not_invoke_unconfigured_mouse_translators() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "keymap",
            r#"
                (let ((input-decode-map (make-sparse-keymap))
                      (unread-command-events '(27 91 77 116 97 105 108)))
                  (defalias 'xterm-mouse-translate (lambda (_event) [decoded]))
                  (list (read-key) (length unread-command-events)))
                "#,
        ),
        Value::list([Value::Integer(27), Value::Integer(6)])
    );
}

#[test]
fn read_key_returns_unread_event_objects() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "keymap",
            r#"
                (let ((unread-command-events '((sample-event payload))))
                  (read-key))
                "#,
        ),
        Value::list([
            Value::Symbol("sample-event".into()),
            Value::Symbol("payload".into()),
        ])
    );
}

#[test]
fn read_key_discards_only_unbound_mouse_down_events() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "keymap",
            r#"
                (let ((unread-command-events
                       '((S-down-mouse-2 nil 1) (S-mouse-2 nil 1))))
                  (car (read-key)))
                "#,
        ),
        Value::Symbol("S-mouse-2".into())
    );
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "keymap",
            r#"
                (let ((map (make-sparse-keymap))
                      (unread-command-events '((down-mouse-1 nil 1))))
                  (define-key map [down-mouse-1] 'ignore)
                  (let ((overriding-local-map map))
                    (car (aref (read-key-sequence-vector nil) 0))))
                "#,
        ),
        Value::Symbol("down-mouse-1".into())
    );
}

#[test]
fn cl_proclaim_records_deferred_specs_without_error() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-lib",
            "(progn (cl-proclaim '(inline sample-fn)) cl--proclaims-deferred)",
        ),
        Value::list([Value::list([
            Value::Symbol("inline".into()),
            Value::Symbol("sample-fn".into()),
        ])])
    );
}

#[test]
fn tool_bar_helpers_match_gnu_return_values() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "tool-bar",
            r#"
                (let ((map (make-sparse-keymap "demo"))
                      (menu-map (make-sparse-keymap "menu")))
                  (list
                   (eq (tool-bar-local-item "close" 'quit-window 'quit map
                                            :help "Quit help" :vert-only t)
                       map)
                   (eq (tool-bar-local-item-from-menu 'help-go-back "left-arrow"
                                                      map menu-map
                                                      :rtl "right-arrow"
                                                      :vert-only t)
                       map)))
                "#,
        ),
        Value::list([Value::Nil, Value::Nil])
    );
}

#[test]
fn keymap_list_helpers_cover_grep_tool_bar_setup() {
    assert_eq!(
        eval_str(
            r#"
                (let ((map (make-sparse-keymap "demo")))
                  (define-key map "a" 'ignore)
                  (define-key map "b" 'self-insert-command)
                  (list
                   (keymapp (butlast map))
                   (keymapp (take (1- (length map)) map))))
                "#,
        ),
        Value::list([Value::T, Value::T])
    );
}

#[test]
fn runtime_keymap_setcdr_replaces_the_public_tail_without_losing_identity() {
    assert_eq!(
        eval_str(
            r#"
                (let ((map (make-sparse-keymap "Old"))
                      (tail '("New" (fresh menu-item "Fresh" ignore))))
                  (define-key map [old] 'ignore)
                  (list
                   (eq (setcdr map tail) tail)
                   (consp map)
                   (eq (car map) 'keymap)
                   (equal (cdr map) tail)
                   (lookup-key map [old])
                   (lookup-key map [fresh])
                   (keymapp map)))
                "#,
        ),
        Value::list([
            Value::T,
            Value::T,
            Value::T,
            Value::T,
            Value::Nil,
            Value::Symbol("ignore".into()),
            Value::T,
        ])
    );
}

#[test]
fn dumped_event_position_helpers_select_the_event_window_and_point() {
    assert_eq!(
        eval_str_with_upstream_batch(
            r#"
                (with-temp-buffer
                  (save-window-excursion
                    (let ((window (selected-window)))
                      (set-window-buffer window (current-buffer))
                      (insert "abcd")
                      (goto-char 1)
                      (let* ((position
                              (list window 3 '(1 . 1) 0 nil 3 '(1 . 1)
                                    nil '(1 . 1) '(1 . 1)))
                             (event (list 'S-mouse-2 position)))
                        (posn-set-point (event-end event))
                        (list (point)
                              (eq (selected-window) window)
                              (equal (event-start event) position))))))
                "#,
        ),
        Value::list([Value::Integer(3), Value::T, Value::T])
    );
}

#[test]
fn loaded_byte_run_owns_the_complete_declaration_registries() {
    assert_eq!(
        eval_str_with_upstream_batch(
            r#"
                (list
                 (fboundp 'byte-run--set-speed)
                 (functionp (cadr (assq 'speed defun-declarations-alist)))
                 (functionp (cadr (assq 'debug macro-declarations-alist)))
                 (functionp (cadr (assq 'compiler-macro
                                         defun-declarations-alist)))
                 (eq (symbol-function 'inline) 'progn))
                "#,
        ),
        Value::list([Value::T, Value::T, Value::T, Value::T, Value::T])
    );
}

#[test]
fn function_aliases_to_special_forms_preserve_unevaluated_arguments() {
    assert_eq!(
        eval_str_with_upstream_batch(
            r#"
                (progn
                  (defalias 'emaxx-test-if-alias 'if)
                  (list (inline 1 2 3)
                        (emaxx-test-if-alias t 'yes (error "must not run"))))
                "#,
        ),
        Value::list([Value::Integer(3), Value::Symbol("yes".into())])
    );
}

#[test]
fn loaded_js_library_owns_the_complete_mode_policy() {
    assert_eq!(
        eval_str_with_upstream_batch(
            r#"
                (progn
                  (require 'js)
                  (with-temp-buffer
                    (js-mode)
                    (list
                     major-mode
                     (derived-mode-p 'js-base-mode)
                     indent-line-function
                     beginning-of-defun-function
                     end-of-defun-function
                     fill-paragraph-function
                     normal-auto-fill-function
                     syntax-propertize-function
                     comment-line-break-function)))
                "#,
        ),
        Value::list([
            Value::Symbol("js-mode".into()),
            Value::Symbol("js-base-mode".into()),
            Value::Symbol("js-indent-line".into()),
            Value::Symbol("js-beginning-of-defun".into()),
            Value::Symbol("js-end-of-defun".into()),
            Value::Symbol("js-fill-paragraph".into()),
            Value::Symbol("js-do-auto-fill".into()),
            Value::Symbol("js-syntax-propertize".into()),
            Value::Symbol("c-indent-new-comment-line".into()),
        ])
    );
}

#[test]
fn indent_line_to_leaves_point_and_return_value_at_gnu_boundaries() {
    assert_eq!(
        eval_str_with_upstream_batch(
            r#"
                (list
                 (with-temp-buffer
                   (insert "{x")
                   (goto-char 2)
                   (equal (list (indent-line-to 4) (point) (buffer-string))
                          '(4 5 "    {x")))
                 (with-temp-buffer
                   (insert "  x")
                   (goto-char 4)
                   (equal (list (indent-line-to 4) (point) (buffer-string))
                          '(4 5 "    x")))
                 (with-temp-buffer
                   (insert "    x")
                   (goto-char 6)
                   (equal (list (indent-line-to 2) (point) (buffer-string))
                          '(nil 3 "  x"))))
                "#,
        ),
        Value::list([Value::T, Value::T, Value::T])
    );
}

#[test]
fn key_binding_resolves_minor_mode_remaps() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "keymap",
            r#"
                (progn
                  (setq sample-mode t)
                  (let ((map (make-sparse-keymap "demo")))
                    (global-set-key (kbd "C-x 5 C-o") 'display-buffer-other-frame)
                    (define-key map [remap display-buffer-other-frame] 'demo-display)
                    (setq sample-mode-map-entry (cons 'sample-mode map))
                    (add-to-list 'minor-mode-map-alist sample-mode-map-entry)
                    (list (key-binding (kbd "C-x 5 C-o"))
                          (key-binding (kbd "C-x 5 C-o") nil t))))
                "#
        ),
        Value::list([
            Value::Symbol("demo-display".into()),
            Value::Symbol("display-buffer-other-frame".into()),
        ])
    );
}

#[test]
fn command_remapping_reads_active_minor_mode_maps() {
    assert_eq!(
        eval_str(
            r#"
                (progn
                  (setq sample-mode t)
                  (let ((map (make-sparse-keymap "demo")))
                    (define-key map [remap display-buffer-other-frame] 'demo-display)
                    (setq sample-mode-map-entry (cons 'sample-mode map))
                    (add-to-list 'minor-mode-map-alist sample-mode-map-entry)
                    (command-remapping 'display-buffer-other-frame)))
                "#
        ),
        Value::Symbol("demo-display".into())
    );
}

#[test]
fn commandp_accepts_bare_interactive_forms() {
    assert_eq!(
        eval_str(
            r#"
                (progn
                  (defun sample-command ()
                    "doc"
                    (interactive)
                    nil)
                  (list (commandp #'sample-command)
                        (interactive-form #'sample-command)))
                "#
        ),
        Value::list([
            Value::T,
            Value::list([Value::Symbol("interactive".into()), Value::Nil]),
        ])
    );
}

#[test]
fn kbd_parses_multi_event_and_symbolic_key_specs() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "keymap",
            r#"
                (list (length (kbd "IS"))
                      (aref (kbd "IS") 0)
                      (aref (kbd "<up>") 0)
                      (key-description (kbd "ESC ESC ESC")))
                "#
        ),
        Value::list([
            Value::Integer(2),
            Value::Integer('I' as i64),
            Value::Symbol("up".into()),
            Value::String(SharedText::from_host_str("ESC ESC ESC")),
        ])
    );
}

#[test]
fn easy_menu_define_registers_a_placeholder_menu_symbol() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "easymenu",
            r#"
                (let ((map (make-sparse-keymap "demo")))
                  (easy-menu-define demo-menu map "Demo menu" '("Demo" ["Item" ignore t]))
                  (list (keymapp demo-menu)
                        (fboundp 'demo-menu)
                        (car (easy-menu-binding demo-menu "Demo"))))
                "#,
        ),
        Value::list([Value::T, Value::T, Value::Symbol("menu-item".into()),])
    );
}

#[test]
fn search_forward_missing_pattern_signals_search_failed() {
    let mut interp = gnu_early_lisp_interpreter();
    let mut env: Env = crate::lisp::types::Env::new();
    let forms = Reader::new("(with-temp-buffer (insert \"abc\") (search-forward \"z\"))")
        .read_all()
        .unwrap();
    let error = interp.eval(&forms[0], &mut env).unwrap_err();
    assert_eq!(error.condition_type(), "search-failed");
    assert_eq!(error.to_string(), "\"z\"");
}

#[test]
fn search_forward_noerror_returns_nil_on_missing_pattern() {
    assert_eq!(
        eval_str("(with-temp-buffer (insert \"abc\") (search-forward \"z\" nil t))"),
        Value::Nil
    );
}

#[test]
fn plain_searches_read_the_text_in_overlapping_windows() {
    // search.c scans from point and stops at the first match; the text is
    // read in 4096-character windows overlapping by a needle's length less
    // one.  A needle straddling the first window's end, bounds inside and
    // at the boundary, backward searches ending at it, counts, folding,
    // the empty needle, `move' on failure: GNU's results.
    let program = r#"(with-temp-buffer
  (let ((i 0)) (while (< i 4090) (insert "a") (setq i (1+ i))))
  (insert "needleXYZ needle")
  (let ((i 0)) (while (< i 5000) (insert "b") (setq i (1+ i))))
  (insert "Needle tail")
  (list
   (let ((case-fold-search nil))
     (list (progn (goto-char 1) (search-forward "needle" nil t))
           (progn (goto-char 1) (search-forward "needle" 4096 t))
           (progn (goto-char 1) (search-forward "needle" 4097 t))
           (progn (goto-char (point-max)) (search-backward "needle" nil t))
           (progn (goto-char 4097) (search-backward "needle" nil t))
           (progn (goto-char 4096) (search-backward "needle" nil t))
           (progn (goto-char 1) (search-forward "needle" nil t 2))
           (progn (goto-char (point-max)) (search-backward "needle" nil t 2))
           (progn (goto-char 1) (search-forward "Needle" nil t))
           (progn (goto-char 1) (search-forward "" nil t))
           (progn (goto-char (point-max)) (search-backward "" nil t))
           (progn (goto-char 1) (search-forward "zzz" nil t))
           (progn (goto-char 1) (search-forward "zzz" nil 'move))
           (progn (goto-char (point-max)) (search-backward "zzz" 100 'move))
           (progn (goto-char 1) (search-forward "needle" nil t -1))))
   (let ((case-fold-search t))
     (list (progn (goto-char 1) (search-forward "NEEDLE" nil t))
           (progn (goto-char (point-max)) (search-backward "needle" nil t))
           (progn (goto-char 1) (search-forward "needle" nil t 3))
           (progn (goto-char (point-max)) (search-backward "NEEDLE" nil t 3))))
   (with-temp-buffer
     (insert "abcabcabc")
     (list (progn (goto-char 1) (search-forward "abcabc" nil t))
           (progn (goto-char (point-max)) (search-backward "abcabc" nil t))
           (progn (goto-char 4) (search-backward "abc" nil t))
           (progn (goto-char 4) (search-forward "abc" 4 t))
           (progn (goto-char 4) (search-forward "abc" 7 t))))))"#;
    assert_eq!(
        eval_str(program).to_string(),
        "((4097 nil 4097 4101 4091 nil 4107 4091 9113 1 9118 nil nil nil nil) \
         (4097 9107 9113 4091) (7 4 1 nil 7))"
    );
}

#[test]
fn cl_destructuring_bind_keeps_missing_optional_slots_nil() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-macs",
            "(cl-destructuring-bind (a b &optional c d &rest rest) '(1 2) (list a b c d rest))"
        ),
        Value::list([
            Value::Integer(1),
            Value::Integer(2),
            Value::Nil,
            Value::Nil,
            Value::Nil,
        ])
    );
}

#[test]
fn cl_destructuring_bind_supports_nested_keys_defaults_and_supplied_flags() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-macs",
            "(cl-destructuring-bind
                 ((&key (alpha 10 alpha-p)
                        (beta (1+ alpha) beta-p))
                  body)
                 '((:alpha 4) (tail))
               (list alpha alpha-p beta beta-p body))"
        ),
        Value::list([
            Value::Integer(4),
            Value::T,
            Value::Integer(5),
            Value::Nil,
            Value::list([Value::Symbol("tail".into())]),
        ])
    );
}

#[test]
fn cl_destructuring_bind_supports_plain_and_ignored_key_variables() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-macs",
            r#"(cl-destructuring-bind
                   (&key id method _params (_result nil result-supplied-p) error _partial)
                   '(:id 1 :method + :params (a b))
                 (list id method _params _result result-supplied-p error _partial))"#
        ),
        Value::list([
            Value::Integer(1),
            Value::Symbol("+".into()),
            Value::list([Value::Symbol("a".into()), Value::Symbol("b".into())]),
            Value::Nil,
            Value::Nil,
            Value::Nil,
            Value::Nil,
        ])
    );
}

#[test]
fn cl_destructuring_bind_supports_dotted_tail_patterns() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-macs",
            "(cl-destructuring-bind (_ _ xy . rest) '(a b (184 . 95) tail) (list xy rest))",
        ),
        Value::list([
            Value::cons(Value::Integer(184), Value::Integer(95)),
            Value::list([Value::Symbol("tail".into())]),
        ])
    );
}

#[test]
fn nreverse_relinks_cons_cells_and_cl_copy_list_preserves_dotted_tails() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-lib",
            r#"
                (let* ((head (list 'a 'b 'c))
                       (first head)
                       (second (cdr head))
                       (third (cddr head))
                       (reversed (nreverse head)))
                  (list reversed
                        (eq reversed third)
                        (eq (cdr reversed) second)
                        (eq (cddr reversed) first)
                        head
                        (cl-copy-list '(slot . property))))
                "#
        ),
        Value::list([
            Value::list([
                Value::Symbol("c".into()),
                Value::Symbol("b".into()),
                Value::Symbol("a".into()),
            ]),
            Value::T,
            Value::T,
            Value::T,
            Value::list([Value::Symbol("a".into())]),
            Value::cons(
                Value::Symbol("slot".into()),
                Value::Symbol("property".into()),
            ),
        ])
    );
}

#[test]
fn cl_defun_supports_destructuring_arglists() {
    let value = eval_str_with_upstream_batch_feature(
        "cl-macs",
        "(progn
               (cl-defun file-notify-test ((desc actions file &optional extra))
                 (list desc actions file extra))
               (file-notify-test '(1 (changed) \"/tmp/file\" 9)))",
    );
    let items = value.to_vec().unwrap();
    assert_eq!(items.len(), 4);
    assert_eq!(items[0], Value::Integer(1));
    assert_eq!(items[1], Value::list([Value::Symbol("changed".into())]));
    assert_string_value(items[2], "/tmp/file");
    assert_eq!(items[3], Value::Integer(9));
}

#[test]
fn cl_defun_supports_basic_key_arguments() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-macs",
            "(progn
                   (cl-defun register-test (data &key print-func jump-func)
                     (list data print-func jump-func))
                   (register-test 7 :jump-func 'jump))"
        ),
        Value::list([Value::Integer(7), Value::Nil, Value::Symbol("jump".into()),])
    );
}

#[test]
fn cl_defun_ignores_leading_underscores_when_deriving_key_names() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-macs",
            r#"(progn
                 (cl-defun ignored-key-test
                     (&key id _params (_result nil result-supplied-p))
                   (list id _params _result result-supplied-p))
                 (list (ignored-key-test :id 1 :params 2)
                       (ignored-key-test :result 3)))"#
        ),
        Value::list([
            Value::list([Value::Integer(1), Value::Integer(2), Value::Nil, Value::Nil,]),
            Value::list([Value::Nil, Value::Nil, Value::Integer(3), Value::T,]),
        ])
    );
}

#[test]
fn cl_defun_optional_defaults_distinguish_omitted_from_explicit_nil() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-macs",
            r#"(progn
                 (cl-defun optional-default-test
                     (seed &optional (value (list seed) supplied))
                   (list value supplied))
                 (cl-defun optional-destructure-test
                     (&optional ((left right) '(1 2) supplied))
                   (list left right supplied))
                 (list (optional-default-test 'default)
                       (optional-default-test 'default nil)
                       (optional-default-test 'default 'explicit)
                       (optional-destructure-test)
                       (optional-destructure-test '(3 4))))"#,
        ),
        Value::list([
            Value::list([Value::list([Value::Symbol("default".into())]), Value::Nil,]),
            Value::list([Value::Nil, Value::T]),
            Value::list([Value::Symbol("explicit".into()), Value::T]),
            Value::list([Value::Integer(1), Value::Integer(2), Value::Nil]),
            Value::list([Value::Integer(3), Value::Integer(4), Value::T]),
        ])
    );
}

#[test]
fn auto_buffer_local_global_special_binding_survives_buffer_switches() {
    assert_eq!(
        eval_str(
            r#"(progn
                 (defvar-local sample-cross-buffer-special :default)
                 (let ((sample-cross-buffer-special :outer))
                   (let ((original (current-buffer)))
                     (list
                      (with-temp-buffer sample-cross-buffer-special)
                      (with-temp-buffer
                        (setq sample-cross-buffer-special :local)
                        sample-cross-buffer-special)
                      sample-cross-buffer-special
                      (with-temp-buffer
                        (let ((sample-cross-buffer-special :inner))
                          (list sample-cross-buffer-special
                                (with-current-buffer
                                    original
                                  sample-cross-buffer-special))))))))"#
        ),
        Value::list([
            Value::symbol(":outer"),
            Value::symbol(":local"),
            Value::symbol(":outer"),
            Value::list([Value::symbol(":inner"), Value::symbol(":inner")]),
        ])
    );
}

#[test]
fn make_local_variable_inside_dynamic_binding_moves_reads_to_local_cell() {
    assert_eq!(
        eval_str(
            r#"(progn
                 (defvar sample-localized-mid-binding 0)
                 (list
                  (with-temp-buffer
                    (let ((sample-localized-mid-binding 1))
                      (make-local-variable
                       'sample-localized-mid-binding)
                      (setq sample-localized-mid-binding 2)
                      (list sample-localized-mid-binding
                            (default-value
                             'sample-localized-mid-binding)
                            (local-variable-p
                             'sample-localized-mid-binding))))
                  sample-localized-mid-binding
                  (default-value 'sample-localized-mid-binding)))"#
        ),
        Value::list([
            Value::list([Value::Integer(2), Value::Integer(1), Value::T]),
            Value::Integer(0),
            Value::Integer(0),
        ])
    );
}

#[test]
fn make_local_variable_does_not_shadow_native_always_local_slots() {
    assert_eq!(
        eval_str(
            r#"(with-temp-buffer
                 (set (make-local-variable 'buffer-file-name) "fooobar")
                 (list buffer-file-name
                       (symbol-value 'buffer-file-name)
                       (buffer-local-value 'buffer-file-name
                                           (current-buffer))))"#
        ),
        Value::list([
            Value::String(SharedText::from_host_str("fooobar")),
            Value::String(SharedText::from_host_str("fooobar")),
            Value::String(SharedText::from_host_str("fooobar")),
        ])
    );
}

#[test]
fn ordinary_buffer_local_wins_over_default_binding_from_another_buffer() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "simple",
            r#"(progn
                 (defvar sample-cross-buffer-ordinary 0)
                 (let ((first (generate-new-buffer " *sample-first*"))
                       (second (generate-new-buffer " *sample-second*")))
                   (unwind-protect
                       (progn
                         (with-current-buffer second
                           (setq-local sample-cross-buffer-ordinary 20))
                         (with-current-buffer first
                           (let ((sample-cross-buffer-ordinary 1))
                             (list
                              sample-cross-buffer-ordinary
                              (with-current-buffer second
                                sample-cross-buffer-ordinary)
                              (default-value
                               'sample-cross-buffer-ordinary)))))
                     (kill-buffer first)
                     (kill-buffer second))))"#
        ),
        Value::list([Value::Integer(1), Value::Integer(20), Value::Integer(1)])
    );
}

#[test]
fn cl_defun_preserves_explicit_key_names() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-macs",
            "(progn
               (cl-defun explicit-key-test
                   (&key ((bare-key bare-value)) ((:colon-key colon-value)))
                 (list bare-value colon-value))
               (explicit-key-test 'bare-key 11 :colon-key 22))"
        ),
        Value::list([Value::Integer(11), Value::Integer(22)])
    );
}

#[test]
fn cl_struct_class_type_reports_the_backing_sequence() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-macs",
            "(progn
               (cl-defstruct class-type-record value)
               (cl-defstruct (class-type-list (:type list)) value)
               (cl-defstruct (class-type-vector (:type vector)) value)
               (list
                (cl--struct-class-type
                 (cl--struct-get-class 'class-type-record))
                (cl--struct-class-type
                 (cl--struct-get-class 'class-type-list))
                (cl--struct-class-type
                 (cl--struct-get-class 'class-type-vector))
                (gethash 'value (cl--class-index-table
                                 (cl--struct-get-class 'class-type-record)))
                (gethash 'value (cl--class-index-table
                                 (cl--struct-get-class 'class-type-list)))
                (gethash 'value (cl--class-index-table
                                 (cl--struct-get-class 'class-type-vector)))))"
        ),
        Value::list([
            Value::Nil,
            Value::Symbol("list".into()),
            Value::Symbol("vector".into()),
            Value::Integer(1),
            Value::Integer(0),
            Value::Integer(0),
        ])
    );
}

#[test]
fn preloaded_cl_struct_class_slots_support_compiled_macroexpansion() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-macs",
            "(progn
               (cl-defstruct emaxx-preloaded-class-slot
                 (value 7 :type integer)
                 other)
               (let ((slots
                      (cl--struct-class-slots
                       (cl--struct-get-class 'emaxx-preloaded-class-slot))))
                 (list (length slots)
                       (cl--slot-descriptor-name (aref slots 0))
                       (cl--slot-descriptor-initform (aref slots 0))
                       (cl--slot-descriptor-type (aref slots 0))
                       (cl--slot-descriptor-props (aref slots 0)))))"
        ),
        Value::list([
            Value::Integer(2),
            Value::Symbol("value".into()),
            Value::Integer(7),
            Value::Symbol("integer".into()),
            Value::Nil,
        ])
    );
}

#[test]
fn loaded_gnu_setf_mutates_all_preloaded_slot_descriptor_fields() {
    run_with_large_stack(|| {
        let options = crate::batch::BatchRunOptions {
            load_path: crate::compat::emaxx_upstream_load_path(&upstream_emacs_repo())
                .expect("upstream load path"),
            ..Default::default()
        };
        let mut interp = crate::batch::initialize_batch_interpreter(&options)
            .expect("initialize GNU-compatible batch interpreter");
        crate::lisp::load_file_strict(
            &mut interp,
            &upstream_emacs_repo().join("lisp/emacs-lisp/gv.el"),
        )
        .expect("load GNU gv");
        assert_eq!(
            eval_str_with(
                &mut interp,
                "(let ((slot (record 'cl-slot-descriptor
                                     'old-name nil nil nil)))
                   (setf (cl--slot-descriptor-name slot) 'new-name
                         (cl--slot-descriptor-initform slot) 7
                         (cl--slot-descriptor-type slot) 'integer
                         (cl--slot-descriptor-props slot) '((:read-only . t)))
                   (list (cl--slot-descriptor-name slot)
                         (cl--slot-descriptor-initform slot)
                         (cl--slot-descriptor-type slot)
                         (cl--slot-descriptor-props slot)))"
            ),
            Value::list([
                Value::Symbol("new-name".into()),
                Value::Integer(7),
                Value::Symbol("integer".into()),
                Value::list([Value::cons(Value::Symbol(":read-only".into()), Value::T)]),
            ])
        );
    });
}

#[test]
fn loaded_gnu_eieio_instances_use_completed_inherited_slot_records() {
    run_with_large_stack(|| {
        let options = crate::batch::BatchRunOptions {
            load_path: crate::compat::emaxx_upstream_load_path(&upstream_emacs_repo())
                .expect("upstream load path"),
            ..Default::default()
        };
        let mut interp = crate::batch::initialize_batch_interpreter(&options)
            .expect("initialize GNU-compatible batch interpreter");
        assert_eq!(
            eval_str_with(
                &mut interp,
                "(progn
                   (require 'eieio)
                   (eieio-defclass-internal
                    'sample-loaded-slot-parent nil
                    '((file :initarg :file :initform nil)) nil)
                   (eieio-defclass-internal
                    'sample-loaded-slot-child '(sample-loaded-slot-parent)
                    '((own :initarg :own :initform 3)) nil)
                   (let ((object
                          (make-instance 'sample-loaded-slot-child
                                         :file \"source.cpp\"
                                         :own 7)))
                     (list (slot-value object 'file)
                           (slot-value object 'own)
                           (mapcar
                            #'cl--slot-descriptor-name
                            (append
                             (eieio--class-slots
                              (cl--find-class
                               'sample-loaded-slot-child))
                             nil)))))"
            ),
            Value::list([
                Value::String(SharedText::from_host_str("source.cpp")),
                Value::Integer(7),
                Value::list([Value::Symbol("file".into()), Value::Symbol("own".into()),]),
            ])
        );
    });
}

#[test]
fn loaded_gnu_eieio_metadata_and_class_storage_stay_authoritative() {
    run_with_large_stack(|| {
        let options = crate::batch::BatchRunOptions {
            load_path: crate::compat::emaxx_upstream_load_path(&upstream_emacs_repo())
                .expect("upstream load path"),
            ..Default::default()
        };
        let mut interp = crate::batch::initialize_batch_interpreter(&options)
            .expect("initialize GNU-compatible batch interpreter");
        assert_eq!(
            eval_str_with(
                &mut interp,
                "(progn
                   (require 'eieio)
                   (eieio-defclass-internal
                    'sample-loaded-abstract nil nil '(:abstract t))
                   (eieio-defclass-internal
                    'sample-loaded-allocation nil
                    '((shared :allocation :class
                              :initarg :shared :initform 5))
                    nil)
                   (let* ((class
                           (cl--find-class 'sample-loaded-allocation))
                          (object
                           (make-instance 'sample-loaded-allocation)))
                     (list
                      (class-abstract-p 'sample-loaded-abstract)
                      (slot-value object 'shared)
                      (progn
                        (setf (slot-value object 'shared) 9)
                        (slot-value object 'shared))
                      (aref
                       (eieio--class-class-allocation-values class)
                       0)
                      (progn
                        (eieio-oset-default
                         'sample-loaded-allocation 'shared 11)
                        (list
                         (slot-value object 'shared)
                         (aref
                          (eieio--class-class-allocation-values
                           class)
                          0))))))"
            ),
            Value::list([
                Value::T,
                Value::Integer(5),
                Value::Integer(9),
                Value::Integer(9),
                Value::list([Value::Integer(11), Value::Integer(11)]),
            ])
        );
    });
}

#[test]
fn upstream_semantic_format_loads_with_complete_eieio_slots() {
    run_with_large_stack(|| {
        let options = crate::batch::BatchRunOptions {
            load_path: crate::compat::emaxx_upstream_load_path(&upstream_emacs_repo())
                .expect("upstream load path"),
            ..Default::default()
        };
        let mut interp = crate::batch::initialize_batch_interpreter(&options)
            .expect("initialize GNU-compatible batch interpreter");
        let path = upstream_emacs_repo().join("test/lisp/cedet/semantic/format-tests.el");
        crate::lisp::load_file_strict(&mut interp, &path).expect("load semantic format tests");
        let summary =
            interp.run_ert_tests_with_selector(Some(&Value::Symbol("semantic-fmt-utest".into())));
        assert_eq!(summary.total, 1, "results: {:#?}", interp.test_results);
        assert_eq!(summary.passed, 1, "results: {:#?}", interp.test_results);
    });
}

#[test]
fn upstream_semantic_make_completion_survives_the_file_visit_sequence() {
    run_with_large_stack(|| {
        let options = crate::batch::BatchRunOptions {
            load_path: crate::compat::emaxx_upstream_load_path(&upstream_emacs_repo())
                .expect("upstream load path"),
            ..Default::default()
        };
        let mut interp = crate::batch::initialize_batch_interpreter(&options)
            .expect("initialize GNU-compatible batch interpreter");
        let test_path = upstream_emacs_repo().join("test/lisp/cedet/semantic-utest-ia.el");
        crate::lisp::load_file_strict(&mut interp, &test_path).expect("load Semantic IA tests");
        let resource =
            upstream_emacs_repo().join("test/lisp/cedet/semantic-utest-ia-resources/test.mk");

        assert_eq!(
            eval_str_with(
                &mut interp,
                &format!(
                    "(semantic-ia-utest {resource:?})",
                    resource = resource.display().to_string()
                )
            ),
            Value::Nil
        );
    });
}

#[test]
fn loaded_gnu_file_modes_run_semantic_parser_setup() {
    run_with_large_stack(|| {
        let root = std::env::temp_dir().join(format!(
            "emaxx-semantic-modes-{}",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("system clock")
                .as_nanos()
        ));
        std::fs::create_dir_all(&root).expect("create Semantic mode fixture directory");
        let python = root.join("sample.py");
        let html = root.join("sample.html");
        let makefile = root.join("Makefile");
        std::fs::write(&python, "def sample():\n    return 1\n").expect("write Python fixture");
        std::fs::write(&html, "<html><body>sample</body></html>\n").expect("write HTML fixture");
        std::fs::write(&makefile, "sample:\n\t@true\n").expect("write Makefile fixture");

        let options = crate::batch::BatchRunOptions {
            load_path: crate::compat::emaxx_upstream_load_path(&upstream_emacs_repo())
                .expect("upstream load path"),
            ..Default::default()
        };
        let mut interp = crate::batch::initialize_batch_interpreter(&options)
            .expect("initialize GNU-compatible batch interpreter");
        let expression = format!(
            "(progn
               (require 'semantic)
               (semantic-mode 1)
               (mapcar
                (lambda (file)
                  (let ((buffer (find-file-noselect file)))
                    (with-current-buffer buffer
                      (prog1
                          (list major-mode
                                (semantic-active-p)
                                (and (boundp 'semantic--parse-table)
                                     semantic--parse-table
                                     t))
                        (kill-buffer buffer)))))
                (list {python:?} {html:?} {makefile:?})))",
            python = python.display().to_string(),
            html = html.display().to_string(),
            makefile = makefile.display().to_string(),
        );
        let actual = eval_str_with(&mut interp, &expression);

        std::fs::remove_dir_all(&root).expect("remove Semantic mode fixture directory");
        assert_eq!(
            actual,
            Value::list([
                Value::list([Value::Symbol("python-mode".into()), Value::T, Value::T,]),
                Value::list([Value::Symbol("mhtml-mode".into()), Value::T, Value::T,]),
                Value::list([
                    Value::Symbol(primitives::gnu_default_makefile_mode().into()),
                    Value::T,
                    Value::T,
                ]),
            ])
        );
    });
}

#[test]
fn cl_defstruct_include_preserves_and_overrides_slot_defaults() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-macs",
            "(progn
               (defvar included-dynamic-default 7)
               (cl-defstruct included-parent (first 1) (second 2))
               (cl-defstruct
                   (included-child
                    (:include included-parent
                              (second included-dynamic-default)))
                 third)
               (let ((included-dynamic-default 9))
                 (let ((value (make-included-child)))
                   (list (included-child-first value)
                         (included-child-second value)
                         (included-child-third value)))))"
        ),
        Value::list([Value::Integer(1), Value::Integer(9), Value::Nil])
    );
}

#[test]
fn cl_defun_wraps_body_in_named_block() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-macs",
            "(progn
               (cl-defun sample-cl-defun-block-test ()
                 (cl-return-from sample-cl-defun-block-test 'done)
                 'missed)
               (sample-cl-defun-block-test))"
        ),
        Value::Symbol("done".into())
    );
}

#[test]
fn cl_defmethod_lowers_specialized_arguments() {
    let result = eval_str_with_upstream_batch_feature(
        "cl-generic",
        "(progn
               (cl-defgeneric method-test (value flag))
               (cl-defmethod method-test ((value string) flag)
                 (list value flag))
               (method-test \"ok\" 3))",
    );
    let items = result.to_vec().unwrap();
    assert_eq!(primitives::string_text(&items[0]).unwrap(), "ok");
    assert_eq!(items[1], Value::Integer(3));
}

#[test]
fn cl_defmethod_destructures_specialized_required_arguments() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-generic",
            r#"
                (progn
                  (cl-defgeneric sample-destructured-method
                      (object payload &rest keys))
                  (cl-defmethod sample-destructured-method
                      (object ((&key (size 10 size-p) &allow-other-keys) t)
                              &rest options
                              &key (scale 2 scale-p) &allow-other-keys)
                    (list object size size-p scale scale-p options))
                  (list (sample-destructured-method 'first
                                                     '(:size 4 :extra ignored)
                                                     :scale 3 :other 'ignored)
                        (sample-destructured-method 'second
                                                    '(:extra ignored))))
                "#
        ),
        Value::list([
            Value::list([
                Value::Symbol("first".into()),
                Value::Integer(4),
                Value::T,
                Value::Integer(3),
                Value::T,
                Value::list([
                    Value::Symbol(":scale".into()),
                    Value::Integer(3),
                    Value::Symbol(":other".into()),
                    Value::Symbol("ignored".into()),
                ]),
            ]),
            Value::list([
                Value::Symbol("second".into()),
                Value::Integer(10),
                Value::Nil,
                Value::Integer(2),
                Value::Nil,
                Value::Nil,
            ]),
        ])
    );
}

#[test]
fn cl_defmethod_can_widen_a_generic_with_an_optional_argument() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-generic",
            r#"
                (progn
                  (cl-defgeneric sample-optional-method (object))
                  (cl-defmethod sample-optional-method
                      ((object string) &optional cleanup)
                    (list object cleanup))
                  (list (sample-optional-method "first")
                        (sample-optional-method "second" t)))
                "#
        ),
        Value::list([
            Value::list([
                Value::String(SharedText::from_host_str("first")),
                Value::Nil
            ]),
            Value::list([Value::String(SharedText::from_host_str("second")), Value::T]),
        ])
    );
}

#[test]
fn cl_defmethod_dispatch_preserves_nested_lexical_callback_capture() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-generic",
            "(progn
               (setq lexical-binding t)
               (cl-defgeneric sample-map-method (function value))
               (cl-defmethod sample-map-method (function (value vector))
                 (mapcar (lambda (element) (funcall function element)) value))
               (sample-map-method #'1+ [1 2]))",
        ),
        Value::list([Value::Integer(2), Value::Integer(3)])
    );
}

#[test]
fn cl_defmethod_macroexpands_method_body_once_at_definition_time() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-generic",
            "(progn
               (defvar sample-method-expansions 0)
               (defmacro sample-method-expansion-probe ()
                 (setq sample-method-expansions
                       (1+ sample-method-expansions))
                 nil)
               (cl-defgeneric sample-expanded-method ())
               (cl-defmethod sample-expanded-method ()
                 (sample-method-expansion-probe)
                 'ok)
               (list sample-method-expansions
                     (sample-expanded-method)
                     (sample-expanded-method)
                     sample-method-expansions))"
        ),
        Value::list([
            Value::Integer(1),
            Value::Symbol("ok".into()),
            Value::Symbol("ok".into()),
            Value::Integer(1),
        ])
    );
}

#[test]
fn cl_generic_dispatch_recognizes_record_backed_builtin_types() {
    let _permit = crate::test_support::acquire_host_test_permit();
    let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
    eval_str_with(&mut interp, "(require 'cl-macs)");
    eval_str_with(&mut interp, "(require 'cl-generic)");
    let process = interp
        .create_process(false, Value::string("sample-process"))
        .expect("create process");
    interp.set_global_binding("sample-process", process);

    assert_eq!(
        eval_str_with(
            &mut interp,
            "(progn
               (cl-defgeneric sample-record-type (value))
               (cl-defmethod sample-record-type ((_value process)) 'process)
               (list (cl-typep sample-process 'process)
                     (cl-type-of sample-process)
                     (sample-record-type sample-process)))"
        ),
        Value::list([
            Value::T,
            Value::Symbol("process".into()),
            Value::Symbol("process".into()),
        ])
    );
}

#[test]
fn cl_defmethod_context_specializers_see_dynamic_bindings() {
    // GNU dispatches the &context method when the context variable is
    // let-bound around the call: (text base).
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-generic",
            "(progn
               (cl-defgeneric sample-context-method (value))
               (cl-defmethod sample-context-method
                   (value &context (major-mode (eql text-mode)))
                 'text)
               (cl-defmethod sample-context-method (value)
                 'base)
               (list (let ((major-mode 'text-mode))
                       (sample-context-method 'item))
                     (let ((major-mode 'fundamental-mode))
                       (sample-context-method 'item))))"
        ),
        Value::list([Value::Symbol("text".into()), Value::Symbol("base".into())])
    );
}

#[test]
fn cl_defmethod_dispatches_eieio_specializers_without_clobbering_previous_methods() {
    assert_eq!(
        eval_str_with_upstream_batch_features(
            &["cl-generic", "eieio"],
            "(progn
                   (defclass sample-method-parent nil nil)
                   (defclass sample-method-child (sample-method-parent) nil)
                   (cl-defgeneric sample-method-name (object))
                   (cl-defmethod sample-method-name ((object sample-method-parent))
                     'parent)
                   (cl-defmethod sample-method-name ((object sample-method-child))
                     'child)
                   (list (sample-method-name (make-instance 'sample-method-parent))
                         (sample-method-name (make-instance 'sample-method-child))))"
        ),
        Value::list([
            Value::Symbol("parent".into()),
            Value::Symbol("child".into()),
        ])
    );
}

#[test]
fn cl_defmethod_dispatches_over_unspecialized_and_parent_eieio_methods() {
    assert_eq!(
        eval_str_with_upstream_batch_features(
            &["cl-generic", "eieio"],
            "(progn
                   (defclass sample-method-abstract nil
                     ((file :initarg :file)))
                   (defclass sample-method-table (sample-method-abstract) nil)
                   (cl-defmethod sample-method-file (object) nil)
                   (cl-defmethod sample-method-file ((_object sample-method-abstract)) 'abstract)
                   (cl-defmethod sample-method-file ((object sample-method-table))
                     (slot-value object 'file))
                   (sample-method-file
                    (make-instance 'sample-method-table :file \"a.c\")))"
        ),
        Value::String(SharedText::from_host_str("a.c"))
    );
}

#[test]
fn cl_defmethod_keeps_sibling_eieio_methods_separate() {
    assert_eq!(
        eval_str_with_upstream_batch_features(
            &["cl-generic", "eieio"],
            "(progn
                   (defclass sample-method-root nil nil)
                   (defclass sample-method-left (sample-method-root) nil)
                   (defclass sample-method-right (sample-method-root) nil)
                   (cl-defmethod sample-method-sibling ((object sample-method-left)) 'left)
                   (cl-defmethod sample-method-sibling ((object sample-method-right)) 'right)
                   (sample-method-sibling (make-instance 'sample-method-left)))"
        ),
        Value::Symbol("left".into())
    );
}

#[test]
fn cl_defmethod_prefers_child_over_later_parent_method() {
    assert_eq!(
        eval_str_with_upstream_batch_features(
            &["cl-generic", "eieio"],
            "(progn
                   (defclass sample-method-root nil nil)
                   (defclass sample-method-child (sample-method-root) nil)
                   (cl-defmethod sample-method-late-parent ((object sample-method-child)) 'child)
                   (cl-defmethod sample-method-late-parent ((object sample-method-root)) 'root)
                   (sample-method-late-parent (make-instance 'sample-method-child)))"
        ),
        Value::Symbol("child".into())
    );
}

#[test]
fn cl_defmethod_dispatches_semanticdb_full_filename_shape() {
    assert_eq!(
        eval_str_with_upstream_batch_features(
            &["cl-generic", "eieio"],
            "(progn
                   (defclass sample-db-abstract-table nil
                     ((parent-db)))
                   (defclass sample-db-table (sample-db-abstract-table)
                     ((file :initarg :file)))
                   (defclass sample-db-project nil
                     ((reference-directory :initarg :reference-directory)))
                   (cl-defmethod sample-db-full-filename (buffer-or-string)
                     nil)
                   (cl-defmethod sample-db-full-filename
                     ((_object sample-db-abstract-table))
                     nil)
                   (cl-defmethod sample-db-full-filename
                     ((object sample-db-table))
                     (expand-file-name
                      (slot-value object 'file)
                      (slot-value (slot-value object 'parent-db)
                                  'reference-directory)))
                   (cl-defmethod sample-db-full-filename
                     ((_object sample-db-project))
                     nil)
                   (let ((db (make-instance 'sample-db-project
                                            :reference-directory \"/tmp/sys/\"))
                         (table (make-instance 'sample-db-table
                                               :file \"cdefs.h\")))
                     (setf (slot-value table 'parent-db) db)
                     (sample-db-full-filename table)))"
        ),
        Value::String(SharedText::from_host_str("/tmp/sys/cdefs.h"))
    );
}

#[test]
fn cl_defmethod_call_next_method_dispatches_to_previous_specializer() {
    assert_eq!(
        eval_str_with_upstream_batch_features(
            &["cl-generic", "eieio"],
            "(progn
                   (defclass sample-next-context nil nil)
                   (defclass sample-next-functionarg (sample-next-context) nil)
                   (cl-defmethod sample-next-method ((context sample-next-context)
                                                      &optional desired-type)
                     (list 'base context desired-type))
                   (cl-defmethod sample-next-method ((context sample-next-functionarg))
                     (cons 'child (cl-call-next-method context 'desired)))
                   (let ((object (make-instance 'sample-next-functionarg)))
                     (let ((result (sample-next-method object)))
                       (list (car result)
                             (cadr result)
                             (cl-typep (caddr result) 'sample-next-functionarg)
                             (cadddr result)))))"
        ),
        Value::list([
            Value::Symbol("child".into()),
            Value::Symbol("base".into()),
            Value::T,
            Value::Symbol("desired".into()),
        ])
    );
}

#[test]
fn cl_defmethod_around_method_keeps_next_method_binding_distinct() {
    assert_eq!(
        eval_str_with_upstream_batch_features(
            &["cl-macs", "cl-generic"],
            "(progn
                   (cl-defstruct sample-next-parent a b)
                   (cl-defstruct (sample-next-child (:include sample-next-parent)) c)
                   (fmakunbound 'sample-next-generic)
                   (cl-defgeneric sample-next-generic (x y))
                   (cl-defmethod sample-next-generic ((x t) y)
                     (cons x y))
                   (cl-defmethod sample-next-generic ((_x sample-next-parent) y)
                     (cons 'parent (cl-call-next-method 'a y)))
                   (cl-defmethod sample-next-generic ((_x sample-next-child) _y)
                     (cons 'child (cl-call-next-method)))
                   (cl-defmethod sample-next-generic :around ((_x t) _y)
                     (cons 'around (cl-call-next-method)))
                   (cl-defstruct (sample-next-child11 (:include sample-next-child)) d)
                   (cl-defmethod sample-next-generic :around ((_x sample-next-child11) _y)
                     (cons 'child11 (cl-call-next-method)))
                   (list
                    (sample-next-generic (make-sample-next-child) nil)
                    (sample-next-generic (make-sample-next-child11) nil)
                    (progn
                      (cl-defstruct (sample-next-child2 (:include sample-next-parent)) d)
                      (cl-defmethod sample-next-generic ((_x sample-next-child2) _y)
                        (cons 'child2 (cl-call-next-method)))
                      (sample-next-generic (make-sample-next-child2) nil))))"
        ),
        Value::list([
            Value::list([
                Value::Symbol("around".into()),
                Value::Symbol("child".into()),
                Value::Symbol("parent".into()),
                Value::Symbol("a".into()),
            ]),
            Value::list([
                Value::Symbol("child11".into()),
                Value::Symbol("around".into()),
                Value::Symbol("child".into()),
                Value::Symbol("parent".into()),
                Value::Symbol("a".into()),
            ]),
            Value::list([
                Value::Symbol("around".into()),
                Value::Symbol("child2".into()),
                Value::Symbol("parent".into()),
                Value::Symbol("a".into()),
            ]),
        ])
    );
}

#[test]
fn setf_generic_place_calls_setf_generic_after_place_args() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-generic",
            "(progn
                   (fmakunbound 'sample-setf-generic)
                   (cl-defgeneric sample-setf-generic (x y))
                   (cl-defmethod (setf sample-setf-generic) (v (y t) z)
                     (list v y z))
                   (cl-defmethod (setf sample-setf-generic) (v (_y (eql 4)) z)
                     (list v 'four z))
                   (let ((x nil))
                     (list
                      (setf (sample-setf-generic 'a 'b) 'v)
                      (setf (sample-setf-generic 4 'b) 'v)
                      (setf (sample-setf-generic (progn (push 1 x) 'a)
                                                 (progn (push 2 x) 'b))
                            (progn (push 3 x) 'v))
                      x)))"
        ),
        Value::list([
            Value::list([
                Value::Symbol("v".into()),
                Value::Symbol("a".into()),
                Value::Symbol("b".into()),
            ]),
            Value::list([
                Value::Symbol("v".into()),
                Value::Symbol("four".into()),
                Value::Symbol("b".into()),
            ]),
            Value::list([
                Value::Symbol("v".into()),
                Value::Symbol("a".into()),
                Value::Symbol("b".into()),
            ]),
            Value::list([Value::Integer(3), Value::Integer(2), Value::Integer(1)]),
        ])
    );
}

#[test]
fn cl_defmethod_orders_overlapping_numeric_specializers() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-generic",
            "(progn
                   (fmakunbound 'sample-overlap-generic)
                   (cl-defgeneric sample-overlap-generic (x y))
                   (cl-defmethod sample-overlap-generic ((y t) z) (list y z))
                   (cl-defmethod sample-overlap-generic ((_y (eql 4)) _z)
                     (cons 'four (cl-call-next-method)))
                   (cl-defmethod sample-overlap-generic ((_y integer) _z)
                     (cons 'integer (cl-call-next-method)))
                   (cl-defmethod sample-overlap-generic ((_y number) _z)
                     (cons 'number (cl-call-next-method)))
                   (list
                    (sample-overlap-generic 'a 'b)
                    (sample-overlap-generic 1 'b)
                    (sample-overlap-generic 4 'b)))"
        ),
        Value::list([
            Value::list([Value::Symbol("a".into()), Value::Symbol("b".into())]),
            Value::list([
                Value::Symbol("integer".into()),
                Value::Symbol("number".into()),
                Value::Integer(1),
                Value::Symbol("b".into()),
            ]),
            Value::list([
                Value::Symbol("four".into()),
                Value::Symbol("integer".into()),
                Value::Symbol("number".into()),
                Value::Integer(4),
                Value::Symbol("b".into()),
            ]),
        ])
    );
}

#[test]
fn cl_defmethod_honors_argument_precedence_order() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-generic",
            "(progn
                   (fmakunbound 'sample-apo-generic)
                   (cl-defgeneric sample-apo-generic (x y)
                     (:argument-precedence-order y x))
                   (cl-defmethod sample-apo-generic (x y) (list x y))
                   (cl-defmethod sample-apo-generic (_x (_y integer))
                     (cons 'y-int (cl-call-next-method)))
                   (cl-defmethod sample-apo-generic ((_x integer) _y)
                     (cons 'x-int (cl-call-next-method)))
                   (cl-defmethod sample-apo-generic ((_x integer) (_y integer))
                     (cons 'both (cl-call-next-method)))
                   (sample-apo-generic 1 2))"
        ),
        Value::list([
            Value::Symbol("both".into()),
            Value::Symbol("y-int".into()),
            Value::Symbol("x-int".into()),
            Value::Integer(1),
            Value::Integer(2),
        ])
    );
}

#[test]
fn cl_defmethod_before_after_methods_wrap_primary_result() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-generic",
            "(let ((log nil))
               (fmakunbound 'sample-before-after-generic)
               (cl-defgeneric sample-before-after-generic (x y))
               (cl-defmethod sample-before-after-generic ((_x t) y)
                 (cons y log))
               (cl-defmethod sample-before-after-generic ((_x (eql 4)) _y)
                 (cons 'four (cl-call-next-method)))
               (cl-defmethod sample-before-after-generic :after (x _y)
                 (push (list :after x) log))
               (cl-defmethod sample-before-after-generic :before (x _y)
                 (push (list :before x) log))
               (list (sample-before-after-generic 4 6) log))"
        ),
        Value::list([
            Value::list([
                Value::Symbol("four".into()),
                Value::Integer(6),
                Value::list([Value::Symbol(":before".into()), Value::Integer(4)]),
            ]),
            Value::list([
                Value::list([Value::Symbol(":after".into()), Value::Integer(4)]),
                Value::list([Value::Symbol(":before".into()), Value::Integer(4)]),
            ]),
        ])
    );
}

#[test]
fn cl_typep_recognizes_builtin_numeric_parent_types() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-macs",
            "(list (cl-typep 1 'integer) (cl-typep 1 'number) (cl-typep 1.5 'number))",
        ),
        Value::list([Value::T, Value::T, Value::T])
    );
}

#[test]
fn cl_typep_implements_gnu_builtin_satisfies_and_eql_types() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-macs",
            "(progn
               (defun sample-cl-command () (interactive))
               (put 'sample-even 'cl-deftype-satisfies
                    (lambda (value) (and (integerp value) (zerop (% value 2)))))
               (list (cl-typep :before 'keyword)
                     (cl-typep 'before 'keyword)
                     (cl-typep 65 'character)
                     (cl-typep -1 'character)
                     (cl-typep 0 'natnum)
                     (cl-typep -1 'natnum)
                     (cl-typep 1.5 'real)
                     (cl-typep 'sample-cl-command 'command)
                     (cl-typep 4 'sample-even)
                     (cl-typep 3 'sample-even)
                     (cl-typep 1 '(eql 1))
                     (cl-typep 1.0 '(eql 1))))"
        ),
        Value::list([
            Value::T,
            Value::Nil,
            Value::T,
            Value::Nil,
            Value::T,
            Value::Nil,
            Value::T,
            Value::T,
            Value::T,
            Value::Nil,
            Value::T,
            Value::Nil,
        ])
    );
}

#[test]
fn loaded_gnu_cl_deftype_drives_class_type_matching() {
    assert_eq!(
        eval_str_with_upstream_batch(
            "(progn
               (require 'eieio)
               (eieio-defclass-internal 'sample-loaded-class nil nil nil)
               (list (functionp (get 'class 'cl-deftype-handler))
                     (class-p 'sample-loaded-class)
                     (cl-typep 'sample-loaded-class 'class)
                     (cl-typep (cl--find-class 'sample-loaded-class) 'class)
                     (cl-typep 'not-a-class 'class)))"
        ),
        Value::list([Value::T, Value::T, Value::T, Value::T, Value::Nil])
    );
}

#[test]
fn loaded_gnu_eieio_subclass_dispatch_reads_completed_lisp_class_records() {
    assert_eq!(
        eval_str_with_upstream_batch(
            "(progn
               (require 'eieio)
               (eieio-defclass-internal 'sample-loaded-parent nil nil nil)
               (eieio-defclass-internal
                'sample-loaded-child '(sample-loaded-parent) nil nil)
               (cl-defmethod sample-loaded-dispatch
                 ((_class (subclass sample-loaded-parent)))
                 'matched)
               (list
                (mapcar #'cl--class-name
                        (cl--class-parents
                         (cl--find-class 'sample-loaded-child)))
                (cl--class-allparents
                 (cl--find-class 'sample-loaded-child))
                (sample-loaded-dispatch 'sample-loaded-child)))"
        ),
        Value::list([
            Value::list([Value::Symbol("sample-loaded-parent".into())]),
            Value::list([
                Value::Symbol("sample-loaded-child".into()),
                Value::Symbol("sample-loaded-parent".into()),
                Value::Symbol("eieio-default-superclass".into()),
                Value::Symbol("record".into()),
                Value::Symbol("atom".into()),
                Value::T,
            ]),
            Value::Symbol("matched".into()),
        ])
    );
}

#[test]
fn loaded_gnu_eieio_subclass_dispatch_resolves_autoload_dummy_classes() {
    run_with_large_stack(|| {
        let path = std::env::temp_dir().join(format!(
            "emaxx-eieio-autoload-class-{}.el",
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::write(
            &path,
            "(defclass sample-autoload-child (sample-autoload-parent) nil)\n\
             (setq sample-autoload-loaded t)\n",
        )
        .unwrap();
        let path = path.display().to_string().replace('\\', "\\\\");

        assert_eq!(
            eval_str_with_upstream_batch(&format!(
                "(progn
                   (require 'eieio)
                   (eieio-defclass-internal
                    'sample-autoload-parent nil nil nil)
                   (setq sample-autoload-loaded nil)
                   (eieio-defclass-autoload
                    'sample-autoload-child
                    '(sample-autoload-parent)
                    \"{path}\"
                    \"Autoload child\")
                   (cl-defmethod sample-autoload-dispatch
                     ((_class (subclass sample-autoload-parent)))
                     'matched)
                   (let ((loaded-before-dispatch sample-autoload-loaded))
                     (list loaded-before-dispatch
                           (sample-autoload-dispatch
                            'sample-autoload-child)
                           sample-autoload-loaded
                           (mapcar
                            #'cl--class-name
                            (cl--class-parents
                             (cl--find-class
                              'sample-autoload-child))))))"
            )),
            Value::list([
                Value::Nil,
                Value::Symbol("matched".into()),
                Value::T,
                Value::list([Value::Symbol("sample-autoload-parent".into())]),
            ])
        );

        std::fs::remove_file(path).unwrap();
    });
}

#[test]
fn cl_deftype_optional_args_default_to_star() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-macs",
            "(progn
               (cl-deftype sample-member-type (&optional x) `(member ,x))
               (list (cl-typep '* 'sample-member-type)
                     (cl-typep 1 'sample-member-type)
                     (cl-typep 1 '(sample-member-type 1))))"
        ),
        Value::list([Value::T, Value::Nil, Value::T])
    );
}

#[test]
fn defclass_returns_the_class_name() {
    assert_eq!(
        eval_str_with_upstream_batch_feature("eieio", "(defclass sample-class nil nil)"),
        Value::Symbol("sample-class".into())
    );
}

#[test]
fn defclass_registers_runtime_class_metadata() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "eieio",
            "(progn
                   (defclass sample-parent nil nil)
                   (defclass sample-child (sample-parent)
                     ((sample-slot :initform 7))
                     :documentation \"Sample\")
                   (list (type-of (cl-find-class 'sample-child))
                         (cl--class-allparents (cl-find-class 'sample-child))
                         (cl--class-children (cl-find-class 'sample-parent))))"
        ),
        Value::list([
            Value::Symbol("eieio--class".into()),
            Value::list([
                Value::Symbol("sample-child".into()),
                Value::Symbol("sample-parent".into()),
                Value::Symbol("eieio-default-superclass".into()),
                Value::Symbol("record".into()),
                Value::Symbol("atom".into()),
                Value::T,
            ]),
            Value::list([Value::Symbol("sample-child".into())]),
        ])
    );
}

#[test]
fn eieio_class_slots_return_slot_descriptor_records() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "eieio",
            "(progn
                   (defclass sample-desc-parent nil
                     ((base-slot :initarg :base-slot :initform 1)))
                   (defclass sample-desc-child (sample-desc-parent)
                     ((own-slot :initarg :own-slot :initform \"hi\"
                                :documentation \"Own slot\")))
                   (let ((slots (eieio--class-slots
                                 (cl--find-class 'sample-desc-child))))
                     (list (length slots)
                           (cl--slot-descriptor-name (aref slots 0))
                           (cl--slot-descriptor-initform (aref slots 0))
                           (cl--slot-descriptor-name (aref slots 1))
                           (cl--slot-descriptor-initform (aref slots 1))
                           (cl--slot-descriptor-type (aref slots 1))
                           (cdr (assq :documentation
                                      (cl--slot-descriptor-props
                                       (aref slots 1))))
                           (eieio--class-initarg-tuples
                            (cl--find-class 'sample-desc-child)))))"
        ),
        Value::list([
            Value::Integer(2),
            Value::Symbol("base-slot".into()),
            Value::Integer(1),
            Value::Symbol("own-slot".into()),
            Value::String(SharedText::from_host_str("hi")),
            Value::T,
            Value::String(SharedText::from_host_str("Own slot")),
            Value::list([
                Value::cons(
                    Value::Symbol(":base-slot".into()),
                    Value::Symbol("base-slot".into()),
                ),
                Value::cons(
                    Value::Symbol(":own-slot".into()),
                    Value::Symbol("own-slot".into()),
                ),
            ]),
        ])
    );
}

#[test]
fn equal_compares_records_element_wise() {
    assert_eq!(
        eval_str(
            "(list (equal (record 'sample-rec 1 \"a\") (record 'sample-rec 1 \"a\"))
                   (equal (record 'sample-rec 1) (record 'sample-rec 2))
                   (equal (record 'sample-rec 1) (record 'other-rec 1)))"
        ),
        Value::list([Value::T, Value::Nil, Value::Nil])
    );
}

#[test]
fn equal_compares_records_containing_cyclic_location_graphs() {
    assert_eq!(
        eval_str(
            "(let ((left (record 'sample-rec nil))
                   (right (record 'sample-rec nil)))
               (aset left 1 (list left))
               (aset right 1 (list right))
               (equal left right))"
        ),
        Value::T
    );
}

#[test]
fn read_materializes_hash_table_literals() {
    assert_eq!(
        eval_str(
            "(let ((table (read \"#s(hash-table test equal data (\\\"a\\\" 1))\")))
                   (list (hash-table-p table)
                         (gethash \"a\" table)
                         (hash-table-test table)))"
        ),
        Value::list([Value::T, Value::Integer(1), Value::Symbol("equal".into())])
    );
}

#[test]
fn compat_nil_objects_print_unreadably_like_gnu() {
    // GNU tags objects with the class OBJECT unless
    // `eieio-backward-compatibility' downgrades the tag to the class
    // symbol; the class's circular default-object cache then prints as a
    // `#N' marker that `read' rejects (bug#29220).
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "eieio",
            "(progn
                   (defclass sample-tagged nil
                     ((name :initarg :name)))
                   (let* ((compat (make-instance 'sample-tagged :name \"a\"))
                          (bare (let ((eieio-backward-compatibility nil))
                                  (make-instance 'sample-tagged :name \"a\"))))
                     (list (equal (prin1-to-string compat)
                                  \"#s(sample-tagged \\\"a\\\")\")
                           (not (equal (prin1-to-string bare)
                                       \"#s(sample-tagged \\\"a\\\")\"))
                           (condition-case err
                               (progn (read (prin1-to-string bare)) nil)
                             (invalid-read-syntax t)))))"
        ),
        Value::list([Value::T, Value::T, Value::T])
    );
}

#[test]
fn cl_defmethod_reregistration_replaces_in_place() {
    // GNU replaces a re-registered method (same qualifiers/specializers);
    // splicing a duplicate wrapper used to loop the dispatch chain.
    assert_eq!(
        eval_str_with_upstream_batch_features(
            &["cl-generic", "eieio"],
            "(progn
                   (defclass sample-replace-base nil nil)
                   (defclass sample-replace-child (sample-replace-base) nil)
                   (cl-defmethod sample-replace-fn ((_x sample-replace-base)) 'base)
                   (cl-defmethod sample-replace-fn ((_x sample-replace-child)) 'child-1)
                   (cl-defmethod sample-replace-fn ((_x sample-replace-child))
                     (list 'child-2 (cl-call-next-method)))
                   (sample-replace-fn (sample-replace-child)))"
        ),
        Value::list([
            Value::Symbol("child-2".into()),
            Value::Symbol("base".into()),
        ])
    );
}

#[test]
fn cl_generic_exhausted_dispatch_signals_like_gnu() {
    // A single-method generic checks its specializers (unmatched calls
    // reach the no-applicable hook) and `cl-call-next-method' with no next
    // method reaches the no-next hook; both error without the hooks'
    // eieio-compat methods installed.
    assert_eq!(
        eval_str_with_upstream_batch_features(
            &["cl-generic", "eieio"],
            "(progn
                   (defclass sample-hooks-a nil nil)
                   (cl-defgeneric sample-hooks-fn (x))
                   (cl-defmethod sample-hooks-fn ((_x sample-hooks-a))
                     (cl-call-next-method))
                   (list (condition-case nil (sample-hooks-fn 5)
                           (error 'no-applicable))
                         (condition-case nil (sample-hooks-fn (sample-hooks-a))
                           (error 'no-next))))"
        ),
        Value::list([
            Value::Symbol("no-applicable".into()),
            Value::Symbol("no-next".into()),
        ])
    );
}

#[test]
fn setf_updates_eieio_class_parent_metadata() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "eieio",
            "(let ((parent (record 'eieio--class
                                   'sample-autoload-parent nil nil nil nil))
                       (child (record 'eieio--class
                                      'sample-autoload-child nil nil nil nil)))
                   (setf (cl--find-class 'sample-autoload-parent) parent)
                   (setf (cl--class-parents child) (list parent))
                   (setf (cl--find-class 'sample-autoload-child) child)
                   (list (eq (cl-find-class 'sample-autoload-child) child)
                         (cl--class-allparents child)
                         (eq (car (cl--class-parents child)) parent)))"
        ),
        Value::list([
            Value::T,
            Value::list([
                Value::Symbol("sample-autoload-child".into()),
                Value::Symbol("sample-autoload-parent".into()),
            ]),
            Value::T,
        ])
    );
}

#[test]
fn complete_lisp_eieio_record_is_authoritative_for_class_children() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "eieio",
            "(let ((parent (make-record 'eieio--class 11 nil)))
               (aset parent 1 'sample-live-parent)
               (aset parent 6 '(sample-live-child))
               (setf (cl--find-class 'sample-live-parent) parent)
               (eieio-class-children 'sample-live-parent))"
        ),
        Value::list([Value::Symbol("sample-live-child".into())])
    );
}

#[test]
fn loaded_gnu_setf_updates_real_cl_class_parent_slot() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "eieio",
            "(let ((parent (eieio--class-make 'parent))
                       (child (eieio--class-make 'child)))
                   (setf (cl--class-parents child) (list parent))
                   (list (eq (car (cl--class-parents child)) parent)
                         (equal (aref child 3) (list parent))))"
        ),
        Value::list([Value::T, Value::T])
    );
}

#[test]
fn defclass_registers_instance_predicate() {
    // GNU's generated `NAME-p' matches the exact class only
    // (`eieio-make-class-predicate'); `NAME--eieio-childp' accepts
    // subclasses.
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "eieio",
            "(progn
                   (defclass sample-parent nil nil)
                   (defclass sample-child (sample-parent) nil)
                   (let ((child (make-instance 'sample-child)))
                     (list (sample-child-p child)
                           (sample-parent-p child)
                           (sample-parent--eieio-childp child)
                           (sample-child-p 'not-an-object))))"
        ),
        Value::list([Value::T, Value::Nil, Value::T, Value::Nil])
    );
}

#[test]
fn defclass_constructor_initializes_and_updates_slots() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "eieio",
            "(progn
                   (defclass sample-backend nil
                     ((type :initarg :type :initform 'netrc)
                      (source :initarg :source)
                      (host :initarg :host :initform t)))
                   (let ((backend (sample-backend \"obsolete-name\"
                                                  :source \".\"
                                                  :type 'password-store)))
                     (eieio-oset backend 'host \"example.org\")
                     (list
                      (type-of backend)
                      (slot-value backend 'type)
                      (slot-value backend :source)
                      (eieio-oref backend 'source)
                      (eieio-oref backend 'host))))"
        ),
        Value::list([
            Value::Symbol("sample-backend".into()),
            Value::Symbol("password-store".into()),
            Value::String(SharedText::from_host_str(".")),
            Value::String(SharedText::from_host_str(".")),
            Value::String(SharedText::from_host_str("example.org")),
        ])
    );
}

#[test]
fn defclass_installs_slot_accessors() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "eieio",
            "(progn
                   (defclass sample-accessor nil
                     ((tags :initarg :tags :accessor sample-accessor-tags)))
                   (sample-accessor-tags
                    (make-instance 'sample-accessor :tags '(a b))))"
        ),
        Value::list([Value::Symbol("a".into()), Value::Symbol("b".into()),])
    );
}

#[test]
fn make_instance_uses_class_slot_defaults() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "eieio",
            "(progn
                   (defclass sample-instance nil
                     ((alpha :initarg :alpha :initform 7)
                      (beta :initarg :beta :initform (+ 2 3))))
                   (let ((object (make-instance 'sample-instance :alpha 11)))
                     (list
                      (slot-value object 'alpha)
                      (slot-value object 'beta))))"
        ),
        Value::list([Value::Integer(11), Value::Integer(5)])
    );
}

#[test]
fn setf_slot_value_updates_eieio_instances() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "eieio",
            "(progn
                   (defclass sample-setf-slot nil
                     ((name :initarg :name)
                      (path :initform nil)))
                   (let ((object (make-instance 'sample-setf-slot :name \"old\")))
                     (setf (slot-value object 'name) \"new\"
                           (slot-value object 'path) \"/tmp/sample\")
                     (list (slot-value object 'name)
                           (slot-value object 'path))))"
        ),
        Value::list([
            Value::String(SharedText::from_host_str("new")),
            Value::String(SharedText::from_host_str("/tmp/sample")),
        ])
    );
}

#[test]
fn macroexpanded_setf_follows_preferred_builtin_function_alias() {
    assert_eq!(
        eval_str_with_upstream_batch_features(
            &["eieio", "macroexp"],
            "(progn
               (defclass sample-expanded-setf-slot nil
                 ((name :initarg :name)))
               (let* ((object (make-instance 'sample-expanded-setf-slot
                                             :name \"old\"))
                      (expanded
                       (macroexpand-all
                        `(setf (slot-value ',object 'name) \"new\"))))
                 (eval expanded t)
                 (list (symbol-function 'slot-value)
                       (slot-value object 'name))))"
        ),
        Value::list([
            Value::Symbol("eieio-oref".into()),
            Value::String(SharedText::from_host_str("new")),
        ])
    );
}

#[test]
fn macroexpanded_with_slots_setq_uses_the_generalized_setter() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "eieio",
            "(progn
               (defclass sample-virtual-slot nil
                 ((base :initarg :base)))
               (cl-defmethod slot-missing
                 ((object sample-virtual-slot) slot operation
                  &optional new-value)
                 (if (eq slot 'derived)
                     (with-slots (base) object
                       (if (eq operation 'oref)
                           (1+ base)
                         (setq base (1- new-value))))
                   (cl-call-next-method)))
               (let ((object (sample-virtual-slot :base 1)))
                 (eieio-oset object 'derived 5)
                 (list (eieio-oref object 'base)
                       (eieio-oref object 'derived))))"
        ),
        Value::list([Value::Integer(4), Value::Integer(5)])
    );
}

#[test]
fn cl_symbol_macrolet_reads_and_writes_slot_backed_symbols() {
    assert_eq!(
        eval_str_with_upstream_batch_features(
            &["cl-macs", "eieio"],
            "(progn
                   (defclass sample-symbol-macrolet-slot nil
                     ((bounds :initarg :bounds)))
                   (let ((object (make-instance 'sample-symbol-macrolet-slot
                                                :bounds '(1 . 2))))
                     (cl-symbol-macrolet ((bounds (slot-value object 'bounds)))
                       (setq bounds '(3 . 4))
                       bounds)))"
        ),
        Value::cons(Value::Integer(3), Value::Integer(4))
    );
}

#[test]
fn cl_symbol_macrolet_matches_gnu_direct_lambda_application_expansion() {
    // GNU 30.2's `macroexpand-all' expands the symbol reference in this
    // directly applied lambda to `outer' before the runtime argument binds.
    // A normal `let' binding still shadows the symbol macro.
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-macs",
            "(cl-symbol-macrolet ((bounds 'outer))
                   (list bounds
                         (let ((bounds 'inner)) bounds)
                         ((lambda (bounds) bounds) 'argument)))"
        ),
        Value::list([
            Value::Symbol("outer".into()),
            Value::Symbol("inner".into()),
            Value::Symbol("outer".into()),
        ])
    );
}

#[test]
fn cl_symbol_macrolet_preserves_function_call_position() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-macs",
            "(cl-symbol-macrolet ((f (+ x 6)))
                   (cl-flet ((f (x) (+ x 5)))
                     (let ((x 5))
                       (f f))))"
        ),
        Value::Integer(16)
    );
}

#[test]
fn cl_symbol_macrolet_hides_behind_lexical_bindings() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-macs",
            "(let ((y 5))
                   (cl-symbol-macrolet ((x y))
                     (list x
                           (let ((x 6)) (list x y))
                           (cl-letf ((x 6)) (list x y))
                           (apply (lambda (x) (+ x 1)) (list 8)))))"
        ),
        Value::list([
            Value::Integer(5),
            Value::list([Value::Integer(6), Value::Integer(5)]),
            Value::list([Value::Integer(6), Value::Integer(6)]),
            Value::Integer(9),
        ])
    );
}

#[test]
fn cl_symbol_macrolet_preserves_invalid_setq_places() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-macs",
            "(condition-case err
                 (let ((l (list 1)))
                   (cl-symbol-macrolet ((x 1))
                     (setq (car l) 0)))
               (error (car err)))"
        ),
        Value::Symbol("wrong-type-argument".into())
    );
}

#[test]
fn cl_symbol_macrolet_supports_gv_synthetic_place_in_incf() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-macs",
            "(let ((l (list 0)))
               (let ((cl (car l)))
                 (cl-symbol-macrolet
                     ((p (gv-synthetic-place cl (lambda (v) `(setcar l ,v)))))
                   (cl-incf p)))
               l)"
        ),
        Value::list([Value::Integer(1)])
    );
}

#[test]
fn cl_letf_supports_gv_synthetic_place_restore() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-macs",
            "(let ((x 1))
               (list x
                     (cl-letf (((gv-synthetic-place (+ 1 2)
                                                      (lambda (v) `(setq x ,v)))
                                7))
                       x)
                     x))"
        ),
        Value::list([Value::Integer(1), Value::Integer(7), Value::Integer(3)])
    );
}

#[test]
fn cl_old_struct_compat_mode_types_tagged_vectors() {
    assert_eq!(
        eval_str_with_upstream_batch_features(
            &["cl-lib", "cl-macs"],
            "(progn
                   (cl-defstruct sample-old-struct x)
                   (let ((x (vector 'cl-struct-sample-old-struct))
                         (saved cl-old-struct-compat-mode))
                     (cl-old-struct-compat-mode -1)
                     (let ((disabled (type-of x)))
                       (cl-old-struct-compat-mode 1)
                       (defvar cl-struct-sample-old-struct)
                       (let ((cl-struct-sample-old-struct
                              (cl--struct-get-class 'sample-old-struct)))
                         (setf (symbol-function 'cl-struct-sample-old-struct)
                               :quick-object-witness-check)
                         (prog1
                             (list disabled
                                   (type-of x)
                                   (type-of (vector 'sample-old-struct)))
                           (cl-old-struct-compat-mode (if saved 1 -1)))))))"
        ),
        Value::list([
            Value::Symbol("vector".into()),
            Value::Symbol("sample-old-struct".into()),
            Value::Symbol("vector".into()),
        ])
    );
}

#[test]
fn cl_struct_define_legacy_type_enables_old_struct_mode() {
    assert_eq!(
        eval_str_with_upstream_batch_features(
            &["cl-preloaded", "cl-lib"],
            "(let ((saved cl-old-struct-compat-mode))
                   (cl-old-struct-compat-mode -1)
                   (cl-struct-define 'sample-old-define \"\" 'cl-structure-object
                                     nil nil nil
                                     'cl-struct-sample-old-define-tags
                                     'cl-struct-sample-old-define t)
                   (prog1
                       (list cl-old-struct-compat-mode
                             cl-struct-sample-old-define-tags
                             (symbol-function 'cl-struct-sample-old-define))
                     (cl-old-struct-compat-mode (if saved 1 -1))))"
        ),
        Value::list([
            Value::T,
            Value::list([Value::Symbol("cl-struct-sample-old-define".into())]),
            Value::Symbol(":quick-object-witness-check".into()),
        ])
    );
}

#[test]
fn cl_struct_define_rejects_builtin_type_names() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-preloaded",
            "(condition-case err
                 (cl-struct-define 'hash-table nil nil 'record nil nil
                                   'cl-preloaded-tests-tag
                                   'cl-preloaded-tests nil)
               (wrong-type-argument err))"
        ),
        Value::list([
            Value::Symbol("wrong-type-argument".into()),
            Value::Symbol("cl--struct-name-p".into()),
            Value::Symbol("hash-table".into()),
            Value::Symbol("name".into()),
        ])
    );
}

#[test]
fn cl_generic_define_generalizer_registers_runtime_value() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-generic",
            "(progn
                   (cl-generic-define-generalizer sample-generalizer
                     9
                     (lambda (arg) arg)
                     (lambda (_tag) nil))
                   (type-of sample-generalizer))"
        ),
        Value::Symbol("cl--generic-generalizer".into())
    );
}

#[test]
fn cl_defmethod_accepts_extra_qualifiers_before_lambda_list() {
    assert_string_value(
        eval_str_with_upstream_batch_feature(
            "cl-generic",
            "(progn
                   (cl-defgeneric qualified-method (value))
                   (cl-defmethod qualified-method :extra \"tag\" ((value string))
                     value)
                   (qualified-method \"ok\"))",
        ),
        "ok",
    );
}

#[test]
fn cl_defmethod_allows_empty_body_without_edebug_notification() {
    // Evaluating a cl-defmethod form directly (not through edebug's
    // reader) does not notify `edebug-new-definition-function'; only
    // instrumentation via the edebug spec does.
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-generic",
            r#"(let* ((edebug-all-defs t)
                      (defined-symbols nil)
                      (edebug-new-definition-function
                       (lambda (def-name)
                         (push def-name defined-symbols))))
                 (cl-defmethod sample-edebug-method ((_ number)))
                 (cl-defmethod sample-edebug-method :around ((_ number)))
                 defined-symbols)"#
        ),
        Value::Nil
    );
}

#[test]
fn cl_defmethod_dispatches_eql_specializers() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-generic",
            r#"
                (progn
                  (cl-defgeneric sample-eql-method (op head &rest args))
                  (cl-defmethod sample-eql-method (op (_ (eql 'alpha)) value &rest rest)
                    (list 'alpha value rest))
                  (cl-defmethod sample-eql-method (op (_ (eql :beta)) value &rest rest)
                    (list 'beta value rest))
                  (equal (list (sample-eql-method 'op 'alpha 1 2 3)
                               (apply #'sample-eql-method 'op '(:beta 4 5 6)))
                         '((alpha 1 (2 3)) (beta 4 (5 6)))))
                "#
        ),
        Value::T
    );
}

#[test]
fn cl_defmethod_specializes_extra_fixed_arg_from_generic_rest() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-generic",
            r#"
                (progn
                  (cl-defgeneric sample-rest-specializer (x &rest r))
                  (cl-defmethod sample-rest-specializer (x &rest r)
                    (cons x r))
                  (cl-defmethod sample-rest-specializer (x (y integer) &rest r)
                    (list 'integer y x r))
                  (equal (list (sample-rest-specializer 'a 'b)
                               (sample-rest-specializer 1 2))
                         '((a b) (integer 2 1 nil))))
                "#
        ),
        Value::T
    );
}

#[test]
fn cl_defmethod_rewrites_next_method_p() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-generic",
            r#"
                (progn
                  (fmakunbound 'sample-next-p-generic)
                  (cl-defgeneric sample-next-p-generic (x y))
                  (cl-defmethod sample-next-p-generic ((x t) y)
                    (list x y
                          (with-suppressed-warnings ((obsolete cl-next-method-p))
                            (cl-next-method-p))))
                  (cl-defmethod sample-next-p-generic ((_x (eql 4)) _y)
                    (cons 'four
                          (cons (with-suppressed-warnings ((obsolete cl-next-method-p))
                                  (cl-next-method-p))
                                (cl-call-next-method))))
                  (sample-next-p-generic 4 5))
                "#
        ),
        Value::list([
            Value::Symbol("four".into()),
            Value::T,
            Value::Integer(4),
            Value::Integer(5),
            Value::Nil,
        ])
    );
}

#[test]
fn cl_defmethod_dispatches_context_specializers() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-generic",
            r#"
                (progn
                  (fmakunbound 'sample-context-generic)
                  (cl-defgeneric sample-context-generic ())
                  (cl-defmethod sample-context-generic (&context (overwrite-mode (eql t)))
                    (list 'is-t (cl-call-next-method)))
                  (cl-defmethod sample-context-generic (&context (overwrite-mode (eql nil)))
                    (list 'is-nil (cl-call-next-method)))
                  (cl-defmethod sample-context-generic () 'any)
                  (list (let ((overwrite-mode t)) (sample-context-generic))
                        (let ((overwrite-mode nil)) (sample-context-generic))
                        (let ((overwrite-mode 1)) (sample-context-generic))))
                "#
        ),
        Value::list([
            Value::list([Value::Symbol("is-t".into()), Value::Symbol("any".into())]),
            Value::list([Value::Symbol("is-nil".into()), Value::Symbol("any".into()),]),
            Value::Symbol("any".into()),
        ])
    );
}

#[test]
fn cl_defmethod_dispatches_head_specializers() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-generic",
            r#"
                (progn
                  (fmakunbound 'sample-head-generic)
                  (cl-defgeneric sample-head-generic (x y))
                  (cl-defmethod sample-head-generic ((x t) y) (cons x y))
                  (cl-defmethod sample-head-generic ((_x (head 4)) _y)
                    (cons "quatre" (cl-call-next-method)))
                  (cl-defmethod sample-head-generic ((_x (head 5)) _y)
                    (cons "cinq" (cl-call-next-method)))
                  (cl-defmethod sample-head-generic ((_x (head 6)) y)
                    (cons "six" (cl-call-next-method 'a y)))
                  (list (sample-head-generic 'a nil)
                        (sample-head-generic '(4) nil)
                        (sample-head-generic '(5) nil)
                        (sample-head-generic '(6) nil)))
                "#
        ),
        Value::list([
            Value::list([Value::Symbol("a".into())]),
            Value::list([
                Value::String(SharedText::from_host_str("quatre")),
                Value::list([Value::Integer(4)]),
            ]),
            Value::list([
                Value::String(SharedText::from_host_str("cinq")),
                Value::list([Value::Integer(5)]),
            ]),
            Value::list([
                Value::String(SharedText::from_host_str("six")),
                Value::Symbol("a".into())
            ]),
        ])
    );
}

#[test]
fn cl_defgeneric_records_advertised_calling_convention() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-generic",
            r#"
                (progn
                  (require 'bytecomp)
                  (fmakunbound 'sample-acc-generic)
                  (cl-defgeneric sample-acc-generic (x &optional y)
                    (declare (advertised-calling-convention (x) "671.2")))
                  (cl-defmethod sample-acc-generic ((x float)) (+ x 5.0))
                  (list
                   (get-advertised-calling-convention
                    (indirect-function 'sample-acc-generic))
                   (condition-case err
                       (let ((byte-compile-error-on-warn t))
                         (byte-compile
                          '(cl-defmethod sample-acc-generic ((x list))
                             (declare (advertised-calling-convention (y) "1.1"))
                             (cons x '(5 5 5 5 5))))
                         nil)
                     (error
                      (and (eq 'error (car err))
                           (string-match "Stray.*declare" (cadr err)))))))
                "#
        ),
        Value::list([Value::list([Value::Symbol("x".into())]), Value::Nil])
    );
}

#[test]
fn source_loading_preserves_cl_defgeneric_declarations() {
    run_with_large_stack(|| {
        // The subject of this test is loading the fixture from source, not
        // rebuilding GNU's unrelated bootstrap from source first.
        let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
        eval_str_with(&mut interp, "(require 'cl-generic)");
        let path = std::env::temp_dir().join(format!(
            "sample-cl-defgeneric-declaration-{}.el",
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::write(
            &path,
            "(cl-defgeneric sample-loaded-acc (x &optional y)\n  (declare (advertised-calling-convention (x) \"31.1\")))\n(cl-defmethod sample-loaded-acc ((x float)) x)\n",
        )
        .unwrap();

        crate::lisp::load_file_strict(&mut interp, &path).unwrap();
        assert_eq!(
            eval_str_with(
                &mut interp,
                "(get-advertised-calling-convention
                   (indirect-function 'sample-loaded-acc))",
            ),
            Value::list([Value::Symbol("x".into())])
        );

        std::fs::remove_file(path).unwrap();
    });
}

fn upstream_bindat_test_interpreter() -> Interpreter {
    // The upstream test file assumes GNU's dumped batch image: in particular,
    // `cl-lib' uses the already-loaded GNU `gv.el' owner.  Reconstruct that
    // image instead of inventing a native macro fallback or a partial order.
    let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
    crate::lisp::load_file_strict(
        &mut interp,
        &upstream_emacs_repo().join("test/lisp/emacs-lisp/bindat-tests.el"),
    )
    .expect("load GNU bindat owners and upstream test fixtures");
    interp
}

#[test]
fn bindat_pack_val_round_trips_integer_representation() {
    run_with_large_stack(|| {
        let mut interp = upstream_bindat_test_interpreter();
        assert_eq!(
            eval_str_with(
                &mut interp,
                r#"
                    (cl-loop for n in '(0 42 125 126 127 128 150 255 5000 65535 65536 8769786876)
                             always (equal (bindat-unpack bindat-test--int-websocket-type
                                                          (bindat-pack bindat-test--int-websocket-type n))
                                           n))
                    "#
            ),
            Value::T
        );
    });
}

#[test]
fn bindat_recursive_leb128_round_trips_integers() {
    run_with_large_stack(|| {
        let mut interp = upstream_bindat_test_interpreter();
        assert_eq!(
            eval_str_with(
                &mut interp,
                r#"
                    (cl-loop for n in '(0 1 42 127 128 255 256 16384 1048575)
                             always (equal (bindat-unpack bindat-test--LEB128
                                                          (bindat-pack bindat-test--LEB128 n))
                                           n))
                    "#
            ),
            Value::T
        );
    });
}

#[test]
fn bindat_signed_integer_types_round_trip_wide_values() {
    run_with_large_stack(|| {
        let mut interp = upstream_bindat_test_interpreter();
        assert_eq!(
            eval_str_with(
                &mut interp,
                r#"
                    (eval
                     '(let* ((bitlen 72)
                             (stype (bindat-type sint bitlen nil))
                             (values (list -1 0 42 (1- (ash 1 63)) (- (ash 1 63)))))
                        (cl-loop for n in values
                                 always (equal (bindat-unpack stype
                                                              (bindat-pack stype n))
                                               n)))
                     t)
                    "#
            ),
            Value::T
        );
    });
}

#[test]
fn bindat_str_fields_unpack_from_vector_bytes() {
    run_with_large_stack(|| {
        let mut interp = upstream_bindat_test_interpreter();
        assert_eq!(
            eval_str_with(
                &mut interp,
                r#"
                    (let* ((spec (bindat-type
                                   (first u8)
                                   (string str 3)
                                   (last uint 16)))
                           (unpacked (bindat-unpack spec [#xff #x63 #x62 #x61 #xff #xff])))
                      (and (equal (bindat-get-field unpacked 'string) "cba")
                           (equal (bindat-get-field unpacked 'first) 255)
                           (equal (bindat-get-field unpacked 'last) 65535)))
                    "#
            ),
            Value::T
        );
    });
}

#[test]
fn bindat_formats_vector_ip_addresses() {
    run_with_large_stack(|| {
        let mut interp = upstream_bindat_test_interpreter();
        assert_eq!(
            eval_str_with(
                &mut interp,
                r#"(equal (bindat-ip-to-string [192 168 0 1]) "192.168.0.1")"#
            ),
            Value::T
        );
    });
}

#[test]
fn bindat_packet_spec_packs_to_expected_bytes() {
    run_with_large_stack(|| {
        let mut interp = upstream_bindat_test_interpreter();
        assert_eq!(
            eval_str_with(
                &mut interp,
                r#"
                    (equal
                     (append (bindat-pack packet-bindat-spec struct-bindat) nil)
                     '(192 168 1 100 192 168 1 101 01 28 21 32 2 0 0 0
                          2 3 5 0 ?A ?B ?C ?D ?E ?F 0 0 1 2 3 4 5 0 0 0
                          1 4 7 0 ?B ?C ?D ?E ?F ?G 0 0 6 7 8 9 10 11 12 0))
                    "#
            ),
            Value::T
        );
    });
}

#[test]
fn evaluated_lambdas_bind_uninterned_parameters() {
    assert_eq!(
        eval_str(
            r#"
                (let* ((var (make-symbol "v"))
                       (fun (eval `(lambda (,var) ,var) t)))
                  (funcall fun 42))
                "#
        ),
        Value::Integer(42)
    );
}

#[test]
fn nested_evaluated_lambdas_bind_uninterned_parameters() {
    assert_eq!(
        eval_str(
            r#"
                (let* ((var (make-symbol "v"))
                       (inner `(lambda (,var) ,var))
                       (outer (eval `(lambda (arg) (funcall ,inner arg)) t)))
                  (funcall outer 42))
                "#
        ),
        Value::Integer(42)
    );
}

#[test]
fn dotimes_nested_lambdas_bind_uninterned_parameters() {
    assert_eq!(
        eval_str(
            r#"
                (let* ((var (make-symbol "v"))
                       (inner `(lambda (,var) (setq seen ,var)))
                       (outer (eval `(lambda (seq)
                                       (dotimes (i (length seq))
                                         (funcall ,inner (elt seq i)))
                                       seen)
                                    t))
                       seen)
                  (funcall outer [42]))
                "#
        ),
        Value::Integer(42)
    );
}

#[test]
fn dotimes_reuses_its_binding_across_large_loops() {
    assert_eq!(
        eval_str("(dotimes (unicode-codepoint 250000 unicode-codepoint))"),
        Value::Integer(250_000)
    );
}

#[test]
fn cl_defmethod_supports_setf_function_names() {
    // eval.c:Ffunction quotes this non-lambda argument unchanged; funcall
    // rejects the resulting list. cl-generic.el resolves setter names with
    // gv-setter. Retain the rejected input and exercise both valid callers.
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-generic",
            "(progn
                   (cl-defmethod (setf sample-slot) (store object)
                     store)
                   (list
                     (condition-case err
                         (funcall #'(setf sample-slot) 42 nil)
                       (invalid-function
                        (equal err '(invalid-function (setf sample-slot)))))
                     (funcall (gv-setter 'sample-slot) 42 nil)
                     (setf (sample-slot nil) 57)))"
        )
        .to_string(),
        "(t 42 57)"
    );
}

#[test]
fn cl_defgeneric_keeps_its_default_body() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-generic",
            "(progn
                   (cl-defgeneric sample-generic (xs)
                     (length xs))
                   (sample-generic '(a b c)))"
        ),
        Value::Integer(3)
    );
}

#[test]
fn cl_defgeneric_does_not_notify_edebug_on_plain_eval() {
    // Like GNU: evaluating cl-defgeneric/:method forms directly (not
    // through edebug's reader) does not call
    // `edebug-new-definition-function'.
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-generic",
            "(let ((edebug-all-defs t)
                   (instrumented-names nil)
                   (edebug-new-definition-function
                    (lambda (name) (push name instrumented-names))))
               (cl-defgeneric cl-defgeneric/edebug/method/1 (_)
                 (:method ((_ number)) 1)
                 (:method ((_ string)) 2)
                 (:method :around ((_ number)) 3))
               (cl-defgeneric cl-defgeneric/edebug/method/2 (_)
                 (:method ((_ number)) 3))
               (reverse instrumented-names))"
        ),
        Value::Nil
    );
}

#[test]
fn function_quote_returns_non_lambda_list_objects_literally() {
    assert_eq!(
        eval_str("#'(1 2)"),
        Value::list([Value::int(1), Value::int(2)])
    );
}

#[test]
fn zerop_rejects_non_numbers_instead_of_treating_them_as_nonzero() {
    assert_eq!(
        eval_str(
            "(condition-case err
                 (zerop \"not-a-number\")
               (wrong-type-argument (list (car err) (cadr err))))"
        ),
        Value::list([
            Value::symbol("wrong-type-argument"),
            Value::symbol("number-or-marker-p"),
        ])
    );
}

#[test]
fn align_c_variable_declaration_regex_matches_resource_lines() {
    let result = eval_str(
        r#"(list
                 (progn
                   (string-match
                    "[*&0-9A-Za-z_]>?[][&*]*\\(\\s-+[*&]*\\)[A-Za-z_][][0-9A-Za-z:_]*\\s-*\\(\\()\\|=[^=\n].*\\|(.*)\\|\\(\\[.*\\]\\)*\\)\\s-*[;,]\\|)\\s-*$\\)"
                    "main (int argc,")
                   (list (match-beginning 0) (match-beginning 1) (match-end 1)))
                 (progn
                   (string-match
                    "[*&0-9A-Za-z_]>?[][&*]*\\(\\s-+[*&]*\\)[A-Za-z_][][0-9A-Za-z:_]*\\s-*\\(\\()\\|=[^=\n].*\\|(.*)\\|\\(\\[.*\\]\\)*\\)\\s-*[;,]\\|)\\s-*$\\)"
                    "char *argv[]);")
                   (list (match-beginning 0) (match-beginning 1) (match-end 1))))"#,
    );
    assert_eq!(
        result,
        Value::list([
            Value::list([Value::Integer(8), Value::Integer(9), Value::Integer(10)]),
            Value::list([Value::Integer(3), Value::Integer(4), Value::Integer(6)]),
        ])
    );
}

#[test]
fn align_c_function_declaration_matches_resource_output() {
    run_with_large_stack(|| {
        let emacs_repo = upstream_emacs_repo();
        let load_path = crate::compat::emaxx_upstream_load_path(&emacs_repo).unwrap();
        let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
        interp.set_load_path(load_path);
        interp.set_symbol_value_key(cached_symbol!("noninteractive"), Value::T);
        interp.set_symbol_value_key(cached_symbol!("command-line-args-left"), Value::Nil);
        let _ = interp.load_target("backquote");
        let _ = interp.load_target("seq");
        load_gnu_batch_runtime(&mut interp);

        assert_eq!(
            eval_str_with(
                &mut interp,
                r#"(progn
                         (require 'ert)
                         (require 'ert-x)
                         (require 'align)
                         (with-temp-buffer
                           (c-mode)
                           (insert "int\nmain (int argc,\n      char *argv[]);\n")
                           (align (point-min) (point-max))
                           (buffer-string)))"#
            ),
            Value::String(SharedText::from_host_str(
                "int\nmain (int\t argc,\n      char\t*argv[]);\n"
            ))
        );
    });
}

#[test]
fn align_c_variable_declaration_rule_is_runnable_and_valid() {
    run_with_large_stack(|| {
        let emacs_repo = upstream_emacs_repo();
        let load_path = crate::compat::emaxx_upstream_load_path(&emacs_repo).unwrap();
        let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
        interp.set_load_path(load_path);
        interp.set_symbol_value_key(cached_symbol!("noninteractive"), Value::T);
        interp.set_symbol_value_key(cached_symbol!("command-line-args-left"), Value::Nil);
        let _ = interp.load_target("backquote");
        let _ = interp.load_target("seq");
        load_gnu_batch_runtime(&mut interp);

        assert_eq!(
            eval_str_with(
                &mut interp,
                r#"(progn
                         (require 'align)
                         (let ((rule (assq 'c-variable-declaration align-rules-list)))
                           (with-temp-buffer
                             (c-mode)
                             (insert "main (int argc,\n      char *argv[]);\n")
                             (goto-char (point-min))
                             (re-search-forward (cdr (assq 'regexp rule)))
                             (list major-mode
                                   font-lock-mode
                                   indent-tabs-mode
                                   align-to-tab-stop
                                   (align--rule-should-run rule)
                                   (funcall (cdr (assq 'valid rule)))))))"#
            ),
            Value::list([
                Value::Symbol("c-mode".into()),
                Value::Nil,
                Value::T,
                Value::Symbol("indent-tabs-mode".into()),
                Value::T,
                Value::T,
            ])
        );
    });
}

#[test]
fn align_css_declaration_rule_matches_only_declarations() {
    run_with_large_stack(|| {
        let emacs_repo = upstream_emacs_repo();
        let load_path = crate::compat::emaxx_upstream_load_path(&emacs_repo).unwrap();
        let mut interp = Interpreter::new();
        interp.set_load_path(load_path);
        interp.set_symbol_value_key(cached_symbol!("noninteractive"), Value::T);
        interp.set_symbol_value_key(cached_symbol!("command-line-args-left"), Value::Nil);
        let _ = interp.load_target("backquote");
        let _ = interp.load_target("seq");
        load_gnu_batch_runtime(&mut interp);

        assert_eq!(
            eval_str_with(
                &mut interp,
                r#"(progn
                         (require 'align)
                         (let ((rule (assq 'css-declaration align-rules-list)))
                           (with-temp-buffer
                             (css-mode)
                             (list (align--rule-should-run rule)
                                   (string-match (cdr (assq 'regexp rule)) "  color: red;")
                                   (string-match (cdr (assq 'regexp rule)) "p.center {")))))"#
            ),
            Value::list([Value::T, Value::Integer(0), Value::Nil])
        );
    });
}

#[test]
fn align_css_declaration_search_positions_match_buffer_lines() {
    run_with_large_stack(|| {
        let emacs_repo = upstream_emacs_repo();
        let load_path = crate::compat::emaxx_upstream_load_path(&emacs_repo).unwrap();
        let mut interp = Interpreter::new();
        interp.set_load_path(load_path);
        interp.set_symbol_value_key(cached_symbol!("noninteractive"), Value::T);
        interp.set_symbol_value_key(cached_symbol!("command-line-args-left"), Value::Nil);
        let _ = interp.load_target("backquote");
        let _ = interp.load_target("seq");
        load_gnu_batch_runtime(&mut interp);

        assert_eq!(
            eval_str_with(
                &mut interp,
                r#"(progn
                         (require 'align)
                         (let ((rule (assq 'css-declaration align-rules-list)))
                           (with-temp-buffer
                             (css-mode)
                             (insert "  border: 1px solid black;\n  padding: 25px 50px 75px 100px;\n")
                             (goto-char (point-min))
                             (re-search-forward (cdr (assq 'regexp rule)))
                             (let ((first (list (match-beginning 0) (match-end 0)
                                                (match-beginning 1) (match-end 1))))
                               (re-search-forward (cdr (assq 'regexp rule)))
                               (list first
                                     (list (match-beginning 0) (match-end 0)
                                           (match-beginning 1) (match-end 1)))))))"#
            ),
            Value::list([
                Value::list([
                    Value::Integer(1),
                    Value::Integer(27),
                    Value::Integer(10),
                    Value::Integer(11),
                ]),
                Value::list([
                    Value::Integer(28),
                    Value::Integer(60),
                    Value::Integer(38),
                    Value::Integer(39),
                ]),
            ])
        );
    });
}

#[test]
fn align_region_separator_finds_brace_line_between_css_blocks() {
    run_with_large_stack(|| {
        let emacs_repo = upstream_emacs_repo();
        let load_path = crate::compat::emaxx_upstream_load_path(&emacs_repo).unwrap();
        let mut interp = Interpreter::new();
        interp.set_load_path(load_path);
        interp.set_symbol_value_key(cached_symbol!("noninteractive"), Value::T);
        interp.set_symbol_value_key(cached_symbol!("command-line-args-left"), Value::Nil);
        let _ = interp.load_target("backquote");
        let _ = interp.load_target("seq");
        load_gnu_batch_runtime(&mut interp);

        assert_eq!(
            eval_str_with(
                &mut interp,
                r#"(progn
                         (require 'align)
                         (with-temp-buffer
                           (insert "div {\n  border: 1px solid black;\n  padding: 25px 50px 75px 100px;\n  background-color: lightblue;\n}\np.center {\n  text-align: center;\n  color: red;\n}\n")
                           (align-new-section-p 86 124 align-region-separate)))"#
            ),
            Value::Integer(99)
        );
    });
}

#[test]
fn align_region_separator_accepts_marker_bounds() {
    run_with_large_stack(|| {
        let emacs_repo = upstream_emacs_repo();
        let load_path = crate::compat::emaxx_upstream_load_path(&emacs_repo).unwrap();
        let mut interp = Interpreter::new();
        interp.set_load_path(load_path);
        interp.set_symbol_value_key(cached_symbol!("noninteractive"), Value::T);
        interp.set_symbol_value_key(cached_symbol!("command-line-args-left"), Value::Nil);
        let _ = interp.load_target("backquote");
        let _ = interp.load_target("seq");
        load_gnu_batch_runtime(&mut interp);

        assert_eq!(
            eval_str_with(
                &mut interp,
                r#"(progn
                         (require 'align)
                         (with-temp-buffer
                           (insert "div {\n  border: 1px solid black;\n  padding: 25px 50px 75px 100px;\n  background-color: lightblue;\n}\np.center {\n  text-align: center;\n  color: red;\n}\n")
                           (align-new-section-p (copy-marker 86 t)
                                                (copy-marker 124 t)
                                                align-region-separate)))"#
            ),
            Value::Integer(99)
        );
    });
}

#[test]
fn align_css_resource_case_matches_output() {
    run_with_large_stack(|| {
        let emacs_repo = upstream_emacs_repo();
        let load_path = crate::compat::emaxx_upstream_load_path(&emacs_repo).unwrap();
        let mut interp = Interpreter::new();
        interp.set_load_path(load_path);
        interp.set_symbol_value_key(cached_symbol!("noninteractive"), Value::T);
        interp.set_symbol_value_key(cached_symbol!("command-line-args-left"), Value::Nil);
        let _ = interp.load_target("backquote");
        let _ = interp.load_target("seq");
        load_gnu_batch_runtime(&mut interp);

        assert_eq!(
            eval_str_with(
                &mut interp,
                r#"(progn
                         (require 'align)
                         (with-temp-buffer
                           (let ((indent-tabs-mode nil))
                             (css-mode)
                             (insert "div {\n  border: 1px solid black;\n  padding: 25px 50px 75px 100px;\n  background-color: lightblue;\n}\np.center {\n  text-align: center;\n  color: red;\n}\n")
                             (align (point-min) (point-max))
                             (buffer-string))))"#
            ),
            Value::String(SharedText::from_host_str(
                "div {\n  border:           1px solid black;\n  padding:          25px 50px 75px 100px;\n  background-color: lightblue;\n}\np.center {\n  text-align: center;\n  color:      red;\n}\n"
            ))
        );
    });
}

#[test]
fn buffer_match_data_restores_live_marker_positions() {
    assert_eq!(
        eval_str(
            r#"(with-temp-buffer
                     (insert "aa bb")
                     (goto-char (point-min))
                     (re-search-forward "aa\\( \\)bb")
                     (let ((data (match-data)))
                       (goto-char (point-min))
                       (insert "XX")
                       (set-match-data data)
                       (list (match-beginning 1) (match-end 1))))"#
        ),
        Value::list([Value::Integer(5), Value::Integer(6)])
    );
}

#[test]
fn save_match_data_restores_live_buffer_positions() {
    assert_eq!(
        eval_str(
            r#"(with-temp-buffer
                     (insert "aa bb")
                     (goto-char (point-min))
                     (re-search-forward "aa\\( \\)bb")
                     (save-match-data
                       (goto-char (point-min))
                       (insert "XX"))
                     (list (match-beginning 1) (match-end 1)))"#
        ),
        Value::list([Value::Integer(5), Value::Integer(6)])
    );
}

#[test]
fn re_search_forward_anchor_keeps_context_after_point() {
    assert_eq!(
        eval_str(
            r#"(with-temp-buffer
                     (insert "a\nb\n")
                     (goto-char 2)
                     (re-search-forward "^b")
                     (list (match-beginning 0) (match-end 0) (point)))"#
        ),
        Value::list([Value::Integer(3), Value::Integer(4), Value::Integer(4)])
    );
}

#[test]
fn allout_range_overlaps_keeps_prior_ranges_when_appending() {
    run_with_large_stack(|| {
        let emacs_repo = upstream_emacs_repo();
        let load_path = crate::compat::emaxx_upstream_load_path(&emacs_repo).unwrap();
        let mut interp = Interpreter::new();
        interp.set_load_path(load_path);
        interp.set_symbol_value_key(cached_symbol!("noninteractive"), Value::T);
        interp.set_symbol_value_key(cached_symbol!("command-line-args-left"), Value::Nil);
        let _ = interp.load_target("backquote");
        let _ = interp.load_target("seq");
        load_gnu_batch_runtime(&mut interp);

        assert_eq!(
            eval_str_with(
                &mut interp,
                r#"
                    (progn
                      (require 'allout-widgets)
                      (allout-range-overlaps 10 12 '((3 5))))
                    "#
            ),
            Value::list([
                Value::Nil,
                Value::list([
                    Value::list([Value::Integer(3), Value::Integer(5)]),
                    Value::list([Value::Integer(10), Value::Integer(12)]),
                ]),
            ])
        );
    });
}

#[test]
fn cl_letf_supports_symbol_places() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-macs",
            "(progn
                   (defvar cl-letf-temp 'outer)
                   (list
                     (cl-letf ((cl-letf-temp 'inner))
                       (setq cl-letf-temp 'changed)
                       cl-letf-temp)
                     cl-letf-temp))"
        ),
        Value::list([
            Value::Symbol("changed".into()),
            Value::Symbol("outer".into()),
        ])
    );
}

#[test]
fn cl_letf_can_mix_variable_and_function_rebinding() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-macs",
            "(progn
                   (defvar cl-letf-temp 'outer)
                   (fset 'cl-letf-temp-fn #'identity)
                   (list
                     (cl-letf (((symbol-function 'cl-letf-temp-fn) #'ignore)
                               (cl-letf-temp 'inner))
                       (list (cl-letf-temp-fn 'value) cl-letf-temp))
                     (cl-letf-temp-fn 'value)
                     cl-letf-temp))"
        ),
        Value::list([
            Value::list([Value::Nil, Value::Symbol("inner".into())]),
            Value::Symbol("value".into()),
            Value::Symbol("outer".into()),
        ])
    );
}

#[test]
fn cl_letf_can_temporarily_override_native_read_event() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-macs",
            "(cl-letf (((symbol-function 'read-event) \
                         (lambda (&rest _) ?n))) \
                 (read-event))"
        ),
        Value::Integer('n' as i64)
    );
}

#[test]
fn map_y_or_n_p_honors_a_temporarily_overridden_read_event() {
    assert_eq!(
        // GNU's map-ynp.el carries no `provide', so (require 'map-ynp)
        // signals there too; the dumped image simply has the file loaded.
        eval_str_with_upstream_batch_features(
            &["cl-macs"],
            r#"
                (let ((use-dialog-box nil)
                      (reads 0))
                  (cl-letf (((symbol-function 'read-event)
                             (lambda (&rest _)
                               (setq reads (1+ reads))
                               ?n))
                            ((symbol-function 'sit-for)
                             (lambda (&rest _)
                               (error "map-y-or-n-p retried a valid answer"))))
                    (list (map-y-or-n-p "%s? " #'ignore '(item)) reads)))
                "#
        ),
        Value::list([Value::Integer(0), Value::Integer(1)])
    );
}

#[test]
fn pcase_dolist_binds_backquoted_variables() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "pcase",
            "(let (pairs) \
                   (pcase-dolist (`(,left ,right) '((1 2) (3 4))) \
                     (push (list left right) pairs)) \
                   (nreverse pairs))"
        ),
        Value::list([
            Value::list([Value::Integer(1), Value::Integer(2)]),
            Value::list([Value::Integer(3), Value::Integer(4)]),
        ])
    );
}

#[test]
fn pcase_backquote_requires_exact_list_shape() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "pcase",
            "(list (pcase '(1 2) (`(,left ,middle ,right) 'match) (_ 'miss)) \
                       (pcase '(3 4 5 6) (`(,left ,middle ,right) 'match) (_ 'miss)))"
        ),
        Value::list([Value::Symbol("miss".into()), Value::Symbol("miss".into()),])
    );
}

#[test]
fn pcase_backquote_treats_plain_symbols_as_literals() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "pcase",
            "(list
                   (pcase '(float 141421356237 -11)
                     (`(frac ,p ,q) 'wrong)
                     (`(float ,m ,e) (list m e))
                     (_ 'miss))
                   (pcase '(frac 1 2)
                     (`(frac ,p ,q) (/ (float p) q))
                     (_ 'miss))
                   (pcase '(_ value)
                     (`(_ ,x) x)
                     (_ 'miss)))"
        ),
        Value::list([
            Value::list([Value::Integer(141421356237), Value::Integer(-11)]),
            Value::float(0.5),
            Value::Symbol("value".into()),
        ])
    );
}

#[test]
fn pcase_backquote_treats_t_and_nil_as_literals() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "pcase",
            "(list
                   (pcase '(binder read nil t nil)
                     (`(,binder ,_ t t ,_) 'wrong)
                     (_ 'other))
                   (pcase '(binder nil nil t nil)
                     (`(,binder nil ,_ ,_ nil) 'unused)
                     (_ 'other)))"
        ),
        Value::list([
            Value::Symbol("other".into()),
            Value::Symbol("unused".into()),
        ])
    );
}

#[test]
fn pcase_backquote_comma_matches_nested_patterns() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "pcase",
            "(pcase '(let ((f 1)) body)
               (`(,(and letsym (or 'let* 'let)) ,binders . ,body)
                (list letsym binders body))
               (_ 'miss))"
        ),
        Value::list([
            Value::Symbol("let".into()),
            Value::list([Value::list([Value::Symbol("f".into()), Value::Integer(1)])]),
            Value::list([Value::Symbol("body".into())]),
        ])
    );
}

#[test]
fn pcase_let_lenient_backquoted_lists_bind_missing_nil_and_ignore_extra() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "pcase",
            "(list (pcase-let ((`(,a ,b ,c) '(1 2))) (list a b c)) \
                       (pcase-let ((`(,a ,b) '(1 2 3))) (list a b)) \
                       (pcase-let ((`(,a ,b) nil)) (list a b)))"
        ),
        Value::list([
            Value::list([Value::Integer(1), Value::Integer(2), Value::Nil]),
            Value::list([Value::Integer(1), Value::Integer(2)]),
            Value::list([Value::Nil, Value::Nil]),
        ])
    );
}

#[test]
fn pcase_let_matches_cl_struct_slot_patterns() {
    assert_eq!(
        eval_str_with_upstream_batch_features(
            &["cl-macs", "pcase"],
            r#"
                (progn
                  (cl-defstruct sample-pcase-state stack ppss ppss-point)
                  (pcase-let* (((cl-struct sample-pcase-state
                                            (stack indent-stack)
                                            ppss ppss-point)
                                 (make-sample-pcase-state
                                  :stack '(cached)
                                  :ppss '(0 nil)
                                  :ppss-point 7)))
                    (list indent-stack ppss ppss-point)))
                "#
        ),
        Value::list([
            Value::list([Value::Symbol("cached".into())]),
            Value::list([Value::Integer(0), Value::Nil]),
            Value::Integer(7),
        ])
    );
}

#[test]
fn bool_vector_literals_eval_to_runtime_values() {
    assert_eq!(
        eval_str(
            r#"(let ((vec #&8"\1"))
                         (list (bool-vector-count-population vec)
                               (aref vec 0)
                               (aref vec 7)))"#
        ),
        Value::list([Value::Integer(1), Value::T, Value::Nil])
    );
}

#[test]
fn pcase_matches_quoted_symbols_and_wildcards() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "pcase",
            "(list (pcase 'gnu/linux ('gnu/linux 1) (_ 2)) \
                       (pcase 'other ('gnu/linux 1) (_ 2)))"
        ),
        Value::list([Value::Integer(1), Value::Integer(2)])
    );
}

#[test]
fn pcase_matches_keyword_symbols_as_constants() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "pcase",
            "(list
                   (pcase :captured+mutated
                     (:captured+mutated 'hit)
                     (_ 'miss))
                   (pcase nil
                     (:captured+mutated 'wrong)
                     (_ 'other)))"
        ),
        Value::list([Value::Symbol("hit".into()), Value::Symbol("other".into()),])
    );
}

#[test]
fn pcase_matches_or_patterns() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "pcase",
            "(list (pcase 3 ((or 1 3 5) 'odd) (_ 'other)) \
                       (pcase 2 ((or 1 3 5) 'odd) (_ 'other)))"
        ),
        Value::list([Value::Symbol("odd".into()), Value::Symbol("other".into())])
    );
}

#[test]
fn pcase_matches_predicate_patterns() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "pcase",
            "(list
                   (pcase 'list ((pred symbolp) 'symbol) (_ 'other))
                   (pcase '(1 2) ((pred listp) 'list) (_ 'other))
                   (pcase 3 ((pred (not symbolp)) 'number) (_ 'other)))"
        ),
        Value::list([
            Value::Symbol("symbol".into()),
            Value::Symbol("list".into()),
            Value::Symbol("number".into()),
        ])
    );
}

#[test]
fn cl_struct_predicate_is_available_to_pcase_patterns() {
    assert_eq!(
        eval_str_with_upstream_batch_features(
            &["cl-macs", "pcase"],
            r#"(progn
                 (cl-defstruct sample-pcase-struct value)
                 (let ((object (make-sample-pcase-struct :value 7)))
                   (list (cl-struct-p object)
                         (cl-struct-p '(sample-pcase-struct 7))
                         (pcase object
                           ((pred cl-struct-p) 'struct)
                           (_ 'other)))))"#
        ),
        Value::list([Value::T, Value::Nil, Value::symbol("struct")])
    );
}

#[test]
fn string_comparison_uses_visible_names_of_uninterned_symbols() {
    assert_eq!(
        eval_str(
            r#"(let ((symbol (make-symbol "same")))
                 (list (eq 'same symbol)
                       (string= 'same symbol)
                       (string< 'same symbol)
                       (string< symbol 'same)))"#
        ),
        Value::list([Value::Nil, Value::T, Value::Nil, Value::Nil])
    );
}

#[test]
fn raw_byte_characters_build_multibyte_strings_across_character_apis() {
    assert_eq!(
        eval_str(
            r#"(let ((formatted (format "?%c" #x3fffff))
                     (built (string #x3fffff))
                     (single (char-to-string #x3fffff)))
                 (and (multibyte-string-p formatted)
                      (multibyte-string-p built)
                      (multibyte-string-p single)
                      (equal formatted (string-to-multibyte "?\xff"))
                      (equal (append formatted nil) '(63 #x3fffff))
                      (equal (append built nil) '(#x3fffff))
                      (equal built single)))"#,
        ),
        Value::T
    );
}

#[test]
fn raw_byte_regexp_ranges_and_buffer_accessors_share_one_character_view() {
    assert_eq!(
        eval_str(
            r#"(list
                 (with-temp-buffer
                   (set-buffer-multibyte nil)
                   (insert #x90 #x91 #x92)
                   (goto-char (point-min))
                   (let ((after (char-after))
                         (following (following-char))
                         seen)
                     (while (re-search-forward "[\200-\377]" nil t)
                       (push (multibyte-char-to-unibyte (char-before)) seen))
                     (list after following (char-before) (preceding-char)
                           (nreverse seen))))
                 (with-temp-buffer
                   (insert (unibyte-char-to-multibyte #x90)
                           (unibyte-char-to-multibyte #x91)
                           (unibyte-char-to-multibyte #x92))
                   (goto-char (point-min))
                   (let ((after (char-after))
                         (following (following-char))
                         seen)
                     (while (re-search-forward "[\200-\377]" nil t)
                       (push (multibyte-char-to-unibyte (char-before)) seen))
                     (list after following (char-before) (preceding-char)
                           (nreverse seen)))))"#
        ),
        Value::list([
            Value::list([
                Value::Integer(0x90),
                Value::Integer(0x90),
                Value::Integer(0x92),
                Value::Integer(0x92),
                Value::list([
                    Value::Integer(0x90),
                    Value::Integer(0x91),
                    Value::Integer(0x92),
                ]),
            ]),
            Value::list([
                Value::Integer(0x3fff90),
                Value::Integer(0x3fff90),
                Value::Integer(0x3fff92),
                Value::Integer(0x3fff92),
                Value::list([
                    Value::Integer(0x90),
                    Value::Integer(0x91),
                    Value::Integer(0x92),
                ]),
            ]),
        ])
    );
}

#[test]
fn print_quoted_does_not_consume_an_elided_print_level() {
    assert_eq!(
        eval_str(
            "(let ((print-level 1)
                   (print-quoted t))
               (prin1-to-string ''(a (b))))"
        ),
        Value::String(SharedText::from_host_str("'(a ...)"))
    );
}

#[test]
fn pcase_predicate_patterns_append_value_to_function_forms() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "pcase",
            "(let ((target (quote (a b))))
               (list
                (pcase (quote (a b)) ((pred (equal target)) (quote hit)) (_ (quote miss)))
                (pcase (quote (a c)) ((pred (equal target)) (quote wrong)) (_ (quote other)))))"
        ),
        Value::list([Value::Symbol("hit".into()), Value::Symbol("other".into())])
    );
}

#[test]
fn pcase_defmacro_registers_a_macroexpander_property() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "pcase",
            "(progn
                   (pcase-defmacro sample (pattern) pattern)
                   (list (get 'sample 'pcase-macroexpander)
                         (fboundp 'sample--pcase-macroexpander)))"
        ),
        Value::list([
            Value::Symbol("sample--pcase-macroexpander".into()),
            Value::T
        ])
    );
}

#[test]
fn pcase_dolist_lenient_backquoted_lists_bind_missing_nil_and_ignore_extra() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "pcase",
            "(let (pairs) \
                   (pcase-dolist (`(,left ,middle ,right) \
                                  '((1 2) (3 4 5) (6 7 8 9))) \
                     (push (list left middle right) pairs)) \
                   (nreverse pairs))"
        ),
        Value::list([
            Value::list([Value::Integer(1), Value::Integer(2), Value::Nil]),
            Value::list([Value::Integer(3), Value::Integer(4), Value::Integer(5)]),
            Value::list([Value::Integer(6), Value::Integer(7), Value::Integer(8)]),
        ])
    );
}

#[test]
fn pcase_and_let_patterns_evaluate_expressions_with_bindings() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "pcase",
            "(let ((f (lambda (x) \
                            (pcase 'dummy \
                              ((and (let var x) (guard var)) 'left) \
                              ((and (let var (not x)) (guard var)) 'right))))) \
                   (list (funcall f t) (funcall f nil)))"
        ),
        Value::list([Value::Symbol("left".into()), Value::Symbol("right".into())])
    );
}

#[test]
fn pcase_dolist_matches_or_and_let_nil_patterns() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "pcase",
            "(let (pairs) \
                   (pcase-dolist ((or `(,min . ,max) (and min (let max nil))) \
                                  '(\"0.9\" (\"1.0\" . \"2.0\"))) \
                     (push (list min max) pairs)) \
                   (nreverse pairs))"
        ),
        Value::list([
            Value::list([Value::String(SharedText::from_host_str("0.9")), Value::Nil]),
            Value::list([
                Value::String(SharedText::from_host_str("1.0")),
                Value::String(SharedText::from_host_str("2.0")),
            ]),
        ])
    );
}

#[test]
fn version_lte_rejects_invalid_version_strings() {
    assert_eq!(
        eval_str(
            // Pin the locale-derived quoting flag: a nil `text-quoting-style'
            // means grave outside a UTF-8 locale, so the curved quotes below
            // would otherwise depend on the ambient LANG.
            r#"(let ((internal--text-quoting-flag t))
                 (condition-case err
                     (version<= "foo" "1.0")
                   (error err)))"#,
        ),
        Value::list([
            Value::symbol("error"),
            Value::string("Invalid version syntax: ‘foo’ (must start with a number)"),
        ])
    );
}

#[test]
fn version_lte_honors_prerelease_qualifiers() {
    assert_eq!(eval_str("(version<= \"1.0pre1\" \"1.0\")"), Value::T);
    assert_eq!(eval_str("(version<= \"1.0\" \"1.0pre1\")"), Value::Nil);
    assert_eq!(eval_str("(version<= \"1.0.1alpha\" \"1.0.1\")"), Value::T);
    assert_eq!(eval_str("(version<= \"1.0\" \"1.0.0\")"), Value::T);
}

#[test]
fn version_to_list_exposes_parsed_version_components() {
    assert_eq!(
        eval_str("(version-to-list \"2.7.3.30.2\")"),
        Value::list([
            Value::Integer(2),
            Value::Integer(7),
            Value::Integer(3),
            Value::Integer(30),
            Value::Integer(2),
        ])
    );
    assert_eq!(
        eval_str("(version-to-list \"1.0pre2\")"),
        Value::list([
            Value::Integer(1),
            Value::Integer(0),
            Value::Integer(-1),
            Value::Integer(2),
        ])
    );
}

#[test]
fn lexical_symbol_variables_do_not_shadow_function_namespace() {
    assert_eq!(
        eval_str("(let ((append 'append) (car 'cdr)) (list (append '(1) '(2)) (car '(3 . 4))))"),
        Value::list([
            Value::list([Value::Integer(1), Value::Integer(2)]),
            Value::Integer(3),
        ])
    );
}

#[test]
fn replace_match_updates_match_data_for_subexpressions() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "pcase",
            r#"
                (with-temp-buffer
                  (let (mismatch)
                    (pcase-dolist (`(,pre ,post) '(("" "")
                                                   ("a" "")
                                                   ("" "b")
                                                   ("a" "b")))
                      (unless mismatch
                        (erase-buffer)
                        (insert "hello ")
                        (save-excursion (insert pre post " world"))
                        (looking-at
                         (concat "\\(\\)" pre "\\(\\)\\(\\(\\)\\)\\(\\)" post "\\(\\)"))
                        (let* ((beg0 (match-beginning 0))
                               (beg4 (+ beg0 (length pre)))
                               (end4 (+ beg4 (length "BOO")))
                               (end0 (+ end4 (length post))))
                          (replace-match "BOO" t t nil 4)
                          (unless (and (equal (match-beginning 0) beg0)
                                       (equal (match-end 0) end0))
                            (setq mismatch
                                  (list pre post
                                        (match-beginning 0)
                                        (match-end 0)
                                        beg0
                                        end0))))))
                    mismatch))"#,
        ),
        Value::Nil
    );
}

#[test]
fn save_excursion_restores_current_buffer_after_switching() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "window",
            r#"
                (let ((origin (current-buffer)))
                  (save-excursion
                    (switch-to-buffer " *save-excursion-other*"))
                  (eq (current-buffer) origin))
                "#
        ),
        Value::T
    );
}

#[test]
fn current_buffer_scopes_never_restore_by_displaying_a_buffer() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "window",
            r#"
                (let* ((origin (current-buffer))
                       (other (get-buffer-create " *current-buffer-scope-other*"))
                       (window (selected-window))
                       (inside
                        (with-current-buffer other
                          (list (eq (current-buffer) other)
                                (eq (window-buffer window) origin))))
                       after-save-current
                       after-save-excursion
                       after-error)
                  (save-current-buffer
                    (switch-to-buffer other))
                  (setq after-save-current
                        (list (eq (current-buffer) origin)
                              (eq (window-buffer window) other)))
                  (switch-to-buffer origin)
                  (save-excursion
                    (switch-to-buffer other))
                  (setq after-save-excursion
                        (list (eq (current-buffer) origin)
                              (eq (window-buffer window) other)))
                  (switch-to-buffer origin)
                  (condition-case nil
                      (save-current-buffer
                        (switch-to-buffer other)
                        (error "boom"))
                    (error nil))
                  (setq after-error
                        (list (eq (current-buffer) origin)
                              (eq (window-buffer window) other)))
                  (list inside after-save-current after-save-excursion after-error))
                "#
        ),
        Value::list([
            Value::list([Value::T, Value::T]),
            Value::list([Value::T, Value::T]),
            Value::list([Value::T, Value::T]),
            Value::list([Value::T, Value::T]),
        ])
    );
}

#[test]
fn save_restriction_restores_the_original_buffer_restriction() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "window",
            r#"
                (with-temp-buffer
                  (insert "abcdef")
                  (narrow-to-region 2 5)
                  (let ((origin (current-buffer)))
                    (save-restriction
                      (switch-to-buffer " *save-restriction-other*"))
                    (with-current-buffer origin
                      (list (point-min) (point-max)))))
                "#
        ),
        Value::list([Value::Integer(2), Value::Integer(5)])
    );
}

#[test]
fn string_match_supports_explicitly_numbered_groups() {
    assert_string_value(
        eval_str(
            r#"
                (progn
                  (string-match
                   "\\$\\(?:\\(?1:[[:alnum:]_]+\\)\\|{\\(?1:[^{}]+\\)}\\|\\$\\)"
                   "${HOME}")
                  (match-string 1 "${HOME}"))"#,
        ),
        "HOME",
    );
}

#[test]
fn save_window_excursion_restores_current_buffer() {
    assert_eq!(
        eval_str(
            r#"
                (let ((original (current-buffer))
                      (other (get-buffer-create "*save-window-excursion*")))
                  (save-window-excursion
                    (set-buffer other)
                    (current-buffer))
                  (eq (current-buffer) original))
                "#
        ),
        Value::T
    );
}

#[test]
fn save_window_excursion_restores_window_start() {
    assert_eq!(
        eval_str(
            r#"
                (let ((window (selected-window))
                      (original (current-buffer)))
                  (insert "a\nb\nc\nd\n")
                  (set-window-start window 3)
                  (save-window-excursion
                    (set-window-start window 5)
                    (set-buffer (get-buffer-create "*save-window-excursion*")))
                  (list (window-start window)
                        (eq (current-buffer) original)))
                "#
        ),
        Value::list([Value::Integer(3), Value::T])
    );
}

#[test]
fn save_window_excursion_restores_the_window_tree() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "window",
            r#"
                (let ((original (selected-window)) during)
                  (save-window-excursion
                    (select-window (split-window original -12))
                    (setq during (length (window-list))))
                  (list during
                        (eq (selected-window) original)
                        (eq (frame-root-window) original)
                        (length (window-list))))
                "#
        ),
        Value::list([Value::Integer(2), Value::T, Value::T, Value::Integer(1),])
    );
}

#[test]
fn preloaded_window_contract_restores_context_and_defines_resize_mode() {
    assert_eq!(
        eval_str_with_upstream_batch(
            r#"
                (let ((original-buffer (current-buffer))
                      (original-window (selected-window))
                      (other (get-buffer-create "*save-selected-window*")))
                  (list
                   (macrop 'save-selected-window)
                   (boundp 'temp-buffer-resize-mode)
                   temp-buffer-resize-mode
                   (save-selected-window
                     (set-buffer other)
                     'body-value)
                   (eq (current-buffer) original-buffer)
                   (eq (selected-window) original-window)))
                "#
        ),
        Value::list([
            Value::T,
            Value::T,
            Value::Nil,
            Value::symbol("body-value"),
            Value::T,
            Value::T,
        ])
    );
}

#[test]
fn save_selected_window_does_not_rewind_the_selected_windows_live_point() {
    assert_eq!(
        eval_str_with_upstream_batch(
            r#"
                (with-temp-buffer
                  (set-window-buffer nil (current-buffer))
                  (insert "abc")
                  (goto-char 3)
                  (save-selected-window
                    (save-excursion (goto-char 1)))
                  (point))
                "#
        ),
        Value::Integer(3)
    );
}

#[test]
fn same_buffer_window_refresh_applies_its_tty_margin_widths() {
    assert_eq!(
        eval_str_with_upstream_batch(
            r#"
                (with-temp-buffer
                  (setq-local left-margin-width 2
                              right-margin-width 3)
                  (set-window-buffer nil (current-buffer))
                  (list (window-margins) (window-body-width)))
                "#
        ),
        Value::list([
            Value::cons(Value::Integer(2), Value::Integer(3)),
            Value::Integer(75),
        ])
    );
}

#[test]
fn windows_preserve_independent_points_across_selection() {
    assert_eq!(
        eval_str_with_upstream_batch(
            r#"
                (let* ((original-window (selected-window))
                       (buffer (temp-buffer-window-setup "*window-point*"))
                       (window
                        (with-current-buffer buffer
                          (insert "abcdef")
                          (temp-buffer-window-show buffer))))
                  (list
                   (with-current-buffer buffer (point))
                   (window-point window)
                   (progn (select-window window) (point))
                   (progn (goto-char 4)
                          (select-window original-window)
                          (select-window window)
                          (point))))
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
fn deleting_the_selected_window_restores_the_replacement_windows_point() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "window",
            r#"
                (let* ((origin-window (selected-window))
                       (origin-buffer
                        (get-buffer-create "*delete-selected-origin*"))
                       (popup-buffer
                        (get-buffer-create "*delete-selected-popup*")))
                  (switch-to-buffer origin-buffer)
                  (erase-buffer)
                  (insert "abcdef")
                  (goto-char 5)
                  (let ((popup
                         (split-window origin-window -12)))
                    (set-window-buffer popup popup-buffer)
                    (select-window popup)
                    (delete-window popup)
                    (list (eq (selected-window) origin-window)
                          (eq (current-buffer) origin-buffer)
                          (point))))
                "#,
        ),
        Value::list([Value::T, Value::T, Value::Integer(5)])
    );
}

#[test]
fn changing_current_buffer_saves_the_selected_windows_point() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "window",
            r#"
                (let ((origin (get-buffer-create "*current-origin*"))
                      (other (get-buffer-create "*current-other*"))
                      (window (selected-window)))
                  (switch-to-buffer origin)
                  (erase-buffer)
                  (insert "abcdef")
                  (goto-char 5)
                  (set-buffer other)
                  (list (window-point window)
                        (with-current-buffer origin (point))))
                "#,
        ),
        Value::list([Value::Integer(5), Value::Integer(5)])
    );
}

#[test]
fn reselecting_a_window_showing_the_target_preserves_its_start() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "window",
            r#"
                (let ((origin (get-buffer-create "*reselect-origin*"))
                      (other (get-buffer-create "*reselect-other*"))
                      (window (selected-window)))
                  (switch-to-buffer origin)
                  (erase-buffer)
                  (insert "a\nb\nc\nd\n")
                  (goto-char 7)
                  (set-window-start window 3)
                  (set-buffer other)
                  (select-window window)
                  (list (eq (current-buffer) origin)
                        (point)
                        (window-start)))
                "#,
        ),
        Value::list([Value::T, Value::Integer(7), Value::Integer(3),])
    );
}

#[test]
fn marked_files_popup_preserves_the_origin_window_point_and_start() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "dired",
            r#"
                (let ((buffer (get-buffer-create "*marked-popup-origin*")))
                  (switch-to-buffer buffer)
                  (erase-buffer)
                  (dotimes (index 100)
                    (insert (format "line-%03d\n" index)))
                  (goto-char 401)
                  (set-window-start nil 199)
                  (dired-mark-pop-up
                   nil 'copy '("alpha" "beta")
                   (lambda () (list (point) (window-start))))
                  (list (point) (window-start) (window-point)))
                "#,
        ),
        Value::list([
            Value::Integer(401),
            Value::Integer(199),
            Value::Integer(401),
        ])
    );
}

#[test]
fn keyboard_macro_normalizes_shift_tab_and_selected_window_context() {
    assert_eq!(
        eval_str_with_upstream_batch(
            r#"
                (let* ((map (make-sparse-keymap))
                       (origin (selected-window))
                       (other-window
                        (split-window origin -12))
                       (other-buffer (get-buffer-create "*command-window*"))
                       shifted-tab-ran)
                  (set-window-buffer other-window other-buffer)
                  (define-key map [backtab]
                    (lambda ()
                      (interactive)
                      (setq shifted-tab-ran t)))
                  (use-local-map map)
                  (execute-kbd-macro (kbd "S-<tab>"))
                  (define-key map "x"
                    (lambda ()
                      (interactive)
                      (select-window other-window)
                      (save-current-buffer (set-buffer (window-buffer origin)))))
                  (execute-kbd-macro "x")
                  (list shifted-tab-ran
                        (eq (current-buffer)
                            (window-buffer (selected-window)))))
                "#
        ),
        Value::list([Value::T, Value::T])
    );
}

#[test]
fn window_configuration_equality_ignores_view_position_but_compares_layout() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "window",
            // GNU 30.2 --batch answers each step alike, the batch frame's
            // root moving to top_line 1 (below its menu bar line) at the
            // first window-resize-apply-total, so the configuration after
            // a split and delete differs from the one before.
            r#"(let (r (cur #'current-window-configuration))
                 (insert "one\ntwo\nthree\n")
                 (let ((before (funcall cur)))
                   (goto-char (point-max))
                   (set-window-start (selected-window) 5)
                   (set-window-hscroll (selected-window) 3)
                   (set-window-dedicated-p nil t)
                   (set-window-parameter nil 'foo 1)
                   (push (window-configuration-equal-p before (funcall cur)) r)
                   (set-window-dedicated-p nil nil)
                   (set-buffer (get-buffer-create "zz"))
                   (push (window-configuration-equal-p before (funcall cur)) r)
                   (set-buffer (window-buffer))
                   (set-window-display-table nil (make-display-table))
                   (push (window-configuration-equal-p before (funcall cur)) r)
                   (set-window-display-table nil nil)
                   (push (window-configuration-equal-p before (funcall cur)) r)
                   (split-window)
                   (let ((split (funcall cur)))
                     (push (window-configuration-equal-p before split) r)
                     (delete-window (next-window))
                     (push (window-configuration-equal-p before (funcall cur)) r)
                     (split-window)
                     (push (window-configuration-equal-p split (funcall cur)) r)
                     (other-window 1)
                     (push (window-configuration-equal-p split (funcall cur)) r)
                     (other-window 1)
                     (set-window-buffer (next-window) (get-buffer-create "zz"))
                     (push (window-configuration-equal-p split (funcall cur)) r)
                     (set-window-buffer (next-window) (window-buffer))
                     (push (window-configuration-equal-p split (funcall cur)) r)
                     (delete-window (next-window))
                     (split-window nil nil t)
                     (push (window-configuration-equal-p split (funcall cur)) r)
                     (delete-window (next-window))
                     (split-window nil 5)
                     (push (window-configuration-equal-p split (funcall cur)) r)
                     (delete-window (next-window))
                     (switch-to-buffer (get-buffer-create "*other-layout*"))
                     (push (window-configuration-equal-p before (funcall cur)) r)))
                 (nreverse r))"#
        ),
        Value::list([
            Value::T,
            Value::Nil,
            Value::Nil,
            Value::T,
            Value::Nil,
            Value::Nil,
            Value::T,
            Value::Nil,
            Value::Nil,
            Value::T,
            Value::Nil,
            Value::Nil,
            Value::Nil,
        ])
    );
}

#[test]
fn vertical_motion_moves_by_lines_and_reports_actual_motion() {
    assert_eq!(
        eval_str(
            r#"
                (progn
                  (insert "a\nb\nc\n")
                  (goto-char (point-min))
                  (list (vertical-motion 2)
                        (line-number-at-pos)
                        (vertical-motion 5)
                        (line-number-at-pos)
                        (vertical-motion -1)
                        (line-number-at-pos)))
                "#
        ),
        Value::list([
            Value::Integer(2),
            Value::Integer(3),
            Value::Integer(1),
            Value::Integer(4),
            Value::Integer(-1),
            Value::Integer(3),
        ])
    );
}

#[test]
fn pos_visible_in_window_p_is_nil_on_the_initial_frame() {
    // pos_visible_p sees nothing on the initial frame (FRAME_INITIAL_P),
    // the only one a headless session has, `noninteractive' or not; the
    // terminal display's answers are compared with GNU's in cli_parity.
    assert_eq!(
        eval_str(
            r#"
                (progn
                  (setq noninteractive nil)
                  (insert "a\nb\nc\n")
                  (set-window-start (selected-window) 3)
                  (list (pos-visible-in-window-p 1)
                        (pos-visible-in-window-p 3)
                        (pos-visible-in-window-p (point-max) (selected-window) t)))
                "#
        ),
        Value::list([Value::Nil, Value::Nil, Value::Nil])
    );
}

#[test]
fn pos_visible_in_window_p_uses_the_queried_split_window_height() {
    assert_eq!(
        eval_str(
            r#"
                (let* ((other-buffer (get-buffer-create "*visibility-other*"))
                       (other-window
                        (progn
                          (set-window-new-pixel (selected-window) 12)
                          (split-window-internal (selected-window) 12 nil 0.5))))
                  (with-current-buffer other-buffer
                    (dotimes (_ 20) (insert "line\n")))
                  (set-window-buffer other-window other-buffer)
                  (with-current-buffer other-buffer
                    (list (< (window-body-height other-window) 20)
                          (pos-visible-in-window-p
                           (point-max) other-window t))))
                "#
        ),
        Value::list([Value::T, Value::Nil])
    );
}

#[test]
fn pos_visible_in_window_p_is_nil_when_noninteractive() {
    assert_eq!(
        eval_str(
            r#"
                (progn
                  (setq noninteractive t)
                  (insert "line\n")
                  (pos-visible-in-window-p 1))
                "#
        ),
        Value::Nil
    );
}

#[test]
fn display_buffer_preserves_current_and_selected_window_like_headless_gnu() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "window",
            r#"
                (let ((original (current-buffer))
                      (other (get-buffer-create "*display-buffer-target*")))
                  (with-current-buffer other
                    (erase-buffer)
                    (insert "a\nb\nc\n"))
                  (display-buffer other)
                  (set-window-start (selected-window) 3)
                  (list (eq (current-buffer) original)
                        (eq (window-buffer (selected-window)) other)
                        (= (window-start (selected-window)) 3)
                        (= (window-end (selected-window))
                           (with-current-buffer other (point-max)))))"#
        ),
        // The selected window still shows the harness's *scratch* (its
        // initial message, so position 3 exists): GNU 30.2 --batch with
        // that text gives (t nil t nil).
        Value::list([Value::T, Value::Nil, Value::T, Value::Nil])
    );
}

#[test]
fn switch_to_buffer_displays_a_target_that_is_already_current() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "window",
            r#"
                (let ((visible (current-buffer))
                      (hidden (get-buffer-create " *set-buffer-hidden*"))
                      (window (selected-window)))
                  (set-buffer hidden)
                  (let ((before (and (eq (current-buffer) hidden)
                                     (eq (window-buffer window) visible))))
                    (switch-to-buffer hidden)
                    (list before
                          (eq (current-buffer) hidden)
                          (eq (window-buffer window) hidden))))
                "#
        ),
        Value::list([Value::T, Value::T, Value::T])
    );
}

#[test]
fn display_buffer_respects_inhibit_same_window_action() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "window",
            r#"
                (let ((original (current-buffer))
                      (other (get-buffer-create "*display-buffer-no-same-window*")))
                  (list (windowp
                         (display-buffer
                          other '(nil (inhibit-same-window . t))))
                        (eq (window-buffer (selected-window)) original)))"#
        ),
        Value::list([Value::T, Value::T])
    );
}

#[test]
fn display_buffer_alist_matches_modes_and_merges_actions() {
    assert_eq!(
        eval_str_with_upstream_batch_features(
            &["window", "cl-macs"],
            r#"(eval
                '(let ((target (get-buffer-create " display-alist-target")) calls)
                 (with-current-buffer target (setq major-mode 'erc-mode))
                 (cl-letf (((symbol-function 'match-target)
                            (lambda (_buffer action)
                              (push (list 'matched
                                          (alist-get 'bar (cdr action)))
                                    calls)
                              t))
                           ((symbol-function 'show-target)
                            (lambda (_buffer action)
                              (push (list 'shown
                                          (alist-get 'foo action)
                                          (alist-get 'bar action))
                                    calls)
                              (selected-window))))
                   (let ((display-buffer-alist
                          '(((and (major-mode . erc-mode) match-target)
                             show-target (foo . 42)))))
                     (display-buffer target '(nil (bar . 7)))))
                 (nreverse calls))
                t)"#
        ),
        Value::list([
            Value::list([Value::Symbol("matched".into()), Value::Integer(7)]),
            Value::list([
                Value::Symbol("shown".into()),
                Value::Integer(42),
                Value::Integer(7),
            ]),
        ])
    );
}

#[test]
fn preloaded_display_buffer_actions_remain_dynamic_across_function_calls() {
    assert_eq!(
        eval_str_with_upstream_batch_features(
            &["window", "cl-macs"],
            r#"(eval
                '(defun sample-display-buffer-from-separate-function (buffer)
                   (display-buffer buffer))
                t)
               (eval
                '(let ((target (get-buffer-create " display-dynamic-target")) calls)
                     (with-current-buffer target (setq major-mode 'erc-mode))
                     (cl-letf (((symbol-function 'sample-display-predicate)
                                (lambda (buffer action)
                                  (push (list 'matched buffer
                                              (alist-get 'bar (cdr action)))
                                        calls)))
                               ((symbol-function 'sample-display-action)
                                (lambda (buffer action)
                                  (push (list 'shown buffer
                                              (alist-get 'foo action))
                                        calls)
                                  (selected-window))))
                       (let ((display-buffer-alist
                              '(((and (major-mode . erc-mode)
                                      sample-display-predicate)
                                 sample-display-action (foo . 42)))))
                         (sample-display-buffer-from-separate-function target)))
                     (list (special-variable-p 'display-buffer-alist)
                           (mapcar #'car (nreverse calls))))
                t)"#
        ),
        Value::list([
            Value::T,
            Value::list([
                Value::Symbol("matched".into()),
                Value::Symbol("shown".into()),
            ]),
        ])
    );
}

#[test]
fn quit_window_buries_current_buffer_without_killing_it() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "window",
            r#"
                (let ((target (get-buffer-create "*quit-window-target*")))
                  (switch-to-buffer target)
                  (quit-window)
                  (list (not (eq (current-buffer) target))
                        (buffer-live-p target)))"#
        ),
        Value::list([Value::T, Value::T])
    );
}

#[test]
fn quit_window_returns_to_previous_pop_to_buffer_target() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "window",
            r#"
                (let ((origin (get-buffer-create "*quit-origin*"))
                      (first (get-buffer-create "*quit-first*"))
                      (second (get-buffer-create "*quit-second*")))
                  (switch-to-buffer origin)
                  (pop-to-buffer first)
                  (pop-to-buffer second)
                  (quit-window)
                  (list (eq (current-buffer) first)
                        (eq (window-buffer (selected-window)) first)
                        (buffer-live-p second)))"#
        ),
        Value::list([Value::T, Value::T, Value::T])
    );
}

#[test]
fn quit_window_does_not_reselect_buffer_that_quit_to_restored_buffer() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "window",
            r#"
                (let ((todo (get-buffer-create "*quit-todo*"))
                      (dir (get-buffer-create "*quit-dir*")))
                  (switch-to-buffer dir)
                  (switch-to-buffer todo)
                  (quit-window)
                  (let ((first-quit-buffer (current-buffer)))
                    (quit-window)
                    (list (eq first-quit-buffer dir)
                          (not (eq (current-buffer) todo))
                          (buffer-live-p todo)
                          (buffer-live-p dir))))"#
        ),
        Value::list([Value::T, Value::T, Value::T, Value::T])
    );
}

#[test]
fn bare_bootstrap_only_binds_the_c_owned_region_extension_variable() {
    assert_eq!(
        eval_str(
            r#"
                (list (boundp 'region-extract-function)
                      region-extract-function
                      (boundp 'region-insert-function)
                      (boundp 'redisplay-highlight-region-function)
                      (boundp 'redisplay-unhighlight-region-function))"#
        ),
        Value::list([Value::T, Value::Nil, Value::Nil, Value::Nil, Value::Nil])
    );
}

#[test]
fn kmacro_frontier_region_extractor_copies_deletes_and_rejects_an_unset_mark() {
    assert_eq!(
        eval_str_with_upstream_batch(
            r#"(list
                 (condition-case err
                     (funcall region-extract-function 'bounds)
                   (error err))
                 (with-temp-buffer
                   (insert "abcd")
                   (goto-char 2)
                   (set-marker (mark-marker) 4 (current-buffer))
                   (setq mark-active t)
                   (list (funcall region-extract-function 'bounds)
                         (funcall region-extract-function nil)))
                 (with-temp-buffer
                   (insert "abcd")
                   (goto-char 2)
                   (set-marker (mark-marker) 4 (current-buffer))
                   (setq mark-active t)
                   (list (funcall region-extract-function 'delete-only)
                         (buffer-string))))"#
        ),
        Value::list([
            Value::list([
                Value::Symbol("error".into()),
                Value::String(SharedText::from_host_str(
                    "The mark is not set now, so there is no region"
                )),
            ]),
            Value::list([
                Value::list([Value::cons(Value::Integer(2), Value::Integer(4))]),
                Value::String(SharedText::from_host_str("bc")),
            ]),
            Value::list([Value::Nil, Value::String(SharedText::from_host_str("ad"))]),
        ])
    );
}

#[test]
fn built_in_prefix_keymaps_are_full_keymaps() {
    assert_eq!(
        eval_str(
            r#"
                (list (char-table-p (nth 1 esc-map))
                      (char-table-p (nth 1 ctl-x-map))
                      (char-table-p (nth 1 global-map)))"#
        ),
        Value::list([Value::T, Value::T, Value::T])
    );
}

#[test]
fn meta_prefix_char_defaults_to_escape() {
    assert_eq!(eval_str("meta-prefix-char"), Value::Integer(27));
}

#[test]
fn push_resolves_progn_place_once() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "gv",
            "(let ((events nil) (cell '(1)))
                   (push 0 (progn (push 'seen events) cell))
                   events)"
        ),
        Value::list([Value::Symbol("seen".into())])
    );
}

#[test]
fn seq_mapcat_flattens_sequence_results() {
    run_large_stack_test(assert_seq_mapcat_flattens_sequence_results);
}

fn assert_seq_mapcat_flattens_sequence_results() {
    assert_eq!(
        eval_str_with_upstream_batch("(progn (require 'seq) (seq-mapcat 'list '(1 2 3)))"),
        Value::list([Value::Integer(1), Value::Integer(2), Value::Integer(3),])
    );
}

#[test]
fn rx_define_registers_custom_atoms_for_rx() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "rx",
            "(progn (rx-define sample-rx \"ab\") (rx sample-rx))",
        ),
        Value::String(SharedText::from_host_str("ab"))
    );
}

#[test]
fn rx_repeat_supports_exact_repetition() {
    assert_eq!(
        eval_str_with_upstream_batch_feature("rx", "(rx (repeat 3 \"ab\"))"),
        Value::String(SharedText::from_host_str("\\(?:ab\\)\\{3\\}"))
    );
    assert_eq!(
        eval_str_with_upstream_batch_feature("rx", "(rx (= 3 digit))"),
        Value::String(SharedText::from_host_str("[[:digit:]]\\{3\\}"))
    );
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "rx",
            r#"(list
                     (string-match-p (rx bos (= 3 digit) eos) "123")
                     (string-match-p (rx bos (= 3 digit) eos) "12")
                     (string-match-p (rx bos (= 3 digit) eos) "1234"))"#
        ),
        Value::list([Value::Integer(0), Value::Nil, Value::Nil])
    );
}

#[test]
fn rx_literal_evaluates_and_quotes_string_forms() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "rx",
            r#"
                (let ((needle "a.b"))
                  (list
                   (rx (literal needle))
                   (rx bol (literal (concat needle "?")) eol)
                   (string-match-p (rx (literal needle)) "a.b")
                   (string-match-p (rx (literal needle)) "axb")))
                "#
        ),
        Value::list([
            Value::String(SharedText::from_host_str("a\\.b")),
            Value::String(SharedText::from_host_str("^a\\.b\\?$")),
            Value::Integer(0),
            Value::Nil,
        ])
    );
}

#[test]
fn replace_match_returns_updated_string_for_string_targets() {
    assert_string_value(
        eval_str(
            r#"
                (let ((text "foo_${HOME}_bar"))
                  (string-match
                   "\\$\\(?:\\(?1:[[:alnum:]_]+\\)\\|{\\(?1:[^{}]+\\)}\\|\\$\\)"
                   text)
                  (replace-match "qux" t t text))"#,
        ),
        "foo_qux_bar",
    );
}

#[test]
fn with_environment_variables_binds_process_environment_dynamically() {
    assert_string_value(
        eval_str_with_upstream_batch_feature(
            "env",
            r#"
                (progn
                  (defun emaxx-test-current-env (name)
                    (getenv-internal name))
                  (let ((name "EMAXX_DYNAMIC_ENV_TEST")
                        (value "value"))
                    (with-environment-variables ((name value))
                      (emaxx-test-current-env name))))"#,
        ),
        "value",
    );
}

#[test]
fn setenv_is_lisp_local_and_does_not_mutate_the_host_process() {
    let name = format!(
        "EMAXX_SETENV_HOST_ISOLATION_{}_{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    assert!(std::env::var_os(&name).is_none());

    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "env",
            &format!(
                r#"(let ((name {name:?}))
                     (list
                      (getenv name)
                      (let ((process-environment
                             (copy-sequence process-environment)))
                        (setenv name "lisp-only")
                        (getenv name))
                      (getenv name)))"#
            )
        ),
        Value::list([
            Value::Nil,
            Value::String(SharedText::from_host_str("lisp-only")),
            Value::Nil
        ])
    );
    assert!(std::env::var_os(&name).is_none());
}

#[test]
fn expand_file_name_uses_lisp_home_environment() {
    let home = std::env::temp_dir().join(format!(
        "emaxx-lisp-home-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let home = home.display().to_string();
    let expected_child = PathBuf::from(&home)
        .join("base")
        .join("child")
        .display()
        .to_string();

    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "env",
            &format!(
                r#"(let ((process-environment
                           (copy-sequence process-environment)))
                     (setenv "HOME" {home:?})
                     (list (expand-file-name "~")
                           (expand-file-name "child" "~/base/")))"#
            )
        ),
        Value::list([
            Value::String(SharedText::new(home)),
            Value::String(SharedText::new(expected_child)),
        ])
    );
}

#[test]
fn missing_process_and_buffer_designators_are_non_live() {
    assert_eq!(
        eval_str(
            r#"(list (get-buffer-process " *emaxx-no-such-buffer*")
                      (process-live-p "emaxx-no-such-process")
                      (process-live-p 'undef)
                      (process-live-p 42)
                      (process-live-p nil))"#
        ),
        Value::list([Value::Nil, Value::Nil, Value::Nil, Value::Nil, Value::Nil,])
    );
}

#[test]
fn ert_selector_excludes_expensive_tests_by_tag() {
    let (_permit, mut interp) = upstream_batch_interpreter_with_features(&["ert"]);
    eval_str_with(
        &mut interp,
        r#"
            (ert-deftest cheap-test ()
              (should t))
            (ert-deftest expensive-test ()
              :tags '(:expensive-test)
              (should t))
            "#,
    );
    let selector = Reader::new("(not (or (tag :expensive-test) (tag :unstable)))")
        .read_all()
        .unwrap()
        .remove(0);
    let summary = interp.run_ert_tests_with_selector(Some(&selector));
    assert_eq!(summary.total, 1);
    assert_eq!(interp.last_selected_tests, vec!["cheap-test".to_string()]);
}

#[test]
fn ert_runner_exposes_the_current_run_selector_to_test_helpers() {
    run_with_large_stack(|| {
        let options = crate::batch::BatchRunOptions {
            load_path: crate::compat::emaxx_upstream_load_path(&upstream_emacs_repo())
                .expect("upstream load path"),
            ..Default::default()
        };
        let mut interp = crate::batch::initialize_batch_interpreter(&options)
            .expect("initialize batch interpreter");
        eval_str_with(
            &mut interp,
            r#"
                (progn
                  (load "ert" nil nil)
                  (ert-deftest current-run-selector-test ()
                    (should
                     (equal (ert--stats-selector ert--current-run-stats)
                            '(not (tag :expensive-test))))))
                "#,
        );
        let selector = Reader::new("'(not (tag :expensive-test))")
            .read_all()
            .expect("selector should parse")
            .remove(0);
        let summary = interp.run_ert_tests_with_selector(Some(&selector));
        assert_eq!(summary.passed, 1, "{:#?}", interp.test_results);
        assert_eq!(summary.failed, 0, "{:#?}", interp.test_results);
    });
}

#[test]
fn ert_tests_get_independent_window_excursions() {
    let (_permit, mut interp) = upstream_batch_interpreter_with_features(&["ert"]);
    eval_str_with(
        &mut interp,
        r#"
            (setq ert-original-window (selected-window))
            (ert-deftest first-window-mutator ()
              (select-window
               (split-window (selected-window) -12)))
            (ert-deftest second-window-observer ()
              (should (eq (selected-window) ert-original-window))
              (should (= (length (window-list)) 1)))
            "#,
    );
    let summary = interp.run_ert_tests_with_selector(None);
    assert_eq!(summary.passed, 2);
    assert_eq!(summary.failed, 0);
}

#[test]
fn ert_deftest_evaluates_conditional_tag_expressions() {
    let (_permit, mut interp) = upstream_batch_interpreter_with_features(&["ert"]);
    eval_str_with(
        &mut interp,
        r#"
            (progn
              (setenv "EMAXX_ERT_CONDITIONAL_TAG" nil)
              (ert-deftest conditional-tag-test ()
                :tags (and (null (getenv "EMAXX_ERT_CONDITIONAL_TAG"))
                           '(:unstable))
                (should t)))
            "#,
    );
    let selector = Reader::new("(not (tag :unstable))")
        .read_all()
        .unwrap()
        .remove(0);
    let summary = interp.run_ert_tests_with_selector(Some(&selector));
    assert_eq!(summary.total, 0);
    assert!(interp.last_selected_tests.is_empty());
    assert_eq!(interp.discovered_tests()[0].tags, vec![":unstable"]);
}

#[test]
fn ert_deftest_preserves_source_string_object_docstrings() {
    assert_string_value(
        eval_str_with_upstream_batch_feature(
            "ert",
            r#"(progn
                  (ert-deftest documented-source-test ()
                    "The source docstring survives reader object identity."
                    (should t))
                  (aref (get 'documented-source-test 'ert--test) 2))"#,
        ),
        "The source docstring survives reader object identity.",
    );
}

#[test]
fn should_error_checks_error_type() {
    let (_permit, mut interp) = upstream_batch_interpreter_with_features(&["ert"]);
    eval_str_with(
        &mut interp,
        r#"
            (ert-deftest typed-error ()
              (should-error (car 1) :type 'wrong-type-argument))
            "#,
    );
    let summary = interp.run_ert_tests_with_selector(None);
    assert_eq!(summary.passed, 1);
    assert_eq!(summary.failed, 0);
}

#[test]
fn value_less_enforces_its_gnu_max_arity() {
    let (_permit, mut interp) = upstream_batch_interpreter_with_features(&["ert"]);
    eval_str_with(
        &mut interp,
        r#"
            (ert-deftest over_arity_error ()
              (should-error (value< 1 2 :ignored t)))
            "#,
    );
    let summary = interp.run_ert_tests_with_selector(None);
    assert_eq!(summary.passed, 1);
    assert_eq!(summary.failed, 0);
}

#[test]
fn configured_out_gnu_primitives_have_no_dormant_native_route() {
    // GNU image.c defines this only under HAVE_IMAGEMAGICK, which is absent
    // from the pinned GNU build.  The generated source inventory retains its
    // provenance with `arity: None`, but configured-out functions must not
    // leave a callable Rust route behind.
    assert_eq!(eval_str("(fboundp 'imagemagick-types)"), Value::Nil);
    assert_eq!(
        crate::lisp::primitives::generated_gnu_c_primitive_available("imagemagick-types"),
        Some(false)
    );
    assert!(!crate::lisp::primitives::has_dispatch_handler(
        "imagemagick-types"
    ));
}

#[test]
fn should_not_failures_report_ert_test_failed() {
    let (_permit, mut interp) = upstream_batch_interpreter_with_features(&["ert"]);
    eval_str_with(
        &mut interp,
        r#"
            (ert-deftest should-not-failure ()
              (should-not t))
            "#,
    );
    let summary = interp.run_ert_tests_with_selector(None);
    assert_eq!(summary.failed, 1);
    assert_eq!(
        interp.test_results[0].condition_type.as_deref(),
        Some("ert-test-failed")
    );
}

#[test]
fn ert_runner_exposes_current_test_frame_to_backtrace_queries() {
    let (_permit, mut interp) = upstream_batch_interpreter_with_features(&["ert"]);
    eval_str_with(
        &mut interp,
        r#"
            (ert-deftest backtrace-thread-frame ()
              (let* ((frames (backtrace--frames-from-thread (current-thread)))
                     (found nil))
                (dolist (frame frames)
                  (when (and (consp frame)
                             (memq (car frame) '(t nil))
                             (functionp (cadr frame)))
                    (setq found t)))
                (should found)))
            "#,
    );
    let summary = interp.run_ert_tests_with_selector(None);
    assert_eq!(summary.passed, 1);
    assert_eq!(summary.failed, 0);
}

#[test]
fn obsolete_cl_incf_and_decf_aliases_execute_the_real_cl_macros() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl",
            "(let ((up 0) (down 2))
               (incf up)
               (decf down)
               (list up down))"
        ),
        Value::list([Value::Integer(1), Value::Integer(1)])
    );
}

#[test]
fn defalias_can_reference_list_primitives_via_function_quote() {
    assert_eq!(
        eval_str(
            "(progn
               (defalias 'sample-values #'list)
               (defalias 'sample-nth-value #'nth)
               (let ((vals (sample-values 2 3)))
                 (list (sample-nth-value 0 vals)
                       (sample-nth-value 1 vals)
                       (sample-nth-value 2 vals))))"
        ),
        Value::list([Value::Integer(2), Value::Integer(3), Value::Nil])
    );
}

#[test]
fn cl_lib_multiple_value_aliases_load_from_upstream() {
    assert_eq!(
        eval_str_with_upstream_batch(
            "(progn
               (require 'cl-lib)
               (let ((vals (cl-values 2 3)))
                 (list (cl-nth-value 0 vals)
                       (cl-nth-value 1 vals)
                       (cl-nth-value 2 vals))))"
        ),
        Value::list([Value::Integer(2), Value::Integer(3), Value::Nil])
    );
}

#[test]
fn upstream_cl_labels_and_bytecompiler_named_let_keep_recursive_bindings() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "bytecomp",
            r#"(progn
                  (require 'cl-lib)
                  (list
                   (cl-labels
                       ((walk (tree)
                          (cond
                           ((eq tree 'needle) t)
                           ((consp tree)
                            (or (walk (car tree))
                                (walk (cdr tree)))))))
                     (walk '(alpha (beta needle) gamma)))
                   (byte-compile--first-symbol-with-pos
                    '(alpha (beta gamma)))
                   (byte-code-function-p
                    (byte-compile '(lambda (value) value)))))"#,
        ),
        Value::list([Value::T, Value::Nil, Value::T])
    );
}

#[test]
fn interpreted_macro_calls_reexpand_at_each_evaluation_like_gnu_eval_c() {
    assert_eq!(
        eval_str_bare(
            r#"(progn
                  (defalias 'fresh-symbol-macro
                    (cons 'macro
                          (function
                            (lambda ()
                              (list 'quote (make-symbol "fresh"))))))
                  (defalias 'call-fresh-symbol-macro
                    (function (lambda () (fresh-symbol-macro))))
                  (let ((first (call-fresh-symbol-macro))
                        (second (call-fresh-symbol-macro)))
                    (list (eq first second)
                          (symbol-name first)
                          (symbol-name second))))"#,
        ),
        Value::list([
            Value::Nil,
            Value::String(SharedText::from_host_str("fresh")),
            Value::String(SharedText::from_host_str("fresh")),
        ])
    );
}

#[test]
fn fset_can_define_function_aliases() {
    assert_eq!(
        eval_str("(progn (fset 'sample-head #'car) (sample-head '(1 2 3)))"),
        Value::Integer(1)
    );
}

#[test]
fn read_key_function_cell_honors_cl_letf_and_restores_gnu_subr_definition() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-macs",
            "(let ((original (symbol-function 'read-key)))
               (list
                (cl-letf (((symbol-function 'read-key) #'ignore))
                  (list (read-key) (funcall 'read-key)))
                (eq original (symbol-function 'read-key))))"
        ),
        Value::list([Value::list([Value::Nil, Value::Nil]), Value::T])
    );
}

#[test]
fn read_key_call_caches_restore_the_real_gnu_subr_definition() {
    let _permit = crate::test_support::acquire_host_test_permit();
    let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
    let mut env = Env::new();
    let save_original =
        Reader::new("(setq emaxx-test-original-read-key (symbol-function 'read-key))")
            .read()
            .expect("read-key save should parse")
            .expect("read-key save should exist");
    interp
        .eval(&save_original, &mut env)
        .expect("save GNU subr.el read-key function cell");
    assert!(
        !matches!(
            interp
                .raw_function_binding("read-key", &env)
                .map(|v| v.kind()),
            Some(Kind::BuiltinFunc(_))
        ),
        "GNU Elisp-owned read-key must not resolve to a Rust builtin"
    );

    let source_call = Reader::new("(read-key 'source)")
        .read()
        .expect("read-key source call should parse")
        .expect("read-key source call should exist");
    let symbolic_funcall = Reader::new("(funcall 'read-key 'funcall)")
        .read()
        .expect("read-key funcall should parse")
        .expect("read-key funcall should exist");

    for (definition, source_result, funcall_result) in [
        (
            "(fset 'read-key (lambda (value) (list 'first value)))",
            Value::list([Value::symbol("first"), Value::symbol("source")]),
            Value::list([Value::symbol("first"), Value::symbol("funcall")]),
        ),
        (
            "(fset 'read-key (lambda (value) (list 'second value)))",
            Value::list([Value::symbol("second"), Value::symbol("source")]),
            Value::list([Value::symbol("second"), Value::symbol("funcall")]),
        ),
        (
            "(defun read-key (value) (list 'elisp-owner value))",
            Value::list([Value::symbol("elisp-owner"), Value::symbol("source")]),
            Value::list([Value::symbol("elisp-owner"), Value::symbol("funcall")]),
        ),
    ] {
        let definition = Reader::new(definition)
            .read()
            .expect("read-key replacement should parse")
            .expect("read-key replacement should exist");
        interp
            .eval(&definition, &mut env)
            .expect("replace read-key function cell");
        assert_eq!(
            interp
                .eval(&source_call, &mut env)
                .expect("source call should observe replacement"),
            source_result
        );
        assert_eq!(
            interp
                .eval(&symbolic_funcall, &mut env)
                .expect("symbolic funcall should observe replacement"),
            funcall_result
        );
    }

    let restore = Reader::new("(fset 'read-key emaxx-test-original-read-key)")
        .read()
        .expect("read-key restoration should parse")
        .expect("read-key restoration should exist");
    interp
        .eval(&restore, &mut env)
        .expect("restore GNU subr.el read-key function cell");
    assert_eq!(
        eval_str_with(
            &mut interp,
            "(eq (symbol-function 'read-key) emaxx-test-original-read-key)"
        ),
        Value::T
    );
}

#[test]
fn builtin_alias_calls_invalidate_on_every_redefinition() {
    let mut interp = Interpreter::new();
    let mut env = Env::new();
    let define_car = Reader::new("(defalias 'emaxx-test-hot-alias #'car)")
        .read()
        .expect("builtin alias should parse")
        .expect("builtin alias definition should exist");
    interp
        .eval(&define_car, &mut env)
        .expect("define builtin alias");

    // Reuse these exact source conses so both the source-callsite cache and
    // symbolic funcall cache must observe each definition generation.
    let source_call = Reader::new("(emaxx-test-hot-alias '(1 2 3))")
        .read()
        .expect("source alias call should parse")
        .expect("source alias call should exist");
    let symbolic_funcall = Reader::new("(funcall 'emaxx-test-hot-alias '(4 5 6))")
        .read()
        .expect("symbolic alias funcall should parse")
        .expect("symbolic alias funcall should exist");
    for _ in 0..32 {
        assert_eq!(
            interp
                .eval(&source_call, &mut env)
                .expect("cached source alias should call car"),
            Value::Integer(1)
        );
        assert_eq!(
            interp
                .eval(&symbolic_funcall, &mut env)
                .expect("cached symbolic alias should call car"),
            Value::Integer(4)
        );
    }

    let redefine_cdr = Reader::new("(fset 'emaxx-test-hot-alias #'cdr)")
        .read()
        .expect("builtin alias redefinition should parse")
        .expect("builtin alias redefinition should exist");
    interp
        .eval(&redefine_cdr, &mut env)
        .expect("redefine builtin alias");
    assert_eq!(
        interp
            .eval(&source_call, &mut env)
            .expect("source cache should observe cdr redefinition"),
        Value::list([Value::Integer(2), Value::Integer(3)])
    );
    assert_eq!(
        interp
            .eval(&symbolic_funcall, &mut env)
            .expect("funcall cache should observe cdr redefinition"),
        Value::list([Value::Integer(5), Value::Integer(6)])
    );

    let redefine_lisp =
        Reader::new("(fset 'emaxx-test-hot-alias #'(lambda (value) (list 'lisp value)))")
            .read()
            .expect("Lisp alias redefinition should parse")
            .expect("Lisp alias redefinition should exist");
    interp
        .eval(&redefine_lisp, &mut env)
        .expect("redefine alias as Lisp function");
    assert_eq!(
        interp
            .eval(&source_call, &mut env)
            .expect("source cache should observe Lisp redefinition"),
        Value::list([
            Value::symbol("lisp"),
            Value::list([Value::Integer(1), Value::Integer(2), Value::Integer(3)]),
        ])
    );
}

#[test]
fn named_lisp_calls_share_the_stored_function_body() {
    let mut interp = Interpreter::new();
    let mut env = crate::lisp::types::Env::new();
    let definition =
        Reader::new("(defalias 'emaxx-test-shared-function-code #'(lambda (value) (+ value 1)))")
            .read()
            .expect("shared-code function should parse")
            .expect("shared-code definition should exist");
    interp
        .eval(&definition, &mut env)
        .expect("define the shared-code function");

    let first = interp
        .lookup_function("emaxx-test-shared-function-code", &env)
        .expect("first function lookup");
    let second = interp
        .lookup_function("emaxx-test-shared-function-code", &env)
        .expect("second function lookup");
    let (Kind::Closure(first_lambda), Kind::Closure(second_lambda)) = (first.kind(), second.kind())
    else {
        panic!("named definition should remain a Lisp lambda");
    };
    assert!(
        first_lambda.body().word() == second_lambda.body().word(),
        "function lookup must retain the stored body list"
    );

    let call = Reader::new("(emaxx-test-shared-function-code 41)")
        .read()
        .expect("shared-code call should parse")
        .expect("shared-code call should exist");
    for _ in 0..20_000 {
        assert_eq!(
            interp
                .eval(&call, &mut env)
                .expect("repeated shared-code call should execute"),
            Value::Integer(42)
        );
    }
}

#[test]
fn source_call_resolves_lisp_function_before_evaluating_arguments() {
    assert_eq!(
        eval_str(
            "(progn
               (defalias 'emaxx-test-resolution-order
                         #'(lambda (_value) 'old))
               (list
                (emaxx-test-resolution-order
                 (progn
                   (fset 'emaxx-test-resolution-order #'(lambda (_value) 'new))
                   nil))
                (emaxx-test-resolution-order nil)))"
        ),
        Value::list([Value::symbol("old"), Value::symbol("new")])
    );
}

#[test]
fn source_call_keeps_pre_argument_native_resolution_and_invalidates_later_calls() {
    assert_eq!(
        eval_str(
            "(progn
               (list
                (+ (progn (fset '+ #'(lambda (&rest _values) 99)) 1) 2)
                (+ 1 2)))"
        ),
        Value::list([Value::Integer(3), Value::Integer(99)])
    );
}

#[test]
fn a_plain_lexical_frame_never_shadows_the_function_cell() {
    // eval.c's Ffuncall reads the function cell of the symbol in function
    // position: a lexical (value-namespace) frame binding the name to a
    // lambda changes nothing (the oracle calls the defun), inside the
    // scope and after it, cached resolution or not.
    let mut interp = Interpreter::new();
    let mut env = Env::new();
    let definition =
        Reader::new("(defalias 'emaxx-test-plain-shadow #'(lambda (value) (+ value 1)))")
            .read()
            .expect("global definition should parse")
            .expect("global definition should exist");
    interp
        .eval(&definition, &mut env)
        .expect("global definition should evaluate");

    let call = Reader::new("(emaxx-test-plain-shadow 1)")
        .read()
        .expect("call should parse")
        .expect("call should exist");
    assert_eq!(
        interp
            .eval(&call, &mut env)
            .expect("global call should evaluate"),
        Value::Integer(2)
    );

    let local_function = Reader::new("#'(lambda (value) (+ value 20))")
        .read()
        .expect("local function should parse")
        .and_then(|form| interp.eval(&form, &mut env).ok())
        .expect("local function should evaluate");
    Interpreter::push_bindings(
        &mut env,
        vec![("emaxx-test-plain-shadow".into(), local_function)],
    );
    assert_eq!(
        interp
            .eval(&call, &mut env)
            .expect("call under the plain lexical binding should evaluate"),
        Value::Integer(2)
    );
    env.pop();

    assert_eq!(
        interp
            .eval(&call, &mut env)
            .expect("global call after local scope should evaluate"),
        Value::Integer(2)
    );
}

#[test]
fn dumped_string_equal_alias_is_visible_to_metadata_consumers() {
    let mut interp = Interpreter::new();
    crate::test_support::replace_with_gnu_batch_runtime(&mut interp);
    assert_eq!(
        eval_str_with(&mut interp, "(function-alias-p 'string=)"),
        Value::list([Value::Symbol("string-equal".into())])
    );
}

#[test]
fn uninterned_symbols_have_independent_function_cells() {
    assert_eq!(
        eval_str(
            "(let ((function-name (make-symbol \"G\")))
               (list (fboundp function-name)
                     (progn (fset function-name 'if)
                            (fboundp function-name))
                     (eq (indirect-function function-name)
                         (indirect-function 'if))))"
        ),
        Value::list([Value::Nil, Value::T, Value::T])
    );
}

#[test]
fn defalias_evaluates_symbol_definition_forms() {
    assert_eq!(
        eval_str(
            "(progn \
                   (defvar sample-definition 'car) \
                   (defalias 'sample-head sample-definition) \
                   (sample-head '(1 2 3)))"
        ),
        Value::Integer(1)
    );
}

#[test]
fn defalias_evaluates_computed_names_and_optional_docstrings() {
    assert_eq!(
        eval_str(
            r#"
                (let ((entry '(sample-computed-alias . ignored))
                      (documentation "computed alias documentation"))
                  (list
                   (defalias (car entry) #'ignore documentation)
                   (funcall (car entry))
                   (get (car entry) 'function-documentation)))
                "#
        ),
        Value::list([
            Value::Symbol("sample-computed-alias".into()),
            Value::Nil,
            Value::String(SharedText::from_host_str("computed alias documentation")),
        ])
    );
}

#[test]
fn defalias_nil_voids_ordinary_and_dumped_functions_like_gnu() {
    assert_eq!(
        eval_str_with_upstream_batch(
            "(progn
               (defalias 'sample-voided-function (lambda () t))
               (defalias 'sample-voided-function nil)
               (defalias 'eshell (lambda (&optional _arg) 'loaded))
               (defalias 'eshell nil)
               (list
                (fboundp 'sample-voided-function)
                (condition-case error
                    (sample-voided-function)
                  (error (car error)))
                (car (symbol-function 'eshell))))"
        ),
        Value::list([
            Value::Nil,
            Value::Symbol("void-function".into()),
            Value::Nil,
        ])
    );
}

#[test]
fn function_quote_allows_forward_symbol_references() {
    assert_eq!(
        eval_str(
            "(progn
                   (defvar before-change-functions nil)
                   (add-hook 'before-change-functions #'syntax-ppss-flush-cache)
                   (defun syntax-ppss-flush-cache (&rest _) 'ok)
                   (funcall (car before-change-functions)))"
        ),
        Value::Symbol("ok".into())
    );
}

#[test]
fn functionp_and_funcall_accept_quoted_lambdas_but_cl_functionp_does_not() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "cl-preloaded",
            "(list
                   (functionp '(lambda () t))
                   (cl-functionp '(lambda () t))
                   (funcall '(lambda (value) (concat value \"bar\")) \"foo\"))"
        ),
        Value::list([
            Value::T,
            Value::Nil,
            Value::String(SharedText::from_host_str("foobar"))
        ])
    );
}

#[test]
fn positioned_source_lambdas_obey_the_dynamic_callable_contract() {
    assert_eq!(
        eval_str_bare(
            r#"(let ((form
                      (read-positioning-symbols
                       "(lambda (&optional ignored) '(\"some-executable\"))")))
                 (list
                  (let ((symbols-with-pos-enabled nil))
                    (list
                     (functionp form)
                     (condition-case err
                         (func-arity form)
                       (invalid-function (car err)))
                     (condition-case err
                         (funcall form t)
                       (invalid-function (car err)))))
                  (let ((symbols-with-pos-enabled t))
                    (list (functionp form) (func-arity form) (funcall form t)))))"#,
        ),
        Value::list([
            Value::list([
                Value::Nil,
                Value::Symbol("invalid-function".into()),
                Value::Symbol("invalid-function".into()),
            ]),
            Value::list([
                Value::T,
                Value::cons(Value::Integer(0), Value::Integer(1)),
                Value::list([Value::String(SharedText::from_host_str("some-executable"))]),
            ]),
        ])
    );
}

#[test]
fn functionp_resolves_positioned_function_symbols_while_enabled() {
    assert_eq!(
        eval_str(
            r#"(progn
                 (defmacro positioned-functionp-macro () nil)
                 (let ((function (read-positioning-symbols "identity"))
                       (special (read-positioning-symbols "if"))
                       (macro (read-positioning-symbols
                               "positioned-functionp-macro")))
                   (list
                    (let ((symbols-with-pos-enabled nil)) (functionp function))
                    (let ((symbols-with-pos-enabled t)) (functionp function))
                    (let ((symbols-with-pos-enabled t)) (functionp special))
                    (let ((symbols-with-pos-enabled t)) (functionp macro)))))"#
        ),
        Value::list([Value::Nil, Value::T, Value::Nil, Value::Nil])
    );
}

#[test]
fn functionp_accepts_function_autoload_symbols_but_not_macros_or_special_forms() {
    assert_eq!(
        eval_str(
            "(progn
               (autoload 'sample-autoloaded-function \"sample-function\")
               (autoload 'sample-autoloaded-macro
                         \"sample-macro\" nil nil 'macro)
               (list (functionp 'sample-autoloaded-function)
                     (functionp 'sample-autoloaded-macro)
                     (functionp 'if)))"
        ),
        Value::list([Value::T, Value::Nil, Value::Nil])
    );
}

#[test]
fn upstream_script_modes_own_their_derived_mode_contracts() {
    let options = crate::batch::BatchRunOptions {
        load_path: crate::compat::emaxx_upstream_load_path(&upstream_emacs_repo())
            .expect("upstream load path"),
        ..Default::default()
    };
    let mut interp =
        crate::batch::initialize_batch_interpreter(&options).expect("initialize interpreter");
    assert_eq!(
        eval_str_with(
            &mut interp,
            "(list
               (with-temp-buffer
                 (sh-mode)
                 (list major-mode
                       (derived-mode-p 'sh-base-mode)
                       (let ((function (indirect-function 'sh-mode)))
                         (or (byte-code-function-p function)
                             (and (subrp function)
                                  (subr-native-elisp-p function))))
                       (local-variable-p 'sh-shell)))
               (with-temp-buffer
                 (python-mode)
                 (list major-mode
                       (derived-mode-p 'python-base-mode)
                       (let ((function (indirect-function 'python-mode)))
                         (or (byte-code-function-p function)
                             (and (subrp function)
                                  (subr-native-elisp-p function))))))
               (list
                (cdr (assoc \"python[0-9.]*\" interpreter-mode-alist))
                (cdr (assoc \"gawk\" interpreter-mode-alist))))",
        ),
        Value::list([
            Value::list([
                Value::Symbol("sh-mode".into()),
                Value::Symbol("sh-base-mode".into()),
                Value::T,
                Value::T,
            ]),
            Value::list([
                Value::Symbol("python-mode".into()),
                Value::Symbol("python-base-mode".into()),
                Value::T,
            ]),
            Value::list([
                Value::Symbol("python-mode".into()),
                Value::Symbol("awk-mode".into()),
            ]),
        ])
    );
}

#[test]
fn treesit_language_available_defaults_to_nil() {
    assert_eq!(
        eval_str_with_upstream_batch("(treesit-language-available-p 'json)"),
        Value::Nil
    );
}

#[test]
fn copy_tree_preserves_nested_list_structure() {
    assert_eq!(
        eval_str("(copy-tree '((a . b) (c d)))"),
        Value::list([
            Value::cons(Value::Symbol("a".into()), Value::Symbol("b".into())),
            Value::list([Value::Symbol("c".into()), Value::Symbol("d".into())]),
        ])
    );
}

#[test]
fn copy_tree_does_not_alias_mutable_cons_cells() {
    assert_eq!(
        eval_str(
            "(let* ((orig '((a . b) (c d)))
                        (copy (copy-tree orig)))
                   (setcdr (car copy) 'z)
                   (list orig copy))"
        ),
        Value::list([
            Value::list([
                Value::cons(Value::Symbol("a".into()), Value::Symbol("b".into())),
                Value::list([Value::Symbol("c".into()), Value::Symbol("d".into())]),
            ]),
            Value::list([
                Value::cons(Value::Symbol("a".into()), Value::Symbol("z".into())),
                Value::list([Value::Symbol("c".into()), Value::Symbol("d".into())]),
            ]),
        ])
    );
}

#[test]
fn pop_supports_generalized_places() {
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "gv",
            "(let ((xs (list 1 2 3)))
                   (list (pop (cdr xs)) xs))"
        ),
        Value::list([
            Value::Integer(2),
            Value::list([Value::Integer(1), Value::Integer(3)]),
        ])
    );
}

#[test]
fn pcase_seq_pattern_supports_seq_let_rest() {
    run_with_large_stack(|| {
        let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
        eval_str_with(&mut interp, "(require 'seq)");

        assert_eq!(
            eval_str_with(
                &mut interp,
                r#"(seq-let (beg end table &rest plist)
                       '(1 4 ("foobarbaz") :display-sort-function identity)
                     (list beg end table plist))"#
            ),
            Value::list([
                Value::Integer(1),
                Value::Integer(4),
                Value::list([Value::String(SharedText::from_host_str("foobarbaz"))]),
                Value::list([
                    Value::Symbol(":display-sort-function".into()),
                    Value::Symbol("identity".into()),
                ]),
            ])
        );
    });
}

#[test]
fn split_window_gives_the_new_window_the_buffers_point_and_start() {
    // window.c Fsplit_window_internal: set_window_buffer (new, r->contents,
    // true, true) on a window that had no buffer, so it takes the buffer's
    // last_window_start and point, keeps the reference window's margins,
    // and runs `window-scroll-functions' (then split-window runs them
    // again).  GNU 30.2 --batch gives these values.
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "window",
            r#"(let (log)
                 (add-hook 'window-scroll-functions
                           (lambda (w s) (push (list (eq w (next-window)) s) log)))
                 (dotimes (i 300) (insert (format "line %d\n" i)))
                 (goto-char 1500)
                 (set-window-start nil 500)
                 (set-window-margins nil 2 3)
                 (let ((new (split-window)))
                   (list (window-start new) (window-point new) (window-start)
                         (window-point) (point) log (window-margins new))))"#
        ),
        crate::lisp::reader::Reader::new("(1 1500 500 1500 1500 ((t 1) (t 1)) (2 . 3))")
            .read()
            .unwrap()
            .unwrap()
    );
}

#[test]
fn batch_frame_bar_lines_resize_at_the_next_pending_window_change() {
    // frame.c make_initial_frame's set_menu_bar_lines (f, 1) queues a
    // change_frame_size that do_pending_window_change applies only when
    // wait_reading_process_output waits (sleep-for): till then the root's
    // pixel_top stays 0 while window-resize-apply-total puts its
    // top_line below the menu bar.  A `menu-bar-lines' parameter goes the
    // same way (any fixnum; 0 for others), frame-height reports a queued
    // size, and set-frame-height resizes at once.  GNU 30.2 --batch gives
    // these values.
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "window",
            r#"(let (r)
                 (push (list (window-pixel-edges) (window-edges) (frame-height)
                             (frame-text-lines) (frame-total-lines))
                       r)
                 (sleep-for 0.01)
                 (push (list (window-pixel-edges) (window-edges) (frame-height)
                             (frame-text-lines) (window-edges (minibuffer-window)))
                       r)
                 (split-window)
                 (push (list (window-edges) (window-edges (next-window))) r)
                 (set-frame-parameter nil 'menu-bar-lines 3)
                 (push (list (frame-parameter nil 'menu-bar-lines) (frame-height)
                             (window-pixel-edges))
                       r)
                 (sleep-for 0.01)
                 (push (list (frame-height) (window-pixel-edges)
                             (window-edges (next-window)))
                       r)
                 (set-frame-parameter nil 'menu-bar-lines 'foo)
                 (push (frame-parameter nil 'menu-bar-lines) r)
                 (sleep-for 0.01)
                 (set-frame-height nil 20)
                 (push (list (frame-height) (frame-total-lines) (window-edges)
                             (window-edges (next-window))
                             (window-edges (minibuffer-window)))
                       r)
                 (nreverse r))"#
        ),
        crate::lisp::reader::Reader::new(
            "(((0 0 80 24) (0 0 80 24) 25 25 25) \
              ((0 1 80 24) (0 1 80 24) 24 24 (0 24 80 25)) \
              ((0 1 80 13) (0 13 80 24)) (3 25 (0 1 80 13)) \
              (22 (0 3 80 14) (0 14 80 24)) 0 \
              (20 20 (0 0 80 10) (0 10 80 19) (0 19 80 20)))"
        )
        .read()
        .unwrap()
        .unwrap()
    );
}

#[test]
fn window_margins_are_window_state_set_as_set_window_margins_does() {
    // window.c set_window_margins: extract_dimension's range check, no
    // change (nil) when the margins stay or would leave under two text
    // columns; the margins are saved and restored with a window
    // configuration and compared by window-configuration-equal-p.  GNU
    // 30.2 --batch gives these values.
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "window",
            r#"(let (r)
                 (push (set-window-margins nil 2 3) r)
                 (push (set-window-margins nil 2 3) r)
                 (push (window-margins) r)
                 (push (condition-case e (set-window-margins nil -1) (error e)) r)
                 (push (condition-case e (set-window-margins nil 'a) (error e)) r)
                 (push (set-window-margins nil 40 39) r)
                 (push (set-window-margins nil 40 38) r)
                 (let ((c (current-window-configuration)))
                   (push (set-window-margins nil 1) r)
                   (push (window-configuration-equal-p c (current-window-configuration)) r)
                   (set-window-configuration c)
                   (push (window-margins) r))
                 (push (set-window-margins nil nil nil) r)
                 (push (window-margins) r)
                 (setq left-margin-width 3)
                 (set-window-buffer nil (current-buffer))
                 (push (window-margins) r)
                 (split-window)
                 (push (condition-case e (set-window-margins (frame-root-window) 1)
                         (error (car e)))
                       r)
                 (nreverse r))"#
        ),
        crate::lisp::reader::Reader::new(
            "(t nil (2 . 3) (args-out-of-range -1 0 2147483647) \
              (wrong-type-argument integerp a) nil t t nil (40 . 38) t (nil) (3) \
              wrong-type-argument)"
        )
        .read()
        .unwrap()
        .unwrap()
    );
}

#[test]
fn current_window_configuration_conses_window_c_s_save_window_data() {
    // window.c's Fcurrent_window_configuration allocates a struct
    // save_window_data (13 words after its header), a vector of one slot
    // a window saved and a vector of VECSIZE (struct saved_window), 38
    // slots, for each; save_window_save makes three markers of five
    // words for each window with a buffer and two conses for each
    // persistent parameter of each window.  GNU 30.2 --batch answers
    // (8 121) for the frame's root and minibuffer windows, (16 214) once
    // the root is split, and (1000 13100) more vectors and slots in the
    // census with a hundred of the first alive.  The minibuffer window
    // is the root window's `next' (frame.c's make_frame), where
    // save_window_save reaches it: 54 cells (1 + 38 + 15) and four
    // conses of each configuration are its saved window's, and four
    // vectors of 58 slots in the census.
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "window",
            r#"(let* ((counts (lambda (f)
                               (let* ((a (memory-use-counts)) (x (funcall f))
                                      (b (memory-use-counts)))
                                 (ignore x)
                                 (list (- (car b) (car a)) (- (nth 2 b) (nth 2 a))))))
                      (delta (lambda (f)
                               (let ((base (funcall counts (lambda () nil)))
                                     (made (funcall counts f)))
                                 (list (- (car made) (car base))
                                       (- (cadr made) (cadr base))))))
                      (census (lambda ()
                                (garbage-collect)
                                (let ((gc (garbage-collect)))
                                  (list (nth 2 (assq 'vectors gc))
                                        (nth 2 (assq 'vector-slots gc))))))
                      (keep nil)
                      (before (funcall census)))
                 (dotimes (_ 100) (push (current-window-configuration) keep))
                 (let ((after (funcall census))
                       (one (funcall delta #'current-window-configuration)))
                   (split-window)
                   (let ((two (funcall delta #'current-window-configuration)))
                     (list window-persistent-parameters one two
                           (list (- (car two) (car one)) (- (cadr two) (cadr one)))
                           (list (- (car after) (car before))
                                 (- (cadr after) (cadr before)))
                           (length keep)))))"#
        ),
        crate::lisp::reader::Reader::new(
            "(((context . writable) (clone-of . t)) (8 121) (16 214) (8 93) (1000 13100) 100)"
        )
        .read()
        .unwrap()
        .unwrap()
    );
}

#[test]
fn a_window_configuration_holds_what_it_saved_and_is_reclaimed_unreachable() {
    // alloc.c's mark_object marks a PVEC_WINDOW_CONFIGURATION's Lisp
    // fields: its saved_windows, each saved window's vector, and through
    // those the windows and the markers it alone holds.  A window deleted
    // after the configuration was made lives through collections
    // (EMAXX_GC_STRESS collects at every allocation besides) and is a
    // live window again once the configuration is set; a configuration
    // nothing holds goes from a weak table, and the deleted window with
    // the last one that held it.  GNU 30.2 --batch gives these values.
    let (_permit, mut interp) = upstream_batch_interpreter_with_features(&["window"]);
    eval_str_with(
        &mut interp,
        r#"(progn
             (setq zz-weak (make-hash-table :test 'eq :weakness 'key))
             (defun zz-tags ()
               (let (tags)
                 (maphash (lambda (_ tag) (push tag tags)) zz-weak)
                 (sort tags #'string<)))
             (defun zz-window ()
               (let (w)
                 (maphash (lambda (k tag) (if (eq tag 'window) (setq w k))) zz-weak)
                 w))
             (let ((w (split-window)))
               (set-window-buffer w (get-buffer-create "zz-r8b"))
               (puthash w 'window zz-weak)
               (setq zz-kept (current-window-configuration))
               (puthash zz-kept 'kept zz-weak)
               (dotimes (_ 20) (puthash (current-window-configuration) 'lost zz-weak))
               (delete-window w))
             nil)"#,
    );
    crate::lisp::alloc::clobber_stack();
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(progn
                 (garbage-collect) (garbage-collect)
                 (list (zz-tags) (window-live-p (zz-window))
                       (window-configuration-p zz-kept)
                       (set-window-configuration zz-kept)
                       (window-live-p (zz-window))
                       (buffer-name (window-buffer (zz-window)))
                       (length (window-list))))"#,
        ),
        crate::lisp::reader::Reader::new("((kept window) nil t t t \"zz-r8b\" 2)")
            .read()
            .unwrap()
            .unwrap()
    );
    eval_str_with(
        &mut interp,
        "(progn (setq zz-kept nil) (delete-other-windows) nil)",
    );
    crate::lisp::alloc::clobber_stack();
    assert_eq!(
        eval_str_with(
            &mut interp,
            "(progn (garbage-collect) (garbage-collect) (zz-tags))"
        ),
        Value::Nil
    );
}

#[test]
fn set_window_configuration_revives_the_windows_deleted_since_it_was_made() {
    // window.c's Fset_window_configuration: the windows a configuration
    // saved, deleted since (delete-other-windows) and held by its saved
    // windows alone through a collection, are the frame's windows again,
    // with their buffers, points and places in the tree; a window whose
    // saved buffer was killed gets another buffer.  The configuration is
    // of its own type to `type-of', `cl-typep' and the printer, `equal'
    // to itself alone (fns.c's internal_equal: a pseudovector below
    // PVEC_CLOSURE), and the functions that take one refuse anything
    // else with `window-configuration-p'.  GNU 30.2 --batch gives these
    // values.
    assert_eq!(
        eval_str_with_upstream_batch_features(
            &["window", "cl-lib"],
            r#"(let* ((w1 (selected-window))
                      (b2 (get-buffer-create "zz-r8b"))
                      (w2 (split-window))
                      (w3 (split-window w2 nil t)))
                 (set-window-buffer w2 b2)
                 (with-current-buffer b2 (insert "one\ntwo\nthree\n"))
                 (set-window-point w2 5)
                 (let ((c (current-window-configuration)))
                   (delete-other-windows w1)
                   (let ((gone (list (window-live-p w2) (window-live-p w3)
                                     (length (window-list)))))
                     (garbage-collect)
                     (list gone
                           (set-window-configuration c)
                           (window-live-p w2) (window-live-p w3)
                           (length (window-list))
                           (eq (window-buffer w2) b2)
                           (window-point w2)
                           (eq (window-parent w2) (window-parent w3))
                           (eq (window-next-sibling w2) w3)
                           (window-configuration-equal-p c (current-window-configuration))
                           (eq (window-configuration-frame c) (selected-frame))
                           (progn (delete-window w3) (kill-buffer b2)
                                  (list (set-window-configuration c) (window-live-p w3)
                                        (eq (window-buffer w2) b2) (length (window-list))))
                           (equal c c) (equal c (current-window-configuration))
                           (type-of c) (cl-typep c 'window-configuration) (format "%S" c)
                           (window-configuration-p c)
                           (window-configuration-p (selected-window))
                           (condition-case e (set-window-configuration 5) (error e))
                           (condition-case e (window-configuration-frame 5) (error e))
                           (condition-case e (window-configuration-equal-p c 5) (error e))
                           (compare-window-configurations c c)))))"#
        ),
        crate::lisp::reader::Reader::new(
            "((nil nil 1) t t t 3 t 5 t t nil t (t t nil 3) t nil window-configuration t \
             \"#<window-configuration>\" t nil (wrong-type-argument window-configuration-p 5) \
             (wrong-type-argument window-configuration-p 5) \
             (wrong-type-argument window-configuration-p 5) t)"
        )
        .read()
        .unwrap()
        .unwrap()
    );
}

#[test]
fn a_window_configuration_saves_the_minibuffer_s_windows_only_inside_one() {
    // window.c's Fcurrent_window_configuration: `data->minibuf_scroll_window
    // = minibuf_level > 0 ? Vminibuf_scroll_window : Qnil', and the same
    // of minibuf_selected_window.  Fifty values, each in
    // `minibuffer-scroll-window' while a configuration was made and
    // kept, go from a weak table at the next collection when the
    // configurations were made outside a minibuffer, and stay when they
    // were made inside one.  GNU 30.2 --batch gives these values.
    let (_permit, mut interp) = upstream_batch_interpreter_with_features(&["window"]);
    eval_str_with(
        &mut interp,
        r#"(progn
             (setq zz-weak (make-hash-table :test 'eq :weakness 'key))
             (setq zz-kept nil)
             (defun zz-fill ()
               (dotimes (i 50)
                 (let ((value (list i i i)))
                   (puthash value i zz-weak)
                   (setq minibuffer-scroll-window value)
                   (push (current-window-configuration) zz-kept)))
               (setq minibuffer-scroll-window nil))
             (defun zz-read () (interactive) (read-string "P: "))
             (global-set-key [f5] 'zz-read)
             (zz-fill)
             nil)"#,
    );
    crate::lisp::alloc::clobber_stack();
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(progn
                 (garbage-collect) (garbage-collect)
                 (list (length zz-kept) (hash-table-count zz-weak)))"#,
        ),
        crate::lisp::reader::Reader::new("(50 0)")
            .read()
            .unwrap()
            .unwrap()
    );
    eval_str_with(
        &mut interp,
        r#"(progn
             (setq zz-kept nil)
             (let ((minibuffer-setup-hook (list #'zz-fill)))
               (execute-kbd-macro [f5 ?a return]))
             nil)"#,
    );
    crate::lisp::alloc::clobber_stack();
    assert_eq!(
        eval_str_with(
            &mut interp,
            r#"(progn
                 (garbage-collect) (garbage-collect)
                 (list (length zz-kept) (hash-table-count zz-weak)))"#,
        ),
        crate::lisp::reader::Reader::new("(50 50)")
            .read()
            .unwrap()
            .unwrap()
    );
}

#[test]
fn buffer_text_pixel_size_restores_the_window_inside_the_accessible_region() {
    // xdisp.c unwind_with_echo_area_buffer: WINDOW's start comes back
    // through set_marker_restricted_both, so a measurement in a narrowed
    // buffer leaves the start at BEGV.  GNU 30.2 --batch gives these values.
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "window",
            r#"(progn
                 (erase-buffer)
                 (dotimes (i 100) (insert (format "line %d\n" i)))
                 (set-window-start nil 1)
                 (let ((other (get-buffer-create " *btps*")))
                   (with-current-buffer other (erase-buffer) (insert "abc\ndefgh\n"))
                   (list (save-restriction (narrow-to-region 500 600)
                           (buffer-text-pixel-size))
                         (window-start)
                         (progn (set-window-start nil 1)
                                (save-restriction (narrow-to-region 500 600)
                                  (buffer-text-pixel-size other)))
                         (window-start)
                         (progn (set-window-start nil 1) (buffer-text-pixel-size other))
                         (window-start)
                         (condition-case e (buffer-text-pixel-size nil 3)
                           (error e)))))"#
        ),
        crate::lisp::reader::Reader::new(
            "((7 . 14) 500 (5 . 2) 500 (5 . 2) 1 (wrong-type-argument window-live-p 3))"
        )
        .read()
        .unwrap()
        .unwrap()
    );
}

#[test]
fn execute_kbd_macro_enters_the_command_loop_like_command_loop_1() {
    // keyboard.c command_loop_1: each iteration of a keyboard macro enters
    // the loop afresh, running `post-command-hook' and
    // `delayed-warnings-hook' and setting `last-command' from
    // `this-command', which is nil while a key sequence is read.  GNU 30.2
    // --batch gives this log.
    assert_eq!(
        eval_str_with_upstream_batch_feature(
            "window",
            r#"(let (log)
                 (setq this-command 'outer-cmd real-this-command 'outer-real)
                 (add-hook 'post-command-hook
                           (lambda () (push (list 'post this-command last-command) log)))
                 (add-hook 'pre-command-hook
                           (lambda () (push (list 'pre this-command last-command) log)))
                 (setq delayed-warnings-list '((emacs "w1")))
                 (add-hook 'delayed-warnings-hook
                           (lambda ()
                             (push (list 'dw (length delayed-warnings-list)) log)
                             (setq delayed-warnings-list nil)))
                 (switch-to-buffer (get-buffer-create " *pch*"))
                 (execute-kbd-macro "ab" 2)
                 (prog1 (list (nreverse log) last-command real-last-command (buffer-string))
                   (setq post-command-hook nil pre-command-hook nil
                         delayed-warnings-hook nil)))"#
        ),
        crate::lisp::reader::Reader::new(
            "(((post outer-cmd nil) (dw 1) (pre self-insert-command outer-cmd) \
               (post self-insert-command outer-cmd) \
               (pre self-insert-command self-insert-command) \
               (post self-insert-command self-insert-command) \
               (post nil self-insert-command) (pre self-insert-command nil) \
               (post self-insert-command nil) \
               (pre self-insert-command self-insert-command) \
               (post self-insert-command self-insert-command)) \
              self-insert-command self-insert-command \"abab\")"
        )
        .read()
        .unwrap()
        .unwrap()
    );
}
