//! Symbols named as a symbol of the initial obarray is named, made by
//! `make-symbol' or `#:' or interned in an obarray of `obarray-make', are
//! other objects: no form here takes one for the symbol its name spells.
//! Each form's value, or `(ERR DATUM)' for the error it signals, printed
//! with `%S', is GNU 30.2's (`emacs -Q --batch', each form evaluated in
//! turn in one process, as here).  The forms are those of the symbol
//! plan's probe files on which both editors agreed when it was written.

use super::*;

/// Evaluate each form of ROWS in turn in one batch interpreter, and
/// compare what `%S' prints of its value, or of `(ERR DATUM)' for an
/// error, with GNU's answer.
fn assert_gnu_answers(rows: &[(&str, &str)]) {
    let mut interp = crate::test_support::initialized_upstream_batch_interpreter();
    for (form, gnu) in rows {
        let answer = eval_str_with(
            &mut interp,
            &format!("(eval '(format \"%S\" (condition-case e {form} (error (list 'ERR e)))) t)"),
        );
        assert_eq!(answer.as_string().ok().as_deref(), Some(*gnu), "{form}");
    }
}

/// An uninterned or private symbol named `nil', `t', `car', a special
/// form, a keyword, a property, a hash test, a condition or a feature,
/// beside the symbol of that name: as a value, a function, a variable,
/// a property, a hash table key, a coding system, a face, a key and a
/// keyword argument.
const SAME_NAME_ANSWERS: &[(&str, &str)] = &[
    (
        "(funcall (make-symbol \"car\") '(1))",
        "(ERR (void-function car))",
    ),
    (
        "(let ((s (make-symbol \"nil\"))) (list (null s) (eq s nil) (symbol-name s) (if s 1 2) (not s) (and s 'yes) (consp s) (listp s) (symbolp s) (booleanp s)))",
        "(nil nil \"nil\" 1 nil yes nil nil t nil)",
    ),
    (
        "(let ((x (make-symbol \"t\"))) (list (eq x t) (if x 1 2) (cond (x 'yes)) (booleanp x) (symbol-name x) (boundp x) (keywordp x)))",
        "(nil 1 yes nil \"t\" nil nil)",
    ),
    (
        "(let* ((str (copy-sequence \"abc\")) (s (make-symbol str))) (list (eq (symbol-name s) str) (eq (symbol-name s) (symbol-name s))))",
        "(t t)",
    ),
    (
        "(let* ((str (copy-sequence \"zz-probe-abc\")) (s (intern str))) (list (eq (symbol-name s) str) (eq (symbol-name s) (symbol-name s))))",
        "(t t)",
    ),
    (
        "(let* ((ob (obarray-make)) (str (copy-sequence \"zz-probe-abc2\")) (s (intern str ob))) (list (eq (symbol-name s) str) (eq (symbol-name s) (symbol-name s))))",
        "(t t)",
    ),
    (
        "(let ((k (make-symbol \":test\"))) (list (keywordp k) (condition-case e (make-hash-table k 'equal) (error (list 'ERR e)))))",
        "(nil (ERR (error \"Invalid argument list\" :test)))",
    ),
    (
        "(let ((k (make-symbol \":size\"))) (condition-case e (hash-table-size (make-hash-table k 10)) (error (list 'ERR e))))",
        "(ERR (error \"Invalid argument list\" :size))",
    ),
    (
        "(let* ((ob (obarray-make)) (f (intern \"foo\" ob))) (list (eq f 'foo) (memq f '(foo bar)) (memq 'foo (list f)) (symbol-name f) (equal f 'foo) (string= f 'foo)))",
        "(nil nil nil \"foo\" nil t)",
    ),
    (
        "(let ((h (make-symbol \"if\"))) (eval (list h t 1 2) t))",
        "(ERR (void-function if))",
    ),
    (
        "(let ((h (make-symbol \"quote\"))) (eval (list h 'a) t))",
        "(ERR (void-function quote))",
    ),
    (
        "(let ((h (make-symbol \"progn\"))) (eval (list h 1 2) t))",
        "(ERR (void-function progn))",
    ),
    (
        "(let ((h (make-symbol \"setq\"))) (eval (list h 'zzq 2) t))",
        "(ERR (void-function setq))",
    ),
    (
        "(progn (setq zzx (make-symbol \"t\")) (list (if zzx 'a 'b) (eq zzx t) (when zzx 1) (or zzx 5)))",
        "(a nil 1 t)",
    ),
    (
        "(let* ((ob (obarray-make)) (n (intern \"nil\" ob))) (list (null n) (eq n nil) (if n 1 2) (symbol-name n) (keywordp (intern \":k\" ob)) (boundp (intern \":k\" ob))))",
        "(nil nil 1 \"nil\" nil nil)",
    ),
    (
        "(let* ((n (string ?q #x1f ?7))) (list (eq (read n) (read n)) (length (symbol-name (read n)))))",
        "(t 1)",
    ),
    (
        "(let* ((n (concat \"(setq q\" (string #x1f) \"z 4)\"))) (eval (read n) t) (symbol-value (intern (concat \"q\" (string #x1f) \"z\"))))",
        "(ERR (void-variable z))",
    ),
    (
        "(let* ((ob (obarray-make)) (n (string ?a #x1f ?5))) (list (eq (intern n ob) (intern n ob)) (and (intern-soft n ob) t)))",
        "(t t)",
    ),
    (
        "(let* ((ob (obarray-make)) (n (string ?a #x1e ?5))) (list (eq (intern n ob) (intern n ob)) (and (intern-soft n ob) t) (length (symbol-name (intern n ob)))))",
        "(t t 3)",
    ),
    (
        "(let* ((n (unibyte-string 200 201)) (s (make-symbol n))) (list (eq (symbol-name s) n) (multibyte-string-p (symbol-name s)) (length (symbol-name s))))",
        "(t nil 2)",
    ),
    (
        "(let* ((n (propertize \"pn\" 'face 'bold)) (s (make-symbol n))) (list (eq (symbol-name s) n) (get-text-property 0 'face (symbol-name s))))",
        "(t bold)",
    ),
    (
        "(let* ((s (make-symbol \"nil\")) (p (position-symbol s 3))) (list (symbol-with-pos-p p) (eq (bare-symbol p) s) (let ((symbols-with-pos-enabled t)) (list (eq p s) (eq p nil) (null p)))))",
        "(t t (t nil nil))",
    ),
    (
        "(let ((s (make-symbol \"if\"))) (list (special-form-p s) (fboundp s) (special-form-p 'if) (macrop s)))",
        "(nil nil t nil)",
    ),
    (
        "(let* ((ob (obarray-make)) (s (intern \"car\" ob))) (list (fboundp s) (condition-case e (funcall s '(1)) (error (car e)))))",
        "(nil void-function)",
    ),
    (
        "(mapcar (lambda (n) (condition-case e (funcall (make-symbol n) 1) (error (car e)))) '(\"identity\" \"ignore\" \"list\" \"1+\" \"symbolp\" \"null\" \"bufferp\"))",
        "(void-function void-function void-function void-function void-function void-function void-function)",
    ),
    (
        "(let ((h (make-symbol \"t\")) (r nil)) (defvar zz-hk nil) (setq zz-hk (list h)) (fset h (lambda () (push 'ran r))) (run-hooks 'zz-hk) r)",
        "(ran)",
    ),
    (
        "(catch 'zztag (catch (make-symbol \"zztag\") (throw 'zztag 7)))",
        "7",
    ),
    (
        "(progn (provide 'zz-feat) (featurep (make-symbol \"zz-feat\")))",
        "nil",
    ),
    (
        "(progn (put 'zz-prop 'a 1) (get (make-symbol \"zz-prop\") 'a))",
        "nil",
    ),
    (
        "(condition-case e (encode-coding-string \"a\" (make-symbol \"utf-8\")) (error (car e)))",
        "coding-system-error",
    ),
    (
        "(condition-case e (face-attribute (make-symbol \"default\") :height) (error (car e)))",
        "error",
    ),
    (
        "(list (charsetp (make-symbol \"ascii\")) (coding-system-p (make-symbol \"utf-8\")) (facep (make-symbol \"default\")) (keymapp (make-symbol \"global-map\")) (bufferp (make-symbol \"x\")))",
        "(nil nil nil nil nil)",
    ),
    (
        "(condition-case e (hash-table-test (make-hash-table :test (make-symbol \"equal\"))) (error e))",
        "(error \"Invalid hash table test\" equal)",
    ),
    (
        "(condition-case e (sort (list 3 1 2) (make-symbol \":reverse\") t) (error (car e)))",
        "error",
    ),
    (
        "(condition-case e (plist-get (list (make-symbol \":a\") 1) :a) (error (car e)))",
        "nil",
    ),
    (
        "(list (event-modifiers (make-symbol \"C-x\")) (event-basic-type (make-symbol \"C-x\")))",
        "((control) nil)",
    ),
    (
        "(let ((m (make-sparse-keymap)) (u (make-symbol \"f5\"))) (define-key m [f5] 'forward-char) (list (lookup-key m (vector u)) (lookup-key m [f5])))",
        "(forward-char forward-char)",
    ),
    (
        "(condition-case e (window-parameter nil (make-symbol \"quit-restore\")) (error (car e)))",
        "nil",
    ),
    (
        "(condition-case e (signal (make-symbol \"quit\") nil) (quit 'quit) (t (list 'other)))",
        "(other)",
    ),
    (
        "(let ((s (make-symbol \"car\"))) (fset s (symbol-function 'car)) (funcall s '(1)))",
        "1",
    ),
    (
        "(let ((s (make-symbol \"car\"))) (fset s (symbol-function 'car)) (condition-case e (funcall s) (error e)))",
        "(wrong-number-of-arguments #<subr car> 0)",
    ),
    (
        "(progn (fset 'zz-mycar (symbol-function 'car)) (condition-case e (funcall 'zz-mycar) (error e)))",
        "(wrong-number-of-arguments #<subr car> 0)",
    ),
    (
        "(let ((s (make-symbol \"car\"))) (fset s (symbol-function 'car)) (condition-case e (eval (list s) t) (error e)))",
        "(wrong-number-of-arguments car 0)",
    ),
    (
        "(let ((s (make-symbol \"car\"))) (fset s (symbol-function 'car)) (condition-case e (funcall s 1) (error e)))",
        "(wrong-type-argument listp 1)",
    ),
    (
        "(let ((s (make-symbol \"car\"))) (fset s (symbol-function 'car)) (condition-case e (funcall (byte-compile `(lambda () (,s 1)))) (error e)))",
        "(wrong-type-argument listp 1)",
    ),
    (
        "(let ((k (make-symbol \":a\"))) (list (plist-get (list :a 1) k) (plist-get (list k 2) :a) (plist-get (list k 3) k)))",
        "(nil nil 3)",
    ),
    (
        "(let ((f (make-symbol \"face\"))) (list (get-text-property 0 'face (propertize \"a\" f 'bold)) (get-text-property 0 f (propertize \"a\" f 'bold))))",
        "(nil bold)",
    ),
    (
        "(let ((x (make-symbol \"t\"))) (eval `(cond (,x 'yes) (t 'no)) t))",
        "(ERR (void-variable t))",
    ),
    (
        "(let ((s (make-symbol \"error\"))) (put s 'error-conditions '(error)) (condition-case e (signal s '(1)) (error (list (eq (car e) s) (error-message-string e)))))",
        "(t \"peculiar error: 1\")",
    ),
    (
        "(let ((s (make-symbol \"zzdv\"))) (eval `(defvar ,s 3) t) (list (special-variable-p s) (symbol-value s)))",
        "(t 3)",
    ),
    (
        "(let ((x (make-symbol \"t\"))) (with-temp-buffer (setq-local zz-h2 (list x)) (fset x (lambda () (setq zz-ran 1))) (setq zz-ran 0) (run-hooks 'zz-h2) zz-ran))",
        "1",
    ),
    (
        "(let ((a (make-symbol \"b\")) (b (make-symbol \"a\"))) (mapcar #'symbol-name (sort (list a b 'a) (lambda (x y) (string< x y)))))",
        "(\"a\" \"a\" \"b\")",
    ),
    (
        "(let ((s (make-symbol \"car\"))) (list (intern-soft s) (intern-soft 'car) (intern-soft (make-symbol \"zz-nope\"))))",
        "(nil car nil)",
    ),
    (
        "(progn (intern \"zz-uu\") (let ((s (make-symbol \"zz-uu\"))) (list (unintern s obarray) (and (intern-soft \"zz-uu\") t))))",
        "(nil t)",
    ),
    (
        "(let ((s (make-symbol \"x\"))) (list (symbol-name s) (equal s 'x) (string= s \"x\")))",
        "(\"x\" nil t)",
    ),
    (
        "(let ((s (make-symbol \"t\"))) (eval `(let ((,s 5)) ,s) t))",
        "5",
    ),
    (
        "(let ((s (make-symbol \"nil\"))) (eval `(progn (setq ,s 6) ,s) t))",
        "6",
    ),
    (
        "(let ((s (make-symbol \"last-command\"))) (set s 'zz) (list (symbol-value s) (eq last-command 'zz)))",
        "(zz nil)",
    ),
    (
        "(let ((h (make-hash-table :test 'eq)) (s (make-symbol \"x\"))) (puthash s 1 h) (puthash 'x 2 h) (list (gethash s h) (gethash 'x h)))",
        "(1 2)",
    ),
    (
        "(let* ((ob (obarray-make)) (n 0)) (intern \"a\" ob) (intern \"b\" ob) (unintern \"a\" ob) (intern \"a\" ob) (mapatoms (lambda (_) (setq n (1+ n))) ob) n)",
        "2",
    ),
    (
        "(let* ((ob (obarray-make)) (a (intern \"a\" ob))) (set a 1) (unintern \"a\" ob) (let ((a2 (intern \"a\" ob))) (list (eq a a2) (boundp a2) (symbol-value a))))",
        "(nil nil 1)",
    ),
    (
        "(let ((i (make-symbol \"invisible\"))) (with-temp-buffer (insert (propertize \"ab\" i t)) (list (invisible-p 1) (get-text-property 1 i) (progn (put-text-property 1 2 'invisible t) (invisible-p 1)))))",
        "(nil t t)",
    ),
    (
        "(let ((q (make-symbol \"quit\"))) (condition-case nil (eval `(condition-case nil (signal 'quit nil) (,q 'caught)) t) (quit 'escaped)))",
        "escaped",
    ),
    (
        "(let ((er (make-symbol \"error\"))) (condition-case nil (eval `(condition-case nil (signal 'error '(1)) (,er 'caught)) t) (error 'escaped)))",
        "escaped",
    ),
    (
        "(let* ((ob (obarray-make)) (k (intern \":k\" ob))) (list (keywordp k) (keywordp (make-symbol \":k\")) (keywordp :k) (boundp k) (eq k :k)))",
        "(nil nil t nil nil)",
    ),
    (
        "(let ((old (intern \":zz-d14-k\"))) (unintern old obarray) (let ((new (intern \":zz-d14-k\"))) (list (keywordp old) (keywordp new) (eq old new) (symbol-value old) (eq (symbol-value new) new))))",
        "(nil t nil :zz-d14-k t)",
    ),
];

/// Uninterned `&rest', `&optional', `lambda', `macro', `autoload',
/// `declare' and `interactive' in the places where the symbols of those
/// names are keywords: lambda lists interpreted and byte-compiled, with
/// lexical and dynamic binding, and the heads of functions and their
/// bodies.
const LAMBDA_LIST_ANSWERS: &[(&str, &str)] = &[
    (
        "(let ((h (make-symbol \"lambda\"))) (funcall (list h '(x) 'x) 3))",
        "(ERR (invalid-function (lambda (x) x)))",
    ),
    (
        "(let ((h (make-symbol \"lambda\"))) (functionp (list h '(x) 'x)))",
        "nil",
    ),
    (
        "(let ((r (make-symbol \"&rest\"))) (funcall (eval (list 'lambda (list 'a r 'b) '(list a b)) t) 1 2))",
        "(ERR (wrong-number-of-arguments #[(a &rest b) ((list a b)) (t)] 2))",
    ),
    (
        "(let ((r (make-symbol \"&optional\"))) (funcall (eval (list 'lambda (list 'a r 'b) '(list a b)) t) 1 2 3))",
        "(1 3)",
    ),
    (
        "(let ((n (make-symbol \"nil\"))) (condition-case e (funcall (eval (list 'lambda n 1) t)) (error (car e))))",
        "cl-assertion-failed",
    ),
    (
        "(let ((d (make-symbol \"declare\"))) (condition-case e (funcall (eval (list 'lambda nil (list d '(indent 1)) 5) t)) (error (car e))))",
        "void-function",
    ),
    (
        "(let ((i (make-symbol \"interactive\"))) (list (interactive-form (list 'lambda nil (list i))) (commandp (list 'lambda nil (list i)))))",
        "(nil nil)",
    ),
    (
        "(let ((s (make-symbol \"zzauto\"))) (fset s '(autoload \"zz-no-such-file\")) (condition-case e (funcall s) (error (car e))))",
        "file-missing",
    ),
    (
        "(let ((s (make-symbol \"zzm\")) (m (make-symbol \"macro\"))) (fset s (cons m (lambda (x) (list 'quote x)))) (list (macrop s) (macrop (cons m #'ignore)) (macrop (cons 'macro #'ignore)) (condition-case e (eval (list s 1) t) (error (car e)))))",
        "(nil nil t invalid-function)",
    ),
    (
        "(let ((s (make-symbol \"zzf\")) (a (make-symbol \"autoload\"))) (fset s (list a \"zz-no-such-file\")) (list (autoloadp (list a \"x\")) (autoloadp (list 'autoload \"x\")) (condition-case e (funcall s) (error (car e)))))",
        "(nil t invalid-function)",
    ),
    (
        "(let ((i (make-symbol \"interactive\"))) (list (commandp (list 'lambda nil (list i))) (commandp (list 'lambda nil (list 'interactive))) (interactive-form (eval (list 'function (list 'lambda nil (list i) 1)) t))))",
        "(nil t nil)",
    ),
    (
        "(let ((d (make-symbol \"declare\"))) (condition-case e (funcall (eval (list 'lambda nil (list d '(indent 1)) 5) t)) (error (car e))))",
        "void-function",
    ),
    (
        "(let ((r (make-symbol \"&rest\"))) (condition-case e (funcall (let ((lexical-binding nil)) (byte-compile (list 'lambda (list 'a r 'b) '(list a b)))) 1 2) (error (car e))))",
        "wrong-number-of-arguments",
    ),
    (
        "(let ((r (make-symbol \"&rest\"))) (funcall (let ((lexical-binding nil)) (byte-compile (list 'lambda (list 'a r 'b) '(list a b)))) 1 2 3))",
        "(1 3)",
    ),
    (
        "(let ((r (make-symbol \"&optional\"))) (condition-case e (funcall (let ((lexical-binding nil)) (byte-compile (list 'lambda (list 'a r 'b) '(list a b)))) 1 2 3) (error (car e))))",
        "(1 3)",
    ),
    (
        "(let ((r (make-symbol \"&rest\"))) (condition-case e (funcall (let ((lexical-binding t)) (byte-compile (list 'lambda (list 'a r 'b) '(list a b)))) 1 2) (error (car e))))",
        "wrong-number-of-arguments",
    ),
    (
        "(let ((r (make-symbol \"&optional\"))) (condition-case e (funcall (let ((lexical-binding t)) (byte-compile (list 'lambda (list 'a r 'b) '(list a b)))) 1 2 3) (error (car e))))",
        "(1 3)",
    ),
    (
        "(funcall (let ((lexical-binding nil)) (byte-compile (list 'lambda (list 'a '&rest 'b) '(list a b)))) 1 2 3)",
        "(1 (2 3))",
    ),
    (
        "(let ((g (make-symbol \"x\"))) (funcall (let ((lexical-binding nil)) (byte-compile (list 'lambda (list g) (list 'list g)))) 7))",
        "(7)",
    ),
    (
        "(let ((r (make-symbol \"&rest\"))) (condition-case e (funcall (eval (list 'function (list 'lambda (list 'a r 'b) '(list a b))) nil) 1 2) (error (car e))))",
        "wrong-number-of-arguments",
    ),
    (
        "(let ((r (make-symbol \"&optional\"))) (funcall (eval (list 'function (list 'lambda (list 'a r 'b) '(list a b))) nil) 1 2 3))",
        "(1 3)",
    ),
];

/// Uninterned and private symbols printed: `#:' under `print-gensym',
/// with `print-circle', as `quote' and `function', read back, and named
/// by a string changed since or holding a control character.
const PRINTED_ANSWERS: &[(&str, &str)] = &[
    (
        "(let ((s (make-symbol \"foo\")) (print-gensym t)) (list (prin1-to-string s) (prin1-to-string (list s s)) (let ((print-circle t)) (prin1-to-string (list s s)))))",
        "(\"#:foo\" \"(#:foo #:foo)\" \"(#1=#:foo #1#)\")",
    ),
    (
        "(let ((s (make-symbol \"foo\")) (print-gensym nil)) (list (prin1-to-string s) (format \"%s\" s) (format \"%S\" s)))",
        "(\"foo\" \"foo\" \"foo\")",
    ),
    (
        "(let ((print-gensym t)) (list (prin1-to-string (make-symbol \"\")) (prin1-to-string (make-symbol \"a b\")) (prin1-to-string (make-symbol \"1\")) (prin1-to-string (make-symbol \"nil\"))))",
        "(\"#:\" \"#:a\\\\ b\" \"#:\\\\1\" \"#:nil\")",
    ),
    (
        "(let* ((ob (obarray-make)) (f (intern \"foo\" ob)) (print-gensym t)) (list (prin1-to-string f) (prin1-to-string (intern \"nil\" ob)) (intern-soft \"foo\" ob) (eq (intern-soft \"foo\" ob) f)))",
        "(\"#:foo\" \"#:nil\" foo t)",
    ),
    (
        "(let* ((n (string ?a #x1f ?5)) (s (make-symbol n))) (list (length (symbol-name s)) (eq (symbol-name s) n) (string= s n) (format \"%s\" s) (length (format \"%s\" s)) (length (prin1-to-string s))))",
        "(3 t t \"a\u{1f}5\" 3 4)",
    ),
    (
        "(let* ((s (make-symbol \"λx\"))) (list (symbol-name s) (multibyte-string-p (symbol-name s)) (prin1-to-string s)))",
        "(\"λx\" t \"λx\")",
    ),
    (
        "(let ((print-gensym t)) (list (format \"%S\" (make-symbol \"a(b\")) (format \"%S\" (make-symbol \"-1.5\")) (format \"%S\" (make-symbol \"?a\"))))",
        "(\"#:a\\\\(b\" \"#:\\\\-1.5\" \"#:\\\\?a\")",
    ),
    (
        "(let ((q (make-symbol \"quote\")) (f (make-symbol \"function\"))) (list (prin1-to-string (list q 'a)) (prin1-to-string (list f 'a)) (prin1-to-string (list 'quote 'a)) (prin1-to-string (list 'function 'a))))",
        "(\"(quote a)\" \"(function a)\" \"'a\" \"#'a\")",
    ),
    (
        "(let* ((ob (obarray-make)) (a (intern \"a\" ob)) (print-gensym t)) (unintern a ob) (list (prin1-to-string a) (prin1-to-string (intern \"a\" ob)) (eq a (intern \"a\" ob))))",
        "(\"#:a\" \"#:a\" nil)",
    ),
    (
        "(let* ((str (copy-sequence \"abc\")) (s (make-symbol str))) (aset str 0 ?z) (list (symbol-name s) (eq (symbol-name s) str) (let ((print-gensym t)) (prin1-to-string s)) (format \"%s\" s)))",
        "(\"zbc\" t \"#:zbc\" \"zbc\")",
    ),
    (
        "(let ((a (make-symbol \"g\")) (b (make-symbol \"g\"))) (list (eq a b) (equal a b) (string= a b) (let ((print-gensym t) (print-circle t)) (prin1-to-string (list a b a b)))))",
        "(nil nil t \"(#1=#:g #2=#:g #1# #2#)\")",
    ),
    (
        "(let ((print-gensym t)) (list (prin1-to-string (read \"#:x\")) (eq (read \"#:x\") (read \"#:x\")) (symbol-name (read \"#:\")) (prin1-to-string (car (read-from-string \"(#1=#:y #1#)\")))))",
        "(\"#:x\" nil \"\" \"(#:y #:y)\")",
    ),
];

#[test]
fn uninterned_and_private_symbols_are_not_the_symbols_of_their_names() {
    assert_gnu_answers(SAME_NAME_ANSWERS);
}

#[test]
fn uninterned_lambda_list_keywords_and_heads_are_not_keywords() {
    assert_gnu_answers(LAMBDA_LIST_ANSWERS);
}

#[test]
fn uninterned_and_private_symbols_print_as_gnu_does() {
    assert_gnu_answers(PRINTED_ANSWERS);
}

/// The name of an uninterned symbol is its string as it is when it is
/// read: the key `json-serialize' writes for one whose name `aset'
/// changed after `make-symbol', and the name `#:' reads with a control
/// character quoted in it.  Each answered otherwise while every such
/// symbol was made with a host text of the name it had then.
const NAMED_AS_THE_STRING_IS_ANSWERS: &[(&str, &str)] = &[
    (
        "(let* ((str (copy-sequence \"abc\")) (s (make-symbol str))) (aset str 0 ?z) (json-serialize (list (cons s 1))))",
        "\"{\\\"zbc\\\":1}\"",
    ),
    (
        "(let ((s (read (concat \"#:a\\\\\" (string #x1f) \"b\")))) (list (length (symbol-name s)) (symbol-name s)))",
        "(3 \"a\u{1f}b\")",
    ),
];

#[test]
fn uninterned_symbols_are_named_as_their_strings_are() {
    assert_gnu_answers(NAMED_AS_THE_STRING_IS_ANSWERS);
}

/// Helpers of the tables below, each defined by a first row.  `zz-pair'
/// uninterns the symbol of a name from the initial obarray and interns
/// the name again: the old symbol and the new one, two objects of one
/// name, neither marked as an uninterned symbol of `make-symbol' is.
/// `zz-messages' is a function's value with what it logged.  `zz-both'
/// runs a function on an uninterned symbol of a name and on an interned
/// symbol, each in its own buffer.
const TWIN_HELPERS: &[(&str, &str)] = &[
    (
        "(defalias 'zz-pair (lambda (name) (let ((old (intern name))) (unintern name obarray) (cons old (intern name)))))",
        "zz-pair",
    ),
    (
        "(defalias 'zz-messages (lambda (body) (let ((start (with-current-buffer (messages-buffer) (point-max))) (inhibit-message t)) (list (funcall body) (with-current-buffer (messages-buffer) (buffer-substring start (point-max)))))))",
        "zz-messages",
    ),
    (
        "(defalias 'zz-both (lambda (name body) (list (with-temp-buffer (funcall body (make-symbol name))) (with-temp-buffer (funcall body (intern (concat \"zz-s4-\" name)))))))",
        "zz-both",
    ),
];

/// eval.c:let_shadows_buffer_binding_p asks whether SYMBOL itself is
/// let-bound in the current buffer (`symbol == let_bound_symbol'), and
/// default_toplevel_binding looks for SYMBOL's own record: a `let' of
/// another symbol of that name, an uninterned twin of `fill-column' or
/// the symbol interned after an `unintern', shadows nothing of this
/// one.  Seen in `make-local-variable''s "while locally let-bound"
/// message, in `makunbound' of an automatically local variable, in
/// `defvar' under a `let' that saved no value, and in what the watchers
/// of the old `fill-column' are told of a `set'.
const LET_OF_THE_SYMBOL_ANSWERS: &[(&str, &str)] = &[
    (
        "(with-temp-buffer (let ((s (make-symbol \"fill-column\"))) (set-default s 'sd) (make-variable-buffer-local s) (list (zz-messages (lambda () (let ((fill-column 30)) (make-local-variable s) (list (symbol-value s) (local-variable-p s))))) (zz-messages (lambda () (kill-local-variable s) (eval `(let ((,s 'let)) (make-local-variable ',s) (list ,s (local-variable-p ',s))) nil))))))",
        "(((sd t) \"\") ((let t) \"Making fill-column buffer-local while locally let-bound!\n\"))",
    ),
    (
        "(with-temp-buffer (let ((s (make-symbol \"fill-column\"))) (set-default s 'sd) (make-variable-buffer-local s) (list (let ((fill-column 30)) (makunbound s) (list (boundp s) (default-boundp s) (local-variable-p s) fill-column)) (boundp s) (default-value s) fill-column)))",
        "((nil t t 30) nil sd 70)",
    ),
    (
        "(with-temp-buffer (let ((s (make-symbol \"fill-column\")) log) (set-default s 'sd) (make-variable-buffer-local s) (add-variable-watcher 'fill-column (lambda (_s new op where) (push (list new op (bufferp where)) log))) (unwind-protect (list (eval `(let ((,s 'let)) (set 'fill-column 52) (list fill-column (local-variable-p 'fill-column) (= (default-value 'fill-column) 52) ,s)) nil) (nreverse log)) (remove-variable-watcher 'fill-column (car (get-variable-watchers 'fill-column))))))",
        "((52 t nil let) ((52 set t)))",
    ),
    (
        "(let ((s (make-symbol \"zz-s4-void\"))) (set-default s 'sd) (list (eval `(progn (defvar zz-s4-void) (let ((zz-s4-void 'let)) (defvar ,s 'init) (list (symbol-value ',s) zz-s4-void))) nil) (symbol-value s) (boundp 'zz-s4-void)))",
        "((sd let) sd nil)",
    ),
    (
        "(with-temp-buffer (let* ((p (zz-pair \"zz-s4-p1\")) (o (car p)) (n (cdr p))) (set-default o 'od) (set-default n 'nd) (make-variable-buffer-local n) (zz-messages (lambda () (eval `(let ((,n 'let)) (make-local-variable ',o) (list ,n (symbol-value ',o) (local-variable-p ',o) (local-variable-p ',n))) nil)))))",
        "((let od t nil) \"\")",
    ),
    (
        "(with-temp-buffer (let* ((p (zz-pair \"zz-s4-p2\")) (o (car p))) (set-default o 'od) (make-variable-buffer-local o) (zz-messages (lambda () (eval `(let ((,o 'let)) (make-local-variable ',o) (list (symbol-value ',o) (local-variable-p ',o))) nil)))))",
        "((let t) \"Making zz-s4-p2 buffer-local while locally let-bound!\n\")",
    ),
    (
        "(with-temp-buffer (let* ((p (zz-pair \"zz-s4-p3\")) (o (car p)) (n (cdr p))) (set-default o 'od) (set-default n 'nd) (make-variable-buffer-local o) (make-variable-buffer-local n) (list (eval `(let ((,n 'let)) (makunbound ',o) (list (boundp ',o) (default-boundp ',o) (local-variable-p ',o) ,n)) nil) (boundp o) (default-boundp o) (local-variable-p o) (symbol-value n))))",
        "((nil t t let) nil t t nd)",
    ),
    (
        "(with-temp-buffer (let* ((p (zz-pair \"zz-s4-p4\")) (o (car p))) (set-default o 'od) (make-variable-buffer-local o) (list (eval `(let ((,o 'let)) (makunbound ',o) (list (boundp ',o) (default-boundp ',o) (local-variable-p ',o))) nil) (boundp o) (default-boundp o) (local-variable-p o))))",
        "((nil nil nil) t t nil)",
    ),
    (
        "(let* ((p (zz-pair \"zz-s4-p5\")) (o (car p)) (n (cdr p))) (set-default o 'od) (list (eval `(progn (defvar ,n) (let ((,n 'let)) (defvar ,o 'init) (list (symbol-value ',o) ,n))) nil) (symbol-value o) (boundp n) (and (boundp n) (symbol-value n))))",
        "((od let) od nil nil)",
    ),
    (
        "(let* ((p (zz-pair \"zz-s4-p6\")) (o (car p))) (list (eval `(progn (defvar ,o) (let ((,o 'let)) (defvar ,o 'init) (symbol-value ',o))) nil) (boundp o) (and (boundp o) (symbol-value o))))",
        "(let t init)",
    ),
    (
        "(with-temp-buffer (let* ((p (zz-pair \"fill-column\")) (o (car p)) (n (cdr p)) log) (set-default n 'nd) (make-variable-buffer-local n) (add-variable-watcher o (lambda (_s new op where) (push (list new op (bufferp where)) log))) (list (eval `(let ((,n 'let)) (set ',o 52) (list (symbol-value ',o) (local-variable-p ',o) (default-value ',o))) nil) (nreverse log) (symbol-value o) (default-value o))))",
        "((52 t 70) ((52 set t)) 52 70)",
    ),
];

#[test]
fn a_let_of_a_symbol_shadows_no_other_symbol_of_its_name() {
    assert_gnu_answers(&[TWIN_HELPERS, LET_OF_THE_SYMBOL_ANSWERS].concat());
}

/// A `let' of a buffer-local binding is the symbol's: thread.c's
/// unbind_for_thread_switch and rebind_for_thread_switch take it out
/// and put it back with the symbol the specpdl entry holds, and
/// data.c:buffer_local_value reads the symbol it is given.  An
/// uninterned symbol's local `let' is seen by its own thread and not by
/// another, and of two symbols of one name each keeps its own binding;
/// the old `text-conversion-style', uninterned, is still the buffer's
/// field.
const LOCAL_LET_OF_THE_SYMBOL_ANSWERS: &[(&str, &str)] = &[
    (
        "(zz-both \"fill-column\" (lambda (s) (set-default s 'default) (set (make-local-variable s) 'old) (let* ((here (current-buffer)) seen (th (make-thread (lambda () (with-current-buffer here (setq seen (symbol-value s))))))) (list (eval `(let ((,s 'let)) (thread-join ,th) ,s) nil) seen (symbol-value s)))))",
        "((let old old) (let old old))",
    ),
    (
        "(zz-both \"default-directory\" (lambda (s) (make-local-variable s) (let* ((here (current-buffer)) seen (th (make-thread (lambda () (with-current-buffer here (setq seen (list (boundp s) (local-variable-p s)))))))) (list (eval `(let ((,s 'let)) (thread-join ,th) ,s) nil) seen (boundp s)))))",
        "((let (nil t) nil) (let (nil t) nil))",
    ),
    (
        "(zz-both \"buffer-file-name\" (lambda (s) (set-default s 'default) (set (make-local-variable s) 'old) (let* ((here (current-buffer)) (th (make-thread (lambda () (with-current-buffer here (set s 'thread)))))) (list (eval `(let ((,s 'let)) (thread-join ,th) ,s) nil) (symbol-value s) (default-value s)))))",
        "((let thread default) (let thread default))",
    ),
    (
        "(with-temp-buffer (let* ((p (zz-pair \"zz-s4-p7\")) (o (car p)) (n (cdr p))) (set-default o 'od) (set-default n 'nd) (set (make-local-variable o) 'ol) (set (make-local-variable n) 'nl) (let* ((here (current-buffer)) seen (th (make-thread (lambda () (with-current-buffer here (setq seen (list (symbol-value o) (symbol-value n)))))))) (list (eval `(progn (defvar ,o) (let ((,o 'let)) (thread-join ,th) (list (symbol-value ',o) (symbol-value ',n)))) nil) seen (symbol-value o) (symbol-value n)))))",
        "((let nl) (ol nl) ol nl)",
    ),
    (
        "(zz-both \"mode-name\" (lambda (s) (set-default s 'default) (set (make-local-variable s) 'old) (list (eval `(let ((,s 'let)) (kill-local-variable ',s) (set (make-local-variable ',s) 'remade)) nil) (symbol-value s) (progn (kill-local-variable s) (make-local-variable s) (makunbound s) (list (eval `(let ((,s 'let2)) ,s) nil) (boundp s) (local-variable-p s))))))",
        "((remade old (let2 nil t)) (remade old (let2 nil t)))",
    ),
    (
        "(with-temp-buffer (let* ((p (zz-pair \"text-conversion-style\")) (o (car p)) (n (cdr p))) (list (boundp o) (boundp n) (symbol-value o) (buffer-local-value o (current-buffer)) (condition-case e (buffer-local-value n (current-buffer)) (error e)) (progn (set-default n 'nd) (make-variable-buffer-local n) (eval `(let ((,n 'let)) (makunbound ',o) (list (boundp ',o) (local-variable-p ',o) ,n)) nil)) (boundp o) (symbol-value n))))",
        "(t nil nil nil (void-variable text-conversion-style) (nil nil let) nil nd)",
    ),
];

#[test]
fn a_buffer_local_let_follows_its_symbol_across_threads() {
    assert_gnu_answers(&[TWIN_HELPERS, LOCAL_LET_OF_THE_SYMBOL_ANSWERS].concat());
}

/// data.c:find_symbol_value, Fmakunbound and
/// Finternal_make_var_non_special, and eval.c:eval_sub of a symbol with
/// position, work on the symbol they are given.  An uninterned twin of
/// a C variable's name is no C variable and has its own value, plist
/// and special flag; a C variable whose symbol was uninterned is still
/// that symbol's, not that of the one interned after it under the name;
/// a positioned symbol evaluates to the value of its bare symbol,
/// uninterned or not.
const VALUE_OF_THE_SYMBOL_ANSWERS: &[(&str, &str)] = &[
    (
        "(zz-both \"fill-column\" (lambda (s) (eval `(defvar ,s 1) nil) (list (special-variable-p s) (internal-make-var-non-special s) (special-variable-p s) (special-variable-p 'fill-column))))",
        "((t nil nil t) (t nil nil t))",
    ),
    (
        "(let* ((p (zz-pair \"zz-s4-p8\")) (o (car p)) (n (cdr p))) (eval `(progn (defvar ,o 1) (defvar ,n 2)) nil) (list (internal-make-var-non-special o) (special-variable-p o) (special-variable-p n)))",
        "(nil nil t)",
    ),
    (
        "(zz-both \"case-fold-search\" (lambda (s) (list (boundp s) (default-boundp s) (condition-case e (symbol-value s) (error e)) (progn (set-default s 'd) (set s 'v) (list (symbol-value s) (default-value s) (local-variable-p s) (eq case-fold-search t))) (progn (makunbound s) (list (boundp s) (default-boundp s) case-fold-search)) (symbol-plist s) (progn (put s 'zz 1) (list (get s 'zz) (get 'case-fold-search 'zz))))))",
        "((nil nil (void-variable case-fold-search) (v v nil t) (nil nil t) nil (1 nil)) (nil nil (void-variable zz-s4-case-fold-search) (v v nil t) (nil nil t) nil (1 nil)))",
    ),
    (
        "(let* ((s (make-symbol \"fill-column\")) (p (position-symbol s 3)) (symbols-with-pos-enabled t)) (set s 5) (list (eval p t) (eval (position-symbol 'fill-column 3) t) (eval p nil)))",
        "(5 70 5)",
    ),
    (
        "(let* ((s (make-symbol \"fill-column\")) (p (position-symbol s 3)) (symbols-with-pos-enabled t)) (condition-case e (eval p t) (error (list (car e) (symbol-with-pos-p (cadr e)) (eq (bare-symbol (cadr e)) s)))))",
        "(void-variable t t)",
    ),
    (
        "(let* ((s (make-symbol \"x\")) (p (position-symbol s 3)) (symbols-with-pos-enabled t)) (eval `(let ((,s 7)) ,p) t))",
        "7",
    ),
    (
        "(with-temp-buffer (let* ((s (make-symbol \"fill-column\")) (p (position-symbol s 3)) (symbols-with-pos-enabled t)) (set-default s 'd) (set (make-local-variable s) 'l) (list (eval p t) (with-temp-buffer (eval p t)))))",
        "(l d)",
    ),
    (
        "(let* ((pair (zz-pair \"zz-s4-p9\")) (old (car pair)) (new (cdr pair)) (symbols-with-pos-enabled t)) (set old 'o) (set new 'n) (list (eval (position-symbol old 1) t) (eval (position-symbol new 1) t)))",
        "(o n)",
    ),
    (
        "(let* ((s (make-symbol \"zz-alias\")) (symbols-with-pos-enabled t)) (defvaralias s 'fill-column) (eval (position-symbol s 1) t))",
        "70",
    ),
    (
        "(let ((symbols-with-pos-enabled t)) (list (eval (position-symbol nil 1) t) (eval (position-symbol t 1) t) (eval (position-symbol :k 1) t)))",
        "(nil t :k)",
    ),
    (
        "(let* ((p (zz-pair \"print-escape-newlines\")) (o (car p)) (n (cdr p))) (set o t) (list (boundp o) (boundp n) (prin1-to-string \"a\\nb\") (progn (set n 'new) (list (symbol-value o) (prin1-to-string \"a\\nb\"))) (progn (makunbound o) (list (boundp o) (boundp n) (symbol-value n)))))",
        "(t nil \"\\\"a\\\\nb\\\"\" (t \"\\\"a\\\\nb\\\"\") (nil t new))",
    ),
    (
        "(with-temp-buffer (let* ((p (zz-pair \"fill-column\")) (o (car p)) (n (cdr p))) (list (boundp o) (boundp n) (symbol-value o) (local-variable-if-set-p o) (local-variable-if-set-p n) (progn (set o 50) (list (symbol-value o) (local-variable-p o) (boundp n))) (progn (makunbound o) (list (boundp o) (boundp n))))))",
        "(t nil 70 t nil (50 t nil) (nil nil))",
    ),
    (
        "(with-temp-buffer (let* ((p (zz-pair \"case-fold-search\")) (o (car p)) (n (cdr p))) (list (boundp n) (symbol-value o) (progn (set o nil) (list (string-match \"A\" \"a\") (symbol-value o))) (progn (set n t) (list (string-match \"A\" \"a\") (symbol-value o) (symbol-value n))) (progn (makunbound o) (list (boundp o) (string-match \"A\" \"a\"))))))",
        "(nil t (nil nil) (nil nil t) (nil nil))",
    ),
];

#[test]
fn a_symbol_reads_and_unbinds_its_own_variable() {
    assert_gnu_answers(&[TWIN_HELPERS, VALUE_OF_THE_SYMBOL_ANSWERS].concat());
}

/// coding.c keeps a coding system as the symbol it was given and finds
/// it in Vcoding_system_hash_table, an `eq' table, by that symbol: the
/// uninterned twin of a coding system's name and the symbol interned
/// after an `unintern' are no coding system, while the uninterned old
/// symbol still is one -- through the checks, the string and region
/// conversions, the attributes, `write-region' and
/// `insert-file-contents', the terminal's coding, `md5' and the
/// encodability checks.  A coding system defined, or aliased, under an
/// uninterned symbol is one, as that symbol, everywhere.
const CODING_SYSTEM_OF_THE_SYMBOL_ANSWERS: &[(&str, &str)] = &[
    (
        "(progn (defvar zz-koi8 (let ((p (zz-pair \"koi8-r\"))) (list (car p) (cdr p) (make-symbol \"koi8-r\")))) (list (eq (car zz-koi8) (cadr zz-koi8)) (intern-soft \"koi8-r\")))",
        "(nil koi8-r)",
    ),
    (
        "(mapcar (lambda (s) (condition-case e (list (coding-system-p s) (check-coding-system s)) (error e))) zz-koi8)",
        "((t koi8-r) (coding-system-error koi8-r) (coding-system-error koi8-r))",
    ),
    (
        "(mapcar (lambda (s) (condition-case e (list (encode-coding-string \"аb\" s) (decode-coding-string \"\\301b\" s)) (error e))) zz-koi8)",
        "((\"\\301b\" #(\"аb\" 0 2 (charset koi8-r))) (coding-system-error koi8-r) (coding-system-error koi8-r))",
    ),
    (
        "(mapcar (lambda (s) (condition-case e (with-temp-buffer (insert \"а\") (encode-coding-region 1 2 s) (list (buffer-string) last-coding-system-used)) (error e))) zz-koi8)",
        "((\"\\301\" koi8-r) (coding-system-error koi8-r) (coding-system-error koi8-r))",
    ),
    (
        "(mapcar (lambda (s) (condition-case e (list (coding-system-type s) (coding-system-eol-type s) (coding-system-aliases s) (coding-system-get s :mime-charset) (coding-system-change-eol-conversion s 'dos)) (error e))) zz-koi8)",
        "((charset [cyrillic-koi8-unix cyrillic-koi8-dos cyrillic-koi8-mac] (cyrillic-koi8 koi8-r koi8 cp878) koi8-r cyrillic-koi8-dos) (coding-system-error koi8-r) (coding-system-error koi8-r))",
    ),
    (
        "(mapcar (lambda (s) (condition-case e (let ((f (make-temp-file \"zz-s4\"))) (unwind-protect (list (let ((coding-system-for-write s)) (with-temp-buffer (insert \"а\") (write-region nil nil f nil 0)) (with-temp-buffer (set-buffer-multibyte nil) (insert-file-contents-literally f) (buffer-string))) (let ((coding-system-for-read s)) (with-temp-buffer (insert-file-contents f) (list (buffer-string) buffer-file-coding-system)))) (delete-file f))) (error e))) zz-koi8)",
        "((\"\\301\" (#(\"а\" 0 1 (charset koi8-r)) cyrillic-koi8-unix)) (coding-system-error koi8-r) (coding-system-error koi8-r))",
    ),
    (
        "(mapcar (lambda (s) (condition-case e (progn (set-terminal-coding-system s) (prog1 (list (eq (terminal-coding-system) s) (terminal-coding-system)) (set-terminal-coding-system nil))) (error e))) zz-koi8)",
        "((t koi8-r) (coding-system-error koi8-r) (coding-system-error koi8-r))",
    ),
    (
        "(mapcar (lambda (s) (condition-case e (md5 \"а\" nil nil s) (error e))) zz-koi8)",
        "(\"194ab396eb68ebd68d476285b476abda\" (coding-system-error koi8-r) (coding-system-error koi8-r))",
    ),
    (
        "(mapcar (lambda (s) (condition-case e (list (encode-coding-char ?а s) (unencodable-char-position 0 2 s nil \"а一\") (check-coding-systems-region \"а一\" nil (list s))) (error e))) zz-koi8)",
        "((\"\\301\" 1 ((koi8-r 1))) (coding-system-error koi8-r) (coding-system-error koi8-r))",
    ),
    (
        "(let ((a (make-symbol \"zz-koi8-alias\"))) (define-coding-system-alias a 'cyrillic-koi8) (list (coding-system-p a) (encode-coding-string \"а\" a) (coding-system-change-eol-conversion a 'unix) (progn (set-terminal-coding-system a) (prog1 (eq (terminal-coding-system) a) (set-terminal-coding-system nil)))))",
        "(t \"\\301\" cyrillic-koi8-unix t)",
    ),
    (
        "(let ((s (make-symbol \"zz-gensym-coding\"))) (define-coding-system s \"doc\" :coding-type 'utf-8 :mnemonic ?Z) (list (coding-system-p s) (encode-coding-string \"aé\" s) (decode-coding-string \"a\\303\\251\" s) (coding-system-eol-type s) (eq (coding-system-base s) s) (coding-system-type s) (coding-system-change-eol-conversion s 'dos) (with-temp-buffer (insert \"é\") (encode-coding-region 1 2 s) (buffer-string)) (check-coding-systems-region \"é\" nil (list s))))",
        "(t \"a\\303\\251\" \"aé\" [zz-gensym-coding-unix zz-gensym-coding-dos zz-gensym-coding-mac] t utf-8 zz-gensym-coding-dos \"\\303\\251\" ((zz-gensym-coding 0)))",
    ),
    (
        "(let ((s (make-symbol \"zz-gensym-coding\")) (f (make-temp-file \"zz-s4\"))) (define-coding-system s \"doc\" :coding-type 'utf-8 :mnemonic ?Z) (unwind-protect (list (let ((coding-system-for-write s)) (with-temp-buffer (insert \"é\") (write-region nil nil f nil 0)) (with-temp-buffer (set-buffer-multibyte nil) (insert-file-contents-literally f) (buffer-string))) (let ((coding-system-for-read s)) (with-temp-buffer (insert-file-contents f) (list (buffer-string) (eq buffer-file-coding-system (aref (coding-system-eol-type s) 0)))))) (delete-file f)))",
        "(\"\\303\\251\" (\"é\" t))",
    ),
    (
        "(let ((s (make-symbol \"zz-gensym-coding\"))) (define-coding-system s \"doc\" :coding-type 'utf-8 :mnemonic ?Z) (set-terminal-coding-system s) (prog1 (eq (terminal-coding-system) s) (set-terminal-coding-system nil)))",
        "t",
    ),
    (
        "(let ((s (make-symbol \"zz-gensym-coding\")) (old (coding-system-priority-list))) (define-coding-system s \"doc\" :coding-type 'utf-8 :mnemonic ?Z) (unwind-protect (progn (set-coding-system-priority s) (list (eq (car (coding-system-priority-list)) s) (eq (car (detect-coding-string \"a\\303\\251\")) s))) (apply #'set-coding-system-priority old)))",
        "(t t)",
    ),
];

#[test]
fn a_coding_system_is_its_symbol_not_its_name() {
    assert_gnu_answers(&[TWIN_HELPERS, CODING_SYSTEM_OF_THE_SYMBOL_ANSWERS].concat());
}

/// charset.c's Vcharset_hash_table is an `eq' table too: the uninterned
/// twin of a charset's name and the symbol interned after an `unintern'
/// are no charset, the uninterned old symbol still is one, through
/// `charsetp', its plist, encoding and decoding a character, its map,
/// the priority list and an alias.
const CHARSET_OF_THE_SYMBOL_ANSWERS: &[(&str, &str)] = &[
    (
        "(progn (defvar zz-cyr (let ((p (zz-pair \"cyrillic-iso8859-5\"))) (list (car p) (cdr p) (make-symbol \"cyrillic-iso8859-5\")))) (list (eq (car zz-cyr) (cadr zz-cyr)) (intern-soft \"cyrillic-iso8859-5\")))",
        "(nil cyrillic-iso8859-5)",
    ),
    (
        "(mapcar (lambda (s) (condition-case e (list (charsetp s) (plist-get (charset-plist s) :short-name)) (error e))) zz-cyr)",
        "((t \"RHP of ISO/IEC 8859/5\") (wrong-type-argument charsetp cyrillic-iso8859-5) (wrong-type-argument charsetp cyrillic-iso8859-5))",
    ),
    (
        "(mapcar (lambda (s) (condition-case e (list (encode-char ?а s) (decode-char s 80) (make-char s #x50) (integerp (charset-id-internal s)) (char-charset ?а (list s))) (error e))) zz-cyr)",
        "((80 1072 1072 t cyrillic-iso8859-5) (wrong-type-argument charsetp cyrillic-iso8859-5) (wrong-type-argument charsetp cyrillic-iso8859-5))",
    ),
    (
        "(mapcar (lambda (s) (condition-case e (let (n) (map-charset-chars (lambda (r _) (push r n)) s) (list (length n) (get-charset-property s :short-name) (sort-charsets (list 'ascii s)))) (error e))) zz-cyr)",
        "((8 \"RHP of ISO/IEC 8859/5\" (ascii cyrillic-iso8859-5)) (wrong-type-argument charsetp cyrillic-iso8859-5) (wrong-type-argument charsetp cyrillic-iso8859-5))",
    ),
    (
        "(mapcar (lambda (s) (condition-case e (let ((old (charset-priority-list))) (unwind-protect (progn (set-charset-priority s) (eq (car (charset-priority-list)) s)) (apply #'set-charset-priority old))) (error e))) zz-cyr)",
        "(t (wrong-type-argument charsetp cyrillic-iso8859-5) (wrong-type-argument charsetp cyrillic-iso8859-5))",
    ),
    (
        "(mapcar (lambda (s) (condition-case e (let ((a (make-symbol \"zz-cyr-alias\"))) (define-charset-alias a s) (list (charsetp a) (encode-char ?а a))) (error e))) zz-cyr)",
        "((t 80) (wrong-type-argument charsetp cyrillic-iso8859-5) (wrong-type-argument charsetp cyrillic-iso8859-5))",
    ),
];

#[test]
fn a_charset_is_its_symbol_not_its_name() {
    assert_gnu_answers(&[TWIN_HELPERS, CHARSET_OF_THE_SYMBOL_ANSWERS].concat());
}

/// coding.c:raw_text_coding_system names the raw-text coding system by
/// Qraw_text, the symbol interned when Emacs started, whatever the
/// obarray holds under its name later: after an `unintern' of `raw-text'
/// a unibyte buffer still reads a file, a process's output and a
/// synchronous process's output as the raw-text subsidiary of the eol
/// type the coding gives, and a unibyte buffer is still written with it.
const RAW_TEXT_OF_ITS_SYMBOL_ANSWERS: &[(&str, &str)] = &[
    (
        "(progn (defvar zz-crlf (make-temp-file \"zz-s5\")) (let ((coding-system-for-write 'no-conversion)) (with-temp-file zz-crlf (insert \"a\\r\\nb\\r\\n\"))) (defvar zz-raw (zz-pair \"raw-text\")) (list (eq (car zz-raw) (cdr zz-raw)) (coding-system-p (cdr zz-raw)) (coding-system-p (car zz-raw))))",
        "(nil nil t)",
    ),
    (
        "(mapcar (lambda (c) (with-temp-buffer (set-buffer-multibyte nil) (let ((coding-system-for-read c)) (insert-file-contents zz-crlf)) (list (buffer-string) last-coding-system-used))) '(utf-8-dos utf-8-unix undecided-unix latin-1-dos))",
        "((\"a\nb\n\" raw-text-dos) (\"a\u{d}\nb\u{d}\n\" raw-text-unix) (\"a\u{d}\nb\u{d}\n\" raw-text-unix) (\"a\nb\n\" raw-text-dos))",
    ),
    (
        "(mapcar (lambda (c) (with-temp-buffer (set-buffer-multibyte nil) (let ((coding-system-for-read c)) (list (call-process \"printf\" nil t nil \"a\\\\r\\\\n\") (buffer-string) last-coding-system-used)))) '(nil utf-8-dos utf-8-unix))",
        "((0 \"a\u{d}\n\" raw-text-unix) (0 \"a\n\" raw-text-dos) (0 \"a\u{d}\n\" raw-text-unix))",
    ),
    (
        "(with-temp-buffer (set-buffer-multibyte nil) (let ((pr (start-process \"zz-s5\" (current-buffer) \"printf\" \"a\\\\r\\\\n\"))) (set-process-coding-system pr 'utf-8-dos 'utf-8) (set-process-sentinel pr #'ignore) (while (accept-process-output pr 10)) (list (buffer-string) last-coding-system-used)))",
        "(\"a\n\" raw-text-dos)",
    ),
    (
        "(let ((old (default-value 'buffer-file-coding-system)) (g (make-temp-file \"zz-s5\"))) (unwind-protect (progn (setq-default buffer-file-coding-system 'utf-8-dos) (with-temp-buffer (set-buffer-multibyte nil) (insert \"x\\n\") (write-region nil nil g nil 0) (list last-coding-system-used (with-temp-buffer (set-buffer-multibyte nil) (insert-file-contents-literally g) (buffer-string))))) (setq-default buffer-file-coding-system old) (delete-file g)))",
        "(raw-text-dos \"x\u{d}\n\")",
    ),
    (
        "(progn (delete-file zz-crlf) (list (coding-system-base (car zz-raw)) (coding-system-eol-type (car zz-raw))))",
        "(raw-text [raw-text-unix raw-text-dos raw-text-mac])",
    ),
];

#[test]
fn a_unibyte_buffer_reads_and_writes_as_the_raw_text_of_its_symbol() {
    assert_gnu_answers(&[TWIN_HELPERS, RAW_TEXT_OF_ITS_SYMBOL_ANSWERS].concat());
}

/// files.c's DECODE_SYSTEM through code_convert_string checks
/// `locale-coding-system' with CHECK_CODING_SYSTEM: t, a symbol, is no
/// coding system (`coding-system-error'), and a symbol with position,
/// while symbols-with-pos-enabled, is its symbol.
const LOCALE_CODING_OF_A_SYMBOL_ANSWERS: &[(&str, &str)] = &[
    (
        "(let ((locale-coding-system t)) (file-attributes \"/tmp\" 'string))",
        "(ERR (coding-system-error t))",
    ),
    (
        "(let ((symbols-with-pos-enabled t)) (let ((locale-coding-system (position-symbol 'utf-8 1))) (car (file-attributes \"/tmp\" 'string))))",
        "t",
    ),
    (
        "(let ((locale-coding-system 'utf-8)) (car (file-attributes \"/tmp\" 'string)))",
        "t",
    ),
    (
        "(let ((locale-coding-system 'zz-no-such-coding)) (file-attributes \"/tmp\" 'string))",
        "(ERR (coding-system-error zz-no-such-coding))",
    ),
];

#[test]
fn locale_coding_system_t_is_a_symbol_that_is_no_coding_system() {
    assert_gnu_answers(LOCALE_CODING_OF_A_SYMBOL_ANSWERS);
}

/// eval.c:funcall_lambda compares each name of a lambda list with
/// Qand_rest and Qand_optional, the symbols interned when Emacs
/// started: after an `unintern' of `&rest' or `&optional' the symbol
/// interned since under the name is an ordinary parameter, with lexical
/// and dynamic binding, and the old one still the keyword.
const LAMBDA_LIST_KEYWORD_OF_ITS_SYMBOL_ANSWERS: &[(&str, &str)] = &[
    (
        "(let* ((p (zz-pair \"&rest\")) (old (car p)) (new (cdr p))) (list (eq old new) (condition-case e (funcall (eval (list 'lambda (list 'a new 'b) '(list a b)) t) 1 2 3) (error (car e))) (condition-case e (funcall (eval (list 'lambda (list 'a old 'b) '(list a b)) t) 1 2 3) (error (car e)))))",
        "(nil (1 3) (1 (2 3)))",
    ),
    (
        "(let ((p (list (intern-soft \"&rest\")))) (list (condition-case e (funcall (eval (list 'lambda (list 'a (car p) 'b) '(list a b)) nil) 1 2 3) (error (car e))) (condition-case e (funcall (eval (list 'lambda (list 'a (car p) 'b) '(list a b)) nil) 1 2) (error (car e)))))",
        "((1 3) wrong-number-of-arguments)",
    ),
    (
        "(let* ((p (zz-pair \"&optional\")) (old (car p)) (new (cdr p))) (list (condition-case e (funcall (eval (list 'lambda (list 'a new 'b) '(list a b)) t) 1 2) (error (car e))) (condition-case e (funcall (eval (list 'lambda (list 'a new 'b) '(list a b)) t) 1) (error (car e))) (condition-case e (funcall (eval (list 'lambda (list 'a old 'b) '(list a b)) nil) 1) (error (car e)))))",
        "(wrong-number-of-arguments wrong-number-of-arguments (1 nil))",
    ),
];

#[test]
fn a_lambda_list_keyword_is_its_symbol_not_its_name() {
    assert_gnu_answers(&[TWIN_HELPERS, LAMBDA_LIST_KEYWORD_OF_ITS_SYMBOL_ANSWERS].concat());
}

/// The evaluator compares with the symbols interned when Emacs started:
/// eval_sub a function's head with Qlambda, Qautoload and Qmacro,
/// Fmacroexpand with Qmacro, Ffunction a lambda's head and its body's
/// QCdocumentation and Qinteractive forms, process_quit_flag the flag
/// with Qkill_emacs.  After an `unintern' of each name the symbol
/// interned since is none of them.  A symbol interned since under a
/// subr's name, whose autoload finds no file, is not that subr either.
const EVALUATOR_HEAD_OF_ITS_SYMBOL_ANSWERS: &[(&str, &str)] = &[
    (
        "(let* ((p (zz-pair \"max\")) (new (cdr p))) (fset new '(autoload \"zz-no-such-file\")) (list (condition-case e (funcall new 1 2) (error (car e))) (funcall (car p) 1 2)))",
        "(file-missing 2)",
    ),
    (
        "(let ((new (cdr (zz-pair \"kill-emacs\")))) (condition-case nil (progn (setq quit-flag new) (eval '(progn 1) t) 'no-quit) (quit 'quit)))",
        "quit",
    ),
    (
        "(let* ((p (zz-pair \"interactive\"))) (list (interactive-form (eval (list 'function (list 'lambda nil (list (cdr p)) 1)) t)) (interactive-form (eval (list 'function (list 'lambda nil (list (car p)) 1)) t)) (commandp (eval (list 'function (list 'lambda nil (list (cdr p)) 1)) t))))",
        "(nil (interactive nil) nil)",
    ),
    (
        "(let* ((p (zz-pair \":documentation\"))) (list (documentation (eval (list 'function (list 'lambda nil (list (cdr p) \"zz-dyn\") 1)) t) t) (documentation (eval (list 'function (list 'lambda nil (list (car p) \"zz-dyn\") 1)) t) t)))",
        "(nil \"zz-dyn\")",
    ),
    (
        "(let* ((p (zz-pair \"autoload\")) (s (make-symbol \"zz-a\")) (s2 (make-symbol \"zz-a2\"))) (fset s (list (cdr p) \"zz-no-such-file\" \"Doc.\" t)) (fset s2 (list (car p) \"zz-no-such-file\" \"Doc.\" t)) (list (condition-case e (eval (list s) t) (error (car e))) (condition-case e (eval (list s2) t) (error (car e))) (condition-case e (documentation s t) (error (car e))) (documentation s2 t)))",
        "(invalid-function file-missing invalid-function \"Doc.\")",
    ),
    (
        "(let* ((p (zz-pair \"macro\")) (s (make-symbol \"zz-m\")) (s2 (make-symbol \"zz-m2\")) (f (lambda (x) (list 'quote x)))) (fset s (cons (cdr p) f)) (fset s2 (cons (car p) f)) (list (condition-case e (eval (list s 1) t) (error (car e))) (eval (list s2 1) t) (equal (macroexpand (list s 1)) (list s 1)) (macroexpand (list s2 1)) (macroexpand-1 (list s2 2))))",
        "(invalid-function 1 t '1 '2)",
    ),
    (
        "(let* ((p (zz-pair \"lambda\")) (old (car p)) (new (cdr p)) (s (make-symbol \"zz-f\")) (s2 (make-symbol \"zz-g\"))) (fset s (list new '(x) 'x)) (fset s2 (list old '(x) 'x)) (list (condition-case e (eval (list s 1) t) (error (car e))) (eval (list s2 1) t) (closurep (eval (list 'function (list new '(x) 'x)) t)) (closurep (eval (list 'function (list old '(x) 'x)) t)) (eval (list 'function (list new '(x) 'x)) t)))",
        "(invalid-function 1 nil t (lambda (x) x))",
    ),
];

#[test]
fn the_evaluator_compares_heads_and_flags_with_their_symbols() {
    assert_gnu_answers(&[TWIN_HELPERS, EVALUATOR_HEAD_OF_ITS_SYMBOL_ANSWERS].concat());
}

/// The loaders compare with the symbols interned when Emacs started:
/// eval.c:funcall_lambda, binding the lambda list of a native function
/// with dynamic binding, with Qand_rest, and lread.c's `#s(' syntax the
/// first element with Qhash_table.  After an `unintern' of the name the
/// symbol interned since is no keyword of the list, and a `#s(' read
/// with it is a record of that type.
const LOADER_KEYWORD_OF_ITS_SYMBOL_ANSWERS: &[(&str, &str)] = &[
    (
        "(let ((new (cdr (zz-pair \"&rest\")))) (let ((lexical-binding nil)) (condition-case e (funcall (native-compile (list 'lambda (list 'a new 'b) '(list a b))) 1 2 3) (error (car e)))))",
        "(1 3)",
    ),
    (
        "(let ((p (zz-pair \"hash-table\"))) (list (type-of (car (read-from-string \"#s(hash-table data (a 1))\"))) (eq (cdr p) (aref (car (read-from-string \"#s(hash-table data (a 1))\")) 0)) (type-of (car p))))",
        "(hash-table t symbol)",
    ),
];

#[test]
fn the_loaders_compare_keywords_with_their_symbols() {
    assert_gnu_answers(&[TWIN_HELPERS, LOADER_KEYWORD_OF_ITS_SYMBOL_ANSWERS].concat());
}

/// The primitives compare with the symbols interned when Emacs started:
/// Fcommandp a function's head with Qautoload and Qlambda, FUNCTIONP and
/// Ffunc_arity a lambda's head with Qlambda, and doc.c's
/// text_quoting_style `text-quoting-style' with Qgrave and Qstraight.
/// After an `unintern' of each name the symbol interned since is none
/// of them, and the old one still is.  Finteractive_form finds the
/// `interactive' form of a lambda list with Fassq, past whatever symbol
/// is named `declare'.
const PRIMITIVE_HEAD_OF_ITS_SYMBOL_ANSWERS: &[(&str, &str)] = &[
    (
        "(let* ((p (zz-pair \"autoload\")) (s (make-symbol \"zz-a\")) (s2 (make-symbol \"zz-a2\"))) (fset s (list (cdr p) \"zz-no-such-file\" \"Doc.\" t)) (fset s2 (list (car p) \"zz-no-such-file\" \"Doc.\" t)) (list (commandp s) (commandp s2) (commandp (list (cdr p) \"f\" nil t)) (commandp (list (car p) \"f\" nil t))))",
        "(nil t nil t)",
    ),
    (
        "(let* ((g (zz-pair \"grave\")) (s (zz-pair \"straight\")) (c (zz-pair \"curve\"))) (list (let ((text-quoting-style (car g))) (format-message \"`a'\")) (let ((text-quoting-style (cdr g))) (format-message \"`a'\")) (let ((text-quoting-style (car s))) (format-message \"`a'\")) (let ((text-quoting-style (cdr s))) (format-message \"`a'\")) (let ((text-quoting-style (car c))) (format-message \"`a'\")) (let ((text-quoting-style (cdr c))) (format-message \"`a'\"))))",
        "(\"`a'\" \"‘a’\" \"'a'\" \"‘a’\" \"‘a’\" \"‘a’\")",
    ),
    (
        "(let ((p (zz-pair \"declare\"))) (list (interactive-form (list 'lambda nil (list (cdr p)) '(interactive \"p\"))) (interactive-form (list 'lambda nil (list (car p)) '(interactive \"p\")))))",
        "((interactive \"p\") (interactive \"p\"))",
    ),
    (
        "(let* ((p (zz-pair \"lambda\")) (old (car p)) (new (cdr p))) (list (functionp (list new '(x) 'x)) (functionp (list old '(x) 'x)) (commandp (list new nil (list 'interactive))) (commandp (list old nil (list 'interactive))) (condition-case e (func-arity (list new '(x) 'x)) (error (car e))) (func-arity (list old '(x) 'x))))",
        "(nil t nil t invalid-function (1 . 1))",
    ),
];

#[test]
fn the_primitives_compare_heads_and_styles_with_their_symbols() {
    assert_gnu_answers(&[TWIN_HELPERS, PRIMITIVE_HEAD_OF_ITS_SYMBOL_ANSWERS].concat());
}

/// textprop.c and buffer.c read text and overlay properties by the
/// symbols interned when Emacs started: Finvisible_p and compute_motion
/// Qinvisible and Qbefore_string, Foverlay_put and Fmove_overlay
/// Qevaporate, sort_overlays Qpriority, lookup_char_property Qcategory,
/// text_property_stickiness Qrear_nonsticky and Qfront_sticky, find_field
/// Qboundary, and report_overlay_modification Qmodification_hooks,
/// Qinsert_in_front_hooks and Qinsert_behind_hooks.  After an
/// `unintern' of each name the symbol interned since is another
/// property, and the old one is still that one.
const TEXT_PROPERTY_OF_ITS_SYMBOL_ANSWERS: &[(&str, &str)] = &[
    (
        "(let* ((p (zz-pair \"invisible\")) (old (car p)) (new (cdr p))) (with-temp-buffer (insert \"abcdef\") (list (eq old new) (progn (put-text-property 2 5 new t) (invisible-p 3)) (compute-motion 1 '(0 . 0) 7 '(100 . 0) 80 nil nil) (progn (set-text-properties 1 7 nil) (put-text-property 2 5 old t) (invisible-p 3)) (compute-motion 1 '(0 . 0) 7 '(100 . 0) 80 nil nil))))",
        "(nil nil (7 6 0 5 nil) t (7 3 0 2 nil))",
    ),
    (
        "(let ((p (zz-pair \"evaporate\"))) (with-temp-buffer (insert \"abc\") (let ((o1 (make-overlay 1 2)) (o2 (make-overlay 1 2))) (overlay-put o1 (cdr p) t) (overlay-put o2 (car p) t) (move-overlay o1 2 2) (move-overlay o2 2 2) (list (null (overlay-buffer o1)) (null (overlay-buffer o2))))))",
        "(nil t)",
    ),
    (
        "(let ((p (zz-pair \"priority\"))) (list (with-temp-buffer (insert \"abc\") (let ((o1 (make-overlay 1 3)) (o2 (make-overlay 1 3))) (overlay-put o1 'zz 1) (overlay-put o2 'zz 2) (overlay-put o1 (car p) 10) (get-char-property 1 'zz))) (with-temp-buffer (insert \"abc\") (let ((o1 (make-overlay 1 3)) (o2 (make-overlay 1 3))) (overlay-put o1 'zz 1) (overlay-put o2 'zz 2) (overlay-put o1 (cdr p) 10) (get-char-property 1 'zz)))))",
        "(1 2)",
    ),
    (
        "(let ((p (zz-pair \"category\"))) (put 'zz-cat 'zz 5) (with-temp-buffer (insert \"abc\") (let ((o (make-overlay 1 3))) (overlay-put o (cdr p) 'zz-cat) (list (overlay-get o 'zz) (get-char-property 1 'zz) (progn (overlay-put o (car p) 'zz-cat) (overlay-get o 'zz)) (get-char-property 1 'zz)))))",
        "(nil nil 5 5)",
    ),
    (
        "(let ((p (zz-pair \"rear-nonsticky\"))) (list (with-temp-buffer (insert (propertize \"ab\" 'zz 1 (cdr p) t) \"cd\") (get-pos-property 3 'zz)) (with-temp-buffer (insert (propertize \"ab\" 'zz 1 (car p) t) \"cd\") (get-pos-property 3 'zz))))",
        "(1 nil)",
    ),
    (
        "(let ((p (zz-pair \"front-sticky\"))) (list (with-temp-buffer (insert \"ab\" (propertize \"cd\" 'zz 1 (cdr p) t)) (get-pos-property 3 'zz)) (with-temp-buffer (insert \"ab\" (propertize \"cd\" 'zz 1 (car p) t)) (get-pos-property 3 'zz))))",
        "(nil 1)",
    ),
    (
        "(let ((p (zz-pair \"boundary\"))) (mapcar (lambda (b) (with-temp-buffer (insert (propertize \"aa\" 'field 'x) (propertize \"b\" 'field b) (propertize \"cc\" 'field 'y)) (list (field-beginning 4 t) (field-end 3 t) (field-beginning 4) (field-end 3) (field-string-no-properties 4)))) (list (cdr p) (car p))))",
        "((3 4 3 3 \"b\") (1 6 3 3 \"b\"))",
    ),
    (
        "(let ((p (zz-pair \"modification-hooks\")) (log nil)) (with-temp-buffer (insert \"abcd\") (let ((o1 (make-overlay 1 3)) (o2 (make-overlay 2 4))) (overlay-put o1 (cdr p) (list (lambda (&rest _) (push 'new log)))) (overlay-put o2 (car p) (list (lambda (&rest _) (push 'old log)))) (goto-char 2) (delete-char 1) (nreverse log))))",
        "(old old)",
    ),
    (
        "(let ((p (zz-pair \"insert-in-front-hooks\")) (log nil)) (with-temp-buffer (insert \"abcd\") (let ((o1 (make-overlay 2 3)) (o2 (make-overlay 2 3))) (overlay-put o1 (cdr p) (list (lambda (&rest _) (push 'new log)))) (overlay-put o2 (car p) (list (lambda (&rest _) (push 'old log)))) (goto-char 2) (insert \"x\") (nreverse log))))",
        "(old old)",
    ),
    (
        "(let ((p (zz-pair \"insert-behind-hooks\")) (log nil)) (with-temp-buffer (insert \"abcd\") (let ((o1 (make-overlay 2 3)) (o2 (make-overlay 2 3))) (overlay-put o1 (cdr p) (list (lambda (&rest _) (push 'new log)))) (overlay-put o2 (car p) (list (lambda (&rest _) (push 'old log)))) (goto-char 3) (insert \"x\") (nreverse log))))",
        "(old old)",
    ),
    (
        "(let ((p (zz-pair \"before-string\"))) (list (with-temp-buffer (insert \"abcdef\") (overlay-put (make-overlay 3 3) (cdr p) \"XYZ\") (compute-motion 1 '(0 . 0) 7 '(100 . 0) 80 nil nil)) (with-temp-buffer (insert \"abcdef\") (overlay-put (make-overlay 3 3) (car p) \"XYZ\") (compute-motion 1 '(0 . 0) 7 '(100 . 0) 80 nil nil))))",
        "((7 6 0 5 nil) (7 9 0 8 nil))",
    ),
    (
        "(zz-both \"invisible\" (lambda (s) (insert \"abc\") (put-text-property 1 3 s t) (list (invisible-p 1) (get-text-property 1 s))))",
        "((nil t) (nil t))",
    ),
    (
        "(zz-both \"evaporate\" (lambda (s) (insert \"abc\") (let ((o (make-overlay 1 2))) (overlay-put o s t) (move-overlay o 2 2) (null (overlay-buffer o)))))",
        "(nil nil)",
    ),
];

#[test]
fn text_and_overlay_properties_are_their_symbols_not_their_names() {
    assert_gnu_answers(&[TWIN_HELPERS, TEXT_PROPERTY_OF_ITS_SYMBOL_ANSWERS].concat());
}

/// fns.c's Fget and Fput, and the C code that reads or files a symbol's
/// property by its DEFSYM: Fmake_hash_table and Fdefine_hash_table_test
/// Qhash_table_test, Fmake_char_table Qchar_table_extra_slots, Fprovide
/// Qsubfeatures, Ffind_operation_coding_system Qtarget_idx,
/// Fregister_ccl_program and Fccl_program_p Qccl_program_idx, defvar
/// Qvariable_documentation, defconst Qrisky_local_variable, Fdefalias
/// Qfunction_documentation, Fadd_variable_watcher Qwatchers, the face
/// definitions Qface, and Fwhere_is_internal QCadvertised_binding.
/// After an `unintern' of each name the symbol interned since is
/// another property, and the old one is still that one.
const SYMBOL_PROPERTY_OF_ITS_SYMBOL_ANSWERS: &[(&str, &str)] = &[
    (
        "(let ((p (zz-pair \"hash-table-test\"))) (put 'zz-ht1 (cdr p) (list #'equal #'sxhash-equal)) (define-hash-table-test 'zz-ht2 #'equal #'sxhash-equal) (list (condition-case e (hash-table-test (make-hash-table :test 'zz-ht1)) (error (cadr e))) (hash-table-test (make-hash-table :test 'zz-ht2)) (get 'zz-ht2 (cdr p)) (equal (get 'zz-ht2 (car p)) (list #'equal #'sxhash-equal))))",
        "(\"Invalid hash table test\" zz-ht2 nil t)",
    ),
    (
        "(let ((p (zz-pair \"char-table-extra-slots\"))) (put 'zz-ct1 (cdr p) 2) (put 'zz-ct2 (car p) 2) (list (condition-case e (char-table-extra-slot (make-char-table 'zz-ct1) 1) (error (car e))) (char-table-extra-slot (make-char-table 'zz-ct2) 1)))",
        "(args-out-of-range nil)",
    ),
    (
        "(let ((p (zz-pair \"subfeatures\"))) (provide 'zz-feat '(zz-sub)) (list (get 'zz-feat (car p)) (get 'zz-feat (cdr p)) (featurep 'zz-feat 'zz-sub)))",
        "((zz-sub) nil t)",
    ),
    (
        "(let ((p (zz-pair \"target-idx\"))) (put 'zz-op1 (cdr p) 0) (put 'zz-op2 (car p) 0) (list (condition-case e (find-operation-coding-system 'zz-op1 \"x\") (error (cadr e))) (find-operation-coding-system 'zz-op2 \"x\")))",
        "(\"Invalid first argument\" nil)",
    ),
    (
        "(let ((p (zz-pair \"ccl-program-idx\"))) (register-ccl-program 'zz-ccl [1 0 (end)]) (list (integerp (get 'zz-ccl (car p))) (get 'zz-ccl (cdr p)) (ccl-program-p 'zz-ccl) (progn (put 'zz-ccl2 (cdr p) (get 'zz-ccl (car p))) (ccl-program-p 'zz-ccl2))))",
        "(t nil t nil)",
    ),
    (
        "(let ((p (zz-pair \"variable-documentation\"))) (eval '(defvar zz-vd nil \"Doc of zz-vd.\") t) (list (get 'zz-vd (car p)) (get 'zz-vd (cdr p)) (documentation-property 'zz-vd 'variable-documentation)))",
        "(\"Doc of zz-vd.\" nil \"Doc of zz-vd.\")",
    ),
    (
        "(let ((p (zz-pair \"risky-local-variable\"))) (eval '(defconst zz-rlv 1) t) (list (get 'zz-rlv (car p)) (get 'zz-rlv (cdr p))))",
        "(t nil)",
    ),
    (
        "(let ((p (zz-pair \"function-documentation\"))) (defalias 'zz-fd #'car \"Doc of zz-fd.\") (list (get 'zz-fd (car p)) (get 'zz-fd (cdr p))))",
        "(\"Doc of zz-fd.\" nil)",
    ),
    (
        "(let ((p (zz-pair \"watchers\")) (log nil)) (defvar zz-w 0) (add-variable-watcher 'zz-w (lambda (&rest _) (push 'w log))) (setq zz-w 1) (list (length (get 'zz-w (car p))) (get 'zz-w (cdr p)) log))",
        "(1 nil (w))",
    ),
    (
        "(let ((p (zz-pair \"face\"))) (make-face 'zz-face) (list (integerp (get 'zz-face (car p))) (get 'zz-face (cdr p))))",
        "(t nil)",
    ),
    (
        "(progn (setplist 'zz-nt (list nil 1 t 2)) (list (get 'zz-nt nil) (get 'zz-nt t)))",
        "(1 2)",
    ),
    (
        "(let ((p (zz-pair \":advertised-binding\")) (m (make-sparse-keymap))) (define-key m \"a\" 'zz-cmd) (define-key m \"b\" 'zz-cmd) (list (progn (put 'zz-cmd (cdr p) \"b\") (where-is-internal 'zz-cmd m t)) (progn (put 'zz-cmd (car p) \"b\") (where-is-internal 'zz-cmd m t))))",
        "([98] \"b\")",
    ),
];

#[test]
fn symbol_properties_are_their_symbols_not_their_names() {
    assert_gnu_answers(&[TWIN_HELPERS, SYMBOL_PROPERTY_OF_ITS_SYMBOL_ANSWERS].concat());
}

/// eval.c compares with the symbols interned when Emacs started:
/// signal_or_quit a handler clause's conditions with Qdebug, which lets
/// the debugger in, and signal_quit_p a signal's conditions with Qquit,
/// which make it a quit for `debug-on-quit' rather than an error for
/// `debug-on-error'.  After an `unintern' of each name the symbol
/// interned since is neither.  A boolean C variable's name and a
/// buffer-local `let' of another symbol with the name of
/// `text-conversion-style' are only the symbols they are.
const EVALUATOR_VARIABLE_OF_ITS_SYMBOL_ANSWERS: &[(&str, &str)] = &[
    (
        "(let ((p (zz-pair \"debug\")) (log nil)) (let ((debug-on-error t) (debugger (lambda (&rest args) (push (cadr args) log) nil))) (list (progn (setq num-nonmacro-input-events (1+ num-nonmacro-input-events)) (eval (list 'condition-case nil '(signal 'zz-no-such-error-1 nil) (list (list (cdr p) t) ''new)) t)) (progn (setq num-nonmacro-input-events (1+ num-nonmacro-input-events)) (eval (list 'condition-case nil '(signal 'zz-no-such-error-2 nil) (list (list (car p) t) ''old)) t)) log)))",
        "(new old ((zz-no-such-error-2)))",
    ),
    (
        "(let ((p (zz-pair \"quit\")) (log nil)) (put 'zz-q1 'error-conditions (list 'zz-q1 (cdr p) 'error)) (put 'zz-q2 'error-conditions (list 'zz-q2 (car p) 'error)) (let ((debug-on-signal t) (debug-on-error t) (debug-on-quit nil) (debugger (lambda (&rest args) (push (cadr args) log) nil))) (list (progn (setq num-nonmacro-input-events (1+ num-nonmacro-input-events)) (condition-case nil (signal 'zz-q1 nil) (error 'h1))) (progn (setq num-nonmacro-input-events (1+ num-nonmacro-input-events)) (condition-case nil (signal 'zz-q2 nil) (error 'h2))) log)))",
        "(h1 h2 ((zz-q1)))",
    ),
    (
        "(let ((p (zz-pair \"display-hourglass\"))) (list (progn (set (cdr p) 5) (symbol-value (cdr p))) (progn (set (car p) 5) (symbol-value (car p)))))",
        "(5 t)",
    ),
    (
        "(let* ((p (zz-pair \"text-conversion-style\")) (new (cdr p))) (with-temp-buffer (set (make-local-variable new) 1) (eval (list 'let (list (list new 2)) (list 'kill-local-variable (list 'quote new))) t) (list (local-variable-p new) (boundp new))))",
        "(nil nil)",
    ),
];

#[test]
fn the_evaluator_compares_conditions_and_variables_with_their_symbols() {
    assert_gnu_answers(&[TWIN_HELPERS, EVALUATOR_VARIABLE_OF_ITS_SYMBOL_ANSWERS].concat());
}

/// fns.c:Fmake_hash_table finds its arguments with get_key_arg, EQ to
/// QCtest, QCsize, QCweakness and QCpurecopy, passes over QCrehash_size
/// and QCrehash_threshold, and reads a weakness by Qkey.  After an
/// `unintern' of each name the symbol interned since is no keyword
/// (`Invalid argument list') and no weakness, and the old one still is.
const HASH_TABLE_KEYWORD_OF_ITS_SYMBOL_ANSWERS: &[(&str, &str)] = &[
    (
        "(let* ((p (zz-pair \":size\")) (old (car p)) (new (cdr p))) (list (eq old new) (keywordp old) (keywordp new) (condition-case e (hash-table-p (make-hash-table new 10)) (error (cadr e))) (condition-case e (hash-table-p (make-hash-table old 10)) (error (cadr e)))))",
        "(nil nil t \"Invalid argument list\" t)",
    ),
    (
        "(let* ((p (zz-pair \":test\")) (old (car p)) (new (cdr p))) (list (eq old new) (condition-case e (hash-table-test (make-hash-table new 'equal)) (error (cadr e))) (condition-case e (hash-table-test (make-hash-table old 'equal)) (error (cadr e)))))",
        "(nil \"Invalid argument list\" equal)",
    ),
    (
        "(let* ((p (zz-pair \":weakness\")) (w (zz-pair \"key\"))) (list (condition-case e (make-hash-table (cdr p) 'value) (error (cadr e))) (hash-table-weakness (make-hash-table (car p) (car w))) (condition-case e (make-hash-table (car p) (cdr w)) (error (cadr e)))))",
        "(\"Invalid argument list\" key \"Invalid hash table weakness\")",
    ),
    (
        "(let ((p (zz-pair \":purecopy\"))) (list (condition-case e (make-hash-table (cdr p) t) (error (cadr e))) (hash-table-p (make-hash-table (car p) t))))",
        "(\"Invalid argument list\" t)",
    ),
    (
        "(let ((s (zz-pair \":rehash-size\")) (r (zz-pair \":rehash-threshold\"))) (list (condition-case e (make-hash-table (cdr s) 1.5) (error (cadr e))) (hash-table-p (make-hash-table (car s) 1.5)) (condition-case e (make-hash-table (cdr r) 0.8) (error (cadr e))) (hash-table-p (make-hash-table (car r) 0.8))))",
        "(\"Invalid argument list\" t \"Invalid argument list\" t)",
    ),
];

#[test]
fn make_hash_table_keywords_are_their_symbols_not_their_names() {
    assert_gnu_answers(&[TWIN_HELPERS, HASH_TABLE_KEYWORD_OF_ITS_SYMBOL_ANSWERS].concat());
}

/// The C code compares an option with the symbol interned when Emacs
/// started: Fmake_hash_table its test with Qeq, Qeql and Qequal,
/// Fwhere_is_internal FIRSTONLY with Qnon_ascii, syntax.c and category.c
/// a char-table's purpose with Qsyntax_table and Qcategory_table,
/// print_error_message an error with Qend_of_file and Quser_error,
/// Fdocumentation_property its property with Qvariable_documentation,
/// Fwhere_is_internal a remapping with Qremap, xfaces.c the face whose
/// height must be absolute with Qdefault, and Foptimize_char_table its
/// test with Qeq.  After an `unintern' of
/// each name the symbol interned since is another option, and the old
/// one is still that one.
const NAMED_OPTION_OF_ITS_SYMBOL_ANSWERS: &[(&str, &str)] = &[
    (
        "(let* ((p (zz-pair \"equal\")) (old (car p)) (new (cdr p))) (list (eq old new) (condition-case e (hash-table-test (make-hash-table :test new)) (error (cadr e))) (hash-table-test (make-hash-table :test old)) (fboundp new)))",
        "(nil \"Invalid hash table test\" equal nil)",
    ),
    (
        "(let ((p (zz-pair \"eql\"))) (list (eq (hash-table-test (make-hash-table)) (car p)) (eq (hash-table-test (make-hash-table :test (car p))) (car p)) (condition-case e (make-hash-table :test (cdr p)) (error (cadr e)))))",
        "(t t \"Invalid hash table test\")",
    ),
    (
        "(let ((p (zz-pair \"non-ascii\")) (m (make-sparse-keymap))) (define-key m \"a\" 'zz-cmd3) (define-key m [f5] 'zz-cmd3) (list (where-is-internal 'zz-cmd3 m (car p)) (where-is-internal 'zz-cmd3 m (cdr p))))",
        "([f5] [97])",
    ),
    (
        "(let ((p (zz-pair \"syntax-table\"))) (list (syntax-table-p (make-char-table (car p))) (syntax-table-p (make-char-table (cdr p))) (condition-case e (with-temp-buffer (set-syntax-table (make-char-table (cdr p))) 'set) (error (car e)))))",
        "(t nil wrong-type-argument)",
    ),
    (
        "(let ((p (zz-pair \"category-table\"))) (list (category-table-p (make-char-table (car p))) (category-table-p (make-char-table (cdr p)))))",
        "(t nil)",
    ),
    (
        "(let ((p (zz-pair \"user-error\"))) (put (cdr p) 'error-conditions '(error)) (put (cdr p) 'error-message \"U\") (list (error-message-string (list (car p) \"a\\\"b\")) (error-message-string (list (cdr p) \"a\\\"b\"))))",
        "(\"a\\\"b\" \"U: \\\"a\\\\\\\"b\\\"\")",
    ),
    (
        "(let ((p (zz-pair \"end-of-file\"))) (put (cdr p) 'error-conditions '(error)) (put (cdr p) 'error-message \"E\") (list (error-message-string (list (car p) \"a\\\"b\")) (error-message-string (list (cdr p) \"a\\\"b\"))))",
        "(\"End of file during parsing: a\\\"b\" \"E: \\\"a\\\\\\\"b\\\"\")",
    ),
    (
        "(let ((p (zz-pair \"variable-documentation\"))) (put 'zz-vd2 (car p) \"Doc of zz-vd2.\") (defvaralias 'zz-va 'zz-vd2) (list (documentation-property 'zz-va (car p)) (documentation-property 'zz-va (cdr p))))",
        "(\"Doc of zz-vd2.\" nil)",
    ),
    (
        "(let ((p (zz-pair \"default\"))) (internal-make-lisp-face (cdr p)) (list (condition-case e (progn (internal-set-lisp-face-attribute (cdr p) :height 1.5) 'ok) (error (car e))) (condition-case e (progn (internal-set-lisp-face-attribute (car p) :height 1.5) 'ok) (error (car e)))))",
        "(ok error)",
    ),
    (
        "(let ((p (zz-pair \"remap\")) (m (make-sparse-keymap))) (define-key m (vector (car p) 'zz-old) 'zz-new) (define-key m (vector (cdr p) 'zz-old2) 'zz-new2) (list (where-is-internal 'zz-new m) (where-is-internal 'zz-new2 m)))",
        "(nil ([remap zz-old2]))",
    ),
    (
        "(let* ((p (zz-pair \"eq\")) (ct (make-char-table 'zz))) (set-char-table-range ct '(65 . 90) 1) (list (progn (optimize-char-table ct (car p)) 'ok) (condition-case e (progn (optimize-char-table ct (cdr p)) 'ok) (error (car e)))))",
        "(ok void-function)",
    ),
];

#[test]
fn named_options_and_tests_are_their_symbols_not_their_names() {
    assert_gnu_answers(&[TWIN_HELPERS, NAMED_OPTION_OF_ITS_SYMBOL_ANSWERS].concat());
}

/// keymap.c:Fcommand_remapping looks a command up under [remap COMMAND],
/// a vector made with Qremap, the symbol where_is_internal compares a
/// sequence's head with: after an `unintern' of `remap' a binding under
/// the old symbol remaps the command, and one under the symbol interned
/// since is an ordinary key sequence.
const REMAP_OF_ITS_SYMBOL_ANSWERS: &[(&str, &str)] = &[(
    "(let ((p (zz-pair \"remap\"))) (mapcar (lambda (r) (let ((m (make-sparse-keymap))) (define-key m (vector r 'kill-line) 'zzkl) (define-key m \"a\" 'kill-line) (list (where-is-internal 'kill-line (list m)) (where-is-internal 'zzkl (list m)) (command-remapping 'kill-line nil (list m))))) (list (car p) (cdr p))))",
    "((([97]) ([97]) zzkl) (([97]) ([remap kill-line]) nil))",
)];

#[test]
fn a_command_is_remapped_under_the_remap_symbol_not_its_name() {
    assert_gnu_answers(&[TWIN_HELPERS, REMAP_OF_ITS_SYMBOL_ANSWERS].concat());
}

/// coding.c:get_translation_table reads a coding system's translation
/// table t as Fget (Qt, Qtranslation_table): after an `unintern' of
/// `translation-table', t's property under the old symbol is still the
/// table a file read with the coding system translates by.
const TRANSLATION_TABLE_OF_ITS_SYMBOL_ANSWERS: &[(&str, &str)] = &[(
    "(let ((f (make-temp-file \"zz-tt\"))) (with-temp-file f (insert \"abc\")) (put t 'translation-table (make-translation-table '((?a . ?b)))) (unintern \"translation-table\" obarray) (define-coding-system 'zz-tt \"test\" :coding-type 'utf-8 :mnemonic ?Z :decode-translation-table t) (prog1 (list (with-temp-buffer (let ((coding-system-for-read 'zz-tt)) (insert-file-contents f)) (buffer-string)) (decode-coding-string \"abc\" 'zz-tt)) (delete-file f)))",
    "(\"bbc\" \"abc\")",
)];

#[test]
fn a_translation_table_of_t_is_read_by_its_property_symbol() {
    assert_gnu_answers(&[TWIN_HELPERS, TRANSLATION_TABLE_OF_ITS_SYMBOL_ANSWERS].concat());
}

/// Redisplay, the column and the motion functions ask first whether the
/// text has an `invisible', `display', `line-prefix' or `wrap-prefix'
/// property at all, and then read it as textprop.c's lookup_char_property
/// does, comparing the plist's names by EQ with Qinvisible, Qdisplay,
/// Qline_prefix and Qwrap_prefix.  After an `unintern' of each name the
/// text under the old symbol still has the property and text under the
/// one interned since has not: current-column, move-to-column and
/// vertical-motion skip the old `invisible' text, and the text sizes count
/// the old `display' string.  An overlay's `invisible' is no text
/// property's (a guard).
const PROPERTY_PREFILTER_OF_ITS_SYMBOL_ANSWERS: &[(&str, &str)] = &[
    (
        "(let ((p (zz-pair \"invisible\"))) (mapcar (lambda (s) (with-temp-buffer (insert \"abcdef\") (put-text-property 1 4 s t) (goto-char 7) (list (current-column) (progn (move-to-column 2) (point)) (progn (goto-char 7) (vertical-motion 0) (point))))) (list (car p) (cdr p))))",
        "((3 6 1) (6 3 1))",
    ),
    (
        "(let ((p (zz-pair \"display\"))) (mapcar (lambda (s) (with-temp-buffer (set-window-buffer nil (current-buffer)) (insert \"abc\\n\") (put-text-property 1 2 s \"XYZW\") (list (window-text-pixel-size nil 1 4) (buffer-text-pixel-size) (string-pixel-width (propertize \"ab\" s \"XYZW\"))))) (list (car p) (cdr p))))",
        "(((6 . 1) (6 . 1) 4) ((3 . 1) (3 . 1) 2))",
    ),
    (
        "(let ((p (zz-pair \"invisible\"))) (mapcar (lambda (s) (with-temp-buffer (insert \"abcdef\") (overlay-put (make-overlay 1 4) s t) (goto-char 7) (current-column))) (list (car p) (cdr p))))",
        "(6 6)",
    ),
];

#[test]
fn a_text_property_prefilter_asks_for_the_property_symbol_not_its_name() {
    assert_gnu_answers(&[TWIN_HELPERS, PROPERTY_PREFILTER_OF_ITS_SYMBOL_ANSWERS].concat());
}

/// xdisp.c, indent.c, window.c, keyboard.c, callint.c, xsettings.c and
/// image.c compare a display spec's keys with QCwidth, QCalign_to and
/// QCrelative_width (check_display_width), a window-text-pixel-size
/// mode line with Qtab_line, Qheader_line and Qmode_line, a tool bar
/// style with Qboth_horiz and the others, a split's side with Qabove
/// (a guard: window.el decides first), a cursor type with Qhbar and the
/// others, an image spec's head, type key, type and ascent with Qimage,
/// QCtype, Qxbm and Qcenter, and a prefix argument with Qminus.  After
/// an `unintern' of each name the old symbol is still that one, and the
/// one interned since is another symbol.
const DISPLAY_SPEC_OF_ITS_SYMBOL_ANSWERS: &[(&str, &str)] = &[
    (
        "(let ((w (zz-pair \":width\")) (a (zz-pair \":align-to\")) (r (zz-pair \":relative-width\")) (d (zz-pair \"display\"))) (mapcar (lambda (pair) (with-temp-buffer (insert \"abc\") (put-text-property 1 2 (car pair) (cdr pair)) (goto-char 3) (current-column))) (list (cons (car d) (list 'space (car w) 5)) (cons (car d) (list 'space (cdr w) 5)) (cons (car d) (list 'space (car a) 6)) (cons (car d) (list 'space (cdr a) 6)) (cons (car d) (list 'space (car r) 3)) (cons (car d) (list 'space (cdr r) 3)) (cons (cdr d) (list 'space (car w) 5)))))",
        "(6 2 7 2 4 2 2)",
    ),
    (
        "(let ((p (zz-pair \"mode-line\"))) (with-temp-buffer (set-window-buffer nil (current-buffer)) (insert \"abc\") (list (window-text-pixel-size nil nil nil nil nil (car p)) (window-text-pixel-size nil nil nil nil nil (cdr p)))))",
        "((3 . 2) (3 . 1))",
    ),
    (
        "(let ((p (zz-pair \"both-horiz\"))) (list (let ((tool-bar-style (car p))) (eq (tool-bar-get-system-style) (car p))) (let ((tool-bar-style (cdr p))) (eq (tool-bar-get-system-style) (cdr p)))))",
        "(t nil)",
    ),
    (
        "(let ((p (zz-pair \"above\"))) (delete-other-windows) (mapcar (lambda (side) (let ((w (split-window nil nil side))) (prog1 (list (window-top-line w) (window-top-line (selected-window))) (delete-window w)))) (list (car p) (cdr p))))",
        "((1 13) (1 1))",
    ),
    (
        "(let ((p (zz-pair \"hbar\"))) (list (progn (set-window-cursor-type nil (car p)) (eq (window-cursor-type) (car p))) (condition-case e (set-window-cursor-type nil (cdr p)) (error (cadr e))) (progn (set-window-cursor-type nil (cons (car p) 2)) (window-cursor-type)) (condition-case e (set-window-cursor-type nil (cons (cdr p) 2)) (error (cadr e)))))",
        "(t \"Invalid cursor type\" (hbar . 2) \"Invalid cursor type\")",
    ),
    (
        "(let ((p (zz-pair \"image\")) (ty (zz-pair \":type\")) (x (zz-pair \"xbm\")) (c (zz-pair \"center\"))) (mapcar (lambda (spec) (condition-case e (progn (image-flush spec) 'flushed) (error (cadr e)))) (list (list (car p) (car ty) (car x) :file \"x\") (list (cdr p) (car ty) (car x) :file \"x\") (list (car p) (cdr ty) (car x) :file \"x\") (list (car p) (car ty) (cdr x) :file \"x\") (list (car p) (car ty) (car x) :file \"x\" :ascent (car c)) (list (car p) (car ty) (car x) :file \"x\" :ascent (cdr c)))))",
        "(\"Window system frame should be used\" \"Invalid image specification\" \"Invalid image specification\" \"Invalid image specification\" \"Window system frame should be used\" \"Invalid image specification\")",
    ),
    (
        "(let ((p (zz-pair \"-\"))) (list (prefix-numeric-value (car p)) (prefix-numeric-value (cdr p))))",
        "(-1 1)",
    ),
];

#[test]
fn display_specs_and_options_are_their_symbols_not_their_names() {
    assert_gnu_answers(&[TWIN_HELPERS, DISPLAY_SPEC_OF_ITS_SYMBOL_ANSWERS].concat());
}

/// xfaces.c compares a face attribute with QCfamily and the others
/// (Finternal_set_lisp_face_attribute, Finternal_get_lisp_face_attribute,
/// merge_face_ref's plist, Finternal_lisp_face_attribute_values,
/// Finternal_set_font_selection_order, Fface_attribute_relative_p,
/// Fmerge_face_attribute), a value with Qreset, QCignore_defface and
/// Qnormal, an underline's and a box's keys and styles with QCstyle,
/// Qwave and Qreleased_button, a filter with QCfiltered and QCwindow, a
/// color pair's head with Qforeground_color and Qbackground_color and a
/// face whose color is a frame parameter with Qcursor; frame.c a switch
/// event with Qswitch_frame, and font.c a font type with Qfont_spec.
/// After an `unintern' of each name the old symbol is still that one,
/// and the one interned since is another symbol.
const FACE_ATTRIBUTE_OF_ITS_SYMBOL_ANSWERS: &[(&str, &str)] = &[
    (
        "(let ((p (zz-pair \":slant\"))) (list (condition-case e (internal-set-font-selection-order (list :width :height :weight (car p))) (error (cadr e))) (condition-case e (internal-set-font-selection-order (list :width :height :weight (cdr p))) (error (cadr e)))))",
        "(nil \"Invalid font sort order\")",
    ),
    (
        "(let ((p (zz-pair \"normal\"))) (make-face 'zz-n) (list (progn (internal-set-lisp-face-attribute 'zz-n :weight (car p) t) (face-font 'zz-n t)) (progn (internal-set-lisp-face-attribute 'zz-n :weight (cdr p) t) (face-font 'zz-n t)) (progn (internal-set-lisp-face-attribute 'zz-n :bold nil t) (eq (internal-get-lisp-face-attribute 'zz-n :weight t) (car p)))))",
        "(nil (bold) t)",
    ),
    (
        "(let ((p (zz-pair \"released-button\"))) (make-face 'zz-b) (list (condition-case e (progn (set-face-attribute 'zz-b nil :box (list :style (car p))) (face-attribute 'zz-b :box)) (error (cadr e))) (condition-case e (progn (set-face-attribute 'zz-b nil :box (list :style (cdr p))) (face-attribute 'zz-b :box)) (error (cadr e)))))",
        "((:style released-button) \"Invalid face box\")",
    ),
    (
        "(let ((p (zz-pair \"wave\")) (c (zz-pair \":style\"))) (make-face 'zz-u) (mapcar (lambda (u) (condition-case e (progn (set-face-attribute 'zz-u nil :underline u) (face-attribute 'zz-u :underline)) (error (cadr e)))) (list (list (car c) (car p)) (list (car c) (cdr p)) (list (cdr c) (car p)))))",
        "((:style wave) \"Invalid face underline\" (:style wave))",
    ),
    (
        "(let ((p (zz-pair \"reset\"))) (make-face 'zz-r1) (list (condition-case e (progn (set-face-attribute 'zz-r1 nil :foreground (car p)) (face-attribute 'zz-r1 :foreground)) (error e)) (condition-case e (progn (set-face-attribute 'zz-r1 nil :foreground (cdr p)) (face-attribute 'zz-r1 :foreground)) (error e))))",
        "(reset (wrong-type-argument stringp reset))",
    ),
    (
        "(let ((p (zz-pair \":ignore-defface\"))) (make-face 'zz-r2) (list (progn (internal-set-lisp-face-attribute 'zz-r2 :foreground (car p) t) (internal-get-lisp-face-attribute 'zz-r2 :foreground t)) (face-attribute-relative-p :foreground (car p)) (face-attribute-relative-p :foreground (cdr p)) (merge-face-attribute :foreground (car p) \"red\") (merge-face-attribute :foreground (cdr p) \"red\") (condition-case e (progn (internal-set-lisp-face-attribute 'zz-r2 :foreground (cdr p) t) (internal-get-lisp-face-attribute 'zz-r2 :foreground t)) (error e))))",
        "(unspecified t nil \"red\" :ignore-defface (wrong-type-argument stringp :ignore-defface))",
    ),
    (
        "(let ((p (zz-pair \":foreground\"))) (make-face 'zz-f) (list (face-attribute 'default (car p)) (condition-case e (face-attribute 'default (cdr p)) (error e)) (condition-case e (progn (set-face-attribute 'zz-f nil (cdr p) \"red\") (face-attribute 'zz-f (car p))) (error e)) (progn (set-face-attribute 'zz-f nil (car p) \"blue\") (face-attribute 'zz-f (car p))) (internal-lisp-face-attribute-values (car p)) (internal-lisp-face-attribute-values (cdr p))))",
        "(\"unspecified-fg\" (error \"Invalid face attribute name\" :foreground) (error \"Invalid face attribute name\" :foreground) \"blue\" nil nil)",
    ),
    (
        "(let ((p (zz-pair \":underline\"))) (list (aref (face-attributes-as-vector (list (car p) t)) 7) (aref (face-attributes-as-vector (list (cdr p) t)) 7) (internal-lisp-face-attribute-values (car p)) (internal-lisp-face-attribute-values (cdr p))))",
        "(t unspecified (t nil) nil)",
    ),
    (
        "(let ((p (zz-pair \":height\"))) (list (face-attribute-relative-p (car p) 1.5) (face-attribute-relative-p (cdr p) 1.5) (merge-face-attribute (car p) 1.5 10) (merge-face-attribute (cdr p) 1.5 10)))",
        "(t nil 15 1.5)",
    ),
    (
        "(let ((p (zz-pair \":filtered\")) (w (zz-pair \":window\"))) (list (aref (face-attributes-as-vector (list (list (car p) (list (car w) 'zz 1) 'bold))) 5) (aref (face-attributes-as-vector (list (list (cdr p) (list (car w) 'zz 1) 'bold))) 5) (let ((face-filters-always-match t)) (aref (face-attributes-as-vector (list (list (car p) (list (cdr w) 'zz 1) 'bold))) 5))))",
        "(unspecified unspecified bold)",
    ),
    (
        "(let ((p (zz-pair \"foreground-color\")) (b (zz-pair \"background-color\"))) (list (aref (face-attributes-as-vector (cons (car p) \"red\")) 9) (aref (face-attributes-as-vector (cons (cdr p) \"red\")) 9) (aref (face-attributes-as-vector (cons (car b) \"red\")) 10) (aref (face-attributes-as-vector (cons (cdr b) \"red\")) 10)))",
        "(\"red\" unspecified \"red\" unspecified)",
    ),
    (
        "(let ((p (zz-pair \"switch-frame\"))) (list (eq (handle-switch-frame (list (car p) (selected-frame))) (selected-frame)) (condition-case e (handle-switch-frame (list (cdr p) (selected-frame))) (error (car e)))))",
        "(t wrong-type-argument)",
    ),
    (
        "(let ((p (zz-pair \"cursor\")) (default-frame-alist nil)) (make-face (cdr p)) (set-face-attribute (car p) t :background \"red\") (set-face-attribute (cdr p) t :background \"blue\") default-frame-alist)",
        "((cursor-color . \"red\"))",
    ),
    (
        "(let* ((spec (font-spec)) (p (zz-pair \"font-spec\"))) (list (fontp spec (car p)) (condition-case e (fontp spec (cdr p)) (error e))))",
        "(t (wrong-type-argument font-extra-type font-spec))",
    ),
];

#[test]
fn face_attributes_and_values_are_their_symbols_not_their_names() {
    assert_gnu_answers(&[TWIN_HELPERS, FACE_ATTRIBUTE_OF_ITS_SYMBOL_ANSWERS].concat());
}

/// coding.c compares a property with QCmnemonic and the others
/// (Fcoding_system_put), an operation with Qinsert_file_contents,
/// Qwrite_region and Qopen_network_stream (Ffind_operation_coding_system),
/// an endian with Qbig and Qlittle (Fdefine_coding_system_internal) and a
/// terminal's coding with Qundecided (Fterminal_coding_system): after an
/// `unintern' of each name the old symbol is still the property, the
/// operation, the endian or `undecided', and the symbol interned since is
/// an ordinary one.
const CODING_OPTION_OF_ITS_SYMBOL_ANSWERS: &[(&str, &str)] = &[
    (
        "(let ((p (zz-pair \"undecided\"))) (define-coding-system-alias (cdr p) 'utf-8) (prog1 (list (progn (set-terminal-coding-system-internal (cdr p)) (eq (terminal-coding-system) (cdr p))) (progn (set-terminal-coding-system-internal (car p)) (terminal-coding-system))) (set-terminal-coding-system-internal nil)))",
        "(t nil)",
    ),
    (
        "(let ((m (zz-pair \":mnemonic\")) (r (zz-pair \":post-read-conversion\"))) (define-coding-system 'zz-cp \"x\" :coding-type 'utf-8 :mnemonic ?Z) (list (progn (coding-system-put 'zz-cp (car m) ?Q) (coding-system-mnemonic 'zz-cp)) (progn (coding-system-put 'zz-cp (cdr m) ?R) (coding-system-mnemonic 'zz-cp)) (condition-case e (coding-system-put 'zz-cp (car r) 5) (error e)) (condition-case e (coding-system-put 'zz-cp (cdr r) 5) (error e)) (plist-get (coding-system-plist 'zz-cp) (cdr m))))",
        "(81 81 (wrong-type-argument symbolp 5) 5 82)",
    ),
    (
        "(let ((b (zz-pair \"big\")) (l (zz-pair \"little\"))) (list (condition-case e (progn (define-coding-system-internal 'zz-e1 ?x 'utf-16 nil t nil nil nil nil nil nil nil nil nil (car b)) (list (encode-coding-string \"a\" 'zz-e1) (coding-system-get 'zz-e1 :endian))) (error e)) (condition-case e (progn (define-coding-system-internal 'zz-e2 ?x 'utf-16 nil t nil nil nil nil nil nil nil nil nil (cdr b)) (list (encode-coding-string \"a\" 'zz-e2) (coding-system-get 'zz-e2 :endian))) (error e)) (condition-case e (progn (define-coding-system-internal 'zz-e3 ?x 'utf-16 nil t nil nil nil nil nil nil nil nil nil (car l)) (list (encode-coding-string \"a\" 'zz-e3) (eq (coding-system-get 'zz-e3 :endian) (car l)))) (error e)) (condition-case e (progn (define-coding-system-internal 'zz-e4 ?x 'utf-16 nil t nil nil nil nil nil nil nil nil nil (cdr l)) (encode-coding-string \"a\" 'zz-e4)) (error e)) (condition-case e (progn (define-coding-system-internal 'zz-e5 ?x 'utf-16 nil t nil nil nil nil nil nil nil nil nil nil) (list (encode-coding-string \"a\" 'zz-e5) (eq (coding-system-get 'zz-e5 :endian) (car b)))) (error e))))",
        "((\"\u{0}a\" nil) (error \"Invalid endian: big\") (\"a\u{0}\" nil) (error \"Invalid endian: little\") (\"\u{0}a\" nil))",
    ),
    (
        "(let ((p (zz-pair \"write-region\")) (i (zz-pair \"insert-file-contents\")) (n (zz-pair \"open-network-stream\"))) (let ((file-coding-system-alist '((\"\\\\.zzq\\\\'\" . latin-1))) (process-coding-system-alist '((\"zzq\" . utf-16))) (network-coding-system-alist '((\"zzq\" . utf-8)))) (put (cdr p) 'target-idx 2) (put (cdr i) 'target-idx 0) (put (cdr n) 'target-idx 3) (list (find-operation-coding-system (car p) 1 2 \"a.zzq\") (find-operation-coding-system (cdr p) 1 2 \"a.zzq\") (find-operation-coding-system (car i) \"a.zzq\") (find-operation-coding-system (cdr i) \"a.zzq\") (condition-case e (find-operation-coding-system (car i) (cons \"a.zzq\" (current-buffer))) (error e)) (condition-case e (find-operation-coding-system (cdr i) (cons \"a.zzq\" (current-buffer))) (error e)) (condition-case e (find-operation-coding-system (car n) 1 2 3 t) (error e)) (condition-case e (find-operation-coding-system (cdr n) 1 2 3 t) (error e)) (find-operation-coding-system (car n) 1 2 3 \"zzq\") (find-operation-coding-system (cdr n) 1 2 3 \"zzq\"))))",
        "((latin-1 . latin-1) (utf-16 . utf-16) (latin-1 . latin-1) (utf-16 . utf-16) (latin-1 . latin-1) (error \"Invalid argument 1 of operation `insert-file-contents'\") nil (error \"Invalid argument 4 of operation `open-network-stream'\") (utf-8 . utf-8) (utf-16 . utf-16))",
    ),
];

#[test]
fn coding_options_and_operations_are_their_symbols_not_their_names() {
    assert_gnu_answers(&[TWIN_HELPERS, CODING_OPTION_OF_ITS_SYMBOL_ANSWERS].concat());
}

/// Fdefine_coding_system_internal takes a coding type EQ to Qcharset,
/// Qutf_8 or another type symbol and an eol type EQ to Qunix, Qdos or
/// Qmac, and raw_text_coding_system makes a unibyte buffer's coding
/// Qraw_text: after an `unintern' of each name the symbol interned since
/// is no type or eol type, and a unibyte read is still the raw text of
/// the old `raw-text'.
const CODING_TYPE_OF_ITS_SYMBOL_ANSWERS: &[(&str, &str)] = &[
    (
        "(let ((u (zz-pair \"unix\")) (d (zz-pair \"dos\"))) (list (condition-case e (progn (define-coding-system-internal 'zz-l1 ?x 'raw-text nil t nil nil nil nil nil nil nil (car d)) (encode-coding-string \"a\\nb\" 'zz-l1)) (error e)) (condition-case e (progn (define-coding-system-internal 'zz-l2 ?x 'raw-text nil t nil nil nil nil nil nil nil (cdr d)) (encode-coding-string \"a\\nb\" 'zz-l2)) (error e)) (condition-case e (progn (define-coding-system-internal 'zz-l3 ?x 'raw-text nil t nil nil nil nil nil nil nil (cdr u)) (coding-system-eol-type 'zz-l3)) (error e))))",
        "(\"a\u{d}\nb\" (error \"Invalid eol-type\") (error \"Invalid eol-type\"))",
    ),
    (
        "(let ((p (zz-pair \"raw-text\")) (f (make-temp-file \"zz-rt\"))) (with-temp-file f (insert \"ab\\r\\nc\")) (prog1 (mapcar (lambda (c) (condition-case e (with-temp-buffer (set-buffer-multibyte nil) (let ((coding-system-for-read c)) (insert-file-contents f)) (list (buffer-string) (eq last-coding-system-used (car p)) (symbol-name last-coding-system-used))) (error e))) '(latin-1 undecided latin-1-dos)) (delete-file f)))",
        "((\"ab\nc\" nil \"raw-text-dos\") (\"ab\nc\" nil \"raw-text-dos\") (\"ab\nc\" nil \"raw-text-dos\"))",
    ),
    (
        "(let ((p (zz-pair \"raw-text\")) (u (zz-pair \"utf-8\")) (c (zz-pair \"charset\"))) (list (condition-case e (progn (define-coding-system-internal 'zz-t1 ?x (car u) nil t nil nil nil nil nil nil nil nil nil) (list (decode-coding-string \"\\303\\251\" 'zz-t1) (eq (coding-system-type 'zz-t1) (car u)))) (error e)) (condition-case e (progn (define-coding-system-internal 'zz-t2 ?x (cdr u) nil t nil nil nil nil nil nil nil nil nil) (decode-coding-string \"\\303\\251\" 'zz-t2)) (error e)) (condition-case e (progn (define-coding-system-internal 'zz-t3 ?x (cdr p) nil t nil nil nil nil nil nil nil nil) (decode-coding-string \"\\303\\251\" 'zz-t3)) (error e)) (condition-case e (progn (define-coding-system-internal 'zz-t4 ?x (car c) '(iso-8859-1) t nil nil nil nil nil nil nil nil) (decode-coding-string \"\\351\" 'zz-t4)) (error e)) (condition-case e (progn (define-coding-system-internal 'zz-t5 ?x (cdr c) '(iso-8859-1) t nil nil nil nil nil nil nil nil) (decode-coding-string \"\\351\" 'zz-t5)) (error e))))",
        "((\"é\" nil) (error \"Invalid coding system type: utf-8\") (error \"Invalid coding system type: raw-text\") #(\"é\" 0 1 (charset iso-8859-1)) (error \"Invalid coding system type: charset\"))",
    ),
];

#[test]
fn coding_types_and_eol_types_are_their_symbols_not_their_names() {
    assert_gnu_answers(&[TWIN_HELPERS, CODING_TYPE_OF_ITS_SYMBOL_ANSWERS].concat());
}

/// process.c finds make-process's, make-pipe-process's and
/// make-network-process's arguments with plist_get of QCname, QCcommand
/// and the other keywords, and process-contact's KEY with Fplist_get;
/// it compares a connection type with Qpty and Qpipe, a family with
/// Qipv4, a stream with Qstdin and Qstdout and delete-process's argument
/// with Qmessage: after an `unintern' of each name the old symbol is still
/// the keyword or the value, and the symbol interned since is an ordinary
/// one.
const PROCESS_ARGUMENT_OF_ITS_SYMBOL_ANSWERS: &[(&str, &str)] = &[
    (
        "(let ((i (zz-pair \"stdin\")) (m (zz-pair \"message\"))) (let ((p (make-process :name \"zzt\" :command '(\"sleep\" \"1\") :connection-type 'pty))) (prog1 (list (stringp (process-tty-name p (car i))) (condition-case e (process-tty-name p (cdr i)) (error e)) (condition-case e (delete-process (cdr m)) (error e))) (delete-process p))))",
        "(t (error \"Unknown stream\" stdin) (wrong-type-argument processp message))",
    ),
    (
        "(let ((o (zz-pair \"stdout\"))) (let ((p (make-process :name \"zzt2\" :command '(\"sleep\" \"1\") :connection-type 'pty))) (prog1 (list (stringp (process-tty-name p (car o))) (condition-case e (process-tty-name p (cdr o)) (error e))) (delete-process p))))",
        "(t (error \"Unknown stream\" stdout))",
    ),
    (
        "(let ((f (zz-pair \"ipv4\")) (h (zz-pair \":host\")) (s (zz-pair \":service\"))) (list (condition-case e (let ((p (make-network-process :name \"zzn1\" :server t :service t :host \"127.0.0.1\" :family (car f)))) (prog1 (list (process-contact p (car h)) (process-contact p (cdr h)) (integerp (process-contact p (car s))) (process-contact p (cdr s)) (car (process-contact p))) (delete-process p))) (error e)) (condition-case e (make-network-process :name \"zzn2\" :server t :service t :host \"127.0.0.1\" :family (cdr f)) (error e)) (condition-case e (let ((p (make-network-process :name \"zzn3\" :server t (car s) t (cdr h) \"127.0.0.1\" :family (car f)))) (prog1 (list (process-contact p (car h)) (process-contact p (cdr h)) (car (process-contact p))) (delete-process p))) (error e))))",
        "((\"127.0.0.1\" nil t nil \"127.0.0.1\") (error \"Unknown address family\") (nil \"127.0.0.1\" nil))",
    ),
    (
        "(let ((b (zz-pair \":buffer\"))) (let ((p (make-process :name \"zz9\" :command '(\"true\") :stderr (get-buffer-create \"zz9e\")))) (prog1 (list (process-name p) (buffer-name (process-buffer (get-process \"zz9 stderr\")))) (delete-process p))))",
        "(\"zz9\" \"zz9e\")",
    ),
    (
        "(let ((nm (zz-pair \":name\")) (c (zz-pair \":command\")) (ct (zz-pair \":connection-type\")) (pp (zz-pair \"pipe\"))) (list (condition-case e (let ((p (make-process (car nm) \"zz1\" (car c) '(\"true\") (car ct) (car pp)))) (prog1 (list (process-name p) (process-command p) (process-tty-name p)) (delete-process p))) (error e)) (condition-case e (make-process (cdr nm) \"zz2\" (car c) '(\"true\")) (error e)) (condition-case e (let ((p (make-process (car nm) \"zz3\" (cdr c) '(\"true\")))) (prog1 (process-command p) (delete-process p))) (error e)) (condition-case e (let ((p (make-process (car nm) \"zz4\" (car c) '(\"true\") (cdr ct) 'pty))) (prog1 (stringp (process-tty-name p)) (delete-process p))) (error e)) (condition-case e (let ((p (make-process (car nm) \"zz5\" (car c) '(\"true\") (car ct) (cdr pp)))) (prog1 (process-tty-name p) (delete-process p))) (error (list (car e) (cadr e)))) (condition-case e (make-pipe-process (cdr nm) \"zz6\") (error e)) (condition-case e (let ((p (make-pipe-process (car nm) \"zz7\"))) (prog1 (process-name p) (delete-process p))) (error e))))",
        "((\"zz1\" (\"true\") nil) (error \"Missing :name keyword parameter\") nil t (file-error \"Unknown connection type\") (error \"Missing :name keyword parameter\") \"zz7\")",
    ),
];

#[test]
fn process_arguments_and_options_are_their_symbols_not_their_names() {
    assert_gnu_answers(&[TWIN_HELPERS, PROCESS_ARGUMENT_OF_ITS_SYMBOL_ANSWERS].concat());
}

/// gnutls.c compares an error with Qgnutls_e_again (Fgnutls_errorp), a
/// warning with QCinvalid and the others
/// (Fgnutls_peer_status_warning_describe) and a method plist's key with
/// QCdigest_algorithm_id, and looks a digest's symbol up in the list
/// Fgnutls_digests makes of names it interns: after an `unintern' of each
/// name the old symbol is still the error, the warning and the key, and a
/// digest is the symbol interned under its name now.
const GNUTLS_NAME_OF_ITS_SYMBOL_ANSWERS: &[(&str, &str)] = &[
    (
        "(let ((p (zz-pair \"gnutls-e-again\"))) (list (gnutls-errorp (car p)) (gnutls-errorp (cdr p))))",
        "(nil t)",
    ),
    (
        "(let ((p (zz-pair \":invalid\"))) (list (gnutls-peer-status-warning-describe (car p)) (gnutls-peer-status-warning-describe (cdr p))))",
        "(\"certificate could not be verified\" nil)",
    ),
    (
        "(let ((p (zz-pair \"SHA256\")) (k (zz-pair \":digest-algorithm-id\"))) (list (condition-case e (length (gnutls-hash-digest (car p) \"a\")) (error e)) (condition-case e (length (gnutls-hash-digest (cdr p) \"a\")) (error e)) (condition-case e (length (gnutls-hash-digest \"SHA256\" \"a\")) (error e)) (condition-case e (length (gnutls-hash-digest (list (car k) 6) \"a\")) (error e)) (condition-case e (length (gnutls-hash-digest (list (cdr k) 6) \"a\")) (error e))))",
        "((error \"GnuTLS digest-method is invalid or not found\" SHA256) 32 32 32 (error \"GnuTLS digest-method is invalid or not found\" (:digest-algorithm-id 6)))",
    ),
    (
        "(length (gnutls-hash-digest (cdr (assq (intern \"SHA256\") (gnutls-digests))) \"a\"))",
        "32",
    ),
];

#[test]
fn gnutls_errors_warnings_and_digests_are_their_symbols_not_their_names() {
    assert_gnu_answers(&[TWIN_HELPERS, GNUTLS_NAME_OF_ITS_SYMBOL_ANSWERS].concat());
}

/// inotify.c compares an aspect with Qcreate and the others
/// (symbol_to_inotifymask), doc.c's Snarf-documentation puts
/// Qvariable_documentation, lread.c's readevalloop calls
/// `load-read-function' whatever symbol it is and compares an eager
/// expansion's head with Qprogn, and eval.c compares an autoload's head
/// with Qautoload (AUTOLOADP) and its kind and MACRO-ONLY with Qmacro
/// (Fautoload_do_load): after an `unintern' of each name the old symbol
/// is still the aspect, the property, the reader, the head or the kind,
/// and the symbol interned since is an ordinary one.
const LOADING_HEAD_OF_ITS_SYMBOL_ANSWERS: &[(&str, &str)] = &[
    (
        "(let ((p (zz-pair \"create\"))) (list (condition-case e (let ((w (inotify-add-watch temporary-file-directory (list (car p)) #'ignore))) (inotify-rm-watch w) 'ok) (error e)) (condition-case e (let ((w (inotify-add-watch temporary-file-directory (list (cdr p)) #'ignore))) (inotify-rm-watch w) 'ok) (error e))))",
        "(ok (file-notify-error \"Unknown aspect\" \"Invalid argument\" create))",
    ),
    (
        "(let ((p (zz-pair \"variable-documentation\"))) (Snarf-documentation \"DOC\") (list (integerp (get 'fill-column (car p))) (get 'fill-column (cdr p))))",
        "(t nil)",
    ),
    (
        "(let ((p (zz-pair \"read\"))) (list (with-temp-buffer (insert \"(setq zz-lr1 1)\") (let ((load-read-function (car p))) (condition-case e (progn (eval-buffer) zz-lr1) (error e)))) (with-temp-buffer (insert \"(setq zz-lr2 2)\") (let ((load-read-function (cdr p))) (condition-case e (progn (eval-buffer) zz-lr2) (error e)))) (let ((f (make-temp-file \"zz-lrf\" nil \".el\" \"(setq zz-lr3 3)\"))) (prog1 (let ((load-read-function (cdr p))) (condition-case e (progn (load f nil t) zz-lr3) (error e))) (delete-file f)))))",
        "(1 (void-function read) (void-function read))",
    ),
    (
        "(let ((p (zz-pair \"progn\"))) (defalias 'zz-mac1 (cons 'macro (lambda () (list (cdr p) '(setq zz-ep1 1) '(setq zz-ep2 2))))) (defalias 'zz-mac2 (cons 'macro (lambda () (list (car p) '(setq zz-ep3 3) '(setq zz-ep4 4))))) (let ((f (make-temp-file \"zz-ep\" nil \".el\" \"(zz-mac1)\")) (g (make-temp-file \"zz-ep\" nil \".el\" \"(zz-mac2)\"))) (prog1 (list (condition-case e (progn (load f nil t) (list (boundp 'zz-ep1) (boundp 'zz-ep2))) (error e)) (condition-case e (progn (load g nil t) (list zz-ep3 zz-ep4)) (error e))) (delete-file f) (delete-file g))))",
        "((void-function progn) (3 4))",
    ),
    (
        "(let ((p (zz-pair \"macro\"))) (list (condition-case e (autoload-do-load (list 'autoload \"zz-nofile\" nil nil (cdr p)) 'zz-al3 (car p)) (error (car e))) (condition-case e (autoload-do-load (list 'autoload \"zz-nofile\" nil nil (car p)) 'zz-al3 (car p)) (error (car e))) (condition-case e (autoload-do-load (list 'autoload \"zz-nofile\" nil nil nil) 'zz-al4 (cdr p)) (error (car e))) (condition-case e (autoload-do-load (list 'autoload \"zz-nofile\" nil nil nil) 'zz-al4 (car p)) (error (car e)))))",
        "((autoload \"zz-nofile\" nil nil macro) file-missing nil (autoload \"zz-nofile\" nil nil nil))",
    ),
    (
        "(let ((p (zz-pair \"autoload\"))) (fset 'zz-al1 (list (cdr p) \"zz-nonexistent-file\")) (list (condition-case e (funcall 'zz-al1) (error e)) (condition-case e (autoload-do-load (list (cdr p) \"zz-nonexistent-file\") 'zz-al2) (error e)) (condition-case e (autoload-do-load (list (car p) \"zz-nonexistent-file\") 'zz-al2) (error (car e)))))",
        "((invalid-function zz-al1) (autoload \"zz-nonexistent-file\") file-missing)",
    ),
];

#[test]
fn loading_heads_and_aspects_are_their_symbols_not_their_names() {
    assert_gnu_answers(&[TWIN_HELPERS, LOADING_HEAD_OF_ITS_SYMBOL_ANSWERS].concat());
}

/// eval.c compares a lambda list's keyword with Qand_rest and
/// Qand_optional (lambda_arity) and a form's head with Qlambda and
/// Qinteractive (Finteractive_form); keyboard.c a list event's head with
/// Qmode_line and the others (lucid_event_type_list_p); keymap.c a
/// keymap's head with Qkeymap and Qmenu_item (Fcopy_keymap); minibuf.c a
/// flag with Qlambda and Qmetadata (Finternal_complete_buffer); fileio.c
/// a flag with Qautosaved; indent.c PIXELWISE with Qcolumns; fns.c sort's
/// keywords with QClessp and the others and an algorithm with Qsha256 and
/// the others (Fsecure_hash); json.c its options with QCobject_type and
/// the others and makes QCnull its null object; sqlite.c a value with
/// Qfalse and a return type with Qfull; timefns.c a zone with Qwall and a
/// form with Qlist and Qinteger: after an `unintern' of each name the old
/// symbol is still the keyword, the head or the value, and the symbol
/// interned since is an ordinary one.
const PRIMITIVE_OPTION_OF_ITS_SYMBOL_ANSWERS: &[(&str, &str)] = &[
    (
        "(mapcar (lambda (f) (condition-case e (func-arity f) (error e))) (list (quote (lambda 5)) (quote (lambda (a &body b))) (quote (lambda (a . b))) (quote (lambda (a 1))) (quote (lambda (a &optional b &rest c)))))",
        "((invalid-function (lambda 5)) (3 . 3) (invalid-function (lambda (a . b))) (invalid-function (lambda (a 1))) (1 . many))",
    ),
    (
        "(let ((r (zz-pair \"&rest\")) (o (zz-pair \"&optional\"))) (list (func-arity (list 'lambda (list 'a (car r) 'b))) (func-arity (list 'lambda (list 'a (cdr r) 'b))) (func-arity (list 'lambda (list 'a (car o) 'b))) (func-arity (list 'lambda (list 'a (cdr o) 'b)))))",
        "((1 . many) (3 . 3) (1 . 2) (3 . 3))",
    ),
    (
        "(let ((p (zz-pair \"mode-line\")) (m (make-sparse-keymap))) (list (condition-case e (progn (define-key m (vector (list (car p) 'mouse-1)) 'zz1) (lookup-key m (vector (list (car p) 'mouse-1)))) (error e)) (condition-case e (progn (define-key m (vector (list (cdr p) 'control ?a)) 'zz2) (list (lookup-key m [?\\C-a]) (lookup-key m (vector (list (cdr p) 'control ?a))))) (error e))))",
        "(zz1 (error \"Two bases given in one event\"))",
    ),
    (
        "(let ((k (zz-pair \"keymap\")) (mi (zz-pair \"menu-item\"))) (let* ((sub (list (car k) '(?b . zzb))) (nsub (list (cdr k) '(?b . zzb))) (m (list (car k) (cons ?a sub) (cons ?c nsub) (list ?d (car mi) \"x\" sub) (list ?e (cdr mi) \"x\" sub))) (c (copy-keymap m))) (list (eq (cdr (assq ?a c)) sub) (eq (cdr (assq ?c c)) nsub) (eq (nth 3 (assq ?d c)) sub) (eq (nth 3 (assq ?e c)) sub))))",
        "(nil t nil t)",
    ),
    (
        "(let ((p (zz-pair \"autosaved\"))) (with-temp-buffer (list (progn (restore-buffer-modified-p (car p)) (buffer-modified-p)) (progn (restore-buffer-modified-p nil) (restore-buffer-modified-p (cdr p)) (buffer-modified-p)))))",
        "(autosaved t)",
    ),
    (
        "(let ((c (zz-pair \"columns\")) (r (zz-pair \"relative\"))) (with-temp-buffer (set-window-buffer nil (current-buffer)) (dotimes (_ 200) (insert \"x\\n\")) (goto-char 3) (list (let ((display-line-numbers t)) (list (line-number-display-width (car c)) (line-number-display-width (cdr c)))) (let ((display-line-numbers (car r))) (line-number-display-width)) (let ((display-line-numbers (cdr r))) (line-number-display-width)))))",
        "((4.0 4) 2 2)",
    ),
    (
        "(let ((l (zz-pair \":lessp\")) (r (zz-pair \":reverse\"))) (list (condition-case e (sort (list 3 1 2) (car l) #'<) (error e)) (condition-case e (sort (list 3 1 2) (cdr l) #'<) (error e)) (condition-case e (sort (list 3 1 2) (car r) t) (error e)) (condition-case e (sort (list 3 1 2) (cdr r) t) (error e))))",
        "((1 2 3) (error \"Invalid keyword argument\" :lessp) (3 2 1) (error \"Invalid keyword argument\" :reverse))",
    ),
    (
        "(let ((o (zz-pair \":object-type\")) (a (zz-pair \"alist\")) (n (zz-pair \":null\"))) (list (condition-case e (json-parse-string \"{\\\"a\\\":1}\" (car o) (car a)) (error e)) (condition-case e (json-parse-string \"{\\\"a\\\":1}\" (cdr o) (car a)) (error e)) (condition-case e (json-parse-string \"{\\\"a\\\":1}\" (car o) (cdr a)) (error e)) (eq (json-parse-string \"null\") (car n)) (condition-case e (json-serialize (vector (car n))) (error e)) (condition-case e (json-serialize (vector (cdr n))) (error e))))",
        "(((a . 1)) (error \"One of :object-type, :array-type, :null-object or :false-object should be specified\" alist) (error \"One of hash-table, alist or plist should be specified\" alist) t \"[null]\" (wrong-type-argument json-value-p :null))",
    ),
    (
        "(let ((f (zz-pair \"false\")) (fu (zz-pair \"full\")) (db (sqlite-open))) (list (sqlite-select db \"select ?\" (list (car f))) (condition-case e (sqlite-select db \"select ?\" (list (cdr f))) (error e)) (sqlite-select db \"select 1 as a\" nil (car fu)) (sqlite-select db \"select 1 as a\" nil (cdr fu))))",
        "(((0)) (sqlite-error \"invalid argument\") ((\"a\") (1)) ((1)))",
    ),
    (
        "(let ((p (zz-pair \"sha256\"))) (list (length (secure-hash (car p) \"a\")) (condition-case e (secure-hash (cdr p) \"a\") (error e))))",
        "(64 (error \"Invalid algorithm arg: sha256\"))",
    ),
    (
        "(let ((l (zz-pair \"lambda\")) (m (zz-pair \"metadata\")) (i (zz-pair \"interactive\"))) (list (internal-complete-buffer \"*scratch*\" nil (car l)) (internal-complete-buffer \"*scratch*\" nil (cdr l)) (car (internal-complete-buffer \"\" nil (car m))) (internal-complete-buffer \"\" nil (cdr m)) (interactive-form (list (car l) nil (list (car i) \"p\"))) (interactive-form (list (cdr l) nil (list (car i) \"p\"))) (interactive-form (list (car l) nil (list (cdr i) \"p\")))))",
        "(t nil metadata nil (interactive \"p\") nil nil)",
    ),
    (
        "(let ((w (zz-pair \"wall\")) (l (zz-pair \"list\")) (i (zz-pair \"integer\"))) (list (condition-case e (length (decode-time 0 (car w))) (error e)) (condition-case e (decode-time 0 (cdr w)) (error (car e))) (time-convert 5 (car l)) (condition-case e (time-convert 5 (cdr l)) (error e)) (time-convert '(5 . 2) (car i)) (condition-case e (time-convert '(5 . 2) (cdr i)) (error e))))",
        "(9 error (0 5 0 0) (error \"Invalid time frequency\" list) 2 (error \"Invalid time frequency\" integer))",
    ),
];

#[test]
fn primitive_options_and_heads_are_their_symbols_not_their_names() {
    assert_gnu_answers(&[TWIN_HELPERS, PRIMITIVE_OPTION_OF_ITS_SYMBOL_ANSWERS].concat());
}
