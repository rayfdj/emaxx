;;; -*- lexical-binding: t; -*-
;; eval.c:unbind_to (COUNT, VALUE) of an interpreted form's dynamic
;; bindings while a signal or a throw is on its way out of the form: the
;; variable's `unlet' watcher conses enough to collect, and the handler
;; outside gets the signal's data, or the catch the thrown value, whole.
;; The forms: a function with dynamic binding (eval.c:funcall_lambda), a
;; signal through its unwind-protect; `let' and `let*'; a throw through
;; `let'; a dynamic condition-case's handler that signals while its
;; variable is bound; a macro expander that signals while `lexical-binding' is bound.
(defvar unbind-param nil)
(defvar unbind-log nil)
(defvar unbind-signals nil)
(defvar unbind-on nil)
(defun unbind-cons (n)
  (let ((acc nil))
    (dotimes (i n) (push (cons i (make-string 2 ?a)) acc))
    (length acc)))
(let ((lexical-binding nil))
  (setq unbind-signals
        (eval '(lambda (unbind-param x)
                 (unwind-protect (car x) (setq unbind-param 'changed)))
              nil)))
(defmacro unbind-bad-macro ()
  (signal 'error (list "macro" (make-string 3 ?m) (list 7 8))))
(setq gc-cons-threshold 40000 gc-cons-percentage 0.0)
(dolist (variable '(unbind-param lexical-binding))
  (add-variable-watcher
   variable
   (lambda (symbol new operation _where)
     (when (and unbind-on (eq operation 'unlet))
       (unbind-cons 500)
       (push (list symbol operation new) unbind-log)))))
(setq unbind-on t)
(let ((results
       (list (condition-case err
                 (funcall unbind-signals 2 3)
               (error (list 'err err)))
             (condition-case err
                 (let ((unbind-param 1))
                   (signal 'error (list "let" (make-string 3 ?l) (list 1 2))))
               (error (list 'err err)))
             (condition-case err
                 (let* ((unbind-param 2))
                   (signal 'error (list "let*" (make-string 3 ?s) (list 3 4))))
               (error (list 'err err)))
             (catch 'unbind-tag
               (let ((unbind-param 3))
                 (throw 'unbind-tag (list "throw" (make-string 3 ?t) (list 5 6)))))
             (condition-case err
                 (eval '(condition-case unbind-param
                            (signal 'error (list "body"))
                          (error (signal 'error (list "handler" (make-string 3 ?h)
                                                      (list 9 10)))))
                       nil)
               (error (list 'err err)))
             (condition-case err
                 (eval '(unbind-bad-macro) t)
               (error (list 'err err))))))
  (setq unbind-on nil)
  (setq gc-cons-threshold 800000)
  (prin1 (list (interpreted-function-p unbind-signals)
               results
               unbind-param
               (reverse unbind-log)))
  (terpri))
