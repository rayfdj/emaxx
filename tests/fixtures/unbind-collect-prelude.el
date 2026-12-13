;;; -*- lexical-binding: t; -*-
;; What the fixtures of eval.c:unbind_to (COUNT, VALUE) in a primitive
;; share.  A primitive binds a variable around Lisp that signals or
;; throws; the exit unbinds the variable, whose watcher conses enough to
;; collect while the signal's data or the thrown value is on its way to
;; the handler or the catch outside, which gets it whole.  An arm names
;; the variable whose unbinding conses, and answers the data caught and
;; whether that watcher ran.  A global C variable's unbinding notifies
;; `set' and then `unlet', a variable local when set only `set'.
(defvar unbind-on nil)
(defvar unbind-fail-on nil)
(defvar unbind-ran nil)
(defun unbind-cons (n)
  (let ((acc nil))
    (dotimes (i n) (push (cons i (make-string 2 ?a)) acc))
    (length acc)))
(defun unbind-deep (n)
  (if (> n 0) (1+ (unbind-deep (1- n))) 0))
(defun unbind-data (tag)
  (list tag (make-string 3 ?x) (list 1 2)))
(defun unbind-fail (tag)
  (signal 'error (unbind-data tag)))
(defun unbind-throw (tag)
  (throw 'unbind-tag (unbind-data tag)))
;; The watcher of each of VARIABLES: its binding signals while the
;; variable is `unbind-fail-on' (once), and its unbinding conses while it
;; is `unbind-on'.
(defun unbind-watch (&rest variables)
  (dolist (variable variables)
    (add-variable-watcher
     variable
     (lambda (symbol _new operation _where)
       (cond ((and (eq symbol unbind-fail-on) (eq operation 'let))
              (setq unbind-fail-on nil)
              (unbind-fail "let"))
             ((and (eq symbol unbind-on) (memq operation '(unlet set)))
              (unbind-deep 40)
              (unbind-cons 1500)
              (setq unbind-ran t)))))))
(defmacro unbind-case (variable &rest body)
  (declare (indent 1))
  `(progn
     (setq unbind-ran nil)
     (list (condition-case err
               (catch 'unbind-tag
                 (let ((unbind-on ',variable)) ,@body))
             (error (list 'err err)))
           unbind-ran)))
(defun unbind-report (results)
  (setq gc-cons-threshold 800000)
  (dolist (result results)
    (prin1 result)
    (terpri)))
(setq gc-cons-threshold 40000 gc-cons-percentage 0.0)
