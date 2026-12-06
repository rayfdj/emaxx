;;; -*- lexical-binding: t; -*-
;; eval.c:unbind_to (COUNT, VALUE) of a primitive's own dynamic bindings
;; while a signal from the Lisp it called is on its way out: the bound
;; variable's `unlet' watcher conses enough to collect, and the handler
;; outside gets the signal's data whole.  The primitives:
;; insdel.c:signal_before_change and signal_after_change (their binding of
;; inhibit-modification-hooks), print.c's print-unreadable-function (its
;; own binding to nil while it is called) under prin1-to-string (whose
;; binding of inhibit-modification-hooks), prin1-to-string's OVERRIDES
;; (print-length), lread.c:Feval_region and Feval_buffer (their binding of
;; standard-output), and dired.c:file_name_completion (its binding of
;; default-directory) with a predicate that signals.
(defvar unbind-log nil)
(defvar unbind-on nil)
(defun unbind-cons (n)
  (let ((acc nil))
    (dotimes (i n) (push (cons i (make-string 2 ?a)) acc))
    (length acc)))
(defun unbind-fail (tag)
  (signal 'error (list tag (make-string 3 ?x) (list 1 2))))
(defvar unbind-dir (make-temp-file "unbind" t))
(with-temp-file (expand-file-name "alpha" unbind-dir) (insert "a"))
(setq gc-cons-threshold 40000 gc-cons-percentage 0.0)
(dolist (variable '(inhibit-modification-hooks print-unreadable-function
                    print-length standard-output default-directory))
  (add-variable-watcher
   variable
   (lambda (symbol _new operation _where)
     (when (and unbind-on (eq operation 'unlet))
       (unbind-cons 1500)
       (push symbol unbind-log)))))
(defmacro unbind-case (&rest body)
  `(condition-case err
       (let ((unbind-on t)) ,@body)
     (error (list 'err err))))
(let ((results
       (unwind-protect
           (list
            (unbind-case
             (with-temp-buffer
               (let ((before-change-functions
                      (list (lambda (_b _e) (unbind-fail "before")))))
                 (insert "x"))))
            (unbind-case
             (with-temp-buffer
               (let ((after-change-functions
                      (list (lambda (_b _e _l) (unbind-fail "after")))))
                 (insert "x"))))
            (unbind-case
             (let ((print-unreadable-function
                    (lambda (_object _escape) (unbind-fail "unreadable"))))
               (prin1-to-string (make-marker))))
            (unbind-case
             (let ((print-unreadable-function
                    (lambda (_object _escape) (unbind-fail "overrides"))))
               (prin1-to-string (make-marker) nil '((length . 3)))))
            (unbind-case
             (with-temp-buffer
               (insert "(unbind-fail \"region\")")
               (eval-region (point-min) (point-max))))
            (unbind-case
             (with-temp-buffer
               (insert "(unbind-fail \"buffer\")")
               (eval-buffer)))
            (unbind-case
             (file-name-completion "al" unbind-dir
                                   (lambda (_name) (unbind-fail "completion")))))
         (delete-directory unbind-dir t))))
  (setq gc-cons-threshold 800000)
  (prin1 (list results (>= (length unbind-log) 7)))
  (terpri))
