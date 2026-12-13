;;; -*- lexical-binding: t; -*-
(require 'comp)
;; A throw out of post-gc-hook, in a collection the evaluator began under
;; native code's funcall, to a catch of that native code: eval.c's
;; unwind_to_catch runs, innermost first, the interpreted unwind-protect
;; cleanups and the watched binding's unbinding between the collection
;; and the catch, which read lexical variables and yield to another
;; thread.  The native code then goes on consing, collecting and calling.
(defvar hook-count 0)
(defvar exit-log nil)
(defvar other 0)
(defvar watched nil)
(defvar catcher nil)
(let ((comp-no-spawn nil) (comp-running-batch-compilation t))
  (setq catcher
        (native-compile
         '(lambda (f n)
            (let ((r (catch 'out (funcall f n))) (acc nil))
              (garbage-collect)
              (dotimes (i 2000) (push (cons i (make-string 3 ?x)) acc))
              (garbage-collect)
              (list r (length acc) (funcall 'after-fn 1 2)))))))
(defun after-fn (a b) (let ((c (+ a b))) (list a b c)))
(add-variable-watcher
 'watched
 (lambda (_symbol new operation _where)
   (when (memq operation '(let unlet))
     (thread-yield)
     (push (list 'watch operation new) exit-log))))
(defun alloc-eval (n)
  (let ((outer-lex (list 'outer n)))
    (unwind-protect
        (let ((watched 'bound))
          (eval `(let ((inner-lex 'inner) (kept nil))
                   (unwind-protect
                       (dotimes (i ,n) (push (make-list 8 i) kept))
                     (thread-yield)
                     (push (list 'inner-cleanup inner-lex) exit-log)))
                t))
      (thread-yield)
      (push (list 'outer-cleanup outer-lex) exit-log))))
(setq gc-cons-threshold 100000 gc-cons-percentage 0.0)
(setq post-gc-hook
      (list (lambda ()
              (setq hook-count (1+ hook-count))
              (when (= hook-count 2) (thread-yield) (throw 'out 'thrown)))))
(let* ((th (make-thread
            (lambda () (dotimes (_ 30) (setq other (1+ other)) (thread-yield)) other)))
       (r (condition-case e (funcall catcher #'alloc-eval 5000)
            (error (list 'outer-error e)))))
  (setq post-gc-hook nil)
  (prin1 (list r (reverse exit-log) (thread-join th) watched)))
(terpri)
