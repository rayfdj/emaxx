;;; -*- lexical-binding: t; -*-
(require 'comp)
;; post-gc-hook, in a collection the evaluator began under native code's
;; funcall, yields to another thread and then throws to a catch of that
;; native code; the interpreted caller of the native code then reads its
;; own lexical variable, the other thread, and joins it.
(defvar hook-count 0)
(defvar other 0)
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
(defun after-fn (a b) (list a b (+ a b)))
(defun alloc (n)
  (let ((kept nil)) (dotimes (i n) (push (make-list 8 i) kept)) (length kept)))
(setq gc-cons-threshold 100000 gc-cons-percentage 0.0)
(defun run-case ()
  (let ((th (make-thread
             (lambda () (dotimes (_ 30) (setq other (1+ other)) (thread-yield)) other))))
    (setq post-gc-hook
          (list (lambda ()
                  (setq hook-count (1+ hook-count))
                  (when (= hook-count 2) (thread-yield) (throw 'out 'thrown)))))
    (list (funcall catcher #'alloc 5000) (thread-join th))))
(prin1 (condition-case e (run-case) (error (list 'outer-error e))))
(setq post-gc-hook nil)
(terpri)
