;;; -*- lexical-binding: t; -*-
(require 'comp)
;; alloc.c:garbage_collect begun by byte code's maybe_gc (exec_byte_code's
;; backward branch and Ffuncall) under native code's funcall: post-gc-hook
;; throws to a catch of the byte-compiled function that is consing, which
;; eval.c:unwind_to_catch reaches over the collection.  The native caller
;; then goes on.
(defvar hook-caller nil)
(defvar hook-count 0)
(defun hook-alloc (n)
  (catch 'out
    (let ((kept nil))
      (dotimes (i n) (push (make-list 8 i) kept))
      (length kept))))
(byte-compile 'hook-alloc)
(let ((comp-no-spawn nil) (comp-running-batch-compilation t))
  (setq hook-caller (native-compile '(lambda (f n) (list (funcall f n) 'after)))))
(setq gc-cons-threshold 100000 gc-cons-percentage 0.0)
(setq post-gc-hook
      (list (lambda ()
              (setq hook-count (1+ hook-count))
              (when (= hook-count 2) (throw 'out 'thrown)))))
(let ((r (funcall hook-caller #'hook-alloc 5000)))
  (setq post-gc-hook nil)
  (prin1 (list (byte-code-function-p (symbol-function 'hook-alloc))
               r (>= hook-count 2) (car (funcall hook-caller #'hook-alloc 10)))))
(terpri)
