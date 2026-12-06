;;; -*- lexical-binding: t; -*-
(require 'comp)
;; eval.c:unbind_to of a function's two dynamic parameters, innermost
;; first, as the function returns: the second parameter's `unlet' watcher
;; signals, and the first's then conses enough to collect while that
;; signal waits for the unbinding to finish.  The handler gets the
;; watcher's signal data whole, for an interpreted function, a
;; byte-compiled one and a native-compiled one.
(defvar unbind-a nil)
(defvar unbind-b nil)
(defvar unbind-log nil)
(defvar unbind-interpreted nil)
(defvar unbind-native nil)
(defvar unbind-compiled nil)
(defun unbind-cons (n)
  (let ((acc nil))
    (dotimes (i n) (push (cons i (make-string 2 ?a)) acc))
    (length acc)))
(let ((lexical-binding nil))
  (setq unbind-interpreted
        (eval '(lambda (unbind-a unbind-b) (list unbind-a unbind-b)) nil)))
(let ((lexical-binding nil))
  (setq unbind-compiled
        (byte-compile '(lambda (unbind-a unbind-b) (list unbind-a unbind-b)))))
(let ((comp-no-spawn nil) (comp-running-batch-compilation t))
  (let ((lexical-binding nil))
    (setq unbind-native
          (native-compile '(lambda (unbind-a unbind-b) (list unbind-a unbind-b))))))
(setq gc-cons-threshold 40000 gc-cons-percentage 0.0)
(add-variable-watcher
 'unbind-b
 (lambda (_symbol new operation _where)
   (when (eq operation 'unlet)
     (push (list 'b new) unbind-log)
     (signal 'error (list "b's watcher" (make-string 3 ?b) (list 1 2 3))))))
(add-variable-watcher
 'unbind-a
 (lambda (_symbol new operation _where)
   (when (eq operation 'unlet)
     (unbind-cons 500)
     (push (list 'a new) unbind-log))))
(let ((results
       (list (condition-case err
                 (funcall unbind-interpreted 1 2)
               (error (list 'err err)))
             (condition-case err
                 (funcall unbind-compiled 3 4)
               (error (list 'err err)))
             (condition-case err
                 (funcall unbind-native 5 6)
               (error (list 'err err))))))
  (setq gc-cons-threshold 800000)
  (prin1 (list (interpreted-function-p unbind-interpreted)
               (byte-code-function-p unbind-compiled)
               (native-comp-function-p unbind-native)
               results
               unbind-a
               unbind-b
               (reverse unbind-log)))
  (terpri))
