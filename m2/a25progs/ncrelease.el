;;; -*- lexical-binding: t -*-
;; native_comp/state.rs:272 holds the compiler context's RefMut across
;; compile-ctxt-to-file0's make-temp-file; a nested comp--release-ctxt
;; (here from an advice of make-temp-file) asks for it again.
(require 'comp)
(defvar a25-n 0)
(advice-add 'make-temp-file :before
            (lambda (&rest _)
              (when (and (= a25-n 0) (fboundp 'comp--release-ctxt))
                (setq a25-n 1)
                (comp--release-ctxt))))
(prin1 (list 'result
             (condition-case err
                 (let ((native-comp-verbose 0))
                   (functionp (native-compile '(lambda (x) (* x 2)))))
               (error (list 'error err)))
             a25-n))
(terpri)
