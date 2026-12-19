;;; -*- lexical-binding: t -*-
(defun nf-target (a b) (+ a b))
(byte-compile (quote nf-target))
(defun nf-loop (n) (let ((r 0)) (dotimes (_ n) (setq r (funcall (function nf-target) r 1))) r))
(native-compile (quote nf-loop))
;; a unit: native code funcalling a byte-compiled function of two arguments.
(nf-loop @N@)
