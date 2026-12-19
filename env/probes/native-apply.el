;;; -*- lexical-binding: t -*-
(defun na-target (a b) (+ a b))
(byte-compile (quote na-target))
(defun na-loop (n) (let ((r 0)) (dotimes (_ n) (setq r (apply (function na-target) r (list 1)))) r))
(native-compile (quote na-loop))
;; a unit: native code applying a byte-compiled function to two arguments.
(na-loop @N@)
