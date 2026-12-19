;;; -*- lexical-binding: t -*-
(defvar mc-list (number-sequence 1 100))
(defun mc-loop (n) (let (r) (dotimes (_ n) (setq r (mapcar (lambda (x) (1+ x)) mc-list))) r))
(byte-compile (quote mc-loop))
;; a unit: mapcar of a byte-compiled closure over 100 elements.
(mc-loop @N@)
