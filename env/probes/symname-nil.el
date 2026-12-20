;;; -*- lexical-binding: t -*-
;; (symbol-name nil) (mirrors plan: GNU 176.0, base 103.6 with the loop).
(defun probe-sn (n) (let ((i 0) (r nil)) (while (< i n) (setq r (symbol-name nil)) (setq i (1+ i))) r))
(byte-compile 'probe-sn)
(unless (equal (probe-sn @N@) "nil") (error "symname-nil"))
(princ "DIV 1\n")
