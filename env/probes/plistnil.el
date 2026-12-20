;;; -*- lexical-binding: t -*-
;; (symbol-plist nil) (mirrors plan, R13: GNU 354.0, base 384.6 with the loop).
(defun probe-pn (n) (let ((i 0) (r t)) (while (< i n) (setq r (symbol-plist nil)) (setq i (1+ i))) r))
(byte-compile 'probe-pn)
(unless (listp (probe-pn @N@)) (error "plistnil"))
(princ "DIV 1\n")
