;;; -*- lexical-binding: t -*-
;; (get nil 'foo): a read of nil's plist (mirrors plan, R13: GNU 388.0, base 521.6 with the loop).
(defun probe-gn (n) (let ((i 0) (r t)) (while (< i n) (setq r (get nil 'foo)) (setq i (1+ i))) r))
(byte-compile 'probe-gn)
(unless (null (probe-gn @N@)) (error "getnil"))
(princ "DIV 1\n")
