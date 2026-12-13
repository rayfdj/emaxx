;;; -*- lexical-binding: t -*-
;; (obarray-make): a private obarray of the default size.
(defun probe-om (n) (let ((i 0) (r nil)) (while (< i n) (setq r (obarray-make)) (setq i (1+ i))) r))
(byte-compile 'probe-om)
(unless (obarrayp (probe-om @N@)) (error "obarray-make"))
(princ "DIV 1\n")
