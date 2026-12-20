;;; -*- lexical-binding: t -*-
;; (get 'probe-get-sym 'foo): get of an ordinary symbol (mirrors plan: GNU 338.0, base 220.6 with the loop).
(put 'probe-get-sym 'bar 1)
(defun probe-g (n) (let ((i 0) (r t)) (while (< i n) (setq r (get 'probe-get-sym 'foo)) (setq i (1+ i))) r))
(byte-compile 'probe-g)
(unless (null (probe-g @N@)) (error "get"))
(princ "DIV 1\n")
