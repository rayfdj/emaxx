;;; -*- lexical-binding: t -*-
;; A hit in a private obarray of eight symbols: Fintern_soft's
;; check_obarray and oblookup.
(defun probe-pis (n) (let ((i 0) (ob (obarray-make)) (r nil))
  (dolist (s '("a" "b" "c" "d" "e" "f" "g" "x")) (intern s ob))
  (while (< i n) (setq r (intern-soft "x" ob)) (setq i (1+ i))) r))
(byte-compile 'probe-pis)
(unless (equal (symbol-name (probe-pis @N@)) "x") (error "priv-intern-soft"))
(princ "DIV 1\n")
