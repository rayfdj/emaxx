;;; -*- lexical-binding: t -*-
;; (current-window-configuration) of the batch frame: its two windows
;; saved (the root and the minibuffer window).
(defun probe-cwc (n) (let ((i 0) (r nil)) (while (< i n) (setq r (current-window-configuration)) (setq i (1+ i))) r))
(byte-compile 'probe-cwc)
(unless (window-configuration-p (probe-cwc @N@)) (error "cwc"))
(princ "DIV 1\n")
