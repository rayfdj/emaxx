;;; -*- lexical-binding: t -*-
(defun uu-loop (n) (let ((s (propertize (string-to-unibyte "abcdefgh") (quote face) (quote x))) r) (dotimes (_ n) (setq r (upcase s))) r))
(byte-compile (quote uu-loop))
;; a unit: upcase of a propertied unibyte string.
(uu-loop @N@)
