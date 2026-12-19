;;; -*- lexical-binding: t -*-
(defvar nm-list (list 1 2 3 4 5 6 7 8))
(defun nm-loop (n) (let (r) (dotimes (_ n) (setq r (mapcar (function 1+) nm-list))) r))
(native-compile (quote nm-loop))
;; a unit: native code mapcar of a subr over eight elements.
(nm-loop @N@)
