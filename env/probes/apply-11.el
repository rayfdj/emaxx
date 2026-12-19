;;; -*- lexical-binding: t -*-
(defun a11 (a _b _c _d _e _f _g _h _i _j k) (+ a k))
(defun a11-loop (n) (let ((args (list 1 2 3 4 5 6 7 8 9 10 11)) (r 0)) (dotimes (_ n) (setq r (apply (function a11) args))) r))
(byte-compile (quote a11)) (byte-compile (quote a11-loop))
;; a unit: one apply of a byte-compiled function to eleven arguments.
(a11-loop @N@)
