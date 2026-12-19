;;; -*- lexical-binding: t -*-
(defun sm-loop (n) (let ((r nil)) (dotimes (_ n) (setq r (string-match "x[a-z]+y" "--xaby--"))) r))
(byte-compile (quote sm-loop))
;; a unit: one string-match of a cached pattern on a short string.
(unless (or (= @N@ 0) (eql (sm-loop @N@) 2)) (error "string-match probe"))
