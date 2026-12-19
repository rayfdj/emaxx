;;; -*- lexical-binding: t -*-
(defvar p-last nil)
(defun p-read-cmd (s) (interactive "sName: ") (setq p-last s))
(global-set-key (kbd "C-c p") (function p-read-cmd))
;; a unit: one call-interactively that reads its argument through the minibuffer (a keyboard macro).
(let ((macro (vconcat (kbd "C-c p") "abc" [return])))
  (dotimes (_ @N@) (execute-kbd-macro macro)))
(unless (or (= @N@ 0) (equal p-last "abc")) (error "callint probe: %S" p-last))
