;;; -*- lexical-binding: t -*-
(defun q-cmd (n) (interactive "p") n)
;; a unit: one call-interactively of a "p" spec (no minibuffer).
(dotimes (_ @N@) (call-interactively (function q-cmd)))
