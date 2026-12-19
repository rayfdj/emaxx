;;; -*- lexical-binding: t -*-
(defun rm-loop (n)
  (with-temp-buffer
    (dotimes (_ n)
      (erase-buffer) (insert (propertize "old 12345 tail" (quote face) (quote old)))
      (goto-char (point-min)) (re-search-forward "12345")
      (replace-match (propertize "new 1" (quote face) (quote new)) t t))
    (buffer-string)))
(byte-compile (quote rm-loop))
;; a unit: a propertied replace-match in a buffer.
(rm-loop @N@)
