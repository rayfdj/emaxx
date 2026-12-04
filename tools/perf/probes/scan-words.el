;;; -*- lexical-binding: t -*-
;; (forward-word 200) over 200 words of four letters: scan_words' SYNTAX
;; of each character through gl_state.
(defun probe-sw (n) (let ((i 0) (r 0)) (while (< i n) (goto-char 1) (forward-word 200) (setq r (point)) (setq i (1+ i))) r))
(byte-compile 'probe-sw)
(with-temp-buffer (dotimes (_ 200) (insert "abcd "))
  (unless (= (probe-sw @N@) 1000) (error "scan-words")))
(princ "DIV 1000\n")
