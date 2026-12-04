;;; -*- lexical-binding: t -*-
;; A case-folding (re-search-forward "x" nil t) failing over 1,000 ASCII
;; characters: a trivial regexp, searched as a string (search_buffer_non_re
;; with the canon table's translation).
(defun probe-rf (n) (let ((i 0) (r 0)) (while (< i n) (goto-char 1) (if (re-search-forward "x" nil t) (setq r (1+ r))) (setq i (1+ i))) r))
(byte-compile 'probe-rf)
(with-temp-buffer (dotimes (_ 100) (insert "abcdefghi\n"))
  (unless (= (probe-rf @N@) 0) (error "rsf-fold")))
(princ "DIV 1000\n")
