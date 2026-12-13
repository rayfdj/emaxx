;;; -*- lexical-binding: t -*-
;; A case-folding (re-search-forward "xy*" nil t) failing over 1,000 ASCII
;; characters: re_search_2's translated scan, RE_TRANSLATE and the
;; fastmap at each character.
(defun probe-rfr (n) (let ((i 0) (r 0)) (while (< i n) (goto-char 1) (if (re-search-forward "xy*" nil t) (setq r (1+ r))) (setq i (1+ i))) r))
(byte-compile 'probe-rfr)
(with-temp-buffer (dotimes (_ 100) (insert "abcdefghi\n"))
  (unless (= (probe-rfr @N@) 0) (error "rsf-fold-re")))
(princ "DIV 1000\n")
