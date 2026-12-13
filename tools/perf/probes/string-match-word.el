;;; -*- lexical-binding: t -*-
;; (string-match "\\<LAMDA\\>" NAME), as ucs-names asks of each name:
;; re_search_2's fastmap scan to each `L' and re_match_2_internal's
;; wordbeg and wordend there, which read SYNTAX of the characters
;; around the position.
(defun probe-smw (n s) (let ((i 0) (r nil)) (while (< i n) (setq r (string-match "\\<LAMDA\\>" s)) (setq i (1+ i))) r))
(byte-compile 'probe-smw)
(unless (eql (probe-smw @N@ (string-to-multibyte "GREEK SMALL LETTER LAMDA")) 19) (error "string-match-word"))
(princ "DIV 1\n")
