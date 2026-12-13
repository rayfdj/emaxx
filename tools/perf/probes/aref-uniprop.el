;;; -*- lexical-binding: t -*-
;; (aref TABLE #x3b1), TABLE the `name' property table with the
;; character's block uncompressed: chartab.c:char_table_ref and
;; sub_char_table_ref down the three levels of a uniprop table to a
;; string.
(defun probe-au (n ct) (let ((i 0) (r nil)) (while (< i n) (setq r (aref ct #x3b1)) (setq i (1+ i))) r))
(byte-compile 'probe-au)
(unless (equal (get-char-code-property #x3b1 'name) "GREEK SMALL LETTER ALPHA") (error "aref-uniprop"))
(unless (equal (probe-au @N@ (unicode-property-table-internal 'name)) "GREEK SMALL LETTER ALPHA")
  (error "aref-uniprop"))
(princ "DIV 1\n")
