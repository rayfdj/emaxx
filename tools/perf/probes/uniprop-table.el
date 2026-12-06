;;; -*- lexical-binding: t -*-
;; (unicode-property-table-internal 'name) once the table is loaded:
;; chartab.c:uniprop_table's Fassq of char-code-property-alist and its
;; tests of the table.
(defun probe-ut (n) (let ((i 0) (r nil)) (while (< i n) (setq r (unicode-property-table-internal 'name)) (setq i (1+ i))) r))
(byte-compile 'probe-ut)
(unless (equal (get-char-code-property #x3b1 'name) "GREEK SMALL LETTER ALPHA") (error "uniprop-table"))
(unless (eq (probe-ut @N@) (cdr (assq 'name char-code-property-alist))) (error "uniprop-table"))
(princ "DIV 1\n")
