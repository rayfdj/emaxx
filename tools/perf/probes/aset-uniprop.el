;;; -*- lexical-binding: t -*-
;; (aset TABLE #x3b1 NAME), TABLE the `name' property table with the
;; character's block uncompressed, as unidata-get-name stores each name
;; it decodes: chartab.c:char_table_set and sub_char_table_set down the
;; three levels of a uniprop table.
(defun probe-su (n ct v) (let ((i 0)) (while (< i n) (aset ct #x3b1 v) (setq i (1+ i))) (aref ct #x3b1)))
(byte-compile 'probe-su)
(unless (equal (get-char-code-property #x3b1 'name) "GREEK SMALL LETTER ALPHA") (error "aset-uniprop"))
(let ((ct (unicode-property-table-internal 'name)))
  (unless (eq (probe-su @N@ ct (aref ct #x3b1)) (aref ct #x3b1)) (error "aset-uniprop")))
(unless (equal (get-char-code-property #x3b1 'name) "GREEK SMALL LETTER ALPHA") (error "aset-uniprop"))
(princ "DIV 1\n")
