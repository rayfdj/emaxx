;;; -*- lexical-binding: t -*-
;; (aset TABLE ?a VALUE) into a char-table whose ASCII subtable exists:
;; Faset's char_table_set.
(defun probe-ac (n) (let ((i 0) (ct (make-char-table 'probe))) (aset ct ?a 0) (while (< i n) (aset ct ?a i) (setq i (1+ i))) (aref ct ?a)))
(byte-compile 'probe-ac)
(unless (= (probe-ac @N@) (1- @N@)) (error "aset-chartab"))
(princ "DIV 1\n")
