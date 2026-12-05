;;; -*- lexical-binding: t -*-
;; sort of a fresh copy of a 10,000-element list with a byte-compiled predicate:
;; sort.c's Timsort, its comparisons and its moves.
(defun probe-sort-lessp (a b) (< a b))
(byte-compile 'probe-sort-lessp)
(defvar probe-data (let ((x 1) l) (dotimes (_ 10000) (setq x (% (+ (* x 69069) 1) 4294967296)) (push (/ x 65536) l)) l))
(unless (equal (sort (copy-sequence probe-data) #'probe-sort-lessp)
               (sort probe-data :lessp #'value<))
  (error "sort-list-lisp"))
(dotimes (_ @N@) (sort (copy-sequence probe-data) #'probe-sort-lessp))
(princ "DIV 10000\n")
