;;; -*- lexical-binding: nil -*-
(defun dr (n) (if (< n 2) n (+ (dr (- n 1)) (dr (- n 2)))))
;; a unit: (dr 5), fifteen interpreted dynamic calls.
(dotimes (_ @N@) (dr 5))
