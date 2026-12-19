;;; -*- lexical-binding: t -*-
(defun lr (n) (if (< n 2) n (+ (lr (- n 1)) (lr (- n 2)))))
;; a unit: (lr 5), fifteen interpreted lexical calls.
(dotimes (_ @N@) (lr 5))
