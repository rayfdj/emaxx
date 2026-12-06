;;; -*- lexical-binding: t -*-
;; An interpreted `let' of three bindings: Flet's values in its stack
;; array.
(let ((i 0) (s 0))
  (while (< i @N@)
    (let ((a i) (b 1) (c 2)) (setq s (+ s a b c)))
    (setq i (1+ i)))
  (unless (= s (+ (/ (* @N@ (1- @N@)) 2) (* 3 @N@))) (error "let-interp")))
(princ "DIV 1\n")
