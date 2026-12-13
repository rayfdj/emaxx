;;; -*- lexical-binding: t -*-
;; An interpreted `let' of nine bindings: Flet's values in a rooted
;; vector (SAFE_ALLOCA_LISP past eight).
(let ((i 0) (s 0))
  (while (< i @N@)
    (let ((a i) (b 1) (c 2) (d 3) (e 4) (f 5) (g 6) (h 7) (j 8))
      (setq s (+ s a b c d e f g h j)))
    (setq i (1+ i)))
  (unless (= s (+ (/ (* @N@ (1- @N@)) 2) (* 36 @N@))) (error "let-interp-long")))
(princ "DIV 1\n")
