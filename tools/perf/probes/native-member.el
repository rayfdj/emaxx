;;; -*- lexical-binding: t -*-
;; `member' of a symbol found third in a list, from native code (D4):
;; Fmemq's walk, as fns.c:Fmember takes it for an eq-comparable ELT.
(defun probe-native-member (n x l)
  (let ((i 0) (r nil))
    (while (< i n)
      (setq r (member x l))
      (setq i (1+ i)))
    r))
(native-compile 'probe-native-member)
(unless (native-comp-function-p (symbol-function 'probe-native-member)) (error "native-member: not native"))
(unless (equal (probe-native-member @N@ 'c (list 'a 'b 'c)) '(c)) (error "native-member"))
(princ "DIV 1\n")
