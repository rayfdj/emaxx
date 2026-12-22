;;; -*- lexical-binding: t -*-
;; `concat' from native code (D4): a subr of any number of arguments on
;; the general entry, here with two strings.
(defun probe-native-concat (n x _l)
  (let ((i 0) (r nil))
    (while (< i n)
      (setq r (concat x x))
      (setq i (1+ i)))
    r))
(native-compile 'probe-native-concat)
(unless (native-comp-function-p (symbol-function 'probe-native-concat)) (error "native-concat: not native"))
(unless (equal (probe-native-concat @N@ "ab" (list 1 2 3)) "abab") (error "native-concat"))
(princ "DIV 1\n")
