;;; -*- lexical-binding: t -*-
;; `-' of two fixnums from native code (D4).
(defun probe-native-minus (n _x _l)
  (let ((i 0) (r nil))
    (while (< i n)
      (setq r (- i 3))
      (setq i (1+ i)))
    r))
(native-compile 'probe-native-minus)
(unless (native-comp-function-p (symbol-function 'probe-native-minus)) (error "native-minus: not native"))
(unless (eql (probe-native-minus @N@ 'foo (list 1 2 3)) (- @N@ 4)) (error "native-minus"))
(princ "DIV 1\n")
