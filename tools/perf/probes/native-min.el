;;; -*- lexical-binding: t -*-
;; `min' of two fixnums from native code (D4).
(defun probe-native-min (n _x _l)
  (let ((i 0) (r nil))
    (while (< i n)
      (setq r (min i 3))
      (setq i (1+ i)))
    r))
(native-compile 'probe-native-min)
(unless (native-comp-function-p (symbol-function 'probe-native-min)) (error "native-min: not native"))
(unless (eql (probe-native-min 2 'foo nil) 1) (error "native-min"))
(unless (eql (probe-native-min @N@ 'foo (list 1 2 3)) 3) (error "native-min"))
(princ "DIV 1\n")
