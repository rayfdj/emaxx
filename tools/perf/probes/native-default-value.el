;;; -*- lexical-binding: t -*-
;; `default-value' of a plain variable from native code (D4).
(defvar probe-default-value-var 'foo)
(defun probe-native-default-value (n x _l)
  (let ((i 0) (r nil))
    (while (< i n)
      (setq r (default-value x))
      (setq i (1+ i)))
    r))
(native-compile 'probe-native-default-value)
(unless (native-comp-function-p (symbol-function 'probe-native-default-value)) (error "native-default-value: not native"))
(unless (eq (probe-native-default-value @N@ 'probe-default-value-var nil) 'foo) (error "native-default-value"))
(princ "DIV 1\n")
