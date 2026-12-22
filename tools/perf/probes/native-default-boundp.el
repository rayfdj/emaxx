;;; -*- lexical-binding: t -*-
;; `default-boundp' of a plain variable from native code (D4).
(defvar probe-default-boundp-var 1)
(defun probe-native-default-boundp (n x _l)
  (let ((i 0) (r nil))
    (while (< i n)
      (setq r (default-boundp x))
      (setq i (1+ i)))
    r))
(native-compile 'probe-native-default-boundp)
(unless (native-comp-function-p (symbol-function 'probe-native-default-boundp)) (error "native-default-boundp: not native"))
(unless (eq (probe-native-default-boundp @N@ 'probe-default-boundp-var nil) t) (error "native-default-boundp"))
(princ "DIV 1\n")
