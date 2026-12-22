;;; -*- lexical-binding: t -*-
;; `boundp' of a plain variable from native code (D4).
(defvar probe-boundp-var 1)
(defun probe-native-boundp (n x _l)
  (let ((i 0) (r nil))
    (while (< i n)
      (setq r (boundp x))
      (setq i (1+ i)))
    r))
(native-compile 'probe-native-boundp)
(unless (native-comp-function-p (symbol-function 'probe-native-boundp)) (error "native-boundp: not native"))
(unless (eq (probe-native-boundp @N@ 'probe-boundp-var nil) t) (error "native-boundp"))
(princ "DIV 1\n")
