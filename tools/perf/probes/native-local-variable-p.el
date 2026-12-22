;;; -*- lexical-binding: t -*-
;; `local-variable-p' of a plain variable in the current buffer from
;; native code (D4).
(defvar probe-local-variable-p-var 1)
(defun probe-native-local-variable-p (n x _l)
  (let ((i 0) (r t))
    (while (< i n)
      (setq r (local-variable-p x))
      (setq i (1+ i)))
    r))
(native-compile 'probe-native-local-variable-p)
(unless (native-comp-function-p (symbol-function 'probe-native-local-variable-p)) (error "native-local-variable-p: not native"))
(unless (null (probe-native-local-variable-p @N@ 'probe-local-variable-p-var nil)) (error "native-local-variable-p"))
(princ "DIV 1\n")
