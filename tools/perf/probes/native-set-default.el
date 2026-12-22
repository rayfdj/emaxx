;;; -*- lexical-binding: t -*-
;; `set-default' of a plain variable from native code (D4).
(defvar probe-set-default-var 0)
(defun probe-native-set-default (n x _l)
  (let ((i 0) (r nil))
    (while (< i n)
      (setq r (set-default x i))
      (setq i (1+ i)))
    r))
(native-compile 'probe-native-set-default)
(unless (native-comp-function-p (symbol-function 'probe-native-set-default)) (error "native-set-default: not native"))
(unless (and (eql (probe-native-set-default @N@ 'probe-set-default-var nil) (1- @N@)) (eql probe-set-default-var (1- @N@))) (error "native-set-default"))
(princ "DIV 1\n")
