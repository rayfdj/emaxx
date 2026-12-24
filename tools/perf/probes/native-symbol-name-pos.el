;;; -*- lexical-binding: t -*-
;; `symbol-name' from native code of a symbol with position while
;; `symbols-with-pos-enabled' is set, as the byte compiler runs (D4):
;; CHECK_SYMBOL's XSYMBOL takes the symbol's sym.
(defun probe-native-symbol-name-pos (n x _l)
  (let ((i 0) (r nil))
    (while (< i n)
      (setq r (symbol-name x))
      (setq i (1+ i)))
    r))
(native-compile 'probe-native-symbol-name-pos)
(unless (native-comp-function-p (symbol-function 'probe-native-symbol-name-pos)) (error "native-symbol-name-pos: not native"))
(unless (equal (let ((symbols-with-pos-enabled t)) (probe-native-symbol-name-pos @N@ (position-symbol 'foo 3) (list 1 2 3))) "foo") (error "native-symbol-name-pos"))
(princ "DIV 1\n")
