;;; -*- lexical-binding: t -*-
;; `symbol-plist' from native code of a symbol with position while
;; `symbols-with-pos-enabled' is set, as the byte compiler runs (D4):
;; CHECK_SYMBOL's XSYMBOL takes the symbol's sym.
(defun probe-native-plist-pos (n x _l)
  (let ((i 0) (r nil))
    (while (< i n)
      (setq r (symbol-plist x))
      (setq i (1+ i)))
    r))
(native-compile 'probe-native-plist-pos)
(unless (native-comp-function-p (symbol-function 'probe-native-plist-pos)) (error "native-plist-pos: not native"))
(put 'probe-plist-pos-sym 'k 1)
(unless (equal (let ((symbols-with-pos-enabled t)) (probe-native-plist-pos @N@ (position-symbol 'probe-plist-pos-sym 3) nil)) '(k 1)) (error "native-plist-pos"))
(princ "DIV 1\n")
