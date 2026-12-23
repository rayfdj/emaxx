;;; -*- lexical-binding: t -*-
;; `char-table-p' from native code (D4): a type predicate on the general
;; fixed-arity entry, whose body is small enough to inline.
(defun probe-native-char-table-p (n x _l)
  (let ((i 0) (r nil))
    (while (< i n)
      (setq r (char-table-p x))
      (setq i (1+ i)))
    r))
(native-compile 'probe-native-char-table-p)
(unless (native-comp-function-p (symbol-function 'probe-native-char-table-p)) (error "native-char-table-p: not native"))
(unless (eq (probe-native-char-table-p 1 (make-char-table 'test) nil) t) (error "native-char-table-p"))
(unless (null (probe-native-char-table-p @N@ 'foo (list 1 2 3))) (error "native-char-table-p"))
(princ "DIV 1\n")
