;;; -*- lexical-binding: t -*-
;; `/' from native code (D4): a subr of one or more arguments on the
;; general entry, here with two fixnums.
(defun probe-native-quo (n _x _l)
  (let ((i 0) (r nil))
    (while (< i n)
      (setq r (/ i 3))
      (setq i (1+ i)))
    r))
(native-compile 'probe-native-quo)
(unless (native-comp-function-p (symbol-function 'probe-native-quo)) (error "native-quo: not native"))
(unless (eql (probe-native-quo @N@ 'foo (list 1 2 3)) (/ (1- @N@) 3)) (error "native-quo"))
(princ "DIV 1\n")
