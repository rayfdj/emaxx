;;; -*- lexical-binding: t -*-
;; a unit: native code `mapcar' of a natively compiled function over ten
;; elements (round 472's review).
(defun probe-mapcar-callee (x) x)
(native-compile (quote probe-mapcar-callee))
(defvar probe-mapcar-list (make-list 10 'foo))
(defun probe-native-mapcar (n f l)
  (let ((i 0) (r nil))
    (while (< i n)
      (setq r (mapcar f l))
      (setq i (1+ i)))
    r))
(native-compile 'probe-native-mapcar)
(unless (native-comp-function-p (symbol-function 'probe-native-mapcar)) (error "native-mapcar: not native"))
(unless (equal (probe-native-mapcar @N@ #'probe-mapcar-callee probe-mapcar-list) probe-mapcar-list) (error "native-mapcar"))
