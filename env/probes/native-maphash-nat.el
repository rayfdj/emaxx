;;; -*- lexical-binding: t -*-
;; a unit: native code `maphash' of a natively compiled function over a
;; table of ten entries (round 472's review).
(defun probe-maphash-callee (_k _v) nil)
(native-compile 'probe-maphash-callee)
(defvar probe-maphash-table (let ((h (make-hash-table))) (dotimes (i 10) (puthash i i h)) h))
(defun probe-native-maphash (n f h)
  (let ((i 0) (r t))
    (while (< i n)
      (setq r (maphash f h))
      (setq i (1+ i)))
    r))
(native-compile 'probe-native-maphash)
(unless (native-comp-function-p (symbol-function 'probe-native-maphash)) (error "native-maphash: not native"))
(unless (null (probe-native-maphash @N@ #'probe-maphash-callee probe-maphash-table)) (error "native-maphash"))
