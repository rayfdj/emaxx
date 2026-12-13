;;; -*- lexical-binding: t -*-
;; condition-case and signal through interpreted, byte-code and native
;; frames (callpaths10): a native condition-case of an interpreted
;; signal under byte code, a byte-code condition-case of a native
;; signal, an interpreted condition-case of a native signal under byte
;; code.  A unit is one iteration's three.
(defun probe-sp-signal (k) (signal 'error (list k)))
(defun probe-sp-bc (f k) (1+ (funcall f k)))
(byte-compile 'probe-sp-bc)
(defun probe-sp-native-signal (k) (signal 'error (list k)))
(native-compile 'probe-sp-native-signal)
(defun probe-sp-native-case (k) (condition-case e (probe-sp-bc #'probe-sp-signal k) (error (cadr e))))
(native-compile 'probe-sp-native-case)
(defun probe-sp-bc-case (k) (condition-case e (probe-sp-native-signal k) (error (cadr e))))
(byte-compile 'probe-sp-bc-case)
(defun probe-sp-interp-case (k) (condition-case e (probe-sp-bc #'probe-sp-native-signal k) (error (cadr e))))
(defun probe-sp (n)
  (let ((i 0) (r 0))
    (while (< i n)
      (setq r (+ r (probe-sp-native-case 1) (probe-sp-bc-case 1) (probe-sp-interp-case 1)))
      (setq i (1+ i)))
    r))
(byte-compile 'probe-sp)
(unless (native-comp-function-p (symbol-function 'probe-sp-native-case)) (error "signal-paths: not native"))
(unless (= (probe-sp @N@) (* 3 @N@)) (error "signal-paths"))
(princ "DIV 1\n")
