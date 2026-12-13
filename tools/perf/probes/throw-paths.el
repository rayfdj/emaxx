;;; -*- lexical-binding: t -*-
;; catch and throw through interpreted, byte-code and native frames
;; (callpaths10): a native catch of an interpreted throw under byte
;; code, a byte-code catch of a native throw, an interpreted catch of a
;; native throw under byte code.  A unit is one iteration's three.
(defun probe-tp-throw (k) (throw 'probe-tp k))
(defun probe-tp-bc (f k) (1+ (funcall f k)))
(byte-compile 'probe-tp-bc)
(defun probe-tp-native-throw (k) (throw 'probe-tp k))
(native-compile 'probe-tp-native-throw)
(defun probe-tp-native-catch (k) (catch 'probe-tp (probe-tp-bc #'probe-tp-throw k)))
(native-compile 'probe-tp-native-catch)
(defun probe-tp-bc-catch (k) (catch 'probe-tp (probe-tp-native-throw k)))
(byte-compile 'probe-tp-bc-catch)
(defun probe-tp-interp-catch (k) (catch 'probe-tp (probe-tp-bc #'probe-tp-native-throw k)))
(defun probe-tp (n)
  (let ((i 0) (r 0))
    (while (< i n)
      (setq r (+ r (probe-tp-native-catch 1) (probe-tp-bc-catch 1) (probe-tp-interp-catch 1)))
      (setq i (1+ i)))
    r))
(byte-compile 'probe-tp)
(unless (native-comp-function-p (symbol-function 'probe-tp-native-catch)) (error "throw-paths: not native"))
(unless (= (probe-tp @N@) (* 3 @N@)) (error "throw-paths"))
(princ "DIV 1\n")
