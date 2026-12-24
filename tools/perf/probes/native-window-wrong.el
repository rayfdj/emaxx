;;; -*- lexical-binding: t -*-
;; Window accessors called from native code of an object that is no
;; window (D4): CHECK_WINDOW and CHECK_VALID_WINDOW signal.
(defun probe-native-window-wrong (n x)
  (let ((i 0) (r 0))
    (while (< i n)
      (condition-case nil (window-buffer x) (wrong-type-argument (setq r (1+ r))))
      (condition-case nil (window-frame x) (wrong-type-argument (setq r (1+ r))))
      (setq i (1+ i)))
    r))
(native-compile 'probe-native-window-wrong)
(unless (native-comp-function-p (symbol-function 'probe-native-window-wrong)) (error "native-window-wrong: not native"))
(unless (= (probe-native-window-wrong @N@ 5) (* 2 @N@)) (error "native-window-wrong"))
(princ "DIV 2\n")
