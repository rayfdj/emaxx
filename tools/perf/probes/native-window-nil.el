;;; -*- lexical-binding: t -*-
;; Window accessors called from native code of nil, the selected window
;; (D4): decode_any_window and decode_valid_window read selected_window.
(defun probe-native-window-nil (n w)
  (let ((i 0) (r 0))
    (while (< i n)
      (if (window-buffer w) (setq r (1+ r)))
      (if (window-frame w) (setq r (1+ r)))
      (if (window-top-child w) (setq r (1+ r)))
      (setq i (1+ i)))
    r))
(native-compile 'probe-native-window-nil)
(unless (native-comp-function-p (symbol-function 'probe-native-window-nil)) (error "native-window-nil: not native"))
(unless (= (probe-native-window-nil @N@ nil) (* 2 @N@)) (error "native-window-nil"))
(princ "DIV 3\n")
