;;; -*- lexical-binding: t -*-
;; Window accessors called from native code of a deleted window (D4):
;; `window-buffer' answers nil (decode_any_window admits it, its
;; contents are nil), `window-frame' signals (CHECK_VALID_WINDOW).
(defun probe-native-window-deleted (n w)
  (let ((i 0) (r 0))
    (while (< i n)
      (if (window-buffer w) (setq r (1+ r)))
      (condition-case nil (window-frame w) (wrong-type-argument (setq r (1+ r))))
      (setq i (1+ i)))
    r))
(native-compile 'probe-native-window-deleted)
(unless (native-comp-function-p (symbol-function 'probe-native-window-deleted)) (error "native-window-deleted: not native"))
(unless (= (probe-native-window-deleted @N@ (let ((w (split-window))) (delete-window w) w)) @N@) (error "native-window-deleted"))
(princ "DIV 2\n")
