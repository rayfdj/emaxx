;;; -*- lexical-binding: t -*-
;; mapc calling a byte-compiled function in a Lisp thread's body, where
;; no native call is active: the call from C into byte code there.
(defun probe-cb (s) s)
(byte-compile 'probe-cb)
(defvar probe-list (make-list 1000 1))
(defvar probe-result nil)
(thread-join
 (make-thread
  (lambda ()
    (setq probe-result (mapcar #'probe-cb '(1 2)))
    (dotimes (_ @N@) (mapc #'probe-cb probe-list)))))
(unless (equal probe-result '(1 2)) (error "mapc-bc-thread"))
(princ "DIV 1000\n")
