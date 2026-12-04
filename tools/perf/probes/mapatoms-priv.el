;;; -*- lexical-binding: t -*-
;; mapatoms over a private obarray of 100 symbols with a byte-compiled
;; callback: map_obarray's walk of its buckets.
(defun probe-cb (s) s)
(byte-compile 'probe-cb)
(defvar probe-ob (obarray-make))
(dotimes (i 100) (intern (format "s%d" i) probe-ob))
(let ((n 0)) (mapatoms (lambda (_) (setq n (1+ n))) probe-ob)
  (unless (= n 100) (error "mapatoms-priv")))
(dotimes (_ @N@) (mapatoms #'probe-cb probe-ob))
(princ "DIV 100\n")
