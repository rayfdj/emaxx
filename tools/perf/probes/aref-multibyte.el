;;; -*- lexical-binding: t -*-
;; (aref STRING I) along a multibyte string of 50 characters, 30 of them
;; of two bytes: Faref's string_char_to_byte, which scans from the
;; position its last call left, and STRING_CHAR.  Counts that are
;; multiples of 50.
(defun probe-am (n s)
  (let ((i 0) (j 0) (r 0) (len (length s)))
    (while (< i n)
      (setq r (+ r (aref s j)))
      (setq j (1+ j))
      (if (= j len) (setq j 0))
      (setq i (1+ i)))
    r))
(byte-compile 'probe-am)
(let ((s (apply #'concat (make-list 10 (string #x3b1 ?A #x3b2 ?B #x3b3)))))
  (unless (= (probe-am @N@ s) (* (/ @N@ 50) (apply #'+ (append s nil))))
    (error "aref-multibyte")))
(princ "DIV 1\n")
