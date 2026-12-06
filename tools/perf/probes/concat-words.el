;;; -*- lexical-binding: t -*-
;; (apply #'concat WORDS), WORDS seven strings, multibyte words between
;; unibyte spaces, as unidata-get-name joins the words of a character's
;; name: fns.c:concat_to_string's three loops over its arguments, with
;; no collection.
(setq gc-cons-threshold most-positive-fixnum)
(defun probe-cw (n l) (let ((i 0) (r nil)) (while (< i n) (setq r (apply #'concat l)) (setq i (1+ i))) r))
(byte-compile 'probe-cw)
(let ((words (list (string-to-multibyte "GREEK") " " (string-to-multibyte "SMALL") " "
                   (string-to-multibyte "LETTER") " " (string-to-multibyte "ALPHA"))))
  (unless (and (equal (probe-cw @N@ words) "GREEK SMALL LETTER ALPHA")
               (multibyte-string-p (probe-cw 1 words)))
    (error "concat-words")))
(princ "DIV 1\n")
