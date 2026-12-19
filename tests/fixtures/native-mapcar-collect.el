;;; -*- lexical-binding: t; -*-
(require 'comp)
;; fns.c:mapcar1 writes each result into Fmapcar's SAFE_ALLOCA_LISP
;; array after its Ffuncall, and Fapply copies its arguments into its
;; Ffuncall's array; the collector marks both while the callbacks run.
;; Native code's mapcar over lists of 10 and 32 elements (the helper's
;; own array) and of 33 and 40 (the specpdl's vector), and its apply of
;; eleven arguments: the callback collects at two elements, then conses
;; and makes strings, and each result is a string made before that.
(defun nm-churn ()
  (garbage-collect)
  (dotimes (i 20000) (cons i (make-string 2 ?q)))
  (garbage-collect))
(defun nm-callback (x)
  (prog1 (format "r%d" x)
    (when (memq x '(3 31 33 37)) (nm-churn))))
(defun nm-spread (&rest args)
  (nm-churn)
  (mapconcat #'identity args ","))
(let ((comp-no-spawn nil) (comp-running-batch-compilation t))
  (defalias 'nm-map (native-compile '(lambda (l) (mapcar #'nm-callback l))))
  (defalias 'nm-apply
    (native-compile
     '(lambda (a b c) (apply #'nm-spread a b c (list (format "d%d" 4) "e" "f" "g" "h" "i" "j" "k"))))))
(setq gc-cons-threshold 100000 gc-cons-percentage 0.0)
(prin1 (list (subr-native-elisp-p (symbol-function 'nm-map))
             (mapcar (lambda (n)
                       (let ((r (nm-map (number-sequence 1 n))))
                         (list n (length r) (car r) (nth 30 r) (car (last r))
                               (equal r (mapcar (lambda (x) (format "r%d" x))
                                                (number-sequence 1 n))))))
                     '(10 32 33 40))
             (nm-apply (format "a%d" 1) "b" "c")))
(terpri)
