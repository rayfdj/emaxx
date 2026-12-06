;; print.c:PRINTPREPARE's binding of print-escape-nonascii for a print
;; into a multibyte buffer and of print-escape-multibyte into a unibyte
;; one, left by print-unreadable-function's signal; keymap.c's binding of
;; standard-output in Fdescribe_vector and Fhelp__describe_vector, left
;; by the describer's.
(unbind-watch 'print-escape-nonascii 'print-escape-multibyte 'standard-output)
(unbind-report
 (list
  (unbind-case print-escape-nonascii
    (with-temp-buffer
      (let ((print-unreadable-function
             (lambda (_object _escape) (unbind-fail "multibyte"))))
        (prin1 (make-marker) (current-buffer)))))
  (unbind-case print-escape-multibyte
    (with-temp-buffer
      (set-buffer-multibyte nil)
      (let ((print-unreadable-function
             (lambda (_object _escape) (unbind-fail "unibyte"))))
        (prin1 (make-marker) (current-buffer)))))
  (unbind-case standard-output
    (with-temp-buffer
      (describe-vector [a b] (lambda (_x) (unbind-fail "describe-vector")))))
  (unbind-case standard-output
    (with-temp-buffer
      (help--describe-vector [a b] nil (lambda (_x) (unbind-fail "help--describe-vector"))
                             nil nil nil nil)))))
