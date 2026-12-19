(with-temp-buffer
  (let ((coding-system-for-read 'undecided))
    (call-process "cat" (car command-line-args-left) t nil))
  (let ((coding-system-for-write 'utf-8-emacs))
    (write-region (point-min) (point-max) (cadr command-line-args-left) nil 'silent)))
