(dolist (f (directory-files "/home/user/emaxx-work/scratch/cp2022" t "^p[0-9]+\\.txt$"))
  (with-temp-buffer
    (let ((coding-system-for-read 'undecided))
      (call-process "cat" f t nil))
    (princ (format "%s %d\n" (file-name-nondirectory f) (buffer-size)))))
