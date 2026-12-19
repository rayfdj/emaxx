(dotimes (pad 24)
  (let ((s (with-temp-buffer
             (insert (make-string pad ?x))
             (dotimes (i 1500) (insert (format "%d日a本b語\n" i)))
             (buffer-string))))
    (let ((coding-system-for-write 'iso-2022-jp))
      (write-region s nil (format "/home/user/emaxx-work/scratch/cp2022/p%02d.txt" pad)))))
