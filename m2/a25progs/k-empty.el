;;; -*- lexical-binding: t -*-
;; callint.c `k': Faref (args[i], length - 1) of an empty key sequence
;; (read_key_sequence at a keyboard macro's end returns 0 keys).
(defun r-cmd () (interactive)
  (condition-case err
      (prin1 (list 'got (call-interactively (lambda (k) (interactive "k") k))))
    (error (prin1 (list 'err err))))
  (terpri))
(global-set-key "a" 'r-cmd)
(execute-kbd-macro "a")
(defun r-cmd2 () (interactive)
  (condition-case err
      (prin1 (list 'got (call-interactively (lambda (k) (interactive "K") k))))
    (error (prin1 (list 'err err))))
  (terpri))
(global-set-key "b" 'r-cmd2)
(execute-kbd-macro "b")
(defun r-cmd3 () (interactive)
  (condition-case err
      (prin1 (list 'got (read-key-sequence nil) (read-key-sequence-vector nil)))
    (error (prin1 (list 'err err))))
  (terpri))
(global-set-key "c" 'r-cmd3)
(execute-kbd-macro "c")
