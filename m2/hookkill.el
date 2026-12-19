;;; -*- lexical-binding: t -*-
(defvar e2-h nil)
(defvar e2-log nil)
(put 'e2-h 'permanent-local 'permanent-local-hook)
(defun e2-kept ()) (put 'e2-kept 'permanent-local-hook t)
(defun e2-other ())
(defvar e2-inside nil)
(add-variable-watcher
 'e2-h (lambda (_s new op where)
         (push (list op new (bufferp where)) e2-log)
         (when (and (eq op 'makunbound) (not e2-inside))
           (let ((e2-inside t)) (kill-local-variable 'e2-h)))))
(with-temp-buffer
  (setq-local e2-h (list 'e2-other 'e2-kept))
  (setq e2-log nil)
  (kill-all-local-variables)
  (prin1 (list (local-variable-p 'e2-h) e2-h (reverse e2-log))))
(terpri)
