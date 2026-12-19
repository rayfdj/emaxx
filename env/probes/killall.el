;;; -*- lexical-binding: t -*-
(defvar ka-vars (mapcar (lambda (i) (intern (format "ka-v%d" i))) (number-sequence 1 20)))
(dolist (v ka-vars) (set-default v nil))
(put (quote ka-v1) (quote permanent-local) t)
(put (quote ka-v2) (quote permanent-local) t)
(put (quote ka-v3) (quote permanent-local) (quote permanent-local-hook))
(defun ka-f1 ()) (defun ka-f2 ()) (defun ka-f3 ())
(put (quote ka-f1) (quote permanent-local-hook) t)
(put (quote ka-f3) (quote permanent-local-hook) t)
(defun ka-loop (n)
  (with-temp-buffer
    (set (make-local-variable (quote ka-v1)) 1)
    (set (make-local-variable (quote ka-v2)) 2)
    (dotimes (_ n)
      (set (make-local-variable (quote ka-v3)) (list (quote ka-f1) (quote ka-f2) (quote ka-f3)))
      (dolist (v (nthcdr 3 ka-vars)) (set (make-local-variable v) 7))
      (kill-all-local-variables))
    (list ka-v1 ka-v3 (local-variable-p (quote ka-v4)))))
(byte-compile (quote ka-loop))
;; a unit: twenty local bindings (two permanent, one a permanent-local-hook keeping two of three) and one
;; kill-all-local-variables, the seventeen it kills made again before it.
(unless (or (= @N@ 0) (equal (ka-loop @N@) (quote (1 (ka-f1 ka-f3) nil)))) (error "killall probe"))
