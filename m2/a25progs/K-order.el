;;; -*- lexical-binding: t -*-
;; callint.c: `k' unbinds cursor-in-echo-area before Fkey_description;
;; `K' calls Fkey_description first, then unbind_to.  An event that
;; key-description rejects makes the order visible to a watcher and to
;; signal-hook-function (run before the unwinding).
(defvar r-log nil)
(add-variable-watcher 'cursor-in-echo-area
  (lambda (_s new op _w) (push (list 'watch op new) r-log)))
(dolist (code '("k" "K"))
  (dolist (ev (list 1.5 '((a))))
    (setq r-log nil)
    (setq unread-command-events (list ev))
    (let ((signal-hook-function
           (lambda (sym data)
             (push (list 'signal sym cursor-in-echo-area) r-log))))
      (condition-case err
          (push (list 'got (call-interactively
                            (eval `(lambda (k) (interactive ,code) k) t)))
                r-log)
        (error (push (list 'err (car err)) r-log))))
    (prin1 (list code ev (reverse r-log))) (terpri)))
