;;; -*- lexical-binding: t -*-
;; read-key-sequence's string (make_event_array) across a watcher of
;; input-method-use-echo-area that collects and conses strings.
(defvar r-busy nil)
(add-variable-watcher
 'input-method-use-echo-area
 (lambda (_s _n op _w)
   (when (and (eq op 'unlet) (not r-busy))
     (let ((r-busy t))
       (garbage-collect)
       (let (junk) (dotimes (_ 20000) (push (make-string 3 ?z) junk)))))))
(global-set-key (kbd "C-c C-d C-e") 'ignore)
(setq unread-command-events (list ?\C-c ?\C-d ?\C-e))
(prin1 (read-key-sequence nil)) (terpri)
(setq unread-command-events (list ?\C-c ?\C-d ?\C-e))
(prin1 (call-interactively (lambda (k) (interactive "k") k))) (terpri)
(setq unread-command-events (list ?\M-x))
(prin1 (call-interactively (lambda (k) (interactive "k") k))) (terpri)
