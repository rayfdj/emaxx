;;; -*- lexical-binding: t -*-
(defvar a25-wt (make-hash-table :test 'eq :weakness 'key))
(defvar a25-seen nil)
(defvar a25-busy nil)
(add-variable-watcher
 'input-method-use-echo-area
 (lambda (_sym _new op _where)
   (when (and (eq op 'unlet) (not a25-busy))
     (let ((a25-busy t))
       ;; Overwrite the raw key buffer and the command keys with a
       ;; symbol key, then drop every other reference.
       (setq unread-command-events (list 'a25-other))
       (read-key-sequence-vector nil))
     (setq last-input-event nil last-nonmenu-event nil)
     (clear-this-command-keys)
     (garbage-collect)
     (push (list 'count-after-gc (hash-table-count a25-wt)) a25-seen)
     (let (junk) (dotimes (_ 3000) (push (list 'junk (make-string 7 ?z)) junk))))))
(defun a25-mk ()
  (let ((e (list 'a25-event (concat "pay" "load"))))
    (puthash e t a25-wt)
    (setq unread-command-events (list e))
    nil))
(a25-mk)
(let ((v (read-key-sequence-vector nil)))
  (prin1 (list a25-seen v)) (terpri))
