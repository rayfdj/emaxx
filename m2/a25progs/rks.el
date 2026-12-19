;;; -*- lexical-binding: t -*-
;; read-key-sequence-vector: read_key_sequence_vs unbinds
;; input-method-use-echo-area and input-method-exit-on-first-char after
;; the read; GNU builds the vector before unbind_to (count, Fvector (...)).
;; A watcher of the unlet drops every other reference to the event and
;; collects, then conses.
(defvar a25-junk nil)
(defvar a25-calls 0)
(add-variable-watcher
 'input-method-use-echo-area
 (lambda (_sym _new op _where)
   (when (eq op 'unlet)
     (setq a25-calls (1+ a25-calls))
     (setq last-input-event nil last-nonmenu-event nil)
     (clear-this-command-keys)
     (garbage-collect)
     (dotimes (_ 3000) (push (list 'junk (make-string 7 ?z)) a25-junk)))))
(setq unread-command-events
      (list (list 'a25-event (concat "pay" "load") 1.5 (list 2 3))))
(let ((v (read-key-sequence-vector nil)))
  (setq a25-junk nil)
  (garbage-collect)
  (dotimes (_ 3000) (push (list 'junk2 (make-string 7 ?y)) a25-junk))
  (prin1 (list a25-calls v)) (terpri))
