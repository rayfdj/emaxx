;;; -*- lexical-binding: t -*-
;; As mkproc-args.el, forty arguments after the one being encoded.
(defvar r-cmd nil)
(defvar r-calls 0)
(defvar r-wt (make-hash-table :test 'eq :weakness 'key))
(defun r-pre-write (_from _to)
  (setq r-calls (1+ r-calls))
  (when r-cmd
    (setcdr (cddr r-cmd) nil)
    (setq r-cmd nil)
    (garbage-collect)
    (push (hash-table-count r-wt) r-calls-log)
    (let (junk) (dotimes (_ 20000) (push (list 'junk (make-string 7 ?z)) junk))))
  nil)
(defvar r-calls-log nil)
(define-coding-system 'r-pw "test" :coding-type 'utf-8 :mnemonic ?R
  :pre-write-conversion 'r-pre-write)
(setq r-cmd (append (list "printf" "[%s]" (concat "\u00e9" "1"))
                    (let (l) (dotimes (i 40) (let ((s (format "arg%d" i))) (puthash s t r-wt) (push s l))) (nreverse l))))
(let* ((out "")
       (p (make-process :name "r" :command r-cmd :coding 'r-pw
                        :connection-type 'pipe
                        :filter (lambda (_p s) (setq out (concat out s))))))
  (while (process-live-p p) (accept-process-output p 0.1))
  (accept-process-output p 0.1)
  (prin1 (list r-calls r-calls-log out)) (terpri))
