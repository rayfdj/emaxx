;;; -*- lexical-binding: t -*-
;; process.c:Fmake_process walks COMMAND's cdr while it encodes each
;; multibyte argument (code_convert_string_norecord, which runs the
;; coding's pre-write-conversion).  This pre-write-conversion cuts the
;; list after the argument being encoded, collects and conses.
(defvar r-cmd nil)
(defvar r-calls 0)
(defun r-pre-write (_from _to)
  (setq r-calls (1+ r-calls))
  (when r-cmd
    (setcdr (cddr r-cmd) nil)
    (setq r-cmd nil)
    (garbage-collect)
    (let (junk) (dotimes (_ 5000) (push (list 'junk (make-string 7 ?z)) junk))))
  nil)
(define-coding-system 'r-pw "test" :coding-type 'utf-8 :mnemonic ?R
  :pre-write-conversion 'r-pre-write)
(setq r-cmd (list "printf" "[%s][%s][%s]\\n" (concat "\u00e9" "1")
                  (concat "b" "two") (concat "c" "three")))
(let* ((out "")
       (p (make-process :name "r" :command r-cmd :coding 'r-pw
                        :connection-type 'pipe
                        :filter (lambda (_p s) (setq out (concat out s))))))
  (while (process-live-p p) (accept-process-output p 0.1))
  (accept-process-output p 0.1)
  (prin1 (list r-calls out)) (terpri))
