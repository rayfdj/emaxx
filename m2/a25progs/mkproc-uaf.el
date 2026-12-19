;;; -*- lexical-binding: t -*-
;; process.c:Fmake_process walks COMMAND's cdr while it encodes each
;; multibyte argument (code_convert_string_norecord runs the coding's
;; pre-write-conversion).  The pre-write-conversion here cuts both the
;; list given and the process's own copy (process-command) after the
;; argument being encoded, collects and conses; the weak table counts the
;; forty argument strings left alive.
(defvar r-cmd nil)
(defvar r-log nil)
(defvar r-wt (make-hash-table :test 'eq :weakness 'key))
(defun r-pre-write (_from _to)
  (when r-cmd
    (let ((copy (process-command (get-process "r"))))
      (push (list 'copy-length (length copy)) r-log)
      (setcdr (cddr copy) nil))
    (setcdr (cddr r-cmd) nil)
    (setq r-cmd nil)
    (garbage-collect)
    (push (list 'alive (hash-table-count r-wt)) r-log)
    (let (junk) (dotimes (_ 20000) (push (list 'junk (make-string 7 ?z)) junk))))
  nil)
(define-coding-system 'r-pw "test" :coding-type 'utf-8 :mnemonic ?R
  :pre-write-conversion 'r-pre-write)
(setq r-cmd (append (list "printf" "[%s]" (concat "\u00e9" "1"))
                    (let (l) (dotimes (i 40) (let ((s (format "arg%d" i))) (puthash s t r-wt) (push s l))) (nreverse l))))
(let* ((out "")
       (p (condition-case err
              (make-process :name "r" :command r-cmd :coding 'r-pw
                            :connection-type 'pipe
                            :filter (lambda (_p s) (setq out (concat out s))))
            (error (push (list 'error err) r-log) nil))))
  (when p
    (while (process-live-p p) (accept-process-output p 0.1))
    (accept-process-output p 0.1))
  (prin1 (list (reverse r-log) (substring out 0 (min 300 (length out))))) (terpri))
