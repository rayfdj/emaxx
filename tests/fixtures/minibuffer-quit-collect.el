;;; -*- lexical-binding: t; -*-
;; minibuf.c:read_minibuf records run_exit_minibuf_hook, and
;; Fread_string leaves by unbind_to (count, val).  A command reads a
;; string, a keyboard macro types C-g into its minibuffer, and
;; keyboard.c:recursive_edit_1 signals the quit, which unwinds the
;; minibuffer: minibuffer-exit-hook runs, and collects, while the quit is
;; on its way to cmd_error, which prints "Quit" and ends the macro.  Each
;; line is what a condition-case around execute-kbd-macro then answers:
;; nil, with no hook, with a hook that collects and conses, and with one
;; that collects.
(defun unbind-read-string () (interactive) (read-string "P: "))
(global-set-key [f5] 'unbind-read-string)
(defun unbind-quit (hook)
  (let ((minibuffer-exit-hook hook))
    (condition-case err
        (execute-kbd-macro [f5 7])
      (quit (list 'quit err))
      (error (list 'err err)))))
(princ (format "no-gc: %S\n" (unbind-quit nil)))
(princ (format "gc-in-exit-hook: %S\n"
               (unbind-quit
                (list (lambda () (garbage-collect) (make-list 5 'junk))))))
(princ (format "gc-in-exit-hook-2: %S\n"
               (unbind-quit (list (lambda () (garbage-collect))))))
