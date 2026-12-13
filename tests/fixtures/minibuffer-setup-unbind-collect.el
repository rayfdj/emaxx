;; minibuf.c:read_minibuf erases the minibuffer under bindings of
;; inhibit-read-only and inhibit-modification-hooks.  A command reads a
;; string while a keyboard macro runs, so the minibuffer is a real one,
;; and a watcher makes the second binding signal.
;; eval.c:unwind_to_catch then undoes the first binding, whose watcher
;; conses enough to collect, and runs read_minibuf's records
;; (read_minibuf_unwind erases the minibuffer under the same two
;; bindings) while the signal is on its way out of execute-kbd-macro
;; to the handler.  The first line is the handler's data and whether
;; the watcher ran, the second the minibuffer's depth and the current
;; buffer afterwards.
(unbind-watch 'inhibit-modification-hooks 'inhibit-read-only)
(defun unbind-read-string () (interactive) (read-string "P: "))
(global-set-key [f5] 'unbind-read-string)
(unbind-report
 (list
  (unbind-case inhibit-read-only
    (let ((unbind-fail-on 'inhibit-modification-hooks))
      (execute-kbd-macro [f5 return])))
  (list (minibuffer-depth) (buffer-name))))
